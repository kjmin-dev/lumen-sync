import type { PendingMutation, PullBundle, SyncEngine } from './engine.js';
import { pushBatches } from './limits.js';
import type { Shape } from './shape.js';
import { decodeFrame, encodeFrame, type PushReceipt, type SyncFrame } from './wire.js';

/**
 * Host-agnostic push/pull contract. `HttpSyncTransport` speaks it to `lumen-sync-server`; an edge
 * coordinator (ROADMAP milestone 4) implements the same contract.
 */
export interface SyncTransport {
  /**
   * `authorityId` is the authority the mutation ids belong to (`SyncEngine.authorityId`).
   * Rejections should carry the authority's error code as a string `code` property, as
   * `SyncHttpError` does: `syncOnce` recovers from `authority_mismatch` and `version_ahead`.
   */
  push(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
  ): Promise<PushReceipt>;
  /** `shape` limits the page to the rows it selects; `null` or absent takes every row. */
  pull(clientId: string, sinceVersion: number, shape?: Shape | null): Promise<PullBundle>;
}

/** Host contract for Cloudflare Durable Objects / Edge SQLite coordinators. */
export type EdgeSyncCoordinator = SyncTransport;

/** Rejection reported by the authority as `{ code, message }` (see `SyncError::code`). */
export class SyncHttpError extends Error {
  override readonly name = 'SyncHttpError';
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }
}

export type FetchLike = (
  input: string,
  init: {
    readonly method: 'POST';
    readonly headers: Readonly<Record<string, string>>;
    readonly body: Uint8Array<ArrayBuffer>;
    readonly signal?: AbortSignal;
  },
) => Promise<Response>;

export interface HttpSyncTransportOptions {
  /** Defaults to `globalThis.fetch`. */
  readonly fetch?: FetchLike;
  readonly headers?: Readonly<Record<string, string>>;
  readonly timeoutMs?: number;
}

async function readError(response: Response): Promise<SyncHttpError> {
  const text = await response.text();
  try {
    const body: unknown = JSON.parse(text);
    if (typeof body === 'object' && body !== null && 'code' in body && 'message' in body) {
      const { code, message } = body;
      if (typeof code === 'string' && typeof message === 'string') {
        return new SyncHttpError(response.status, code, message);
      }
    }
  } catch {
    // Not a structured authority error; fall through.
  }
  return new SyncHttpError(response.status, 'http_error', text || response.statusText);
}

/** `SyncTransport` over `POST {baseUrl}/v1/sync` carrying `LS` frames. */
export class HttpSyncTransport implements SyncTransport {
  private readonly endpoint: string;
  private readonly fetchImpl: FetchLike;
  private readonly headers: Readonly<Record<string, string>>;
  private readonly timeoutMs: number;

  /** `baseUrl` may be `''` to target the current origin (for example behind a dev proxy). */
  constructor(baseUrl: string, options: HttpSyncTransportOptions = {}) {
    this.endpoint = `${baseUrl.replace(/\/+$/, '')}/v1/sync`;
    this.fetchImpl = options.fetch ?? ((input, init) => globalThis.fetch(input, init));
    this.headers = {
      ...options.headers,
      'content-type': 'application/octet-stream',
    };
    this.timeoutMs = options.timeoutMs ?? 10_000;
  }

  async push(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
  ): Promise<PushReceipt> {
    const reply = await this.exchange({ kind: 'push', clientId, mutations, authorityId });
    if (reply.kind !== 'pushAck') throw unexpected('pushAck', reply);
    return reply.receipt;
  }

  async pull(
    clientId: string,
    sinceVersion: number,
    shape: Shape | null = null,
  ): Promise<PullBundle> {
    const reply = await this.exchange({ kind: 'pullRequest', clientId, sinceVersion, shape });
    if (reply.kind !== 'pullDelta') throw unexpected('pullDelta', reply);
    return {
      serverVersion: reply.serverVersion,
      lastMutationId: reply.lastMutationId,
      records: reply.records,
      hasMore: reply.hasMore,
      authorityId: reply.authorityId,
      compactedThrough: reply.compactedThrough,
      viewId: reply.viewId,
      clock: reply.clock,
    };
  }

  private async exchange(frame: SyncFrame): Promise<SyncFrame> {
    const response = await this.fetchImpl(this.endpoint, {
      method: 'POST',
      headers: this.headers,
      body: encodeFrame(frame),
      signal: AbortSignal.timeout(this.timeoutMs),
    });
    if (!response.ok) throw await readError(response);
    return decodeFrame(new Uint8Array(await response.arrayBuffer()));
  }
}

function unexpected(expected: string, frame: SyncFrame): SyncHttpError {
  return new SyncHttpError(200, 'unexpected_frame', `expected ${expected}, got ${frame.kind}`);
}

/**
 * Mutations per push frame. The authority rejects pushes above its `--max-push-mutations`
 * (default 1,000) with `limit_exceeded`, so long offline queues are sent in several pushes.
 */
export const DEFAULT_PUSH_BATCH = 500;

/**
 * JSON bytes per push frame. The authority refuses requests above its `--max-body-bytes` (default
 * 4 MiB) without reading them, so long queues of large rows are split by size as well.
 */
export const DEFAULT_PUSH_BYTES = 1024 * 1024;

export interface SyncRoundResult {
  /** Summed over every push of the round; `null` when there was nothing to push. */
  readonly receipt: PushReceipt | null;
  /** The last (complete) pull page. */
  readonly bundle: PullBundle;
  /** Pull pages applied in this round, including discarded ones that started a resync. */
  readonly pages: number;
  /** Times the base was rebuilt from version 0 during the round. */
  readonly resyncs: number;
}

export interface SyncOnceOptions {
  readonly maxPushBatch?: number;
  readonly maxPushBytes?: number;
  /** Resyncs one round may start before giving up with `resync_loop`. Defaults to 3. */
  readonly maxResyncs?: number;
}

/**
 * Codes after which the replica's base and mutation ids no longer match the authority: it was
 * replaced (`authority_mismatch`) or restored from an older backup (`version_ahead`).
 */
export const AUTHORITY_RESET_CODES: ReadonlySet<string> = new Set([
  'authority_mismatch',
  'version_ahead',
]);

function addReceipts(total: PushReceipt | null, receipt: PushReceipt): PushReceipt {
  return {
    ...receipt,
    appliedCount: (total?.appliedCount ?? 0) + receipt.appliedCount,
    deduplicatedCount: (total?.deduplicatedCount ?? 0) + receipt.deduplicatedCount,
    rejections: [...(total?.rejections ?? []), ...receipt.rejections],
  };
}

interface Round {
  readonly engine: SyncEngine;
  readonly transport: SyncTransport;
  readonly now: () => number;
  readonly maxPushBatch: number;
  readonly maxPushBytes: number;
  readonly maxResyncs: number;
  receipt: PushReceipt | null;
  pages: number;
  resyncs: number;
  clockCorrected: boolean;
}

function countResync(round: Round): void {
  round.resyncs += 1;
  if (round.resyncs > round.maxResyncs) {
    throw new SyncHttpError(
      200,
      'resync_loop',
      `the authority demanded ${round.resyncs} resyncs in one round`,
    );
  }
}

async function pushAll(
  round: Round,
  batches: readonly (readonly PendingMutation[])[],
): Promise<void> {
  const [batch, ...rest] = batches;
  if (!batch) return;
  const { engine } = round;
  const receipt = await round.transport.push(engine.clientId, batch, engine.authorityId);
  round.receipt = addReceipts(round.receipt, receipt);
  engine.reportRejections(receipt.rejections);
  await pushAll(round, rest);
}

/**
 * The authority's error code carried by a transport rejection. Read structurally rather than
 * with `instanceof SyncHttpError`, so other transports (and duplicate copies of this package)
 * only need a string `code`.
 */
function rejectionCode(error: unknown): string | null {
  if (typeof error !== 'object' || error === null || !('code' in error)) return null;
  return typeof error.code === 'string' ? error.code : null;
}

/**
 * Pulls pages from `pullCursor()` until a complete page, restarting from 0 on `resync`. Rounds of
 * one engine may overlap: a page that another round's resync made stale is requested again.
 */
async function pullAllPages(round: Round): Promise<PullBundle> {
  const { engine } = round;
  const since = engine.pullCursor();
  const { subscriptionEpoch } = engine;
  const bundle = await round.transport.pull(engine.clientId, since, engine.shape);
  round.pages += 1;
  // `setShape` ran meanwhile: the page answers the old shape.
  if (engine.subscriptionEpoch !== subscriptionEpoch) return pullAllPages(round);
  const outcome = engine.rebase({ ...bundle, sinceVersion: since }, round.now());
  if (outcome === 'resync') countResync(round);
  if (outcome !== 'applied') return pullAllPages(round);
  if (bundle.hasMore !== true) return bundle;
  if (bundle.serverVersion <= since) {
    throw new SyncHttpError(200, 'stalled_pull', `partial page did not advance past ${since}`);
  }
  return pullAllPages(round);
}

async function syncRound(round: Round): Promise<PullBundle> {
  const { engine } = round;
  const epoch = engine.mutationEpoch;
  try {
    // An authority resync must finish (and renumber) before anything is pushed.
    if (engine.getStatus().resyncing === 'authority') await pullAllPages(round);
    await pushAll(
      round,
      pushBatches(engine.pushableMutations(), round.maxPushBatch, round.maxPushBytes),
    );
    const bundle = await pullAllPages(round);
    // Renumbered during the pull: push the renumbered queue in another pass.
    if (engine.mutationEpoch !== epoch && engine.pushableMutations().length > 0) {
      return await syncRound(round);
    }
    return bundle;
  } catch (error: unknown) {
    const code = rejectionCode(error);
    if (code === 'clock_drift_exceeded' && !round.clockCorrected) {
      // Only pages carry the authority's time. The next one restamps the queue.
      round.clockCorrected = true;
      await pullAllPages(round);
      return syncRound(round);
    }
    if (code === 'mutation_gap') {
      // The authority's watermark for this client is behind mutations it acknowledged. If it
      // was restored from an older backup, the pull says so with `version_ahead`.
      const probe = await pullAllPages(round).then(
        () => null,
        (reason: unknown) => rejectionCode(reason),
      );
      if (probe === null || !AUTHORITY_RESET_CODES.has(probe)) throw error;
    } else if (code === null || !AUTHORITY_RESET_CODES.has(code)) {
      throw error;
    }
    countResync(round);
    engine.beginResync('authority');
    return syncRound(round);
  }
}

/**
 * One push + pull round: pushes every pushable mutation in batches of at most
 * `maxPushBatch` mutations and `maxPushBytes` (retries
 * are safe, the authority deduplicates them), then pulls every page since the engine's cursor
 * and rebases each one. Pending mutations are only retired by the last page, never by a push
 * acknowledgement or a partial page, so the projection never flickers back to stale base state.
 *
 * When the authority was replaced or compacted past the replica, the round rebuilds the base
 * from version 0 (and, for a new authority, renumbers and re-pushes pending mutations) before
 * it returns. With a `PersistedReplica`, only durable mutations are pushed: `await
 * replica.flush()` first to include the latest writes.
 */
export async function syncOnce(
  engine: SyncEngine,
  transport: SyncTransport,
  now: () => number = Date.now,
  options: SyncOnceOptions = {},
): Promise<SyncRoundResult> {
  const round: Round = {
    engine,
    transport,
    now,
    maxPushBatch: options.maxPushBatch ?? DEFAULT_PUSH_BATCH,
    maxPushBytes: options.maxPushBytes ?? DEFAULT_PUSH_BYTES,
    maxResyncs: options.maxResyncs ?? 3,
    receipt: null,
    pages: 0,
    resyncs: 0,
    clockCorrected: false,
  };
  const bundle = await syncRound(round);
  return { receipt: round.receipt, bundle, pages: round.pages, resyncs: round.resyncs };
}
