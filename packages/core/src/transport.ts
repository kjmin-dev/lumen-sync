import type { PendingMutation, PullBundle, SyncEngine } from './engine.js';
import { decodeFrame, encodeFrame, type PushReceipt, type SyncFrame } from './wire.js';

/**
 * Host-agnostic push/pull contract. `HttpSyncTransport` speaks it to `lumen-sync-server`; an edge
 * coordinator (ROADMAP milestone 4) implements the same contract.
 */
export interface SyncTransport {
  push(clientId: string, mutations: readonly PendingMutation[]): Promise<PushReceipt>;
  pull(clientId: string, sinceVersion: number): Promise<PullBundle>;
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

  async push(clientId: string, mutations: readonly PendingMutation[]): Promise<PushReceipt> {
    const reply = await this.exchange({ kind: 'push', clientId, mutations });
    if (reply.kind !== 'pushAck') throw unexpected('pushAck', reply);
    return reply.receipt;
  }

  async pull(clientId: string, sinceVersion: number): Promise<PullBundle> {
    const reply = await this.exchange({ kind: 'pullRequest', clientId, sinceVersion });
    if (reply.kind !== 'pullDelta') throw unexpected('pullDelta', reply);
    return {
      serverVersion: reply.serverVersion,
      lastMutationId: reply.lastMutationId,
      records: reply.records,
      hasMore: reply.hasMore,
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

export interface SyncRoundResult {
  /** Summed over every push of the round; `null` when there was nothing to push. */
  readonly receipt: PushReceipt | null;
  /** The last (complete) pull page. */
  readonly bundle: PullBundle;
  /** Pull pages applied in this round. */
  readonly pages: number;
}

export interface SyncOnceOptions {
  readonly maxPushBatch?: number;
}

/** Splits `items` into consecutive chunks of at most `size`. */
export function chunk<T>(items: readonly T[], size: number): T[][] {
  if (!Number.isSafeInteger(size) || size < 1) throw new RangeError('chunk size must be >= 1');
  const out: T[][] = [];
  for (let i = 0; i < items.length; i += size) out.push(items.slice(i, i + size));
  return out;
}

async function pushInBatches(
  transport: SyncTransport,
  clientId: string,
  batches: readonly (readonly PendingMutation[])[],
  total: PushReceipt | null,
): Promise<PushReceipt | null> {
  const [batch, ...rest] = batches;
  if (!batch) return total;
  const receipt = await transport.push(clientId, batch);
  return pushInBatches(transport, clientId, rest, {
    ...receipt,
    appliedCount: (total?.appliedCount ?? 0) + receipt.appliedCount,
    deduplicatedCount: (total?.deduplicatedCount ?? 0) + receipt.deduplicatedCount,
  });
}

async function pullAllPages(
  engine: SyncEngine,
  transport: SyncTransport,
  now: () => number,
  pages: number,
): Promise<{ readonly bundle: PullBundle; readonly pages: number }> {
  const since = engine.getStatus().serverVersion;
  const bundle = await transport.pull(engine.clientId, since);
  engine.rebase(bundle, now());
  if (bundle.hasMore !== true) return { bundle, pages: pages + 1 };
  if (bundle.serverVersion <= since) {
    throw new SyncHttpError(200, 'stalled_pull', `partial page did not advance past ${since}`);
  }
  return pullAllPages(engine, transport, now, pages + 1);
}

/**
 * One push + pull round: pushes every pending mutation in batches of `maxPushBatch` (retries
 * are safe, the authority deduplicates them), then pulls every page since the engine's
 * `serverVersion` and rebases each one. Pending mutations are only retired by the last page,
 * never by a push acknowledgement or a partial page, so the projection never flickers back to
 * stale base state.
 */
export async function syncOnce(
  engine: SyncEngine,
  transport: SyncTransport,
  now: () => number = Date.now,
  options: SyncOnceOptions = {},
): Promise<SyncRoundResult> {
  const batches = chunk(engine.pendingMutations(), options.maxPushBatch ?? DEFAULT_PUSH_BATCH);
  const receipt = await pushInBatches(transport, engine.clientId, batches, null);
  const { bundle, pages } = await pullAllPages(engine, transport, now, 0);
  return { receipt, bundle, pages };
}
