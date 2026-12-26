import type {
  FieldValue,
  MutationRejection,
  PendingMutation,
  RowFields,
  Shape,
} from '@lumen-sync/core';
import { shapeMatches } from '@lumen-sync/core';
import type { PushLimits } from './config.js';
import { EdgeAuthorityError } from './errors.js';
import { utf8ByteLength } from './lww.js';

/**
 * Largest shape, as encoded JSON. It is kept in the WebSocket attachment, which holds 16 KiB
 * together with the session's rooms and identity.
 */
export const MAX_SHAPE_BYTES = 8 * 1024;
/** Longest reason, table, and row id a rejection keeps, in bytes. */
const MAX_REASON_BYTES = 512;
/** Rejections remembered per client, so a retry whose first answer was lost reports them again. */
const MAX_STORED_REJECTIONS = 256;

/** Who a request speaks for, as established by the host. Never taken from a frame. */
export interface Principal {
  /** Stable identity; `null` for anonymous callers. */
  readonly subject: string | null;
  /** Whatever else the policy decides on (teams, roles). JSON values only. */
  readonly claims: Readonly<Record<string, unknown>>;
}

export const ANONYMOUS: Principal = { subject: null, claims: {} };

/** One mutation as a policy sees it, inside the push transaction. */
export interface PolicyWrite {
  readonly table: string;
  readonly rowId: string;
  /** `null` deletes the row. */
  readonly patch: RowFields | null;
  /**
   * The row's visible fields before this mutation; `null` when it does not exist or is deleted.
   * Earlier mutations of the same push are already applied.
   */
  readonly current: RowFields | null;
}

export type Decision =
  | { readonly action: 'accept' }
  /** Applies this patch instead, with the mutation's clock (`null` deletes the row). */
  | { readonly action: 'rewrite'; readonly patch: RowFields | null }
  /**
   * Consumes the mutation without applying it. The replica shows the reason and drops its
   * optimistic copy on the next pull; later mutations are not affected.
   */
  | { readonly action: 'reject'; readonly reason: string };

/**
 * Decides what is written and who reads it, with the semantics of `lumen_sync_core::Policy`
 * (`docs/design.md` §8). Hooks run synchronously inside the storage transaction and must depend
 * only on their arguments; on D1 they run again when a commit is retried. A hook that throws fails
 * the request with `policy_failed`.
 */
export interface SyncPolicy {
  /**
   * Change this whenever `audience` or `scopes` would answer differently for data already stored.
   * Replicas then rebuild their base; without it they would neither receive rows that became
   * readable nor drop rows that stopped being so.
   */
  readonly revision: string;
  authorize(principal: Principal, write: PolicyWrite): Decision;
  /** Scopes that may read a visible row with these fields. Defaults to `'everyone'`. */
  audience?(table: string, rowId: string, fields: RowFields): 'everyone' | readonly string[];
  /** The scopes `principal` holds. Defaults to its subject. */
  scopes?(principal: Principal): readonly string[];
}

export type Audience = 'everyone' | readonly string[];

function runHook<T>(hook: () => T): T {
  try {
    return hook();
  } catch (error: unknown) {
    const message = error instanceof Error ? error.message : String(error);
    // The details stay in the Worker's log; the caller learns only that the policy failed.
    console.error('lumen-sync policy hook threw:', message);
    throw new EdgeAuthorityError(500, 'policy_failed', 'policy failed: a hook threw');
  }
}

export function decide(
  policy: SyncPolicy | null,
  principal: Principal,
  write: PolicyWrite,
): Decision {
  if (!policy) return { action: 'accept' };
  const decision = runHook(() => policy.authorize(principal, write));
  if (decision.action === 'rewrite' && decision.patch !== null) {
    const valid = Object.values(decision.patch).every(
      (value: unknown) =>
        value === null ||
        typeof value === 'string' ||
        typeof value === 'boolean' ||
        (typeof value === 'number' && Number.isFinite(value)),
    );
    if (!valid) {
      throw new EdgeAuthorityError(
        500,
        'policy_failed',
        'policy failed: a rewritten patch holds a non-scalar value',
      );
    }
  }
  return decision;
}

/** Who can read a row; `null` when nobody can (`fields` is `null`), or no policy asks. */
export function audienceOf(
  policy: SyncPolicy | null,
  table: string,
  rowId: string,
  fields: RowFields | null,
): Audience | null {
  if (!policy || fields === null) return null;
  return runHook(() => policy.audience?.(table, rowId, fields) ?? 'everyone');
}

function truncateUtf8(text: string, maxBytes: number): string {
  if (utf8ByteLength(text) <= maxBytes) return text;
  let out = '';
  let size = 0;
  for (const char of text) {
    size += utf8ByteLength(char);
    if (size > maxBytes) break;
    out += char;
  }
  return out;
}

export function rejectionOf(m: PendingMutation, reason: string): MutationRejection {
  return {
    mutationId: m.mutationId,
    table: truncateUtf8(m.table, MAX_REASON_BYTES),
    rowId: truncateUtf8(m.rowId, MAX_REASON_BYTES),
    reason: truncateUtf8(reason, MAX_REASON_BYTES),
  };
}

/** What the authority keeps per client id. */
export interface ClientState {
  watermark: number;
  /** The identity that owns the client id; `null` until an identified principal pushes for it. */
  subject: string | null;
  rejections: MutationRejection[];
}

export interface StoredClientRow {
  readonly last_mutation_id: unknown;
  readonly subject: unknown;
  readonly rejections_json: unknown;
}

export function parseClient(row: StoredClientRow | undefined): ClientState {
  if (!row) return { watermark: 0, subject: null, rejections: [] };
  return {
    watermark: Number(row.last_mutation_id),
    subject: typeof row.subject === 'string' ? row.subject : null,
    // Written by `serializeRejections`.
    rejections:
      typeof row.rejections_json === 'string'
        ? (JSON.parse(row.rejections_json) as MutationRejection[])
        : [],
  };
}

export function serializeRejections(rejections: readonly MutationRejection[]): string | null {
  return rejections.length === 0 ? null : JSON.stringify(rejections.slice(-MAX_STORED_REJECTIONS));
}

/**
 * Mutation ids are a client's private sequence: anyone able to push for another's client id could
 * make the authority discard its next writes as retries.
 */
export function checkOwner(client: ClientState, principal: Principal, clientId: string): void {
  if (client.subject !== null && client.subject !== principal.subject) {
    throw new EdgeAuthorityError(
      403,
      'client_forbidden',
      `client \`${clientId}\` belongs to another identity`,
    );
  }
}

/**
 * The scopes that could read a row and no longer can, with the version that ended it. Their
 * replicas are told to drop the row; nobody else learns that it exists.
 */
export interface Departures {
  everyone?: number;
  scopes?: Record<string, number>;
}

export function parseDepartures(json: unknown): Departures {
  return typeof json === 'string' ? (JSON.parse(json) as Departures) : {};
}

export function serializeDepartures(left: Departures): string | null {
  return left.everyone === undefined && left.scopes === undefined ? null : JSON.stringify(left);
}

/** `left` after the row's audience went from `before` to `after` at `version`. */
export function recordDeparture(
  left: Departures,
  before: Audience | null,
  after: Audience | null,
  version: number,
): Departures {
  // Whoever can read the row now gets the row itself.
  if (after === 'everyone') return {};
  const scopes = new Map(Object.entries(left.scopes ?? {}));
  if (before !== null && before !== 'everyone') {
    for (const scope of before) scopes.set(scope, version);
  }
  for (const scope of after ?? []) scopes.delete(scope);
  const everyone = before === 'everyone' ? version : left.everyone;
  return {
    ...(everyone === undefined ? {} : { everyone }),
    ...(scopes.size === 0 ? {} : { scopes: Object.fromEntries(scopes) }),
  };
}

/** A stored row as a `View` judges it. */
export interface Candidate {
  readonly table: string;
  readonly rowId: string;
  readonly deleted: boolean;
  readonly fields: Readonly<Record<string, FieldValue>>;
  /** Version that created the row; a replica behind it cannot hold the row. */
  readonly firstVersion: number;
  readonly left: Departures;
}

function fnv1a64(text: string): string {
  let hash = 0xcbf29ce484222325n;
  for (const byte of new TextEncoder().encode(text)) {
    hash = BigInt.asUintN(64, (hash ^ BigInt(byte)) * 0x100000001b3n);
  }
  return hash.toString(16).padStart(16, '0');
}

/** What one replica may and wants to see: its principal's scopes and its shape. */
export class View {
  /**
   * Identifies the set of rows this view selects, so a replica notices when it changes. Empty for
   * the unfiltered view.
   */
  readonly id: string;
  private readonly policy: SyncPolicy | null;
  private readonly scopes: ReadonlySet<string>;
  private readonly shape: Shape | null;

  constructor(policy: SyncPolicy | null, principal: Principal, shape: Shape | null) {
    this.policy = policy;
    this.shape = shape;
    const subject = principal.subject === null ? [] : [principal.subject];
    this.scopes = new Set(policy ? runHook(() => policy.scopes?.(principal) ?? subject) : []);
    this.id =
      policy === null && shape === null
        ? ''
        : fnv1a64(
            JSON.stringify([
              policy === null ? null : [policy.revision, [...this.scopes].toSorted()],
              shape,
            ]),
          );
  }

  /** Whether the replica gets the row, is told to drop it, or hears nothing. */
  judge(row: Candidate, since: number): 'row' | 'removed' | 'hidden' {
    const { shape } = this;
    if (shape !== null && !shape.tables.some((t) => t.table === row.table)) return 'hidden';
    const mayHold = row.firstVersion <= since;
    if (this.policy !== null) {
      const audience = audienceOf(
        this.policy,
        row.table,
        row.rowId,
        row.deleted ? null : row.fields,
      );
      const readable =
        audience === 'everyone' || (audience ?? []).some((scope) => this.scopes.has(scope));
      if (!readable) return mayHold && this.leftAt(row.left) > since ? 'removed' : 'hidden';
    }
    if (!row.deleted && (shape === null || shapeMatches(shape, row.table, row.rowId, row.fields))) {
      return 'row';
    }
    return shape === null || mayHold ? 'removed' : 'hidden';
  }

  private leftAt(left: Departures): number {
    let latest = left.everyone ?? 0;
    for (const [scope, version] of Object.entries(left.scopes ?? {})) {
      if (this.scopes.has(scope)) latest = Math.max(latest, version);
    }
    return latest;
  }
}

/** Shape limits, with the codes and order of checks of `lumen_sync_core::Shape::validate`. */
export function validateShape(shape: Shape | null, limits: PushLimits): void {
  if (shape === null) return;
  const size = utf8ByteLength(JSON.stringify(shape));
  if (size > MAX_SHAPE_BYTES) {
    throw new EdgeAuthorityError(
      413,
      'limit_exceeded',
      `shape is ${size} bytes (max ${MAX_SHAPE_BYTES})`,
    );
  }
  for (const { table, where } of shape.tables) {
    for (const name of [table, ...where.map((condition) => condition.field)]) {
      if (name.length === 0) {
        throw new EdgeAuthorityError(
          422,
          'invalid_shape',
          'invalid shape: table and field names must not be empty',
        );
      }
      if (utf8ByteLength(name) > limits.maxIdentifierBytes) {
        throw new EdgeAuthorityError(
          413,
          'limit_exceeded',
          `shape names must be at most ${limits.maxIdentifierBytes} bytes`,
        );
      }
    }
  }
}

/** Pages of rows one pull may scan while none of them is visible to the replica. */
export const MAX_HIDDEN_SCANS = 16;
