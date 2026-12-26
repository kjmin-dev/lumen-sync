import { type AuthorityClock, HlcClock, type HlcTimestamp } from './hlc.js';
import {
  checkedPatch,
  checkIdentifier,
  DEFAULT_MUTATION_LIMITS,
  mutationBytes,
  type MutationLimits,
  readableMutation,
} from './limits.js';
import type { Shape } from './shape.js';
import type { MutationRejection } from './wire.js';

export type FieldValue = string | number | boolean | null;

export type RowFields = { readonly [field: string]: FieldValue };

/** A projected row: its fields plus the row id under `id` (the id wins over a field named `id`). */
export type Row = RowFields & { readonly id: string };

export interface PendingMutation {
  readonly clientId: string;
  readonly mutationId: number;
  readonly table: string;
  readonly rowId: string;
  readonly hlc: HlcTimestamp;
  readonly patch: RowFields | null;
}

export interface AuthoritativeDelta {
  readonly serverVersion: number;
  readonly table: string;
  readonly rowId: string;
  /** Newest clock that changed the row on the authority. */
  readonly hlc: HlcTimestamp;
  readonly deleted: boolean;
  /** Full visible row (`{}` when deleted). */
  readonly data: RowFields;
}

export interface PullBundle {
  /** Version the replica has caught up to once `records` are applied. */
  readonly serverVersion: number;
  /** The authority's watermark for this client; ignored while `hasMore` is set. */
  readonly lastMutationId: number;
  readonly records: readonly AuthoritativeDelta[];
  /**
   * A partial page: more records follow from `serverVersion`. Rows produced by acknowledged
   * mutations may sit on later pages, so a partial page never retires pending mutations.
   */
  readonly hasMore?: boolean;
  /** Identity of the authority that served the page; a change starts a resync. */
  readonly authorityId?: string;
  /** Tombstones at or below this version may have been purged by the authority. */
  readonly compactedThrough?: number;
  /** Identifies the set of rows the page was filtered to; a change starts a resync. */
  readonly viewId?: string;
  /** The authority's time, which a replica with a fast clock follows. */
  readonly clock?: AuthorityClock;
  /**
   * The cursor the page was requested from. Transports set it, so that a late answer to an older
   * request is not taken for the next page.
   */
  readonly sinceVersion?: number;
}

/**
 * Why the replica is rebuilding its base from version 0:
 *
 * - `compacted`: it fell behind the authority's tombstone horizon, so incremental pages could
 *   miss deletes. Its mutation ids stay valid and pushes continue.
 * - `authority`: it is talking to a different (or restored) authority. Its base and mutation ids
 *   belong to the old one, so pushes stop until the rebuild completes and pending mutations are
 *   renumbered after the new authority's watermark.
 * - `view`: its shape or its read permissions changed, so the base holds rows it should not and
 *   lacks rows it should. Its mutation ids stay valid and pushes continue.
 */
export type ResyncReason = 'compacted' | 'authority' | 'view';

/**
 * Result of `rebase`. Unless it is `applied`, the bundle was discarded: pull again from
 * `pullCursor()` on a fresh request or session, because pages already in flight answer the old
 * cursor.
 *
 * - `resync`: the base must be rebuilt, so the cursor is 0.
 * - `stale`: the bundle starts after the replica's cursor. It answers a request made before a
 *   resync began, and rows in between would be missing.
 */
export type RebaseOutcome = 'applied' | 'resync' | 'stale';

export interface SyncStatus {
  readonly clientId: string;
  readonly online: boolean;
  readonly serverVersion: number;
  readonly pendingCount: number;
  readonly lastRebaseLagMs: number;
  /** Set while the base is being rebuilt from version 0. */
  readonly resyncing: ResyncReason | null;
  /**
   * Why the replica's store (`PersistedReplica`) cannot save right now, such as a full disk. New
   * writes stay on this device, unsaved and unsent, until it can.
   */
  readonly storageError: string | null;
}

export interface RowKey {
  readonly table: string;
  readonly rowId: string;
}

export interface StoredRow extends RowKey {
  readonly data: RowFields;
}

/** Scalar replica state that changes with every mutation or rebase. */
export interface ReplicaMeta {
  readonly authorityId: string | null;
  readonly serverVersion: number;
  readonly compactedThrough: number;
  readonly ackedMutationId: number;
  readonly nextMutationId: number;
  /** Last clock the replica issued or observed; its `nodeId` is the replica's node id. */
  readonly clock: HlcTimestamp;
  /** The rows it subscribes to; `null` for all it may read. */
  readonly shape: Shape | null;
  /** The authority's id for the set of rows the base was filtered to; empty when unfiltered. */
  readonly viewId: string;
}

/** Everything needed to recreate a replica: its identity, base rows, and pending mutations. */
export interface ReplicaState extends ReplicaMeta {
  readonly clientId: string;
  readonly rows: readonly StoredRow[];
  readonly pending: readonly PendingMutation[];
}

/**
 * Durable state changes, in the order a store must apply them (see `ReplicaStore`):
 *
 * - `mutate`: append a pending mutation.
 * - `rebase`: write and delete base rows, drop pending mutations up to `retiredThrough`.
 * - `replace`: discard everything and store `state` (first save, resync, renumbering).
 *
 * Every change carries the new `meta`.
 */
export type ReplicaChange =
  | { readonly kind: 'mutate'; readonly mutation: PendingMutation; readonly meta: ReplicaMeta }
  | {
      readonly kind: 'rebase';
      readonly upserts: readonly StoredRow[];
      readonly deletes: readonly RowKey[];
      readonly retiredThrough: number;
      readonly meta: ReplicaMeta;
    }
  | { readonly kind: 'replace'; readonly state: ReplicaState };

/** Receives every change with an increasing sequence number; see `SyncEngine.persistTo`. */
export type ChangeSink = (change: ReplicaChange, seq: number) => void;

type TableMap = Map<string, Map<string, RowFields>>;

const EMPTY_ROWS: readonly Row[] = Object.freeze([]);

function sameRow(prev: Row, id: string, fields: RowFields): boolean {
  if (prev.id !== id) return false;
  let count = 0;
  for (const key of Object.keys(fields)) {
    if (key === 'id') continue;
    count += 1;
    if (!Object.hasOwn(prev, key) || !Object.is(prev[key], fields[key])) return false;
  }
  return Object.keys(prev).length === count + 1;
}

/**
 * Builds a sorted table snapshot that reuses `prev` row objects whose content is unchanged, and
 * returns `prev` itself when nothing changed, so `useSyncExternalStore` consumers skip re-renders.
 */
function buildSnapshot(
  rows: ReadonlyMap<string, RowFields> | undefined,
  prev: readonly Row[],
): readonly Row[] {
  if (!rows || rows.size === 0) return prev.length === 0 ? prev : EMPTY_ROWS;
  const prevById = new Map<string, Row>();
  for (const row of prev) prevById.set(row.id, row);

  const ids = [...rows.keys()].toSorted();
  let unchanged = ids.length === prev.length;
  const next: Row[] = [];
  for (const [index, id] of ids.entries()) {
    const fields = rows.get(id) ?? {};
    const old = prevById.get(id);
    const row: Row = old && sameRow(old, id, fields) ? old : Object.freeze({ ...fields, id });
    if (row !== prev[index]) unchanged = false;
    next.push(row);
  }
  return unchanged ? prev : Object.freeze(next);
}

/** More changed rows than this and a snapshot is rebuilt instead of patched. */
const MAX_PATCHED_ROWS = 64;

/** Index of the first row whose id is not below `id`. */
function lowerBound(rows: readonly Row[], id: string): number {
  let low = 0;
  let high = rows.length;
  while (low < high) {
    const middle = (low + high) >>> 1;
    const row = rows[middle];
    if (row !== undefined && row.id < id) low = middle + 1;
    else high = middle;
  }
  return low;
}

/**
 * `buildSnapshot` for when only the rows in `changed` can differ from `prev`: the others are
 * neither compared nor sorted again.
 */
function patchSnapshot(
  rows: ReadonlyMap<string, RowFields> | undefined,
  prev: readonly Row[],
  changed: ReadonlySet<string>,
): readonly Row[] {
  let next: Row[] | null = null;
  // Positions are found in the copy, so earlier insertions and removals are accounted for.
  for (const id of changed) {
    const current: readonly Row[] = next ?? prev;
    const index = lowerBound(current, id);
    const found = current[index];
    const old = found?.id === id ? found : undefined;
    const fields = rows?.get(id);
    if (fields === undefined) {
      if (old === undefined) continue;
      next ??= [...prev];
      next.splice(index, 1);
    } else if (old === undefined || !sameRow(old, id, fields)) {
      next ??= [...prev];
      next.splice(index, old === undefined ? 0 : 1, Object.freeze({ ...fields, id }));
    }
  }
  if (next === null) return prev;
  return next.length === 0 ? EMPTY_ROWS : Object.freeze(next);
}

interface Resync {
  readonly reason: ResyncReason;
  readonly staging: TableMap;
  cursor: number;
  authorityId: string | null;
  viewId: string | null;
  horizon: number;
}

function tableOf(target: TableMap, table: string): Map<string, RowFields> {
  let rows = target.get(table);
  if (!rows) {
    rows = new Map();
    target.set(table, rows);
  }
  return rows;
}

function setRow(target: TableMap, table: string, rowId: string, data: RowFields | null): void {
  const rows = tableOf(target, table);
  if (data === null) rows.delete(rowId);
  else rows.set(rowId, Object.freeze({ ...data }));
}

function freshRecords(bundle: PullBundle, since: number): AuthoritativeDelta[] {
  const fresh: AuthoritativeDelta[] = [];
  for (const rec of bundle.records) {
    if (rec.serverVersion > bundle.serverVersion) {
      throw new RangeError(
        `Delta ${rec.table}/${rec.rowId} has serverVersion ${rec.serverVersion} beyond bundle serverVersion ${bundle.serverVersion}`,
      );
    }
    if (rec.serverVersion > since) fresh.push(rec);
  }
  return fresh.toSorted((a, b) => a.serverVersion - b.serverVersion);
}

function checkRestorable(state: ReplicaState): void {
  const fail = (reason: string) => {
    throw new RangeError(`Cannot restore replica ${state.clientId}: ${reason}`);
  };
  if (state.clientId.length === 0) fail('clientId is empty');
  let expected = state.ackedMutationId + 1;
  for (const m of state.pending) {
    if (m.mutationId !== expected) fail(`pending mutation ${m.mutationId}, expected ${expected}`);
    if (m.clientId !== state.clientId) fail(`pending mutation ${m.mutationId} has another client`);
    expected += 1;
  }
  if (state.pending.length > 0 && state.nextMutationId !== expected) {
    fail(`nextMutationId ${state.nextMutationId}, expected ${expected}`);
  }
  if (state.nextMutationId <= state.ackedMutationId)
    fail('nextMutationId is not after the watermark');
}

/**
 * Local-first client store maintaining separated authoritative base state and an ordered
 * optimistic mutation log. Rebase drops acknowledged mutations, applies server deltas to
 * the base, and replays remaining unacknowledged mutations deterministically.
 *
 * `clientId` must be unique per mutation log: the authority treats ids at or below its watermark
 * for the client as retries. Persist the log (`PersistedReplica`) to keep a `clientId` across
 * restarts; otherwise use a fresh one per engine.
 */
export class SyncEngine {
  readonly clientId: string;
  private readonly limits: MutationLimits;
  private clock: HlcClock;
  private skewMs = 0;
  /** Authoritative state. Written only by `rebase`. */
  private baseTables: TableMap = new Map();
  /** `baseTables` with `pending` replayed in `mutationId` order. */
  private projectedTables: TableMap = new Map();
  private pending: PendingMutation[] = [];
  private nextMutationId = 1;
  private ackedMutationId = 0;
  private serverVersion = 0;
  private authority: string | null = null;
  private compactedThrough = 0;
  private subscription: Shape | null = null;
  private viewId = '';
  private subscriptions = 0;
  private resync: Resync | null = null;
  private epoch = 0;
  private online = true;
  private lastRebaseLagMs = 0;
  private storageError: string | null = null;
  private statusSnapshot: SyncStatus;
  private readonly snapshots = new Map<string, readonly Row[]>();
  /** Rows changed since a table's snapshot was built; `null` when any of them may have. */
  private readonly dirtyRows = new Map<string, Set<string> | null>();
  private readonly listeners = new Set<() => void>();
  private readonly rejectionListeners = new Set<(rejection: MutationRejection) => void>();
  private reportedRejection = 0;
  /** Persistence: where changes go, and the change that made each pending mutation durable. */
  private sink: ChangeSink | null = null;
  private changeSeq = 0;
  private durableSeq = 0;
  private readonly pendingSeq = new Map<number, number>();

  constructor(
    clientId: string,
    nodeId: number,
    maxDriftMs = 60_000,
    limits: MutationLimits = DEFAULT_MUTATION_LIMITS,
  ) {
    checkIdentifier('clientId', clientId, limits);
    if (!Number.isInteger(nodeId) || nodeId < 0 || nodeId > 0xffff_ffff) {
      throw new RangeError('nodeId must be an unsigned 32-bit integer');
    }
    this.clientId = clientId;
    this.limits = limits;
    this.clock = new HlcClock(nodeId, 0, maxDriftMs);
    this.statusSnapshot = this.computeStatus();
  }

  /** Recreates a replica from `exportState()` output (for example a `ReplicaStore`'s copy). */
  static restore(
    state: ReplicaState,
    maxDriftMs = 60_000,
    limits: MutationLimits = DEFAULT_MUTATION_LIMITS,
  ): SyncEngine {
    checkRestorable(state);
    const engine = new SyncEngine(state.clientId, state.clock.nodeId, maxDriftMs, limits);
    // The clock resumes where it stopped, so it never reissues a timestamp.
    const { nodeId, wallMs, logical } = state.clock;
    engine.clock = new HlcClock(nodeId, wallMs, maxDriftMs, logical);
    for (const row of state.rows) setRow(engine.baseTables, row.table, row.rowId, row.data);
    engine.pending = state.pending.map((m) => Object.freeze({ ...readableMutation(m) }));
    engine.nextMutationId = state.nextMutationId;
    engine.ackedMutationId = state.ackedMutationId;
    engine.serverVersion = state.serverVersion;
    engine.authority = state.authorityId;
    engine.compactedThrough = state.compactedThrough;
    engine.subscription = state.shape;
    engine.viewId = state.viewId;
    engine.recomputeProjection();
    engine.statusSnapshot = engine.computeStatus();
    return engine;
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  /**
   * Calls `listener` for each mutation the authority's policy refused. The optimistic copy goes
   * with the next complete pull; mutations queued behind it are not affected. After a restart the
   * same rejection may be reported once more.
   */
  onRejected = (listener: (rejection: MutationRejection) => void): (() => void) => {
    this.rejectionListeners.add(listener);
    return () => {
      this.rejectionListeners.delete(listener);
    };
  };

  /** For transports: reports the rejections of a push receipt, each one once. */
  reportRejections(rejections: readonly MutationRejection[]): void {
    for (const rejection of rejections) {
      if (rejection.mutationId <= this.reportedRejection) continue;
      this.reportedRejection = rejection.mutationId;
      for (const listener of this.rejectionListeners) listener(rejection);
    }
  }

  /** The rows this replica subscribes to; `null` for all it may read. */
  get shape(): Shape | null {
    return this.subscription;
  }

  /** Incremented by every `setShape` that changed the shape. */
  get subscriptionEpoch(): number {
    return this.subscriptions;
  }

  /**
   * Subscribes to other rows. The base is rebuilt from version 0 (a `view` resync), and queries
   * show the old rows until it is complete. Pending mutations are kept, inside the shape or not.
   */
  setShape(shape: Shape | null): void {
    if (JSON.stringify(shape) === JSON.stringify(this.subscription)) return;
    this.subscription = shape === null ? null : structuredClone(shape);
    this.subscriptions += 1;
    // A replica that never pulled has nothing to rebuild.
    if (this.serverVersion !== 0 || this.resync) this.beginResync('view');
    else this.emit();
    // Saved right away: after a restart the old base must not pass for one of the new shape.
    this.recordReplace();
  }

  setOnline(online: boolean): void {
    if (this.online === online) return;
    this.online = online;
    this.emit();
  }

  /** Authority the committed base belongs to; `null` until the first complete pull. */
  get authorityId(): string | null {
    return this.authority;
  }

  /** Incremented whenever pending mutations are renumbered (after an `authority` resync). */
  get mutationEpoch(): number {
    return this.epoch;
  }

  /**
   * How far this device's clock runs ahead of the authority's, in milliseconds. 0 while the
   * difference is small enough for the authority to accept its writes.
   */
  get clockSkewMs(): number {
    return this.skewMs;
  }

  /** Version the next pull must start from: 0 while resynchronizing. */
  pullCursor(): number {
    return this.resync?.cursor ?? this.serverVersion;
  }

  /**
   * Starts rebuilding the base from version 0. Transports call it with `authority` when the
   * authority answers `authority_mismatch` or `version_ahead`; `rebase` calls it itself when a
   * page reveals a new authority or a compaction horizon the replica is behind. The committed
   * base and projection stay visible until the last page of the rebuild arrives.
   */
  beginResync(reason: ResyncReason): void {
    this.resync = {
      reason: this.resync?.reason === 'authority' ? 'authority' : reason,
      staging: new Map(),
      cursor: 0,
      authorityId: null,
      viewId: null,
      horizon: 0,
    };
    this.emit();
  }

  /**
   * Streams every durable change to `sink` from now on, and holds pushes of mutations until
   * `markDurable` confirms them: a mutation the authority accepted but the replica lost would
   * make the authority discard the next mutation with the same id as a retry. Mutations
   * already pending count as durable. With `full`, the whole state is recorded first.
   */
  persistTo(sink: ChangeSink, options: { readonly full?: boolean } = {}): () => void {
    this.sink = sink;
    this.pendingSeq.clear();
    this.durableSeq = this.changeSeq;
    if (options.full === true) this.recordReplace();
    return () => {
      if (this.sink !== sink) return;
      this.sink = null;
      this.pendingSeq.clear();
      this.durableSeq = this.changeSeq;
      this.emit();
    };
  }

  /** Records the whole state as one `replace` change (after a failed write, for example). */
  persistFull(): void {
    if (this.sink) this.recordReplace();
  }

  /** For stores: reports a failed write, or `null` once one succeeded again. */
  setStorageError(message: string | null): void {
    if (this.storageError === message) return;
    this.storageError = message;
    this.emit();
  }

  /** Sequence number of the newest recorded change. */
  lastChangeSeq(): number {
    return this.changeSeq;
  }

  /** Every change up to `seq` is durable; pending mutations it covers may now be pushed. */
  markDurable(seq: number): void {
    if (seq <= this.durableSeq) return;
    this.durableSeq = Math.min(seq, this.changeSeq);
    if (this.pending.length > 0) this.emit();
  }

  /** A copy of the durable state (the committed base, not a resync in progress). */
  exportState(): ReplicaState {
    const rows: StoredRow[] = [];
    for (const [table, tableRows] of this.baseTables) {
      for (const [rowId, data] of tableRows) rows.push({ table, rowId, data });
    }
    return { ...this.meta(), clientId: this.clientId, rows, pending: [...this.pending] };
  }

  /**
   * Writes `patch` to the row (`null` deletes it) and queues it for the authority.
   *
   * Throws, changing nothing, when the authority would refuse the write (see `MutationLimits`):
   * mutations are sent in order, so one that cannot be delivered would hold up every later one.
   */
  mutate(
    table: string,
    rowId: string,
    patch: RowFields | null,
    nowMs = Date.now(),
  ): PendingMutation {
    checkIdentifier('table', table, this.limits);
    checkIdentifier('rowId', rowId, this.limits);
    const draft = {
      clientId: this.clientId,
      mutationId: this.nextMutationId,
      table,
      rowId,
      hlc: this.clock.snapshot(),
      patch: patch === null ? null : checkedPatch(patch, this.limits),
    };
    const { maxMutationBytes } = this.limits;
    if (mutationBytes(draft, maxMutationBytes) > maxMutationBytes) {
      throw new RangeError(`the mutation is longer than ${maxMutationBytes} bytes as JSON`);
    }
    const entry: PendingMutation = Object.freeze({
      ...draft,
      hlc: this.clock.tick(nowMs - this.skewMs),
    });
    this.nextMutationId += 1;
    this.pending.push(entry);
    applyRowPatch(this.projectedTables, table, rowId, entry.patch);
    this.markDirty(table, rowId);
    const seq = this.record({ kind: 'mutate', mutation: entry, meta: this.meta() });
    if (seq !== null) this.pendingSeq.set(entry.mutationId, seq);
    this.emit();
    return entry;
  }

  pendingMutations(): readonly PendingMutation[] {
    return [...this.pending];
  }

  /**
   * Pending mutations that may be sent now: the durable prefix of the queue, or nothing while an
   * `authority` resync is renumbering them.
   */
  pushableMutations(): readonly PendingMutation[] {
    if (this.resync?.reason === 'authority') return [];
    const out: PendingMutation[] = [];
    for (const m of this.pending) {
      if ((this.pendingSeq.get(m.mutationId) ?? 0) > this.durableSeq) break;
      out.push(m);
    }
    return out;
  }

  /**
   * Applies an authoritative pull bundle in one synchronous pass:
   * records newer than the local `serverVersion` are applied to the base in ascending
   * `serverVersion` order, mutations up to `lastMutationId` are retired, and the remaining
   * pending mutations are replayed before subscribers are notified. Bundles that arrive out of
   * order never move the base backwards, and a partial page (`hasMore`) retires nothing.
   *
   * Returns `resync` instead, applying nothing, when the page comes from another authority or
   * the replica is behind the authority's compaction horizon (see `ResyncReason`), and `stale`
   * when it does not continue from the replica's cursor. Throws on a
   * malformed page, which leaves the replica unchanged: pull again from `pullCursor()`.
   */
  rebase(bundle: PullBundle, nowMs = Date.now()): RebaseOutcome {
    if (bundle.clock) this.correctClock(bundle.clock, nowMs);
    if (bundle.sinceVersion !== undefined && bundle.sinceVersion > this.pullCursor()) {
      return 'stale';
    }
    const receivedAtMs = nowMs - this.skewMs;
    if (this.resync) return this.rebaseResync(bundle, receivedAtMs);
    const fresh = freshRecords(bundle, this.serverVersion);
    const horizon = bundle.compactedThrough ?? 0;
    if (
      bundle.authorityId !== undefined &&
      this.authority !== null &&
      bundle.authorityId !== this.authority
    ) {
      this.beginResync('authority');
      return 'resync';
    }
    if (bundle.viewId !== undefined && this.serverVersion !== 0 && bundle.viewId !== this.viewId) {
      this.beginResync('view');
      return 'resync';
    }
    // A page whose `since` is behind the horizon may lack purged deletes, unless the replica
    // already saw that horizon (its whole base was read after the purge).
    if (
      this.serverVersion !== 0 &&
      this.serverVersion < horizon &&
      this.compactedThrough < horizon
    ) {
      this.beginResync('compacted');
      return 'resync';
    }

    this.observeAll(fresh, receivedAtMs);
    const upserts: StoredRow[] = [];
    const deletes: RowKey[] = [];
    for (const rec of fresh) {
      setRow(this.baseTables, rec.table, rec.rowId, rec.deleted ? null : rec.data);
      if (this.sink) {
        if (rec.deleted) deletes.push({ table: rec.table, rowId: rec.rowId });
        else upserts.push({ table: rec.table, rowId: rec.rowId, data: rec.data });
      }
    }
    if (bundle.authorityId !== undefined) this.authority = bundle.authorityId;
    if (bundle.viewId !== undefined) this.viewId = bundle.viewId;
    this.compactedThrough = Math.max(this.compactedThrough, horizon);
    const retired =
      bundle.hasMore === true ? [] : this.acknowledge(bundle.lastMutationId, receivedAtMs);
    this.serverVersion = Math.max(this.serverVersion, bundle.serverVersion);
    this.reprojectRows([...fresh, ...retired]);
    this.record({
      kind: 'rebase',
      upserts,
      deletes,
      retiredThrough: this.ackedMutationId,
      meta: this.meta(),
    });
    this.emit();
    return 'applied';
  }

  /**
   * Sorted projected rows of `table`. The returned array (and each row object) keeps its identity
   * until that table's visible content changes.
   */
  queryTable(table: string): readonly Row[] {
    const cached = this.snapshots.get(table);
    const changed = this.dirtyRows.get(table);
    if (cached && changed === undefined) return cached;
    const rows = this.projectedTables.get(table);
    const next =
      cached && changed && changed.size <= MAX_PATCHED_ROWS
        ? patchSnapshot(rows, cached, changed)
        : buildSnapshot(rows, cached ?? EMPTY_ROWS);
    this.snapshots.set(table, next);
    this.dirtyRows.delete(table);
    return next;
  }

  getStatus = (): SyncStatus => this.statusSnapshot;

  private rebaseResync(bundle: PullBundle, receivedAtMs: number): RebaseOutcome {
    const r = this.resync;
    if (!r) throw new Error('no resync in progress');
    const fresh = freshRecords(bundle, r.cursor);
    const horizon = bundle.compactedThrough ?? 0;
    if (bundle.authorityId !== undefined) {
      if (
        r.reason !== 'authority' &&
        this.authority !== null &&
        bundle.authorityId !== this.authority
      ) {
        // Replaced while the base was being rebuilt for another reason: the queue needs new ids.
        this.beginResync('authority');
        return 'resync';
      }
      if (r.authorityId === null) {
        r.authorityId = bundle.authorityId;
      } else if (r.authorityId !== bundle.authorityId) {
        this.beginResync('authority');
        return 'resync';
      }
    }
    if (bundle.viewId !== undefined) {
      if (r.viewId === null) {
        r.viewId = bundle.viewId;
      } else if (r.viewId !== bundle.viewId) {
        this.beginResync(r.reason);
        return 'resync';
      }
    }
    if (r.cursor !== 0 && r.cursor < horizon && r.horizon < horizon) {
      // Compacted again while rebuilding: rows read so far may have lost their deletes.
      this.beginResync(r.reason);
      return 'resync';
    }
    r.horizon = Math.max(r.horizon, horizon);
    this.observeAll(fresh, receivedAtMs);
    for (const rec of fresh) {
      setRow(r.staging, rec.table, rec.rowId, rec.deleted ? null : rec.data);
    }
    r.cursor = Math.max(r.cursor, bundle.serverVersion);
    if (bundle.hasMore === true) return 'applied';

    // Complete: swap the rebuilt base in at once, so the projection never shows a partial base.
    this.resync = null;
    this.baseTables = r.staging;
    this.serverVersion = r.cursor;
    this.authority = r.authorityId ?? this.authority;
    this.viewId = r.viewId ?? this.viewId;
    this.compactedThrough = r.horizon;
    if (r.reason === 'authority') {
      // The new authority knows nothing of the old ids: renumber after its watermark for this
      // client. Re-sent mutations keep their clocks, so any that did land there apply as no-ops.
      const watermark = bundle.lastMutationId;
      this.pending = this.pending.map((m, i) =>
        Object.freeze({ ...m, mutationId: watermark + 1 + i }),
      );
      this.ackedMutationId = watermark;
      this.nextMutationId = watermark + this.pending.length + 1;
      this.epoch += 1;
      this.reportedRejection = watermark;
    } else {
      this.acknowledge(bundle.lastMutationId, receivedAtMs);
    }
    this.recomputeProjection();
    this.recordReplace();
    this.emit();
    return 'applied';
  }

  /**
   * Follows the authority's time when this device's clock runs too far ahead, and restamps queued
   * mutations that the authority would refuse for it.
   *
   * They, and the clock, move back to the newest time the authority accepts. Everything it ever
   * accepted from this replica is older than that, so the order of writes never changes.
   */
  private correctClock(authority: AuthorityClock, nowMs: number): void {
    // Network delay looks like a fast clock, so what the authority tolerates is left alone.
    const ahead = nowMs - authority.nowMs;
    this.skewMs = ahead > authority.maxDriftMs / 2 ? ahead : 0;
    const ceiling = authority.nowMs + authority.maxDriftMs;
    if (this.clock.snapshot().wallMs <= ceiling) return;
    this.clock.rewind(ceiling);
    this.pending = this.pending.map((m) =>
      m.hlc.wallMs < ceiling ? m : Object.freeze({ ...m, hlc: this.clock.tick(0) }),
    );
    this.recordReplace();
  }

  /**
   * Advances the clock past every record of a page. Runs before the page touches the base: a page
   * applied in part would be skipped by the next one, and its missing rows never sent again.
   */
  private observeAll(records: readonly AuthoritativeDelta[], receivedAtMs: number): void {
    for (const rec of records) this.clock.observeAuthoritative(rec.hlc, receivedAtMs);
  }

  /** Retires and returns pending mutations up to the authority's watermark for this client. */
  private acknowledge(lastMutationId: number, receivedAtMs: number): readonly PendingMutation[] {
    this.ackedMutationId = Math.max(this.ackedMutationId, lastMutationId);
    // Ids the authority acknowledged but this replica never issued (a reused clientId) must not
    // be issued again: they would be discarded as retries.
    this.nextMutationId = Math.max(this.nextMutationId, this.ackedMutationId + 1);
    const retired = this.pending.filter((m) => m.mutationId <= this.ackedMutationId);
    const [oldest] = retired;
    if (!oldest) return retired;
    this.lastRebaseLagMs = Math.max(0, receivedAtMs - oldest.hlc.wallMs);
    this.pending = this.pending.slice(retired.length);
    for (const m of retired) this.pendingSeq.delete(m.mutationId);
    return retired;
  }

  private meta(): ReplicaMeta {
    return {
      authorityId: this.authority,
      serverVersion: this.serverVersion,
      compactedThrough: this.compactedThrough,
      ackedMutationId: this.ackedMutationId,
      nextMutationId: this.nextMutationId,
      clock: this.clock.snapshot(),
      shape: this.subscription,
      viewId: this.viewId,
    };
  }

  private record(change: ReplicaChange): number | null {
    if (!this.sink) return null;
    this.changeSeq += 1;
    this.sink(change, this.changeSeq);
    return this.changeSeq;
  }

  private recordReplace(): void {
    const seq = this.record({ kind: 'replace', state: this.exportState() });
    if (seq === null) return;
    this.pendingSeq.clear();
    for (const m of this.pending) this.pendingSeq.set(m.mutationId, seq);
  }

  private recomputeProjection(): void {
    const next: TableMap = new Map();
    for (const [table, rows] of this.baseTables) {
      // Row objects are frozen and replaced rather than mutated, so they can be shared.
      next.set(table, new Map(rows));
    }
    for (const m of this.pending) {
      applyRowPatch(next, m.table, m.rowId, m.patch);
    }
    for (const table of this.projectedTables.keys()) this.dirtyRows.set(table, null);
    for (const table of next.keys()) this.dirtyRows.set(table, null);
    this.projectedTables = next;
  }

  /**
   * Projects only `keys` again: base row first, then what is still pending for it. A page touches
   * few rows of a large replica, and the others keep their projection.
   */
  private reprojectRows(keys: Iterable<RowKey>): void {
    const touched = new Map<string, Set<string>>();
    for (const { table, rowId } of keys) {
      let ids = touched.get(table);
      if (!ids) {
        ids = new Set();
        touched.set(table, ids);
      }
      if (ids.has(rowId)) continue;
      ids.add(rowId);
      this.markDirty(table, rowId);
      const base = this.baseTables.get(table)?.get(rowId);
      if (base === undefined) this.projectedTables.get(table)?.delete(rowId);
      // Row objects are frozen and replaced rather than mutated, so they can be shared.
      else tableOf(this.projectedTables, table).set(rowId, base);
    }
    if (touched.size === 0) return;
    for (const m of this.pending) {
      if (touched.get(m.table)?.has(m.rowId) === true) {
        applyRowPatch(this.projectedTables, m.table, m.rowId, m.patch);
      }
    }
  }

  private markDirty(table: string, rowId: string): void {
    const changed = this.dirtyRows.get(table);
    if (changed === undefined) this.dirtyRows.set(table, new Set([rowId]));
    else changed?.add(rowId);
  }

  private computeStatus(): SyncStatus {
    return {
      clientId: this.clientId,
      online: this.online,
      serverVersion: this.serverVersion,
      pendingCount: this.pending.length,
      lastRebaseLagMs: this.lastRebaseLagMs,
      resyncing: this.resync?.reason ?? null,
      storageError: this.storageError,
    };
  }

  private emit(): void {
    const prev = this.statusSnapshot;
    const next = this.computeStatus();
    if (
      prev.online !== next.online ||
      prev.serverVersion !== next.serverVersion ||
      prev.pendingCount !== next.pendingCount ||
      prev.lastRebaseLagMs !== next.lastRebaseLagMs ||
      prev.resyncing !== next.resyncing ||
      prev.storageError !== next.storageError
    ) {
      this.statusSnapshot = next;
    }
    for (const listener of this.listeners) {
      listener();
    }
  }
}

function applyRowPatch(target: TableMap, table: string, rowId: string, patch: RowFields | null) {
  const rows = tableOf(target, table);
  if (patch === null) {
    rows.delete(rowId);
    return;
  }
  rows.set(rowId, Object.freeze({ ...rows.get(rowId), ...patch }));
}
