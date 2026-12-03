import { HlcClock, type HlcTimestamp } from './hlc.js';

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
}

export interface SyncStatus {
  readonly clientId: string;
  readonly online: boolean;
  readonly serverVersion: number;
  readonly pendingCount: number;
  readonly lastRebaseLagMs: number;
}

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

/**
 * Local-first client store maintaining separated authoritative base state and an ordered
 * optimistic mutation log. Rebase drops acknowledged mutations, applies server deltas to
 * the base, and replays remaining unacknowledged mutations deterministically.
 *
 * `clientId` must be unique per mutation log: mutation ids restart at 1 for every new engine, so
 * reusing a `clientId` the authority has already seen makes it discard the new mutations as
 * retries until durable client persistence lands (ROADMAP milestone 3).
 */
export class SyncEngine {
  readonly clientId: string;
  private readonly clock: HlcClock;
  /** Authoritative state. Written only by `rebase`. */
  private readonly baseTables: TableMap = new Map();
  /** `baseTables` with `pending` replayed in `mutationId` order. */
  private projectedTables: TableMap = new Map();
  private pending: PendingMutation[] = [];
  private nextMutationId = 1;
  private ackedMutationId = 0;
  private serverVersion = 0;
  private online = true;
  private lastRebaseLagMs = 0;
  private statusSnapshot: SyncStatus;
  private readonly snapshots = new Map<string, readonly Row[]>();
  private readonly dirtyTables = new Set<string>();
  private readonly listeners = new Set<() => void>();

  constructor(clientId: string, nodeId: number, maxDriftMs = 60_000) {
    if (clientId.length === 0) throw new TypeError('clientId must not be empty');
    this.clientId = clientId;
    this.clock = new HlcClock(nodeId, 0, maxDriftMs);
    this.statusSnapshot = this.computeStatus();
  }

  subscribe = (listener: () => void): (() => void) => {
    this.listeners.add(listener);
    return () => {
      this.listeners.delete(listener);
    };
  };

  setOnline(online: boolean): void {
    if (this.online === online) return;
    this.online = online;
    this.emit();
  }

  mutate(
    table: string,
    rowId: string,
    patch: RowFields | null,
    nowMs = Date.now(),
  ): PendingMutation {
    if (table.length === 0 || rowId.length === 0) {
      throw new TypeError('table and rowId must not be empty');
    }
    const hlc = this.clock.tick(nowMs);
    const entry: PendingMutation = {
      clientId: this.clientId,
      mutationId: this.nextMutationId,
      table,
      rowId,
      hlc,
      patch: patch === null ? null : Object.freeze({ ...patch }),
    };
    this.nextMutationId += 1;
    this.pending.push(entry);
    applyRowPatch(this.projectedTables, table, rowId, entry.patch);
    this.dirtyTables.add(table);
    this.emit();
    return entry;
  }

  pendingMutations(): readonly PendingMutation[] {
    return [...this.pending];
  }

  /**
   * Applies an authoritative pull bundle in one synchronous pass:
   * records newer than the local `serverVersion` are applied to the base in ascending
   * `serverVersion` order, mutations up to `lastMutationId` are retired, and the remaining
   * pending mutations are replayed before subscribers are notified. Bundles that arrive out of
   * order never move the base backwards, and a partial page (`hasMore`) retires nothing.
   */
  rebase(bundle: PullBundle, receivedAtMs = Date.now()): void {
    const fresh: AuthoritativeDelta[] = [];
    for (const rec of bundle.records) {
      if (rec.serverVersion > bundle.serverVersion) {
        throw new RangeError(
          `Delta ${rec.table}/${rec.rowId} has serverVersion ${rec.serverVersion} beyond bundle serverVersion ${bundle.serverVersion}`,
        );
      }
      if (rec.serverVersion > this.serverVersion) fresh.push(rec);
    }
    fresh.sort((a, b) => a.serverVersion - b.serverVersion);

    for (const rec of fresh) {
      let rows = this.baseTables.get(rec.table);
      if (!rows) {
        rows = new Map();
        this.baseTables.set(rec.table, rows);
      }
      if (rec.deleted) {
        rows.delete(rec.rowId);
      } else {
        rows.set(rec.rowId, Object.freeze({ ...rec.data }));
      }
      this.clock.observeAuthoritative(rec.hlc, receivedAtMs);
    }

    if (bundle.hasMore !== true) {
      this.ackedMutationId = Math.max(this.ackedMutationId, bundle.lastMutationId);
    }
    const oldestAcked = this.pending.find((m) => m.mutationId <= this.ackedMutationId);
    if (oldestAcked) {
      this.lastRebaseLagMs = Math.max(0, receivedAtMs - oldestAcked.hlc.wallMs);
    }
    this.pending = this.pending.filter((m) => m.mutationId > this.ackedMutationId);
    this.serverVersion = Math.max(this.serverVersion, bundle.serverVersion);
    this.recomputeProjection();
    this.emit();
  }

  /**
   * Sorted projected rows of `table`. The returned array (and each row object) keeps its identity
   * until that table's visible content changes.
   */
  queryTable(table: string): readonly Row[] {
    const cached = this.snapshots.get(table);
    if (cached && !this.dirtyTables.has(table)) return cached;
    const next = buildSnapshot(this.projectedTables.get(table), cached ?? EMPTY_ROWS);
    this.snapshots.set(table, next);
    this.dirtyTables.delete(table);
    return next;
  }

  getStatus = (): SyncStatus => this.statusSnapshot;

  private recomputeProjection(): void {
    const next: TableMap = new Map();
    for (const [table, rows] of this.baseTables) {
      // Row objects are frozen and replaced rather than mutated, so they can be shared.
      next.set(table, new Map(rows));
    }
    for (const m of this.pending) {
      applyRowPatch(next, m.table, m.rowId, m.patch);
    }
    for (const table of this.projectedTables.keys()) this.dirtyTables.add(table);
    for (const table of next.keys()) this.dirtyTables.add(table);
    this.projectedTables = next;
  }

  private computeStatus(): SyncStatus {
    return {
      clientId: this.clientId,
      online: this.online,
      serverVersion: this.serverVersion,
      pendingCount: this.pending.length,
      lastRebaseLagMs: this.lastRebaseLagMs,
    };
  }

  private emit(): void {
    const prev = this.statusSnapshot;
    const next = this.computeStatus();
    if (
      prev.online !== next.online ||
      prev.serverVersion !== next.serverVersion ||
      prev.pendingCount !== next.pendingCount ||
      prev.lastRebaseLagMs !== next.lastRebaseLagMs
    ) {
      this.statusSnapshot = next;
    }
    for (const listener of this.listeners) {
      listener();
    }
  }
}

function applyRowPatch(target: TableMap, table: string, rowId: string, patch: RowFields | null) {
  let rows = target.get(table);
  if (!rows) {
    rows = new Map();
    target.set(table, rows);
  }
  if (patch === null) {
    rows.delete(rowId);
    return;
  }
  rows.set(rowId, Object.freeze({ ...rows.get(rowId), ...patch }));
}
