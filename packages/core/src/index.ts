export interface HlcTimestamp {
  readonly wallMs: number;
  readonly logical: number;
  readonly nodeId: number;
}

export function compareHlc(a: HlcTimestamp, b: HlcTimestamp): number {
  if (a.wallMs !== b.wallMs) return a.wallMs - b.wallMs;
  if (a.logical !== b.logical) return a.logical - b.logical;
  return a.nodeId - b.nodeId;
}

export class HlcClock {
  private current: HlcTimestamp;
  private readonly maxDriftMs: number;

  constructor(nodeId: number, initialWallMs = 0, maxDriftMs = 60_000) {
    this.current = { wallMs: initialWallMs, logical: 0, nodeId };
    this.maxDriftMs = maxDriftMs;
  }

  tick(physicalNowMs: number): HlcTimestamp {
    if (physicalNowMs > this.current.wallMs) {
      this.current = { wallMs: physicalNowMs, logical: 0, nodeId: this.current.nodeId };
    } else {
      this.current = {
        wallMs: this.current.wallMs,
        logical: this.current.logical + 1,
        nodeId: this.current.nodeId,
      };
    }
    return this.current;
  }

  observe(remote: HlcTimestamp, physicalNowMs: number): HlcTimestamp {
    if (remote.wallMs > physicalNowMs + this.maxDriftMs) {
      throw new RangeError(
        `Remote HLC drift (${remote.wallMs - physicalNowMs}ms) exceeds maxDriftMs (${this.maxDriftMs}ms)`,
      );
    }
    const nextWall = Math.max(physicalNowMs, this.current.wallMs, remote.wallMs);
    let nextLogical = 0;
    if (nextWall === this.current.wallMs && nextWall === remote.wallMs) {
      nextLogical = Math.max(this.current.logical, remote.logical) + 1;
    } else if (nextWall === this.current.wallMs) {
      nextLogical = this.current.logical + 1;
    } else if (nextWall === remote.wallMs) {
      nextLogical = remote.logical + 1;
    }
    this.current = { wallMs: nextWall, logical: nextLogical, nodeId: this.current.nodeId };
    return this.current;
  }

  snapshot(): HlcTimestamp {
    return this.current;
  }
}

export type RowFields = { readonly [field: string]: string | number | boolean | null };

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
  readonly deleted: boolean;
  readonly data: RowFields;
}

export interface PullBundle {
  readonly serverVersion: number;
  readonly lastMutationId: number;
  readonly records: readonly AuthoritativeDelta[];
}

export interface SyncStatus {
  readonly clientId: string;
  readonly online: boolean;
  readonly serverVersion: number;
  readonly pendingCount: number;
  readonly lastRebaseLagMs: number;
}

type TableMap = Map<string, Map<string, RowFields>>;

function cloneTables(source: TableMap): TableMap {
  const copy: TableMap = new Map();
  for (const [tableName, rows] of source.entries()) {
    const rowCopy = new Map<string, RowFields>();
    for (const [id, value] of rows.entries()) {
      rowCopy.set(id, { ...value });
    }
    copy.set(tableName, rowCopy);
  }
  return copy;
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
  const prev = rows.get(rowId) ?? {};
  rows.set(rowId, { ...prev, ...patch });
}

/**
 * Local-first client store maintaining separated authoritative base state and an ordered
 * optimistic mutation log. Rebase drops acknowledged mutations, applies server deltas to
 * the base, and replays remaining unacknowledged mutations deterministically.
 */
export class SyncEngine {
  readonly clientId: string;
  private readonly clock: HlcClock;
  private readonly baseTables: TableMap = new Map();
  private projectedTables: TableMap = new Map();
  private pending: PendingMutation[] = [];
  private nextMutationId = 1;
  private serverVersion = 0;
  private online = true;
  private lastRebaseLagMs = 0;
  private statusSnapshot: SyncStatus;
  private readonly listeners = new Set<() => void>();

  constructor(clientId: string, nodeId: number) {
    this.clientId = clientId;
    this.clock = new HlcClock(nodeId);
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
    const hlc = this.clock.tick(nowMs);
    const entry: PendingMutation = {
      clientId: this.clientId,
      mutationId: this.nextMutationId,
      table,
      rowId,
      hlc,
      patch,
    };
    this.nextMutationId += 1;
    this.pending.push(entry);
    this.recomputeProjection();
    this.emit();
    return entry;
  }

  pendingMutations(): readonly PendingMutation[] {
    return [...this.pending];
  }

  rebase(bundle: PullBundle, receivedAtMs = Date.now()): void {
    for (const rec of bundle.records) {
      let rows = this.baseTables.get(rec.table);
      if (!rows) {
        rows = new Map();
        this.baseTables.set(rec.table, rows);
      }
      if (rec.deleted) {
        rows.delete(rec.rowId);
      } else {
        rows.set(rec.rowId, { ...rec.data });
      }
    }

    const oldestAcked = this.pending.find((m) => m.mutationId <= bundle.lastMutationId);
    if (oldestAcked) {
      this.lastRebaseLagMs = Math.max(0, receivedAtMs - oldestAcked.hlc.wallMs);
    }
    this.pending = this.pending.filter((m) => m.mutationId > bundle.lastMutationId);
    this.serverVersion = Math.max(this.serverVersion, bundle.serverVersion);
    this.recomputeProjection();
    this.emit();
  }

  queryTable(table: string): readonly (RowFields & { readonly id: string })[] {
    const rows = this.projectedTables.get(table);
    if (!rows) return [];
    const keys = [...rows.keys()].toSorted();
    return keys.map((id) => Object.assign({ id }, rows.get(id)));
  }

  getStatus = (): SyncStatus => this.statusSnapshot;

  private recomputeProjection(): void {
    const next = cloneTables(this.baseTables);
    for (const m of this.pending) {
      applyRowPatch(next, m.table, m.rowId, m.patch);
    }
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
    this.statusSnapshot = this.computeStatus();
    for (const listener of this.listeners) {
      listener();
    }
  }
}

export interface PeerPresence {
  readonly clientId: string;
  readonly cursorX: number;
  readonly cursorY: number;
  readonly selectionId: string | null;
  readonly updatedAtMs: number;
}

export class PresenceRoom {
  private readonly ttlMs: number;
  private readonly peers = new Map<string, PeerPresence>();

  constructor(ttlMs = 15_000) {
    this.ttlMs = ttlMs;
  }

  upsert(presence: PeerPresence): void {
    this.peers.set(presence.clientId, presence);
  }

  activePeers(nowMs: number): readonly PeerPresence[] {
    const result: PeerPresence[] = [];
    for (const [id, peer] of this.peers.entries()) {
      if (nowMs - peer.updatedAtMs <= this.ttlMs) {
        result.push(peer);
      } else {
        this.peers.delete(id);
      }
    }
    return result;
  }
}

/**
 * Host contract for Cloudflare Durable Objects / Edge SQLite coordinators.
 */
export interface EdgeSyncCoordinator {
  push(
    clientId: string,
    mutations: readonly PendingMutation[],
  ): Promise<{
    readonly serverVersion: number;
    readonly lastMutationId: number;
  }>;
  pull(clientId: string, sinceVersion: number): Promise<PullBundle>;
}
