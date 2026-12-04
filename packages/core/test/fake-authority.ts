import {
  type AuthoritativeDelta,
  type PendingMutation,
  type PullBundle,
  type PushReceipt,
  SyncHttpError,
  type SyncTransport,
} from '../src/index.js';

/**
 * In-memory authority with the semantics `docs/design.md` §5 gives `lumen-sync-server` that the
 * replica depends on: contiguous watermarks, versioned rows, paging, identity, and tombstone
 * compaction. Writes are row-level last-arrival-wins; field-level LWW is tested in Rust.
 */
export class FakeAuthority implements SyncTransport {
  id: string;
  version = 0;
  compactedThrough = 0;
  pageSize: number;
  tick = 0;
  readonly rows = new Map<string, AuthoritativeDelta>();
  /** `tick` at which each row was last written. */
  readonly committedAt = new Map<string, number>();
  readonly watermarks = new Map<string, number>();
  pushes = 0;

  constructor(id: string, pageSize = 100) {
    this.id = id;
    this.pageSize = pageSize;
  }

  /** A copy of this authority's state, as a backup restore would produce. */
  snapshot(): FakeAuthority {
    const copy = new FakeAuthority(this.id, this.pageSize);
    copy.version = this.version;
    copy.compactedThrough = this.compactedThrough;
    for (const [key, row] of this.rows) copy.rows.set(key, row);
    for (const [key, tick] of this.committedAt) copy.committedAt.set(key, tick);
    for (const [client, mark] of this.watermarks) copy.watermarks.set(client, mark);
    return copy;
  }

  push(
    clientId: string,
    mutations: readonly PendingMutation[],
    authorityId: string | null,
  ): Promise<PushReceipt> {
    this.pushes += 1;
    if (authorityId !== null && authorityId !== this.id) {
      return Promise.reject(new SyncHttpError(409, 'authority_mismatch', 'another authority'));
    }
    const start = this.watermarks.get(clientId) ?? 0;
    let mark = start;
    for (const m of mutations) {
      if (m.mutationId <= mark) continue;
      if (m.mutationId !== mark + 1) {
        return Promise.reject(
          new SyncHttpError(422, 'mutation_gap', `expected ${mark + 1}, received ${m.mutationId}`),
        );
      }
      mark += 1;
    }
    for (const m of mutations) {
      if (m.mutationId <= start) continue;
      this.write(m);
    }
    this.watermarks.set(clientId, mark);
    return Promise.resolve({
      serverVersion: this.version,
      lastMutationId: mark,
      appliedCount: mark - start,
      deduplicatedCount: mutations.length - (mark - start),
    });
  }

  pull(clientId: string, sinceVersion: number): Promise<PullBundle> {
    if (sinceVersion > this.version) {
      return Promise.reject(new SyncHttpError(409, 'version_ahead', 'ahead'));
    }
    const newer = [...this.rows.values()]
      .filter((r) => r.serverVersion > sinceVersion)
      .toSorted((a, b) => a.serverVersion - b.serverVersion);
    const records = newer.slice(0, this.pageSize);
    const hasMore = newer.length > records.length;
    return Promise.resolve({
      serverVersion: hasMore ? (records.at(-1)?.serverVersion ?? sinceVersion) : this.version,
      lastMutationId: this.watermarks.get(clientId) ?? 0,
      records,
      hasMore,
      authorityId: this.id,
      compactedThrough: this.compactedThrough,
    });
  }

  /** Purges every tombstone committed before `tick`. */
  compact(before = this.tick): number {
    let purged = 0;
    for (const [key, row] of this.rows) {
      if (row.deleted && (this.committedAt.get(key) ?? 0) < before) {
        this.rows.delete(key);
        this.committedAt.delete(key);
        this.compactedThrough = Math.max(this.compactedThrough, row.serverVersion);
        purged += 1;
      }
    }
    return purged;
  }

  /** Visible rows of `table`, sorted, in `SyncEngine.queryTable` shape. */
  view(table: string): { id: string }[] {
    const out: { id: string }[] = [];
    for (const r of this.rows.values()) {
      if (r.table === table && !r.deleted) out.push(Object.assign({}, r.data, { id: r.rowId }));
    }
    return out.toSorted((a, b) => a.id.localeCompare(b.id));
  }

  private write(m: PendingMutation): void {
    const key = `${m.table}/${m.rowId}`;
    const prev = this.rows.get(key);
    this.version += 1;
    this.tick += 1;
    this.rows.set(key, {
      serverVersion: this.version,
      table: m.table,
      rowId: m.rowId,
      hlc: m.hlc,
      deleted: m.patch === null,
      data: m.patch === null ? {} : { ...(prev?.deleted === false ? prev.data : {}), ...m.patch },
    });
    this.committedAt.set(key, this.tick);
  }
}
