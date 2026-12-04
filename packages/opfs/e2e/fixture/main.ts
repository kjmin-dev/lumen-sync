/**
 * Browser half of `persistence.e2e.ts`: drives one OPFS-backed replica through `window.lumen`,
 * using the built package exactly as an application would.
 */
import { type PersistedReplica, type Row, WebSocketSyncClient } from '@lumen-sync/core';
import { openOpfsReplica } from '../../dist/index.js';

const TABLE = 'items';

export interface Snapshot {
  readonly clientId: string;
  readonly authorityId: string | null;
  readonly rows: number;
  readonly digest: string;
  readonly pending: number;
  readonly pushable: number;
  readonly serverVersion: number;
  readonly sessions: number;
  readonly connection: string;
}

let replica: PersistedReplica | null = null;
let client: WebSocketSyncClient | null = null;

/** FNV-1a over the rows with sorted keys: field order differs between local and authority rows. */
function digest(rows: readonly Row[]): string {
  let hash = 0x811c9dc5;
  for (const row of rows) {
    const canonical = JSON.stringify(
      Object.entries(row).toSorted(([a], [b]) => a.localeCompare(b)),
    );
    for (const ch of canonical) {
      hash = Math.imul(hash ^ (ch.codePointAt(0) ?? 0), 0x01000193) >>> 0;
    }
  }
  return hash.toString(16);
}

function current(): { replica: PersistedReplica; client: WebSocketSyncClient } {
  if (!replica || !client) throw new Error('no replica is open');
  return { replica, client };
}

function snapshot(): Snapshot {
  const { replica: r, client: c } = current();
  const rows = r.engine.queryTable(TABLE);
  const status = r.engine.getStatus();
  return {
    clientId: r.engine.clientId,
    authorityId: r.engine.authorityId,
    rows: rows.length,
    digest: digest(rows),
    pending: status.pendingCount,
    pushable: r.engine.pushableMutations().length,
    serverVersion: status.serverVersion,
    sessions: c.getSnapshot().sessions,
    connection: c.getSnapshot().connection,
  };
}

const lumen = {
  /** Opens the replica offline and reports how long hydration took. */
  async open(name: string, lockTimeoutMs = 5_000) {
    const started = performance.now();
    replica = await openOpfsReplica(name, { lockTimeoutMs });
    // The first query is what a UI would render.
    replica.engine.queryTable(TABLE);
    const hydrateMs = performance.now() - started;
    replica.engine.setOnline(false);
    client = new WebSocketSyncClient(replica.engine, {
      url: `ws://${location.host}/v1/ws`,
      initialBackoffMs: 50,
      maxBackoffMs: 500,
    });
    client.start();
    return { restored: replica.restored, hydrateMs, ...snapshot() };
  },

  /** Attempts to open without keeping the result; reports the error code. */
  async tryOpen(name: string, lockTimeoutMs: number): Promise<string> {
    try {
      const other = await openOpfsReplica(name, { lockTimeoutMs });
      await other.close();
      return 'opened';
    } catch (error: unknown) {
      return typeof error === 'object' && error !== null && 'code' in error
        ? String(error.code)
        : String(error);
    }
  },

  /** Writes `count` rows (one mutation each) and waits until they are durable. */
  async mutateMany(count: number, prefix: string) {
    const { replica: r } = current();
    const started = performance.now();
    for (let i = 0; i < count; i += 1) {
      r.engine.mutate(TABLE, `${prefix}-${String(i).padStart(5, '0')}`, {
        title: `${prefix} item ${i}`,
        rank: i,
        done: i % 3 === 0,
      });
    }
    const mutateMs = performance.now() - started;
    await r.flush();
    return { mutateMs, flushMs: performance.now() - started - mutateMs };
  },

  /** Comes online and resolves once every pending write is acknowledged by a complete page. */
  async sync(timeoutMs = 20_000) {
    const { replica: r } = current();
    const started = performance.now();
    r.engine.setOnline(true);
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        stop();
        reject(new Error(`not synced: ${JSON.stringify(snapshot())}`));
      }, timeoutMs);
      const check = () => {
        const status = r.engine.getStatus();
        if (status.pendingCount === 0 && status.resyncing === null && status.serverVersion > 0) {
          stop();
          resolve();
        }
      };
      const unsubscribe = r.engine.subscribe(check);
      const stop = () => {
        clearTimeout(timer);
        unsubscribe();
      };
      check();
    });
    await r.flush();
    return { syncMs: performance.now() - started, ...snapshot() };
  },

  snapshot,

  rows(): readonly Row[] {
    return current().replica.engine.queryTable(TABLE);
  },

  async close() {
    const { replica: r, client: c } = current();
    c.stop();
    await r.close();
    replica = null;
    client = null;
  },
};

Object.assign(globalThis, { lumen });
export type Lumen = typeof lumen;
