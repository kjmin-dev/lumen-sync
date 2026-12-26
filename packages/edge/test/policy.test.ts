import type { D1Database } from '@cloudflare/workers-types';
import type { PendingMutation, RowFields, Shape } from '@lumen-sync/core';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { SqliteAuthority } from '../src/authority.js';
import { bearerToken } from '../src/config.js';
import { D1Authority } from '../src/d1.js';
import type { Principal, SyncPolicy } from '../src/policy.js';
import { type RunningEdgeHost, startEdgeMiniflare } from './bundle.js';
import { createNodeSqlStorage } from './node-storage.js';

const NOW = 1_000_000;
const alice: Principal = { subject: 'alice', claims: {} };
const bob: Principal = { subject: 'bob', claims: {} };

/** The policy of `crates/lumen-sync-core/tests/policy.rs`: tasks belong to their `owner`. */
const owners: SyncPolicy = {
  revision: 'owners-1',
  authorize({ subject }, { patch, current, rowId }) {
    if (current !== null && current['owner'] !== subject) {
      return { action: 'reject', reason: 'not your task' };
    }
    if (current !== null || patch === null) return { action: 'accept' };
    if (rowId === 'panic') throw new Error('a faulty hook');
    return { action: 'rewrite', patch: { ...patch, owner: subject } };
  },
  audience: (_table, _rowId, fields) =>
    fields['shared'] === true ? 'everyone' : [String(fields['owner'])],
};

interface PullOptions {
  readonly shape?: Shape;
  readonly principal?: Principal;
  readonly limit?: number;
}

/** Both hosts behind one asynchronous face, so they run the same expectations. */
interface Host {
  push(
    client: string,
    mutations: readonly PendingMutation[],
    principal?: Principal,
  ): ReturnType<D1Authority['push']>;
  pull(client: string, since: number, options?: PullOptions): ReturnType<D1Authority['pull']>;
}

let tick = 0;
function mutation(
  clientId: string,
  mutationId: number,
  rowId: string,
  patch: RowFields | null,
): PendingMutation {
  tick += 1;
  const hlc = { wallMs: NOW + tick, logical: 0, nodeId: 7 };
  return { clientId, mutationId, table: 'tasks', rowId, hlc, patch };
}

function summary(records: readonly { rowId: string; deleted: boolean }[]): string[] {
  return records.map((r) => `${r.deleted ? '-' : '+'}${r.rowId}`);
}

const openTasks: Shape = {
  tables: [{ table: 'tasks', where: [{ field: 'done', op: 'eq', value: false }] }],
};

let d1Host: RunningEdgeHost;
let db: D1Database;

beforeAll(async () => {
  d1Host = await startEdgeMiniflare({ durableObject: false, d1: true });
  db = (await d1Host.mf.getD1Database('DB')) as unknown as D1Database;
});
afterAll(() => d1Host?.stop());

async function emptyD1(): Promise<void> {
  await db.batch(
    ['sync_rows', 'client_watermarks', 'sync_meta'].map((t) =>
      db.prepare(`DROP TABLE IF EXISTS ${t}`),
    ),
  );
}

const hosts: readonly [string, (policy: SyncPolicy | null) => Promise<Host>][] = [
  [
    'SqliteAuthority',
    async (policy) => {
      const authority = new SqliteAuthority(createNodeSqlStorage().storage, { policy });
      return {
        push: async (client, mutations, principal) =>
          authority.applyPush(client, mutations, null, NOW + 1_000, principal),
        pull: async (client, since, { shape, principal, limit }: PullOptions = {}) =>
          authority.pull(client, since, limit ?? 100, shape ?? null, principal),
      };
    },
  ],
  [
    'D1Authority',
    async (policy) => {
      await emptyD1();
      const authority = new D1Authority(db, { policy });
      return {
        push: (client, mutations, principal) =>
          authority.push(client, mutations, null, NOW + 1_000, principal),
        pull: (client, since, { shape, principal, limit }: PullOptions = {}) =>
          authority.pull(client, since, shape ?? null, principal, limit),
      };
    },
  ],
];

describe.each(hosts)('policies and shapes on %s', (_name, open) => {
  it('consumes rejected mutations, applies the rest, and repeats rejections on a retry', async () => {
    const host = await open(owners);
    await host.push('a', [mutation('a', 1, 'a1', { title: 'mine', shared: true })], alice);
    const batch = [
      mutation('b', 1, 'b1', { title: 'first', owner: 'alice' }),
      mutation('b', 2, 'a1', { title: 'stolen' }),
      mutation('b', 3, 'a1', null),
      mutation('b', 4, 'b1', { title: 'second' }),
    ];
    const receipt = await host.push('b', batch, bob);
    expect(receipt).toMatchObject({ appliedCount: 2, lastMutationId: 4 });
    expect(receipt.rejections).toEqual([
      { mutationId: 2, table: 'tasks', rowId: 'a1', reason: 'not your task' },
      { mutationId: 3, table: 'tasks', rowId: 'a1', reason: 'not your task' },
    ]);
    expect(await host.push('b', batch, bob)).toEqual({
      ...receipt,
      appliedCount: 0,
      deduplicatedCount: 4,
    });
    const page = await host.pull('b', 0, { principal: bob });
    expect(page.records.map((r) => r.data)).toEqual([
      { title: 'mine', shared: true, owner: 'alice' },
      { title: 'second', owner: 'bob' },
    ]);
  });

  it('gives a client id to the first identity that pushes for it', async () => {
    const host = await open(owners);
    const first = [mutation('tab', 1, 't1', { n: 1 })];
    await host.push('tab', first);
    await host.push('tab', first, alice);
    const next = [mutation('tab', 2, 't2', { n: 1 })];
    await expect(host.push('tab', next, bob)).rejects.toMatchObject({
      status: 403,
      code: 'client_forbidden',
    });
    await expect(host.push('tab', next)).rejects.toMatchObject({ code: 'client_forbidden' });
    await expect(host.pull('tab', 0, { principal: bob })).rejects.toMatchObject({
      code: 'client_forbidden',
    });
  });

  it('tells only former readers that a row is gone', async () => {
    const host = await open(owners);
    const seed = [
      mutation('a', 1, 'private', { title: 'p' }),
      mutation('a', 2, 'shared', { title: 's', shared: true }),
    ];
    await host.push('a', seed, alice);
    const before = await host.pull('b', 0, { principal: bob });
    expect(summary(before.records)).toEqual(['+shared']);

    const changes = [
      mutation('a', 3, 'shared', { shared: false }),
      mutation('a', 4, 'private', null),
    ];
    await host.push('a', changes, alice);
    const after = await host.pull('b', before.serverVersion, { principal: bob });
    expect(summary(after.records)).toEqual(['-shared']);
    expect(after.records[0]?.data).toEqual({});
    const own = await host.pull('a', before.serverVersion, { principal: alice });
    expect(summary(own.records)).toEqual(['+shared', '-private']);
    expect((await host.pull('b', 0, { principal: bob })).records).toEqual([]);
  });

  it('reports rows that leave a shape, but not ones the replica cannot hold', async () => {
    const host = await open(null);
    const seed = [
      mutation('w', 1, 't1', { done: false }),
      mutation('w', 2, 't2', { done: true }),
      mutation('w', 3, 't3', { done: false }),
    ];
    await host.push('w', seed);
    const first = await host.pull('r', 0, { shape: openTasks });
    expect(summary(first.records)).toEqual(['+t1', '+t3']);
    const changes = [
      mutation('w', 4, 't1', { done: true }),
      mutation('w', 5, 't2', { done: false }),
      mutation('w', 6, 't3', null),
      mutation('w', 7, 't4', { done: true }),
    ];
    await host.push('w', changes);
    const next = await host.pull('r', first.serverVersion, { shape: openTasks });
    expect(summary(next.records)).toEqual(['-t1', '+t2', '-t3']);
  });

  it('advances through pages of hidden rows', async () => {
    const host = await open(null);
    const rows = Array.from({ length: 41 }, (_, i) =>
      mutation('w', i + 1, `t${i}`, { done: i !== 40 }),
    );
    await host.push('w', rows);
    const collect = async (since: number, found: string[]): Promise<string[]> => {
      const page = await host.pull('r', since, { shape: openTasks, limit: 2 });
      const all = [...found, ...summary(page.records)];
      if (page.hasMore !== true) return all;
      expect(page.serverVersion).toBeGreaterThan(since);
      return collect(page.serverVersion, all);
    };
    expect(await collect(0, [])).toEqual(['+t40']);
  });

  it('identifies views by policy revision, scopes, and shape', async () => {
    const plain = await open(null);
    expect((await plain.pull('c', 0)).viewId).toBe('');
    const shaped = (await plain.pull('c', 0, { shape: openTasks })).viewId;
    const host = await open(owners);
    const mine = (await host.pull('c', 0, { principal: alice })).viewId;
    const theirs = (await host.pull('c', 0, { principal: bob })).viewId;
    const revised = await open({ ...owners, revision: 'owners-2' });
    const later = (await revised.pull('c', 0, { principal: alice })).viewId;
    expect(new Set(['', shaped, mine, theirs, later]).size).toBe(5);
  });

  it('fails only the request whose hook throws, and refuses oversized shapes', async () => {
    const host = await open(owners);
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    await expect(
      host.push('a', [mutation('a', 1, 'panic', { n: 1 })], alice),
    ).rejects.toMatchObject({ status: 500, code: 'policy_failed' });
    expect(log).toHaveBeenCalledOnce();
    log.mockRestore();
    const receipt = await host.push('a', [mutation('a', 1, 'fine', { n: 1 })], alice);
    expect(receipt.appliedCount).toBe(1);

    const value = Array.from({ length: 2_000 }, (_, i) => i);
    const huge: Shape = { tables: [{ table: 'tasks', where: [{ field: 'n', op: 'in', value }] }] };
    await expect(host.pull('c', 0, { shape: huge })).rejects.toMatchObject({
      status: 413,
      code: 'limit_exceeded',
    });
    const unnamed: Shape = { tables: [{ table: '', where: [] }] };
    await expect(host.pull('c', 0, { shape: unnamed })).rejects.toMatchObject({
      status: 422,
      code: 'invalid_shape',
    });
  });

  it.each([0, 1, 2, 5, 6, 90, 91])('pages %i tables of a shape in version order', async (count) => {
    const host = await open(null);
    const writes = Array.from({ length: 40 }, (_, i) => ({
      ...mutation('w', i + 1, `r${i + 1}`, { n: i }),
      table: `t${i % 8}`,
    }));
    await host.push('w', writes);
    const tables = Array.from({ length: count }, (_, i) => ({ table: `t${i}`, where: [] }));
    const expected = writes.filter((_, i) => i % 8 < count).map((m) => `+${m.rowId}`);
    const seen: string[] = [];
    let since = 0;
    for (let more = true; more;) {
      // oxlint-disable-next-line no-await-in-loop -- each page starts where the last one ended
      const page = await host.pull('r', since, { shape: { tables }, limit: 3 });
      expect(page.records.length).toBeLessThanOrEqual(3);
      seen.push(...summary(page.records));
      since = page.serverVersion;
      more = page.hasMore === true;
    }
    expect(seen).toEqual(expected);
    expect(since).toBe(40);
  });

  it('sends only the tombstones of rows a replica may hold', async () => {
    const host = await open(null);
    await host.push('w', [
      mutation('w', 1, 'old', { n: 1 }),
      mutation('w', 2, 'kept', { n: 1 }),
      mutation('w', 3, 'brief', { n: 1 }),
      mutation('w', 4, 'brief', null),
      mutation('w', 5, 'old', null),
    ]);
    const all: Shape = { tables: [{ table: 'tasks', where: [] }] };
    const pull = async (since: number, options?: PullOptions) =>
      summary((await host.pull('r', since, options)).records);
    for (const options of [{}, { shape: all }]) {
      // oxlint-disable-next-line no-await-in-loop -- one after the other reads better on failure
      const pages = await Promise.all([0, 2, 3].map((since) => pull(since, options)));
      // `brief` came and went after version 2.
      expect(pages).toEqual([['+kept'], ['-old'], ['-brief', '-old']]);
    }
  });
});

/** Schema 3, with a row that may have existed before its `first_version`, deleted since. */
const V3 = [
  `CREATE TABLE client_watermarks (client_id TEXT PRIMARY KEY, last_mutation_id INTEGER NOT NULL,
     subject TEXT, rejections_json TEXT)`,
  `CREATE TABLE sync_rows (table_name TEXT NOT NULL, row_id TEXT NOT NULL,
     server_version INTEGER NOT NULL, deleted INTEGER NOT NULL, data_json TEXT NOT NULL,
     clocks_json TEXT NOT NULL, committed_ms INTEGER NOT NULL, first_version INTEGER NOT NULL,
     left_json TEXT, PRIMARY KEY (table_name, row_id))`,
  `INSERT INTO sync_rows VALUES ('tasks', 'gone', 9, 1, '{}',
     '{"tombstone":{"wallMs":1,"logical":0,"nodeId":1}}', 1, 8, NULL)`,
];

const V2 = [
  `CREATE TABLE client_watermarks (client_id TEXT PRIMARY KEY, last_mutation_id INTEGER NOT NULL)`,
  `INSERT INTO client_watermarks VALUES ('a', 1)`,
  `CREATE TABLE sync_rows (table_name TEXT NOT NULL, row_id TEXT NOT NULL,
     server_version INTEGER NOT NULL, deleted INTEGER NOT NULL, data_json TEXT NOT NULL,
     clocks_json TEXT NOT NULL, committed_ms INTEGER NOT NULL, PRIMARY KEY (table_name, row_id))`,
  `INSERT INTO sync_rows VALUES ('tasks', 't1', 1, 0, '{"done":false}',
     '{"fields":{"done":{"wallMs":1,"logical":0,"nodeId":1}},"upserted":{"wallMs":1,"logical":0,"nodeId":1}}', 1)`,
];

const V3_META = `CREATE TABLE sync_meta (id INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
  server_version INTEGER NOT NULL, authority_id TEXT NOT NULL,
  compacted_through INTEGER NOT NULL DEFAULT 0, purge_floor_json TEXT`;

describe('schema 3 databases', () => {
  it('keep sending the tombstones of their rows on Durable Object SQLite', () => {
    const { storage, db: raw } = createNodeSqlStorage();
    for (const stmt of [`${V3_META})`, ...V3]) raw.exec(stmt);
    raw.exec(`INSERT INTO sync_meta VALUES (1, 3, 9, 'kept', 0, NULL)`);
    const authority = new SqliteAuthority(storage);
    expect(summary(authority.pull('r', 5, 10).records)).toEqual(['-gone']);
    expect(authority.pull('r', 0, 10).records).toEqual([]);
  });

  it('keep sending the tombstones of their rows on D1', async () => {
    await emptyD1();
    const seed = [
      `${V3_META}, commit_seq INTEGER NOT NULL DEFAULT 0)`,
      ...V3,
      `INSERT INTO sync_meta VALUES (1, 3, 9, 'kept', 0, NULL, 4)`,
    ];
    await db.batch(seed.map((stmt) => db.prepare(stmt)));
    const pages = await Promise.all(
      Array.from({ length: 4 }, () => new D1Authority(db).pull('r', 5)),
    );
    for (const page of pages) expect(summary(page.records)).toEqual(['-gone']);
    expect((await new D1Authority(db).pull('r', 0)).records).toEqual([]);
  });
});

/** `db`, recording the batches sent to it and failing the writes `refuse` picks. */
function observed(refuse: () => boolean = () => false) {
  const batches: number[] = [];
  const proxy = new Proxy(db, {
    get(target, name) {
      if (name === 'prepare') return target.prepare.bind(target);
      if (name !== 'batch') return Reflect.get(target, name);
      return (statements: Parameters<D1Database['batch']>[0]) => {
        batches.push(statements.length);
        // Reads and writes alternate: every second batch of a push commits.
        if (batches.length % 2 === 0 && refuse()) {
          const message = 'D1_ERROR: NOT NULL constraint failed: sync_meta.commit_seq';
          return Promise.reject(new Error(message));
        }
        return target.batch(statements);
      };
    },
  });
  return { batches, proxy };
}

function pushTo(d1: D1Database, id: number) {
  const mutations = [mutation('a', id, 'r', { n: id })];
  return new D1Authority(d1).push('a', mutations, null, NOW + 1_000);
}

describe('D1 round trips', () => {
  it('spends one on a pull and two on a push once the schema exists', async () => {
    await emptyD1();
    await pushTo(db, 1);
    const { batches, proxy } = observed();
    // An instance per request, as in a Worker.
    await new D1Authority(proxy).pull('a', 1);
    expect(batches.splice(0)).toEqual([3]);
    await pushTo(proxy, 2);
    expect(batches).toHaveLength(2);
  });

  it('answers 503 when a push keeps losing to other commits, and changes nothing', async () => {
    await emptyD1();
    await new D1Authority(db).currentVersion();
    vi.spyOn(Math, 'random').mockReturnValue(0);
    let losses = 3;
    const lucky = observed(() => (losses -= 1) >= 0);
    expect(await pushTo(lucky.proxy, 1)).toMatchObject({ appliedCount: 1, lastMutationId: 1 });
    expect(lucky.batches).toHaveLength(8);
    await expect(pushTo(observed(() => true).proxy, 2)).rejects.toMatchObject({
      status: 503,
      code: 'contention',
    });
    vi.restoreAllMocks();
    expect((await new D1Authority(db).pull('a', 0)).lastMutationId).toBe(1);
  });
});

describe('schema 2 databases', () => {
  it('migrate in place on Durable Object SQLite', () => {
    const { storage, db: raw } = createNodeSqlStorage();
    raw.exec(`CREATE TABLE sync_meta (id INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
      server_version INTEGER NOT NULL, authority_id TEXT NOT NULL,
      compacted_through INTEGER NOT NULL DEFAULT 0, purge_floor_json TEXT);
      INSERT INTO sync_meta VALUES (1, 2, 1, 'kept', 0, NULL)`);
    for (const stmt of V2) raw.exec(stmt);
    const authority = new SqliteAuthority(storage);
    expect(authority.authorityId()).toBe('kept');
    expect(authority.clientWatermark('a')).toBe(1);
    expect(summary(authority.pull('r', 0, 10, openTasks).records)).toEqual(['+t1']);
    // Opening it again finds nothing left to migrate.
    expect(new SqliteAuthority(storage).currentVersion()).toBe(1);
  });

  it('migrate once on D1 when several isolates open the database together', async () => {
    await emptyD1();
    await db.batch(
      [
        `CREATE TABLE sync_meta (id INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL,
           server_version INTEGER NOT NULL, authority_id TEXT NOT NULL,
           compacted_through INTEGER NOT NULL DEFAULT 0, purge_floor_json TEXT,
           commit_seq INTEGER NOT NULL DEFAULT 0)`,
        `INSERT INTO sync_meta VALUES (1, 2, 1, 'kept', 0, NULL, 4)`,
        ...V2,
      ].map((stmt) => db.prepare(stmt)),
    );
    const pages = await Promise.all(
      Array.from({ length: 4 }, () => new D1Authority(db).pull('r', 0, openTasks)),
    );
    for (const page of pages) {
      expect(summary(page.records)).toEqual(['+t1']);
      expect(page.authorityId).toBe('kept');
    }
  });
});

it('reads the bearer token from the header or the WebSocket subprotocol', () => {
  expect(bearerToken(new Headers({ authorization: 'Bearer abc' }))).toBe('abc');
  const offered = 'lumen-sync.v1, lumen-sync.bearer.xyz';
  expect(bearerToken(new Headers({ 'sec-websocket-protocol': offered }))).toBe('xyz');
  expect(bearerToken(new Headers())).toBeNull();
});
