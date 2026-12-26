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
});

const V2 = [
  `CREATE TABLE client_watermarks (client_id TEXT PRIMARY KEY, last_mutation_id INTEGER NOT NULL)`,
  `INSERT INTO client_watermarks VALUES ('a', 1)`,
  `CREATE TABLE sync_rows (table_name TEXT NOT NULL, row_id TEXT NOT NULL,
     server_version INTEGER NOT NULL, deleted INTEGER NOT NULL, data_json TEXT NOT NULL,
     clocks_json TEXT NOT NULL, committed_ms INTEGER NOT NULL, PRIMARY KEY (table_name, row_id))`,
  `INSERT INTO sync_rows VALUES ('tasks', 't1', 1, 0, '{"done":false}',
     '{"fields":{"done":{"wallMs":1,"logical":0,"nodeId":1}},"upserted":{"wallMs":1,"logical":0,"nodeId":1}}', 1)`,
];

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
