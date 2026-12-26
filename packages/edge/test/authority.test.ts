import {
  type HlcTimestamp,
  MAX_HLC_LOGICAL,
  type PendingMutation,
  type RowFields,
  type Shape,
} from '@lumen-sync/core';
import { afterAll, beforeAll, describe, expect, it, vi } from 'vitest';
import { pullQuery, SCHEMA_VERSION, type SharedPages, SqliteAuthority } from '../src/authority.js';
import {
  authorized,
  corsAllowOrigin,
  originAllowed,
  resolveConfig,
  validateConfig,
} from '../src/config.js';
import { D1Authority } from '../src/d1.js';
import { EdgeAuthorityError } from '../src/errors.js';
import { ANONYMOUS } from '../src/policy.js';
import { type RunningEdgeHost, startEdgeMiniflare } from './bundle.js';
import { createNodeSqlStorage } from './node-storage.js';

const NOW = 1_000_000;

function hlc(wallMs: number, logical = 0, nodeId = 2): HlcTimestamp {
  return { wallMs, logical, nodeId };
}

function mutation(
  clientId: string,
  mutationId: number,
  rowId: string,
  timestamp: HlcTimestamp,
  patch: RowFields | null,
  table = 'tasks',
): PendingMutation {
  return { clientId, mutationId, table, rowId, hlc: timestamp, patch };
}

function rng(seed: number): (n: number) => number {
  let state = seed >>> 0 || 1;
  return (n) => {
    state ^= state << 13;
    state >>>= 0;
    state ^= state >>> 17;
    state ^= state << 5;
    state >>>= 0;
    return state % n;
  };
}

function authoritySnapshot(auth: SqliteAuthority) {
  return auth
    .pull('observer', 0, 10_000)
    .records.map(({ table, rowId, deleted, data, hlc: rowClock }) => ({
      table,
      rowId,
      deleted,
      data,
      hlc: rowClock,
    }))
    .toSorted((x, y) => x.rowId.localeCompare(y.rowId));
}

describe('SqliteAuthority (DO SQLite semantics)', () => {
  it('converges identically regardless of arrival order across multiple seeds', () => {
    for (const seed of [1, 42, 0x5eed]) {
      const next = rng(seed);
      const clientA: PendingMutation[] = [];
      const clientB: PendingMutation[] = [];
      let clockA = NOW;
      let clockB = NOW;

      for (let i = 0; i < 250; i += 1) {
        const isA = next(2) === 0;
        const list = isA ? clientA : clientB;
        const id = list.length + 1;
        const rowId = `r${next(12)}`;
        if (isA) clockA += next(3);
        else clockB += next(3);
        const wallMs = isA ? clockA : clockB;
        const ts = hlc(wallMs, next(4), isA ? 11 : 22);
        const patch: RowFields | null =
          next(6) === 0
            ? null
            : {
                [['title', 'done', 'rank'][next(3)] ?? 'title']: i % 2 === 0 ? i : `v-${i}`,
                by: isA ? 'a' : 'b',
              };
        list.push(mutation(isA ? 'a' : 'b', id, rowId, ts, patch));
      }

      // Order 1: all A then all B.
      const auth1 = new SqliteAuthority(createNodeSqlStorage().storage);
      auth1.applyPush('a', clientA, null, NOW + 5_000);
      auth1.applyPush('b', clientB, null, NOW + 5_000);

      // Order 2: all B then all A.
      const auth2 = new SqliteAuthority(createNodeSqlStorage().storage);
      auth2.applyPush('b', clientB, null, NOW + 5_000);
      auth2.applyPush('a', clientA, null, NOW + 5_000);

      // Order 3: interleaved single-mutation batches.
      const auth3 = new SqliteAuthority(createNodeSqlStorage().storage);
      let ia = 0;
      let ib = 0;
      while (ia < clientA.length || ib < clientB.length) {
        if (ia < clientA.length) {
          auth3.applyPush('a', [clientA[ia]!], null, NOW + 5_000);
          ia += 1;
        }
        if (ib < clientB.length) {
          auth3.applyPush('b', [clientB[ib]!], null, NOW + 5_000);
          ib += 1;
        }
      }

      const s1 = authoritySnapshot(auth1);
      expect(authoritySnapshot(auth2)).toEqual(s1);
      expect(authoritySnapshot(auth3)).toEqual(s1);
    }
  });

  it('rejects drift and mutation gaps with full transaction and clock rollback', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage, { maxDriftMs: 5_000 });

    // Mutation gap rolls back an earlier valid mutation in the same batch.
    expect(() =>
      auth.applyPush(
        'c1',
        [
          mutation('c1', 1, 'r1', hlc(NOW), { a: 1 }),
          mutation('c1', 3, 'r2', hlc(NOW + 1), { a: 2 }),
        ],
        null,
        NOW,
      ),
    ).toThrow(EdgeAuthorityError);
    expect(auth.currentVersion()).toBe(0);
    expect(auth.clientWatermark('c1')).toBe(0);

    // Drift exceeded rejects without touching state.
    expect(() =>
      auth.applyPush('c1', [mutation('c1', 1, 'r1', hlc(NOW + 60_000), { a: 1 })], null, NOW),
    ).toThrowError(expect.objectContaining({ status: 422, code: 'clock_drift_exceeded' }));
    expect(auth.currentVersion()).toBe(0);

    // Subsequent valid push still succeeds (clock was not poisoned).
    const ok = auth.applyPush('c1', [mutation('c1', 1, 'r1', hlc(NOW), { a: 1 })], null, NOW);
    expect(ok).toEqual({
      serverVersion: 1,
      lastMutationId: 1,
      appliedCount: 1,
      deduplicatedCount: 0,
      rejections: [],
    });
  });

  it('consumes and reports mutations it cannot store, and applies the ones behind them', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage, {
      limits: { maxMutations: 10, maxFieldsPerPatch: 2, maxIdentifierBytes: 6, maxValueBytes: 5 },
    });
    const nested = { a: { deep: 1 } } as unknown as RowFields;
    const push = [
      mutation('c1', 1, 'r1', hlc(NOW), { a: '123456' }),
      mutation('c1', 2, 'r1', hlc(NOW), { a: 1, b: 2, c: 3 }),
      mutation('c1', 3, 'r1', hlc(NOW), { '한글!': 1 }),
      mutation('c1', 4, 'x'.repeat(5_000), hlc(NOW), null),
      mutation('c1', 5, 'r1', hlc(NOW), nested),
      mutation('c1', 6, 'r1', hlc(NOW), { a: 'ok' }),
    ];
    const receipt = auth.applyPush('c1', push, null, NOW);
    expect(receipt).toMatchObject({ appliedCount: 1, lastMutationId: 6, serverVersion: 1 });
    expect(receipt.rejections.map((r) => r.mutationId)).toEqual([1, 2, 3, 4, 5]);
    expect(receipt.rejections[0]?.reason).toBe(
      'invalid mutation: field `a` is longer than 5 bytes',
    );
    expect(receipt.rejections[3]?.rowId).toHaveLength(512);
    expect(auth.applyPush('c1', push, null, NOW).rejections).toEqual(receipt.rejections);
    expect(auth.pull('c1', 0, 10).records.map((r) => r.data)).toEqual([{ a: 'ok' }]);
  });

  it('ends a page early once it holds enough bytes', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage, { maxPullBytes: 1_000 });
    const push = [300, 300, 300, 5_000, 10, 10].map((size, i) =>
      mutation('c1', i + 1, `r${i + 1}`, hlc(NOW), { v: 'x'.repeat(size) }),
    );
    auth.applyPush('c1', push, null, NOW);
    const collect = (since: number): number[] => {
      const page = auth.pull('c1', since, 100);
      const rest = page.hasMore === true ? collect(page.serverVersion) : [];
      return [page.records.length, ...rest];
    };
    // A row larger than a page still gets one of its own.
    expect(collect(0)).toEqual([2, 1, 1, 2]);
  });

  it('is not blocked by a client whose clock has a full counter at the drift bound', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage, { maxDriftMs: 5_000 });
    const full = hlc(NOW + 5_000, MAX_HLC_LOGICAL, 9);
    auth.applyPush('c1', [mutation('c1', 1, 'r1', full, { a: 1 })], null, NOW);
    for (const id of [1, 2, 3]) {
      auth.applyPush('c2', [mutation('c2', id, 'r2', hlc(NOW), { a: id })], null, NOW);
    }
    expect(auth.clientWatermark('c2')).toBe(3);
  });

  it('enforces UTF-8 byte push limits and authority identity checks', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage, {
      limits: {
        maxMutations: 2,
        maxFieldsPerPatch: 2,
        maxIdentifierBytes: 6,
        maxValueBytes: 5,
      },
    });

    // Multi-byte UTF-8: '한글' is 6 bytes (ok), '한글!' is 7 bytes (over 6-byte limit).
    expect(() =>
      auth.applyPush('한글!', [mutation('한글!', 1, 'r1', hlc(NOW), { a: 1 })], null, NOW),
    ).toThrowError(expect.objectContaining({ status: 413, code: 'limit_exceeded' }));

    const batch = [1, 2, 3].map((id) => mutation('c1', id, 'r1', hlc(NOW), { a: id }));
    expect(() => auth.applyPush('c1', batch, null, NOW)).toThrowError(
      expect.objectContaining({ status: 413, code: 'limit_exceeded' }),
    );

    // Authority mismatch rejected before touching storage.
    expect(() =>
      auth.applyPush('c1', [mutation('c1', 1, 'r1', hlc(NOW), { a: 'ok' })], 'wrong-id', NOW),
    ).toThrowError(expect.objectContaining({ status: 409, code: 'authority_mismatch' }));

    // Rotate authority id.
    const before = auth.authorityId();
    const after = auth.rotateAuthorityId();
    expect(before).toMatch(/^[0-9a-f]{32}$/);
    expect(after).toMatch(/^[0-9a-f]{32}$/);
    expect(after).not.toBe(before);
  });

  it('compacts tombstones, raises compactedThrough, and blocks stale upserts via purgeFloor', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage);

    auth.applyPush(
      'c1',
      [
        mutation('c1', 1, 'r1', hlc(1_000, 0, 2), { title: 'alive' }),
        mutation('c1', 2, 'r2', hlc(1_001, 0, 2), { title: 'doomed' }),
        mutation('c1', 3, 'r2', hlc(1_005, 0, 2), null),
      ],
      null,
      2_000,
    );
    expect(auth.oldestTombstoneMs()).toBe(2_000);

    const compacted = auth.compactTombstones(2_500);
    expect(compacted.purged).toBe(1);
    expect(compacted.compactedThrough).toBe(3);
    expect(compacted.purgeFloor).toEqual(hlc(1_005, 0, 2));
    expect(auth.oldestTombstoneMs()).toBeNull();

    // An upsert older than the purge floor on an absent row is ignored (no version bump),
    // while its mutation id is still accepted.
    const stale = auth.applyPush(
      'c2',
      [mutation('c2', 1, 'r2', hlc(1_002, 0, 3), { title: 'zombie' })],
      null,
      3_000,
    );
    expect(stale).toEqual({
      serverVersion: 3,
      lastMutationId: 1,
      appliedCount: 1,
      deduplicatedCount: 0,
      rejections: [],
    });

    // An upsert newer than the purge floor recreates the row cleanly.
    const fresh = auth.applyPush(
      'c2',
      [mutation('c2', 2, 'r2', hlc(2_000, 0, 3), { title: 'reborn' })],
      null,
      3_000,
    );
    expect(fresh.serverVersion).toBe(4);
    const page = auth.pull('c2', 0, 10);
    expect(page.compactedThrough).toBe(3);
    expect(page.records.map((r) => r.rowId)).toEqual(['r1', 'r2']);
  });

  it('refuses unsupported schema versions', () => {
    const { storage, db } = createNodeSqlStorage();
    db.exec(
      `CREATE TABLE sync_meta (
        id INTEGER PRIMARY KEY, schema_version INTEGER NOT NULL, server_version INTEGER NOT NULL,
        authority_id TEXT NOT NULL, compacted_through INTEGER NOT NULL, purge_floor_json TEXT
      );
      INSERT INTO sync_meta VALUES (1, ${SCHEMA_VERSION + 99}, 0, 'abc', 0, NULL);`,
    );
    expect(() => new SqliteAuthority(storage)).toThrowError(
      expect.objectContaining({ status: 500, code: 'unsupported_schema' }),
    );
  });
});

describe('EdgeConfig validation and guards', () => {
  it('validates CORS origins, bearer tokens, and header guards', () => {
    const config = resolveConfig({
      LUMEN_SYNC_AUTH_TOKEN: 's3cret-token-0123456789',
      LUMEN_SYNC_CORS_ORIGINS: 'https://app.example, http://localhost:5173',
    });
    expect(config.corsOrigins).toEqual(['https://app.example', 'http://localhost:5173']);

    expect(originAllowed(new Headers(), config)).toBe(true);
    expect(originAllowed(new Headers({ origin: 'https://app.example' }), config)).toBe(true);
    expect(
      originAllowed(
        new Headers({ origin: 'http://127.0.0.1:4480', host: '127.0.0.1:4480' }),
        config,
      ),
    ).toBe(true);
    expect(
      originAllowed(
        new Headers({ origin: 'https://evil.example', host: '127.0.0.1:4480' }),
        config,
      ),
    ).toBe(false);
    expect(corsAllowOrigin(new Headers({ origin: 'https://app.example' }), config)).toBe(
      'https://app.example',
    );
    expect(
      corsAllowOrigin(
        new Headers({ origin: 'http://127.0.0.1:4480', host: '127.0.0.1:4480' }),
        config,
      ),
    ).toBeNull();

    expect(authorized(new Headers(), config)).toBe(false);
    expect(
      authorized(new Headers({ authorization: 'Bearer s3cret-token-0123456789' }), config),
    ).toBe(true);
    expect(
      authorized(
        new Headers({
          'sec-websocket-protocol': 'lumen-sync.v1, lumen-sync.bearer.s3cret-token-0123456789',
        }),
        config,
      ),
    ).toBe(true);

    expect(() => validateConfig({ ...config, authToken: 'short' })).toThrow(RangeError);
    expect(() => validateConfig({ ...config, corsOrigins: ['https://app.example/path'] })).toThrow(
      RangeError,
    );
  });
});

function shapeOf(count: number): Shape {
  return { tables: Array.from({ length: count }, (_, i) => ({ table: `t${i}`, where: [] })) };
}

describe('pull queries', () => {
  it.each([
    [1, 'idx_sync_rows_table', false],
    [5, 'idx_sync_rows_table', true],
    // More than the runtime merges, and more than it takes parameters for.
    [6, 'idx_sync_rows_version', false],
    [200, 'idx_sync_rows_version', false],
  ])('read %i tables through %s without sorting', (count, index, merged) => {
    const { storage, db } = createNodeSqlStorage();
    expect(new SqliteAuthority(storage).currentVersion()).toBe(0);
    for (const since of [0, 7]) {
      const { sql, params } = pullQuery(since, since, shapeOf(count), 10);
      expect(params.length).toBeLessThanOrEqual(100);
      const steps = db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params);
      const plan = steps.map((step) => String(step['detail']));
      const reads = plan.filter((step) => step.includes('sync_rows'));
      expect(reads).toHaveLength(merged ? count : 1);
      for (const step of reads) expect(step).toContain(`USING INDEX ${index}`);
      expect(plan.join()).not.toContain('TEMP B-TREE');
    }
  });

  it('are shared by peers that see the same rows, but not their watermarks', () => {
    const { storage } = createNodeSqlStorage();
    const auth = new SqliteAuthority(storage);
    auth.applyPush('a', [mutation('a', 1, 'r1', hlc(1_000, 0, 2), { v: 1 })], null, 2_000);
    const iterate = vi.spyOn(storage, 'iterate');
    const shared: SharedPages = new Map();
    const pull = (client: string, since: number, shape: Shape | null = null) =>
      auth.pull(client, since, 10, shape, ANONYMOUS, 2_000, shared);
    const own = pull('a', 0);
    const peer = pull('b', 0);
    expect(iterate).toHaveBeenCalledOnce();
    expect([own.lastMutationId, peer.lastMutationId]).toEqual([1, 0]);
    expect(peer.records).toEqual(own.records);
    expect(peer).toEqual(auth.pull('b', 0, 10, null, ANONYMOUS, 2_000));

    expect(pull('b', 1).records).toEqual([]);
    expect(pull('b', 0, shapeOf(1)).records).toEqual([]);
  });
});

describe('D1Authority (Miniflare D1)', () => {
  let host: RunningEdgeHost;

  beforeAll(async () => {
    host = await startEdgeMiniflare({ durableObject: false, d1: true });
  });

  afterAll(async () => {
    await host?.stop();
  });

  it('commits atomically, handles concurrent CAS retries, compacts tombstones, and paginates', async () => {
    const db = await host.mf.getD1Database('DB');
    const auth = new D1Authority(db, { maxPullRecords: 2 });

    // Concurrent pushes from 4 independent clients exercise D1's commit_seq CAS rollback & retry.
    const clients = ['d1-a', 'd1-b', 'd1-c', 'd1-d'];
    const receipts = await Promise.all(
      clients.map((client, idx) =>
        auth.push(
          client,
          [
            mutation(client, 1, `${client}-1`, hlc(NOW + idx, 0, idx + 1), { v: 1 }),
            mutation(client, 2, `${client}-2`, hlc(NOW + idx + 10, 0, idx + 1), { v: 2 }),
          ],
          null,
          NOW + 100,
        ),
      ),
    );
    for (const receipt of receipts) {
      expect(receipt.appliedCount).toBe(2);
      expect(receipt.lastMutationId).toBe(2);
    }
    expect(await auth.currentVersion()).toBe(8);

    // Paging.
    const page1 = await auth.pull('d1-a', 0);
    expect(page1.records).toHaveLength(2);
    expect(page1.hasMore).toBe(true);
    const page4 = await auth.pull('d1-a', 6);
    expect(page4.records).toHaveLength(2);
    expect(page4.hasMore).toBe(false);
    expect(page4.lastMutationId).toBe(2);

    // Delete + compact tombstones.
    await auth.push(
      'd1-a',
      [mutation('d1-a', 3, 'd1-a-1', hlc(NOW + 200, 0, 1), null)],
      null,
      NOW + 200,
    );
    const compacted = await auth.compactTombstones(NOW + 300);
    expect(compacted.purged).toBe(1);
    expect(compacted.compactedThrough).toBe(9);

    // Authority rotation.
    const oldId = await auth.authorityId();
    const newId = await auth.rotateAuthorityId();
    expect(newId).not.toBe(oldId);
    await expect(
      auth.push(
        'd1-a',
        [mutation('d1-a', 4, 'x', hlc(NOW + 400, 0, 1), { v: 1 })],
        oldId,
        NOW + 400,
      ),
    ).rejects.toMatchObject({ status: 409, code: 'authority_mismatch' });
  });
});
