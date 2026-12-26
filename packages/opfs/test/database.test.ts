import {
  applyReplicaChanges,
  type ReplicaChange,
  type ReplicaState,
  SyncEngine,
  syncOnce,
} from '@lumen-sync/core';
import init, { type Database } from '@sqlite.org/sqlite-wasm';
import { beforeAll, describe, expect, it } from 'vitest';
import { FakeAuthority } from '../../core/test/fake-authority.js';
import { REPLICA_SCHEMA_VERSION, ReplicaCorruptError, ReplicaDatabase } from '../src/index.js';

let openDb: () => Database;

beforeAll(async () => {
  const sqlite3 = await init();
  openDb = () => new sqlite3.oo1.DB(':memory:');
});

/** Order-insensitive form of a state, for comparisons. */
function normalized(state: ReplicaState | null) {
  if (!state) return null;
  return {
    ...state,
    rows: state.rows.toSorted((a, b) =>
      `${a.table}/${a.rowId}`.localeCompare(`${b.table}/${b.rowId}`),
    ),
  };
}

/** Drives a real engine through mutations, paged pulls, and both kinds of resync. */
async function scenario(onBatch: (changes: ReplicaChange[]) => void) {
  let batch: ReplicaChange[] = [];
  let lastSeq = 0;
  const engine = new SyncEngine('c1', 3);
  engine.persistTo(
    (change, seq) => {
      batch.push(change);
      lastSeq = seq;
    },
    { full: true },
  );
  // Like `PersistedReplica`: write, then let the engine push what became durable.
  const flush = () => {
    onBatch(batch);
    batch = [];
    engine.markDurable(lastSeq);
  };
  flush();

  const authority = new FakeAuthority('auth-1', 3);
  const other = new SyncEngine('other', 4);
  for (let i = 0; i < 8; i += 1) other.mutate('t', `r${i}`, { i, label: `row ${i}` });
  await syncOnce(other, authority);

  for (let i = 0; i < 5; i += 1) engine.mutate('t', `mine${i}`, { i });
  engine.mutate('u', 'x', { note: 'ünïcödé ✓', n: 1.5, flag: true, empty: null });
  flush();
  await syncOnce(engine, authority);
  flush();

  // Compacted while away, then a new authority with a watermark for this client.
  engine.mutate('t', 'r1', null);
  flush();
  other.mutate('t', 'r2', null);
  other.mutate('t', 'r3', { label: 'changed' });
  await syncOnce(other, authority);
  authority.compact();
  await syncOnce(engine, authority);
  flush();
  engine.mutate('t', 'late', { v: 1 });
  const replacement = new FakeAuthority('auth-2', 2);
  replacement.watermarks.set('c1', 40);
  await syncOnce(engine, replacement);
  flush();
  await syncOnce(engine, replacement);
  flush();
  expect(replacement.view('t').map((r) => r.id)).toContain('late');

  // A shape is saved as soon as it is set, and again with the base it selected.
  engine.setShape({ tables: [{ table: 't', where: [{ field: 'v', op: 'gte', value: 1 }] }] });
  flush();
  await syncOnce(engine, replacement);
  flush();
  expect(engine.queryTable('t').map((r) => r.id)).toEqual(['late']);
  return engine;
}

describe('ReplicaDatabase', () => {
  it('stores exactly what applyReplicaChanges describes, batch after batch', async () => {
    const replica = new ReplicaDatabase(openDb());
    let reference: ReplicaState | null = null;
    let batches = 0;
    const engine = await scenario((changes) => {
      replica.write(changes);
      reference = applyReplicaChanges(reference, changes);
      batches += 1;
      expect(normalized(replica.load())).toEqual(normalized(reference));
    });
    expect(batches).toBe(9);
    expect(engine.getStatus()).toMatchObject({ pendingCount: 0, resyncing: null });
    expect(normalized(replica.load())).toEqual(normalized(engine.exportState()));

    const restored = SyncEngine.restore(replica.load() ?? engine.exportState());
    expect(restored.queryTable('t')).toEqual(engine.queryTable('t'));
    expect(restored.queryTable('u')).toEqual(engine.queryTable('u'));
    expect(restored.authorityId).toBe('auth-2');
    replica.close();
  });

  it('migrates a version 1 replica, which synced every row', () => {
    const db = openDb();
    db.exec(`
      CREATE TABLE replica_meta (id INTEGER PRIMARY KEY CHECK (id = 1), client_id TEXT NOT NULL,
        authority_id TEXT, server_version INTEGER NOT NULL, compacted_through INTEGER NOT NULL,
        acked_mutation_id INTEGER NOT NULL, next_mutation_id INTEGER NOT NULL,
        clock_wall_ms INTEGER NOT NULL, clock_logical INTEGER NOT NULL, node_id INTEGER NOT NULL);
      INSERT INTO replica_meta VALUES (1, 'c1', 'auth-1', 7, 0, 2, 3, 50, 1, 9);
      CREATE TABLE replica_rows (table_name TEXT NOT NULL, row_id TEXT NOT NULL,
        data_json TEXT NOT NULL, PRIMARY KEY (table_name, row_id)) WITHOUT ROWID;
      INSERT INTO replica_rows VALUES ('t', 'a', '{"v":1}');
      CREATE TABLE replica_pending (mutation_id INTEGER PRIMARY KEY, mutation_json TEXT NOT NULL);
      PRAGMA user_version = 1;`);
    const replica = new ReplicaDatabase(db);
    expect(replica.load()).toMatchObject({
      clientId: 'c1',
      serverVersion: 7,
      rows: [{ table: 't', rowId: 'a', data: { v: 1 } }],
      shape: null,
      viewId: '',
    });
    expect(db.selectArrays('PRAGMA user_version')).toEqual([[REPLICA_SCHEMA_VERSION]]);
    replica.close();
  });

  it('writes a batch atomically: a failing change leaves the previous state', () => {
    const replica = new ReplicaDatabase(openDb());
    const engine = new SyncEngine('c1', 1);
    const changes: ReplicaChange[] = [];
    engine.persistTo((change) => changes.push(change), { full: true });
    engine.mutate('t', 'a', { v: 1 });
    replica.write(changes.splice(0));
    const before = replica.load();

    engine.mutate('t', 'b', { v: 2 });
    const [mutate] = changes.splice(0);
    if (!mutate) throw new Error('no change recorded');
    const poisoned = { kind: 'teleport' } as unknown as ReplicaChange;
    expect(() => replica.write([mutate, poisoned])).toThrow('unknown replica change');
    expect(replica.load()).toEqual(before);
  });

  it('starts empty, refuses changes before a first save, and refuses other schemas', () => {
    const fresh = new ReplicaDatabase(openDb());
    expect(fresh.load()).toBeNull();
    const engine = new SyncEngine('c1', 1);
    let mutate: ReplicaChange | null = null;
    engine.persistTo((change) => {
      mutate = change;
    });
    engine.mutate('t', 'a', { v: 1 });
    expect(() => fresh.write(mutate ? [mutate] : [])).toThrow('before the replica state was saved');

    const db = openDb();
    db.exec(`PRAGMA user_version = ${REPLICA_SCHEMA_VERSION + 1}`);
    expect(() => new ReplicaDatabase(db)).toThrow(ReplicaCorruptError);

    const corrupt = openDb();
    const replica = new ReplicaDatabase(corrupt);
    const saved: ReplicaChange[] = [];
    const other = new SyncEngine('c2', 1);
    other.persistTo((change) => saved.push(change), { full: true });
    other.mutate('t', 'a', { v: 1 });
    replica.write(saved);
    corrupt.exec("UPDATE replica_pending SET mutation_json = '{oops'");
    expect(() => replica.load()).toThrow(ReplicaCorruptError);
  });
});
