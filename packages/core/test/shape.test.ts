import { readFileSync } from 'node:fs';
import { describe, expect, it, vi } from 'vitest';
import {
  MemoryReplicaStore,
  type MutationRejection,
  parseShape,
  PersistedReplica,
  type RowFields,
  type Shape,
  shapeMatches,
  SyncEngine,
  syncOnce,
} from '../src/index.js';
import { FakeAuthority } from './fake-authority.js';

const OPEN_TASKS: Shape = {
  tables: [{ table: 'tasks', where: [{ field: 'done', op: 'eq', value: false }] }],
};
const DONE_TASKS: Shape = {
  tables: [{ table: 'tasks', where: [{ field: 'done', op: 'eq', value: true }] }],
};

function ids(engine: SyncEngine, table = 'tasks'): string[] {
  return engine.queryTable(table).map((row) => row.id);
}

/** An authority with tasks t1 (open), t2 (done), t3 (open), and one label. */
async function seeded(pageSize = 100): Promise<{ authority: FakeAuthority; writer: SyncEngine }> {
  const authority = new FakeAuthority('auth-1', pageSize);
  const writer = new SyncEngine('writer', 9);
  writer.mutate('tasks', 't1', { done: false });
  writer.mutate('tasks', 't2', { done: true });
  writer.mutate('tasks', 't3', { done: false });
  writer.mutate('labels', 'l1', { name: 'bug' });
  await syncOnce(writer, authority);
  return { authority, writer };
}

describe('shapeMatches', () => {
  interface Case {
    readonly name: string;
    readonly field: string | null;
    readonly op: string | null;
    readonly value: unknown;
    readonly matches: readonly string[];
  }
  const cases = JSON.parse(
    readFileSync(new URL('../../../fixtures/shapes.json', import.meta.url), 'utf8'),
  ) as readonly Case[];
  // The same rows as `conditions_match_the_shared_fixture` in `lumen-sync-core`.
  const rows: Readonly<Record<string, RowFields>> = {
    a: { project: 'p1', rank: 1, done: true, note: 'x', id: 'z' },
    b: { project: 'p2', rank: 2.5, done: false, note: null },
    c: { project: '\uff5e', rank: '7' },
  };

  it.each(cases)('$name', ({ field, op, value, matches }) => {
    const where = field === null ? [] : [{ field, op, value }];
    const shape = parseShape({ tables: [{ table: 'tasks', where }] });
    const matched = Object.entries(rows).filter(([id, row]) =>
      shapeMatches(shape, 'tasks', id, row),
    );
    expect(matched.map(([id]) => id)).toEqual(matches);
    expect(shapeMatches(shape, 'other', 'a', rows['a'] ?? {})).toBe(false);
  });
});

describe('partial subscriptions', () => {
  it('syncs only the shape, and drops rows that leave it', async () => {
    const { authority, writer } = await seeded();
    const engine = new SyncEngine('c1', 1);
    engine.setShape(OPEN_TASKS);
    await syncOnce(engine, authority);
    expect(ids(engine)).toEqual(['t1', 't3']);
    expect(ids(engine, 'labels')).toEqual([]);

    writer.mutate('tasks', 't1', { done: true });
    writer.mutate('tasks', 't2', { done: false });
    await syncOnce(writer, authority);
    const round = await syncOnce(engine, authority);
    expect(ids(engine)).toEqual(['t2', 't3']);
    expect(round.resyncs).toBe(0);
  });

  it('keeps showing the old rows until the new shape is complete, and keeps the queue', async () => {
    const { authority } = await seeded(1);
    const engine = new SyncEngine('c1', 1);
    engine.setShape(OPEN_TASKS);
    await syncOnce(engine, authority);
    const seen: string[][] = [];
    engine.subscribe(() => seen.push(ids(engine)));

    engine.mutate('tasks', 'mine', { done: false });
    engine.setShape(DONE_TASKS);
    expect(engine.getStatus().resyncing).toBe('view');
    await syncOnce(engine, authority);
    expect(engine.getStatus()).toMatchObject({ resyncing: null, pendingCount: 0 });
    expect(ids(engine)).toEqual(['t2']);
    expect(new Set(seen.map((view) => view.join()))).toEqual(new Set(['mine,t1,t3', 't2']));
    expect(authority.view('tasks').map((row) => row.id)).toContain('mine');
    expect(engine.mutationEpoch).toBe(0);
  });

  it('ignores a shape that did not change', async () => {
    const { authority } = await seeded();
    const engine = new SyncEngine('c1', 1);
    engine.setShape(OPEN_TASKS);
    await syncOnce(engine, authority);
    engine.setShape(structuredClone(OPEN_TASKS));
    expect(engine.subscriptionEpoch).toBe(1);
    expect(engine.getStatus().resyncing).toBeNull();
  });

  it('discards a page that answers a shape replaced while it was in flight', async () => {
    const { authority } = await seeded();
    const engine = new SyncEngine('c1', 1);
    engine.setShape(OPEN_TASKS);
    await syncOnce(engine, authority);
    const pull = authority.pull.bind(authority);
    vi.spyOn(authority, 'pull').mockImplementationOnce((client, since, shape) => {
      engine.setShape(DONE_TASKS);
      return pull(client, since, shape);
    });
    await syncOnce(engine, authority);
    expect(ids(engine)).toEqual(['t2']);
  });

  it('rebuilds when the authority changes what the replica may read', async () => {
    const { authority } = await seeded();
    const engine = new SyncEngine('c1', 1);
    await syncOnce(engine, authority);
    expect(ids(engine)).toHaveLength(3);
    // As a policy would after a membership change: same replica, another view.
    const pull = authority.pull.bind(authority);
    vi.spyOn(authority, 'pull').mockImplementation(async (client, since) => ({
      ...(await pull(client, since, OPEN_TASKS)),
      viewId: 'fewer-permissions',
    }));
    const round = await syncOnce(engine, authority);
    expect(round.resyncs).toBe(1);
    expect(ids(engine)).toEqual(['t1', 't3']);
  });

  it('remembers its shape, and rebuilds after a restart in the middle of a change', async () => {
    const { authority } = await seeded();
    const store = new MemoryReplicaStore();
    const first = await PersistedReplica.open(store, { createClientId: () => 'c1', nodeId: 1 });
    first.engine.setShape(OPEN_TASKS);
    await first.flush();
    await syncOnce(first.engine, authority);
    first.engine.setShape(DONE_TASKS);
    await first.close();

    const second = await PersistedReplica.open(store);
    expect(second.engine.shape).toEqual(DONE_TASKS);
    expect(ids(second.engine)).toEqual(['t1', 't3']);
    const round = await syncOnce(second.engine, authority);
    expect(round.resyncs).toBe(1);
    expect(ids(second.engine)).toEqual(['t2']);
    await second.close();
  });

  it('renumbers its queue when the authority is replaced during a shape change', async () => {
    const { authority } = await seeded();
    const engine = new SyncEngine('c1', 1);
    engine.mutate('tasks', 'old', { done: false });
    await syncOnce(engine, authority);
    engine.mutate('tasks', 'queued', { done: false });
    engine.setShape(OPEN_TASKS);

    const replacement = new FakeAuthority('auth-2');
    await syncOnce(engine, replacement);
    expect(replacement.watermarks.get('c1')).toBe(1);
    expect(ids(engine)).toEqual(['queued']);
    expect(engine.getStatus()).toMatchObject({ pendingCount: 0, resyncing: null });
  });
});

describe('rejected mutations', () => {
  it('roll back on the next rebase without holding up the writes behind them', async () => {
    const { authority } = await seeded();
    authority.refuse = (m) => (m.rowId === 't2' ? 'not yours' : null);
    const engine = new SyncEngine('c1', 1);
    await syncOnce(engine, authority);
    const rejected: MutationRejection[] = [];
    const stop = engine.onRejected((rejection) => rejected.push(rejection));

    engine.mutate('tasks', 't1', { done: true });
    engine.mutate('tasks', 't2', { done: false, title: 'stolen' });
    engine.mutate('tasks', 't2', null);
    engine.mutate('tasks', 't4', { done: false });
    expect(ids(engine)).toEqual(['t1', 't3', 't4']);

    const { receipt } = await syncOnce(engine, authority);
    expect(receipt?.rejections).toHaveLength(2);
    expect(rejected.map((r) => [r.mutationId, r.rowId, r.reason])).toEqual([
      [2, 't2', 'not yours'],
      [3, 't2', 'not yours'],
    ]);
    expect(engine.getStatus().pendingCount).toBe(0);
    expect(engine.queryTable('tasks')).toEqual([
      { id: 't1', done: true },
      { id: 't2', done: true },
      { id: 't3', done: false },
      { id: 't4', done: false },
    ]);

    // A retry reports them again, but listeners hear of each once.
    engine.reportRejections(receipt?.rejections ?? []);
    expect(rejected).toHaveLength(2);
    stop();
  });
});
