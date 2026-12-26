import { afterEach, describe, expect, it, vi } from 'vitest';
import {
  MemoryReplicaStore,
  PersistedReplica,
  type ReplicaChange,
  type ReplicaState,
  SyncEngine,
  syncOnce,
  type SyncTransport,
} from '../src/index.js';
import { FakeAuthority } from './fake-authority.js';

const ids = (engine: SyncEngine) => engine.pendingMutations().map((m) => m.mutationId);
const rowIds = (engine: SyncEngine, table = 't') => engine.queryTable(table).map((r) => r.id);

afterEach(() => {
  vi.useRealTimers();
});

describe('SyncEngine replica state', () => {
  it('exports and restores the whole replica, resuming its clock and mutation ids', async () => {
    const authority = new FakeAuthority('auth-1');
    const engine = new SyncEngine('c1', 42);
    engine.mutate('t', 'a', { v: 1 }, 5_000);
    await syncOnce(engine, authority, () => 5_001);
    engine.mutate('t', 'b', { v: 2 }, 5_002);
    engine.mutate('t', 'b', { w: 3 }, 5_002);

    const state = engine.exportState();
    expect(state).toMatchObject({
      clientId: 'c1',
      authorityId: 'auth-1',
      serverVersion: 1,
      ackedMutationId: 1,
      nextMutationId: 4,
      clock: { wallMs: 5_002, logical: 1, nodeId: 42 },
      rows: [{ table: 't', rowId: 'a', data: { v: 1 } }],
    });
    const restored = SyncEngine.restore(structuredClone(state));
    expect(restored.queryTable('t')).toEqual(engine.queryTable('t'));
    // Everything but the runtime lag metric survives.
    expect(restored.getStatus()).toEqual({ ...engine.getStatus(), lastRebaseLagMs: 0 });
    expect(restored.authorityId).toBe('auth-1');
    // The clock never reissues a timestamp, even if the wall clock went backwards.
    const next = restored.mutate('t', 'c', { v: 4 }, 1_000);
    expect(next.mutationId).toBe(4);
    expect(next.hlc).toEqual({ wallMs: 5_002, logical: 2, nodeId: 42 });
  });

  it('refuses saved state whose pending queue does not continue the watermark', () => {
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'a', { v: 1 });
    engine.mutate('t', 'b', { v: 1 });
    const state = engine.exportState();
    const broken: ReplicaState = { ...state, pending: state.pending.slice(1) };
    expect(() => SyncEngine.restore(broken)).toThrow(/pending mutation 2, expected 1/);
    expect(() => SyncEngine.restore({ ...state, nextMutationId: 9 })).toThrow(/nextMutationId/);
  });

  it('records every durable change and pushes only what the store confirmed', () => {
    const engine = new SyncEngine('c1', 1);
    const changes: [ReplicaChange, number][] = [];
    const detach = engine.persistTo((change, seq) => changes.push([change, seq]), { full: true });
    expect(changes.map(([c, seq]) => [c.kind, seq])).toEqual([['replace', 1]]);

    engine.mutate('t', 'a', { v: 1 }, 10);
    engine.mutate('t', 'b', { v: 1 }, 11);
    expect(engine.pushableMutations()).toEqual([]);
    engine.markDurable(2);
    expect(engine.pushableMutations().map((m) => m.mutationId)).toEqual([1]);
    engine.markDurable(3);
    expect(engine.pushableMutations().map((m) => m.mutationId)).toEqual([1, 2]);

    engine.rebase(
      {
        serverVersion: 3,
        lastMutationId: 1,
        authorityId: 'auth-1',
        records: [
          {
            serverVersion: 2,
            table: 't',
            rowId: 'gone',
            hlc: { wallMs: 9, logical: 0, nodeId: 2 },
            deleted: true,
            data: {},
          },
          {
            serverVersion: 3,
            table: 't',
            rowId: 'a',
            hlc: { wallMs: 10, logical: 0, nodeId: 1 },
            deleted: false,
            data: { v: 1 },
          },
        ],
      },
      12,
    );
    const [rebase, seq] = changes.at(-1) ?? [];
    expect(seq).toBe(4);
    expect(rebase).toEqual({
      kind: 'rebase',
      upserts: [{ table: 't', rowId: 'a', data: { v: 1 } }],
      deletes: [{ table: 't', rowId: 'gone' }],
      retiredThrough: 1,
      meta: {
        authorityId: 'auth-1',
        serverVersion: 3,
        compactedThrough: 0,
        ackedMutationId: 1,
        nextMutationId: 3,
        // Both records' clocks were observed at t=12.
        clock: { wallMs: 12, logical: 1, nodeId: 1 },
        shape: null,
        viewId: '',
      },
    });

    detach();
    engine.mutate('t', 'c', { v: 1 });
    expect(changes).toHaveLength(4);
    expect(engine.pushableMutations().map((m) => m.mutationId)).toEqual([2, 3]);
  });

  it('only rebuilds for a horizon it has not seen yet', () => {
    const engine = new SyncEngine('c1', 1);
    const bundle = { lastMutationId: 0, records: [], authorityId: 'auth-1' };
    expect(engine.rebase({ ...bundle, serverVersion: 5, compactedThrough: 3 })).toBe('applied');
    // At or past the horizon: nothing it holds can be missing a purged delete.
    expect(engine.rebase({ ...bundle, serverVersion: 6, compactedThrough: 5 })).toBe('applied');
    expect(engine.rebase({ ...bundle, serverVersion: 9, compactedThrough: 8 })).toBe('resync');
    expect(engine.getStatus().resyncing).toBe('compacted');
    expect(engine.pullCursor()).toBe(0);
    expect(engine.rebase({ ...bundle, serverVersion: 9, compactedThrough: 8 })).toBe('applied');
    expect(engine.getStatus()).toMatchObject({ resyncing: null, serverVersion: 9 });
    // Seen it: a later page from a lower cursor with the same horizon is fine.
    expect(engine.rebase({ ...bundle, serverVersion: 10, compactedThrough: 8 })).toBe('applied');
  });

  it('does not take a late answer to an older request for the rebuilt base', async () => {
    const authority = new FakeAuthority('auth-1');
    const writer = new SyncEngine('writer', 9);
    for (let i = 0; i < 5; i += 1) writer.mutate('t', `r${i}`, { i });
    await syncOnce(writer, authority);

    // Two rounds of one replica overlap after a compaction. Both ask from its old version, and
    // the second answer arrives while the first has already started over from 0.
    const engine = new SyncEngine('c1', 1);
    await syncOnce(engine, authority);
    writer.mutate('t', 'gone', { i: 5 });
    writer.mutate('t', 'gone', null);
    await syncOnce(writer, authority);
    authority.compact(authority.tick + 1);
    expect(authority.compactedThrough).toBe(7);
    const delays = [30, 5, 60];
    const slow: SyncTransport = {
      push: () => Promise.reject(new Error('must not push')),
      pull: async (clientId, since) => {
        const page = await authority.pull(clientId, since);
        const delay = delays.shift() ?? 0;
        await new Promise((resolve) => {
          setTimeout(resolve, delay);
        });
        return page;
      },
    };
    await Promise.all([syncOnce(engine, slow), syncOnce(engine, slow)]);
    expect(engine.queryTable('t')).toEqual(authority.view('t'));
    expect(engine.queryTable('t')).toHaveLength(5);
    expect(engine.getStatus()).toMatchObject({ resyncing: null, serverVersion: 7 });
  });

  it('calls a page stale only when rows are missing before it', () => {
    const engine = new SyncEngine('c1', 1);
    const bundle = { lastMutationId: 0, records: [], authorityId: 'auth-1' };
    expect(engine.rebase({ ...bundle, serverVersion: 4, sinceVersion: 0 })).toBe('applied');
    expect(engine.rebase({ ...bundle, serverVersion: 6, sinceVersion: 2 })).toBe('applied');
    expect(engine.rebase({ ...bundle, serverVersion: 9, sinceVersion: 7 })).toBe('stale');
    expect(engine.getStatus().serverVersion).toBe(6);
  });

  it('restamps a fast clock’s queue in order, and saves it before pushing', async () => {
    const HOUR = 3_600_000;
    const store = new MemoryReplicaStore();
    const replica = await PersistedReplica.open(store, { nodeId: 5 });
    const { engine } = replica;
    for (let i = 0; i < 3; i += 1) engine.mutate('t', 'a', { i }, 10_000 + HOUR + i);
    await replica.flush();
    const clock = { nowMs: 10_000, maxDriftMs: 60_000 };
    engine.rebase({ serverVersion: 1, lastMutationId: 0, records: [], clock }, 10_000 + HOUR);
    expect(engine.clockSkewMs).toBe(HOUR);
    const restamped = [1, 2, 3].map((logical) => ({ wallMs: 70_000, logical, nodeId: 5 }));
    expect(engine.pendingMutations().map((m) => m.hlc)).toEqual(restamped);
    expect(engine.pushableMutations()).toEqual([]);
    await replica.flush();
    expect(engine.pushableMutations()).toHaveLength(3);
    expect(store.peek()?.pending.map((m) => m.hlc)).toEqual(restamped);

    // Later writes follow the authority's time, behind the restamped ones.
    expect(engine.mutate('t', 'a', { i: 3 }, 10_005 + HOUR).hlc).toMatchObject({
      wallMs: 70_000,
      logical: 4,
    });
    expect(engine.mutate('t', 'a', { i: 4 }, 90_000 + HOUR).hlc).toMatchObject({
      wallMs: 90_000,
      logical: 0,
    });
    // What the authority tolerates, network delay included, is left alone.
    engine.rebase({ serverVersion: 1, lastMutationId: 0, records: [], clock }, 40_000);
    expect(engine.clockSkewMs).toBe(0);
  });

  it('never downgrades an authority resync and keeps pushes stopped until it completes', () => {
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'a', { v: 1 });
    engine.beginResync('authority');
    engine.beginResync('compacted');
    expect(engine.getStatus().resyncing).toBe('authority');
    expect(engine.pushableMutations()).toEqual([]);
    const epoch = engine.mutationEpoch;
    engine.rebase({ serverVersion: 0, lastMutationId: 4, records: [], authorityId: 'auth-9' });
    expect(ids(engine)).toEqual([5]);
    expect(engine.mutationEpoch).toBe(epoch + 1);
    expect(engine.pushableMutations().map((m) => m.mutationId)).toEqual([5]);
    expect(engine.mutate('t', 'b', { v: 2 }).mutationId).toBe(6);
  });
});

describe('PersistedReplica', () => {
  it('creates, saves, and restores a replica with its base and pending queue', async () => {
    const store = new MemoryReplicaStore();
    const authority = new FakeAuthority('auth-1');
    const first = await PersistedReplica.open(store, {
      createClientId: () => 'device-1',
      nodeId: 77,
    });
    expect(first.restored).toBe(false);
    first.engine.mutate('t', 'a', { v: 1 });
    first.engine.mutate('t', 'b', { v: 1 });
    await first.flush();
    await syncOnce(first.engine, authority);
    first.engine.mutate('t', 'c', { v: 3 });
    first.engine.mutate('t', 'a', null);
    await first.close();

    const second = await PersistedReplica.open(store, { createClientId: () => 'unused' });
    expect(second.restored).toBe(true);
    expect(second.engine.clientId).toBe('device-1');
    expect(second.engine.queryTable('t')).toEqual(first.engine.queryTable('t'));
    expect(ids(second.engine)).toEqual([3, 4]);
    expect(second.engine.getStatus()).toEqual({
      ...first.engine.getStatus(),
      lastRebaseLagMs: 0,
    });
    // Restored mutations were durable already, so they push at once.
    expect(second.engine.pushableMutations().map((m) => m.mutationId)).toEqual([3, 4]);
    await syncOnce(second.engine, authority);
    expect(authority.view('t')).toEqual([
      { id: 'b', v: 1 },
      { id: 'c', v: 3 },
    ]);
    expect(store.peek()).toMatchObject({ pending: [], ackedMutationId: 4, serverVersion: 4 });
  });

  it('saves a burst of mutations in one write', async () => {
    const store = new MemoryReplicaStore();
    const replica = await PersistedReplica.open(store);
    await replica.flush();
    const before = store.writes;
    for (let i = 0; i < 5_000; i += 1) replica.engine.mutate('t', `r${i}`, { i });
    await replica.flush();
    expect(store.writes).toBe(before + 1);
    expect(store.peek()?.pending).toHaveLength(5_000);
    expect(replica.engine.pushableMutations()).toHaveLength(5_000);
  });

  it('retries a failed write as one full rewrite and holds pushes until it lands', async () => {
    vi.useFakeTimers();
    const store = new MemoryReplicaStore();
    const replica = await PersistedReplica.open(store, { retryMs: 500 });
    await replica.flush();
    store.failNextWrite = new Error('quota exceeded');
    replica.engine.mutate('t', 'a', { v: 1 });
    await expect(replica.flush()).rejects.toThrow('quota exceeded');
    expect(replica.lastError).toBeInstanceOf(Error);
    expect(replica.engine.pushableMutations()).toEqual([]);
    replica.engine.mutate('t', 'b', { v: 2 });

    const flushed = replica.flush();
    await vi.advanceTimersByTimeAsync(500);
    await flushed;
    expect(replica.lastError).toBeNull();
    expect(store.peek()?.pending.map((m) => m.mutationId)).toEqual([1, 2]);
    expect(replica.engine.pushableMutations().map((m) => m.mutationId)).toEqual([1, 2]);
  });

  it('reports a store that cannot save, and retries it less and less often', async () => {
    vi.useFakeTimers();
    const store = new MemoryReplicaStore();
    const replica = await PersistedReplica.open(store, { retryMs: 1_000 });
    await replica.flush();
    const write = vi.spyOn(store, 'write').mockRejectedValue(new Error('disk is full'));
    replica.engine.mutate('t', 'a', { v: 1 });
    await vi.advanceTimersByTimeAsync(0);
    expect(replica.engine.getStatus()).toMatchObject({
      storageError: 'disk is full',
      pendingCount: 1,
    });
    write.mockClear();
    await vi.advanceTimersByTimeAsync(180_000);
    // After 1, 2, 4, 8, 16, 32, 60, and (at 123 + 60 s) 60 more seconds.
    expect(write).toHaveBeenCalledTimes(7);

    write.mockRestore();
    await vi.advanceTimersByTimeAsync(60_000);
    expect(replica.engine.getStatus().storageError).toBeNull();
    expect(replica.engine.pushableMutations()).toHaveLength(1);
  });

  it('persists the renumbered queue of an authority resync before pushing it', async () => {
    const store = new MemoryReplicaStore();
    const replica = await PersistedReplica.open(store, { createClientId: () => 'device-2' });
    replica.engine.mutate('t', 'a', { v: 1 });
    await replica.flush();
    await syncOnce(replica.engine, new FakeAuthority('auth-1'));
    replica.engine.mutate('t', 'b', { v: 2 });
    await replica.flush();

    const replacement = new FakeAuthority('auth-2');
    replacement.watermarks.set('device-2', 10);
    // Without a flush between the renumbering and the push, nothing would be pushed.
    const transport: SyncTransport = {
      push: async (clientId, mutations, authorityId) => {
        await replica.flush();
        return replacement.push(clientId, mutations, authorityId);
      },
      pull: (clientId, since) => replacement.pull(clientId, since),
    };
    await syncOnce(replica.engine, transport);
    await syncOnce(replica.engine, transport);
    expect(replacement.view('t')).toEqual([{ id: 'b', v: 2 }]);
    expect(store.peek()).toMatchObject({
      authorityId: 'auth-2',
      ackedMutationId: 11,
      nextMutationId: 12,
      pending: [],
    });
  });
});

describe('syncOnce against a replaced, restored, or compacted authority', () => {
  it('rebuilds against a replaced authority and renumbers the offline queue', async () => {
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'a', { v: 1 });
    await syncOnce(engine, new FakeAuthority('auth-1'));
    engine.mutate('t', 'b', { v: 2 });
    engine.mutate('t', 'c', { v: 3 });

    const replacement = new FakeAuthority('auth-2');
    const seed = new SyncEngine('seed', 2);
    seed.mutate('t', 'z', { v: 9 });
    await syncOnce(seed, replacement);

    const result = await syncOnce(engine, replacement);
    expect(result.resyncs).toBe(1);
    expect(engine.authorityId).toBe('auth-2');
    expect(engine.getStatus()).toMatchObject({ pendingCount: 0, resyncing: null });
    // `a` lived only on the old authority; the queue was renumbered from 1 and applied.
    expect(replacement.view('t')).toEqual([
      { id: 'b', v: 2 },
      { id: 'c', v: 3 },
      { id: 'z', v: 9 },
    ]);
    expect(engine.queryTable('t')).toEqual(replacement.view('t'));
    expect(replacement.watermarks.get('c1')).toBe(2);
  });

  it('recovers when the authority was restored from an older backup', async () => {
    let authority = new FakeAuthority('auth-1');
    const transport: SyncTransport = {
      push: (...args) => authority.push(...args),
      pull: (...args) => authority.pull(...args),
    };
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'a', { v: 1 });
    await syncOnce(engine, transport);
    const backup = authority.snapshot();
    engine.mutate('t', 'b', { v: 2 });
    await syncOnce(engine, transport);
    expect(engine.getStatus().serverVersion).toBe(2);

    authority = backup;
    engine.mutate('t', 'c', { v: 3 });
    // The push hits `mutation_gap` (the backup's watermark is 1); the probe pull says
    // `version_ahead`; the replica rebuilds and renumbers its queue after watermark 1.
    const result = await syncOnce(engine, transport);
    expect(result.resyncs).toBe(1);
    expect(engine.getStatus()).toMatchObject({ pendingCount: 0, serverVersion: 2 });
    // `b` was acknowledged only by the lost history, so it is gone with it.
    expect(authority.view('t')).toEqual([
      { id: 'a', v: 1 },
      { id: 'c', v: 3 },
    ]);
    expect(engine.queryTable('t')).toEqual(authority.view('t'));
  });

  it('rebuilds a replica that fell behind the compaction horizon, keeping its own writes', async () => {
    const authority = new FakeAuthority('auth-1', 2);
    const other = new SyncEngine('other', 2);
    for (const id of ['r1', 'r2', 'r3', 'r4']) other.mutate('t', id, { v: 1 });
    await syncOnce(other, authority);
    const engine = new SyncEngine('c1', 1);
    await syncOnce(engine, authority);
    expect(rowIds(engine)).toEqual(['r1', 'r2', 'r3', 'r4']);

    // While c1 is away: r1 and r2 are deleted, r5 is added, and the tombstones are purged.
    other.mutate('t', 'r1', null);
    other.mutate('t', 'r2', null);
    other.mutate('t', 'r5', { v: 1 });
    await syncOnce(other, authority);
    expect(authority.compact()).toBe(2);
    engine.mutate('t', 'r3', { v: 2 });

    const result = await syncOnce(engine, authority);
    expect(result.resyncs).toBe(1);
    expect(engine.getStatus()).toMatchObject({ resyncing: null, pendingCount: 0 });
    expect(engine.queryTable('t')).toEqual(authority.view('t'));
    expect(rowIds(engine)).toEqual(['r3', 'r4', 'r5']);
    expect(engine.queryTable('t')[0]).toEqual({ id: 'r3', v: 2 });
  });

  it('gives up with resync_loop when every page demands another rebuild', async () => {
    let generation = 0;
    const engine = new SyncEngine('c1', 1);
    engine.rebase({ serverVersion: 1, lastMutationId: 0, records: [], authorityId: 'auth-0' });
    const transport: SyncTransport = {
      push: () => Promise.reject(new Error('nothing to push')),
      pull: () => {
        generation += 1;
        return Promise.resolve({
          serverVersion: 1,
          lastMutationId: 0,
          records: [],
          hasMore: true,
          authorityId: `auth-${generation}`,
        });
      },
    };
    await expect(syncOnce(engine, transport, Date.now, { maxResyncs: 2 })).rejects.toMatchObject({
      code: 'resync_loop',
    });
  });
});
