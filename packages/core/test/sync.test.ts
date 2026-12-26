import { describe, expect, it } from 'vitest';
import {
  type AuthoritativeDelta,
  compareHlc,
  HlcClock,
  MAX_HLC_LOGICAL,
  type PeerPresence,
  PresenceRoom,
  SyncEngine,
} from '../src/index.js';

function delta(
  serverVersion: number,
  rowId: string,
  data: AuthoritativeDelta['data'],
  extra: Partial<Pick<AuthoritativeDelta, 'deleted' | 'table' | 'hlc'>> = {},
): AuthoritativeDelta {
  return {
    serverVersion,
    table: extra.table ?? 'tasks',
    rowId,
    hlc: extra.hlc ?? { wallMs: 1_000 + serverVersion, logical: 0, nodeId: 1 },
    deleted: extra.deleted ?? false,
    data,
  };
}

describe('SyncEngine optimistic mutators and authoritative rebase', () => {
  it('applies optimistic edits immediately, preserves unacknowledged edits across partial rebase, and converges', () => {
    const engine = new SyncEngine('client-a', 10);

    const m1 = engine.mutate('tasks', 't-1', { title: 'Draft spec', done: false }, 1_000);
    const m2 = engine.mutate('tasks', 't-1', { done: true }, 1_010);

    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', title: 'Draft spec', done: true }]);
    expect(engine.getStatus().pendingCount).toBe(2);

    // Server acknowledges only m1 and normalizes `title` through a server invariant.
    engine.rebase(
      {
        serverVersion: 5,
        lastMutationId: m1.mutationId,
        records: [delta(5, 't-1', { title: '[Normalized] Draft spec', done: false })],
      },
      1_035,
    );

    // m2 (`done: true`) is replayed on top of the server's normalized title.
    expect(engine.getStatus().pendingCount).toBe(1);
    expect(engine.getStatus().lastRebaseLagMs).toBe(35);
    expect(engine.queryTable('tasks')).toEqual([
      { id: 't-1', title: '[Normalized] Draft spec', done: true },
    ]);

    engine.rebase(
      {
        serverVersion: 6,
        lastMutationId: m2.mutationId,
        records: [delta(6, 't-1', { title: '[Normalized] Draft spec', done: true })],
      },
      1_050,
    );
    expect(engine.getStatus().pendingCount).toBe(0);
    expect(engine.getStatus().serverVersion).toBe(6);
  });

  it('applies records in serverVersion order and never regresses on out-of-order bundles', () => {
    const engine = new SyncEngine('client-a', 10);
    engine.rebase({
      serverVersion: 4,
      lastMutationId: 0,
      records: [delta(4, 't-1', { title: 'v4' }), delta(2, 't-1', { title: 'v2' })],
    });
    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', title: 'v4' }]);

    engine.rebase({
      serverVersion: 7,
      lastMutationId: 0,
      records: [delta(7, 't-1', {}, { deleted: true })],
    });
    expect(engine.queryTable('tasks')).toEqual([]);

    // A slower response from an earlier pull arrives last.
    engine.rebase({
      serverVersion: 4,
      lastMutationId: 0,
      records: [delta(4, 't-1', { title: 'v4' })],
    });
    expect(engine.queryTable('tasks')).toEqual([]);
    expect(engine.getStatus().serverVersion).toBe(7);
  });

  it('retires acknowledged mutations monotonically even when a stale bundle arrives later', () => {
    const engine = new SyncEngine('client-a', 10);
    engine.mutate('tasks', 't-1', { n: 1 }, 1_000);
    const m2 = engine.mutate('tasks', 't-1', { n: 2 }, 1_001);
    engine.rebase({
      serverVersion: 2,
      lastMutationId: m2.mutationId,
      records: [delta(2, 't-1', { n: 2 })],
    });
    engine.rebase({ serverVersion: 1, lastMutationId: 1, records: [] });
    expect(engine.getStatus().pendingCount).toBe(0);
    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', n: 2 }]);
  });

  it('rejects bundles whose records claim a version beyond the bundle', () => {
    const engine = new SyncEngine('client-a', 10);
    expect(() =>
      engine.rebase({ serverVersion: 1, lastMutationId: 0, records: [delta(2, 't-1', {})] }),
    ).toThrow(RangeError);
  });

  it('keeps accepting pages and writes after a peer’s clock with a full counter', () => {
    const engine = new SyncEngine('client-a', 10);
    const full = { wallMs: 60_000, logical: MAX_HLC_LOGICAL, nodeId: 99 };
    engine.rebase(
      {
        serverVersion: 3,
        lastMutationId: 0,
        records: [
          delta(1, 't-1', { n: 1 }, { hlc: full }),
          delta(2, 't-2', { n: 2 }),
          delta(3, 't-3', { n: 3 }),
        ],
      },
      1_000,
    );
    expect(engine.queryTable('tasks')).toHaveLength(3);
    const { hlc } = engine.mutate('tasks', 't-1', { n: 4 }, 1_001);
    expect(compareHlc(hlc, full)).toBeGreaterThan(0);
  });

  it('observes authoritative clocks so later local edits order after what the replica has seen', () => {
    const engine = new SyncEngine('client-a', 10);
    // The server accepted a write stamped ahead of this replica's lagging wall clock.
    const serverHlc = { wallMs: 50_000, logical: 3, nodeId: 99 };
    engine.rebase(
      {
        serverVersion: 1,
        lastMutationId: 0,
        records: [delta(1, 't-1', { x: 1 }, { hlc: serverHlc })],
      },
      1_000,
    );
    const local = engine.mutate('tasks', 't-1', { x: 2 }, 1_001);
    expect(local.hlc).toEqual({ wallMs: 50_000, logical: 5, nodeId: 10 });
  });

  it('keeps base and optimistic layers separate: unacknowledged writes vanish only when the server disagrees', () => {
    const engine = new SyncEngine('client-a', 10);
    engine.mutate('tasks', 't-1', { title: 'local' }, 1_000);
    engine.mutate('tasks', 't-2', null, 1_001);
    engine.rebase({
      serverVersion: 1,
      lastMutationId: 0,
      records: [delta(1, 't-2', { title: 'remote' })],
    });
    // t-2's optimistic delete still applies on top of the new base row.
    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', title: 'local' }]);
    // The server rejected both writes (acked without changing rows).
    engine.rebase({ serverVersion: 1, lastMutationId: 2, records: [] });
    expect(engine.queryTable('tasks')).toEqual([{ id: 't-2', title: 'remote' }]);
  });

  it('returns referentially stable snapshots until the table content changes', () => {
    const engine = new SyncEngine('client-a', 10);
    engine.mutate('tasks', 't-1', { title: 'a' }, 1_000);
    engine.mutate('tasks', 't-2', { title: 'b' }, 1_001);
    const first = engine.queryTable('tasks');
    const [row1, row2] = first;

    engine.mutate('labels', 'l-1', { name: 'bug' }, 1_002);
    expect(engine.queryTable('tasks')).toBe(first);

    // Writing an identical value keeps the snapshot.
    engine.mutate('tasks', 't-1', { title: 'a' }, 1_003);
    expect(engine.queryTable('tasks')).toBe(first);

    // Authoritative confirmation of identical content keeps the snapshot.
    engine.rebase({
      serverVersion: 4,
      lastMutationId: 4,
      records: [
        delta(1, 't-1', { title: 'a' }),
        delta(2, 't-2', { title: 'b' }),
        delta(3, 'l-1', { name: 'bug' }, { table: 'labels' }),
      ],
    });
    expect(engine.getStatus().pendingCount).toBe(0);
    expect(engine.queryTable('tasks')).toBe(first);

    engine.mutate('tasks', 't-2', { title: 'b2' }, 1_004);
    const second = engine.queryTable('tasks');
    expect(second).not.toBe(first);
    expect(second[0]).toBe(row1);
    expect(second[1]).not.toBe(row2);
    expect(second[1]).toEqual({ id: 't-2', title: 'b2' });
  });

  it('keeps the row id authoritative over a field named id', () => {
    const engine = new SyncEngine('client-a', 10);
    engine.mutate('tasks', 't-1', { id: 'spoofed', title: 'x' }, 1_000);
    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', title: 'x' }]);
  });

  it('keeps the status snapshot stable when nothing it reports changed', () => {
    const engine = new SyncEngine('client-a', 10);
    const status = engine.getStatus();
    engine.rebase({ serverVersion: 0, lastMutationId: 0, records: [] });
    expect(engine.getStatus()).toBe(status);
    engine.setOnline(false);
    expect(engine.getStatus()).not.toBe(status);
    expect(engine.getStatus().online).toBe(false);
  });
});

describe('HlcClock', () => {
  it('bounds drift for untrusted peers but advances past authoritative clocks', () => {
    const clock = new HlcClock(1, 5_000, 1_000);
    expect(() => clock.observe({ wallMs: 9_000, logical: 0, nodeId: 2 }, 5_000)).toThrow(
      RangeError,
    );
    expect(clock.observeAuthoritative({ wallMs: 9_000, logical: 0, nodeId: 2 }, 5_000)).toEqual({
      wallMs: 9_000,
      logical: 1,
      nodeId: 1,
    });
  });

  it('carries a full logical counter into the next millisecond, like the Rust authority', () => {
    const full = { wallMs: 5_000, logical: MAX_HLC_LOGICAL, nodeId: 2 };
    const clock = new HlcClock(1, 5_000);
    expect(clock.observe(full, 5_000)).toEqual({ wallMs: 5_001, logical: 0, nodeId: 1 });
    expect(new HlcClock(1, 5_000, 1_000, MAX_HLC_LOGICAL).tick(4_000)).toEqual({
      wallMs: 5_001,
      logical: 0,
      nodeId: 1,
    });
    expect(clock.tick(6_000)).toEqual({ wallMs: 6_000, logical: 0, nodeId: 1 });
  });
});

function at(room: string, clientId: string, updatedAtMs: number): PeerPresence {
  return { room, clientId, cursorX: 10, cursorY: 20, selectionId: null, updatedAtMs };
}

function seen(rooms: PresenceRoom, now: number, room?: string): string[] {
  return rooms.activePeers(now, room).map((p) => `${p.room}/${p.clientId}`);
}

/** Deterministic pseudo-random integers (mulberry32), so a failure can be repeated. */
function randomInts(seed: number): (below: number) => number {
  let state = seed;
  return (below) => {
    state = (state + 0x6d2b79f5) | 0;
    let t = Math.imul(state ^ (state >>> 15), 1 | state);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) % below;
  };
}

describe('incremental projection', () => {
  const tables = ['a', 'b'];

  it.each([1, 2, 3, 4, 5, 6])('equals a projection built from nothing (seed %i)', (seed) => {
    const int = randomInts(seed);
    const engine = new SyncEngine('c1', 7);
    const patch = () => (int(4) === 0 ? null : { [`f${int(3)}`]: int(3) });
    let version = 0;
    let acked = 0;
    for (let step = 0; step < 400; step += 1) {
      const before = new Map(tables.map((t) => [t, engine.queryTable(t)]));
      // Several changes can pile up before anyone looks, sometimes too many to patch one by one.
      for (let burst = int(12) === 0 ? 90 : 1 + int(3); burst > 0; burst -= 1) {
        if (int(3) > 0) {
          engine.mutate(`${tables[int(2)]}`, `r${int(120)}`, patch(), 1_000 + step);
          continue;
        }
        const rows = new Map<string, AuthoritativeDelta>();
        for (let n = int(4); n > 0; n -= 1) {
          version += 1;
          const table = `${tables[int(2)]}`;
          const data = patch();
          const rowId = `r${int(120)}`;
          const extra = { table, deleted: data === null };
          rows.delete(`${table}/${rowId}`);
          rows.set(`${table}/${rowId}`, delta(version, rowId, data ?? {}, extra));
        }
        const hasMore = int(4) === 0;
        const issued = engine.pendingMutations().at(-1)?.mutationId ?? acked;
        if (!hasMore) acked += int(issued - acked + 1);
        const records = [...rows.values()];
        engine.rebase({ serverVersion: version, lastMutationId: acked, records, hasMore });
      }

      const rebuilt = SyncEngine.restore(engine.exportState());
      for (const table of tables) {
        const now = engine.queryTable(table);
        expect(now).toEqual(rebuilt.queryTable(table));
        // Equal content keeps its reference, for the table and for every row.
        const old = before.get(table) ?? [];
        expect(now === old).toBe(JSON.stringify(now) === JSON.stringify(old));
        const byId = new Map(old.map((row) => [row.id, row]));
        const copied = now.filter((row) => {
          const was = byId.get(row.id);
          return was !== undefined && was !== row && JSON.stringify(was) === JSON.stringify(row);
        });
        expect(copied).toEqual([]);
      }
    }
  });
});

describe('PresenceRoom', () => {
  it('expires stale presence peers', () => {
    const rooms = new PresenceRoom(2_000);
    rooms.upsert(at('r1', 'p1', 1_000));
    rooms.upsert(at('r1', 'p2', 2_500));
    expect(seen(rooms, 3_200)).toEqual(['r1/p2']);
  });

  it('keeps a peer’s cursors in different rooms apart', () => {
    const rooms = new PresenceRoom();
    for (const room of ['r1', 'r2']) rooms.upsert(at(room, 'p1', 0));
    rooms.upsert(at('r2', 'p2', 0));
    expect(seen(rooms, 1)).toEqual(['r1/p1', 'r2/p1', 'r2/p2']);
    expect(seen(rooms, 1, 'r1')).toEqual(['r1/p1']);
    rooms.remove('r2', 'p1');
    expect(seen(rooms, 1)).toEqual(['r1/p1', 'r2/p2']);
    rooms.remove('r2');
    expect(seen(rooms, 1)).toEqual(['r1/p1']);
  });
});
