import { describe, expect, it } from 'vitest';
import { HlcClock, PresenceRoom, SyncEngine } from '../src/index.js';

describe('SyncEngine optimistic mutators and authoritative rebase', () => {
  it('applies optimistic edits immediately, preserves unacknowledged edits across partial rebase, and converges', () => {
    const engine = new SyncEngine('client-a', 10);

    const m1 = engine.mutate('tasks', 't-1', { title: 'Draft spec', done: false }, 1_000);
    const m2 = engine.mutate('tasks', 't-1', { done: true }, 1_010);

    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', title: 'Draft spec', done: true }]);
    expect(engine.getStatus().pendingCount).toBe(2);

    // Server acknowledges only m1 (`lastMutationId = 1`) and overrides `title` via server invariant!
    engine.rebase(
      {
        serverVersion: 5,
        lastMutationId: m1.mutationId,
        records: [
          {
            serverVersion: 5,
            table: 'tasks',
            rowId: 't-1',
            deleted: false,
            data: { title: '[Normalized] Draft spec', done: false },
          },
        ],
      },
      1_035,
    );

    // m2 (`done: true`) is replayed cleanly on top of the server's normalized title!
    expect(engine.getStatus().pendingCount).toBe(1);
    expect(engine.getStatus().lastRebaseLagMs).toBe(35);
    expect(engine.queryTable('tasks')).toEqual([
      { id: 't-1', title: '[Normalized] Draft spec', done: true },
    ]);

    // Server acknowledges m2.
    engine.rebase(
      {
        serverVersion: 6,
        lastMutationId: m2.mutationId,
        records: [
          {
            serverVersion: 6,
            table: 'tasks',
            rowId: 't-1',
            deleted: false,
            data: { title: '[Normalized] Draft spec', done: true },
          },
        ],
      },
      1_050,
    );
    expect(engine.getStatus().pendingCount).toBe(0);
  });

  it('bounds HLC drift and expires stale presence peers', () => {
    const clock = new HlcClock(1, 5_000, 1_000);
    expect(() => clock.observe({ wallMs: 9_000, logical: 0, nodeId: 2 }, 5_000)).toThrow(
      RangeError,
    );

    const room = new PresenceRoom(2_000);
    room.upsert({
      clientId: 'p1',
      cursorX: 10,
      cursorY: 20,
      selectionId: null,
      updatedAtMs: 1_000,
    });
    room.upsert({
      clientId: 'p2',
      cursorX: 40,
      cursorY: 80,
      selectionId: 'r1',
      updatedAtMs: 2_500,
    });

    const active = room.activePeers(3_200);
    expect(active.map((p) => p.clientId)).toEqual(['p2']);
  });
});
