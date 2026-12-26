import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import {
  decodeFrame,
  encodeFrame,
  type PendingMutation,
  SyncEngine,
  type Shape,
  type SyncFrame,
  type WebSocketEvents,
  type WebSocketLike,
  WebSocketSyncClient,
  type WebSocketSyncOptions,
} from '../src/index.js';

type Listeners = { [K in keyof WebSocketEvents]: ((event: WebSocketEvents[K]) => void)[] };

/** In-memory stand-in for a browser WebSocket; the test plays the authority. */
class FakeSocket implements WebSocketLike {
  binaryType: BinaryType = 'blob';
  readyState = 0;
  private readonly listeners: Listeners = { open: [], error: [], message: [], close: [] };
  readonly sent: SyncFrame[] = [];
  closedWith: { readonly code: number | undefined; readonly reason: string | undefined } | null =
    null;
  readonly url: string;
  readonly protocols: string[];

  constructor(url: string, protocols: string[]) {
    this.url = url;
    this.protocols = protocols;
  }

  addEventListener<K extends keyof WebSocketEvents>(
    type: K,
    listener: (event: WebSocketEvents[K]) => void,
  ): void {
    this.listeners[type].push(listener);
  }

  dispatch<K extends keyof WebSocketEvents>(type: K, event: WebSocketEvents[K]): void {
    for (const listener of this.listeners[type]) listener(event);
  }

  send(data: Uint8Array<ArrayBuffer>): void {
    this.sent.push(decodeFrame(data));
  }

  close(code?: number, reason?: string): void {
    this.readyState = 3;
    this.closedWith = { code, reason };
  }

  open(): void {
    this.readyState = 1;
    this.dispatch('open', new Event('open'));
  }

  deliver(frame: SyncFrame): void {
    this.dispatch('message', new MessageEvent('message', { data: encodeFrame(frame).buffer }));
  }

  drop(code = 1006, reason = ''): void {
    this.readyState = 3;
    this.dispatch('close', new CloseEvent('close', { code, reason }));
  }

  /** Frames sent since the last call. */
  take(): SyncFrame[] {
    return this.sent.splice(0);
  }
}

let sockets: FakeSocket[] = [];
let clock = 0;

function harness(engine: SyncEngine, options: Partial<WebSocketSyncOptions> = {}) {
  const client = new WebSocketSyncClient(engine, {
    url: 'ws://authority.test/v1/ws',
    createSocket: (url, protocols) => {
      const socket = new FakeSocket(url, protocols);
      sockets.push(socket);
      return socket;
    },
    random: () => 0,
    now: () => clock,
    initialBackoffMs: 100,
    maxBackoffMs: 1_000,
    heartbeatMs: 1_000,
    ...options,
  });
  return client;
}

function last(): FakeSocket {
  const socket = sockets.at(-1);
  if (!socket) throw new Error('no socket was created');
  return socket;
}

function ids(frame: SyncFrame | undefined): number[] {
  if (frame?.kind !== 'push') throw new Error(`expected push, got ${frame?.kind}`);
  return frame.mutations.map((m: PendingMutation) => m.mutationId);
}

function page(
  serverVersion: number,
  lastMutationId: number,
  hasMore = false,
  rows: readonly string[] = [],
  authorityId = 'auth-1',
  compactedThrough = 0,
): SyncFrame {
  return {
    kind: 'pullDelta',
    serverVersion,
    lastMutationId,
    hasMore,
    authorityId,
    compactedThrough,
    viewId: '',
    clock: { nowMs: 1_000, maxDriftMs: 60_000 },
    records: rows.map((rowId, i) => ({
      serverVersion: serverVersion - rows.length + i + 1,
      table: 't',
      rowId,
      hlc: { wallMs: 1, logical: i, nodeId: 9 },
      deleted: false,
      data: { rowId },
    })),
  };
}

beforeEach(() => {
  vi.useFakeTimers();
  sockets = [];
  clock = 1_000;
});

afterEach(() => {
  vi.useRealTimers();
});

describe('WebSocketSyncClient', () => {
  it('subscribes, streams writes, and resends every unretired mutation after a drop', async () => {
    const engine = new SyncEngine('c1', 7);
    engine.mutate('t', 'a', { v: 1 });
    engine.mutate('t', 'b', { v: 2 });
    const client = harness(engine, { token: 'tok-0123456789abcdef' });
    client.start();

    const first = last();
    expect(first.protocols).toEqual(['lumen-sync.v1', 'lumen-sync.bearer.tok-0123456789abcdef']);
    expect(first.binaryType).toBe('arraybuffer');
    expect(client.getSnapshot().connection).toBe('connecting');
    first.open();
    const opening = first.take();
    expect(opening[0]).toEqual({
      kind: 'pullRequest',
      clientId: 'c1',
      sinceVersion: 0,
      shape: null,
    });
    expect(ids(opening[1])).toEqual([1, 2]);

    // New writes go out at the end of the turn, and only the new ones.
    engine.mutate('t', 'c', { v: 3 });
    expect(first.take()).toEqual([]);
    await Promise.resolve();
    expect(ids(first.take()[0])).toEqual([3]);

    // Only a complete page retires; the ack alone does nothing.
    first.deliver({
      kind: 'pushAck',
      receipt: {
        serverVersion: 3,
        lastMutationId: 3,
        appliedCount: 3,
        deduplicatedCount: 0,
        rejections: [],
      },
    });
    expect(engine.getStatus().pendingCount).toBe(3);
    first.deliver(page(2, 2, false, ['a', 'b']));
    expect(engine.pendingMutations().map((m) => m.mutationId)).toEqual([3]);

    first.drop();
    expect(client.getSnapshot()).toMatchObject({ connection: 'backoff', attempt: 1 });
    expect(client.getSnapshot().lastError?.code).toBe('socket_closed');
    vi.advanceTimersByTime(50);
    const second = last();
    expect(second).not.toBe(first);
    second.open();
    const resumed = second.take();
    expect(resumed[0]).toEqual({
      kind: 'pullRequest',
      clientId: 'c1',
      sinceVersion: 2,
      shape: null,
    });
    expect(ids(resumed[1])).toEqual([3]);

    // A partial page never retires, even if it reports the watermark. The next one is requested.
    second.deliver(page(3, 3, true, ['c']));
    expect(engine.getStatus().pendingCount).toBe(1);
    expect(second.take()).toEqual([
      { kind: 'pullRequest', clientId: 'c1', sinceVersion: 3, shape: null },
    ]);
    second.deliver(page(3, 3, false));
    expect(engine.getStatus().pendingCount).toBe(0);
    expect(client.getSnapshot()).toMatchObject({ connection: 'open', attempt: 0, sessions: 2 });
    client.stop();
    expect(second.closedWith).toEqual({ code: 1000, reason: 'client stopped' });
    expect(client.getSnapshot().connection).toBe('stopped');
  });

  it('backs off exponentially up to the ceiling and resets after a complete page', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    const delays: number[] = [];
    for (let attempt = 0; attempt < 6; attempt += 1) {
      last().drop();
      const before = sockets.length;
      let waited = 0;
      while (sockets.length === before) {
        vi.advanceTimersByTime(10);
        waited += 10;
      }
      delays.push(waited);
    }
    // random() = 0 gives half of each ceiling: 100, 200, 400, 800, 1000 (capped), 1000.
    expect(delays).toEqual([50, 100, 200, 400, 500, 500]);

    last().open();
    last().deliver(page(0, 0));
    expect(client.getSnapshot().attempt).toBe(0);
    client.stop();
  });

  it('closes while partitioned and reconnects as soon as the partition heals', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    last().open();
    engine.setOnline(false);
    expect(last().closedWith?.code).toBe(1000);
    expect(client.getSnapshot().connection).toBe('offline');
    engine.mutate('t', 'offline-write', { v: 1 });
    vi.advanceTimersByTime(60_000);
    expect(sockets).toHaveLength(1);

    engine.setOnline(true);
    expect(sockets).toHaveLength(2);
    last().open();
    expect(ids(last().take()[1])).toEqual([1]);
    client.stop();
  });

  it('reconnects after recoverable errors and rebuilds against a reset authority', () => {
    const engine = new SyncEngine('c1', 7);
    engine.mutate('t', 'a', { v: 1 });
    const client = harness(engine);
    client.start();
    last().open();
    last().deliver(page(3, 0, false, ['old'], 'auth-1'));
    last().deliver({ kind: 'error', code: 'mutation_gap', message: 'expected 1, received 3' });
    expect(last().closedWith?.code).toBe(4000);
    expect(client.getSnapshot()).toMatchObject({
      connection: 'backoff',
      lastError: { code: 'mutation_gap', message: 'expected 1, received 3' },
    });

    vi.advanceTimersByTime(100);
    const restored = last();
    restored.open();
    expect(restored.take()[0]).toEqual({
      kind: 'pullRequest',
      clientId: 'c1',
      sinceVersion: 3,
      shape: null,
    });
    restored.deliver({ kind: 'error', code: 'version_ahead', message: 'authority was reset' });
    // A new session right away (no backoff), subscribed from 0, pushing nothing yet.
    expect(restored.closedWith?.code).toBe(4001);
    expect(engine.getStatus().resyncing).toBe('authority');
    const fresh = last();
    expect(fresh).not.toBe(restored);
    fresh.open();
    expect(fresh.take()).toEqual([
      { kind: 'pullRequest', clientId: 'c1', sinceVersion: 0, shape: null },
    ]);
    engine.mutate('t', 'b', { v: 2 });
    expect(fresh.take()).toEqual([]);
    // The old base stays visible while the new one is read.
    expect(engine.queryTable('t').map((r) => r.id)).toEqual(['a', 'b', 'old']);

    // The new authority's watermark for c1 is 7: the queue is renumbered after it and sent.
    fresh.deliver(page(4, 7, false, ['x'], 'auth-2'));
    expect(engine.getStatus()).toMatchObject({ resyncing: null, serverVersion: 4 });
    expect(engine.authorityId).toBe('auth-2');
    expect(engine.queryTable('t').map((r) => r.id)).toEqual(['a', 'b', 'x']);
    const push = fresh.take()[0];
    expect(ids(push)).toEqual([8, 9]);
    expect(push).toMatchObject({ authorityId: 'auth-2' });
    expect(client.getSnapshot().connection).toBe('open');
    client.stop();
  });

  it('subscribes to a changed shape on a session of its own, without losing pushes', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    last().open();
    last().take();
    last().deliver(page(5, 0, false, ['a']));
    engine.mutate('t', 'b', { v: 1 });

    const old = last();
    const shape: Shape = { tables: [{ table: 't', where: [] }] };
    engine.setShape(shape);
    expect(old.closedWith?.code).toBe(1000);
    const fresh = last();
    expect(fresh).not.toBe(old);
    fresh.open();
    const [subscribe, push] = fresh.take();
    expect(subscribe).toEqual({ kind: 'pullRequest', clientId: 'c1', sinceVersion: 0, shape });
    expect(ids(push)).toEqual([1]);
    // A late page of the old session is ignored.
    old.deliver(page(6, 0, false, ['stale']));
    expect(engine.queryTable('t').map((r) => r.id)).toEqual(['a', 'b']);
    client.stop();
  });

  it('reports rejections from acknowledgements', () => {
    const engine = new SyncEngine('c1', 7);
    const reasons: string[] = [];
    engine.onRejected(({ reason }) => reasons.push(reason));
    const client = harness(engine);
    client.start();
    last().open();
    engine.mutate('t', 'a', { v: 1 });
    const rejection = { mutationId: 1, table: 't', rowId: 'a', reason: 'read-only' };
    last().deliver({
      kind: 'pushAck',
      receipt: {
        serverVersion: 0,
        lastMutationId: 1,
        appliedCount: 0,
        deduplicatedCount: 0,
        rejections: [rejection],
      },
    });
    expect(reasons).toEqual(['read-only']);
    last().deliver(page(0, 1));
    expect(engine.queryTable('t')).toEqual([]);
    client.stop();
  });

  it('starts over from version 0 when a page reveals a new authority or a passed horizon', async () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    last().open();
    last().take();
    last().deliver(page(5, 0, false, ['a', 'b'], 'auth-1'));
    expect(engine.authorityId).toBe('auth-1');

    // Tombstones up to 7 were purged while this replica sat at 5: rebuild, keep pushing.
    engine.mutate('t', 'c', { v: 1 });
    await Promise.resolve();
    expect(ids(last().take()[0])).toEqual([1]);
    const behind = last();
    behind.deliver(page(9, 1, false, ['z'], 'auth-1', 7));
    expect(behind.closedWith?.code).toBe(4001);
    expect(engine.getStatus().resyncing).toBe('compacted');
    const rebuilding = last();
    rebuilding.open();
    const opening = rebuilding.take();
    expect(opening[0]).toEqual({
      kind: 'pullRequest',
      clientId: 'c1',
      sinceVersion: 0,
      shape: null,
    });
    expect(ids(opening[1])).toEqual([1]);
    rebuilding.deliver(page(8, 1, true, ['b'], 'auth-1', 7));
    expect(engine.queryTable('t').map((r) => r.id)).toEqual(['a', 'b', 'c']);
    rebuilding.deliver(page(9, 1, false, ['c'], 'auth-1', 7));
    // `a` was deleted (and its tombstone purged) while away; the swap drops it.
    expect(engine.queryTable('t').map((r) => r.id)).toEqual(['b', 'c']);
    expect(engine.getStatus()).toMatchObject({ resyncing: null, pendingCount: 0 });

    // A page from another authority: rebuild against it.
    rebuilding.deliver(page(9, 0, false, [], 'auth-2'));
    expect(rebuilding.closedWith?.code).toBe(4001);
    expect(engine.getStatus().resyncing).toBe('authority');
    client.stop();
  });

  it('fails after maxResyncs rebuilds in a row that never complete', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine, { maxResyncs: 2 });
    client.start();
    for (let i = 0; i < 3; i += 1) {
      last().open();
      last().deliver({ kind: 'error', code: 'authority_mismatch', message: 'nope' });
    }
    expect(client.getSnapshot()).toMatchObject({
      connection: 'failed',
      lastError: { code: 'resync_loop' },
    });
    expect(sockets).toHaveLength(3);
    vi.advanceTimersByTime(60_000);
    expect(sockets).toHaveLength(3);
    client.stop();
  });

  it('pings on a heartbeat, measures round trips, and drops half-open sockets', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine, { heartbeatMs: 1_000, heartbeatTimeoutMs: 2_500 });
    client.start();
    last().open();
    last().take();

    clock += 1_000;
    vi.advanceTimersByTime(1_000);
    expect(last().take()).toEqual([{ kind: 'ping', sentAtMs: 2_000 }]);
    clock += 12;
    last().deliver({ kind: 'pong', sentAtMs: 2_000 });
    expect(client.getSnapshot()).toMatchObject({ rttMs: 12, rttAtMs: 2_012 });

    const halfOpen = last();
    clock += 3_000;
    vi.advanceTimersByTime(3_000);
    expect(halfOpen.closedWith?.code).toBe(4000);
    expect(client.getSnapshot().lastError?.code).toBe('heartbeat_timeout');
    client.stop();
  });

  it('joins presence rooms, rejoins them after reconnecting, and tracks peers', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine, { presenceTtlMs: 5_000 });
    client.start();
    expect(client.sendPresence({ room: 'r', cursorX: 1, cursorY: 2, selectionId: null })).toBe(
      false,
    );
    last().open();
    expect(last().take()).toContainEqual({
      kind: 'presence',
      state: { room: 'r', clientId: 'c1', cursorX: 1, cursorY: 2, selectionId: null, left: false },
    });

    const peers = vi.fn<() => void>();
    client.subscribe(peers);
    last().deliver({
      kind: 'presence',
      state: {
        room: 'r',
        clientId: 'c2',
        cursorX: 5,
        cursorY: 6,
        selectionId: 'row-1',
        left: false,
      },
    });
    expect(peers).toHaveBeenCalled();
    expect(client.getSnapshot().presenceRevision).toBe(1);
    expect(client.activePeers()).toMatchObject([
      { clientId: 'c2', selectionId: 'row-1', updatedAtMs: clock },
    ]);
    expect(client.presence.activePeers(clock + 5_001)).toEqual([]);

    const elsewhere = { clientId: 'c2', cursorX: 7, cursorY: 7, selectionId: null };
    last().deliver({ kind: 'presence', state: { ...elsewhere, room: 'r2', left: false } });
    last().deliver({ kind: 'presence', state: { ...elsewhere, room: 'r', left: true } });
    expect(client.activePeers()).toMatchObject([{ room: 'r2', clientId: 'c2' }]);
    expect(client.activePeers('r')).toEqual([]);

    client.sendPresence({ room: 'r3', cursorX: 0, cursorY: 0, selectionId: null });
    last().take();
    client.leaveRoom('r3');
    client.leaveRoom('r3');
    expect(last().take()).toMatchObject([
      { kind: 'presence', state: { room: 'r3', clientId: 'c1', left: true } },
    ]);

    last().drop();
    vi.advanceTimersByTime(100);
    last().open();
    expect(last().take()).toContainEqual({
      kind: 'presence',
      state: { room: 'r', clientId: 'c1', cursorX: 1, cursorY: 2, selectionId: null, left: false },
    });
    client.stop();
  });

  it('pushes writes made in one turn together, and none after it was stopped', async () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    const socket = last();
    socket.open();
    socket.take();
    for (let i = 0; i < 50; i += 1) engine.mutate('t', `r${i}`, { i });
    await Promise.resolve();
    const frames = socket.take();
    expect(frames).toHaveLength(1);
    expect(ids(frames[0])).toHaveLength(50);

    engine.mutate('t', 'late', { v: 1 });
    client.stop();
    await Promise.resolve();
    expect(socket.take()).toEqual([]);
    expect(engine.getStatus().pendingCount).toBe(51);
  });

  it('splits long queues into pushes of at most maxPushBatch', () => {
    const engine = new SyncEngine('c1', 7);
    for (let i = 0; i < 7; i += 1) engine.mutate('t', `r${i}`, { i });
    const client = harness(engine, { maxPushBatch: 3 });
    client.start();
    last().open();
    const pushes = last()
      .take()
      .filter((f) => f.kind === 'push')
      .map(ids);
    expect(pushes).toEqual([[1, 2, 3], [4, 5, 6], [7]]);
    client.stop();
  });

  it('subscribes again when another transport restarted the pull', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    const first = last();
    first.open();
    first.deliver(page(4, 0, false, ['a', 'b']));
    engine.beginResync('compacted');
    // Continues from 4, but the rebuild has nothing yet.
    first.deliver(page(5, 0, false, ['c']));
    expect(first.closedWith?.reason).toBe('stale page');
    expect(engine.getStatus()).toMatchObject({ resyncing: 'compacted', serverVersion: 4 });
    last().open();
    expect(last().take()[0]).toMatchObject({ kind: 'pullRequest', sinceVersion: 0 });
    last().deliver(page(5, 0, false, ['a', 'b', 'c']));
    expect(engine.queryTable('t')).toHaveLength(3);
    expect(client.getSnapshot()).toMatchObject({ connection: 'open', attempt: 0 });
    client.stop();
  });

  it('pulls a malformed page again instead of skipping its rows', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    last().open();
    last().deliver(page(2, 0, true, ['a', 'b']));
    const good = page(4, 0, true, ['c', 'd']);
    if (good.kind !== 'pullDelta') throw new Error('not a page');
    last().deliver({ ...good, serverVersion: 3 });
    expect(client.getSnapshot()).toMatchObject({ connection: 'backoff' });
    expect(client.getSnapshot().lastError?.code).toBe('invalid_frame');
    expect(engine.queryTable('t').map((r) => r.id)).toEqual(['a', 'b']);

    vi.advanceTimersByTime(100);
    last().open();
    expect(last().take()[0]).toMatchObject({ kind: 'pullRequest', sinceVersion: 2 });
    client.stop();
  });

  it('backs off while the authority refuses its queue, though every session gets a page', () => {
    const engine = new SyncEngine('c1', 7);
    engine.mutate('t', 'a', { v: 1 });
    const client = harness(engine);
    client.start();
    const delays: number[] = [];
    for (let i = 0; i < 6; i += 1) {
      last().open();
      last().deliver(page(1, 0));
      // Refusals arrive as an error frame, or as a close code for a message that was not read.
      if (i % 2 === 0) last().deliver({ kind: 'error', code: 'limit_exceeded', message: 'no' });
      else last().drop(1009, 'message too large');
      const before = sockets.length;
      let waited = 0;
      while (sockets.length === before) {
        vi.advanceTimersByTime(10);
        waited += 10;
      }
      delays.push(waited);
    }
    expect(delays).toEqual([50, 100, 200, 400, 500, 500]);

    last().open();
    last().deliver(page(1, 1));
    expect(client.getSnapshot().attempt).toBe(6);
    last().deliver({ kind: 'pong', sentAtMs: clock });
    expect(client.getSnapshot().attempt).toBe(0);
    client.stop();
  });

  it('sends only presence the authority accepts', () => {
    const client = harness(new SyncEngine('c1', 7), { maxPresenceRooms: 2 });
    client.start();
    last().open();
    last().take();
    client.sendPresence({ room: 'r1', cursorX: 10.5, cursorY: -3e10, selectionId: null });
    expect(last().take()).toMatchObject([
      { kind: 'presence', state: { cursorX: 11, cursorY: -(2 ** 31) } },
    ]);
    const at = { cursorX: 0, cursorY: 0, selectionId: null };
    expect(() => client.sendPresence({ ...at, room: 'r1', cursorX: Number.NaN })).toThrow(
      RangeError,
    );
    expect(() => client.sendPresence({ ...at, room: '' })).toThrow(TypeError);
    expect(() => client.sendPresence({ ...at, room: 'x'.repeat(257) })).toThrow(RangeError);
    client.sendPresence({ ...at, room: 'r2' });
    expect(() => client.sendPresence({ ...at, room: 'r3' })).toThrow(/at most 2/);
    expect(last().take()).toHaveLength(1);
    client.stop();
  });

  it('treats undecodable or server-only frames as a broken session', () => {
    const engine = new SyncEngine('c1', 7);
    const client = harness(engine);
    client.start();
    last().open();
    last().dispatch('message', new MessageEvent('message', { data: 'text' }));
    expect(client.getSnapshot().lastError?.code).toBe('invalid_frame');
    vi.advanceTimersByTime(100);
    last().open();
    last().deliver({ kind: 'ping', sentAtMs: 1 });
    expect(client.getSnapshot().lastError?.code).toBe('unexpected_frame');
    client.stop();
  });
});
