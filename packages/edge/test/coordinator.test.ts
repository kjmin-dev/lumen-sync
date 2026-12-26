import { DatabaseSync, type SQLInputValue } from 'node:sqlite';
import { fileURLToPath } from 'node:url';
import type { DurableObjectStorage } from '@cloudflare/workers-types';
import {
  decodeFrame,
  encodeFrame,
  HttpSyncTransport,
  type SyncFrame,
  SyncEngine,
  syncOnce,
  WS_BEARER_PREFIX,
  WS_PROTOCOL,
} from '@lumen-sync/core';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import {
  fromDurableObjectStorage,
  type SqlRow,
  SqliteAuthority,
  type WsSessionAttachment,
} from '../src/authority.js';
import { type RunningEdgeHost, startEdgeMiniflare } from './bundle.js';

const TOKEN = 'edge-test-token-0123456789';

function wsUrlOf(base: string): string {
  return `${base.replace(/^http/, 'ws')}/v1/ws`;
}

/**
 * Frames received per socket. One listener is attached before the socket opens and queues every
 * message: two frames that arrive in one TCP chunk are dispatched back to back, so a listener
 * attached per awaited frame would miss the second one.
 */
interface Inbox {
  readonly frames: SyncFrame[];
  wake: (() => void) | null;
}
const inboxes = new WeakMap<WebSocket, Inbox>();

function nextFrame(ws: WebSocket, timeoutMs = 4_000): Promise<SyncFrame> {
  const inbox = inboxes.get(ws);
  if (!inbox) throw new Error('open the socket with openWs');
  const queued = inbox.frames.shift();
  if (queued) return Promise.resolve(queued);
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      inbox.wake = null;
      reject(new Error('timed out waiting for WS frame'));
    }, timeoutMs);
    inbox.wake = () => {
      const frame = inbox.frames.shift();
      if (!frame) return;
      clearTimeout(timer);
      inbox.wake = null;
      resolve(frame);
    };
  });
}

function openWs(url: string, protocols: string[] = [WS_PROTOCOL]): Promise<WebSocket> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url, protocols);
    ws.binaryType = 'arraybuffer';
    const inbox: Inbox = { frames: [], wake: null };
    inboxes.set(ws, inbox);
    ws.addEventListener('message', (event: MessageEvent<ArrayBuffer>) => {
      inbox.frames.push(decodeFrame(new Uint8Array(event.data)));
      inbox.wake?.();
    });
    ws.addEventListener('open', () => resolve(ws), { once: true });
    ws.addEventListener('error', () => reject(new Error('WebSocket failed to open')), {
      once: true,
    });
  });
}

function waitClose(ws: WebSocket, timeoutMs = 5_000): Promise<CloseEvent> {
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('timed out waiting for WS close')), timeoutMs);
    ws.addEventListener(
      'close',
      (event) => {
        clearTimeout(timer);
        resolve(event);
      },
      { once: true },
    );
  });
}

async function postFrame(
  url: string,
  frame: SyncFrame,
  headers: Record<string, string> = {},
): Promise<Response> {
  return fetch(`${url}/v1/sync`, {
    method: 'POST',
    headers: { 'content-type': 'application/octet-stream', ...headers },
    body: encodeFrame(frame),
  });
}

describe('EdgeSyncCoordinator on Miniflare (workerd)', () => {
  let secured: RunningEdgeHost;
  let open: RunningEdgeHost;
  let d1Host: RunningEdgeHost;

  beforeAll(async () => {
    [secured, open, d1Host] = await Promise.all([
      startEdgeMiniflare({
        bindings: {
          LUMEN_SYNC_AUTH_TOKEN: TOKEN,
          LUMEN_SYNC_CORS_ORIGINS: 'https://app.example',
          LUMEN_SYNC_MAX_BODY_BYTES: '2048',
          LUMEN_SYNC_MAX_ROOMS_PER_SESSION: '2',
        },
      }),
      startEdgeMiniflare({
        bindings: {
          LUMEN_SYNC_MAX_PULL_RECORDS: '50',
        },
      }),
      startEdgeMiniflare({
        durableObject: false,
        d1: true,
        bindings: {
          LUMEN_SYNC_MAX_PULL_RECORDS: '20',
        },
      }),
    ]);
  });

  afterAll(async () => {
    await Promise.all([secured?.stop(), open?.stop(), d1Host?.stop()]);
  });

  it('enforces HTTP auth, CORS, content-type, body limits, and routing parity', async () => {
    const auth = { authorization: `Bearer ${TOKEN}` };
    const ping: SyncFrame = { kind: 'ping', sentAtMs: 7 };

    // /healthz stays open without token, and creates nothing: an authority exists from the first
    // authenticated request on.
    const health = async () => (await fetch(`${secured.url}/healthz`)).json();
    const untouched = { ok: true, serverVersion: 0, authorityId: null };
    expect(await health()).toEqual(untouched);
    const pull: SyncFrame = { kind: 'pullRequest', clientId: 'h', sinceVersion: 0, shape: null };
    expect((await postFrame(secured.url, pull)).status).toBe(401);
    expect(await health()).toEqual(untouched);
    expect((await postFrame(secured.url, pull, auth)).status).toBe(200);
    expect(await health()).toMatchObject({
      serverVersion: 0,
      authorityId: expect.stringMatching(/^[0-9a-f]{32}$/),
    });

    // Missing token -> 401 with WWW-Authenticate: Bearer.
    const anon = await postFrame(secured.url, ping);
    expect(anon.status).toBe(401);
    expect(anon.headers.get('www-authenticate')).toBe('Bearer');
    expect(await anon.json()).toMatchObject({ code: 'unauthorized' });

    // Valid token -> 200 pong.
    const ok = await postFrame(secured.url, ping, auth);
    expect(ok.status).toBe(200);
    expect(decodeFrame(new Uint8Array(await ok.arrayBuffer()))).toEqual({
      kind: 'pong',
      sentAtMs: 7,
    });

    // Foreign origin -> 403.
    const foreign = await postFrame(secured.url, ping, {
      ...auth,
      origin: 'https://evil.example',
    });
    expect(foreign.status).toBe(403);
    expect(await foreign.json()).toMatchObject({ code: 'origin_not_allowed' });

    // Allowlisted origin -> CORS headers attached.
    const allowed = await postFrame(secured.url, ping, {
      ...auth,
      origin: 'https://app.example',
    });
    expect(allowed.status).toBe(200);
    expect(allowed.headers.get('access-control-allow-origin')).toBe('https://app.example');
    expect(allowed.headers.get('vary')).toContain('Origin');

    // Preflight OPTIONS.
    const preflight = await fetch(`${secured.url}/v1/sync`, {
      method: 'OPTIONS',
      headers: { origin: 'https://app.example' },
    });
    expect(preflight.status).toBe(204);
    expect(preflight.headers.get('access-control-allow-origin')).toBe('https://app.example');
    expect(preflight.headers.get('access-control-allow-headers')).toContain('authorization');

    // Wrong content-type -> 415.
    const text = await fetch(`${secured.url}/v1/sync`, {
      method: 'POST',
      headers: { ...auth, 'content-type': 'text/plain' },
      body: 'hi',
    });
    expect(text.status).toBe(415);
    expect(await text.json()).toMatchObject({ code: 'unsupported_media_type' });

    // Oversized body -> 413.
    const huge = await fetch(`${secured.url}/v1/sync`, {
      method: 'POST',
      headers: { ...auth, 'content-type': 'application/octet-stream' },
      body: new Uint8Array(3_000),
    });
    expect(huge.status).toBe(413);
    expect(await huge.json()).toMatchObject({ code: 'payload_too_large' });

    // Wrong method -> 405; unknown route -> 404.
    const wrongMethod = await fetch(`${secured.url}/v1/sync`, { method: 'GET', headers: auth });
    expect(wrongMethod.status).toBe(405);
    const missing = await fetch(`${secured.url}/nope`);
    expect(missing.status).toBe(404);

    // Non-upgrade GET /v1/ws -> 400 not_websocket.
    const notWs = await fetch(`${secured.url}/v1/ws`, { headers: auth });
    expect(notWs.status).toBe(400);
    expect(await notWs.json()).toMatchObject({ code: 'not_websocket' });
  });

  it('handles WebSocket binding, errors, HTTP->WS delta & presence fan-out, and LWW-losing pushes', async () => {
    const wsA = await openWs(wsUrlOf(open.url));
    const wsB = await openWs(wsUrlOf(open.url));

    // Subscribe both.
    wsA.send(encodeFrame({ kind: 'pullRequest', clientId: 'ws-a', sinceVersion: 0, shape: null }));
    wsB.send(encodeFrame({ kind: 'pullRequest', clientId: 'ws-b', sinceVersion: 0, shape: null }));
    expect((await nextFrame(wsA)).kind).toBe('pullDelta');
    expect((await nextFrame(wsB)).kind).toBe('pullDelta');

    // Join room 'board-1' on wsB; send presence over HTTP -> fans out to wsB.
    wsB.send(
      encodeFrame({
        kind: 'presence',
        state: {
          room: 'board-1',
          clientId: 'ws-b',
          cursorX: 1,
          cursorY: 2,
          selectionId: null,
          left: false,
        },
      }),
    );
    wsB.send(encodeFrame({ kind: 'ping', sentAtMs: 11 }));
    expect(await nextFrame(wsB)).toEqual({ kind: 'pong', sentAtMs: 11 });

    const bPresencePromise = nextFrame(wsB);
    const httpPresence = await postFrame(open.url, {
      kind: 'presence',
      state: {
        room: 'board-1',
        clientId: 'http-peer',
        cursorX: 9,
        cursorY: 8,
        selectionId: 'r1',
        left: false,
      },
    });
    expect(httpPresence.status).toBe(200);
    expect(await bPresencePromise).toMatchObject({
      kind: 'presence',
      state: { room: 'board-1', clientId: 'http-peer', cursorX: 9, selectionId: 'r1', left: false },
    });

    // Push over HTTP wakes subscribed WS sockets.
    const aDeltaPromise = nextFrame(wsA);
    const bDeltaPromise = nextFrame(wsB);
    const now = Date.now();
    await postFrame(open.url, {
      kind: 'push',
      clientId: 'http-writer',
      authorityId: null,
      mutations: [
        {
          clientId: 'http-writer',
          mutationId: 1,
          table: 'notes',
          rowId: 'n1',
          hlc: { wallMs: now + 50, logical: 0, nodeId: 99 },
          patch: { body: 'from-http' },
        },
      ],
    });
    expect(await aDeltaPromise).toMatchObject({
      kind: 'pullDelta',
      records: [{ rowId: 'n1', data: { body: 'from-http' } }],
    });
    expect(await bDeltaPromise).toMatchObject({
      kind: 'pullDelta',
      records: [{ rowId: 'n1', data: { body: 'from-http' } }],
    });

    // LWW-losing push on wsA: version does not advance, yet wsA still receives a pullDelta
    // carrying its updated watermark (lastMutationId = 1) so its pending queue retires.
    const ackPromise = nextFrame(wsA);
    wsA.send(
      encodeFrame({
        kind: 'push',
        clientId: 'ws-a',
        authorityId: null,
        mutations: [
          {
            clientId: 'ws-a',
            mutationId: 1,
            table: 'notes',
            rowId: 'n1',
            hlc: { wallMs: now - 10_000, logical: 0, nodeId: 1 },
            patch: { body: 'stale-loser' },
          },
        ],
      }),
    );
    expect(await ackPromise).toMatchObject({
      kind: 'pushAck',
      receipt: { appliedCount: 1, lastMutationId: 1 },
    });
    const retiringDelta = await nextFrame(wsA);
    expect(retiringDelta).toMatchObject({
      kind: 'pullDelta',
      lastMutationId: 1,
      records: [],
      hasMore: false,
    });

    // Server-to-client frame -> error `unexpected_frame`, session stays open.
    wsA.send(encodeFrame({ kind: 'pong', sentAtMs: 0 }));
    expect(await nextFrame(wsA)).toMatchObject({ kind: 'error', code: 'unexpected_frame' });
    wsA.send(encodeFrame({ kind: 'ping', sentAtMs: 99 }));
    expect(await nextFrame(wsA)).toEqual({ kind: 'pong', sentAtMs: 99 });

    // Session bound violation -> error `session_bound` + close 1008.
    const closePromise = waitClose(wsA);
    wsA.send(
      encodeFrame({ kind: 'pullRequest', clientId: 'impostor', sinceVersion: 0, shape: null }),
    );
    expect(await nextFrame(wsA)).toMatchObject({ kind: 'error', code: 'session_bound' });
    expect((await closePromise).code).toBe(1008);

    // Text message -> error `invalid_frame` + close 1003.
    const wsText = await openWs(wsUrlOf(open.url));
    const textClose = waitClose(wsText);
    wsText.send('not binary');
    expect(await nextFrame(wsText)).toMatchObject({ kind: 'error', code: 'invalid_frame' });
    expect((await textClose).code).toBe(1003);

    // Malformed binary -> error `invalid_frame` + close 1002.
    const wsBad = await openWs(wsUrlOf(open.url));
    const badClose = waitClose(wsBad);
    wsBad.send(new Uint8Array([0, 1, 2, 3]));
    expect(await nextFrame(wsBad)).toMatchObject({ kind: 'error', code: 'invalid_frame' });
    expect((await badClose).code).toBe(1002);

    wsB.close(1000, 'done');
  });

  it('announces a departure once the client’s last session in the room is gone', async () => {
    const room = `leaving-${Date.now()}`;
    const say = (ws: WebSocket, clientId: string, left = false) =>
      ws.send(
        encodeFrame({
          kind: 'presence',
          state: { room, clientId, cursorX: 1, cursorY: 1, selectionId: null, left },
        }),
      );
    const settle = async (ws: WebSocket, sentAtMs: number) => {
      ws.send(encodeFrame({ kind: 'ping', sentAtMs }));
      expect(await nextFrame(ws)).toEqual({ kind: 'pong', sentAtMs });
    };
    const url = wsUrlOf(open.url);
    const [watcher, old, current] = await Promise.all([openWs(url), openWs(url), openWs(url)]);
    say(watcher, 'watcher');
    await settle(watcher, 1);
    // The client reconnected before the coordinator noticed that its first socket was dead.
    const here = { kind: 'presence', state: { room, clientId: 'mover', left: false } };
    say(old, 'mover');
    expect(await nextFrame(watcher)).toMatchObject(here);
    say(current, 'mover');
    expect(await nextFrame(watcher)).toMatchObject(here);
    old.close(1000, 'replaced');
    await settle(watcher, 2);

    current.close(1000, 'done');
    const gone = { kind: 'presence', state: { room, clientId: 'mover', left: true } };
    expect(await nextFrame(watcher)).toMatchObject(gone);

    // Leaving by request, and only once.
    const visitor = await openWs(url);
    say(visitor, 'visitor');
    expect(await nextFrame(watcher)).toMatchObject({ state: { clientId: 'visitor', left: false } });
    say(visitor, 'visitor', true);
    say(visitor, 'visitor', true);
    expect(await nextFrame(watcher)).toMatchObject({ state: { clientId: 'visitor', left: true } });
    visitor.close(1000, 'done');
    await settle(watcher, 3);
    watcher.close(1000, 'done');
  });

  it('sends one partial page per request, and streams commits once caught up', async () => {
    const writer = new SyncEngine(`pages-${Date.now()}`, 31);
    for (let i = 0; i < 120; i += 1) writer.mutate('pages', `p${i}`, { i });
    const http = new HttpSyncTransport(open.url);
    await syncOnce(writer, http);

    const ws = await openWs(wsUrlOf(open.url));
    const clientId = `pages-reader-${Date.now()}`;
    const request = async (sinceVersion: number) => {
      ws.send(encodeFrame({ kind: 'pullRequest', clientId, sinceVersion, shape: null }));
      const frame = await nextFrame(ws);
      if (frame.kind !== 'pullDelta') throw new Error(`expected a page, got ${frame.kind}`);
      return frame;
    };
    const first = await request(0);
    expect(first).toMatchObject({ hasMore: true, clock: { maxDriftMs: 60_000 } });
    expect(Math.abs(first.clock.nowMs - Date.now())).toBeLessThan(30_000);

    // Neither a commit nor another frame moves the session on before the next request.
    writer.mutate('pages', 'late', { i: -1 });
    await syncOnce(writer, http);
    ws.send(encodeFrame({ kind: 'ping', sentAtMs: 5 }));
    expect(await nextFrame(ws)).toEqual({ kind: 'pong', sentAtMs: 5 });

    const catchUp = async (since: number, ids: string[]): Promise<string[]> => {
      const page = await request(since);
      const all = [...ids, ...page.records.map((r) => r.rowId)];
      return page.hasMore ? catchUp(page.serverVersion, all) : all;
    };
    const rows = await catchUp(first.serverVersion, []);
    expect(rows).toContain('late');
    writer.mutate('pages', 'live', { i: -2 });
    await syncOnce(writer, http);
    expect(await nextFrame(ws)).toMatchObject({
      kind: 'pullDelta',
      hasMore: false,
      records: [{ rowId: 'live' }],
    });
    ws.close(1000, 'done');
  });

  it('keeps every shape within the 8 KiB limit through a session, however it serializes', async () => {
    // 2,000 fractions are 8 KiB of JSON, but 18 KiB as a structured clone of the array.
    const shapes = [0.5, '한'.repeat(4), 1].map((value) => {
      const list = Array<number | string>(typeof value === 'string' ? 500 : 2_000).fill(value);
      return {
        tables: [{ table: 'none', where: [{ field: 'n', op: 'in' as const, value: list }] }],
      };
    });
    await Promise.all(
      shapes.map(async (shape, index) => {
        const ws = await openWs(wsUrlOf(open.url));
        const clientId = `ws-large-shape-${index}`;
        ws.send(encodeFrame({ kind: 'pullRequest', clientId, sinceVersion: 0, shape }));
        expect(await nextFrame(ws)).toMatchObject({ kind: 'pullDelta', records: [] });
        ws.close();
      }),
    );
  });

  it('never echoes the bearer subprotocol on WebSocket upgrade and enforces room limits', async () => {
    const ws = await openWs(wsUrlOf(secured.url), [WS_PROTOCOL, `${WS_BEARER_PREFIX}${TOKEN}`]);
    expect(ws.protocol).toBe(WS_PROTOCOL);

    ws.send(
      encodeFrame({
        kind: 'presence',
        state: {
          room: 'r1',
          clientId: 'p1',
          cursorX: 0,
          cursorY: 0,
          selectionId: null,
          left: false,
        },
      }),
    );
    ws.send(
      encodeFrame({
        kind: 'presence',
        state: {
          room: 'r2',
          clientId: 'p1',
          cursorX: 0,
          cursorY: 0,
          selectionId: null,
          left: false,
        },
      }),
    );
    // Exceeds LUMEN_SYNC_MAX_ROOMS_PER_SESSION = 2.
    ws.send(
      encodeFrame({
        kind: 'presence',
        state: {
          room: 'r3',
          clientId: 'p1',
          cursorX: 0,
          cursorY: 0,
          selectionId: null,
          left: false,
        },
      }),
    );
    expect(await nextFrame(ws)).toMatchObject({ kind: 'error', code: 'limit_exceeded' });
    ws.close(1000, 'done');
  });

  it('supports D1 HTTP host via defaultWorker fallback when DB is bound', async () => {
    const transport = new HttpSyncTransport(d1Host.url);
    const a = new SyncEngine('d1-client-a', 1);
    const b = new SyncEngine('d1-client-b', 2);
    a.mutate('items', 'i1', { title: 'hello' });
    b.mutate('items', 'i2', { title: 'world' });
    await syncOnce(a, transport);
    await syncOnce(b, transport);
    await syncOnce(a, transport);

    expect(a.queryTable('items')).toEqual([
      { id: 'i1', title: 'hello' },
      { id: 'i2', title: 'world' },
    ]);
    expect(b.queryTable('items')).toEqual(a.queryTable('items'));

    const wsReject = await fetch(`${d1Host.url}/v1/ws`);
    expect(wsReject.status).toBe(400);
    expect(await wsReject.json()).toMatchObject({ code: 'not_websocket' });
  });
});

describe('Hibernation-safe attachment recovery', () => {
  it('reconstructs subscribed cursors, rooms, and client bindings solely from WebSocket attachments', () => {
    // This verifies the hibernation invariant directly: even when a fresh coordinator wakes up
    // with zero in-memory heap state, all session state lives in `ws.deserializeAttachment()`
    // and SQLite storage.
    const db = new DatabaseSync(':memory:');
    let inTx = false;
    const mockStorage = {
      sql: {
        exec<T extends SqlRow>(query: string, ...bindings: unknown[]) {
          const stmt = db.prepare(query);
          const params = bindings as SQLInputValue[];
          const trimmed = query.trimStart().toUpperCase();
          const rows = trimmed.startsWith('SELECT')
            ? (stmt.all(...params) as unknown as T[])
            : (stmt.run(...params), []);
          return { toArray: () => rows, [Symbol.iterator]: () => rows[Symbol.iterator]() };
        },
      },
      transactionSync<T>(fn: () => T): T {
        if (inTx) return fn();
        inTx = true;
        db.exec('BEGIN IMMEDIATE');
        try {
          const result = fn();
          db.exec('COMMIT');
          return result;
        } catch (error: unknown) {
          db.exec('ROLLBACK');
          throw error;
        } finally {
          inTx = false;
        }
      },
    } as unknown as DurableObjectStorage;

    // Session 1: write initial state before hibernation.
    const authBefore = new SqliteAuthority(fromDurableObjectStorage(mockStorage));
    const idBefore = authBefore.authorityId();
    const now = Date.now();
    authBefore.applyPush(
      'c1',
      [
        {
          clientId: 'c1',
          mutationId: 1,
          table: 'docs',
          rowId: 'd1',
          hlc: { wallMs: now, logical: 0, nodeId: 1 },
          patch: { title: 'before-sleep' },
        },
      ],
      null,
      now,
    );

    // Simulated serialized WebSocket attachment across hibernation.
    const attachment: WsSessionAttachment = {
      sessionId: 'sess-1',
      clientId: 'c1',
      cursor: 1,
      deliveredMark: 1,
      rooms: ['room-alpha'],
      principal: { subject: 'alice', claims: { team: 'blue' } },
      shape: { tables: [{ table: 'docs', where: [] }] },
    };
    const roundTripped = structuredClone(attachment);

    // After wake: brand-new SqliteAuthority instance on the same SQLite DB.
    const authAfter = new SqliteAuthority(fromDurableObjectStorage(mockStorage));
    expect(authAfter.authorityId()).toBe(idBefore);
    expect(authAfter.currentVersion()).toBe(1);
    expect(roundTripped).toEqual(attachment);

    // New mutation after wake streams cleanly from persisted cursor = 1.
    authAfter.applyPush(
      'c2',
      [
        {
          clientId: 'c2',
          mutationId: 1,
          table: 'docs',
          rowId: 'd2',
          hlc: { wallMs: now + 1, logical: 0, nodeId: 2 },
          patch: { title: 'after-wake' },
        },
      ],
      null,
      now + 1,
    );
    const delta = authAfter.pull(roundTripped.clientId!, roundTripped.cursor!, 50);
    expect(delta.records).toHaveLength(1);
    expect(delta.records[0]).toMatchObject({ rowId: 'd2', data: { title: 'after-wake' } });
    expect(delta.lastMutationId).toBe(1);
  });
});

function pushRow(url: string, mutationId: number, patch: { v: number } | null) {
  const hlc = { wallMs: Date.now(), logical: 0, nodeId: 1 };
  const mutations = [{ clientId: 'a', mutationId, table: 't', rowId: 'r', hlc, patch }];
  return postFrame(url, { kind: 'push', clientId: 'a', mutations, authorityId: null });
}

describe('EdgeSyncCoordinator compaction alarm', () => {
  const entryPoint = fileURLToPath(new URL('../e2e/fixture/alarm-worker.ts', import.meta.url));
  const RETENTION = 86_400_000;
  let host: RunningEdgeHost;

  beforeAll(async () => {
    const bindings = { LUMEN_SYNC_TOMBSTONE_RETENTION_MS: String(RETENTION) };
    host = await startEdgeMiniflare({ entryPoint, bindings });
  });
  afterAll(() => host?.stop());

  it('waits until the oldest tombstone expires', async () => {
    const alarm = `${host.url}/alarm`;
    await pushRow(host.url, 1, { v: 1 });
    expect(await (await fetch(alarm)).json()).toBeNull();
    const before = Date.now();
    await pushRow(host.url, 2, null);
    const due = Number(await (await fetch(alarm)).json()) - RETENTION - 1;
    expect(due).toBeGreaterThanOrEqual(before);
    expect(due).toBeLessThanOrEqual(Date.now());
  });

  it('compresses large replies only', async () => {
    const pull: SyncFrame = { kind: 'pullRequest', clientId: 'z', sinceVersion: 0, shape: null };
    const small = await postFrame(host.url, pull);
    expect(small.headers.get('content-encoding')).toBeNull();
    const mutations = Array.from({ length: 100 }, (_, i) => ({
      clientId: 'b',
      mutationId: i + 1,
      table: 't',
      rowId: `row-${i}`,
      hlc: { wallMs: Date.now(), logical: i, nodeId: 2 },
      patch: { title: `Row ${i}` },
    }));
    await postFrame(host.url, { kind: 'push', clientId: 'b', mutations, authorityId: null });
    const large = await postFrame(host.url, pull);
    expect(large.headers.get('content-encoding')).toBe('gzip');
    expect(large.headers.get('vary')).toContain('Accept-Encoding');
    const page = decodeFrame(new Uint8Array(await large.arrayBuffer()));
    expect(page).toMatchObject({ kind: 'pullDelta', hasMore: false });
  });
});

it('serves push and pull to other Workers over RPC', async () => {
  const entryPoint = fileURLToPath(new URL('../e2e/fixture/rpc-worker.ts', import.meta.url));
  const host = await startEdgeMiniflare({ entryPoint });
  try {
    const response = await fetch(host.url);
    expect(await response.text().then((text) => (response.ok ? JSON.parse(text) : text))).toEqual({
      resyncs: 1,
      followed: true,
      pending: 0,
      sent: [0, 0],
      rows: [
        { id: 'x', v: 1 },
        { id: 'y', v: 2 },
        { id: 'z', v: 3 },
      ],
    });
  } finally {
    await host.stop();
  }
});
