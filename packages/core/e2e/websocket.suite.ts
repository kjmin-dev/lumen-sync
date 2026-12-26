import { afterEach, describe, expect, it } from 'vitest';
import {
  HttpSyncTransport,
  SyncEngine,
  syncOnce,
  WebSocketSyncClient,
  type WebSocketSyncOptions,
} from '../src/index.js';
import { sleep, startProxy, until, wsUrlOf } from './harness.js';

export interface WebSocketSuiteEndpoints {
  readonly authorityUrl: string;
  readonly securedAuthorityUrl: string;
  readonly authToken: string;
}

/** Subscribed and caught up: the first complete page of the current session has arrived. */
function ready(client: WebSocketSyncClient): boolean {
  const snap = client.getSnapshot();
  return snap.connection === 'open' && snap.attempt === 0;
}

function percentile(samples: readonly number[], p: number): number {
  const sorted = samples.toSorted((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.ceil((p / 100) * sorted.length) - 1)] ?? NaN;
}

/**
 * Registers the canonical WebSocket transport suite (push-to-peer latency, 50 forced TCP resets,
 * room presence, bearer subprotocol auth, and 1,200-row paged catch-up) against any host.
 */
export function registerWebSocketSuite(
  hostName: string,
  getEndpoints: () => WebSocketSuiteEndpoints,
): void {
  let sequence = 0;
  const running: WebSocketSyncClient[] = [];

  function engine(name: string): SyncEngine {
    sequence += 1;
    return new SyncEngine(`ws-${name}-${process.pid}-${sequence}-${Date.now()}`, 10_000 + sequence);
  }

  function table(name: string): string {
    return `ws_${name}_${process.pid}_${sequence}`;
  }

  function live(
    replica: SyncEngine,
    options: Partial<WebSocketSyncOptions> = {},
  ): WebSocketSyncClient {
    const client = new WebSocketSyncClient(replica, {
      url: wsUrlOf(getEndpoints().authorityUrl),
      initialBackoffMs: 5,
      maxBackoffMs: 50,
      heartbeatMs: 1_000,
      ...options,
    });
    running.push(client);
    client.start();
    return client;
  }

  async function authorityRows(tableName: string): Promise<readonly Record<string, unknown>[]> {
    const observer = engine('observer');
    await syncOnce(observer, new HttpSyncTransport(getEndpoints().authorityUrl));
    return observer.queryTable(tableName);
  }

  describe(`WebSocket transport against ${hostName}`, () => {
    afterEach(() => {
      for (const client of running.splice(0)) client.stop();
    });

    it('delivers one replica’s write to a peer in under 20 ms at p95', async () => {
      const writer = engine('writer');
      const reader = engine('reader');
      const notes = table('latency');
      const a = live(writer);
      const b = live(reader);
      await until(() => ready(a) && ready(b), 'both sessions');

      // Ten unmeasured writes first, so JIT warm-up does not count against the gate.
      const WARMUP = 10;
      const measure = async (i: number, samples: number[]): Promise<number[]> => {
        if (i === WARMUP + 50) return samples.slice(WARMUP);
        const rowId = `row-${i}`;
        const started = performance.now();
        const arrived = new Promise<number>((resolve) => {
          const check = () => {
            if (reader.queryTable(notes).some((row) => row.id === rowId)) {
              unsubscribe();
              resolve(performance.now() - started);
            }
          };
          const unsubscribe = reader.subscribe(check);
        });
        writer.mutate(notes, rowId, { i });
        return measure(i + 1, [...samples, await arrived]);
      };
      const samples = await measure(0, []);
      const p95 = percentile(samples, 95);
      console.info(
        `[${hostName}] push-to-peer delta over WebSocket: p50 ${percentile(samples, 50).toFixed(2)} ms, p95 ${p95.toFixed(2)} ms`,
      );
      expect(p95).toBeLessThan(20);
      await until(() => writer.getStatus().pendingCount === 0, 'writer retirement');
      expect(samples).toHaveLength(50);
      expect(reader.queryTable(notes)).toHaveLength(WARMUP + 50);
    });

    it('loses no mutation across 50 forced socket drops', async () => {
      const { authorityUrl } = getEndpoints();
      const http = new HttpSyncTransport(authorityUrl);
      const proxy = await startProxy(authorityUrl);
      try {
        const replica = engine('chaos');
        const notes = table('chaos');
        const client = live(replica, { url: wsUrlOf(proxy.url) });
        let written = 0;

        const round = async (drop: number, resets: number): Promise<number> => {
          if (drop === 50) return resets;
          // A new session, not the one just reset (its close event may still be in flight).
          await until(
            () =>
              client.getSnapshot().connection === 'open' && client.getSnapshot().sessions > drop,
            `session ${drop + 1}`,
          );
          for (let k = 0; k < 10; k += 1) {
            replica.mutate(notes, `row-${written}`, { n: written });
            written += 1;
          }
          // Reset at varying points: before, during, or after the push is applied.
          await sleep(drop % 7);
          const reset = proxy.resetAll();
          expect(reset).toBeGreaterThan(0);
          return round(drop + 1, resets + 1);
        };
        const resets = await round(0, 0);
        expect(resets).toBe(50);

        // The session after the last reset: until its close event arrives, the old one looks ready.
        await until(
          () =>
            client.getSnapshot().sessions > 50 &&
            replica.getStatus().pendingCount === 0 &&
            ready(client),
          'every mutation retired',
          30_000,
        );

        const rows = await authorityRows(notes);
        expect(rows).toHaveLength(500);
        expect(rows.every((row) => row['id'] === `row-${String(row['n'])}`)).toBe(true);
        expect(replica.queryTable(notes)).toEqual(rows);
        const page = await http.pull(replica.clientId, 0);
        expect(page.lastMutationId).toBe(500);
      } finally {
        await proxy.close();
      }
    });

    it('shares presence with the other sessions in the same room only', async () => {
      const one = live(engine('p1'));
      const two = live(engine('p2'));
      const elsewhere = live(engine('p3'));
      const room = table('room');
      // Presence set before connecting is sent once the session opens, which joins the room.
      two.sendPresence({ room, cursorX: 0, cursorY: 0, selectionId: null });
      elsewhere.sendPresence({ room: `${room}-other`, cursorX: 0, cursorY: 0, selectionId: null });
      await until(() => ready(one) && ready(two) && ready(elsewhere), 'sessions');
      await sleep(20);
      one.sendPresence({ room, cursorX: 40, cursorY: 2, selectionId: 'row-1' });

      await until(() => two.presence.activePeers(Date.now()).length > 0, 'presence fan-out');
      expect(two.presence.activePeers(Date.now())).toMatchObject([
        { clientId: expect.stringContaining('ws-p1-'), cursorX: 40, selectionId: 'row-1' },
      ]);
      // `one` joined after `two` announced itself; `two`'s heartbeat re-announces it.
      await until(() => one.presence.activePeers(Date.now()).length > 0, 'heartbeat re-announce');
      expect(one.presence.activePeers(Date.now())).toMatchObject([
        { clientId: expect.stringContaining('ws-p2-') },
      ]);
      expect(elsewhere.presence.activePeers(Date.now())).toEqual([]);

      // Leaving shows at once, not when the entry expires.
      one.leaveRoom(room);
      await until(() => two.activePeers().length === 0, 'the departure');
      one.sendPresence({ room, cursorX: 1, cursorY: 1, selectionId: null });
      await until(() => two.activePeers().length === 1, 'the return');
      one.stop();
      await until(() => two.activePeers().length === 0, 'the closed session');
    });

    it('authenticates with the bearer subprotocol', async () => {
      const { securedAuthorityUrl, authToken } = getEndpoints();
      const securedUrl = wsUrlOf(securedAuthorityUrl);
      const anonymous = live(engine('anon'), { url: securedUrl, maxBackoffMs: 1_000 });
      const authorized = live(engine('authz'), { url: securedUrl, token: authToken });
      await until(() => ready(authorized), 'authorized session');
      await until(() => anonymous.getSnapshot().attempt >= 2, 'anonymous retries');
      expect(anonymous.getSnapshot().sessions).toBe(0);

      const securedHttp = new HttpSyncTransport(securedAuthorityUrl);
      await expect(securedHttp.pull('x', 0)).rejects.toMatchObject({
        status: 401,
        code: 'unauthorized',
      });
      const withHeader = new HttpSyncTransport(securedAuthorityUrl, {
        headers: { authorization: `Bearer ${authToken}` },
      });
      await expect(withHeader.pull('x', 0)).resolves.toMatchObject({ lastMutationId: 0 });
    });

    it('catches fresh replicas up across many pull pages over HTTP and WebSocket', async () => {
      const http = new HttpSyncTransport(getEndpoints().authorityUrl);
      const writer = engine('bulk');
      const bulk = table('bulk');
      for (let i = 0; i < 1_200; i += 1) writer.mutate(bulk, `r${i}`, { i });
      const pushed = await syncOnce(writer, http);
      expect(pushed.receipt).toMatchObject({ appliedCount: 1_200, lastMutationId: 1_200 });
      expect(writer.getStatus().pendingCount).toBe(0);

      const viaHttp = engine('fresh-http');
      const round = await syncOnce(viaHttp, http);
      expect(round.pages).toBeGreaterThanOrEqual(1_200 / 50);
      expect(viaHttp.queryTable(bulk)).toHaveLength(1_200);

      const viaWs = engine('fresh-ws');
      live(viaWs);
      await until(() => viaWs.queryTable(bulk).length === 1_200, 'WebSocket catch-up');
      expect(viaWs.queryTable(bulk)).toEqual(viaHttp.queryTable(bulk));
    });
  });
}
