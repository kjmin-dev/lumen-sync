import { afterEach, describe, expect, it } from 'vitest';
import {
  HttpSyncTransport,
  MemoryReplicaStore,
  PersistedReplica,
  type ResyncReason,
  SyncEngine,
  syncOnce,
  WebSocketSyncClient,
} from '../src/index.js';
import { type Proxy, sleep, startProxy, until, wsUrlOf } from './harness.js';

export interface ResyncAuthorityOptions {
  readonly maxPullRecords?: number;
  readonly tombstoneRetentionMs?: number;
  readonly compactionIntervalMs?: number;
}

export interface ResyncAuthorityHandle {
  readonly url: string;
  readonly stop: () => Promise<void>;
}

async function healthz(baseUrl: string): Promise<{ serverVersion: number; authorityId: string }> {
  const body: unknown = await (await fetch(`${baseUrl}/healthz`)).json();
  if (
    typeof body !== 'object' ||
    body === null ||
    !('serverVersion' in body) ||
    !('authorityId' in body)
  ) {
    throw new Error('unexpected /healthz body');
  }
  return { serverVersion: Number(body.serverVersion), authorityId: String(body.authorityId) };
}

/**
 * Registers the canonical compaction and authority-replacement resync suite against any host.
 */
export function registerResyncSuite(
  hostName: string,
  spawnHost: (options?: ResyncAuthorityOptions) => Promise<ResyncAuthorityHandle>,
): void {
  const cleanups: (() => Promise<void> | void)[] = [];
  let sequence = 0;

  function uniqueId(name: string): string {
    sequence += 1;
    return `${name}-${process.pid}-${sequence}-${Date.now()}`;
  }

  async function authority(options?: ResyncAuthorityOptions): Promise<ResyncAuthorityHandle> {
    const started = await spawnHost(options);
    cleanups.push(() => started.stop());
    return started;
  }

  async function proxyTo(url: string): Promise<Proxy> {
    const proxy = await startProxy(url);
    cleanups.push(() => proxy.close());
    return proxy;
  }

  async function liveReplica(baseUrl: string) {
    const store = new MemoryReplicaStore();
    const replica = await PersistedReplica.open(store, { createClientId: () => uniqueId('live') });
    const client = new WebSocketSyncClient(replica.engine, {
      url: wsUrlOf(baseUrl),
      initialBackoffMs: 5,
      maxBackoffMs: 50,
    });
    const resyncs = new Set<ResyncReason>();
    replica.engine.subscribe(() => {
      const reason = replica.engine.getStatus().resyncing;
      if (reason) resyncs.add(reason);
    });
    client.start();
    cleanups.push(() => client.stop());
    const settled = () => {
      const status = replica.engine.getStatus();
      const snap = client.getSnapshot();
      return (
        status.pendingCount === 0 &&
        status.resyncing === null &&
        snap.connection === 'open' &&
        snap.attempt === 0
      );
    };
    return { store, replica, client, resyncs, settled };
  }

  async function freshView(baseUrl: string, table: string) {
    const observer = new SyncEngine(uniqueId('observer'), 99);
    await syncOnce(observer, new HttpSyncTransport(baseUrl));
    return observer.queryTable(table);
  }

  describe(`replicas against a compacted or replaced ${hostName} authority`, () => {
    afterEach(async () => {
      // Proxies close before the authorities behind them.
      for (const cleanup of cleanups.splice(0).toReversed()) {
        // oxlint-disable-next-line no-await-in-loop -- teardown order matters
        await cleanup();
      }
    });

    it('rebuilds a replica that was offline while tombstones were purged', async () => {
      const server = await authority({
        maxPullRecords: 20,
        tombstoneRetentionMs: 0,
        compactionIntervalMs: 25,
      });
      const http = new HttpSyncTransport(server.url);
      const writer = new SyncEngine(uniqueId('writer'), 1);
      for (let i = 0; i < 60; i += 1) writer.mutate('docs', `d${i}`, { n: i });
      await syncOnce(writer, http);

      const live = await liveReplica(server.url);
      await until(
        () => live.settled() && live.replica.engine.getStatus().serverVersion === 60,
        'initial catch-up',
      );
      live.replica.engine.setOnline(false);

      // While it is away: 30 rows are deleted, one is edited, and the tombstones are purged.
      for (let i = 0; i < 30; i += 1) writer.mutate('docs', `d${i}`, null);
      writer.mutate('docs', 'd30', { n: 300 });
      await syncOnce(writer, http);
      const deadline = Date.now() + 10_000;
      const purged = async (): Promise<void> => {
        if ((await http.pull('probe', 0)).compactedThrough === 90) return;
        if (Date.now() > deadline) throw new Error('tombstones were never purged');
        await sleep(10);
        return purged();
      };
      await purged();

      // It edits offline too; its edits survive the rebuild.
      live.replica.engine.mutate('docs', 'd40', { n: 400 });
      live.replica.engine.mutate('docs', 'mine', { n: -1 });
      await live.replica.flush();
      live.replica.engine.setOnline(true);
      await until(
        () => live.settled() && live.replica.engine.getStatus().serverVersion === 93,
        'rebuild after compaction',
      );

      expect([...live.resyncs]).toEqual(['compacted']);
      const truth = await freshView(server.url, 'docs');
      expect(live.replica.engine.queryTable('docs')).toEqual(truth);
      // 60 written − 30 deleted + `mine`.
      expect(truth).toHaveLength(31);
      expect(truth.find((r) => r.id === 'd0')).toBeUndefined();
      expect(truth.find((r) => r.id === 'd40')).toMatchObject({ n: 400 });
      // The rebuilt base was saved as well.
      await live.replica.flush();
      const saved = SyncEngine.restore(live.store.peek() ?? live.replica.engine.exportState());
      expect(saved.queryTable('docs')).toEqual(truth);
    });

    it('rebuilds against a replaced authority and re-sends its offline queue there', async () => {
      const [first, second] = await Promise.all([authority(), authority()]);
      const proxy = await proxyTo(first.url);
      const live = await liveReplica(proxy.url);
      for (const id of ['a1', 'a2', 'a3']) {
        live.replica.engine.mutate('docs', id, { on: 'first' });
      }
      await until(() => live.settled(), 'first authority');
      expect(live.replica.engine.authorityId).toBe((await healthz(first.url)).authorityId);

      live.replica.engine.setOnline(false);
      live.replica.engine.mutate('docs', 'q1', { queued: 1 });
      live.replica.engine.mutate('docs', 'q2', { queued: 2 });
      await live.replica.flush();

      // The authority behind the same URL is replaced by a new database with its own rows.
      proxy.retarget(second.url);
      proxy.resetAll();
      const other = new SyncEngine(uniqueId('other'), 2);
      for (let i = 0; i < 5; i += 1) other.mutate('docs', `b${i}`, { on: 'second' });
      await syncOnce(other, new HttpSyncTransport(second.url));

      const before = live.replica.engine.authorityId;
      live.replica.engine.setOnline(true);
      await until(
        () => live.settled() && live.replica.engine.authorityId !== before,
        'rebuild against the new authority',
      );
      expect(live.replica.engine.authorityId).toBe((await healthz(second.url)).authorityId);
      expect([...live.resyncs]).toEqual(['authority']);
      // Rows acknowledged only by the old authority went with it; the queue was re-sent.
      const truth = await freshView(second.url, 'docs');
      expect(truth.map((r) => r.id)).toEqual(['b0', 'b1', 'b2', 'b3', 'b4', 'q1', 'q2']);
      expect(live.replica.engine.queryTable('docs')).toEqual(truth);
      expect(live.replica.engine.exportState()).toMatchObject({
        ackedMutationId: 2,
        nextMutationId: 3,
        authorityId: live.replica.engine.authorityId,
      });
    });
  });
}
