import { describe, expect, it } from 'vitest';
import {
  decodeFrame,
  encodeFrame,
  type FetchLike,
  HttpSyncTransport,
  type PendingMutation,
  type PullBundle,
  type PushReceipt,
  SyncEngine,
  type SyncFrame,
  SyncHttpError,
  syncOnce,
  type SyncTransport,
} from '../src/index.js';

function respond(frame: SyncFrame): Response {
  return new Response(encodeFrame(frame), {
    status: 200,
    headers: { 'content-type': 'application/octet-stream' },
  });
}

const rejectWithGap: FetchLike = () =>
  Promise.resolve(
    new Response(JSON.stringify({ code: 'mutation_gap', message: 'expected 1, received 3' }), {
      status: 422,
    }),
  );

describe('HttpSyncTransport', () => {
  it('posts LS frames to /v1/sync and decodes the replies', async () => {
    const seen: { url: string; frame: SyncFrame }[] = [];
    const fetchImpl: FetchLike = (url, init) => {
      const frame = decodeFrame(init.body);
      seen.push({ url, frame });
      expect(init.headers['content-type']).toBe('application/octet-stream');
      if (frame.kind === 'push') {
        return Promise.resolve(
          respond({
            kind: 'pushAck',
            receipt: {
              serverVersion: 1,
              lastMutationId: 1,
              appliedCount: 1,
              deduplicatedCount: 0,
              rejections: [],
            },
          }),
        );
      }
      return Promise.resolve(
        respond({
          kind: 'pullDelta',
          serverVersion: 1,
          lastMutationId: 1,
          records: [],
          hasMore: false,
          authorityId: 'auth-1',
          compactedThrough: 0,
          viewId: '',
          clock: { nowMs: 1_000, maxDriftMs: 60_000 },
        }),
      );
    };
    const transport = new HttpSyncTransport('http://authority.test/', { fetch: fetchImpl });
    const engine = new SyncEngine('c1', 1);
    const m = engine.mutate('t', 'r', { v: 1 }, 1_000);

    await expect(transport.push('c1', [m], 'auth-1')).resolves.toMatchObject({ appliedCount: 1 });
    await expect(transport.pull('c1', 0)).resolves.toEqual({
      serverVersion: 1,
      lastMutationId: 1,
      records: [],
      hasMore: false,
      clock: { nowMs: 1_000, maxDriftMs: 60_000 },
      authorityId: 'auth-1',
      compactedThrough: 0,
      viewId: '',
    });
    expect(seen.map((s) => s.url)).toEqual([
      'http://authority.test/v1/sync',
      'http://authority.test/v1/sync',
    ]);
    expect(seen[0]?.frame).toEqual({
      kind: 'push',
      clientId: 'c1',
      mutations: [m],
      authorityId: 'auth-1',
    });
    expect(seen[1]?.frame).toEqual({
      kind: 'pullRequest',
      clientId: 'c1',
      sinceVersion: 0,
      shape: null,
    });
  });

  it('surfaces authority error codes as SyncHttpError', async () => {
    const transport = new HttpSyncTransport('', { fetch: rejectWithGap });
    const error = await transport.pull('c1', 0).catch((e: unknown) => e);
    expect(error).toBeInstanceOf(SyncHttpError);
    expect(error).toMatchObject({ status: 422, code: 'mutation_gap' });

    const plain = new HttpSyncTransport('', {
      fetch: () => Promise.resolve(new Response('gateway down', { status: 502 })),
    });
    await expect(plain.pull('c1', 0)).rejects.toMatchObject({ status: 502, code: 'http_error' });
  });

  it('rejects a reply of the wrong kind', async () => {
    const transport = new HttpSyncTransport('', {
      fetch: () => Promise.resolve(respond({ kind: 'pong', sentAtMs: 1 })),
    });
    await expect(transport.pull('c1', 0)).rejects.toMatchObject({ code: 'unexpected_frame' });
  });
});

function row(serverVersion: number) {
  return {
    serverVersion,
    table: 't',
    rowId: `r${serverVersion - 1}`,
    hlc: { wallMs: 1_000, logical: 0, nodeId: 1 },
    deleted: false,
    data: { i: serverVersion - 1 },
  };
}

describe('syncOnce', () => {
  it('retires pending mutations only through the pull, and keeps edits made mid-flight', async () => {
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'r1', { v: 1 }, 1_000);
    const calls: string[] = [];
    let pushed: readonly PendingMutation[] = [];

    const transport: SyncTransport = {
      push(clientId, mutations): Promise<PushReceipt> {
        calls.push(`push:${clientId}:${mutations.length}`);
        pushed = mutations;
        // The push ack alone must not retire anything.
        expect(engine.getStatus().pendingCount).toBe(1);
        // The user keeps typing while the request is in flight.
        engine.mutate('t', 'r2', { v: 2 }, 1_001);
        return Promise.resolve({
          serverVersion: 1,
          lastMutationId: 1,
          appliedCount: 1,
          deduplicatedCount: 0,
          rejections: [],
        });
      },
      pull(clientId, sinceVersion): Promise<PullBundle> {
        calls.push(`pull:${clientId}:${sinceVersion}`);
        return Promise.resolve({
          serverVersion: 1,
          lastMutationId: 1,
          records: [
            {
              serverVersion: 1,
              table: 't',
              rowId: 'r1',
              hlc: { wallMs: 1_000, logical: 0, nodeId: 1 },
              deleted: false,
              data: { v: 1 },
            },
          ],
        });
      },
    };

    const result = await syncOnce(engine, transport, () => 1_010);
    expect(calls).toEqual(['push:c1:1', 'pull:c1:0']);
    expect(pushed.map((m) => m.mutationId)).toEqual([1]);
    expect(result.receipt?.appliedCount).toBe(1);
    expect(engine.pendingMutations().map((m) => m.mutationId)).toEqual([2]);
    expect(engine.queryTable('t')).toEqual([
      { id: 'r1', v: 1 },
      { id: 'r2', v: 2 },
    ]);
  });

  it('pushes long queues in batches and pulls every page before retiring', async () => {
    const engine = new SyncEngine('c1', 1);
    for (let i = 0; i < 5; i += 1) engine.mutate('t', `r${i}`, { i }, 1_000 + i);
    const pushes: number[][] = [];
    const pulls: number[] = [];
    const pendingAtPull: number[] = [];
    const transport: SyncTransport = {
      push(_clientId, mutations) {
        pushes.push(mutations.map((m) => m.mutationId));
        const last = mutations.at(-1)?.mutationId ?? 0;
        return Promise.resolve({
          serverVersion: last,
          lastMutationId: last,
          appliedCount: mutations.length,
          deduplicatedCount: 1,
          rejections: [],
        });
      },
      pull(_clientId, sinceVersion) {
        pulls.push(sinceVersion);
        pendingAtPull.push(engine.getStatus().pendingCount);
        const records = [row(sinceVersion + 1), row(sinceVersion + 2)].filter(
          (r) => r.serverVersion <= 5,
        );
        const through = records.at(-1)?.serverVersion ?? sinceVersion;
        return Promise.resolve({
          serverVersion: through,
          lastMutationId: 5,
          records,
          hasMore: through < 5,
        });
      },
    };

    const result = await syncOnce(engine, transport, () => 2_000, { maxPushBatch: 2 });
    expect(pushes).toEqual([[1, 2], [3, 4], [5]]);
    expect(result.receipt).toEqual({
      serverVersion: 5,
      lastMutationId: 5,
      appliedCount: 5,
      deduplicatedCount: 3,
      rejections: [],
    });
    expect(pulls).toEqual([0, 2, 4]);
    // Partial pages report the watermark, yet nothing is retired until the last page.
    expect(pendingAtPull).toEqual([5, 5, 5]);
    expect(result.pages).toBe(3);
    expect(engine.getStatus()).toMatchObject({ pendingCount: 0, serverVersion: 5 });
    expect(engine.queryTable('t')).toHaveLength(5);
  });

  it('restamps the queue of a fast clock and retries the push once', async () => {
    const DAY = 86_400_000;
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'a', { v: 1 }, DAY + 1_000);
    engine.mutate('t', 'a', { v: 2 }, DAY + 1_001);
    const accepted: number[] = [];
    let knowsTime = true;
    const transport: SyncTransport = {
      push(_clientId, mutations) {
        if (mutations.some((m) => m.hlc.wallMs > 61_000)) {
          return Promise.reject(new SyncHttpError(422, 'clock_drift_exceeded', 'too far ahead'));
        }
        accepted.push(...mutations.map((m) => m.hlc.logical));
        return Promise.resolve({
          serverVersion: 1,
          lastMutationId: 2,
          appliedCount: 2,
          deduplicatedCount: 0,
          rejections: [],
        });
      },
      pull: () =>
        Promise.resolve({
          serverVersion: 1,
          lastMutationId: knowsTime ? accepted.length : 0,
          records: [],
          ...(knowsTime ? { clock: { nowMs: 1_000, maxDriftMs: 60_000 } } : {}),
        }),
    };
    await syncOnce(engine, transport, () => DAY + 1_002);
    expect(accepted).toEqual([1, 2]);
    expect(engine.getStatus().pendingCount).toBe(0);
    expect(engine.clockSkewMs).toBe(DAY + 2);

    // Without the authority's time there is nothing to correct by: the error surfaces.
    knowsTime = false;
    const lost = new SyncEngine('c2', 2);
    lost.mutate('t', 'a', { v: 1 }, DAY);
    await expect(syncOnce(lost, transport, () => DAY)).rejects.toMatchObject({
      code: 'clock_drift_exceeded',
    });
  });

  it('refuses a partial page that does not advance', async () => {
    const engine = new SyncEngine('c1', 1);
    const transport: SyncTransport = {
      push: () => Promise.reject(new Error('must not push')),
      pull: () =>
        Promise.resolve({ serverVersion: 0, lastMutationId: 0, records: [], hasMore: true }),
    };
    await expect(syncOnce(engine, transport)).rejects.toMatchObject({ code: 'stalled_pull' });
  });

  it('skips the push when nothing is pending', async () => {
    const engine = new SyncEngine('c1', 1);
    const transport: SyncTransport = {
      push: () => Promise.reject(new Error('must not push')),
      pull: () => Promise.resolve({ serverVersion: 0, lastMutationId: 0, records: [] }),
    };
    await expect(syncOnce(engine, transport)).resolves.toMatchObject({ receipt: null });
  });
});
