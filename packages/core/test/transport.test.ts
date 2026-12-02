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
            receipt: { serverVersion: 1, lastMutationId: 1, appliedCount: 1, deduplicatedCount: 0 },
          }),
        );
      }
      return Promise.resolve(
        respond({ kind: 'pullDelta', serverVersion: 1, lastMutationId: 1, records: [] }),
      );
    };
    const transport = new HttpSyncTransport('http://authority.test/', { fetch: fetchImpl });
    const engine = new SyncEngine('c1', 1);
    const m = engine.mutate('t', 'r', { v: 1 }, 1_000);

    await expect(transport.push('c1', [m])).resolves.toMatchObject({ appliedCount: 1 });
    await expect(transport.pull('c1', 0)).resolves.toEqual({
      serverVersion: 1,
      lastMutationId: 1,
      records: [],
    });
    expect(seen.map((s) => s.url)).toEqual([
      'http://authority.test/v1/sync',
      'http://authority.test/v1/sync',
    ]);
    expect(seen[0]?.frame).toEqual({ kind: 'push', clientId: 'c1', mutations: [m] });
    expect(seen[1]?.frame).toEqual({ kind: 'pullRequest', clientId: 'c1', sinceVersion: 0 });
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

  it('skips the push when nothing is pending', async () => {
    const engine = new SyncEngine('c1', 1);
    const transport: SyncTransport = {
      push: () => Promise.reject(new Error('must not push')),
      pull: () => Promise.resolve({ serverVersion: 0, lastMutationId: 0, records: [] }),
    };
    await expect(syncOnce(engine, transport)).resolves.toMatchObject({ receipt: null });
  });
});
