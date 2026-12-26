import { readFileSync } from 'node:fs';
import { describe, expect, it } from 'vitest';
import { decodeFrame, encodeFrame, FrameDecodeError, type SyncFrame } from '../src/index.js';

/** Expected frames for the byte fixtures written by `crates/lumen-sync-core/tests/wire_fixtures.rs`. */
const FIXTURES: Readonly<Record<string, SyncFrame>> = {
  push: {
    kind: 'push',
    clientId: 'client-a',
    mutations: [
      {
        clientId: 'client-a',
        mutationId: 1,
        table: 'issues',
        rowId: 'iss-1',
        hlc: { wallMs: 1_764_590_000_000, logical: 2, nodeId: 101 },
        patch: { done: false, rank: 1.5, title: 'Wire parity' },
      },
      {
        clientId: 'client-a',
        mutationId: 2,
        table: 'issues',
        rowId: 'iss-0',
        hlc: { wallMs: 1_764_590_000_001, logical: 0, nodeId: 101 },
        patch: null,
      },
    ],
    authorityId: '5f0c2a9e41d84b7c9a1e3d6b8f2c4e10',
  },
  push_ack: {
    kind: 'pushAck',
    receipt: {
      serverVersion: 9,
      lastMutationId: 2,
      appliedCount: 1,
      deduplicatedCount: 1,
      rejections: [
        {
          mutationId: 2,
          table: 'issues',
          rowId: 'iss-0',
          reason: 'only the owner may delete an issue',
        },
      ],
    },
  },
  pull_request: { kind: 'pullRequest', sinceVersion: 7, clientId: 'client-b', shape: null },
  pull_request_shape: {
    kind: 'pullRequest',
    sinceVersion: 0,
    clientId: 'client-b',
    shape: {
      tables: [
        {
          table: 'issues',
          where: [
            { field: 'done', op: 'eq', value: false },
            { field: 'project', op: 'in', value: ['p-1', 'p-2'] },
          ],
        },
        { table: 'labels', where: [] },
      ],
    },
  },
  pull_delta: {
    kind: 'pullDelta',
    serverVersion: 9,
    lastMutationId: 2,
    records: [
      {
        serverVersion: 8,
        table: 'issues',
        rowId: 'iss-0',
        hlc: { wallMs: 1_764_590_000_001, logical: 0, nodeId: 101 },
        deleted: true,
        data: {},
      },
      {
        serverVersion: 9,
        table: 'issues',
        rowId: 'iss-1',
        hlc: { wallMs: 1_764_590_000_000, logical: 2, nodeId: 101 },
        deleted: false,
        data: { done: false, note: null, rank: 1.5, title: 'Wire parity' },
      },
    ],
    hasMore: true,
    authorityId: '5f0c2a9e41d84b7c9a1e3d6b8f2c4e10',
    compactedThrough: 4,
    viewId: '8c5d1f0e2b7a9634',
    clock: { nowMs: 1_764_590_000_200, maxDriftMs: 60_000 },
  },
  presence: {
    kind: 'presence',
    state: {
      room: 'board-1',
      clientId: 'client-a',
      cursorX: -12,
      cursorY: 480,
      selectionId: null,
      left: false,
    },
  },
  ping: { kind: 'ping', sentAtMs: 1_764_590_000_123 },
  pong: { kind: 'pong', sentAtMs: 1_764_590_000_123 },
  error: { kind: 'error', code: 'mutation_gap', message: 'expected mutation_id 3, received 5' },
};

function fixtureBytes(name: string): Uint8Array {
  const hex = readFileSync(new URL(`../../../fixtures/wire/${name}.hex`, import.meta.url), 'utf8');
  const digits = hex.trim();
  const out = new Uint8Array(digits.length / 2);
  for (let i = 0; i < out.length; i += 1) {
    out[i] = Number.parseInt(digits.slice(i * 2, i * 2 + 2), 16);
  }
  return out;
}

function frameWith(payload: string, tag: number): Uint8Array {
  const body = new TextEncoder().encode(payload);
  const out = new Uint8Array(8 + body.length);
  out.set([0x4c, 0x53, 1, tag]);
  new DataView(out.buffer).setUint32(4, body.length, false);
  out.set(body, 8);
  return out;
}

describe('LS frame codec parity with lumen_sync_core::SyncFrame', () => {
  for (const [name, frame] of Object.entries(FIXTURES)) {
    it(`decodes and re-encodes the Rust ${name} fixture byte-for-byte`, () => {
      const bytes = fixtureBytes(name);
      expect(decodeFrame(bytes)).toEqual(frame);
      expect(encodeFrame(frame)).toEqual(bytes);
    });
  }

  it('decodes frames that sit at a non-zero offset of a larger buffer', () => {
    const bytes = fixtureBytes('ping');
    const padded = new Uint8Array(bytes.length + 3);
    padded.set(bytes, 3);
    expect(decodeFrame(padded.subarray(3))).toEqual(FIXTURES['ping']);
  });

  describe('rejects corrupt frames', () => {
    const good = fixtureBytes('ping');
    const corrupt: readonly [string, Uint8Array][] = [
      ['short', good.subarray(0, 7)],
      ['magic', Uint8Array.from([0x4c, 0x54, ...good.subarray(2)])],
      ['version', Uint8Array.from([0x4c, 0x53, 2, ...good.subarray(3)])],
      ['length', good.subarray(0, good.length - 1)],
      ['tag', Uint8Array.from([0x4c, 0x53, 1, 7, ...good.subarray(4)])],
      ['json', frameWith('{nope', 6)],
      ['kind', frameWith('{"kind":"teleport"}', 6)],
      ['unsafe int', frameWith('{"kind":"ping","sentAtMs":9007199254740993}', 6)],
      ['negative', frameWith('{"kind":"ping","sentAtMs":-1}', 6)],
      [
        'missing hasMore',
        frameWith(
          '{"kind":"pullDelta","serverVersion":1,"lastMutationId":0,"records":[],"authorityId":"a","compactedThrough":0}',
          4,
        ),
      ],
      [
        'missing authorityId',
        frameWith(
          '{"kind":"pullDelta","serverVersion":1,"lastMutationId":0,"records":[],"hasMore":false,"compactedThrough":0}',
          4,
        ),
      ],
      [
        'numeric push authorityId',
        frameWith('{"kind":"push","clientId":"c","mutations":[],"authorityId":7}', 1),
      ],
      [
        'missing viewId',
        frameWith(
          '{"kind":"pullDelta","serverVersion":1,"lastMutationId":0,"records":[],"hasMore":false,"authorityId":"a","compactedThrough":0}',
          4,
        ),
      ],
      [
        'missing clock',
        frameWith(
          '{"kind":"pullDelta","serverVersion":1,"lastMutationId":0,"records":[],"hasMore":false,"authorityId":"a","compactedThrough":0,"viewId":""}',
          4,
        ),
      ],
      [
        'unknown shape op',
        frameWith(
          '{"kind":"pullRequest","sinceVersion":0,"clientId":"c","shape":{"tables":[{"table":"t","where":[{"field":"f","op":"like","value":"x"}]}]}}',
          3,
        ),
      ],
      [
        'in without a list',
        frameWith(
          '{"kind":"pullRequest","sinceVersion":0,"clientId":"c","shape":{"tables":[{"table":"t","where":[{"field":"f","op":"in","value":"x"}]}]}}',
          3,
        ),
      ],
      ['error without code', frameWith('{"kind":"error","message":"x"}', 8)],
      [
        'nested field',
        frameWith(
          '{"kind":"pullDelta","serverVersion":1,"lastMutationId":0,"records":[{"serverVersion":1,"table":"t","rowId":"r","hlc":{"wallMs":1,"logical":0,"nodeId":1},"deleted":false,"data":{"x":{"y":1}}}],"hasMore":false}',
          4,
        ),
      ],
      [
        'logical overflow',
        frameWith(
          '{"kind":"pullDelta","serverVersion":1,"lastMutationId":0,"records":[{"serverVersion":1,"table":"t","rowId":"r","hlc":{"wallMs":1,"logical":65536,"nodeId":1},"deleted":false,"data":{}}],"hasMore":false}',
          4,
        ),
      ],
    ];

    it.each(corrupt)('%s', (_label, bytes) => {
      expect(() => decodeFrame(bytes)).toThrow(FrameDecodeError);
    });
  });
});
