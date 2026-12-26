import { describe, expect, it } from 'vitest';
import {
  DEFAULT_MUTATION_LIMITS,
  decodeFrame,
  encodeFrame,
  type RowFields,
  SyncEngine,
} from '../src/index.js';
import { pushBatches, utf8Length } from '../src/limits.js';

const HALF_EMOJI = 'hi 😀'.slice(0, 4);

describe('mutation limits', () => {
  it('measures UTF-8 like an encoder', () => {
    const encoder = new TextEncoder();
    const texts = ['', 'abc', 'é', '한글', '😀!', HALF_EMOJI, '\u{7ff}\u{800}\u{ffff}'];
    expect(texts.map(utf8Length)).toEqual(texts.map((text) => encoder.encode(text).length));
  });

  it('stores what the authority would read, so replica and authority agree', () => {
    const engine = new SyncEngine('c1', 1);
    const patch = { title: HALF_EMOJI, note: undefined, n: 1 } as unknown as RowFields;
    const mutation = engine.mutate('t', 'a', patch);
    expect(mutation.patch).toEqual({ title: 'hi \ufffd', n: 1 });
    expect(Object.keys(mutation.patch ?? {})).toEqual(['title', 'n']);
    expect(engine.queryTable('t')).toEqual([{ id: 'a', title: 'hi \ufffd', n: 1 }]);
    const push = {
      kind: 'push',
      clientId: 'c1',
      mutations: [mutation],
      authorityId: null,
    } as const;
    expect(decodeFrame(encodeFrame(push))).toEqual(push);
  });

  it('refuses undeliverable writes without changing anything', () => {
    const engine = new SyncEngine('c1', 1);
    const wide = Object.fromEntries(Array.from({ length: 257 }, (_, i) => [`f${i}`, i]));
    const heavy = Object.fromEntries(
      Array.from({ length: 20 }, (_, i) => [`f${i}`, 'x'.repeat(60_000)]),
    );
    const refused: readonly [string, string, unknown, RegExp][] = [
      ['', 'a', { n: 1 }, /table must not be empty/],
      ['t', '', { n: 1 }, /rowId must not be empty/],
      ['t', 'x'.repeat(257), null, /rowId is longer than 256 bytes/],
      ['t', HALF_EMOJI, null, /half of a surrogate pair/],
      ['t', 'a', { n: Number.NaN }, /finite number/],
      ['t', 'a', { n: Number.POSITIVE_INFINITY }, /finite number/],
      ['t', 'a', { n: [1] }, /must be a string/],
      ['t', 'a', { n: new Date(0) }, /must be a string/],
      ['t', 'a', { '': 1 }, /field name "" must not be empty/],
      ['t', 'a', { ['f'.repeat(257)]: 1 }, /field name .* is longer than 256 bytes/],
      ['t', 'a', { n: '한'.repeat(21_846) }, /`n` is longer than 65536 bytes/],
      ['t', 'a', wide, /257 fields in one patch/],
      ['t', 'a', heavy, /longer than 1048576 bytes as JSON/],
    ];
    for (const [table, rowId, patch, reason] of refused) {
      expect(() => engine.mutate(table, rowId, patch as RowFields | null, 1_000)).toThrow(reason);
    }
    expect(engine.pendingMutations()).toEqual([]);
    expect(engine.queryTable('t')).toEqual([]);
    const first = engine.mutate('t', 'a', { n: 'x'.repeat(65_536) }, 1_000);
    expect(first).toMatchObject({ mutationId: 1, hlc: { wallMs: 1_000, logical: 0 } });
  });

  it('takes other limits, for an authority that was given them', () => {
    const limits = { ...DEFAULT_MUTATION_LIMITS, maxValueBytes: 100_000 };
    const engine = new SyncEngine('c1', 1, 60_000, limits);
    expect(engine.mutate('t', 'a', { n: 'x'.repeat(90_000) }).mutationId).toBe(1);
  });

  it('refuses identities the wire cannot carry, and whole-numbers its clock', () => {
    for (const nodeId of [-1, 1.5, 2 ** 32, Number.NaN]) {
      expect(() => new SyncEngine('c1', nodeId)).toThrow(RangeError);
    }
    expect(() => new SyncEngine('x'.repeat(257), 1)).toThrow(RangeError);
    const engine = new SyncEngine('c1', 1);
    expect(engine.mutate('t', 'a', { n: 1 }, 1_000.7).hlc.wallMs).toBe(1_000);
  });

  it('repairs a saved queue that no authority could read', () => {
    const engine = new SyncEngine('c1', 1);
    engine.mutate('t', 'a', { title: 'x' });
    const state = engine.exportState();
    const pending = state.pending.map((m) => ({ ...m, patch: { title: HALF_EMOJI, n: 1 } }));
    const restored = SyncEngine.restore({ ...state, pending });
    expect(restored.pendingMutations()[0]?.patch).toEqual({ title: 'hi \ufffd', n: 1 });
  });

  it('splits pushes by count and by size, keeping their order', () => {
    const engine = new SyncEngine('c1', 1);
    for (const size of [10, 40_000, 40_000, 60_000, 10, 10]) {
      engine.mutate('t', 'a', { v: 'x'.repeat(size) });
    }
    const queue = engine.pendingMutations();
    const ids = (count: number, bytes: number) =>
      pushBatches(queue, count, bytes).map((batch) => batch.map((m) => m.mutationId));
    expect(ids(500, 100_000)).toEqual([
      [1, 2, 3],
      [4, 5, 6],
    ]);
    expect(ids(2, 100_000)).toEqual([[1, 2], [3], [4, 5], [6]]);
    // Larger than a push may be: alone, never dropped.
    expect(ids(500, 1_000)).toEqual([[1], [2], [3], [4], [5, 6]]);
    expect(pushBatches([], 500, 1_000)).toEqual([]);
    expect(() => pushBatches(queue, 0, 1_000)).toThrow(RangeError);
  });
});
