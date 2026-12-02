import { describe, expect, it } from 'vitest';
import { type AuthoritativeDelta, SyncEngine } from '../src/index.js';

/**
 * `docs/design.md` §6 gate: with 1,000 rows in a table and 20 unacknowledged mutations, a
 * synchronous `mutate()` plus reading the projected table takes <= 0.5 ms at p95.
 *
 * Timing depends on the machine, so this runs via `mise run bench`, not in CI.
 */
const ROWS = 1_000;
const PENDING = 20;
const SAMPLES = 2_000;
const P95_GATE_MS = 0.5;

function percentile(sorted: readonly number[], q: number): number {
  return sorted[Math.min(sorted.length - 1, Math.floor(sorted.length * q))] ?? Number.NaN;
}

function seeded(): SyncEngine {
  const engine = new SyncEngine('bench', 1);
  const records: AuthoritativeDelta[] = [];
  for (let i = 0; i < ROWS; i += 1) {
    records.push({
      serverVersion: i + 1,
      table: 'issues',
      rowId: `iss-${String(i).padStart(4, '0')}`,
      hlc: { wallMs: 1_000 + i, logical: 0, nodeId: 2 },
      deleted: false,
      data: { title: `Issue ${i}`, done: i % 3 === 0, rank: i },
    });
  }
  engine.rebase({ serverVersion: ROWS, lastMutationId: 0, records }, 5_000);
  return engine;
}

describe('design gate: local optimistic write + projection', () => {
  it(`mutate() + queryTable() p95 <= ${P95_GATE_MS} ms with ${ROWS} rows and ${PENDING} pending`, () => {
    const engine = seeded();
    for (let i = 0; i < PENDING; i += 1) {
      engine.mutate('issues', `iss-${String(i).padStart(4, '0')}`, { done: true }, 6_000 + i);
    }
    expect(engine.queryTable('issues')).toHaveLength(ROWS);

    const samples: number[] = [];
    for (let i = 0; i < SAMPLES; i += 1) {
      const rowId = `iss-${String(i % ROWS).padStart(4, '0')}`;
      const started = performance.now();
      engine.mutate('issues', rowId, { title: `edit ${i}` }, 7_000 + i);
      engine.queryTable('issues');
      samples.push(performance.now() - started);
      if (engine.getStatus().pendingCount > PENDING) {
        // Keep the queue at the gate's size: acknowledge the oldest mutation without new records.
        const oldest = engine.pendingMutations()[0];
        engine.rebase({
          serverVersion: ROWS,
          lastMutationId: oldest?.mutationId ?? 0,
          records: [],
        });
      }
    }
    const sorted = samples.toSorted((a, b) => a - b);
    const p50 = percentile(sorted, 0.5);
    const p95 = percentile(sorted, 0.95);
    console.log(
      `mutate + projection (${ROWS} rows, ${PENDING} pending): p50 ${p50.toFixed(3)} ms · p95 ${p95.toFixed(3)} ms`,
    );
    expect(p95).toBeLessThanOrEqual(P95_GATE_MS);
  });
});
