import { describe, expect, it } from 'vitest';
import {
  compareHlc,
  DEFAULT_MUTATION_LIMITS,
  HttpSyncTransport,
  type MutationRejection,
  type PendingMutation,
  type PushReceipt,
  type RowFields,
  SyncEngine,
  SyncHttpError,
  syncOnce,
} from '../src/index.js';

/** Deterministic xorshift PRNG matching the Rust convergence fixture's approach. */
function rng(seed: number): (n: number) => number {
  let state = seed >>> 0 || 1;
  return (n) => {
    state ^= state << 13;
    state >>>= 0;
    state ^= state >>> 17;
    state ^= state << 5;
    state >>>= 0;
    return state % n;
  };
}

const FAST_BY_MS = 3 * 86_400_000;

/** A device clock that is days ahead. */
function fast(): number {
  return Date.now() + FAST_BY_MS;
}

/** Lets the wall clock advance so the next HLC tick is strictly later in physical time. */
function tick(): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, 5));
}

/**
 * Registers the canonical multi-client convergence test suite against any Lumen Sync authority
 * host (`lumen-sync-server`, `@lumen-sync/edge` Durable Object SQLite, or `@lumen-sync/edge` D1).
 */
export function registerConvergenceSuite(hostName: string, getAuthorityUrl: () => string): void {
  let sequence = 0;

  function transport(): HttpSyncTransport {
    return new HttpSyncTransport(getAuthorityUrl());
  }

  /** Every replica gets a client id and node id the shared authority has never seen. */
  function replica(name: string): SyncEngine {
    sequence += 1;
    return new SyncEngine(`${name}-${process.pid}-${sequence}-${Date.now()}`, sequence * 7 + 1);
  }

  function table(name: string): string {
    return `${name}_${process.pid}_${sequence}`;
  }

  async function authorityView(tableName: string): Promise<readonly RowFields[]> {
    const observer = replica('observer');
    await syncOnce(observer, transport());
    return observer.queryTable(tableName);
  }

  describe(`TypeScript replicas against ${hostName}`, () => {
    it('converges two offline replicas after 500 interleaved edits with one push + pull round each', async () => {
      const http = transport();
      const a = replica('a');
      const b = replica('b');
      const tasks = table('tasks');
      const next = rng(0x5eed);
      // Stamp the offline edits in the past so later tests' replicas, which observe these clocks
      // when they pull, are not pinned to a future wall time.
      const base = Date.now() - 1_000;

      for (let i = 0; i < 500; i += 1) {
        const target = next(2) === 0 ? a : b;
        const rowId = `r${next(15)}`;
        // Coarse clock so many edits share a wall millisecond and resolve by logical/node order.
        const now = base + Math.floor(i / 4);
        if (next(7) === 0) {
          target.mutate(tasks, rowId, null, now);
        } else {
          const field = ['title', 'done', 'rank'][next(3)] ?? 'title';
          target.mutate(
            tasks,
            rowId,
            { [field]: field === 'done' ? i % 2 === 0 : `${i}`, by: target.clientId },
            now,
          );
        }
      }
      expect(a.getStatus().pendingCount + b.getStatus().pendingCount).toBe(500);

      // Partition heals: both replicas push their offline queues, then both pull.
      await http.push(a.clientId, a.pendingMutations(), null);
      await http.push(b.clientId, b.pendingMutations(), null);
      const [roundA, roundB] = await Promise.all([syncOnce(a, http), syncOnce(b, http)]);
      // syncOnce re-pushed everything; the authority deduplicated all of it.
      expect(roundA.receipt?.appliedCount).toBe(0);
      expect(roundB.receipt?.appliedCount).toBe(0);

      expect(a.getStatus().pendingCount).toBe(0);
      expect(b.getStatus().pendingCount).toBe(0);
      const truth = await authorityView(tasks);
      expect(truth.length).toBeGreaterThan(0);
      expect(a.queryTable(tasks)).toEqual(truth);
      expect(b.queryTable(tasks)).toEqual(truth);
    });

    it('applies an identical batch exactly once across 10 retries', async () => {
      const http = transport();
      const a = replica('retry');
      const notes = table('notes');
      a.mutate(notes, 'n1', { body: 'one' });
      a.mutate(notes, 'n2', { body: 'two' });
      const batch = a.pendingMutations();

      const first = await http.push(a.clientId, batch, null);
      expect(first).toMatchObject({ appliedCount: 2, deduplicatedCount: 0, lastMutationId: 2 });
      const retries = await Array.from({ length: 10 }).reduce<Promise<PushReceipt[]>>(
        // Retries are deliberately sequential, as a client resending after timeouts would be.
        async (done) => [...(await done), await http.push(a.clientId, batch, null)],
        Promise.resolve([]),
      );
      expect(retries).toEqual(
        Array.from({ length: 10 }, () => ({ ...first, appliedCount: 0, deduplicatedCount: 2 })),
      );
    });

    it('preserves an unacknowledged mutation over the authoritative base during a partial rebase', async () => {
      const http = transport();
      const a = replica('partial');
      const tasks = table('tasks');
      const m1 = a.mutate(tasks, 't1', { title: 'Draft', done: false });
      const receipt = await http.push(a.clientId, [m1], null);
      a.mutate(tasks, 't1', { done: true });

      // One complete page holding just the row m1 produced (earlier suites filled other pages).
      const bundle = await http.pull(a.clientId, receipt.serverVersion - 1);
      expect(bundle.hasMore).toBe(false);
      expect(bundle.lastMutationId).toBe(1);
      a.rebase(bundle);
      expect(a.getStatus().pendingCount).toBe(1);
      expect(a.queryTable(tasks)).toEqual([{ id: 't1', title: 'Draft', done: true }]);

      await syncOnce(a, http);
      expect(a.getStatus().pendingCount).toBe(0);
      expect(await authorityView(tasks)).toEqual([{ id: 't1', title: 'Draft', done: true }]);
    });

    it('keeps a row deleted when an older concurrent edit arrives after the delete', async () => {
      const http = transport();
      const a = replica('del-a');
      const b = replica('del-b');
      const tasks = table('tasks');
      a.mutate(tasks, 't1', { title: 'shared' });
      await syncOnce(a, http);
      await syncOnce(b, http);

      await tick();
      const olderEdit = b.mutate(tasks, 't1', { done: true }); // offline edit, older HLC
      await tick();
      const newerDelete = a.mutate(tasks, 't1', null); // newer delete, but B pushes its edit last
      expect(compareHlc(olderEdit.hlc, newerDelete.hlc)).toBeLessThan(0);
      await syncOnce(a, http);
      await syncOnce(b, http);
      await syncOnce(a, http);

      expect(await authorityView(tasks)).toEqual([]);
      expect(a.queryTable(tasks)).toEqual([]);
      expect(b.queryTable(tasks)).toEqual([]);
    });

    it('merges concurrent edits to different fields of one row', async () => {
      const http = transport();
      const a = replica('field-a');
      const b = replica('field-b');
      const tasks = table('tasks');
      a.mutate(tasks, 't1', { title: 'base', done: false });
      await syncOnce(a, http);
      await syncOnce(b, http);

      await tick();
      const older = b.mutate(tasks, 't1', { done: true }); // older HLC, different field
      await tick();
      const newer = a.mutate(tasks, 't1', { title: 'renamed by A' }); // newer HLC, other field
      expect(compareHlc(older.hlc, newer.hlc)).toBeLessThan(0);
      await syncOnce(a, http);
      await syncOnce(b, http);
      await syncOnce(a, http);

      // Row-level LWW would drop B's older patch; field-level LWW keeps both edits.
      const expected = [{ id: 't1', title: 'renamed by A', done: true }];
      expect(a.queryTable(tasks)).toEqual(expected);
      expect(b.queryTable(tasks)).toEqual(expected);
    });

    it('delivers a queue around a mutation the authority cannot store', async () => {
      // Limits looser than the authority's stand in for a client that does not check at all.
      const limits = { ...DEFAULT_MUTATION_LIMITS, maxValueBytes: 200_000 };
      const a = new SyncEngine(`loose-${process.pid}-${Date.now()}`, 77, 60_000, limits);
      const notes = table('refused');
      const rejected: MutationRejection[] = [];
      a.onRejected((rejection) => rejected.push(rejection));
      a.mutate(notes, 'n1', { body: 'before 😀'.slice(0, 8) });
      a.mutate(notes, 'n2', { body: 'x'.repeat(70_000) });
      a.mutate(notes, 'n3', { body: 'behind' });
      await syncOnce(a, transport());
      expect(a.getStatus().pendingCount).toBe(0);
      expect(rejected).toMatchObject([
        { mutationId: 2, reason: expect.stringContaining('longer than 65536 bytes') },
      ]);
      expect(a.queryTable(notes)).toEqual([
        { id: 'n1', body: 'before \ufffd' },
        { id: 'n3', body: 'behind' },
      ]);
    });

    it('syncs a device whose clock is days ahead', async () => {
      const a = replica('fast');
      const b = replica('peer');
      const notes = table('fast');
      a.mutate(notes, 'n1', { v: 1 }, fast());
      a.mutate(notes, 'n1', { v: 2 }, fast());
      await syncOnce(a, transport(), fast);
      expect(a.getStatus().pendingCount).toBe(0);
      expect(Math.abs(a.clockSkewMs - FAST_BY_MS)).toBeLessThan(10_000);
      a.mutate(notes, 'n2', { v: 3 }, fast());
      await syncOnce(a, transport(), fast);
      await syncOnce(b, transport());
      expect(b.queryTable(notes)).toEqual([
        { id: 'n1', v: 2 },
        { id: 'n2', v: 3 },
      ]);
    });

    it('drains a queue larger than one request', async () => {
      const a = replica('heavy');
      const notes = table('heavy');
      for (let i = 0; i < 80; i += 1) a.mutate(notes, `n${i}`, { body: 'x'.repeat(60_000) });
      await syncOnce(a, transport());
      expect(a.getStatus().pendingCount).toBe(0);
      expect(a.queryTable(notes)).toHaveLength(80);
    });

    it('reports rejected pushes with stable error codes and no side effects', async () => {
      const http = transport();
      const a = replica('reject');
      const notes = table('notes');
      const m1 = a.mutate(notes, 'n1', { body: 'x' });
      const gap: PendingMutation = { ...m1, mutationId: 3 };
      await expect(http.push(a.clientId, [gap], null)).rejects.toMatchObject({
        status: 422,
        code: 'mutation_gap',
      });

      const rogue: PendingMutation = {
        ...m1,
        hlc: { ...m1.hlc, wallMs: Date.now() + 3_600_000 },
      };
      const error = await http.push(a.clientId, [rogue], null).catch((e: unknown) => e);
      expect(error).toBeInstanceOf(SyncHttpError);
      expect(error).toMatchObject({ code: 'clock_drift_exceeded' });

      await expect(http.push('someone-else', [m1], null)).rejects.toMatchObject({
        code: 'invalid_push',
      });
      const bundle = await http.pull(a.clientId, 0);
      expect(bundle.lastMutationId).toBe(0);
    });
  });
}
