import {
  type PendingMutation,
  type ReplicaChange,
  type ReplicaMeta,
  type ReplicaState,
  type StoredRow,
  SyncEngine,
} from './engine.js';
import type { MutationLimits } from './limits.js';

/**
 * Durable home of one replica (`docs/design.md` §6). `write` must apply its changes atomically
 * and in order: after a crash the store holds the state before or after the whole batch, never
 * part of it. `@lumen-sync/opfs` implements it with SQLite in a Web Worker; `MemoryReplicaStore`
 * is the reference implementation.
 */
export interface ReplicaStore {
  /** The last durable state, or `null` for a replica that was never saved. */
  load(): Promise<ReplicaState | null>;
  write(changes: readonly ReplicaChange[]): Promise<void>;
  close(): Promise<void>;
}

function rowKey(table: string, rowId: string): string {
  return `${table.length}:${table}${rowId}`;
}

/**
 * Applies `changes` to `state` (both treated as immutable) and returns the new state: the
 * semantics every `ReplicaStore` must reproduce.
 */
export function applyReplicaChanges(
  state: ReplicaState | null,
  changes: readonly ReplicaChange[],
): ReplicaState | null {
  if (changes.length === 0) return state;
  let clientId = state?.clientId ?? null;
  let meta: ReplicaMeta | null = state;
  const rows = new Map<string, StoredRow>();
  for (const row of state?.rows ?? []) rows.set(rowKey(row.table, row.rowId), row);
  const pending = new Map<number, PendingMutation>();
  for (const m of state?.pending ?? []) pending.set(m.mutationId, m);

  for (const change of changes) {
    switch (change.kind) {
      case 'replace':
        ({ clientId } = change.state);
        meta = change.state;
        rows.clear();
        for (const row of change.state.rows) rows.set(rowKey(row.table, row.rowId), row);
        pending.clear();
        for (const m of change.state.pending) pending.set(m.mutationId, m);
        break;
      case 'mutate':
        if (clientId === null) throw new Error('mutate before the replica state was saved');
        pending.set(change.mutation.mutationId, change.mutation);
        ({ meta } = change);
        break;
      case 'rebase':
        if (clientId === null) throw new Error('rebase before the replica state was saved');
        for (const row of change.upserts) rows.set(rowKey(row.table, row.rowId), row);
        for (const key of change.deletes) rows.delete(rowKey(key.table, key.rowId));
        for (const id of pending.keys()) if (id <= change.retiredThrough) pending.delete(id);
        ({ meta } = change);
        break;
      default:
        throw new Error('unknown replica change');
    }
  }
  if (clientId === null || meta === null) return null;
  return {
    clientId,
    authorityId: meta.authorityId,
    serverVersion: meta.serverVersion,
    compactedThrough: meta.compactedThrough,
    ackedMutationId: meta.ackedMutationId,
    nextMutationId: meta.nextMutationId,
    clock: meta.clock,
    shape: meta.shape,
    viewId: meta.viewId,
    rows: [...rows.values()],
    pending: [...pending.values()].toSorted((a, b) => a.mutationId - b.mutationId),
  };
}

/** In-memory `ReplicaStore`, for tests and for hosts without durable storage. */
export class MemoryReplicaStore implements ReplicaStore {
  private state: ReplicaState | null;
  /** Batches written so far. */
  writes = 0;
  /** When set, the next `write` rejects with it (and is not applied). */
  failNextWrite: Error | null = null;

  constructor(state: ReplicaState | null = null) {
    this.state = state;
  }

  load(): Promise<ReplicaState | null> {
    return Promise.resolve(this.state);
  }

  write(changes: readonly ReplicaChange[]): Promise<void> {
    const failure = this.failNextWrite;
    if (failure) {
      this.failNextWrite = null;
      return Promise.reject(failure);
    }
    this.state = applyReplicaChanges(this.state, changes);
    this.writes += 1;
    return Promise.resolve();
  }

  close(): Promise<void> {
    return Promise.resolve();
  }

  /** The stored state, as `load` would return it. */
  peek(): ReplicaState | null {
    return this.state;
  }
}

export interface OpenReplicaOptions {
  /** Client id for a replica that was never saved. Defaults to `crypto.randomUUID()`. */
  readonly createClientId?: () => string;
  /** HLC node id for a replica that was never saved. Defaults to a random 32-bit id. */
  readonly nodeId?: number;
  readonly maxDriftMs?: number;
  /** Defaults to `DEFAULT_MUTATION_LIMITS`; see `SyncEngine.mutate`. */
  readonly limits?: MutationLimits;
  /**
   * Delay before a failed write is retried as one full rewrite. Defaults to 1 s, and doubles with
   * every further failure up to 1 min.
   */
  readonly retryMs?: number;
}

/** A full disk seldom frees itself within seconds, and every retry rewrites the whole replica. */
const MAX_RETRY_MS = 60_000;

interface FlushWaiter {
  readonly seq: number;
  readonly resolve: () => void;
  readonly reject: (error: unknown) => void;
}

function randomNodeId(): number {
  return globalThis.crypto.getRandomValues(new Uint32Array(1))[0] ?? 1;
}

/**
 * A `SyncEngine` backed by a `ReplicaStore`: hydrated from it on open, and saving every change
 * to it in batches (one write per microtask turn, so a burst of 5,000 mutations is one
 * transaction).
 *
 * A mutation is pushed only once it is durable (`SyncEngine.persistTo`): if the authority
 * accepted a mutation this replica then forgot in a crash, the next mutation would reuse its id
 * and be discarded as a retry. Await `flush()` before closing a tab to make the latest writes
 * durable. A failed write is retried after `retryMs` as one full rewrite of the state; `flush()`
 * rejects with the failure, and `lastError` and `SyncStatus.storageError` keep it until a write
 * succeeds. Show it: until then, new writes exist only in this tab.
 */
export class PersistedReplica {
  readonly engine: SyncEngine;
  /** Whether the engine was hydrated from saved state rather than created. */
  readonly restored: boolean;
  private readonly store: ReplicaStore;
  private readonly retryMs: number;
  private queue: { readonly change: ReplicaChange; readonly seq: number }[] = [];
  private scheduled = false;
  private writing = false;
  private retryTimer: ReturnType<typeof setTimeout> | null = null;
  private waiters: FlushWaiter[] = [];
  private detach: (() => void) | null = null;
  private error: unknown = null;
  private failures = 0;
  private closed = false;

  private constructor(store: ReplicaStore, engine: SyncEngine, restored: boolean, retryMs: number) {
    this.store = store;
    this.engine = engine;
    this.restored = restored;
    this.retryMs = retryMs;
  }

  /** Loads the replica saved in `store`, or creates and saves a new one. */
  static async open(
    store: ReplicaStore,
    options: OpenReplicaOptions = {},
  ): Promise<PersistedReplica> {
    const saved = await store.load();
    const engine = saved
      ? SyncEngine.restore(saved, options.maxDriftMs, options.limits)
      : new SyncEngine(
          (options.createClientId ?? (() => globalThis.crypto.randomUUID()))(),
          options.nodeId ?? randomNodeId(),
          options.maxDriftMs,
          options.limits,
        );
    const replica = new PersistedReplica(store, engine, saved !== null, options.retryMs ?? 1_000);
    replica.detach = engine.persistTo(replica.enqueue, { full: saved === null });
    return replica;
  }

  /** The last write failure, cleared by the next successful write. */
  get lastError(): unknown {
    return this.error;
  }

  /** Resolves once every change made so far is durable; rejects if a write fails first. */
  flush(): Promise<void> {
    const seq = this.engine.lastChangeSeq();
    if (this.queue.length === 0 && !this.writing && this.error === null) return Promise.resolve();
    return new Promise((resolve, reject) => {
      this.waiters.push({ seq, resolve, reject });
    });
  }

  /** Flushes, stops saving, and closes the store. The engine keeps working in memory. */
  async close(): Promise<void> {
    if (this.closed) return;
    try {
      await this.flush();
    } finally {
      this.closed = true;
      this.detach?.();
      this.detach = null;
      if (this.retryTimer !== null) clearTimeout(this.retryTimer);
      this.retryTimer = null;
      await this.store.close();
    }
  }

  private readonly enqueue = (change: ReplicaChange, seq: number): void => {
    this.queue.push({ change, seq });
    if (this.scheduled || this.writing || this.retryTimer !== null) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      void this.drain();
    });
  };

  private async drain(): Promise<void> {
    if (this.writing || this.closed) return;
    this.writing = true;
    try {
      while (this.queue.length > 0) {
        const batch = this.queue.splice(0);
        // A `replace` supersedes everything queued before it.
        const from = batch.findLastIndex((entry) => entry.change.kind === 'replace');
        const changes = batch.slice(Math.max(0, from)).map((entry) => entry.change);
        const seq = batch.at(-1)?.seq ?? 0;
        try {
          // oxlint-disable-next-line no-await-in-loop -- batches must be written in order
          await this.store.write(changes);
        } catch (error: unknown) {
          this.fail(error);
          return;
        }
        this.error = null;
        this.failures = 0;
        this.engine.setStorageError(null);
        this.engine.markDurable(seq);
        this.settle(seq);
      }
    } finally {
      this.writing = false;
    }
  }

  private settle(durableSeq: number): void {
    const ready = this.waiters.filter((w) => w.seq <= durableSeq);
    this.waiters = this.waiters.filter((w) => w.seq > durableSeq);
    for (const waiter of ready) waiter.resolve();
  }

  private fail(error: unknown): void {
    this.error = error;
    this.engine.setStorageError(error instanceof Error ? error.message : String(error));
    const delay = Math.min(this.retryMs * 2 ** this.failures, Math.max(MAX_RETRY_MS, this.retryMs));
    this.failures += 1;
    // What failed may be half-known to the store; the retry rewrites the whole state instead.
    this.queue = [];
    const waiters = this.waiters;
    this.waiters = [];
    for (const waiter of waiters) waiter.reject(error);
    this.retryTimer = setTimeout(() => {
      this.retryTimer = null;
      if (!this.closed) this.engine.persistFull();
    }, delay);
  }
}
