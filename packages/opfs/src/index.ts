import {
  type OpenReplicaOptions,
  PersistedReplica,
  type ReplicaChange,
  type ReplicaState,
  type ReplicaStore,
} from '@lumen-sync/core';
import {
  OpfsReplicaError,
  REPLICA_NAME,
  type WorkerRequest,
  type WorkerResponse,
} from './protocol.js';

export { REPLICA_SCHEMA_VERSION, ReplicaCorruptError, ReplicaDatabase } from './database.js';
export { OpfsReplicaError } from './protocol.js';

export interface OpfsReplicaStoreOptions {
  /**
   * Worker running `@lumen-sync/opfs/worker`. Defaults to a module worker created from this
   * package; pass one when your bundler needs the worker spelled out.
   */
  readonly createWorker?: () => Worker;
  /** How long to wait for another tab to close the same replica. Defaults to 5 s. */
  readonly lockTimeoutMs?: number;
}

/** A request before the store numbers it. */
type Request = WorkerRequest extends infer R ? (R extends unknown ? Omit<R, 'id'> : never) : never;

interface Waiting {
  readonly resolve: (response: WorkerResponse & { readonly ok: true }) => void;
  readonly reject: (error: OpfsReplicaError) => void;
}

function defaultWorker(name: string): Worker {
  return new Worker(new URL('./worker.js', import.meta.url), {
    type: 'module',
    name: `lumen-sync:${name}`,
  });
}

/**
 * `ReplicaStore` backed by SQLite on the Origin Private File System, in a dedicated worker so
 * that writes never block the page. One replica (`name`) can be open in one tab at a time.
 */
export class OpfsReplicaStore implements ReplicaStore {
  readonly name: string;
  private readonly worker: Worker;
  private readonly waiting = new Map<number, Waiting>();
  private nextId = 1;
  private closed = false;

  private constructor(name: string, worker: Worker) {
    this.name = name;
    this.worker = worker;
    worker.addEventListener('message', (event: MessageEvent<WorkerResponse>) => {
      const response = event.data;
      const waiter = this.waiting.get(response.id);
      if (!waiter) return;
      this.waiting.delete(response.id);
      if (response.ok) waiter.resolve(response);
      else waiter.reject(new OpfsReplicaError(response.code, response.message));
    });
    worker.addEventListener('error', (event: ErrorEvent) => {
      this.failAll(new OpfsReplicaError('storage', `worker failed: ${event.message}`));
    });
  }

  /** Opens (creating if needed) the replica database `name` in a new worker. */
  static async open(
    name: string,
    options: OpfsReplicaStoreOptions = {},
  ): Promise<OpfsReplicaStore> {
    if (!REPLICA_NAME.test(name)) {
      throw new OpfsReplicaError('storage', `replica names match ${REPLICA_NAME.source}`);
    }
    const worker = (options.createWorker ?? (() => defaultWorker(name)))();
    const store = new OpfsReplicaStore(name, worker);
    try {
      await store.call({ op: 'open', name, lockTimeoutMs: options.lockTimeoutMs ?? 5_000 });
    } catch (error: unknown) {
      store.terminate();
      throw error;
    }
    return store;
  }

  async load(): Promise<ReplicaState | null> {
    const response = await this.call({ op: 'load' });
    return response.state ?? null;
  }

  async write(changes: readonly ReplicaChange[]): Promise<void> {
    await this.call({ op: 'write', changes });
  }

  /** Closes the database, releases the replica for other tabs, and ends the worker. */
  async close(): Promise<void> {
    if (this.closed) return;
    try {
      await this.call({ op: 'close' });
    } finally {
      this.terminate();
    }
  }

  /** Closes the store and deletes the replica's files. */
  async destroy(): Promise<void> {
    try {
      await this.call({ op: 'destroy' });
    } finally {
      this.terminate();
    }
  }

  private call(request: Request): Promise<WorkerResponse & { readonly ok: true }> {
    if (this.closed) return Promise.reject(new OpfsReplicaError('closed', 'store is closed'));
    const id = this.nextId;
    this.nextId += 1;
    return new Promise((resolve, reject) => {
      this.waiting.set(id, { resolve, reject });
      // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker has no target origin
      this.worker.postMessage({ ...request, id });
    });
  }

  private terminate(): void {
    this.closed = true;
    this.worker.terminate();
    this.failAll(new OpfsReplicaError('closed', 'store is closed'));
  }

  private failAll(error: OpfsReplicaError): void {
    for (const waiter of this.waiting.values()) waiter.reject(error);
    this.waiting.clear();
  }
}

/**
 * Opens the replica `name` from OPFS — hydrating its engine from the last saved state, or
 * creating a new replica — and keeps saving it. See `PersistedReplica` for durability.
 */
export async function openOpfsReplica(
  name: string,
  options: OpfsReplicaStoreOptions & OpenReplicaOptions = {},
): Promise<PersistedReplica> {
  const store = await OpfsReplicaStore.open(name, options);
  try {
    return await PersistedReplica.open(store, options);
  } catch (error: unknown) {
    await store.close().catch(() => undefined);
    throw error;
  }
}

/** Deletes the replica `name` from OPFS. It must not be open in any tab. */
export async function deleteOpfsReplica(
  name: string,
  options: OpfsReplicaStoreOptions = {},
): Promise<void> {
  const store = await OpfsReplicaStore.open(name, options);
  await store.destroy();
}
