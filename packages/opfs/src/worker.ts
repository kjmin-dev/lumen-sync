/**
 * Dedicated worker that owns one replica's SQLite database on the Origin Private File System.
 *
 * It uses SQLite's `opfs-sahpool` VFS, which needs no cross-origin isolation headers but allows
 * one connection per pool directory, so each replica gets its own directory and a Web Lock of
 * the same name: a second tab waits up to `lockTimeoutMs` for the first to close, then fails with
 * `replica_locked` instead of corrupting the pool.
 */
import init, { type SAHPoolUtil } from '@sqlite.org/sqlite-wasm';
import { ReplicaCorruptError, ReplicaDatabase } from './database.js';
import { REPLICA_NAME, type WorkerRequest, type WorkerResponse } from './protocol.js';

interface WorkerScope {
  postMessage(message: WorkerResponse): void;
  addEventListener(type: 'message', listener: (event: MessageEvent<WorkerRequest>) => void): void;
}

interface Opened {
  readonly db: ReplicaDatabase;
  readonly pool: SAHPoolUtil;
  readonly release: () => void;
}

class WorkerError extends Error {
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.code = code;
  }
}

const scope = globalThis as unknown as WorkerScope;
let opened: Opened | null = null;
/** Requests run strictly in arrival order. */
let queue: Promise<void> = Promise.resolve();

function acquireLock(name: string, timeoutMs: number): Promise<() => void> {
  return new Promise((resolve, reject) => {
    navigator.locks
      .request(name, { signal: AbortSignal.timeout(timeoutMs) }, () => {
        // Held until `release` is called.
        return new Promise<void>((release) => resolve(release));
      })
      .catch((error: unknown) => {
        reject(
          error instanceof DOMException && error.name === 'TimeoutError'
            ? new WorkerError(
                'replica_locked',
                `replica is open elsewhere (waited ${timeoutMs} ms)`,
              )
            : error,
        );
      });
  });
}

async function open(name: string, lockTimeoutMs: number): Promise<void> {
  if (opened) throw new WorkerError('storage', 'this worker already opened a replica');
  if (!REPLICA_NAME.test(name)) {
    throw new WorkerError('storage', `invalid replica name ${JSON.stringify(name)}`);
  }
  if (typeof navigator.storage?.getDirectory !== 'function' || !('locks' in navigator)) {
    throw new WorkerError('opfs_unavailable', 'OPFS or Web Locks are not available here');
  }
  const release = await acquireLock(`lumen-sync:${name}`, lockTimeoutMs);
  try {
    const sqlite3 = await init();
    const pool = await sqlite3.installOpfsSAHPoolVfs({
      name: `lumen-sync-${name}`,
      directory: `/.lumen-sync/${name}`,
      initialCapacity: 4,
    });
    const db = new ReplicaDatabase(new pool.OpfsSAHPoolDb('/replica.sqlite3'));
    opened = { db, pool, release };
  } catch (error: unknown) {
    release();
    throw error;
  }
}

function current(): Opened {
  if (!opened) throw new WorkerError('closed', 'the replica is not open');
  return opened;
}

async function close(destroy: boolean): Promise<void> {
  const replica = opened;
  opened = null;
  if (!replica) return;
  try {
    replica.db.close();
    if (destroy) await replica.pool.removeVfs();
  } finally {
    replica.release();
  }
}

async function handle(request: WorkerRequest): Promise<WorkerResponse> {
  switch (request.op) {
    case 'open':
      await open(request.name, request.lockTimeoutMs);
      return { id: request.id, ok: true };
    case 'load':
      return { id: request.id, ok: true, state: current().db.load() };
    case 'write':
      current().db.write(request.changes);
      return { id: request.id, ok: true };
    case 'close':
      await close(false);
      return { id: request.id, ok: true };
    case 'destroy':
      await close(true);
      return { id: request.id, ok: true };
    default:
      throw new WorkerError('storage', 'unknown request');
  }
}

function failure(id: number, error: unknown): WorkerResponse {
  if (error instanceof WorkerError) {
    return { id, ok: false, code: error.code, message: error.message };
  }
  if (error instanceof ReplicaCorruptError) {
    return { id, ok: false, code: 'replica_corrupt', message: error.message };
  }
  return {
    id,
    ok: false,
    code: 'storage',
    message: error instanceof Error ? `${error.name}: ${error.message}` : String(error),
  };
}

scope.addEventListener('message', (event) => {
  const request = event.data;
  queue = queue.then(async () => {
    const response = await handle(request).catch((error: unknown) => failure(request.id, error));
    // oxlint-disable-next-line unicorn/require-post-message-target-origin -- a worker has no target origin
    scope.postMessage(response);
  });
});
