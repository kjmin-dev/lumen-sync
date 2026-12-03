import type { ReplicaChange, ReplicaState } from '@lumen-sync/core';

/** Requests from `OpfsReplicaStore` to its worker. The worker handles them one at a time. */
export type WorkerRequest =
  | {
      readonly id: number;
      readonly op: 'open';
      readonly name: string;
      readonly lockTimeoutMs: number;
    }
  | { readonly id: number; readonly op: 'load' }
  | { readonly id: number; readonly op: 'write'; readonly changes: readonly ReplicaChange[] }
  | { readonly id: number; readonly op: 'close' }
  | { readonly id: number; readonly op: 'destroy' };

export type WorkerResponse =
  | { readonly id: number; readonly ok: true; readonly state?: ReplicaState | null }
  | { readonly id: number; readonly ok: false; readonly code: string; readonly message: string };

/**
 * Error codes:
 *
 * - `replica_locked`: another tab or worker holds this replica and did not release it within
 *   `lockTimeoutMs`.
 * - `opfs_unavailable`: the browser has no Origin Private File System with synchronous access
 *   handles in workers.
 * - `replica_corrupt`: the stored replica has another schema or unreadable contents.
 * - `storage`: SQLite or the file system failed (quota, I/O).
 * - `closed`: the store was closed.
 */
export class OpfsReplicaError extends Error {
  override readonly name = 'OpfsReplicaError';
  readonly code: string;

  constructor(code: string, message: string) {
    super(message);
    this.code = code;
  }
}

/** Replica names map to OPFS directories and lock names. */
export const REPLICA_NAME = /^[A-Za-z0-9_-]{1,64}$/;
