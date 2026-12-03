import type { PersistedReplica } from '@lumen-sync/core';
import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
import { deleteOpfsReplica, OpfsReplicaError, openOpfsReplica } from '@lumen-sync/opfs';

/** Same-origin socket; `vite.config.ts` proxies `/v1` (WebSocket included) to the authority. */
const SOCKET_URL = `${location.protocol === 'https:' ? 'wss' : 'ws'}://${location.host}/v1/ws`;

export interface Replica {
  readonly name: string;
  readonly label: string;
  readonly color: string;
  readonly engine: SyncEngine;
  readonly client: WebSocketSyncClient;
  /** Saved state behind the engine, or `null` when this browser cannot persist it. */
  readonly persisted: PersistedReplica | null;
  readonly restored: boolean;
  /** Why the replica runs in memory only, when it does. */
  readonly storageNote: string | null;
}

const SPECS = [
  { name: 'console-a', label: 'Replica A', color: '#38bdf8' },
  { name: 'console-b', label: 'Replica B', color: '#fbbf24' },
] as const;

/**
 * Opens one replica from OPFS: queued writes, the clock, and mutation ids survive reloads, so
 * the client id stays the same. Falls back to a throwaway in-memory replica when OPFS is
 * unavailable or another tab already has this console open.
 */
async function openReplica(spec: (typeof SPECS)[number]): Promise<Replica> {
  let persisted: PersistedReplica | null = null;
  let storageNote: string | null = null;
  try {
    persisted = await openOpfsReplica(spec.name, {
      createClientId: () => `${spec.name}-${crypto.randomUUID().slice(0, 8)}`,
      lockTimeoutMs: 1_000,
    });
  } catch (error: unknown) {
    storageNote =
      error instanceof OpfsReplicaError && error.code === 'replica_locked'
        ? 'open in another tab — running in memory'
        : `not persisted: ${error instanceof Error ? error.message : String(error)}`;
  }
  const engine =
    persisted?.engine ??
    new SyncEngine(
      `${spec.name}-mem-${crypto.randomUUID().slice(0, 8)}`,
      crypto.getRandomValues(new Uint32Array(1))[0] ?? 1,
    );
  // A short heartbeat keeps the round-trip chart lively.
  const client = new WebSocketSyncClient(engine, { url: SOCKET_URL, heartbeatMs: 1_000 });
  return {
    ...spec,
    engine,
    client,
    persisted,
    restored: persisted?.restored ?? false,
    storageNote,
  };
}

export function openReplicas(): Promise<readonly Replica[]> {
  return Promise.all(SPECS.map(openReplica));
}

/** Stops syncing, deletes both saved replicas, and reloads the page with fresh ones. */
export async function resetReplicas(replicas: readonly Replica[]): Promise<void> {
  for (const replica of replicas) replica.client.stop();
  await Promise.all(replicas.map((replica) => replica.persisted?.close()));
  await Promise.all(
    replicas
      .filter((replica) => replica.persisted !== null)
      .map((replica) => deleteOpfsReplica(replica.name, { lockTimeoutMs: 1_000 })),
  );
  location.reload();
}
