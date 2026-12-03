import type {
  PendingMutation,
  Row,
  RowFields,
  SyncEngine,
  SyncStatus,
  WebSocketSyncClient,
  WebSocketSyncSnapshot,
} from '@lumen-sync/core';
import {
  createContext,
  type ReactNode,
  useCallback,
  useContext,
  useSyncExternalStore,
} from 'react';

const SyncContext = createContext<SyncEngine | null>(null);

export interface SyncProviderProps {
  readonly engine: SyncEngine;
  readonly children: ReactNode;
}

export function SyncProvider({ engine, children }: SyncProviderProps) {
  return <SyncContext.Provider value={engine}>{children}</SyncContext.Provider>;
}

export function useSyncEngine(): SyncEngine {
  const engine = useContext(SyncContext);
  if (!engine) {
    throw new Error('useSyncEngine must be called inside <SyncProvider>');
  }
  return engine;
}

export function useSyncStatus(): SyncStatus {
  const engine = useSyncEngine();
  return useSyncExternalStore(engine.subscribe, engine.getStatus, engine.getStatus);
}

/**
 * Projected rows of `table`. `SyncEngine.queryTable` keeps the array (and unchanged row objects)
 * referentially stable until the table's visible content changes, so writes to other tables and
 * authoritative confirmations of already-projected values do not re-render the caller.
 */
export function useQuery(table: string): readonly Row[] {
  const engine = useSyncEngine();
  const getSnapshot = useCallback(() => engine.queryTable(table), [engine, table]);
  return useSyncExternalStore(engine.subscribe, getSnapshot, getSnapshot);
}

export function useMutate(): (
  table: string,
  rowId: string,
  patch: RowFields | null,
) => PendingMutation {
  const engine = useSyncEngine();
  return useCallback(
    (table: string, rowId: string, patch: RowFields | null) => engine.mutate(table, rowId, patch),
    [engine],
  );
}

/**
 * Connection state of a `WebSocketSyncClient` (state, attempts, last error, round trip). The
 * snapshot also changes on every peer presence frame (`presenceRevision`), so callers can read
 * `client.presence.activePeers(now)` during render.
 */
export function useConnection(client: WebSocketSyncClient): WebSocketSyncSnapshot {
  return useSyncExternalStore(client.subscribe, client.getSnapshot, client.getSnapshot);
}
