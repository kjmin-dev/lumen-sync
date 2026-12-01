import type { RowFields, SyncEngine, SyncStatus } from '@lumen-sync/core';
import {
  createContext,
  type ReactNode,
  useCallback,
  useContext,
  useRef,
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

export function useQuery(table: string): readonly (RowFields & { readonly id: string })[] {
  const engine = useSyncEngine();
  const cacheRef = useRef<{
    json: string;
    rows: readonly (RowFields & { readonly id: string })[];
  }>({ json: '', rows: [] });

  const getSnapshot = useCallback(() => {
    const next = engine.queryTable(table);
    const serialized = JSON.stringify(next);
    if (serialized !== cacheRef.current.json) {
      cacheRef.current = { json: serialized, rows: next };
    }
    return cacheRef.current.rows;
  }, [engine, table]);

  return useSyncExternalStore(engine.subscribe, getSnapshot, getSnapshot);
}

export function useMutate() {
  const engine = useSyncEngine();
  return useCallback(
    (table: string, rowId: string, patch: RowFields | null) => engine.mutate(table, rowId, patch),
    [engine],
  );
}
