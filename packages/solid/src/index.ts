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
  type Accessor,
  createComponent,
  createContext,
  createEffect,
  createMemo,
  createSignal,
  type Element,
  useContext,
} from 'solid-js';

const SyncContext = createContext<SyncEngine | null>(null);

export interface SyncProviderProps {
  /** Read once: remount the provider (for example under a keyed `<Show>`) to swap engines. */
  readonly engine: SyncEngine;
  readonly children: Element;
}

export function SyncProvider(props: SyncProviderProps): Element {
  return createComponent(SyncContext, {
    get value() {
      return props.engine;
    },
    get children() {
      return props.children;
    },
  });
}

export function useSyncEngine(): SyncEngine {
  const engine = useContext(SyncContext);
  if (!engine) {
    throw new Error('useSyncEngine must be called inside <SyncProvider>');
  }
  return engine;
}

/**
 * Follows an external snapshot store: `getSnapshot(key)` must return the same reference until its
 * content changes, so the signal's `===` check drops every notification that changed nothing the
 * caller reads. Effects do not run on the server, which therefore reads without subscribing.
 */
function createSnapshot<K, T extends object>(
  source: Accessor<K>,
  subscribe: (key: K, listener: () => void) => () => void,
  getSnapshot: (key: K) => T,
): Accessor<T> {
  const key = createMemo(source);
  // A writable memo: a new key is read right away, notifications overwrite it afterwards.
  const [snapshot, setSnapshot] = createSignal<T>(() => getSnapshot(key()));
  createEffect(key, (current) => {
    const update = () => {
      setSnapshot(() => getSnapshot(current));
    };
    const unsubscribe = subscribe(current, update);
    // Catches writes made between the first read and this subscription.
    update();
    return unsubscribe;
  });
  return snapshot;
}

export function useSyncStatus(): Accessor<SyncStatus> {
  const engine = useSyncEngine();
  return createSnapshot(
    () => engine,
    (e, listener) => e.subscribe(listener),
    (e) => e.getStatus(),
  );
}

/**
 * Projected rows of `table` (a name or an accessor of one). `SyncEngine.queryTable` keeps the
 * array and unchanged row objects referentially stable, so writes to other tables and
 * authoritative confirmations of already-projected values never notify the accessor's readers,
 * and `<For>` keeps the DOM of every unchanged row.
 */
export function useQuery(table: string | Accessor<string>): Accessor<readonly Row[]> {
  const engine = useSyncEngine();
  return createSnapshot(
    typeof table === 'function' ? table : () => table,
    (_, listener) => engine.subscribe(listener),
    (name) => engine.queryTable(name),
  );
}

export function useMutate(): (
  table: string,
  rowId: string,
  patch: RowFields | null,
) => PendingMutation {
  const engine = useSyncEngine();
  return (table, rowId, patch) => engine.mutate(table, rowId, patch);
}

/**
 * Connection state of a `WebSocketSyncClient` (state, attempts, last error, round trip). The
 * snapshot also changes on every peer presence frame (`presenceRevision`), so a computation that
 * reads it may call `client.activePeers()`.
 */
export function useConnection(
  client: WebSocketSyncClient | Accessor<WebSocketSyncClient>,
): Accessor<WebSocketSyncSnapshot> {
  return createSnapshot(
    typeof client === 'function' ? client : () => client,
    (c, listener) => c.subscribe(listener),
    (c) => c.getSnapshot(),
  );
}
