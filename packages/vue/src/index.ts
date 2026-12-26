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
  inject,
  type InjectionKey,
  type MaybeRefOrGetter,
  provide,
  type ShallowRef,
  shallowRef,
  toRaw,
  toValue,
  watch,
} from 'vue';

/** For `app.provide(syncEngineKey, engine)`; inside components use `provideSyncEngine`. */
export const syncEngineKey: InjectionKey<SyncEngine> = Symbol('lumen-sync-engine');

/**
 * Hands `engine` to the components below. Call it in `setup`. Descendants read it once: give the
 * subtree a new `key` to swap engines.
 */
export function provideSyncEngine(engine: SyncEngine): void {
  provide(syncEngineKey, toRaw(engine));
}

export function useSyncEngine(): SyncEngine {
  const engine = inject(syncEngineKey, null);
  if (!engine) {
    throw new Error('useSyncEngine must be called below provideSyncEngine');
  }
  return toRaw(engine);
}

/**
 * Follows an external snapshot store: `getSnapshot(key)` must return the same reference until its
 * content changes, so the ref triggers only on real changes. A sync watcher is also the one kind
 * Vue stops after a server render, so nothing stays subscribed there.
 */
function useSnapshot<K, T>(
  source: () => K,
  subscribe: (key: K, listener: () => void) => () => void,
  getSnapshot: (key: K) => T,
): Readonly<ShallowRef<T>> {
  const snapshot = shallowRef(getSnapshot(source()));
  watch(
    source,
    (key, _previous, onCleanup) => {
      const update = () => {
        snapshot.value = getSnapshot(key);
      };
      onCleanup(subscribe(key, update));
      update();
    },
    { immediate: true, flush: 'sync' },
  );
  return snapshot;
}

export function useSyncStatus(): Readonly<ShallowRef<SyncStatus>> {
  const engine = useSyncEngine();
  return useSnapshot(
    () => engine,
    (e, listener) => e.subscribe(listener),
    (e) => e.getStatus(),
  );
}

/**
 * Projected rows of `table` (a name, ref, or getter). `SyncEngine.queryTable` keeps the array and
 * unchanged row objects referentially stable, so writes to other tables and authoritative
 * confirmations of already-projected values do not re-render the caller.
 */
export function useQuery(table: MaybeRefOrGetter<string>): Readonly<ShallowRef<readonly Row[]>> {
  const engine = useSyncEngine();
  return useSnapshot(
    () => toValue(table),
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
 * snapshot also changes on every peer presence frame (`presenceRevision`), so a template that
 * reads it may call `client.activePeers()`.
 */
export function useConnection(
  client: MaybeRefOrGetter<WebSocketSyncClient>,
): Readonly<ShallowRef<WebSocketSyncSnapshot>> {
  return useSnapshot(
    () => toRaw(toValue(client)),
    (c, listener) => c.subscribe(listener),
    (c) => c.getSnapshot(),
  );
}
