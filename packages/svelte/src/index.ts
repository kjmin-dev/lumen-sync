import type {
  PendingMutation,
  Row,
  RowFields,
  SyncEngine,
  SyncStatus,
  WebSocketSyncClient,
  WebSocketSyncSnapshot,
} from '@lumen-sync/core';
import { getContext, setContext } from 'svelte';
import { createSubscriber } from 'svelte/reactivity';

const SYNC_ENGINE = Symbol('lumen-sync-engine');

/** A live value. Read `current` in markup, `$derived`, or `$effect`; do not destructure it. */
export interface Live<T> {
  readonly current: T;
}

/**
 * Hands `engine` to the components below. Call it during component initialization. Descendants
 * read it once: wrap the subtree in `{#key engine}` to swap engines.
 */
export function provideSyncEngine(engine: SyncEngine): void {
  setContext(SYNC_ENGINE, engine);
}

export function useSyncEngine(): SyncEngine {
  const engine = getContext<SyncEngine | undefined>(SYNC_ENGINE);
  if (!engine) {
    throw new Error('useSyncEngine must be called below provideSyncEngine');
  }
  return engine;
}

/**
 * Follows an external snapshot store: `getSnapshot(key)` must return the same reference until its
 * content changes. `createSubscriber` re-runs readers on every `update()`, so notifications that
 * left the snapshot unchanged are dropped here. Reading outside an effect, as on the server,
 * subscribes to nothing.
 */
function live<K, T>(
  source: () => K,
  subscribe: (key: K, listener: () => void) => () => void,
  getSnapshot: (key: K) => T,
): Live<T> {
  let followed: { readonly key: K; readonly track: () => void } | null = null;
  return {
    get current() {
      const key = source();
      if (!followed || followed.key !== key) {
        const track = createSubscriber((update) => {
          let last = getSnapshot(key);
          return subscribe(key, () => {
            const next = getSnapshot(key);
            if (next === last) return;
            last = next;
            update();
          });
        });
        followed = { key, track };
      }
      followed.track();
      return getSnapshot(key);
    },
  };
}

export function useSyncStatus(): Live<SyncStatus> {
  const engine = useSyncEngine();
  return live(
    () => engine,
    (e, listener) => e.subscribe(listener),
    (e) => e.getStatus(),
  );
}

/**
 * Projected rows of `table` (a name, or a function reading it from state). `SyncEngine.queryTable`
 * keeps the array and unchanged row objects referentially stable, so writes to other tables and
 * authoritative confirmations of already-projected values do not re-run the readers of `current`.
 */
export function useQuery(table: string | (() => string)): Live<readonly Row[]> {
  const engine = useSyncEngine();
  return live(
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
 * snapshot also changes on every peer presence frame (`presenceRevision`), so markup that reads
 * it may call `client.activePeers()`.
 */
export function useConnection(
  client: WebSocketSyncClient | (() => WebSocketSyncClient),
): Live<WebSocketSyncSnapshot> {
  return live(
    typeof client === 'function' ? client : () => client,
    (c, listener) => c.subscribe(listener),
    (c) => c.getSnapshot(),
  );
}
