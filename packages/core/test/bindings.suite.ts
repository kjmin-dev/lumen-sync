// By package name, not `../src`: the wrappers under test import the built package too.
import {
  encodeFrame,
  type PendingMutation,
  type RowFields,
  SyncEngine,
  type WebSocketEvents,
  type WebSocketLike,
  WebSocketSyncClient,
} from '@lumen-sync/core';
import { afterEach, describe, expect, it } from 'vitest';

/** What one mounted probe component has rendered. */
export interface QueryProbe {
  /** Times the framework re-ran the part of the component that reads the query. */
  renders(): number;
  /** Text of the DOM it produced: the `title`s, comma separated. */
  text(): string;
}

export type Mutate = (table: string, rowId: string, patch: RowFields | null) => PendingMutation;

export interface MountedApp {
  /** Reads `useQuery('tasks')`. */
  readonly tasks: QueryProbe;
  /** Reads `useQuery('labels')`. */
  readonly labels: QueryProbe;
  /** Reads `useQuery(<selected table>)`, which starts as `tasks`. */
  readonly selected: QueryProbe;
  select(table: string): void;
  /** Reads `useSyncStatus()` and prints `pendingCount`. */
  readonly status: QueryProbe;
  /** Reads `useConnection(client)` and prints `connection:presenceRevision:activePeers`. */
  readonly connection: QueryProbe;
  /** What `useMutate()` returned. */
  readonly mutate: Mutate;
  /** What `useSyncEngine()` returned. */
  readonly engine: SyncEngine;
  unmount(): void;
}

export interface BindingHarness {
  /** Mounts the probes with real compiled components under a provider of `engine`. */
  mount(engine: SyncEngine, client: WebSocketSyncClient): MountedApp;
  /** Mounts a component that calls `useSyncEngine()` without a provider. */
  mountOrphan(): void;
  /** Runs `change` and lets the framework finish every update it scheduled. */
  act(change: () => void): Promise<void>;
}

/** Socket that never touches the network; the test drives its events. */
class IdleSocket implements WebSocketLike {
  binaryType: BinaryType = 'blob';
  readyState = 0;
  private readonly listeners: {
    [K in keyof WebSocketEvents]: ((event: WebSocketEvents[K]) => void)[];
  } = { open: [], error: [], message: [], close: [] };

  addEventListener<K extends keyof WebSocketEvents>(
    type: K,
    listener: (event: WebSocketEvents[K]) => void,
  ): void {
    this.listeners[type].push(listener);
  }

  dispatch<K extends keyof WebSocketEvents>(type: K, event: WebSocketEvents[K]): void {
    for (const listener of this.listeners[type]) listener(event);
  }

  send(): void {}
  close(): void {}
}

/** Counts live subscriptions, to prove that bindings neither leak nor over-subscribe. */
function countSubscriptions(target: { subscribe: SyncEngine['subscribe'] }): () => number {
  const original = target.subscribe;
  let active = 0;
  target.subscribe = (listener) => {
    active += 1;
    const unsubscribe = original(listener);
    return () => {
      active -= 1;
      unsubscribe();
    };
  };
  return () => active;
}

/**
 * The ROADMAP milestone 5 gate, run identically against every framework wrapper: a query whose
 * rows did not change never re-renders its component, whatever else the replica does.
 */
export function registerBindingSuite(framework: string, harness: BindingHarness): void {
  describe(`${framework} bindings`, () => {
    let app: MountedApp | null = null;

    function setup() {
      const engine = new SyncEngine('c-test', 1);
      engine.mutate('tasks', 't-1', { title: 'a' }, 1_000);
      let socket: IdleSocket | null = null;
      const client = new WebSocketSyncClient(engine, {
        url: 'ws://authority.test/v1/ws',
        createSocket: () => {
          socket = new IdleSocket();
          return socket;
        },
      });
      const engineSubscriptions = countSubscriptions(engine);
      const clientSubscriptions = countSubscriptions(client);
      const mounted = harness.mount(engine, client);
      app = mounted;
      return {
        engine,
        client,
        engineSubscriptions,
        clientSubscriptions,
        app: mounted,
        socket: () => {
          if (!socket) throw new Error('the client opened no socket');
          return socket;
        },
      };
    }

    afterEach(async () => {
      const mounted = app;
      app = null;
      if (mounted) await harness.act(() => mounted.unmount());
    });

    it('renders an unchanged query zero more times across 1,000 unrelated table writes', async () => {
      const { engine, app: probes } = setup();
      await harness.act(() => {});
      expect(probes.tasks.text()).toBe('a');
      const tasks = probes.tasks.renders();
      const labels = probes.labels.renders();
      expect(tasks).toBe(1);

      // One flush per write, so no batching can hide a re-render.
      const write = async (i: number): Promise<void> => {
        if (i === 1_000) return;
        await harness.act(() => {
          engine.mutate('labels', `l-${i % 50}`, { title: `${i}` }, 2_000 + i);
        });
        await write(i + 1);
      };
      await write(0);

      expect(probes.tasks.renders()).toBe(tasks);
      expect(probes.selected.renders()).toBe(1);
      expect(probes.labels.renders()).toBe(labels + 1_000);
      expect(probes.labels.text().split(',')).toHaveLength(50);
    });

    it('ignores confirmations, status changes, and rows of other tables from the authority', async () => {
      const { engine, app: probes } = setup();
      await harness.act(() => {});
      await harness.act(() => {
        engine.rebase({
          serverVersion: 2,
          lastMutationId: 1,
          records: [
            {
              serverVersion: 1,
              table: 'tasks',
              rowId: 't-1',
              hlc: { wallMs: 1_000, logical: 0, nodeId: 1 },
              deleted: false,
              data: { title: 'a' },
            },
            {
              serverVersion: 2,
              table: 'labels',
              rowId: 'l-1',
              hlc: { wallMs: 1_001, logical: 0, nodeId: 2 },
              deleted: false,
              data: { title: 'bug' },
            },
          ],
        });
      });
      await harness.act(() => engine.setOnline(false));
      expect(probes.tasks.renders()).toBe(1);
      expect(probes.labels.renders()).toBe(2);
      expect(probes.labels.text()).toBe('bug');
      expect(probes.status.text()).toBe('0');

      await harness.act(() => {
        engine.mutate('tasks', 't-1', { title: 'b' }, 3_000);
      });
      expect(probes.tasks.renders()).toBe(2);
      expect(probes.tasks.text()).toBe('b');
      expect(probes.labels.renders()).toBe(2);
    });

    it('follows a changing table name and drops the old table', async () => {
      const { engine, app: probes } = setup();
      await harness.act(() => {
        engine.mutate('labels', 'l-1', { title: 'bug' }, 1_001);
      });
      expect(probes.selected.text()).toBe('a');

      await harness.act(() => probes.select('labels'));
      expect(probes.selected.text()).toBe('bug');
      const renders = probes.selected.renders();
      await harness.act(() => {
        engine.mutate('tasks', 't-1', { title: 'z' }, 1_002);
      });
      expect(probes.selected.renders()).toBe(renders);
      await harness.act(() => {
        engine.mutate('labels', 'l-1', { title: 'fix' }, 1_003);
      });
      expect(probes.selected.renders()).toBe(renders + 1);
      expect(probes.selected.text()).toBe('fix');
    });

    it('exposes the engine, a working mutate, and live status', async () => {
      const { engine, app: probes } = setup();
      await harness.act(() => {});
      expect(probes.engine).toBe(engine);
      expect(probes.status.text()).toBe('1');
      await harness.act(() => {
        probes.mutate('tasks', 't-2', { title: 'x' });
      });
      expect(probes.status.text()).toBe('2');
      expect(probes.tasks.text()).toBe('a,x');
    });

    it('follows WebSocket connection state and peer presence', async () => {
      const { client, socket, app: probes } = setup();
      await harness.act(() => {});
      expect(probes.connection.text()).toBe('stopped:0:0');
      await harness.act(() => client.start());
      expect(probes.connection.text()).toBe('connecting:0:0');
      await harness.act(() => {
        socket().readyState = 1;
        socket().dispatch('open', new Event('open'));
      });
      expect(probes.connection.text()).toBe('open:0:0');
      await harness.act(() => {
        const state = {
          room: 'r',
          clientId: 'peer',
          cursorX: 1,
          cursorY: 1,
          selectionId: null,
          left: false,
        };
        const data = encodeFrame({ kind: 'presence', state }).buffer;
        socket().dispatch('message', new MessageEvent('message', { data }));
      });
      expect(probes.connection.text()).toBe('open:1:1');
      expect(probes.tasks.renders()).toBe(1);
      await harness.act(() => client.stop());
      expect(probes.connection.text()).toBe('stopped:1:1');
    });

    it('unsubscribes everything on unmount', async () => {
      const { engine, engineSubscriptions, clientSubscriptions, app: probes } = setup();
      await harness.act(() => {});
      expect(engineSubscriptions()).toBeGreaterThan(0);
      expect(clientSubscriptions()).toBeGreaterThan(0);
      app = null;
      await harness.act(() => probes.unmount());
      expect(engineSubscriptions()).toBe(0);
      expect(clientSubscriptions()).toBe(0);
      const renders = probes.tasks.renders();
      await harness.act(() => {
        engine.mutate('tasks', 't-1', { title: 'after' }, 9_000);
      });
      expect(probes.tasks.renders()).toBe(renders);
    });

    it('throws a clear error without a provider', () => {
      expect(() => harness.mountOrphan()).toThrow('useSyncEngine must be called');
    });
  });
}
