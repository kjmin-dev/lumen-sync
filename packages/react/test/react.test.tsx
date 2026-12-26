// @vitest-environment happy-dom
import {
  encodeFrame,
  type Row,
  SyncEngine,
  type SyncStatus,
  type WebSocketEvents,
  type WebSocketLike,
  WebSocketSyncClient,
  type WebSocketSyncSnapshot,
} from '@lumen-sync/core';
import { act, type ReactNode } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import {
  SyncProvider,
  useConnection,
  useMutate,
  useQuery,
  useSyncEngine,
  useSyncStatus,
} from '../src/index.js';

beforeAll(() => {
  Reflect.set(globalThis, 'IS_REACT_ACT_ENVIRONMENT', true);
});

let root: Root | null = null;

afterEach(() => {
  act(() => root?.unmount());
  root = null;
});

function render(node: ReactNode): void {
  root = createRoot(document.createElement('div'));
  act(() => root?.render(node));
}

/** Records every render of a `useQuery(table)` consumer. */
function createQueryProbe(table: string) {
  const renders: (readonly Row[])[] = [];
  function QueryProbe() {
    renders.push(useQuery(table));
    return null;
  }
  return { QueryProbe, renders };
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

function Orphan() {
  useSyncEngine();
  return null;
}

describe('@lumen-sync/react bindings', () => {
  it('re-renders a query only when its own table changes', () => {
    const engine = new SyncEngine('c-test', 1);
    engine.mutate('tasks', 't-1', { title: 'a' }, 1_000);
    const tasks = createQueryProbe('tasks');
    const labels = createQueryProbe('labels');
    render(
      <SyncProvider engine={engine}>
        <tasks.QueryProbe />
        <labels.QueryProbe />
      </SyncProvider>,
    );
    expect(tasks.renders).toHaveLength(1);
    expect(labels.renders).toHaveLength(1);
    expect(tasks.renders.at(-1)).toEqual([{ id: 't-1', title: 'a' }]);

    act(() => {
      engine.mutate('labels', 'l-1', { name: 'bug' }, 1_001);
    });
    expect(tasks.renders).toHaveLength(1);
    expect(labels.renders).toHaveLength(2);

    // Authoritative confirmation of what is already projected is invisible to subscribers.
    act(() => {
      engine.rebase({
        serverVersion: 2,
        lastMutationId: 2,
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
            hlc: { wallMs: 1_001, logical: 0, nodeId: 1 },
            deleted: false,
            data: { name: 'bug' },
          },
        ],
      });
    });
    expect(tasks.renders).toHaveLength(1);
    expect(labels.renders).toHaveLength(2);

    act(() => {
      engine.mutate('tasks', 't-1', { title: 'b' }, 1_002);
    });
    expect(tasks.renders).toHaveLength(2);
    expect(labels.renders).toHaveLength(2);
    expect(tasks.renders.at(-1)).toEqual([{ id: 't-1', title: 'b' }]);
  });

  it('exposes status and a stable mutate callback', () => {
    const engine = new SyncEngine('c-test', 1);
    const statuses: SyncStatus[] = [];
    const mutators: ReturnType<typeof useMutate>[] = [];
    const engines: SyncEngine[] = [];
    function StatusProbe() {
      statuses.push(useSyncStatus());
      mutators.push(useMutate());
      engines.push(useSyncEngine());
      return null;
    }
    render(
      <SyncProvider engine={engine}>
        <StatusProbe />
      </SyncProvider>,
    );
    act(() => {
      mutators[0]?.('tasks', 't-1', { title: 'x' });
    });
    expect(statuses.map((s) => s.pendingCount)).toEqual([0, 1]);
    expect(new Set(mutators).size).toBe(1);
    expect(new Set(engines)).toEqual(new Set([engine]));
    expect(engine.queryTable('tasks')).toEqual([{ id: 't-1', title: 'x' }]);
  });

  it('throws a clear error outside <SyncProvider>', () => {
    const original = console.error;
    console.error = () => {};
    try {
      expect(() => render(<Orphan />)).toThrow('inside <SyncProvider>');
    } finally {
      console.error = original;
    }
  });

  it('follows WebSocket connection state and peer presence', () => {
    const engine = new SyncEngine('c-test', 1);
    let socket: IdleSocket | null = null;
    const client = new WebSocketSyncClient(engine, {
      url: 'ws://authority.test/v1/ws',
      createSocket: () => {
        socket = new IdleSocket();
        return socket;
      },
    });
    const snapshots: WebSocketSyncSnapshot[] = [];
    function ConnectionProbe() {
      snapshots.push(useConnection(client));
      return null;
    }
    render(<ConnectionProbe />);
    expect(snapshots.at(-1)?.connection).toBe('stopped');

    act(() => client.start());
    expect(snapshots.at(-1)?.connection).toBe('connecting');
    act(() => {
      if (!socket) throw new Error('no socket');
      socket.readyState = 1;
      socket.dispatch('open', new Event('open'));
    });
    expect(snapshots.at(-1)).toMatchObject({ connection: 'open', sessions: 1 });

    const rendersBefore = snapshots.length;
    act(() => {
      const state = {
        room: 'r',
        clientId: 'peer',
        cursorX: 1,
        cursorY: 1,
        selectionId: null,
        left: false,
      };
      const data = encodeFrame({ kind: 'presence', state }).buffer;
      socket?.dispatch('message', new MessageEvent('message', { data }));
    });
    expect(snapshots.length).toBe(rendersBefore + 1);
    expect(snapshots.at(-1)?.presenceRevision).toBe(1);
    expect(client.activePeers()).toMatchObject([{ clientId: 'peer' }]);
    act(() => client.stop());
    expect(snapshots.at(-1)?.connection).toBe('stopped');
  });
});
