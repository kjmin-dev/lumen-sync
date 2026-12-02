// @vitest-environment happy-dom
import { type Row, SyncEngine, type SyncStatus } from '@lumen-sync/core';
import { act, type ReactNode } from 'react';
import { createRoot, type Root } from 'react-dom/client';
import { afterEach, beforeAll, describe, expect, it } from 'vitest';
import { SyncProvider, useMutate, useQuery, useSyncEngine, useSyncStatus } from '../src/index.js';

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
});
