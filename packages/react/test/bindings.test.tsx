// @vitest-environment happy-dom
import type { Row, SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
import { act, type ReactNode, useEffect, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { beforeAll } from 'vitest';
import {
  type BindingHarness,
  type Mutate,
  type QueryProbe,
  registerBindingSuite,
} from '../../core/test/bindings.suite.js';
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

function titles(rows: readonly Row[]): string {
  return rows.map((row) => String(row['title'])).join(',');
}

function mountNode(node: ReactNode): { host: HTMLElement; unmount: () => void } {
  const host = document.createElement('div');
  const root = createRoot(host);
  act(() => root.render(node));
  return { host, unmount: () => root.unmount() };
}

type Count = (name: string) => void;

interface QueryProps {
  readonly table: string;
  readonly name: string;
  readonly count: Count;
}

function Query({ table, name, count }: QueryProps) {
  const rows = useQuery(table);
  count(name);
  return <p id={name}>{titles(rows)}</p>;
}

/** Hands `setTable` out once mounted, so the test can switch the table from outside. */
function Selected({
  count,
  onReady,
}: {
  readonly count: Count;
  readonly onReady: (select: (table: string) => void) => void;
}) {
  const [table, setTable] = useState('tasks');
  useEffect(() => onReady(setTable), [onReady]);
  return <Query table={table} name="selected" count={count} />;
}

function Status() {
  return <p id="status">{useSyncStatus().pendingCount}</p>;
}

function Connection({ client }: { readonly client: WebSocketSyncClient }) {
  const { connection, presenceRevision } = useConnection(client);
  return (
    <p id="connection">{`${connection}:${presenceRevision}:${client.activePeers().length}`}</p>
  );
}

function Handles({ onReady }: { readonly onReady: (engine: SyncEngine, mutate: Mutate) => void }) {
  const engine = useSyncEngine();
  const mutate = useMutate();
  useEffect(() => onReady(engine, mutate), [engine, mutate, onReady]);
  return null;
}

function Orphan() {
  useSyncEngine();
  return null;
}

const harness: BindingHarness = {
  mount(engine, client) {
    const counts = new Map<string, number>();
    const count: Count = (name) => void counts.set(name, (counts.get(name) ?? 0) + 1);
    const handles: {
      engine?: SyncEngine;
      mutate?: Mutate;
      select?: (table: string) => void;
    } = {};
    const onSelect = (next: (table: string) => void) => {
      handles.select = next;
    };
    const onHandles = (seen: SyncEngine, mutate: Mutate) => {
      handles.engine = seen;
      handles.mutate = mutate;
    };
    const { host, unmount } = mountNode(
      <SyncProvider engine={engine}>
        <Query table="tasks" name="tasks" count={count} />
        <Query table="labels" name="labels" count={count} />
        <Selected count={count} onReady={onSelect} />
        <Status />
        <Connection client={client} />
        <Handles onReady={onHandles} />
      </SyncProvider>,
    );
    const probe = (name: string): QueryProbe => ({
      renders: () => counts.get(name) ?? 0,
      text: () => host.querySelector(`#${name}`)?.textContent ?? '',
    });
    const { engine: seenEngine, mutate } = handles;
    if (!mutate || !seenEngine) throw new Error('probes did not render');
    return {
      tasks: probe('tasks'),
      labels: probe('labels'),
      selected: probe('selected'),
      status: probe('status'),
      connection: probe('connection'),
      select: (table) => handles.select?.(table),
      mutate,
      engine: seenEngine,
      unmount,
    };
  },
  mountOrphan() {
    const original = console.error;
    console.error = () => {};
    try {
      mountNode(<Orphan />);
    } finally {
      console.error = original;
    }
  },
  async act(change) {
    act(change);
  },
};

registerBindingSuite('@lumen-sync/react', harness);
