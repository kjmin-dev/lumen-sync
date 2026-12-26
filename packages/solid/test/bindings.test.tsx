import type { Row, SyncEngine } from '@lumen-sync/core';
import { render } from '@solidjs/web';
import { createSignal, flush } from 'solid-js';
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

function titles(rows: readonly Row[]): string {
  return rows.map((row) => String(row['title'])).join(',');
}

function Status() {
  const status = useSyncStatus();
  return <p id="status">{status().pendingCount}</p>;
}

function Orphan() {
  useSyncEngine();
  return null;
}

const harness: BindingHarness = {
  mount(engine, client) {
    const counts = new Map<string, number>();
    const count = (name: string) => counts.set(name, (counts.get(name) ?? 0) + 1);
    const [selectedTable, setSelectedTable] = createSignal('tasks');
    const handles: { engine?: SyncEngine; mutate?: Mutate } = {};

    // Solid runs a component once; what re-runs is each JSX expression that reads a signal.
    function Query(props: { readonly name: string; readonly table: string }) {
      const rows = useQuery(() => props.table);
      const text = () => {
        const current = titles(rows());
        count(props.name);
        return current;
      };
      return <p id={props.name}>{text()}</p>;
    }
    function Connection() {
      const snapshot = useConnection(client);
      const text = () => {
        const { connection, presenceRevision } = snapshot();
        return `${connection}:${presenceRevision}:${client.activePeers().length}`;
      };
      return <p id="connection">{text()}</p>;
    }
    function Handles() {
      handles.mutate = useMutate();
      handles.engine = useSyncEngine();
      return null;
    }

    const host = document.createElement('div');
    const dispose = render(
      () => (
        <SyncProvider engine={engine}>
          <Query name="tasks" table="tasks" />
          <Query name="labels" table="labels" />
          <Query name="selected" table={selectedTable()} />
          <Status />
          <Connection />
          <Handles />
        </SyncProvider>
      ),
      host,
    );
    flush();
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
      select: (table) => {
        setSelectedTable(table);
      },
      mutate,
      engine: seenEngine,
      unmount: dispose,
    };
  },
  mountOrphan() {
    render(() => <Orphan />, document.createElement('div'));
    flush();
  },
  async act(change) {
    change();
    flush();
  },
};

registerBindingSuite('@lumen-sync/solid', harness);
