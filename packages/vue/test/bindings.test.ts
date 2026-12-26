// @vitest-environment happy-dom
import type { Row, SyncEngine } from '@lumen-sync/core';
import { createApp, defineComponent, h, nextTick, shallowRef } from 'vue';
import {
  type BindingHarness,
  type Mutate,
  type QueryProbe,
  registerBindingSuite,
} from '../../core/test/bindings.suite.js';
import {
  provideSyncEngine,
  useConnection,
  useMutate,
  useQuery,
  useSyncEngine,
  useSyncStatus,
} from '../src/index.js';

function titles(rows: readonly Row[]): string {
  return rows.map((row) => String(row['title'])).join(',');
}

const harness: BindingHarness = {
  mount(engine, client) {
    const counts = new Map<string, number>();
    const count = (name: string) => counts.set(name, (counts.get(name) ?? 0) + 1);
    const selectedTable = shallowRef('tasks');
    const handles: { engine?: SyncEngine; mutate?: Mutate } = {};

    const query = (name: string, table: string | typeof selectedTable) =>
      defineComponent(() => {
        const rows = useQuery(table);
        return () => {
          count(name);
          return h('p', { id: name }, titles(rows.value));
        };
      });
    const Tasks = query('tasks', 'tasks');
    const Labels = query('labels', 'labels');
    const Selected = query('selected', selectedTable);
    const Status = defineComponent(() => {
      const status = useSyncStatus();
      return () => {
        count('status');
        return h('p', { id: 'status' }, String(status.value.pendingCount));
      };
    });
    const Connection = defineComponent(() => {
      const snapshot = useConnection(client);
      return () => {
        count('connection');
        const { connection, presenceRevision } = snapshot.value;
        return h(
          'p',
          { id: 'connection' },
          `${connection}:${presenceRevision}:${client.activePeers().length}`,
        );
      };
    });
    const Handles = defineComponent(() => {
      handles.mutate = useMutate();
      handles.engine = useSyncEngine();
      return () => null;
    });
    const app = createApp(
      defineComponent(() => {
        provideSyncEngine(engine);
        return () => [h(Tasks), h(Labels), h(Selected), h(Status), h(Connection), h(Handles)];
      }),
    );
    const host = document.createElement('div');
    app.mount(host);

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
        selectedTable.value = table;
      },
      mutate,
      engine: seenEngine,
      unmount: () => app.unmount(),
    };
  },
  mountOrphan() {
    const app = createApp(
      defineComponent(() => {
        useSyncEngine();
        return () => null;
      }),
    );
    app.config.warnHandler = () => {};
    app.mount(document.createElement('div'));
  },
  async act(change) {
    change();
    await nextTick();
  },
};

registerBindingSuite('@lumen-sync/vue', harness);
