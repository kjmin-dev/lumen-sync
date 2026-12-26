import type { SyncEngine } from '@lumen-sync/core';
import { flushSync, mount, tick, unmount } from 'svelte';
import {
  type BindingHarness,
  type Mutate,
  type QueryProbe,
  registerBindingSuite,
} from '../../core/test/bindings.suite.js';
import App from './App.svelte';
import Orphan from './Orphan.svelte';

const harness: BindingHarness = {
  mount(engine, client) {
    const counts = new Map<string, number>();
    const handles: { engine?: SyncEngine; mutate?: Mutate } = {};
    const host = document.createElement('div');
    const app = mount(App, {
      target: host,
      props: {
        engine,
        client,
        count: (name: string) => counts.set(name, (counts.get(name) ?? 0) + 1),
        onhandles: (seen: SyncEngine, mutate: Mutate) => {
          handles.engine = seen;
          handles.mutate = mutate;
        },
      },
    }) as { select(table: string): void };
    flushSync();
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
      select: (table) => app.select(table),
      mutate,
      engine: seenEngine,
      unmount: () => void unmount(app),
    };
  },
  mountOrphan() {
    mount(Orphan, { target: document.createElement('div') });
    flushSync();
  },
  async act(change) {
    change();
    flushSync();
    // `createSubscriber` releases its subscription in a microtask after the last reader is gone.
    await tick();
  },
};

registerBindingSuite('@lumen-sync/svelte', harness);
