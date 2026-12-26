import { SyncEngine } from '@lumen-sync/core';
import { expect, it } from 'vitest';
import { createSSRApp, defineComponent, h } from 'vue';
import { renderToString } from 'vue/server-renderer';
import { syncEngineKey, useQuery } from '../src/index.js';

it('renders rows on the server and leaves no subscription behind', async () => {
  const engine = new SyncEngine('c-test', 1);
  engine.mutate('tasks', 't-1', { title: 'a' }, 1_000);
  const original = engine.subscribe;
  let active = 0;
  engine.subscribe = (listener) => {
    active += 1;
    const unsubscribe = original(listener);
    return () => {
      active -= 1;
      unsubscribe();
    };
  };
  const app = createSSRApp(
    defineComponent(() => {
      const rows = useQuery('tasks');
      return () => h('p', String(rows.value[0]?.['title']));
    }),
  );
  app.provide(syncEngineKey, engine);
  expect(await renderToString(app)).toBe('<p>a</p>');
  expect(active).toBe(0);
});
