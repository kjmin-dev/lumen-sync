# @lumen-sync/solid

Solid bindings for [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme), a local-first sync engine. Reactive expressions reading a query re-run only when its rows change.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/core @lumen-sync/solid
```

Needs Solid 2.

## Use

```tsx
import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
import { SyncProvider, useMutate, useQuery } from '@lumen-sync/solid';
import { For } from 'solid-js';

const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
const engine = new SyncEngine(`client-${crypto.randomUUID()}`, nodeId);
new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' }).start();

function Tasks() {
  const tasks = useQuery('tasks'); // an accessor
  const mutate = useMutate();
  return (
    <For each={tasks()}>
      {(task) => (
        <button onClick={() => mutate('tasks', task.id, { done: !task.done })}>
          {String(task.title)}
        </button>
      )}
    </For>
  );
}

export const App = () => (
  <SyncProvider engine={engine}>
    <Tasks />
  </SyncProvider>
);
```

`useSyncStatus()` reports the unsent writes and the sync version, and `useConnection(client)` reports the state of a `WebSocketSyncClient` (both return accessors).

The client and the server are described in [`@lumen-sync/core`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/core#readme).

## More

- [Getting started](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/getting-started.md)
- [Permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md) and [operation](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/operations.md)
- [API reference](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/api.md)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
