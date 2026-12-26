# @lumen-sync/react

React bindings for [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme), a local-first sync engine. A component renders again only when the rows it reads change.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/core @lumen-sync/react
```

Needs React 19.

## Use

```tsx
import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
import { SyncProvider, useMutate, useQuery } from '@lumen-sync/react';

const engine = new SyncEngine(`client-${crypto.randomUUID()}`, 101);
new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' }).start();

function Tasks() {
  const tasks = useQuery('tasks');
  const mutate = useMutate();
  return tasks.map((task) => (
    <button key={task.id} onClick={() => mutate('tasks', task.id, { done: !task.done })}>
      {task.done ? '☑' : '☐'} {String(task.title)}
    </button>
  ));
}

export const App = () => (
  <SyncProvider engine={engine}>
    <Tasks />
  </SyncProvider>
);
```

`useSyncStatus()` reports the unsent writes and the sync version, and `useConnection(client)` the state of a `WebSocketSyncClient`.

The client and the server are described in [`@lumen-sync/core`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/core#readme).

## More

- [Overview and guides](https://github.com/kjmin-dev/lumen-sync#readme)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
