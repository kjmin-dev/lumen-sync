# @lumen-sync/opfs

Keeps the client's copy of the data, a [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme) replica, in the browser: SQLite on the Origin Private File System, written by a Web Worker. Rows and unsent writes survive a reload or a closed tab.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/core @lumen-sync/opfs
```

## Use

```ts
import { WebSocketSyncClient } from '@lumen-sync/core';
import { openOpfsReplica } from '@lumen-sync/opfs';

const replica = await openOpfsReplica('tasks'); // restored, or created
replica.engine.mutate('tasks', 'task-1', { title: 'Survives a closed tab' });
new WebSocketSyncClient(replica.engine, { url: 'wss://sync.example/v1/ws' }).start();
```

- A replica can be open in one tab at a time. A second tab waits 5 seconds and then fails with an `OpfsReplicaError` whose `code` is `replica_locked`.
- Its name has up to 64 letters, digits, `_`, and `-`.
- Writes are sent only once they are saved. If saving fails, `replica.engine.getStatus().storageError` says why.

## Vite

```ts
// vite.config.ts
export default defineConfig({
  optimizeDeps: { exclude: ['@sqlite.org/sqlite-wasm'] },
  worker: { format: 'es' },
});
```

## More

- [Getting started](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/getting-started.md)
- [Permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md) and [operation](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/operations.md)
- [API reference](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/api.md)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
