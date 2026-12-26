# @lumen-sync/svelte

Svelte bindings for [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme), a local-first sync engine. Readers of a query's `.current` re-run only when its rows change.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/core @lumen-sync/svelte
```

Needs Svelte 5.40 or later.

## Use

```svelte
<!-- App.svelte: hands the engine to everything below -->
<script>
  import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
  import { provideSyncEngine } from '@lumen-sync/svelte';
  import Tasks from './Tasks.svelte';

  const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
  const engine = new SyncEngine(`client-${crypto.randomUUID()}`, nodeId);
  new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' }).start();
  provideSyncEngine(engine);
</script>

<Tasks />

<!-- Tasks.svelte -->
<script>
  import { useMutate, useQuery } from '@lumen-sync/svelte';

  const tasks = useQuery('tasks'); // read `tasks.current`, do not destructure it
  const mutate = useMutate();
</script>

{#each tasks.current as task (task.id)}
  <button onclick={() => mutate('tasks', task.id, { done: !task.done })}>{task.title}</button>
{/each}
```

`useSyncStatus()` reports the unsent writes and the sync version, and `useConnection(client)` reports the state of a `WebSocketSyncClient` (both return `{ current }` objects).

The client and the server are described in [`@lumen-sync/core`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/core#readme).

## More

- [Getting started](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/getting-started.md)
- [Permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md) and [operation](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/operations.md)
- [API reference](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/api.md)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
