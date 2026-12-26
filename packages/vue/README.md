# @lumen-sync/vue

Vue bindings for [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme), a local-first sync engine. A component renders again only when the rows it reads change.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/core @lumen-sync/vue
```

Needs Vue 3.5 or later.

## Use

```vue
<!-- App.vue: hands the engine to everything below -->
<script setup>
import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
import { provideSyncEngine } from '@lumen-sync/vue';
import Tasks from './Tasks.vue';

const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
const engine = new SyncEngine(`client-${crypto.randomUUID()}`, nodeId);
new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' }).start();
provideSyncEngine(engine);
</script>

<template><Tasks /></template>

<!-- Tasks.vue -->
<script setup>
import { useMutate, useQuery } from '@lumen-sync/vue';

const tasks = useQuery('tasks'); // a shallow ref
const mutate = useMutate();
</script>

<template>
  <button
    v-for="task in tasks"
    :key="task.id"
    @click="mutate('tasks', task.id, { done: !task.done })"
  >
    {{ task.title }}
  </button>
</template>
```

`useSyncStatus()` reports the unsent writes and the sync version, and `useConnection(client)` reports the state of a `WebSocketSyncClient` (both return shallow refs).

The client and the server are described in [`@lumen-sync/core`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/core#readme).

## More

- [Getting started](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/getting-started.md)
- [Permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md) and [operation](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/operations.md)
- [API reference](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/api.md)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
