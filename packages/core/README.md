# @lumen-sync/core

The client of [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme), a local-first sync engine over SQLite. Each client keeps a copy of the data, a _replica_, and applies writes to it at once, even offline. A server, the _authority_, puts them in one order for everyone.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/core
```

## Use

```ts
import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';

// Every replica needs ids of its own. An in-memory one is new each time.
const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
const engine = new SyncEngine(`client-${crypto.randomUUID()}`, nodeId);
const client = new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' });
client.start();

engine.mutate('tasks', 'task-1', { title: 'Write docs', done: false }); // shows at once
engine.mutate('tasks', 'task-1', { done: true }); // changes one field
engine.mutate('tasks', 'task-1', null); // deletes the row

engine.subscribe(() => render(engine.queryTable('tasks')));
engine.onRejected(({ rowId, reason }) => alert(`${rowId}: ${reason}`));
```

`HttpSyncTransport` and `syncOnce` do one round over HTTP instead of keeping a socket open.

## Run an authority

```sh
lumen-sync-server --db lumen-sync.db --listen 127.0.0.1:4480 --cors-origin http://localhost:5173
```

Get `lumen-sync-server` from the [releases page](https://github.com/kjmin-dev/lumen-sync/releases), or build it with Rust 1.100 or later: `cargo install --git https://github.com/kjmin-dev/lumen-sync lumen-sync-server`. To run on Cloudflare instead, see [`@lumen-sync/edge`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/edge#readme).

macOS blocks downloaded binaries that Apple has not notarized, and these are not. After checking the file against `SHA256SUMS`, unblock it with `xattr -d com.apple.quarantine lumen-sync-server`.

## Related packages

- Bindings: [`@lumen-sync/react`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/react#readme), [`solid`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/solid#readme), [`svelte`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/svelte#readme), [`vue`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/vue#readme)
- Persistence in the browser: [`@lumen-sync/opfs`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/opfs#readme)
- Authority on Cloudflare: [`@lumen-sync/edge`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/edge#readme)

## More

- [Getting started](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/getting-started.md)
- [Permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md) and [operation](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/operations.md)
- [API reference](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/api.md)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
