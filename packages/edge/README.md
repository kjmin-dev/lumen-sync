# @lumen-sync/edge

The server, or _authority_, of [Lumen Sync](https://github.com/kjmin-dev/lumen-sync#readme) on Cloudflare Workers: a Durable Object with SQLite and WebSockets that hibernate, or D1 over HTTP without WebSockets.

> **Alpha.** The API, the wire protocol, and the storage schemas may change between versions. Upgrade clients and the server together.

```sh
npm install @lumen-sync/edge @cloudflare/workers-types
```

## Durable Object

```ts
import { createEdgeHandler, EdgeSyncCoordinator } from '@lumen-sync/edge';

export { EdgeSyncCoordinator };
export default createEdgeHandler({
  // One coordinator, and so one database, per workspace.
  resolveCoordinatorName: (request) =>
    new URL(request.url).searchParams.get('workspace') ?? 'default',
});
```

```jsonc
// wrangler.jsonc
{
  "name": "my-sync",
  "main": "src/index.ts",
  "compatibility_date": "2026-12-01",
  "durable_objects": {
    "bindings": [{ "name": "SYNC_COORDINATOR", "class_name": "EdgeSyncCoordinator" }],
  },
  "migrations": [{ "tag": "v1", "new_sqlite_classes": ["EdgeSyncCoordinator"] }],
}
```

Clients connect to `wss://<worker>/v1/ws?workspace=<name>` with [`@lumen-sync/core`](https://github.com/kjmin-dev/lumen-sync/tree/main/packages/core#readme).

## D1

`createD1Handler()` serves `POST /v1/sync` (and `GET /healthz`) from a D1 binding named `DB`. It has no WebSocket, so clients poll with `syncOnce` and `HttpSyncTransport`.

## Before going public

Without further setup, anyone who can reach the Worker can read and write everything. Set the secret `LUMEN_SYNC_AUTH_TOKEN` (at least 16 letters, digits, `.`, `_`, `~`, and `-`) for one shared token. To decide per user, override `authenticate` and `policy`, or pass them to `createD1Handler`: see [identities and permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md). `LUMEN_SYNC_CORS_ORIGINS` lists the browser origins that may connect, separated by commas and without a path: `https://app.example`.

## More

- [Getting started](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/getting-started.md)
- [Permissions](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/authorization.md) and [operation](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/operations.md)
- [API reference](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/api.md)
- [Consistency model, wire protocol, and limits](https://github.com/kjmin-dev/lumen-sync/blob/main/docs/design.md)

MIT licensed.
