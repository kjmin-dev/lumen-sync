# Lumen Sync

[한국어](README.ko.md)

Zero-infrastructure local-first delta sync, server-authoritative mutators, and binary presence engine over SQLite and the edge.

Lumen Sync gives web and native clients instant optimistic writes, offline mutation queues, and sub-frame cursor/selection presence without requiring a dedicated PostgreSQL logical-replication cluster or a proprietary cloud backend. A single Rust authority kernel (`lumen-sync-core`) enforces monotonic per-client idempotency watermarks, bounded Hybrid Logical Clocks (HLC), and field-level Last-Write-Wins merging over SQLite WAL—deployable as the standalone `lumen-sync-server` binary or behind the `@lumen-sync/core` Cloudflare Durable Object coordinator contract.

- [Architecture and consistency model](docs/design.md) — server-authoritative rebase vs. peer CRDT trade-offs, HLC drift bounds, `LS` binary frame layout, and SQLite authority invariants.
- [Roadmap and acceptance gates](ROADMAP.md) — milestones, framework wrapper contracts, and convergence targets.
- [Repository rules](AGENTS.md) — crate/package ownership, lint invariants, and `mise` verification tasks.

## Workspace layout

| Path                       | Stack                                              | Purpose                                                                                                           |
| -------------------------- | -------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-sync-core`   | Rust 1.100, SQLite WAL                             | Bounded `Hlc`, `LS` binary wire codec, and `SqliteAuthorityEngine` with per-client idempotency watermarks         |
| `crates/lumen-sync-server` | Rust 1.100, Hyper, Tokio                           | Standalone sync server (`lumen-sync-server`): `POST /v1/sync`, the `GET /v1/ws` live session, and `/healthz`      |
| `crates/lumen-sync-client` | Rust 1.100, Tokio, rustls                          | Native replica: optimistic `SyncEngine`, the WebSocket session as a testable state machine, and its socket thread |
| `crates/lumen-sync-gpui`   | Rust 1.100, GPUI                                   | `SyncStore` and `Query` entities for `@xds` and other GPUI desktop apps                                           |
| `packages/core`            | TypeScript 7.1 (`tsrs`)                            | `@lumen-sync/core` optimistic `SyncEngine`, rebase projection, `PresenceRoom`, HTTP and WebSocket transports      |
| `packages/edge`            | Cloudflare Workers, Durable Objects SQLite, D1     | `@lumen-sync/edge` `EdgeSyncCoordinator` with hibernation-safe WebSocket presence and stateless `D1Authority`     |
| `packages/opfs`            | SQLite WASM, OPFS, Web Workers                     | `@lumen-sync/opfs` browser persistence: replicas and their offline queues survive tab closes and reloads          |
| `packages/react`           | React 19, TypeScript 7.1                           | `@lumen-sync/react` bindings (`SyncProvider`, `useQuery`, `useMutate`, `useSyncStatus`, `useConnection`)          |
| `packages/solid`           | Solid 2, TypeScript 7.1                            | `@lumen-sync/solid`: the same API as accessors                                                                    |
| `packages/vue`             | Vue 3.5, TypeScript 7.1                            | `@lumen-sync/vue`: the same API as shallow refs (`provideSyncEngine`)                                             |
| `packages/svelte`          | Svelte 5, TypeScript 7.1                           | `@lumen-sync/svelte`: the same API as `{ current }` values (`provideSyncEngine`)                                  |
| `apps/console`             | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | Split-screen chaos playground demonstrating network partition, concurrent offline edits, and authoritative rebase |

## Documentation

All of it is on [lumen-sync.studiocyf.app](https://lumen-sync.studiocyf.app), with a demo to try in the browser and [llms.txt](https://lumen-sync.studiocyf.app/llms.txt) for coding agents.

- [Getting started](docs/getting-started.md): a shared, offline-capable task list with React.
- [Shapes, identities, and permissions](docs/authorization.md): who receives and changes which rows.
- [Deployment and operation](docs/operations.md): your own server or Cloudflare, backups, limits, and troubleshooting.
- [API reference](docs/api.md): the TypeScript packages.
- [Design](docs/design.md): the consistency model and the wire protocol.

## Install

The packages are in alpha: APIs, the wire protocol, and storage schemas may still change between versions.

```sh
npm install @lumen-sync/core @lumen-sync/react # or @lumen-sync/solid, @lumen-sync/svelte, @lumen-sync/vue
npm install @lumen-sync/opfs                   # keeps the replica in the browser
npm install @lumen-sync/edge                   # an authority on Cloudflare Workers
```

Binaries of `lumen-sync-server` are on the [releases page](https://github.com/kjmin-dev/lumen-sync/releases). The Rust crates are not on crates.io; depend on them through git.

## Quickstart

To work in this repository:

```sh
mise trust
mise install
mise run check
```

Run the standalone Rust SQLite sync daemon:

```sh
cargo run -p lumen-sync-server -- --db :memory: --listen 127.0.0.1:4480
```

Exposed beyond localhost, require a token and list the browser origins that may call it (`--help` lists every limit and timeout):

```sh
LUMEN_SYNC_AUTH_TOKEN=change-me-to-a-long-random-token \
  cargo run -p lumen-sync-server -- --db lumen-sync.db --listen 0.0.0.0:4480 \
  --cors-origin https://app.example
```

Launch the split-screen chaos playground against that server (Vite proxies `/v1` and `/healthz` to `127.0.0.1:4480`; set `LUMEN_SYNC_SERVER` to point elsewhere):

```sh
pnpm dev:console
```

## Optimistic mutators and deterministic rebase

```ts
import { HttpSyncTransport, SyncEngine, syncOnce } from '@lumen-sync/core';

// Every replica needs ids of its own. An in-memory one is new each time (see "Persistence" below).
const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
const engine = new SyncEngine(`client-${crypto.randomUUID()}`, nodeId);
engine.mutate('issues', 'iss-1', { title: 'Offline write', done: false });

// Push pending mutations, pull authoritative deltas, and rebase: acknowledged mutations are
// retired and unacknowledged local mutations replay over the server's authoritative base state.
await syncOnce(engine, new HttpSyncTransport('http://127.0.0.1:4480'));
```

Or stay subscribed over one WebSocket: local writes are pushed as they happen, other replicas' commits arrive as deltas, and drops reconnect with backoff and resend whatever is still pending.

```ts
import { WebSocketSyncClient } from '@lumen-sync/core';

const live = new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' });
live.start();
live.sendPresence({ room: 'board-1', cursorX: 120, cursorY: 48, selectionId: 'iss-1' });
live.activePeers(); // other replicas in 'board-1'
```

## Framework bindings

React, Solid, Vue, and Svelte share one API: `useQuery`, `useMutate`, `useSyncStatus`, `useConnection`, and `useSyncEngine` below a provider. A component reading `tasks` does not render again when another table is written, when the replica's status changes, or when the authority confirms rows it already shows. One [shared test suite](packages/core/test/bindings.suite.ts) holds all four to that.

| Framework | Provide the engine                                                  | Read rows                                        |
| --------- | ------------------------------------------------------------------- | ------------------------------------------------ |
| React 19  | `<SyncProvider engine={engine}>`                                    | `const rows = useQuery('tasks')`                 |
| Solid 2   | `<SyncProvider engine={engine}>`                                    | `const rows = useQuery('tasks')`, `rows()`       |
| Vue 3.5   | `provideSyncEngine(engine)` or `app.provide(syncEngineKey, engine)` | `const rows = useQuery('tasks')`, `rows.value`   |
| Svelte 5  | `provideSyncEngine(engine)`                                         | `const rows = useQuery('tasks')`, `rows.current` |

Solid, Vue, and Svelte also accept a reactive table name: an accessor, a ref or getter, and a function. The provider's engine is read once there; remount the subtree under a new key to swap it.

### GPUI desktop apps

`lumen-sync-gpui` gives views one entity per table, which notifies only when that table's rows changed:

```rust
let engine = SyncEngine::with_random_identity()?;
let store = cx.new(|cx| SyncStore::new(engine, cx));
store.update(cx, |store, cx| store.connect(Endpoint::new("wss://sync.example/v1/ws"), cx))?;

let tasks = store.update(cx, |store, cx| store.query("tasks", cx));
cx.observe(&tasks, |_, _, cx| cx.notify()).detach(); // in a view; render tasks.read(cx).rows()
```

The native replica lives in memory: mutations still queued when the app quits are lost. GPUI has no stable release, so the crate pins the exact version `gpui-kit` 0.9 (and `@xds`) uses.

## Partial sync and authorization

A replica can subscribe to a _shape_, the rows it needs, and change it at any time:

```ts
engine.setShape({
  tables: [
    { table: 'issues', where: [{ field: 'done', op: 'eq', value: false }] },
    { table: 'labels', where: [] },
  ],
});
engine.onRejected(({ table, rowId, reason }) => toast(`${table}/${rowId}: ${reason}`));
```

On the authority, a policy decides what each identity may write and read. It can accept, rewrite, or reject every mutation. A rejected one rolls back on the replica that made it, and the writes queued behind it still go through:

```ts
import { bearerToken, EdgeSyncCoordinator, type SyncPolicy } from '@lumen-sync/edge';

const policy: SyncPolicy = {
  revision: '1', // change it when audience or scopes change
  authorize: ({ subject }, { patch, current }) => {
    if (current && current.owner !== subject) return { action: 'reject', reason: 'not yours' };
    if (current || !patch) return { action: 'accept' };
    return { action: 'rewrite', patch: { ...patch, owner: subject } };
  },
  audience: (_table, _rowId, fields) => (fields.public ? 'everyone' : [String(fields.owner)]),
};

export class Coordinator extends EdgeSyncCoordinator {
  protected override policy() {
    return policy;
  }
  protected override async authenticate(request: Request) {
    const user = await verifyJwt(bearerToken(request.headers)); // yours
    return user && { subject: user.id, claims: {} };
  }
}
```

In Rust, embed `lumen-sync-server` as a library: [`examples/policy_server.rs`](crates/lumen-sync-server/examples/policy_server.rs) is a complete server with identities and a policy. The prebuilt binary has a shared token only. See [docs/design.md §8](docs/design.md#8-shapes-and-authorization) for the exact rules and what policies do not cover.

## Persistence

In the browser, `@lumen-sync/opfs` keeps a replica in SQLite on the Origin Private File System. A dedicated worker does the writing. On reopen, the replica comes back with its client id, base rows, pending queue, and clock, before any network round trip. Writes are pushed only after they are durable, and one replica is open in one tab at a time.

```ts
import { WebSocketSyncClient } from '@lumen-sync/core';
import { openOpfsReplica } from '@lumen-sync/opfs';

const replica = await openOpfsReplica('issues'); // hydrated from OPFS, or created
replica.engine.mutate('issues', 'iss-2', { title: 'Survives a closed tab' });
new WebSocketSyncClient(replica.engine, { url: 'wss://sync.example/v1/ws' }).start();
```

Bundlers must not pre-bundle `@sqlite.org/sqlite-wasm`. With Vite, add `optimizeDeps: { exclude: ['@sqlite.org/sqlite-wasm'] }` and `worker: { format: 'es' }`.

With durable replicas, the server can purge old delete tombstones. Replicas that were offline past the purge rebuild their base automatically:

```sh
cargo run -p lumen-sync-server -- --db lumen-sync.db --tombstone-retention-ms 2592000000  # 30 days
```

Every push is on disk before it is acknowledged. `--durability normal` is faster but can lose acknowledged writes in a power failure ([details](docs/design.md#durability)).

After restoring the database from a backup, start the server once with `--rotate-authority-id`. Replicas that saw the newer history then rebuild and resend their queues ([details](docs/design.md#resync)).

## Cloudflare Edge host

Deploy the same sync and presence protocol on Cloudflare Workers with Durable Object SQLite (`EdgeSyncCoordinator`, hibernation-safe WebSockets) or stateless Cloudflare D1 (`createD1Handler`):

```ts
import { createEdgeHandler, EdgeSyncCoordinator } from '@lumen-sync/edge';

export { EdgeSyncCoordinator };
export default createEdgeHandler({
  resolveCoordinatorName: (req) => new URL(req.url).searchParams.get('workspace') ?? 'default',
});
```

See [packages/edge/wrangler.jsonc](packages/edge/wrangler.jsonc) for the Durable Object SQLite migration (`new_sqlite_classes`) and optional D1 / auth / compaction bindings.

## License

[MIT](LICENSE)
