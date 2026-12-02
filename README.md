# Lumen Sync

[한국어](README.ko.md)

Zero-infrastructure local-first delta sync, server-authoritative mutators, and binary presence engine over SQLite and the edge.

Lumen Sync gives web and native clients instant optimistic writes, offline mutation queues, and sub-frame cursor/selection presence without requiring a dedicated PostgreSQL logical-replication cluster or a proprietary cloud backend. A single Rust authority kernel (`lumen-sync-core`) enforces monotonic per-client idempotency watermarks, bounded Hybrid Logical Clocks (HLC), and field-level Last-Write-Wins merging over SQLite WAL—deployable as the standalone `lumen-sync-server` binary or behind the `@lumen-sync/core` Cloudflare Durable Object coordinator contract.

- [Architecture and consistency model](docs/design.md) — server-authoritative rebase vs. peer CRDT trade-offs, HLC drift bounds, `LS` binary frame layout, and SQLite authority invariants.
- [Roadmap and acceptance gates](ROADMAP.md) — milestones, framework wrapper contracts, and convergence targets.
- [Repository rules](AGENTS.md) — crate/package ownership, lint invariants, and `mise` verification tasks.

## Workspace layout

| Path                       | Stack                                              | Purpose                                                                                                                |
| -------------------------- | -------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-sync-core`   | Rust 1.100, SQLite WAL                             | Bounded `Hlc`, `LS` binary wire codec, and `SqliteAuthorityEngine` with per-client idempotency watermarks              |
| `crates/lumen-sync-server` | Rust 1.100, Hyper, Tokio                           | Standalone sync server (`lumen-sync-server`) serving `/v1/sync` binary frames and `/healthz`                           |
| `packages/core`            | TypeScript 7.1 (`tsrs`)                            | `@lumen-sync/core` optimistic `SyncEngine`, deterministic rebase projection, `PresenceRoom`, and `EdgeSyncCoordinator` |
| `packages/react`           | React 19, TypeScript 7.1                           | `@lumen-sync/react` bindings (`SyncProvider`, `useQuery`, `useMutate`, `useSyncStatus`)                                |
| `apps/console`             | React 19, Vite 8, Tailwind v4, `@lumen-ticks/core` | Split-screen chaos playground demonstrating network partition, concurrent offline edits, and authoritative rebase      |

## Quickstart

```sh
mise trust
mise install
mise run check
```

Run the standalone Rust SQLite sync daemon:

```sh
cargo run -p lumen-sync-server -- --db :memory: --listen 127.0.0.1:4480
```

Launch the split-screen chaos playground against that server (Vite proxies `/v1` and `/healthz` to `127.0.0.1:4480`; set `LUMEN_SYNC_SERVER` to point elsewhere):

```sh
pnpm dev:console
```

## Optimistic mutators and deterministic rebase

```ts
import { HttpSyncTransport, SyncEngine, syncOnce } from '@lumen-sync/core';

// Until replica persistence lands, use a fresh client id per engine instance.
const engine = new SyncEngine(`client-${crypto.randomUUID()}`, 101);
engine.mutate('issues', 'iss-1', { title: 'Offline write', done: false });

// Push pending mutations, pull authoritative deltas, and rebase: acknowledged mutations are
// retired and unacknowledged local mutations replay over the server's authoritative base state.
await syncOnce(engine, new HttpSyncTransport('http://127.0.0.1:4480'));
```

## License

[MIT](LICENSE)
