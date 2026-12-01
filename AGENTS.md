# Working in `lumen-sync`

`lumen-sync` pairs a Rust SQLite WAL authority kernel and binary wire protocol with a TypeScript optimistic client store and React 19 hooks.

## Directory map

| Path                       | Ownership                                                                                                                              |
| -------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-sync-core`   | `Hlc`, `SyncFrame` binary codec, and `SqliteAuthorityEngine`. Deterministic and synchronous; network transports stay out of this crate |
| `crates/lumen-sync-server` | Tokio + Hyper HTTP/frame sync daemon wrapping `SqliteAuthorityEngine`                                                                  |
| `packages/core`            | `@lumen-sync/core`: `SyncEngine` rebase projection, `HlcClock`, `PresenceRoom`, and `EdgeSyncCoordinator`                              |
| `packages/react`           | `@lumen-sync/react`: `useSyncExternalStore` bindings with referentially stable query snapshots                                         |
| `apps/console`             | `@lumen-sync/console`: split-screen network partition and rebase playground                                                            |
| `docs/design.md`           | Canonical consistency model, wire protocol, and authority storage rules                                                                |

## Engineering invariants

1. **Separated base and optimistic layers.** `SyncEngine` never mutates `baseTables` from local client writes; `baseTables` moves exclusively on authoritative `rebase` bundles, and projected views replay unacknowledged `pending` mutations in `mutationId` order.
2. **Idempotent push commits.** `SqliteAuthorityEngine::apply_push` advances `client_watermarks` and `sync_meta.server_version` inside the same SQLite transaction as `sync_rows` mutations. Any retried mutation with `mutation_id <= last_mutation_id` is skipped without side effects.
3. **Bounded clock drift.** Remote HLC wall timestamps exceeding `physical_now_ms + max_drift_ms` are rejected before entering authority storage, preventing a rogue client clock from pinning LWW winners into the future.
4. **Zero `unsafe` Rust and zero `any` TypeScript.** Enforced by Cargo workspace lints and `oxlint`.

## Commands

| Task                       | Command                    |
| -------------------------- | -------------------------- |
| Install JS dependencies    | `mise run install`         |
| Format Rust and TypeScript | `mise run fmt`             |
| Run all CI checks locally  | `mise run check`           |
| Run only Rust checks       | `mise run check:rust`      |
| Run only TypeScript checks | `mise run check:js`        |
| Verify Markdown links      | `mise run check:docs`      |
| Validate GitHub workflows  | `mise run check:workflows` |
