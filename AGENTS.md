# Working in `lumen-sync`

`lumen-sync` pairs a Rust SQLite WAL authority kernel and binary wire protocol with a TypeScript optimistic client store and React 19 hooks.

## Directory map

| Path                       | Ownership                                                                                                                                 |
| -------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `crates/lumen-sync-core`   | `Hlc`, `SyncFrame` binary codec, and `SqliteAuthorityEngine`. Deterministic and synchronous; network transports stay out of this crate    |
| `crates/lumen-sync-server` | Tokio + Hyper daemon wrapping `SqliteAuthorityEngine`: `POST /v1/sync`, the `GET /v1/ws` session, limits, auth, and graceful shutdown     |
| `packages/core`            | `@lumen-sync/core`: `SyncEngine` rebase projection and resync, `HlcClock`, `PresenceRoom`, `LS` codec, transports, and `PersistedReplica` |
| `packages/edge`            | `@lumen-sync/edge`: Cloudflare Durable Object SQLite `EdgeSyncCoordinator` with hibernation-safe WebSocket presence, plus `D1Authority`   |
| `packages/opfs`            | `@lumen-sync/opfs`: `ReplicaStore` on SQLite (`@sqlite.org/sqlite-wasm`, `opfs-sahpool`) in a dedicated worker, one Web Lock per replica  |
| `packages/react`           | `@lumen-sync/react`: `useSyncExternalStore` bindings with referentially stable query snapshots, plus `useConnection`                      |
| `apps/console`             | `@lumen-sync/console`: split-screen network partition and rebase playground                                                               |
| `fixtures/wire`            | Byte-exact `LS` frames checked by both the Rust and TypeScript codecs                                                                     |
| `docs/design.md`           | Canonical consistency model, wire protocol, and authority storage rules                                                                   |

## Engineering invariants

1. **Separated base and optimistic layers.** `SyncEngine` never mutates `baseTables` from local client writes; `baseTables` moves exclusively on authoritative `rebase` bundles, and projected views replay unacknowledged `pending` mutations in `mutationId` order. Pending mutations retire only on a complete pull page (`hasMore` false), never on `pushAck` or a partial page.
2. **Idempotent, gap-free push commits.** `SqliteAuthorityEngine::apply_push` advances `client_watermarks` and `sync_meta.server_version` inside the same SQLite transaction as `sync_rows` mutations. Any retried mutation with `mutation_id <= last_mutation_id` is skipped without side effects; the next new mutation must be exactly `last_mutation_id + 1`, and any rejection rolls back the whole batch, including the authority clock.
3. **Order-independent field-level LWW.** Conflicts resolve per field on the full `(wall_ms, logical, node_id)` HLC order, and delete tombstones that writes older than the delete cannot cross. The stored result must depend only on the set of accepted mutations, never on push order (see `docs/design.md` §5).
4. **Bounded clock drift.** Remote HLC wall timestamps exceeding `physical_now_ms + max_drift_ms` are rejected before entering authority storage, preventing a rogue client clock from pinning LWW winners into the future.
5. **One wire format in two languages.** `SyncFrame` changes land in Rust, TypeScript, and `fixtures/wire` together; the fixture tests and `mise run check:e2e` must pass.
6. **Zero `unsafe` Rust and zero `any` TypeScript.** Enforced by Cargo workspace lints and `oxlint`.
7. **Durable before pushed, rebuilt before resent.** A persisted replica pushes only mutations its `ReplicaStore` has confirmed (`pushableMutations`), and each store `write` is one atomic batch. During an `authority` resync, nothing is pushed until the complete page renumbers the queue. A rebuilt base replaces the visible one only on a complete page (see `docs/design.md` §6).

## Commands

| Task                        | Command                    |
| --------------------------- | -------------------------- |
| Install JS dependencies     | `mise run install`         |
| Format Rust and TypeScript  | `mise run fmt`             |
| Run all CI checks locally   | `mise run check`           |
| Run only Rust checks        | `mise run check:rust`      |
| Run only TypeScript checks  | `mise run check:js`        |
| Run TS ↔ Rust e2e suite     | `mise run check:e2e`       |
| Measure design timing gates | `mise run bench`           |
| Verify Markdown links       | `mise run check:docs`      |
| Validate GitHub workflows   | `mise run check:workflows` |
