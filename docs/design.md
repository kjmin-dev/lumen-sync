# Lumen Sync consistency and wire protocol design

## 1. Design verdicts

| Architecture option                                                          | Verdict  | Rationale                                                                                                              |
| ---------------------------------------------------------------------------- | -------- | ---------------------------------------------------------------------------------------------------------------------- |
| Require PostgreSQL logical replication + external cache cluster              | Rejected | Blocks single-node VPS apps, desktop sidecars, and SQLite/D1 deployments                                               |
| Pure peer-to-peer CRDTs as the primary database model                        | Rejected | Cannot enforce server-side authorization, foreign-key invariants, or quota checks without trusted authority            |
| Server-authoritative mutators + client optimistic rebase + field HLC helpers | Adopted  | Gives 0 ms local writes while keeping the server the sole authority over committed state and access rules              |
| Unbounded wall-clock Last-Write-Wins                                         | Rejected | One misconfigured client clock 1 hour ahead silently wins every concurrent write; enforce bounded HLC (`max_drift_ms`) |
| Separate WebSocket connections for data sync and ephemeral cursor presence   | Rejected | Multiplex sync frames and ephemeral `Presence` frames on one connection with distinct frame tags                       |

## 2. Core principles

1. **Zero-latency local projection, single-point server linearization.** Local mutators project immediately in memory (and optional OPFS SQLite), while `sync_meta.server_version` in SQLite WAL defines a strict total order over committed deltas.
2. **At-least-once network, exactly-once mutation effect.** Clients assign contiguous `mutation_id`s (1, 2, 3, …) per `client_id`. The authority commits `client_watermarks` atomically with row updates, making push retries idempotent, and rejects a gap instead of skipping over unsent mutations.
3. **Host-agnostic authority contract.** The exact push/pull watermark protocol runs on a standalone Rust binary (`lumen-sync-server` + SQLite) or inside a Cloudflare Durable Object (`EdgeSyncCoordinator`).

## 3. Architecture

```
Browser / Native Replica (@lumen-sync/core)            Authority (lumen-sync-server or Edge DO)
┌─────────────────────────────────────────┐           ┌──────────────────────────────────────────┐
│ Projected View = Base + Pending Queue   │  Push     │ SqliteAuthorityEngine (SQLite WAL)       │
│  ├─ Pending [m1, m2, m3] (HLC stamped)  │──────────▶│  ├─ Check HLC drift <= max_drift_ms      │
│  ├─ Base Tables (last serverVersion)    │◀──────────│  ├─ Skip mutation_id <= watermark        │
│  └─ PresenceRoom (ephemeral TTL peers)  │  PullDelta│  └─ Atomic commit: rows + version + mark │
└─────────────────────────────────────────┘           └──────────────────────────────────────────┘
```

## 4. `LS` binary frame envelope (version 1)

Every frame begins with an 8-byte header:

- `0..2`: ASCII magic `"LS"` (`0x4C, 0x53`).
- `2`: `FRAME_VERSION` (`1`).
- `3`: `frame_tag` (`1 = Push`, `2 = PushAck`, `3 = PullRequest`, `4 = PullDelta`, `5 = Presence`, `6 = Ping`, `7 = Pong`).
- `4..8`: Big-endian `u32` payload byte length.
- `8..`: UTF-8 JSON payload with camelCase keys and a `kind` discriminator (`push`, `pushAck`, `pullRequest`, `pullDelta`, `presence`, `ping`, `pong`) that must agree with `frame_tag`.

`fixtures/wire/*.hex` holds byte-exact frames; `crates/lumen-sync-core/tests/wire_fixtures.rs` and `packages/core/test/wire.test.ts` both encode and decode them, so a wire change fails CI in whichever language did not follow. Regenerate them after an intentional change with `LUMEN_SYNC_BLESS=1 cargo test -p lumen-sync-core --test wire_fixtures`.

| Frame         | Payload fields                                                                                        |
| ------------- | ----------------------------------------------------------------------------------------------------- |
| `push`        | `clientId`, `mutations[]` of `{clientId, mutationId, table, rowId, hlc, patch}`                       |
| `pushAck`     | `receipt: {serverVersion, lastMutationId, appliedCount, deduplicatedCount}`                           |
| `pullRequest` | `sinceVersion`, `clientId`                                                                            |
| `pullDelta`   | `serverVersion`, `lastMutationId`, `records[]` of `{serverVersion, table, rowId, hlc, deleted, data}` |
| `presence`    | `state: {room, clientId, cursorX, cursorY, selectionId}`                                              |
| `ping`/`pong` | `sentAtMs`                                                                                            |

`hlc` is `{wallMs, logical, nodeId}`. `patch` is `null` (delete) or an object whose values are strings, numbers, booleans, or `null`. A `pullDelta` record carries the full visible row (`{}` when `deleted`) and the newest clock that changed it.

### HTTP binding

`lumen-sync-server` accepts one frame per `POST /v1/sync` and answers with one frame (`push` → `pushAck`, `pullRequest` → `pullDelta`, `ping` → `pong`). Rejections are JSON `{code, message}`:

| Status | `code`                                                                     |
| ------ | -------------------------------------------------------------------------- |
| 400    | `invalid_frame`, `invalid_json`, `unexpected_frame`, `bad_body`            |
| 422    | `invalid_push`, `mutation_gap`, `clock_drift_exceeded`, `logical_overflow` |
| 500    | `storage`, `corrupt_row`, `unsupported_schema`, `poisoned`                 |

A rejected push changes nothing: no rows, watermark, version, or authority clock.

## 5. Authority storage rules

`sync_rows` stores, per `(table_name, row_id)`, the visible fields (`data_json`), a `deleted` flag, and conflict clocks (`clocks_json`): the clock owning each field, the newest accepted upsert, and the newest accepted delete (tombstone). Clocks compare by the full `(wallMs, logical, nodeId)` order, so `nodeId` must be unique per replica.

1. An upsert at clock $h$ is ignored entirely when $h \le$ tombstone. Otherwise each patched field is written only if $h$ is newer than that field's clock, so concurrent edits to different fields both survive.
2. A delete at clock $d$ newer than the tombstone becomes the tombstone and drops every field whose clock is older than $d$. Fields written after $d$ survive and keep the row visible.
3. A row is deleted when it has a tombstone and no upsert newer than it.
4. Rule 1–3 depend only on the set of accepted operations, never on arrival order; `sync_meta.server_version` advances only when a row's stored state actually changes.
5. Push validation: every mutation's `clientId` equals the frame's, `mutationId` starts at 1, ids at or below the watermark are skipped as retries, and the next new id must be exactly `watermark + 1`.
6. `PRAGMA user_version` records the schema (`SCHEMA_VERSION = 1`). Databases with another version, or unversioned legacy tables, are refused at open rather than reinterpreted.

## 6. Rebase state machine

Given base state $B_v$ at `serverVersion` $v$ and pending local queue $P = [m_1, m_2, \dots, m_k]$:

1. Local UI queries read $\text{project}(B_v, P)$.
2. Upon receiving `PullDelta(v', w, records)` where $w$ is the server's `lastMutationId` for this `clientId`:
   - Ignore records with `serverVersion` $\le v$ (an out-of-order response never moves the base backwards) and apply the rest in ascending `serverVersion` order onto $B_v \to B_{v'}$.
   - Advance each record's clock into the replica HLC without the drift bound (the authority already enforced it), so later local writes order after state the replica has seen.
   - Retire confirmed prefix $P' = \{ m \in P \mid m.\text{mutationId} > \max(w, w_{prev}) \}$. Push acknowledgements never retire mutations; only a pull does, because only a pull carries the rows they produced.
   - Recompute $\text{project}(B_{v'}, P')$ in one synchronous pass before notifying `useSyncExternalStore` subscribers, preventing intermediate UI tearing. `queryTable` reuses the previous snapshot array and row objects whenever a table's visible content is unchanged, so unrelated writes and confirmations of already-projected values do not re-render.

Until replica state is persisted (ROADMAP milestone 3), mutation ids restart at 1 in every new `SyncEngine`, so each engine instance needs a `clientId` the authority has not seen.

## 7. Measurement gates

| Gate                                | Workload                                                 | Target                                                                             | Verified by                                                         |
| ----------------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Local optimistic write + projection | 1,000 rows in table, 20 unacknowledged pending mutations | Synchronous `mutate()` + projection <= 0.5 ms                                      | `packages/core/bench/projection.gate.ts` (`mise run bench`)         |
| SQLite WAL authority batch push     | 100 mutations in one transaction on Apple M-series       | Commit latency p95 <= 2.5 ms                                                       | `crates/lumen-sync-core/tests/authority_gate.rs` (`mise run bench`) |
| Reconnect convergence               | Two offline clients with 500 interleaved edits           | Identical converged table snapshot across all replicas after one push + pull round | `packages/core/e2e/convergence.e2e.ts` (`mise run check:e2e`, CI)   |

Timing gates depend on the machine, so they run on demand rather than in CI.
