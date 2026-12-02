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
        │ WebSocketSyncClient  ◀── GET /v1/ws (one multiplexed session) ──▶  session per replica:
        │ HttpSyncTransport    ◀── POST /v1/sync (one frame per request) ──▶  same frames, no streaming
```

The authority engine is synchronous; `lumen-sync-server` runs every engine call on Tokio's blocking pool and publishes each commit that raises `server_version` to all WebSocket sessions, whichever transport carried the push.

## 4. `LS` binary frame envelope (version 1)

Every frame begins with an 8-byte header:

- `0..2`: ASCII magic `"LS"` (`0x4C, 0x53`).
- `2`: `FRAME_VERSION` (`1`).
- `3`: `frame_tag` (`1 = Push`, `2 = PushAck`, `3 = PullRequest`, `4 = PullDelta`, `5 = Presence`, `6 = Ping`, `7 = Pong`, `8 = Error`).
- `4..8`: Big-endian `u32` payload byte length.
- `8..`: UTF-8 JSON payload with camelCase keys and a `kind` discriminator (`push`, `pushAck`, `pullRequest`, `pullDelta`, `presence`, `ping`, `pong`, `error`) that must agree with `frame_tag`.

`fixtures/wire/*.hex` holds byte-exact frames; `crates/lumen-sync-core/tests/wire_fixtures.rs` and `packages/core/test/wire.test.ts` both encode and decode them, so a wire change fails CI in whichever language did not follow. Regenerate them after an intentional change with `LUMEN_SYNC_BLESS=1 cargo test -p lumen-sync-core --test wire_fixtures`.

| Frame         | Payload fields                                                                                                   |
| ------------- | ---------------------------------------------------------------------------------------------------------------- |
| `push`        | `clientId`, `mutations[]` of `{clientId, mutationId, table, rowId, hlc, patch}`                                  |
| `pushAck`     | `receipt: {serverVersion, lastMutationId, appliedCount, deduplicatedCount}`                                      |
| `pullRequest` | `sinceVersion`, `clientId`                                                                                       |
| `pullDelta`   | `serverVersion`, `lastMutationId`, `records[]` of `{serverVersion, table, rowId, hlc, deleted, data}`, `hasMore` |
| `presence`    | `state: {room, clientId, cursorX, cursorY, selectionId}`                                                         |
| `ping`/`pong` | `sentAtMs`                                                                                                       |
| `error`       | `code`, `message` (streaming transports only; same codes as the HTTP binding)                                    |

`hlc` is `{wallMs, logical, nodeId}`. `patch` is `null` (delete) or an object whose values are strings, numbers, booleans, or `null`. A `pullDelta` record carries the full visible row (`{}` when `deleted`) and the newest clock that changed it.

**Pull pages.** A `pullDelta` holds at most `--max-pull-records` records (default 1,000) in ascending `serverVersion`. When `hasMore` is set, `serverVersion` is the last record's version and the replica pulls again from it; otherwise it is the authority's current version. Every stored row holds a distinct `serverVersion` (a changed row takes the next version and overwrites its old one), so a page boundary never splits a version. `lastMutationId` is only meaningful on the last page (see §6). A `pullRequest` whose `sinceVersion` is ahead of the authority is rejected with `version_ahead`: the replica belongs to a different or reset authority.

### HTTP binding

`lumen-sync-server` accepts one frame per `POST /v1/sync` (`Content-Type: application/octet-stream`) and answers with one frame (`push` → `pushAck`, `pullRequest` → `pullDelta`, `ping` → `pong`, `presence` → the same `presence`, also fanned out to WebSocket sessions in the room). Rejections are JSON `{code, message}`:

| Status | `code`                                                                                                          |
| ------ | --------------------------------------------------------------------------------------------------------------- |
| 400    | `invalid_frame`, `invalid_json`, `unexpected_frame`, `bad_body`, `not_websocket`, `unsupported_subprotocol`     |
| 401    | `unauthorized` (with `WWW-Authenticate: Bearer`)                                                                |
| 403    | `origin_not_allowed`                                                                                            |
| 404    | `not_found`                                                                                                     |
| 405    | `method_not_allowed`                                                                                            |
| 408    | `body_timeout`                                                                                                  |
| 409    | `version_ahead`                                                                                                 |
| 413    | `payload_too_large` (body), `limit_exceeded` (push or presence limits)                                          |
| 415    | `unsupported_media_type`                                                                                        |
| 422    | `invalid_push`, `mutation_gap`, `clock_drift_exceeded`, `logical_overflow`, `invalid_presence`, `session_bound` |
| 426    | `unsupported_websocket_version`                                                                                 |
| 500    | `storage`, `corrupt_row`, `unsupported_schema`, `poisoned`, `internal`                                          |

A rejected push changes nothing: no rows, watermark, version, or authority clock.

### WebSocket binding

`GET /v1/ws` upgrades to one multiplexed session per replica. Every message is one binary `LS` frame; the client offers the `lumen-sync.v1` subprotocol, which the server echoes.

1. The session speaks for one `clientId`, fixed by its first frame that names one; a frame for another client is answered with `error` `session_bound` and close code 1008.
2. `pullRequest` subscribes the session from `sinceVersion`: the server answers with every page up to its current version, then streams further pages whenever any commit (over either transport) raises `server_version`.
3. `push` is answered with `pushAck`, then with the pages it produced. A complete page also goes out when only the pusher's watermark moved (every write lost its LWW comparison), so its pending mutations still retire.
4. `presence` joins its `room` (up to 16 rooms per session) and is relayed to the other sessions in that room, never echoed. Joining is announcing: a session receives a room's presence only after sending its own. Slow sessions skip stale presence rather than buffer it.
5. `ping` is answered with `pong`, in order with everything else.
6. Client errors (4xx codes) arrive as `error` frames and leave the session open; malformed frames and text messages also close it (1002 / 1003), and authority failures close it with 1011. Sessions idle for `--ws-idle-timeout-ms` (default 60 s) close with 1001, as does every session on shutdown.

`WebSocketSyncClient` resubscribes from the engine's `serverVersion` and resends every pending mutation on each (re)connect, reconnecting with exponential backoff and equal jitter. It pings on a heartbeat and drops sockets that stay silent past the heartbeat timeout (half-open connections). After any `error` frame it drops the session, because pushes already in flight would only hit `mutation_gap`, and resends from its acknowledged watermark. `version_ahead` is fatal (`failed` state). Delivery is at-least-once with exactly-once effect.

### Access control and limits

| Concern        | Rule                                                                                                                                                                                                                                                                                                                                                                                                                 |
| -------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Authentication | `--auth-token` (or `LUMEN_SYNC_AUTH_TOKEN`) requires `Authorization: Bearer <token>` on `/v1/*`; WebSocket clients may send it as the `lumen-sync.bearer.<token>` subprotocol instead, because browsers cannot set headers on upgrades. The token is never echoed. `/healthz` stays open. The token authenticates callers, not `clientId`s: per-client identity and row-level authorization are ROADMAP milestone 6. |
| Origins        | Requests without `Origin` (non-browser clients) and same-origin requests (`Origin` authority equals `Host`) are allowed; other origins only when listed with `--cors-origin`, which also enables CORS preflight. This blocks cross-site WebSocket hijacking. Requiring `application/octet-stream` forces a preflight, so a cross-site `no-cors` POST cannot reach the authority either.                              |
| Request size   | Bodies and WebSocket messages above `--max-body-bytes` (default 4 MiB) are rejected before they are buffered.                                                                                                                                                                                                                                                                                                        |
| Push size      | Per push: at most `--max-push-mutations` mutations (default 1,000), 256 fields per patch, 256-byte identifiers (`clientId`, `table`, `rowId`, field names), and 64 KiB string values. Clients split long queues into pushes of `DEFAULT_PUSH_BATCH` (500).                                                                                                                                                           |
| Slow clients   | Headers must arrive within 10 s and bodies within `--body-timeout-ms` (default 30 s). A WebSocket write that cannot complete in 10 s ends the session.                                                                                                                                                                                                                                                               |
| Connections    | At most `--max-connections` (default 1,024) TCP connections, upgraded sessions included; further connections are closed on accept.                                                                                                                                                                                                                                                                                   |
| Shutdown       | SIGINT/SIGTERM stops accepting, finishes in-flight requests, closes sessions with 1001, waits up to `--shutdown-grace-ms` (default 10 s), and checkpoints the WAL (`PRAGMA wal_checkpoint(TRUNCATE)`) before exiting 0.                                                                                                                                                                                              |
| Logs           | Structured `tracing` logs on stderr, filtered by `RUST_LOG` (default `info`). Stdout carries only the `listening on` line that harnesses parse.                                                                                                                                                                                                                                                                      |

## 5. Authority storage rules

`sync_rows` stores, per `(table_name, row_id)`, the visible fields (`data_json`), a `deleted` flag, and conflict clocks (`clocks_json`): the clock owning each field, the newest accepted upsert, and the newest accepted delete (tombstone). Clocks compare by the full `(wallMs, logical, nodeId)` order, so `nodeId` must be unique per replica.

1. An upsert at clock $h$ is ignored entirely when $h \le$ tombstone. Otherwise each patched field is written only if $h$ is newer than that field's clock, so concurrent edits to different fields both survive.
2. A delete at clock $d$ newer than the tombstone becomes the tombstone and drops every field whose clock is older than $d$. Fields written after $d$ survive and keep the row visible.
3. A row is deleted when it has a tombstone and no upsert newer than it.
4. Rule 1–3 depend only on the set of accepted operations, never on arrival order; `sync_meta.server_version` advances only when a row's stored state actually changes.
5. Push validation: every mutation's `clientId` equals the frame's, `mutationId` starts at 1, ids at or below the watermark are skipped as retries, and the next new id must be exactly `watermark + 1`.
6. `PRAGMA user_version` records the schema (`SCHEMA_VERSION = 1`). Databases with another version, or unversioned legacy tables, are refused at open rather than reinterpreted.
7. Tombstones are kept for the life of the database. A deleted row costs one small `sync_rows` entry (`data_json` is `{}` and only its clocks remain), and both of its jobs need it indefinitely: it rejects older upserts from replicas that were offline for any length of time, and it tells every replica that pulls from a version older than the delete that the row is gone. Compacting tombstones safely would need a retention horizon, a full-resync reply for replicas behind it, and a rule for writes older than it. That design belongs with durable replica state (ROADMAP milestone 3).

## 6. Rebase state machine

Given base state $B_v$ at `serverVersion` $v$ and pending local queue $P = [m_1, m_2, \dots, m_k]$:

1. Local UI queries read $\text{project}(B_v, P)$.
2. Upon receiving `PullDelta(v', w, records)` where $w$ is the server's `lastMutationId` for this `clientId`:
   - Ignore records with `serverVersion` $\le v$ (an out-of-order response never moves the base backwards) and apply the rest in ascending `serverVersion` order onto $B_v \to B_{v'}$.
   - Advance each record's clock into the replica HLC without the drift bound (the authority already enforced it), so later local writes order after state the replica has seen.
   - Retire confirmed prefix $P' = \{ m \in P \mid m.\text{mutationId} > \max(w, w_{prev}) \}$. Push acknowledgements never retire mutations; only a pull does, because only a pull carries the rows they produced. For the same reason only the last page of a pull (`hasMore` false) retires anything: the rows an acknowledged mutation produced may sit on a later page.
   - Recompute $\text{project}(B_{v'}, P')$ in one synchronous pass before notifying `useSyncExternalStore` subscribers, preventing intermediate UI tearing. `queryTable` reuses the previous snapshot array and row objects whenever a table's visible content is unchanged, so unrelated writes and confirmations of already-projected values do not re-render.

Until replica state is persisted (ROADMAP milestone 3), mutation ids restart at 1 in every new `SyncEngine`, so each engine instance needs a `clientId` the authority has not seen.

## 7. Measurement gates

| Gate                                | Workload                                                                                       | Target                                                                             | Verified by                                                         |
| ----------------------------------- | ---------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Local optimistic write + projection | 1,000 rows in table, 20 unacknowledged pending mutations                                       | Synchronous `mutate()` + projection <= 0.5 ms                                      | `packages/core/bench/projection.gate.ts` (`mise run bench`)         |
| SQLite WAL authority batch push     | 100 mutations in one transaction on Apple M-series                                             | Commit latency p95 <= 2.5 ms                                                       | `crates/lumen-sync-core/tests/authority_gate.rs` (`mise run bench`) |
| Reconnect convergence               | Two offline clients with 500 interleaved edits                                                 | Identical converged table snapshot across all replicas after one push + pull round | `packages/core/e2e/convergence.e2e.ts` (`mise run check:e2e`, CI)   |
| Push-to-peer delta broadcast        | 50 sequential writes after 10 warm-up writes, one WebSocket writer and one reader on localhost | Peer sees the write in p95 < 20 ms                                                 | `packages/core/e2e/websocket.e2e.ts` (`mise run check:e2e`, CI)     |
| Socket-drop durability              | 500 writes across 50 TCP resets of a live session                                              | Authority holds all 500 rows, watermark 500, replica pending queue empty           | `packages/core/e2e/websocket.e2e.ts` (`mise run check:e2e`, CI)     |

The first two timing gates depend on the machine, so they run on demand rather than in CI. The push-to-peer bound is loose enough for CI (measured p95 0.4–1.8 ms on Apple M-series against a debug build).
