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

The authority engine is synchronous; `lumen-sync-server` runs every engine call on Tokio's blocking pool, where one connection writes and up to eight read-only ones serve pulls, so a pull never waits for a commit (in-memory databases have a single connection). The server publishes each commit that raises `server_version` to all WebSocket sessions, whichever transport carried the push.

## 4. `LS` binary frame envelope (version 1)

Every frame begins with an 8-byte header:

- `0..2`: ASCII magic `"LS"` (`0x4C, 0x53`).
- `2`: `FRAME_VERSION` (`1`).
- `3`: `frame_tag` (`1 = Push`, `2 = PushAck`, `3 = PullRequest`, `4 = PullDelta`, `5 = Presence`, `6 = Ping`, `7 = Pong`, `8 = Error`).
- `4..8`: Big-endian `u32` payload byte length.
- `8..`: UTF-8 JSON payload with camelCase keys and a `kind` discriminator (`push`, `pushAck`, `pullRequest`, `pullDelta`, `presence`, `ping`, `pong`, `error`) that must agree with `frame_tag`.

`fixtures/wire/*.hex` holds byte-exact frames; `crates/lumen-sync-core/tests/wire_fixtures.rs` and `packages/core/test/wire.test.ts` both encode and decode them, so a wire change fails CI in whichever language did not follow. Regenerate them after an intentional change with `LUMEN_SYNC_BLESS=1 cargo test -p lumen-sync-core --test wire_fixtures`.

| Frame         | Payload fields                                                                                                                                                                                        |
| ------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `push`        | `clientId`, `mutations[]` of `{clientId, mutationId, table, rowId, hlc, patch}`, `authorityId` (string or `null`)                                                                                     |
| `pushAck`     | `receipt: {serverVersion, lastMutationId, appliedCount, deduplicatedCount, rejections[]}`, each rejection `{mutationId, table, rowId, reason}` (§8)                                                   |
| `pullRequest` | `sinceVersion`, `clientId`, `shape` (`null` or `{tables[]}` of `{table, where[]}` of `{field, op, value}`; §8)                                                                                        |
| `pullDelta`   | `serverVersion`, `lastMutationId`, `records[]` of `{serverVersion, table, rowId, hlc, deleted, data}`, `hasMore`, `authorityId`, `compactedThrough`, `viewId` (§8), `clock: {nowMs, maxDriftMs}` (§6) |
| `presence`    | `state: {room, clientId, cursorX, cursorY, selectionId, left}`                                                                                                                                        |
| `ping`/`pong` | `sentAtMs`                                                                                                                                                                                            |
| `error`       | `code`, `message` (streaming transports only; same codes as the HTTP binding)                                                                                                                         |

`hlc` is `{wallMs, logical, nodeId}`. `patch` is `null` (delete) or an object whose values are strings, numbers, booleans, or `null`. A `pullDelta` record carries the full visible row (`{}` when `deleted`) and the newest clock that changed it.

**Pull pages.** A `pullDelta` holds at most `--max-pull-records` records (default 1,000) and about `--max-pull-bytes` of row data (default 1 MiB; one row always fits) in ascending `serverVersion`. When `hasMore` is set, `serverVersion` is the last record's version and the replica pulls again from it; otherwise it is the authority's current version. Every stored row holds a distinct `serverVersion` (a changed row takes the next version and overwrites its old one), so a page boundary never splits a version. `lastMutationId` is only meaningful on the last page (see §6). A `pullRequest` whose `sinceVersion` is ahead of the authority is rejected with `version_ahead`: the replica's cursor belongs to a different or restored authority (§6).

**Authority identity and compaction horizon.** Every `pullDelta` carries the authority's `authorityId`, 32 random hex characters generated with the database. The id survives restarts and migrations and is also reported by `/healthz`. A new database gets a new id, even at the same path, and `--rotate-authority-id` assigns one after a backup restore. Pages also carry `compactedThrough`: the highest `serverVersion` whose tombstone was purged (0 if none; §5). A `push` names the authority its mutation ids were numbered against (`null` for a replica that has never pulled). The authority rejects a mismatch with `authority_mismatch` before touching storage.

### HTTP binding

`lumen-sync-server` accepts one frame per `POST /v1/sync` (`Content-Type: application/octet-stream`) and answers with one frame, gzipped when the caller accepts that and the frame is at least 1 KiB (`push` → `pushAck`, `pullRequest` → `pullDelta`, `ping` → `pong`, `presence` → the same `presence`, also fanned out to WebSocket sessions in the room). Rejections are JSON `{code, message}`:

| Status | `code`                                                                                                       |
| ------ | ------------------------------------------------------------------------------------------------------------ |
| 400    | `invalid_frame`, `invalid_json`, `unexpected_frame`, `bad_body`, `not_websocket`, `unsupported_subprotocol`  |
| 401    | `unauthorized` (with `WWW-Authenticate: Bearer`)                                                             |
| 403    | `origin_not_allowed`, `client_forbidden`                                                                     |
| 404    | `not_found`                                                                                                  |
| 405    | `method_not_allowed`                                                                                         |
| 408    | `body_timeout`                                                                                               |
| 409    | `version_ahead`, `authority_mismatch`                                                                        |
| 413    | `payload_too_large` (body), `limit_exceeded` (push or presence limits)                                       |
| 415    | `unsupported_media_type`                                                                                     |
| 422    | `invalid_push`, `mutation_gap`, `clock_drift_exceeded`, `invalid_presence`, `invalid_shape`, `session_bound` |
| 426    | `unsupported_websocket_version`                                                                              |
| 500    | `storage`, `corrupt_row`, `unsupported_schema`, `policy_failed`, `poisoned`, `internal`                      |
| 503    | `contention` (D1), `limit_exceeded` (connections)                                                            |

A rejected push changes nothing: no rows, watermark, version, or authority clock.

### WebSocket binding

`GET /v1/ws` upgrades to one multiplexed session per replica. Every message is one binary `LS` frame; the client offers the `lumen-sync.v1` subprotocol, which the server echoes.

1. The session speaks for one `clientId`, fixed by its first frame that names one; a frame for another client is answered with `error` `session_bound` and close code 1008.
2. `pullRequest` subscribes the session from `sinceVersion`, and the server answers with one page. After a partial page the session is paused: the replica sends another `pullRequest` from that page's `serverVersion`. After a complete page the server streams further pages whenever any commit (over either transport) raises `server_version`. A long catch-up therefore moves at the replica's pace, never piles up in the server's memory, and leaves room for other frames.
3. `push` is answered with `pushAck`, then with the pages it produced. A complete page also goes out when only the pusher's watermark moved (every write lost its LWW comparison), so its pending mutations still retire.
4. `presence` joins its `room` (up to 16 rooms per session) and is relayed to the other sessions in that room, never echoed. Joining is announcing: a session receives a room's presence only after sending its own. Slow sessions skip stale presence rather than buffer it. A frame with `left` set leaves the room. The others get one too when the client's last session in the room ends, so its cursor disappears at once instead of expiring.
5. `ping` is answered with `pong`, in order with everything else.
6. Client errors (4xx codes) arrive as `error` frames and leave the session open; malformed frames and text messages also close it (1002 / 1003), and authority failures close it with 1011. Sessions idle for `--ws-idle-timeout-ms` (default 60 s) close with 1001, as does every session on shutdown.

`WebSocketSyncClient` pushes at the end of the turn that wrote, so writes made together share one frame, one transaction, and one page to every peer. It resubscribes from the engine's pull cursor on each (re)connect and resends every durable pending mutation (§6), reconnecting with exponential backoff and equal jitter. It pings on a heartbeat and drops sockets that stay silent past the heartbeat timeout (half-open connections). After an `error` frame it drops the session, because pushes already in flight would only hit `mutation_gap`, and resends from its acknowledged watermark. Backoff normally resets with the first complete page. After a refusal (an `error` frame, or close code 1002, 1003, 1008, or 1009) it resets only with the first `pong`, since pages arrive before the authority has judged what was sent. `authority_mismatch` and `version_ahead` are different: they start an authority resync (§6) on a fresh session. The client enters `failed` only when resyncs keep restarting: more than `maxResyncs` (default 3) in a row without a complete page (`resync_loop`). Delivery is at-least-once with exactly-once effect.

### Access control and limits

| Concern        | Rule                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| -------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Authentication | `--auth-token` (or `LUMEN_SYNC_AUTH_TOKEN`) requires `Authorization: Bearer <token>` on `/v1/*`; WebSocket clients may send it as the `lumen-sync.bearer.<token>` subprotocol instead, because browsers cannot set headers on upgrades. The token is never echoed. `/healthz` stays open. On an edge coordinator that has no authority yet it reports `authorityId: null` and creates nothing, since the coordinator's name may come from the URL. This shared token gives callers no identity; an authenticator does (§8). |
| Origins        | Requests without `Origin` (non-browser clients) and same-origin requests (`Origin` authority equals `Host`) are allowed; other origins only when listed with `--cors-origin`, which also enables CORS preflight. This blocks cross-site WebSocket hijacking. Requiring `application/octet-stream` forces a preflight, so a cross-site `no-cors` POST cannot reach the authority either.                                                                                                                                     |
| Page size      | See §4: `--max-pull-records` and `--max-pull-bytes`, or `LUMEN_SYNC_MAX_PULL_RECORDS` and `LUMEN_SYNC_MAX_PULL_BYTES` on the edge.                                                                                                                                                                                                                                                                                                                                                                                          |
| Request size   | Bodies and WebSocket messages above `--max-body-bytes` (default 4 MiB) are rejected before they are buffered.                                                                                                                                                                                                                                                                                                                                                                                                               |
| Push size      | At most `--max-push-mutations` mutations per push (default 1,000). Per mutation: 256 fields, 256-byte identifiers (`clientId`, `table`, `rowId`, field names), and 64 KiB string values (§5). Clients split long queues into pushes of at most 500 mutations and 1 MiB (`DEFAULT_PUSH_BATCH`, `DEFAULT_PUSH_BYTES`), and refuse a single mutation above 1 MiB.                                                                                                                                                              |
| Slow clients   | Headers must arrive within 10 s and bodies within `--body-timeout-ms` (default 30 s). A WebSocket write that cannot complete in 10 s ends the session.                                                                                                                                                                                                                                                                                                                                                                      |
| Connections    | At most `--max-connections` (default 1,024) TCP connections, upgraded sessions included; further connections are closed on accept.                                                                                                                                                                                                                                                                                                                                                                                          |
| Shutdown       | SIGINT/SIGTERM stops accepting, finishes in-flight requests, closes sessions with 1001, waits up to `--shutdown-grace-ms` (default 10 s), and checkpoints the WAL (`PRAGMA wal_checkpoint(TRUNCATE)`) before exiting 0.                                                                                                                                                                                                                                                                                                     |
| Logs           | Structured `tracing` logs on stderr, filtered by `RUST_LOG` (default `info`). Stdout carries only the `listening on` line that harnesses parse.                                                                                                                                                                                                                                                                                                                                                                             |

## 5. Authority storage rules

`sync_rows` stores, per `(table_name, row_id)`, the visible fields (`data_json`), a `deleted` flag, and conflict clocks (`clocks_json`): the clock owning each field, the newest accepted upsert, and the newest accepted delete (tombstone). Clocks compare by the full `(wallMs, logical, nodeId)` order, so `nodeId` must be unique per replica. The logical counter is 16 bits; a full one carries into the next millisecond, so a clock with a full counter never stops the nodes that observe it.

1. An upsert at clock $h$ is ignored entirely when $h \le$ tombstone. Otherwise each patched field is written only if $h$ is newer than that field's clock, so concurrent edits to different fields both survive.
2. A delete at clock $d$ newer than the tombstone becomes the tombstone and drops every field whose clock is older than $d$. Fields written after $d$ survive and keep the row visible.
3. A row is deleted when it has a tombstone and no upsert newer than it.
4. Rule 1–3 depend only on the set of accepted operations, never on arrival order; `sync_meta.server_version` advances only when a row's stored state actually changes.
5. Push validation: every mutation's `clientId` equals the frame's, `mutationId` starts at 1, ids at or below the watermark are skipped as retries, and the next new id must be exactly `watermark + 1`. A push that breaks one of these rules is refused whole. A mutation that is itself invalid (empty or oversized names, too many fields, a value that is oversized or no JSON scalar) is consumed instead, like one a policy rejects (§8): it changes no row, the watermark passes it, and the receipt reports it as `invalid mutation: …`. Refusing its push would leave it at the head of the client's queue for good.
6. `PRAGMA user_version` records the schema (`SCHEMA_VERSION = 4`). Schema 1 to 3 databases are migrated in place at open. The migration from 1 generates an authority id and stamps every existing row with the migration time as its commit time, so existing tombstones get a full retention period. Databases with any other version, or unversioned legacy tables, are refused at open rather than reinterpreted.
7. A tombstone has two jobs. It rejects older upserts (rule 1), and it tells replicas that pull from before the delete that the row is gone. By default tombstones are kept for the life of the database. A deleted row costs one small `sync_rows` entry: `data_json` is `{}` and only its clocks remain.

### Durability

A push is acknowledged only once it is on disk (`PRAGMA synchronous = FULL`). A replica retires its copy of a mutation when the authority confirms it, so nobody could send a lost one again. Worse, replicas that saw lost commits keep them: the database reuses their versions for other commits, and the difference is never noticed. `--durability normal` skips the sync on each commit. A crash of the process still loses nothing, but a power failure can. On macOS, `fsync` does not flush the drive's own cache, so use Linux where this matters.

Durable Objects and D1 confirm a write only after it is stored durably.

### Tombstone compaction

`--tombstone-retention-ms` turns on compaction. It is off by default. A pass runs at startup and then every `--compaction-interval-ms` (default 1 h). Each pass purges, in one transaction, every deleted row whose last commit (`committed_ms`, the authority's wall clock) is older than the retention period. Each pass also raises two values in `sync_meta`:

- `compacted_through`: the highest `serverVersion` purged. It is sent as `compactedThrough` on every page.
- The purge floor: the newest HLC among the purged tombstones.

Both jobs of a purged tombstone are replaced:

1. **Writes older than the purge.** The authority treats a row it holds no record of as deleted at the purge floor. An upsert at or below the floor to such a row is ignored, with no version bump. This is the same rule as rule 1, applied to a tombstone that is no longer stored. Its effect matches the `gc_grace` rule of Cassandra-style stores: a replica offline longer than the retention period has any older write to a row the authority no longer holds discarded, including a new row whose HLC is older than the floor. The write's mutation id is still accepted, and the replica converges on the authority's state.
2. **Replicas behind the horizon.** A replica whose pull cursor is below `compactedThrough` may have missed deletes that no longer exist as records. When a page shows a horizon that has passed the replica's cursor and that the replica has not seen yet, the replica restarts its pull from version 0 and rebuilds its base (a `compacted` resync, §6). Pages from version 0 never need tombstones, because a fresh base holds only visible rows, and the authority leaves them out.

Pick a retention period longer than the longest offline period whose writes must survive.

### Cloudflare Edge host (`@lumen-sync/edge`)

`@lumen-sync/edge` runs the same authority contract and `LS` binary wire protocol on Cloudflare Workers with two storage hosts:

- **Durable Object SQLite (`EdgeSyncCoordinator`).** The primary edge host. Each coordinator instance owns a single-writer SQLite database (`ctx.storage.sql` + `ctx.storage.transactionSync`) enforcing the exact §5 rules (field-level LWW, bounded HLC drift, contiguous watermarks, authority identity, and tombstone compaction). Because Cloudflare Durable Object SQLite forbids `PRAGMA user_version`, schema versioning lives in `sync_meta.schema_version` (`SCHEMA_VERSION = 4`; version 2 and 3 databases, on D1 too, are migrated in place).
- **Hibernation-safe WebSockets.** `EdgeSyncCoordinator` accepts sockets via `ctx.acceptWebSocket(server)` and stores every session's `{ sessionId, clientId, cursor, deliveredMark, rooms, principal, shape }` inside `ws.serializeAttachment()`. No session state lives solely in JS heap maps, so a coordinator can hibernate between frames and resume delta streaming, presence room fan-out, and `session_bound` enforcement on wake. Commits arriving over HTTP (`POST /v1/sync`), WebSocket (`GET /v1/ws`), or Durable Object RPC (`push`) all fan out deltas to subscribed WebSockets. Peers with the same cursor, shape, and principal share one read of the page.
- **Alarm-driven compaction.** When `LUMEN_SYNC_TOMBSTONE_RETENTION_MS` is configured, deleting a row schedules a Durable Object alarm (`ctx.storage.setAlarm`) for when the oldest tombstone expires, but at least `LUMEN_SYNC_COMPACTION_INTERVAL_MS` ahead. `alarm()` purges expired tombstones and reschedules only while tombstones remain, so idle coordinators keep hibernating without periodic wakes.
- **Cloudflare D1 (`D1Authority` / `createD1Handler`).** A stateless HTTP-only host (`GET /healthz`, `POST /v1/sync`) backed by Cloudflare D1 (`env.DB`). Because D1 does not support interactive transactions across JS awaits, `D1Authority` reads `sync_meta`, `client_watermarks`, and touched rows in one `db.batch()` snapshot, computes LWW merges in memory, and commits in one atomic `db.batch()` guarded by a `NOT NULL` compare-and-swap on `sync_meta.commit_seq` (`CASE WHEN commit_seq = ? THEN ? ELSE NULL END`). Any concurrent Worker isolate commit triggers a full batch rollback and a retry after a short random wait. After 16 losses in a row the push answers 503 `contention`. Requests assume the current schema, so a pull is one round trip and an uncontended push two; the schema is created or migrated only when a query shows that it has to be.

## 6. Rebase state machine

Given base state $B_v$ at `serverVersion` $v$ and pending local queue $P = [m_1, m_2, \dots, m_k]$:

1. Local UI queries read $\text{project}(B_v, P)$.
2. Upon receiving `PullDelta(v', w, records)` where $w$ is the server's `lastMutationId` for this `clientId`:
   - Ignore records with `serverVersion` $\le v$ (an out-of-order response never moves the base backwards) and apply the rest in ascending `serverVersion` order onto $B_v \to B_{v'}$.
   - Advance each record's clock into the replica HLC without the drift bound (the authority already enforced it), so later local writes order after state the replica has seen. This happens before the base changes, and a page is applied whole or not at all: the next page would skip rows a half-applied one lost.
   - Retire confirmed prefix $P' = \{ m \in P \mid m.\text{mutationId} > \max(w, w_{prev}) \}$. Push acknowledgements never retire mutations; only a pull does, because only a pull carries the rows they produced. For the same reason only the last page of a pull (`hasMore` false) retires anything: the rows an acknowledged mutation produced may sit on a later page.
   - Recompute $\text{project}(B_{v'}, P')$ in one synchronous pass (only the rows the page or a retired mutation touched, since no other row can change) before notifying `useSyncExternalStore` subscribers, preventing intermediate UI tearing. `queryTable` reuses the previous snapshot array and row objects whenever a table's visible content is unchanged, so unrelated writes and confirmations of already-projected values do not re-render.

`mutate` refuses a write that the authority could not store or even read, before it is queued: mutations are sent in order, so one that cannot be delivered would hold up every later one. In TypeScript a lone surrogate (an emoji cut by `slice`) becomes U+FFFD, and `undefined` fields are dropped. An authority given other limits needs clients with the same ones (`MutationLimits`, `SyncEngine::with_limits`).

An in-memory `SyncEngine` restarts its mutation ids at 1, so each instance needs a `clientId` the authority has not seen. A persisted replica keeps its `clientId`, ids, and clock across restarts.

### Pages out of order

A page is only applied when it continues from the replica's cursor. HTTP rounds may overlap, and a round may restart the pull from version 0 while another one's request is in flight. The late answer starts after the new cursor, so taking it would complete the rebuild without the rows before it. `rebase` returns `stale` for such a page, and the transport pulls again. Transports know which cursor they asked from, so the wire does not repeat it.

### Clocks that run ahead

The authority refuses mutations stamped more than `maxDriftMs` ahead of its own time, so a device whose clock is wrong could never push. Every page carries the authority's `clock`. When the device runs ahead by more than half of `maxDriftMs`, the replica subtracts the difference from then on (`clockSkewMs`). Smaller differences include network delay, and the authority accepts them anyway.

Mutations already queued with a refused clock are restamped to the newest time the authority accepts (`nowMs + maxDriftMs`), in order. Everything the authority ever accepted from this replica is older than that, so its own writes keep their order. A persisted replica saves the new clocks before it pushes. Over HTTP, `syncOnce` answers `clock_drift_exceeded` with a pull and one more push.

### UI bindings

Every binding rests on one guarantee: a query returns the same snapshot reference until the table's visible content changes. `subscribe` itself fires on every engine change, so each binding compares references before it notifies its framework:

| Binding              | Mechanism                                                                                                    |
| -------------------- | ------------------------------------------------------------------------------------------------------------ |
| `@lumen-sync/react`  | `useSyncExternalStore`                                                                                       |
| `@lumen-sync/solid`  | A signal with the default `===` check, written from an effect's subscription                                 |
| `@lumen-sync/vue`    | A `shallowRef`, written from a sync watcher (the one kind Vue also stops after a server render)              |
| `@lumen-sync/svelte` | `createSubscriber`, whose `update` re-runs readers unconditionally, so the binding drops unchanged snapshots |
| `lumen-sync-gpui`    | One `Entity<Query>` per table, notified when `Arc::ptr_eq` fails                                             |

`packages/core/test/bindings.suite.ts` runs the same checks on compiled components in the four web frameworks: 1,000 writes to another table, flushed one by one, render an unchanged query zero more times.

`lumen-sync-client` implements this section in Rust for native apps. Its `Session` holds the WebSocket client's rules (§4) without sockets or timers: it takes events and returns actions, and a background thread carries them out. It has no `ReplicaStore`, so its replicas live in memory.

### Replica persistence

`SyncEngine.persistTo(sink)` reports every state change as a `ReplicaChange`, with a sequence number:

- `mutate`: a new pending mutation.
- `rebase`: upserted and deleted base rows, plus the retired id prefix.
- `replace`: the whole state, after a resync.

Each change carries the replica's metadata: `clientId`, `authorityId`, `serverVersion`, `compactedThrough`, the acknowledged and next mutation ids, the HLC, the shape, and the view id. `exportState()` and `SyncEngine.restore(state)` round-trip a replica.

`PersistedReplica` connects an engine to a `ReplicaStore` (`load`, `write`, `close`). Changes are batched, one `write` per microtask turn, so a burst of 5,000 mutations is a single transaction. A store must apply a batch atomically. `applyReplicaChanges` is the reference semantics. `@lumen-sync/opfs` implements a store on SQLite (`@sqlite.org/sqlite-wasm`) in a dedicated worker:

- It uses the `opfs-sahpool` VFS on the Origin Private File System, which needs no cross-origin isolation.
- It keeps one pool directory per replica name.
- A Web Lock of the same name admits one tab at a time. Another tab gets `replica_locked` after `lockTimeoutMs`.

**Durable before pushed.** A mutation is pushed only after the store confirms it (`markDurable`). Suppose the authority accepted a mutation and the replica then lost it in a crash. The replica would reassign that id to its next write, and the authority would discard that write as a retry. Await `PersistedReplica.flush()` to make the latest writes durable. A failed write is retried as one full rewrite of the state, after a delay that doubles from 1 s to 1 min. Until a write succeeds, `SyncStatus.storageError` says why: new writes are then neither saved nor pushed, so an application should show it.

### Resync

A replica rebuilds its base from version 0 in three cases. In each, pages go into a staging base and replace the visible base only on the complete page, so queries keep showing the old state until then. `SyncStatus.resyncing` names the reason.

| Reason      | Trigger                                                                                                                                                                                         | Pending queue                                                                                                                                                                                                                                                               |
| ----------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `compacted` | A page with `compactedThrough` above the replica's cursor (when the cursor is not 0) and above the horizon it already knew                                                                      | Unchanged; pushes continue                                                                                                                                                                                                                                                  |
| `authority` | A page with another `authorityId`; `authority_mismatch` or `version_ahead`; or `mutation_gap` when the follow-up pull reports `version_ahead` (a backup restore behind the replica's watermark) | Pushes stop. On the complete page, pending mutations are renumbered from the new authority's watermark + 1 and re-sent. Each keeps its HLC, so a mutation the new authority already holds is a last-writer-wins no-op. Rows acknowledged only by the old authority are gone |
| `view`      | `setShape`, or a page with another `viewId`: the replica's shape or read permissions changed (§8)                                                                                               | Unchanged; pushes continue                                                                                                                                                                                                                                                  |

A page from another authority during a `compacted` or `view` rebuild turns it into an `authority` resync, because the queue then needs new ids.

A restored backup keeps its authority id. If the restored database grows back past a replica's cursor before that replica reconnects, the replica cannot detect the restore. Start the server once with `--rotate-authority-id` after restoring.

## 7. Measurement gates

| Gate                                | Workload                                                                                        | Target                                                                                              | Verified by                                                                                        |
| ----------------------------------- | ----------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------- |
| Local optimistic write + projection | 1,000 rows in table, 20 unacknowledged pending mutations                                        | Synchronous `mutate()` + projection <= 0.5 ms                                                       | `packages/core/bench/projection.gate.ts` (`mise run bench`)                                        |
| SQLite WAL authority batch push     | 100 mutations in one transaction on Apple M-series                                              | Commit latency p95 <= 2.5 ms                                                                        | `crates/lumen-sync-core/tests/authority_gate.rs` (`mise run bench`)                                |
| Reconnect convergence               | Two offline clients with 500 interleaved edits                                                  | Identical converged table snapshot across all replicas after one push + pull round                  | `packages/core/e2e/convergence.e2e.ts`, `packages/edge/e2e/edge.e2e.ts` (`mise run check:e2e`, CI) |
| Push-to-peer delta broadcast        | 50 sequential writes after 10 warm-up writes, one WebSocket writer and one reader on localhost  | Peer sees the write in p95 < 20 ms                                                                  | `packages/core/e2e/websocket.e2e.ts`, `packages/edge/e2e/edge.e2e.ts` (`mise run check:e2e`, CI)   |
| Socket-drop durability              | 500 writes across 50 TCP resets of a live session                                               | Authority holds all 500 rows, watermark 500, replica pending queue empty                            | `packages/core/e2e/websocket.e2e.ts`, `packages/edge/e2e/edge.e2e.ts` (`mise run check:e2e`, CI)   |
| OPFS offline hydration              | 5,000 mutations offline in headless Chromium, tab closed without closing the replica, reopened  | Rows and pending queue hydrated offline in < 1.5 s; reconnect pushes each once and drains the queue | `packages/opfs/e2e/persistence.e2e.ts` (`mise run check:e2e`, CI)                                  |
| Resync                              | Replica offline across tombstone compaction; replica whose authority is replaced behind one URL | Rebuilt base equals a fresh replica's view; offline writes survive and are re-sent                  | `packages/core/e2e/resync.e2e.ts`, `packages/edge/e2e/edge.e2e.ts` (`mise run check:e2e`, CI)      |
| Unauthorized writes                 | Refused, allowed, and dependent writes queued offline together, on every host                   | Refused ones roll back on the next rebase; every other one applies; the queue drains                | `packages/core/e2e/policy.e2e.ts`, `packages/edge/e2e/edge.e2e.ts` (`mise run check:e2e`, CI)      |

The first two timing gates depend on the machine, so they run on demand rather than in CI. The push-to-peer bound is loose enough for CI (measured p95 0.4–1.8 ms on Apple M-series against a debug build). OPFS hydration must finish within 1.5 s on CI runners. On Apple M-series it takes 90–130 ms, including starting the worker and loading SQLite. The 5,000 offline writes take about 5 ms, and the flush to OPFS about 60 ms.

## 8. Shapes and authorization

A replica receives the rows its shape selects among those its identity may read. Both filters run on the authority, on every page.

### Shapes

A shape lists tables, each with conditions a row must all meet. Listing a table twice combines alternatives, an empty `where` takes the whole table, and a `null` shape takes everything.

- `eq` and `ne` never convert types. `1` and `1.0` are the same number.
- `lt`, `lte`, `gt`, and `gte` order numbers with numbers and strings with strings (by UTF-16 code unit, as JavaScript does). Any other pair does not match.
- `in` takes a list of values.
- The field `id` is the row id. A field the row lacks counts as `null`.

`fixtures/shapes.json` holds cases that the Rust and TypeScript evaluators both run. A shape is at most 8 KiB as JSON.

### Identities

The host decides who a request speaks for, never the frame. `lumen-sync-server` as a library takes an `Authenticator` (`App::with_authenticator`), `EdgeSyncCoordinator` an `authenticate` override, and `createD1Handler` an `authenticate` option. Each turns the bearer token into a `Principal`: a subject and claims. The `lumen-sync-server` binary has only its shared token, so its callers are anonymous.

- **Client ids are owned.** Mutation ids are a client's private sequence, so whoever could push for another's `clientId` could make the authority discard its next writes as retries. The first identified principal to push for a `clientId` owns it, and anyone else gets `client_forbidden` for pushes and pulls. Client ids from before identities were turned on are claimed by their next push.
- **A session keeps its identity.** It is established at the WebSocket upgrade. Revoking a token or changing a membership takes effect when the replica next connects.

### Policies

A `Policy` (Rust) or `SyncPolicy` (TypeScript) has these hooks. They run synchronously inside the push transaction or the pull, and depend only on their arguments. A hook that panics or throws fails that request with `policy_failed`.

| Hook                             | Decides                                                                                                                               |
| -------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------- |
| `authorize(principal, write)`    | Accept a mutation, rewrite its patch, or reject it with a reason. `write.current` is the row as earlier mutations of the push left it |
| `audience(table, rowId, fields)` | Which scopes may read a row, or everyone (the default)                                                                                |
| `scopes(principal)`              | The scopes a principal holds. Defaults to its subject                                                                                 |
| `revision`                       | A name for this version of `audience` and `scopes`                                                                                    |

**A rejected mutation is consumed.** It changes no row, but the watermark advances past it like past any other. The next complete page therefore retires it, and the replica's projection falls back to the authority's row. Mutations queued behind it apply normally. A mutation that is itself invalid is consumed the same way; a push that breaks the batch rules rolls back whole (§5). The receipt names each rejected mutation with its reason, and `SyncEngine.onRejected` reports it to the application. The authority remembers the last 256 rejections per client, so a retry whose first answer was lost repeats them.

A rewritten mutation keeps its clock. The stored result still depends only on the set of accepted mutations (rule 4 of §5), but a policy that reads `current` can accept a different set when pushes arrive in another order.

### Rows that leave a view

An incremental page must also tell a replica to drop rows that no longer match. Such a row is sent as `deleted`, with its id and without data.

- **Shape.** Sent for every changed row of a subscribed table that does not match, unless the row was created after the replica's cursor (`sync_rows.first_version`): the replica cannot hold that one.
- **Permissions.** The id of a row someone was never allowed to see must not reach them. Each write that shrinks a row's audience, deletes included, records the scopes that lost it and the version (`sync_rows.left_json`). A page includes the removal only for a principal holding one of those scopes, and only if that happened after its cursor.

A page reads only the tables of the shape, each through its own index, and skips tombstones of rows created after the replica's cursor (`sync_rows.first_version`), which the replica cannot hold. Databases migrated from schema 3 keep sending the tombstones of older rows, whose creation version may not be exact (`sync_meta.tracked_from`).

Cloudflare merges at most five tables in one query. Edge hosts read larger shapes in version order and drop the rows of other tables inside SQLite.

A page scans up to `--max-pull-records` rows. When all of them are hidden the scan goes on for up to 16 pages (one on D1), so a page can be partial and empty. The replica pulls on from its `serverVersion`.

`serverVersion` counts every commit of the authority, so replicas can tell that something changed that they may not see. Use one authority per tenant where that matters. Presence rooms are not covered by policies: any authenticated caller can join any room.

### View changes

Rows that become visible without being written, because a shape changed, a member joined a team, or a policy was deployed, have old versions, and incremental pages would never include them. Every page therefore carries a `viewId`: a hash of the policy revision, the principal's scopes, and the shape, and empty when nothing is filtered. A replica that sees it change rebuilds its base (a `view` resync, §6).

Change `revision` whenever `audience` or `scopes` would answer differently for stored data. The authority cannot detect that itself: without a new revision, replicas keep rows they should lose and miss rows they should gain.
