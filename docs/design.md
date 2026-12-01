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
2. **At-least-once network, exactly-once mutation effect.** Clients assign strictly increasing `mutation_id`s per `client_id`. The authority commits `client_watermarks` atomically with row updates, making push retries idempotent.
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
- `8..`: Structured payload bytes.

## 5. Rebase state machine

Given base state $B_v$ at `serverVersion` $v$ and pending local queue $P = [m_1, m_2, \dots, m_k]$:

1. Local UI queries read $\text{project}(B_v, P)$.
2. Upon receiving `PullDelta(v', w, records)` where $w$ is the server's `lastMutationId` for this `clientId`:
   - Apply `records` in ascending `serverVersion` order onto $B_v \to B_{v'}$.
   - Retire confirmed prefix $P' = \{ m \in P \mid m.\text{mutationId} > w \}$.
   - Recompute $\text{project}(B_{v'}, P')$ in one synchronous pass before notifying `useSyncExternalStore` subscribers, preventing intermediate UI tearing.

## 6. Measurement gates

| Gate                                | Workload                                                 | Target                                                                             |
| ----------------------------------- | -------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| Local optimistic write + projection | 1,000 rows in table, 20 unacknowledged pending mutations | Synchronous `mutate()` + projection <= 0.5 ms                                      |
| SQLite WAL authority batch push     | 100 mutations in one transaction on Apple M-series       | Commit latency p95 <= 2.5 ms                                                       |
| Reconnect convergence               | Two offline clients with 500 interleaved edits           | Identical converged table snapshot across all replicas after one push + pull round |
