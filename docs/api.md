# API reference

The parts of the TypeScript packages that applications use. The declarations in each package describe every option and type in full, and editors show them. Exports not mentioned here serve transports, stores, and tests.

- [`@lumen-sync/core`](#lumen-synccore)
- [Framework bindings](#framework-bindings)
- [`@lumen-sync/opfs`](#lumen-syncopfs)
- [`@lumen-sync/edge`](#lumen-syncedge)

## `@lumen-sync/core`

### `SyncEngine`

The replica, this device's copy of the data: rows from the authority plus its own unsent writes.

```ts
new SyncEngine(clientId: string, nodeId: number, maxDriftMs?: number, limits?: MutationLimits)
```

`clientId` and `nodeId`, an unsigned 32-bit integer, must be unique per replica. Reusing a client id with a fresh engine makes the authority take its first writes for retries and drop them. `PersistedReplica` and `openOpfsReplica` create and keep both ids for you.

| Member                                | Does                                                                                                                                        |
| ------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------- |
| `mutate(table, rowId, patch, nowMs?)` | Changes the fields in `patch`, creating the row if needed; `null` deletes it. Applies at once. Throws if the authority could not store it   |
| `queryTable(table)`                   | The rows, sorted by `id`. The array and each row stay the same object until their content changes                                           |
| `subscribe(listener)`                 | Calls `listener` after every change of rows or status. Returns a function that unsubscribes                                                 |
| `getStatus()`                         | The current [`SyncStatus`](#syncstatus)                                                                                                     |
| `onRejected(listener)`                | Reports writes that the authority refused: `{ mutationId, table, rowId, reason }`. Returns a function that unsubscribes                     |
| `setShape(shape)`, `shape`            | The rows to receive, `null` for all. See [shapes](authorization.md#subscribe-to-part-of-the-data)                                           |
| `setOnline(online)`                   | `false` makes the clients of this engine stop syncing until it is `true` again                                                              |
| `pendingMutations()`                  | The writes the authority has not confirmed yet                                                                                              |
| `authorityId`                         | The database this replica follows; `null` before the first sync                                                                             |
| `clockSkewMs`                         | How many milliseconds this device's clock is ahead of the authority's; 0 while the difference is under half of what the authority tolerates |
| `exportState()`, `SyncEngine.restore` | A copy of the whole replica, and an engine made from one                                                                                    |

A **row** is an object with its fields and `id`. Values are strings, numbers, booleans, or `null`.

### `SyncStatus`

| Field             | Meaning                                                                                                                                          |
| ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------ |
| `clientId`        | The replica's id                                                                                                                                 |
| `online`          | What `setOnline` was last given                                                                                                                  |
| `serverVersion`   | How far the replica has caught up                                                                                                                |
| `pendingCount`    | Writes the authority has not confirmed yet                                                                                                       |
| `lastRebaseLagMs` | Milliseconds from the oldest write in the last confirmed batch until its confirmation                                                            |
| `resyncing`       | Why the replica is loading everything again (a _resync_): `compacted`, `authority`, or `view`; otherwise `null`. Old rows stay visible meanwhile |
| `storageError`    | Why the replica cannot be saved; otherwise `null`. Until it is `null` again, new writes are neither saved nor sent                               |

### `WebSocketSyncClient`

Keeps an engine in sync over one WebSocket, and reconnects by itself.

```ts
new WebSocketSyncClient(engine, { url: 'wss://sync.example/v1/ws', token });
```

| Member                | Does                                                                                                                |
| --------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `start()`, `stop()`   | Connects, and disconnects without reconnecting                                                                      |
| `reconnect()`         | Drops the connection and connects again                                                                             |
| `getSnapshot()`       | The state: `connection`, `attempt`, `sessions`, `lastError`, `rttMs`, `rttAtMs`, and `presenceRevision`             |
| `subscribe(listener)` | Calls `listener` when the snapshot changes. Returns a function that unsubscribes                                    |
| `sendPresence(state)` | Joins `state.room` and shows `{ room, cursorX, cursorY, selectionId }` to the others there. Coordinates are rounded |
| `activePeers(room?)`  | The others, one entry per room and client, seen in the last 15 seconds                                              |
| `leaveRoom(room)`     | Leaves a room. The others see it at once                                                                            |

`connection` is `connecting`, `open`, `backoff` (waiting to reconnect), `offline` (`setOnline(false)`), `stopped`, or `failed`: a resync kept being interrupted, and the client gave up.

| Option                              | Default                | Meaning                                                         |
| ----------------------------------- | ---------------------- | --------------------------------------------------------------- |
| `url`                               | Required               | Ends in `/v1/ws`                                                |
| `token`                             | None                   | The bearer token. Fixed for the life of the client              |
| `initialBackoffMs`, `maxBackoffMs`  | 250 ms, 10 s           | Wait before reconnecting; doubles with every failure            |
| `heartbeatMs`, `heartbeatTimeoutMs` | 10 s, 2.5 heartbeats   | How often to ping, and when silence counts as a lost connection |
| `presenceTtlMs`                     | 15 s                   | When a silent peer disappears                                   |
| `maxPresenceRooms`                  | 16                     | Raise it together with the authority's limit                    |
| `maxPushBatch`, `maxPushBytes`      | 500, 1 MiB             | Splits long queues                                              |
| `maxResyncs`                        | 3                      | Interrupted resyncs in a row before `failed`                    |
| `createSocket`                      | `globalThis.WebSocket` | For runtimes without one                                        |

### `syncOnce` and `HttpSyncTransport`

One round over HTTP, for scripts, tests, and authorities without WebSockets:

```ts
const transport = new HttpSyncTransport('https://sync.example', {
  headers: { authorization: `Bearer ${token}` },
});
await syncOnce(engine, transport);
```

It sends all unsent writes, then loads all changes. With a `PersistedReplica`, `await replica.flush()` first: writes that are not saved yet are not sent. It throws a `SyncHttpError`, with `status` and `code`, when the authority refuses, and whatever `fetch` throws when the network fails. Calling it again is always safe. The transport's options are `headers`, `timeoutMs` (10 s), and `fetch`.

### `PersistedReplica`

An engine saved to a `ReplicaStore`. In browsers, use [`openOpfsReplica`](#lumen-syncopfs); elsewhere, implement `load`, `write`, and `close` for your storage. `MemoryReplicaStore` is the reference implementation.

```ts
const replica = await PersistedReplica.open(store);
```

| Member      | Does                                                                |
| ----------- | ------------------------------------------------------------------- |
| `engine`    | The `SyncEngine`                                                    |
| `restored`  | Whether it was loaded rather than created                           |
| `flush()`   | Resolves once every change so far is saved. Rejects if saving fails |
| `lastError` | The last failure to save; `null` after the next success             |
| `close()`   | Saves and closes the store. The engine keeps working in memory      |

## Framework bindings

`@lumen-sync/react`, `solid`, `svelte`, and `vue` export the same hooks. Call them below a provider.

| Hook                    | Gives                                                                                                         |
| ----------------------- | ------------------------------------------------------------------------------------------------------------- |
| `useQuery(table)`       | The rows of a table. Updates only when they change                                                            |
| `useMutate()`           | `mutate(table, rowId, patch)`                                                                                 |
| `useSyncStatus()`       | The [`SyncStatus`](#syncstatus)                                                                               |
| `useConnection(client)` | The snapshot of a `WebSocketSyncClient`. Updates with presence too, so read `client.activePeers()` next to it |
| `useSyncEngine()`       | The engine itself                                                                                             |

|                                  | React            | Solid 2          | Svelte 5                    | Vue 3                                                              |
| -------------------------------- | ---------------- | ---------------- | --------------------------- | ------------------------------------------------------------------ |
| Provide the engine               | `<SyncProvider>` | `<SyncProvider>` | `provideSyncEngine(engine)` | `provideSyncEngine(engine)`, or `syncEngineKey` with `app.provide` |
| Hooks return                     | The value        | An accessor      | An object with `current`    | A shallow ref                                                      |
| `table` and `client` can also be | —                | An accessor      | A function                  | A ref or getter                                                    |

`useMutate` and `useSyncEngine` return plain values everywhere.

## `@lumen-sync/opfs`

| Export                              | Does                                                                                                                                                            |
| ----------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `openOpfsReplica(name, options?)`   | Opens or creates the replica `name` and returns a [`PersistedReplica`](#persistedreplica)                                                                       |
| `deleteOpfsReplica(name, options?)` | Deletes a replica that no tab has open, with its unsent writes                                                                                                  |
| `OpfsReplicaError`                  | Thrown by both. `code` is `replica_locked`, `opfs_unavailable`, `replica_corrupt`, `storage`, or `closed`; see [troubleshooting](operations.md#troubleshooting) |
| `OpfsReplicaStore`                  | The `ReplicaStore` underneath                                                                                                                                   |

`name` has up to 64 letters, digits, `_`, and `-`. `options` takes `lockTimeoutMs` (how long to wait for another tab, 5 s by default), `createWorker` (for bundlers that need the worker spelled out), and the options of `PersistedReplica.open`. The [README](../packages/opfs/README.md#vite) shows the settings for Vite.

## `@lumen-sync/edge`

| Export                        | Does                                                                                                          |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------- |
| `EdgeSyncCoordinator`         | The Durable Object. Override `authenticate(request)` and `policy()`; see [authorization.md](authorization.md) |
| `createEdgeHandler(options?)` | A Worker that sends each request to the object named by `resolveCoordinatorName(request, env)`                |
| `createD1Handler(options?)`   | A Worker on D1, over HTTP only. Takes `authenticate`, `policy`, and `config`                                  |
| `D1Authority`                 | The authority behind it, for use in your own Worker                                                           |
| `bearerToken(headers)`        | The caller's token, from the header or the WebSocket subprotocol; `null` if there is none                     |
| `ANONYMOUS`                   | The `Principal` of callers without an identity                                                                |

Other Workers can call these methods of a coordinator over RPC. They skip `authenticate`, so the calling Worker must check permissions itself and pass the right `principal`:

| Method                                               | Does                                                                                                                                                             |
| ---------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `push(clientId, mutations, authorityId, principal?)` | Commits writes, and sends them to connected clients                                                                                                              |
| `pull(clientId, sinceVersion, shape?, principal?)`   | Reads one page                                                                                                                                                   |
| `compactTombstones(beforeMs?)`                       | Purges [old deletes](operations.md#old-deletes) made before that time. Without `beforeMs`, those past the configured retention, or **all** if none is configured |
| `rotateAuthorityId()`                                | Makes all replicas load everything again. Call it after restoring                                                                                                |
| `currentVersion()`, `authorityId()`                  | What `/healthz` reports                                                                                                                                          |

To write from another Worker, let an engine make the writes. The coordinator's stub works as its transport, and the coordinator then sees an anonymous caller:

```ts
const stub = env.SYNC_COORDINATOR.getByName('my-workspace');
const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
const engine = new SyncEngine(`worker-${crypto.randomUUID()}`, nodeId);
engine.setShape({ tables: [] }); // only writes, so load no rows
engine.mutate('tasks', 'task-1', { done: true });
await syncOnce(engine, stub);
```

The settings are listed in [operations.md](operations.md#limits-and-settings).
