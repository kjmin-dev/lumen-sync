# Deployment and operation

An _authority_ holds the data and puts all writes in one order. Run it as [`lumen-sync-server`](#run-lumen-sync-server) on a machine of your own, or [on Cloudflare](#run-on-cloudflare). Clients work with either.

**Before going public:**

- [ ] Callers need a token or an identity, and a policy limits what they can do: [authorization.md](authorization.md).
- [ ] The app's origin is listed (`--cors-origin` or `LUMEN_SYNC_CORS_ORIGINS`).
- [ ] Traffic is encrypted: `https://` and `wss://`.
- [ ] Backups run, and you have tried to restore one.

## Run lumen-sync-server

Run **one process per database**. Sessions learn of new commits from their own process, so clients of a second one on the same file would not see changes as they happen. To grow, give each tenant or workspace its own database and process.

### As a service

`/etc/systemd/system/lumen-sync.service`:

```ini
[Unit]
Description=Lumen Sync authority
After=network.target

[Service]
ExecStart=/usr/local/bin/lumen-sync-server --db /var/lib/lumen-sync/app.db --cors-origin https://app.example
EnvironmentFile=/etc/lumen-sync.env
DynamicUser=yes
StateDirectory=lumen-sync
Restart=on-failure
TimeoutStopSec=30

[Install]
WantedBy=multi-user.target
```

`/etc/lumen-sync.env` holds `LUMEN_SYNC_AUTH_TOKEN=` and a random token of at least 16 characters, readable by root only. On SIGTERM the server finishes running requests, closes its sessions, and exits; clients reconnect on their own.

### Behind a proxy

The server speaks plain HTTP, so put a proxy with TLS in front. With [Caddy](https://caddyserver.com), this is the whole configuration:

```caddyfile
sync.example {
  reverse_proxy 127.0.0.1:4480
}
```

nginx needs to be told to pass on WebSockets and the original host:

```nginx
location / {
  proxy_pass http://127.0.0.1:4480;
  proxy_http_version 1.1;
  proxy_set_header Upgrade $http_upgrade;
  proxy_set_header Connection "upgrade";
  proxy_set_header Host $http_host;
  client_max_body_size 4m;
}
```

Clients send a heartbeat every 10 seconds, so idle timeouts of a minute, the usual default, do not cut sessions off.

### Back up and restore

Copying the file of a running server can give a broken copy. Let SQLite do it:

```sh
sqlite3 /var/lib/lumen-sync/app.db ".backup '/backups/app.db'"
```

To restore:

1. Stop the server.
2. Replace the database, and delete the files next to it that end in `-wal` and `-shm`. They belong to the old one.
3. Start the server **once** with `--rotate-authority-id`, then as usual.

The new authority id tells replicas that history has changed. They rebuild from the restored data and send their unsent writes again. Without it, replicas that saw newer data can silently stay different. Writes that were confirmed after the backup was made are gone, also on the replicas.

### Monitor

- **Health:** `GET /healthz` needs no token and answers `{"ok":true,"serverVersion":42,"authorityId":"…"}`. `serverVersion` grows with every commit that changes a row.
- **Logs** go to stderr. `RUST_LOG` sets the level, `info` by default.
- **Disk:** a full disk fails every write with `storage`. See [old deletes](#old-deletes) if the database keeps growing.

There is no metrics endpoint yet.

## Run on Cloudflare

Each Durable Object is one authority with its own SQLite database. Start with the example in the [`@lumen-sync/edge` README](../packages/edge/README.md), then:

```sh
npx wrangler secret put LUMEN_SYNC_AUTH_TOKEN
npx wrangler deploy
```

- **One object per workspace.** `resolveCoordinatorName` picks the object for each request. An object handles its requests one at a time, so one for all users becomes the bottleneck. Check in `authenticate` that the caller may use the one they ask for.
- **Settings** are plain variables in `wrangler.jsonc`, listed [below](#limits-and-settings).
- **Restoring.** Durable Objects can go back to [any point in the last 30 days](https://developers.cloudflare.com/durable-objects/api/sqlite-storage-api/#pitr-point-in-time-recovery-api). After you do that, call the object's `rotateAuthorityId()`. A Worker with the binding can do that over RPC: `env.SYNC_COORDINATOR.getByName('my-workspace').rotateAuthorityId()`.

**D1** works without Durable Objects, through `createD1Handler()`. It has no WebSocket, so clients poll with `syncOnce` and there is no presence. After restoring with [Time Travel](https://developers.cloudflare.com/d1/reference/time-travel/), call `new D1Authority(env.DB).rotateAuthorityId()`. Old deletes are purged only when you call `compactTombstones(beforeMs)`, for example from a cron trigger.

## Upgrade

While the project is in alpha:

- **Upgrade clients and the authority together.** The wire protocol can change with every version, and the packages are only tested with the server of the same version. Make sure that open tabs load the new app.
- **Back up first.** A new version migrates the database when it opens it. An older version refuses the migrated database, so the only way back is the backup.

## Old deletes

A deleted row leaves a small marker, a _tombstone_, so that replicas that were offline learn of the delete. By default markers are kept forever. `--tombstone-retention-ms`, or `LUMEN_SYNC_TOMBSTONE_RETENTION_MS` on Durable Objects, purges those older than the given time.

Choose a time longer than anyone stays offline with unsent work. A replica that was away for longer still recovers, by loading everything again. But its writes from before the purged deletes are dropped where they concern rows that the authority does not have, new rows included.

## Limits and settings

| Limit                      | Default | Server                                            | Cloudflare                          |
| -------------------------- | ------- | ------------------------------------------------- | ----------------------------------- |
| Request or message size    | 4 MiB   | `--max-body-bytes`                                | `LUMEN_SYNC_MAX_BODY_BYTES`         |
| Writes per push            | 1,000   | `--max-push-mutations`                            | `LUMEN_SYNC_MAX_PUSH_MUTATIONS`     |
| Rows per page              | 1,000   | `--max-pull-records`                              | `LUMEN_SYNC_MAX_PULL_RECORDS`       |
| Row data per page          | 1 MiB   | `--max-pull-bytes`                                | `LUMEN_SYNC_MAX_PULL_BYTES`         |
| Connections                | 1,024   | `--max-connections`                               | `LUMEN_SYNC_MAX_CONNECTIONS`        |
| Clock ahead of the server  | 60 s    | `--max-drift-ms`                                  | `LUMEN_SYNC_MAX_DRIFT_MS`           |
| Keeping deletes            | Forever | `--tombstone-retention-ms`                        | `LUMEN_SYNC_TOMBSTONE_RETENTION_MS` |
| Purging them, every        | 1 h     | `--compaction-interval-ms`                        | `LUMEN_SYNC_COMPACTION_INTERVAL_MS` |
| Presence rooms per session | 16      | In [Rust](authorization.md#identify-callers) only | `LUMEN_SYNC_MAX_ROOMS_PER_SESSION`  |

One write can change 256 fields, with names and ids of up to 256 bytes and texts of up to 64 KiB. Field values are strings, numbers, booleans, or `null`; store anything else as separate fields or rows, or as JSON text. `mutate` throws when a write breaks these rules.

`lumen-sync-server --help` lists the remaining options.

## Troubleshooting

Look for the code in `client.getSnapshot().lastError` (WebSocket) or in the `code` of a thrown `SyncHttpError`. The complete list is in [design.md §4](design.md#http-binding).

| What you see                                    | Likely cause and fix                                                                                                                                                          |
| ----------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `socket_closed` right after every connect       | The authority refused the connection. Browsers hide why: check the URL (`/v1/ws`), the token, and that the app's origin is listed. The server's log or a `curl` request tells |
| `origin_not_allowed`                            | Add the origin with `--cors-origin`, exactly as the browser shows it: scheme, host, and port, no path                                                                         |
| `unauthorized`                                  | The token is missing, wrong, or expired                                                                                                                                       |
| `client_forbidden`                              | The replica was first used by another user. [Use a replica per user](authorization.md#a-token-per-user)                                                                       |
| `pendingCount` stays above 0 while connected    | See `storageError` in the status first: unsaved writes are not sent. Then `lastError`                                                                                         |
| `replica_locked`                                | Another tab has this OPFS replica open                                                                                                                                        |
| `opfs_unavailable`                              | The browser lacks OPFS in workers, or the page is not served over HTTPS or from localhost                                                                                     |
| `replica_corrupt`                               | The stored replica cannot be read. `deleteOpfsReplica(name)` starts over, and loses unsent writes                                                                             |
| A write shows, then disappears                  | The policy refused it. `engine.onRejected` has the reason                                                                                                                     |
| Rows are missing or stale after a policy change | The policy's `revision` was not changed                                                                                                                                       |
| `version_ahead`, `authority_mismatch`           | The database was replaced or restored. Clients recover on their own; the codes should not repeat                                                                              |
| `clock_drift_exceeded`                          | A device's clock runs ahead. Clients correct themselves (`engine.clockSkewMs` shows by how much). If every client reports it, the authority's clock is slow                   |
| `resync_loop`, and the connection is `failed`   | A rebuild was interrupted several times in a row. Often two authorities answer behind one address: run one process per database                                               |
| `contention`                                    | Too many simultaneous pushes to D1. Clients can retry; use Durable Objects if it happens often                                                                                |
| `unsupported_schema`                            | The database was opened by a newer version before                                                                                                                             |
