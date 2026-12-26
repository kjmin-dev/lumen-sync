# Shapes, identities, and permissions

By default each client (a _replica_) receives every row, and everyone who can reach the server (the _authority_) may write anything. Three things narrow that down:

| What                                    | Set by        | Decides                                      |
| --------------------------------------- | ------------- | -------------------------------------------- |
| [Shape](#subscribe-to-part-of-the-data) | The replica   | Which rows it wants. Not a security boundary |
| [Identity](#identify-callers)           | The authority | Who a request speaks for                     |
| [Policy](#write-a-policy)               | The authority | Who may write and read which rows            |

The exact rules are in [design.md §8](design.md#8-shapes-and-authorization).

## Subscribe to part of the data

```ts
engine.setShape({
  tables: [
    { table: 'tasks', where: [{ field: 'project', op: 'eq', value: 'p1' }] },
    { table: 'labels', where: [] }, // the whole table
  ],
});
```

A row must meet every condition of a table entry. To accept rows that meet one set of conditions _or_ another, list the table once for each. The operators are `eq`, `ne`, `lt`, `lte`, `gt`, `gte`, and `in`, which takes a list of values. The field `id` is the row id. `engine.setShape(null)` subscribes to every row again.

The shape can change at any time. Queries keep showing the old rows until the new ones have arrived.

## Identify callers

### One shared token

With `--auth-token`, or `LUMEN_SYNC_AUTH_TOKEN` on the server or a Worker, callers must send that token. It has at least 16 characters: letters, digits, `.`, `_`, `~`, or `-`. It keeps strangers out but does not tell callers apart, so it suits internal tools and servers, not an app whose users you do not trust: whoever runs the app can read the token.

Clients pass it like this:

```ts
new WebSocketSyncClient(engine, { url, token });
new HttpSyncTransport(baseUrl, { headers: { authorization: `Bearer ${token}` } });
```

### A token per user

To tell users apart, verify a signed token yourself and return who it belongs to. On Cloudflare, override `authenticate`. This example uses [`jose`](https://github.com/panva/jose):

```ts
import {
  bearerToken,
  createEdgeHandler,
  EdgeSyncCoordinator,
  type Principal,
} from '@lumen-sync/edge';
import { createRemoteJWKSet, jwtVerify } from 'jose';

const keys = createRemoteJWKSet(new URL('https://auth.example/.well-known/jwks.json'));

export class Coordinator extends EdgeSyncCoordinator {
  protected override async authenticate(request: Request): Promise<Principal | null> {
    const token = bearerToken(request.headers); // from the header or the WebSocket subprotocol
    if (token === null) return null; // answers 401
    try {
      const { payload } = await jwtVerify(token, keys, { audience: 'tasks' });
      if (payload.sub === undefined) return null;
      return { subject: payload.sub, claims: { team: payload['team'] } };
    } catch {
      return null;
    }
  }
}

export default createEdgeHandler();
```

In `wrangler.jsonc`, use `Coordinator` as the `class_name` of `SYNC_COORDINATOR` and in `new_sqlite_classes`. `createD1Handler` takes the same function as its `authenticate` option.

In Rust, embed `lumen-sync-server` as a library and pass an authenticator to `App::with_authenticator`. [`examples/policy_server.rs`](../crates/lumen-sync-server/examples/policy_server.rs) is a complete server to copy. The prebuilt binary supports only the shared token.

Keep in mind:

- **Check the coordinator's name.** If `createEdgeHandler`'s `resolveCoordinatorName` option takes the workspace from the URL, any signed-in user can ask for any workspace. `authenticate` sees the same request, so check there that the user belongs to it.
- **Use a replica per user.** The first user who pushes with a client id owns it, and others get `client_forbidden`. When users share a browser, put the user in the replica's name: ``openOpfsReplica(`tasks-${userId}`)``. Names have up to 64 letters, digits, `_`, and `-`, so encode or hash ids that contain anything else, such as `auth0|123` or an email address.
- **A session keeps its identity** until it closes. A revoked token or a changed membership takes effect on the next connection.
- **Renew tokens with a new client.** `WebSocketSyncClient` keeps the token it was created with. Call `stop()` and start another client on the same engine; nothing is lost.

## Write a policy

A policy has two halves: `authorize` judges each write, and `audience` with `scopes` decides who reads a row. This one gives every task to a team:

```ts
import { EdgeSyncCoordinator, type SyncPolicy } from '@lumen-sync/edge';

const teamTasks: SyncPolicy = {
  revision: 'team-tasks-1',

  authorize({ subject, claims }, { table, patch, current }) {
    const { team } = claims;
    if (subject === null || typeof team !== 'string') {
      return { action: 'reject', reason: 'sign in to write' };
    }
    if (table !== 'tasks') return { action: 'reject', reason: `${table} is read-only` };
    if (current === null) {
      // A new task (or a delete of nothing). The server fills in whose it is.
      if (patch === null) return { action: 'accept' };
      return { action: 'rewrite', patch: { ...patch, team, author: subject } };
    }
    if (current['team'] !== team) return { action: 'reject', reason: 'not your team' };
    if (patch !== null && ('team' in patch || 'author' in patch)) {
      return { action: 'reject', reason: 'team and author cannot be changed' };
    }
    return { action: 'accept' };
  },

  // A row is readable by whoever holds one of these scopes...
  audience: (_table, _rowId, row) => (row['public'] === true ? 'everyone' : [String(row['team'])]),
  // ...and these are the scopes a caller holds. The default is the subject alone.
  scopes: ({ claims }) => (typeof claims['team'] === 'string' ? [claims['team']] : []),
};

export class Coordinator extends EdgeSyncCoordinator {
  protected override policy(): SyncPolicy {
    return teamTasks;
  }
}
```

In `authorize`, `current` holds the existing row (or `null` if it does not exist). `patch` holds the changed fields (or `null` for a delete). Rust has the same hooks in the `Policy` trait.

- **Without `audience`, everyone who can connect can read every row,** including callers who may not write.
- **Never trust ownership from the patch.** Stamp it with `rewrite` when a row is created, and refuse changes to it later, as above.
- **Hooks must be synchronous and quick, and depend only on their arguments.** They run inside the database transaction, and may run again, for example when D1 retries a commit. Put memberships into the claims in `authenticate`; do not look them up here. A hook that throws fails the whole request with `policy_failed`.
- **Change `revision` when `audience` or `scopes` changes.** Replicas then rebuild what they hold. Otherwise they keep rows they should lose, and miss rows they should gain.

### Rejected writes

A rejected write shows on the user's screen until the authority has judged it, then disappears. Later writes are not affected. Tell the user why:

```ts
engine.onRejected(({ table, rowId, reason }) => showToast(`${table}/${rowId}: ${reason}`));
```

After a restart, the same rejection can be reported once more.

### What policies do not cover

- **Presence (live cursors and selections).** Any authenticated caller can join any presence room and see who is there. Give each tenant its own authority if that matters.
- **Activity.** Every replica learns the authority's version number, which grows with each commit, hidden rows included.
