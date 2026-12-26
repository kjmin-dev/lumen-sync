# Getting started

This guide builds a small shared task list with React. It works offline, merges edits from several people, and keeps unsent writes across reloads. The bindings for Solid, Svelte, and Vue differ only in how they [provide the engine and read rows](../README.md#framework-bindings).

You need Node 22 or later.

## 1. Start the server

Download `lumen-sync-server` from the [releases page](https://github.com/kjmin-dev/lumen-sync/releases), or build it with Rust 1.100 or later:

```sh
cargo install --git https://github.com/kjmin-dev/lumen-sync lumen-sync-server
```

macOS blocks the downloaded binary, because Apple has not notarized it. After checking it against `SHA256SUMS`, unblock it with `xattr -d com.apple.quarantine lumen-sync-server`.

Start the server, and allow the address that Vite will serve the app from. The other guides call it the _authority_, because it can also run on Cloudflare:

```sh
lumen-sync-server --db tasks.db --cors-origin http://localhost:5173
```

It listens on `127.0.0.1:4480` and creates `tasks.db`. There is no schema to define: tables and fields exist once something is written to them.

## 2. Create the app

```sh
npm create vite@latest my-tasks -- --template react-ts
cd my-tasks
npm install
npm install @lumen-sync/core @lumen-sync/react
```

Create `src/sync.ts`. It holds this browser window's own copy of the data, a _replica_, and connects it to the server:

```ts
import { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';

// Every replica needs ids of its own. An in-memory one is new on each load.
const [nodeId = 0] = crypto.getRandomValues(new Uint32Array(1));
export const engine = new SyncEngine(`client-${crypto.randomUUID()}`, nodeId);
export const client = new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' });
client.start();
```

Replace `src/App.tsx`:

```tsx
import { SyncProvider, useConnection, useMutate, useQuery, useSyncStatus } from '@lumen-sync/react';
import { client, engine } from './sync';

function Tasks() {
  const tasks = useQuery('tasks');
  const mutate = useMutate();
  const { pendingCount } = useSyncStatus();
  const { connection } = useConnection(client);

  function add(form: FormData) {
    mutate('tasks', crypto.randomUUID(), { title: String(form.get('title')), done: false });
  }

  return (
    <main>
      <p>
        {connection}, {pendingCount} unsent
      </p>
      <form action={add}>
        <input name="title" required placeholder="New task" />
      </form>
      {tasks.map(({ id, title, done }) => (
        <p key={id}>
          <label>
            <input
              type="checkbox"
              checked={done === true}
              onChange={() => mutate('tasks', id, { done: !done })}
            />
            {String(title)}
          </label>{' '}
          <button onClick={() => mutate('tasks', id, null)}>Delete</button>
        </p>
      ))}
    </main>
  );
}

export default function App() {
  return (
    <SyncProvider engine={engine}>
      <Tasks />
    </SyncProvider>
  );
}
```

Run `npm run dev` and open <http://localhost:5173> in two windows. What you do in one appears in the other. If Vite prints another address because the port is taken, restart the server with that address as `--cors-origin`.

## 3. Go offline

Stop the server and keep editing in both windows. Every write shows at once, and the number of unsent writes grows. Start the server again: both windows reconnect, send what they have, and end up with the same list.

Writes merge field by field. If one window renames a task while the other checks it off, both writes survive. If both rename it, the later one wins.

## 4. Survive a reload

So far a reload while offline loses unsent writes. `@lumen-sync/opfs` keeps the replica in a SQLite database in the browser:

```sh
npm install @lumen-sync/opfs
```

In `vite.config.ts`:

```ts
import react from '@vitejs/plugin-react';
import { defineConfig } from 'vite';

export default defineConfig({
  plugins: [react()],
  optimizeDeps: { exclude: ['@sqlite.org/sqlite-wasm'] },
  worker: { format: 'es' },
});
```

Close the second window, because only one tab at a time can open a stored replica. Then replace `src/sync.ts`. A stored replica keeps its own ids:

```ts
import { WebSocketSyncClient } from '@lumen-sync/core';
import { openOpfsReplica } from '@lumen-sync/opfs';

export const { engine } = await openOpfsReplica('tasks');
export const client = new WebSocketSyncClient(engine, { url: 'ws://127.0.0.1:4480/v1/ws' });
client.start();
```

`App.tsx` stays as it is. Keep `sync.ts` separate from your components: the development server runs a component's file again whenever you save it, and a second attempt to open the replica would find it locked.

Reload the page. Then stop the server, add a task, and reload again: the task is still there and still unsent.

**One tab per replica.** While one tab has the replica open, a second one waits 5 seconds and then fails with an `OpfsReplicaError` whose `code` is `replica_locked`. Handle it, for example by asking the user to continue in the other tab. To try two replicas side by side, use a private window or another browser.

**Failed saves.** If the disk is full, new writes are neither saved nor sent. `useSyncStatus().storageError` then holds the reason; show it to the user.

## Next

- [Shapes, identities, and permissions](authorization.md): until you add these, everyone who can reach the server can read and change everything.
- [Deployment and operation](operations.md): a server or Cloudflare, backups, limits, and troubleshooting.
- [API reference](api.md): the TypeScript packages.
- [Design](design.md): the exact consistency rules and the wire protocol.
