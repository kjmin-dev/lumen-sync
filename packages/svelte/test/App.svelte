<script lang="ts">
  import type { SyncEngine, WebSocketSyncClient } from '@lumen-sync/core';
  import type { Mutate } from '../../core/test/bindings.suite.js';
  import { provideSyncEngine } from '../src/index.js';
  import Connection from './Connection.svelte';
  import Handles from './Handles.svelte';
  import Query from './Query.svelte';
  import Status from './Status.svelte';

  interface Props {
    engine: SyncEngine;
    client: WebSocketSyncClient;
    count: (name: string) => void;
    onhandles: (engine: SyncEngine, mutate: Mutate) => void;
  }
  const { engine, client, count, onhandles }: Props = $props();
  // svelte-ignore state_referenced_locally
  provideSyncEngine(engine);
  let table = $state('tasks');

  export function select(next: string): void {
    table = next;
  }
</script>

<Query name="tasks" table="tasks" {count} />
<Query name="labels" table="labels" {count} />
<Query name="selected" {table} {count} />
<Status />
<Connection {client} />
<Handles {onhandles} />
