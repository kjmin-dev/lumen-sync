<script lang="ts">
  import type { WebSocketSyncClient, WebSocketSyncSnapshot } from '@lumen-sync/core';
  import { useConnection } from '../src/index.js';

  const { client }: { client: WebSocketSyncClient } = $props();
  const snapshot = useConnection(() => client);

  function describe({ connection, presenceRevision }: WebSocketSyncSnapshot): string {
    return `${connection}:${presenceRevision}:${client.activePeers().length}`;
  }
</script>

<p id="connection">{describe(snapshot.current)}</p>
