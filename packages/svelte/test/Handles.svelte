<script lang="ts">
  import type { SyncEngine } from '@lumen-sync/core';
  import type { Mutate } from '../../core/test/bindings.suite.js';
  import { useMutate, useSyncEngine } from '../src/index.js';

  const { onhandles }: { onhandles: (engine: SyncEngine, mutate: Mutate) => void } = $props();
  // svelte-ignore state_referenced_locally
  onhandles(useSyncEngine(), useMutate());
</script>
