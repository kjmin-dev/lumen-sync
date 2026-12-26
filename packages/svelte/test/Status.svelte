<script lang="ts">
  import { useSyncStatus } from '../src/index.js';

  const status = useSyncStatus();
</script>

<p id="status">{status.current.pendingCount}</p>
