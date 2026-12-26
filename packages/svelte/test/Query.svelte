<script lang="ts">
  import type { Row } from '@lumen-sync/core';
  import { useQuery } from '../src/index.js';

  interface Props {
    name: string;
    table: string;
    count: (name: string) => void;
  }
  const { name, table, count }: Props = $props();
  const rows = useQuery(() => table);

  // Svelte runs a component once; what re-runs is each markup expression that reads state.
  function titles(current: readonly Row[]): string {
    count(name);
    return current.map((row) => String(row['title'])).join(',');
  }
</script>

<p id={name}>{titles(rows.current)}</p>
