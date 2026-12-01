import { type AuthoritativeDelta, type RowFields, SyncEngine } from '@lumen-sync/core';
import { SyncProvider, useMutate, useQuery, useSyncStatus } from '@lumen-sync/react';
import { createChart } from '@lumen-ticks/core';
import { useEffect, useMemo, useRef, useState } from 'react';

interface LagSample {
  readonly time: number;
  readonly value: number;
}

function ReplicaPane({ label }: { readonly label: string }) {
  const rows = useQuery('issues');
  const mutate = useMutate();
  const status = useSyncStatus();

  return (
    <div className="space-y-3 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
      <div className="flex items-center justify-between border-b border-zinc-800 pb-2">
        <h3 className="font-medium text-zinc-100">{label}</h3>
        <span className="font-mono text-xs text-zinc-400">
          v{status.serverVersion} · pending {status.pendingCount}
        </span>
      </div>
      <div className="flex gap-2">
        <button
          type="button"
          onClick={() =>
            mutate('issues', `iss-${rows.length + 1}`, {
              title: `${label} task #${rows.length + 1}`,
              done: false,
            })
          }
          className="rounded-lg bg-sky-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-sky-500"
        >
          + Optimistic Issue
        </button>
      </div>
      <ul className="space-y-2">
        {rows.map((row) => (
          <li
            key={row.id}
            className="flex items-center justify-between rounded-lg border border-zinc-800 bg-zinc-950/70 px-3 py-2 text-sm"
          >
            <span className={row['done'] === true ? 'text-zinc-500 line-through' : 'text-zinc-200'}>
              {String(row['title'] ?? row.id)}
            </span>
            <button
              type="button"
              onClick={() => mutate('issues', row.id, { done: row['done'] !== true })}
              className="font-mono text-xs text-sky-400 hover:underline"
            >
              {row['done'] === true ? 'Reopen' : 'Complete'}
            </button>
          </li>
        ))}
      </ul>
    </div>
  );
}

export function App() {
  const clientA = useMemo(() => new SyncEngine('client-a', 101), []);
  const clientB = useMemo(() => new SyncEngine('client-b', 202), []);
  const [partitioned, setPartitioned] = useState(false);
  const [lagSamples, setLagSamples] = useState<readonly LagSample[]>([
    { time: 1_764_590_000_000, value: 8 },
    { time: 1_764_590_001_000, value: 12 },
    { time: 1_764_590_002_000, value: 6 },
  ]);
  const authorityRowsRef = useRef(new Map<string, RowFields>());
  const serverVersionRef = useRef(0);
  const chartRef = useRef<HTMLDivElement | null>(null);

  useEffect(() => {
    clientA.mutate('issues', 'iss-1', { title: 'HLC rebase invariant audit', done: false });
  }, [clientA]);

  useEffect(() => {
    const el = chartRef.current;
    if (!el) return undefined;
    const chart = createChart(el, { worker: false, theme: 'dark', height: 180 });
    const line = chart.addSeries('line');
    line.setData([...lagSamples]);
    chart.timeScale().fitContent();
    return () => {
      chart.destroy();
    };
  }, [lagSamples]);

  const flushAuthority = () => {
    const deltas: AuthoritativeDelta[] = [];
    for (const replica of [clientA, clientB]) {
      for (const m of replica.pendingMutations()) {
        serverVersionRef.current += 1;
        const next = { ...authorityRowsRef.current.get(m.rowId), ...m.patch };
        authorityRowsRef.current.set(m.rowId, next);
        deltas.push({
          serverVersion: serverVersionRef.current,
          table: m.table,
          rowId: m.rowId,
          deleted: m.patch === null,
          data: next,
        });
      }
    }
    for (const replica of [clientA, clientB]) {
      const pending = replica.pendingMutations();
      const maxId = pending.at(-1)?.mutationId ?? 0;
      replica.rebase({
        serverVersion: serverVersionRef.current,
        lastMutationId: maxId,
        records: deltas,
      });
    }
    setLagSamples((prev) => [
      ...prev,
      {
        time: (prev.at(-1)?.time ?? 1_764_590_000_000) + 1_000,
        value: Math.max(4, deltas.length * 7),
      },
    ]);
  };

  return (
    <div className="mx-auto max-w-6xl space-y-6 p-6">
      <header className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800 pb-4">
        <div>
          <p className="font-mono text-xs uppercase tracking-widest text-sky-400">
            lumen-sync · optimistic mutators &amp; HLC rebase
          </p>
          <h1 className="text-2xl font-semibold tracking-tight">Split-Screen Chaos Playground</h1>
        </div>
        <div className="flex items-center gap-3">
          <button
            type="button"
            onClick={() => {
              const next = !partitioned;
              setPartitioned(next);
              clientA.setOnline(!next);
              clientB.setOnline(!next);
            }}
            className={`rounded-lg border px-3 py-1.5 text-xs font-medium ${
              partitioned
                ? 'border-amber-500/60 bg-amber-950/40 text-amber-300'
                : 'border-zinc-700 bg-zinc-900 text-zinc-200'
            }`}
          >
            {partitioned ? 'Network: PARTITIONED' : 'Network: ONLINE'}
          </button>
          <button
            type="button"
            onClick={flushAuthority}
            disabled={partitioned}
            className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white disabled:opacity-40"
          >
            Sync &amp; Rebase Replicas
          </button>
        </div>
      </header>

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <h2 className="mb-2 text-sm font-medium text-zinc-300">
          Authoritative Rebase Convergence Time (ms · @lumen-ticks/core)
        </h2>
        <div ref={chartRef} className="w-full overflow-hidden rounded-lg" />
      </section>

      <div className="grid gap-6 md:grid-cols-2">
        <SyncProvider engine={clientA}>
          <ReplicaPane label="Replica A (Node 101)" />
        </SyncProvider>
        <SyncProvider engine={clientB}>
          <ReplicaPane label="Replica B (Node 202)" />
        </SyncProvider>
      </div>
    </div>
  );
}
