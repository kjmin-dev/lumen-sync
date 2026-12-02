import {
  HttpSyncTransport,
  SyncEngine,
  SyncHttpError,
  syncOnce,
  type SyncTransport,
} from '@lumen-sync/core';
import { SyncProvider, useMutate, useQuery, useSyncStatus } from '@lumen-sync/react';
import { createChart, type LinePoint, type SeriesApi } from '@lumen-ticks/core';
import { useCallback, useEffect, useRef, useState } from 'react';

/** Same-origin requests; `vite.config.ts` proxies `/v1` and `/healthz` to `lumen-sync-server`. */
const transport = new HttpSyncTransport('');
const SYNC_INTERVAL_MS = 1_000;
const MAX_SAMPLES = 300;

interface Replica {
  readonly label: string;
  readonly engine: SyncEngine;
}

function randomNodeId(): number {
  return crypto.getRandomValues(new Uint32Array(1))[0] ?? 1;
}

/**
 * Mutation ids restart at 1 for every in-memory engine, so each page load needs a client id the
 * authority has not seen yet (durable replica state is ROADMAP milestone 3).
 */
function createReplica(label: string, prefix: string): Replica {
  const session = crypto.randomUUID().slice(0, 8);
  return { label, engine: new SyncEngine(`${prefix}-${session}`, randomNodeId()) };
}

function describeError(error: unknown): string {
  if (error instanceof SyncHttpError) return `${error.code}: ${error.message}`;
  if (error instanceof Error) return error.message;
  return String(error);
}

/** Runs push + pull rounds while the replica is online, one round at a time. */
function useSyncLoop(
  engine: SyncEngine,
  sync: SyncTransport,
  onRoundTrip: (ms: number) => void,
): { readonly error: string | null; readonly syncNow: () => void } {
  const [error, setError] = useState<string | null>(null);
  const inFlight = useRef(false);
  const again = useRef(false);

  const syncNow = useCallback(() => {
    if (!engine.getStatus().online) return;
    if (inFlight.current) {
      // Coalesce: one more round runs after the current one finishes.
      again.current = true;
      return;
    }
    inFlight.current = true;
    const run = async (): Promise<void> => {
      again.current = false;
      const started = performance.now();
      try {
        await syncOnce(engine, sync);
        onRoundTrip(performance.now() - started);
        setError(null);
      } catch (e: unknown) {
        setError(describeError(e));
        return;
      }
      if (again.current && engine.getStatus().online) await run();
    };
    void run().finally(() => {
      inFlight.current = false;
    });
  }, [engine, sync, onRoundTrip]);

  useEffect(() => {
    syncNow();
    const timer = setInterval(syncNow, SYNC_INTERVAL_MS);
    // Push local writes promptly and resync immediately when a partition heals.
    const unsubscribe = engine.subscribe(() => {
      if (engine.getStatus().online && engine.getStatus().pendingCount > 0) syncNow();
    });
    return () => {
      clearInterval(timer);
      unsubscribe();
    };
  }, [engine, syncNow]);

  return { error, syncNow };
}

function ReplicaPane({
  replica,
  onRoundTrip,
}: {
  readonly replica: Replica;
  readonly onRoundTrip: (ms: number) => void;
}) {
  const rows = useQuery('issues');
  const mutate = useMutate();
  const status = useSyncStatus();
  const { error, syncNow } = useSyncLoop(replica.engine, transport, onRoundTrip);

  return (
    <div className="space-y-3 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
      <div className="flex items-center justify-between gap-2 border-b border-zinc-800 pb-2">
        <div>
          <h3 className="font-medium text-zinc-100">{replica.label}</h3>
          <p className="font-mono text-[10px] text-zinc-500">{replica.engine.clientId}</p>
        </div>
        <span className="font-mono text-xs text-zinc-400">
          v{status.serverVersion} · pending {status.pendingCount}
        </span>
      </div>
      <div className="flex flex-wrap gap-2">
        <button
          type="button"
          onClick={() =>
            mutate('issues', `iss-${crypto.randomUUID().slice(0, 8)}`, {
              title: `${replica.label} task #${rows.length + 1}`,
              done: false,
            })
          }
          className="rounded-lg bg-sky-600 px-3 py-1.5 text-xs font-medium text-white hover:bg-sky-500"
        >
          + Optimistic Issue
        </button>
        <button
          type="button"
          onClick={() => replica.engine.setOnline(!status.online)}
          className={`rounded-lg border px-3 py-1.5 text-xs font-medium ${
            status.online
              ? 'border-zinc-700 bg-zinc-900 text-zinc-200'
              : 'border-amber-500/60 bg-amber-950/40 text-amber-300'
          }`}
        >
          {status.online ? 'Network: ONLINE' : 'Network: PARTITIONED'}
        </button>
        <button
          type="button"
          onClick={syncNow}
          disabled={!status.online}
          className="rounded-lg bg-emerald-600 px-3 py-1.5 text-xs font-medium text-white disabled:opacity-40"
        >
          Sync now
        </button>
      </div>
      {error ? (
        <p className="rounded-lg border border-rose-900 bg-rose-950/40 px-3 py-2 font-mono text-xs text-rose-300">
          {error}
        </p>
      ) : null}
      <ul className="space-y-2">
        {rows.map((row) => (
          <li
            key={row.id}
            className="flex items-center justify-between gap-2 rounded-lg border border-zinc-800 bg-zinc-950/70 px-3 py-2 text-sm"
          >
            <span className={row['done'] === true ? 'text-zinc-500 line-through' : 'text-zinc-200'}>
              {String(row['title'] ?? row.id)}
            </span>
            <span className="flex gap-3">
              <button
                type="button"
                onClick={() => mutate('issues', row.id, { done: row['done'] !== true })}
                className="font-mono text-xs text-sky-400 hover:underline"
              >
                {row['done'] === true ? 'Reopen' : 'Complete'}
              </button>
              <button
                type="button"
                onClick={() => mutate('issues', row.id, null)}
                className="font-mono text-xs text-rose-400 hover:underline"
              >
                Delete
              </button>
            </span>
          </li>
        ))}
      </ul>
    </div>
  );
}

function useAuthorityHealth(): string {
  const [health, setHealth] = useState('checking…');
  useEffect(() => {
    let cancelled = false;
    const check = () => {
      fetch('/healthz')
        .then(async (res) => {
          const body: unknown = await res.json();
          const version =
            typeof body === 'object' && body !== null && 'serverVersion' in body
              ? String(body.serverVersion)
              : '?';
          if (!cancelled)
            setHealth(res.ok ? `authority v${version}` : `authority HTTP ${res.status}`);
        })
        .catch(() => {
          if (!cancelled) setHealth('authority unreachable — run `cargo run -p lumen-sync-server`');
        });
    };
    check();
    const timer = setInterval(check, 2_000);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, []);
  return health;
}

export function App() {
  const [replicas] = useState<readonly Replica[]>(() => [
    createReplica('Replica A', 'console-a'),
    createReplica('Replica B', 'console-b'),
  ]);
  const health = useAuthorityHealth();
  const chartRef = useRef<HTMLDivElement | null>(null);
  const chartApiRef = useRef<{ series: SeriesApi<'line'>; fit: () => void } | null>(null);
  const samplesRef = useRef<LinePoint[]>([]);

  useEffect(() => {
    const el = chartRef.current;
    if (!el) return undefined;
    const chart = createChart(el, { worker: false, theme: 'dark', height: 180 });
    const series = chart.addSeries('line');
    series.setData([...samplesRef.current]);
    chartApiRef.current = { series, fit: () => chart.timeScale().fitContent() };
    return () => {
      chartApiRef.current = null;
      chart.destroy();
    };
  }, []);

  const recordRoundTrip = useCallback((ms: number) => {
    const samples = samplesRef.current;
    const time = Math.max(Date.now(), (samples.at(-1)?.time ?? 0) + 1);
    samples.push({ time, value: Math.round(ms * 10) / 10 });
    if (samples.length > MAX_SAMPLES) samples.splice(0, samples.length - MAX_SAMPLES);
    const api = chartApiRef.current;
    if (!api) return;
    api.series.setData([...samples]);
    api.fit();
  }, []);

  return (
    <div className="mx-auto max-w-6xl space-y-6 p-6">
      <header className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800 pb-4">
        <div>
          <p className="font-mono text-xs uppercase tracking-widest text-sky-400">
            lumen-sync · optimistic mutators &amp; HLC rebase
          </p>
          <h1 className="text-2xl font-semibold tracking-tight">Split-Screen Chaos Playground</h1>
        </div>
        <span className="font-mono text-xs text-zinc-400">{health}</span>
      </header>

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <h2 className="mb-2 text-sm font-medium text-zinc-300">
          Push + pull round trip against lumen-sync-server (ms · @lumen-ticks/core)
        </h2>
        <div ref={chartRef} className="h-[180px] w-full overflow-hidden rounded-lg" />
      </section>

      <div className="grid gap-6 md:grid-cols-2">
        {replicas.map((replica) => (
          <SyncProvider key={replica.engine.clientId} engine={replica.engine}>
            <ReplicaPane replica={replica} onRoundTrip={recordRoundTrip} />
          </SyncProvider>
        ))}
      </div>
    </div>
  );
}
