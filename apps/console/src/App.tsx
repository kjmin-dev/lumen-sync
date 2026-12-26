import { SyncProvider, useConnection, useMutate, useQuery, useSyncStatus } from '@lumen-sync/react';
import { createChart, type LinePoint, type SeriesApi } from '@lumen-ticks/core';
import { useEffect, useRef, useState } from 'react';
import { type Replica, resetReplicas } from './replicas.js';

const PRESENCE_ROOM = 'issues';
const MAX_SAMPLES = 300;

const CONNECTION_STYLE: Readonly<Record<string, string>> = {
  open: 'border-emerald-700/60 bg-emerald-950/40 text-emerald-300',
  connecting: 'border-sky-700/60 bg-sky-950/40 text-sky-300',
  backoff: 'border-amber-600/60 bg-amber-950/40 text-amber-300',
  offline: 'border-amber-600/60 bg-amber-950/40 text-amber-300',
  failed: 'border-rose-700/60 bg-rose-950/40 text-rose-300',
  stopped: 'border-zinc-700 bg-zinc-900 text-zinc-400',
};

function ReplicaPane({
  replica,
  labelOf,
}: {
  readonly replica: Replica;
  readonly labelOf: (clientId: string) => string;
}) {
  const rows = useQuery('issues');
  const mutate = useMutate();
  const status = useSyncStatus();
  const connection = useConnection(replica.client);
  // Re-rendered by every pong and presence frame (see `useConnection`), so expiry shows up
  // within a heartbeat.
  const peers = replica.client.activePeers();
  const watchers = new Map<string, string[]>();
  for (const peer of peers) {
    if (peer.selectionId === null) continue;
    watchers.set(peer.selectionId, [
      ...(watchers.get(peer.selectionId) ?? []),
      labelOf(peer.clientId),
    ]);
  }
  const point = (selectionId: string | null) =>
    replica.client.sendPresence({ room: PRESENCE_ROOM, cursorX: 0, cursorY: 0, selectionId });

  return (
    <div className="space-y-3 rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
      <div className="flex items-center justify-between gap-2 border-b border-zinc-800 pb-2">
        <div>
          <h3 className="font-medium" style={{ color: replica.color }}>
            {replica.label}
          </h3>
          <p className="font-mono text-[10px] text-zinc-500">{replica.engine.clientId}</p>
          <p className="font-mono text-[10px] text-zinc-500">
            {(status.storageError && `not saved: ${status.storageError}`) ??
              replica.storageNote ??
              `OPFS · ${replica.restored ? 'restored' : 'new'} · authority ${
                replica.engine.authorityId?.slice(0, 8) ?? '—'
              }`}
          </p>
        </div>
        <div className="flex flex-col items-end gap-1">
          <span
            className={`rounded-md border px-2 py-0.5 font-mono text-[11px] ${CONNECTION_STYLE[connection.connection] ?? ''}`}
          >
            {connection.connection}
            {connection.rttMs === null ? '' : ` · ${connection.rttMs} ms`}
          </span>
          <span className="font-mono text-xs text-zinc-400">
            v{status.serverVersion} · pending {status.pendingCount} · sessions {connection.sessions}
          </span>
          {status.resyncing ? (
            <span className="rounded-md border border-violet-700/60 bg-violet-950/40 px-2 py-0.5 font-mono text-[11px] text-violet-300">
              resyncing: {status.resyncing === 'authority' ? 'new authority' : 'compacted'}
            </span>
          ) : null}
        </div>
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
          onClick={() => replica.client.reconnect()}
          disabled={connection.connection !== 'open'}
          className="rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 disabled:opacity-40"
        >
          Drop socket
        </button>
      </div>
      {connection.lastError && connection.connection !== 'open' ? (
        <p className="rounded-lg border border-rose-900 bg-rose-950/40 px-3 py-2 font-mono text-xs text-rose-300">
          {connection.lastError.code}: {connection.lastError.message}
        </p>
      ) : null}
      <ul className="space-y-2" onMouseLeave={() => point(null)}>
        {rows.map((row) => {
          const watching = watchers.get(row.id);
          return (
            <li
              key={row.id}
              onMouseEnter={() => point(row.id)}
              className={`flex items-center justify-between gap-2 rounded-lg border px-3 py-2 text-sm ${
                watching
                  ? 'border-violet-500/60 bg-violet-950/30'
                  : 'border-zinc-800 bg-zinc-950/70'
              }`}
            >
              <span
                className={row['done'] === true ? 'text-zinc-500 line-through' : 'text-zinc-200'}
              >
                {String(row['title'] ?? row.id)}
              </span>
              <span className="flex items-center gap-3">
                {watching ? (
                  <span className="font-mono text-[10px] text-violet-300">
                    ◉ {watching.join(', ')}
                  </span>
                ) : null}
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
          );
        })}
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

/** Charts each replica's ping round trip as its heartbeat pongs arrive. */
function useRoundTripChart(replicas: readonly Replica[]) {
  const chartRef = useRef<HTMLDivElement | null>(null);
  useEffect(() => {
    const el = chartRef.current;
    if (!el) return undefined;
    const chart = createChart(el, { worker: false, theme: 'dark', height: 180 });
    const unsubscribers = replicas.map((replica) => {
      const series: SeriesApi<'line'> = chart.addSeries('line', { color: replica.color });
      const samples: LinePoint[] = [];
      let lastPong: number | null = null;
      return replica.client.subscribe(() => {
        const { rttMs, rttAtMs } = replica.client.getSnapshot();
        if (rttMs === null || rttAtMs === null || rttAtMs === lastPong) return;
        lastPong = rttAtMs;
        const time = Math.max(rttAtMs, (samples.at(-1)?.time ?? 0) + 1);
        samples.push({ time, value: rttMs });
        if (samples.length > MAX_SAMPLES) samples.splice(0, samples.length - MAX_SAMPLES);
        series.setData([...samples]);
        chart.timeScale().fitContent();
      });
    });
    return () => {
      for (const unsubscribe of unsubscribers) unsubscribe();
      chart.destroy();
    };
  }, [replicas]);
  return chartRef;
}

export function App({ replicas }: { readonly replicas: readonly Replica[] }) {
  const [resetting, setResetting] = useState(false);
  const health = useAuthorityHealth();
  const chartRef = useRoundTripChart(replicas);

  useEffect(() => {
    for (const replica of replicas) {
      // Announcing presence joins the room, so this replica also receives its peers' presence.
      replica.client.sendPresence({
        room: PRESENCE_ROOM,
        cursorX: 0,
        cursorY: 0,
        selectionId: null,
      });
      replica.client.start();
    }
    return () => {
      for (const replica of replicas) replica.client.stop();
    };
  }, [replicas]);

  const labelOf = (clientId: string) =>
    replicas.find((r) => r.engine.clientId === clientId)?.label ?? clientId;

  return (
    <div className="mx-auto max-w-6xl space-y-6 p-6">
      <header className="flex flex-wrap items-center justify-between gap-4 border-b border-zinc-800 pb-4">
        <div>
          <p className="font-mono text-xs uppercase tracking-widest text-sky-400">
            lumen-sync · optimistic mutators, HLC rebase &amp; live WebSocket deltas
          </p>
          <h1 className="text-2xl font-semibold tracking-tight">Split-Screen Chaos Playground</h1>
        </div>
        <div className="flex items-center gap-3">
          <span className="font-mono text-xs text-zinc-400">{health}</span>
          <button
            type="button"
            disabled={resetting}
            onClick={() => {
              setResetting(true);
              void resetReplicas(replicas);
            }}
            className="rounded-lg border border-zinc-700 bg-zinc-900 px-3 py-1.5 text-xs font-medium text-zinc-200 hover:border-rose-700 disabled:opacity-40"
          >
            Reset local data
          </button>
        </div>
      </header>

      <section className="rounded-xl border border-zinc-800 bg-zinc-900/60 p-4">
        <h2 className="mb-2 text-sm font-medium text-zinc-300">
          WebSocket ping round trip per replica (ms · @lumen-ticks/core)
        </h2>
        <div ref={chartRef} className="h-[180px] w-full overflow-hidden rounded-lg" />
        <p className="mt-2 text-xs text-zinc-500">
          Hover a row to share your selection with the other replica (presence). Partition a replica
          to queue writes offline, then reload the page: both replicas come back from OPFS with
          their queued writes, which sync as soon as the reloaded page connects.
        </p>
      </section>

      <div className="grid gap-6 md:grid-cols-2">
        {replicas.map((replica) => (
          <SyncProvider key={replica.engine.clientId} engine={replica.engine}>
            <ReplicaPane replica={replica} labelOf={labelOf} />
          </SyncProvider>
        ))}
      </div>
    </div>
  );
}
