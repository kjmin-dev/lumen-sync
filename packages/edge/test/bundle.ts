import { fileURLToPath } from 'node:url';
import { build } from 'esbuild';
import { Log, LogLevel, Miniflare, type MiniflareOptions } from 'miniflare';

const defaultEntryPoint = fileURLToPath(new URL('../src/entrypoint.ts', import.meta.url));
const cachedScripts = new Map<string, Promise<string>>();

/**
 * Bundles `@lumen-sync/edge` into a self-contained ESM Worker script suitable for `workerd` /
 * Miniflare (externalizing `cloudflare:workers`, exactly as `wrangler deploy` does).
 */
export function getEdgeWorkerScript(entryPoint = defaultEntryPoint): Promise<string> {
  let script = cachedScripts.get(entryPoint);
  if (!script) {
    script = build({
      entryPoints: [entryPoint],
      bundle: true,
      format: 'esm',
      platform: 'neutral',
      mainFields: ['module', 'main'],
      conditions: ['workerd', 'worker', 'browser', 'import'],
      external: ['cloudflare:workers'],
      write: false,
      target: 'es2024',
    }).then((result) => {
      const output = result.outputFiles[0];
      if (!output) throw new Error('esbuild produced no output for @lumen-sync/edge');
      return output.text;
    });
    cachedScripts.set(entryPoint, script);
  }
  return script;
}

export interface StartEdgeOptions {
  /** Worker module exporting `EdgeSyncCoordinator`. Defaults to the package's own entrypoint. */
  readonly entryPoint?: string;
  /** Enable Durable Object SQLite coordinator (`SYNC_COORDINATOR`). Defaults to `true`. */
  readonly durableObject?: boolean;
  /** Enable Cloudflare D1 database binding (`DB`). Defaults to `false`. */
  readonly d1?: boolean;
  /** Worker environment variables (`LUMEN_SYNC_*`). */
  readonly bindings?: Readonly<Record<string, string>>;
}

export interface RunningEdgeHost {
  readonly mf: Miniflare;
  readonly url: string;
  readonly stop: () => Promise<void>;
}

type WorkerEnv = NonNullable<MiniflareOptions['workers'][number]['config']['env']>;

/** Spawns a local `workerd` instance (via Miniflare) running `@lumen-sync/edge` on a free port. */
export async function startEdgeMiniflare(options: StartEdgeOptions = {}): Promise<RunningEdgeHost> {
  const script = await getEdgeWorkerScript(options.entryPoint);
  const useDo = options.durableObject ?? true;
  const env: WorkerEnv = {};
  if (useDo) {
    env['SYNC_COORDINATOR'] = {
      type: 'durable-object',
      worker: 'lumen-sync-edge',
      exportName: 'EdgeSyncCoordinator',
    };
  }
  if (options.d1) {
    env['DB'] = { type: 'd1', id: 'lumen-sync-d1' };
  }
  if (options.bindings) {
    for (const [key, value] of Object.entries(options.bindings)) {
      env[key] = { type: 'text', value };
    }
  }

  const mf = new Miniflare({
    host: '127.0.0.1',
    port: 0,
    log: new Log(LogLevel.ERROR),
    workers: [
      {
        config: {
          name: 'lumen-sync-edge',
          compatibilityDate: '2026-12-01',
          manifest: {
            mainModule: 'index.js',
            modules: {
              'index.js': { type: 'esm', contents: script },
            },
          },
          ...(useDo
            ? {
                exports: {
                  EdgeSyncCoordinator: {
                    type: 'durable-object',
                    storage: 'sqlite',
                  },
                },
              }
            : {}),
          env,
        },
      },
    ],
  });
  const readyUrl = await mf.ready;
  return {
    mf,
    url: readyUrl.toString().replace(/\/+$/, ''),
    stop: () => mf.dispose(),
  };
}
