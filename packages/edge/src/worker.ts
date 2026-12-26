import { decodeFrame, encodeFrame, type SyncFrame } from '@lumen-sync/core';
import {
  applyCorsHeaders,
  authorized,
  corsAllowOrigin,
  type EdgeConfig,
  type EdgeEnv,
  guardOrigin,
  handlePreflight,
  readBinaryRequestBody,
  resolveConfig,
  unauthorizedError,
} from './config.js';
import { D1Authority } from './d1.js';
import {
  binaryResponse,
  EdgeAuthorityError,
  jsonResponse,
  toEdgeError,
  toErrorResponse,
  unexpectedFrameError,
} from './errors.js';
import { validatePresence } from './lww.js';
import { ANONYMOUS, type Principal, type SyncPolicy } from './policy.js';

export interface EdgeHandlerOptions {
  /**
   * Maps an incoming request to the Durable Object instance name. Defaults to `'default'` so all
   * clients share one coordinator at `/healthz`, `/v1/sync`, and `/v1/ws` (matching
   * `lumen-sync-server`). Override to shard per tenant, workspace, or document.
   */
  readonly resolveCoordinatorName?: (request: Request, env: EdgeEnv) => string;
}

export interface D1HandlerOptions {
  readonly config?: Partial<EdgeConfig>;
  /** Mutator hooks and row-level authorization (`docs/design.md` §8). */
  readonly policy?: SyncPolicy;
  /**
   * Establishes who a request speaks for; `null` answers 401. Replaces the shared
   * `LUMEN_SYNC_AUTH_TOKEN` check. Verify a signed token: see `bearerToken`.
   */
  readonly authenticate?: (
    request: Request,
    env: EdgeEnv,
  ) => Principal | null | Promise<Principal | null>;
}

/**
 * Cloudflare Worker `fetch` handler routing `/healthz`, `/v1/sync`, and `/v1/ws` to a named
 * `EdgeSyncCoordinator` Durable Object.
 */
export function createEdgeHandler(options: EdgeHandlerOptions = {}): ExportedHandler<EdgeEnv> {
  return {
    async fetch(request: Request, env: EdgeEnv): Promise<Response> {
      const ns = env.SYNC_COORDINATOR;
      if (!ns) {
        return toErrorResponse(
          new EdgeAuthorityError(
            500,
            'internal',
            'missing SYNC_COORDINATOR Durable Object binding',
          ),
        );
      }
      const name = options.resolveCoordinatorName?.(request, env) ?? 'default';
      const stub = ns.get(ns.idFromName(name));
      return stub.fetch(request);
    },
  };
}

/**
 * Stateless Cloudflare Worker `fetch` handler serving `GET /healthz` and `POST /v1/sync` directly
 * against a Cloudflare D1 database (`env.DB`).
 */
export function createD1Handler(options: D1HandlerOptions = {}): ExportedHandler<EdgeEnv> {
  return {
    async fetch(request: Request, env: EdgeEnv): Promise<Response> {
      const config = resolveConfig(env, options.config);
      const corsOrigin = corsAllowOrigin(request.headers, config);
      let response: Response;
      try {
        response = await routeD1(request, env, config, options);
      } catch (error: unknown) {
        response = toErrorResponse(toEdgeError(error));
      }
      return applyCorsHeaders(response, corsOrigin);
    },
  };
}

async function routeD1(
  request: Request,
  env: EdgeEnv,
  config: EdgeConfig,
  options: D1HandlerOptions,
): Promise<Response> {
  const db = env.DB;
  if (!db) {
    throw new EdgeAuthorityError(500, 'internal', 'missing DB D1 binding');
  }
  const authority = new D1Authority(db, {
    nodeId: config.nodeId,
    maxDriftMs: config.maxDriftMs,
    maxPullRecords: config.maxPullRecords,
    maxPullBytes: config.maxPullBytes,
    limits: config.limits,
    policy: options.policy ?? null,
  });

  const { pathname } = new URL(request.url);
  const method = request.method.toUpperCase();

  if (method === 'GET' && pathname === '/healthz') {
    const [serverVersion, authorityId] = await Promise.all([
      authority.currentVersion(),
      authority.authorityId(),
    ]);
    return jsonResponse(200, { ok: true, serverVersion, authorityId });
  }

  if (method === 'OPTIONS' && pathname === '/v1/sync') {
    return handlePreflight(request, config);
  }

  if (pathname === '/v1/sync') {
    guardOrigin(request, config);
    const principal = options.authenticate
      ? await options.authenticate(request, env)
      : authorized(request.headers, config)
        ? ANONYMOUS
        : null;
    if (principal === null) throw unauthorizedError();
    if (method !== 'POST') {
      throw new EdgeAuthorityError(405, 'method_not_allowed', 'use POST /v1/sync');
    }
    const bytes = await readBinaryRequestBody(request, config.maxBodyBytes);
    const frame = decodeFrame(bytes);
    const reply = await exchangeD1Frame(frame, authority, config, principal);
    return binaryResponse(encodeFrame(reply), request.headers);
  }

  if (pathname === '/v1/ws') {
    throw new EdgeAuthorityError(
      400,
      'not_websocket',
      'WebSocket sessions require the EdgeSyncCoordinator Durable Object host',
    );
  }

  throw new EdgeAuthorityError(404, 'not_found', 'no such route');
}

async function exchangeD1Frame(
  frame: SyncFrame,
  authority: D1Authority,
  config: EdgeConfig,
  principal: Principal,
): Promise<SyncFrame> {
  switch (frame.kind) {
    case 'push': {
      const receipt = await authority.push(
        frame.clientId,
        frame.mutations,
        frame.authorityId,
        Date.now(),
        principal,
      );
      return { kind: 'pushAck', receipt };
    }
    case 'pullRequest': {
      const page = await authority.pull(frame.clientId, frame.sinceVersion, frame.shape, principal);
      return {
        kind: 'pullDelta',
        serverVersion: page.serverVersion,
        lastMutationId: page.lastMutationId,
        records: page.records,
        hasMore: page.hasMore ?? false,
        authorityId: page.authorityId ?? (await authority.authorityId()),
        compactedThrough: page.compactedThrough ?? 0,
        viewId: page.viewId ?? '',
        clock: page.clock,
      };
    }
    case 'ping':
      return { kind: 'pong', sentAtMs: frame.sentAtMs };
    case 'presence': {
      validatePresence(frame.state, config.limits.maxIdentifierBytes);
      return { kind: 'presence', state: frame.state };
    }
    case 'pushAck':
    case 'pullDelta':
    case 'pong':
    case 'error':
      throw unexpectedFrameError(frame.kind);
  }
}

const doHandler = createEdgeHandler();
const d1Handler = createD1Handler();

/**
 * Default Cloudflare Worker entrypoint. Routes to `SYNC_COORDINATOR` (Durable Object SQLite) when
 * bound, or falls back to `DB` (Cloudflare D1) for stateless HTTP sync deployments.
 */
export const defaultWorker: ExportedHandler<EdgeEnv> = {
  fetch(
    request: Request<unknown, IncomingRequestCfProperties>,
    env: EdgeEnv,
    ctx: ExecutionContext,
  ): Response | Promise<Response> {
    if (env.SYNC_COORDINATOR && doHandler.fetch) {
      return doHandler.fetch(request, env, ctx);
    }
    if (env.DB && d1Handler.fetch) {
      return d1Handler.fetch(request, env, ctx);
    }
    return toErrorResponse(
      new EdgeAuthorityError(
        500,
        'internal',
        'configure either a SYNC_COORDINATOR Durable Object binding or a DB D1 binding',
      ),
    );
  },
};
