import type { D1Database, DurableObjectNamespace } from '@cloudflare/workers-types';
import { WS_BEARER_PREFIX } from '@lumen-sync/core';
import { EdgeAuthorityError } from './errors.js';

const MIN_TOKEN_LEN = 16;
const TOKEN_CHAR_RE = /^[A-Za-z0-9._~-]+$/;
const encoder = new TextEncoder();

/**
 * Upper bounds on what one push may carry. Checked before any storage work so an oversized batch
 * is rejected with `limit_exceeded` without touching SQLite or D1. Matches Rust `PushLimits`.
 */
export interface PushLimits {
  readonly maxMutations: number;
  readonly maxFieldsPerPatch: number;
  readonly maxIdentifierBytes: number;
  readonly maxValueBytes: number;
}

export const DEFAULT_PUSH_LIMITS: PushLimits = {
  maxMutations: 1_000,
  maxFieldsPerPatch: 256,
  maxIdentifierBytes: 256,
  maxValueBytes: 64 * 1024,
};

/**
 * Transport and authority configuration for `@lumen-sync/edge` (`EdgeSyncCoordinator` and
 * `D1Authority`). Defaults match `lumen-sync-server`'s `ServerConfig`.
 */
export interface EdgeConfig {
  readonly nodeId: number;
  readonly maxDriftMs: number;
  readonly maxBodyBytes: number;
  readonly maxPullRecords: number;
  /** Bytes of row data after which a page ends early. One row always fits. */
  readonly maxPullBytes: number;
  readonly maxRoomsPerSession: number;
  readonly maxConnections: number;
  readonly corsOrigins: readonly string[];
  readonly authToken: string | null;
  readonly tombstoneRetentionMs: number | null;
  readonly compactionIntervalMs: number;
  readonly limits: PushLimits;
}

export const DEFAULT_EDGE_CONFIG: EdgeConfig = {
  nodeId: 1,
  maxDriftMs: 60_000,
  maxBodyBytes: 4 * 1024 * 1024,
  maxPullRecords: 1_000,
  maxPullBytes: 1024 * 1024,
  maxRoomsPerSession: 16,
  maxConnections: 1_024,
  corsOrigins: [],
  authToken: null,
  tombstoneRetentionMs: null,
  compactionIntervalMs: 3_600_000,
  limits: DEFAULT_PUSH_LIMITS,
};

/** Cloudflare Worker / Durable Object environment bindings recognized by `@lumen-sync/edge`. */
export interface EdgeEnv {
  readonly SYNC_COORDINATOR?: DurableObjectNamespace;
  readonly DB?: D1Database;
  readonly LUMEN_SYNC_AUTH_TOKEN?: string;
  readonly LUMEN_SYNC_CORS_ORIGINS?: string;
  readonly LUMEN_SYNC_MAX_BODY_BYTES?: string;
  readonly LUMEN_SYNC_MAX_PULL_RECORDS?: string;
  readonly LUMEN_SYNC_MAX_PULL_BYTES?: string;
  readonly LUMEN_SYNC_MAX_PUSH_MUTATIONS?: string;
  readonly LUMEN_SYNC_MAX_DRIFT_MS?: string;
  readonly LUMEN_SYNC_MAX_ROOMS_PER_SESSION?: string;
  readonly LUMEN_SYNC_MAX_CONNECTIONS?: string;
  readonly LUMEN_SYNC_TOMBSTONE_RETENTION_MS?: string;
  readonly LUMEN_SYNC_COMPACTION_INTERVAL_MS?: string;
  readonly LUMEN_SYNC_NODE_ID?: string;
}

function parseNonNegInt(raw: string | undefined, name: string): number | undefined {
  if (raw === undefined || raw.trim() === '') return undefined;
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) {
    throw new RangeError(`${name} must be a non-negative integer, got ${JSON.stringify(raw)}`);
  }
  const value = Number(trimmed);
  if (!Number.isSafeInteger(value)) {
    throw new RangeError(`${name} is out of safe integer range`);
  }
  return value;
}

function parseOrigins(raw: string | undefined): readonly string[] | undefined {
  if (raw === undefined) return undefined;
  const origins = raw
    .split(',')
    .map((item) => item.trim())
    .filter((item) => item.length > 0);
  return origins;
}

export function validateConfig(config: EdgeConfig): void {
  if (!Number.isSafeInteger(config.maxBodyBytes) || config.maxBodyBytes < 1_024) {
    throw new RangeError('maxBodyBytes must be at least 1024');
  }
  if (!Number.isSafeInteger(config.maxPullRecords) || config.maxPullRecords < 1) {
    throw new RangeError('maxPullRecords must be positive');
  }
  if (!Number.isSafeInteger(config.maxPullBytes) || config.maxPullBytes < 1) {
    throw new RangeError('maxPullBytes must be positive');
  }
  if (!Number.isSafeInteger(config.maxConnections) || config.maxConnections < 1) {
    throw new RangeError('maxConnections must be positive');
  }
  if (!Number.isSafeInteger(config.compactionIntervalMs) || config.compactionIntervalMs < 1) {
    throw new RangeError('compactionIntervalMs must be positive');
  }
  if (!Number.isSafeInteger(config.maxRoomsPerSession) || config.maxRoomsPerSession < 1) {
    throw new RangeError('maxRoomsPerSession must be positive');
  }
  if (
    config.tombstoneRetentionMs !== null &&
    (!Number.isSafeInteger(config.tombstoneRetentionMs) || config.tombstoneRetentionMs < 0)
  ) {
    throw new RangeError('tombstoneRetentionMs must be a non-negative integer or null');
  }
  for (const origin of config.corsOrigins) {
    const idx = origin.indexOf('://');
    const scheme = idx > 0 ? origin.slice(0, idx) : '';
    const authority = idx > 0 ? origin.slice(idx + 3) : '';
    const valid =
      (scheme === 'http' || scheme === 'https') && authority.length > 0 && !authority.includes('/');
    if (!valid) {
      throw new RangeError(
        `CORS origin \`${origin}\` must look like \`https://host[:port]\` without a path`,
      );
    }
  }
  if (config.authToken !== null) {
    if (config.authToken.length < MIN_TOKEN_LEN || !TOKEN_CHAR_RE.test(config.authToken)) {
      throw new RangeError(
        `authToken must be at least ${MIN_TOKEN_LEN} characters of [A-Za-z0-9._~-]`,
      );
    }
  }
}

export function resolveConfig(env?: EdgeEnv, overrides?: Partial<EdgeConfig>): EdgeConfig {
  const maxMutations =
    overrides?.limits?.maxMutations ??
    parseNonNegInt(env?.LUMEN_SYNC_MAX_PUSH_MUTATIONS, 'LUMEN_SYNC_MAX_PUSH_MUTATIONS') ??
    DEFAULT_PUSH_LIMITS.maxMutations;
  const envRetention = parseNonNegInt(
    env?.LUMEN_SYNC_TOMBSTONE_RETENTION_MS,
    'LUMEN_SYNC_TOMBSTONE_RETENTION_MS',
  );
  const authToken =
    overrides?.authToken !== undefined
      ? overrides.authToken
      : env?.LUMEN_SYNC_AUTH_TOKEN !== undefined && env.LUMEN_SYNC_AUTH_TOKEN.length > 0
        ? env.LUMEN_SYNC_AUTH_TOKEN
        : null;

  const config: EdgeConfig = {
    nodeId:
      overrides?.nodeId ??
      parseNonNegInt(env?.LUMEN_SYNC_NODE_ID, 'LUMEN_SYNC_NODE_ID') ??
      DEFAULT_EDGE_CONFIG.nodeId,
    maxDriftMs:
      overrides?.maxDriftMs ??
      parseNonNegInt(env?.LUMEN_SYNC_MAX_DRIFT_MS, 'LUMEN_SYNC_MAX_DRIFT_MS') ??
      DEFAULT_EDGE_CONFIG.maxDriftMs,
    maxBodyBytes:
      overrides?.maxBodyBytes ??
      parseNonNegInt(env?.LUMEN_SYNC_MAX_BODY_BYTES, 'LUMEN_SYNC_MAX_BODY_BYTES') ??
      DEFAULT_EDGE_CONFIG.maxBodyBytes,
    maxPullRecords:
      overrides?.maxPullRecords ??
      parseNonNegInt(env?.LUMEN_SYNC_MAX_PULL_RECORDS, 'LUMEN_SYNC_MAX_PULL_RECORDS') ??
      DEFAULT_EDGE_CONFIG.maxPullRecords,
    maxPullBytes:
      overrides?.maxPullBytes ??
      parseNonNegInt(env?.LUMEN_SYNC_MAX_PULL_BYTES, 'LUMEN_SYNC_MAX_PULL_BYTES') ??
      DEFAULT_EDGE_CONFIG.maxPullBytes,
    maxRoomsPerSession:
      overrides?.maxRoomsPerSession ??
      parseNonNegInt(env?.LUMEN_SYNC_MAX_ROOMS_PER_SESSION, 'LUMEN_SYNC_MAX_ROOMS_PER_SESSION') ??
      DEFAULT_EDGE_CONFIG.maxRoomsPerSession,
    maxConnections:
      overrides?.maxConnections ??
      parseNonNegInt(env?.LUMEN_SYNC_MAX_CONNECTIONS, 'LUMEN_SYNC_MAX_CONNECTIONS') ??
      DEFAULT_EDGE_CONFIG.maxConnections,
    corsOrigins:
      overrides?.corsOrigins ??
      parseOrigins(env?.LUMEN_SYNC_CORS_ORIGINS) ??
      DEFAULT_EDGE_CONFIG.corsOrigins,
    authToken,
    tombstoneRetentionMs:
      overrides?.tombstoneRetentionMs !== undefined
        ? overrides.tombstoneRetentionMs
        : (envRetention ?? DEFAULT_EDGE_CONFIG.tombstoneRetentionMs),
    compactionIntervalMs:
      overrides?.compactionIntervalMs ??
      parseNonNegInt(env?.LUMEN_SYNC_COMPACTION_INTERVAL_MS, 'LUMEN_SYNC_COMPACTION_INTERVAL_MS') ??
      DEFAULT_EDGE_CONFIG.compactionIntervalMs,
    limits: {
      maxMutations,
      maxFieldsPerPatch:
        overrides?.limits?.maxFieldsPerPatch ?? DEFAULT_PUSH_LIMITS.maxFieldsPerPatch,
      maxIdentifierBytes:
        overrides?.limits?.maxIdentifierBytes ?? DEFAULT_PUSH_LIMITS.maxIdentifierBytes,
      maxValueBytes: overrides?.limits?.maxValueBytes ?? DEFAULT_PUSH_LIMITS.maxValueBytes,
    },
  };
  validateConfig(config);
  return config;
}

export function offeredProtocols(headers: Headers): string[] {
  const header = headers.get('sec-websocket-protocol');
  if (!header) return [];
  return header
    .split(',')
    .map((part) => part.trim())
    .filter((part) => part.length > 0);
}

/** Compares secrets without early exit on the first differing byte. */
function constantTimeEqual(a: string, b: string): boolean {
  const bytesA = encoder.encode(a);
  const bytesB = encoder.encode(b);
  if (bytesA.length !== bytesB.length) return false;
  let diff = 0;
  for (let i = 0; i < bytesA.length; i += 1) {
    diff |= (bytesA[i] ?? 0) ^ (bytesB[i] ?? 0);
  }
  return diff === 0;
}

export function originAllowed(headers: Headers, config: EdgeConfig, requestUrl?: string): boolean {
  const origin = headers.get('origin');
  if (origin === null) return true;
  if (config.corsOrigins.includes(origin)) return true;
  const idx = origin.indexOf('://');
  if (idx < 0) return false;
  const authority = origin.slice(idx + 3);
  let host = headers.get('host');
  if (!host && requestUrl) {
    try {
      host = new URL(requestUrl).host;
    } catch {
      host = null;
    }
  }
  if (!host) return false;
  return authority.toLowerCase() === host.toLowerCase();
}

export function corsAllowOrigin(headers: Headers, config: EdgeConfig): string | null {
  const origin = headers.get('origin');
  if (origin === null) return null;
  return config.corsOrigins.includes(origin) ? origin : null;
}

export function authorized(headers: Headers, config: EdgeConfig): boolean {
  if (config.authToken === null) return true;
  const authHeader = headers.get('authorization');
  const bearer =
    authHeader !== null && authHeader.startsWith('Bearer ') ? authHeader.slice(7) : null;
  const subprotocol =
    offeredProtocols(headers)
      .find((protocol) => protocol.startsWith(WS_BEARER_PREFIX))
      ?.slice(WS_BEARER_PREFIX.length) ?? null;

  if (bearer !== null && constantTimeEqual(bearer, config.authToken)) return true;
  if (subprotocol !== null && constantTimeEqual(subprotocol, config.authToken)) return true;
  return false;
}

export function unauthorizedError(): EdgeAuthorityError {
  return new EdgeAuthorityError(401, 'unauthorized', 'missing or invalid bearer token');
}

/** The bearer token sent as a header or, on WebSocket upgrades, as a subprotocol. */
export function bearerToken(headers: Headers): string | null {
  const header = headers.get('authorization');
  if (header !== null && header.startsWith('Bearer ')) return header.slice(7);
  const offered = offeredProtocols(headers).find((p) => p.startsWith(WS_BEARER_PREFIX));
  return offered?.slice(WS_BEARER_PREFIX.length) ?? null;
}

export function guardOrigin(request: Request, config: EdgeConfig): void {
  if (!originAllowed(request.headers, config, request.url)) {
    throw new EdgeAuthorityError(
      403,
      'origin_not_allowed',
      'origin is not allowed; add it to LUMEN_SYNC_CORS_ORIGINS',
    );
  }
}

export function guardRequest(request: Request, config: EdgeConfig): void {
  guardOrigin(request, config);
  if (!authorized(request.headers, config)) throw unauthorizedError();
}

export function handlePreflight(request: Request, config: EdgeConfig): Response {
  const origin = corsAllowOrigin(request.headers, config);
  if (origin === null) {
    throw new EdgeAuthorityError(
      403,
      'origin_not_allowed',
      'origin is not allowed; add it to LUMEN_SYNC_CORS_ORIGINS',
    );
  }
  return new Response(null, {
    status: 204,
    headers: {
      'access-control-allow-methods': 'GET, POST, OPTIONS',
      'access-control-allow-headers': 'authorization, content-type',
      'access-control-max-age': '600',
    },
  });
}

export function applyCorsHeaders(response: Response, origin: string | null): Response {
  if (origin === null || response.status === 101) return response;
  const headers = new Headers(response.headers);
  headers.set('access-control-allow-origin', origin);
  headers.append('vary', 'Origin');
  return new Response(response.body, {
    status: response.status,
    statusText: response.statusText,
    headers,
  });
}

/**
 * Validates `Content-Type: application/octet-stream` and reads the body while enforcing
 * `maxBodyBytes` incrementally so oversized payloads fail with `413 payload_too_large` before
 * buffering unbounded data.
 */
export async function readBinaryRequestBody(
  request: Request,
  maxBodyBytes: number,
): Promise<Uint8Array> {
  const contentType = request.headers.get('content-type') ?? '';
  if (!contentType.startsWith('application/octet-stream')) {
    throw new EdgeAuthorityError(
      415,
      'unsupported_media_type',
      'send LS frames as application/octet-stream',
    );
  }
  const tooLarge = () =>
    new EdgeAuthorityError(413, 'payload_too_large', `request body exceeds ${maxBodyBytes} bytes`);

  const declared = request.headers.get('content-length');
  if (declared !== null) {
    const parsed = Number(declared);
    if (Number.isFinite(parsed) && parsed > maxBodyBytes) {
      throw tooLarge();
    }
  }

  if (!request.body) {
    return new Uint8Array(0);
  }
  const reader = request.body.getReader();
  const chunks: Uint8Array[] = [];
  let total = 0;

  const pump = async (): Promise<Uint8Array> => {
    const result = await reader.read();
    if (result.done) {
      const merged = new Uint8Array(total);
      let offset = 0;
      for (const chunk of chunks) {
        merged.set(chunk, offset);
        offset += chunk.byteLength;
      }
      return merged;
    }
    const chunk = result.value;
    total += chunk.byteLength;
    if (total > maxBodyBytes) {
      await reader.cancel().catch(() => undefined);
      throw tooLarge();
    }
    chunks.push(chunk);
    return pump();
  };

  try {
    return await pump();
  } catch (error: unknown) {
    if (error instanceof EdgeAuthorityError) throw error;
    throw new EdgeAuthorityError(400, 'bad_body', 'unreadable body');
  }
}
