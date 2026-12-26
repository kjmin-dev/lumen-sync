import type { SyncFrame } from '@lumen-sync/core';

/**
 * Rejection with a stable machine-readable `code`, rendered as JSON `{ code, message }` over HTTP
 * and as an `error` frame over WebSocket. Status codes and error codes match `lumen-sync-server`
 * (`docs/design.md` §4).
 */
export class EdgeAuthorityError extends Error {
  override readonly name = 'EdgeAuthorityError';
  readonly status: number;
  readonly code: string;

  constructor(status: number, code: string, message: string) {
    super(message);
    this.status = status;
    this.code = code;
  }

  /** Whether the rejection is caused by the request (4xx) rather than an authority failure (5xx). */
  isClientError(): boolean {
    return this.status >= 400 && this.status < 500;
  }

  toErrorFrame(): SyncFrame {
    return { kind: 'error', code: this.code, message: this.message };
  }
}

export function unexpectedFrameError(kind: string): EdgeAuthorityError {
  return new EdgeAuthorityError(400, 'unexpected_frame', `\`${kind}\` is a server-to-client frame`);
}

export function toEdgeError(error: unknown): EdgeAuthorityError {
  if (error instanceof EdgeAuthorityError) return error;
  if (error instanceof Error) {
    if (error.name === 'FrameDecodeError') {
      return new EdgeAuthorityError(400, 'invalid_frame', error.message);
    }
    return new EdgeAuthorityError(500, 'storage', error.message);
  }
  return new EdgeAuthorityError(500, 'internal', String(error));
}

export function toErrorResponse(err: EdgeAuthorityError): Response {
  const headers = new Headers({ 'content-type': 'application/json' });
  if (err.status === 401) {
    headers.set('www-authenticate', 'Bearer');
  }
  return new Response(JSON.stringify({ code: err.code, message: err.message }), {
    status: err.status,
    headers,
  });
}

export function jsonResponse(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { 'content-type': 'application/json' },
  });
}

/** Replies below this are sent as they are: they fit one packet either way. */
const MIN_COMPRESSED_BYTES = 1_024;

function acceptsGzip(headers: Headers): boolean {
  return (headers.get('accept-encoding') ?? '').split(',').some((coding) => {
    const [name = '', ...parameters] = coding.split(';').map((part) => part.trim().toLowerCase());
    return name === 'gzip' && !parameters.some((p) => /^q=0(\.0*)?$/.test(p));
  });
}

/**
 * Answers `requestHeaders`' request with a frame, gzipped if it is large enough to gain from it.
 * The runtime compresses a body that is labelled so. Cloudflare does not do it on its own for
 * `application/octet-stream`.
 */
export function binaryResponse(bytes: Uint8Array<ArrayBuffer>, requestHeaders: Headers): Response {
  const headers = new Headers({
    'content-type': 'application/octet-stream',
    vary: 'Accept-Encoding',
  });
  if (bytes.byteLength >= MIN_COMPRESSED_BYTES && acceptsGzip(requestHeaders)) {
    headers.set('content-encoding', 'gzip');
  }
  return new Response(bytes, { status: 200, headers });
}
