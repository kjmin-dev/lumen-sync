import type { AuthoritativeDelta, FieldValue, PendingMutation, RowFields } from './engine.js';
import type { HlcTimestamp } from './hlc.js';

/**
 * TypeScript side of the `LS` frame envelope defined in `docs/design.md` §4 and implemented by
 * `lumen_sync_core::SyncFrame`. Payloads are UTF-8 JSON with camelCase keys.
 */
export const FRAME_MAGIC = [0x4c, 0x53] as const;
export const FRAME_VERSION = 1;
export const FRAME_HEADER_LEN = 8;

export interface PushReceipt {
  readonly serverVersion: number;
  readonly lastMutationId: number;
  readonly appliedCount: number;
  readonly deduplicatedCount: number;
}

export interface PresenceState {
  readonly room: string;
  readonly clientId: string;
  readonly cursorX: number;
  readonly cursorY: number;
  readonly selectionId: string | null;
}

export type SyncFrame =
  | {
      readonly kind: 'push';
      readonly clientId: string;
      readonly mutations: readonly PendingMutation[];
      /**
       * Authority the replica's base and mutation ids belong to (from its last `pullDelta`);
       * `null` before the first pull. Another authority rejects the push with
       * `authority_mismatch` before touching storage.
       */
      readonly authorityId: string | null;
    }
  | { readonly kind: 'pushAck'; readonly receipt: PushReceipt }
  | { readonly kind: 'pullRequest'; readonly sinceVersion: number; readonly clientId: string }
  | {
      readonly kind: 'pullDelta';
      readonly serverVersion: number;
      readonly lastMutationId: number;
      readonly records: readonly AuthoritativeDelta[];
      /** More pages follow; keep pulling from `serverVersion` (see `docs/design.md` §6). */
      readonly hasMore: boolean;
      /** Identity of the authority database; a change means the replica must resynchronize. */
      readonly authorityId: string;
      /** Tombstones at or below this version may have been purged (`docs/design.md` §5). */
      readonly compactedThrough: number;
    }
  | { readonly kind: 'presence'; readonly state: PresenceState }
  | { readonly kind: 'ping'; readonly sentAtMs: number }
  | { readonly kind: 'pong'; readonly sentAtMs: number }
  /** Rejection on streaming transports; `code` matches the HTTP binding's error codes. */
  | { readonly kind: 'error'; readonly code: string; readonly message: string };

export type SyncFrameKind = SyncFrame['kind'];

export const FRAME_TAGS: { readonly [K in SyncFrameKind]: number } = {
  push: 1,
  pushAck: 2,
  pullRequest: 3,
  pullDelta: 4,
  presence: 5,
  ping: 6,
  pong: 7,
  error: 8,
};

export class FrameDecodeError extends Error {
  override readonly name = 'FrameDecodeError';
}

const encoder = new TextEncoder();
const decoder = new TextDecoder('utf-8', { fatal: true });

export function encodeFrame(frame: SyncFrame): Uint8Array<ArrayBuffer> {
  const body = encoder.encode(JSON.stringify(frame));
  const out = new Uint8Array(FRAME_HEADER_LEN + body.length);
  out[0] = FRAME_MAGIC[0];
  out[1] = FRAME_MAGIC[1];
  out[2] = FRAME_VERSION;
  out[3] = FRAME_TAGS[frame.kind];
  new DataView(out.buffer).setUint32(4, body.length, false);
  out.set(body, FRAME_HEADER_LEN);
  return out;
}

export function decodeFrame(bytes: Uint8Array): SyncFrame {
  if (bytes.length < FRAME_HEADER_LEN) {
    throw new FrameDecodeError('frame shorter than 8-byte header');
  }
  if (bytes[0] !== FRAME_MAGIC[0] || bytes[1] !== FRAME_MAGIC[1]) {
    throw new FrameDecodeError('magic mismatch');
  }
  if (bytes[2] !== FRAME_VERSION) {
    throw new FrameDecodeError('unsupported frame version');
  }
  const length = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength).getUint32(4, false);
  if (bytes.length !== FRAME_HEADER_LEN + length) {
    throw new FrameDecodeError('payload length mismatch');
  }
  let json: unknown;
  try {
    json = JSON.parse(decoder.decode(bytes.subarray(FRAME_HEADER_LEN)));
  } catch (cause) {
    throw new FrameDecodeError('payload is not UTF-8 JSON', { cause });
  }
  const frame = parseFrame(json);
  if (FRAME_TAGS[frame.kind] !== bytes[3]) {
    throw new FrameDecodeError('frame tag mismatch');
  }
  return frame;
}

type Json = Readonly<Record<string, unknown>>;

function isObject(value: unknown): value is Json {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function expectObject(value: unknown, path: string): Json {
  if (!isObject(value)) throw new FrameDecodeError(`${path} must be an object`);
  return value;
}

function str(obj: Json, key: string, path: string): string {
  const value = obj[key];
  if (typeof value !== 'string') throw new FrameDecodeError(`${path}.${key} must be a string`);
  return value;
}

function uint(obj: Json, key: string, path: string, max = Number.MAX_SAFE_INTEGER): number {
  const value = obj[key];
  if (typeof value !== 'number' || !Number.isSafeInteger(value) || value < 0 || value > max) {
    throw new FrameDecodeError(`${path}.${key} must be an integer in [0, ${max}]`);
  }
  return value;
}

function int32(obj: Json, key: string, path: string): number {
  const value = obj[key];
  if (typeof value !== 'number' || !Number.isInteger(value) || value !== (value | 0)) {
    throw new FrameDecodeError(`${path}.${key} must be a 32-bit integer`);
  }
  return value;
}

function bool(obj: Json, key: string, path: string): boolean {
  const value = obj[key];
  if (typeof value !== 'boolean') throw new FrameDecodeError(`${path}.${key} must be a boolean`);
  return value;
}

function array(obj: Json, key: string, path: string): readonly unknown[] {
  const value = obj[key];
  if (!Array.isArray(value)) throw new FrameDecodeError(`${path}.${key} must be an array`);
  return value;
}

function parseHlc(value: unknown, path: string): HlcTimestamp {
  const obj = expectObject(value, path);
  return {
    wallMs: uint(obj, 'wallMs', path),
    logical: uint(obj, 'logical', path, 0xffff),
    nodeId: uint(obj, 'nodeId', path, 0xffff_ffff),
  };
}

function isFieldValue(value: unknown): value is FieldValue {
  return (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value))
  );
}

function parseRowFields(value: unknown, path: string): RowFields {
  const obj = expectObject(value, path);
  const fields: Record<string, FieldValue> = {};
  for (const [key, field] of Object.entries(obj)) {
    if (!isFieldValue(field)) {
      throw new FrameDecodeError(`${path}.${key} must be a string, number, boolean, or null`);
    }
    fields[key] = field;
  }
  return fields;
}

function parseMutation(value: unknown, path: string): PendingMutation {
  const obj = expectObject(value, path);
  const patch = obj['patch'];
  return {
    clientId: str(obj, 'clientId', path),
    mutationId: uint(obj, 'mutationId', path),
    table: str(obj, 'table', path),
    rowId: str(obj, 'rowId', path),
    hlc: parseHlc(obj['hlc'], `${path}.hlc`),
    patch: patch === null || patch === undefined ? null : parseRowFields(patch, `${path}.patch`),
  };
}

function parseDelta(value: unknown, path: string): AuthoritativeDelta {
  const obj = expectObject(value, path);
  return {
    serverVersion: uint(obj, 'serverVersion', path),
    table: str(obj, 'table', path),
    rowId: str(obj, 'rowId', path),
    hlc: parseHlc(obj['hlc'], `${path}.hlc`),
    deleted: bool(obj, 'deleted', path),
    data: parseRowFields(obj['data'], `${path}.data`),
  };
}

function nullableStr(obj: Json, key: string, path: string): string | null {
  const value = obj[key];
  if (value === null || value === undefined) return null;
  if (typeof value !== 'string') {
    throw new FrameDecodeError(`${path}.${key} must be a string or null`);
  }
  return value;
}

function parseFrame(value: unknown): SyncFrame {
  const obj = expectObject(value, 'frame');
  const kind = obj['kind'];
  switch (kind) {
    case 'push':
      return {
        kind,
        clientId: str(obj, 'clientId', 'frame'),
        mutations: array(obj, 'mutations', 'frame').map((m, i) =>
          parseMutation(m, `frame.mutations[${i}]`),
        ),
        authorityId: nullableStr(obj, 'authorityId', 'frame'),
      };
    case 'pushAck': {
      const receipt = expectObject(obj['receipt'], 'frame.receipt');
      return {
        kind,
        receipt: {
          serverVersion: uint(receipt, 'serverVersion', 'frame.receipt'),
          lastMutationId: uint(receipt, 'lastMutationId', 'frame.receipt'),
          appliedCount: uint(receipt, 'appliedCount', 'frame.receipt'),
          deduplicatedCount: uint(receipt, 'deduplicatedCount', 'frame.receipt'),
        },
      };
    }
    case 'pullRequest':
      return {
        kind,
        sinceVersion: uint(obj, 'sinceVersion', 'frame'),
        clientId: str(obj, 'clientId', 'frame'),
      };
    case 'pullDelta':
      return {
        kind,
        serverVersion: uint(obj, 'serverVersion', 'frame'),
        lastMutationId: uint(obj, 'lastMutationId', 'frame'),
        records: array(obj, 'records', 'frame').map((r, i) => parseDelta(r, `frame.records[${i}]`)),
        hasMore: bool(obj, 'hasMore', 'frame'),
        authorityId: str(obj, 'authorityId', 'frame'),
        compactedThrough: uint(obj, 'compactedThrough', 'frame'),
      };
    case 'presence': {
      const state = expectObject(obj['state'], 'frame.state');
      const selection = state['selectionId'];
      if (selection !== null && selection !== undefined && typeof selection !== 'string') {
        throw new FrameDecodeError('frame.state.selectionId must be a string or null');
      }
      return {
        kind,
        state: {
          room: str(state, 'room', 'frame.state'),
          clientId: str(state, 'clientId', 'frame.state'),
          cursorX: int32(state, 'cursorX', 'frame.state'),
          cursorY: int32(state, 'cursorY', 'frame.state'),
          selectionId: selection ?? null,
        },
      };
    }
    case 'ping':
    case 'pong':
      return { kind, sentAtMs: uint(obj, 'sentAtMs', 'frame') };
    case 'error':
      return { kind, code: str(obj, 'code', 'frame'), message: str(obj, 'message', 'frame') };
    default:
      throw new FrameDecodeError(`unknown frame kind ${JSON.stringify(kind)}`);
  }
}
