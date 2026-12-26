import {
  compareHlc,
  type FieldValue,
  type HlcTimestamp,
  MAX_HLC_LOGICAL,
  type PendingMutation,
  type PresenceState,
  type RowFields,
} from '@lumen-sync/core';
import type { PushLimits } from './config.js';
import { EdgeAuthorityError } from './errors.js';

const encoder = new TextEncoder();

export function utf8ByteLength(text: string): number {
  return encoder.encode(text).byteLength;
}

/** Generates 32 lowercase random hex characters, matching Rust `lower(hex(randomblob(16)))`. */
export function generateAuthorityId(): string {
  const bytes = new Uint8Array(16);
  crypto.getRandomValues(bytes);
  let out = '';
  for (const byte of bytes) {
    out += byte.toString(16).padStart(2, '0');
  }
  return out;
}

/** Per-row conflict-resolution clocks persisted next to visible row data. */
export interface RowClocks {
  fields: Record<string, HlcTimestamp>;
  upserted?: HlcTimestamp;
  tombstone?: HlcTimestamp;
}

export interface RowState {
  data: Record<string, FieldValue>;
  clocks: RowClocks;
}

/** The fields a reader sees, or `null` when the row is deleted or was never written. */
export function visibleFields(state: RowState): Record<string, FieldValue> | null {
  return state.clocks.upserted && !isRowDeleted(state) ? state.data : null;
}

function emptyDict<T>(): Record<string, T> {
  return Object.create(null) as Record<string, T>;
}

/**
 * State of a row the authority holds no record of. Once tombstones were purged, an absent row may
 * be one of them, so it behaves as deleted at the purge floor.
 */
export function absentRowState(purgeFloor: HlcTimestamp | null): RowState {
  const clocks: RowClocks = { fields: emptyDict<HlcTimestamp>() };
  if (purgeFloor !== null) {
    clocks.tombstone = purgeFloor;
  }
  return { data: emptyDict<FieldValue>(), clocks };
}

export function isRowDeleted(state: RowState): boolean {
  const { tombstone, upserted } = state.clocks;
  if (!tombstone) return false;
  if (!upserted) return true;
  return compareHlc(upserted, tombstone) < 0;
}

export function rowHlc(state: RowState): HlcTimestamp | null {
  const { upserted, tombstone } = state.clocks;
  if (upserted && tombstone) {
    return compareHlc(upserted, tombstone) >= 0 ? upserted : tombstone;
  }
  return upserted ?? tombstone ?? null;
}

export function applyUpsert(state: RowState, patch: RowFields, hlc: HlcTimestamp): boolean {
  if (state.clocks.tombstone && compareHlc(hlc, state.clocks.tombstone) <= 0) {
    return false;
  }
  let changed = false;
  if (!state.clocks.upserted || compareHlc(hlc, state.clocks.upserted) > 0) {
    state.clocks.upserted = hlc;
    changed = true;
  }
  for (const [field, value] of Object.entries(patch)) {
    const existing = Object.hasOwn(state.clocks.fields, field)
      ? state.clocks.fields[field]
      : undefined;
    if (!existing || compareHlc(hlc, existing) > 0) {
      state.data[field] = value;
      state.clocks.fields[field] = hlc;
      changed = true;
    }
  }
  return changed;
}

export function applyDelete(state: RowState, hlc: HlcTimestamp): boolean {
  if (state.clocks.tombstone && compareHlc(hlc, state.clocks.tombstone) <= 0) {
    return false;
  }
  state.clocks.tombstone = hlc;
  for (const [field, clock] of Object.entries(state.clocks.fields)) {
    if (compareHlc(clock, hlc) <= 0) {
      delete state.clocks.fields[field];
      delete state.data[field];
    }
  }
  return true;
}

/**
 * Advances the authority HLC after observing an untrusted client timestamp, enforcing
 * `maxDriftMs` and the 16-bit logical counter bound.
 */
export function observeRemoteHlc(
  current: HlcTimestamp,
  remote: HlcTimestamp,
  physicalNowMs: number,
  maxDriftMs: number,
): HlcTimestamp {
  if (remote.wallMs > physicalNowMs + maxDriftMs) {
    throw new EdgeAuthorityError(
      422,
      'clock_drift_exceeded',
      `clock drift exceeded maximum (${remote.wallMs - physicalNowMs} ms > ${maxDriftMs} ms)`,
    );
  }
  const nextWall = Math.max(physicalNowMs, current.wallMs, remote.wallMs);
  let nextLogical = 0;
  if (nextWall === current.wallMs && nextWall === remote.wallMs) {
    nextLogical = Math.max(current.logical, remote.logical) + 1;
  } else if (nextWall === current.wallMs) {
    nextLogical = current.logical + 1;
  } else if (nextWall === remote.wallMs) {
    nextLogical = remote.logical + 1;
  }
  if (nextLogical > MAX_HLC_LOGICAL) {
    throw new EdgeAuthorityError(422, 'logical_overflow', 'logical counter overflow on HLC tick');
  }
  return { wallMs: nextWall, logical: nextLogical, nodeId: current.nodeId };
}

function isFieldValue(value: unknown): value is FieldValue {
  return (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean' ||
    (typeof value === 'number' && Number.isFinite(value))
  );
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

/**
 * Validates a push batch before any storage work. Order of checks matches Rust `validate_push`:
 * size limits (`413 limit_exceeded`) are checked before semantic validity (`422 invalid_push`).
 */
export function validatePush(
  clientId: string,
  mutations: readonly PendingMutation[],
  limits: PushLimits,
): void {
  if (clientId.length === 0) {
    throw new EdgeAuthorityError(422, 'invalid_push', 'client_id must not be empty');
  }
  if (utf8ByteLength(clientId) > limits.maxIdentifierBytes) {
    throw new EdgeAuthorityError(
      413,
      'limit_exceeded',
      `client_id is longer than ${limits.maxIdentifierBytes} bytes`,
    );
  }
  if (mutations.length > limits.maxMutations) {
    throw new EdgeAuthorityError(
      413,
      'limit_exceeded',
      `${mutations.length} mutations in one push (max ${limits.maxMutations})`,
    );
  }
  for (const m of mutations) {
    if (
      utf8ByteLength(m.table) > limits.maxIdentifierBytes ||
      utf8ByteLength(m.rowId) > limits.maxIdentifierBytes
    ) {
      throw new EdgeAuthorityError(
        413,
        'limit_exceeded',
        `mutation ${m.mutationId}: table and row_id must be at most ${limits.maxIdentifierBytes} bytes`,
      );
    }
    if (isPlainObject(m.patch)) {
      const entries = Object.entries(m.patch);
      if (entries.length > limits.maxFieldsPerPatch) {
        throw new EdgeAuthorityError(
          413,
          'limit_exceeded',
          `mutation ${m.mutationId}: ${entries.length} fields in one patch (max ${limits.maxFieldsPerPatch})`,
        );
      }
      for (const [name, value] of entries) {
        if (utf8ByteLength(name) > limits.maxIdentifierBytes) {
          throw new EdgeAuthorityError(
            413,
            'limit_exceeded',
            `mutation ${m.mutationId}: field names must be at most ${limits.maxIdentifierBytes} bytes`,
          );
        }
        if (typeof value === 'string' && utf8ByteLength(value) > limits.maxValueBytes) {
          throw new EdgeAuthorityError(
            413,
            'limit_exceeded',
            `mutation ${m.mutationId}: field \`${name}\` is longer than ${limits.maxValueBytes} bytes`,
          );
        }
      }
    }
  }
  for (const m of mutations) {
    if (m.clientId !== clientId) {
      throw new EdgeAuthorityError(
        422,
        'invalid_push',
        `mutation ${m.mutationId}: client_id does not match the push frame`,
      );
    }
    if (!Number.isSafeInteger(m.mutationId) || m.mutationId < 1) {
      throw new EdgeAuthorityError(
        422,
        'invalid_push',
        `mutation ${m.mutationId}: mutation_id must start at 1`,
      );
    }
    if (m.table.length === 0 || m.rowId.length === 0) {
      throw new EdgeAuthorityError(
        422,
        'invalid_push',
        `mutation ${m.mutationId}: table and row_id must not be empty`,
      );
    }
    if (m.patch !== null) {
      if (!isPlainObject(m.patch)) {
        throw new EdgeAuthorityError(
          422,
          'invalid_push',
          `mutation ${m.mutationId}: patch must be a JSON object or null`,
        );
      }
      for (const value of Object.values(m.patch)) {
        if (!isFieldValue(value)) {
          throw new EdgeAuthorityError(
            422,
            'invalid_push',
            `mutation ${m.mutationId}: patch values must be string, number, boolean, or null`,
          );
        }
      }
    }
  }
}

export function validatePresence(state: PresenceState, maxIdentifierBytes: number): void {
  if (state.room.length === 0 || state.clientId.length === 0) {
    throw new EdgeAuthorityError(
      422,
      'invalid_presence',
      'presence room and clientId must not be empty',
    );
  }
  const fields = [state.room, state.clientId];
  if (state.selectionId !== null) fields.push(state.selectionId);
  if (fields.some((field) => utf8ByteLength(field) > maxIdentifierBytes)) {
    throw new EdgeAuthorityError(
      413,
      'limit_exceeded',
      `presence identifiers must be at most ${maxIdentifierBytes} bytes`,
    );
  }
}

function parseHlcValue(value: unknown, where: string): HlcTimestamp {
  if (!isPlainObject(value)) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${where}: HLC is not an object`);
  }
  const { wallMs, logical, nodeId } = value;
  if (
    typeof wallMs !== 'number' ||
    !Number.isSafeInteger(wallMs) ||
    wallMs < 0 ||
    typeof logical !== 'number' ||
    !Number.isSafeInteger(logical) ||
    logical < 0 ||
    logical > MAX_HLC_LOGICAL ||
    typeof nodeId !== 'number' ||
    !Number.isSafeInteger(nodeId) ||
    nodeId < 0
  ) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${where}: invalid HLC fields`);
  }
  return { wallMs, logical, nodeId };
}

export function parseStoredHlc(table: string, rowId: string, json: string): HlcTimestamp {
  let parsed: unknown;
  try {
    parsed = JSON.parse(json);
  } catch (error: unknown) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId}: ${String(error)}`);
  }
  return parseHlcValue(parsed, `${table}/${rowId}`);
}

export function parseRowData(
  table: string,
  rowId: string,
  json: string,
): Record<string, FieldValue> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(json);
  } catch (error: unknown) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId}: ${String(error)}`);
  }
  if (!isPlainObject(parsed)) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId} data is not an object`);
  }
  const data = emptyDict<FieldValue>();
  for (const [key, value] of Object.entries(parsed)) {
    if (!isFieldValue(value)) {
      throw new EdgeAuthorityError(
        500,
        'corrupt_row',
        `${table}/${rowId}: field \`${key}\` has non-scalar value`,
      );
    }
    data[key] = value;
  }
  return data;
}

export function parseRowClocks(table: string, rowId: string, json: string): RowClocks {
  let parsed: unknown;
  try {
    parsed = JSON.parse(json);
  } catch (error: unknown) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId}: ${String(error)}`);
  }
  if (!isPlainObject(parsed)) {
    throw new EdgeAuthorityError(500, 'corrupt_row', `${table}/${rowId}: clocks is not an object`);
  }
  const fields = emptyDict<HlcTimestamp>();
  if (parsed['fields'] !== undefined) {
    if (!isPlainObject(parsed['fields'])) {
      throw new EdgeAuthorityError(
        500,
        'corrupt_row',
        `${table}/${rowId}: clocks.fields is not an object`,
      );
    }
    for (const [key, hlc] of Object.entries(parsed['fields'])) {
      fields[key] = parseHlcValue(hlc, `${table}/${rowId}.fields.${key}`);
    }
  }
  const clocks: RowClocks = { fields };
  if (parsed['upserted'] !== undefined) {
    clocks.upserted = parseHlcValue(parsed['upserted'], `${table}/${rowId}.upserted`);
  }
  if (parsed['tombstone'] !== undefined) {
    clocks.tombstone = parseHlcValue(parsed['tombstone'], `${table}/${rowId}.tombstone`);
  }
  return clocks;
}

export function serializeRowClocks(clocks: RowClocks): string {
  const out: Record<string, unknown> = {};
  if (Object.keys(clocks.fields).length > 0) {
    out['fields'] = clocks.fields;
  }
  if (clocks.upserted !== undefined) {
    out['upserted'] = clocks.upserted;
  }
  if (clocks.tombstone !== undefined) {
    out['tombstone'] = clocks.tombstone;
  }
  return JSON.stringify(out);
}
