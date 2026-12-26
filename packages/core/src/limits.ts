import type { FieldValue, PendingMutation, RowFields } from './engine.js';

/**
 * What one mutation may hold. The first three match the authority's `PushLimits`, which refuses a
 * mutation above them; raise both together.
 */
export interface MutationLimits {
  readonly maxFieldsPerPatch: number;
  /** UTF-8 bytes in the client id, table, row id, and each field name. */
  readonly maxIdentifierBytes: number;
  /** UTF-8 bytes in one string field value. */
  readonly maxValueBytes: number;
  /** JSON bytes of one mutation. Must fit the authority's request size (`--max-body-bytes`). */
  readonly maxMutationBytes: number;
}

export const DEFAULT_MUTATION_LIMITS: MutationLimits = {
  maxFieldsPerPatch: 256,
  maxIdentifierBytes: 256,
  maxValueBytes: 64 * 1024,
  maxMutationBytes: 1024 * 1024,
};

/** UTF-8 length of `text`, without encoding it. */
export function utf8Length(text: string): number {
  let bytes = text.length;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code < 0x80) continue;
    bytes += code < 0x800 ? 1 : 2;
    // A pair is two units and four bytes; a lone half is replaced by a three-byte character.
    if (code >= 0xd800 && code < 0xdc00) {
      const next = text.charCodeAt(i + 1);
      if (next >= 0xdc00 && next < 0xe000) i += 1;
    }
  }
  return bytes;
}

function longerThan(text: string, maxBytes: number): boolean {
  // One UTF-16 unit takes at most three bytes, so short strings need no scan.
  return text.length * 3 > maxBytes && utf8Length(text) > maxBytes;
}

/** Throws unless `text` names something the authority can store. */
export function checkIdentifier(what: string, text: string, limits: MutationLimits): void {
  if (text.length === 0) throw new TypeError(`${what} must not be empty`);
  if (!text.isWellFormed()) throw new TypeError(`${what} holds half of a surrogate pair`);
  if (longerThan(text, limits.maxIdentifierBytes)) {
    throw new RangeError(`${what} is longer than ${limits.maxIdentifierBytes} bytes`);
  }
}

/**
 * Half of a surrogate pair (an emoji cut by `slice`) has no UTF-8 form, and the authority cannot
 * read a frame that holds one. It becomes U+FFFD, as every UTF-8 encoder makes it.
 */
function wellFormed(value: FieldValue): FieldValue {
  return typeof value === 'string' ? value.toWellFormed() : value;
}

/** `patch` as the authority would read it. Throws when the authority would refuse it. */
export function checkedPatch(patch: RowFields, limits: MutationLimits): RowFields {
  const fields: [string, FieldValue][] = [];
  for (const [name, value] of Object.entries<unknown>(patch)) {
    // JSON has no `undefined`: the field would vanish on the way to the authority.
    if (value === undefined) continue;
    checkIdentifier(`field name ${JSON.stringify(name)}`, name, limits);
    if (typeof value === 'string') {
      const text = value.toWellFormed();
      if (longerThan(text, limits.maxValueBytes)) {
        throw new RangeError(`field \`${name}\` is longer than ${limits.maxValueBytes} bytes`);
      }
      fields.push([name, text]);
    } else if (value === null || typeof value === 'boolean') {
      fields.push([name, value]);
    } else if (typeof value === 'number' && Number.isFinite(value)) {
      fields.push([name, value]);
    } else {
      throw new TypeError(
        `field \`${name}\` must be a string, a finite number, a boolean, or null`,
      );
    }
  }
  if (fields.length > limits.maxFieldsPerPatch) {
    throw new RangeError(`${fields.length} fields in one patch (max ${limits.maxFieldsPerPatch})`);
  }
  return Object.freeze(Object.fromEntries(fields));
}

/** Repairs what an older version may have queued and the authority could never read. */
export function readableMutation(m: PendingMutation): PendingMutation {
  const { patch } = m;
  if (patch === null || Object.values(patch).every((v) => v === wellFormed(v))) return m;
  const repaired = Object.entries(patch).map(([name, value]) => [name, wellFormed(value)] as const);
  return { ...m, patch: Object.fromEntries(repaired) };
}

/** At least the JSON size of `m`, without serializing it: escapes take up to six bytes a unit. */
function sizeBound(m: PendingMutation): number {
  let units = m.clientId.length + m.table.length + m.rowId.length;
  let fields = 0;
  for (const [name, value] of Object.entries(m.patch ?? {})) {
    units += name.length + (typeof value === 'string' ? value.length : 0);
    fields += 1;
  }
  return 256 + units * 6 + fields * 32;
}

/** JSON size of `m` in bytes; an overestimate when that is at most `precision`. */
export function mutationBytes(m: PendingMutation, precision: number): number {
  const bound = sizeBound(m);
  return bound <= precision ? bound : utf8Length(JSON.stringify(m));
}

/**
 * Splits a queue into consecutive pushes of at most `maxCount` mutations and about `maxBytes` of
 * JSON. A mutation larger than that gets a push of its own.
 */
export function pushBatches(
  mutations: readonly PendingMutation[],
  maxCount: number,
  maxBytes: number,
): PendingMutation[][] {
  if (!Number.isSafeInteger(maxCount) || maxCount < 1) {
    throw new RangeError('push batches need room for at least one mutation');
  }
  const out: PendingMutation[][] = [];
  let batch: PendingMutation[] = [];
  let bytes = 0;
  for (const m of mutations) {
    // Below an even share of the push the bound is precise enough.
    const size = mutationBytes(m, maxBytes / maxCount);
    if (batch.length > 0 && (batch.length === maxCount || bytes + size > maxBytes)) {
      out.push(batch);
      batch = [];
      bytes = 0;
    }
    batch.push(m);
    bytes += size;
  }
  if (batch.length > 0) out.push(batch);
  return out;
}
