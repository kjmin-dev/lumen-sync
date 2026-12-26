import type { FieldValue, RowFields } from './engine.js';

/** `lt` to `gte` order numbers with numbers and strings with strings; other pairs do not match. */
export type ShapeOp = 'eq' | 'ne' | 'lt' | 'lte' | 'gt' | 'gte';

/**
 * Compares one field with a constant. The field `id` is the row id, and a field the row lacks
 * counts as `null`.
 */
export type ShapeCondition =
  | { readonly field: string; readonly op: ShapeOp; readonly value: FieldValue }
  | { readonly field: string; readonly op: 'in'; readonly value: readonly FieldValue[] };

/**
 * Rows of `table` that meet every condition. An empty `where` takes the whole table; list a table
 * twice to combine alternatives.
 */
export interface TableShape {
  readonly table: string;
  readonly where: readonly ShapeCondition[];
}

/** The rows a replica subscribes to: those matching any of `tables` (`docs/design.md` §8). */
export interface Shape {
  readonly tables: readonly TableShape[];
}

function ordered(actual: FieldValue, bound: FieldValue): number | null {
  if (typeof actual === 'number' && typeof bound === 'number') return actual - bound;
  if (typeof actual === 'string' && typeof bound === 'string') {
    if (actual === bound) return 0;
    return actual < bound ? -1 : 1;
  }
  return null;
}

function holds(condition: ShapeCondition, actual: FieldValue): boolean {
  if (condition.op === 'in') return condition.value.includes(actual);
  if (condition.op === 'eq') return actual === condition.value;
  if (condition.op === 'ne') return actual !== condition.value;
  const order = ordered(actual, condition.value);
  if (order === null) return false;
  switch (condition.op) {
    case 'lt':
      return order < 0;
    case 'lte':
      return order <= 0;
    case 'gt':
      return order > 0;
    case 'gte':
      return order >= 0;
  }
}

/** Whether `shape` selects a row, with the semantics of `lumen_sync_core::Shape::matches`. */
export function shapeMatches(
  shape: Shape,
  table: string,
  rowId: string,
  fields: RowFields,
): boolean {
  const read = (field: string): FieldValue => {
    if (field === 'id') return rowId;
    return Object.hasOwn(fields, field) ? (fields[field] ?? null) : null;
  };
  return shape.tables.some(
    (t) =>
      t.table === table && t.where.every((condition) => holds(condition, read(condition.field))),
  );
}
