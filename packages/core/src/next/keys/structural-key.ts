/**
 * Equality keys of JSONB values and SQL arrays, for one query's grouping, DISTINCT and hash joins:
 * equal bytes exactly when PostgreSQL's `jsonb_eq` or `array_eq` holds. They are written from the
 * stored bytes, which are already canonical but for what each writer below names. Never stored,
 * and not in order: sorting compares the values (kernels/structural-order.ts).
 */
import type { PhysicalType } from "../types.js";
import { ArrayWalk } from "./array-walk.js";
import type { KeyWriter } from "./key-encoding.js";

const QUOTE = 34;
const POINT = 46;
const ZERO = 48;
const NINE = 57;
const BACKSLASH = 92;

/**
 * A JSONB value without the trailing zeros of its fractions, which a number keeps (`1.50` = `1.5`,
 * `1.0` = `1`), then 0x00: a number would otherwise be a prefix of another one.
 */
export function writeJsonbKey(
  writer: KeyWriter,
  bytes: Uint8Array,
  start: number,
  end: number,
): void {
  let from = start;
  for (let at = start; at < end; at++) {
    const byte = bytes[at];
    if (byte === QUOTE) {
      while (bytes[++at] !== QUOTE && at < end) if (bytes[at] === BACKSLASH) at++;
    } else if (byte === POINT) {
      while (isDigit(bytes[at + 1]) && at + 1 < end) at++;
      let kept = at + 1;
      while (bytes[kept - 1] === ZERO) kept--;
      if (bytes[kept - 1] === POINT) kept--;
      if (kept === at + 1) continue;
      writer.fixed(bytes, from, kept - from);
      from = at + 1;
    }
  }
  writer.fixed(bytes, from, end - from);
  writer.byte(0);
}

function isDigit(byte: number | undefined): boolean {
  return byte !== undefined && byte >= ZERO && byte <= NINE;
}

const walks = new WeakMap<PhysicalType, ArrayWalk>();

/** Whether equal values of the type can have different bytes: -0 and NaN, 1.50, 30 days. */
export function hasSeveralForms(type: PhysicalType): boolean {
  switch (type.kind) {
    case "float32":
    case "float64":
    case "decimal":
    case "interval":
    case "json":
      return true;
    case "array":
      return hasSeveralForms(type.element);
    default:
      return false;
  }
}

/**
 * An array as stored: its shape (dimensions, bounds and nulls are part of `array_eq`), then its
 * elements, each in the form its own type's key has where equal elements can differ.
 */
export function writeArrayKey(
  writer: KeyWriter,
  element: PhysicalType,
  bytes: Uint8Array,
  start: number,
  end: number,
): void {
  if (!hasSeveralForms(element)) return writer.fixed(bytes, start, end - start);
  let walk = walks.get(element);
  if (walk === undefined) walks.set(element, (walk = new ArrayWalk(element)));
  walk.open(bytes, start);
  try {
    writer.fixed(bytes, start, walk.elements - start);
    while (walk.next()) {
      if (walk.isNull) continue;
      const { view } = walk;
      if (element.kind === "float32") writer.float(view.getFloat32(walk.start, true));
      else if (element.kind === "float64") writer.float(view.getFloat64(walk.start, true));
      else if (element.kind === "interval")
        writer.interval(
          view.getInt32(walk.start, true),
          view.getInt32(walk.start + 4, true),
          view.getBigInt64(walk.start + 8, true),
        );
      else {
        const value = walk.decimal();
        if (value.special !== undefined) writer.decimalSpecial(value.special);
        else writer.decimal(value.coefficient, value.scale);
      }
    }
  } finally {
    // The walk is kept for the next value: it must not keep this one's buffer.
    walk.release();
  }
}
