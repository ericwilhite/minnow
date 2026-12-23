/**
 * PostgreSQL's order and equality of JSONB values and SQL arrays, read straight from two stored
 * values: no tree is built, and only a large NUMERIC element is decoded. Comparisons, IN lists,
 * sorts, window peers and GREATEST/LEAST use it; grouping and hash joins use an equality key
 * (keys/structural-key.ts), whose bytes are equal exactly when `same` holds.
 *
 * ## JSONB (`compareJsonbContainers`)
 * - Two containers: the one with more members is greater. With the same count, members compare in
 *   storage order (keys shorter first, then by bytes), a key before its value, and the first
 *   difference decides. Two keys that meet compare as text: `{"b":0}` > `{"aa":0}`.
 * - Two scalars of one type: strings by bytes (C collation), numbers by exact value (`1` = `1.0`),
 *   false < true.
 * - Otherwise by type: null < string < number < boolean < array < object. A scalar on its own
 *   counts as an array of one element that is below every real one: `[]` < `1` < `[1]`.
 *
 * ## Arrays (`array_cmp`)
 * Element by element over the shorter array (a NULL element is above every value and equals
 * another NULL), then by the number of elements, of dimensions, by the dimensions' lengths, and
 * by their lower bounds.
 */
import type { PhysicalType } from "../../types.js";
import { ArrayWalk } from "../../keys/array-walk.js";
import { enumRank } from "../../keys/key-encoding.js";
import { hasSeveralForms } from "../../keys/structural-key.js";
import { compareBytes } from "../../vector/varlen.js";
import type { FlatVector } from "../../vector/vector.js";
import { compareDecimals } from "../semantic.js";
import { intervalTotalMicros } from "./array.js";
import { skipStringSync } from "./json-scan.js";
import { compareStrings, type JsonValueSpan } from "./jsonb-walk.js";

const QUOTE = 34;
const POINT = 46;
const ZERO = 48;
const NINE = 57;
const MINUS = 45;
const BACKSLASH = 92;
const COMMA = 44;
const OPEN_ARRAY = 91;
const CLOSE_ARRAY = 93;
const OPEN_OBJECT = 123;
const CLOSE_OBJECT = 125;

const isDigit = (byte: number | undefined): boolean =>
  byte !== undefined && byte >= ZERO && byte <= NINE;

/** `start..end` without the trailing zeros of a fraction, where one ends at `end`. */
function sameUpToZeros(bytes: Uint8Array, start: number, at: number, end: number): number {
  // The first difference: only a fraction's zeros may be left over on this side.
  let from = at;
  if (bytes[from] === POINT) from++;
  else {
    let back = at - 1;
    while (back >= start && isDigit(bytes[back])) back--;
    if (back < start || bytes[back] !== POINT) return -1;
  }
  const first = from;
  while (from < end && bytes[from] === ZERO) from++;
  return from === first || (from < end && isDigit(bytes[from])) ? -1 : from;
}

/** `jsonb_eq`: canonical values differ only in the zeros that end a fraction (`1.50` = `1.5`). */
export function sameJsonb(a: JsonValueSpan, b: JsonValueSpan): boolean {
  const x = a.bytes,
    y = b.bytes;
  const { start: aStart, end: aEnd } = a;
  const { start: bStart, end: bEnd } = b;
  let i = aStart,
    j = bStart;
  let inString = false;
  while (i < aEnd && j < bEnd) {
    const byte = x[i];
    if (byte === y[j]) {
      if (byte === QUOTE) inString = !inString;
      else if (byte === BACKSLASH && inString) {
        i++;
        j++;
        if (x[i] !== y[j]) return false;
      }
      i++;
      j++;
      continue;
    }
    if (inString) return false;
    // One side has more zeros at the end of a fraction, or the values differ.
    if (byte === ZERO || byte === POINT) {
      if (isDigit(y[j]) || (i = sameUpToZeros(x, aStart, i, aEnd)) < 0) return false;
    } else if (y[j] === ZERO || y[j] === POINT) {
      if (isDigit(byte) || (j = sameUpToZeros(y, bStart, j, bEnd)) < 0) return false;
    } else return false;
  }
  if (i < aEnd) i = inString ? -1 : sameUpToZeros(x, aStart, i, aEnd);
  if (j < bEnd) j = inString ? -1 : sameUpToZeros(y, bStart, j, bEnd);
  return i === aEnd && j === bEnd;
}

/** PostgreSQL's order of JSON types: null, string, number, boolean, array, object. */
function rankOf(kind: number): number {
  switch (kind) {
    case 110:
      return 0;
    case QUOTE:
      return 1;
    case 116:
    case 102:
      return 3;
    case OPEN_ARRAY:
      return 4;
    case OPEN_OBJECT:
      return 5;
    default:
      return 2;
  }
}

/** Orders two canonical numbers by value: digits before the point, then the digits themselves. */
function compareNumberText(a: JsonValueSpan, b: JsonValueSpan): number {
  const x = a.bytes,
    y = b.bytes;
  const negative = x[a.start] === MINUS;
  if (negative !== (y[b.start] === MINUS)) return negative ? -1 : 1;
  const sign = negative ? -1 : 1;
  let i = a.start + (negative ? 1 : 0),
    j = b.start + (negative ? 1 : 0);
  let wholeA = i,
    wholeB = j;
  while (wholeA < a.end && x[wholeA] !== POINT) wholeA++;
  while (wholeB < b.end && y[wholeB] !== POINT) wholeB++;
  if (wholeA - i !== wholeB - j) return wholeA - i < wholeB - j ? -sign : sign;
  // The points line up; a digit past either end is zero.
  while (i < a.end || j < b.end) {
    const p = i < a.end ? (x[i++] ?? 0) : ZERO;
    const q = j < b.end ? (y[j++] ?? 0) : ZERO;
    if (p === q || (p === POINT && q === ZERO) || (q === POINT && p === ZERO)) continue;
    return p < q ? -sign : sign;
  }
  return 0;
}

const isNumberByte = (byte: number | undefined): boolean => isDigit(byte) || byte === POINT;

function numberEnd(bytes: Uint8Array, at: number, end: number): number {
  while (at < end && isNumberByte(bytes[at])) at++;
  return at;
}

/** The number at `start`, a sign or a digit. */
const numberSpan = (bytes: Uint8Array, start: number, end: number): JsonValueSpan => ({
  bytes,
  start,
  end: numberEnd(bytes, start + 1, end),
});

/** Members after the first difference, by nesting level: written and read within one call. */
let restA = new Int32Array(64);
let restB = new Int32Array(64);

/** Counts the commas from `at` on in each of the `depth` containers that are open there. */
function countRest(
  bytes: Uint8Array,
  at: number,
  end: number,
  depth: number,
  counts: Int32Array,
): void {
  counts.fill(0, 0, depth + 1);
  // `lowest`: the innermost container still open since `at`. A later one is no common container.
  let level = depth,
    lowest = depth;
  while (at < end && lowest > 0) {
    const byte = bytes[at++];
    if (byte === QUOTE) {
      while (at < end && bytes[at] !== QUOTE) at += bytes[at] === BACKSLASH ? 2 : 1;
      at++;
    } else if (byte === OPEN_ARRAY || byte === OPEN_OBJECT) level++;
    else if (byte === CLOSE_ARRAY || byte === CLOSE_OBJECT) {
      if (--level < lowest) lowest = level;
    } else if (byte === COMMA && level === lowest) counts[level] = (counts[level] ?? 0) + 1;
  }
}

const isClose = (byte: number | undefined): boolean =>
  byte === CLOSE_ARRAY || byte === CLOSE_OBJECT;

/**
 * The order of two canonical values, `a` from `i` and `b` from `j` on, both of them inside
 * `depth` open containers: PostgreSQL compares a container's member count before its members, so
 * the outermost container of a different count decides, and else the first difference, `leaf`.
 */
function orderAt(
  a: JsonValueSpan,
  i: number,
  b: JsonValueSpan,
  j: number,
  depth: number,
  empty: number,
  leaf: number,
): number {
  if (depth > 0) {
    if (restA.length <= depth) {
      restA = new Int32Array(2 * depth);
      restB = new Int32Array(2 * depth);
    }
    countRest(a.bytes, i, a.end, depth, restA);
    countRest(b.bytes, j, b.end, depth, restB);
    for (let level = 1; level <= depth; level++) {
      const difference = (restA[level] ?? 0) - (restB[level] ?? 0);
      if (difference !== 0 && (level < depth || empty === 0)) return Math.sign(difference);
    }
  }
  return empty !== 0 ? empty : leaf;
}

/** Walks two canonical values side by side to their first difference. */
function compareValues(a: JsonValueSpan, b: JsonValueSpan): number {
  const x = a.bytes,
    y = b.bytes;
  const { end: aEnd } = a;
  const { end: bEnd } = b;
  let i = a.start,
    j = b.start;
  let depth = 0;
  /** Where the number that both are inside began in `x`, or -1; and in `y`. */
  let number = -1,
    otherNumber = -1;
  /** Both have just opened a container. */
  let opened = false;
  for (;;) {
    const byte = i < aEnd ? x[i] : undefined,
      other = j < bEnd ? y[j] : undefined;
    if (byte !== other) {
      if (number >= 0 && (isNumberByte(byte) || isNumberByte(other))) {
        const p = { bytes: x, start: number, end: numberEnd(x, i, aEnd) },
          q = { bytes: y, start: otherNumber, end: numberEnd(y, j, bEnd) };
        const order = compareNumberText(p, q);
        if (order !== 0) return orderAt(a, p.end, b, q.end, depth, 0, order);
        // `1.50` and `1.5`: equal, though not in bytes.
        i = p.end;
        j = q.end;
        number = -1;
        continue;
      }
      // One container ends here, or its first member is missing: the counts differ.
      if (isClose(byte) || isClose(other)) {
        const empty = opened ? (isClose(byte) ? -1 : 1) : 0;
        return orderAt(a, i, b, j, depth, empty, 0);
      }
      const kind = byte ?? 0,
        otherKind = other ?? 0;
      const rank = rankOf(kind),
        otherRank = rankOf(otherKind);
      const order =
        rank !== otherRank
          ? rank - otherRank
          : rank === 3
            ? kind - otherKind
            : compareNumberText(numberSpan(x, i, aEnd), numberSpan(y, j, bEnd));
      return orderAt(a, i, b, j, depth, 0, Math.sign(order));
    }
    if (byte === undefined) return 0;
    if (byte === QUOTE) {
      const start = i,
        otherStart = j;
      do {
        if (x[i] === BACKSLASH) {
          // An escape's second byte is never the string's end.
          i++;
          j++;
          if (x[i] !== y[j]) break;
        }
        i++;
        j++;
      } while (x[i] === y[j] && x[i] !== QUOTE);
      if (x[i] !== y[j]) {
        i = skipStringSync(x, start, aEnd);
        j = skipStringSync(y, otherStart, bEnd);
        const order = compareStrings(x, start, i, y, otherStart, j);
        return orderAt(a, i, b, j, depth, 0, Math.sign(order));
      }
      number = -1;
      opened = false;
    } else if (byte === OPEN_ARRAY || byte === OPEN_OBJECT) {
      depth++;
      opened = true;
    } else {
      if (isDigit(byte) || byte === MINUS) {
        if (number < 0) {
          number = i;
          otherNumber = j;
        }
      } else if (byte !== POINT) {
        number = -1;
        if (isClose(byte)) depth--;
      }
      opened = false;
    }
    i++;
    j++;
  }
}

/** `jsonb_cmp`. A scalar on its own counts as an array of one element, below a real one. */
export function orderJsonb(a: JsonValueSpan, b: JsonValueSpan): number {
  const isArray = a.bytes[a.start] === OPEN_ARRAY,
    otherIsArray = b.bytes[b.start] === OPEN_ARRAY;
  if (isArray !== otherIsArray) {
    const scalar = isArray ? b : a;
    // An object is above every array.
    if (scalar.bytes[scalar.start] !== OPEN_OBJECT) {
      const list = isArray ? a : b;
      const empty = list.bytes[list.start + 1] === CLOSE_ARRAY;
      return isArray === empty ? -1 : 1;
    }
  }
  return compareValues(a, b);
}

/** The most coefficient bytes a safe integer takes, and scales whose power of ten is exact. */
const SAFE_BYTES = 6;
const SAFE_SCALE = 22;
const POWERS = Float64Array.from({ length: SAFE_SCALE + 1 }, (_, power) => 10 ** power);

/** A small NUMERIC element's nearest double, which keeps the order of two of them; else NaN. */
function smallDecimal(walk: ArrayWalk): number {
  const { start, view } = walk;
  const length = walk.end - start - 7;
  if (walk.bytes[start] !== 0 || length < 1 || length > SAFE_BYTES) return NaN;
  const scale = view.getUint16(start + 1, true);
  if (scale > SAFE_SCALE) return NaN;
  let value = view.getInt8(walk.end - 1);
  for (let at = walk.end - 2; at >= start + 7; at--) value = value * 256 + (walk.bytes[at] ?? 0);
  return value / (POWERS[scale] ?? NaN);
}

/** The order of two NUMERIC elements where their doubles differ, else 0: the exact one decides. */
function compareSmallDecimals(a: ArrayWalk, b: ArrayWalk): number {
  const x = smallDecimal(a),
    y = smallDecimal(b);
  return x < y ? -1 : x > y ? 1 : 0;
}

/** The order of two non-null elements of one type. */
function compareElements(element: PhysicalType, a: ArrayWalk, b: ArrayWalk): number {
  const { view: x, start: i } = a;
  const { view: y, start: j } = b;
  switch (element.kind) {
    case "bool":
      return x.getUint8(i) - y.getUint8(j);
    case "int32":
    case "date":
      return Math.sign(x.getInt32(i, true) - y.getInt32(j, true));
    case "int64":
    case "time":
    case "timestamp": {
      const high = x.getInt32(i + 4, true) - y.getInt32(j + 4, true);
      return Math.sign(high !== 0 ? high : x.getUint32(i, true) - y.getUint32(j, true));
    }
    case "float32":
    case "float64": {
      const single = element.kind === "float32";
      const p = single ? x.getFloat32(i, true) : x.getFloat64(i, true);
      const q = single ? y.getFloat32(j, true) : y.getFloat64(j, true);
      if (Number.isNaN(p) || Number.isNaN(q))
        return Number(Number.isNaN(p)) - Number(Number.isNaN(q));
      return p < q ? -1 : p > q ? 1 : 0;
    }
    case "decimal":
      return compareSmallDecimals(a, b) || compareDecimals(a.decimal(), b.decimal());
    case "interval": {
      const p = spanMicros(x, i),
        q = spanMicros(y, j);
      return p < q ? -1 : p > q ? 1 : 0;
    }
    case "enum":
      return enumRank(element, a.bytes, i, a.end) - enumRank(element, b.bytes, j, b.end);
    default:
      return Math.sign(compareBytes(a.bytes, i, a.end, b.bytes, j, b.end));
  }
}

const spanMicros = (view: DataView, at: number): bigint =>
  intervalTotalMicros({
    months: view.getInt32(at, true),
    days: view.getInt32(at + 4, true),
    micros: view.getBigInt64(at + 8, true),
  });

function sameBytes(a: JsonValueSpan, b: JsonValueSpan): boolean {
  const length = a.end - a.start;
  if (length !== b.end - b.start) return false;
  for (let k = 0; k < length; k++) if (a.bytes[a.start + k] !== b.bytes[b.start + k]) return false;
  return true;
}

/** The order (or only the equality) of two values of one JSONB or array type. */
export interface StructuralOrder {
  same(a: JsonValueSpan, b: JsonValueSpan): boolean;
  order(a: JsonValueSpan, b: JsonValueSpan): number;
}

const JSONB: StructuralOrder = { same: sameJsonb, order: orderJsonb };

class ArrayOrder implements StructuralOrder {
  readonly #left: ArrayWalk;
  readonly #right: ArrayWalk;
  readonly #severalForms: boolean;
  constructor(readonly element: PhysicalType) {
    this.#left = new ArrayWalk(element);
    this.#right = new ArrayWalk(element);
    this.#severalForms = hasSeveralForms(element);
  }
  same(a: JsonValueSpan, b: JsonValueSpan): boolean {
    return sameBytes(a, b) || (this.#severalForms && this.order(a, b) === 0);
  }
  order(a: JsonValueSpan, b: JsonValueSpan): number {
    this.#left.open(a.bytes, a.start);
    this.#right.open(b.bytes, b.start);
    const order = this.#compare();
    // The walks outlive the query (`structuralOrder`): they must not keep its buffers.
    this.#left.release();
    this.#right.release();
    return order;
  }
  /** Elements up to the shorter one's length (NULL above every value), then the shapes. */
  #compare(): number {
    const left = this.#left,
      right = this.#right;
    while (left.next() && right.next()) {
      const order =
        left.isNull || right.isNull
          ? Number(left.isNull) - Number(right.isNull)
          : compareElements(this.element, left, right);
      if (order !== 0) return order;
    }
    if (left.count !== right.count) return left.count < right.count ? -1 : 1;
    if (left.dimensions !== right.dimensions) return left.dimensions < right.dimensions ? -1 : 1;
    for (let d = 0; d < left.dimensions; d++)
      if (left.length(d) !== right.length(d)) return left.length(d) < right.length(d) ? -1 : 1;
    for (let d = 0; d < left.dimensions; d++)
      if (left.lowerBound(d) !== right.lowerBound(d))
        return left.lowerBound(d) < right.lowerBound(d) ? -1 : 1;
    return 0;
  }
}

const arrays = new WeakMap<PhysicalType, ArrayOrder>();

/** The order of `type`'s values, or null for a type that has none here (JSON, jsonb[]). */
export function structuralOrder(type: PhysicalType): StructuralOrder | null {
  if (type.kind === "json") return type.binary ? JSONB : null;
  if (type.kind !== "array" || type.element.kind === "json") return null;
  let order = arrays.get(type);
  if (order === undefined) arrays.set(type, (order = new ArrayOrder(type.element)));
  return order;
}

/** Slot `slot` of a flat JSONB or array vector. */
export function slotSpan(flat: FlatVector, slot: number): JsonValueSpan {
  const { data } = flat;
  if (data.layout !== "varlen") throw new TypeError("Expected variable-width values");
  return { bytes: data.bytes, start: data.offsets[slot] ?? 0, end: data.offsets[slot + 1] ?? 0 };
}
