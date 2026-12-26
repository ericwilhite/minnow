/**
 * The stored form of a SQL array value (DECISIONS.md C9): one reversible binary value per row in a
 * `varlen` vector, read incrementally or through the allocating `ArrayValue` compatibility API.
 * It is not a key, and equal arrays can differ in bytes: ordering and equality walk the elements
 * (exec/kernels/structural-order.ts, keys/structural-key.ts), and arrays cannot be indexed
 * (keys/key-encoding.ts).
 *
 * Reversible means every field PostgreSQL keeps survives: an INTERVAL's months, days and µs
 * separately (`1 mon` and `30 days` are equal but different values), a NUMERIC's display scale
 * (`1.50` is not `1.5` on output), dimensions, lower bounds and null elements.
 *
 * ## Layout (little-endian)
 *   u8 version (1) | u8 element tag | u8 dimensions (0 … 6) | u8 flags (bit 0: has nulls)
 *   per dimension: i32 length, i32 lower bound
 *   if has nulls: null bitmap, one bit per element in storage order (set = null)
 *   each non-null element, in storage (row-major) order:
 *     bool u8 · int16/int32/date i32 · int64/time/timestamp i64 · float32 f32 · float64 f64 ·
 *     decimal: u8 special (0 finite, 1 NaN, 2 +Inf, 3 −Inf), then if finite u16 scale,
 *       u32 byte length, coefficient as two's complement bytes ·
 *     interval: i32 months, i32 days, i64 µs · text/bytes/enum: u32 length + bytes · uuid: 16 bytes
 * Element types: every scalar type except JSON (and never arrays of arrays: use dimensions).
 * Zero dimensions is the empty array, and the only one (`validateArrayValue`). Decoding validates.
 */
import {
  VALUE_CODECS,
  VALUE_FORMATS,
  requireTag,
  requireValueHeader,
} from "../durable-value-format.js";
import type { PhysicalType } from "../types.js";

export type ArrayElement =
  | boolean
  | number
  | bigint
  | Uint8Array
  | {
      readonly coefficient: bigint;
      readonly scale: number;
      readonly special?: "NaN" | "Infinity" | "-Infinity";
    }
  | { readonly months: number; readonly days: number; readonly micros: bigint };

export interface ArrayValue {
  readonly dimensions: readonly number[];
  readonly lowerBounds: readonly number[];
  readonly elements: ReadonlyArray<ArrayElement | null>;
}

export const MAX_ARRAY_DIMENSIONS = VALUE_CODECS.arrayDimensions;
const UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });

export class MalformedArrayError extends Error {
  readonly code = "MINNOW_MALFORMED_ARRAY";
  constructor(message: string) {
    super(message);
    this.name = "MalformedArrayError";
  }
}

/** The element tag of a supported element type (throws for JSON, arrays, locators). */
export function arrayElementTag(type: PhysicalType): number {
  switch (type.kind) {
    case "bool":
      return VALUE_CODECS.arrayElement.bool;
    case "int32":
      return type.bits === 16 ? VALUE_CODECS.arrayElement.int16 : VALUE_CODECS.arrayElement.int32;
    case "int64":
      return VALUE_CODECS.arrayElement.int64;
    case "float32":
      return VALUE_CODECS.arrayElement.float32;
    case "float64":
      return VALUE_CODECS.arrayElement.float64;
    case "decimal":
      return VALUE_CODECS.arrayElement.decimal;
    case "date":
      return VALUE_CODECS.arrayElement.date;
    case "time":
      return VALUE_CODECS.arrayElement.time;
    case "timestamp":
      return type.zoned
        ? VALUE_CODECS.arrayElement.timestamptz
        : VALUE_CODECS.arrayElement.timestamp;
    case "interval":
      return VALUE_CODECS.arrayElement.interval;
    case "text":
      return VALUE_CODECS.arrayElement.text;
    case "bytes":
      return VALUE_CODECS.arrayElement.bytes;
    case "uuid":
      return VALUE_CODECS.arrayElement.uuid;
    case "enum":
      return VALUE_CODECS.arrayElement.enum;
    case "json":
    case "array":
    case "locator":
      throw new TypeError(`Arrays of ${type.kind} are not supported`);
  }
}

class Writer {
  bytes = new Uint8Array(64);
  view = new DataView(this.bytes.buffer);
  length = 0;
  ensure(extra: number): void {
    if (this.length + extra <= this.bytes.length) return;
    let size = this.bytes.length * 2;
    while (size < this.length + extra) size *= 2;
    const grown = new Uint8Array(size);
    grown.set(this.bytes.subarray(0, this.length));
    this.bytes = grown;
    this.view = new DataView(grown.buffer);
  }
  u8(value: number): void {
    this.ensure(1);
    this.view.setUint8(this.length++, value);
  }
  i32(value: number): void {
    this.ensure(4);
    this.view.setInt32(this.length, value, true);
    this.length += 4;
  }
  u32(value: number): void {
    this.ensure(4);
    this.view.setUint32(this.length, value, true);
    this.length += 4;
  }
  i64(value: bigint): void {
    this.ensure(8);
    this.view.setBigInt64(this.length, value, true);
    this.length += 8;
  }
  raw(bytes: Uint8Array): void {
    this.ensure(bytes.length);
    this.bytes.set(bytes, this.length);
    this.length += bytes.length;
  }
}

/**
 * Minimal little-endian two's complement bytes. Linear time through hex text: a byte-at-a-time
 * BigInt shift is quadratic, seconds for a legal 131,072-digit NUMERIC.
 */
function twosComplement(value: bigint): Uint8Array {
  const negative = value < 0n;
  // For a negative value the bytes are the complement of −value − 1's.
  let hex = (negative ? -value - 1n : value).toString(16);
  if (hex.length % 2 === 1) hex = `0${hex}`;
  const count = hex.length / 2;
  const signByte = Number.parseInt(hex.slice(0, 2), 16) >= 0x80 ? 1 : 0;
  const out = new Uint8Array(count + signByte);
  for (let index = 0; index < count; index++) {
    const at = hex.length - 2 * (index + 1);
    const byte = Number.parseInt(hex.slice(at, at + 2), 16);
    out[index] = negative ? ~byte & 0xff : byte;
  }
  if (signByte === 1) out[count] = negative ? 0xff : 0;
  return out;
}

export function integerFromTwosComplement(bytes: Uint8Array): bigint {
  let length = bytes.length;
  while (length > 1) {
    const last = bytes[length - 1],
      next = bytes[length - 2] ?? 0;
    if ((last === 0 && (next & 0x80) === 0) || (last === 0xff && (next & 0x80) !== 0)) length--;
    else break;
  }
  // log2(10)<4: every legal NUMERIC coefficient fits this conservative bound.
  if (length > Math.ceil((NUMERIC_MAX_INTEGER_DIGITS + NUMERIC_MAX_SCALE) / 2) + 1)
    throw new MalformedArrayError("Array NUMERIC coefficient is out of range");
  bytes = bytes.subarray(0, length);
  if (bytes.length === 0) return 0n;
  const hex = new Uint8Array(2 * bytes.length),
    alphabet = "0123456789abcdef";
  for (let index = 0; index < bytes.length; index++) {
    const byte = bytes[bytes.length - index - 1] ?? 0;
    hex[2 * index] = alphabet.charCodeAt(byte >>> 4);
    hex[2 * index + 1] = alphabet.charCodeAt(byte & 15);
  }
  return BigInt.asIntN(bytes.length * 8, BigInt(`0x${UTF8_DECODER.decode(hex)}`));
}

/** PostgreSQL's MaxArraySize: the most elements an array may hold. */
export const MAX_ARRAY_ELEMENTS = 134_217_727;
const INT32_MIN = -2_147_483_648;
const INT32_MAX = 2_147_483_647;
const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

const isInt32 = (value: unknown): value is number =>
  typeof value === "number" && Number.isInteger(value) && value >= INT32_MIN && value <= INT32_MAX;
const isInt64 = (value: unknown): value is bigint =>
  typeof value === "bigint" && value >= INT64_MIN && value <= INT64_MAX;

/** PostgreSQL NUMERIC: display scale ≤ 16,383 and ≤ 131,072 digits before the point. */
const NUMERIC_MAX_SCALE = 16_383;
const NUMERIC_MAX_INTEGER_DIGITS = 131_072;
const LOG10_2 = Math.log10(2);

/**
 * Whether coefficient × 10^−scale has at most 131,072 digits before the point. Decides from the
 * bounded binary truncation for far oversized values, then hex length (linear time), and an
 * exact decimal conversion only within a digit of the limit. No huge textual conversion is
 * needed merely to refuse an input.
 */
export function numericFits(coefficient: bigint, scale: number): boolean {
  if (coefficient === 0n) return true;
  const limit = NUMERIC_MAX_INTEGER_DIGITS + scale;
  // 10^limit <= 1000^ceil(limit/3) < 2^(10*ceil(limit/3)). Every legal
  // coefficient therefore fits this signed width. Refuse larger values before
  // copying a negative magnitude or converting the entire coefficient to text.
  // The truncated working value is at most 491,521 bits, independent of input size.
  const maximumBits = 10 * Math.ceil(limit / 3);
  if (BigInt.asIntN(maximumBits + 1, coefficient) !== coefficient) return false;
  const magnitude = coefficient < 0n ? -coefficient : coefficient;
  const bits = (magnitude.toString(16).length - 1) * 4; // magnitude ≥ 2^bits
  if (Math.floor(bits * LOG10_2) + 1 > limit + 1) return false;
  if (Math.ceil((bits + 4) * LOG10_2) + 1 < limit) return true;
  return magnitude.toString().length <= limit;
}

function checkElement(element: PhysicalType, tag: number, item: ArrayElement): void {
  const bad = (what: string): never => {
    throw new MalformedArrayError(`Array element out of range for ${element.kind}: ${what}`);
  };
  switch (tag) {
    case 1:
      if (typeof item !== "boolean") bad("not a boolean");
      return;
    case 2:
      if (!isInt32(item) || item < -32_768 || item > 32_767) bad("not a SMALLINT");
      return;
    case 3:
    case 8:
      if (!isInt32(item)) bad("not an int32");
      return;
    case 4:
    case 10:
    case 11:
      if (!isInt64(item)) bad("not an int64");
      return;
    case 9:
      if (!isInt64(item) || item < 0n || item > 86_400_000_000n) bad("not a TIME");
      return;
    case 5:
      if (typeof item !== "number" || (!Number.isNaN(item) && Math.fround(item) !== item))
        bad("not a REAL");
      return;
    case 6:
      if (typeof item !== "number") bad("not a DOUBLE");
      return;
    case 7: {
      if (typeof item !== "object" || !("coefficient" in item)) return bad("not a NUMERIC");
      if (item.special !== undefined) return;
      if (typeof item.coefficient !== "bigint") return bad("NUMERIC coefficient");
      if (!Number.isInteger(item.scale) || item.scale < 0 || item.scale > NUMERIC_MAX_SCALE)
        bad("NUMERIC scale");
      if (!numericFits(item.coefficient, item.scale)) bad("NUMERIC value overflows");
      return;
    }
    case 12: {
      if (typeof item !== "object" || !("months" in item)) return bad("not an INTERVAL");
      if (!isInt32(item.months) || !isInt32(item.days) || !isInt64(item.micros))
        bad("INTERVAL field");
      return;
    }
    case 15:
      if (!(item instanceof Uint8Array) || item.length !== 16) bad("not 16 bytes");
      return;
    case 16: {
      if (!(item instanceof Uint8Array)) return bad("not a label");
      const label = UTF8_DECODER.decode(item);
      if (element.kind === "enum" && !element.labels.includes(label))
        bad(`unknown label "${label}"`);
      return;
    }
    default:
      if (!(item instanceof Uint8Array) || item.length > 0xffff_ffff) bad("not bytes");
  }
}

/**
 * Checks a value before anything is written and after it is read: dimensions and lower bounds are
 * int32, every upper bound (lower + length − 1) is int32, at most `MAX_ARRAY_ELEMENTS` elements,
 * and every element is in its type's range (NUMERIC: scale ≤ 16,383 and ≤ 131,072 digits before
 * the point). An empty array has zero dimensions, as PostgreSQL stores it (`'{{}}'` and
 * `array_fill(1, '{0}')` are both `{}` with no dimensions): a dimension of length 0 is refused,
 * never normalized here. A value that fails is never narrowed or truncated.
 */
function arraySize(dimensions: readonly number[], lowerBounds: readonly number[]): number {
  if (dimensions.length > MAX_ARRAY_DIMENSIONS || lowerBounds.length !== dimensions.length)
    throw new MalformedArrayError("Bad array dimensions");
  let count = dimensions.length === 0 ? 0 : 1;
  dimensions.forEach((length, index) => {
    const lower = lowerBounds[index];
    if (!isInt32(length) || length < 0) throw new MalformedArrayError("Bad array dimension length");
    if (length === 0)
      throw new MalformedArrayError("An empty array has no dimensions (a dimension of length 0)");
    if (!isInt32(lower)) throw new MalformedArrayError("Array lower bound out of range");
    if (lower + length - 1 > INT32_MAX)
      throw new MalformedArrayError("Array upper bound out of range");
    count *= length;
  });
  if (count > MAX_ARRAY_ELEMENTS) throw new MalformedArrayError("Too many array elements");
  return count;
}
export function validateArrayValue(element: PhysicalType, value: ArrayValue): void {
  checkArrayShape(value);
  checkElements(element, arrayElementTag(element), value.elements, 0, value.elements.length);
}
function checkArrayShape({ dimensions, lowerBounds, elements }: ArrayValue): void {
  if (arraySize(dimensions, lowerBounds) !== elements.length)
    throw new MalformedArrayError("Dimensions do not match the elements");
}
/** Checks the elements `from … to`; whether one of them is null. */
function checkElements(
  element: PhysicalType,
  tag: number,
  elements: ArrayValue["elements"],
  from: number,
  to: number,
): boolean {
  let nulls = false;
  for (let at = from; at < to; at++) {
    const item = elements[at] as ArrayElement | null;
    if (item === null) nulls = true;
    else checkElement(element, tag, item);
  }
  return nulls;
}

export function encodeArrayValue(element: PhysicalType, value: ArrayValue): Uint8Array {
  checkArrayShape(value);
  const tag = arrayElementTag(element);
  const { elements } = value;
  const count = elements.length;
  const nulls = checkElements(element, tag, elements, 0, count);
  const writer = arrayHeader(tag, value, nulls);
  if (nulls) markNulls(writer, elements, 0, count);
  writeElements(writer, tag, elements, 0, count);
  return writer.bytes.slice(0, writer.length);
}

/**
 * `encodeArrayValue` in pieces of `pieceLength` elements, for an array of any length: it yields
 * after each piece, so its caller can end the task when its time is up.
 */
export function* encodeArrayValuePieces(
  element: PhysicalType,
  value: ArrayValue,
  pieceLength: number,
): Generator<void, Uint8Array, void> {
  checkArrayShape(value);
  const tag = arrayElementTag(element);
  const { elements } = value;
  const count = elements.length;
  let nulls = false;
  for (let at = 0; at < count; at += pieceLength) {
    if (checkElements(element, tag, elements, at, Math.min(count, at + pieceLength))) nulls = true;
    yield;
  }
  const writer = arrayHeader(tag, value, nulls);
  for (let at = 0; nulls && at < count; at += pieceLength) {
    markNulls(writer, elements, at, Math.min(count, at + pieceLength));
    yield;
  }
  for (let at = 0; at < count; at += pieceLength) {
    writeElements(writer, tag, elements, at, Math.min(count, at + pieceLength));
    yield;
  }
  return writer.bytes.slice(0, writer.length);
}

/** The header, and with `nulls` the null bitmap, all clear (`markNulls` sets its bits). */
function arrayHeader(tag: number, value: ArrayValue, nulls: boolean): Writer {
  const { dimensions, lowerBounds, elements } = value;
  const writer = new Writer();
  writer.u8(VALUE_FORMATS.arrayValue.version);
  writer.u8(tag);
  writer.u8(dimensions.length);
  writer.u8(nulls ? 1 : 0);
  dimensions.forEach((length, index) => {
    writer.i32(length);
    writer.i32(lowerBounds[index] ?? 1);
  });
  if (nulls) writer.raw(new Uint8Array(Math.ceil(elements.length / 8)));
  return writer;
}
function markNulls(
  writer: Writer,
  elements: ArrayValue["elements"],
  from: number,
  to: number,
): void {
  const bitmap = writer.length - Math.ceil(elements.length / 8);
  for (let at = from; at < to; at++) {
    if (elements[at] !== null) continue;
    const byte = bitmap + (at >>> 3);
    writer.bytes[byte] = (writer.bytes[byte] ?? 0) | (1 << (at & 7));
  }
}
function writeElements(
  writer: Writer,
  tag: number,
  elements: ArrayValue["elements"],
  from: number,
  to: number,
): void {
  for (let at = from; at < to; at++) {
    const item = elements[at] as ArrayElement | null;
    if (item === null) continue;
    switch (tag) {
      case 1:
        writer.u8(item === true ? 1 : 0);
        break;
      case 2:
      case 3:
      case 8:
        writer.i32(item as number);
        break;
      case 4:
      case 9:
      case 10:
      case 11:
        writer.i64(item as bigint);
        break;
      case 5:
        writer.ensure(4);
        writer.view.setFloat32(writer.length, item as number, true);
        writer.length += 4;
        break;
      case 6:
        writer.ensure(8);
        writer.view.setFloat64(writer.length, item as number, true);
        writer.length += 8;
        break;
      case 7: {
        const decimal = item as Extract<ArrayElement, { coefficient: bigint }>;
        const special = decimal.special;
        writer.u8(
          special === undefined ? 0 : special === "NaN" ? 1 : special === "Infinity" ? 2 : 3,
        );
        if (special !== undefined) break;
        if (!(decimal.scale >= 0 && decimal.scale <= 0xffff))
          throw new MalformedArrayError("Bad scale");
        writer.ensure(2);
        writer.view.setUint16(writer.length, decimal.scale, true);
        writer.length += 2;
        const bytes = twosComplement(decimal.coefficient);
        writer.u32(bytes.length);
        writer.raw(bytes);
        break;
      }
      case 12: {
        const interval = item as Extract<ArrayElement, { months: number }>;
        writer.i32(interval.months);
        writer.i32(interval.days);
        writer.i64(interval.micros);
        break;
      }
      case 15: {
        const uuid = item as Uint8Array;
        if (uuid.length !== 16) throw new MalformedArrayError("A UUID is 16 bytes");
        writer.raw(uuid);
        break;
      }
      default: {
        const bytes = item as Uint8Array;
        writer.u32(bytes.length);
        writer.raw(bytes);
      }
    }
  }
}

/** Element byte views are borrowed for the callback; no decoded element tree is retained.
 * beforeBytes lets bounded consumers reject a payload before text validation allocates.
 * Callbacks must not publish results until the visit returns and trailing bytes are checked. */
export interface ArrayValueVisitor {
  begin(shape: Pick<ArrayValue, "dimensions" | "lowerBounds">, count: number): void;
  element(value: ArrayElement | null): void;
  beforeBytes?(value: Uint8Array): void;
}
/** One element's decode workspace, yielded BEFORE allocating its coefficient or
 * label. Callers admit it before resuming; zero is a bounded-work clock checkpoint.
 * Existing allocating/visitor APIs retain their caller-funded decode contract. */
export interface ArrayDecodeScratch {
  readonly scratchBytes: number;
}
export function isArrayDecodeScratch(
  value: ArrayElement | null | ArrayDecodeScratch,
): value is ArrayDecodeScratch {
  return value !== null && typeof value === "object" && "scratchBytes" in value;
}

/** O(dimensions) element count read from an encoded array header without decoding elements. */
export function arrayValueCount(element: PhysicalType, bytes: Uint8Array): number {
  const tag = arrayElementTag(element);
  requireValueHeader("arrayValue", bytes, MalformedArrayError);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let at = 0;
  const need = (size: number) => {
    if (at + size > bytes.length) throw new MalformedArrayError("Array value is truncated");
    const start = at;
    at += size;
    return start;
  };
  if (view.getUint8(need(1)) !== VALUE_FORMATS.arrayValue.version)
    throw new MalformedArrayError("Unknown array version");
  if (view.getUint8(need(1)) !== tag) throw new MalformedArrayError("Array element type mismatch");
  const ndims = view.getUint8(need(1));
  const flags = view.getUint8(need(1));
  if (ndims > MAX_ARRAY_DIMENSIONS || (flags & ~1) !== 0)
    throw new MalformedArrayError("Bad array header");
  const dimensions: number[] = [];
  const lowerBounds: number[] = [];
  let count = ndims === 0 ? 0 : 1;
  for (let d = 0; d < ndims; d++) {
    const length = view.getInt32(need(4), true);
    lowerBounds.push(view.getInt32(need(4), true));
    if (length < 0) throw new MalformedArrayError("Negative array dimension");
    dimensions.push(length);
    count *= length;
  }
  if (count > bytes.length * 8) throw new MalformedArrayError("Array dimensions exceed the value");
  if (arraySize(dimensions, lowerBounds) !== count)
    throw new MalformedArrayError("Invalid array dimensions");
  return count;
}
export function* arrayValueElements(
  element: PhysicalType,
  bytes: Uint8Array,
  visitor: Pick<ArrayValueVisitor, "begin" | "beforeBytes">,
): Generator<ArrayElement | null | ArrayDecodeScratch, void> {
  const tag = arrayElementTag(element);
  requireValueHeader("arrayValue", bytes, MalformedArrayError);
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  let at = 0;
  const need = (size: number) => {
    if (at + size > bytes.length) throw new MalformedArrayError("Array value is truncated");
    const start = at;
    at += size;
    return start;
  };
  if (view.getUint8(need(1)) !== VALUE_FORMATS.arrayValue.version)
    throw new MalformedArrayError("Unknown array version");
  if (view.getUint8(need(1)) !== tag) throw new MalformedArrayError("Array element type mismatch");
  const ndims = view.getUint8(need(1));
  const flags = view.getUint8(need(1));
  if (ndims > MAX_ARRAY_DIMENSIONS || (flags & ~1) !== 0)
    throw new MalformedArrayError("Bad array header");
  const dimensions: number[] = [];
  const lowerBounds: number[] = [];
  let count = ndims === 0 ? 0 : 1;
  for (let d = 0; d < ndims; d++) {
    const length = view.getInt32(need(4), true);
    lowerBounds.push(view.getInt32(need(4), true));
    if (length < 0) throw new MalformedArrayError("Negative array dimension");
    dimensions.push(length);
    count *= length;
  }
  if (count > bytes.length * 8) throw new MalformedArrayError("Array dimensions exceed the value");
  const nulls = (flags & 1) === 1 ? bytes.subarray(need(Math.ceil(count / 8)), at) : null;
  if (nulls !== null && (count & 7) !== 0 && (nulls[nulls.length - 1] ?? 0) >>> (count & 7) !== 0)
    throw new MalformedArrayError("Nonzero array null bitmap padding");
  if (arraySize(dimensions, lowerBounds) !== count)
    throw new MalformedArrayError("Invalid array dimensions");
  visitor.begin({ dimensions, lowerBounds }, count);
  const checked = (value: ArrayElement | null, bytesChecked = false): ArrayElement | null => {
    if (!bytesChecked && value instanceof Uint8Array) visitor.beforeBytes?.(value);
    if (value !== null) checkElement(element, tag, value);
    return value;
  };
  for (let index = 0; index < count; index++) {
    if (nulls !== null && ((nulls[index >>> 3] ?? 0) & (1 << (index & 7))) !== 0) {
      yield checked(null);
      continue;
    }
    switch (tag) {
      case 1: {
        const value = view.getUint8(need(1));
        requireTag(value, VALUE_CODECS.boolean, "array boolean", MalformedArrayError);
        yield checked(value === 1);
        break;
      }
      case 2:
      case 3:
      case 8:
        yield checked(view.getInt32(need(4), true));
        break;
      case 4:
      case 9:
      case 10:
      case 11:
        yield checked(view.getBigInt64(need(8), true));
        break;
      case 5:
        yield checked(view.getFloat32(need(4), true));
        break;
      case 6:
        yield checked(view.getFloat64(need(8), true));
        break;
      case 7: {
        const special = view.getUint8(need(1));
        if (special > 3) throw new MalformedArrayError("Bad NUMERIC special");
        if (special !== 0) {
          yield checked({
            coefficient: 0n,
            scale: 0,
            special: special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity",
          });
          break;
        }
        const scale = view.getUint16(need(2), true);
        const length = view.getUint32(need(4), true);
        const encoded = bytes.subarray(need(length), at);
        // Strip redundant sign extension before sizing, preserving the old decoder's
        // accepted values. Long extension-only input must still obey the task clock.
        let significant = encoded.length;
        while (significant > 1) {
          const last = encoded[significant - 1],
            next = encoded[significant - 2] ?? 0;
          if ((last === 0 && (next & 128) === 0) || (last === 255 && (next & 128) !== 0))
            significant--;
          else break;
          if ((significant & 8191) === 0) yield { scratchBytes: 0 };
        }
        if (significant > Math.ceil((NUMERIC_MAX_INTEGER_DIGITS + NUMERIC_MAX_SCALE) / 2) + 1)
          throw new MalformedArrayError("Array NUMERIC coefficient is out of range");
        yield { scratchBytes: 4096 + 16 * significant };
        yield checked({
          coefficient: integerFromTwosComplement(encoded.subarray(0, significant)),
          scale,
        });
        break;
      }
      case 12: {
        const months = view.getInt32(need(4), true);
        const days = view.getInt32(need(4), true);
        yield checked({ months, days, micros: view.getBigInt64(need(8), true) });
        break;
      }
      case 15:
        yield checked(bytes.subarray(need(16), at));
        break;
      default: {
        const length = view.getUint32(need(4), true);
        const payload = bytes.subarray(need(length), at);
        if (tag === 16) {
          visitor.beforeBytes?.(payload);
          yield { scratchBytes: 2048 + 2 * payload.length };
        }
        yield checked(payload, tag === 16);
      }
    }
  }
  if (at !== bytes.length) throw new MalformedArrayError("Trailing bytes after the array value");
}

export function visitArrayValue(
  element: PhysicalType,
  bytes: Uint8Array,
  visitor: ArrayValueVisitor,
): void {
  for (const value of arrayValueElements(element, bytes, visitor))
    if (!isArrayDecodeScratch(value)) visitor.element(value);
}

/** Allocating compatibility API: unlike the visitor, returned byte elements are owned. */
export function decodeArrayValue(element: PhysicalType, bytes: Uint8Array): ArrayValue {
  let shape: Pick<ArrayValue, "dimensions" | "lowerBounds"> = { dimensions: [], lowerBounds: [] };
  const elements: Array<ArrayElement | null> = [];
  visitArrayValue(element, bytes, {
    begin(value) {
      shape = value;
    },
    element(value) {
      elements.push(value instanceof Uint8Array ? value.slice() : value);
    },
  });
  return { ...shape, elements };
}
