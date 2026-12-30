/**
 * JSON text of whole batches, synchronously: one writer per argument column, chosen once per
 * batch, and one template of the constant bytes between them (keys, separators and constant
 * values are rendered once, not per row). Nothing is allocated per row.
 *
 * The resumable kernels (`json.ts`, `json-value.ts`) stay the definition of every value and
 * error. A writer refuses what it does not write itself (`DECLINED`: a NULL or non-scalar key, a
 * value too wide for one step, wide coefficients, malformed JSON), and the caller then runs the
 * resumable kernel over the same rows, so an error is raised by one implementation, in its order.
 */
import type { PhysicalType } from "../../types.js";
import type { Int64Values, Validity, Vector } from "../../vector/vector.js";
import { SHORT_COPY_BYTES } from "../../vector/varlen.js";
import { int64At } from "../../vector/int64.js";
import { formatDate } from "../../temporal.js";
import { formatSqlInterval, formatSqlTimestamp, isInfiniteInterval } from "../../temporal-text.js";
import { writeDate, writeSmall, writeTimestamp } from "./digits.js";
import { jsonFloatText } from "./json-float.js";
import { smallCoefficient, type DecimalData } from "./numeric.js";
import { decodeJsonStringSync, extractJsonFieldSync, validateJsonSync } from "./json-scan.js";
import {
  canonicalJsonbSync,
  DECLINED,
  FAST_JSONB_BYTES,
  NO_ROOM,
  writeEscape,
} from "./jsonb-canonical-sync.js";
import { flatOf, isValidSlot, slotIndex, validAt } from "./vectors.js";

export { DECLINED, NO_ROOM };
/** The row's result is SQL NULL. */
export const IS_NULL = -3;

/** The widest string quoted, and JSON copied, in one step: some tens of microseconds. */
const QUOTED_BYTES = 65536;
const COPIED_BYTES = 1 << 20;
/** The widest document a field is read from in one step. */
export const READ_BYTES = 65536;
/** Room for a field's text, a row, before the buffer grows. */
const FIELD_BYTES = 32;
/** The largest object `CanonicalObject` orders. */
const ORDERED_BYTES = 8192;
/** An int4, an int8 and a finite float in PostgreSQL's notation; dates and timestamps fit 48. */
export const INT32_TEXT = 11;
export const INT64_TEXT = 20;
export const FLOAT_TEXT = 25;
export const TEMPORAL_TEXT = 48;
const INTERVAL_TEXT = 128;
/** Coefficients below 2^53 and scales up to this print from doubles, exactly. */
const DOUBLE_SCALE = 15;

/**
 * One column's values as JSON. `write` puts row `row`'s text at `out[at]` and returns the
 * position after it, or a refusal. `bound` is the text its rows take when no string needs an
 * escape: with that much room for every part, only an escape can report `NO_ROOM`.
 */
export interface JsonPart {
  readonly bound: number;
  write(row: number, out: Uint8Array, at: number): number;
}

export function writeAscii(text: string, out: Uint8Array, at: number): number {
  if (out.length - at < text.length) return NO_ROOM;
  for (let k = 0; k < text.length; k++) out[at++] = text.charCodeAt(k);
  return at;
}
function writeNull(out: Uint8Array, at: number): number {
  if (out.length - at < 4) return NO_ROOM;
  out[at] = 110;
  out[at + 1] = 117;
  out[at + 2] = 108;
  out[at + 3] = 108;
  return at + 4;
}

/** The digits of an integer in 0 … 2^53. The caller has the room. */
function writeDigits(value: number, width: number, out: Uint8Array, at: number): number {
  if (value < 1e9) return writeSmall(value, width, out, at);
  const high = Math.floor(value / 1e9);
  at = writeDigits(high, width - 9, out, at);
  return writeSmall(value - high * 1e9, 9, out, at);
}

/** The text of an integer within ±2^53. The caller has the room. */
export function writeInteger(value: number, out: Uint8Array, at: number): number {
  if (value < 0) {
    out[at++] = 45;
    value = -value;
  }
  return writeDigits(value, 0, out, at);
}
/** NUMERIC's text: a coefficient within ±2^53, a scale up to `DOUBLE_SCALE`, `FLOAT_TEXT` room. */
export function writeDecimal(value: number, scale: number, out: Uint8Array, at: number): number {
  if (value < 0) {
    out[at++] = 45;
    value = -value;
  }
  if (scale === 0) return writeDigits(value, 0, out, at);
  const unit = 10 ** scale;
  let whole = Math.floor(value / unit),
    fraction = value - whole * unit;
  // The quotient can round up to the next integer.
  if (fraction < 0) {
    whole--;
    fraction += unit;
  }
  at = writeDigits(whole, 0, out, at);
  out[at++] = 46;
  return writeDigits(fraction, scale, out, at);
}

/** Slot `slot` of finite decimals; declined past 2^53 or `DOUBLE_SCALE`. */
export function writeDecimalSlot(
  data: DecimalData,
  slot: number,
  out: Uint8Array,
  at: number,
): number {
  const scale = data.scale ?? data.scales?.[slot] ?? 0;
  if (scale < 0 || scale > DOUBLE_SCALE) return DECLINED;
  const value = smallCoefficient(data, slot);
  if (Number.isNaN(value)) return DECLINED;
  if (out.length - at < FLOAT_TEXT) return NO_ROOM;
  return writeDecimal(value, scale, out, at);
}

/** A finite double's text where PostgreSQL's notation has no exponent, or JSONB drops it. */
export function writeFloat(
  value: number,
  single: boolean,
  binary: boolean,
  out: Uint8Array,
  at: number,
): number {
  if (out.length - at < FLOAT_TEXT) return NO_ROOM;
  const magnitude = Math.abs(value);
  if (!single && magnitude >= 1e-4 && magnitude < 1e9) {
    // A decimal of at most 15 digits that rounds to the double is its shortest text: no two such
    // decimals round to one double. Both operands of the division are exact, so it rounds as
    // reading the decimal does.
    const micro = Math.round(magnitude * 1e6);
    if (micro / 1e6 === magnitude) {
      if (value < 0) out[at++] = 45;
      const whole = Math.floor(magnitude);
      at = writeSmall(whole, 0, out, at);
      let fraction = micro - whole * 1e6;
      if (fraction > 0) {
        let width = 6;
        while (fraction % 10 === 0) {
          fraction /= 10;
          width--;
        }
        out[at++] = 46;
        at = writeSmall(fraction, width, out, at);
      }
      return at;
    }
  }
  const text = jsonFloatText(value, single);
  return writeAscii(binary ? plainNumber(text) : text, out, at);
}
/** Float text as JSONB stores it, a NUMERIC: no exponent, no negative zero. */
function plainNumber(text: string): string {
  if (text === "-0") return "0";
  const mark = text.indexOf("e");
  if (mark < 0) return text;
  const negative = text.startsWith("-"),
    mantissa = text.slice(negative ? 1 : 0, mark),
    exponent = Number(text.slice(mark + 1));
  const digits = mantissa.replace(".", ""),
    point = mantissa.includes(".") ? mantissa.indexOf(".") : mantissa.length;
  const at = point + exponent;
  const plain =
    at <= 0
      ? "0." + "0".repeat(-at) + digits
      : at >= digits.length
        ? digits + "0".repeat(at - digits.length)
        : digits.slice(0, at) + "." + digits.slice(at);
  return negative ? "-" + plain : plain;
}

/** `bytes[start … end)` as a JSON string. */
export function writeQuoted(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Uint8Array,
  at: number,
): number {
  const length = end - start,
    limit = out.length;
  if (length > QUOTED_BYTES) return DECLINED;
  if (limit - at < length + 2) return NO_ROOM;
  out[at++] = 34;
  let from = start;
  if (length <= SHORT_COPY_BYTES) {
    for (; from < end; from++) {
      const c = bytes[from] ?? 0;
      if (c < 32 || c === 34 || c === 92) break;
      out[at++] = c;
    }
  } else {
    let clean = start;
    for (; clean < end; clean++) {
      const c = bytes[clean] ?? 0;
      if (c < 32 || c === 34 || c === 92) break;
    }
    out.set(bytes.subarray(start, clean), at);
    at += clean - start;
    from = clean;
  }
  for (; from < end; from++) {
    const c = bytes[from] ?? 0;
    // The rest of the string, this escape and the closing quote.
    if (limit - at < end - from + 6) return NO_ROOM;
    if (c < 32 || c === 34 || c === 92) at = writeEscape(out, at, c);
    else out[at++] = c;
  }
  out[at++] = 34;
  return at;
}

const present = (vector: Vector, row: number): boolean => isValidSlot(vector, row);
const bytesOf = (vector: Vector, row: number): number => {
  const { data } = flatOf(vector),
    slot = slotIndex(vector, row);
  return data.layout === "varlen" ? (data.offsets[slot + 1] ?? 0) - (data.offsets[slot] ?? 0) : 0;
};
/** The values' bytes, `each` more a row and, for canonical JSONB, the last one's room to grow. */
export function varlenBound(
  vector: Vector,
  rows: Uint16Array,
  count: number,
  each: number,
  canonical = false,
): number {
  let bytes = 0,
    widest = 0;
  for (let k = 0; k < count; k++) {
    const row = rows[k] ?? 0;
    const width = present(vector, row) ? bytesOf(vector, row) : 0;
    bytes += each + width;
    if (width > widest) widest = width;
  }
  return canonical ? bytes + 2 * widest + 16 : bytes;
}

/** A column's values by row, whatever its form. */
export abstract class Slots {
  readonly #validity: Validity | null;
  readonly #codes: Int32Array | null;
  readonly #constant: boolean;
  constructor(vector: Vector) {
    this.#constant = vector.form === "constant";
    this.#validity = vector.form === "constant" ? vector.value.validity : vector.validity;
    this.#codes = vector.form === "dictionary" ? vector.codes : null;
  }
  /** The slot of `flatOf(vector)` holding the row's value, or −1 for NULL. */
  protected slot(row: number): number {
    if (this.#constant) row = 0;
    if (!validAt(this.#validity, row)) return -1;
    return this.#codes === null ? row : (this.#codes[row] ?? 0);
  }
}
/** A TEXT column read by row without a view or a tuple: `read`, then `bytes[start … end)`. */
export class TextColumn extends Slots {
  readonly bytes: Uint8Array;
  readonly #offsets: Int32Array;
  start = 0;
  end = 0;
  constructor(vector: Vector) {
    super(vector);
    const { data } = flatOf(vector);
    if (data.layout !== "varlen") throw new TypeError("Expected a TEXT column");
    this.bytes = data.bytes;
    this.#offsets = data.offsets;
  }
  /** False, with an empty range, for NULL. */
  read(row: number): boolean {
    const slot = this.slot(row);
    this.start = slot < 0 ? 0 : (this.#offsets[slot] ?? 0);
    this.end = slot < 0 ? 0 : (this.#offsets[slot + 1] ?? 0);
    return slot >= 0;
  }
}
class TextPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly bytes: Uint8Array,
    readonly offsets: Int32Array,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    return writeQuoted(this.bytes, this.offsets[slot] ?? 0, this.offsets[slot + 1] ?? 0, out, at);
  }
}
class DocumentPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly bytes: Uint8Array,
    readonly offsets: Int32Array,
    readonly canonical: boolean,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    const start = this.offsets[slot] ?? 0,
      end = this.offsets[slot + 1] ?? 0;
    return this.canonical
      ? canonicalJsonbSync(this.bytes, start, end, out, at)
      : writeBytes(this.bytes, start, end, out, at);
  }
}
export function writeBytes(
  bytes: Uint8Array,
  start: number,
  end: number,
  out: Uint8Array,
  at: number,
): number {
  const length = end - start;
  if (length > COPIED_BYTES) return DECLINED;
  if (out.length - at < length) return NO_ROOM;
  if (length <= SHORT_COPY_BYTES) for (let k = start; k < end; k++) out[at++] = bytes[k] ?? 0;
  else {
    out.set(bytes.subarray(start, end), at);
    at += length;
  }
  return at;
}
class IntegerPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly values: Int32Array | Float64Array,
    readonly width: number,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    if (out.length - at < this.width) return NO_ROOM;
    return writeInteger(this.values[slot] ?? 0, out, at);
  }
}
class FloatPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly values: Float32Array | Float64Array,
    readonly binary: boolean,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    const value = this.values[slot] ?? 0;
    return Number.isFinite(value)
      ? writeFloat(value, this.values instanceof Float32Array, this.binary, out, at)
      : writeAscii(`"${String(value)}"`, out, at);
  }
}
/** NUMERIC below 2^53 at any display scale up to `DOUBLE_SCALE`. */
class DecimalPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly data: DecimalData,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    const special = this.data.specials?.[slot] ?? 0;
    if (special !== 0)
      return writeAscii(
        special === 1 ? '"NaN"' : special === 2 ? '"Infinity"' : '"-Infinity"',
        out,
        at,
      );
    return writeDecimalSlot(this.data, slot, out, at);
  }
}
/** `2024-02-29`, quoted. */
class DatePart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly values: Int32Array,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    const days = this.values[slot] ?? 0,
      end = writeDate(days, out, at + 1);
    if (end < 0) return writeAscii(`"${formatDate(days)}"`, out, at);
    out[at] = 34;
    out[end] = 34;
    return end + 1;
  }
}
/** `2024-02-29T01:02:03.45+00:00`, quoted. */
class TimestampPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly values: Int64Values,
    readonly zoned: boolean,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return writeNull(out, at);
    if (this.values.repr === "safe") {
      let end = writeTimestamp(this.values.values[slot] ?? 0, 84, out, at + 1);
      if (end >= 0 && out.length - end >= 7) {
        if (this.zoned) end = writeAscii("+00:00", out, end);
        out[at] = 34;
        out[end] = 34;
        return end + 1;
      }
    }
    const text = formatSqlTimestamp(int64At(this.values, slot), this.zoned).replace(" ", "T");
    return writeAscii(`"${this.zoned ? text.replace(/\+00(?= BC|$)/u, "+00:00") : text}"`, out, at);
  }
}
/** Kinds whose text the shared formatters give as a short string. */
class FormattedPart implements JsonPart {
  constructor(
    readonly vector: Vector,
    readonly text: (row: number) => string | null,
    readonly bound: number,
  ) {}
  write(row: number, out: Uint8Array, at: number): number {
    if (!present(this.vector, row)) return writeNull(out, at);
    const text = this.text(row);
    return text === null ? DECLINED : writeAscii(text, out, at);
  }
}

/** `vector` as JSON values (JSONB ones with `binary`), or null when only `jsonValue` writes it. */
export function jsonPart(
  vector: Vector,
  binary: boolean,
  rows: Uint16Array,
  count: number,
): JsonPart | null {
  const { data } = flatOf(vector),
    type: PhysicalType = vector.type;
  const fixed = (width: number): number => count * width;
  switch (type.kind) {
    case "text":
    case "enum":
      return data.layout === "varlen"
        ? new TextPart(vector, data.bytes, data.offsets, varlenBound(vector, rows, count, 4))
        : null;
    case "json": {
      // No annotation certifies stored or supplied JSONB bytes as canonical.
      const canonical = binary || type.binary;
      return data.layout === "varlen"
        ? new DocumentPart(
            vector,
            data.bytes,
            data.offsets,
            canonical,
            varlenBound(vector, rows, count, 4, canonical),
          )
        : null;
    }
    case "int32":
      return data.layout === "i32"
        ? new IntegerPart(vector, data.values, INT32_TEXT, fixed(INT32_TEXT))
        : null;
    case "int64":
      return data.layout !== "int64"
        ? null
        : data.values.repr === "safe"
          ? new IntegerPart(vector, data.values.values, INT64_TEXT, fixed(INT64_TEXT))
          : new FormattedPart(
              vector,
              (row) => String(int64At(data.values, slotIndex(vector, row))),
              fixed(INT64_TEXT),
            );
    case "float32":
    case "float64":
      return data.layout === "f32" || data.layout === "f64"
        ? new FloatPart(vector, data.values, binary, fixed(FLOAT_TEXT))
        : null;
    case "decimal":
      return data.layout === "decimal" ? new DecimalPart(vector, data, fixed(FLOAT_TEXT)) : null;
    case "bool":
      return data.layout === "bool"
        ? new FormattedPart(
            vector,
            (row) => (data.values[slotIndex(vector, row)] ? "true" : "false"),
            fixed(5),
          )
        : null;
    case "date":
      return data.layout === "i32" ? new DatePart(vector, data.values, fixed(TEMPORAL_TEXT)) : null;
    case "timestamp":
      return data.layout === "int64"
        ? new TimestampPart(vector, data.values, type.zoned, fixed(TEMPORAL_TEXT))
        : null;
    case "interval":
      return data.layout === "interval"
        ? new FormattedPart(
            vector,
            (row) => {
              const slot = slotIndex(vector, row),
                months = data.months[slot] ?? 0,
                days = data.days[slot] ?? 0,
                micros = int64At(data.micros, slot);
              return isInfiniteInterval(months, days, micros)
                ? null
                : `"${formatSqlInterval(months, days, micros)}"`;
            },
            fixed(INTERVAL_TEXT),
          )
        : null;
    default:
      return null;
  }
}

/** An object key: the value's output text, quoted. A NULL or JSON key is the slow path's error. */
class KeyPart implements JsonPart {
  readonly bound: number;
  constructor(
    readonly vector: Vector,
    readonly part: JsonPart,
    count: number,
  ) {
    this.bound = part.bound + 2 * count;
  }
  write(row: number, out: Uint8Array, at: number): number {
    if (!present(this.vector, row)) return DECLINED;
    if (at >= out.length) return NO_ROOM;
    const start = at;
    // Text, dates and special floats already come quoted.
    out[at] = 34;
    at = this.part.write(row, out, at + 1);
    if (at < 0) return at;
    if (out[start + 1] === 34) {
      out.copyWithin(start, start + 1, at);
      return at - 1;
    }
    if (at >= out.length) return NO_ROOM;
    out[at] = 34;
    return at + 1;
  }
}
function jsonKeyPart(vector: Vector, rows: Uint16Array, count: number): JsonPart | null {
  if (vector.type.kind === "json") return null;
  const part = jsonPart(vector, false, rows, count);
  return part === null ? null : new KeyPart(vector, part, count);
}

/** One result row: the position after it, `NO_ROOM`, `DECLINED` or `IS_NULL`. */
export type JsonRowWriter = JsonPart;

/** Constant bytes around the columns' values. */
class Template implements JsonRowWriter {
  readonly bound: number;
  constructor(
    readonly fixed: readonly Uint8Array[],
    readonly parts: readonly JsonPart[],
    count: number,
  ) {
    this.bound =
      count * fixed.reduce((sum, bytes) => sum + bytes.length, 0) +
      parts.reduce((sum, part) => sum + part.bound, 0);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const { fixed, parts } = this;
    for (let k = 0; k < fixed.length; k++) {
      const bytes = fixed[k] ?? EMPTY;
      const len = bytes.length;
      if (out.length - at < len) return NO_ROOM;
      for (let b = 0; b < len; b++) out[at + b] = bytes[b] ?? 0;
      at += len;
      const part = parts[k];
      if (part === undefined) return at;
      at = part.write(row, out, at);
      if (at < 0) return at;
    }
    return at;
  }
}
const EMPTY = new Uint8Array(0);
const encoder = new TextEncoder();
const COMMON_TEXT = new Map<string, Uint8Array>(
  ["{", "}", ", ", " : ", "[", "]", ":", ",", ",\n "].map((s) => [s, encoder.encode(s)]),
);

/** Collects constant text and columns; a constant's value becomes constant text. */
export class TemplateBuilder {
  readonly #fixed: Uint8Array[] = [];
  readonly #parts: JsonPart[] = [];
  #pending: Uint8Array[] = [];
  constructor(readonly count: number) {}
  text(text: string): void {
    this.bytes(COMMON_TEXT.get(text) ?? encoder.encode(text));
  }
  bytes(bytes: Uint8Array): void {
    this.#pending.push(bytes);
  }
  #flush(): void {
    const all = new Uint8Array(this.#pending.reduce((sum, bytes) => sum + bytes.length, 0));
    let at = 0;
    for (const bytes of this.#pending) {
      all.set(bytes, at);
      at += bytes.length;
    }
    this.#pending = [];
    this.#fixed.push(all);
  }
  part(part: JsonPart): void {
    this.#flush();
    this.#parts.push(part);
  }
  build(): Template {
    this.#flush();
    return new Template(this.#fixed, this.#parts, this.count);
  }
}

const ONE_ROW = new Uint16Array(1);
/** A constant rendered once, or null when it is too wide or only the slow path writes it. */
function rendered(vector: Vector, key: boolean, binary: boolean): Uint8Array | null {
  const part = key ? jsonKeyPart(vector, ONE_ROW, 1) : jsonPart(vector, binary, ONE_ROW, 1);
  if (part === null || part.bound > ORDERED_BYTES) return null;
  // Six bytes at most for each: nothing here reports a lack of room.
  const out = new Uint8Array(6 * part.bound + 64);
  const end = part.write(0, out, 0);
  return end < 0 ? null : out.slice(0, end);
}
const isConstant = (vector: Vector): boolean => vector.form === "constant";

function addValue(
  template: TemplateBuilder,
  vector: Vector,
  key: boolean,
  binary: boolean,
  rows: Uint16Array,
): boolean {
  if (isConstant(vector)) {
    const bytes = rendered(vector, key, binary);
    if (bytes === null) return false;
    template.bytes(bytes);
    return true;
  }
  const part = key
    ? jsonKeyPart(vector, rows, template.count)
    : jsonPart(vector, binary, rows, template.count);
  if (part === null) return false;
  template.part(part);
  return true;
}

/** The decoded key of a rendered constant key, for JSONB's order. */
function constantKey(vector: Vector, quoted: Uint8Array): Uint8Array {
  const { data } = flatOf(vector);
  return data.layout === "varlen"
    ? data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0)
    : quoted.subarray(1, quoted.length - 1);
}
function compareKeys(a: Uint8Array, b: Uint8Array): number {
  if (a.length !== b.length) return a.length - b.length;
  for (let k = 0; k < a.length; k++) {
    const difference = (a[k] ?? 0) - (b[k] ?? 0);
    if (difference !== 0) return difference;
  }
  return 0;
}

/** `jsonb_build_object` whose keys are all constants: one order for every row, found once. */
function orderedObject(
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const members: Array<{
    readonly key: Uint8Array;
    readonly quoted: Uint8Array;
    readonly value: Vector;
  }> = [];
  for (let k = 0; k < vectors.length; k += 2) {
    const key = vectors[k],
      value = vectors[k + 1];
    if (key === undefined || value === undefined) return null;
    const quoted = rendered(key, true, true);
    if (quoted === null) return null;
    members.push({ key: constantKey(key, quoted), quoted, value });
  }
  // The sort is stable: of equal keys the last given comes last, and stays.
  members.sort((a, b) => compareKeys(a.key, b.key));
  const template = new TemplateBuilder(count);
  template.text("{");
  let first = true;
  for (const [k, member] of members.entries()) {
    const next = members[k + 1];
    if (next !== undefined && compareKeys(member.key, next.key) === 0) {
      // Its value is still converted, and may raise.
      if (member.value.type.kind === "json" || member.value.type.kind === "interval") return null;
      continue;
    }
    if (!first) template.text(", ");
    first = false;
    template.bytes(member.quoted);
    template.text(": ");
    if (!addValue(template, member.value, false, true, rows)) return null;
  }
  template.text("}");
  return template.build();
}

/** Room for a document `CanonicalObject` orders: the largest it takes. */
let document: Uint8Array | null = null;
/** `jsonb_build_object` with a column among its keys: each row is written, then ordered. */
class CanonicalObject implements JsonRowWriter {
  readonly bound: number;
  constructor(readonly raw: Template) {
    this.bound = raw.bound;
  }
  write(row: number, out: Uint8Array, at: number): number {
    document ??= new Uint8Array(ORDERED_BYTES);
    const end = this.raw.write(row, document, 0);
    if (end < 0) return DECLINED;
    return canonicalJsonbSync(document, 0, end, out, at);
  }
}

/** `json_array` leaves NULLs out, so its separators depend on the row. */
class PresentArray implements JsonRowWriter {
  readonly bound: number;
  constructor(
    readonly vectors: readonly Vector[],
    readonly parts: readonly JsonPart[],
    count: number,
  ) {
    this.bound = parts.reduce((sum, part) => sum + part.bound + 2 * count, 2 * count);
  }
  write(row: number, out: Uint8Array, at: number): number {
    if (at >= out.length) return NO_ROOM;
    out[at++] = 91;
    let first = true;
    for (let k = 0; k < this.parts.length; k++) {
      const vector = this.vectors[k],
        part = this.parts[k];
      if (vector === undefined || part === undefined || !present(vector, row)) continue;
      if (!first) {
        if (out.length - at < 2) return NO_ROOM;
        out[at++] = 44;
        out[at++] = 32;
      }
      first = false;
      at = part.write(row, out, at);
      if (at < 0) return at;
    }
    if (at >= out.length) return NO_ROOM;
    out[at] = 93;
    return at + 1;
  }
}

/** The rows of `writer` where `vector` holds true (`where` null: is not NULL); the rest NULL. */
class PresentOnly implements JsonRowWriter {
  readonly bound: number;
  constructor(
    readonly writer: JsonRowWriter,
    readonly flag: Vector,
    readonly isBoolean: boolean,
  ) {
    this.bound = writer.bound;
  }
  write(row: number, out: Uint8Array, at: number): number {
    if (!present(this.flag, row)) return IS_NULL;
    if (this.isBoolean) {
      const { data } = flatOf(this.flag);
      if (data.layout !== "bool") return DECLINED;
      if (!data.values[slotIndex(this.flag, row)]) return IS_NULL;
    }
    return this.writer.write(row, out, at);
  }
}

/** Valid JSON text, kept as it is spelled. */
class ValidatedPart extends Slots implements JsonRowWriter {
  readonly #stack = new Uint8Array(64);
  constructor(
    vector: Vector,
    readonly bytes: Uint8Array,
    readonly offsets: Int32Array,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return IS_NULL;
    const start = this.offsets[slot] ?? 0,
      end = this.offsets[slot + 1] ?? 0;
    if (end - start > FAST_JSONB_BYTES) return DECLINED;
    if (out.length - at < end - start) return NO_ROOM;
    // Malformed text raises the same error here as in the resumable validator.
    if (!validateJsonSync(this.bytes, start, end, false, this.#stack)) return DECLINED;
    return writeBytes(this.bytes, start, end, out, at);
  }
}

/** A constant boolean, or null when the rows may differ. */
function constantFlag(vector: Vector | undefined): boolean | null {
  if (vector?.form !== "constant" || !present(vector, 0)) return null;
  const { data } = vector.value;
  return data.layout === "bool" ? (data.values[0] ?? 0) !== 0 : null;
}

/** `row_to_json` and a record inside an aggregate: no spaces, a line per column when pretty. */
function record(
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const [presence] = vectors,
    pretty = constantFlag(vectors[1]);
  if (presence === undefined || pretty === null) return null;
  const template = new TemplateBuilder(count);
  template.text("{");
  for (let k = 2; k < vectors.length; k += 2) {
    const key = vectors[k],
      value = vectors[k + 1];
    if (key === undefined || value === undefined) return null;
    if (k > 2) template.text(pretty ? ",\n " : ",");
    if (!addValue(template, key, true, false, rows)) return null;
    template.text(":");
    if (!addValue(template, value, false, false, rows)) return null;
  }
  template.text("}");
  return new PresentOnly(template.build(), presence, true);
}

function object(
  vectors: readonly Vector[],
  binary: boolean,
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  if (vectors.length % 2 !== 0) return null;
  if (binary && vectors.every((vector, k) => k % 2 === 1 || isConstant(vector)))
    return orderedObject(vectors, rows, count);
  const template = new TemplateBuilder(count);
  template.text("{");
  for (let k = 0; k < vectors.length; k += 2) {
    const key = vectors[k],
      value = vectors[k + 1];
    if (key === undefined || value === undefined) return null;
    if (k > 0) template.text(", ");
    if (!addValue(template, key, true, binary, rows)) return null;
    template.text(" : ");
    if (!addValue(template, value, false, binary, rows)) return null;
  }
  template.text("}");
  const raw = template.build();
  return binary ? new CanonicalObject(raw) : raw;
}

function array(
  vectors: readonly Vector[],
  binary: boolean,
  skipNulls: boolean,
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  if (skipNulls) {
    const parts = vectors.map((vector) => jsonPart(vector, binary, rows, count));
    return parts.every((part) => part !== null) ? new PresentArray(vectors, parts, count) : null;
  }
  const template = new TemplateBuilder(count);
  template.text("[");
  for (const [k, value] of vectors.entries()) {
    if (k > 0) template.text(", ");
    if (!addValue(template, value, false, binary, rows)) return null;
  }
  template.text("]");
  return template.build();
}

/** `document -> key` and `->> key`: a field, or an array's element, of documents up to 64 KiB. */
class FieldPart extends Slots implements JsonPart {
  readonly bound: number;
  readonly #documents: TextColumn;
  readonly #names: TextColumn | null;
  readonly #indexes: Int32Array | null;
  readonly #binary: boolean;
  readonly #depth = new Uint8Array(64);
  readonly #span = new Int32Array(2);
  constructor(
    document: Vector,
    key: Vector,
    readonly text: boolean,
    rows: Uint16Array,
    count: number,
  ) {
    super(key);
    const { data } = flatOf(key);
    this.#documents = new TextColumn(document);
    this.#names = data.layout === "varlen" ? new TextColumn(key) : null;
    this.#indexes = data.layout === "i32" ? data.values : null;
    this.#binary = document.type.kind === "json" && document.type.binary;
    this.bound = Math.min(varlenBound(document, rows, count, 0), FIELD_BYTES * count);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const documents = this.#documents,
      names = this.#names,
      slot = this.slot(row);
    if (!documents.read(row) || slot < 0) return IS_NULL;
    names?.read(row);
    const { bytes, start, end } = documents;
    if (end - start > READ_BYTES) return DECLINED;
    // Stored JSONB is canonical; text and JSON are validated whole before a field is read.
    if (!this.#binary && !validateJsonSync(bytes, start, end, true, this.#depth)) return DECLINED;
    const found = extractJsonFieldSync(
      bytes,
      start,
      end,
      names?.bytes ?? null,
      names?.start ?? 0,
      names?.end ?? 0,
      this.#indexes?.[slot] ?? 0,
      this.#binary,
      this.#span,
    );
    if (found < 0) return DECLINED;
    if (found === 0) return IS_NULL;
    const from = this.#span[0] ?? 0,
      to = this.#span[1] ?? 0;
    if (this.text) {
      if (bytes[from] === 110) return IS_NULL;
      if (bytes[from] === 34) {
        const next = decodeJsonStringSync(bytes, from, to, out, at);
        return next < 0 ? NO_ROOM : next;
      }
    }
    return writeBytes(bytes, from, to, out, at);
  }
}

/** The batch writer of a JSON kernel over these rows, or null when only the slow path has one. */
export function jsonRowWriter(
  fn: string,
  type: PhysicalType,
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const binary = type.kind === "json" && type.binary;
  const [first] = vectors;
  switch (fn) {
    case "json_build_object":
    case "jsonb_build_object":
    case "json_object":
      return object(vectors, binary, rows, count);
    case "json_build_array":
    case "jsonb_build_array":
    case "json_array":
      return array(vectors, binary, fn === "json_array", rows, count);
    case "json_record":
      return binary ? null : record(vectors, rows, count);
    case "to_json":
    case "to_jsonb": {
      const part = first === undefined ? null : jsonPart(first, binary, rows, count);
      return part === null || first === undefined ? null : new PresentOnly(part, first, false);
    }
    case "json_get":
    case "json_get_text": {
      const key = vectors[1];
      return first === undefined || key === undefined
        ? null
        : new FieldPart(first, key, fn === "json_get_text", rows, count);
    }
    case "validate_jsonb": {
      const data = first === undefined ? null : flatOf(first).data;
      return first === undefined || data?.layout !== "varlen"
        ? null
        : new PresentOnly(
            new DocumentPart(
              first,
              data.bytes,
              data.offsets,
              true,
              varlenBound(first, rows, count, 0, true),
            ),
            first,
            false,
          );
    }
    case "validate_json": {
      const data = first === undefined ? null : flatOf(first).data;
      return first === undefined || data?.layout !== "varlen"
        ? null
        : new ValidatedPart(first, data.bytes, data.offsets, varlenBound(first, rows, count, 0));
    }
    default:
      return null;
  }
}
