/**
 * The output text of whole batches of values, joined: `a || b || c`, a cast to TEXT, `concat`,
 * `concat_ws` and `format` with plain `%s`. One writer per argument column, chosen once a batch,
 * puts a value's bytes straight into the result; constants between columns are one byte string.
 * No value becomes a JavaScript string on the way, and nothing is allocated per row.
 *
 * As for `json-parts.ts`, a writer declines what it does not write itself (coefficients past
 * 2^53, a scale past 15, values of a megabyte), and the caller runs the general kernel for it.
 */
import { isBoundedDecimalText } from "../../ir/json-expression.js";
import { formatDate } from "../../temporal.js";
import { formatSqlTimestamp } from "../../temporal-text.js";
import { int64At } from "../../vector/int64.js";
import type { Int64Values, Vector } from "../../vector/vector.js";
import { sqlScalarText } from "../sql-array-text.js";
import { writeDate, writeTimestamp } from "./digits.js";
import {
  DECLINED,
  FLOAT_TEXT,
  INT32_TEXT,
  INT64_TEXT,
  IS_NULL,
  NO_ROOM,
  Slots,
  TemplateBuilder,
  TEMPORAL_TEXT,
  varlenBound,
  writeAscii,
  writeBytes,
  writeDecimalSlot,
  writeFloat,
  writeInteger,
  type JsonPart,
  type JsonRowWriter,
} from "./json-parts.js";
import { coefficientAt, scaleAt, type DecimalData } from "./numeric.js";
import { flatOf, isValidSlot } from "./vectors.js";

/** Formats a bounded finite `NUMERIC(p, s)` (`0 <= s <= p <= 38`) in PostgreSQL decimal notation. */
export function formatBoundedDecimal(coefficient: bigint, scale: number): string {
  const negative = coefficient < 0n;
  const digits = (negative ? -coefficient : coefficient).toString();
  if (scale === 0) return negative ? `-${digits}` : digits;
  const sign = negative ? "-" : "";
  if (digits.length <= scale) return `${sign}0.${"0".repeat(scale - digits.length)}${digits}`;
  const split = digits.length - scale;
  return `${sign}${digits.slice(0, split)}.${digits.slice(split)}`;
}

/** The widest constant that is copied into a batch's fixed text. */
const CONSTANT_BYTES = 4096;

class BytesPart extends Slots implements JsonPart {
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
    return writeBytes(this.bytes, this.offsets[slot] ?? 0, this.offsets[slot + 1] ?? 0, out, at);
  }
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
    if (slot < 0) return IS_NULL;
    if (out.length - at < this.width) return NO_ROOM;
    return writeInteger(this.values[slot] ?? 0, out, at);
  }
}
class FloatPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly values: Float32Array | Float64Array,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return IS_NULL;
    const value = this.values[slot] ?? 0;
    return Number.isFinite(value)
      ? writeFloat(value, this.values instanceof Float32Array, false, out, at)
      : writeAscii(String(value), out, at);
  }
}
class DecimalPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly data: DecimalData,
    readonly bound: number,
    /** Declared `NUMERIC(p, s)` with `0 <= s <= p <= 38`: fits in `BOUNDED_TEXT_WIDTH` without declining. */
    readonly bounded: boolean,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    if (slot < 0) return IS_NULL;
    const special = this.data.specials?.[slot] ?? 0;
    if (special !== 0)
      return writeAscii(special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity", out, at);
    const end = writeDecimalSlot(this.data, slot, out, at);
    if (end !== DECLINED || !this.bounded) return end;
    return writeAscii(
      formatBoundedDecimal(coefficientAt(this.data, slot), scaleAt(this.data, slot)),
      out,
      at,
    );
  }
}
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
    if (slot < 0) return IS_NULL;
    const days = this.values[slot] ?? 0,
      end = writeDate(days, out, at);
    return end >= 0 ? end : writeAscii(formatDate(days), out, at);
  }
}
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
    if (slot < 0) return IS_NULL;
    if (this.values.repr === "safe") {
      const end = writeTimestamp(this.values.values[slot] ?? 0, 32, out, at);
      if (end >= 0) return this.zoned ? writeAscii("+00", out, end) : end;
    }
    return writeAscii(formatSqlTimestamp(int64At(this.values, slot), this.zoned), out, at);
  }
}
/** Kinds whose text the shared formatters give as a short ASCII string. */
class FormattedPart extends Slots implements JsonPart {
  constructor(
    vector: Vector,
    readonly text: (slot: number) => string,
    readonly bound: number,
  ) {
    super(vector);
  }
  write(row: number, out: Uint8Array, at: number): number {
    const slot = this.slot(row);
    return slot < 0 ? IS_NULL : writeAscii(this.text(slot), out, at);
  }
}

/**
 * `vector`'s values as PostgreSQL's output functions print them, `IS_NULL` for a NULL; null when
 * only the general kernels print them. A cast prints a boolean as a word, `concat` as `t` or `f`.
 */
export function textPart(
  vector: Vector,
  rows: Uint16Array,
  count: number,
  words: boolean,
): JsonPart | null {
  const { data } = flatOf(vector),
    { type } = vector;
  switch (type.kind) {
    case "text":
    case "enum":
      return data.layout === "varlen"
        ? new BytesPart(vector, data.bytes, data.offsets, varlenBound(vector, rows, count, 0))
        : null;
    case "int32":
      return data.layout === "i32"
        ? new IntegerPart(vector, data.values, INT32_TEXT, count * INT32_TEXT)
        : null;
    case "int64":
      return data.layout !== "int64"
        ? null
        : data.values.repr === "safe"
          ? new IntegerPart(vector, data.values.values, INT64_TEXT, count * INT64_TEXT)
          : new FormattedPart(
              vector,
              (slot) => String(int64At(data.values, slot)),
              count * INT64_TEXT,
            );
    case "float32":
    case "float64":
      return data.layout === "f32" || data.layout === "f64"
        ? new FloatPart(vector, data.values, count * FLOAT_TEXT)
        : null;
    case "decimal": {
      if (data.layout !== "decimal") return null;
      const bounded = isBoundedDecimalText(type);
      // Bounded NUMERIC(p, s) (0 <= s <= p <= 38) prints at most p + 3 bytes (`-0.` + p digits),
      // and writeDecimalSlot requires at least FLOAT_TEXT bytes of trailing room.
      const width = bounded ? Math.max(FLOAT_TEXT, (type.precision ?? 38) + 3) : FLOAT_TEXT;
      return new DecimalPart(vector, data, count * width, bounded);
    }
    case "bool":
      return data.layout === "bool"
        ? new FormattedPart(
            vector,
            words
              ? (slot) => (data.values[slot] ? "true" : "false")
              : (slot) => (data.values[slot] ? "t" : "f"),
            count * 5,
          )
        : null;
    case "date":
      return data.layout === "i32"
        ? new DatePart(vector, data.values, count * TEMPORAL_TEXT)
        : null;
    case "timestamp":
      return data.layout === "int64"
        ? new TimestampPart(vector, data.values, type.zoned, count * TEMPORAL_TEXT)
        : null;
    case "time":
      return data.layout === "int64"
        ? new FormattedPart(
            vector,
            (slot) => sqlScalarText(int64At(data.values, slot), type),
            count * TEMPORAL_TEXT,
          )
        : null;
    default:
      return null;
  }
}

const ONE_ROW = new Uint16Array(1);
/** A constant's text; `IS_NULL` for NULL; null when it is wide or only the general kernel's. */
function constantText(vector: Vector, words: boolean): Uint8Array | typeof IS_NULL | null {
  if (!isValidSlot(vector, 0)) return IS_NULL;
  const part = textPart(vector, ONE_ROW, 1, words);
  if (part === null || part.bound > CONSTANT_BYTES) return null;
  const out = new Uint8Array(part.bound),
    end = part.write(0, out, 0);
  return end < 0 ? null : out.subarray(0, end);
}

const ALL_NULL: JsonRowWriter = { bound: 0, write: () => IS_NULL };

/** Every value in order; NULL when one of them is (`||`, a cast). */
export function strictTextWriter(
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const template = new TemplateBuilder(count);
  for (const vector of vectors) {
    if (vector.form === "constant") {
      const text = constantText(vector, true);
      // The other operands are evaluated already, so their errors came first, as in PostgreSQL.
      if (text === IS_NULL) return ALL_NULL;
      if (text !== null) {
        template.bytes(text);
        continue;
      }
    }
    const part = textPart(vector, rows, count, true);
    if (part === null) return null;
    template.part(part);
  }
  return template.build();
}

/** Every value in order, a NULL as no text: `concat`, and `format` with plain `%s`. */
class PresentText implements JsonRowWriter {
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
      const bytes = fixed[k];
      if (bytes !== undefined) {
        if (out.length - at < bytes.length) return NO_ROOM;
        for (const byte of bytes) out[at++] = byte;
      }
      const part = parts[k];
      if (part === undefined) return at;
      const next = part.write(row, out, at);
      if (next >= 0) at = next;
      else if (next !== IS_NULL) return next;
    }
    return at;
  }
}
/** `pieces` are constant text or a column. */
function presentText(
  pieces: ReadonlyArray<Uint8Array | Vector>,
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const fixed: Uint8Array[] = [],
    parts: JsonPart[] = [];
  let pending: Uint8Array[] = [];
  const flush = (): void => {
    const all = new Uint8Array(pending.reduce((sum, bytes) => sum + bytes.length, 0));
    let at = 0;
    for (const bytes of pending) {
      all.set(bytes, at);
      at += bytes.length;
    }
    pending = [];
    fixed.push(all);
  };
  for (const piece of pieces) {
    const text =
      piece instanceof Uint8Array
        ? piece
        : piece.form === "constant"
          ? constantText(piece, false)
          : null;
    if (text === IS_NULL) continue;
    if (text !== null) {
      pending.push(text);
      continue;
    }
    const part = textPart(piece as Vector, rows, count, false);
    if (part === null) return null;
    flush();
    parts.push(part);
  }
  flush();
  return new PresentText(fixed, parts, count);
}
/** `concat_ws`: the separator goes between two values that are not NULL. */
class SeparatedText implements JsonRowWriter {
  readonly bound: number;
  constructor(
    readonly separator: Uint8Array,
    readonly parts: readonly JsonPart[],
    count: number,
  ) {
    this.bound =
      parts.reduce((sum, part) => sum + part.bound, 0) +
      count * Math.max(0, parts.length - 1) * separator.length;
  }
  write(row: number, out: Uint8Array, at: number): number {
    const { separator } = this;
    // `at` moves past a separator only with the value after it.
    let first = true;
    for (const part of this.parts) {
      let start = at;
      if (!first) {
        if (out.length - at < separator.length) return NO_ROOM;
        for (const byte of separator) out[start++] = byte;
      }
      const next = part.write(row, out, start);
      if (next === IS_NULL) continue;
      if (next < 0) return next;
      at = next;
      first = false;
    }
    return at;
  }
}
/** A constant as a column, so that a separator goes around it as around any other value. */
class ConstantPart implements JsonPart {
  readonly bound: number;
  constructor(
    readonly text: Uint8Array | typeof IS_NULL,
    count: number,
  ) {
    this.bound = text === IS_NULL ? 0 : count * text.length;
  }
  write(_row: number, out: Uint8Array, at: number): number {
    if (this.text === IS_NULL) return IS_NULL;
    if (out.length - at < this.text.length) return NO_ROOM;
    for (const byte of this.text) out[at++] = byte;
    return at;
  }
}
function separatedWriter(
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const [separator] = vectors;
  // A separator from a column is rare: the general kernel reads it.
  if (separator?.form !== "constant") return null;
  const between = constantText(separator, false);
  if (between === null) return null;
  if (between === IS_NULL) return ALL_NULL;
  const parts: JsonPart[] = [];
  for (const vector of vectors.slice(1)) {
    const text = vector.form === "constant" ? constantText(vector, false) : null;
    const part =
      text === null ? textPart(vector, rows, count, false) : new ConstantPart(text, count);
    if (part === null) return null;
    parts.push(part);
  }
  return new SeparatedText(between, parts, count);
}

const PERCENT = 37;
/** `format` whose template is one constant of plain text, `%%` and `%s`; null for any other. */
function formatWriter(
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  const [template] = vectors;
  if (template?.form !== "constant") return null;
  const text = constantText(template, false);
  if (text === null) return null;
  if (text === IS_NULL) return ALL_NULL;
  const pieces: Array<Uint8Array | Vector> = [];
  let start = 0,
    next = 1;
  for (let at = 0; at < text.length; at++) {
    if (text[at] !== PERCENT) continue;
    const kind = text[at + 1];
    if (kind === PERCENT) pieces.push(text.subarray(start, at + 1));
    else if (kind === 115) {
      const value = vectors[next++];
      // Too few arguments is the general kernel's error.
      if (value === undefined) return null;
      pieces.push(text.subarray(start, at), value);
    } else return null;
    start = at + 2;
    at++;
  }
  pieces.push(text.subarray(start));
  return presentText(pieces, rows, count);
}

/** The functions `joinedTextWriter` may have a writer for. */
export const JOINED_TEXT: ReadonlySet<string> = new Set(["concat", "concat_ws", "format"]);
/** The batch writer of a function that joins its arguments' text, or null for the others. */
export function joinedTextWriter(
  fn: string,
  vectors: readonly Vector[],
  rows: Uint16Array,
  count: number,
): JsonRowWriter | null {
  switch (fn) {
    case "concat":
      return presentText(vectors, rows, count);
    case "concat_ws":
      return separatedWriter(vectors, rows, count);
    case "format":
      return formatWriter(vectors, rows, count);
    default:
      return null;
  }
}
