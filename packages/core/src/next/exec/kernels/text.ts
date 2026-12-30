/**
 * String/text scalar kernels and GREATEST/LEAST, matching PostgreSQL's semantics and SQLSTATEs.
 *
 * Every variable-width text output charges its byte buffer to `OutputArena`, registers an
 * `onVarlenRetire` hook so bytes return to the governor when the batch retires, and enforces a
 * bounded maximum output size (`MAX_TEXT_OUTPUT_BYTES`, SQLSTATE `54000`) before allocating so
 * expanding functions (`repeat`, `lpad`, `rpad`, `replace`, `concat`, `format`) never cause
 * unbounded JS heap growth.
 */
import type { PhysicalType } from "../../types.js";
import { layoutOf } from "../../types.js";
import { int64At, MAX_SAFE } from "../../vector/int64.js";
import type {
  Batch,
  FlatVector,
  Int64Values,
  Selection,
  Vector,
  VectorData,
} from "../../vector/vector.js";
import { likeEscape } from "../../../like-escape.js";
import { encodeUtf8Into } from "../../utf8.js";
import { sqlScalarText } from "../sql-array-text.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { slotOrder } from "./compare.js";
import { intervalSlotOrder } from "./interval-compare.js";
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "./numeric.js";
import { slotSpan, structuralOrder, type StructuralOrder } from "./structural-order.js";
import { DECLINED, IS_NULL, TextColumn, type JsonRowWriter } from "./json-parts.js";
import { md5Into } from "./md5.js";
import { indexOfBytes, TEXT_WRITERS, textWriter } from "./text-bytes.js";
import { JOINED_TEXT, joinedTextWriter } from "./text-parts.js";
import {
  ascendingSelection,
  copyFixedSlot,
  countIn,
  ExpressionMemoryError,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

/** Maximum single-row or batch varlen text output (64 MiB) before SQLSTATE 54000 refusal. */
export const MAX_TEXT_OUTPUT_BYTES = 64 * 1024 * 1024;

/** PostgreSQL 18 keywords that require quoting in quote_ident / format('%I'). */
const QUOTED_IDENT_KEYWORDS = new Set(
  "all analyse analyze and any array as asc asymmetric authorization between bigint binary bit boolean both case cast char character check coalesce collate collation column concurrently constraint create cross current_catalog current_date current_role current_schema current_time current_timestamp current_user dec decimal default deferrable desc distinct do else end except exists extract false fetch float for foreign freeze from full grant greatest group grouping having ilike in initially inner inout int integer intersect interval into is isnull join json json_array json_arrayagg json_exists json_object json_objectagg json_query json_scalar json_serialize json_table json_value lateral leading least left like limit localtime localtimestamp merge_action national natural nchar none normalize not notnull null nullif numeric offset on only or order out outer overlaps overlay placing position precision primary real references returning right row select session_user setof similar smallint some substring symmetric system_user table tablesample then time timestamp to trailing treat trim true union unique user using values varchar variadic verbose when where window with xmlattributes xmlconcat xmlelement xmlexists xmlforest xmlnamespaces xmlparse xmlpi xmlroot xmlserialize xmltable".split(
    " ",
  ),
);

function minimallyQuoteSqlIdentifier(identifier: string): string {
  return /^[a-z_][a-z0-9_]*$/.test(identifier) && !QUOTED_IDENT_KEYWORDS.has(identifier)
    ? identifier
    : `"${identifier.replaceAll('"', '""')}"`;
}

/** Fills unselected varlen offset slots `(filled, upto]` with `at` so offsets stay monotone. */
export function fillVarlenOffsetGap(
  offsets: Int32Array,
  filled: number,
  upto: number,
  at: number,
): void {
  if (upto > filled) offsets.fill(at, filled + 1, upto + 1);
}

/**
 * Writes monotone varlen `offsets` over ascending selected rows, gap-filling unselected slots
 * with empty ranges so every slot `[row, row + 1)` stays valid without touching unselected rows.
 * `writeRow(row, at)` writes row `row` starting at byte offset `at` and returns the new offset.
 */
export function writeSelectedVarlenOffsets(
  offsets: Int32Array,
  length: number,
  rows: ArrayLike<number>,
  count: number,
  writeRow: (row: number, at: number) => number,
): void {
  let at = 0;
  let filled = 0;
  offsets[0] = 0;
  for (let k = 0; k < count; k++) {
    const row = rows[k] ?? 0;
    if (row > filled) offsets.fill(at, filled + 1, row + 1);
    at = writeRow(row, at);
    offsets[row + 1] = at;
    filled = row + 1;
  }
  if (length > filled) offsets.fill(at, filled + 1, length + 1);
}

const EMPTY = new Uint8Array(0);
const UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });
const HEX = "0123456789abcdef";
const SAFE_BIG = BigInt(MAX_SAFE);

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

export function readBytes(vector: Vector, row: number): Uint8Array {
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data as VarlenData;
  return data.bytes.subarray(data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
}

export function readText(vector: Vector, row: number): string {
  const bytes = readBytes(vector, row);
  return bytes.length === 0 ? "" : UTF8_DECODER.decode(bytes);
}

export function readInt32(vector: Vector, row: number): number {
  const [flat, slot] = slotOf(vector, row);
  return (flat.data as { values: Int32Array }).values[slot] ?? 0;
}

/** Measures UTF-8 byte length of a JS string without allocating. */
export function utf8ByteLength(value: string): number {
  let bytes = 0;
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i);
    if (c < 128) bytes++;
    else if (c < 2048) bytes += 2;
    else if (
      c >= 0xd800 &&
      c <= 0xdbff &&
      value.charCodeAt(i + 1) >= 0xdc00 &&
      value.charCodeAt(i + 1) <= 0xdfff
    ) {
      bytes += 4;
      i++;
    } else bytes += 3;
  }
  return bytes;
}

/** Counts UTF-8 Unicode code points directly from UTF-8 bytes (no string allocation). */
function utf8CodePointCount(bytes: Uint8Array, start = 0, end = bytes.length): number {
  let count = end - start;
  // Every byte that is NOT a continuation byte (10xxxxxx) starts a code point.
  for (let k = start; k < end; k++) if (((bytes[k] ?? 0) & 0xc0) === 0x80) count--;
  return count;
}

function codePointsOf(text: string): string[] {
  return Array.from(text);
}

function checkTextLimit(bytes: number, fn: string): void {
  if (bytes > MAX_TEXT_OUTPUT_BYTES)
    throw new ExecutionError(
      `${fn} result exceeds maximum allowed text size`,
      "MINNOW_TEXT_SIZE",
      "54000",
    );
}

/** Formats a decimal coefficient/scale as PostgreSQL numeric_out text. */
function formatDecimalText(data: DecimalData, slot: number): string {
  const sp = specialAt(data, slot);
  if (sp === 1) return "NaN";
  if (sp === 2) return "Infinity";
  if (sp === 3) return "-Infinity";
  const coeff = coefficientAt(data, slot);
  const scale = scaleAt(data, slot);
  const neg = coeff < 0n;
  const digits = (neg ? -coeff : coeff).toString();
  if (scale === 0) return neg ? `-${digits}` : digits;
  const padded = digits.length <= scale ? digits.padStart(scale + 1, "0") : digits;
  const cut = padded.length - scale;
  return `${neg ? "-" : ""}${padded.slice(0, cut)}.${padded.slice(cut)}`;
}

/** Renders any SQL vector slot as PostgreSQL text for CONCAT / CONCAT_WS / FORMAT. */
function renderAnySlot(vector: Vector, row: number): string {
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data;
  switch (data.layout) {
    case "bool":
      // PostgreSQL boolout renders 't'/'f' inside concat/format.
      return data.values[slot] !== 0 ? "t" : "f";
    case "varlen": {
      const bytes = data.bytes.subarray(data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
      if (vector.type.kind === "bytes") {
        let hex = "\\x";
        for (const b of bytes) {
          hex += HEX.charAt(b >>> 4) + HEX.charAt(b & 15);
        }
        return hex;
      }
      return UTF8_DECODER.decode(bytes);
    }
    case "decimal":
      return formatDecimalText(data, slot);
    case "int64":
      return sqlScalarText(int64At(data.values, slot), vector.type);
    case "fixed16":
      return sqlScalarText(data.bytes.subarray(slot * 16, slot * 16 + 16), vector.type);
    case "interval":
      return sqlScalarText(
        {
          months: data.months[slot] ?? 0,
          days: data.days[slot] ?? 0,
          micros: int64At(data.micros, slot),
        },
        vector.type,
      );
    case "i32":
    case "f32":
    case "f64":
      return sqlScalarText(data.values[slot] ?? 0, vector.type);
  }
}

/** Reusable governor-charged varlen text output assembler. */
export class VarlenTextOut {
  readonly #arena: OutputArena;
  readonly #offsets: Int32Array;
  readonly #validity: Uint32Array;
  readonly #values: Array<string | Uint8Array | null>;
  readonly #out: FlatVector;
  readonly #data: { layout: "varlen"; bytes: Uint8Array; offsets: Int32Array };
  #bytes: Uint8Array = EMPTY;

  constructor(
    readonly type: PhysicalType,
    arena: OutputArena,
  ) {
    this.#arena = arena;
    const capacity = arena.capacity;
    this.#validity = arena.validity();
    arena.take(4 * (capacity + 1) + capacity);
    this.#offsets = new Int32Array(capacity + 1);
    this.#values = new Array<string | Uint8Array | null>(capacity).fill(null);
    this.#data = { layout: "varlen", bytes: this.#bytes, offsets: this.#offsets };
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: this.#data,
    };
    arena.onVarlenRetire(() => {
      const size = this.#bytes.length;
      this.#bytes = EMPTY;
      this.#data.bytes = EMPTY;
      this.#values.fill(null);
      if (size > 0) arena.giveVarlen(size);
    });
  }

  /** Room for `size` bytes, keeping `kept` of them; false when it is refused. */
  #grow(size: number, kept: number): boolean {
    if (size > MAX_TEXT_OUTPUT_BYTES) return false;
    if (!this.#arena.exactVarlenGrowth) size = Math.max(size, 2 * this.#bytes.length);
    try {
      this.#arena.takeVarlen(size);
    } catch (error) {
      if (error instanceof ExpressionMemoryError) return false;
      throw error;
    }
    const grown = new Uint8Array(size);
    if (kept > 0) grown.set(this.#bytes.subarray(0, kept));
    if (this.#bytes.length > 0) this.#arena.giveVarlen(this.#bytes.length);
    this.#bytes = grown;
    this.#data.bytes = grown;
    return true;
  }
  /**
   * The rows by a one-pass writer, or null to `build` them: there is no room at once for its
   * bound, which can be more than the exact result, or it declined a row and no `rest` is given.
   * `rest` computes one declined row.
   */
  write(
    length: number,
    selection: Selection | null,
    writer: JsonRowWriter,
    rest?: (row: number) => string | Uint8Array | null,
  ): FlatVector | null {
    const { bound } = writer;
    if (this.#bytes.length < bound && !this.#grow(bound, 0)) return null;
    const ascending = ascendingSelection(selection),
      rows = rowsIn(ascending),
      count = countIn(ascending, length),
      offsets = this.#offsets,
      validity = this.#validity;
    validity.fill(0);
    let at = 0,
      filled = 0,
      /** What the declined rows took: no part of the bound was meant for them. */
      extra = 0;
    offsets[0] = 0;
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      fillVarlenOffsetGap(offsets, filled, row, at);
      let next = writer.write(row, this.#bytes, at);
      if (next === DECLINED && rest !== undefined) {
        const value = rest(row);
        if (value === null) next = IS_NULL;
        else {
          const size = typeof value === "string" ? utf8ByteLength(value) : value.length;
          extra += size;
          if (this.#bytes.length < bound + extra && !this.#grow(bound + extra, at)) return null;
          if (typeof value === "string") encodeUtf8Into(value, this.#bytes.subarray(at), size);
          else this.#bytes.set(value, at);
          next = at + size;
        }
      }
      if (next >= 0) {
        at = next;
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
      } else if (next !== IS_NULL) return null;
      offsets[row + 1] = at;
      filled = row + 1;
    }
    fillVarlenOffsetGap(offsets, filled, length, at);
    this.#out.length = length;
    this.#out.validity = validity;
    return this.#out;
  }

  /** Evaluates `compute(row)` for every active row and assembles monotone UTF-8 output. */
  build(
    length: number,
    selection: Selection | null,
    fn: string,
    compute: (row: number) => string | Uint8Array | null,
  ): FlatVector {
    // Only selected rows cost work: an evaluation of one row of a wide batch (a JSON host
    // replays expressions row by row) must not pay for the whole batch.
    const ascending = ascendingSelection(selection);
    const rows = rowsIn(ascending);
    const count = countIn(ascending, length);
    const values = this.#values;
    this.#validity.fill(0);
    let total = 0;
    try {
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        const val = compute(row);
        values[row] = val;
        if (val !== null) {
          const len = typeof val === "string" ? utf8ByteLength(val) : val.length;
          total += len;
          checkTextLimit(total, fn);
          this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
        }
      }
      if (this.#bytes.length < total) {
        const size = this.#arena.exactVarlenGrowth
          ? total
          : Math.max(total, 2 * this.#bytes.length);
        this.#arena.takeVarlen(size);
        if (this.#bytes.length > 0) this.#arena.giveVarlen(this.#bytes.length);
        this.#bytes = new Uint8Array(size);
        this.#data.bytes = this.#bytes;
      }
      const bytes = this.#bytes;
      writeSelectedVarlenOffsets(this.#offsets, length, rows, count, (row, at) => {
        const val = values[row];
        if (val !== null && val !== undefined) {
          if (typeof val === "string") {
            if (val.length > 0) at += encodeUtf8Into(val, bytes.subarray(at));
          } else if (val.length > 0) {
            bytes.set(val, at);
            at += val.length;
          }
          values[row] = null;
        }
        return at;
      });
    } catch (error) {
      values.fill(null);
      throw error;
    }
    this.#out.length = length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

// --- Pure string operation helpers -------------------------------------------------------

function substrPg(str: string, start: number, count?: number): string {
  if (count !== undefined && count < 0)
    throw new ExecutionError(
      "negative substring length not allowed",
      "MINNOW_SUBSTRING_ERROR",
      "22011",
    );
  const chars = codePointsOf(str);
  const len = chars.length;
  if (count === undefined) {
    if (start <= 1) return str;
    if (start > len) return "";
    return chars.slice(start - 1).join("");
  }
  const end1 = start + count;
  const from = Math.max(1, start) - 1;
  const to = Math.max(from, Math.min(len, end1 - 1));
  return chars.slice(from, to).join("");
}

function trimPg(str: string, chars: string, side: "both" | "left" | "right"): string {
  const src = codePointsOf(str);
  const set = new Set(codePointsOf(chars));
  let start = 0;
  let end = src.length;
  if (side === "both" || side === "left") {
    while (start < end && set.has(src[start] ?? "")) start++;
  }
  if (side === "both" || side === "right") {
    while (end > start && set.has(src[end - 1] ?? "")) end--;
  }
  return src.slice(start, end).join("");
}

function padPg(str: string, targetLen: number, fill: string, left: boolean, fn: string): string {
  if (targetLen <= 0) return "";
  const src = codePointsOf(str);
  if (src.length >= targetLen) return src.slice(0, targetLen).join("");
  const fillChars = codePointsOf(fill);
  if (fillChars.length === 0) return str;
  const need = targetLen - src.length;
  const fullCopies = Math.floor(need / fillChars.length);
  const rem = need % fillChars.length;
  const remBytes = rem === 0 ? 0 : utf8ByteLength(fillChars.slice(0, rem).join(""));
  // Bound exact UTF-8 output bytes BEFORE allocating pad buffer.
  checkTextLimit(utf8ByteLength(str) + fullCopies * utf8ByteLength(fill) + remBytes, fn);
  const padStr = fill.repeat(fullCopies) + fillChars.slice(0, rem).join("");
  const result = left ? padStr + str : str + padStr;
  checkTextLimit(utf8ByteLength(result), fn);
  return result;
}

function replacePg(str: string, from: string, to: string): string {
  if (from.length === 0) return str;
  // Count occurrences first to guard output size before allocating.
  const srcBytes = utf8ByteLength(str);
  const fromBytes = utf8ByteLength(from);
  const toBytes = utf8ByteLength(to);
  if (toBytes > fromBytes) {
    let count = 0;
    let pos = 0;
    while ((pos = str.indexOf(from, pos)) !== -1) {
      count++;
      pos += from.length;
    }
    checkTextLimit(srcBytes + count * (toBytes - fromBytes), "replace");
  }
  return str.split(from).join(to);
}

function quoteLiteralPg(text: string): string {
  const escaped = text.replace(/'/g, "''");
  return escaped.includes("\\") ? `E'${escaped.replace(/\\/g, "\\\\")}'` : `'${escaped}'`;
}

function formatPg(template: string, vectors: readonly Vector[], row: number): string {
  let next = 0;
  let totalBytes = 0;
  const parts: string[] = [];
  const pushPart = (s: string) => {
    totalBytes += utf8ByteLength(s);
    checkTextLimit(totalBytes, "format");
    parts.push(s);
  };
  for (let cursor = 0; cursor < template.length;) {
    const pct = template.indexOf("%", cursor);
    if (pct < 0) {
      pushPart(template.slice(cursor));
      break;
    }
    if (pct > cursor) pushPart(template.slice(cursor, pct));
    if (template[pct + 1] === "%") {
      pushPart("%");
      cursor = pct + 2;
      continue;
    }
    // PostgreSQL format specifier: %[position$][flags][width]type (width may be * or *n$)
    const m = /^%(?:(\d+)\$)?(-)?(\*(?:(\d+)\$)?|\d+)?([sIL])/u.exec(template.slice(pct));
    if (m === null)
      throw new ExecutionError(
        "unterminated format() type specifier",
        "MINNOW_INVALID_PARAMETER",
        "22023",
      );
    const [, posStr, minusFlag, widthSpec, widthPosStr, kind] = m;
    let width = 0;
    if (widthSpec?.startsWith("*")) {
      const wIdx = widthPosStr === undefined ? next : Number(widthPosStr) - 1;
      if (!Number.isSafeInteger(wIdx) || wIdx < 0)
        throw new ExecutionError(
          "argument position must be >= 1",
          "MINNOW_INVALID_PARAMETER",
          "22023",
        );
      const wVec = vectors[wIdx];
      if (wVec === undefined)
        throw new ExecutionError(
          "too few arguments for format()",
          "MINNOW_INVALID_PARAMETER",
          "22023",
        );
      if (!isValidSlot(wVec, row))
        throw new ExecutionError(
          "width argument cannot be null",
          "MINNOW_INVALID_PARAMETER",
          "22023",
        );
      width = Number(renderAnySlot(wVec, row));
      next = wIdx + 1; // The next bare `%s` or `*` takes the argument after this one.
    } else if (widthSpec !== undefined) {
      width = Number(widthSpec);
    }
    const argIndex = posStr === undefined ? next : Number(posStr) - 1;
    if (!Number.isSafeInteger(argIndex) || argIndex < 0)
      throw new ExecutionError(
        "argument position must be >= 1",
        "MINNOW_INVALID_PARAMETER",
        "22023",
      );
    const vec = vectors[argIndex];
    if (vec === undefined)
      throw new ExecutionError(
        "too few arguments for format()",
        "MINNOW_INVALID_PARAMETER",
        "22023",
      );
    next = argIndex + 1;
    const valid = isValidSlot(vec, row);
    let rendered: string;
    if (kind === "s") {
      rendered = valid ? renderAnySlot(vec, row) : "";
    } else if (kind === "I") {
      if (!valid)
        throw new ExecutionError(
          "null values cannot be formatted as an SQL identifier",
          "MINNOW_NULL_VALUE_NOT_ALLOWED",
          "22004",
        );
      rendered = minimallyQuoteSqlIdentifier(renderAnySlot(vec, row));
    } else {
      rendered = valid ? quoteLiteralPg(renderAnySlot(vec, row)) : "NULL";
    }
    const leftAlign = minusFlag === "-" || width < 0;
    const absWidth = Math.abs(width);
    if (absWidth > 0) {
      const cpLen = codePointsOf(rendered).length;
      if (cpLen < absWidth) {
        const pad = absWidth - cpLen;
        checkTextLimit(totalBytes + utf8ByteLength(rendered) + pad, "format");
        rendered = leftAlign ? rendered + " ".repeat(pad) : " ".repeat(pad) + rendered;
      }
    }
    pushPart(rendered);
    cursor = pct + m[0].length;
  }
  return parts.join("");
}

/** PostgreSQL simple 1-to-1 Unicode uppercase (no ligature/multi-char expansions, ß -> ẞ). */
function pgUpperChar(ch: string): string {
  if (ch === "ß") return "ẞ";
  const mapped = ch.toUpperCase();
  return Array.from(mapped).length === 1 ? mapped : ch;
}

/** PostgreSQL simple 1-to-1 Unicode lowercase (no context-sensitive final sigma or combining dot). */
function pgLowerChar(ch: string): string {
  if (ch === "İ") return "i";
  const mapped = ch.toLowerCase();
  return Array.from(mapped).length === 1 ? mapped : ch;
}

function pgCase(value: string, upper: boolean): string {
  if (!/[^\x20-\x7e]/u.test(value)) return upper ? value.toUpperCase() : value.toLowerCase();
  let out = "";
  for (const ch of value) out += upper ? pgUpperChar(ch) : pgLowerChar(ch);
  return out;
}

function pgInitcap(value: string): string {
  let out = "";
  let inWord = false;
  for (const ch of value) {
    const isAlnum = /[\p{L}\p{N}]/u.test(ch);
    if (!isAlnum) {
      inWord = false;
      out += ch;
    } else if (!inWord) {
      inWord = true;
      out += pgUpperChar(ch);
    } else {
      out += pgLowerChar(ch);
    }
  }
  return out;
}

// --- Compiled Text Kernels ---------------------------------------------------------------

type TextCompute = (vecs: readonly Vector[], row: number) => string | Uint8Array | null;

/** UTF-8 byte offset after `n` code points from `from` (at most `end`). */
function codePointOffset(bytes: Uint8Array, from: number, end: number, n: number): number {
  let at = from;
  for (let k = 0; k < n && at < end; k++) {
    const b = bytes[at] ?? 0;
    at += b < 0x80 ? 1 : b < 0xe0 ? 2 : b < 0xf0 ? 3 : 4;
  }
  return at < end ? at : end;
}

/** `substrPg` over UTF-8 bytes: a view of the input, never a decoded string. */
function substrBytes(bytes: Uint8Array, start: number, count: number | undefined): Uint8Array {
  if (count !== undefined && count < 0)
    throw new ExecutionError(
      "negative substring length not allowed",
      "MINNOW_SUBSTRING_ERROR",
      "22011",
    );
  const end = bytes.length;
  const from = codePointOffset(bytes, 0, end, Math.max(1, start) - 1);
  if (count === undefined) return start <= 1 ? bytes : bytes.subarray(from);
  // Characters [max(1, start) - 1, start + count - 1), clamped to the text.
  const last = start + count - 1;
  const first = Math.max(1, start) - 1;
  if (last <= first) return EMPTY;
  return bytes.subarray(from, codePointOffset(bytes, from, end, last - first));
}

/** `left`/`right` over UTF-8 bytes (a view of the input). */
function sideBytes(bytes: Uint8Array, n: number, left: boolean): Uint8Array {
  const end = bytes.length;
  if (left && n >= 0) return bytes.subarray(0, codePointOffset(bytes, 0, end, n));
  const length = utf8CodePointCount(bytes);
  if (left) return bytes.subarray(0, codePointOffset(bytes, 0, end, Math.max(0, length + n)));
  const skip = n >= 0 ? Math.max(0, length - n) : Math.min(length, -n);
  return bytes.subarray(codePointOffset(bytes, 0, end, skip));
}

/** PostgreSQL lower/upper of ASCII bytes (every ASCII character maps within ASCII), or null for
 * a non-ASCII byte (`pgCase` then decides). Under collation "C" (`only`) such a byte has no case. */
function asciiCase(bytes: Uint8Array, upper: boolean, only: true): Uint8Array;
function asciiCase(bytes: Uint8Array, upper: boolean, only?: boolean): Uint8Array | null;
function asciiCase(bytes: Uint8Array, upper: boolean, only = false): Uint8Array | null {
  const from = upper ? 97 : 65,
    shift = upper ? -32 : 32;
  let changed = -1;
  for (let i = 0; i < bytes.length; i++) {
    const b = bytes[i] ?? 0;
    if (b >= 0x80 && !only) return null;
    if (changed < 0 && b >= from && b <= from + 25) changed = i;
  }
  if (changed < 0) return bytes;
  const out = bytes.slice();
  for (let i = changed; i < out.length; i++) {
    const b = out[i] ?? 0;
    if (b >= from && b <= from + 25) out[i] = b + shift;
  }
  return out;
}

/** initcap under collation "C": words are runs of ASCII letters and digits. */
function asciiInitcap(bytes: Uint8Array): Uint8Array {
  const out = bytes.slice();
  let inWord = false;
  for (let i = 0; i < out.length; i++) {
    const b = out[i] ?? 0;
    const lower = b >= 97 && b <= 122,
      upper = b >= 65 && b <= 90;
    if (inWord ? upper : lower) out[i] = b ^ 32;
    inWord = lower || upper || (b >= 48 && b <= 57);
  }
  return out;
}

/** The per-row function of `fn`, chosen once when the kernel compiles. */
function textCompute(fn: string): TextCompute {
  // Non-strict functions handle NULLs themselves:
  if (fn === "concat" || fn === "concat_ws")
    return (vecs, row) => {
      const ws = fn === "concat_ws";
      let sep = "";
      let sepBytes = 0;
      if (ws) {
        const sepVec = vecs[0];
        if (!sepVec || !isValidSlot(sepVec, row)) return null;
        sep = readText(sepVec, row);
        sepBytes = utf8ByteLength(sep);
      }
      let acc = "";
      let bytes = 0;
      let first = true;
      for (let i = ws ? 1 : 0; i < vecs.length; i++) {
        const v = vecs[i];
        if (!v || !isValidSlot(v, row)) continue;
        const part = renderAnySlot(v, row);
        bytes += (first ? 0 : sepBytes) + utf8ByteLength(part);
        checkTextLimit(bytes, fn);
        acc += first ? part : sep + part;
        first = false;
      }
      return acc;
    };
  if (fn === "format")
    return (vecs, row) => {
      const tplVec = vecs[0];
      if (!tplVec || !isValidSlot(tplVec, row)) return null;
      return formatPg(readText(tplVec, row), vecs.slice(1), row);
    };
  const body = strictTextCompute(fn);
  // Strict functions: any NULL argument -> NULL.
  return (vecs, row) => {
    for (const v of vecs) if (!isValidSlot(v, row)) return null;
    return body(vecs, row);
  };
}

/** Text functions whose result depends only on their arguments' values (no NULL handling of
 * their own): a dictionary first argument with constant others is computed once per entry. */
const PER_VALUE = new Set([
  "lower",
  "upper",
  "substr",
  "btrim",
  "ltrim",
  "rtrim",
  "replace",
  "left",
  "right",
  "lpad",
  "rpad",
  "overlay",
  "md5",
  "reverse",
  "repeat",
  "initcap",
  "lower_c",
  "upper_c",
  "initcap_c",
  "split_part",
  "translate",
  "like_escape",
  "quote_literal",
  "quote_ident",
]);

function strictTextCompute(fn: string): TextCompute {
  switch (fn) {
    case "lower":
    case "upper": {
      const upper = fn === "upper";
      return (vecs, row) => {
        const a0 = vecs[0];
        if (!a0) throw new TypeError(`${fn} missing first argument`);
        const bytes = readBytes(a0, row);
        return asciiCase(bytes, upper) ?? pgCase(UTF8_DECODER.decode(bytes), upper);
      };
    }
    case "lower_c":
    case "upper_c":
    case "initcap_c":
      return (vecs, row) => {
        const a0 = vecs[0];
        if (!a0) throw new TypeError(`${fn} missing first argument`);
        const bytes = readBytes(a0, row);
        return fn === "initcap_c" ? asciiInitcap(bytes) : asciiCase(bytes, fn === "upper_c", true);
      };
    case "substr":
      return (vecs, row) => {
        const [a0, a1, a2] = vecs;
        if (!a0) throw new TypeError(`${fn} missing first argument`);
        if (!a1) throw new TypeError("substr missing start");
        const start = readInt32(a1, row);
        const count = a2 !== undefined ? readInt32(a2, row) : undefined;
        return substrBytes(readBytes(a0, row), start, count);
      };
    case "left":
    case "right": {
      const left = fn === "left";
      return (vecs, row) => {
        const [a0, a1] = vecs;
        if (!a0) throw new TypeError(`${fn} missing first argument`);
        if (!a1) throw new TypeError(`${fn} requires two arguments`);
        return sideBytes(readBytes(a0, row), readInt32(a1, row), left);
      };
    }
    default:
      return (vecs, row) => {
        const [a0, a1, a2, a3] = vecs;
        if (!a0) throw new TypeError(`${fn} missing first argument`);
        switch (fn) {
          case "btrim":
          case "ltrim":
          case "rtrim": {
            const chars = a1 !== undefined ? readText(a1, row) : " ";
            const side = fn === "ltrim" ? "left" : fn === "rtrim" ? "right" : "both";
            return trimPg(readText(a0, row), chars, side);
          }
          case "replace":
            if (!a1 || !a2) throw new TypeError("replace requires three arguments");
            return replacePg(readText(a0, row), readText(a1, row), readText(a2, row));
          case "lpad":
          case "rpad": {
            if (!a1) throw new TypeError(`${fn} requires at least two arguments`);
            const targetLen = readInt32(a1, row);
            const fill = a2 !== undefined ? readText(a2, row) : " ";
            return padPg(readText(a0, row), targetLen, fill, fn === "lpad", fn);
          }
          case "overlay": {
            if (!a1 || !a2) throw new TypeError("overlay requires at least three arguments");
            const src = readText(a0, row);
            const placing = readText(a1, row);
            const start = readInt32(a2, row);
            const count = a3 !== undefined ? readInt32(a3, row) : codePointsOf(placing).length;
            // PostgreSQL text_overlay: substr(src, 1, start - 1) || placing || substr(src, start + count)
            const prefix = substrPg(src, 1, start - 1);
            const suffix = substrPg(src, start + count);
            const total = utf8ByteLength(prefix) + utf8ByteLength(placing) + utf8ByteLength(suffix);
            checkTextLimit(total, fn);
            return prefix + placing + suffix;
          }
          case "md5": {
            const bytes = readBytes(a0, row),
              digest = new Uint8Array(32);
            md5Into(bytes, 0, bytes.length, digest, 0);
            return digest;
          }
          case "reverse":
            return codePointsOf(readText(a0, row)).reverse().join("");
          case "repeat": {
            if (!a1) throw new TypeError("repeat requires two arguments");
            const src = readBytes(a0, row);
            const n = readInt32(a1, row);
            if (n <= 0 || src.length === 0) return "";
            checkTextLimit(src.length * n, fn);
            const out = new Uint8Array(src.length * n);
            out.set(src);
            // Each step doubles what is written; the last one is cut at the end.
            for (let at = src.length; at < out.length; at *= 2) out.copyWithin(at, 0, at);
            return out;
          }
          case "initcap":
            return pgInitcap(readText(a0, row));
          case "split_part": {
            if (!a1 || !a2) throw new TypeError("split_part requires three arguments");
            const src = readText(a0, row);
            const delim = readText(a1, row);
            const pos = readInt32(a2, row);
            if (pos === 0)
              throw new ExecutionError(
                "field position must not be zero",
                "MINNOW_INVALID_PARAMETER",
                "22023",
              );
            if (delim.length === 0) return pos === 1 || pos === -1 ? src : "";
            const parts = src.split(delim);
            const idx = pos > 0 ? pos - 1 : parts.length + pos;
            return parts[idx] ?? "";
          }
          case "translate": {
            if (!a1 || !a2) throw new TypeError("translate requires three arguments");
            const src = codePointsOf(readText(a0, row));
            const from = codePointsOf(readText(a1, row));
            const to = codePointsOf(readText(a2, row));
            const map = new Map<string, string>();
            for (let i = 0; i < from.length; i++) {
              const ch = from[i] ?? "";
              if (!map.has(ch)) map.set(ch, to[i] ?? "");
            }
            let out = "";
            let outBytes = 0;
            for (const ch of src) {
              const mapped = map.get(ch) ?? ch;
              outBytes += utf8ByteLength(mapped);
              checkTextLimit(outBytes, fn);
              out += mapped;
            }
            return out;
          }
          case "chr": {
            const code = readInt32(a0, row);
            if (code === 0)
              throw new ExecutionError(
                "null character not permitted",
                "MINNOW_PROGRAM_LIMIT",
                "54000",
              );
            if (code < 0)
              throw new ExecutionError(
                "character number must be positive",
                "MINNOW_INVALID_PARAMETER",
                "22023",
              );
            if (code > 0x10ffff || (code >= 0xd800 && code <= 0xdfff))
              throw new ExecutionError(
                "requested character too large for encoding",
                "MINNOW_PROGRAM_LIMIT",
                "54000",
              );
            return String.fromCodePoint(code);
          }
          case "to_hex": {
            const [flat, slot] = slotOf(a0, row);
            if (flat.data.layout === "int64") {
              const v = int64At(flat.data.values, slot);
              return BigInt.asUintN(64, v).toString(16);
            }
            const v = (flat.data as { values: Int32Array }).values[slot] ?? 0;
            return (v >>> 0).toString(16);
          }
          case "like_escape": {
            if (!a1) throw new TypeError("like_escape requires two arguments");
            const pattern = likeEscape(readText(a0, row), readText(a1, row));
            if (pattern === null)
              throw new ExecutionError("invalid escape string", "MINNOW_INVALID_ESCAPE", "22025");
            checkTextLimit(utf8ByteLength(pattern), fn);
            return pattern;
          }
          case "quote_literal":
            return quoteLiteralPg(readText(a0, row));
          case "quote_ident":
            return minimallyQuoteSqlIdentifier(readText(a0, row));
          default:
            throw new TypeError(`Unknown text output kernel ${fn}`);
        }
      };
  }
}

class TextOutNode implements Compiled {
  readonly #out: VarlenTextOut;
  readonly #compute: TextCompute;
  readonly #perValue: boolean;
  readonly #writes: boolean;
  /** One batch's results by dictionary code (per-value functions only). */
  readonly #memo = new Map<number, string | Uint8Array | null>();
  constructor(
    readonly fn: string,
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    this.#out = new VarlenTextOut(type, arena);
    this.#compute = textCompute(fn);
    this.#perValue = PER_VALUE.has(fn);
    this.#writes = JOINED_TEXT.has(fn) || TEXT_WRITERS.has(fn);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const vecs = this.args.map((arg) => arg.evaluate(batch, rows));
    const compute = this.#compute;
    const first = vecs[0];
    if (this.#writes) {
      const ascending = ascendingSelection(rows),
        active = rowsIn(ascending),
        count = countIn(ascending, batch.length);
      const writer = JOINED_TEXT.has(this.fn)
        ? joinedTextWriter(this.fn, vecs, active, count)
        : textWriter(this.fn, vecs, active, count);
      const written =
        writer === null
          ? null
          : this.#out.write(batch.length, ascending, writer, (row) => compute(vecs, row));
      if (written !== null) return written;
    }
    if (
      this.#perValue &&
      first?.form === "dictionary" &&
      vecs.every((v, i) => i === 0 || v.form === "constant")
    ) {
      // Rows of one entry share its answer (and its error, met at the first such row).
      const memo = this.#memo;
      memo.clear();
      const codes = first.codes;
      const dVal = first.dictionary.validity;
      try {
        return this.#out.build(batch.length, rows, this.fn, (row) => {
          if (!isValidSlot(first, row)) return null;
          const code = codes[row] ?? 0;
          if (dVal !== null && ((dVal[code >>> 5] ?? 0) & (1 << (code & 31))) === 0) return null;
          let result = memo.get(code);
          if (result === undefined) {
            result = compute(vecs, row);
            memo.set(code, result);
          }
          return result;
        });
      } finally {
        memo.clear();
      }
    }
    return this.#out.build(batch.length, rows, this.fn, (row) => compute(vecs, row));
  }
}

class TextScalarNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly fn: string,
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const vecs = this.args.map((arg) => arg.evaluate(batch, rows));
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const fn = this.fn;
    if (fn === "num_nonnulls" || fn === "num_nulls") {
      const out = (this.#out.data as { values: Int32Array }).values;
      const wantNull = fn === "num_nulls";
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        let c = 0;
        for (const v of vecs) if (isValidSlot(v, row) !== wantNull) c++;
        out[row] = c;
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#out.length = batch.length;
      this.#out.validity = null;
      return this.#out;
    }
    if (fn === "starts_with") {
      const out = (this.#out.data as { values: Uint8Array }).values;
      const [a0, a1] = vecs;
      if (!a0 || !a1) throw new TypeError("starts_with requires two arguments");
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(a0, row) || !isValidSlot(a1, row)) continue;
        const hay = readBytes(a0, row);
        const pre = readBytes(a1, row);
        let match = hay.length >= pre.length;
        for (let i = 0; match && i < pre.length; i++) if (hay[i] !== pre[i]) match = false;
        out[row] = match ? 1 : 0;
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#out.length = batch.length;
      this.#out.validity = this.#validity;
      return this.#out;
    }
    const out = (this.#out.data as { values: Int32Array }).values;
    const [a0, a1] = vecs;
    if (!a0) throw new TypeError(`${fn} missing argument`);
    if (fn === "length" || fn === "octet_length") {
      const text = new TextColumn(a0),
        validity = this.#validity;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!text.read(row)) continue;
        out[row] =
          fn === "length"
            ? utf8CodePointCount(text.bytes, text.start, text.end)
            : text.end - text.start;
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#out.length = batch.length;
      this.#out.validity = validity;
      return this.#out;
    }
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(a0, row) || (a1 !== undefined && !isValidSlot(a1, row))) continue;
      switch (fn) {
        case "strpos": {
          if (!a1) throw new TypeError("strpos requires two arguments");
          const hay = readBytes(a0, row);
          const needle = readBytes(a1, row);
          if (needle.length === 0) out[row] = 1;
          else {
            const at = indexOfBytes(hay, 0, hay.length, needle);
            out[row] = at < 0 ? 0 : utf8CodePointCount(hay, 0, at) + 1;
          }
          break;
        }
        case "ascii": {
          const s = readText(a0, row);
          out[row] = s.codePointAt(0) ?? 0;
          break;
        }
        default:
          throw new TypeError(`Unknown text scalar kernel ${fn}`);
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

// --- GREATEST / LEAST --------------------------------------------------------------------

class ExtremumNode implements Compiled {
  readonly #arena: OutputArena;
  readonly #layout: ReturnType<typeof layoutOf>;
  readonly #fixed: FlatVector | null = null;
  #int64: FlatVector | null = null;
  readonly #validity: Uint32Array;
  readonly #winner: Int32Array;
  readonly #offsets: Int32Array | null = null;
  #bytes: Uint8Array = EMPTY;
  readonly #scales: Uint16Array | null = null;
  readonly #safe: Float64Array | null = null;
  readonly #wide: bigint[] | null = null;
  readonly #specials: Uint8Array | null = null;
  readonly #structural: StructuralOrder | null;

  constructor(
    readonly greatest: boolean,
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    this.#arena = arena;
    this.#layout = layoutOf(type);
    this.#structural = structuralOrder(type);
    const capacity = arena.capacity;
    this.#validity = arena.validity();
    arena.take(4 * capacity);
    this.#winner = new Int32Array(capacity);
    if (this.#layout === "varlen") {
      arena.onVarlenRetire(() => {
        const size = this.#bytes.length;
        this.#bytes = EMPTY;
        if (size > 0) arena.giveVarlen(size);
      });
      arena.take(4 * (capacity + 1));
      this.#offsets = new Int32Array(capacity + 1);
    } else if (this.#layout === "decimal") {
      arena.take(2 * capacity + 8 * capacity + capacity + 32 * capacity);
      this.#scales = new Uint16Array(capacity);
      this.#safe = new Float64Array(capacity);
      this.#wide = new Array<bigint>(capacity).fill(0n);
      this.#specials = new Uint8Array(capacity);
    } else {
      this.#fixed = arena.flat(type).vector;
    }
  }

  #compare(l: FlatVector, li: number, r: FlatVector, ri: number): number {
    if (this.type.kind === "interval") return intervalSlotOrder(l, li, r, ri);
    if (this.#structural !== null) return this.#structural.order(slotSpan(l, li), slotSpan(r, ri));
    if (this.type.kind === "enum") {
      const decode = (f: FlatVector, i: number) => {
        const d = f.data as VarlenData;
        return UTF8_DECODER.decode(d.bytes.subarray(d.offsets[i] ?? 0, d.offsets[i + 1] ?? 0));
      };
      const ia = this.type.labels.indexOf(decode(l, li));
      const ib = this.type.labels.indexOf(decode(r, ri));
      return ia < ib ? -1 : ia > ib ? 1 : 0;
    }
    return slotOrder(l, li, r, ri);
  }

  evaluate(batch: Batch, rows: Selection | null): Vector {
    const vecs = this.args.map((arg) => arg.evaluate(batch, rows));
    const flats = vecs.map(flatOf);
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const length = batch.length;
    this.#winner.fill(-1, 0, length);
    this.#validity.fill(0);
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      let best = -1;
      for (let a = 0; a < vecs.length; a++) {
        const v = vecs[a];
        const fa = flats[a];
        if (!v || !fa || !isValidSlot(v, row)) continue;
        if (best === -1) {
          best = a;
          continue;
        }
        const vb = vecs[best];
        const fb = flats[best];
        if (!vb || !fb) continue;
        const cmp = this.#compare(fa, slotIndex(v, row), fb, slotIndex(vb, row));
        if (this.greatest ? cmp > 0 : cmp < 0) best = a;
      }
      if (best !== -1) {
        this.#winner[row] = best;
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
    }
    if (this.#layout === "varlen") {
      const offsets = this.#offsets;
      if (!offsets) throw new TypeError("Missing varlen offsets");
      let total = 0;
      for (let row = 0; row < length; row++) {
        const w = this.#winner[row] ?? -1;
        const fw = w >= 0 ? flats[w] : undefined;
        const vw = w >= 0 ? vecs[w] : undefined;
        if (!fw || !vw) continue;
        const d = fw.data as VarlenData;
        const slot = slotIndex(vw, row);
        total += (d.offsets[slot + 1] ?? 0) - (d.offsets[slot] ?? 0);
      }
      if (this.#bytes.length < total) {
        const size = this.#arena.exactVarlenGrowth
          ? total
          : Math.max(total, 2 * this.#bytes.length);
        this.#arena.takeVarlen(size);
        if (this.#bytes.length > 0) this.#arena.giveVarlen(this.#bytes.length);
        this.#bytes = new Uint8Array(size);
      }
      let at = 0;
      offsets[0] = 0;
      for (let row = 0; row < length; row++) {
        const w = this.#winner[row] ?? -1;
        const fw = w >= 0 ? flats[w] : undefined;
        const vw = w >= 0 ? vecs[w] : undefined;
        if (fw && vw) {
          const d = fw.data as VarlenData;
          const slot = slotIndex(vw, row);
          const s = d.offsets[slot] ?? 0,
            e = d.offsets[slot + 1] ?? 0;
          this.#bytes.set(d.bytes.subarray(s, e), at);
          at += e - s;
        }
        offsets[row + 1] = at;
      }
      return {
        form: "flat",
        type: this.type,
        length,
        validity: this.#validity,
        data: { layout: "varlen", bytes: this.#bytes, offsets },
      };
    }
    if (this.#layout === "decimal") {
      const scales = this.#scales,
        safe = this.#safe,
        wide = this.#wide,
        specials = this.#specials;
      if (!scales || !safe || !wide || !specials) throw new TypeError("Missing decimal buffers");
      let anyWide = false;
      let anySpecial = false;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        const w = this.#winner[row] ?? -1;
        const fw = w >= 0 ? flats[w] : undefined;
        const vw = w >= 0 ? vecs[w] : undefined;
        if (!fw || !vw) continue;
        const d = fw.data as DecimalData;
        const slot = slotIndex(vw, row);
        const sp = specialAt(d, slot);
        specials[row] = sp;
        if (sp !== 0) {
          anySpecial = true;
          scales[row] = 0;
          safe[row] = 0;
          wide[row] = 0n;
        } else {
          scales[row] = scaleAt(d, slot);
          const c = coefficientAt(d, slot);
          if (c >= -SAFE_BIG && c <= SAFE_BIG) {
            safe[row] = Number(c);
            wide[row] = c;
          } else {
            anyWide = true;
            wide[row] = c;
          }
        }
      }
      return {
        form: "flat",
        type: this.type,
        length,
        validity: this.#validity,
        data: {
          layout: "decimal",
          scale: null,
          scales,
          coefficients: anyWide ? { repr: "wide", values: wide } : { repr: "safe", values: safe },
          specials: anySpecial ? specials : null,
        },
      };
    }
    // Fixed-width (including int64 safe/wide promotion and interval)
    const needWideInt64 =
      (this.#layout === "int64" || this.#layout === "interval") &&
      flats.some((f) =>
        f.data.layout === "int64"
          ? f.data.values.repr === "int64"
          : f.data.layout === "interval" && f.data.micros.repr === "int64",
      );
    let target = this.#fixed;
    if (!target) throw new TypeError("Missing fixed output buffer");
    if (needWideInt64) {
      if (this.#int64 === null) {
        const cap = this.#arena.capacity;
        this.#arena.take(8 * cap);
        const micros: Int64Values = { repr: "int64", values: new BigInt64Array(cap) };
        this.#int64 = {
          form: "flat",
          type: this.type,
          length: 0,
          validity: null,
          data:
            target.data.layout === "interval"
              ? { layout: "interval", months: target.data.months, days: target.data.days, micros }
              : { layout: "int64", values: micros },
        };
      }
      target = this.#int64;
    }
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      const w = this.#winner[row] ?? -1;
      const fw = w >= 0 ? flats[w] : undefined;
      const vw = w >= 0 ? vecs[w] : undefined;
      if (!fw || !vw) continue;
      copyFixedSlot(fw.data, slotIndex(vw, row), target.data, row);
    }
    target.length = length;
    target.validity = this.#validity;
    return target;
  }
}

export function compileText(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  if (
    fn === "length" ||
    fn === "octet_length" ||
    fn === "strpos" ||
    fn === "starts_with" ||
    fn === "ascii" ||
    fn === "num_nonnulls" ||
    fn === "num_nulls"
  )
    return new TextScalarNode(fn, type, args, arena);
  return new TextOutNode(fn, type, args, arena);
}

export function compileExtremum(
  fn: "greatest" | "least",
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  if (
    type.kind === "locator" ||
    ((type.kind === "json" || type.kind === "array") && structuralOrder(type) === null)
  )
    throw new UnsupportedPlanError(`${fn} over ${type.kind}`, { construct: "function" });
  return new ExtremumNode(fn === "greatest", type, args, arena);
}
