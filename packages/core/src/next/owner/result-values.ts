/** Client-side decoding of native scalar values.
 * No executor implementation, Date conversion, or lossy NUMERIC/INT8 coercion. */
import { markMinnowError } from "../../minnow-error.js";
import type { PhysicalType } from "../types.js";
import type { Int64Values, VectorData } from "../vector/vector.js";
import { int128At } from "../vector/int128.js";
import { decodeArrayValue, type ArrayElement } from "../vector/array-value.js";
import { formatDate, formatSafeTimestamp, formatTimestamp } from "../temporal.js";
import { formatSqlInterval, formatSqlTime } from "../temporal-text.js";
import type { Value } from "./api.js";
import { ProtocolError, type WireColumnMeta } from "./protocol.js";
const utf8 = new TextDecoder("utf-8", { ignoreBOM: true });
const utf8Fatal = new TextDecoder("utf-8", { fatal: true, ignoreBOM: true });

function safeDecimalText(value: number, scale: number): string {
  const neg = value < 0;
  const digits = String(neg ? -value : value);
  if (scale === 0) return neg ? `-${digits}` : digits;
  const padded = digits.length <= scale ? digits.padStart(scale + 1, "0") : digits;
  const cut = padded.length - scale;
  return `${neg ? "-" : ""}${padded.slice(0, cut)}.${padded.slice(cut)}`;
}

/** First byte offset in `[from, end)` with bit 7 set, or `end` if the whole range is 7-bit ASCII. */
function findNonAscii(bytes: Uint8Array, from: number, end: number): number {
  let p = from;
  const byteOff = bytes.byteOffset + from;
  const align = (4 - (byteOff & 3)) & 3;
  const headEnd = Math.min(end, from + align);
  for (; p < headEnd; p++) {
    if (((bytes[p] ?? 0) & 0x80) !== 0) return p;
  }
  if (end - p >= 4) {
    const words = (end - p) >>> 2;
    const u32 = new Uint32Array(bytes.buffer, bytes.byteOffset + p, words);
    for (let w = 0; w < words; w++) {
      if (((u32[w] ?? 0) & 0x80808080) !== 0) {
        const at = p + w * 4;
        for (let b = 0; b < 4; b++) {
          if (((bytes[at + b] ?? 0) & 0x80) !== 0) return at + b;
        }
      }
    }
    p += words * 4;
  }
  for (; p < end; p++) {
    if (((bytes[p] ?? 0) & 0x80) !== 0) return p;
  }
  return end;
}

/** The owner's frame holds fewer values than its own counts say. */
export const missingField = (): ProtocolError => new ProtocolError("A result field is missing");

export const bigAt = (values: Int64Values, row: number): bigint =>
  values.repr === "safe" ? BigInt(required(values.values[row])) : required(values.values[row]);
export function decimalText(coefficient: bigint, scale: number): string {
  const sign = coefficient < 0n ? "-" : "";
  const digits = (coefficient < 0n ? -coefficient : coefficient).toString();
  if (scale === 0) return sign + digits;
  const padded = digits.padStart(scale + 1, "0");
  return `${sign}${padded.slice(0, -scale)}.${padded.slice(-scale)}`;
}
export function coefficientAt(
  data: Extract<
    VectorData,
    {
      layout: "decimal";
    }
  >,
  row: number,
) {
  const c = data.coefficients;
  return c.repr === "int128"
    ? int128At(c.limbs, row)
    : c.repr === "wide"
      ? required(c.values[row])
      : bigAt(c, row);
}
/** 22003: an integer that is not a BIGINT is a JavaScript number, and none holds this one. */
class UnsafeIntegerError extends RangeError {
  readonly code = "MINNOW_NUMERIC_OUT_OF_RANGE";
  readonly sqlState = "22003";
  static {
    markMinnowError(this);
  }
  constructor() {
    super("Integer result exceeds JavaScript's exact range; use ::bigint");
    this.name = "UnsafeIntegerError";
  }
}
function integer(value: bigint, render: WireColumnMeta["render"]): number | bigint {
  if (render !== "number") return value;
  const number = Number(value);
  if (!Number.isSafeInteger(number)) throw new UnsafeIntegerError();
  return number;
}
/** Joined at once: text grown piece by piece stays a tree of its pieces in memory. */
function uuid(bytes: Uint8Array): string {
  const parts = new Array<string>(20);
  let at = 0;
  for (let i = 0; i < 16; i++) {
    if (i === 4 || i === 6 || i === 8 || i === 10) parts[at++] = "-";
    parts[at++] = required(bytes[i]).toString(16).padStart(2, "0");
  }
  return parts.join("");
}
function arrayElement(type: PhysicalType, value: ArrayElement | null): Value {
  if (value === null) return null;
  if (typeof value === "object" && !(value instanceof Uint8Array)) {
    if ("coefficient" in value) return value.special ?? decimalText(value.coefficient, value.scale);
    return formatSqlInterval(value.months, value.days, value.micros);
  }
  if (value instanceof Uint8Array) {
    if (type.kind === "uuid") return uuid(value);
    return type.kind === "bytes" ? value : utf8.decode(value);
  }
  if (type.kind === "date") return formatDate(value as number);
  if (type.kind === "timestamp") return formatTimestamp(value as bigint, type.zoned);
  if (type.kind === "time") return formatSqlTime(value as bigint);
  return value;
}
function array(type: PhysicalType, bytes: Uint8Array): readonly Value[] {
  const decoded = decodeArrayValue(type, bytes);
  let at = 0;
  const dimension = (depth: number): Value[] => {
    const rows: Value[] = [];
    for (let i = 0; i < required(decoded.dimensions[depth]); i++)
      rows.push(
        depth + 1 === decoded.dimensions.length
          ? arrayElement(type, decoded.elements[at++] ?? null)
          : dimension(depth + 1),
      );
    return rows;
  };
  // JS arrays are zero-based; exact SQL bounds remain in column()'s encoded bytes.
  return decoded.dimensions.length === 0 ? [] : dimension(0);
}
/** The caller has tested validity; invalid payloads are deliberately never interpreted. */
export function scalarValue(meta: WireColumnMeta, data: VectorData, row: number): Value {
  const type = meta.type;
  switch (data.layout) {
    case "bool":
      return data.values[row] === 1;
    case "i32":
      return type.kind === "date"
        ? formatDate(required(data.values[row]))
        : required(data.values[row]);
    case "f64":
    case "f32":
      return required(data.values[row]);
    case "int64": {
      const values = data.values;
      const raw = values.repr === "safe" ? required(values.values[row]) : 0;
      if (values.repr === "safe" && Number.isSafeInteger(raw)) {
        // Exact integers already: no BigInt round trip for timestamps or number-rendered counts.
        if (type.kind === "timestamp") return formatSafeTimestamp(raw, type.zoned);
        if (type.kind !== "time" && meta.render === "number") return raw;
      }
      const value = bigAt(values, row);
      if (type.kind === "timestamp") return formatTimestamp(value, type.zoned);
      if (type.kind === "time") return formatSqlTime(value);
      return integer(value, meta.render);
    }
    case "decimal": {
      const special = data.specials?.[row] ?? 0;
      if (special !== 0) return special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity";
      const value = coefficientAt(data, row),
        scale = data.scale ?? required(required(data.scales)[row]);
      if (meta.render === "bigint") {
        const divisor = 10n ** BigInt(scale);
        if (value % divisor !== 0n) throw new RangeError("A bigint result has a fractional value");
        return value / divisor;
      }
      return decimalText(value, scale);
    }
    case "varlen": {
      const bytes = data.bytes.subarray(
        required(data.offsets[row]),
        required(data.offsets[row + 1]),
      );
      if (type.kind === "bytes") return bytes;
      if (type.kind === "array") return array(type.element, bytes);
      return utf8.decode(bytes);
    }
    case "fixed16":
      return uuid(data.bytes.subarray(row * 16, (row + 1) * 16));
    case "interval":
      return formatSqlInterval(
        required(data.months[row]),
        required(data.days[row]),
        bigAt(data.micros, row),
      );
  }
}

/**
 * Decodes every row of one flat vector into `out[offset …]`. The same values `scalarValue` gives,
 * with the per-layout dispatch hoisted out of the row loop for the layouts that dominate results.
 */
export function decodeFlat(
  meta: WireColumnMeta,
  data: VectorData,
  validity: Uint32Array | null,
  length: number,
  out: Value[],
  offset: number,
): void {
  if (length === 0) return;
  if (validity !== null && (length - 1) >>> 5 >= validity.length) {
    throw missingField();
  }
  switch (data.layout) {
    case "f64":
    case "f32": {
      const values = data.values;
      if (length > values.length) throw missingField();
      if (validity === null) {
        for (let row = 0; row < length; row++) out[offset + row] = values[row] ?? 0;
      } else {
        for (let row = 0; row < length; row++)
          out[offset + row] =
            (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0 ? (values[row] ?? 0) : null;
      }
      return;
    }
    case "i32":
      if (meta.type.kind !== "date") {
        const values = data.values;
        if (length > values.length) throw missingField();
        if (validity === null) {
          for (let row = 0; row < length; row++) out[offset + row] = values[row] ?? 0;
        } else {
          for (let row = 0; row < length; row++)
            out[offset + row] =
              (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0 ? (values[row] ?? 0) : null;
        }
        return;
      }
      break;
    case "int64": {
      const values = data.values;
      if (values.repr === "safe") {
        const raw = values.values;
        if (length > raw.length) throw missingField();
        if (meta.type.kind === "timestamp") {
          const zoned = meta.type.zoned;
          if (validity === null) {
            for (let row = 0; row < length; row++) {
              const v = raw[row] ?? 0;
              out[offset + row] = Number.isSafeInteger(v)
                ? formatSafeTimestamp(v, zoned)
                : scalarValue(meta, data, row);
            }
          } else {
            for (let row = 0; row < length; row++) {
              if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
                out[offset + row] = null;
              } else {
                const v = raw[row] ?? 0;
                out[offset + row] = Number.isSafeInteger(v)
                  ? formatSafeTimestamp(v, zoned)
                  : scalarValue(meta, data, row);
              }
            }
          }
          return;
        }
        if (meta.type.kind !== "time" && meta.render === "number") {
          if (validity === null) {
            for (let row = 0; row < length; row++) {
              const v = raw[row] ?? 0;
              out[offset + row] = Number.isSafeInteger(v) ? v : scalarValue(meta, data, row);
            }
          } else {
            for (let row = 0; row < length; row++) {
              if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
                out[offset + row] = null;
              } else {
                const v = raw[row] ?? 0;
                out[offset + row] = Number.isSafeInteger(v) ? v : scalarValue(meta, data, row);
              }
            }
          }
          return;
        }
      }
      break;
    }
    case "decimal": {
      if (data.coefficients.repr === "safe" && meta.render !== "bigint") {
        const vals = data.coefficients.values;
        const fixedScale = data.scale;
        const scales = data.scales;
        const specials = data.specials;
        if (length > vals.length) throw missingField();
        if (fixedScale === null && (scales === null || length > scales.length))
          throw missingField();
        if (validity === null) {
          for (let row = 0; row < length; row++) {
            const sp = specials?.[row] ?? 0;
            if (sp !== 0) {
              out[offset + row] = sp === 1 ? "NaN" : sp === 2 ? "Infinity" : "-Infinity";
            } else {
              const v = vals[row] ?? 0;
              const sc = fixedScale ?? scales?.[row] ?? 0;
              out[offset + row] = Number.isSafeInteger(v)
                ? safeDecimalText(v, sc)
                : decimalText(BigInt(v), sc);
            }
          }
        } else {
          for (let row = 0; row < length; row++) {
            if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              out[offset + row] = null;
            } else {
              const sp = specials?.[row] ?? 0;
              if (sp !== 0) {
                out[offset + row] = sp === 1 ? "NaN" : sp === 2 ? "Infinity" : "-Infinity";
              } else {
                const v = vals[row] ?? 0;
                const sc = fixedScale ?? scales?.[row] ?? 0;
                out[offset + row] = Number.isSafeInteger(v)
                  ? safeDecimalText(v, sc)
                  : decimalText(BigInt(v), sc);
              }
            }
          }
        }
        return;
      }
      break;
    }
    case "bool": {
      const values = data.values;
      if (length > values.length) throw missingField();
      if (validity === null) {
        for (let row = 0; row < length; row++) out[offset + row] = values[row] === 1;
      } else {
        for (let row = 0; row < length; row++)
          out[offset + row] =
            (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0 ? values[row] === 1 : null;
      }
      return;
    }
    case "varlen":
      if (meta.type.kind !== "bytes" && meta.type.kind !== "array") {
        const { bytes, offsets } = data;
        if (length >= offsets.length) throw missingField();
        // Bulk UTF-8 decode for contiguous 7-bit ASCII varlen columns (both non-null and
        // nullable): one TextDecoder call instead of one subarray + ICU boundary crossing per row.
        if (length >= 4) {
          const base = offsets[0] ?? 0;
          const end = offsets[length] ?? 0;
          if (base >= 0 && end >= base && end <= bytes.length) {
            let monotonic = true;
            let prev = base;
            for (let row = 1; row <= length; row++) {
              const cur = offsets[row] ?? 0;
              if (cur < prev) {
                monotonic = false;
                break;
              }
              prev = cur;
            }
            if (monotonic) {
              const firstNonAscii = findNonAscii(bytes, base, end);
              if (firstNonAscii === end) {
                const whole = utf8.decode(bytes.subarray(base, end));
                if (validity === null) {
                  for (let row = 0; row < length; row++) {
                    out[offset + row] = whole.slice(
                      (offsets[row] ?? 0) - base,
                      (offsets[row + 1] ?? 0) - base,
                    );
                  }
                } else {
                  for (let row = 0; row < length; row++) {
                    out[offset + row] =
                      (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0
                        ? whole.slice((offsets[row] ?? 0) - base, (offsets[row + 1] ?? 0) - base)
                        : null;
                  }
                }
                return;
              }
              // Bulk UTF-8 decode for valid mixed ASCII + multi-byte UTF-8 columns: one
              // TextDecoder call per frame instead of one subarray + decoder call per row.
              let whole: string | null = null;
              try {
                whole = utf8Fatal.decode(bytes.subarray(base, end));
              } catch {
                // Invalid UTF-8 falls back to per-row decoding below.
              }
              if (whole !== null) {
                let charPos = 0;
                let nextNonAscii = firstNonAscii;
                let failedRow = -1;
                for (let row = 0; row < length; row++) {
                  const s = offsets[row] ?? 0;
                  const e = offsets[row + 1] ?? 0;
                  let nextChar: number;
                  if (e <= nextNonAscii) {
                    nextChar = charPos + (e - s);
                  } else {
                    if (
                      ((bytes[s] ?? 0) & 0xc0) === 0x80 ||
                      (e < end && ((bytes[e] ?? 0) & 0xc0) === 0x80)
                    ) {
                      failedRow = row;
                      break;
                    }
                    let units = nextNonAscii - s;
                    for (let p = nextNonAscii; p < e; p++) {
                      const b = bytes[p] ?? 0;
                      if (b < 0x80) units++;
                      else if (b >= 0xc0) units += b >= 0xf0 ? 2 : 1;
                    }
                    nextChar = charPos + units;
                    nextNonAscii = findNonAscii(bytes, e, end);
                  }
                  if (
                    validity === null ||
                    (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0
                  ) {
                    out[offset + row] = whole.slice(charPos, nextChar);
                  } else {
                    out[offset + row] = null;
                  }
                  charPos = nextChar;
                }
                if (failedRow < 0) return;
                for (let row = failedRow; row < length; row++) {
                  out[offset + row] =
                    validity === null || (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0
                      ? utf8.decode(bytes.subarray(offsets[row], offsets[row + 1]))
                      : null;
                }
                return;
              }
            }
          }
        }
        if (validity === null) {
          for (let row = 0; row < length; row++)
            out[offset + row] = utf8.decode(bytes.subarray(offsets[row], offsets[row + 1]));
        } else {
          for (let row = 0; row < length; row++)
            out[offset + row] =
              (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0
                ? utf8.decode(bytes.subarray(offsets[row], offsets[row + 1]))
                : null;
        }
        return;
      }
      break;
    default:
      break;
  }
  if (validity === null) {
    for (let row = 0; row < length; row++) out[offset + row] = scalarValue(meta, data, row);
  } else {
    for (let row = 0; row < length; row++)
      out[offset + row] =
        (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0
          ? scalarValue(meta, data, row)
          : null;
  }
}

/** Missing wire fields are protocol errors; SQL NULL slots are tested before reading. */
export function required<T>(value: T | null | undefined): T {
  if (value === null || value === undefined) throw missingField();
  return value;
}
