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
      if (
        values.repr === "safe" &&
        meta.type.kind !== "timestamp" &&
        meta.type.kind !== "time" &&
        meta.render === "number"
      ) {
        const raw = values.values;
        if (length > raw.length) throw missingField();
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
              let ascii = true;
              let p = base;
              const byteOff = bytes.byteOffset + base;
              const align = (4 - (byteOff & 3)) & 3;
              const headEnd = Math.min(end, base + align);
              for (; p < headEnd; p++) {
                if (((bytes[p] ?? 0) & 0x80) !== 0) {
                  ascii = false;
                  break;
                }
              }
              if (ascii && end - p >= 4) {
                const words = (end - p) >>> 2;
                const u32 = new Uint32Array(bytes.buffer, bytes.byteOffset + p, words);
                for (let w = 0; w < words; w++) {
                  if (((u32[w] ?? 0) & 0x80808080) !== 0) {
                    ascii = false;
                    break;
                  }
                }
                p += words * 4;
              }
              if (ascii) {
                for (; p < end; p++) {
                  if (((bytes[p] ?? 0) & 0x80) !== 0) {
                    ascii = false;
                    break;
                  }
                }
              }
              if (ascii) {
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
