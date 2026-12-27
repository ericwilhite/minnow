/**
 * 1.0 Array constructor (`array_construct`), 1-based subscripting (`array_at`), element cast
 * (`compileArrayElementCast`), and quantified array comparison (`array_any`, `array_all`) kernels
 * matching PostgreSQL 18.
 */
import type { PhysicalType } from "../../types.js";
import { decimalToFloat, floatToDecimal } from "../../numeric.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
} from "../../temporal.js";
import {
  decodeArrayValue,
  encodeArrayValue,
  MalformedArrayError,
  MAX_ARRAY_DIMENSIONS,
  type ArrayElement,
  type ArrayValue,
} from "../../vector/array-value.js";
import { int64At } from "../../vector/int64.js";
import type { Batch, FlatVector, Selection, Vector, VectorData } from "../../vector/vector.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { MemoryAdmissionError } from "../../memory/governor.js";
import { compareDecimals } from "../semantic.js";
import { coefficientAt, scaleAt, specialAt } from "./numeric.js";
import { MAX_TEXT_OUTPUT_BYTES, VarlenTextOut } from "./text.js";
import {
  countIn,
  ExpressionMemoryError,
  isValidSlot,
  rowsIn,
  setValidity,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });
const MICROS_PER_DAY = 86_400_000_000n;

function dateDaysToTimestampMicros(days: number): bigint {
  if (days === DATE_POS_INFINITY) return TIMESTAMP_POS_INFINITY;
  if (days === DATE_NEG_INFINITY) return TIMESTAMP_NEG_INFINITY;
  return BigInt(days) * MICROS_PER_DAY;
}

function compareIntervalsPg(
  a: { readonly months: number; readonly days: number; readonly micros: bigint },
  b: { readonly months: number; readonly days: number; readonly micros: bigint },
): number {
  const av = BigInt(a.months) * 30n * MICROS_PER_DAY + BigInt(a.days) * MICROS_PER_DAY + a.micros;
  const bv = BigInt(b.months) * 30n * MICROS_PER_DAY + BigInt(b.days) * MICROS_PER_DAY + b.micros;
  return av < bv ? -1 : av > bv ? 1 : 0;
}

type VarlenData = Extract<VectorData, { layout: "varlen" }>;

function readBytes(vector: Vector, row: number): Uint8Array {
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data as VarlenData;
  return data.bytes.subarray(data.offsets[slot] ?? 0, data.offsets[slot + 1] ?? 0);
}

function readText(vector: Vector, row: number): string {
  const bytes = readBytes(vector, row);
  return bytes.length === 0 ? "" : UTF8_DECODER.decode(bytes);
}

/** Extracts one scalar slot into an `ArrayElement` (or null if invalid). */
export function vectorSlotToArrayElement(vector: Vector, row: number): ArrayElement | null {
  if (!isValidSlot(vector, row)) return null;
  const [flat, slot] = slotOf(vector, row);
  const data = flat.data;
  switch (data.layout) {
    case "bool":
      return data.values[slot] !== 0;
    case "i32":
    case "f32":
    case "f64":
      return data.values[slot] ?? 0;
    case "int64":
      return int64At(data.values, slot);
    case "fixed16":
      return new Uint8Array(data.bytes.subarray(slot * 16, (slot + 1) * 16));
    case "interval":
      return {
        months: data.months[slot] ?? 0,
        days: data.days[slot] ?? 0,
        micros: int64At(data.micros, slot),
      };
    case "decimal": {
      const sp = specialAt(data, slot);
      if (sp === 1) return { coefficient: 0n, scale: 0, special: "NaN" };
      if (sp === 2) return { coefficient: 0n, scale: 0, special: "Infinity" };
      if (sp === 3) return { coefficient: 0n, scale: 0, special: "-Infinity" };
      return { coefficient: coefficientAt(data, slot), scale: scaleAt(data, slot) };
    }
    case "varlen": {
      const start = data.offsets[slot] ?? 0;
      const end = data.offsets[slot + 1] ?? 0;
      return data.bytes.subarray(start, end);
    }
  }
}

function sameDims(a: readonly number[], b: readonly number[]): boolean {
  if (a.length !== b.length) return false;
  for (let i = 0; i < a.length; i++) if (a[i] !== b[i]) return false;
  return true;
}

/** Converts one non-null array element across a supported widening implicit cast pair. */
function castArrayElement(from: PhysicalType, to: PhysicalType, el: ArrayElement): ArrayElement {
  if (from.kind === to.kind) return el;
  if (from.kind === "date" && to.kind === "timestamp") {
    return dateDaysToTimestampMicros(el as number);
  }
  if (from.kind === "int32" && to.kind === "int64") {
    return BigInt(el as number);
  }
  if (
    (from.kind === "int32" ||
      from.kind === "int64" ||
      from.kind === "decimal" ||
      from.kind === "float32") &&
    (to.kind === "float64" || to.kind === "float32")
  ) {
    const f = toFloat64(from, el);
    return to.kind === "float32" ? Math.fround(f) : f;
  }
  if ((from.kind === "int32" || from.kind === "int64") && to.kind === "decimal") {
    return toDecimalKey(from, el);
  }
  throw new UnsupportedPlanError(`array element cast from ${from.kind} to ${to.kind}`, {
    construct: "cast",
  });
}

/** Compiles an implicit element-widening array cast `from[] -> to[]`. */
export function compileArrayElementCast(
  targetType: Extract<PhysicalType, { kind: "array" }>,
  input: Compiled,
  arena: OutputArena,
): Compiled {
  if (input.type.kind !== "array") throw new TypeError("Array cast requires an array input");
  const fromElem = input.type.element;
  const toElem = targetType.element;
  const out = new VarlenTextOut(targetType, arena);
  return {
    type: targetType,
    evaluate(batch: Batch, rows: Selection | null): Vector {
      const vec = input.evaluate(batch, rows);
      return out.build(batch.length, rows, "array_cast", (row) => {
        if (!isValidSlot(vec, row)) return null;
        const decoded = decodeArrayValue(fromElem, readBytes(vec, row));
        const converted = decoded.elements.map((el) =>
          el === null ? null : castArrayElement(fromElem, toElem, el),
        );
        const encoded = encodeArrayValue(toElem, {
          dimensions: decoded.dimensions,
          lowerBounds: decoded.lowerBounds,
          elements: converted,
        });
        if (encoded.length > MAX_TEXT_OUTPUT_BYTES)
          throw new ExecutionError(
            "array exceeds maximum allowed size",
            "MINNOW_ARRAY_SIZE",
            "54000",
          );
        return encoded;
      });
    },
  };
}

/** Compiles `array_construct(e1, e2, ...)` into an encoded native array vector. */
function compileArrayConstruct(
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  if (type.kind !== "array") throw new TypeError("array_construct requires an array result type");
  const elementType = type.element;
  const out = new VarlenTextOut(type, arena);
  const subArrays = args.length > 0 && args[0]?.type.kind === "array";
  return {
    type,
    evaluate(batch: Batch, rows: Selection | null): Vector {
      const evaluated = args.map((arg) => arg.evaluate(batch, rows));
      return out.build(batch.length, rows, "array", (row) => {
        if (evaluated.length === 0) {
          return encodeArrayValue(elementType, { dimensions: [], lowerBounds: [], elements: [] });
        }
        if (subArrays) {
          let expectedDims: readonly number[] | null = null;
          const allElements: Array<ArrayElement | null> = [];
          for (const vec of evaluated) {
            // PostgreSQL treats a NULL sub-array in ARRAY[...] as an empty 0-D array:
            // ARRAY[NULL::int[]] → {}, whereas ARRAY[NULL::int[], ARRAY[2]] → 2202E.
            const sub: ArrayValue = isValidSlot(vec, row)
              ? decodeArrayValue(elementType, readBytes(vec, row))
              : { dimensions: [], lowerBounds: [], elements: [] };
            if (expectedDims === null) expectedDims = sub.dimensions;
            else if (!sameDims(expectedDims, sub.dimensions))
              throw new ExecutionError(
                "multidimensional arrays must have array expressions with matching dimensions",
                "MINNOW_ARRAY_DIMENSIONS",
                "2202E",
              );
            for (const item of sub.elements) allElements.push(item);
          }
          if (expectedDims === null || expectedDims.length === 0) {
            return encodeArrayValue(elementType, { dimensions: [], lowerBounds: [], elements: [] });
          }
          if (expectedDims.length + 1 > MAX_ARRAY_DIMENSIONS)
            throw new ExecutionError(
              `number of array dimensions exceeds the maximum allowed (${String(MAX_ARRAY_DIMENSIONS)})`,
              "MINNOW_ARRAY_DIMENSIONS",
              "54000",
            );
          const dimensions = [evaluated.length, ...expectedDims];
          const lowerBounds = dimensions.map(() => 1);
          const encoded = encodeArrayValue(elementType, {
            dimensions,
            lowerBounds,
            elements: allElements,
          });
          if (encoded.length > MAX_TEXT_OUTPUT_BYTES)
            throw new ExecutionError(
              "array exceeds maximum allowed size",
              "MINNOW_ARRAY_SIZE",
              "54000",
            );
          return encoded;
        }
        const elements: Array<ArrayElement | null> = [];
        for (const vec of evaluated) {
          elements.push(vectorSlotToArrayElement(vec, row));
        }
        const encoded = encodeArrayValue(elementType, {
          dimensions: [elements.length],
          lowerBounds: [1],
          elements,
        });
        if (encoded.length > MAX_TEXT_OUTPUT_BYTES)
          throw new ExecutionError(
            "array exceeds maximum allowed size",
            "MINNOW_ARRAY_SIZE",
            "54000",
          );
        return encoded;
      });
    },
  };
}

/** Compiles 1-based PostgreSQL array subscripting `array_at(arr, idx)` with governor-charged reusable buffers. */
function readArrayElementAt(
  elemType: PhysicalType,
  a: Vector,
  idxVec: Vector,
  row: number,
): ArrayElement | null {
  if (!isValidSlot(a, row) || !isValidSlot(idxVec, row)) return null;
  const [iflat, islot] = slotOf(idxVec, row);
  const idx = (iflat.data as { values: Int32Array }).values[islot] ?? 0;
  const decoded = decodeArrayValue(elemType, readBytes(a, row));
  if (decoded.dimensions.length !== 1) return null;
  const pos = idx - (decoded.lowerBounds[0] ?? 1);
  if (pos < 0 || pos >= (decoded.dimensions[0] ?? 0)) return null;
  return decoded.elements[pos] ?? null;
}

function compileArrayAt(
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const [arrArg, idxArg] = args;
  if (arrArg === undefined || idxArg === undefined)
    throw new TypeError("array_at expects 2 arguments");
  if (arrArg.type.kind !== "array") throw new TypeError("array_at first argument must be an array");
  const elemType = arrArg.type.element;

  if (elemType.kind === "text" || elemType.kind === "bytes" || elemType.kind === "enum") {
    const out = new VarlenTextOut(type, arena);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const a = arrArg.evaluate(batch, rows);
        const i = idxArg.evaluate(batch, rows);
        return out.build(batch.length, rows, "array_at", (row) => {
          const val = readArrayElementAt(elemType, a, i, row);
          return val instanceof Uint8Array ? val : null;
        });
      },
    };
  }

  const runFixed = (
    validity: Uint32Array,
    write: (row: number, el: ArrayElement) => boolean,
    finish: (len: number, hasNulls: boolean) => FlatVector,
  ): Compiled => ({
    type,
    evaluate(batch: Batch, rows: Selection | null): Vector {
      const a = arrArg.evaluate(batch, rows);
      const idxVec = idxArg.evaluate(batch, rows);
      const count = countIn(rows, batch.length);
      const selected = rowsIn(rows);
      let hasNulls = false;
      validity.fill(0);
      for (let k = 0; k < count; k++) {
        const row = selected[k] ?? 0;
        const el = readArrayElementAt(elemType, a, idxVec, row);
        if (el === null || !write(row, el)) {
          hasNulls = true;
          continue;
        }
        setValidity(validity, row, true);
      }
      return finish(batch.length, hasNulls);
    },
  });

  const capacity = arena.capacity;
  if (elemType.kind === "decimal") {
    const validity = arena.validity();
    arena.take(27 * capacity);
    const scales = new Uint16Array(capacity);
    const specials = new Uint8Array(capacity);
    const wide: bigint[] = new Array<bigint>(capacity).fill(0n);
    const mk = (sp: Uint8Array | null): FlatVector => ({
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: {
        layout: "decimal",
        scale: null,
        scales,
        coefficients: { repr: "wide", values: wide },
        specials: sp,
      },
    });
    const vecNoSpecial = mk(null);
    const vecWithSpecial = mk(specials);
    let hasSpecials = false;
    return runFixed(
      validity,
      (row, el) => {
        if (typeof el !== "object" || !("coefficient" in el)) return false;
        if (el.special !== undefined) {
          hasSpecials = true;
          specials[row] = el.special === "NaN" ? 1 : el.special === "Infinity" ? 2 : 3;
          wide[row] = 0n;
          scales[row] = 0;
        } else {
          specials[row] = 0;
          scales[row] = el.scale;
          wide[row] = el.coefficient;
        }
        return true;
      },
      (len, hasNulls) => {
        const vec = hasSpecials ? vecWithSpecial : vecNoSpecial;
        hasSpecials = false;
        vec.length = len;
        vec.validity = hasNulls ? validity : null;
        return vec;
      },
    );
  }

  if (elemType.kind === "int64" || elemType.kind === "time" || elemType.kind === "timestamp") {
    const validity = arena.validity();
    arena.take(8 * capacity);
    const values = new BigInt64Array(capacity);
    const vec: FlatVector = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: { layout: "int64", values: { repr: "int64", values } },
    };
    return runFixed(
      validity,
      (row, el) => {
        values[row] = el as bigint;
        return true;
      },
      (len, hasNulls) => {
        vec.length = len;
        vec.validity = hasNulls ? validity : null;
        return vec;
      },
    );
  }

  if (elemType.kind === "interval") {
    const validity = arena.validity();
    arena.take(16 * capacity);
    const months = new Int32Array(capacity);
    const days = new Int32Array(capacity);
    const micros = new BigInt64Array(capacity);
    const vec: FlatVector = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: { layout: "interval", months, days, micros: { repr: "int64", values: micros } },
    };
    return runFixed(
      validity,
      (row, el) => {
        const iv = el as {
          readonly months: number;
          readonly days: number;
          readonly micros: bigint;
        };
        months[row] = iv.months;
        days[row] = iv.days;
        micros[row] = iv.micros;
        return true;
      },
      (len, hasNulls) => {
        vec.length = len;
        vec.validity = hasNulls ? validity : null;
        return vec;
      },
    );
  }

  const out = arena.flat(type);
  const d = out.vector.data;
  return runFixed(
    out.validity,
    (row, el) => {
      if (d.layout === "bool") d.values[row] = el === true ? 1 : 0;
      else if (d.layout === "i32" || d.layout === "f32" || d.layout === "f64")
        d.values[row] = el as number;
      else if (d.layout === "fixed16") d.bytes.set(el as Uint8Array, row * 16);
      return true;
    },
    (len, hasNulls) => {
      out.vector.length = len;
      out.vector.validity = hasNulls ? out.validity : null;
      return out.vector;
    },
  );
}

function compareBytesUnsigned(a: Uint8Array, b: Uint8Array): number {
  const min = Math.min(a.length, b.length);
  for (let i = 0; i < min; i++) {
    const diff = (a[i] ?? 0) - (b[i] ?? 0);
    if (diff !== 0) return diff;
  }
  return a.length - b.length;
}

function compareFloatPg(a: number, b: number): number {
  const aNan = Number.isNaN(a);
  const bNan = Number.isNaN(b);
  if (aNan && bNan) return 0;
  if (aNan) return 1;
  if (bNan) return -1;
  return a < b ? -1 : a > b ? 1 : 0;
}

function toDecimalKey(
  type: PhysicalType,
  el: ArrayElement,
): { coefficient: bigint; scale: number; special?: "NaN" | "Infinity" | "-Infinity" } {
  if (type.kind === "decimal")
    return el as { coefficient: bigint; scale: number; special?: "NaN" | "Infinity" | "-Infinity" };
  if (type.kind === "int64") return { coefficient: el as bigint, scale: 0 };
  if (type.kind === "int32") return { coefficient: BigInt(el as number), scale: 0 };
  const n = el as number;
  if (Number.isNaN(n)) return { coefficient: 0n, scale: 0, special: "NaN" };
  if (!Number.isFinite(n))
    return { coefficient: 0n, scale: 0, special: n > 0 ? "Infinity" : "-Infinity" };
  const dec = floatToDecimal(n, 15);
  return { coefficient: dec.coefficient, scale: dec.scale };
}

function toFloat64(type: PhysicalType, el: ArrayElement): number {
  if (type.kind === "float64" || type.kind === "float32" || type.kind === "int32")
    return el as number;
  if (type.kind === "int64") return Number(el);
  if (type.kind === "decimal") {
    const d = el as {
      coefficient: bigint;
      scale: number;
      special?: "NaN" | "Infinity" | "-Infinity";
    };
    if (d.special === "NaN") return NaN;
    if (d.special === "Infinity") return Infinity;
    if (d.special === "-Infinity") return -Infinity;
    return decimalToFloat(d.coefficient, d.scale);
  }
  return NaN;
}

function toBigInt(type: PhysicalType, el: ArrayElement): bigint {
  return type.kind === "int64" ? (el as bigint) : BigInt(el as number);
}

/** Compares two non-null scalar values according to PostgreSQL ordering rules. */
function compareArrayValues(
  lt: PhysicalType,
  lv: ArrayElement,
  rt: PhysicalType,
  rv: ArrayElement,
): number {
  if (lt.kind === rt.kind) {
    switch (lt.kind) {
      case "bool":
        return (lv === true ? 1 : 0) - (rv === true ? 1 : 0);
      case "int32":
      case "date":
        return lv < rv ? -1 : lv > rv ? 1 : 0;
      case "int64":
      case "time":
      case "timestamp":
        return (lv as bigint) < (rv as bigint) ? -1 : (lv as bigint) > (rv as bigint) ? 1 : 0;
      case "float32":
      case "float64":
        return compareFloatPg(lv as number, rv as number);
      case "decimal":
        return compareDecimals(
          lv as { coefficient: bigint; scale: number; special?: "NaN" | "Infinity" | "-Infinity" },
          rv as { coefficient: bigint; scale: number; special?: "NaN" | "Infinity" | "-Infinity" },
        );
      case "interval":
        return compareIntervalsPg(
          lv as { months: number; days: number; micros: bigint },
          rv as { months: number; days: number; micros: bigint },
        );
      case "text":
      case "bytes":
      case "uuid":
        return compareBytesUnsigned(lv as Uint8Array, rv as Uint8Array);
      case "enum": {
        const ls = UTF8_DECODER.decode(lv as Uint8Array);
        const rs = UTF8_DECODER.decode(rv as Uint8Array);
        return lt.labels.indexOf(ls) - lt.labels.indexOf(rs);
      }
    }
  }
  // Date ↔ timestamp[tz] comparison in UTC session.
  if (lt.kind === "timestamp" && rt.kind === "date") {
    const a = lv as bigint;
    const b = dateDaysToTimestampMicros(rv as number);
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (lt.kind === "date" && rt.kind === "timestamp") {
    const a = dateDaysToTimestampMicros(lv as number);
    const b = rv as bigint;
    return a < b ? -1 : a > b ? 1 : 0;
  }
  // Cross-type numeric comparisons follow PostgreSQL's numeric promotion hierarchy.
  if (
    lt.kind === "float64" ||
    rt.kind === "float64" ||
    lt.kind === "float32" ||
    rt.kind === "float32"
  ) {
    return compareFloatPg(toFloat64(lt, lv), toFloat64(rt, rv));
  }
  if (lt.kind === "decimal" || rt.kind === "decimal") {
    return compareDecimals(toDecimalKey(lt, lv), toDecimalKey(rt, rv));
  }
  if (lt.kind === "int64" || rt.kind === "int64") {
    const a = toBigInt(lt, lv);
    const b = toBigInt(rt, rv);
    return a < b ? -1 : a > b ? 1 : 0;
  }
  if (lt.kind === "text" || rt.kind === "text") {
    return compareBytesUnsigned(lv as Uint8Array, rv as Uint8Array);
  }
  throw new TypeError(`Cannot compare ${lt.kind} with array element ${rt.kind}`);
}

function evalCmp(cmp: string, order: number): boolean {
  switch (cmp) {
    case "=":
      return order === 0;
    case "<>":
      return order !== 0;
    case "<":
      return order < 0;
    case "<=":
      return order <= 0;
    case ">":
      return order > 0;
    case ">=":
      return order >= 0;
    default:
      throw new TypeError(`Unknown array comparison operator: ${cmp}`);
  }
}

interface CachedConstantArray {
  readonly buffer: ArrayBufferLike;
  readonly byteOffset: number;
  readonly byteLength: number;
  readonly cmp: string;
  readonly empty: boolean;
  readonly hasNull: boolean;
  readonly elements: ReadonlyArray<ArrayElement | null>;
  // O(1) equality fast paths for `= ANY` and `<> ALL`.
  readonly numSet?: ReadonlySet<number>;
  readonly bigSet?: ReadonlySet<bigint>;
  readonly strSet?: ReadonlySet<string>;
  readonly decSet?: ReadonlySet<string>;
  readonly hasNaN?: boolean;
  /** `numSet` of int32 elements close together (`denseBits`). */
  readonly bits?: { readonly first: number; readonly last: number; readonly words: Uint32Array };
  /** `bigSet`'s safe integers, for a column stored as safe integers. */
  readonly safeSet?: ReadonlySet<number>;
  // O(1) extremum fast paths for `<` / `<=` / `>` / `>=` ANY / ALL.
  readonly minEl?: ArrayElement;
  readonly maxEl?: ArrayElement;
}

const MIN_SAFE = BigInt(Number.MIN_SAFE_INTEGER);
const MAX_SAFE = BigInt(Number.MAX_SAFE_INTEGER);

/**
 * int32 elements as one bit per value between the least and the greatest, when that is no larger
 * than the encoded array (the lookup table's charge covers four times that).
 */
function denseBits(
  elements: ReadonlySet<number>,
  maxBytes: number,
): { readonly first: number; readonly last: number; readonly words: Uint32Array } | undefined {
  let first = Infinity,
    last = -Infinity;
  for (const value of elements) {
    if (!Number.isInteger(value)) return undefined;
    if (value < first) first = value;
    if (value > last) last = value;
  }
  if (first > last || (last - first) / 8 + 4 > maxBytes) return undefined;
  const words = new Uint32Array(((last - first) >>> 5) + 1);
  for (const value of elements) {
    const at = value - first;
    words[at >>> 5] = (words[at >>> 5] ?? 0) | (1 << (at & 31));
  }
  return { first, last, words };
}

function bytesToKeyString(bytes: Uint8Array): string {
  // Exact 1-byte-per-code-unit string key so arbitrary bytes/UUIDs/UTF-8 hash cleanly.
  let out = "";
  for (const b of bytes) out += String.fromCharCode(b);
  return out;
}

function decimalCanonicalKey(
  coefficient: bigint,
  scale: number,
  special?: "NaN" | "Infinity" | "-Infinity",
): string {
  if (special !== undefined) return special;
  if (coefficient === 0n) return "0";
  let digits = coefficient < 0n ? (-coefficient).toString() : coefficient.toString();
  let trim = digits.length;
  while (trim > 1 && digits.charCodeAt(trim - 1) === 48) trim--;
  const stripped = digits.length - trim;
  if (stripped > 0) digits = digits.slice(0, trim);
  const exp = stripped - scale;
  return `${coefficient < 0n ? "-" : ""}${digits}e${String(exp)}`;
}

/** An interval as one number: PostgreSQL compares a month as 30 days and a day as 24 hours. */
export function intervalTotalMicros(iv: {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
}): bigint {
  return BigInt(iv.months) * 30n * MICROS_PER_DAY + BigInt(iv.days) * MICROS_PER_DAY + iv.micros;
}

function decodeArrayOrThrow(elemType: PhysicalType, bytes: Uint8Array): ArrayValue {
  try {
    return decodeArrayValue(elemType, bytes);
  } catch (error) {
    if (error instanceof MalformedArrayError)
      throw new ExecutionError(error.message, "MINNOW_MALFORMED_ARRAY", "22P02");
    throw error;
  }
}

function buildConstantCache(
  bytes: Uint8Array,
  cmp: string,
  leftType: PhysicalType,
  elemType: PhysicalType,
  isAny: boolean,
): CachedConstantArray {
  const elements = decodeArrayOrThrow(elemType, bytes).elements;
  const base = {
    buffer: bytes.buffer,
    byteOffset: bytes.byteOffset,
    byteLength: bytes.byteLength,
    cmp,
    empty: elements.length === 0,
    elements,
  };
  if (elements.length === 0) return { ...base, hasNull: false };
  let hasNull = false;
  let hasNaN = false;
  const lk = leftType.kind;
  const ek = elemType.kind;

  if ((isAny && cmp === "=") || (!isAny && cmp === "<>")) {
    const collect = <T>(toKey: (el: ArrayElement) => T): Set<T> => {
      const set = new Set<T>();
      for (const el of elements) {
        if (el === null) hasNull = true;
        else set.add(toKey(el));
      }
      return set;
    };
    if (
      (lk === "int32" && ek === "int32") ||
      (lk === "date" && ek === "date") ||
      (lk === "bool" && ek === "bool") ||
      ((lk === "float64" || lk === "float32" || lk === "int32") &&
        (ek === "float64" || ek === "float32")) ||
      ((lk === "float64" || lk === "float32") && ek === "int32")
    ) {
      const numSet = new Set<number>();
      for (const el of elements) {
        if (el === null) hasNull = true;
        else {
          const n = ek === "bool" ? (el === true ? 1 : 0) : (el as number);
          if (Number.isNaN(n)) hasNaN = true;
          else numSet.add(n === 0 ? 0 : n);
        }
      }
      const bits = lk === ek && ek !== "bool" ? denseBits(numSet, bytes.byteLength) : undefined;
      return { ...base, hasNull, numSet, hasNaN, ...(bits === undefined ? {} : { bits }) };
    }
    if ((lk === "int64" || lk === "int32") && (ek === "int64" || ek === "int32")) {
      const bigSet = collect((el) => (typeof el === "bigint" ? el : BigInt(el as number)));
      // A column stored as safe integers holds no value outside them, so such an element is no
      // match there.
      const safeSet = new Set<number>();
      for (const value of bigSet)
        if (value >= MIN_SAFE && value <= MAX_SAFE) safeSet.add(Number(value));
      return { ...base, bigSet, safeSet, hasNull };
    }
    if (
      (lk === "time" && ek === "time") ||
      ((lk === "timestamp" || lk === "date") && (ek === "timestamp" || ek === "date"))
    ) {
      return {
        ...base,
        bigSet: collect((el) =>
          ek === "date" ? dateDaysToTimestampMicros(el as number) : (el as bigint),
        ),
        hasNull,
      };
    }
    if (lk === ek && (lk === "text" || lk === "bytes" || lk === "uuid" || lk === "enum")) {
      return { ...base, strSet: collect((el) => bytesToKeyString(el as Uint8Array)), hasNull };
    }
    if (lk === "interval" && ek === "interval") {
      return {
        ...base,
        bigSet: collect((el) =>
          intervalTotalMicros(el as { months: number; days: number; micros: bigint }),
        ),
        hasNull,
      };
    }
    if (
      (lk === "decimal" || lk === "int32" || lk === "int64") &&
      (ek === "decimal" || ek === "int32" || ek === "int64") &&
      (lk === "decimal" || ek === "decimal")
    ) {
      return {
        ...base,
        decSet: collect((el) => {
          const d = toDecimalKey(elemType, el);
          return decimalCanonicalKey(d.coefficient, d.scale, d.special);
        }),
        hasNull,
      };
    }
  }

  let minEl: ArrayElement | undefined;
  let maxEl: ArrayElement | undefined;
  if (cmp === "<" || cmp === "<=" || cmp === ">" || cmp === ">=") {
    for (const el of elements) {
      if (el === null) {
        hasNull = true;
        continue;
      }
      if (minEl === undefined || compareArrayValues(elemType, el, elemType, minEl) < 0) minEl = el;
      if (maxEl === undefined || compareArrayValues(elemType, el, elemType, maxEl) > 0) maxEl = el;
    }
  } else {
    hasNull = elements.includes(null);
  }
  return {
    ...base,
    hasNull,
    ...(minEl !== undefined ? { minEl } : {}),
    ...(maxEl !== undefined ? { maxEl } : {}),
  };
}

/** Compiles `array_any(left, arr, cmp)` and `array_all(left, arr, cmp)` with exact 3-valued SQL logic and O(1) constant-array lookup. */
function compileArrayQuantified(
  isAny: boolean,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const [leftArg, arrArg, cmpArg, collationArg] = args;
  if (leftArg === undefined || arrArg === undefined || cmpArg === undefined)
    throw new TypeError("array_any/array_all expects 3 arguments");
  if (collationArg !== undefined) {
    const colVec = collationArg.evaluate({ length: 1, columns: [], selection: null }, null);
    const colText =
      isValidSlot(colVec, 0) && colVec.form !== "dictionary" ? readText(colVec, 0) : "non-default";
    if (colText !== "C" && colText !== "default")
      throw new UnsupportedPlanError(`comparison under collation ${colText}`);
  }
  if (arrArg.type.kind !== "array")
    throw new TypeError("array_any/array_all requires an array operand");
  const elemType = arrArg.type.element;
  const leftType = leftArg.type;
  const out = arena.flat({ kind: "bool" });

  let cached: CachedConstantArray | null = null;
  let cachedCharge = 0;

  const getConstantCache = (bytes: Uint8Array, cmp: string): CachedConstantArray => {
    if (
      cached !== null &&
      cached.buffer === bytes.buffer &&
      cached.byteOffset === bytes.byteOffset &&
      cached.byteLength === bytes.byteLength &&
      cached.cmp === cmp
    )
      return cached;
    if (cachedCharge > 0) {
      arena.give(cachedCharge);
      cachedCharge = 0;
      cached = null;
    }
    // Charge BEFORE decoding/building the lookup table; never hold an uncharged cache.
    const estBytes = Math.max(64, bytes.byteLength * 4);
    try {
      arena.take(estBytes);
    } catch (error) {
      if (error instanceof ExpressionMemoryError)
        throw new MemoryAdmissionError("array comparison cache", estBytes, 0);
      throw error;
    }
    cachedCharge = estBytes;
    const built = buildConstantCache(bytes, cmp, leftType, elemType, isAny);
    cached = built;
    return built;
  };

  return {
    type: { kind: "bool" },
    evaluate(batch: Batch, rows: Selection | null): Vector {
      const l = leftArg.evaluate(batch, rows);
      const a = arrArg.evaluate(batch, rows);
      const c = cmpArg.evaluate(batch, rows);
      const values = (out.vector.data as { values: Uint8Array }).values;
      let nulls = false;
      const count = countIn(rows, batch.length);
      const idx = rowsIn(rows);

      const hitVal = isAny ? 1 : 0;
      const missVal = isAny ? 0 : 1;
      const writeHit = (row: number, hit: boolean, hasNull: boolean): void => {
        if (hit) {
          values[row] = hitVal;
          setValidity(out.validity, row, true);
        } else if (hasNull) {
          setValidity(out.validity, row, false);
          nulls = true;
        } else {
          values[row] = missVal;
          setValidity(out.validity, row, true);
        }
      };
      const evalElements = (
        row: number,
        leftVal: ArrayElement,
        elements: ReadonlyArray<ArrayElement | null>,
        cmp: string,
      ): void => {
        let sawNull = false;
        for (const el of elements) {
          if (el === null) {
            sawNull = true;
            continue;
          }
          const matched = evalCmp(cmp, compareArrayValues(leftType, leftVal, elemType, el));
          if (isAny ? matched : !matched) {
            values[row] = hitVal;
            setValidity(out.validity, row, true);
            return;
          }
        }
        writeHit(row, false, sawNull);
      };
      const finish = (): Vector => {
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
      };

      // Fast path when both the array and operator are constant (e.g. `= ANY($1)`, `<> ALL($1)`).
      if (a.form === "constant" && c.form === "constant") {
        if (!isValidSlot(a, 0) || !isValidSlot(c, 0)) {
          out.validity.fill(0);
          nulls = true;
          return finish();
        }
        const cmp = readText(c, 0);
        const entry = getConstantCache(readBytes(a, 0), cmp);
        if (entry.empty) {
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            values[row] = missVal;
            setValidity(out.validity, row, true);
          }
          return finish();
        }

        const hasNull = entry.hasNull;
        if (entry.bits !== undefined && l.form === "flat" && l.data.layout === "i32") {
          const { first, last, words } = entry.bits;
          const lVals = l.data.values;
          const lValid = l.validity;
          // A miss beside a NULL element is NULL, not false.
          if (hasNull) nulls = true;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            const word = row >>> 5,
              bit = 1 << (row & 31);
            const v = lVals[row] ?? 0;
            const at = v - first;
            const hit =
              v >= first && v <= last && ((words[at >>> 5] ?? 0) & (1 << (at & 31))) !== 0;
            values[row] = hit ? hitVal : missVal;
            const valid = lValid === null || ((lValid[word] ?? 0) & bit) !== 0;
            if (!valid) nulls = true;
            if (valid && (hit || !hasNull)) out.validity[word] = (out.validity[word] ?? 0) | bit;
            else out.validity[word] = (out.validity[word] ?? 0) & ~bit;
          }
          return finish();
        }

        if (
          entry.safeSet !== undefined &&
          l.form === "flat" &&
          l.data.layout === "int64" &&
          l.data.values.repr === "safe"
        ) {
          const set = entry.safeSet;
          const lVals = l.data.values.values;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            if (!isValidSlot(l, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const v = lVals[row] ?? 0;
            writeHit(row, set.has(v === 0 ? 0 : v), hasNull);
          }
          return finish();
        }

        if (entry.numSet !== undefined) {
          const set = entry.numSet;
          const hasNaN = entry.hasNaN === true;
          if (
            l.form === "flat" &&
            (l.data.layout === "i32" ||
              l.data.layout === "f64" ||
              l.data.layout === "f32" ||
              l.data.layout === "bool")
          ) {
            const lVals = l.data.values;
            const lValid = l.validity;
            for (let k = 0; k < count; k++) {
              const row = idx[k] ?? 0;
              if (lValid !== null && ((lValid[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              const v = lVals[row] ?? 0;
              writeHit(row, Number.isNaN(v) ? hasNaN : set.has(v === 0 ? 0 : v), hasNull);
            }
          } else {
            for (let k = 0; k < count; k++) {
              const row = idx[k] ?? 0;
              const leftVal = vectorSlotToArrayElement(l, row);
              if (leftVal === null) {
                setValidity(out.validity, row, false);
                nulls = true;
                continue;
              }
              const v = leftType.kind === "bool" ? (leftVal === true ? 1 : 0) : (leftVal as number);
              writeHit(row, Number.isNaN(v) ? hasNaN : set.has(v === 0 ? 0 : v), hasNull);
            }
          }
          return finish();
        }

        if (entry.bigSet !== undefined) {
          const set = entry.bigSet;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            const leftVal = vectorSlotToArrayElement(l, row);
            if (leftVal === null) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const bv =
              leftType.kind === "interval"
                ? intervalTotalMicros(leftVal as { months: number; days: number; micros: bigint })
                : leftType.kind === "date"
                  ? dateDaysToTimestampMicros(leftVal as number)
                  : typeof leftVal === "bigint"
                    ? leftVal
                    : BigInt(leftVal as number);
            writeHit(row, set.has(bv), hasNull);
          }
          return finish();
        }

        if (entry.strSet !== undefined) {
          const set = entry.strSet;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            if (!isValidSlot(l, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const [flat, slot] = slotOf(l, row);
            const key =
              flat.data.layout === "varlen"
                ? bytesToKeyString(
                    flat.data.bytes.subarray(
                      flat.data.offsets[slot] ?? 0,
                      flat.data.offsets[slot + 1] ?? 0,
                    ),
                  )
                : flat.data.layout === "fixed16"
                  ? bytesToKeyString(flat.data.bytes.subarray(slot * 16, (slot + 1) * 16))
                  : "";
            writeHit(row, set.has(key), hasNull);
          }
          return finish();
        }

        if (entry.decSet !== undefined) {
          const set = entry.decSet;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            if (!isValidSlot(l, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const [flat, slot] = slotOf(l, row);
            let key: string;
            if (flat.data.layout === "decimal") {
              const sp = specialAt(flat.data, slot);
              key =
                sp === 1
                  ? "NaN"
                  : sp === 2
                    ? "Infinity"
                    : sp === 3
                      ? "-Infinity"
                      : decimalCanonicalKey(
                          coefficientAt(flat.data, slot),
                          scaleAt(flat.data, slot),
                        );
            } else if (flat.data.layout === "int64") {
              key = decimalCanonicalKey(int64At(flat.data.values, slot), 0);
            } else {
              key = decimalCanonicalKey(
                BigInt((flat.data as { values: Int32Array }).values[slot] ?? 0),
                0,
              );
            }
            writeHit(row, set.has(key), hasNull);
          }
          return finish();
        }

        if (cmp === "<" || cmp === "<=" || cmp === ">" || cmp === ">=") {
          const target = isAny === (cmp === ">" || cmp === ">=") ? entry.minEl : entry.maxEl;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            const leftVal = vectorSlotToArrayElement(l, row);
            if (leftVal === null || target === undefined) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const matched = evalCmp(cmp, compareArrayValues(leftType, leftVal, elemType, target));
            writeHit(row, isAny ? matched : !matched, hasNull);
          }
          return finish();
        }

        for (let k = 0; k < count; k++) {
          const row = idx[k] ?? 0;
          const leftVal = vectorSlotToArrayElement(l, row);
          if (leftVal === null) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          evalElements(row, leftVal, entry.elements, cmp);
        }
        return finish();
      }

      // Row-varying array column path.
      for (let k = 0; k < count; k++) {
        const row = idx[k] ?? 0;
        if (!isValidSlot(a, row) || !isValidSlot(c, row)) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        const cmp = readText(c, row);
        const decoded = decodeArrayOrThrow(elemType, readBytes(a, row));
        if (decoded.elements.length === 0) {
          values[row] = missVal;
          setValidity(out.validity, row, true);
          continue;
        }
        const leftVal = vectorSlotToArrayElement(l, row);
        if (leftVal === null) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        evalElements(row, leftVal, decoded.elements, cmp);
      }
      return finish();
    },
  };
}

/** Dispatches `array_construct`, `array_at`, `array_any`, and `array_all`. */
export function compileArray(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  switch (fn) {
    case "array_construct":
      return compileArrayConstruct(type, args, arena);
    case "array_at":
      return compileArrayAt(type, args, arena);
    case "array_any":
      return compileArrayQuantified(true, args, arena);
    case "array_all":
      return compileArrayQuantified(false, args, arena);
    default:
      throw new TypeError(`Unknown array kernel: ${fn}`);
  }
}
