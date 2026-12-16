/**
 * 1.0 Array constructor (`array_construct`), 1-based subscripting (`array_at`), element cast
 * (`compileArrayElementCast`), and quantified array comparison (`array_any`, `array_all`) kernels
 * matching PostgreSQL 18.
 */
import type { PhysicalType } from "../../types.js";
import { decimalToFloat, floatToDecimal } from "../../types.js";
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
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "./numeric.js";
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

const UTF8_DECODER = new TextDecoder();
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

  // Variable-length element types use VarlenTextOut.
  if (elemType.kind === "text" || elemType.kind === "bytes" || elemType.kind === "enum") {
    const out = new VarlenTextOut(type, arena);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const a = arrArg.evaluate(batch, rows);
        const i = idxArg.evaluate(batch, rows);
        return out.build(batch.length, rows, "array_at", (row) => {
          if (!isValidSlot(a, row) || !isValidSlot(i, row)) return null;
          const [iflat, islot] = slotOf(i, row);
          const idx = (iflat.data as { values: Int32Array }).values[islot] ?? 0;
          const decoded = decodeArrayValue(elemType, readBytes(a, row));
          if (decoded.dimensions.length !== 1) return null;
          const dim = decoded.dimensions[0] ?? 0;
          const lower = decoded.lowerBounds[0] ?? 1;
          const pos = idx - lower;
          if (pos < 0 || pos >= dim) return null;
          const val = decoded.elements[pos] ?? null;
          return val instanceof Uint8Array ? val : null;
        });
      },
    };
  }

  // Decimal elements: charge and reuse scales/specials/wide buffers once at compile time.
  if (elemType.kind === "decimal") {
    const capacity = arena.capacity;
    const validity = arena.validity();
    arena.take(2 * capacity + capacity + 24 * capacity);
    const scales = new Uint16Array(capacity);
    const specials = new Uint8Array(capacity);
    const wide: bigint[] = new Array<bigint>(capacity).fill(0n);
    const dataNoSpecial: DecimalData = {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: { repr: "wide", values: wide },
      specials: null,
    };
    const dataWithSpecial: DecimalData = {
      layout: "decimal",
      scale: null,
      scales,
      coefficients: { repr: "wide", values: wide },
      specials,
    };
    const vecNoSpecial: FlatVector = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: dataNoSpecial,
    };
    const vecWithSpecial: FlatVector = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: dataWithSpecial,
    };
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const a = arrArg.evaluate(batch, rows);
        const idxVec = idxArg.evaluate(batch, rows);
        const count = countIn(rows, batch.length);
        const selected = rowsIn(rows);
        let hasNulls = false;
        let hasSpecials = false;
        validity.fill(0);
        for (let k = 0; k < count; k++) {
          const row = selected[k] ?? 0;
          if (!isValidSlot(a, row) || !isValidSlot(idxVec, row)) {
            hasNulls = true;
            continue;
          }
          const [iflat, islot] = slotOf(idxVec, row);
          const idx = (iflat.data as { values: Int32Array }).values[islot] ?? 0;
          const decoded = decodeArrayValue(elemType, readBytes(a, row));
          if (decoded.dimensions.length !== 1) {
            hasNulls = true;
            continue;
          }
          const pos = idx - (decoded.lowerBounds[0] ?? 1);
          if (pos < 0 || pos >= (decoded.dimensions[0] ?? 0)) {
            hasNulls = true;
            continue;
          }
          const el = decoded.elements[pos] ?? null;
          if (el === null || typeof el !== "object" || !("coefficient" in el)) {
            hasNulls = true;
            continue;
          }
          setValidity(validity, row, true);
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
        }
        const vec = hasSpecials ? vecWithSpecial : vecNoSpecial;
        vec.length = batch.length;
        vec.validity = hasNulls ? validity : null;
        return vec;
      },
    };
  }

  // Int64 / time / timestamp elements: charge and reuse BigInt64Array once at compile time.
  if (elemType.kind === "int64" || elemType.kind === "time" || elemType.kind === "timestamp") {
    const capacity = arena.capacity;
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
    return {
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
          if (!isValidSlot(a, row) || !isValidSlot(idxVec, row)) {
            hasNulls = true;
            continue;
          }
          const [iflat, islot] = slotOf(idxVec, row);
          const idx = (iflat.data as { values: Int32Array }).values[islot] ?? 0;
          const decoded = decodeArrayValue(elemType, readBytes(a, row));
          if (decoded.dimensions.length !== 1) {
            hasNulls = true;
            continue;
          }
          const pos = idx - (decoded.lowerBounds[0] ?? 1);
          if (pos < 0 || pos >= (decoded.dimensions[0] ?? 0)) {
            hasNulls = true;
            continue;
          }
          const el = decoded.elements[pos] ?? null;
          if (el === null) {
            hasNulls = true;
            continue;
          }
          setValidity(validity, row, true);
          values[row] = el as bigint;
        }
        vec.length = batch.length;
        vec.validity = hasNulls ? validity : null;
        return vec;
      },
    };
  }

  // Interval elements: charge and reuse months, days, and BigInt64Array micros once at compile time.
  if (elemType.kind === "interval") {
    const capacity = arena.capacity;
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
    return {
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
          if (!isValidSlot(a, row) || !isValidSlot(idxVec, row)) {
            hasNulls = true;
            continue;
          }
          const [iflat, islot] = slotOf(idxVec, row);
          const idx = (iflat.data as { values: Int32Array }).values[islot] ?? 0;
          const decoded = decodeArrayValue(elemType, readBytes(a, row));
          if (decoded.dimensions.length !== 1) {
            hasNulls = true;
            continue;
          }
          const pos = idx - (decoded.lowerBounds[0] ?? 1);
          if (pos < 0 || pos >= (decoded.dimensions[0] ?? 0)) {
            hasNulls = true;
            continue;
          }
          const el = decoded.elements[pos] ?? null;
          if (el === null) {
            hasNulls = true;
            continue;
          }
          const iv = el as {
            readonly months: number;
            readonly days: number;
            readonly micros: bigint;
          };
          setValidity(validity, row, true);
          months[row] = iv.months;
          days[row] = iv.days;
          micros[row] = iv.micros;
        }
        vec.length = batch.length;
        vec.validity = hasNulls ? validity : null;
        return vec;
      },
    };
  }

  // bool, i32, f32, f64, date, uuid (fixed16): directly reuse arena.flat buffer.
  const out = arena.flat(type);
  return {
    type,
    evaluate(batch: Batch, rows: Selection | null): Vector {
      const a = arrArg.evaluate(batch, rows);
      const idxVec = idxArg.evaluate(batch, rows);
      const count = countIn(rows, batch.length);
      const selected = rowsIn(rows);
      let hasNulls = false;
      out.validity.fill(0);
      const d = out.vector.data;
      for (let k = 0; k < count; k++) {
        const row = selected[k] ?? 0;
        if (!isValidSlot(a, row) || !isValidSlot(idxVec, row)) {
          hasNulls = true;
          continue;
        }
        const [iflat, islot] = slotOf(idxVec, row);
        const idx = (iflat.data as { values: Int32Array }).values[islot] ?? 0;
        const decoded = decodeArrayValue(elemType, readBytes(a, row));
        if (decoded.dimensions.length !== 1) {
          hasNulls = true;
          continue;
        }
        const pos = idx - (decoded.lowerBounds[0] ?? 1);
        if (pos < 0 || pos >= (decoded.dimensions[0] ?? 0)) {
          hasNulls = true;
          continue;
        }
        const el = decoded.elements[pos] ?? null;
        if (el === null) {
          hasNulls = true;
          continue;
        }
        setValidity(out.validity, row, true);
        switch (d.layout) {
          case "bool":
            d.values[row] = el === true ? 1 : 0;
            break;
          case "i32":
          case "f32":
          case "f64":
            d.values[row] = el as number;
            break;
          case "fixed16":
            d.bytes.set(el as Uint8Array, row * 16);
            break;
        }
      }
      out.vector.length = batch.length;
      out.vector.validity = hasNulls ? out.validity : null;
      return out.vector;
    },
  };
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
  // O(1) extremum fast paths for `<` / `<=` / `>` / `>=` ANY / ALL.
  readonly minEl?: ArrayElement;
  readonly maxEl?: ArrayElement;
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

function intervalTotalMicros(iv: {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
}): bigint {
  return BigInt(iv.months) * 30n * MICROS_PER_DAY + BigInt(iv.days) * MICROS_PER_DAY + iv.micros;
}

function buildConstantCache(
  bytes: Uint8Array,
  cmp: string,
  leftType: PhysicalType,
  elemType: PhysicalType,
  isAny: boolean,
): CachedConstantArray {
  let decoded: ArrayValue;
  try {
    decoded = decodeArrayValue(elemType, bytes);
  } catch (error) {
    if (error instanceof MalformedArrayError)
      throw new ExecutionError(error.message, "MINNOW_MALFORMED_ARRAY", "22P02");
    throw error;
  }
  const elements = decoded.elements;
  if (elements.length === 0) {
    return {
      buffer: bytes.buffer,
      byteOffset: bytes.byteOffset,
      byteLength: bytes.byteLength,
      cmp,
      empty: true,
      hasNull: false,
      elements,
    };
  }
  let hasNull = false;
  let hasNaN = false;
  const wantEqSet = (isAny && cmp === "=") || (!isAny && cmp === "<>");
  const wantExtremum = cmp === "<" || cmp === "<=" || cmp === ">" || cmp === ">=";

  let numSet: Set<number> | undefined;
  let bigSet: Set<bigint> | undefined;
  let strSet: Set<string> | undefined;

  if (wantEqSet) {
    if (
      (leftType.kind === "int32" && elemType.kind === "int32") ||
      (leftType.kind === "date" && elemType.kind === "date") ||
      (leftType.kind === "bool" && elemType.kind === "bool") ||
      ((leftType.kind === "float64" || leftType.kind === "float32" || leftType.kind === "int32") &&
        (elemType.kind === "float64" || elemType.kind === "float32")) ||
      ((leftType.kind === "float64" || leftType.kind === "float32") && elemType.kind === "int32")
    ) {
      numSet = new Set<number>();
      for (const el of elements) {
        if (el === null) {
          hasNull = true;
          continue;
        }
        const n = elemType.kind === "bool" ? (el === true ? 1 : 0) : (el as number);
        if (Number.isNaN(n)) hasNaN = true;
        else numSet.add(n === 0 ? 0 : n);
      }
      return {
        buffer: bytes.buffer,
        byteOffset: bytes.byteOffset,
        byteLength: bytes.byteLength,
        cmp,
        empty: false,
        hasNull,
        elements,
        numSet,
        hasNaN,
      };
    }
    if (
      (leftType.kind === "int64" || leftType.kind === "int32") &&
      (elemType.kind === "int64" || elemType.kind === "int32")
    ) {
      bigSet = new Set<bigint>();
      for (const el of elements) {
        if (el === null) {
          hasNull = true;
          continue;
        }
        bigSet.add(typeof el === "bigint" ? el : BigInt(el as number));
      }
      return {
        buffer: bytes.buffer,
        byteOffset: bytes.byteOffset,
        byteLength: bytes.byteLength,
        cmp,
        empty: false,
        hasNull,
        elements,
        bigSet,
      };
    }
    if (
      (leftType.kind === "time" && elemType.kind === "time") ||
      ((leftType.kind === "timestamp" || leftType.kind === "date") &&
        (elemType.kind === "timestamp" || elemType.kind === "date"))
    ) {
      bigSet = new Set<bigint>();
      for (const el of elements) {
        if (el === null) {
          hasNull = true;
          continue;
        }
        bigSet.add(
          elemType.kind === "date" ? dateDaysToTimestampMicros(el as number) : (el as bigint),
        );
      }
      return {
        buffer: bytes.buffer,
        byteOffset: bytes.byteOffset,
        byteLength: bytes.byteLength,
        cmp,
        empty: false,
        hasNull,
        elements,
        bigSet,
      };
    }
    if (
      (leftType.kind === "text" && elemType.kind === "text") ||
      (leftType.kind === "bytes" && elemType.kind === "bytes") ||
      (leftType.kind === "uuid" && elemType.kind === "uuid") ||
      (leftType.kind === "enum" && elemType.kind === "enum")
    ) {
      strSet = new Set<string>();
      for (const el of elements) {
        if (el === null) {
          hasNull = true;
          continue;
        }
        strSet.add(bytesToKeyString(el as Uint8Array));
      }
      return {
        buffer: bytes.buffer,
        byteOffset: bytes.byteOffset,
        byteLength: bytes.byteLength,
        cmp,
        empty: false,
        hasNull,
        elements,
        strSet,
      };
    }
    if (leftType.kind === "interval" && elemType.kind === "interval") {
      bigSet = new Set<bigint>();
      for (const el of elements) {
        if (el === null) {
          hasNull = true;
          continue;
        }
        bigSet.add(intervalTotalMicros(el as { months: number; days: number; micros: bigint }));
      }
      return {
        buffer: bytes.buffer,
        byteOffset: bytes.byteOffset,
        byteLength: bytes.byteLength,
        cmp,
        empty: false,
        hasNull,
        elements,
        bigSet,
      };
    }
    if (
      (leftType.kind === "decimal" || leftType.kind === "int32" || leftType.kind === "int64") &&
      (elemType.kind === "decimal" || elemType.kind === "int32" || elemType.kind === "int64") &&
      (leftType.kind === "decimal" || elemType.kind === "decimal")
    ) {
      const decSet = new Set<string>();
      for (const el of elements) {
        if (el === null) {
          hasNull = true;
          continue;
        }
        const d = toDecimalKey(elemType, el);
        decSet.add(decimalCanonicalKey(d.coefficient, d.scale, d.special));
      }
      return {
        buffer: bytes.buffer,
        byteOffset: bytes.byteOffset,
        byteLength: bytes.byteLength,
        cmp,
        empty: false,
        hasNull,
        elements,
        decSet,
      };
    }
  }

  let minEl: ArrayElement | undefined;
  let maxEl: ArrayElement | undefined;
  if (wantExtremum) {
    for (const el of elements) {
      if (el === null) {
        hasNull = true;
        continue;
      }
      if (minEl === undefined || compareArrayValues(elemType, el, elemType, minEl) < 0) minEl = el;
      if (maxEl === undefined || compareArrayValues(elemType, el, elemType, maxEl) > 0) maxEl = el;
    }
  } else {
    for (const el of elements) {
      if (el === null) {
        hasNull = true;
        break;
      }
    }
  }

  return {
    buffer: bytes.buffer,
    byteOffset: bytes.byteOffset,
    byteLength: bytes.byteLength,
    cmp,
    empty: false,
    hasNull,
    elements,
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

      // Fast path when both the array and operator are constant (e.g. `= ANY($1)`, `<> ALL($1)`).
      if (a.form === "constant" && c.form === "constant") {
        if (!isValidSlot(a, 0) || !isValidSlot(c, 0)) {
          out.validity.fill(0);
          out.vector.length = batch.length;
          out.vector.validity = out.validity;
          return out.vector;
        }
        const cmp = readText(c, 0);
        const entry = getConstantCache(readBytes(a, 0), cmp);
        if (entry.empty) {
          const fill = isAny ? 0 : 1;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            values[row] = fill;
            setValidity(out.validity, row, true);
          }
          out.vector.length = batch.length;
          out.vector.validity = null;
          return out.vector;
        }

        // O(1) Set fast path for `= ANY` (hit => true, miss => hasNull ? NULL : false)
        // and `<> ALL` (hit => false, miss => hasNull ? NULL : true).
        if (entry.numSet !== undefined) {
          const set = entry.numSet;
          const hasNull = entry.hasNull;
          const hasNaN = entry.hasNaN === true;
          const hitVal = isAny ? 1 : 0;
          const missVal = isAny ? 0 : 1;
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
              const hit = Number.isNaN(v) ? hasNaN : set.has(v === 0 ? 0 : v);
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
              const hit = Number.isNaN(v) ? hasNaN : set.has(v === 0 ? 0 : v);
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
            }
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }

        if (entry.bigSet !== undefined) {
          const set = entry.bigSet;
          const hasNull = entry.hasNull;
          const hitVal = isAny ? 1 : 0;
          const missVal = isAny ? 0 : 1;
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
            if (set.has(bv)) {
              values[row] = hitVal;
              setValidity(out.validity, row, true);
            } else if (hasNull) {
              setValidity(out.validity, row, false);
              nulls = true;
            } else {
              values[row] = missVal;
              setValidity(out.validity, row, true);
            }
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }

        if (entry.strSet !== undefined) {
          const set = entry.strSet;
          const hasNull = entry.hasNull;
          const hitVal = isAny ? 1 : 0;
          const missVal = isAny ? 0 : 1;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            if (!isValidSlot(l, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const [flat, slot] = slotOf(l, row);
            let key: string;
            if (flat.data.layout === "varlen") {
              const start = flat.data.offsets[slot] ?? 0;
              const end = flat.data.offsets[slot + 1] ?? 0;
              key = bytesToKeyString(flat.data.bytes.subarray(start, end));
            } else if (flat.data.layout === "fixed16") {
              key = bytesToKeyString(flat.data.bytes.subarray(slot * 16, (slot + 1) * 16));
            } else {
              key = "";
            }
            if (set.has(key)) {
              values[row] = hitVal;
              setValidity(out.validity, row, true);
            } else if (hasNull) {
              setValidity(out.validity, row, false);
              nulls = true;
            } else {
              values[row] = missVal;
              setValidity(out.validity, row, true);
            }
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }

        if (entry.decSet !== undefined) {
          const set = entry.decSet;
          const hasNull = entry.hasNull;
          const hitVal = isAny ? 1 : 0;
          const missVal = isAny ? 0 : 1;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            if (!isValidSlot(l, row)) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            let key: string;
            const [flat, slot] = slotOf(l, row);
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
            if (set.has(key)) {
              values[row] = hitVal;
              setValidity(out.validity, row, true);
            } else if (hasNull) {
              setValidity(out.validity, row, false);
              nulls = true;
            } else {
              values[row] = missVal;
              setValidity(out.validity, row, true);
            }
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }

        // O(1) Extremum fast path for `<` / `<=` / `>` / `>=` ANY / ALL.
        if (cmp === "<" || cmp === "<=" || cmp === ">" || cmp === ">=") {
          const target = isAny
            ? cmp === ">" || cmp === ">="
              ? entry.minEl
              : entry.maxEl
            : cmp === ">" || cmp === ">="
              ? entry.maxEl
              : entry.minEl;
          const hasNull = entry.hasNull;
          for (let k = 0; k < count; k++) {
            const row = idx[k] ?? 0;
            const leftVal = vectorSlotToArrayElement(l, row);
            if (leftVal === null) {
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            if (target === undefined) {
              // Array has only NULLs.
              setValidity(out.validity, row, false);
              nulls = true;
              continue;
            }
            const matched = evalCmp(cmp, compareArrayValues(leftType, leftVal, elemType, target));
            if (isAny) {
              if (matched) {
                values[row] = 1;
                setValidity(out.validity, row, true);
              } else if (hasNull) {
                setValidity(out.validity, row, false);
                nulls = true;
              } else {
                values[row] = 0;
                setValidity(out.validity, row, true);
              }
            } else {
              if (!matched) {
                values[row] = 0;
                setValidity(out.validity, row, true);
              } else if (hasNull) {
                setValidity(out.validity, row, false);
                nulls = true;
              } else {
                values[row] = 1;
                setValidity(out.validity, row, true);
              }
            }
          }
          out.vector.length = batch.length;
          out.vector.validity = nulls ? out.validity : null;
          return out.vector;
        }

        // Fallback using cached decoded elements (e.g. decimal / interval / `<> ANY` / `= ALL`).
        for (let k = 0; k < count; k++) {
          const row = idx[k] ?? 0;
          const leftVal = vectorSlotToArrayElement(l, row);
          if (leftVal === null) {
            setValidity(out.validity, row, false);
            nulls = true;
            continue;
          }
          let sawNull = false;
          let decided: boolean | null = null;
          for (const el of entry.elements) {
            if (el === null) {
              sawNull = true;
              continue;
            }
            const matched = evalCmp(cmp, compareArrayValues(leftType, leftVal, elemType, el));
            if (isAny && matched) {
              decided = true;
              break;
            }
            if (!isAny && !matched) {
              decided = false;
              break;
            }
          }
          if (decided !== null) {
            values[row] = decided ? 1 : 0;
            setValidity(out.validity, row, true);
          } else if (sawNull) {
            setValidity(out.validity, row, false);
            nulls = true;
          } else {
            values[row] = isAny ? 0 : 1;
            setValidity(out.validity, row, true);
          }
        }
        out.vector.length = batch.length;
        out.vector.validity = nulls ? out.validity : null;
        return out.vector;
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
        let decoded: ArrayValue;
        try {
          decoded = decodeArrayValue(elemType, readBytes(a, row));
        } catch (error) {
          if (error instanceof MalformedArrayError)
            throw new ExecutionError(error.message, "MINNOW_MALFORMED_ARRAY", "22P02");
          throw error;
        }
        // PostgreSQL: empty array yields FALSE for ANY and TRUE for ALL even when left is NULL.
        if (decoded.elements.length === 0) {
          values[row] = isAny ? 0 : 1;
          setValidity(out.validity, row, true);
          continue;
        }
        const leftVal = vectorSlotToArrayElement(l, row);
        if (leftVal === null) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        let sawNull = false;
        let decided: boolean | null = null;
        for (const el of decoded.elements) {
          if (el === null) {
            sawNull = true;
            continue;
          }
          const matched = evalCmp(cmp, compareArrayValues(leftType, leftVal, elemType, el));
          if (isAny && matched) {
            decided = true;
            break;
          }
          if (!isAny && !matched) {
            decided = false;
            break;
          }
        }
        if (decided !== null) {
          values[row] = decided ? 1 : 0;
          setValidity(out.validity, row, true);
        } else if (sawNull) {
          setValidity(out.validity, row, false);
          nulls = true;
        } else {
          values[row] = isAny ? 0 : 1;
          setValidity(out.validity, row, true);
        }
      }
      out.vector.length = batch.length;
      out.vector.validity = nulls ? out.validity : null;
      return out.vector;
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
