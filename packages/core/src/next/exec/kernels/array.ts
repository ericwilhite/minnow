/**
 * 1.0 Array constructor (`array_construct`), 1-based subscripting (`array_at`), and
 * quantified array comparison (`array_any`, `array_all`) kernels matching PostgreSQL 18.
 */
import type { PhysicalType } from "../../types.js";
import { decimalToFloat, floatToDecimal } from "../../types.js";
import {
  decodeArrayValue,
  encodeArrayValue,
  MalformedArrayError,
  MAX_ARRAY_DIMENSIONS,
  type ArrayElement,
} from "../../vector/array-value.js";
import { int64At } from "../../vector/int64.js";
import type { Batch, FlatVector, Selection, Vector, VectorData } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
import { compareDecimals } from "../semantic.js";
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "./numeric.js";
import { MAX_TEXT_OUTPUT_BYTES, VarlenTextOut } from "./text.js";
import {
  countIn,
  isValidSlot,
  rowsIn,
  setValidity,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const UTF8_DECODER = new TextDecoder();
const MICROS_PER_DAY = 86_400_000_000n;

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
            if (!isValidSlot(vec, row))
              throw new ExecutionError(
                "multidimensional arrays must have array expressions with matching dimensions",
                "MINNOW_ARRAY_DIMENSIONS",
                "2202E",
              );
            const sub = decodeArrayValue(elementType, readBytes(vec, row));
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

/** Compiles 1-based PostgreSQL array subscripting `array_at(arr, idx)`. */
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

  // Fixed-width / decimal / interval / uuid element types.
  if (elemType.kind === "decimal") {
    const out = arena.flat(type);
    return {
      type,
      evaluate(batch: Batch, rows: Selection | null): Vector {
        const a = arrArg.evaluate(batch, rows);
        const idxVec = idxArg.evaluate(batch, rows);
        const count = countIn(rows, batch.length);
        const selected = rowsIn(rows);
        const scales = new Uint16Array(batch.length);
        const specials = new Uint8Array(batch.length);
        const wide: bigint[] = new Array<bigint>(batch.length).fill(0n);
        let hasNulls = false;
        let hasSpecials = false;
        out.validity.fill(0);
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
          setValidity(out.validity, row, true);
          if (el.special !== undefined) {
            hasSpecials = true;
            specials[row] = el.special === "NaN" ? 1 : el.special === "Infinity" ? 2 : 3;
          } else {
            scales[row] = el.scale;
            wide[row] = el.coefficient;
          }
        }
        const data: DecimalData = {
          layout: "decimal",
          scale: null,
          scales,
          coefficients: { repr: "wide", values: wide },
          specials: hasSpecials ? specials : null,
        };
        const vec: FlatVector = {
          form: "flat",
          type,
          length: batch.length,
          validity: hasNulls ? out.validity : null,
          data,
        };
        return vec;
      },
    };
  }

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
      const int64Buf = d.layout === "int64" ? new BigInt64Array(batch.length) : null;
      const intervalMicros = d.layout === "interval" ? new BigInt64Array(batch.length) : null;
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
          case "int64":
            if (int64Buf !== null) int64Buf[row] = el as bigint;
            break;
          case "fixed16":
            d.bytes.set(el as Uint8Array, row * 16);
            break;
          case "interval": {
            const iv = el as {
              readonly months: number;
              readonly days: number;
              readonly micros: bigint;
            };
            d.months[row] = iv.months;
            d.days[row] = iv.days;
            if (intervalMicros !== null) intervalMicros[row] = iv.micros;
            break;
          }
        }
      }
      if (d.layout === "int64" && int64Buf !== null) {
        return {
          form: "flat",
          type,
          length: batch.length,
          validity: hasNulls ? out.validity : null,
          data: { layout: "int64", values: { repr: "int64", values: int64Buf } },
        };
      }
      if (d.layout === "interval" && intervalMicros !== null) {
        return {
          form: "flat",
          type,
          length: batch.length,
          validity: hasNulls ? out.validity : null,
          data: {
            layout: "interval",
            months: d.months,
            days: d.days,
            micros: { repr: "int64", values: intervalMicros },
          },
        };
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

/** Compiles `array_any(left, arr, cmp)` and `array_all(left, arr, cmp)` with exact 3-valued SQL logic. */
function compileArrayQuantified(
  isAny: boolean,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  const [leftArg, arrArg, cmpArg] = args;
  if (leftArg === undefined || arrArg === undefined || cmpArg === undefined)
    throw new TypeError("array_any/array_all expects 3 arguments");
  if (arrArg.type.kind !== "array")
    throw new TypeError("array_any/array_all requires an array operand");
  const elemType = arrArg.type.element;
  const leftType = leftArg.type;
  const out = arena.flat({ kind: "bool" });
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
      for (let k = 0; k < count; k++) {
        const row = idx[k] ?? 0;
        if (!isValidSlot(a, row) || !isValidSlot(c, row)) {
          setValidity(out.validity, row, false);
          nulls = true;
          continue;
        }
        const cmp = readText(c, row);
        let decoded;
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
