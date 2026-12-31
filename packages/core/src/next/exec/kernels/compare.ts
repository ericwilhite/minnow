/**
 * Comparison kernels: `compare` (= <> < <= > >=) and `distinctFrom` over every orderable layout,
 * producing a bool vector with SQL's null propagation (distinctFrom is never null).
 *
 * ## Orders (PostgreSQL)
 * - Integers, dates, times, timestamps: numeric order of the stored value (±infinity sentinels
 *   order correctly as int min/max).
 * - Floats: NaN equals NaN and is greater than every other value; −0 = 0.
 * - Decimal: by value across scales (1.50 = 1.5); NaN greatest, then +Infinity; −Infinity least.
 * - Text, bytes, uuid: unsigned byte order (the C collation). A dictionary
 *   operand against a constant is compared once per dictionary entry and then mapped by code; two
 *   operands over the same dictionary compare codes for (in)equality.
 * - Bool: false < true.
 * - Enum: equality by the label's bytes, order by its declaration rank (enum-ranks.ts).
 * Intervals use a separate exact 30-day-month comparator, and JSONB and arrays their own
 * (structural-compare.ts). Explicit ICU collations are not compiled here yet (`compileCompare`
 * throws `UnsupportedPlanError`).
 */
import { EnumRanks } from "./enum-ranks.js";
import { IntervalCompare } from "./interval-compare.js";
import { compileStructuralCompare } from "./structural-compare.js";
import type { PhysicalType } from "../../types.js";
import { layoutOf } from "../../types.js";
import { compareBytes } from "../../vector/varlen.js";
import type {
  Batch,
  FlatVector,
  Int64Values,
  Selection,
  Validity,
  Vector,
} from "../../vector/vector.js";
import {
  bigAt,
  coefficientAt,
  constantIsNull,
  scaleAt,
  specialAt,
  POW10,
  type DecimalData,
} from "./numeric.js";
import {
  IDENTITY as IMPORTED_IDENTITY,
  combineValidity,
  flatOf,
  slotIndex,
  nullConstant,
  countIn,
  rowsIn,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";
import { MAX_SAFE as IMPORTED_MAX_SAFE } from "../../vector/int64.js";
import { UnsupportedPlanError } from "../errors.js";
import { SCRATCH, compare as compareLimbs, int64Words, scaleUp } from "./limbs.js";

export type CompareOp = "=" | "<>" | "<" | "<=" | ">" | ">=";
const MAX_SAFE = IMPORTED_MAX_SAFE;
const IDENTITY = IMPORTED_IDENTITY;

/** RESULT[op][order + 1]: the comparison's truth for order −1, 0, 1. */
const RESULT: Record<CompareOp, Uint8Array> = {
  "=": Uint8Array.of(0, 1, 0),
  "<>": Uint8Array.of(1, 0, 1),
  "<": Uint8Array.of(1, 0, 0),
  "<=": Uint8Array.of(1, 1, 0),
  ">": Uint8Array.of(0, 0, 1),
  ">=": Uint8Array.of(0, 1, 1),
};

const BOOL: PhysicalType = { kind: "bool" };

function floatOrder(x: number, y: number): number {
  if (x !== x) return y !== y ? 0 : 1; // NaN
  if (y !== y) return -1;
  return x < y ? -1 : x > y ? 1 : 0;
}

function bigOrder(x: bigint, y: bigint): number {
  return x < y ? -1 : x > y ? 1 : 0;
}

/** Order of two finite decimals (coefficient × 10^−scale). */
function decimalOrder(x: bigint, sx: number, y: bigint, sy: number): number {
  if (sx === sy) return bigOrder(x, y);
  return sx < sy
    ? bigOrder(x * 10n ** BigInt(sy - sx), y)
    : bigOrder(x, y * 10n ** BigInt(sx - sy));
}

/** Rank of a decimal special for ordering: −Infinity < finite < +Infinity < NaN. */
function specialRank(special: number): number {
  return special === 3 ? -1 : special === 0 ? 0 : special === 2 ? 1 : 2;
}

const TWO32 = 4294967296;

const int64WordViews = new WeakMap<BigInt64Array, Uint32Array>();

function wordsOfInt64(arr: BigInt64Array): Uint32Array {
  let view = int64WordViews.get(arr);
  if (view === undefined) {
    view = int64Words(arr);
    int64WordViews.set(arr, view);
  }
  return view;
}

function decimalSlotOrder(ld: DecimalData, li: number, rd: DecimalData, ri: number): number {
  const xs = specialAt(ld, li);
  const ys = specialAt(rd, ri);
  if (xs !== 0 || ys !== 0) {
    const a = specialRank(xs);
    const b = specialRank(ys);
    return a < b ? -1 : a > b ? 1 : 0;
  }
  const sx = scaleAt(ld, li);
  const sy = scaleAt(rd, ri);
  const lc = ld.coefficients;
  const rc = rd.coefficients;
  if (lc.repr === "safe" && rc.repr === "safe") {
    const x = lc.values[li] ?? 0;
    const y = rc.values[ri] ?? 0;
    if (sx === sy) return x < y ? -1 : x > y ? 1 : 0;
    const d = Math.abs(sx - sy);
    if (d <= 15) {
      const ax = sx < sy ? x * (POW10[d] ?? 1) : x;
      const ay = sy < sx ? y * (POW10[d] ?? 1) : y;
      if (Math.abs(ax) <= MAX_SAFE && Math.abs(ay) <= MAX_SAFE)
        return ax < ay ? -1 : ax > ay ? 1 : 0;
    }
  }
  if ((lc.repr === "int64" || lc.repr === "safe") && (rc.repr === "int64" || rc.repr === "safe")) {
    let loX: number;
    let hiX: number;
    if (lc.repr === "int64") {
      const lw = wordsOfInt64(lc.values);
      loX = lw[li * 2] ?? 0;
      hiX = (lw[li * 2 + 1] ?? 0) | 0;
    } else {
      const x = lc.values[li] ?? 0;
      hiX = Math.floor(x / TWO32);
      loX = x - hiX * TWO32;
    }
    let loY: number;
    let hiY: number;
    if (rc.repr === "int64") {
      const rw = wordsOfInt64(rc.values);
      loY = rw[ri * 2] ?? 0;
      hiY = (rw[ri * 2 + 1] ?? 0) | 0;
    } else {
      const y = rc.values[ri] ?? 0;
      hiY = Math.floor(y / TWO32);
      loY = y - hiY * TWO32;
    }
    if (sx === sy) {
      if (hiX !== hiY) return hiX < hiY ? -1 : 1;
      return loX < loY ? -1 : loX > loY ? 1 : 0;
    }
    const signX = hiX < 0 ? -1 : hiX === 0 && loX === 0 ? 0 : 1;
    const signY = hiY < 0 ? -1 : hiY === 0 && loY === 0 ? 0 : 1;
    if (signX !== signY) return signX < signY ? -1 : 1;
    if (signX === 0) return 0;
    const extX = hiX < 0 ? 0xffff_ffff : 0;
    SCRATCH[0] = loX;
    SCRATCH[1] = hiX >>> 0;
    SCRATCH[2] = extX;
    SCRATCH[3] = extX;
    const extY = hiY < 0 ? 0xffff_ffff : 0;
    SCRATCH[4] = loY;
    SCRATCH[5] = hiY >>> 0;
    SCRATCH[6] = extY;
    SCRATCH[7] = extY;
    if (sx < sy ? scaleUp(SCRATCH, 0, sy - sx) : scaleUp(SCRATCH, 1, sx - sy)) {
      return compareLimbs(SCRATCH, 0, SCRATCH, 1);
    }
  }
  if (lc.repr === "int128" && rc.repr === "int128" && sx === sy) {
    return compareLimbs(lc.limbs, li, rc.limbs, ri);
  }
  return decimalOrder(coefficientAt(ld, li), sx, coefficientAt(rd, ri), sy);
}

/** Order of slot `i` of `l` against slot `j` of `r`, generic over layouts (the slow path). */
function slotOrder(l: FlatVector, i: number, r: FlatVector, j: number): number {
  const a = l.data;
  const b = r.data;
  switch (a.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64": {
      const x = a.values[i] ?? 0;
      const y = (b as typeof a).values[j] ?? 0;
      return floatOrder(x, y);
    }
    case "int64": {
      const bv = (b as typeof a).values;
      if (a.values.repr === "safe" && bv.repr === "safe")
        return floatOrder(a.values.values[i] ?? 0, bv.values[j] ?? 0);
      return bigOrder(bigAt(a.values, i), bigAt(bv, j));
    }
    case "decimal":
      return decimalSlotOrder(a, i, b as DecimalData, j);
    case "varlen": {
      const bd = b as typeof a;
      return compareBytes(
        a.bytes,
        a.offsets[i] ?? 0,
        a.offsets[i + 1] ?? 0,
        bd.bytes,
        bd.offsets[j] ?? 0,
        bd.offsets[j + 1] ?? 0,
      );
    }
    case "fixed16": {
      const bd = b as typeof a;
      return compareBytes(a.bytes, i * 16, i * 16 + 16, bd.bytes, j * 16, j * 16 + 16);
    }
    case "interval":
      throw new UnsupportedPlanError("interval comparison");
  }
}

/** Uniform scale of a decimal operand: `d.scale`, or slot 0's scale for a stride-0 constant. */
function uniformScale(d: DecimalData, stride: number): number | null {
  return d.scale ?? (stride === 0 ? (d.scales?.[0] ?? 0) : null);
}

const OP_CODES: Record<CompareOp, number> = { "=": 0, "<>": 1, "<": 2, "<=": 3, ">": 4, ">=": 5 };
/** Op code for swapped operands: =↔=, <>↔<>, <↔>, <=↔>=. */
const FLIP_OP = Uint8Array.of(0, 1, 4, 5, 2, 3);
const RESULT_BY_CODE: readonly Uint8Array[] = [
  RESULT["="],
  RESULT["<>"],
  RESULT["<"],
  RESULT["<="],
  RESULT[">"],
  RESULT[">="],
];

/**
 * Compares `(x[i·xs] * factor) op y[i·ys]` for safe uniform-scale decimals with no specials.
 * Any row whose scaled left value leaves ±MAX_SAFE falls back cleanly to `decimalSlotOrder`.
 */
function scaledDecimalLoop(
  op: number,
  xd: DecimalData,
  x: Float64Array,
  xs: number,
  yd: DecimalData,
  y: Float64Array,
  ys: number,
  factor: number,
  rows: Uint16Array,
  count: number,
  out: Uint8Array,
  validity: Validity | null,
): void {
  const dense = rows === IDENTITY;
  const result = RESULT_BY_CODE[op] ?? RESULT["="];
  switch (op) {
    case 0:
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const p = (x[i * xs] ?? 0) * factor;
        if (p <= MAX_SAFE && p >= -MAX_SAFE) out[i] = +(p === (y[i * ys] ?? 0));
        else
          out[i] = validAt(validity, i)
            ? (result[decimalSlotOrder(xd, i * xs, yd, i * ys) + 1] ?? 0)
            : 0;
      }
      break;
    case 1:
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const p = (x[i * xs] ?? 0) * factor;
        if (p <= MAX_SAFE && p >= -MAX_SAFE) out[i] = +(p !== (y[i * ys] ?? 0));
        else
          out[i] = validAt(validity, i)
            ? (result[decimalSlotOrder(xd, i * xs, yd, i * ys) + 1] ?? 0)
            : 0;
      }
      break;
    case 2:
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const p = (x[i * xs] ?? 0) * factor;
        if (p <= MAX_SAFE && p >= -MAX_SAFE) out[i] = +(p < (y[i * ys] ?? 0));
        else
          out[i] = validAt(validity, i)
            ? (result[decimalSlotOrder(xd, i * xs, yd, i * ys) + 1] ?? 0)
            : 0;
      }
      break;
    case 3:
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const p = (x[i * xs] ?? 0) * factor;
        if (p <= MAX_SAFE && p >= -MAX_SAFE) out[i] = +(p <= (y[i * ys] ?? 0));
        else
          out[i] = validAt(validity, i)
            ? (result[decimalSlotOrder(xd, i * xs, yd, i * ys) + 1] ?? 0)
            : 0;
      }
      break;
    case 4:
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const p = (x[i * xs] ?? 0) * factor;
        if (p <= MAX_SAFE && p >= -MAX_SAFE) out[i] = +(p > (y[i * ys] ?? 0));
        else
          out[i] = validAt(validity, i)
            ? (result[decimalSlotOrder(xd, i * xs, yd, i * ys) + 1] ?? 0)
            : 0;
      }
      break;
    default:
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const p = (x[i * xs] ?? 0) * factor;
        if (p <= MAX_SAFE && p >= -MAX_SAFE) out[i] = +(p >= (y[i * ys] ?? 0));
        else
          out[i] = validAt(validity, i)
            ? (result[decimalSlotOrder(xd, i * xs, yd, i * ys) + 1] ?? 0)
            : 0;
      }
  }
}

/**
 * `out[i] = x[i·as] op y[i·bs]` for the computed rows, branch-free (`+(p < q)` compiles to a set
 * instruction; a data-dependent branch mispredicts on half of random rows). Returns false if a NaN
 * was seen (the caller recomputes with PostgreSQL's NaN order); integer inputs never have one.
 */
function numberLoop(
  op: number,
  x: ArrayLike<number>,
  as: number,
  y: ArrayLike<number>,
  bs: number,
  rows: Uint16Array,
  count: number,
  out: Uint8Array,
): boolean {
  if (rows === IDENTITY) {
    if (as === 1)
      return bs === 0
        ? denseConstant(op, x, y[0] ?? 0, count, out)
        : denseFlat(op, x, y, count, out);
    if (bs === 1) return denseConstant(FLIP_OP[op] ?? op, y, x[0] ?? 0, count, out);
  }
  let nan = 0;
  switch (op) {
    case 0:
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const p = x[i * as] ?? 0;
        const q = y[i * bs] ?? 0;
        out[i] = +(p === q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 1:
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const p = x[i * as] ?? 0;
        const q = y[i * bs] ?? 0;
        out[i] = +(p !== q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 2:
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const p = x[i * as] ?? 0;
        const q = y[i * bs] ?? 0;
        out[i] = +(p < q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 3:
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const p = x[i * as] ?? 0;
        const q = y[i * bs] ?? 0;
        out[i] = +(p <= q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 4:
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const p = x[i * as] ?? 0;
        const q = y[i * bs] ?? 0;
        out[i] = +(p > q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    default:
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        const p = x[i * as] ?? 0;
        const q = y[i * bs] ?? 0;
        out[i] = +(p >= q);
        nan |= +(p !== p) | +(q !== q);
      }
  }
  return nan === 0;
}

/** `numberLoop` over rows 0 … count − 1 against one constant `q`. */
function denseConstant(
  op: number,
  x: ArrayLike<number>,
  q: number,
  count: number,
  out: Uint8Array,
): boolean {
  let nan = +(q !== q);
  switch (op) {
    case 0:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        out[i] = +(p === q);
        nan |= +(p !== p);
      }
      break;
    case 1:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        out[i] = +(p !== q);
        nan |= +(p !== p);
      }
      break;
    case 2:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        out[i] = +(p < q);
        nan |= +(p !== p);
      }
      break;
    case 3:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        out[i] = +(p <= q);
        nan |= +(p !== p);
      }
      break;
    case 4:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        out[i] = +(p > q);
        nan |= +(p !== p);
      }
      break;
    default:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        out[i] = +(p >= q);
        nan |= +(p !== p);
      }
  }
  return nan === 0;
}

/** `numberLoop` over rows 0 … count − 1 of two flat inputs. */
function denseFlat(
  op: number,
  x: ArrayLike<number>,
  y: ArrayLike<number>,
  count: number,
  out: Uint8Array,
): boolean {
  let nan = 0;
  switch (op) {
    case 0:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        const q = y[i] ?? 0;
        out[i] = +(p === q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 1:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        const q = y[i] ?? 0;
        out[i] = +(p !== q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 2:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        const q = y[i] ?? 0;
        out[i] = +(p < q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 3:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        const q = y[i] ?? 0;
        out[i] = +(p <= q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    case 4:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        const q = y[i] ?? 0;
        out[i] = +(p > q);
        nan |= +(p !== p) | +(q !== q);
      }
      break;
    default:
      for (let i = 0; i < count; i++) {
        const p = x[i] ?? 0;
        const q = y[i] ?? 0;
        out[i] = +(p >= q);
        nan |= +(p !== p) | +(q !== q);
      }
  }
  return nan === 0;
}

class CompareNode implements Compiled {
  readonly type = BOOL;
  readonly #code: number;
  readonly #result: Uint8Array;
  readonly #out: FlatVector;
  readonly #validity: Validity;
  readonly #null = nullConstant(BOOL);
  /** Scratch 1-element buffer for rescaling a constant safe decimal without per-batch allocation. */
  readonly #constScalar = new Float64Array(1);
  /** Per-dictionary-entry results against a constant, keyed by dictionary id. */
  #entryId = -1;
  #entryConstant: FlatVector | null = null;
  #entries: Uint8Array = new Uint8Array(0);
  constructor(
    readonly op: CompareOp,
    readonly left: Compiled,
    readonly right: Compiled,
    arena: OutputArena,
  ) {
    this.#result = RESULT[op];
    this.#code = OP_CODES[op];
    const output = arena.flat(BOOL);
    this.#out = output.vector;
    this.#validity = output.validity;
  }

  evaluate(batch: Batch, rows: Selection | null): Vector {
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    return this.#evaluateOperands(l, r, batch.length, rows);
  }

  selectTrue(batch: Batch, rows: Selection | null, out: Selection): Selection | null {
    if (this.op !== "=" && this.op !== "<>") return null;
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    if (constantIsNull(l) || constantIsNull(r)) {
      out.count = 0;
      return out;
    }
    const isFlatConst =
      (l.form === "flat" && r.form === "constant") || (l.form === "constant" && r.form === "flat");
    if (isFlatConst) {
      const colVec = l.form === "flat" ? l : (r as FlatVector);
      const litVec = l.form === "constant" ? l.value : (r as { readonly value: FlatVector }).value;
      const a = colVec.data;
      const b = litVec.data;
      if (
        a.layout === "varlen" &&
        b.layout === "varlen" &&
        (colVec.type.kind === "text" ||
          colVec.type.kind === "bytes" ||
          colVec.type.kind === "enum") &&
        colVec.type.kind === litVec.type.kind
      ) {
        const cStart = b.offsets[0] ?? 0;
        const cEnd = b.offsets[1] ?? 0;
        const cLen = cEnd - cStart;
        const cBytes = b.bytes;
        const colBytes = a.bytes;
        const colOffsets = a.offsets;
        const validity = colVec.validity;
        const length = batch.length;
        const count = countIn(rows, length);
        const target = out.rows;
        const wantEq = this.op === "=";
        let kept = 0;
        /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
        if (cLen === 8 && wantEq && validity === null && rows === null) {
          const b0 = cBytes[cStart] as number;
          const b1 = cBytes[cStart + 1] as number;
          const b2 = cBytes[cStart + 2] as number;
          const b3 = cBytes[cStart + 3] as number;
          const b4 = cBytes[cStart + 4] as number;
          const b5 = cBytes[cStart + 5] as number;
          const b6 = cBytes[cStart + 6] as number;
          const b7 = cBytes[cStart + 7] as number;
          for (let i = 0; i < count; i++) {
            const s = colOffsets[i] as number;
            if (
              (colOffsets[i + 1] as number) - s === 8 &&
              colBytes[s] === b0 &&
              colBytes[s + 7] === b7 &&
              colBytes[s + 1] === b1 &&
              colBytes[s + 2] === b2 &&
              colBytes[s + 3] === b3 &&
              colBytes[s + 4] === b4 &&
              colBytes[s + 5] === b5 &&
              colBytes[s + 6] === b6
            ) {
              target[kept++] = i;
            }
          }
          out.count = kept;
          return out;
        }
        const dense = rows === null;
        const active = rows === null ? IDENTITY : rows.rows;
        const c0 = cLen > 0 ? (cBytes[cStart] as number) : 0;
        const cLast = cLen > 1 ? (cBytes[cEnd - 1] as number) : 0;
        for (let k = 0; k < count; k++) {
          const i = dense ? k : (active[k] as number);
          if (validity !== null && ((validity[i >>> 5] as number) & (1 << (i & 31))) === 0)
            continue;
          const s = colOffsets[i] as number;
          const e = colOffsets[i + 1] as number;
          let eq = e - s === cLen;
          if (eq && cLen > 0) {
            if (colBytes[s] !== c0 || (cLen > 1 && colBytes[e - 1] !== cLast)) {
              eq = false;
            } else {
              for (let j = 1; j < cLen - 1; j++) {
                if (colBytes[s + j] !== cBytes[cStart + j]) {
                  eq = false;
                  break;
                }
              }
            }
          }
          if (eq === wantEq) target[kept++] = i;
        }
        /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        out.count = kept;
        return out;
      }
    }
    // Already evaluated `l` and `r`: finish directly without re-evaluating operands.
    const value = this.#evaluateOperands(l, r, batch.length, rows);
    const count = rows === null ? batch.length : rows.count;
    const target = out.rows;
    let kept = 0;
    if (value.form === "flat") {
      const values = (value.data as { values: Uint8Array }).values;
      const validity = value.validity;
      if (rows === null) {
        if (validity === null) {
          for (let i = 0; i < count; i++) {
            target[kept] = i;
            kept += values[i] ?? 0;
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) {
              target[kept] = i;
              kept += values[i] ?? 0;
            }
          }
        }
      } else {
        const source = rows.rows;
        for (let k = 0; k < count; k++) {
          const i = source[k] ?? 0;
          if (validity === null || ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) {
            target[kept] = i;
            kept += values[i] ?? 0;
          }
        }
      }
    } else if (value.form === "constant") {
      const truth =
        (value.value.validity === null || ((value.value.validity[0] ?? 0) & 1) !== 0) &&
        (value.value.data as { values: Uint8Array }).values[0] === 1;
      if (truth) {
        for (let k = 0; k < count; k++) target[kept++] = rows === null ? k : (rows.rows[k] ?? 0);
      }
    }
    out.count = kept;
    return out;
  }

  #evaluateOperands(l: Vector, r: Vector, length: number, rows: Selection | null): Vector {
    if (constantIsNull(l) || constantIsNull(r)) {
      (this.#null as { length: number }).length = length;
      return this.#null;
    }
    const active = rowsIn(rows);
    const count = countIn(rows, length);
    const out = (this.#out.data as { values: Uint8Array }).values;
    const lv = l.form === "constant" ? null : l.validity;
    const rv = r.form === "constant" ? null : r.validity;
    const validity = combineValidity(lv, rv, this.#validity, length);
    const result = this.#result;
    if (l.form !== "dictionary" && r.form !== "dictionary") {
      const lf = l.form === "flat" ? l : l.value;
      const rf = r.form === "flat" ? r : r.value;
      const as = l.form === "flat" ? 1 : 0;
      const bs = r.form === "flat" ? 1 : 0;
      this.#flat(lf, as, rf, bs, active, count, out, result, validity);
    } else if (l.form === "dictionary" && r.form === "constant") {
      this.#dictionaryConstant(l, r.value, active, count, out, result, false);
    } else if (r.form === "dictionary" && l.form === "constant") {
      this.#dictionaryConstant(r, l.value, active, count, out, result, true);
    } else if (
      l.form === "dictionary" &&
      r.form === "dictionary" &&
      l.dictionaryId === r.dictionaryId &&
      (this.op === "=" || this.op === "<>")
    ) {
      const equal = this.op === "=" ? 1 : 0;
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        out[i] = (l.codes[i] ?? 0) === (r.codes[i] ?? 0) ? equal : 1 - equal;
      }
    } else {
      const lf = flatOf(l);
      const rf = flatOf(r);
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        out[i] = validAt(validity, i)
          ? (result[slotOrder(lf, slotIndex(l, i), rf, slotIndex(r, i)) + 1] ?? 0)
          : 0;
      }
    }
    this.#out.length = length;
    this.#out.validity = validity;
    return this.#out;
  }

  #flat(
    lf: FlatVector,
    as: number,
    rf: FlatVector,
    bs: number,
    active: Uint16Array,
    count: number,
    out: Uint8Array,
    result: Uint8Array,
    validity: Validity | null,
  ): void {
    const a = lf.data;
    const b = rf.data;
    const op = this.#code;
    if (a.layout === "i32" || a.layout === "bool") {
      numberLoop(op, a.values, as, (b as typeof a).values, bs, active, count, out);
      return;
    }
    if (a.layout === "f64" || a.layout === "f32") {
      const x = a.values;
      const y = (b as typeof a).values;
      // IEEE comparison is PostgreSQL's order unless a NaN is involved: check, then fall back.
      if (!numberLoop(op, x, as, y, bs, active, count, out))
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          out[i] = result[floatOrder(x[i * as] ?? 0, y[i * bs] ?? 0) + 1] ?? 0;
        }
      return;
    }
    if (a.layout === "int64") {
      const x: Int64Values = a.values;
      const y = (b as typeof a).values;
      if (x.repr === "safe" && y.repr === "safe") {
        numberLoop(op, x.values, as, y.values, bs, active, count, out);
        return;
      }
      if (x.repr === "safe" && y.repr === "int64" && bs === 0) {
        const cBig = y.values[0] ?? 0n;
        const cNum = Number(cBig);
        if (Number.isSafeInteger(cNum) && BigInt(cNum) === cBig) {
          numberLoop(op, x.values, as, Float64Array.of(cNum), 0, active, count, out);
          return;
        }
      }
      if (y.repr === "safe" && x.repr === "int64" && as === 0) {
        const cBig = x.values[0] ?? 0n;
        const cNum = Number(cBig);
        if (Number.isSafeInteger(cNum) && BigInt(cNum) === cBig) {
          numberLoop(op, Float64Array.of(cNum), 0, y.values, bs, active, count, out);
          return;
        }
      }
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        // Exact paths read only valid rows: garbage under a null may not even be an integer.
        out[i] = validAt(validity, i)
          ? (result[bigOrder(bigAt(x, i * as), bigAt(y, i * bs)) + 1] ?? 0)
          : 0;
      }
      return;
    }
    if (a.layout === "decimal") {
      const bd = b as DecimalData;
      const ls = uniformScale(a, as);
      const rs = uniformScale(bd, bs);
      if (ls !== null && rs !== null && a.specials === null && bd.specials === null) {
        if (ls === rs) {
          if (a.coefficients.repr === "safe" && bd.coefficients.repr === "safe") {
            numberLoop(
              op,
              a.coefficients.values,
              as,
              bd.coefficients.values,
              bs,
              active,
              count,
              out,
            );
            return;
          }
          if (a.coefficients.repr === "int64" && bd.coefficients.repr === "int64") {
            const lw = wordsOfInt64(a.coefficients.values);
            const rw = wordsOfInt64(bd.coefficients.values);
            for (let k = 0; k < count; k++) {
              const i = active[k] ?? 0;
              if (!validAt(validity, i)) {
                out[i] = 0;
                continue;
              }
              const li = i * as * 2;
              const ri = i * bs * 2;
              const hiX = (lw[li + 1] ?? 0) | 0;
              const hiY = (rw[ri + 1] ?? 0) | 0;
              let ord: number;
              if (hiX !== hiY) {
                ord = hiX < hiY ? -1 : 1;
              } else {
                const loX = lw[li] ?? 0;
                const loY = rw[ri] ?? 0;
                ord = loX < loY ? -1 : loX > loY ? 1 : 0;
              }
              out[i] = result[ord + 1] ?? 0;
            }
            return;
          }
        } else if (a.coefficients.repr === "safe" && bd.coefficients.repr === "safe") {
          const d = ls < rs ? rs - ls : ls - rs;
          if (d <= 15) {
            const factor = POW10[d] ?? 1;
            const ax = a.coefficients.values;
            const by = bd.coefficients.values;
            if (ls < rs) {
              if (as === 0) {
                const scaled = (ax[0] ?? 0) * factor;
                if (scaled <= MAX_SAFE && scaled >= -MAX_SAFE) {
                  this.#constScalar[0] = scaled;
                  numberLoop(op, this.#constScalar, 0, by, bs, active, count, out);
                  return;
                }
              } else {
                scaledDecimalLoop(op, a, ax, as, bd, by, bs, factor, active, count, out, validity);
                return;
              }
            } else if (bs === 0) {
              const scaled = (by[0] ?? 0) * factor;
              if (scaled <= MAX_SAFE && scaled >= -MAX_SAFE) {
                this.#constScalar[0] = scaled;
                numberLoop(op, ax, as, this.#constScalar, 0, active, count, out);
                return;
              }
            } else {
              scaledDecimalLoop(
                FLIP_OP[op] ?? op,
                bd,
                by,
                bs,
                a,
                ax,
                as,
                factor,
                active,
                count,
                out,
                validity,
              );
              return;
            }
          }
        }
      }
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        out[i] = validAt(validity, i)
          ? (result[decimalSlotOrder(a, i * as, bd, i * bs) + 1] ?? 0)
          : 0;
      }
      return;
    }
    if (
      a.layout === "varlen" &&
      b.layout === "varlen" &&
      (lf.type.kind === "text" || lf.type.kind === "bytes" || lf.type.kind === "enum") &&
      lf.type.kind === rf.type.kind &&
      (this.op === "=" || this.op === "<>") &&
      ((as === 1 && bs === 0) || (as === 0 && bs === 1))
    ) {
      const col = as === 1 ? a : b;
      const lit = as === 1 ? b : a;
      const cStart = lit.offsets[0] ?? 0;
      const cEnd = lit.offsets[1] ?? 0;
      const cLen = cEnd - cStart;
      const cBytes = lit.bytes;
      const colBytes = col.bytes;
      const colOffsets = col.offsets;
      const eqVal = this.op === "=" ? 1 : 0;
      const neqVal = 1 - eqVal;
      const dense = active === IDENTITY;
      if (cLen >= 4 && cLen <= 8) {
        const cView = new DataView(cBytes.buffer, cBytes.byteOffset, cBytes.byteLength);
        const colView = new DataView(colBytes.buffer, colBytes.byteOffset, colBytes.byteLength);
        const cw0 = cView.getInt32(cStart, true);
        const cw1 = cView.getInt32(cEnd - 4, true);
        if (validity === null) {
          if (dense) {
            for (let i = 0; i < count; i++) {
              const s = colOffsets[i] ?? 0;
              const e = colOffsets[i + 1] ?? 0;
              out[i] =
                e - s === cLen &&
                colView.getInt32(s, true) === cw0 &&
                colView.getInt32(e - 4, true) === cw1
                  ? eqVal
                  : neqVal;
            }
          } else {
            for (let k = 0; k < count; k++) {
              const i = active[k] ?? 0;
              const s = colOffsets[i] ?? 0;
              const e = colOffsets[i + 1] ?? 0;
              out[i] =
                e - s === cLen &&
                colView.getInt32(s, true) === cw0 &&
                colView.getInt32(e - 4, true) === cw1
                  ? eqVal
                  : neqVal;
            }
          }
        } else if (dense) {
          for (let i = 0; i < count; i++) {
            if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
              out[i] = 0;
              continue;
            }
            const s = colOffsets[i] ?? 0;
            const e = colOffsets[i + 1] ?? 0;
            out[i] =
              e - s === cLen &&
              colView.getInt32(s, true) === cw0 &&
              colView.getInt32(e - 4, true) === cw1
                ? eqVal
                : neqVal;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = active[k] ?? 0;
            if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
              out[i] = 0;
              continue;
            }
            const s = colOffsets[i] ?? 0;
            const e = colOffsets[i + 1] ?? 0;
            out[i] =
              e - s === cLen &&
              colView.getInt32(s, true) === cw0 &&
              colView.getInt32(e - 4, true) === cw1
                ? eqVal
                : neqVal;
          }
        }
        return;
      }
      if (validity === null) {
        const c0 = cLen > 0 ? (cBytes[cStart] ?? 0) : 0;
        for (let k = 0; k < count; k++) {
          const i = dense ? k : (active[k] ?? 0);
          const s = colOffsets[i] ?? 0;
          const e = colOffsets[i + 1] ?? 0;
          if (e - s !== cLen || (cLen > 0 && colBytes[s] !== c0)) {
            out[i] = neqVal;
            continue;
          }
          let eq = true;
          for (let j = 1; j < cLen; j++) {
            if (colBytes[s + j] !== cBytes[cStart + j]) {
              eq = false;
              break;
            }
          }
          out[i] = eq ? eqVal : neqVal;
        }
        return;
      }
      const c0 = cLen > 0 ? (cBytes[cStart] ?? 0) : 0;
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (active[k] ?? 0);
        if (!validAt(validity, i)) {
          out[i] = 0;
          continue;
        }
        const s = colOffsets[i] ?? 0;
        const e = colOffsets[i + 1] ?? 0;
        if (e - s !== cLen || (cLen > 0 && colBytes[s] !== c0)) {
          out[i] = neqVal;
          continue;
        }
        let eq = true;
        for (let j = 1; j < cLen; j++) {
          if (colBytes[s + j] !== cBytes[cStart + j]) {
            eq = false;
            break;
          }
        }
        out[i] = eq ? eqVal : neqVal;
      }
      return;
    }
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      out[i] = validAt(validity, i) ? (result[slotOrder(lf, i * as, rf, i * bs) + 1] ?? 0) : 0;
    }
  }

  /** Compares each dictionary entry with the constant once, then maps rows by code. */
  #dictionaryConstant(
    vector: Extract<Vector, { form: "dictionary" }>,
    constant: FlatVector,
    active: Uint16Array,
    count: number,
    out: Uint8Array,
    result: Uint8Array,
    swapped: boolean,
  ): void {
    if (this.#entryId !== vector.dictionaryId || this.#entryConstant !== constant) {
      const dictionary = vector.dictionary;
      if (this.#entries.length < dictionary.length)
        this.#entries = new Uint8Array(dictionary.length);
      for (let e = 0; e < dictionary.length; e++) {
        const order = slotOrder(dictionary, e, constant, 0);
        this.#entries[e] = result[(swapped ? -order : order) + 1] ?? 0;
      }
      this.#entryId = vector.dictionaryId;
      this.#entryConstant = constant;
    }
    const entries = this.#entries;
    const codes = vector.codes;
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      out[i] = entries[codes[i] ?? 0] ?? 0;
    }
  }
}

class DistinctFromNode implements Compiled {
  readonly type = BOOL;
  readonly #out: FlatVector;
  constructor(
    readonly negated: boolean,
    readonly left: Compiled,
    readonly right: Compiled,
    arena: OutputArena,
  ) {
    this.#out = arena.flat(BOOL).vector;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const out = (this.#out.data as { values: Uint8Array }).values;
    const distinct = this.negated ? 0 : 1;
    const lf = flatOf(l);
    const rf = flatOf(r);
    const lValidity = l.form === "constant" ? l.value.validity : l.validity;
    const rValidity = r.form === "constant" ? r.value.validity : r.validity;
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      const lValid = validAt(lValidity, l.form === "constant" ? 0 : i);
      const rValid = validAt(rValidity, r.form === "constant" ? 0 : i);
      const same =
        lValid && rValid
          ? slotOrder(lf, slotIndex(l, i), rf, slotIndex(r, i)) === 0
          : lValid === rValid;
      out[i] = same ? 1 - distinct : distinct;
    }
    this.#out.length = batch.length;
    this.#out.validity = null;
    return this.#out;
  }
}

const COMPARABLE = new Set(["bool", "i32", "f64", "f32", "int64", "decimal", "varlen", "fixed16"]);

function checkComparable(type: PhysicalType, collation: string | null): void {
  if (collation !== null && collation !== "C" && collation !== "default")
    throw new UnsupportedPlanError(`comparison under collation ${collation}`);
  if (type.kind === "json" || type.kind === "array")
    throw new UnsupportedPlanError(`${type.kind} comparison`);
  if (!COMPARABLE.has(layoutOf(type))) throw new UnsupportedPlanError(`${type.kind} comparison`);
}

export function compileCompare(
  op: CompareOp,
  left: Compiled,
  right: Compiled,
  collation: string | null,
  arena: OutputArena,
): Compiled {
  if (
    left.type.kind === "interval" &&
    (collation === null || collation === "C" || collation === "default")
  )
    return new IntervalCompare(op, left, right, arena);
  const structural = compileStructuralCompare(op, left, right, arena);
  if (structural !== null) return structural;
  checkComparable(left.type, collation);
  if (layoutOf(left.type) !== layoutOf(right.type))
    throw new TypeError(`cannot compare ${left.type.kind} with ${right.type.kind}`);
  if (left.type.kind === "enum" && right.type.kind === "enum" && op !== "=" && op !== "<>")
    return new CompareNode(
      op,
      new EnumRanks(left, left.type, arena),
      new EnumRanks(right, right.type, arena),
      arena,
    );
  return new CompareNode(op, left, right, arena);
}

export function compileDistinctFrom(
  negated: boolean,
  left: Compiled,
  right: Compiled,
  arena: OutputArena,
): Compiled {
  if (left.type.kind === "interval") return new IntervalCompare("=", left, right, arena, negated);
  const structural = compileStructuralCompare("=", left, right, arena, negated);
  if (structural !== null) return structural;
  checkComparable(left.type, null);
  if (layoutOf(left.type) !== layoutOf(right.type))
    throw new TypeError(`cannot compare ${left.type.kind} with ${right.type.kind}`);
  return new DistinctFromNode(negated, left, right, arena);
}

export { slotOrder };
