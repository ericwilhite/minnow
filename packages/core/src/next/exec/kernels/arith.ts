/**
 * Arithmetic kernels: `add`, `sub`, `mul`, `div`, `mod` (binary) and `neg` (unary) over int32
 * (SMALLINT/INTEGER, checked), int64 (exact, dual representation), float64, float32 and decimal.
 *
 * ## Semantics (PostgreSQL)
 * - Integers: overflow is 22003 (`smallint out of range`, `integer out of range`, `bigint out of
 *   range`); division truncates toward zero; `%` takes the dividend's sign; `/` or `%` by zero is
 *   22012. MIN / −1 overflows.
 * - int64: a `safe` (Float64Array) result while every value stays within ±(2^53 − 1), checked per
 *   batch; otherwise the whole batch is recomputed exactly in BigInt64Array (`int64` repr).
 * - Floats: IEEE arithmetic; an infinite result from finite inputs is 22003 `value out of range:
 *   overflow`, a zero product or quotient from non-zero inputs is `…: underflow`, and division by
 *   zero is 22012 (PostgreSQL's float8 operators). REAL computes in f64 and rounds with
 *   `Math.fround`; range checks apply to the rounded value.
 * - Decimal `add`, `sub`, `mul`: result display scale is
 *   max(scales) for add/sub and the sum of scales for mul, per slot. Coefficients are never
 *   rescaled to a shared maximum across rows. The fast path keeps `safe` coefficients while every
 *   aligned value stays exact in f64; otherwise the batch is recomputed in BigInt into the `wide`
 *   tier. NaN and ±Infinity follow PostgreSQL (NaN absorbs; ∞ − ∞ and ∞ × 0 are NaN).
 * - Decimal `div`, `mod`: exact BigInt per row with PostgreSQL's display scales (decimal-div.ts).
 */
import type { PhysicalType } from "../../types.js";
import { INT32_MAX, INT32_MIN, INT16_MAX, INT16_MIN, INT64_MAX, INT64_MIN } from "../../types.js";
import { MAX_SAFE as IMPORTED_MAX_SAFE } from "../../vector/int64.js";
import type {
  Batch,
  FlatVector,
  Int64Values,
  Selection,
  Validity,
  Vector,
} from "../../vector/vector.js";
import { DivisionByZeroError, NumericOutOfRangeError, UnsupportedPlanError } from "../errors.js";
import {
  SCRATCH,
  addTo,
  copy,
  divideTo,
  fitsInt64,
  int64Words,
  isMin,
  isZero,
  leadingDigitOf,
  multiplyTo,
  scaleUp,
  setInt64,
  setNumber,
  sign,
  storeInt64,
} from "./limbs.js";
import {
  NUMERIC_MAX_DISPLAY_SCALE,
  NUMERIC_MIN_SIG_DIGITS,
  numericDivide,
  numericModulo,
} from "./decimal-div.js";
import { ADD, DIV, MUL, SUB, floatLoop, int32Loop, zeroSeen } from "./loops.js";
import {
  POW10,
  bigAt,
  checkNumericRange,
  coefficientAt,
  constantIsNull,
  scaleAt,
  specialAt,
  type DecimalData,
} from "./numeric.js";
import {
  IDENTITY as IMPORTED_IDENTITY,
  combineValidity,
  flatOf,
  slotIndex,
  copyFixedSlot,
  nullConstant,
  countIn,
  rowsIn,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

export type ArithOp = "add" | "sub" | "mul" | "div" | "mod";
const MAX_SAFE = IMPORTED_MAX_SAFE;
const NEG_MAX_SAFE = -MAX_SAFE;
const IDENTITY = IMPORTED_IDENTITY;
const MOD = 4;
const OPS: Record<ArithOp, number> = { add: ADD, sub: SUB, mul: MUL, div: DIV, mod: MOD };

/** A fixed-width operand read at `row * stride`, dictionaries materialized into `scratch`. */
class FixedOperand {
  readonly #arena: OutputArena;
  readonly #type: PhysicalType;
  #scratch: FlatVector | null = null;
  #wideScratch: FlatVector | null = null;
  /** The stride of the last `read`: 1 for a flat vector, 0 for a constant. */
  stride: 0 | 1 = 1;
  constructor(arena: OutputArena, type: PhysicalType) {
    this.#arena = arena;
    this.#type = type;
  }
  /** The flat vector to read for the computed rows (a dictionary is materialized). */
  read(vector: Vector, rows: Uint16Array, count: number): FlatVector {
    if (vector.form === "flat") {
      this.stride = 1;
      return vector;
    }
    if (vector.form === "constant") {
      this.stride = 0;
      return vector.value;
    }
    this.stride = 1;
    const source = vector.dictionary.data;
    // A dictionary of exact int64 values materializes into an int64 scratch.
    const wide = source.layout === "int64" && source.values.repr === "int64";
    const scratch = wide ? this.#wide() : this.#safe();
    for (let k = 0; k < count; k++) {
      const row = rows[k] ?? 0;
      copyFixedSlot(source, vector.codes[row] ?? 0, scratch.data, row);
    }
    scratch.validity = vector.validity;
    return scratch;
  }
  #safe(): FlatVector {
    this.#scratch ??= this.#arena.flat(this.#type).vector;
    return this.#scratch;
  }
  #wide(): FlatVector {
    if (this.#wideScratch === null) {
      this.#arena.take(8 * this.#arena.capacity);
      this.#wideScratch = {
        form: "flat",
        type: this.#type,
        length: 0,
        validity: null,
        data: {
          layout: "int64",
          values: { repr: "int64", values: new BigInt64Array(this.#arena.capacity) },
        },
      };
    }
    return this.#wideScratch;
  }
}

function operandValidity(vector: Vector): Validity | null {
  return vector.form === "constant" ? null : vector.validity;
}

/** The first computed, valid row for which `bad[row]` holds, or −1. */
function firstValid(
  rows: Uint16Array,
  count: number,
  validity: Validity | null,
  bad: (row: number) => boolean,
): number {
  for (let k = 0; k < count; k++) {
    const row = rows[k] ?? 0;
    if (validAt(validity, row) && bad(row)) return row;
  }
  return -1;
}

abstract class BinaryNode implements Compiled {
  readonly #nullResult: Vector;
  constructor(
    readonly type: PhysicalType,
    readonly left: Compiled,
    readonly right: Compiled,
  ) {
    this.#nullResult = nullConstant(type);
  }
  protected nullResult(length: number): Vector {
    (this.#nullResult as { length: number }).length = length;
    return this.#nullResult;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    if (constantIsNull(l) || constantIsNull(r)) {
      (this.#nullResult as { length: number }).length = batch.length;
      return this.#nullResult;
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    return this.compute(batch.length, l, r, active, count);
  }
  abstract compute(length: number, l: Vector, r: Vector, rows: Uint16Array, count: number): Vector;
}

// ------------------------------------------------------------------------------------------------
// int32 (SMALLINT, INTEGER)

class Int32Node extends BinaryNode {
  readonly #op: number;
  readonly #min: number;
  readonly #max: number;
  readonly #name: string;
  readonly #out: FlatVector;
  readonly #validity: Validity;
  readonly #a: FixedOperand;
  readonly #b: FixedOperand;
  constructor(
    op: ArithOp,
    type: PhysicalType,
    left: Compiled,
    right: Compiled,
    arena: OutputArena,
  ) {
    super(type, left, right);
    this.#op = OPS[op];
    const small = type.kind === "int32" && type.bits === 16;
    this.#min = small ? INT16_MIN : INT32_MIN;
    this.#max = small ? INT16_MAX : INT32_MAX;
    this.#name = small ? "smallint out of range" : "integer out of range";
    const output = arena.flat(type);
    this.#out = output.vector;
    this.#validity = output.validity;
    this.#a = new FixedOperand(arena, left.type);
    this.#b = new FixedOperand(arena, right.type);
  }
  compute(length: number, l: Vector, r: Vector, rows: Uint16Array, count: number): Vector {
    const lf = this.#a.read(l, rows, count);
    const as = this.#a.stride;
    const rf = this.#b.read(r, rows, count);
    const bs = this.#b.stride;
    const a = (lf.data as { values: Int32Array }).values;
    const b = (rf.data as { values: Int32Array }).values;
    const out = (this.#out.data as { values: Int32Array }).values;
    const validity = combineValidity(
      operandValidity(l),
      operandValidity(r),
      this.#validity,
      length,
    );
    const max = this.#max;
    let bad = false;
    switch (this.#op) {
      case ADD:
      case SUB:
      case MUL:
        // Exact in f64 (|result| < 2^62); one range check on the batch's largest |result|.
        bad = int32Loop(this.#op, a, as, b, bs, rows, count, out) > max;
        break;
      case DIV:
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          const d = b[i * bs] ?? 0;
          if (d === 0) {
            bad = true;
            out[i] = 0;
            continue;
          }
          const v = Math.trunc((a[i * as] ?? 0) / d);
          out[i] = v;
          if (v > max) bad = true;
        }
        break;
      case MOD:
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          const d = b[i * bs] ?? 0;
          if (d === 0) {
            bad = true;
            out[i] = 0;
            continue;
          }
          out[i] = (a[i * as] ?? 0) % d;
        }
        break;
    }
    if (bad) this.#raise(a, as, b, bs, rows, count, validity);
    this.#out.length = length;
    this.#out.validity = validity;
    return this.#out;
  }
  #raise(
    a: Int32Array,
    as: number,
    b: Int32Array,
    bs: number,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): void {
    // The first failing row, in row order, decides the error (row-at-a-time semantics).
    const divides = this.#op === DIV || this.#op === MOD;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const x = a[i * as] ?? 0;
      const y = b[i * bs] ?? 0;
      if (divides && y === 0) throw new DivisionByZeroError();
      const v =
        this.#op === ADD
          ? x + y
          : this.#op === SUB
            ? x - y
            : this.#op === MUL
              ? x * y
              : this.#op === DIV
                ? Math.trunc(x / y)
                : 0;
      if (v < this.#min || v > this.#max) throw new NumericOutOfRangeError(this.#name);
    }
  }
}

// ------------------------------------------------------------------------------------------------
// int64 (BIGINT): safe f64 while exact, else BigInt64Array

const INT32_LIMIT = 2 ** 31;

class Int64Node extends BinaryNode {
  readonly #op: number;
  readonly #safe: FlatVector;
  readonly #wide: FlatVector;
  readonly #validity: Validity;
  readonly #a: FixedOperand;
  readonly #b: FixedOperand;
  constructor(
    op: ArithOp,
    type: PhysicalType,
    left: Compiled,
    right: Compiled,
    arena: OutputArena,
  ) {
    super(type, left, right);
    this.#op = OPS[op];
    const safe = arena.flat(type);
    this.#safe = safe.vector;
    this.#validity = safe.validity;
    arena.take(8 * arena.capacity);
    this.#wide = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: {
        layout: "int64",
        values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
      },
    };
    this.#a = new FixedOperand(arena, left.type);
    this.#b = new FixedOperand(arena, right.type);
  }
  compute(length: number, l: Vector, r: Vector, rows: Uint16Array, count: number): Vector {
    const lf = this.#a.read(l, rows, count);
    const as = this.#a.stride;
    const rf = this.#b.read(r, rows, count);
    const bs = this.#b.stride;
    const av = (lf.data as { values: Int64Values }).values;
    const bv = (rf.data as { values: Int64Values }).values;
    const validity = combineValidity(
      operandValidity(l),
      operandValidity(r),
      this.#validity,
      length,
    );
    if (
      av.repr === "safe" &&
      bv.repr === "safe" &&
      this.#safePath(av.values, as, bv.values, bs, rows, count, validity)
    ) {
      this.#safe.length = length;
      this.#safe.validity = validity;
      return this.#safe;
    }
    this.#widePath(av, as, bv, bs, rows, count, validity);
    this.#wide.length = length;
    this.#wide.validity = validity;
    return this.#wide;
  }
  /** False when some value leaves the safe range (the caller recomputes in BigInt). */
  #safePath(
    a: Float64Array,
    as: number,
    b: Float64Array,
    bs: number,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): boolean {
    const out = ((this.#safe.data as { values: Int64Values }).values as { values: Float64Array })
      .values;
    let bad = false;
    switch (this.#op) {
      case ADD:
      case SUB:
      case MUL: {
        const m = floatLoop(this.#op, a, as, b, bs, rows, count, out);
        bad = !(m <= MAX_SAFE);
        // The safe representation never holds −0 (a product like −5 × 0).
        if (this.#op === MUL && zeroSeen)
          for (let k = 0; k < count; k++) {
            const i = rows[k] ?? 0;
            out[i] = (out[i] ?? 0) + 0;
          }
        break;
      }
      case DIV:
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          const x = a[i * as] ?? 0;
          const d = b[i * bs] ?? 0;
          // Truncated f64 division is exact while both operands are within ±2^31.
          if (
            d === 0 ||
            x >= INT32_LIMIT ||
            x <= -INT32_LIMIT ||
            d >= INT32_LIMIT ||
            d <= -INT32_LIMIT
          ) {
            bad = true;
            out[i] = 0;
            continue;
          }
          out[i] = Math.trunc(x / d) + 0;
        }
        break;
      case MOD:
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          const d = b[i * bs] ?? 0;
          if (d === 0) {
            bad = true;
            out[i] = 0;
            continue;
          }
          out[i] = ((a[i * as] ?? 0) % d) + 0; // fmod is exact; + 0 drops −0
        }
        break;
    }
    if (!bad) return true;
    // Only valid rows count: garbage under null may leave the range harmlessly.
    return (
      firstValid(rows, count, validity, (i) => {
        const v = out[i] ?? 0;
        const d = b[i * bs] ?? 0;
        const x = a[i * as] ?? 0;
        if (this.#op === DIV)
          return d === 0 || Math.abs(x) >= INT32_LIMIT || Math.abs(d) >= INT32_LIMIT;
        if (this.#op === MOD) return d === 0;
        return v > MAX_SAFE || v < -MAX_SAFE;
      }) < 0
    );
  }
  #widePath(
    av: Int64Values,
    as: number,
    bv: Int64Values,
    bs: number,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): void {
    const out = ((this.#wide.data as { values: Int64Values }).values as { values: BigInt64Array })
      .values;
    const op = this.#op;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) {
        out[i] = 0n;
        continue;
      }
      const x = bigAt(av, i * as);
      const y = bigAt(bv, i * bs);
      let v: bigint;
      if (op === ADD) v = x + y;
      else if (op === SUB) v = x - y;
      else if (op === MUL) v = x * y;
      else {
        if (y === 0n) throw new DivisionByZeroError();
        v = op === DIV ? x / y : x % y; // BigInt truncates toward zero; % takes the dividend's sign
      }
      if (v > INT64_MAX || v < INT64_MIN) throw new NumericOutOfRangeError("bigint out of range");
      out[i] = v;
    }
  }
}

// ------------------------------------------------------------------------------------------------
// float64 / float32

class FloatNode extends BinaryNode {
  readonly #op: number;
  readonly #real: boolean;
  readonly #out: FlatVector;
  readonly #validity: Validity;
  readonly #a: FixedOperand;
  readonly #b: FixedOperand;
  constructor(
    op: ArithOp,
    type: PhysicalType,
    left: Compiled,
    right: Compiled,
    arena: OutputArena,
  ) {
    super(type, left, right);
    if (op === "mod") throw new TypeError("PostgreSQL has no float modulo");
    this.#op = OPS[op];
    this.#real = type.kind === "float32";
    const output = arena.flat(type);
    this.#out = output.vector;
    this.#validity = output.validity;
    this.#a = new FixedOperand(arena, left.type);
    this.#b = new FixedOperand(arena, right.type);
  }
  get opCode(): number {
    return this.#op;
  }
  get isReal(): boolean {
    return this.#real;
  }
  protected get outVector(): FlatVector {
    return this.#out;
  }
  evaluateOperands(length: number, l: Vector, r: Vector, rows: Selection | null): Vector {
    if (constantIsNull(l) || constantIsNull(r)) {
      return this.nullResult(length);
    }
    return this.compute(length, l, r, rowsIn(rows), countIn(rows, length));
  }
  compute(length: number, l: Vector, r: Vector, rows: Uint16Array, count: number): Vector {
    const lf = this.#a.read(l, rows, count);
    const as = this.#a.stride;
    const rf = this.#b.read(r, rows, count);
    const bs = this.#b.stride;
    const a = (lf.data as { values: Float64Array }).values;
    const b = (rf.data as { values: Float64Array }).values;
    const out = (this.#out.data as { values: Float64Array }).values;
    const validity = combineValidity(
      operandValidity(l),
      operandValidity(r),
      this.#validity,
      length,
    );
    let bad: boolean;
    if (!this.#real && rows === IDENTITY && (as === 1 || bs === 1)) {
      let ok = true;
      const op = this.#op;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (as === 1 && bs === 1) {
        if (op === MUL) {
          let i = 0;
          const end4 = count & ~3;
          for (; i < end4; i += 4) {
            const v0 = (a[i] as number) * (b[i] as number);
            const v1 = (a[i + 1] as number) * (b[i + 1] as number);
            const v2 = (a[i + 2] as number) * (b[i + 2] as number);
            const v3 = (a[i + 3] as number) * (b[i + 3] as number);
            out[i] = v0;
            out[i + 1] = v1;
            out[i + 2] = v2;
            out[i + 3] = v3;
            if (!(v0 && v1 && v2 && v3) || v0 - v0 + (v1 - v1) + (v2 - v2) + (v3 - v3) !== 0) {
              ok = false;
              break;
            }
          }
          if (ok) {
            for (; i < count; i++) {
              const v = (a[i] as number) * (b[i] as number);
              out[i] = v;
              if (v === 0 || v - v !== 0) {
                ok = false;
                break;
              }
            }
          }
          if (!ok) {
            for (let j = i; j < count; j++) {
              out[j] = (a[j] as number) * (b[j] as number);
            }
          }
        } else if (op === ADD) {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) + (b[i] as number);
            out[i] = v;
            if (v - v !== 0) ok = false;
          }
        } else if (op === SUB) {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) - (b[i] as number);
            out[i] = v;
            if (v - v !== 0) ok = false;
          }
        } else {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) / (b[i] as number);
            out[i] = v;
            if (v === 0 || v - v !== 0) ok = false;
          }
        }
      } else if (as === 0 && bs === 1) {
        const p = a[0] as number;
        if (op === SUB) {
          for (let i = 0; i < count; i++) {
            const v = p - (b[i] as number);
            out[i] = v;
            if (v - v !== 0) ok = false;
          }
        } else if (op === ADD) {
          for (let i = 0; i < count; i++) {
            const v = p + (b[i] as number);
            out[i] = v;
            if (v - v !== 0) ok = false;
          }
        } else if (op === MUL) {
          for (let i = 0; i < count; i++) {
            const v = p * (b[i] as number);
            out[i] = v;
            if (v === 0 || v - v !== 0) ok = false;
          }
        } else {
          for (let i = 0; i < count; i++) {
            const v = p / (b[i] as number);
            out[i] = v;
            if (v === 0 || v - v !== 0) ok = false;
          }
        }
      } else {
        const q = b[0] as number;
        if (op === MUL) {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) * q;
            out[i] = v;
            if (v === 0 || v - v !== 0) ok = false;
          }
        } else if (op === ADD) {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) + q;
            out[i] = v;
            if (v - v !== 0) ok = false;
          }
        } else if (op === SUB) {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) - q;
            out[i] = v;
            if (v - v !== 0) ok = false;
          }
        } else {
          for (let i = 0; i < count; i++) {
            const v = (a[i] as number) / q;
            out[i] = v;
            if (v === 0 || v - v !== 0) ok = false;
          }
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      bad = !ok;
    } else {
      let m = floatLoop(this.#op, a, as, b, bs, rows, count, out);
      let zero = zeroSeen;
      if (this.#real) {
        // Range checks apply to the REAL value: a nonzero f64 product can round to zero (underflow)
        // or past the float4 maximum (overflow) only here.
        m = 0;
        let z = 0;
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          const v = Math.fround(out[i] ?? 0);
          out[i] = v;
          m = Math.max(m, Math.abs(v));
          z |= +(v === 0);
        }
        zero = z !== 0;
      }
      // Overflow, NaN from division by zero, or an underflow candidate: recheck row by row (inputs
      // that are already NaN or infinite make this batch slower, never wrong).
      bad = !(m < Infinity) || (zero && (this.#op === MUL || this.#op === DIV));
    }
    if (bad) this.#raise(a, as, b, bs, rows, count, validity);
    this.#out.length = length;
    this.#out.validity = validity;
    return this.#out;
  }
  #raise(
    a: Float64Array,
    as: number,
    b: Float64Array,
    bs: number,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): void {
    const op = this.#op;
    const out = (this.#out.data as { values: Float64Array }).values;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!validAt(validity, i)) continue;
      const x = a[i * as] ?? 0;
      const y = b[i * bs] ?? 0;
      const v = out[i] ?? 0;
      // PostgreSQL's float8div / float4div: NaN / 0 is NaN, any other x / 0 is 22012.
      if (op === DIV && y === 0 && x === x) throw new DivisionByZeroError();
      const finite = Number.isFinite(x) && Number.isFinite(y);
      if ((v === Infinity || v === -Infinity) && finite)
        throw new NumericOutOfRangeError("value out of range: overflow");
      if (v === 0 && x !== 0 && (op === DIV || y !== 0) && (op === MUL || op === DIV) && finite)
        throw new NumericOutOfRangeError("value out of range: underflow");
    }
  }
}

// ------------------------------------------------------------------------------------------------
// decimal

const NAN = 1;
const POS = 2;
const NEG = 3;

/** PostgreSQL's largest NUMERIC display scale; a product past it is rounded to it. */
const NUMERIC_MAX_SCALE = 16_383;
/** Distinct (scale, scale) pairs a batch is partitioned into before falling back to per row. */

/** Uniform scale of a decimal operand: `d.scale`, or slot 0's scale for a stride-0 constant. */
function uniformScale(d: DecimalData, stride: number): number | null {
  return d.scale ?? (stride === 0 ? (d.scales?.[0] ?? 0) : null);
}

/* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
function decimalSafeMulScalar(
  a: Float64Array,
  q: number,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = (a[i] as number) * q + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}

function decimalSafeMulDense(
  a: Float64Array,
  b: Float64Array,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = (a[i] as number) * (b[i] as number) + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}

function decimalSafeAddDense(
  a: Float64Array,
  b: Float64Array,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = (a[i] as number) + (b[i] as number) + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}

function decimalSafeSubDense(
  a: Float64Array,
  b: Float64Array,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = (a[i] as number) - (b[i] as number) + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}

function decimalSafeAddScalar(
  a: Float64Array,
  q: number,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = (a[i] as number) + q + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}

function decimalSafeSubScalar(
  a: Float64Array,
  q: number,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = (a[i] as number) - q + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}

function decimalSafeSubFromScalar(
  p: number,
  b: Float64Array,
  out: Float64Array,
  count: number,
): boolean {
  let bad = false;
  for (let i = 0; i < count; i++) {
    const v = p - (b[i] as number) + 0;
    out[i] = v;
    if (v > MAX_SAFE || v < NEG_MAX_SAFE) bad = true;
  }
  return bad;
}
/* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */

function decimalVector(
  type: PhysicalType,
  scale: number | null,
  scales: Uint16Array | null,
  coefficients: DecimalData["coefficients"],
  specials: Uint8Array | null,
): FlatVector {
  return {
    form: "flat",
    type,
    length: 0,
    validity: null,
    data: { layout: "decimal", scale, scales, coefficients, specials },
  };
}

/**
 * Decimal add, sub and mul over every coefficient tier:
 * 1. safe f64 while every aligned value and result stays within ±(2^53 − 1);
 * 2. otherwise 128-bit limbs (limbs.ts), rows grouped by their (scale, scale) pair so each group
 *    aligns with one constant power of ten; the result is the int64 tier when every value fits,
 *    else int128. No BigInt is created per value;
 * 3. only past 128 bits (or for `wide` inputs, or a product past the maximum display scale) the
 *    batch is recomputed exactly in BigInt into the `wide` tier.
 */
class DecimalNode extends BinaryNode {
  readonly #op: number;
  readonly #capacity: number;
  readonly #tableSize: number;
  readonly #scales: Uint16Array;
  readonly #safeCoefficients: Float64Array;
  #limbs: Uint32Array | null = null;
  #int64: BigInt64Array | null = null;
  #int64Words: Uint32Array | null = null;
  #wideValues: bigint[] | null = null;
  #specials: Uint8Array | null = null;
  readonly #validity: Validity;
  readonly #perSlot: FlatVector;
  readonly #uniformVectors = new Map<number, FlatVector>();
  /** int64 / int128 / wide outputs, without and with specials (lazily constructed per tier). */
  readonly #tiers: Array<FlatVector | undefined> = new Array<FlatVector | undefined>(6);
  /** Row order grouped by scale pair, and the pairs. */
  #order: Uint16Array | null = null;
  /** Per partition: its (left scale, right scale) key, and its end in `#order`. */
  #pairKeys: Int32Array | null = null;
  #pairCounts: Int32Array | null = null;
  /** Per row: its partition. */
  #pairOf: Uint16Array | null = null;
  /**
   * Key → partition for the current batch: open addressing at load ≤ ½, slots valid only when
   * their stamp is the batch's (so no clearing per batch).
   */
  #slotKeys: Int32Array | null = null;
  #slotPairs: Uint16Array | null = null;
  #slotStamps: Int32Array | null = null;
  readonly #slotMask: number;
  #stamp = 0;
  #wordsCache: { source: BigInt64Array | null; words: Uint32Array } = {
    source: null,
    words: new Uint32Array(0),
  };
  #wordsCacheB: { source: BigInt64Array | null; words: Uint32Array } = {
    source: null,
    words: new Uint32Array(0),
  };
  constructor(
    op: ArithOp,
    type: PhysicalType,
    left: Compiled,
    right: Compiled,
    arena: OutputArena,
  ) {
    super(type, left, right);
    this.#op = OPS[op];
    const capacity = arena.capacity;
    this.#capacity = capacity;
    let table = 1;
    while (table < 2 * capacity) table *= 2;
    this.#tableSize = table;
    arena.take(
      2 * capacity +
        8 * capacity +
        16 * capacity +
        8 * capacity +
        32 * capacity +
        capacity +
        2 * capacity +
        2 * capacity +
        4 * capacity +
        4 * (capacity + 1) +
        10 * table,
    );
    this.#scales = new Uint16Array(capacity);
    this.#safeCoefficients = new Float64Array(capacity);
    this.#slotMask = table - 1;
    this.#validity = arena.validity();
    this.#perSlot = decimalVector(
      type,
      null,
      this.#scales,
      { repr: "safe", values: this.#safeCoefficients },
      null,
    );
  }
  #ensureSpecials(): Uint8Array {
    return (this.#specials ??= new Uint8Array(this.#capacity));
  }
  #ensureLimbs(): Uint32Array {
    return (this.#limbs ??= new Uint32Array(4 * this.#capacity));
  }
  #ensureInt64(): BigInt64Array {
    if (this.#int64 === null) {
      this.#int64 = new BigInt64Array(this.#capacity);
      this.#int64Words = int64Words(this.#int64);
    }
    return this.#int64;
  }
  #ensureInt64Words(): Uint32Array {
    if (this.#int64Words === null) {
      this.#int64 = new BigInt64Array(this.#capacity);
      this.#int64Words = int64Words(this.#int64);
    }
    return this.#int64Words;
  }
  #ensureWideValues(): bigint[] {
    return (this.#wideValues ??= new Array<bigint>(this.#capacity).fill(0n));
  }
  #tierVector(index: number): FlatVector {
    const cached = this.#tiers[index];
    if (cached !== undefined) return cached;
    const withSpecials = (index & 1) === 1;
    const specials = withSpecials ? this.#ensureSpecials() : null;
    const coefficients =
      index < 2
        ? ({ repr: "int64", values: this.#ensureInt64() } as const)
        : index < 4
          ? ({ repr: "int128", limbs: this.#ensureLimbs() } as const)
          : ({ repr: "wide", values: this.#ensureWideValues() } as const);
    const vec = decimalVector(this.type, null, this.#scales, coefficients, specials);
    this.#tiers[index] = vec;
    return vec;
  }
  compute(length: number, l: Vector, r: Vector, rows: Uint16Array, count: number): Vector {
    const validity = combineValidity(
      operandValidity(l),
      operandValidity(r),
      this.#validity,
      length,
    );
    const out =
      this.#fast(l, r, rows, count) ??
      this.#tiered(l, r, rows, count, validity) ??
      this.#slow(l, r, rows, count, validity);
    out.length = length;
    out.validity = validity;
    return out;
  }
  /** Both operands flat or constant, safe tier, no specials: f64 while every value stays exact. */
  #fast(l: Vector, r: Vector, rows: Uint16Array, count: number): FlatVector | null {
    if (l.form === "dictionary" || r.form === "dictionary") return null;
    const lf = l.form === "flat" ? l : l.value;
    const rf = r.form === "flat" ? r : r.value;
    const as = l.form === "flat" ? 1 : 0;
    const bs = r.form === "flat" ? 1 : 0;
    const ld = lf.data as DecimalData;
    const rd = rf.data as DecimalData;
    if (ld.coefficients.repr !== "safe" || rd.coefficients.repr !== "safe") return null;
    if (ld.specials !== null || rd.specials !== null) return null;
    const a = ld.coefficients.values;
    const b = rd.coefficients.values;
    const out = this.#safeCoefficients;
    const op = this.#op;
    // Out of the exact range (possibly only under a null, or in an unselected row): recompute
    // exactly in a wider tier.
    let bad = false;
    const sa = uniformScale(ld, as);
    const sb = uniformScale(rd, bs);
    if (sa !== null && sb !== null) {
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (op === MUL) {
        if (sa + sb > NUMERIC_MAX_SCALE) return null;
        if (rows === IDENTITY && as === 1 && bs === 0) {
          bad = decimalSafeMulScalar(a, b[0] as number, out, count);
        } else if (rows === IDENTITY && as === 0 && bs === 1) {
          bad = decimalSafeMulScalar(b, a[0] as number, out, count);
        } else if (rows === IDENTITY && as === 1 && bs === 1) {
          bad = decimalSafeMulDense(a, b, out, count);
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const v = (a[i * as] as number) * (b[i * bs] as number) + 0;
            out[i] = v;
            if (v > MAX_SAFE || v < -MAX_SAFE) bad = true;
          }
        }
      } else if (sa === sb) {
        if (rows === IDENTITY && as === 1 && bs === 1) {
          bad =
            op === SUB
              ? decimalSafeSubDense(a, b, out, count)
              : decimalSafeAddDense(a, b, out, count);
        } else if (rows === IDENTITY && as === 1 && bs === 0) {
          bad =
            op === SUB
              ? decimalSafeSubScalar(a, b[0] as number, out, count)
              : decimalSafeAddScalar(a, b[0] as number, out, count);
        } else if (rows === IDENTITY && as === 0 && bs === 1) {
          bad =
            op === SUB
              ? decimalSafeSubFromScalar(a[0] as number, b, out, count)
              : decimalSafeAddScalar(b, a[0] as number, out, count);
        } else if (op === SUB) {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const v = (a[i * as] as number) - (b[i * bs] as number) + 0;
            out[i] = v;
            if (v > MAX_SAFE || v < -MAX_SAFE) bad = true;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] as number;
            const v = (a[i * as] as number) + (b[i * bs] as number) + 0;
            out[i] = v;
            if (v > MAX_SAFE || v < -MAX_SAFE) bad = true;
          }
        }
      } else {
        const scale = Math.max(sa, sb);
        if (scale - Math.min(sa, sb) > 15) return null;
        const fa = POW10[scale - sa] ?? 1;
        const fb = POW10[scale - sb] ?? 1;
        const sign = op === SUB ? -1 : 1;
        for (let k = 0; k < count; k++) {
          const i = rows[k] as number;
          const x = (a[i * as] as number) * fa;
          const y = (b[i * bs] as number) * fb;
          const v = x + sign * y + 0;
          out[i] = v;
          if (
            x > MAX_SAFE ||
            x < -MAX_SAFE ||
            y > MAX_SAFE ||
            y < -MAX_SAFE ||
            v > MAX_SAFE ||
            v < -MAX_SAFE
          )
            bad = true;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
      if (bad) return null;
      return this.#uniform(op === MUL ? sa + sb : Math.max(sa, sb));
    }
    const scales = this.#scales;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const sa = scaleAt(ld, i * as);
      const sb = scaleAt(rd, i * bs);
      if (op === MUL) {
        const v = (a[i * as] ?? 0) * (b[i * bs] ?? 0) + 0;
        out[i] = v;
        scales[i] = sa + sb;
        if (v > MAX_SAFE || v < -MAX_SAFE || sa + sb > NUMERIC_MAX_SCALE) bad = true;
        continue;
      }
      const scale = sa > sb ? sa : sb;
      const da = scale - sa;
      const db = scale - sb;
      if (da > 15 || db > 15) {
        bad = true;
        continue;
      }
      const x = (a[i * as] ?? 0) * (POW10[da] ?? 1);
      const y = (b[i * bs] ?? 0) * (POW10[db] ?? 1);
      const v = (op === SUB ? x - y : x + y) + 0;
      out[i] = v;
      scales[i] = scale;
      if (
        x > MAX_SAFE ||
        x < -MAX_SAFE ||
        y > MAX_SAFE ||
        y < -MAX_SAFE ||
        v > MAX_SAFE ||
        v < -MAX_SAFE
      )
        bad = true;
    }
    return bad ? null : this.#perSlot;
  }
  #uniform(scale: number): FlatVector {
    let vector = this.#uniformVectors.get(scale);
    if (vector === undefined) {
      vector = decimalVector(
        this.type,
        scale,
        null,
        { repr: "safe", values: this.#safeCoefficients },
        null,
      );
      this.#uniformVectors.set(scale, vector);
    }
    return vector;
  }
  #words(data: DecimalData, second: boolean): Uint32Array {
    const coefficients = data.coefficients;
    if (coefficients.repr !== "int64") return EMPTY_WORDS;
    const cache = second ? this.#wordsCacheB : this.#wordsCache;
    if (cache.source !== coefficients.values) {
      cache.source = coefficients.values;
      cache.words = int64Words(coefficients.values);
    }
    return cache.words;
  }
  /**
   * Groups the computed rows by (left scale, right scale) into `#order` (a counting sort over
   * partitions found through a per-batch hash table, any number of them); returns the number of
   * partitions, `#pairCounts[p]` then being the end of partition p.
   */
  #partition(
    lf: FlatVector,
    l: Vector,
    rf: FlatVector,
    r: Vector,
    rows: Uint16Array,
    count: number,
  ): number {
    const ld = lf.data as DecimalData;
    const rd = rf.data as DecimalData;
    const keys = (this.#pairKeys ??= new Int32Array(this.#capacity));
    const counts = (this.#pairCounts ??= new Int32Array(this.#capacity + 1));
    const pairOf = (this.#pairOf ??= new Uint16Array(this.#capacity));
    const slotKeys = (this.#slotKeys ??= new Int32Array(this.#tableSize));
    const slotPairs = (this.#slotPairs ??= new Uint16Array(this.#tableSize));
    const stamps = (this.#slotStamps ??= new Int32Array(this.#tableSize));
    const mask = this.#slotMask;
    // A new stamp invalidates every slot of the previous batch (wraps after 2^31 batches).
    const stamp = (this.#stamp = (this.#stamp + 1) | 0) === 0 ? (this.#stamp = 1) : this.#stamp;
    let pairs = 0;
    counts.fill(0, 0, count + 1);
    // Consecutive rows usually repeat the previous pair: skip the table for them.
    let lastKey = -1;
    let lastPair = 0;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      // Scales are ≤ 16,383 (14 bits): the pair fits 28 bits.
      const key = (scaleAt(ld, slotIndex(l, i)) << 14) | scaleAt(rd, slotIndex(r, i));
      let p = lastPair;
      if (key !== lastKey) {
        let s = (Math.imul(key, 0x9e3779b1) >>> 16) & mask;
        for (;;) {
          if (stamps[s] !== stamp) {
            stamps[s] = stamp;
            slotKeys[s] = key;
            slotPairs[s] = pairs;
            keys[pairs] = key;
            p = pairs++;
            break;
          }
          if (slotKeys[s] === key) {
            p = slotPairs[s] ?? 0;
            break;
          }
          s = (s + 1) & mask;
        }
        lastKey = key;
        lastPair = p;
      }
      pairOf[i] = p;
      counts[p + 1] = (counts[p + 1] ?? 0) + 1;
    }
    for (let p = 1; p <= pairs; p++) counts[p] = (counts[p] ?? 0) + (counts[p - 1] ?? 0);
    const order = (this.#order ??= new Uint16Array(this.#capacity));
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      const p = pairOf[i] ?? 0;
      order[counts[p] ?? 0] = i;
      counts[p] = (counts[p] ?? 0) + 1;
    }
    // counts[p] is now the end of group p.
    return pairs;
  }
  /** The 128-bit limb tier; null when a value passes 128 bits (or the display scale cap). */
  #tiered(
    l: Vector,
    r: Vector,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): FlatVector | null {
    const lf = flatOf(l);
    const rf = flatOf(r);
    const ld = lf.data as DecimalData;
    const rd = rf.data as DecimalData;
    if (ld.coefficients.repr === "wide" || rd.coefficients.repr === "wide") return null;
    const uSa = uniformScale(ld, l.form === "constant" ? 0 : 1);
    const uSb = uniformScale(rd, r.form === "constant" ? 0 : 1);
    const singlePair = uSa !== null && uSb !== null;
    const pairs = count === 0 ? 0 : singlePair ? 1 : this.#partition(lf, l, rf, r, rows, count);
    const lw = this.#words(ld, false);
    const rw = this.#words(rd, true);
    // The representation is chosen once per batch, not switched on per row.
    const loadLeft = loaderFor(ld);
    const loadRight = loaderFor(rd);
    const out = this.#ensureLimbs();
    const scales = this.#scales;
    const specials = this.#ensureSpecials();
    const order = singlePair ? rows : this.#order;
    const ends = singlePair ? null : this.#pairCounts;
    const pairKeys = singlePair ? null : this.#pairKeys;
    if (order === null || (!singlePair && (ends === null || pairKeys === null))) return null;
    const op = this.#op;
    let fitsSafe = true;
    let fits = true;
    let anySpecial = false;
    let batchScale = -1;
    let isUniform = true;
    let start = 0;
    for (let p = 0; p < pairs; p++) {
      const end = singlePair ? count : (ends?.[p] ?? 0);
      const key = singlePair ? 0 : (pairKeys?.[p] ?? 0);
      const sa = singlePair ? uSa : key >>> 14;
      const sb = singlePair ? uSb : key & 0x3fff;
      const scale = op === MUL ? sa + sb : Math.max(sa, sb);
      if (scale > NUMERIC_MAX_SCALE) return null;
      if (end > start) {
        if (batchScale === -1) batchScale = scale;
        else if (batchScale !== scale) isUniform = false;
      }
      const da = op === MUL ? 0 : scale - sa;
      const db = op === MUL ? 0 : scale - sb;
      for (let k = start; k < end; k++) {
        const i = order[k] ?? 0;
        specials[i] = 0;
        scales[i] = scale;
        if (!validAt(validity, i)) continue;
        const li = slotIndex(l, i);
        const ri = slotIndex(r, i);
        loadLeft(SCRATCH, 0, ld, li, lw);
        loadRight(SCRATCH, 1, rd, ri, rw);
        const xs = specialAt(ld, li);
        const ys = specialAt(rd, ri);
        if (xs !== 0 || ys !== 0) {
          specials[i] = special(op, xs, ys, sign(SCRATCH, 0), sign(SCRATCH, 1));
          anySpecial = true;
          fitsSafe = false;
          setNumber(out, i, 0);
          continue;
        }
        let ok: boolean;
        if (op === MUL) ok = multiplyTo(out, i, SCRATCH, 0, SCRATCH, 1);
        else
          ok =
            scaleUp(SCRATCH, 0, da) &&
            scaleUp(SCRATCH, 1, db) &&
            addTo(out, i, SCRATCH, 0, SCRATCH, 1, op === SUB);
        if (!ok) return null;
        if (fitsSafe && !fitsSafeLimb(out, i)) fitsSafe = false;
        if (!fitsSafe && fits && !fitsInt64(out, i)) fits = false;
      }
      start = end;
    }
    if (fitsSafe && !anySpecial) {
      const safe = this.#safeCoefficients;
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (!validAt(validity, i)) {
          safe[i] = 0;
          continue;
        }
        const o = i * 4;
        safe[i] = ((out[o + 1] ?? 0) | 0) * LIMB_TWO32 + (out[o] ?? 0);
      }
      return isUniform ? this.#uniform(batchScale < 0 ? 0 : batchScale) : this.#perSlot;
    }
    if (fits) {
      const words = this.#ensureInt64Words();
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        storeInt64(out, i, words, i);
      }
      return this.#tierVector(anySpecial ? 1 : 0);
    }
    return this.#tierVector(anySpecial ? 3 : 2);
  }
  /** Exact BigInt for values past 128 bits, `wide` inputs, and products past the scale cap. */
  #slow(
    l: Vector,
    r: Vector,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): FlatVector {
    const values = this.#ensureWideValues();
    const scales = this.#scales;
    const specials = this.#ensureSpecials();
    let anySpecial = false;
    const op = this.#op;
    const lf = flatOf(l);
    const rf = flatOf(r);
    const ld = lf.data as DecimalData;
    const rd = rf.data as DecimalData;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      specials[i] = 0;
      if (!validAt(validity, i)) {
        values[i] = 0n;
        scales[i] = 0;
        continue;
      }
      const li = slotIndex(l, i);
      const ri = slotIndex(r, i);
      const xs = specialAt(ld, li);
      const ys = specialAt(rd, ri);
      const sa = scaleAt(ld, li);
      const sb = scaleAt(rd, ri);
      if (xs !== 0 || ys !== 0) {
        anySpecial = true;
        const x = xs === 0 ? coefficientAt(ld, li) : 0n;
        const y = ys === 0 ? coefficientAt(rd, ri) : 0n;
        specials[i] = special(
          op,
          xs,
          ys,
          x > 0n ? 1 : x < 0n ? -1 : 0,
          y > 0n ? 1 : y < 0n ? -1 : 0,
        );
        values[i] = 0n;
        scales[i] = 0;
        continue;
      }
      const x = coefficientAt(ld, li);
      const y = coefficientAt(rd, ri);
      if (op === MUL) {
        // PostgreSQL rounds a product past the largest display scale to it (mul_var's rscale).
        // A result past NUMERIC's 131,072 integer digits is 22003, as numeric.c's make_result.
        const scale = sa + sb;
        values[i] = checkNumericRange(
          scale > NUMERIC_MAX_SCALE ? roundHalfAway(x * y, scale - NUMERIC_MAX_SCALE) : x * y,
          Math.min(scale, NUMERIC_MAX_SCALE),
        );
        scales[i] = Math.min(scale, NUMERIC_MAX_SCALE);
        continue;
      }
      const scale = sa > sb ? sa : sb;
      const ax = sa === scale ? x : x * 10n ** BigInt(scale - sa);
      const ay = sb === scale ? y : y * 10n ** BigInt(scale - sb);
      values[i] = checkNumericRange(op === SUB ? ax - ay : ax + ay, scale);
      scales[i] = scale;
    }
    return this.#tierVector(anySpecial ? 5 : 4);
  }
}

const EMPTY_WORDS = new Uint32Array(0);
const LIMB_TWO32 = 4294967296;

/** Whether 128-bit two's-complement limb `t[at]` fits in ±(2^53 − 1) (exact JS safe integer). */
function fitsSafeLimb(t: Uint32Array, at: number): boolean {
  const o = at * 4;
  const w2 = t[o + 2] ?? 0;
  const w3 = t[o + 3] ?? 0;
  const w1 = t[o + 1] ?? 0;
  if (w3 === 0 && w2 === 0) return w1 >>> 21 === 0;
  if (w3 === 0xffff_ffff && w2 === 0xffff_ffff) {
    return w1 > 0xffe0_0000 || (w1 === 0xffe0_0000 && (t[o] ?? 0) !== 0);
  }
  return false;
}

/** c / 10^digits rounded half away from zero. */
function roundHalfAway(c: bigint, digits: number): bigint {
  const divisor = 10n ** BigInt(digits);
  const q = c / divisor;
  const r = c - q * divisor;
  return 2n * (r < 0n ? -r : r) >= divisor ? q + (c < 0n ? -1n : 1n) : q;
}

/** Loads coefficient `slot` of a decimal into limb slot `to` of `t` (one representation each). */
type Loader = (
  t: Uint32Array,
  to: number,
  data: DecimalData,
  slot: number,
  words: Uint32Array,
) => void;

const loadSafe: Loader = (t, to, data, slot) => {
  setNumber(t, to, (data.coefficients as { values: Float64Array }).values[slot] ?? 0);
};
const loadInt64: Loader = (t, to, _data, slot, words) => {
  setInt64(t, to, words, slot);
};
const loadInt128: Loader = (t, to, data, slot) => {
  copy(t, to, (data.coefficients as { limbs: Uint32Array }).limbs, slot);
};

/** The loader for a non-wide decimal's representation. */
function loaderFor(data: DecimalData): Loader {
  switch (data.coefficients.repr) {
    case "safe":
      return loadSafe;
    case "int64":
      return loadInt64;
    case "int128":
      return loadInt128;
    case "wide":
      throw new TypeError("loaderFor: wide tier");
  }
}

/** PostgreSQL's NUMERIC special arithmetic (x or y is NaN/±Infinity); sx, sy are finite signs. */
function special(op: number, xs: number, ys: number, fx: number, fy: number): number {
  if (xs === NAN || ys === NAN) return NAN;
  const sx = xs === POS ? 1 : xs === NEG ? -1 : fx;
  const sy = ys === POS ? 1 : ys === NEG ? -1 : fy;
  if (op === MUL) {
    if (sx === 0 || sy === 0) return NAN; // ∞ × 0
    return sx * sy > 0 ? POS : NEG;
  }
  const ey = op === SUB ? -sy : sy;
  if (xs !== 0 && ys !== 0) return sx === ey ? (sx > 0 ? POS : NEG) : NAN;
  if (xs !== 0) return sx > 0 ? POS : NEG;
  return ey > 0 ? POS : NEG;
}

/**
 * NUMERIC `/` and `%` with PostgreSQL's display scales (decimal-div.ts has the rules). Each row is
 * computed in 128-bit limbs (limbs.ts `divideTo`: a double estimate corrected exactly), output in
 * the int64 tier when every value fits, else int128. A row whose scaled operands pass 128 bits, or
 * whose quotient reaches 2^50, sends the batch to the exact BigInt path.
 */
class DecimalDivNode extends BinaryNode {
  readonly #modulo: boolean;
  readonly #capacity: number;
  readonly #scales: Uint16Array;
  #limbs: Uint32Array | null = null;
  #int64: BigInt64Array | null = null;
  #int64Words: Uint32Array | null = null;
  #wide: bigint[] | null = null;
  #specials: Uint8Array | null = null;
  readonly #validity: Validity;
  /** int64 / int128 / wide outputs, without and with specials (lazily constructed per tier). */
  readonly #tiers: Array<FlatVector | undefined> = new Array<FlatVector | undefined>(6);
  readonly #lead = new Int32Array(2);
  #wordsCache: { source: BigInt64Array | null; words: Uint32Array } = {
    source: null,
    words: new Uint32Array(0),
  };
  #wordsCacheB: { source: BigInt64Array | null; words: Uint32Array } = {
    source: null,
    words: new Uint32Array(0),
  };
  constructor(
    op: "div" | "mod",
    type: PhysicalType,
    left: Compiled,
    right: Compiled,
    arena: OutputArena,
  ) {
    super(type, left, right);
    this.#modulo = op === "mod";
    const capacity = arena.capacity;
    this.#capacity = capacity;
    arena.take(2 * capacity + 16 * capacity + 8 * capacity + capacity + 32 * capacity);
    this.#scales = new Uint16Array(capacity);
    this.#validity = arena.validity();
  }
  #ensureSpecials(): Uint8Array {
    return (this.#specials ??= new Uint8Array(this.#capacity));
  }
  #ensureLimbs(): Uint32Array {
    return (this.#limbs ??= new Uint32Array(4 * this.#capacity));
  }
  #ensureInt64(): BigInt64Array {
    if (this.#int64 === null) {
      this.#int64 = new BigInt64Array(this.#capacity);
      this.#int64Words = int64Words(this.#int64);
    }
    return this.#int64;
  }
  #ensureInt64Words(): Uint32Array {
    if (this.#int64Words === null) {
      this.#int64 = new BigInt64Array(this.#capacity);
      this.#int64Words = int64Words(this.#int64);
    }
    return this.#int64Words;
  }
  #ensureWide(): bigint[] {
    return (this.#wide ??= new Array<bigint>(this.#capacity).fill(0n));
  }
  #tierVector(index: number): FlatVector {
    const cached = this.#tiers[index];
    if (cached !== undefined) return cached;
    const withSpecials = (index & 1) === 1;
    const specials = withSpecials ? this.#ensureSpecials() : null;
    const coefficients =
      index < 2
        ? ({ repr: "int64", values: this.#ensureInt64() } as const)
        : index < 4
          ? ({ repr: "int128", limbs: this.#ensureLimbs() } as const)
          : ({ repr: "wide", values: this.#ensureWide() } as const);
    const vec = decimalVector(this.type, null, this.#scales, coefficients, specials);
    this.#tiers[index] = vec;
    return vec;
  }
  #words(data: DecimalData, second: boolean): Uint32Array {
    const coefficients = data.coefficients;
    if (coefficients.repr !== "int64") return EMPTY_WORDS;
    const cache = second ? this.#wordsCacheB : this.#wordsCache;
    if (cache.source !== coefficients.values) {
      cache.source = coefficients.values;
      cache.words = int64Words(coefficients.values);
    }
    return cache.words;
  }
  compute(length: number, l: Vector, r: Vector, rows: Uint16Array, count: number): Vector {
    const validity = combineValidity(
      operandValidity(l),
      operandValidity(r),
      this.#validity,
      length,
    );
    const out =
      this.#limbed(l, r, rows, count, validity) ?? this.#exact(l, r, rows, count, validity);
    out.length = length;
    out.validity = validity;
    return out;
  }
  /** The limb path; null sends the batch to `#exact`. Raises 22012 like PostgreSQL. */
  #limbed(
    l: Vector,
    r: Vector,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): FlatVector | null {
    const ld = flatOf(l).data as DecimalData;
    const rd = flatOf(r).data as DecimalData;
    if (ld.coefficients.repr === "wide" || rd.coefficients.repr === "wide") return null;
    const lw = this.#words(ld, false);
    const rw = this.#words(rd, true);
    const loadLeft = loaderFor(ld);
    const loadRight = loaderFor(rd);
    const out = this.#ensureLimbs();
    const scales = this.#scales;
    const specials = this.#ensureSpecials();
    const lead = this.#lead;
    let fits = true;
    let anySpecial = false;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      specials[i] = 0;
      scales[i] = 0;
      if (!validAt(validity, i)) continue;
      const li = slotIndex(l, i);
      const ri = slotIndex(r, i);
      const xs = specialAt(ld, li);
      const ys = specialAt(rd, ri);
      loadLeft(SCRATCH, 0, ld, li, lw);
      loadRight(SCRATCH, 1, rd, ri, rw);
      const s1 = scaleAt(ld, li);
      const s2 = scaleAt(rd, ri);
      if (xs !== 0 || ys !== 0) {
        const outcome = (this.#modulo ? numericModulo : numericDivide)(
          xs,
          xs === 0 ? BigInt(sign(SCRATCH, 0)) : 0n,
          s1,
          ys,
          ys === 0 ? BigInt(sign(SCRATCH, 1)) : 0n,
          s2,
        );
        specials[i] = outcome.special;
        if (outcome.special === 0) {
          // Finite results with a special operand: x % ±∞ = x, finite / ±∞ = 0.
          if (this.#modulo) copy(out, i, SCRATCH, 0);
          else setNumber(out, i, 0);
          scales[i] = this.#modulo ? s1 : 0;
        } else {
          anySpecial = true;
          setNumber(out, i, 0);
        }
        if (fits && !fitsInt64(out, i)) fits = false;
        continue;
      }
      if (isZero(SCRATCH, 1)) throw new DivisionByZeroError();
      // divideTo and leadingDigitOf take magnitudes, and −2^127 has none in 128 bits.
      if (isMin(SCRATCH, 0) || isMin(SCRATCH, 1)) return null;
      let scale: number;
      if (this.#modulo) {
        // x − trunc(x / y)·y at scale max(s1, s2).
        scale = Math.max(s1, s2);
        if (!scaleUp(SCRATCH, 0, scale - s1) || !scaleUp(SCRATCH, 1, scale - s2)) return null;
        if (!divideTo(SCRATCH, 2, SCRATCH, 0, SCRATCH, 1, false)) return null;
        if (!multiplyTo(SCRATCH, 2, SCRATCH, 2, SCRATCH, 1)) return null;
        if (!addTo(out, i, SCRATCH, 0, SCRATCH, 2, true)) return null;
      } else {
        leadingDigitOf(SCRATCH, 0, s1, lead);
        const w1 = lead[0] ?? 0;
        const d1 = lead[1] ?? 0;
        leadingDigitOf(SCRATCH, 1, s2, lead);
        const w2 = lead[0] ?? 0;
        const d2 = lead[1] ?? 0;
        let qweight = w1 - w2;
        if (d1 <= d2) qweight -= 1;
        scale = Math.min(
          Math.max(NUMERIC_MIN_SIG_DIGITS - qweight * 4, s1, s2, 0),
          NUMERIC_MAX_DISPLAY_SCALE,
        );
        const e = scale - s1 + s2;
        if (!scaleUp(SCRATCH, e >= 0 ? 0 : 1, Math.abs(e))) return null;
        if (!divideTo(out, i, SCRATCH, 0, SCRATCH, 1, true)) return null;
      }
      scales[i] = scale;
      if (fits && !fitsInt64(out, i)) fits = false;
    }
    if (fits) {
      const words = this.#ensureInt64Words();
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        storeInt64(out, i, words, i);
      }
      return this.#tierVector(anySpecial ? 1 : 0);
    }
    return this.#tierVector(anySpecial ? 3 : 2);
  }
  /** Exact BigInt per row (operands or quotients past the limb range). */
  #exact(
    l: Vector,
    r: Vector,
    rows: Uint16Array,
    count: number,
    validity: Validity | null,
  ): FlatVector {
    const wide = this.#ensureWide();
    const scales = this.#scales;
    const specials = this.#ensureSpecials();
    const ld = flatOf(l).data as DecimalData;
    const rd = flatOf(r).data as DecimalData;
    const divide = this.#modulo ? numericModulo : numericDivide;
    let anySpecial = false;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      specials[i] = 0;
      if (!validAt(validity, i)) continue;
      const li = slotIndex(l, i);
      const ri = slotIndex(r, i);
      const xs = specialAt(ld, li);
      const ys = specialAt(rd, ri);
      const x = xs === 0 ? coefficientAt(ld, li) : 0n;
      const y = ys === 0 ? coefficientAt(rd, ri) : 0n;
      const outcome = divide(xs, x, scaleAt(ld, li), ys, y, scaleAt(rd, ri));
      specials[i] = outcome.special;
      if (outcome.special !== 0) anySpecial = true;
      wide[i] =
        outcome.special === 0
          ? checkNumericRange(outcome.coefficient, outcome.scale)
          : outcome.coefficient;
      scales[i] = outcome.scale;
    }
    return this.#tierVector(anySpecial ? 5 : 4);
  }
}

// ------------------------------------------------------------------------------------------------

/**
 * Unary minus, natively per type (not 0 − x, which loses −0 for floats: −(+0.0) is −0 in
 * PostgreSQL). Integers check −MIN; decimals flip the coefficient (and ±Infinity); NaN stays NaN.
 */
class NegateNode implements Compiled {
  readonly #null: Vector;
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null = null;
  readonly #operand: FixedOperand;
  readonly #message: string;
  readonly #min: number;
  readonly #decimal: DecimalNode | null;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    this.#null = nullConstant(type);
    this.#operand = new FixedOperand(arena, type);
    const small = type.kind === "int32" && type.bits === 16;
    // −MIN overflows for integers (int64's safe values cannot be MIN); NaN never compares equal.
    this.#min = type.kind === "int32" ? (small ? INT16_MIN : INT32_MIN) : NaN;
    this.#message = small
      ? "smallint out of range"
      : type.kind === "int32"
        ? "integer out of range"
        : "bigint out of range";
    if (type.kind === "decimal") {
      // −x = (−1) × x keeps every tier and special exactly (scale 0 × anything adds no scale).
      const minusOne = decimalVector(
        type,
        0,
        null,
        { repr: "safe", values: Float64Array.of(-1) },
        null,
      );
      minusOne.length = 1;
      this.#decimal = new DecimalNode("mul", type, new ConstantNode(type, minusOne), input, arena);
      this.#out = minusOne;
      return;
    }
    this.#decimal = null;
    this.#out = arena.flat(type).vector;
    if (type.kind === "int64") {
      arena.take(8 * arena.capacity);
      this.#wide = {
        form: "flat",
        type,
        length: 0,
        validity: null,
        data: {
          layout: "int64",
          values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
        },
      };
    }
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    if (this.#decimal !== null) return this.#decimal.evaluate(batch, rows);
    const value = this.input.evaluate(batch, rows);
    if (constantIsNull(value)) {
      (this.#null as { length: number }).length = batch.length;
      return this.#null;
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const flat = this.#operand.read(value, active, count);
    const stride = this.#operand.stride;
    const validity = value.form === "constant" ? null : value.validity;
    const data = flat.data;
    let out = this.#out;
    if (data.layout === "int64" && data.values.repr === "int64") {
      const wide = this.#wide;
      if (wide === null) throw new TypeError("negate: no int64 output");
      const source = data.values.values;
      const target = ((wide.data as { values: Int64Values }).values as { values: BigInt64Array })
        .values;
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        if (!validAt(validity, i)) continue;
        const v = source[i * stride] ?? 0n;
        if (v === INT64_MIN) throw new NumericOutOfRangeError(this.#message);
        target[i] = -v;
      }
      out = wide;
    } else {
      const source =
        data.layout === "int64"
          ? (data.values as { values: Float64Array }).values
          : (data as { values: Int32Array | Float32Array | Float64Array }).values;
      const target =
        out.data.layout === "int64"
          ? (out.data.values as { values: Float64Array }).values
          : (out.data as { values: Int32Array | Float32Array | Float64Array }).values;
      const integer = this.type.kind === "int32" || this.type.kind === "int64";
      let bad = false;
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        const v = source[i * stride] ?? 0;
        // Integers never hold −0 (+ 0 drops it); floats keep IEEE negation, −(+0) = −0.
        target[i] = integer ? -v + 0 : -v;
        bad ||= v === this.#min;
      }
      if (bad)
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          if (validAt(validity, i) && source[i * stride] === this.#min)
            throw new NumericOutOfRangeError(this.#message);
        }
    }
    out.length = batch.length;
    out.validity = validity;
    return out;
  }
}

/** A constant operand (negation's −1). */
class ConstantNode implements Compiled {
  readonly infallible = true as const;
  readonly #vector: { form: "constant"; type: PhysicalType; length: number; value: FlatVector };
  constructor(
    readonly type: PhysicalType,
    value: FlatVector,
  ) {
    this.#vector = { form: "constant", type, length: 0, value };
  }
  evaluate(batch: Batch): Vector {
    this.#vector.length = batch.length;
    return this.#vector;
  }
}

export function compileNegate(type: PhysicalType, input: Compiled, arena: OutputArena): Compiled {
  if (!["int32", "int64", "float64", "float32", "decimal"].includes(type.kind))
    throw new UnsupportedPlanError(`negation of ${type.kind}`);
  return new NegateNode(type, input, arena);
}

/**
 * Fused float64 multiplication over `(a * b) * (c ± d)`, eliminating two intermediate
 * `Float64Array` passes while preserving exact left-to-right IEEE-754 rounding and falling back
 * to the unfused `FloatNode`s whenever any row hits zero, infinity, NaN, NULL, or selection.
 * Only selected when `c` and `d` are infallible leaf nodes (`ColumnNode` / `ConstantNode`), so
 * evaluating `c` and `d` before `a * b` can never mask a SQL error raised by `a * b`.
 */
class FusedFloatMulAddSubNode extends FloatNode {
  readonly #leftMul: FloatNode;
  readonly #rightAddSub: FloatNode;
  readonly #sub: boolean;
  constructor(type: PhysicalType, left: FloatNode, right: FloatNode, arena: OutputArena) {
    super("mul", type, left, right, arena);
    this.#leftMul = left;
    this.#rightAddSub = right;
    this.#sub = right.opCode === SUB;
  }
  override evaluate(batch: Batch, rows: Selection | null): Vector {
    const v0 = this.#leftMul.left.evaluate(batch, rows);
    const v1 = this.#leftMul.right.evaluate(batch, rows);
    const v2 = this.#rightAddSub.left.evaluate(batch, rows);
    const v3 = this.#rightAddSub.right.evaluate(batch, rows);
    const length = batch.length;
    if (
      rows === null &&
      v0.form === "flat" &&
      v0.validity === null &&
      v0.data.layout === "f64" &&
      v1.form === "flat" &&
      v1.validity === null &&
      v1.data.layout === "f64" &&
      v3.form === "flat" &&
      v3.validity === null &&
      v3.data.layout === "f64"
    ) {
      const a = v0.data.values;
      const b = v1.data.values;
      const d = v3.data.values;
      const outVec = this.outVector;
      const out = (outVec.data as { values: Float64Array }).values;
      const isSub = this.#sub;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (v2.form === "constant" && !constantIsNull(v2) && v2.value.data.layout === "f64") {
        const p = v2.value.data.values[0] as number;
        let ok = true;
        let i = 0;
        const end4 = length & ~3;
        if (isSub) {
          for (; i < end4; i += 4) {
            const r0 = (a[i] as number) * (b[i] as number) * (p - (d[i] as number));
            const r1 = (a[i + 1] as number) * (b[i + 1] as number) * (p - (d[i + 1] as number));
            const r2 = (a[i + 2] as number) * (b[i + 2] as number) * (p - (d[i + 2] as number));
            const r3 = (a[i + 3] as number) * (b[i + 3] as number) * (p - (d[i + 3] as number));
            out[i] = r0;
            out[i + 1] = r1;
            out[i + 2] = r2;
            out[i + 3] = r3;
            if (!(r0 && r1 && r2 && r3) || r0 - r0 + (r1 - r1) + (r2 - r2) + (r3 - r3) !== 0) {
              ok = false;
              break;
            }
          }
          if (ok) {
            for (; i < length; i++) {
              const r = (a[i] as number) * (b[i] as number) * (p - (d[i] as number));
              out[i] = r;
              if (r === 0 || r - r !== 0) {
                ok = false;
                break;
              }
            }
          }
        } else {
          for (; i < end4; i += 4) {
            const r0 = (a[i] as number) * (b[i] as number) * (p + (d[i] as number));
            const r1 = (a[i + 1] as number) * (b[i + 1] as number) * (p + (d[i + 1] as number));
            const r2 = (a[i + 2] as number) * (b[i + 2] as number) * (p + (d[i + 2] as number));
            const r3 = (a[i + 3] as number) * (b[i + 3] as number) * (p + (d[i + 3] as number));
            out[i] = r0;
            out[i + 1] = r1;
            out[i + 2] = r2;
            out[i + 3] = r3;
            if (!(r0 && r1 && r2 && r3) || r0 - r0 + (r1 - r1) + (r2 - r2) + (r3 - r3) !== 0) {
              ok = false;
              break;
            }
          }
          if (ok) {
            for (; i < length; i++) {
              const r = (a[i] as number) * (b[i] as number) * (p + (d[i] as number));
              out[i] = r;
              if (r === 0 || r - r !== 0) {
                ok = false;
                break;
              }
            }
          }
        }
        if (ok) {
          outVec.length = length;
          outVec.validity = null;
          return outVec;
        }
      } else if (v2.form === "flat" && v2.validity === null && v2.data.layout === "f64") {
        const c = v2.data.values;
        let ok = true;
        let i = 0;
        const end4 = length & ~3;
        if (isSub) {
          for (; i < end4; i += 4) {
            const r0 = (a[i] as number) * (b[i] as number) * ((c[i] as number) - (d[i] as number));
            const r1 =
              (a[i + 1] as number) *
              (b[i + 1] as number) *
              ((c[i + 1] as number) - (d[i + 1] as number));
            const r2 =
              (a[i + 2] as number) *
              (b[i + 2] as number) *
              ((c[i + 2] as number) - (d[i + 2] as number));
            const r3 =
              (a[i + 3] as number) *
              (b[i + 3] as number) *
              ((c[i + 3] as number) - (d[i + 3] as number));
            out[i] = r0;
            out[i + 1] = r1;
            out[i + 2] = r2;
            out[i + 3] = r3;
            if (!(r0 && r1 && r2 && r3) || r0 - r0 + (r1 - r1) + (r2 - r2) + (r3 - r3) !== 0) {
              ok = false;
              break;
            }
          }
          if (ok) {
            for (; i < length; i++) {
              const r = (a[i] as number) * (b[i] as number) * ((c[i] as number) - (d[i] as number));
              out[i] = r;
              if (r === 0 || r - r !== 0) {
                ok = false;
                break;
              }
            }
          }
        } else {
          for (; i < end4; i += 4) {
            const r0 = (a[i] as number) * (b[i] as number) * ((c[i] as number) + (d[i] as number));
            const r1 =
              (a[i + 1] as number) *
              (b[i + 1] as number) *
              ((c[i + 1] as number) + (d[i + 1] as number));
            const r2 =
              (a[i + 2] as number) *
              (b[i + 2] as number) *
              ((c[i + 2] as number) + (d[i + 2] as number));
            const r3 =
              (a[i + 3] as number) *
              (b[i + 3] as number) *
              ((c[i + 3] as number) + (d[i + 3] as number));
            out[i] = r0;
            out[i + 1] = r1;
            out[i + 2] = r2;
            out[i + 3] = r3;
            if (!(r0 && r1 && r2 && r3) || r0 - r0 + (r1 - r1) + (r2 - r2) + (r3 - r3) !== 0) {
              ok = false;
              break;
            }
          }
          if (ok) {
            for (; i < length; i++) {
              const r = (a[i] as number) * (b[i] as number) * ((c[i] as number) + (d[i] as number));
              out[i] = r;
              if (r === 0 || r - r !== 0) {
                ok = false;
                break;
              }
            }
          }
        }
        if (ok) {
          outVec.length = length;
          outVec.validity = null;
          return outVec;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    }
    const lVec = this.#leftMul.evaluateOperands(length, v0, v1, rows);
    const rVec = this.#rightAddSub.evaluateOperands(length, v2, v3, rows);
    return this.evaluateOperands(length, lVec, rVec, rows);
  }
}

/** Compiles `left op right` for operands already cast to `type` (lowering inserts the casts), or,
 * for a double precision result, a real operand (float48pl, float84pl: read as its exact double). */
export function compileArithmetic(
  op: ArithOp,
  type: PhysicalType,
  left: Compiled,
  right: Compiled,
  arena: OutputArena,
): Compiled {
  switch (type.kind) {
    case "int32":
      return new Int32Node(op, type, left, right, arena);
    case "int64":
      return new Int64Node(op, type, left, right, arena);
    case "float64":
      if (
        op === "mul" &&
        left instanceof FloatNode &&
        right instanceof FloatNode &&
        !left.isReal &&
        !right.isReal &&
        left.opCode === MUL &&
        (right.opCode === SUB || right.opCode === ADD) &&
        left.left.type.kind === "float64" &&
        left.right.type.kind === "float64" &&
        right.left.type.kind === "float64" &&
        right.right.type.kind === "float64" &&
        right.left.infallible === true &&
        right.right.infallible === true
      ) {
        return new FusedFloatMulAddSubNode(type, left, right, arena);
      }
      return new FloatNode(op, type, left, right, arena);
    case "float32":
      return new FloatNode(op, type, left, right, arena);
    case "decimal":
      return op === "div" || op === "mod"
        ? new DecimalDivNode(op, type, left, right, arena)
        : new DecimalNode(op, type, left, right, arena);
    default:
      throw new UnsupportedPlanError(`${op} over ${type.kind}`);
  }
}
