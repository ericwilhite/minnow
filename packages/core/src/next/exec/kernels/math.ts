/**
 * Mathematical scalar kernels matching PostgreSQL's semantics and SQLSTATEs:
 * - abs (int2, int4, int8, float4, float8, numeric)
 * - sign, floor, ceil (float8, numeric)
 * - round, trunc (float8; numeric 1-arg and 2-arg live in round.ts)
 * - sqrt, exp, ln, log (1-arg & 2-arg), log10, power (float8, numeric)
 * - pi, cbrt, div, width_bucket, degrees, radians, sin, cos, tan, asin, acos, atan, atan2
 * - gcd, lcm (int4, int8, numeric)
 */
import type { PhysicalType } from "../../types.js";
import {
  INT16_MIN,
  INT32_MAX,
  INT32_MIN,
  INT64_MAX,
  INT64_MIN,
  decimalToFloat,
} from "../../types.js";
import {
  numericExp,
  numericLn,
  numericLog10,
  numericLogBase,
  numericPower,
  numericSqrt,
  type DecimalResult,
  type NumericMathOutcome,
} from "../../../numeric-math.js";
import { MAX_SAFE } from "../../vector/int64.js";
import type { Batch, FlatVector, Int64Values, Selection, Vector } from "../../vector/vector.js";
import { bigintBytes } from "../../memory/governor.js";
import { DivisionByZeroError, ExecutionError, NumericOutOfRangeError } from "../errors.js";
import {
  bigAt,
  checkNumericRange,
  coefficientAt,
  scaleAt,
  specialAt,
  type DecimalData,
} from "./numeric.js";
import {
  countIn,
  flatOf,
  isValidSlot,
  rowsIn,
  slotIndex,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const SAFE_BIG = BigInt(MAX_SAFE);
const SCRATCH_BYTES = 256 * 1024;
const RADIANS_PER_DEGREE = 0.017453292519943295;

/** Round half to even (C's rint, PostgreSQL's float8 round). */
function rint(x: number): number {
  const r = Math.round(x);
  return r - x === 0.5 && r % 2 !== 0 ? r - 1 : r;
}

function invalidArg(message: string, state: "2201E" | "2201F" | "2201G" | "22023"): never {
  throw new ExecutionError(message, "MINNOW_INVALID_ARGUMENT", state);
}

const DEC_NAN: DecimalResult = { coefficient: 0n, scale: 0, special: 1 };
const DEC_POS_INF: DecimalResult = { coefficient: 0n, scale: 0, special: 2 };
const DEC_NEG_INF: DecimalResult = { coefficient: 0n, scale: 0, special: 3 };

function unwrapNumericMath(res: NumericMathOutcome): DecimalResult {
  if (res.ok) return res;
  if (res.sqlState === "22003") throw new NumericOutOfRangeError(res.message);
  if (res.sqlState === "22012") throw new DivisionByZeroError();
  throw new ExecutionError(res.message, "MINNOW_INVALID_ARGUMENT", res.sqlState);
}

function bigGcd(a: bigint, b: bigint): bigint {
  let x = a < 0n ? -a : a;
  let y = b < 0n ? -b : b;
  while (y !== 0n) {
    const t = x % y;
    x = y;
    y = t;
  }
  return x;
}

// --- Float64 math helpers (PostgreSQL float.c) -------------------------------------------

function evalFloatUnary(fn: string, x: number): number {
  switch (fn) {
    case "abs":
      return Math.abs(x);
    case "sign":
      if (x !== x) return NaN;
      return x > 0 ? 1 : x < 0 ? -1 : 0;
    case "floor":
      return Math.floor(x);
    case "ceil":
      return Math.ceil(x);
    case "round":
      return rint(x);
    case "trunc":
      return Math.trunc(x);
    case "sqrt":
      if (x < 0) invalidArg("cannot take square root of a negative number", "2201F");
      return Math.sqrt(x);
    case "cbrt":
      return Math.cbrt(x);
    case "exp": {
      if (x !== x) return NaN;
      if (x === Infinity) return Infinity;
      if (x === -Infinity) return 0;
      const r = Math.exp(x);
      if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
      if (r === 0) throw new NumericOutOfRangeError("value out of range: underflow");
      return r;
    }
    case "ln":
      if (x !== x) return NaN;
      if (x === 0) invalidArg("cannot take logarithm of zero", "2201E");
      if (x < 0) invalidArg("cannot take logarithm of a negative number", "2201E");
      return Math.log(x);
    case "log":
    case "log10":
      if (x !== x) return NaN;
      if (x === 0) invalidArg("cannot take logarithm of zero", "2201E");
      if (x < 0) invalidArg("cannot take logarithm of a negative number", "2201E");
      return Math.log10(x);
    case "degrees": {
      const r = x / RADIANS_PER_DEGREE;
      if (Number.isFinite(x)) {
        if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
        if (r === 0 && x !== 0) throw new NumericOutOfRangeError("value out of range: underflow");
      }
      return r;
    }
    case "radians": {
      const r = x * RADIANS_PER_DEGREE;
      if (Number.isFinite(x)) {
        if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
        if (r === 0 && x !== 0) throw new NumericOutOfRangeError("value out of range: underflow");
      }
      return r;
    }
    case "sin":
      if (x === Infinity || x === -Infinity)
        throw new NumericOutOfRangeError("input is out of range");
      return Math.sin(x);
    case "cos":
      if (x === Infinity || x === -Infinity)
        throw new NumericOutOfRangeError("input is out of range");
      return Math.cos(x);
    case "tan":
      if (x === Infinity || x === -Infinity)
        throw new NumericOutOfRangeError("input is out of range");
      return Math.tan(x);
    case "asin":
      if (x !== x) return NaN;
      if (x < -1 || x > 1) throw new NumericOutOfRangeError("input is out of range");
      return Math.asin(x);
    case "acos":
      if (x !== x) return NaN;
      if (x < -1 || x > 1) throw new NumericOutOfRangeError("input is out of range");
      return Math.acos(x);
    case "atan":
      return Math.atan(x);
    default:
      throw new TypeError(`Unknown unary float math function ${fn}`);
  }
}

function evalFloatBinary(fn: string, x: number, y: number): number {
  if (fn === "atan2") return Math.atan2(x, y);
  // power(float8, float8) — PostgreSQL dpow:
  if (x === 1 || y === 0) return 1;
  if (x !== x || y !== y) return NaN;
  if (x === -1 && !Number.isFinite(y)) return 1;
  if (x === 0 && y < 0) invalidArg("zero raised to a negative power is undefined", "2201F");
  if (x < 0 && Number.isFinite(y) && Math.trunc(y) !== y)
    invalidArg("a negative number raised to a non-integer power yields a complex result", "2201F");
  const r = Math.pow(x, y);
  if (Number.isFinite(x) && Number.isFinite(y)) {
    if (!Number.isFinite(r)) throw new NumericOutOfRangeError("value out of range: overflow");
    if (r === 0 && x !== 0) throw new NumericOutOfRangeError("value out of range: underflow");
  }
  return r;
}

// --- Kernels ------------------------------------------------------------------------------

class PiNode implements Compiled {
  readonly #out: FlatVector;
  constructor(
    readonly type: PhysicalType,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    (this.#out.data as { values: Float64Array }).values.fill(Math.PI);
  }
  evaluate(batch: Batch): Vector {
    this.#out.length = batch.length;
    this.#out.validity = null;
    return this.#out;
  }
}

class IntAbsNode implements Compiled {
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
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
    } else this.#wide = null;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const input = this.input.evaluate(batch, rows);
    const data = flatOf(input).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    if (this.type.kind === "int32" && data.layout === "i32") {
      const out = (this.#out.data as { values: Int32Array }).values;
      const min = this.type.bits === 16 ? INT16_MIN : INT32_MIN;
      const msg = this.type.bits === 16 ? "smallint out of range" : "integer out of range";
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(input, row)) continue;
        const v = data.values[slotIndex(input, row)] ?? 0;
        if (v === min) throw new NumericOutOfRangeError(msg);
        out[row] = v < 0 ? -v : v;
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      this.#out.length = batch.length;
      this.#out.validity = this.#validity;
      return this.#out;
    }
    if (this.type.kind === "int64" && data.layout === "int64" && this.#wide !== null) {
      const safe = ((this.#out.data as { values: Int64Values }).values as { values: Float64Array })
        .values;
      const wide = (
        (this.#wide.data as { values: Int64Values }).values as {
          values: BigInt64Array;
        }
      ).values;
      let useWide = false;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (!isValidSlot(input, row)) continue;
        const v = bigAt(data.values, slotIndex(input, row));
        if (v === INT64_MIN) throw new NumericOutOfRangeError("bigint out of range");
        const abs = v < 0n ? -v : v;
        if (abs <= SAFE_BIG) {
          safe[row] = Number(abs);
          wide[row] = abs;
        } else {
          useWide = true;
          wide[row] = abs;
        }
        this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      }
      const res = useWide ? this.#wide : this.#out;
      res.length = batch.length;
      res.validity = this.#validity;
      return res;
    }
    throw new TypeError("Invalid int abs layout");
  }
}

class FloatMathNode implements Compiled {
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
    const a = this.args[0]?.evaluate(batch, rows);
    const b = this.args[1]?.evaluate(batch, rows);
    if (a === undefined) throw new TypeError("Missing math operand");
    const ad = flatOf(a).data;
    const bd = b === undefined ? null : flatOf(b).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const out = (this.#out.data as { values: Float64Array | Float32Array }).values;
    const real = this.type.kind === "float32";
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(a, row) || (b !== undefined && !isValidSlot(b, row))) continue;
      const av = (ad as { values: Float64Array | Float32Array }).values[slotIndex(a, row)] ?? 0;
      const result =
        b !== undefined && bd !== null
          ? evalFloatBinary(
              this.fn,
              av,
              (bd as { values: Float64Array | Float32Array }).values[slotIndex(b, row)] ?? 0,
            )
          : evalFloatUnary(this.fn, av);
      out[row] = real ? Math.fround(result) : result;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

class NumericMathNode implements Compiled {
  readonly #safe: Float64Array;
  readonly #wide: bigint[];
  readonly #wideSlots: Uint8Array;
  readonly #scales: Uint16Array;
  readonly #specials: Uint8Array;
  readonly #validity: Uint32Array;
  readonly #outputs: readonly FlatVector[];
  #retained = 0;
  #wideDirty = false;
  constructor(
    readonly fn: string,
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    readonly arena: OutputArena,
  ) {
    const n = arena.capacity;
    arena.take(SCRATCH_BYTES + n * (8 + 32 + 1 + 2 + 1));
    this.#safe = new Float64Array(n);
    this.#wide = new Array<bigint>(n).fill(0n);
    this.#wideSlots = new Uint8Array(n);
    this.#scales = new Uint16Array(n);
    this.#specials = new Uint8Array(n);
    this.#validity = arena.validity();
    this.#outputs = [
      { repr: "safe", values: this.#safe } as const,
      { repr: "wide", values: this.#wide } as const,
    ].map((coefficients): FlatVector => ({
      form: "flat",
      type,
      length: 0,
      validity: this.#validity,
      data: {
        layout: "decimal",
        scale: null,
        scales: this.#scales,
        coefficients,
        specials: this.#specials,
      },
    }));
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const a = this.args[0]?.evaluate(batch, rows);
    const b = this.args[1]?.evaluate(batch, rows);
    if (a === undefined) throw new TypeError("Missing numeric math operand");
    const ad = flatOf(a).data as DecimalData;
    const bd = b === undefined ? null : (flatOf(b).data as DecimalData);
    if (this.#wideDirty) {
      this.#wide.fill(0n);
      this.#wideSlots.fill(0);
      this.#wideDirty = false;
    }
    if (this.#retained > 0) this.arena.give(this.#retained);
    this.#retained = 0;
    this.#validity.fill(0);
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    let anyWide = false;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      this.#safe[row] = 0;
      this.#scales[row] = 0;
      this.#specials[row] = 0;
      if (!isValidSlot(a, row) || (b !== undefined && !isValidSlot(b, row))) continue;
      const ai = slotIndex(a, row);
      const asp = specialAt(ad, ai);
      const as = asp === 0 ? scaleAt(ad, ai) : 0;
      const ac = asp === 0 ? coefficientAt(ad, ai) : 0n;
      let res: DecimalResult;
      if (b !== undefined && bd !== null) {
        const bi = slotIndex(b, row);
        const bsp = specialAt(bd, bi);
        const bs = bsp === 0 ? scaleAt(bd, bi) : 0;
        const bc = bsp === 0 ? coefficientAt(bd, bi) : 0n;
        res = this.#evalBinary(ac, as, asp, bc, bs, bsp);
      } else {
        res = this.#evalUnary(ac, as, asp);
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
      if (res.special !== 0) {
        this.#specials[row] = res.special;
        continue;
      }
      this.#scales[row] = res.scale;
      if (res.coefficient >= -SAFE_BIG && res.coefficient <= SAFE_BIG) {
        this.#safe[row] = Number(res.coefficient);
      } else {
        const bytes = bigintBytes(res.coefficient);
        this.arena.take(bytes);
        this.#retained += bytes;
        this.#wide[row] = res.coefficient;
        this.#wideSlots[row] = 1;
        anyWide = true;
      }
    }
    if (anyWide) {
      this.#wideDirty = true;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (
          this.#wideSlots[row] === 0 &&
          ((this.#validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0
        )
          this.#wide[row] = BigInt(this.#safe[row] ?? 0);
      }
    }
    const out = this.#outputs[anyWide ? 1 : 0];
    if (out === undefined) throw new TypeError("Missing numeric math output tier");
    out.length = batch.length;
    out.validity = this.#validity;
    return out;
  }
  #evalUnary(c: bigint, s: number, sp: number): DecimalResult {
    switch (this.fn) {
      case "abs":
        if (sp === 3) return DEC_POS_INF;
        if (sp !== 0) return { coefficient: 0n, scale: 0, special: sp };
        return { coefficient: c < 0n ? -c : c, scale: s, special: 0 };
      case "sign":
        if (sp === 1) return DEC_NAN;
        if (sp === 2) return { coefficient: 1n, scale: 0, special: 0 };
        if (sp === 3) return { coefficient: -1n, scale: 0, special: 0 };
        return { coefficient: c > 0n ? 1n : c < 0n ? -1n : 0n, scale: 0, special: 0 };
      case "floor":
      case "ceil": {
        if (sp !== 0) return { coefficient: 0n, scale: 0, special: sp };
        if (s === 0) return { coefficient: c, scale: 0, special: 0 };
        const d = 10n ** BigInt(s);
        const q = c / d;
        const r = c % d;
        const out = this.fn === "floor" ? (r < 0n ? q - 1n : q) : r > 0n ? q + 1n : q;
        checkNumericRange(out, 0);
        return { coefficient: out, scale: 0, special: 0 };
      }
      case "sqrt":
        return unwrapNumericMath(numericSqrt(c, s, sp));
      case "exp":
        return unwrapNumericMath(numericExp(c, s, sp));
      case "ln":
        return unwrapNumericMath(numericLn(c, s, sp));
      case "log":
      case "log10":
        return unwrapNumericMath(numericLog10(c, s, sp));
      default:
        throw new TypeError(`Unknown unary numeric math function ${this.fn}`);
    }
  }
  #evalBinary(
    ac: bigint,
    as: number,
    asp: number,
    bc: bigint,
    bs: number,
    bsp: number,
  ): DecimalResult {
    switch (this.fn) {
      case "log":
        return unwrapNumericMath(numericLogBase(ac, as, asp, bc, bs, bsp));
      case "power":
        return unwrapNumericMath(numericPower(ac, as, asp, bc, bs, bsp));
      case "int_div": {
        if (asp === 1 || bsp === 1) return DEC_NAN;
        if (bsp === 0 && bc === 0n) throw new DivisionByZeroError();
        if (asp !== 0 && bsp !== 0) return DEC_NAN;
        if (bsp !== 0) return { coefficient: 0n, scale: 0, special: 0 };
        if (asp !== 0) {
          const sameSign = (asp === 2) === bc > 0n;
          return sameSign ? DEC_POS_INF : DEC_NEG_INF;
        }
        const scale = Math.max(as, bs);
        const num = as < scale ? ac * 10n ** BigInt(scale - as) : ac;
        const den = bs < scale ? bc * 10n ** BigInt(scale - bs) : bc;
        const q = num / den;
        checkNumericRange(q, 0);
        return { coefficient: q, scale: 0, special: 0 };
      }
      case "gcd":
      case "lcm": {
        if (asp === 1 || bsp === 1) return DEC_NAN;
        if (asp !== 0 || bsp !== 0) invalidArg(`cannot compute ${this.fn} of infinity`, "22023");
        const scale = Math.max(as, bs);
        const a = as < scale ? ac * 10n ** BigInt(scale - as) : ac;
        const b = bs < scale ? bc * 10n ** BigInt(scale - bs) : bc;
        const g = bigGcd(a, b);
        if (this.fn === "gcd") {
          checkNumericRange(g, scale);
          return { coefficient: g, scale, special: 0 };
        }
        if (g === 0n) return { coefficient: 0n, scale, special: 0 };
        const absA = a < 0n ? -a : a;
        const absB = b < 0n ? -b : b;
        const l = (absA / g) * absB;
        checkNumericRange(l, 2 * scale);
        return { coefficient: l, scale: 2 * scale, special: 0 };
      }
      default:
        throw new TypeError(`Unknown binary numeric math function ${this.fn}`);
    }
  }
}

class IntGcdLcmNode implements Compiled {
  readonly #out: FlatVector;
  readonly #wide: FlatVector | null;
  readonly #validity: Uint32Array;
  constructor(
    readonly fn: "gcd" | "lcm",
    readonly type: PhysicalType,
    readonly left: Compiled,
    readonly right: Compiled,
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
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
    } else this.#wide = null;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const l = this.left.evaluate(batch, rows);
    const r = this.right.evaluate(batch, rows);
    const ld = flatOf(l).data;
    const rd = flatOf(r).data;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const is64 = this.type.kind === "int64";
    const max = is64 ? INT64_MAX : BigInt(INT32_MAX);
    const msg = is64 ? "bigint out of range" : "integer out of range";
    let useWide = false;
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (!isValidSlot(l, row) || !isValidSlot(r, row)) continue;
      const a =
        ld.layout === "int64"
          ? bigAt(ld.values, slotIndex(l, row))
          : BigInt((ld as { values: Int32Array }).values[slotIndex(l, row)] ?? 0);
      const b =
        rd.layout === "int64"
          ? bigAt(rd.values, slotIndex(r, row))
          : BigInt((rd as { values: Int32Array }).values[slotIndex(r, row)] ?? 0);
      const g = bigGcd(a, b);
      const res =
        this.fn === "gcd" ? g : g === 0n ? 0n : ((a < 0n ? -a : a) / g) * (b < 0n ? -b : b);
      if (res > max) throw new NumericOutOfRangeError(msg);
      if (is64 && this.#wide !== null) {
        const safe = (
          (this.#out.data as { values: Int64Values }).values as { values: Float64Array }
        ).values;
        const wide = (
          (this.#wide.data as { values: Int64Values }).values as { values: BigInt64Array }
        ).values;
        if (res <= SAFE_BIG) {
          safe[row] = Number(res);
          wide[row] = res;
        } else {
          useWide = true;
          wide[row] = res;
        }
      } else {
        (this.#out.data as { values: Int32Array }).values[row] = Number(res);
      }
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    const out = is64 && useWide && this.#wide !== null ? this.#wide : this.#out;
    out.length = batch.length;
    out.validity = this.#validity;
    return out;
  }
}

class WidthBucketNode implements Compiled {
  readonly #out: FlatVector;
  readonly #validity: Uint32Array;
  constructor(
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    const out = arena.flat(type);
    this.#out = out.vector;
    this.#validity = out.validity;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const [opC, lowC, highC, cntC] = this.args;
    if (!opC || !lowC || !highC || !cntC) throw new TypeError("WIDTH_BUCKET takes four arguments");
    const opV = opC.evaluate(batch, rows);
    const lowV = lowC.evaluate(batch, rows);
    const highV = highC.evaluate(batch, rows);
    const cntV = cntC.evaluate(batch, rows);
    const opD = flatOf(opV).data;
    const lowD = flatOf(lowV).data;
    const highD = flatOf(highV).data;
    const cntD = flatOf(cntV).data as { values: Int32Array };
    const out = (this.#out.data as { values: Int32Array }).values;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    this.#validity.fill(0);
    const isDecimal = opD.layout === "decimal";
    for (let k = 0; k < count; k++) {
      const row = active[k] ?? 0;
      if (
        !isValidSlot(opV, row) ||
        !isValidSlot(lowV, row) ||
        !isValidSlot(highV, row) ||
        !isValidSlot(cntV, row)
      )
        continue;
      const buckets = cntD.values[slotIndex(cntV, row)] ?? 0;
      if (buckets <= 0) invalidArg("count must be greater than zero", "2201G");
      let op: number, low: number, high: number;
      if (isDecimal) {
        const readDec = (d: DecimalData, idx: number): number => {
          const sp = specialAt(d, idx);
          if (sp === 1) return NaN;
          if (sp === 2) return Infinity;
          if (sp === 3) return -Infinity;
          return decimalToFloat(coefficientAt(d, idx), scaleAt(d, idx));
        };
        op = readDec(opD, slotIndex(opV, row));
        low = readDec(lowD as DecimalData, slotIndex(lowV, row));
        high = readDec(highD as DecimalData, slotIndex(highV, row));
      } else {
        op = (opD as { values: Float64Array }).values[slotIndex(opV, row)] ?? 0;
        low = (lowD as { values: Float64Array }).values[slotIndex(lowV, row)] ?? 0;
        high = (highD as { values: Float64Array }).values[slotIndex(highV, row)] ?? 0;
      }
      if (Number.isNaN(low) || Number.isNaN(high))
        invalidArg("lower and upper bounds cannot be NaN", "2201G");
      if (!Number.isFinite(low) || !Number.isFinite(high))
        invalidArg("lower and upper bounds must be finite", "2201G");
      if (low === high) invalidArg("lower bound cannot equal upper bound", "2201G");
      let bucket: number;
      if (Number.isNaN(op)) {
        bucket = buckets + 1;
      } else if (low < high) {
        if (op < low) bucket = 0;
        else if (op >= high) bucket = buckets + 1;
        else bucket = Math.floor(((op - low) / (high - low)) * buckets) + 1;
      } else {
        if (op > low) bucket = 0;
        else if (op <= high) bucket = buckets + 1;
        else bucket = Math.floor(((low - op) / (low - high)) * buckets) + 1;
      }
      if (bucket > INT32_MAX) throw new NumericOutOfRangeError("integer out of range");
      out[row] = bucket;
      this.#validity[row >>> 5] = (this.#validity[row >>> 5] ?? 0) | (1 << (row & 31));
    }
    this.#out.length = batch.length;
    this.#out.validity = this.#validity;
    return this.#out;
  }
}

export function compileMath(
  fn: string,
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  if (fn === "pi") return new PiNode(type, arena);
  if (fn === "width_bucket") return new WidthBucketNode(type, args, arena);
  if (fn === "abs" && (type.kind === "int32" || type.kind === "int64")) {
    const [arg] = args;
    if (arg === undefined) throw new TypeError("abs takes one argument");
    return new IntAbsNode(type, arg, arena);
  }
  if ((fn === "gcd" || fn === "lcm") && (type.kind === "int32" || type.kind === "int64")) {
    const [left, right] = args;
    if (left === undefined || right === undefined) throw new TypeError(`${fn} takes two arguments`);
    return new IntGcdLcmNode(fn, type, left, right, arena);
  }
  if (type.kind === "decimal") return new NumericMathNode(fn, type, args, arena);
  if (type.kind === "float64" || type.kind === "float32")
    return new FloatMathNode(fn, type, args, arena);
  throw new TypeError(`Unsupported math kernel ${fn} -> ${type.kind}`);
}
