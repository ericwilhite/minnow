/**
 * Cast kernels between numeric and temporal types, plus temporal output functions.
 *
 * PostgreSQL's rules:
 * - Integer narrowing checks the range (22003 `smallint/integer out of range`).
 * - float → integer rounds half to even (`rint`) and checks the range; float8 → float4 errors when
 *   the value overflows float4 (22003 `value out of range: overflow`).
 * - numeric → integer rounds half away from zero; numeric → float is correctly rounded.
 * - float → numeric goes through 15 significant digits (`%.15g`, PostgreSQL's float8_numeric).
 * - numeric → NUMERIC(p, s) rounds half away from zero to scale s and refuses values with more
 *   than p − s integer digits (22003 `numeric field overflow`); NaN stays NaN; ±Infinity fails
 *   for a typmod with a precision.
 * - date → timestamp is midnight; timestamp → date floors to the day; infinities map to
 *   infinities. timestamp ↔ timestamptz keeps the stored µs (session time zone UTC, D1).
 */
import { numericTypmodError } from "../../../numeric-input.js";
import type { PhysicalType } from "../../types.js";
import {
  INT16_MAX,
  INT16_MIN,
  INT32_MAX,
  INT32_MIN,
  INT64_MAX,
  INT64_MIN,
  MICROS_PER_DAY,
  applyDecimalTypmod,
  decimalToFloat,
  safeDecimalToFloat,
  floatToDecimal,
  roundDecimalCoefficient as roundCoefficient,
  samePhysicalType,
} from "../../types.js";
import { sqlTypeOf } from "../../ir/functions.js";
import {
  DATE_NEG_INFINITY,
  DATE_POS_INFINITY,
  TIMESTAMP_NEG_INFINITY,
  TIMESTAMP_POS_INFINITY,
} from "../../temporal.js";
import { MAX_SAFE } from "../../vector/int64.js";
import type { Batch, FlatVector, Int64Values, Selection, Vector } from "../../vector/vector.js";
import {
  CannotConvertError,
  DatetimeOverflowError,
  ExecutionError,
  NumericOutOfRangeError,
  UnsupportedPlanError,
} from "../errors.js";
import { compileJson } from "./json.js";
import { compileArrayElementCast } from "./array.js";
import { compileBoolIntCast } from "./bool-cast.js";
import { compileTextOutput } from "./text-output.js";
import { compileTemporalText } from "./temporal-text.js";
import { compileTextInputCast, compileTimestampToTime } from "./text-input.js";
import { VarlenTextOut } from "./text.js";
import { castRefusal } from "./bindings.js";
import { EnumCast } from "./enum.js";
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "./numeric.js";
import {
  IDENTITY,
  isValidSlot,
  nullConstant,
  countIn,
  rowsIn,
  slotOf,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const MICROS_PER_DAY_BIG = BigInt(MICROS_PER_DAY);
const FLOAT4_MAX = 3.4028234663852886e38;

/** Round half to even (C's rint in the default rounding mode). */
function rint(x: number): number {
  const r = Math.round(x);
  return r - x === 0.5 && r % 2 !== 0 ? r - 1 : r;
}

type Reader = (row: number) => number | bigint;

/** One output slot writer per target layout; rows are written only when valid. */
abstract class CastNode implements Compiled {
  /** Made on first use: a bound parameter compiles a cast per value and is rarely NULL. */
  #null: Vector | null = null;
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
  ) {}
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.input.evaluate(batch, rows);
    if (value.form === "constant" && !validAt(value.value.validity, 0)) {
      const empty = (this.#null ??= nullConstant(this.type));
      (empty as { length: number }).length = batch.length;
      return empty;
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    return this.cast(value, active, count, batch.length);
  }
  abstract cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector;
}

function validityOf(value: Vector): Uint32Array | null {
  return value.form === "constant" ? null : value.validity;
}

function isValidRow(value: Vector, row: number): boolean {
  return value.form === "constant"
    ? validAt(value.value.validity, 0)
    : validAt(value.validity, row);
}

/**
 * The values of a flat or constant number-like vector (bool, int32, float, safe int64) and their
 * stride, or null (dictionaries, BigInt64Array, decimals): the casts' branch-free fast path.
 */
function numberArray(value: Vector): [ArrayLike<number>, number] | null {
  if (value.form === "dictionary") return null;
  const flat = value.form === "flat" ? value : value.value;
  const stride = value.form === "flat" ? 1 : 0;
  const data = flat.data;
  if (
    data.layout === "bool" ||
    data.layout === "i32" ||
    data.layout === "f32" ||
    data.layout === "f64"
  )
    return [data.values, stride];
  if (data.layout === "int64" && data.values.repr === "safe") return [data.values.values, stride];
  return null;
}

/** Reads row `row` of a numeric-layout vector as a JS number or bigint (exact). */
function readerOf(value: Vector): Reader {
  return (row) => {
    const [flat, slot] = slotOf(value, row);
    const data = flat.data;
    switch (data.layout) {
      case "bool":
      case "i32":
      case "f32":
      case "f64":
        return data.values[slot] ?? 0;
      case "int64":
        return data.values.repr === "safe"
          ? (data.values.values[slot] ?? 0)
          : (data.values.values[slot] ?? 0n);
      default:
        throw new TypeError(`no numeric reader for ${data.layout}`);
    }
  };
}

class ToInt32 extends CastNode {
  readonly #out: FlatVector;
  readonly #min: number;
  readonly #max: number;
  readonly #message: string;
  constructor(type: PhysicalType, input: Compiled, arena: OutputArena) {
    super(type, input);
    this.#out = arena.flat(type).vector;
    const small = type.kind === "int32" && type.bits === 16;
    this.#min = small ? INT16_MIN : INT32_MIN;
    this.#max = small ? INT16_MAX : INT32_MAX;
    this.#message = small ? "smallint out of range" : "integer out of range";
  }
  cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector {
    const out = (this.#out.data as { values: Int32Array }).values;
    const from = this.input.type.kind;
    const [flat] = slotOf(value, 0);
    const read = flat.data.layout === "decimal" ? null : readerOf(value);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!isValidRow(value, i)) continue;
      let v: number;
      if (read === null) {
        const [f, slot] = slotOf(value, i);
        const d = f.data as DecimalData;
        if (specialAt(d, slot) !== 0)
          throw new CannotConvertError(
            specialAt(d, slot),
            this.#message.split(" ")[0] ?? "integer",
          );
        const scale = scaleAt(d, slot);
        const c = coefficientAt(d, slot);
        const rounded = scale === 0 ? c : roundCoefficient(c, scale, 0);
        if (rounded < BigInt(this.#min) || rounded > BigInt(this.#max))
          throw new NumericOutOfRangeError(this.#message);
        v = Number(rounded);
      } else {
        const raw = read(i);
        if (typeof raw === "bigint") {
          if (raw < BigInt(this.#min) || raw > BigInt(this.#max))
            throw new NumericOutOfRangeError(this.#message);
          v = Number(raw);
        } else {
          v = from === "float64" || from === "float32" ? rint(raw) : raw;
          if (!(v >= this.#min && v <= this.#max)) throw new NumericOutOfRangeError(this.#message);
        }
      }
      out[i] = v;
    }
    this.#out.length = length;
    this.#out.validity = validityOf(value);
    return this.#out;
  }
}

class ToInt64 extends CastNode {
  readonly #safe: FlatVector;
  readonly #wide: FlatVector;
  constructor(type: PhysicalType, input: Compiled, arena: OutputArena) {
    super(type, input);
    this.#safe = arena.flat(type).vector;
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
  cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector {
    const from = this.input.type;
    // int32 → int64 and safe int64 inputs stay safe without a per-row check.
    const safe = ((this.#safe.data as { values: Int64Values }).values as { values: Float64Array })
      .values;
    const wide = ((this.#wide.data as { values: Int64Values }).values as { values: BigInt64Array })
      .values;
    if (from.kind === "int32" || (from.kind === "int64" && numberArray(value) !== null)) {
      const fast = numberArray(value);
      if (fast !== null) {
        const [x, stride] = fast;
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          safe[i] = x[i * stride] ?? 0;
        }
        this.#safe.length = length;
        this.#safe.validity = validityOf(value);
        return this.#safe;
      }
    }
    const read = from.kind === "decimal" ? null : readerOf(value);
    let useWide = false;
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!isValidRow(value, i)) continue;
      let v: number | bigint;
      if (read === null) {
        const [f, slot] = slotOf(value, i);
        const d = f.data as DecimalData;
        if (specialAt(d, slot) !== 0) throw new CannotConvertError(specialAt(d, slot), "bigint");
        const scale = scaleAt(d, slot);
        const c = coefficientAt(d, slot);
        v = scale === 0 ? c : roundCoefficient(c, scale, 0);
      } else {
        const raw = read(i);
        if (typeof raw === "bigint") v = raw;
        else if (from.kind === "float64" || from.kind === "float32") {
          const r = rint(raw);
          if (!(r >= -9223372036854775808 && r < 9223372036854775808))
            throw new NumericOutOfRangeError("bigint out of range");
          v = Number.isSafeInteger(r) ? r : BigInt(r);
        } else v = raw;
      }
      if (typeof v === "bigint") {
        if (v > INT64_MAX || v < INT64_MIN) throw new NumericOutOfRangeError("bigint out of range");
        if (v >= -BigInt(MAX_SAFE) && v <= BigInt(MAX_SAFE)) {
          safe[i] = Number(v);
          wide[i] = v;
        } else {
          useWide = true;
          wide[i] = v;
        }
      } else {
        safe[i] = v + 0;
        wide[i] = BigInt(v);
      }
    }
    const out = useWide ? this.#wide : this.#safe;
    out.length = length;
    out.validity = validityOf(value);
    return out;
  }
}

class ToFloat extends CastNode {
  readonly #out: FlatVector;
  constructor(type: PhysicalType, input: Compiled, arena: OutputArena) {
    super(type, input);
    this.#out = arena.flat(type).vector;
  }
  cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector {
    const out = (this.#out.data as { values: Float64Array | Float32Array }).values;
    const real = this.type.kind === "float32";
    const fast = numberArray(value);
    if (fast !== null && (!real || this.input.type.kind === "float32")) {
      // int32, safe int64 and float32 widen exactly (or within PostgreSQL's float8 rounding).
      const [x, stride] = fast;
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        out[i] = x[i * stride] ?? 0;
      }
      this.#out.length = length;
      this.#out.validity = validityOf(value);
      return this.#out;
    }
    const decimal = this.input.type.kind === "decimal";
    const read = decimal ? null : readerOf(value);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!isValidRow(value, i)) continue;
      let v: number;
      if (read === null) {
        const [f, slot] = slotOf(value, i);
        const d = f.data as DecimalData;
        const special = specialAt(d, slot);
        if (special !== 0) v = special === 1 ? NaN : special === 2 ? Infinity : -Infinity;
        else {
          // PostgreSQL parses the numeric's text as a float: a finite value past the float range
          // is an overflow, a nonzero one that rounds to zero an underflow (22003).
          const coefficients = d.coefficients;
          let zero: boolean;
          if (coefficients.repr === "safe") {
            // Safe tier: no BigInt or decimal text (Clinger's exact fast path when it applies).
            const c = coefficients.values[slot] ?? 0;
            zero = c === 0;
            v = safeDecimalToFloat(c, scaleAt(d, slot));
          } else {
            const c = coefficientAt(d, slot);
            zero = c === 0n;
            v = decimalToFloat(c, scaleAt(d, slot));
          }
          const rounded = real ? Math.fround(v) : v;
          if (!Number.isFinite(rounded))
            throw new NumericOutOfRangeError("value out of range: overflow");
          if (rounded === 0 && !zero)
            throw new NumericOutOfRangeError("value out of range: underflow");
        }
      } else {
        const raw = read(i);
        v = typeof raw === "bigint" ? Number(raw) : raw;
      }
      if (real) {
        if (Number.isFinite(v) && Math.abs(v) > FLOAT4_MAX && Math.abs(Math.fround(v)) === Infinity)
          throw new NumericOutOfRangeError("value out of range: overflow");
        const r = Math.fround(v);
        if (r === 0 && v !== 0 && Number.isFinite(v))
          throw new NumericOutOfRangeError("value out of range: underflow");
        out[i] = r;
      } else out[i] = v;
    }
    this.#out.length = length;
    this.#out.validity = validityOf(value);
    return this.#out;
  }
}

/** 10^k for k ≤ 22, each exact in a double. */
const POW10 = Array.from({ length: 23 }, (_, k) => 10 ** k);
const MAX_SAFE_BIG = BigInt(MAX_SAFE);
const FLOAT_DEC_OUT = { coefficient: 0, scale: 0 };

/**
 * Exact zero-BigInt path for `floatToDecimal(x, significant)` when the formatted mantissa fits in
 * safe integers and `0 <= scale <= 300`. Matches PostgreSQL's 15/6 significant-digit rounding and
 * binary tie-to-even adjustment bit-for-bit; returns false to delegate extreme exponents to
 * `floatToDecimal`.
 */
function floatToSafeDecimal(x: number, significant: number): boolean {
  const magnitude = x < 0 ? -x : x;
  if (magnitude === 0) {
    FLOAT_DEC_OUT.coefficient = 0;
    FLOAT_DEC_OUT.scale = 0;
    return true;
  }
  if (significant === 15) {
    // Exact integer below 10^15: always represents itself at 15 significant digits with scale 0.
    if (magnitude < 1e15 && Math.trunc(magnitude) === magnitude) {
      FLOAT_DEC_OUT.coefficient = x < 0 ? -magnitude : magnitude;
      FLOAT_DEC_OUT.scale = 0;
      return true;
    }
    // Exact 1–4 decimal-place fast path: for any rational r = k / 10^d with 1e-4 <= r < 1e12,
    // 10^d and k are exact in f64, so q = k / 10^d satisfies |q - r| <= 0.5 ULP(q) <= 1.12e-16 * r.
    // The 15-significant-digit rounding cell half-width at exponent e = floor(log10(magnitude)) is
    // 0.5 * 10^(e - 14), so |magnitude - q| <= 0.45 * 10^(e - 14) - 1.5e-16 * magnitude proves
    // magnitude lies strictly inside r's 15-digit rounding cell (far from any tie boundary).
    if (magnitude >= 1e-4 && magnitude < 1e12) {
      let ulp15: number;
      if (magnitude >= 1e4) {
        if (magnitude >= 1e8) {
          ulp15 =
            magnitude >= 1e10 ? (magnitude >= 1e11 ? 1e-3 : 1e-4) : magnitude >= 1e9 ? 1e-5 : 1e-6;
        } else {
          ulp15 =
            magnitude >= 1e6 ? (magnitude >= 1e7 ? 1e-7 : 1e-8) : magnitude >= 1e5 ? 1e-9 : 1e-10;
        }
      } else {
        if (magnitude >= 1) {
          ulp15 =
            magnitude >= 1e2 ? (magnitude >= 1e3 ? 1e-11 : 1e-12) : magnitude >= 10 ? 1e-13 : 1e-14;
        } else {
          ulp15 =
            magnitude >= 1e-2
              ? magnitude >= 1e-1
                ? 1e-15
                : 1e-16
              : magnitude >= 1e-3
                ? 1e-17
                : 1e-18;
        }
      }
      const margin = 0.45 * ulp15 - 1.5e-16 * magnitude;
      if (margin > 0) {
        const k2 = Math.round(magnitude * 100);
        if (Math.abs(magnitude - k2 / 100) <= margin) {
          let coeff = k2;
          let scale = 2;
          if (coeff % 10 === 0) {
            coeff /= 10;
            scale = 1;
            if (coeff % 10 === 0) {
              coeff /= 10;
              scale = 0;
            }
          }
          FLOAT_DEC_OUT.coefficient = x < 0 ? -coeff : coeff;
          FLOAT_DEC_OUT.scale = scale;
          return true;
        }
        if (magnitude < 1e10) {
          const k4 = Math.round(magnitude * 10_000);
          if (Math.abs(magnitude - k4 / 10_000) <= margin) {
            let coeff = k4;
            let scale = 4;
            while (scale > 0 && coeff % 10 === 0) {
              coeff /= 10;
              scale--;
            }
            FLOAT_DEC_OUT.coefficient = x < 0 ? -coeff : coeff;
            FLOAT_DEC_OUT.scale = scale;
            return true;
          }
        }
      }
    }
  }
  const text = magnitude.toPrecision(significant);
  const len = text.length;
  let coeff = 0;
  let fracLen = 0;
  let seenDot = false;
  let exp = 0;
  let i = 0;
  for (; i < len; i++) {
    const ch = text.charCodeAt(i);
    if (ch >= 48 && ch <= 57) {
      coeff = coeff * 10 + (ch - 48);
      if (seenDot) fracLen++;
    } else if (ch === 46) {
      seenDot = true;
    } else if (ch === 101 || ch === 69) {
      i++;
      let negExp = false;
      if (i < len) {
        const sign = text.charCodeAt(i);
        if (sign === 45) {
          negExp = true;
          i++;
        } else if (sign === 43) {
          i++;
        }
      }
      for (; i < len; i++) exp = exp * 10 + (text.charCodeAt(i) - 48);
      if (negExp) exp = -exp;
      break;
    } else {
      return false;
    }
  }
  let scale = fracLen - exp;
  if (scale < 0 || scale > 300 || !Number.isSafeInteger(coeff)) return false;
  if (coeff % 2 !== 0) {
    let u = 2 * coeff - 1;
    let divisible = true;
    for (let p = 0; p < scale; p++) {
      if (u % 5 !== 0) {
        divisible = false;
        break;
      }
      u /= 5;
    }
    if (divisible && u * 2 ** -(scale + 1) === magnitude) coeff--;
  }
  while (scale > 0 && coeff % 10 === 0) {
    coeff /= 10;
    scale--;
  }
  FLOAT_DEC_OUT.coefficient = x < 0 ? -coeff : coeff;
  FLOAT_DEC_OUT.scale = scale;
  return true;
}

class ToDecimal extends CastNode {
  /** Results by tier and specials: safe, safe + specials, wide, wide + specials. */
  readonly #outputs: Array<FlatVector | undefined> = [undefined, undefined, undefined, undefined];
  readonly #capacity: number;
  // Buffers are charged at compile time and made on first use: a parameter binds through a
  // one-row cast per value, which mostly needs the safe tier alone.
  #scales: Uint16Array | null = null;
  #safe: Float64Array | null = null;
  #wide: bigint[] | null = null;
  /** An evaluation wrote wide coefficients: the next one clears them, so a later safe batch
   * does not keep the earlier batch's BigInts alive. */
  #wideDirty = false;
  #specials: Uint8Array | null = null;
  readonly #precision: number | null;
  readonly #scale: number | null;
  /** 10^precision, exact as a double when precision ≤ 22 and far above 2^53 otherwise. */
  readonly #limit: number;
  #wideLimit: bigint | null = null;
  constructor(type: PhysicalType, input: Compiled, arena: OutputArena) {
    super(type, input);
    const capacity = arena.capacity;
    arena.take(2 * capacity + 8 * capacity + capacity + 32 * capacity);
    this.#capacity = capacity;
    this.#precision = type.kind === "decimal" ? type.precision : null;
    this.#scale = type.kind === "decimal" ? type.scale : null;
    this.#limit = this.#precision === null ? Infinity : 10 ** this.#precision;
  }
  #output(wide: boolean, special: boolean): FlatVector {
    const at = (wide ? 2 : 0) + (special ? 1 : 0);
    let out = this.#outputs[at];
    if (out === undefined) {
      // A declared scale (negative ones are stored at 0) makes the result uniform.
      const uniform = this.#scale === null ? null : Math.max(0, this.#scale);
      const coefficients = wide
        ? ({ repr: "wide", values: this.#wide ?? [] } as const)
        : ({ repr: "safe", values: this.#safe ?? new Float64Array(0) } as const);
      out = {
        form: "flat",
        type: this.type,
        length: 0,
        validity: null,
        data: {
          layout: "decimal",
          scale: uniform,
          scales: uniform === null ? this.#scales : null,
          coefficients,
          specials: special ? this.#specials : null,
        },
      };
      this.#outputs[at] = out;
    }
    return out;
  }
  /**
   * The typmod applied to the integer `c` (|c| ≤ 2^53 − 1) at scale `s`, in doubles: the
   * coefficient at the stored scale, or NaN when an intermediate would leave the exact integers
   * (the caller then takes the BigInt path). Every step is exact: `%` is exact, `c − r` is a
   * multiple of 10^k whose quotient is a safe integer, and a product that is not a safe integer
   * is refused rather than rounded.
   */
  #typmodNumber(c: number, s: number): number {
    const target = this.#scale;
    if (target !== null) {
      if (s > target) {
        // Half away from zero (numeric.c round_var), as roundCoefficient.
        const d = POW10[s - target];
        if (d === undefined)
          c = 0; // 10^23 > 2 × 2^53 > 2|c|: rounds to zero
        else {
          const r = c % d;
          const q = (c - r) / d;
          c = 2 * Math.abs(r) >= d ? q + (c < 0 ? -1 : 1) : q;
        }
      } else if (s < target) {
        c *= POW10[target - s] ?? Infinity;
        if (!Number.isSafeInteger(c)) return NaN;
      }
    }
    if (Math.abs(c) >= this.#limit) throw new NumericOutOfRangeError("numeric field overflow");
    if (target !== null && target < 0) {
      c *= POW10[-target] ?? Infinity;
      if (!Number.isSafeInteger(c)) return NaN;
    }
    return c + 0; // never −0
  }
  /** `#typmodNumber` in BigInt, for coefficients and intermediates past 2^53. */
  #typmodBig(c: bigint, s: number): bigint {
    if (this.#precision !== null) this.#wideLimit ??= 10n ** BigInt(this.#precision);
    const coefficient = applyDecimalTypmod(c, s, this.#scale, this.#wideLimit);
    if (coefficient === null) throw new NumericOutOfRangeError("numeric field overflow");
    return coefficient;
  }
  override evaluate(batch: Batch, rows: Selection | null): Vector {
    // Before the base class can answer a NULL constant without calling `cast`.
    if (this.#wideDirty) {
      this.#wide?.fill(0n);
      this.#wideDirty = false;
    }
    return super.evaluate(batch, rows);
  }
  cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector {
    const from = this.input.type.kind;
    const target = this.#scale;
    const capacity = this.#capacity;
    const scales = target === null ? (this.#scales ??= new Uint16Array(capacity)) : null;
    const safe = (this.#safe ??= new Float64Array(capacity));
    let specials = this.#specials;
    if (specials !== null) for (let k = 0; k < count; k++) specials[rows[k] ?? 0] = 0;
    // Written only once a row of this batch is past the safe tier.
    let wide: bigint[] | null = null;
    let anySpecial = false;
    if (
      from === "float64" &&
      this.#precision === null &&
      target === null &&
      value.form === "flat" &&
      value.data.layout === "f64" &&
      value.validity === null &&
      scales !== null
    ) {
      const f64 = value.data.values;
      const dense = rows === IDENTITY;
      for (let k = 0; k < count; k++) {
        const i = dense ? k : (rows[k] ?? 0);
        const x = f64[i] ?? 0;
        if (x === x && x !== Infinity && x !== -Infinity && floatToSafeDecimal(x, 15)) {
          safe[i] = FLOAT_DEC_OUT.coefficient;
          scales[i] = FLOAT_DEC_OUT.scale;
          if (wide !== null) wide[i] = BigInt(FLOAT_DEC_OUT.coefficient);
          continue;
        }
        let special = 0;
        if (x !== x) special = 1;
        else if (x === Infinity) special = 2;
        else if (x === -Infinity) special = 3;
        if (special !== 0) {
          specials ??= this.#specials = new Uint8Array(capacity);
          specials[i] = special;
          anySpecial = true;
          scales[i] = 0;
          safe[i] = 0;
          if (wide !== null) wide[i] = 0n;
          continue;
        }
        const { coefficient: big, scale: s } = floatToDecimal(x, 15);
        scales[i] = s;
        if (big >= -MAX_SAFE_BIG && big <= MAX_SAFE_BIG) {
          const n = Number(big);
          safe[i] = n;
          if (wide !== null) wide[i] = big;
          continue;
        }
        if (wide === null) {
          wide = this.#wide ??= new Array<bigint>(capacity).fill(0n);
          this.#wideDirty = true;
          for (let j = 0; j < k; j++) {
            const at = dense ? j : (rows[j] ?? 0);
            wide[at] = BigInt(safe[at] ?? 0);
          }
        }
        wide[i] = big;
      }
      const out = this.#output(wide !== null, anySpecial);
      out.length = length;
      out.validity = null;
      return out;
    }
    const read = from === "decimal" ? null : readerOf(value);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!isValidRow(value, i)) continue;
      // The input as an integer coefficient at scale `s`: a double when it is a safe integer
      // (`big` null), otherwise a BigInt.
      let n = 0;
      let big: bigint | null = null;
      let s = 0;
      let special = 0;
      if (read === null) {
        const [f, slot] = slotOf(value, i);
        const d = f.data as DecimalData;
        special = specialAt(d, slot);
        s = scaleAt(d, slot);
        if (special === 0) {
          const coefficients = d.coefficients;
          if (coefficients.repr === "safe") n = coefficients.values[slot] ?? 0;
          else big = coefficientAt(d, slot);
        }
      } else {
        const raw = read(i);
        if (from === "float64" || from === "float32") {
          const x = raw as number;
          if (x !== x) special = 1;
          else if (x === Infinity) special = 2;
          else if (x === -Infinity) special = 3;
          else if (floatToSafeDecimal(x, from === "float32" ? 6 : 15)) {
            n = FLOAT_DEC_OUT.coefficient;
            s = FLOAT_DEC_OUT.scale;
          }
          // PostgreSQL: float8 → numeric through 15 significant digits, float4 through 6.
          else ({ coefficient: big, scale: s } = floatToDecimal(x, from === "float32" ? 6 : 15));
        } else if (typeof raw === "bigint") big = raw;
        else n = raw;
      }
      if (special !== 0) {
        if (special !== 1 && this.#precision !== null)
          throw new NumericOutOfRangeError("numeric field overflow");
        specials ??= this.#specials = new Uint8Array(capacity);
        specials[i] = special;
        anySpecial = true;
        if (scales !== null) scales[i] = 0;
        safe[i] = 0;
        if (wide !== null) wide[i] = 0n;
        continue;
      }
      if (big !== null && big >= -MAX_SAFE_BIG && big <= MAX_SAFE_BIG) {
        n = Number(big);
        big = null;
      }
      const c = big === null ? this.#typmodNumber(n, s) : NaN;
      if (scales !== null) scales[i] = s;
      if (c === c) {
        safe[i] = c;
        if (wide !== null) wide[i] = BigInt(c);
        continue;
      }
      const exact = this.#typmodBig(big ?? BigInt(n), s);
      if (exact >= -MAX_SAFE_BIG && exact <= MAX_SAFE_BIG) {
        safe[i] = Number(exact);
        if (wide !== null) wide[i] = exact;
        continue;
      }
      if (wide === null) {
        // The first row past the safe tier: the batch's earlier rows move to the wide tier too.
        wide = this.#wide ??= new Array<bigint>(capacity).fill(0n);
        this.#wideDirty = true;
        for (let j = 0; j < k; j++) {
          const at = rows[j] ?? 0;
          wide[at] = BigInt(safe[at] ?? 0);
        }
      }
      wide[i] = exact;
    }
    const out = this.#output(wide !== null, anySpecial);
    out.length = length;
    out.validity = validityOf(value);
    return out;
  }
}

/**
 * The days (since 2000-01-01) whose midnight is a finite TIMESTAMP: 4714-11-24 BC through
 * 294276-12-31 (PostgreSQL's date2timestamp: later dates are 22008, verified in PGlite). The same
 * bounds hold for TIMESTAMPTZ under the UTC session zone.
 */
const TIMESTAMP_FIRST_DAY = -2_451_545;
const TIMESTAMP_LAST_DAY = 106_751_982;

class DateToTimestamp extends CastNode {
  readonly #out: FlatVector;
  readonly #constSafe: FlatVector;
  readonly #constBig: FlatVector;
  constructor(type: PhysicalType, input: Compiled, arena: OutputArena) {
    super(type, input);
    arena.take(8 * arena.capacity);
    this.#out = {
      form: "flat",
      type,
      length: 0,
      validity: null,
      data: {
        layout: "int64",
        values: { repr: "int64", values: new BigInt64Array(arena.capacity) },
      },
    };
    this.#constSafe = {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: { layout: "int64", values: { repr: "safe", values: new Float64Array(1) } },
    };
    this.#constBig = {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: { layout: "int64", values: { repr: "int64", values: new BigInt64Array(1) } },
    };
  }
  cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector {
    if (value.form === "constant" && count > 0) {
      const days = value.value.data.layout === "i32" ? (value.value.data.values[0] ?? 0) : 0;
      let micros: bigint;
      if (days === DATE_POS_INFINITY) micros = TIMESTAMP_POS_INFINITY;
      else if (days === DATE_NEG_INFINITY) micros = TIMESTAMP_NEG_INFINITY;
      else if (days < TIMESTAMP_FIRST_DAY || days > TIMESTAMP_LAST_DAY)
        throw new DatetimeOverflowError("date out of range for timestamp");
      else micros = BigInt(days) * MICROS_PER_DAY_BIG;
      const asNum = Number(micros);
      if (Number.isSafeInteger(asNum) && BigInt(asNum) === micros) {
        (this.#constSafe.data as { values: { values: Float64Array } }).values.values[0] = asNum;
        return { form: "constant", type: this.type, length, value: this.#constSafe };
      }
      (this.#constBig.data as { values: { values: BigInt64Array } }).values.values[0] = micros;
      return { form: "constant", type: this.type, length, value: this.#constBig };
    }
    const out = ((this.#out.data as { values: Int64Values }).values as { values: BigInt64Array })
      .values;
    const read = readerOf(value);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!isValidRow(value, i)) continue;
      const days = read(i) as number;
      if (days === DATE_POS_INFINITY) out[i] = TIMESTAMP_POS_INFINITY;
      else if (days === DATE_NEG_INFINITY) out[i] = TIMESTAMP_NEG_INFINITY;
      else if (days < TIMESTAMP_FIRST_DAY || days > TIMESTAMP_LAST_DAY)
        throw new DatetimeOverflowError("date out of range for timestamp");
      else out[i] = BigInt(days) * MICROS_PER_DAY_BIG;
    }
    this.#out.length = length;
    this.#out.validity = validityOf(value);
    return this.#out;
  }
}

class TimestampToDate extends CastNode {
  readonly #out: FlatVector;
  constructor(type: PhysicalType, input: Compiled, arena: OutputArena) {
    super(type, input);
    this.#out = arena.flat(type).vector;
  }
  cast(value: Vector, rows: Uint16Array, count: number, length: number): Vector {
    const out = (this.#out.data as { values: Int32Array }).values;
    const read = readerOf(value);
    for (let k = 0; k < count; k++) {
      const i = rows[k] ?? 0;
      if (!isValidRow(value, i)) continue;
      const raw = read(i);
      const micros = typeof raw === "bigint" ? raw : BigInt(raw);
      if (micros === TIMESTAMP_POS_INFINITY) out[i] = DATE_POS_INFINITY;
      else if (micros === TIMESTAMP_NEG_INFINITY) out[i] = DATE_NEG_INFINITY;
      else {
        let days = micros / MICROS_PER_DAY_BIG;
        if (micros < 0n && days * MICROS_PER_DAY_BIG !== micros) days -= 1n;
        out[i] = Number(days);
      }
    }
    this.#out.length = length;
    this.#out.validity = validityOf(value);
    return this.#out;
  }
}

/** Timestamp ↔ timestamptz and other same-layout retypings: the same values, a new type. */
class Retype implements Compiled {
  constructor(
    readonly type: PhysicalType,
    readonly input: Compiled,
  ) {}
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.input.evaluate(batch, rows);
    switch (value.form) {
      case "flat":
        return { ...value, type: this.type };
      case "constant":
        return { ...value, type: this.type, value: { ...value.value, type: this.type } };
      case "dictionary":
        return { ...value, type: this.type };
    }
  }
}

/** Enforces VARCHAR(n) / CHAR(n) code-point limits (truncation on explicit cast, 22001 on assignment). */
class BoundedTextCast implements Compiled {
  readonly #out: VarlenTextOut;
  readonly #maxLength: number;
  readonly #fixed: boolean;
  constructor(
    readonly type: Extract<PhysicalType, { kind: "text" }>,
    private readonly input: Compiled,
    private readonly assignment: boolean,
    arena: OutputArena,
  ) {
    this.#maxLength = type.maxLength ?? 0;
    this.#fixed = type.fixed === true;
    this.#out = new VarlenTextOut(type, arena);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const src = this.input.evaluate(batch, rows);
    const max = this.#maxLength;
    const assign = this.assignment;
    const fixed = this.#fixed;
    return this.#out.build(batch.length, rows, "cast", (row) => {
      if (!isValidSlot(src, row)) return null;
      const [flat, slot] = slotOf(src, row);
      if (flat.data.layout !== "varlen") throw new TypeError("BoundedTextCast expects varlen text");
      const start = flat.data.offsets[slot] ?? 0;
      const end = flat.data.offsets[slot + 1] ?? 0;
      const bytes = flat.data.bytes;
      const byteLen = end - start;
      // Fast path: UTF-8 byte length is always >= Unicode code point count.
      if (byteLen <= max) return bytes.subarray(start, end);
      let cp = 0;
      let cut = start;
      while (cut < end && cp < max) {
        const b = bytes[cut] ?? 0;
        cut += b < 0x80 ? 1 : b < 0xe0 ? 2 : b < 0xf0 ? 3 : 4;
        cp += 1;
      }
      if (cut >= end) return bytes.subarray(start, end);
      if (assign) {
        for (let i = cut; i < end; i++) {
          if (bytes[i] !== 32) {
            const label = fixed ? `character(${String(max)})` : `character varying(${String(max)})`;
            throw new ExecutionError(
              `value too long for type ${label}`,
              "MINNOW_STRING_LENGTH",
              "22001",
            );
          }
        }
      }
      return bytes.subarray(start, cut);
    });
  }
}

const NUMERIC = new Set(["int32", "int64", "float64", "float32", "decimal"]);

/**
 * The kernel for `CAST(input AS type)`: the pairs ir/functions.ts allows minus bindings.ts
 * `CAST_REFUSALS` (bindings.test.ts checks every pair). Assignment casts (`assignment = true`)
 * enforce PostgreSQL's 22001 length limit on bounded text types (trimming trailing ASCII spaces)
 * while explicit casts truncate to `maxLength` Unicode code points.
 */
export function compileCast(
  type: PhysicalType,
  input: Compiled,
  arena: OutputArena,
  assignment = false,
): Compiled {
  if (type.kind === "text" && type.maxLength !== undefined) {
    if (type.fixed === true)
      throw new UnsupportedPlanError("blank-padded CHAR(n) cast", { construct: "cast" });
    if (type.maxLength < 1)
      throw new ExecutionError(
        `length for type varchar must be at least 1`,
        "MINNOW_INVALID_TYPMOD",
        "22023",
      );
    const asText =
      input.type.kind === "text" ? input : compileCast({ kind: "text" }, input, arena, false);
    return new BoundedTextCast(type, asText, assignment, arena);
  }
  const from = input.type;
  // First: no refusal applies between numeric kinds, and a bound NUMERIC parameter compiles
  // one of these per value.
  if (type.kind === "decimal") {
    const error = numericTypmodError(type.precision, type.scale);
    if (error !== null) throw new ExecutionError(error, "MINNOW_INVALID_TYPMOD", "22023");
    if (NUMERIC.has(from.kind)) return new ToDecimal(type, input, arena);
  }
  const source = sqlTypeOf(from);
  const target = sqlTypeOf(type);
  if (type.kind === "enum" && from.kind === "text") return new EnumCast(type, input);
  if (type.kind === "text" && type.maxLength === undefined && from.kind === "enum")
    return new Retype(type, input);
  const refuse = (reason: string) =>
    new UnsupportedPlanError(
      `a cast from ${source ?? from.kind} to ${target ?? type.kind}: ${reason}`,
      { construct: "cast" },
    );
  if (source !== null && target !== null) {
    const refusal = castRefusal(source, target);
    if (refusal !== null) throw refuse(refusal);
  }
  if (type.kind === "json" && from.kind === "text")
    return compileJson(type, type.binary ? "validate_jsonb" : "validate_json", [input], arena);
  if (type.kind === "text" && type.maxLength === undefined && from.kind === "json")
    return from.binary
      ? compileJson(type, "validate_jsonb", [input], arena)
      : new Retype(type, input);
  if (
    type.kind === "text" &&
    (from.kind === "date" || from.kind === "timestamp" || from.kind === "interval")
  )
    return compileTemporalText(type, input, arena);
  if (type.kind === "text" && from.kind !== "text" && from.kind !== "enum")
    return compileTextOutput(type, input, arena);
  if (NUMERIC.has(from.kind) && NUMERIC.has(type.kind)) {
    switch (type.kind) {
      case "int32":
        if (from.kind === "int32" && from.bits === type.bits) return input;
        // Widening int2 → int4 keeps every value; the node must still carry the target type,
        // since calls bind their overload from their arguments' compiled types (R19).
        if (from.kind === "int32" && type.bits === 32) return new Retype(type, input);
        return new ToInt32(type, input, arena);
      case "int64":
        return from.kind === "int64" ? input : new ToInt64(type, input, arena);
      case "float64":
      case "float32":
        return from.kind === type.kind ? input : new ToFloat(type, input, arena);
    }
  }
  if (
    from.kind === "text" &&
    (type.kind === "bool" ||
      type.kind === "int32" ||
      type.kind === "int64" ||
      type.kind === "float32" ||
      type.kind === "float64" ||
      type.kind === "decimal" ||
      type.kind === "date" ||
      type.kind === "time" ||
      type.kind === "timestamp" ||
      type.kind === "interval" ||
      type.kind === "uuid")
  )
    return compileTextInputCast(type, input, arena);
  if (
    (from.kind === "bool" && type.kind === "int32") ||
    (from.kind === "int32" && type.kind === "bool")
  )
    return compileBoolIntCast(type, input, arena);
  if (from.kind === "date" && type.kind === "timestamp")
    return new DateToTimestamp(type, input, arena);
  if (from.kind === "timestamp" && type.kind === "date")
    return new TimestampToDate(type, input, arena);
  if (from.kind === "timestamp" && type.kind === "time")
    return compileTimestampToTime(type, input, arena);
  // Same stored value: the session time zone is UTC (types.ts), so zoned ↔ unzoned relabels.
  if (from.kind === "timestamp" && type.kind === "timestamp") return new Retype(type, input);
  if (type.kind === "text" && from.kind === "text") {
    return new Retype(type, input);
  }
  if (from.kind === "array" && type.kind === "array") {
    return samePhysicalType(from.element, type.element)
      ? input
      : compileArrayElementCast(type, input, arena);
  }
  if (
    from.kind === type.kind &&
    (from.kind === "bool" ||
      from.kind === "date" ||
      from.kind === "time" ||
      from.kind === "interval" ||
      from.kind === "uuid" ||
      from.kind === "bytes" ||
      samePhysicalType(from, type))
  )
    return input;
  throw refuse("no kernel");
}
