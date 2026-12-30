/**
 * Three-valued logic: AND, OR, NOT, IS [NOT] NULL, IS [NOT] TRUE/FALSE, and `[NOT] IN (list)`.
 *
 * - AND/OR evaluate each argument only on the rows its predecessors left undecided (a row already
 *   false for AND, or true for OR, is not computed again), so `x <> 0 AND 10 / x > 1` never divides
 *   by zero. SQL leaves the order of evaluation open; this order is the one the executor promises.
 * - AND: false if any argument is false, else null if any is null, else true. OR: the dual.
 * - IN: true if the argument equals an item; else null if the argument or an item is null; else
 *   false. NOT IN is its negation (so it is null whenever IN is).
 */
import type { PhysicalType } from "../../types.js";
import { ByteSet } from "../../hash/byte-set.js";
import type {
  Batch,
  FlatVector,
  Selection,
  Validity,
  Vector,
  VectorData,
} from "../../vector/vector.js";
import { slotOrder } from "./compare.js";
import { constantIsNull } from "./numeric.js";
import { slotSpan, structuralOrder, type StructuralOrder } from "./structural-order.js";
import {
  nullConstant,
  countIn,
  rowsIn,
  setValidity,
  slotOf,
  validAt,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const BOOL: PhysicalType = { kind: "bool" };
const TRUE = 1;
const FALSE = 0;
const NULL = 2;

/** Truth of bool vector `vector` at row `row`: TRUE, FALSE or NULL. */
export function truthAt(vector: Vector, row: number): number {
  switch (vector.form) {
    case "flat":
      if (!validAt(vector.validity, row)) return NULL;
      return (vector.data as { values: Uint8Array }).values[row] === 1 ? TRUE : FALSE;
    case "constant":
      if (!validAt(vector.value.validity, 0)) return NULL;
      return (vector.value.data as { values: Uint8Array }).values[0] === 1 ? TRUE : FALSE;
    case "dictionary": {
      if (!validAt(vector.validity, row)) return NULL;
      return (vector.dictionary.data as { values: Uint8Array }).values[vector.codes[row] ?? 0] === 1
        ? TRUE
        : FALSE;
    }
  }
}

/** A bool output: values and an always-present validity buffer, published as null when all valid. */
class BoolOutput {
  readonly vector: FlatVector;
  readonly values: Uint8Array;
  readonly validity: Validity;
  constructor(arena: OutputArena) {
    const output = arena.flat(BOOL);
    this.vector = output.vector;
    this.values = (output.vector.data as { values: Uint8Array }).values;
    this.validity = output.validity;
  }
  publish(length: number, anyNull: boolean): FlatVector {
    this.vector.length = length;
    this.vector.validity = anyNull ? this.validity : null;
    return this.vector;
  }
}

class JunctionNode implements Compiled {
  readonly type = BOOL;
  readonly #out: BoolOutput;
  readonly #pending: Selection;
  readonly #next: Selection;
  /** The value that decides a row: FALSE for AND, TRUE for OR. */
  readonly #decides: number;
  constructor(
    readonly and: boolean,
    readonly args: readonly Compiled[],
    arena: OutputArena,
  ) {
    this.#out = new BoolOutput(arena);
    arena.take(4 * arena.capacity);
    this.#pending = { rows: new Uint16Array(arena.capacity), count: 0 };
    this.#next = { rows: new Uint16Array(arena.capacity), count: 0 };
    this.#decides = and ? FALSE : TRUE;
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const out = this.#out;
    const outVals = out.values;
    const outValidity = out.validity;
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const neutral = this.and ? TRUE : FALSE;
    if (count === 0) return out.publish(batch.length, false);
    if (this.args.length === 0) {
      if (rows === null) outVals.fill(neutral, 0, count);
      else for (let k = 0; k < count; k++) outVals[active[k] ?? 0] = neutral;
      return out.publish(batch.length, false);
    }
    const words = (batch.length + 31) >>> 5;
    let pending = this.#pending;
    let next = this.#next;
    let anyNull = false;
    const isAnd = this.and;
    const decides = this.#decides;

    for (let argIdx = 0; argIdx < this.args.length; argIdx++) {
      if (argIdx > 0 && pending.count === 0) break;
      const arg = this.args[argIdx];
      if (arg === undefined) continue;
      // Pass `rows` directly to the first argument so dense batches keep IDENTITY fast paths.
      const value = argIdx === 0 ? arg.evaluate(batch, rows) : arg.evaluate(batch, pending);
      const dense = argIdx === 0 && rows === null;
      const srcRows = argIdx === 0 ? active : pending.rows;
      const srcCount = argIdx === 0 ? count : pending.count;
      const nextRows = next.rows;
      let nextCount = 0;

      if (value.form === "flat" && value.data.layout === "bool") {
        const vals = value.data.values;
        const val = value.validity;
        if (val === null) {
          /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
          if (argIdx === this.args.length - 1 && !anyNull) {
            if (dense) {
              for (let i = 0; i < srcCount; i++) outVals[i] = vals[i] as number;
            } else {
              for (let k = 0; k < srcCount; k++) {
                const i = srcRows[k] as number;
                outVals[i] = vals[i] as number;
              }
            }
            return out.publish(batch.length, false);
          }
          if (isAnd) {
            if (dense) {
              for (let i = 0; i < srcCount; i++) {
                if ((vals[i] as number) === 1) {
                  nextRows[nextCount++] = i;
                } else {
                  outVals[i] = 0;
                }
              }
            } else if (!anyNull) {
              for (let k = 0; k < srcCount; k++) {
                const i = srcRows[k] as number;
                if ((vals[i] as number) === 1) {
                  nextRows[nextCount++] = i;
                } else {
                  outVals[i] = 0;
                }
              }
            } else {
              for (let k = 0; k < srcCount; k++) {
                const i = srcRows[k] as number;
                if ((vals[i] as number) === 1) {
                  nextRows[nextCount++] = i;
                } else {
                  outVals[i] = 0;
                  outValidity[i >>> 5] = (outValidity[i >>> 5] as number) | (1 << (i & 31));
                }
              }
            }
          } else if (dense) {
            for (let i = 0; i < srcCount; i++) {
              if ((vals[i] as number) === 1) {
                outVals[i] = 1;
              } else {
                nextRows[nextCount++] = i;
              }
            }
          } else if (!anyNull) {
            for (let k = 0; k < srcCount; k++) {
              const i = srcRows[k] as number;
              if ((vals[i] as number) === 1) {
                outVals[i] = 1;
              } else {
                nextRows[nextCount++] = i;
              }
            }
          } else {
            for (let k = 0; k < srcCount; k++) {
              const i = srcRows[k] as number;
              if ((vals[i] as number) === 1) {
                outVals[i] = 1;
                outValidity[i >>> 5] = (outValidity[i >>> 5] as number) | (1 << (i & 31));
              } else {
                nextRows[nextCount++] = i;
              }
            }
          }
          /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
        } else if (isAnd) {
          for (let k = 0; k < srcCount; k++) {
            const i = dense ? k : (srcRows[k] ?? 0);
            if ((((val[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 0) {
              if (!anyNull) {
                outValidity.fill(0xffff_ffff, 0, words);
                anyNull = true;
              }
              outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
              nextRows[nextCount++] = i;
            } else if (vals[i] === 1) {
              nextRows[nextCount++] = i;
            } else {
              outVals[i] = 0;
              if (anyNull) outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) | (1 << (i & 31));
            }
          }
        } else {
          for (let k = 0; k < srcCount; k++) {
            const i = dense ? k : (srcRows[k] ?? 0);
            if ((((val[i >>> 5] ?? 0) >>> (i & 31)) & 1) === 0) {
              if (!anyNull) {
                outValidity.fill(0xffff_ffff, 0, words);
                anyNull = true;
              }
              outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
              nextRows[nextCount++] = i;
            } else if (vals[i] === 1) {
              outVals[i] = 1;
              if (anyNull) outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) | (1 << (i & 31));
            } else {
              nextRows[nextCount++] = i;
            }
          }
        }
      } else {
        for (let k = 0; k < srcCount; k++) {
          const i = dense ? k : (srcRows[k] ?? 0);
          const truth = truthAt(value, i);
          if (truth === decides) {
            outVals[i] = truth;
            if (anyNull) outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) | (1 << (i & 31));
            continue;
          }
          if (truth === NULL) {
            if (!anyNull) {
              outValidity.fill(0xffff_ffff, 0, words);
              anyNull = true;
            }
            outValidity[i >>> 5] = (outValidity[i >>> 5] ?? 0) & ~(1 << (i & 31));
          }
          nextRows[nextCount++] = i;
        }
      }
      next.count = nextCount;
      [pending, next] = [next, pending];
    }

    const finalRows = pending.rows;
    const finalCount = pending.count;
    for (let k = 0; k < finalCount; k++) {
      outVals[finalRows[k] ?? 0] = neutral;
    }
    return out.publish(batch.length, anyNull);
  }
}

class NotNode implements Compiled {
  readonly type = BOOL;
  readonly #out: BoolOutput;
  constructor(
    readonly arg: Compiled,
    arena: OutputArena,
  ) {
    this.#out = new BoolOutput(arena);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.arg.evaluate(batch, rows);
    const out = this.#out;
    if (value.form === "flat") {
      const src = (value.data as { values: Uint8Array }).values;
      const dst = out.values;
      const val = value.validity;
      if (rows === null) {
        const len = batch.length;
        for (let i = 0; i < len; i++) dst[i] = (src[i] ?? 0) === 1 ? 0 : 1;
        if (val === null) return out.publish(len, false);
        const words = (len + 31) >>> 5;
        out.validity.set(val.subarray(0, words));
        return out.publish(len, true);
      }
      const active = rows.rows;
      const count = rows.count;
      if (val === null) {
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          dst[i] = (src[i] ?? 0) === 1 ? 0 : 1;
        }
        return out.publish(batch.length, false);
      }
      let anyNull = false;
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        dst[i] = (src[i] ?? 0) === 1 ? 0 : 1;
        const valid = ((val[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0;
        setValidity(out.validity, i, valid);
        if (!valid) anyNull = true;
      }
      return out.publish(batch.length, anyNull);
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    let anyNull = false;
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      const truth = truthAt(value, i);
      out.values[i] = truth === TRUE ? 0 : 1;
      const valid = truth !== NULL;
      setValidity(out.validity, i, valid);
      if (!valid) anyNull = true;
    }
    return out.publish(batch.length, anyNull);
  }
}

/** IS [NOT] NULL, IS [NOT] TRUE, IS [NOT] FALSE: never null. */
class TestNode implements Compiled {
  readonly type = BOOL;
  readonly #out: BoolOutput;
  constructor(
    readonly arg: Compiled,
    /** The truth values (TRUE, FALSE, NULL) for which the test holds. */
    readonly holds: readonly [boolean, boolean, boolean],
    arena: OutputArena,
  ) {
    this.#out = new BoolOutput(arena);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.arg.evaluate(batch, rows);
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const values = this.#out.values;
    const [ifFalse, ifTrue, ifNull] = [this.holds[1], this.holds[0], this.holds[2]];
    if (this.arg.type.kind !== "bool") {
      // IS [NOT] NULL over any type: validity only.
      const tVal = ifTrue ? 1 : 0;
      const nVal = ifNull ? 1 : 0;
      if (value.form === "constant") {
        const fill = validAt(value.value.validity, 0) ? tVal : nVal;
        if (rows === null) values.fill(fill, 0, batch.length);
        else for (let k = 0; k < count; k++) values[active[k] ?? 0] = fill;
        return this.#out.publish(batch.length, false);
      }
      const val = value.validity;
      if (val === null) {
        if (rows === null) values.fill(tVal, 0, batch.length);
        else for (let k = 0; k < count; k++) values[active[k] ?? 0] = tVal;
        return this.#out.publish(batch.length, false);
      }
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (rows === null) {
        const len = batch.length;
        const fullWords = len >>> 5;
        for (let w = 0; w < fullWords; w++) {
          const word = val[w] as number;
          const base = w << 5;
          if (word === 0xffffffff) {
            values.fill(tVal, base, base + 32);
          } else if (word === 0) {
            values.fill(nVal, base, base + 32);
          } else {
            for (let b = 0; b < 32; b++) values[base + b] = (word >>> b) & 1 ? tVal : nVal;
          }
        }
        const tail = len & 31;
        if (tail > 0) {
          const word = val[fullWords] as number;
          const base = fullWords << 5;
          for (let b = 0; b < tail; b++) values[base + b] = (word >>> b) & 1 ? tVal : nVal;
        }
      } else {
        for (let k = 0; k < count; k++) {
          const i = active[k] as number;
          values[i] = ((val[i >>> 5] as number) >>> (i & 31)) & 1 ? tVal : nVal;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    } else if (value.form === "flat" && value.validity === null) {
      const truths = (value.data as { values: Uint8Array }).values;
      const tVal = ifTrue ? 1 : 0;
      const fVal = ifFalse ? 1 : 0;
      if (rows === null) for (let i = 0; i < count; i++) values[i] = truths[i] === 1 ? tVal : fVal;
      else
        for (let k = 0; k < count; k++) {
          const i = active[k] ?? 0;
          values[i] = truths[i] === 1 ? tVal : fVal;
        }
    } else
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        const truth = truthAt(value, i);
        values[i] = (truth === TRUE ? ifTrue : truth === FALSE ? ifFalse : ifNull) ? 1 : 0;
      }
    return this.#out.publish(batch.length, false);
  }
}

/**
 * A constant IN list's non-NULL items, indexed for one probe per value: numbers sorted for a
 * binary search (`floatOrder` equality: NaN equals NaN, -0 equals 0), byte strings hashed, and
 * what is neither (NUMERIC, integers past 2^53) in `slotOrder`.
 * `sawNull` is whether an item is NULL (a row that matches nothing is then NULL, not false).
 */
type InLookup = { readonly sawNull: boolean } & (
  | { readonly kind: "number"; readonly sorted: Float64Array; readonly hasNaN: boolean }
  | { readonly kind: "bytes"; readonly set: ByteSet }
  | { readonly kind: "ordered"; readonly sorted: readonly FlatVector[] }
);

/** Kinds whose equality `slotOrder` decides by number, by raw bytes, or by an order of its own. */
const LOOKUP_KINDS: Partial<Record<PhysicalType["kind"], InLookup["kind"]>> = {
  bool: "number",
  int32: "number",
  int64: "number",
  float32: "number",
  float64: "number",
  date: "number",
  time: "number",
  timestamp: "number",
  text: "bytes",
  bytes: "bytes",
  uuid: "bytes",
  enum: "bytes",
  decimal: "ordered",
};
const INT64_SAFE = Number.MAX_SAFE_INTEGER;

/** The number in slot `i`, or null for an integer past 2^53. */
function numberAt(data: VectorData, i: number): number | null {
  switch (data.layout) {
    case "bool":
    case "i32":
    case "f32":
    case "f64":
      return data.values[i] ?? 0;
    case "int64": {
      if (data.values.repr === "safe") return data.values.values[i] ?? 0;
      const big = data.values.values[i] ?? 0n;
      return big < -BigInt(INT64_SAFE) || big > BigInt(INT64_SAFE) ? null : Number(big);
    }
    default:
      throw new TypeError("IN expects a numeric layout");
  }
}

/** The lookup for constant `items` against values of `type`, or null for the generic path. */
function inLookup(type: PhysicalType, items: readonly Vector[]): InLookup | null {
  const kind = LOOKUP_KINDS[type.kind];
  if (kind === undefined) return null;
  const values: FlatVector[] = [];
  let sawNull = false;
  for (const item of items) {
    if (item.form !== "constant" || item.type.kind !== type.kind) return null;
    if (validAt(item.value.validity, 0)) values.push(item.value);
    else sawNull = true;
  }
  if (kind === "bytes")
    return {
      kind,
      sawNull,
      set: new ByteSet(
        values.map(({ data }) => {
          if (data.layout === "fixed16") return data.bytes.subarray(0, 16);
          if (data.layout !== "varlen") throw new TypeError("IN expects a byte layout");
          return data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0);
        }),
      ),
    };
  if (kind === "number") {
    const numbers = values.map(({ data }) => numberAt(data, 0));
    if (!numbers.includes(null)) {
      const known = numbers.filter((x) => x !== null && !Number.isNaN(x)) as number[];
      return {
        kind,
        sawNull,
        sorted: Float64Array.from(known).sort(),
        hasNaN: known.length < numbers.length,
      };
    }
  }
  return { kind: "ordered", sawNull, sorted: values.sort((a, b) => slotOrder(a, 0, b, 0)) };
}

/** Whether the list holds the (valid) value in `flat`'s slot `i`. */
function lookedUp(lookup: InLookup, flat: FlatVector, i: number): boolean {
  const { data } = flat;
  switch (lookup.kind) {
    case "number": {
      // Every item is a safe integer: a value past them matches none.
      const x = numberAt(data, i);
      return x !== null && (Number.isNaN(x) ? lookup.hasNaN : sortedHas(lookup.sorted, x));
    }
    case "bytes":
      if (data.layout === "fixed16") return lookup.set.has(data.bytes, i * 16, i * 16 + 16);
      if (data.layout !== "varlen") throw new TypeError("IN expects a byte layout");
      return lookup.set.has(data.bytes, data.offsets[i] ?? 0, data.offsets[i + 1] ?? 0);
    case "ordered": {
      const { sorted } = lookup;
      let from = 0,
        to = sorted.length;
      while (from < to) {
        const middle = (from + to) >>> 1;
        const item = sorted[middle];
        if (item === undefined) return false;
        const order = slotOrder(flat, i, item, 0);
        if (order === 0) return true;
        if (order > 0) from = middle + 1;
        else to = middle;
      }
      return false;
    }
  }
}

/** Whether `sorted` holds `x` (not NaN): `===` equality, so -0 finds 0. */
function sortedHas(sorted: Float64Array, x: number): boolean {
  let lo = 0,
    hi = sorted.length - 1;
  if (hi < 8) {
    for (let i = 0; i <= hi; i++) if (sorted[i] === x) return true;
    return false;
  }
  while (lo <= hi) {
    const mid = (lo + hi) >>> 1;
    const y = sorted[mid] ?? 0;
    if (y === x) return true;
    if (y < x) lo = mid + 1;
    else hi = mid - 1;
  }
  return false;
}

class InListNode implements Compiled {
  readonly type = BOOL;
  readonly #out: BoolOutput;
  readonly #null = nullConstant(BOOL);
  #entryId = -1;
  #entries = new Uint8Array(0);
  readonly #items: Vector[] = [];
  /** The constant values the cached entries were computed against. */
  readonly #itemValues: Array<FlatVector | null> = [];
  /** The flat-argument lookup and the constant values it was built from. */
  #lookup: InLookup | null = null;
  #lookupBuilt = false;
  readonly #lookupValues: Array<FlatVector | null> = [];
  /** JSONB and arrays: equal values can have different bytes. */
  readonly #structural: StructuralOrder | null;
  constructor(
    readonly negated: boolean,
    readonly arg: Compiled,
    readonly list: readonly Compiled[],
    /** Every item is a constant: dictionary arguments are decided once per entry. */
    readonly constantList: boolean,
    arena: OutputArena,
  ) {
    this.#out = new BoolOutput(arena);
    this.#structural = structuralOrder(arg.type);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const value = this.arg.evaluate(batch, rows);
    if (constantIsNull(value)) {
      (this.#null as { length: number }).length = batch.length;
      return this.#null;
    }
    const items = this.#items;
    for (let k = 0; k < this.list.length; k++) {
      const item = this.list[k];
      if (item !== undefined) items[k] = item.evaluate(batch, rows);
    }
    const active = rowsIn(rows);
    const count = countIn(rows, batch.length);
    const out = this.#out;
    let anyNull = false;
    const hit = this.negated ? 0 : 1;
    if (value.form === "dictionary" && this.constantList) {
      // The per-entry answers depend on the dictionary and on the item values: a parameter
      // re-bound between executions (or a new constant) invalidates them.
      if (this.#entryId !== value.dictionaryId || !this.#sameItems(items)) {
        const dictionary = value.dictionary;
        if (this.#entries.length < dictionary.length)
          this.#entries = new Uint8Array(dictionary.length);
        const lookup = this.#lookupFor(items);
        for (let e = 0; e < dictionary.length; e++)
          this.#entries[e] =
            lookup === null || !validAt(dictionary.validity, e)
              ? this.#truth(dictionary, e, items, 0)
              : lookedUp(lookup, dictionary, e)
                ? TRUE
                : lookup.sawNull
                  ? NULL
                  : FALSE;
        this.#entryId = value.dictionaryId;
        for (let k = 0; k < items.length; k++) {
          const item = items[k];
          if (item === undefined) continue;
          this.#itemValues[k] = item.form === "constant" ? item.value : null;
        }
      }
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        if (!validAt(value.validity, i)) {
          setValidity(out.validity, i, false);
          anyNull = true;
          continue;
        }
        const truth = this.#entries[value.codes[i] ?? 0] ?? FALSE;
        this.#write(i, truth, hit);
        if (truth === NULL) anyNull = true;
      }
      return out.publish(batch.length, anyNull);
    }
    if (value.form === "flat" && this.constantList) {
      const lookup = this.#lookupFor(items);
      if (lookup !== null) return this.#probe(value, lookup, active, count, hit, batch.length);
    }
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      const [flat, slot] = slotOf(value, i);
      const valid = value.form === "constant" ? true : validAt(value.validity, i);
      const truth = valid ? this.#truth(flat, slot, items, i) : NULL;
      this.#write(i, truth, hit);
      if (truth === NULL) anyNull = true;
    }
    return out.publish(batch.length, anyNull);
  }
  #lookupFor(items: readonly Vector[]): InLookup | null {
    let same = this.#lookupBuilt;
    for (let k = 0; same && k < items.length; k++) {
      const item = items[k];
      if (item === undefined) continue;
      if (item.form !== "constant" || this.#lookupValues[k] !== item.value) same = false;
    }
    if (same) return this.#lookup;
    this.#lookup = inLookup(this.arg.type, items);
    this.#lookupBuilt = true;
    for (let k = 0; k < items.length; k++) {
      const item = items[k];
      this.#lookupValues[k] = item?.form === "constant" ? item.value : null;
    }
    return this.#lookup;
  }
  /** IN over a flat argument with one lookup probe per row (same three-valued answers). */
  #probe(
    value: FlatVector,
    lookup: InLookup,
    active: Uint16Array,
    count: number,
    hit: number,
    length: number,
  ): Vector {
    const out = this.#out;
    const validity = value.validity;
    const miss = lookup.sawNull ? NULL : FALSE;
    let anyNull = false;
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      if (!validAt(validity, i)) {
        setValidity(out.validity, i, false);
        anyNull = true;
        continue;
      }
      const truth = lookedUp(lookup, value, i) ? TRUE : miss;
      this.#write(i, truth, hit);
      if (truth === NULL) anyNull = true;
    }
    return out.publish(length, anyNull);
  }
  #sameItems(items: readonly Vector[]): boolean {
    for (let k = 0; k < items.length; k++) {
      const item = items[k];
      if (item === undefined) continue;
      if (item.form !== "constant" || this.#itemValues[k] !== item.value) return false;
    }
    return true;
  }
  #write(row: number, truth: number, hit: number): void {
    const out = this.#out;
    if (truth === NULL) {
      setValidity(out.validity, row, false);
      return;
    }
    setValidity(out.validity, row, true);
    out.values[row] = truth === TRUE ? hit : 1 - hit;
  }
  /** IN's truth for value slot (flat, slot) against the items at row `row`. */
  #truth(flat: FlatVector, slot: number, items: readonly Vector[], row: number): number {
    let sawNull = false;
    for (const item of items) {
      const itemRow = item.form === "constant" ? 0 : row;
      const valid =
        item.form === "constant"
          ? validAt(item.value.validity, 0)
          : validAt(item.validity, itemRow);
      if (!valid) {
        sawNull = true;
        continue;
      }
      const [itemFlat, itemSlot] = slotOf(item, row);
      const structural = this.#structural;
      if (
        structural === null
          ? slotOrder(flat, slot, itemFlat, itemSlot) === 0
          : structural.same(slotSpan(flat, slot), slotSpan(itemFlat, itemSlot))
      )
        return TRUE;
    }
    return sawNull ? NULL : FALSE;
  }
}

export function compileJunction(
  and: boolean,
  args: readonly Compiled[],
  arena: OutputArena,
): Compiled {
  if (args.length === 1 && args[0] !== undefined) return args[0];
  return new JunctionNode(and, args, arena);
}

export function compileNot(arg: Compiled, arena: OutputArena): Compiled {
  return new NotNode(arg, arena);
}

/** `test` holds for [true, false, null]. */
export function compileTest(
  arg: Compiled,
  holds: readonly [boolean, boolean, boolean],
  arena: OutputArena,
): Compiled {
  return new TestNode(arg, holds, arena);
}

export function compileInList(
  negated: boolean,
  arg: Compiled,
  list: readonly Compiled[],
  constantList: boolean,
  arena: OutputArena,
): Compiled {
  return new InListNode(negated, arg, list, constantList, arena);
}
