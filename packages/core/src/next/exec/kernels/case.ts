/**
 * CASE and COALESCE with masked branch evaluation.
 *
 * - CASE: each `when` runs on the rows no earlier branch took; its `then` runs only on the rows it
 *   took; `otherwise` (or null) on the rest. A branch never sees a row it does not produce, so
 *   `CASE WHEN x = 0 THEN 0 ELSE 1 / x END` never divides by zero.
 * - COALESCE: argument k runs only on the rows every earlier argument left null.
 * - Output: each part (a branch's value and the rows it owns) is copied into one output of the
 *   result type over its own row list: no per-row dispatch on which branch owns a row, so mixed
 *   rows cost no branch mispredictions. Varlen output is assembled in row order instead (its
 *   offsets must be monotone). When every part is all-valid and every computed row has a part,
 *   the output has no validity work at all.
 */
import type { PhysicalType } from "../../types.js";
import { layoutOf } from "../../types.js";
import type { Batch, FlatVector, Selection, Vector } from "../../vector/vector.js";
import { SHORT_COPY_BYTES } from "../../vector/varlen.js";
import { truthAt } from "./logic.js";
import { TextColumn } from "./json-parts.js";
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "./numeric.js";
import {
  IDENTITY as IMPORTED_IDENTITY,
  copyFixedSlot,
  flatOf,
  nullConstant,
  isValidSlot,
  slotOf,
  type Compiled,
  type OutputArena,
} from "./vectors.js";

const IDENTITY = IMPORTED_IDENTITY;

const TRUE = 1;
const EMPTY = new Uint8Array(0);
/** "No part" in the row-owner map (Uint16Array: more than 255 branches are fine). */
const NONE = 0xffff;

/** A source vector and the rows (ascending) whose value it supplies; reused across batches. */
interface Part {
  vector: Vector;
  rows: Selection;
}

/** Part objects for every branch, allocated once (no object per batch). */
class Parts {
  readonly list: Part[] = [];
  readonly #pool: Part[];
  readonly #empty: Vector;
  constructor(size: number, type: PhysicalType) {
    const empty = nullConstant(type);
    this.#empty = empty;
    const rows: Selection = { rows: IDENTITY, count: 0 };
    this.#pool = Array.from({ length: size }, () => ({ vector: empty, rows }));
  }
  reset(): void {
    this.list.length = 0;
  }
  retire(): void {
    this.reset();
    for (const part of this.#pool) part.vector = this.#empty;
  }
  push(vector: Vector, rows: Selection): void {
    const part = this.#pool[this.list.length];
    if (part === undefined) throw new RangeError("more CASE parts than branches");
    part.vector = vector;
    part.rows = rows;
    this.list.push(part);
  }
}

function allValid(vector: Vector): boolean {
  switch (vector.form) {
    case "flat":
    case "dictionary":
      return vector.validity === null;
    case "constant":
      return vector.value.validity === null || ((vector.value.validity[0] ?? 0) & 1) === 1;
  }
}

/** The values of a flat or constant number-like vector, else null (stride: 1 flat, 0 constant). */
function numberArray(vector: Vector): ArrayLike<number> | null {
  if (vector.form === "dictionary") return null;
  const data = (vector.form === "flat" ? vector : vector.value).data;
  if (
    data.layout === "bool" ||
    data.layout === "i32" ||
    data.layout === "f32" ||
    data.layout === "f64"
  )
    return data.values;
  if (data.layout === "int64" && data.values.repr === "safe") return data.values.values;
  return null;
}

class Assembler {
  readonly #arena: OutputArena;
  readonly #layout: ReturnType<typeof layoutOf>;
  readonly #fixed: FlatVector | null = null;
  #int64: FlatVector | null = null;
  readonly #validity: Uint32Array;
  readonly #owner: Uint16Array;
  #bytes: Uint8Array = EMPTY;
  readonly #offsets: Int32Array | null = null;
  readonly #scales: Uint16Array | null = null;
  readonly #safe: Float64Array | null = null;
  readonly #wide: bigint[] | null = null;
  readonly #specials: Uint8Array | null = null;

  constructor(
    readonly type: PhysicalType,
    arena: OutputArena,
  ) {
    this.#arena = arena;
    this.#layout = layoutOf(type);
    const capacity = arena.capacity;
    this.#validity = arena.validity();
    arena.take(2 * capacity);
    this.#owner = new Uint16Array(capacity);
    if (this.#layout === "varlen") {
      arena.onVarlenRetire(() => {
        const size = this.#bytes.length;
        this.#bytes = EMPTY;
        if (size > 0) arena.giveVarlen(size);
      });
      arena.take(4 * (capacity + 1));
      this.#offsets = new Int32Array(capacity + 1);
    } else if (this.#layout === "decimal") {
      arena.take(2 * capacity + 8 * capacity + capacity + 32 * capacity);
      this.#scales = new Uint16Array(capacity);
      this.#safe = new Float64Array(capacity);
      this.#wide = new Array<bigint>(capacity).fill(0n);
      this.#specials = new Uint8Array(capacity);
    } else {
      this.#fixed = arena.flat(type).vector;
      if (this.#layout === "int64" || this.#layout === "interval") {
        // Reserve the promoted BigInt64Array buffer at compile time so admission accounts for it
        // before evaluation rather than hitting a zero-slack arena mid-batch.
        this.#int64Target(this.#fixed);
      }
    }
  }

  /** The fixed output vector for direct numeric fast paths, or null for varlen/decimal/int64-wide. */
  fixedNumeric(): {
    readonly vector: FlatVector;
    readonly values: Float64Array | Float32Array | Int32Array | Uint8Array;
  } | null {
    const out = this.#fixed;
    if (out === null) return null;
    const data = out.data;
    if (
      data.layout === "bool" ||
      data.layout === "i32" ||
      data.layout === "f32" ||
      data.layout === "f64"
    )
      return { vector: out, values: data.values };
    if (data.layout === "int64" && data.values.repr === "safe")
      return { vector: out, values: data.values.values };
    return null;
  }

  /** The output over `parts`; `missing` rows (a CASE without ELSE, an all-null COALESCE) are null. */
  assemble(
    length: number,
    parts: readonly Part[],
    missing: Selection | null,
    partsAlreadyValid = false,
  ): Vector {
    // In a borrowed expression frame, a sole branch already has every computed value.
    // Other slots are unspecified by Compiled; no bytes need copying or growing.
    const part = parts[0];
    if (
      this.#arena.borrowVarlen &&
      this.#layout === "varlen" &&
      parts.length === 1 &&
      part !== undefined
    ) {
      if (missing === null || missing.count === 0)
        return { ...part.vector, type: this.type, length };
      if (
        part.vector.form === "dictionary" ||
        (part.vector.form === "flat" && part.rows.count > 1)
      ) {
        const validity = this.#validityOf(parts, missing, partsAlreadyValid);
        return { ...part.vector, type: this.type, length, validity };
      }
    }
    const validity = this.#validityOf(parts, missing, partsAlreadyValid);
    switch (this.#layout) {
      case "varlen":
        return this.#varlen(length, parts, validity);
      case "decimal":
        return this.#decimal(length, parts, validity);
      default:
        return this.#fixedOutput(length, parts, validity);
    }
  }

  /** Null when every part is all-valid and no row is missing; else the computed rows' bits. */
  #validityOf(
    parts: readonly Part[],
    missing: Selection | null,
    partsAlreadyValid = false,
  ): Uint32Array | null {
    if (missing === null || missing.count === 0) {
      if (partsAlreadyValid) return null;
      let valid = true;
      for (const part of parts) if (!allValid(part.vector)) valid = false;
      if (valid) return null;
    }
    const validity = this.#validity;
    if (partsAlreadyValid) {
      // Every row in `parts` is guaranteed valid; only `missing` rows are null.
      for (const part of parts) {
        const { rows } = part;
        for (let k = 0; k < rows.count; k++) {
          const i = rows.rows[k] ?? 0;
          validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
        }
      }
    } else {
      for (const part of parts) {
        const { vector, rows } = part;
        for (let k = 0; k < rows.count; k++) {
          const i = rows.rows[k] ?? 0;
          const bit = isValidSlot(vector, i) ? 1 : 0;
          const mask = 1 << (i & 31);
          const word = i >>> 5;
          validity[word] = ((validity[word] ?? 0) & ~mask) | (-bit & mask);
        }
      }
    }
    if (missing !== null)
      for (let k = 0; k < missing.count; k++) {
        const i = missing.rows[k] ?? 0;
        validity[i >>> 5] = (validity[i >>> 5] ?? 0) & ~(1 << (i & 31));
      }
    return validity;
  }

  #fixedOutput(length: number, parts: readonly Part[], validity: Uint32Array | null): FlatVector {
    const out = this.#fixed;
    if (out === null) throw new TypeError("no fixed output");
    // An exact int64 source (or interval µs) promotes the output to BigInt64Array for this batch.
    let promote = false;
    for (const part of parts) {
      const data = flatOf(part.vector).data;
      if (
        (data.layout === "int64" && data.values.repr === "int64") ||
        (data.layout === "interval" && data.micros.repr === "int64")
      )
        promote = true;
    }
    const target = promote ? this.#int64Target(out) : out;
    const data = target.data;
    const values =
      data.layout === "bool" ||
      data.layout === "i32" ||
      data.layout === "f32" ||
      data.layout === "f64"
        ? data.values
        : data.layout === "int64" && data.values.repr === "safe"
          ? data.values.values
          : null;
    for (const part of parts) {
      const source = values === null ? null : numberArray(part.vector);
      const rows = part.rows.rows;
      const count = part.rows.count;
      if (source !== null && values !== null) {
        const stride = part.vector.form === "flat" ? 1 : 0;
        if (stride === 0) {
          const v = source[0] ?? 0;
          for (let k = 0; k < count; k++) values[rows[k] ?? 0] = v;
        } else
          for (let k = 0; k < count; k++) {
            const i = rows[k] ?? 0;
            values[i] = source[i] ?? 0;
          }
        continue;
      }
      for (let k = 0; k < count; k++) {
        const i = rows[k] ?? 0;
        if (!isValidSlot(part.vector, i)) continue;
        const [flat, slot] = slotOf(part.vector, i);
        copyFixedSlot(flat.data, slot, data, i);
      }
    }
    target.length = length;
    target.validity = validity;
    return target;
  }

  #int64Target(out: FlatVector): FlatVector {
    if (this.#int64 === null) {
      const capacity = this.#arena.capacity;
      this.#arena.take(8 * capacity);
      const micros = { repr: "int64", values: new BigInt64Array(capacity) } as const;
      this.#int64 = {
        form: "flat",
        type: out.type,
        length: 0,
        validity: null,
        data:
          out.data.layout === "interval"
            ? { layout: "interval", months: out.data.months, days: out.data.days, micros }
            : { layout: "int64", values: micros },
      };
    }
    return this.#int64;
  }

  /** Row-ordered: offsets must be monotone in slot order. */
  #varlen(length: number, parts: readonly Part[], validity: Uint32Array | null): FlatVector {
    const offsets = this.#offsets;
    if (offsets === null) throw new TypeError("no varlen output");
    const owner = this.#owner;
    owner.fill(NONE, 0, length);
    const sources = parts.map((part) => new TextColumn(part.vector));
    let total = 0;
    for (const [p, source] of sources.entries()) {
      const rows = parts[p]?.rows;
      if (rows === undefined) continue;
      for (let k = 0; k < rows.count; k++) {
        const i = rows.rows[k] ?? 0;
        owner[i] = p;
        source.read(i);
        total += source.end - source.start;
      }
    }
    if (this.#bytes.length < total) {
      const size = this.#arena.exactVarlenGrowth ? total : Math.max(total, 2 * this.#bytes.length);
      this.#arena.takeVarlen(size);
      if (this.#bytes.length > 0) this.#arena.giveVarlen(this.#bytes.length);
      this.#bytes = new Uint8Array(size);
    }
    const bytes = this.#bytes;
    let at = 0;
    offsets[0] = 0;
    for (let i = 0; i < length; i++) {
      const source = sources[owner[i] ?? NONE];
      if (source !== undefined) {
        source.read(i);
        const { start, end } = source;
        // A short copy costs less in place than allocating a subarray view per row.
        if (end - start <= SHORT_COPY_BYTES)
          for (let k = start; k < end; k++) bytes[at++] = source.bytes[k] ?? 0;
        else {
          bytes.set(source.bytes.subarray(start, end), at);
          at += end - start;
        }
      }
      offsets[i + 1] = at;
    }
    return {
      form: "flat",
      type: this.type,
      length,
      validity,
      data: { layout: "varlen", bytes, offsets },
    };
  }

  #decimal(length: number, parts: readonly Part[], validity: Uint32Array | null): FlatVector {
    const scales = this.#scales;
    const safe = this.#safe;
    const wide = this.#wide;
    const specials = this.#specials;
    if (scales === null || safe === null || wide === null || specials === null)
      throw new TypeError("no decimal output");
    let allSafe = true;
    let anySpecial = false;
    for (const part of parts) {
      const [flat] = slotOf(part.vector, 0);
      const data = flat.data as DecimalData;
      if (data.coefficients.repr !== "safe") allSafe = false;
      if (data.specials !== null) anySpecial = true;
    }
    for (const part of parts)
      for (let k = 0; k < part.rows.count; k++) {
        const i = part.rows.rows[k] ?? 0;
        specials[i] = 0;
        if (!isValidSlot(part.vector, i)) continue;
        const [flat, slot] = slotOf(part.vector, i);
        const data = flat.data as DecimalData;
        scales[i] = scaleAt(data, slot);
        specials[i] = specialAt(data, slot);
        if (allSafe) safe[i] = (data.coefficients as { values: Float64Array }).values[slot] ?? 0;
        else wide[i] = coefficientAt(data, slot);
      }
    return {
      form: "flat",
      type: this.type,
      length,
      validity,
      data: {
        layout: "decimal",
        scale: null,
        scales,
        coefficients: allSafe ? { repr: "safe", values: safe } : { repr: "wide", values: wide },
        specials: anySpecial ? specials : null,
      },
    };
  }
}

function selection(arena: OutputArena): Selection {
  arena.take(2 * arena.capacity);
  return { rows: new Uint16Array(arena.capacity), count: 0 };
}

/**
 * Splits the rows (`rows`, or all `length` rows) into those where `when` is true and the rest,
 * branch-free for a flat bool: each row is written to both lists; only one count advances.
 */
function split(
  when: Vector,
  rows: Selection | null,
  length: number,
  taken: Selection,
  rest: Selection,
): void {
  let t = 0;
  let r = 0;
  const source = rows === null ? IDENTITY : rows.rows;
  const count = rows === null ? length : rows.count;
  if (when.form === "flat") {
    const values = (when.data as { values: Uint8Array }).values;
    const validity = when.validity;
    const yes = taken.rows;
    const no = rest.rows;
    if (validity === null)
      for (let k = 0; k < count; k++) {
        const i = source[k] ?? 0;
        const hit = values[i] ?? 0;
        yes[t] = i;
        no[r] = i;
        t += hit;
        r += 1 - hit;
      }
    else
      for (let k = 0; k < count; k++) {
        const i = source[k] ?? 0;
        const hit = (values[i] ?? 0) & (((validity[i >>> 5] ?? 0) >>> (i & 31)) & 1);
        yes[t] = i;
        no[r] = i;
        t += hit;
        r += 1 - hit;
      }
  } else
    for (let k = 0; k < count; k++) {
      const i = source[k] ?? 0;
      if (truthAt(when, i) === TRUE) taken.rows[t++] = i;
      else rest.rows[r++] = i;
    }
  taken.count = t;
  rest.count = r;
}

class CaseNode implements Compiled {
  readonly #assembler: Assembler;
  readonly #taken: Selection[];
  /** Two alternating "still undecided" lists. */
  readonly #a: Selection;
  readonly #b: Selection;
  readonly #all: Selection = { rows: IDENTITY, count: 0 };
  readonly #parts: Parts;
  constructor(
    readonly type: PhysicalType,
    readonly branches: ReadonlyArray<{ readonly when: Compiled; readonly then: Compiled }>,
    readonly otherwise: Compiled | null,
    arena: OutputArena,
  ) {
    if (branches.length >= NONE) throw new TypeError("too many CASE branches");
    this.#parts = new Parts(branches.length + 1, type);
    arena.onVarlenRetire(() => this.#parts.retire());
    this.#assembler = new Assembler(type, arena);
    this.#taken = branches.map(() => selection(arena));
    this.#a = selection(arena);
    this.#b = selection(arena);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const parts = this.#parts;
    parts.reset();
    // The first WHEN sees the caller's rows as they are (dense when null).
    let pending: Selection | null = rows;
    let rest = this.#a;
    // Index loops, not entries(): no iterator or pair object per batch.
    for (let b = 0; b < this.branches.length; b++) {
      const branch = this.branches[b];
      if (branch === undefined) break;
      if (pending !== null && pending.count === 0) break;
      const when = branch.when.evaluate(batch, pending);
      const taken = this.#taken[b];
      if (taken === undefined) break;
      split(when, pending, batch.length, taken, rest);
      if (taken.count > 0) parts.push(branch.then.evaluate(batch, taken), taken);
      pending = rest;
      rest = rest === this.#a ? this.#b : this.#a;
    }
    if (pending === null) {
      this.#all.count = batch.length;
      pending = this.#all;
    }
    let missing: Selection | null = null;
    if (pending.count > 0) {
      if (this.otherwise !== null) parts.push(this.otherwise.evaluate(batch, pending), pending);
      else missing = pending;
    }
    return this.#assembler.assemble(batch.length, parts.list, missing);
  }
}

class CoalesceNode implements Compiled {
  readonly #assembler: Assembler;
  readonly #kept: Selection[];
  readonly #a: Selection;
  readonly #b: Selection;
  readonly #parts: Parts;
  readonly #constSecond: boolean;
  constructor(
    readonly type: PhysicalType,
    readonly args: readonly Compiled[],
    arena: OutputArena,
    constSecond = false,
  ) {
    if (args.length >= NONE) throw new TypeError("too many COALESCE arguments");
    this.#constSecond = constSecond;
    this.#parts = new Parts(args.length, type);
    arena.onVarlenRetire(() => this.#parts.retire());
    this.#assembler = new Assembler(type, arena);
    this.#kept = args.map(() => selection(arena));
    this.#a = selection(arena);
    this.#b = selection(arena);
  }
  evaluate(batch: Batch, rows: Selection | null): Vector {
    const arg0 = this.args[0];
    if (arg0 === undefined) return { ...nullConstant(this.type), length: batch.length };
    const v0 = arg0.evaluate(batch, rows);
    if (allValid(v0)) {
      return v0.type === this.type && v0.length === batch.length
        ? v0
        : { ...v0, type: this.type, length: batch.length };
    }
    // Fast path for 2-argument COALESCE(flat_numeric, non-null_numeric_constant_or_flat):
    // scans validity words directly, avoids building `kept` and running Assembler.#validityOf,
    // and copies dense arrays with one TypedArray.set() + null-slot patch (or fill + valid-bit
    // scatter when the fallback is a constant and the input is mostly NULL, e.g. LEFT JOIN).
    if (this.args.length === 2 && v0.form === "flat" && v0.validity !== null) {
      const src0 = numberArray(v0);
      const target = this.#assembler.fixedNumeric();
      if (src0 !== null && target !== null) {
        const v0Val = v0.validity;
        if (this.#constSecond && rows === null) {
          const length = batch.length;
          const fullWords = length >>> 5;
          const tail = length & 31;
          const tailMask = tail > 0 ? (1 << tail) - 1 : 0;
          let firstNull = -1;
          let zeroWords = 0;
          /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
          for (let w = 0; w < fullWords; w++) {
            const word = v0Val[w] as number;
            if (word !== 0xffffffff) {
              if (firstNull < 0) {
                const inv = ~word;
                firstNull = (w << 5) + (31 - Math.clz32(inv & -inv));
              }
              if (word === 0) zeroWords++;
            }
          }
          if (tail > 0) {
            const word = (v0Val[fullWords] as number) & tailMask;
            if (word !== tailMask) {
              if (firstNull < 0) {
                const inv = ~word & tailMask;
                firstNull = (fullWords << 5) + (31 - Math.clz32(inv & -inv));
              }
              if (word === 0) zeroWords++;
            }
          }
          if (firstNull < 0) {
            return v0.type === this.type && v0.length === length
              ? v0
              : { ...v0, type: this.type, length };
          }
          const arg1 = this.args[1];
          if (arg1 !== undefined) {
            const rest = this.#a;
            rest.rows[0] = firstNull;
            rest.count = 1;
            const v1 = arg1.evaluate(batch, rest);
            const src1 = numberArray(v1);
            if (src1 !== null && v1.form === "constant" && allValid(v1)) {
              const outVec = target.vector;
              const outVals = target.values;
              const fill = src1[0] as number;
              if (zeroWords >= fullWords >>> 1) {
                // Sparse non-null (common after LEFT JOIN): fill with constant, scatter valid slots.
                outVals.fill(fill, 0, length);
                for (let w = 0; w < fullWords; w++) {
                  let word = v0Val[w] as number;
                  if (word === 0) continue;
                  const base = w << 5;
                  if (word === 0xffffffff) {
                    for (let b = 0; b < 32; b++) outVals[base + b] = src0[base + b] as number;
                  } else {
                    while (word !== 0) {
                      const lsb = word & -word;
                      const i = base + (31 - Math.clz32(lsb));
                      outVals[i] = src0[i] as number;
                      word ^= lsb;
                    }
                  }
                }
                if (tail > 0) {
                  let word = (v0Val[fullWords] as number) & tailMask;
                  const base = fullWords << 5;
                  while (word !== 0) {
                    const lsb = word & -word;
                    const i = base + (31 - Math.clz32(lsb));
                    outVals[i] = src0[i] as number;
                    word ^= lsb;
                  }
                }
              } else {
                // Dense non-null: bulk copy src0, patch null slots with fill.
                outVals.set((src0 as Float64Array).subarray(0, length));
                for (let w = 0; w < fullWords; w++) {
                  let inv = ~(v0Val[w] as number);
                  if (inv === 0) continue;
                  const base = w << 5;
                  if (inv === -1) {
                    outVals.fill(fill, base, base + 32);
                  } else {
                    while (inv !== 0) {
                      const lsb = inv & -inv;
                      outVals[base + (31 - Math.clz32(lsb))] = fill;
                      inv ^= lsb;
                    }
                  }
                }
                if (tail > 0) {
                  let inv = ~(v0Val[fullWords] as number) & tailMask;
                  const base = fullWords << 5;
                  while (inv !== 0) {
                    const lsb = inv & -inv;
                    outVals[base + (31 - Math.clz32(lsb))] = fill;
                    inv ^= lsb;
                  }
                }
              }
              /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
              outVec.length = length;
              outVec.validity = null;
              return outVec;
            }
          }
        }
        const rest = this.#a;
        const restRows = rest.rows;
        let restCount = 0;
        if (rows === null) {
          const length = batch.length;
          const fullWords = length >>> 5;
          for (let w = 0; w < fullWords; w++) {
            let inv = ~(v0Val[w] ?? 0);
            if (inv === 0) continue;
            const base = w << 5;
            while (inv !== 0) {
              const lsb = inv & -inv;
              restRows[restCount++] = base + (31 - Math.clz32(lsb));
              inv ^= lsb;
            }
          }
          const tail = length & 31;
          if (tail > 0) {
            const base = fullWords << 5;
            let inv = ~(v0Val[fullWords] ?? 0) & ((1 << tail) - 1);
            while (inv !== 0) {
              const lsb = inv & -inv;
              restRows[restCount++] = base + (31 - Math.clz32(lsb));
              inv ^= lsb;
            }
          }
        } else {
          const source = rows.rows;
          const count = rows.count;
          for (let k = 0; k < count; k++) {
            const i = source[k] ?? 0;
            if (((v0Val[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) restRows[restCount++] = i;
          }
        }
        if (restCount === 0) {
          return v0.type === this.type && v0.length === batch.length
            ? v0
            : { ...v0, type: this.type, length: batch.length };
        }
        rest.count = restCount;
        const arg1 = this.args[1];
        if (arg1 !== undefined) {
          const v1 = arg1.evaluate(batch, rest);
          const src1 = numberArray(v1);
          if (src1 !== null && allValid(v1)) {
            const outVec = target.vector;
            const outVals = target.values;
            if (rows === null) {
              outVals.set((src0 as Float64Array).subarray(0, batch.length));
            } else {
              const source = rows.rows;
              const count = rows.count;
              for (let k = 0; k < count; k++) {
                const i = source[k] ?? 0;
                outVals[i] = src0[i] ?? 0;
              }
            }
            if (v1.form === "constant") {
              const fill = src1[0] ?? 0;
              for (let k = 0; k < restCount; k++) outVals[restRows[k] ?? 0] = fill;
            } else {
              for (let k = 0; k < restCount; k++) {
                const i = restRows[k] ?? 0;
                outVals[i] = src1[i] ?? 0;
              }
            }
            outVec.length = batch.length;
            outVec.validity = null;
            return outVec;
          }
          // Fall through to general Assembler with v0/v1 already evaluated (never re-evaluate!).
          const parts = this.#parts;
          parts.reset();
          const kept0 = this.#kept[0];
          const kept1 = this.#kept[1];
          const miss = this.#b;
          if (kept0 !== undefined && kept1 !== undefined) {
            kept0.count = 0;
            const source = rows === null ? IDENTITY : rows.rows;
            const count = rows === null ? batch.length : rows.count;
            for (let k = 0; k < count; k++) {
              const i = source[k] ?? 0;
              if (((v0Val[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) kept0.rows[kept0.count++] = i;
            }
            if (kept0.count > 0) parts.push(v0, kept0);
            kept1.count = 0;
            miss.count = 0;
            for (let k = 0; k < restCount; k++) {
              const i = restRows[k] ?? 0;
              if (isValidSlot(v1, i)) kept1.rows[kept1.count++] = i;
              else miss.rows[miss.count++] = i;
            }
            if (kept1.count > 0) parts.push(v1, kept1);
            return this.#assembler.assemble(
              batch.length,
              parts.list,
              miss.count > 0 ? miss : null,
              true,
            );
          }
        }
      }
    }

    const parts = this.#parts;
    parts.reset();
    let pending: Selection | null = rows;
    let rest = this.#a;
    for (let a = 0; a < this.args.length; a++) {
      const arg = this.args[a];
      if (arg === undefined) break;
      if (pending !== null && pending.count === 0) break;
      const value = a === 0 ? v0 : arg.evaluate(batch, pending);
      const kept = this.#kept[a];
      if (kept === undefined) break;
      const source = pending === null ? IDENTITY : pending.rows;
      const count = pending === null ? batch.length : pending.count;
      kept.count = 0;
      rest.count = 0;
      for (let k = 0; k < count; k++) {
        const i = source[k] ?? 0;
        if (isValidSlot(value, i)) kept.rows[kept.count++] = i;
        else rest.rows[rest.count++] = i;
      }
      if (kept.count > 0) parts.push(value, kept);
      pending = rest;
      rest = rest === this.#a ? this.#b : this.#a;
    }
    const missing = pending !== null && pending.count > 0 ? pending : null;
    return this.#assembler.assemble(batch.length, parts.list, missing, true);
  }
}

export function compileCase(
  type: PhysicalType,
  branches: ReadonlyArray<{ readonly when: Compiled; readonly then: Compiled }>,
  otherwise: Compiled | null,
  arena: OutputArena,
): Compiled {
  return new CaseNode(type, branches, otherwise, arena);
}

export function compileCoalesce(
  type: PhysicalType,
  args: readonly Compiled[],
  arena: OutputArena,
  constSecond = false,
): Compiled {
  return new CoalesceNode(type, args, arena, constSecond);
}
