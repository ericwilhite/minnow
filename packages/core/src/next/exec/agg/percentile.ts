/** Fully prepaid numeric percentiles: hash keys once, scatter values per group, select ranks.
 * No transition state is combined or reassociated. Unknown/big workspaces use ordered-set.ts.
 */
import { noRoom } from "../errors.js";
import type { Rel } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import { BATCH_ROWS, type Batch, type FlatVector, type Vector } from "../../vector/vector.js";
import { ExecutionError } from "../errors.js";
import { type CompileContext } from "../kernels/compile.js";
import {
  countIn,
  rowsIn,
  slotOf,
  isValidSlot,
  type Compiled,
  type OutputVector,
} from "../kernels/vectors.js";
import { type Operator, type PushResult, YIELD_INTERVAL_MS } from "../pipeline.js";
import { Slice, runSliced, type SlicedJob } from "../slices.js";
import { Charged, GroupTable } from "./groups.js";
import {
  decimalNumber,
  decimalNumbers,
  fitsNumber,
  type DecimalNumbers,
} from "./decimal-number.js";
import { orderedSetArguments } from "./ordered-set.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;
const EMPTY: Batch = { length: 1, selection: null, columns: [] };
const SELECT_STEP_BUDGET = 65536;

interface SelectState {
  lo: number;
  hi: number;
  depth: number;
}

/** Partition NaNs out of `(values[from .. to)` in one pass; returns the split index.
 * Ascending places NaNs in `[split .. to)`; descending places NaNs in `[from .. split)`.
 */
function partitionNaNs(
  values: Float64Array,
  from: number,
  to: number,
  descending: boolean,
): number {
  if (descending) {
    let split = from;
    for (let i = from; i < to; i++) {
      const v = values[i] ?? 0;
      if (v !== v) {
        values[i] = values[split] ?? 0;
        values[split++] = v;
      }
    }
    return split;
  }
  let split = to;
  for (let i = from; i < split;) {
    const v = values[i] ?? 0;
    if (v !== v) {
      values[i] = values[--split] ?? 0;
      values[split] = v;
    } else {
      i++;
    }
  }
  return split;
}

/** Synchronous insertion sort on NaN-free `(values[lo .. hi)`. */
function insertionSortPure(
  values: Float64Array,
  lo: number,
  hi: number,
  descending: boolean,
): void {
  if (descending) {
    for (let i = lo + 1; i < hi; i++) {
      const v = values[i] ?? 0;
      let j = i - 1;
      while (j >= lo && (values[j] ?? 0) < v) {
        values[j + 1] = values[j] ?? 0;
        j--;
      }
      values[j + 1] = v;
    }
  } else {
    for (let i = lo + 1; i < hi; i++) {
      const v = values[i] ?? 0;
      let j = i - 1;
      while (j >= lo && (values[j] ?? 0) > v) {
        values[j + 1] = values[j] ?? 0;
        j--;
      }
      values[j + 1] = v;
    }
  }
}

/** Synchronous heapsort fallback on NaN-free `(values[lo .. hi)` with bounded-slice yielding. */
function* heapsortPure(
  values: Float64Array,
  lo: number,
  hi: number,
  descending: boolean,
  slice: Slice,
): SlicedJob<void> {
  const n = hi - lo;
  let ticks = 0;
  const sift = (root: number, size: number): void => {
    if (descending) {
      for (;;) {
        let child = 2 * root + 1;
        if (child >= size) return;
        let cv = values[lo + child] ?? 0;
        if (child + 1 < size) {
          const rv = values[lo + child + 1] ?? 0;
          if (rv < cv) {
            child++;
            cv = rv;
          }
        }
        const rv = values[lo + root] ?? 0;
        if (rv <= cv) return;
        values[lo + root] = cv;
        values[lo + child] = rv;
        root = child;
      }
    } else {
      for (;;) {
        let child = 2 * root + 1;
        if (child >= size) return;
        let cv = values[lo + child] ?? 0;
        if (child + 1 < size) {
          const rv = values[lo + child + 1] ?? 0;
          if (rv > cv) {
            child++;
            cv = rv;
          }
        }
        const rv = values[lo + root] ?? 0;
        if (rv >= cv) return;
        values[lo + root] = cv;
        values[lo + child] = rv;
        root = child;
      }
    }
  };
  for (let i = (n >>> 1) - 1; i >= 0; i--) {
    sift(i, n);
    if ((++ticks & 1023) === 0 && slice.due()) yield;
  }
  for (let i = n - 1; i > 0; i--) {
    const tmp = values[lo] ?? 0;
    values[lo] = values[lo + i] ?? 0;
    values[lo + i] = tmp;
    sift(0, i);
    if ((++ticks & 1023) === 0 && slice.due()) yield;
  }
}

/** Synchronous Floyd-Rivest / Hoare introselect step on NaN-free `values[state.lo .. state.hi)`.
 * Returns 1 when `values[rank]` is in final position, -1 when heapsort fallback is needed,
 * or 0 when `budget` is exhausted and caller should check cooperative yield.
 */
function selectPureStep(
  values: Float64Array,
  state: SelectState,
  rank: number,
  descending: boolean,
  budget: number,
): number {
  let left = state.lo;
  let right = state.hi - 1;
  let depth = state.depth;
  let work = 0;
  if (descending) {
    while (right - left >= 16) {
      if (work >= budget) {
        state.lo = left;
        state.hi = right + 1;
        state.depth = depth;
        return 0;
      }
      if (--depth < 0) {
        state.lo = left;
        state.hi = right + 1;
        state.depth = depth;
        return -1;
      }
      const n = right - left + 1;
      if (n > 600) {
        const m = rank - left + 1;
        const z = Math.log(n);
        const s = 0.5 * Math.exp((2 * z) / 3);
        const sd = 0.5 * Math.sqrt((z * s * (n - s)) / n) * (m - n * 0.5 < 0 ? -1 : 1);
        const newLeft = Math.max(left, Math.floor(rank - (m * s) / n + sd));
        const newRight = Math.min(right, Math.floor(rank + ((n - m) * s) / n + sd));
        const sub: SelectState = {
          lo: newLeft,
          hi: newRight + 1,
          depth: Math.max(depth, 16),
        };
        const subRes = selectPureStep(values, sub, rank, true, Number.MAX_SAFE_INTEGER);
        if (subRes !== 1) {
          state.lo = left;
          state.hi = right + 1;
          state.depth = subRes === -1 ? -1 : depth;
          return subRes;
        }
        work += newRight - newLeft + 1;
        const t = values[rank] ?? 0;
        let i = left;
        let j = right;
        values[rank] = values[left] ?? 0;
        values[left] = t;
        if ((values[right] ?? 0) < t) {
          values[left] = values[right] ?? 0;
          values[right] = t;
        }
        while (i < j) {
          const tmp = values[i] ?? 0;
          values[i] = values[j] ?? 0;
          values[j] = tmp;
          i++;
          j--;
          while ((values[i] ?? 0) > t) i++;
          while ((values[j] ?? 0) < t) j--;
        }
        if ((values[left] ?? 0) === t) {
          values[left] = values[j] ?? 0;
          values[j] = t;
        } else {
          j++;
          values[right] = values[j] ?? 0;
          values[j] = t;
        }
        work += n;
        if (j <= rank) left = j + 1;
        if (rank <= j) right = j - 1;
        continue;
      }
      work += n;
      const mid = left + ((right - left) >>> 1);
      // Order left >= mid >= right, then move median to left + 1 so left and right are sentinels.
      let a = values[left] ?? 0;
      let b = values[mid] ?? 0;
      let c = values[right] ?? 0;
      if (a < b) {
        const t = a;
        a = b;
        b = t;
      }
      if (b < c) {
        const t = b;
        b = c;
        c = t;
        if (a < b) {
          const t2 = a;
          a = b;
          b = t2;
        }
      }
      values[left] = a;
      values[mid] = values[left + 1] ?? 0;
      values[left + 1] = b;
      values[right] = c;
      const pivot = b;
      let i = left + 1;
      let j = right;
      for (;;) {
        do {
          i++;
        } while ((values[i] ?? 0) > pivot);
        do {
          j--;
        } while ((values[j] ?? 0) < pivot);
        if (i >= j) break;
        const t = values[i] ?? 0;
        values[i] = values[j] ?? 0;
        values[j] = t;
      }
      values[left + 1] = values[j] ?? 0;
      values[j] = pivot;
      if (rank < j) right = j - 1;
      else if (rank > j) left = j + 1;
      else {
        state.lo = rank;
        state.hi = rank + 1;
        return 1;
      }
    }
  } else {
    while (right - left >= 16) {
      if (work >= budget) {
        state.lo = left;
        state.hi = right + 1;
        state.depth = depth;
        return 0;
      }
      if (--depth < 0) {
        state.lo = left;
        state.hi = right + 1;
        state.depth = depth;
        return -1;
      }
      const n = right - left + 1;
      if (n > 600) {
        const m = rank - left + 1;
        const z = Math.log(n);
        const s = 0.5 * Math.exp((2 * z) / 3);
        const sd = 0.5 * Math.sqrt((z * s * (n - s)) / n) * (m - n * 0.5 < 0 ? -1 : 1);
        const newLeft = Math.max(left, Math.floor(rank - (m * s) / n + sd));
        const newRight = Math.min(right, Math.floor(rank + ((n - m) * s) / n + sd));
        const sub: SelectState = {
          lo: newLeft,
          hi: newRight + 1,
          depth: Math.max(depth, 16),
        };
        const subRes = selectPureStep(values, sub, rank, false, Number.MAX_SAFE_INTEGER);
        if (subRes !== 1) {
          state.lo = left;
          state.hi = right + 1;
          state.depth = subRes === -1 ? -1 : depth;
          return subRes;
        }
        work += newRight - newLeft + 1;
        const t = values[rank] ?? 0;
        let i = left;
        let j = right;
        values[rank] = values[left] ?? 0;
        values[left] = t;
        if ((values[right] ?? 0) > t) {
          values[left] = values[right] ?? 0;
          values[right] = t;
        }
        while (i < j) {
          const tmp = values[i] ?? 0;
          values[i] = values[j] ?? 0;
          values[j] = tmp;
          i++;
          j--;
          while ((values[i] ?? 0) < t) i++;
          while ((values[j] ?? 0) > t) j--;
        }
        if ((values[left] ?? 0) === t) {
          values[left] = values[j] ?? 0;
          values[j] = t;
        } else {
          j++;
          values[right] = values[j] ?? 0;
          values[j] = t;
        }
        work += n;
        if (j <= rank) left = j + 1;
        if (rank <= j) right = j - 1;
        continue;
      }
      work += n;
      const mid = left + ((right - left) >>> 1);
      // Order left <= mid <= right, then move median to left + 1 so left and right are sentinels.
      let a = values[left] ?? 0;
      let b = values[mid] ?? 0;
      let c = values[right] ?? 0;
      if (a > b) {
        const t = a;
        a = b;
        b = t;
      }
      if (b > c) {
        const t = b;
        b = c;
        c = t;
        if (a > b) {
          const t2 = a;
          a = b;
          b = t2;
        }
      }
      values[left] = a;
      values[mid] = values[left + 1] ?? 0;
      values[left + 1] = b;
      values[right] = c;
      const pivot = b;
      let i = left + 1;
      let j = right;
      for (;;) {
        do {
          i++;
        } while ((values[i] ?? 0) < pivot);
        do {
          j--;
        } while ((values[j] ?? 0) > pivot);
        if (i >= j) break;
        const t = values[i] ?? 0;
        values[i] = values[j] ?? 0;
        values[j] = t;
      }
      values[left + 1] = values[j] ?? 0;
      values[j] = pivot;
      if (rank < j) right = j - 1;
      else if (rank > j) left = j + 1;
      else {
        state.lo = rank;
        state.hi = rank + 1;
        return 1;
      }
    }
  }
  if (right > left) insertionSortPure(values, left, right + 1, descending);
  state.lo = rank;
  state.hi = rank + 1;
  return 1;
}

/** Synchronous extreme scan on NaN-free `(values[from .. to)`: min if ascending, max if descending. */
function extremePure(values: Float64Array, from: number, to: number, descending: boolean): number {
  let best = values[from] ?? 0;
  if (descending) {
    for (let i = from + 1; i < to; i++) {
      const v = values[i] ?? 0;
      if (v > best) best = v;
    }
  } else {
    for (let i = from + 1; i < to; i++) {
      const v = values[i] ?? 0;
      if (v < best) best = v;
    }
  }
  return best;
}

function countAllChunk(ids: Int32Array, counts: Int32Array, from: number, to: number): void {
  for (let row = from; row < to; row++) {
    const id = ids[row] ?? 0;
    counts[id] = (counts[id] ?? 0) + 1;
  }
}

function countValidChunk(
  ids: Int32Array,
  valid: Uint8Array,
  counts: Int32Array,
  from: number,
  to: number,
): void {
  for (let row = from; row < to; row++) {
    if (valid[row]) {
      const id = ids[row] ?? 0;
      counts[id] = (counts[id] ?? 0) + 1;
    }
  }
}

function scatterAllChunk(
  ids: Int32Array,
  values: Float64Array,
  heads: Int32Array,
  scratch: Float64Array,
  from: number,
  to: number,
  checkNaN: boolean,
): boolean {
  let hasNaN = false;
  if (checkNaN) {
    for (let row = from; row < to; row++) {
      const id = ids[row] ?? 0;
      const head = heads[id] ?? 0;
      const v = values[row] ?? 0;
      if (v !== v) hasNaN = true;
      scratch[head] = v;
      heads[id] = head + 1;
    }
  } else {
    for (let row = from; row < to; row++) {
      const id = ids[row] ?? 0;
      const head = heads[id] ?? 0;
      scratch[head] = values[row] ?? 0;
      heads[id] = head + 1;
    }
  }
  return hasNaN;
}

function scatterValidChunk(
  ids: Int32Array,
  valid: Uint8Array,
  values: Float64Array,
  heads: Int32Array,
  scratch: Float64Array,
  from: number,
  to: number,
  checkNaN: boolean,
): boolean {
  let hasNaN = false;
  if (checkNaN) {
    for (let row = from; row < to; row++) {
      if (valid[row]) {
        const id = ids[row] ?? 0;
        const head = heads[id] ?? 0;
        const v = values[row] ?? 0;
        if (v !== v) hasNaN = true;
        scratch[head] = v;
        heads[id] = head + 1;
      }
    }
  } else {
    for (let row = from; row < to; row++) {
      if (valid[row]) {
        const id = ids[row] ?? 0;
        const head = heads[id] ?? 0;
        scratch[head] = values[row] ?? 0;
        heads[id] = head + 1;
      }
    }
  }
  return hasNaN;
}

/** Whether a number holds every value of the type exactly, and compares as the value does. */
function numberHolds(type: PhysicalType | undefined): boolean {
  switch (type?.kind) {
    case "float64":
    case "int32":
    case "date":
      return true;
    case "decimal":
      return fitsNumber(type);
    default:
      return false;
  }
}

export function supportsPercentile(rel: AggregateRel, input: readonly PhysicalType[]): boolean {
  return (
    rel.groupingSets === null &&
    rel.aggregates.length > 0 &&
    rel.aggregates.length <= 8 &&
    rel.aggregates.every((call) => {
      const order = call.orderBy[0];
      return (
        (call.fn === "percentile_cont" || call.fn === "percentile_disc") &&
        !call.distinct &&
        call.filter === null &&
        call.orderBy.length === 1 &&
        order?.expr.op === "column" &&
        numberHolds(input[order.expr.index]) &&
        (call.fn !== "percentile_cont" || order.expr.type.kind === "float64")
      );
    })
  );
}

export interface PercentileBound {
  readonly rows: number;
  readonly groups: number;
  readonly keyMinimum: number;
}
/** Values+validity per call, row group ids, shared partition workspace, group offsets,
 * and output/constructor overhead. The independently proved keyMinimum covers GroupTable.
 */
export function percentileMinimum(
  rel: AggregateRel,
  bound: PercentileBound,
  compiler: number,
): number {
  if (
    !Number.isSafeInteger(bound.rows) ||
    bound.rows < 0 ||
    bound.rows > 2 ** 21 ||
    !Number.isSafeInteger(bound.groups) ||
    bound.groups < 1 ||
    bound.groups > 1024
  )
    throw new RangeError("Invalid percentile certificate");
  return (
    compiler +
    bound.keyMinimum +
    bound.rows * (12 + 9 * rel.aggregates.length) +
    9 * bound.groups * rel.aggregates.length +
    256 * 1024 +
    32 * (bound.groups + 1)
  );
}

export class PercentileOperator implements Operator {
  readonly #memory: Charged;
  readonly #groups: GroupTable | null;
  readonly #ids: Int32Array;
  readonly #batchIds: Int32Array;
  readonly #values: Float64Array[] = [];
  readonly #valid: Uint8Array[] = [];
  readonly #hasNull: boolean[] = [];
  readonly #mayBeNaN: boolean[] = [];
  readonly #scratch: Float64Array;
  readonly #counts: Int32Array;
  readonly #offsets: Int32Array;
  readonly #heads: Int32Array;
  readonly #fractions: Array<Compiled | null>;
  readonly #output: OutputVector[];
  readonly #decimals: Array<DecimalNumbers | null>;
  readonly #keys: Vector[] = [];
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  #rows = 0;
  #pending: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;
  #closed = false;
  #outputHeld = 0;
  constructor(
    readonly rel: AggregateRel,
    readonly context: CompileContext,
    readonly charge: ByteCharge,
    readonly bound: PercentileBound,
    readonly signal: AbortSignal,
    readonly downstream: Operator,
  ) {
    this.#memory = new Charged(charge);
    this.#fractions = orderedSetArguments(rel, context);
    this.#groups = rel.groupBy.length
      ? new GroupTable(
          rel.groupBy.map((i) => {
            const type = context.input[i];
            if (!type) throw new TypeError("Missing percentile group type");
            return type;
          }),
          charge,
        )
      : null;
    try {
      this.#ids = this.#memory.make(Int32Array, bound.rows);
      this.#batchIds = this.#memory.make(Int32Array, BATCH_ROWS);
      this.#scratch = this.#memory.make(Float64Array, bound.rows);
      this.#counts = this.#memory.make(Int32Array, bound.groups + 1);
      this.#offsets = this.#memory.make(Int32Array, bound.groups + 1);
      this.#heads = this.#memory.make(Int32Array, bound.groups + 1);
      for (const call of rel.aggregates) {
        this.#values.push(this.#memory.make(Float64Array, bound.rows));
        this.#valid.push(this.#memory.make(Uint8Array, bound.rows));
        this.#hasNull.push(false);
        const order = call.orderBy[0];
        const kind =
          order?.expr.op === "column" ? context.input[order.expr.index]?.kind : undefined;
        this.#mayBeNaN.push(kind === "float64" || kind === "decimal");
      }
      // A NUMERIC result is held as its number, and written as one after that.
      this.#output = rel.aggregates.map((call) =>
        context.arena.flat(call.type.kind === "decimal" ? { kind: "float64" } : call.type),
      );
      this.#decimals = rel.aggregates.map((call) =>
        call.type.kind === "decimal"
          ? decimalNumbers(
              call.type,
              this.#memory.make(Float64Array, bound.groups),
              this.#memory.make(Uint8Array, bound.groups),
            )
          : null,
      );
    } catch (error) {
      this.#close();
      throw error;
    }
  }
  #check(): void {
    if (this.#aborted) throw this.#reason;
    this.signal.throwIfAborted();
  }
  push(batch: Batch): PushResult {
    this.#check();
    const count = countIn(batch.selection, batch.length),
      rows = rowsIn(batch.selection);
    if (this.#rows + count > this.bound.rows)
      throw new Error("Percentile row certificate exceeded");
    this.#keys.length = 0;
    for (const column of this.rel.groupBy) {
      const v = batch.columns[column];
      if (!v) throw new TypeError("Missing group key");
      this.#keys.push(v);
    }
    this.#groups?.assign(this.#keys, batch.length, batch.selection, this.#batchIds);
    this.#keys.length = 0;
    if ((this.#groups?.groupCount ?? 1) > this.bound.groups)
      throw new Error("Percentile group certificate exceeded");
    if (this.#groups && batch.selection === null)
      this.#ids.set(this.#batchIds.subarray(0, count), this.#rows);
    else if (this.#groups)
      for (let k = 0; k < count; k++) this.#ids[this.#rows + k] = this.#batchIds[rows[k] ?? 0] ?? 0;
    const base = this.#rows;
    for (let c = 0; c < this.rel.aggregates.length; c++) {
      const order = this.rel.aggregates[c]?.orderBy[0]?.expr;
      if (order?.op !== "column") throw new TypeError("Missing ordered percentile input");
      const v = batch.columns[order.index],
        values = this.#values[c],
        valid = this.#valid[c];
      if (!v || !values || !valid) throw new TypeError("Missing percentile input");
      const type = this.context.input[order.index];
      const source =
        v.form === "flat" && (v.data.layout === "i32" || v.data.layout === "f64")
          ? v.data.values
          : null;
      if (source && v.form === "flat" && v.validity === null && batch.selection === null) {
        values.set(source.subarray(0, count), base);
        if (this.#hasNull[c]) valid.fill(1, base, base + count);
        continue;
      }
      let hasNull = this.#hasNull[c] ?? false;
      for (let k = 0; k < count; k++) {
        const row = rows[k] ?? 0;
        if (!isValidSlot(v, row)) {
          if (!hasNull) {
            hasNull = true;
            this.#hasNull[c] = true;
            valid.fill(1, 0, base + k);
          }
          continue;
        }
        if (source) values[base + k] = source[row] ?? NaN;
        else {
          const [flat, at] = slotOf(v, row),
            data = flat.data;
          if (data.layout === "decimal")
            values[base + k] = type?.kind === "decimal" ? decimalNumber(data, at, type) : NaN;
          else if (data.layout === "i32" || data.layout === "f64")
            values[base + k] = data.values[at] ?? NaN;
          else throw new TypeError("Invalid percentile layout");
        }
        if (hasNull) valid[base + k] = 1;
      }
    }
    this.#rows = base + count;
    return "ready";
  }
  async ready(): Promise<void> {
    this.#check();
    if (this.#pending) await this.#pending;
  }
  finish(): Promise<void> {
    this.#check();
    if (this.#pending) throw new TypeError("Percentile finish already started");
    // Install the owned cleanup promise before executing a job that can call downstream
    // and cancel reentrantly. Every suspension retains state/output charges until settlement.
    this.#pending = Promise.resolve()
      .then(() => {
        this.#check();
        return runSliced(this.#emit(), this.#slice, () => this.#check());
      })
      .finally(() => this.#close());
    return this.#pending;
  }
  *#selectPure(
    values: Float64Array,
    from: number,
    to: number,
    rank: number,
    descending: boolean,
  ): SlicedJob<number> {
    if (to - from <= 1) return values[rank] ?? 0;
    const state: SelectState = {
      lo: from,
      hi: to,
      depth: 2 * Math.ceil(Math.log2(to - from + 1)),
    };
    for (;;) {
      const done = selectPureStep(values, state, rank, descending, SELECT_STEP_BUDGET);
      if (done === 1) return values[rank] ?? 0;
      if (done === -1) {
        yield* heapsortPure(values, state.lo, state.hi, descending, this.#slice);
        return values[rank] ?? 0;
      }
      if (this.#slice.due()) yield;
    }
  }
  *#emit(): SlicedJob<void> {
    const groups = this.#groups?.groupCount ?? 1;
    const totalRows = this.#rows;
    let countsAreAllRows = false;
    for (let c = 0; c < this.rel.aggregates.length; c++) {
      const call = this.rel.aggregates[c],
        compiled = this.#fractions[c],
        output = this.#output[c],
        values = this.#values[c],
        valid = this.#valid[c];
      if (!call || !compiled || !output || !values || !valid)
        throw new TypeError("Missing percentile state");
      const descending = call.orderBy[0]?.direction === "desc";
      const hasNull = this.#hasNull[c] ?? false;
      const checkNaN = this.#mayBeNaN[c] ?? true;
      let hasNaN = false;
      let workBuf: Float64Array;
      if (this.#groups === null && !hasNull) {
        // Single group without NULLs: select directly on `values` without scatter copy.
        this.#counts[0] = totalRows;
        this.#offsets[0] = 0;
        this.#offsets[1] = totalRows;
        countsAreAllRows = true;
        workBuf = values;
        if (checkNaN) {
          for (let at = 0; at < totalRows; at += 8192) {
            const end = Math.min(at + 8192, totalRows);
            for (let row = at; row < end; row++) {
              const v = values[row] ?? 0;
              if (v !== v) {
                hasNaN = true;
                break;
              }
            }
            if (hasNaN) break;
            if (this.#slice.due()) yield;
          }
        }
      } else {
        if (!hasNull && countsAreAllRows) {
          // Reuse identical group counts and offsets from an earlier non-null aggregate.
        } else {
          this.#counts.fill(0, 0, groups + 1);
          this.#offsets.fill(0, 0, groups + 1);
          for (let at = 0; at < totalRows; at += 8192) {
            const end = Math.min(at + 8192, totalRows);
            if (hasNull) countValidChunk(this.#ids, valid, this.#counts, at, end);
            else countAllChunk(this.#ids, this.#counts, at, end);
            if (this.#slice.due()) yield;
          }
          for (let g = 0; g < groups; g++)
            this.#offsets[g + 1] = (this.#offsets[g] ?? 0) + (this.#counts[g] ?? 0);
          countsAreAllRows = !hasNull;
        }
        this.#heads.set(this.#offsets.subarray(0, groups + 1));
        for (let at = 0; at < totalRows; at += 8192) {
          const end = Math.min(at + 8192, totalRows);
          const chunkNaN = hasNull
            ? scatterValidChunk(
                this.#ids,
                valid,
                values,
                this.#heads,
                this.#scratch,
                at,
                end,
                checkNaN && !hasNaN,
              )
            : scatterAllChunk(
                this.#ids,
                values,
                this.#heads,
                this.#scratch,
                at,
                end,
                checkNaN && !hasNaN,
              );
          if (chunkNaN) hasNaN = true;
          if (this.#slice.due()) yield;
        }
        workBuf = this.#scratch;
      }
      output.vector.length = groups;
      output.validity.fill(0);
      output.vector.validity = output.validity;
      const outData = output.vector.data;
      if (outData.layout !== "i32" && outData.layout !== "f64")
        throw new TypeError("Percentile result layout");
      const outValues = outData.values;
      for (let g = 0; g < groups; g++) {
        this.#check();
        const fraction = compiled.evaluate(EMPTY, null);
        if (!isValidSlot(fraction, 0)) continue;
        const [f, at] = slotOf(fraction, 0);
        if (f.data.layout !== "f64") throw new TypeError("Percentile fraction layout");
        const p = f.data.values[at] ?? NaN;
        if (!(p >= 0 && p <= 1))
          throw new ExecutionError(
            "percentile value is not between 0 and 1",
            "MINNOW_PERCENTILE_RANGE",
            "22003",
          );
        const count = this.#counts[g] ?? 0,
          from = this.#offsets[g] ?? 0;
        if (count === 0) continue;
        const to = from + count;
        const position = p * (count - 1),
          low =
            call.fn === "percentile_disc"
              ? Math.max(Math.ceil(p * count), 1) - 1
              : Math.floor(position),
          high = call.fn === "percentile_disc" ? low : Math.ceil(position);
        const rankLow = from + low;
        const rankHigh = from + high;
        let lower: number;
        let upper: number;
        if (!hasNaN) {
          lower = yield* this.#selectPure(workBuf, from, to, rankLow, descending);
          upper = low === high ? lower : extremePure(workBuf, rankLow + 1, to, descending);
        } else if (!descending) {
          const split = partitionNaNs(workBuf, from, to, false);
          if (rankLow >= split) {
            lower = NaN;
            upper = NaN;
          } else {
            lower = yield* this.#selectPure(workBuf, from, split, rankLow, false);
            upper =
              low === high
                ? lower
                : rankHigh >= split
                  ? NaN
                  : extremePure(workBuf, rankLow + 1, split, false);
          }
        } else {
          const split = partitionNaNs(workBuf, from, to, true);
          if (rankLow < split) {
            lower = NaN;
            upper = low === high || rankHigh < split ? NaN : extremePure(workBuf, split, to, true);
          } else {
            lower = yield* this.#selectPure(workBuf, split, to, rankLow, true);
            upper = low === high ? lower : extremePure(workBuf, rankLow + 1, to, true);
          }
        }
        const value =
          low === high ? lower : lower + (position - Math.floor(position)) * (upper - lower);
        outValues[g] = value;
        this.#decimals[c]?.set(g, value);
        output.validity[g >>> 5] = (output.validity[g >>> 5] ?? 0) | (1 << (g & 31));
        if (this.#slice.due()) yield;
      }
    }
    this.#check();
    if (groups) {
      let bytes = 0;
      for (let c = 0; c < this.rel.groupBy.length; c++)
        bytes += this.#groups?.keyBytes(c, 0, groups) ?? 0;
      if (!this.charge.allocate(bytes)) throw noRoom("aggregate", bytes, "a batch of results");
      this.#outputHeld = bytes;
      const columns: FlatVector[] = [];
      for (let c = 0; c < this.rel.groupBy.length; c++) {
        const v = this.#groups?.emitKey(c, 0, groups);
        if (v) columns.push(v);
      }
      for (const [c, out] of this.#output.entries()) {
        const decimal = this.#decimals[c]?.vector;
        columns.push(
          decimal === undefined
            ? out.vector
            : { ...decimal, length: groups, validity: out.vector.validity },
        );
      }
      if (this.downstream.push({ length: groups, columns, selection: null }) === "blocked")
        yield this.downstream.ready();
      this.#check();
      this.charge.free(this.#outputHeld);
      this.#outputHeld = 0;
    }
    const finished = this.downstream.finish();
    if (finished) yield Promise.resolve(finished);
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    try {
      this.downstream.abort(reason);
    } finally {
      if (!this.#pending) this.#close();
    }
  }
  get closed(): Promise<void> {
    return this.#pending ?? Promise.resolve();
  }
  #close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#keys.length = 0;
    this.#groups?.close();
    this.#memory.close();
    if (this.#outputHeld) this.charge.free(this.#outputHeld);
    this.#outputHeld = 0;
  }
}
