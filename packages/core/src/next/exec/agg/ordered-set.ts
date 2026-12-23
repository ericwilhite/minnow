/** Ordered-set accumulation: shared external sorts, one group at a time, no unbounded group arrays. */
import type { AggregateCall, Rel } from "../../ir/ir.js";
import type { Grant } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import { BATCH_ROWS, type Batch, type FlatVector, type Vector } from "../../vector/vector.js";
import {
  decimalNumber,
  decimalNumbers,
  fitsNumber,
  type DecimalNumbers,
} from "./decimal-number.js";
import { GroupSort } from "./group-sort.js";
import { SortGrants } from "./sort-grants.js";
import { ValueCounts } from "./value-counts.js";
import { ColumnStore, nullConstant } from "../column-store.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import { compileExpr, type CompileContext } from "../kernels/compile.js";
import { isValidSlot, slotOf, type Compiled } from "../kernels/vectors.js";
import {
  afterYield,
  yieldTask,
  YIELD_INTERVAL_MS,
  type Operator,
  type PushResult,
} from "../pipeline.js";
import { Slice } from "../slices.js";
import { ROW_BATCH_BYTES, RowOutput } from "../row-batch.js";
import { keysEqual, needsOperands, type SortColumn } from "../sort-keys.js";
import { SortOperator, sortMinimumBytes, type SortContext } from "../sort.js";
import { Charge, Pool } from "../spill-pool.js";

function present<T>(value: T | undefined): T {
  if (value === undefined) throw new TypeError("Missing ordered-set plan field");
  return value;
}

type AggregateRel = Extract<Rel, { op: "aggregate" }>;
export const isOrderedSet = (call: AggregateCall): boolean =>
  call.fn === "percentile_cont" || call.fn === "percentile_disc" || call.fn === "mode";
const NUMERIC = new Set(["int32", "int64", "float32", "float64", "decimal"]);
const ORDERABLE = new Set([
  "bool",
  "int32",
  "int64",
  "float32",
  "float64",
  "decimal",
  "text",
  "bytes",
  "date",
  "time",
  "timestamp",
  "uuid",
  "interval",
  "enum",
]);
const EMPTY: Batch = { length: 1, columns: [], selection: null };
const POOL_BASE = 1024 * 1024 + ROW_BATCH_BYTES;
/** Two sets of row numbers and a batch of float8, for one call. */
const SCRATCH_BYTES = 12 * BATCH_ROWS;

/** Validate before constructing any breaker, also used during recipe preparation. */
export function orderedSetArguments(
  rel: AggregateRel,
  context: CompileContext,
): Array<Compiled | null> {
  if (rel.groupingSets !== null)
    throw new UnsupportedPlanError("ordered-set grouping sets", { construct: "aggregate" });
  return rel.aggregates.map((call) => {
    const order = call.orderBy[0];
    if (
      !isOrderedSet(call) ||
      call.distinct ||
      call.filter !== null ||
      call.orderBy.length !== 1 ||
      order?.expr.op !== "column"
    )
      throw new UnsupportedPlanError("ordered-set aggregate shape", { construct: "aggregate" });
    if (call.fn === "percentile_cont") {
      if (!NUMERIC.has(order.expr.type.kind))
        throw new UnsupportedPlanError("non-numeric ordered-set input", { construct: "aggregate" });
      if (call.type.kind !== "float64" || order.expr.type.kind !== "float64")
        throw new UnsupportedPlanError("interval interpolation", { construct: "aggregate" });
    } else if (!ORDERABLE.has(order.expr.type.kind)) {
      throw new UnsupportedPlanError("non-orderable ordered-set input", { construct: "aggregate" });
    }
    if (call.fn === "mode") {
      if (call.args.length !== 0) throw new TypeError("mode has no direct arguments");
      return null;
    }
    const fraction = call.args[0];
    if (call.args.length !== 1 || fraction?.type.kind !== "float64")
      throw new TypeError("percentile fraction must be float8");
    // Lowering leaves direct arguments outside its input projection. Explicit IR must do likewise.
    const check = (value: unknown): void => {
      if (value === null || typeof value !== "object") return;
      if ("op" in value && value.op === "column")
        throw new UnsupportedPlanError("column-valued percentile fraction", {
          construct: "aggregate",
        });
      for (const nested of Object.values(value)) check(nested);
    };
    check(fraction);
    return compileExpr(fraction, context);
  });
}

export function orderedSetMinimumBytes(rel: AggregateRel, types: readonly PhysicalType[]): number {
  return (
    sortMinimumBytes(types) +
    POOL_BASE +
    rel.aggregates.reduce(
      (n, call) => n + 128 * 1024 + sortMinimumBytes([present(call.orderBy[0]).expr.type]),
      0,
    )
  );
}

/**
 * One group's values: put in order by `GroupSort` for a percentile, counted for MODE. A group with
 * more different values than `ValueCounts` holds goes on in the sort.
 */
export class OrderedSetAccumulator {
  readonly result: ColumnStore;
  readonly previous: ColumnStore;
  readonly #rows: Uint16Array;
  readonly #sortKey: SortColumn;
  readonly #sorted: GroupSort;
  readonly #counted: ValueCounts | null;
  /** A NUMERIC percentile orders its values as numbers: a batch of them, and the one result. */
  readonly #numbers: (FlatVector & { data: { layout: "f64"; values: Float64Array } }) | null;
  readonly #decimal: DecimalNumbers | null;
  /** Whether this group's values are in `#counted`. */
  #counting: boolean;
  #count = 0;
  #position = 0;
  #low = 0;
  #high = 0;
  #weight = 0;
  #lower = 0;
  #fraction: number | null = null;
  #run = 0;
  #best = 0;
  constructor(
    readonly call: AggregateCall,
    readonly valueType: PhysicalType,
    readonly fraction: Compiled | null,
    readonly host: OrderedSetOperator,
    slot: number,
  ) {
    this.result = new ColumnStore([call.type], host.pool, { chunkRows: 1, targetBytes: Infinity });
    this.previous = new ColumnStore([valueType], host.pool, {
      chunkRows: 1,
      targetBytes: Infinity,
    });
    if (!host.pool.allocate(SCRATCH_BYTES))
      throw new RangeError("Ordered-set row selection not admitted");
    this.#rows = new Uint16Array(BATCH_ROWS);
    const numbers =
      call.fn === "percentile_disc" && valueType.kind === "decimal" && fitsNumber(valueType);
    this.#numbers = numbers
      ? {
          form: "flat",
          type: { kind: "float64" },
          length: BATCH_ROWS,
          validity: null,
          data: { layout: "f64", values: new Float64Array(BATCH_ROWS) },
        }
      : null;
    this.#decimal = numbers
      ? decimalNumbers(valueType, new Float64Array(1), new Uint8Array(1))
      : null;
    const order = present(call.orderBy[0]);
    this.#sortKey = {
      column: 0,
      direction: order.direction,
      nulls: order.nulls,
      collation: order.collation,
    };
    const types = [this.#numbers?.type ?? valueType],
      keys = [this.#sortKey];
    this.#sorted = new GroupSort(
      { types, keys, distinct: null },
      {
        pool: host.pool,
        sortContext: (grant) => host.sortContext(grant),
        resetSort: (grant) => {
          host.resetGrant(grant);
        },
        spilled: () => undefined,
      },
      host.sortGrant(sortMinimumBytes(types), slot),
      (batch) => this.#consume(batch),
    );
    this.#counted =
      call.fn === "mode" && !needsOperands(types, keys)
        ? new ValueCounts(
            valueType,
            this.#sortKey,
            {
              // Never the pool's own room, which the steps that must succeed count on.
              allocate: (bytes) => host.pool.allocate(bytes, Infinity),
              free: (bytes) => {
                host.pool.free(bytes);
              },
            },
            new Uint16Array(BATCH_ROWS),
          )
        : null;
    this.#counting = this.#counted !== null;
  }
  async add(batch: Batch, from: number, count: number): Promise<void> {
    const index = present(this.call.orderBy[0]).expr;
    if (index.op !== "column") throw new TypeError("Missing ordered column");
    const vector = batch.columns[index.index];
    if (!vector) throw new TypeError("Missing ordered input");
    let selected = 0;
    for (let row = from; row < from + count; row++)
      if (isValidSlot(vector, row)) this.#rows[selected++] = row;
    if (selected === 0) return;
    this.#count += selected;
    let taken = 0;
    if (this.#counting && this.#counted !== null) {
      if (this.#counted.add(vector, this.#rows, selected)) return;
      taken = this.#counted.taken;
      this.#counting = false;
      await this.#counted.drain(vector, (held, ids, n) => this.#order(held, ids, n));
    }
    if (taken < selected)
      await this.#order(vector, this.#rows.subarray(taken, selected), selected - taken);
  }
  async #order(vector: Vector, ids: Uint16Array, count: number): Promise<void> {
    if (this.#numbers !== null && this.valueType.kind === "decimal") {
      const { values } = this.#numbers.data;
      for (let k = 0; k < count; k++) {
        const row = ids[k] ?? 0,
          [flat, slot] = slotOf(vector, row);
        if (flat.data.layout !== "decimal") throw new TypeError("Expected NUMERIC values");
        values[row] = decimalNumber(flat.data, slot, this.valueType);
      }
      vector = this.#numbers;
    }
    await this.#sorted.push(
      { length: vector.length, columns: [vector], selection: { rows: ids, count } },
      ids,
      count,
    );
  }
  async emit(): Promise<Vector> {
    this.host.check();
    if (this.fraction !== null) {
      const value = this.fraction.evaluate(EMPTY, null);
      if (isValidSlot(value, 0)) {
        const [flat, slot] = slotOf(value, 0);
        if (flat.data.layout !== "f64") throw new TypeError("Fraction is not float8");
        const f = flat.data.values[slot] ?? NaN;
        if (!(f >= 0 && f <= 1))
          throw new ExecutionError(
            "percentile value is not between 0 and 1",
            "MINNOW_PERCENTILE_RANGE",
            "22003",
          );
        this.#fraction = f;
      }
      const position = (this.#fraction ?? 0) * (this.#count - 1);
      this.#low =
        this.call.fn === "percentile_disc"
          ? Math.max(Math.ceil((this.#fraction ?? 0) * this.#count), 1) - 1
          : Math.floor(position);
      this.#high = this.call.fn === "percentile_disc" ? this.#low : Math.ceil(position);
      this.#weight = position - Math.floor(position);
    }
    if (this.#counting && this.#counted !== null) {
      const most = await this.#counted.most(() => this.host.pace());
      if (most !== null) await this.host.capture(this.result, [most.vector], most.row);
    } else await this.#sorted.finish();
    return this.result.rows === 0 ? nullConstant(this.call.type, 1) : this.result.chunk(0, 0);
  }
  /** Takes the next values of the group in order. */
  async #consume(batch: Batch): Promise<void> {
    await this.host.pace();
    const vector = batch.columns[0];
    if (!vector) throw new TypeError("Missing sorted values");
    const from = this.#position;
    this.#position += batch.length;
    if (this.call.fn === "mode") return this.#runs(vector, batch);
    if (this.#fraction === null) return;
    // A sort gives dense batches, one kept in memory perhaps in input order: no selection either way.
    const has = (rank: number): boolean => rank >= from && rank < this.#position;
    if (this.call.fn === "percentile_disc") {
      if (!has(this.#low)) return;
      const row = this.#low - from;
      if (this.#decimal === null) return this.host.capture(this.result, [vector], row);
      this.#decimal.set(0, this.#number(vector, row));
      return this.host.capture(this.result, [this.#decimal.vector], 0);
    }
    if (has(this.#low)) this.#lower = this.#number(vector, this.#low - from);
    if (has(this.#high)) {
      const value = this.#number(vector, this.#high - from);
      const v = this.host.numericResult;
      v.data.values[0] =
        this.#low === this.#high ? value : this.#lower + (value - this.#lower) * this.#weight;
      await this.host.capture(this.result, [v], 0);
    }
  }
  #number(vector: Vector, row: number): number {
    const [flat, slot] = slotOf(vector, row);
    if (flat.data.layout !== "f64") throw new TypeError("Interpolation requires float8 input");
    return flat.data.values[slot] ?? NaN;
  }
  /** The longest run of equal values, the first of those as long. */
  async #runs(vector: Vector, batch: Batch): Promise<void> {
    for (let row = 0; row < batch.length; row++) {
      if (row % 64 === 0) await this.host.pace();
      const equal =
        this.previous.rows > 0 &&
        keysEqual([this.valueType], [this.#sortKey], this.previous.vectors(), 0, [vector], row);
      this.#run = equal ? this.#run + 1 : 1;
      if (!equal) await this.host.capture(this.previous, [vector], row);
      if (this.#run > this.#best) {
        this.#best = this.#run;
        await this.host.capture(this.result, this.previous.vectors(), 0);
      }
    }
  }
  abort(reason: unknown): void {
    this.#sorted.abort(reason);
  }
  restart(): void {
    this.#count = 0;
    this.#position = 0;
    this.#run = 0;
    this.#best = 0;
    this.#fraction = null;
    this.#sorted.restart();
    this.#counted?.reset();
    this.#counting = this.#counted !== null;
  }
  resetResult(): void {
    this.host.pool.settle();
    this.result.reset(true);
    this.previous.reset(true);
  }
  /** Waits for a sort that still runs, then frees everything. */
  async close(): Promise<void> {
    try {
      await this.#sorted.close();
    } finally {
      this.#counted?.close();
      this.result.close();
      this.previous.close();
      this.host.pool.free(SCRATCH_BYTES);
    }
  }
}

/** Group sort followed by one bounded accumulator per ordered-set call. */
export class OrderedSetOperator implements Operator {
  readonly pool: Pool;
  readonly numericResult: FlatVector & { data: { layout: "f64"; values: Float64Array } };
  readonly #grants: SortGrants;
  readonly #ownGrant: Grant;
  readonly #sortGrant: Grant;
  readonly #sort: SortOperator;
  readonly #accumulators: OrderedSetAccumulator[] = [];
  readonly #keys: ColumnStore;
  readonly #output: RowOutput;
  readonly #keyTypes: readonly PhysicalType[];
  readonly #keyOrder: readonly SortColumn[];
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  #pending: Promise<void> | null = null;
  #started = false;
  #aborted = false;
  #reason: unknown;
  #cleanup: Promise<void> | null = null;

  constructor(
    readonly rel: AggregateRel,
    readonly context: CompileContext,
    readonly shared: SortContext & { readonly loans: readonly Grant[] },
    readonly downstream: Operator,
  ) {
    const fractions = orderedSetArguments(rel, context);
    this.#grants = new SortGrants(shared.grant, shared.loans);
    const ownMinimum = POOL_BASE + rel.aggregates.length * 128 * 1024;
    this.#ownGrant = this.#grants.fork(ownMinimum, 0);
    this.pool = new Pool(new Charge(this.#ownGrant), ownMinimum);
    this.#keyTypes = rel.groupBy.map((i) => present(context.input[i]));
    this.#keyOrder = this.#keyTypes.map((_, column) => ({
      column,
      direction: "asc",
      nulls: "last",
      collation: null,
    }));
    this.#keys = new ColumnStore(this.#keyTypes, this.pool, {
      chunkRows: 1,
      targetBytes: Infinity,
    });
    if (!this.pool.allocate(8)) throw new RangeError("Ordered-set output not admitted");
    this.numericResult = {
      form: "flat",
      type: { kind: "float64" },
      length: 1,
      validity: null,
      data: { layout: "f64", values: new Float64Array(1) },
    };
    for (let i = 0; i < rel.aggregates.length; i++) {
      const call = present(rel.aggregates[i]);
      this.#accumulators.push(
        new OrderedSetAccumulator(
          call,
          present(call.orderBy[0]).expr.type,
          fractions[i] ?? null,
          this,
          i + 2,
        ),
      );
    }
    this.#output = new RowOutput(
      rel.output.map(({ type }) => type),
      this.pool,
      downstream,
    );
    const sink: Operator = {
      push: (batch) => {
        this.#pending = this.#groups(batch);
        return "blocked";
      },
      ready: () => this.#pending ?? Promise.resolve(),
      finish: () => this.#finishGroups(),
      abort: (reason) => this.abort(reason),
    };
    this.#sortGrant = this.#grants.fork(sortMinimumBytes(context.input), 1);
    this.#sort = new SortOperator(
      {
        types: context.input,
        keys: rel.groupBy.map((column) => ({
          column,
          direction: "asc",
          nulls: "last",
          collation: null,
        })),
        limit: null,
        offset: 0,
        withTies: false,
      },
      this.sortContext(this.#sortGrant),
      sink,
    );
  }
  sortGrant(minimum: number, slot: number): Grant {
    return this.#grants.fork(minimum, slot);
  }
  resetGrant(grant: Grant): void {
    this.#grants.reset(grant);
  }
  sortContext(grant: Grant): SortContext {
    return { ...this.shared, grant };
  }
  check(): void {
    if (this.#aborted) throw this.#reason;
    if (this.shared.signal?.aborted) throw this.shared.signal.reason;
  }
  async pace(): Promise<void> {
    this.check();
    if (this.#slice.due()) {
      await yieldTask();
      afterYield(this.#slice.clock);
      this.check();
    }
  }
  async capture(store: ColumnStore, vectors: readonly Vector[], row: number): Promise<void> {
    this.check();
    store.reset(true);
    this.pool.settle();
    const needed = store.appendNeed(vectors, row);
    if (!this.pool.allocate(needed)) {
      await this.pool.need(needed, this.#ownGrant, this.shared.signal);
    } else this.pool.free(needed);
    this.check();
    if (store.append(vectors, null, row, 1) !== 1)
      throw new RangeError("Ordered-set capture failed after admission");
  }
  push(batch: Batch): PushResult {
    return this.#sort.push(batch);
  }
  ready(): Promise<void> {
    return this.#sort.ready();
  }
  async #groups(batch: Batch): Promise<void> {
    let from = 0;
    const keys = this.rel.groupBy.map((i) => present(batch.columns[i]));
    while (from < batch.length) {
      await this.pace();
      if (
        this.#started &&
        !keysEqual(this.#keyTypes, this.#keyOrder, this.#keys.vectors(), 0, keys, from)
      )
        await this.#emitGroup(true);
      if (!this.#started) {
        for (const a of this.#accumulators) a.resetResult();
        if (keys.length > 0) await this.capture(this.#keys, keys, from);
        this.#started = true;
      }
      let end = from + 1;
      while (
        end < batch.length &&
        keysEqual(this.#keyTypes, this.#keyOrder, keys, from, keys, end)
      ) {
        end++;
        if ((end & 7) === 0) await this.pace();
      }
      for (const accumulator of this.#accumulators) await accumulator.add(batch, from, end - from);
      from = end;
    }
  }
  async #emitGroup(restart: boolean): Promise<void> {
    this.check();
    const columns: Vector[] = this.rel.groupBy.length === 0 ? [] : this.#keys.vectors();
    for (const a of this.#accumulators) columns.push(await a.emit());
    if (restart) for (const a of this.#accumulators) a.restart();
    await this.#output.push(columns);
    this.check();
    this.#started = false;
  }
  async #finishGroups(): Promise<void> {
    this.resetGrant(this.#sortGrant);
    if (this.#started || this.rel.groupBy.length === 0) await this.#emitGroup(false);
    await this.#output.flush();
    await this.downstream.finish();
  }
  async finish(): Promise<void> {
    try {
      await this.#sort.finish();
    } catch (error) {
      this.abort(error);
      throw error;
    } finally {
      await this.#close();
    }
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.#grants.holdFrees = true;
    this.#sort.abort(reason);
    for (const a of this.#accumulators) a.abort(reason);
    this.downstream.abort(reason);
    void this.#close().catch(() => undefined);
  }
  #close(): Promise<void> {
    return (this.#cleanup ??= (async () => {
      const sorted = await Promise.allSettled([this.#sort.closed]);
      await this.#pending?.catch(() => undefined);
      const results = sorted.concat(
        await Promise.allSettled(this.#accumulators.map((a) => a.close())),
      );
      this.#keys.close();
      this.#output.close();
      this.pool.free(8);
      this.pool.close();
      this.#grants.close();
      const failures = results.filter((r): r is PromiseRejectedResult => r.status === "rejected");
      if (failures.length)
        throw new AggregateError(
          failures.map((r): unknown => r.reason),
          "Ordered-set spill cleanup failed",
        );
    })());
  }
  get closed(): Promise<void> {
    return this.#cleanup ?? Promise.resolve();
  }
}
