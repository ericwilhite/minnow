/** Ordinary one-group transitions alongside a file-backed JSON, array or text aggregate. */
import type { AggregateCall } from "../../ir/ir.js";
import type { Grant } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import { BATCH_ROWS, type Batch, type Vector } from "../../vector/vector.js";
import { ColumnStore } from "../column-store.js";
import { isValidSlot } from "../kernels/vectors.js";
import type { Operator } from "../pipeline.js";
import { runSliced } from "../slices.js";
import { UnsupportedPlanError } from "../errors.js";
import { keysEqual, type SortColumn } from "../sort-keys.js";
import { SortOperator, sortMinimumBytes } from "../sort.js";
import type { JsonGroupKeys } from "./json-group-keys.js";
import { accumulatorFor, type Accumulator } from "./states.js";
import {
  jsonArgument,
  jsonFilter,
  type JsonAggregateHost,
  type JsonTransition,
} from "./json-values.js";

const SUPPORTED = new Set([
  "count_star",
  "count",
  "sum",
  "avg",
  "var_pop",
  "var_samp",
  "stddev_pop",
  "stddev_samp",
  "min",
  "max",
  "bool_and",
  "bool_or",
  "single_value",
]);
/** Repeats never change these, so DISTINCT needs no work. */
const IDEMPOTENT = new Set(["min", "max", "bool_and", "bool_or", "single_value"]);
const KEY: SortColumn = { column: 0, direction: "asc", nulls: "last", collation: null };
const ORDER: readonly SortColumn[] = [KEY, { ...KEY, column: 1 }];

export function ordinaryJsonCall(call: AggregateCall): void {
  if (!SUPPORTED.has(call.fn) || call.orderBy.length)
    throw new UnsupportedPlanError(
      `${call.fn} beside array_agg, string_agg or a JSON aggregate in one grouping`,
      { construct: "aggregate" },
    );
}
/** The sorted columns of a DISTINCT call, or null when its input goes to the state as it comes. */
export function ordinaryJsonSortTypes(call: AggregateCall): readonly PhysicalType[] | null {
  const [argument] = call.args;
  return call.distinct && argument && !IDEMPOTENT.has(call.fn)
    ? [argument.type, { kind: "int64" }]
    : null;
}
/** One scalar state. DISTINCT sorts the group's values and gives the state the first of each. */
export class JsonOrdinaryTransition implements JsonTransition {
  readonly #ids: Uint16Array;
  readonly #gids: Int32Array;
  readonly #types: readonly PhysicalType[] | null;
  readonly #grant: Grant | null = null;
  /** The last value of the previous sorted batch. */
  readonly #previous: ColumnStore | null = null;
  readonly #semantic: JsonGroupKeys | null = null;
  #sort: SortOperator | null;
  #pending: Promise<void> | null = null;
  #state: Accumulator;
  #output: Vector | null = null;
  #outputBytes = 0;
  #closed = false;
  constructor(
    readonly call: AggregateCall,
    readonly host: JsonAggregateHost,
    slot: number,
  ) {
    ordinaryJsonCall(call);
    if (!host.pool.allocate(6 * BATCH_ROWS))
      throw new Error("JSON sibling transition metadata not admitted");
    this.#ids = new Uint16Array(BATCH_ROWS);
    this.#gids = new Int32Array(BATCH_ROWS);
    this.#types = ordinaryJsonSortTypes(call);
    const [type] = this.#types ?? [];
    if (this.#types && type) {
      this.#grant = host.forkSort(sortMinimumBytes(this.#types), slot);
      this.#previous = new ColumnStore([type], host.pool, { chunkRows: 1, targetBytes: Infinity });
      if (type.kind === "json" || type.kind === "array")
        this.#semantic = host.groupKeys([type], [KEY]);
    }
    this.#sort = this.#makeSort();
    this.#state = this.#create();
  }
  #makeSort(): SortOperator | null {
    if (!this.#types || !this.#grant) return null;
    const sink: Operator = {
      push: (batch) => {
        this.#pending = this.#distinct(batch);
        return "blocked";
      },
      ready: () => this.#pending ?? Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    return new SortOperator(
      { types: this.#types, keys: ORDER, limit: null, offset: 0, withTies: false },
      this.host.sortContext(this.#grant),
      sink,
    );
  }
  #create(): Accumulator {
    const state = accumulatorFor(
      this.call.fn,
      this.call.type,
      this.call.args[0]?.type ?? null,
      this.host.pool,
    );
    state.grow(1);
    return state;
  }
  add(
    batch: Batch,
    ids: Uint16Array,
    from: number,
    count: number,
    ordinal: Vector,
  ): Promise<void> | undefined {
    const value = this.call.args.length
      ? (batch.columns[jsonArgument(this.call, 0)] ?? null)
      : null;
    let n = 0;
    for (let i = from; i < from + count; i++) {
      const row = ids[i] ?? 0;
      if (this.#sort && value && !isValidSlot(value, row)) continue;
      if (jsonFilter(this.call, batch, row)) this.#ids[n++] = row;
    }
    if (!n) return undefined;
    if (!this.#sort || !value) return this.#update(value, n);
    return this.#sort.push({
      length: batch.length,
      columns: [value, ordinal],
      selection: { rows: this.#ids, count: n },
    }) === "blocked"
      ? this.#sort.ready()
      : undefined;
  }
  /** Equal values are neighbours, so a row is new when it differs from the row before it. */
  async #distinct(batch: Batch): Promise<void> {
    const [value] = batch.columns,
      previous = this.#previous;
    if (!value || !previous) throw new Error("Missing sorted DISTINCT value");
    const values = [value],
      types = [value.type],
      total = batch.selection?.count ?? batch.length;
    let before: readonly Vector[] = previous.vectors(),
      beforeRow = previous.rows ? 0 : -1,
      n = 0;
    for (let k = 0; k < total; k++) {
      if ((k & 1023) === 0) await this.host.pace();
      const row = batch.selection?.rows[k] ?? k;
      const repeated =
        beforeRow >= 0 &&
        (this.#semantic
          ? await this.#semantic.equal(before, beforeRow, values, row)
          : keysEqual(types, [KEY], before, beforeRow, values, row));
      if (!repeated) this.#ids[n++] = row;
      before = values;
      beforeRow = row;
    }
    if (n) await this.#update(value, n);
    if (beforeRow >= 0) await this.host.capture(previous, values, beforeRow);
  }
  #update(value: Vector | null, n: number): Promise<void> | undefined {
    const need = this.#state.growthBytes?.(1, value, n) ?? 0;
    const step = this.#take(need);
    if (step) return step.then(() => this.#apply(value, n, need));
    this.#apply(value, n, need);
    return undefined;
  }
  #take(bytes: number): Promise<void> | undefined {
    if (bytes === 0) return undefined;
    const taken = runSliced(this.host.memory.take(bytes), this.host.slice, () => this.host.check());
    return taken instanceof Promise ? taken : undefined;
  }
  #apply(value: Vector | null, n: number, need: number): void {
    this.host.pool.withStep(() => {
      if (need) this.host.pool.free(need);
      this.#state.update(value, this.#gids, this.#ids, n, true);
    });
  }
  result(): Vector | Promise<Vector> {
    if (this.#output) return this.#output;
    if (this.#sort) return this.#sorted(this.#sort);
    this.#outputBytes = this.#state.outputBytes(0, 1);
    const taken = this.#take(this.#outputBytes);
    return taken || this.#state.prepare
      ? this.#prepared(taken)
      : (this.#output = this.#state.emit(0, 1));
  }
  async #sorted(sort: SortOperator): Promise<Vector> {
    await sort.finish();
    await sort.closed;
    if (this.#grant) this.host.resetSort(this.#grant);
    this.#outputBytes = this.#state.outputBytes(0, 1);
    return this.#prepared(this.#take(this.#outputBytes));
  }
  async #prepared(taken: Promise<void> | undefined): Promise<Vector> {
    await taken;
    while (this.#state.prepare && this.#state.prepare(0, 1, () => this.host.slice.due()) === 0)
      await this.host.pace();
    return (this.#output = this.#state.emit(0, 1));
  }
  #reset(): void {
    if (this.#outputBytes) this.host.pool.free(this.#outputBytes);
    this.#outputBytes = 0;
    this.#output = null;
    this.#state.close();
  }
  restart(): undefined {
    this.#reset();
    this.host.spilled(this.#sort?.profile.spilledBytes ?? 0);
    this.#previous?.reset(true);
    this.#pending = null;
    this.#sort = this.#makeSort();
    this.#state = this.#create();
    return undefined;
  }
  abort(reason: unknown): void {
    this.#sort?.abort(reason);
  }
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const settled = await Promise.allSettled([this.#pending, this.#sort?.closed]);
    this.host.spilled(this.#sort?.profile.spilledBytes ?? 0);
    this.#reset();
    this.#previous?.close();
    this.host.pool.free(6 * BATCH_ROWS);
    const failed = settled.find((s): s is PromiseRejectedResult => s.status === "rejected");
    if (failed) throw failed.reason;
  }
}
