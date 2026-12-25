/**
 * The `aggregate` operator (ir/ir.ts): hash aggregation by group id, struct-of-arrays state.
 *
 * - push: the group keys (input columns `groupBy`) map each active row to a group id (groups.ts);
 *   each aggregate evaluates its argument on its rows — after its FILTER, and through its DISTINCT
 *   set — and updates its accumulator (states.ts). Synchronous; nothing is retained from the
 *   batch (keys and values are copied into the state), so every push is `ready`.
 * - finish: normally emits groups in first-seen order (key columns, then one per aggregate),
 *   then finishes downstream. Without GROUP BY there is exactly one output row, even over no
 *   input (COUNT 0, other aggregates NULL); with GROUP BY, no input means no rows.
 *   - Each output batch is at most `BATCH_ROWS` groups and about `BATCH_TARGET_BYTES` (the
 *     columns' `outputBytes` bounds, halving the group count until it fits), and its bytes are
 *     charged to the grant before any of its vectors is built. A batch is borrowed: its charge is
 *     returned once downstream is done with it (`ready`, or after its `ready()` resolves).
 *   - Output runs in slices: after `YIELD_INTERVAL_MS` of emitting (AVG's per-group division
 *     included) it yields with a task (`yieldTask`), never a resolved Promise, so owner messages
 *     and cancellation get through; an `abort` meanwhile ends it.
 * - Not compiled yet (`UnsupportedPlanError`, construct `aggregate`): GROUPING SETS with more than
 *   one set, ordered aggregates (`orderBy`), and string_agg / array_agg / json_agg / percentiles /
 *   mode. These are refused before anything is allocated; any later failure while constructing
 *   releases everything already taken.
 * - Memory: this synchronous transition engine requires a complete certified workspace.
 *   The recipe admits it atomically before opening input, or uses external.ts from the start.
 *   Never retry push after a failed allocation: earlier calls may already have transitioned.
 */
import type { MaybePromise } from "../../access/key-index.js";
import type { AggregateCall, Rel } from "../../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../../types.js";
import type { ColumnChunk, GroupAggregateRecord } from "../../page/group-aggregate.js";
import type { ByteCharge } from "../../vector/varlen.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../../vector/vector.js";
import { UnsupportedPlanError, noRoom } from "../errors.js";
import { Predicate } from "../filter.js";
import { compileExpr, type CompileContext, type ParameterSlots } from "../kernels/compile.js";
import { countIn, rowsIn, IDENTITY, type Compiled } from "../kernels/vectors.js";
import {
  YIELD_INTERVAL_MS,
  afterYield,
  clockFor,
  yieldTask,
  type Operator,
  type PushResult,
  type TaskClock,
} from "../pipeline.js";
import { DistinctSet } from "./distinct.js";
import { PrimitiveDistinct, supportsPrimitiveDistinct } from "./primitive-distinct.js";
import { ScalarByteDistinct, supportsScalarByteDistinct } from "./scalar-byte-distinct.js";
import {
  GroupTopN,
  supportsGroupTopN,
  type GroupTopNSpec,
  type RankColumn,
} from "./group-top-n.js";
import { GroupTable } from "./groups.js";
import type { StateRow, StateReader } from "./state-row.js";
import { PackedAverages } from "./packed-averages.js";
import { TypedLayout, typedLayoutCalls } from "./typed-layout.js";
import { PackedIntegers, packedIntegerCalls } from "./packed-integers.js";
import type { PageColumnMap, ScanPageColumn } from "../page-consumer.js";
import {
  accumulatorFor,
  fusedSums,
  updateGroupedPair,
  updateGroupedTriple,
  type Accumulator,
} from "./states.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;

/**
 * Group-ordered updates pay off once enough accumulators walk the rows over enough groups
 * (measured: 20 aggregates over 10,000 groups 2.2× faster sorted; 2 over 632,000 slower).
 */
const SORT_MIN_AGGREGATES = 4;
const SORT_MIN_GROUPS = 4096;

/** What a cleared fused-column slot holds (no borrowed array). */
const NO_COLUMN = new Float64Array(0);

const UNSUPPORTED = new Set([
  "string_agg",
  "array_agg",
  "json_agg",
  "jsonb_agg",
  "json_object_agg",
  "jsonb_object_agg",
  "percentile_cont",
  "percentile_disc",
  "mode",
]);

interface CompiledAggregate {
  readonly accumulator: Accumulator;
  readonly argument: Compiled | null;
  readonly sourceColumn: number | null;
  readonly filter: Predicate | null;
  readonly distinct: DistinctSet | ScalarByteDistinct | PrimitiveDistinct | null;
  readonly selection: Selection;
  /** The output's type and, for a shared state, which of its results it reads. */
  readonly type: PhysicalType;
  readonly reads: "own" | "sum" | "average";
  /** False for the second reader of a shared state (it neither updates nor closes it). */
  readonly updates: boolean;
  /** In the fused scalar pass (no GROUP BY, no FILTER or DISTINCT, an exact sum). */
  readonly fusable: boolean;
  /** undefined: not eligible; null: COUNT(*); number: plain SUM input column. */
  readonly groupedColumn: number | null | undefined;
}

export interface CheckpointCall {
  readonly owner: number;
  readonly stateFn: string;
  readonly stateType: PhysicalType;
  readonly reads: "own" | "sum" | "average";
  readonly mode: boolean;
}

/**
 * Plain SUM / AVG over one input column of an exact type (integers, NUMERIC): candidates for a
 * shared state. Floats never share: SUM starts from −0 and AVG from 0, and their overflow rules
 * differ (float8pl, float8_accum).
 */
function shareKey(call: AggregateCall, input: readonly PhysicalType[]): string | null {
  const [arg] = call.args;
  if ((call.fn !== "sum" && call.fn !== "avg") || call.distinct || call.filter !== null)
    return null;
  if (call.args.length !== 1 || arg?.op !== "column") return null;
  const kind = input[arg.index]?.kind;
  if (kind !== "int32" && kind !== "int64" && kind !== "decimal") return null;
  return String(arg.index);
}

/** Output pacing (tests inject a clock). */
export interface AggregateOptions {
  /** An independently admitted emission step (hybrid hash keeps state credit separate). */
  readonly outputCharge?: ByteCharge;
  /** Synchronous emitting between task yields (default `YIELD_INTERVAL_MS`). */
  readonly yieldIntervalMs?: number;
  /** The clock in ms (default `performance.now`). */
  readonly now?: () => number;
  /** The output batch byte target (default `BATCH_TARGET_BYTES`). */
  readonly targetBytes?: number;
  /**
   * The execution's cancellation (R23.2): checked at every output slice and after downstream
   * backpressure; once aborted, `finish` rejects with its reason.
   */
  readonly signal?: AbortSignal;
  /** False: never order a batch's rows by group (tests compare against it). Default: by size. */
  readonly groupOrder?: boolean;
  /** Internal output reduction; the downstream sort still orders/applies OFFSET. */
  readonly outputTopN?: GroupTopNSpec;
  /** False keeps grouped COUNT(DISTINCT) on its legacy pair set (benchmark control). */
  readonly groupedDistinctBitmap?: boolean;
  /** False retains generic value interning for scalar byte COUNT(DISTINCT) (benchmark control). */
  readonly scalarByteDistinct?: boolean;
  /** False retains separate grouped update loops (benchmark control). */
  readonly groupedUpdateFusion?: boolean;
  /** Enable five adjacent direct-column AVG(float8)s in packed state. */
  readonly packedAverages?: boolean;
  /** Reduce dictionary MIN/MAX to one candidate per group/batch. */
  readonly batchDictionaryMinMax?: boolean;
  readonly packedIntegers?: boolean;
  /** False retains the former separate numeric banks (benchmark control). */
  readonly typedLayout?: boolean;
  /** Aggregate indices whose float64 AVG input is certified safe (N <= 2^26, |v| <= 1e120). */
  readonly safeFloatAvgs?: ReadonlySet<number>;
}

/** Refuses what the operator cannot compile, before anything is allocated. */
function preflight(rel: AggregateRel): void {
  if (
    rel.groupingSets !== null &&
    !(rel.groupingSets.length === 1 && rel.groupingSets[0]?.length === rel.groupBy.length)
  )
    throw new UnsupportedPlanError("GROUPING SETS", { construct: "aggregate" });
  for (const call of rel.aggregates) {
    if (UNSUPPORTED.has(call.fn))
      throw new UnsupportedPlanError(`the aggregate ${call.fn}`, { construct: "aggregate" });
    // A DISTINCT call's order is its external sort's (ExternalCall); this operator only sizes it.
    if (call.orderBy.length > 0 && !call.distinct)
      throw new UnsupportedPlanError("ordered aggregates", { construct: "aggregate" });
    if (call.args.length > 1)
      throw new UnsupportedPlanError(`${call.fn} with ${String(call.args.length)} arguments`, {
        construct: "aggregate",
      });
  }
}

const DENSE_ROWS_TAG = Symbol.for("minnow.next.denseRowsBuffer");

/** True when `rows[0 .. count)` is strictly the contiguous range `[r0, rEnd)`. */
function isContiguousRows(rows: Uint16Array, count: number, r0: number, rEnd: number): boolean {
  if (rEnd - r0 !== count) return false;
  if (count <= 1) return true;
  if (
    (rows.buffer as unknown as Record<symbol, unknown>)[DENSE_ROWS_TAG] === true &&
    rows.byteOffset === r0 * 2
  )
    return true;
  let i = 1;
  for (; i + 3 < count; i += 4) {
    if (
      rows[i] !== r0 + i ||
      rows[i + 1] !== r0 + i + 1 ||
      rows[i + 2] !== r0 + i + 2 ||
      rows[i + 3] !== r0 + i + 3
    )
      return false;
  }
  for (; i < count; i++) if (rows[i] !== r0 + i) return false;
  return true;
}

export class AggregateOperator implements Operator {
  #layout: TypedLayout | null = null;
  readonly #layoutMembers = new Set<number>();
  #packedIntegers: PackedIntegers | null = null;
  readonly #packedIntegerMembers = new Set<number>();
  readonly #packed = new Map<number, { bank: PackedAverages; columns: readonly number[] }>();
  readonly #keys: readonly number[];
  readonly #groups: GroupTable | null = null;
  readonly #aggregates: CompiledAggregate[] = [];
  /** The fused scalar pass's members, and per-batch scratch. */
  #fused: readonly CompiledAggregate[] = [];
  readonly #fusedColumns: Float64Array[] = [];
  readonly #fusedMembers: CompiledAggregate[] = [];
  /** Group-ordered rows (`#sortByGroup`): two buffers, the histogram, the selection handed out. */
  #sortA = new Uint16Array(0);
  #sortB = new Uint16Array(0);
  #histogram = new Int32Array(0);
  readonly #sorted: { rows: Uint16Array; count: number } = { rows: new Uint16Array(0), count: 0 };
  /** Accumulators updated over the batch's own rows (no FILTER): what a sort serves. */
  #sortPasses = 0;
  readonly #groupedUpdateFusion: boolean;
  #fusedTotals = new Float64Array(0);
  readonly #gids: Int32Array = new Int32Array(0);
  readonly #keyVectors: Vector[];
  readonly #charge: ByteCharge;
  readonly #outputCharge: ByteCharge;
  readonly #interval: number;
  /** The worker's task clock, or a test's (R23.5): no slice start of its own. */
  readonly #clock: TaskClock;
  readonly #target: number;
  /** Bytes the operator took from the arena (gids, selections), returned on a failed build. */
  #arenaBytes = 0;
  #emitted = 0;
  #finishedGroups: number | null = null;
  #top: GroupTopN | null = null;
  #ranked = 0;
  #selected = false;
  /** The charged bytes of the output batch downstream still holds. */
  #outputHeld = 0;
  #closed = false;
  #acceptsPageScan = false;
  readonly #params: ParameterSlots;
  readonly #signal: AbortSignal | null;
  /** Set by `abort`: a later or resumed `finish` rejects with the reason. */
  #aborted = false;
  #abortReason: unknown = undefined;

  /**
   * Throws `UnsupportedPlanError` before allocating for a shape it cannot compile; any other
   * failure while building releases what was already taken, then rethrows.
   */
  constructor(
    readonly rel: AggregateRel,
    context: CompileContext,
    charge: ByteCharge,
    readonly downstream: Operator,
    options: AggregateOptions = {},
  ) {
    preflight(rel);
    this.#charge = charge;
    this.#outputCharge = options.outputCharge ?? charge;
    this.#groupedUpdateFusion = options.groupedUpdateFusion !== false;
    this.#interval = options.yieldIntervalMs ?? YIELD_INTERVAL_MS;
    this.#clock = clockFor(options.now);
    this.#target = options.targetBytes ?? BATCH_TARGET_BYTES;
    this.#signal = options.signal ?? null;
    this.#params = context.params;
    this.#keys = rel.groupBy;
    const keyTypes: PhysicalType[] = rel.groupBy.map((index) => {
      const type = context.input[index];
      if (type === undefined)
        throw new RangeError(`Group key ${String(index)} is outside the input`);
      return type;
    });
    const capacity = context.arena.capacity;
    this.#keyVectors = new Array<Vector>(keyTypes.length);
    try {
      this.#takeArena(context, 4 * capacity);
      this.#gids = new Int32Array(capacity);
      // A SUM and an AVG of the same column share one exact-sum state (one pass over it).
      const keys = rel.aggregates.map((call) => shareKey(call, context.input));
      const both = new Set(
        keys.filter(
          (key, k) =>
            key !== null &&
            rel.aggregates.some(
              (other, o) => keys[o] === key && other.fn !== rel.aggregates[k]?.fn,
            ),
        ),
      );
      const shared = new Map<string, CompiledAggregate>();
      const packedMembers = new Map<number, Accumulator>();
      if (options.typedLayout !== false && rel.groupBy.length > 0) {
        const calls = typedLayoutCalls(rel.aggregates, context.input);
        if (calls !== null) {
          this.#layout = new TypedLayout(calls, context.input, charge);
          for (const member of this.#layout.members) {
            packedMembers.set(member.index, member.accumulator);
            this.#layoutMembers.add(member.index);
          }
        }
      }
      if (this.#layout === null && options.packedIntegers === true && rel.groupBy.length > 0) {
        const calls = packedIntegerCalls(rel.aggregates, context.input);
        if (calls !== null) {
          this.#packedIntegers = new PackedIntegers(calls, context.input, charge);
          for (const member of this.#packedIntegers.members) {
            packedMembers.set(member.index, member.accumulator);
            this.#packedIntegerMembers.add(member.index);
          }
        }
      }
      if (this.#layout === null && options.packedAverages === true && rel.groupBy.length > 0) {
        for (let k = 0; k + 4 < rel.aggregates.length; k++) {
          const calls = rel.aggregates.slice(k, k + 5);
          if (
            !calls.every(
              (call) =>
                call.fn === "avg" &&
                call.type.kind === "float64" &&
                !call.distinct &&
                call.orderBy.length === 0 &&
                call.filter === null &&
                call.args.length === 1 &&
                call.args[0]?.op === "column" &&
                context.input[call.args[0].index]?.kind === "float64",
            )
          )
            continue;
          const first = calls[0];
          if (first === undefined) throw new Error("Packed AVG group is empty");
          const bank = new PackedAverages(first.type, charge);
          const columns = calls.map((call) => {
            const arg = call.args[0];
            if (arg?.op !== "column") throw new Error("Packed AVG requires columns");
            return arg.index;
          });
          this.#packed.set(k, { bank, columns });
          bank.members.forEach((member, offset) => packedMembers.set(k + offset, member));
          k += 4;
        }
      }
      rel.aggregates.forEach((call, k) => {
        const key = keys[k] ?? null;
        const sharing = key !== null && both.has(key);
        const owner = sharing ? shared.get(key) : undefined;
        if (owner?.accumulator.emitAs !== undefined) {
          this.#aggregates.push({
            ...owner,
            type: call.type,
            reads: call.fn === "avg" ? "average" : "sum",
            updates: false,
            fusable: false,
          });
          return;
        }
        const compiled = this.#compile(
          call,
          context,
          capacity,
          sharing,
          rel.groupBy.length > 0 && options.groupedDistinctBitmap !== false,
          rel.groupBy.length === 0 && options.scalarByteDistinct !== false,
          packedMembers.get(k),
          options.batchDictionaryMinMax === true,
          options.safeFloatAvgs?.has(k) === true,
        );
        this.#aggregates.push(compiled);
        if (sharing) shared.set(key, compiled);
      });
      this.#groups =
        keyTypes.length === 0 ? null : new GroupTable(keyTypes, charge, capacity, true);
      const top = options.outputTopN;
      if (top && supportsGroupTopN(rel, context.input, top)) this.#top = new GroupTopN(top, charge);
      this.#sortPasses =
        options.groupOrder === false
          ? 0
          : this.#aggregates.filter((a) => a.updates && a.filter === null).length;
      if (this.#groups !== null && this.#sortPasses >= SORT_MIN_AGGREGATES) {
        this.#takeArena(context, 2 * 2 * capacity + 4 * 2049);
        this.#sortA = new Uint16Array(capacity);
        this.#sortB = new Uint16Array(capacity);
        this.#histogram = new Int32Array(2049);
      }
      if (this.#groups === null) {
        for (const aggregate of this.#aggregates)
          if (aggregate.updates) aggregate.accumulator.grow(1);
        this.#fused = this.#aggregates.filter((a) => a.fusable);
        // Charged like the operator's other per-instance buffers (returned on a failed build).
        this.#takeArena(context, 8 * this.#fused.length);
        this.#fusedTotals = new Float64Array(this.#fused.length);
      }
      this.#acceptsPageScan =
        this.#groups === null &&
        this.#aggregates.every((aggregate, k) => {
          const call = this.rel.aggregates[k],
            kind = aggregate.argument?.type.kind;
          const supported =
            call?.fn === "count_star" ||
            call?.fn === "count" ||
            ((kind === "int32" || kind === "int64") &&
              (call?.fn === "sum" || call?.fn === "avg")) ||
            (kind === "float64" && call?.fn === "sum") ||
            (kind === "decimal" && (call?.fn === "sum" || call?.fn === "avg"));
          return (
            supported &&
            aggregate.filter === null &&
            aggregate.distinct === null &&
            call.orderBy.length === 0 &&
            (aggregate.sourceColumn !== null ||
              (call.fn === "count_star" && call.args.length === 0))
          );
        });
    } catch (error) {
      this.#close();
      context.arena.give(this.#arenaBytes);
      throw error;
    }
  }

  #takeArena(context: CompileContext, bytes: number): void {
    context.arena.take(bytes);
    this.#arenaBytes += bytes;
  }

  #compile(
    call: AggregateCall,
    context: CompileContext,
    capacity: number,
    sharedState: boolean,
    groupedBitmap: boolean,
    scalarBytes: boolean,
    packed?: Accumulator,
    batchDictionaryMinMax = false,
    safeAverage = false,
  ): CompiledAggregate {
    const [arg] = call.args;
    const argument =
      call.fn === "count_star" || arg === undefined ? null : compileExpr(arg, context);
    // A shared state is built as AVG's (it also counts) and read as either.
    const accumulator =
      packed ??
      accumulatorFor(
        sharedState ? "avg" : call.fn,
        call.type,
        argument?.type ?? null,
        this.#charge,
        { batchDictionaryMinMax, safeAverage },
      );
    let distinct: DistinctSet | ScalarByteDistinct | PrimitiveDistinct | null = null;
    let filter: Predicate | null;
    let selection: Selection;
    // Every fallible step after the accumulator is inside this scope, so a failure closes it.
    try {
      filter = call.filter === null ? null : new Predicate(call.filter, context);
      distinct =
        call.distinct && argument !== null
          ? scalarBytes && call.fn === "count" && supportsScalarByteDistinct(argument.type)
            ? new ScalarByteDistinct(argument.type, this.#charge)
            : (this.rel.groupBy.length === 0 ? scalarBytes : groupedBitmap) &&
                supportsPrimitiveDistinct(argument.type)
              ? new PrimitiveDistinct(argument.type, this.#charge)
              : new DistinctSet(
                  argument.type,
                  this.#charge,
                  capacity,
                  groupedBitmap && call.fn === "count",
                )
          : null;
      this.#takeArena(context, 2 * capacity);
      selection = { rows: new Uint16Array(capacity), count: 0 };
    } catch (error) {
      accumulator.close();
      distinct?.close();
      throw error;
    }
    return {
      accumulator,
      argument,
      sourceColumn: arg?.op === "column" ? arg.index : null,
      filter,
      distinct,
      selection,
      type: call.type,
      reads:
        sharedState && accumulator.emitAs !== undefined
          ? call.fn === "avg"
            ? "average"
            : "sum"
          : "own",
      updates: true,
      groupedColumn:
        call.filter === null && !call.distinct
          ? call.fn === "count_star" && call.args.length === 0
            ? null
            : (call.fn === "sum" || call.fn === "count" || call.fn === "avg") &&
                call.args.length === 1 &&
                arg?.op === "column"
              ? arg.index
              : undefined
          : undefined,
      fusable:
        call.filter === null &&
        !call.distinct &&
        argument !== null &&
        accumulator.fusedValues !== undefined,
    };
  }

  /** Hybrid routing may leave unadmitted key IDs at the end of the table. */
  sealGroups(count: number): void {
    this.#finishedGroups = count;
  }
  get groupTable(): GroupTable | null {
    return this.#groups;
  }
  get groupCount(): number {
    return this.#groups?.groupCount ?? 1;
  }
  /** `tight`: one key-byte buffer of the size asked, for a grant that refused a geometric step. */
  keyGrowthBytes(batch: Batch, tight = false): number {
    if (this.#groups === null) return 0;
    for (let c = 0; c < this.#keys.length; c++) {
      const vector = batch.columns[this.#keys[c] ?? 0];
      if (!vector) throw new RangeError("Missing group key");
      this.#keyVectors[c] = vector;
    }
    return this.#groups.growthBytes(
      this.#keyVectors,
      countIn(batch.selection, batch.length),
      batch.selection,
      tight,
    );
  }
  stateGrowthBytes(batch: Batch, groups: number, scratch = 4096, tight = false): number {
    let bytes = scratch;
    const batchRows = countIn(batch.selection, batch.length);
    for (const a of this.#aggregates) {
      if (!a.updates) continue;
      const value = a.sourceColumn === null ? null : (batch.columns[a.sourceColumn] ?? null);
      if (a.accumulator.growthBytes === undefined)
        throw new Error("Hybrid state needs ordinary accumulators");
      bytes += a.accumulator.growthBytes(groups, value, batchRows, batch.selection, tight);
      if (a.distinct !== null) {
        if (value === null)
          throw new Error("Hybrid DISTINCT argument must be materialized before routing");
        bytes +=
          a.distinct instanceof DistinctSet
            ? a.distinct.growthBytes(value, batchRows, groups, this.#groups === null)
            : a.distinct instanceof PrimitiveDistinct
              ? a.distinct.growthBytes(value, batchRows, this.#groups === null ? 1 : groups)
              : a.distinct.growthBytes(value, batchRows);
      }
    }
    return bytes;
  }
  /**
   * The most the first row of a pass makes `keyGrowthBytes` and `stateGrowthBytes` ask for, over
   * fixed-width keys and states that do not grow with their input.
   */
  firstRowBytes(): number {
    let bytes = this.#groups?.firstRowBytes() ?? 0;
    for (const a of this.#aggregates)
      if (a.updates) bytes += a.accumulator.growthBytes?.(1, null, 1, null) ?? 0;
    return bytes;
  }
  /** Key assignment precedes transitions; its whole allocation demand must be funded. */
  assignGroups(batch: Batch): Int32Array {
    if (this.#groups !== null) {
      for (let c = 0; c < this.#keys.length; c++) {
        const vector = batch.columns[this.#keys[c] ?? 0];
        if (!vector) throw new RangeError("Missing group key");
        this.#keyVectors[c] = vector;
      }
      this.#groups.assign(this.#keyVectors, batch.length, batch.selection, this.#gids);
    }
    return this.#gids;
  }
  /** Initial S1 recipe: direct scalar columns, no independent FILTER/DISTINCT or fused exact
   * pass. Its ordinary path remains available for every unsupported unconsumed step.
   */
  get pageConsumer(): this | undefined {
    return this.acceptsPageScan ? this : undefined;
  }
  get acceptsPageScan(): boolean {
    return this.#acceptsPageScan;
  }

  canConsumePages(
    columns: readonly ScanPageColumn[],
    rows: Uint16Array,
    count: number,
    columnsMap?: PageColumnMap,
  ): boolean {
    if (!this.acceptsPageScan || count === 0) return false;
    const r0 = rows[0] ?? 0;
    const rEnd = (rows[count - 1] ?? 0) + 1;
    const contiguous = isContiguousRows(rows, count, r0, rEnd);
    for (const aggregate of this.#aggregates) {
      if (!aggregate.updates) continue;
      if (aggregate.sourceColumn === null) {
        if (aggregate.accumulator.addPageRows === undefined) return false;
        continue;
      }
      const pages =
          columns[columnsMap?.pageColumn(aggregate.sourceColumn) ?? aggregate.sourceColumn]?.pages,
        type = aggregate.argument?.type;
      if (!pages?.pageEntry || !pages.consumePage || type === undefined) return false;
      const [first, stop] = pages.pagesInRange(r0, rEnd);
      if (contiguous) {
        for (let page = first; page < stop; page++) {
          const entry = pages.pageEntry(page);
          if (!aggregate.accumulator.pageKernel?.(type, entry)) return false;
          const check = aggregate.accumulator.pageCheck;
          if (check && !pages.checkPage?.(page, check)) return false;
        }
      } else {
        let k = 0;
        for (let page = first; page < stop && k < count; page++) {
          const entry = pages.pageEntry(page),
            end = entry.firstRow + entry.rowCount;
          const start = k;
          while (k < count && (rows[k] ?? 0) < end) k++;
          if (k === start) continue;
          if (!aggregate.accumulator.pageKernel?.(type, entry)) return false;
          const check = aggregate.accumulator.pageCheck;
          if (check && !pages.checkPage?.(page, check)) return false;
        }
      }
    }
    return true;
  }

  /** Same aggregate/row order as pushPrepared. No allocation/IO/eligibility failure can
   * replay a prefix; the source calls this only after the complete step's preflight.
   */
  consumePages(
    columns: readonly ScanPageColumn[],
    rows: Uint16Array,
    count: number,
    columnsMap?: PageColumnMap,
  ): undefined {
    const r0 = count > 0 ? (rows[0] ?? 0) : 0;
    const rEnd = count > 0 ? (rows[count - 1] ?? 0) + 1 : 0;
    const contiguous = count > 0 && isContiguousRows(rows, count, r0, rEnd);
    for (const aggregate of this.#aggregates) {
      if (!aggregate.updates) continue;
      if (aggregate.sourceColumn === null) {
        aggregate.accumulator.addPageRows?.(count);
        continue;
      }
      const pages =
          columns[columnsMap?.pageColumn(aggregate.sourceColumn) ?? aggregate.sourceColumn]?.pages,
        type = aggregate.argument?.type;
      if (!pages?.pageEntry || !pages.consumePage || type === undefined)
        throw new Error("Page consumer used without preflight");
      const [first, stop] = pages.pagesInRange(r0, rEnd);
      if (contiguous) {
        for (let page = first; page < stop; page++) {
          const entry = pages.pageEntry(page);
          const kernel = aggregate.accumulator.pageKernel?.(type, entry);
          if (!kernel) throw new Error("Page capability changed after preflight");
          const pageFrom = r0 > entry.firstRow ? r0 - entry.firstRow : 0;
          const pageEnd = entry.firstRow + entry.rowCount;
          const pageTo = (rEnd < pageEnd ? rEnd : pageEnd) - entry.firstRow;
          if (pageTo > pageFrom)
            pages.consumePage(page, null, pageFrom, pageTo, aggregate.accumulator, kernel);
        }
      } else {
        let k = 0;
        for (let page = first; page < stop && k < count; page++) {
          const entry = pages.pageEntry(page),
            end = entry.firstRow + entry.rowCount;
          const start = k;
          while (k < count && (rows[k] ?? 0) < end) k++;
          if (k === start) continue;
          const kernel = aggregate.accumulator.pageKernel?.(type, entry);
          if (!kernel) throw new Error("Page capability changed after preflight");
          pages.consumePage(page, rows, start, k, aggregate.accumulator, kernel);
        }
      }
    }
    return undefined;
  }

  summaryColumns(
    chunks: ReadonlyArray<ColumnChunk | null>,
    columnsMap?: PageColumnMap,
  ): readonly number[] | null {
    if (!this.acceptsPageScan || this.#groups !== null || this.#aggregates.length === 0)
      return null;
    const needed: number[] = [];
    const seen = new Set<number>();
    for (const aggregate of this.#aggregates) {
      if (!aggregate.updates) continue;
      if (aggregate.sourceColumn === null) {
        if (aggregate.accumulator.addPageRows === undefined) return null;
        continue;
      }
      if (
        aggregate.accumulator.acceptsGroupSummary === undefined ||
        aggregate.accumulator.addGroupSummary === undefined
      )
        return null;
      const scanColumn = columnsMap?.pageColumn(aggregate.sourceColumn) ?? aggregate.sourceColumn;
      const chunk = chunks[scanColumn];
      const argType = aggregate.argument?.type;
      if (
        chunk?.aggregateSummary === undefined ||
        chunk.aggregateSummary === null ||
        argType === undefined ||
        !samePhysicalType(chunk.type, argType)
      )
        return null;
      if (!seen.has(scanColumn)) {
        seen.add(scanColumn);
        needed.push(scanColumn);
      }
    }
    return needed.length > 0 ? needed : null;
  }

  canConsumeGroupSummary(
    records: ReadonlyArray<GroupAggregateRecord | null>,
    columnsMap?: PageColumnMap,
  ): boolean {
    if (!this.acceptsPageScan || this.#groups !== null) return false;
    for (const aggregate of this.#aggregates) {
      if (!aggregate.updates) continue;
      if (aggregate.sourceColumn === null) {
        if (aggregate.accumulator.addPageRows === undefined) return false;
        continue;
      }
      const scanColumn = columnsMap?.pageColumn(aggregate.sourceColumn) ?? aggregate.sourceColumn;
      const record = records[scanColumn];
      if (
        record === undefined ||
        record === null ||
        aggregate.accumulator.acceptsGroupSummary?.(record) !== true
      )
        return false;
    }
    return true;
  }

  consumeGroupSummary(
    records: ReadonlyArray<GroupAggregateRecord | null>,
    rowCount: number,
    columnsMap?: PageColumnMap,
  ): undefined {
    for (const aggregate of this.#aggregates) {
      if (!aggregate.updates) continue;
      if (aggregate.sourceColumn === null) {
        aggregate.accumulator.addPageRows?.(rowCount);
        continue;
      }
      const scanColumn = columnsMap?.pageColumn(aggregate.sourceColumn) ?? aggregate.sourceColumn;
      const record = records[scanColumn];
      if (
        record === undefined ||
        record === null ||
        aggregate.accumulator.addGroupSummary === undefined
      )
        throw new Error("Group summary consumer used without preflight");
      aggregate.accumulator.addGroupSummary(record);
    }
    return undefined;
  }

  #probePendingInitPlans(batch: Batch): void {
    if (!this.#params.pendingInitSlots?.size) return;
    for (const aggregate of this.#aggregates) {
      const active = aggregate.filter !== null ? aggregate.filter.select(batch) : batch.selection;
      if (aggregate.argument !== null && (active === null ? batch.length > 0 : active.count > 0))
        aggregate.argument.evaluate(batch, active);
    }
  }

  push(batch: Batch): PushResult {
    this.#probePendingInitPlans(batch);
    this.assignGroups(batch);
    return this.pushPrepared(batch, this.#gids, this.groupCount);
  }
  /** All active rows have resident IDs and funded state growth. No key insertion. */
  pushPrepared(batch: Batch, gids: Int32Array, admitted: number): PushResult {
    this.#probePendingInitPlans(batch);
    const length = batch.length,
      groups = this.#groups,
      scalar = groups === null;
    if (groups !== null)
      for (const aggregate of this.#aggregates) aggregate.accumulator.grow(admitted);
    if (scalar && this.#fused.length > 0) this.#pushFused(batch, length);
    // Many groups and several aggregates: the accumulators walk the batch's rows in group order
    // (`#sortByGroup`), so each one's state arrays are read nearly sequentially.
    const sorted =
      groups !== null &&
      this.#sortPasses >= SORT_MIN_AGGREGATES &&
      groups.groupCount > SORT_MIN_GROUPS
        ? this.#sortByGroup(gids, batch.selection, length, groups.groupCount)
        : null;
    const integerRows = sorted ?? batch.selection;
    const layoutFused =
      this.#layout?.tryUpdate(batch, gids, rowsIn(integerRows), countIn(integerRows, length)) ??
      false;
    const integerFused =
      this.#packedIntegers?.tryUpdate(
        batch,
        gids,
        rowsIn(integerRows),
        countIn(integerRows, length),
      ) ?? false;
    for (let index = 0; index < this.#aggregates.length; index++) {
      const aggregate = this.#aggregates[index];
      if (aggregate === undefined || !aggregate.updates || (scalar && aggregate.fusable)) continue;
      if (layoutFused && this.#layoutMembers.has(index)) continue;
      if (integerFused && this.#packedIntegerMembers.has(index)) continue;
      const next = this.#aggregates[index + 1];
      const packed = this.#packed.get(index);
      if (packed !== undefined) {
        const selection = sorted ?? batch.selection;
        packed.bank.updateBatch(
          batch,
          packed.columns,
          gids,
          rowsIn(selection),
          countIn(selection, length),
        );
        index += 4;
        continue;
      }
      const third = this.#aggregates[index + 2];
      if (
        !scalar &&
        this.#groupedUpdateFusion &&
        next?.updates === true &&
        third?.updates === true &&
        aggregate.groupedColumn === null &&
        typeof next.groupedColumn === "number" &&
        typeof third.groupedColumn === "number"
      ) {
        const middle = batch.columns[next.groupedColumn];
        const right = batch.columns[third.groupedColumn];
        const rows = sorted ?? batch.selection;
        if (
          middle !== undefined &&
          right !== undefined &&
          updateGroupedTriple(
            aggregate.accumulator,
            next.accumulator,
            third.accumulator,
            null,
            middle,
            right,
            gids,
            rowsIn(rows),
            countIn(rows, length),
          )
        ) {
          index += 2;
          continue;
        }
      }
      if (
        !scalar &&
        this.#groupedUpdateFusion &&
        next?.updates === true &&
        aggregate.groupedColumn !== undefined &&
        typeof next.groupedColumn === "number"
      ) {
        const left =
          aggregate.groupedColumn === null ? null : batch.columns[aggregate.groupedColumn];
        const right = batch.columns[next.groupedColumn];
        const rows = sorted ?? batch.selection;
        // Only direct columns: evaluating a later fallible expression before an earlier
        // aggregate finishes would change which error wins. NULL/encoded inputs fall back.
        if (
          left !== undefined &&
          right !== undefined &&
          updateGroupedPair(
            aggregate.accumulator,
            next.accumulator,
            left,
            right,
            gids,
            rowsIn(rows),
            countIn(rows, length),
          )
        ) {
          index++;
          continue;
        }
      }
      let rows: Selection | null = batch.selection;
      if (aggregate.filter !== null) {
        rows = aggregate.filter.select(batch);
        if (rows.count === 0) continue;
      }
      // Arguments evaluate over the batch's own (ascending) selection; only the accumulator and
      // the DISTINCT set read the rows in group order.
      const value =
        aggregate.argument === null
          ? null
          : aggregate.sourceColumn !== null
            ? (batch.columns[aggregate.sourceColumn] ?? aggregate.argument.evaluate(batch, rows))
            : aggregate.argument.evaluate(batch, rows);
      if (aggregate.filter === null && sorted !== null) rows = sorted;
      if (
        scalar &&
        aggregate.distinct instanceof ScalarByteDistinct &&
        value !== null &&
        aggregate.accumulator.addNonNullPageRows !== undefined
      ) {
        const added = aggregate.distinct.filter(
          value,
          gids,
          length,
          rows,
          true,
          aggregate.selection,
          true,
        ).count;
        if (added > 0) aggregate.accumulator.addNonNullPageRows(added);
        continue;
      }
      if (aggregate.distinct !== null && value !== null)
        rows = aggregate.distinct.filter(value, gids, length, rows, scalar, aggregate.selection);
      aggregate.accumulator.update(value, gids, rowsIn(rows), countIn(rows, length), scalar);
    }
    return "ready";
  }

  checkpointCalls(): readonly CheckpointCall[] {
    return this.#aggregates.map((a, index) => ({
      owner: this.#aggregates.findIndex((b) => b.accumulator === a.accumulator),
      stateFn: a.reads === "own" ? (this.rel.aggregates[index]?.fn ?? "") : "avg",
      stateType: a.accumulator.type,
      reads: a.reads,
      mode: a.distinct instanceof DistinctSet,
    }));
  }

  saveGroup(group: number, row: StateRow): void {
    for (const call of this.stateCalls) this.saveCall(call, group, row);
  }
  /** Checkpoint lanes have one schema per transition owner. Shared SUM/AVG saves once. */
  get stateCalls(): readonly number[] {
    return this.#aggregates.flatMap((a, call) => (a.updates ? [call] : []));
  }
  saveCall(call: number, group: number, row: StateRow): void {
    const a = this.#aggregates[call];
    if (!a?.updates || !a.accumulator.save) throw new Error("Missing transition owner");
    a.accumulator.save(group, row);
    if (a.distinct instanceof DistinctSet) row.number(a.distinct.checkpointMode);
  }
  /** Restoring one group at a time must not manufacture a larger geometric capacity
   * than the original batch grew. Fund the complete resident domain before reading lanes. */
  restoreStateGroups(groups: number): void {
    for (const a of this.#aggregates) if (a.updates) a.accumulator.grow(groups);
  }
  restoreCall(call: number, group: number, row: StateReader): void {
    const a = this.#aggregates[call];
    if (!a?.updates || !a.accumulator.restore) throw new Error("Missing restore owner");
    a.accumulator.restore(group, row);
    if (a.distinct instanceof DistinctSet) a.distinct.restoreMode(row.number());
  }
  restoreKey(columns: readonly FlatVector[], row: number): number {
    if (this.#groups === null) {
      if (columns.length !== 0) throw new Error("Scalar checkpoint has group keys");
      return 0;
    }
    if (columns.length !== this.#keys.length) throw new Error("Checkpoint key count changed");
    this.#groups.assign(
      columns,
      columns[0]?.length ?? 0,
      { rows: IDENTITY.subarray(row, row + 1), count: 1 },
      this.#gids,
    );
    return this.#gids[row] ?? 0;
  }
  restoreGroup(group: number, row: StateReader): void {
    for (const call of this.stateCalls) this.restoreCall(call, group, row);
  }
  /** Registry values include NULL IDs that have no membership. Save original first-seen
   * order separately: bitmap widths and byte-arena capacities depend on those IDs. */
  *distinctValues(): Generator<{ call: number; id: number }, void, void> {
    for (let call = 0; call < this.#aggregates.length; call++) {
      const d = this.#aggregates[call]?.distinct;
      if (d instanceof DistinctSet) for (let id = 0; id < d.valueCount; id++) yield { call, id };
    }
  }
  restoreDistinctValue(call: number, vector: Vector, row: number): void {
    const d = this.#aggregates[call]?.distinct;
    if (!(d instanceof DistinctSet)) throw new Error("Missing DISTINCT value registry");
    d.restoreValue(vector, row);
  }
  /** Layout metadata is part of the exact checkpoint, not a fresh strategy decision. */
  distinctMode(call: number): number | null {
    const d = this.#aggregates[call]?.distinct;
    return d instanceof DistinctSet ? d.checkpointMode : null;
  }
  *distinctMembers(): Generator<
    { call: number; group: number; id: number } | undefined,
    void,
    void
  > {
    for (let call = 0; call < this.#aggregates.length; call++) {
      const d = this.#aggregates[call]?.distinct;
      if (!d) continue;
      const members = d instanceof DistinctSet ? d.members(this.#groups === null) : d.members();
      for (const member of members) yield member === undefined ? undefined : { call, ...member };
    }
  }
  saveMember(call: number, id: number, row: StateRow): void {
    const a = this.#aggregates[call],
      d = a?.distinct;
    if (!a || !d || !a.argument) throw new Error("Missing distinct state");
    const type = a.argument.type;
    row.value(d.memberBytes(id), () =>
      d instanceof DistinctSet ? d.memberValue(id) : d.memberValue(id, type),
    );
  }
  restoreMember(call: number, group: number, vector: Vector, row: number): void {
    const a = this.#aggregates[call];
    if (!a?.distinct) throw new Error("Missing distinct restore target");
    this.#gids[row] = group;
    const selected = { rows: IDENTITY.subarray(row, row + 1), count: 1 };
    a.distinct.filter(
      vector,
      this.#gids,
      vector.length,
      selected,
      this.#groups === null,
      a.selection,
    );
  }

  /** Internal diagnostic proving that a component/differential actually took the packed kernel. */
  get packedAverageRows(): number {
    let rows = 0;
    for (const { bank } of this.#packed.values()) rows += bank.fusedRows;
    return rows;
  }

  get typedLayoutRows(): number {
    return this.#layout?.fusedRows ?? 0;
  }

  get packedIntegerRows(): number {
    return this.#packedIntegers?.fusedRows ?? 0;
  }

  /**
   * The active rows ordered by group id, stably (a group's rows keep their input order, which
   * float sums and MIN/MAX ties depend on): an LSD radix sort, 11 bits of group id per pass.
   */
  #sortByGroup(
    gids: Int32Array,
    selection: Selection | null,
    length: number,
    groupCount: number,
  ): Selection {
    const rows = rowsIn(selection);
    const count = countIn(selection, length);
    const histogram = this.#histogram;
    let source = rows;
    let target = this.#sortA;
    let other = this.#sortB;
    for (let shift = 0; groupCount - 1 >= 1 << shift || shift === 0; shift += 11) {
      histogram.fill(0);
      for (let k = 0; k < count; k++) {
        const bucket = (((gids[source[k] ?? 0] ?? 0) >>> shift) & 2047) + 1;
        histogram[bucket] = (histogram[bucket] ?? 0) + 1;
      }
      for (let b = 1; b <= 2048; b++) histogram[b] = (histogram[b] ?? 0) + (histogram[b - 1] ?? 0);
      for (let k = 0; k < count; k++) {
        const row = source[k] ?? 0;
        const bucket = ((gids[row] ?? 0) >>> shift) & 2047;
        const at = histogram[bucket] ?? 0;
        target[at] = row;
        histogram[bucket] = at + 1;
      }
      source = target;
      [target, other] = [other, target];
      if (shift >= 22) break;
    }
    this.#sorted.rows = source;
    this.#sorted.count = count;
    return this.#sorted;
  }

  /**
   * The fused scalar pass: members whose batch qualifies (`Accumulator.fusedValues`) are summed in
   * one loop over their columns; the others update one by one as usual.
   */
  #pushFused(batch: Batch, length: number): void {
    const rows = rowsIn(batch.selection);
    const count = countIn(batch.selection, length);
    const columns = this.#fusedColumns;
    const members = this.#fusedMembers;
    let n = 0;
    try {
      for (const aggregate of this.#fused) {
        if (aggregate.argument === null) continue;
        const value =
          aggregate.sourceColumn !== null
            ? (batch.columns[aggregate.sourceColumn] ??
              aggregate.argument.evaluate(batch, batch.selection))
            : aggregate.argument.evaluate(batch, batch.selection);
        const values = aggregate.accumulator.fusedValues?.(value, rows, count) ?? null;
        if (values === null) {
          aggregate.accumulator.update(value, this.#gids, rows, count, true);
          continue;
        }
        columns[n] = values;
        members[n] = aggregate;
        n += 1;
      }
      if (n === 0) return;
      const totals = this.#fusedTotals;
      fusedSums(columns, n, count, totals);
      for (let j = 0; j < n; j++) members[j]?.accumulator.addFused?.(totals[j] ?? 0, count);
    } finally {
      // The batch's coefficient arrays are borrowed: keep no reference once the push returns
      // (on every exit, an exception included), so a released input is never kept alive.
      for (let j = 0; j < n; j++) columns[j] = NO_COLUMN;
    }
  }

  ready(): Promise<void> {
    return Promise.resolve();
  }

  /** An upper bound of the bytes the output batch of groups [from, from + count) allocates. */
  #outputBytes(from: number, count: number): number {
    let bytes = 0;
    const groups = this.#groups;
    if (groups !== null)
      for (let c = 0; c < this.#keys.length; c++) bytes += groups.keyVectorBytes(c, from, count);
    for (const aggregate of this.#aggregates)
      bytes += aggregate.accumulator.outputBytes(from, count);
    return bytes;
  }

  /** Upper bound for the largest emitted batch and NUMERIC result preparation. The
   * boundary funds this before finish; transitions are complete and remain untouched. */
  outputGrowthBytes(): number {
    const groups = this.#finishedGroups ?? this.groupCount;
    let peak = 0;
    for (let from = 0; from < groups; from += BATCH_ROWS)
      peak = Math.max(peak, 2 * this.#outputBytes(from, Math.min(BATCH_ROWS, groups - from)));
    if (peak <= 2 * this.#target) return peak;
    // Emission halves a batch until it fits the target: past it, only a wider single group counts.
    let widest = this.#target;
    for (let g = 0; g < groups; g++) widest = Math.max(widest, this.#outputBytes(g, 1));
    return Math.min(peak, 2 * widest);
  }

  /** An upper bound of the bytes the output batch of selected single-key group ids allocates. */
  #outputBytesIds(ids: Int32Array): number {
    let bytes = 0;
    const groups = this.#groups;
    if (groups !== null)
      for (let c = 0; c < this.#keys.length; c++) bytes += groups.keyBytesAt(c, ids);
    for (const aggregate of this.#aggregates)
      bytes += aggregate.accumulator.outputBytes(0, ids.length);
    return bytes;
  }

  /** Builds direct read-only ranking sources when every top-N key exposes one. */
  #rankColumns(top: GroupTopN): RankColumn[] | null {
    const groups = this.#groups;
    if (groups === null) return null;
    const sources: RankColumn[] = [];
    for (const key of top.spec.keys) {
      const col =
        key.column === 0
          ? groups.rankKey(0)
          : (this.#aggregates[key.column - 1]?.accumulator.rankColumn?.() ?? null);
      if (col === null) return null;
      sources.push(col);
    }
    return sources;
  }

  /** Emits every group or the selected winners, charged and paced (see the header). */
  finish(): MaybePromise<void> {
    return this.#emit();
  }

  #emit(): MaybePromise<void> {
    if (this.#isAborted()) throw this.#abortReason;
    const groupsTotal =
      this.#finishedGroups ?? (this.#groups === null ? 1 : this.#groups.groupCount);
    const top = this.#top;
    if (top !== null && !this.#selected) {
      const directSources = this.#rankColumns(top);
      while (this.#ranked < groupsTotal) {
        if (this.#clock.due(this.#interval))
          return yieldTask().then(() => {
            afterYield(this.#clock);
            return this.#emit();
          });
        const first = this.#ranked;
        let n = Math.min(BATCH_ROWS, groupsTotal - first);
        if (directSources !== null) {
          top.offerDirect(directSources, first, n);
        } else {
          const needed = () =>
            top.spec.keys.reduce(
              (bytes, key) =>
                bytes +
                (key.column === 0
                  ? (this.#groups?.keyBytes(0, first, n) ?? 0)
                  : (this.#aggregates[key.column - 1]?.accumulator.outputBytes(first, n) ?? 0)),
              0,
            );
          let bytes = needed();
          while (!this.#outputCharge.allocate(bytes)) {
            if (n === 1) throw noRoom("aggregate", bytes, "a group's sort keys");
            n = Math.max(1, n >>> 1);
            bytes = needed();
          }
          try {
            const columns = top.spec.keys.map((key) => {
              const vector =
                key.column === 0
                  ? this.#groups?.emitKey(0, first, n)
                  : this.#aggregates[key.column - 1]?.accumulator.emit(first, n);
              if (!vector) throw new Error("Aggregate rank column");
              return vector;
            });
            top.offer(columns, first, n);
          } finally {
            this.#outputCharge.free(bytes);
          }
        }
        this.#ranked += n;
        if (this.#isAborted()) throw this.#abortReason;
      }
      this.#selected = true;
    }
    const total = top === null ? groupsTotal : top.size;
    // The task's deadline (R23.5): neither `finish` nor a resolved `ready()` starts a slice.
    const expired = (): boolean => this.#closed || this.#clock.due(this.#interval);
    const batchWinners =
      top !== null &&
      this.#keys.length === 1 &&
      this.#aggregates.every(
        (a) =>
          a.reads === "own" &&
          a.accumulator.emitAt !== undefined &&
          a.accumulator.prepare === undefined,
      );
    const winners = batchWinners ? top.winnerIds() : null;
    while (this.#emitted < total) {
      // A downstream push may abort this operator: check before every batch.
      if (this.#isAborted()) throw this.#abortReason;
      if (this.#clock.due(this.#interval))
        return yieldTask().then(() => {
          afterYield(this.#clock);
          return this.#emit();
        });
      if (winners !== null) {
        let count = Math.min(BATCH_ROWS, total - this.#emitted);
        let slice = winners.subarray(this.#emitted, this.#emitted + count);
        let bytes = this.#outputBytesIds(slice);
        while (count > 1 && bytes > this.#target) {
          count = Math.max(1, Math.floor(count / 2));
          slice = winners.subarray(this.#emitted, this.#emitted + count);
          bytes = this.#outputBytesIds(slice);
        }
        while (!this.#outputCharge.allocate(bytes)) {
          if (count === 1) throw noRoom("aggregate", bytes, "a group's results");
          count = Math.max(1, Math.floor(count / 2));
          slice = winners.subarray(this.#emitted, this.#emitted + count);
          bytes = this.#outputBytesIds(slice);
        }
        this.#outputHeld = bytes;
        const columns: FlatVector[] = [];
        try {
          const groups = this.#groups;
          if (groups !== null) columns.push(groups.emitKeyAt(0, slice));
          for (const aggregate of this.#aggregates) {
            if (aggregate.accumulator.emitAt === undefined)
              throw new Error("Missing batch winner emitter");
            columns.push(aggregate.accumulator.emitAt(slice));
          }
        } catch (error) {
          this.#releaseOutput();
          throw error;
        }
        this.#emitted += count;
        if (this.downstream.push({ length: count, columns, selection: null }) === "blocked")
          return this.downstream.ready().then(
            () => {
              this.#releaseOutput();
              return this.#emit();
            },
            (error: unknown) => {
              this.#releaseOutput();
              throw error;
            },
          );
        this.#releaseOutput();
        continue;
      }
      const from = top === null ? this.#emitted : top.group(this.#emitted);
      let count = top === null ? Math.min(BATCH_ROWS, total - this.#emitted) : 1;
      let bytes = this.#outputBytes(from, count);
      while (count > 1 && bytes > this.#target) {
        count = Math.max(1, Math.floor(count / 2));
        bytes = this.#outputBytes(from, count);
      }
      // Charge before building; a refusal halves the batch, down to one group.
      while (!this.#outputCharge.allocate(bytes)) {
        if (count === 1) throw noRoom("aggregate", bytes, "a group's results");
        count = Math.max(1, Math.floor(count / 2));
        bytes = this.#outputBytes(from, count);
      }
      this.#outputHeld = bytes;
      // Expensive per-group results (AVG over NUMERIC) are prepared under the slice's deadline,
      // only for this batch, after its output charge: the batch shrinks to what is ready (its
      // charge stays an upper bound) and the rest resumes after a task yield.
      try {
        for (const { accumulator } of this.#aggregates)
          if (accumulator.prepare !== undefined)
            count = Math.min(count, accumulator.prepare(from, count, expired));
      } catch (error) {
        this.#releaseOutput();
        throw error;
      }
      const columns: Vector[] = [];
      try {
        const groups = this.#groups;
        if (groups !== null)
          for (let c = 0; c < this.#keys.length; c++)
            columns.push(groups.emitKeyVector(c, from, count));
        for (const aggregate of this.#aggregates)
          columns.push(
            aggregate.reads === "own" || aggregate.accumulator.emitAs === undefined
              ? aggregate.accumulator.emit(from, count)
              : aggregate.accumulator.emitAs(
                  aggregate.reads === "average",
                  aggregate.type,
                  from,
                  count,
                ),
          );
      } catch (error) {
        this.#releaseOutput();
        throw error;
      }
      this.#emitted += count;
      if (this.downstream.push({ length: count, columns, selection: null }) === "blocked")
        return this.downstream.ready().then(
          () => {
            this.#releaseOutput();
            return this.#emit();
          },
          (error: unknown) => {
            this.#releaseOutput();
            throw error;
          },
        );
      this.#releaseOutput();
    }
    this.#close();
    return this.downstream.finish();
  }

  /** Aborted by `abort` or by the signal (which then aborts the operator and downstream). */
  #isAborted(): boolean {
    const signal = this.#signal;
    if (!this.#aborted && signal?.aborted === true) this.abort(signal.reason);
    return this.#aborted;
  }

  #releaseOutput(): void {
    if (this.#outputHeld > 0) this.#outputCharge.free(this.#outputHeld);
    this.#outputHeld = 0;
  }

  #close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#keyVectors.length = 0;
    this.#releaseOutput();
    this.#top?.close();
    this.#groups?.close();
    for (const aggregate of this.#aggregates) {
      if (!aggregate.updates) continue;
      aggregate.accumulator.close();
      aggregate.distinct?.close();
    }
  }

  abort(reason: unknown): void {
    if (!this.#aborted) {
      this.#aborted = true;
      this.#abortReason = reason;
    }
    this.#close();
    this.downstream.abort(reason);
  }
}
