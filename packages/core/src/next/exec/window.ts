/**
 * The window operator: `window` rels with PostgreSQL's frames (ROWS / RANGE /
 * GROUPS with offsets, EXCLUDE), grant-or-spill like the sort and the join, with sliced execution.
 *
 * - **Order.** Rows are ordered by (PARTITION BY, ORDER BY): by the grouped sort where it
 *   applies (window-sort.ts: partition ids, normalized key words, radix passes, one gather), else
 *   by the sort operator (sort.ts: its runs, merges, slices and abort checks), over the same
 *   grant (the evaluator closes it). A grouped sort the grant refuses moves its rows to the
 *   sort operator (`#fallback`).
 * - **Partitions.** The evaluator takes the sorted rows one partition at a time. Its rows are
 *   held in a column store; a partition larger than the grant spills them to pages in order,
 *   so only the function arguments stay resident (a column store of the argument columns, and
 *   one per value function for its gathers). At the partition's end, peers, frame bounds and
 *   every function are computed over typed arrays (window-frames.ts), then the rows go out in
 *   batches: the held columns (pages, then the resident chunks, as views) and one column per
 *   function.
 * - **Memory.** Every array is charged: the per-partition scratch grows to the largest
 *   partition and is reused; an argument store that does not fit borrows one progress loan
 *   (rule 5) for its partition.
 * - **Slices.** Arrival, the per-partition kernels and emission are sliced jobs: a task
 *   yield when the slice is due, the abort check at every resumption and after backpressure.
 *
 * Supported: row_number, rank, dense_rank, percent_rank, cume_dist, ntile; lag, lead (offset a
 * constant, a column or a lazy scalar kernel; default a constant or a lazy scalar kernel),
 * first_value, last_value and nth_value over any type;
 * count, count_star, and sum / avg / min / max of integers and floats (min / max also dates and
 * timestamps), and sum / avg / min / max of NUMERIC. RANGE offsets need one supported numeric
 * ORDER BY key. Interval aggregate arguments are refused; value functions gather any supported type.
 */
import { ownedController } from "../signals.js";
import { WindowCheckpoint, WINDOW_ORDINAL_BYTES } from "./window-checkpoint.js";
import { ExpressionMemoryError, slotOf, isValidSlot } from "./kernels/vectors.js";
import { NumericOutOfRangeError, noRoom } from "./errors.js";
import { expressionDataError } from "./expression-errors.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { isFloat8Final, isVariance, WINDOW_FLOAT_STATE_BYTES } from "./window-float.js";
import { bigintBytes, type Grant, type Loan } from "../memory/governor.js";
import { decimalAverages, integerAverages, type DecimalResult } from "./kernels/decimal-div.js";
import {
  DecimalFrame,
  decimalWindowVector,
  isDecimalWindow,
  type DecimalWindowKind,
} from "./window-decimal.js";
import type { PhysicalType } from "../types.js";
import { setInt128 } from "../vector/int128.js";
import type { Batch, FlatVector, Vector } from "../vector/vector.js";
import { BATCH_ROWS, scaleAt, smallCoefficient, specialAt } from "../vector/vector.js";
import { ColumnStore, nullConstant } from "./column-store.js";
import {
  YIELD_INTERVAL_MS,
  afterYield,
  isPromise,
  yieldTask,
  type Operator,
  type PushResult,
  type Transfer,
} from "./pipeline.js";
import { keysEqual, markChanges, type SortColumn } from "./sort-keys.js";
import { BIGINT_BYTES, PartitionStream, streamable, type StreamHost } from "./window-stream.js";
import { temporalKey } from "./window-interval.js";
import { emptyWideChunks, WindowOwner, WindowPage } from "./window-owner.js";
import {
  GroupedRows,
  GroupedTopK,
  groupedSortable,
  groupedTopKSortable,
  TOP_K_FAST_MAX,
} from "./window-sort.js";
import {
  GroupTopKOperator,
  SortOperator,
  sortMinimumBytes,
  type SortContext,
  type SortProfile,
} from "./sort.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
import { PageWriter, SpillFiles, SpilledRun } from "./spill-pages.js";
import { loanGuardedSpillCharge } from "./spill-charge.js";
import { Charge, KeptCharge, Pool, RowStep, SpillIo } from "./spill-pool.js";
import {
  WindowError,
  DEFAULT_ROW,
  NULL_ROW,
  SAFE_PREFIX,
  aggregate,
  fillPeers,
  frameBounds,
  membersOf,
  ranking,
  values as valueRows,
  type AggregateKind,
  type Frame,
  type NumberArg,
  type NumberResult,
  type Peers,
  type RangeKey,
  type RankingKind,
  type ValueKind,
} from "./window-frames.js";

type MaybePromise<T> = T | Promise<T>;

export interface WindowFunctionSpec {
  /** The IR's function name (`WindowCall.fn`). */
  readonly fn: string;
  /** The argument's input column (null for row_number, count_star and the ranking functions). */
  readonly arg: number | null;
  /** lag/lead's offset (default 1), ntile's buckets, nth_value's n: a constant or a column. */
  readonly amount?: number | { readonly column: number } | null;
  /** lag/lead's default: a one-row vector of the argument's type; null for NULL. */
  readonly fallback?: Vector | null;
  /** Current-row int4 offset, evaluated only when that output row is demanded. */
  readonly offsetValue?: (batch: Batch) => Vector;
  /** The offset is not volatile: it may evaluate for a whole batch, with per-row fallback on error. */
  readonly plainOffset?: true;
  /** Evaluated only for DEFAULT_ROW positions of the current (sorted) input batch. */
  readonly defaultValue?: (batch: Batch) => Vector;
  /** The default is not volatile: it may evaluate for a whole batch, with per-row fallback on error. */
  readonly plainDefault?: true;
  /** Null: PostgreSQL's default frame. */
  readonly frame: Frame | null;
  readonly type: PhysicalType;
}

export interface WindowSpec {
  /** Proven sole ranking-function upper bound; the outer predicate remains in place. */
  readonly topK?: number;
  /** Optional resident row count of an unfiltered source scan (for adaptive top-K routing). */
  readonly estimatedRows?: number;
  /** Optional query memory sizing budget in bytes (for adaptive top-K routing). */
  readonly roomBytes?: number;
  /** Phase planner opt-in: preserve peer-stable input on an actual nonempty cut. */
  readonly checkpointable?: boolean;
  readonly types: readonly PhysicalType[];
  readonly partitionBy: readonly number[];
  readonly orderBy: readonly SortColumn[];
  readonly functions: readonly WindowFunctionSpec[];
  /**
   * Rows past which a partition streams (bounded by its frames, not its size: window-stream.ts)
   * instead of being held whole. Default `STREAM_ROWS`; tests lower it.
   */
  readonly streamRows?: number;
  /**
   * Test seam: `"sort"` orders rows with the sort operator even where the grouped sort applies
   * (window-sort.ts). Default: the grouped sort when it applies.
   */
  readonly sortPath?: "grouped" | "sort";
}

/** Module-level sync-only scratch for single-row partition batch averages. */
const ONE_DIVISORS = new Int32Array(BATCH_ROWS).fill(1);
const SINGLE_AVG_SUMS = new Float64Array(BATCH_ROWS);
const SINGLE_AVG_VALID = new Uint8Array(BATCH_ROWS);
const CONST_I64_ONE: FlatVector = {
  form: "flat",
  type: { kind: "int64" },
  length: 1,
  validity: null,
  data: { layout: "int64", values: { repr: "safe", values: Float64Array.of(1) } },
};
const CONST_I32_ONE: FlatVector = {
  form: "flat",
  type: { kind: "int32", bits: 32 },
  length: 1,
  validity: null,
  data: { layout: "i32", values: Int32Array.of(1) },
};
const CONST_F64_ZERO: FlatVector = {
  form: "flat",
  type: { kind: "float64" },
  length: 1,
  validity: null,
  data: { layout: "f64", values: Float64Array.of(0) },
};
const CONST_F64_ONE: FlatVector = {
  form: "flat",
  type: { kind: "float64" },
  length: 1,
  validity: null,
  data: { layout: "f64", values: Float64Array.of(1) },
};

function frameIncludesSingleRow(frame: Frame | null): boolean {
  if (frame === null) return true;
  if (frame.exclude !== "no-others" && frame.exclude !== "ties") return false;
  if (
    frame.unit === "range" &&
    (frame.start.kind === "preceding" || frame.end.kind === "following")
  )
    return false;
  const startOk =
    frame.start.kind === "unbounded-preceding" ||
    frame.start.kind === "current-row" ||
    (frame.start.kind === "preceding" &&
      typeof frame.start.offset === "number" &&
      Number.isInteger(frame.start.offset) &&
      frame.start.offset >= 0);
  const endOk =
    frame.end.kind === "current-row" ||
    frame.end.kind === "unbounded-following" ||
    (frame.end.kind === "following" &&
      typeof frame.end.offset === "number" &&
      Number.isInteger(frame.end.offset) &&
      frame.end.offset >= 0);
  return startOk && endOk;
}

function canFastSingleRowCall(types: readonly PhysicalType[], call: WindowFunctionSpec): boolean {
  switch (call.fn) {
    case "row_number":
    case "rank":
    case "dense_rank":
      return call.type.kind === "int64" || call.type.kind === "int32";
    case "percent_rank":
    case "cume_dist":
      return call.type.kind === "float64";
    case "ntile":
      return (
        typeof call.amount === "number" &&
        Number.isInteger(call.amount) &&
        call.amount >= 1 &&
        call.type.kind === "int32"
      );
    case "lag":
    case "lead": {
      if (call.offsetValue !== undefined || call.defaultValue !== undefined) return false;
      const offset = call.amount ?? 1;
      if (typeof offset !== "number" || offset < 0) return false;
      if (offset >= 1) {
        return (
          call.fallback == null ||
          ((call.fallback.form === "flat" || call.fallback.form === "constant") &&
            call.fallback.type.kind === call.type.kind)
        );
      }
      return call.arg !== null && types[call.arg]?.kind === call.type.kind;
    }
    case "count_star":
    case "count":
      return frameIncludesSingleRow(call.frame) && call.type.kind === "int64";
    case "min":
    case "max":
    case "first_value":
    case "last_value": {
      if (!frameIncludesSingleRow(call.frame) || call.arg === null) return false;
      const argType = types[call.arg];
      if (argType?.kind !== call.type.kind) return false;
      return (
        call.type.kind !== "decimal" ||
        (argType.kind === "decimal" && call.type.scale === argType.scale)
      );
    }
    case "nth_value": {
      if (!frameIncludesSingleRow(call.frame) || call.arg === null) return false;
      if (typeof call.amount !== "number" || !Number.isInteger(call.amount) || call.amount < 1)
        return false;
      if (call.amount > 1) return true;
      const argType = types[call.arg];
      if (argType?.kind !== call.type.kind) return false;
      return (
        call.type.kind !== "decimal" ||
        (argType.kind === "decimal" && call.type.scale === argType.scale)
      );
    }
    case "sum": {
      if (!frameIncludesSingleRow(call.frame) || call.arg === null) return false;
      const argType = types[call.arg];
      if (argType === undefined) return false;
      if (argType.kind === "int32" && call.type.kind === "int64") return true;
      if (
        (argType.kind === "int32" || argType.kind === "int64") &&
        call.type.kind === "decimal" &&
        (call.type.scale === null || call.type.scale === 0)
      )
        return true;
      if (argType.kind === "float64" && call.type.kind === "float64") return true;
      if (argType.kind === "float32" && call.type.kind === "float32") return true;
      return (
        argType.kind === "decimal" &&
        call.type.kind === "decimal" &&
        argType.scale === call.type.scale
      );
    }
    case "avg": {
      if (!frameIncludesSingleRow(call.frame) || call.arg === null) return false;
      const argType = types[call.arg];
      if (argType === undefined) return false;
      if (argType.kind === "float64" && call.type.kind === "float64") return true;
      return (argType.kind === "int32" || argType.kind === "int64") && call.type.kind === "decimal";
    }
    default:
      return false;
  }
}

/**
 * Partitions up to this many rows are evaluated resident while the grant holds them (one it
 * refuses streams anyway); larger ones always stream.
 */
export const STREAM_ROWS = 2 ** 22;
/** Partitions of at most this many rows are gathered into shared output batches (`#packed`). */
const PACKED_PARTITION_ROWS = 256;
/** Text and other varying bytes a gathered output batch holds per column. */
const PACKED_BYTES = 256 * 1024;
if (STREAM_ROWS >= 2 ** 31) throw new RangeError("Resident window row indices must fit int32");

export interface WindowProfile {
  /** A proven sole ranking bound avoids full window payload/evaluation. */
  boundedRanking: boolean;
  rowsIn: number;
  rowsOut: number;
  partitions: number;
  largestPartition: number;
  /** Partitions whose rows spilled while they were gathered. */
  spilledPartitions: number;
  /** Partitions evaluated as a stream (past `streamRows`). */
  streamedPartitions: number;
  spilledBytes: number;
  peakHeldBytes: number;
  loans: number;
  /** Rows ordered by the grouped sort (window-sort.ts), and its refusals (rows moved to the sort). */
  groupedRows: number;
  groupedFallbacks: number;
  /** Consecutive 1-row partitions emitted by the vectorized single-row batch path. */
  singleRowPartitions: number;
  /** Times the peer flags of a partition being gathered were refused the room to grow. */
  flagRefusals: number;
  sort: SortProfile;
}

const POOL_BYTES = 1024 * 1024;
const RANKING: ReadonlySet<string> = new Set([
  "row_number",
  "rank",
  "dense_rank",
  "percent_rank",
  "cume_dist",
  "ntile",
]);
const VALUE: ReadonlySet<string> = new Set([
  "lag",
  "lead",
  "first_value",
  "last_value",
  "nth_value",
]);
const AGGREGATE: ReadonlySet<string> = new Set([
  "count",
  "count_star",
  "sum",
  "avg",
  "var_pop",
  "var_samp",
  "stddev_pop",
  "stddev_samp",
  "min",
  "max",
]);

/** Bytes a window operator needs admitted before it runs (the sort's, then its own). */
export function windowMinimumBytes(types: readonly PhysicalType[], functions = 1): number {
  let row = 16;
  for (const type of types) row += type.kind === "text" || type.kind === "bytes" ? 24 : 17;
  return (
    sortMinimumBytes(types) +
    POOL_BYTES +
    2 * 2048 * row +
    16 * 1024 * (types.length + 2) +
    functions * (BATCH_ROWS * (32 + 9 + BIGINT_BYTES) + 32 * 1024) +
    // A streaming partition's working set for a bounded frame: its ring (4,096 rows), a few
    // pages in flight and the output chunk (window-stream.ts).
    functions * 4096 * 48 +
    functions * 3 * WINDOW_FLOAT_STATE_BYTES +
    4096 * 16 +
    1024 * 1024 +
    64 * 1024
  );
}

/** Complete native minimum for the phase-capable variant, including its hidden key column. */
export function windowRetainingMinimumBytes(types: readonly PhysicalType[], functions = 1): number {
  return (
    windowMinimumBytes(types, functions) +
    WINDOW_ORDINAL_BYTES +
    sortMinimumBytes([...types, { kind: "int64" }]) -
    sortMinimumBytes(types)
  );
}

function numeric(type: PhysicalType): boolean {
  return (
    type.kind === "int32" ||
    type.kind === "int64" ||
    type.kind === "float32" ||
    type.kind === "float64"
  );
}

function integral(type: PhysicalType): boolean {
  return type.kind === "int32" || type.kind === "int64";
}

/** Refuses what the evaluator does not support (lowering produced it; see the module comment). */
export function validateWindowSpec(spec: WindowSpec): void {
  const rows = spec.streamRows;
  if (rows !== undefined && (!Number.isInteger(rows) || rows < 0 || rows > STREAM_ROWS))
    throw new RangeError(`Window streamRows must be between 0 and ${String(STREAM_ROWS)}`);
  for (const call of spec.functions) {
    const known = RANKING.has(call.fn) || VALUE.has(call.fn) || AGGREGATE.has(call.fn);
    if (!known) throw new TypeError(`Window function ${call.fn} is not supported`);
    const arg = call.arg === null ? null : spec.types[call.arg];
    if (call.arg !== null && arg === undefined)
      throw new RangeError("Window argument out of range");
    if (AGGREGATE.has(call.fn) && call.fn !== "count_star" && call.fn !== "count") {
      const ok =
        arg !== undefined &&
        arg !== null &&
        // Lowering builds the exact variances from COUNT and SUM.
        ((numeric(arg) && !(isVariance(call.fn) && integral(arg))) ||
          isDecimalWindow(call.fn, arg.kind) ||
          ((call.fn === "min" || call.fn === "max") &&
            (arg.kind === "date" || arg.kind === "timestamp" || arg.kind === "time")));
      if (!ok)
        throw new TypeError(
          `Window ${call.fn} over ${arg?.kind ?? "nothing"} is not supported yet`,
        );
    }
    if (VALUE.has(call.fn) && call.arg === null)
      throw new TypeError(`Window ${call.fn} needs an argument`);
    const amount = call.amount;
    if (amount !== undefined && amount !== null && typeof amount !== "number") {
      const type = spec.types[amount.column];
      if (type === undefined || !integral(type))
        throw new TypeError(`Window ${call.fn}'s amount must be an integer column`);
    }
    if (call.frame?.unit === "range") {
      const offsets =
        call.frame.start.kind === "preceding" ||
        call.frame.start.kind === "following" ||
        call.frame.end.kind === "preceding" ||
        call.frame.end.kind === "following";
      const key = spec.orderBy[0];
      const type = key === undefined ? undefined : spec.types[key.column];
      if (offsets && (spec.orderBy.length !== 1 || type === undefined || !rangeable(type)))
        throw new TypeError("RANGE with an offset needs one numeric or temporal ORDER BY key");
    }
  }
}

/** Whether each offset must be evaluated after the rows before its own were consumed. */
function ordersOffset(call: WindowFunctionSpec): boolean {
  return call.offsetValue !== undefined && call.plainOffset !== true;
}

/** Whether each default must be evaluated after the rows before its own were consumed. */
function ordersDefault(call: WindowFunctionSpec): boolean {
  return call.defaultValue !== undefined && call.plainDefault !== true;
}

/**
 * Whether anything but the partitioning reads the (single) partition column: a function's
 * argument or amount, or an ORDER BY key. Otherwise the grouped path neither stores nor gathers
 * it per row (window-sort.ts): its value goes out as a constant.
 */
function partitionRead(spec: WindowSpec): boolean {
  if (
    spec.functions.some((call) => call.defaultValue !== undefined || call.offsetValue !== undefined)
  )
    return true;
  const part = spec.partitionBy[0];
  if (part === undefined || spec.partitionBy.length !== 1) return true;
  if (spec.orderBy.some((key) => key.column === part)) return true;
  return spec.functions.some(
    (call) =>
      call.arg === part ||
      (call.amount !== undefined &&
        call.amount !== null &&
        typeof call.amount !== "number" &&
        call.amount.column === part),
  );
}

function rangeable(type: PhysicalType): boolean {
  return numeric(type) || temporalKey(type) !== null;
}

/** A grant whose `close` is the evaluator's (the sort finishes first and must not close it). */
function deferClose(grant: Grant): Grant {
  return new Proxy(grant, {
    get(target, property) {
      if (property === "close") return () => undefined;
      const value: unknown = Reflect.get(target, property, target);
      return typeof value === "function"
        ? (value as (...args: unknown[]) => unknown).bind(target)
        : value;
    },
  });
}

/** Output demand applies to evaluation, never to the blocking input sort. */
interface WindowContext extends SortContext {
  readonly stopped?: () => boolean;
  readonly retireVarlen?: () => void;
}

/** `ROW_NUMBER() / RANK() / … OVER (PARTITION BY … ORDER BY … frame)` (see the module comment). */
export class WindowOperator implements Operator {
  readonly spec: WindowSpec;
  #sort: SortOperator | GroupTopKOperator;
  #boundedRanking: boolean;
  readonly #context: SortContext;
  readonly #evaluator: Evaluator;
  /** The grouped sort's rows while it applies (null: the sort operator has the rows). */
  #grouped: GroupedRows | null = null;
  /** Streaming per-partition top-K while it applies (null: GroupTopKOperator has the rows). */
  #groupedTopK: GroupedTopK | null = null;
  readonly #topKEligible: boolean;
  readonly #topKRanking: "row_number" | "rank" | "dense_rank";
  /** True after returning from `GroupedRows` to `GroupedTopK`, preventing oscillation. */
  #lockedToTopK = false;
  /** True after `GroupedTopK` intentionally switches to `GroupedRows` (allows return only on refusal). */
  #lockedToGrouped = false;
  /** Next `GroupedRows.rows` threshold at which to re-check returning to `GroupedTopK`. */
  #nextGroupedRecheck = 65_536;
  /** Next `GroupedTopK.rowsIn` threshold at which to re-check switching / spilling. */
  #nextTopKCostCheck = 4_096;
  readonly #pushSlice = new Slice(YIELD_INTERVAL_MS);
  #topKRowsIn = 0;
  #topKRejected = 0;
  #topKCompactions = 0;
  #topKFinished = false;
  #pending: Promise<void> | null = null;
  #inputWork: Promise<void> | null = null;
  /** A synchronous sort push is running (an abort it causes must wait for its readiness). */
  #pushing = false;
  #started = false;
  #finishing = false;
  #checkpointed = false;
  #restoreStarted = false;
  #priorSpilledBytes = 0;
  #nextOrdinal = 0n;
  #ordinals: WindowOwner<BigInt64Array> | null = null;
  #phaseWork: Promise<unknown> | null = null;
  #aborting: Promise<void> | null = null;
  readonly #cancel = ownedController();
  readonly #grant: Grant;

  constructor(spec: WindowSpec, context: WindowContext, downstream: Operator) {
    validateWindowSpec(spec);
    this.spec = spec;
    const grant = deferClose(context.grant);
    this.#grant = context.grant;
    const shared: WindowContext = {
      ...context,
      grant,
      signal: context.signal
        ? AbortSignal.any([context.signal, this.#cancel.signal])
        : this.#cancel.signal,
    };
    this.#context = shared;
    this.#evaluator = new Evaluator(spec, shared, context.grant, downstream);
    const call = spec.functions.length === 1 ? spec.functions[0] : undefined;
    const hasTopK =
      spec.topK !== undefined &&
      Number.isSafeInteger(spec.topK) &&
      spec.topK > 0 &&
      call?.frame === null;
    this.#boundedRanking = hasTopK && (call.fn === "rank" || call.fn === "row_number");
    const isDenseRankTopK = hasTopK && call.fn === "dense_rank";
    this.#topKRanking =
      call?.fn === "dense_rank" ? "dense_rank" : call?.fn === "rank" ? "rank" : "row_number";
    const groupedRowBytes =
      spec.types.reduce(
        (sum, type) =>
          sum +
          (type.kind === "bool"
            ? 1
            : type.kind === "int32" || type.kind === "float32" || type.kind === "date"
              ? 4
              : type.kind === "int64" || type.kind === "float64" || type.kind === "timestamp"
                ? 8
                : 16),
        0,
      ) +
      37 +
      8 * spec.orderBy.length;
    const groupedLikelyFits =
      !(this.#boundedRanking || isDenseRankTopK) ||
      spec.estimatedRows === undefined ||
      spec.estimatedRows * groupedRowBytes <= (spec.roomBytes ?? grant.held);
    const canGroupedSort =
      spec.sortPath !== "sort" && groupedSortable(spec.types, spec.partitionBy, spec.orderBy);
    this.#topKEligible =
      (this.#boundedRanking || isDenseRankTopK) &&
      spec.types.length > 0 &&
      spec.sortPath !== "sort" &&
      (spec.topK ?? 0) <= TOP_K_FAST_MAX &&
      groupedTopKSortable(spec.types, spec.partitionBy, spec.orderBy);
    if (this.#topKEligible)
      try {
        this.#groupedTopK = new GroupedTopK(
          spec.types,
          spec.partitionBy,
          spec.orderBy,
          spec.topK ?? 1,
          this.#topKRanking,
          new Charge(grant),
          partitionRead(spec),
        );
      } catch (error) {
        if (!(error instanceof MemoryAdmissionError)) throw error;
        this.#groupedTopK = null;
      }
    if (this.#groupedTopK === null && groupedLikelyFits && canGroupedSort)
      try {
        this.#grouped = new GroupedRows(
          spec.types,
          spec.partitionBy,
          spec.orderBy,
          new Charge(grant),
          partitionRead(spec),
        );
      } catch (error) {
        if (!(error instanceof MemoryAdmissionError)) throw error;
        // Its first buffers were refused: the sort operator takes the rows.
        this.#grouped = null;
      }
    this.#sort = this.#boundedRanking
      ? new GroupTopKOperator(
          {
            types: spec.types,
            partitionBy: spec.partitionBy,
            orderBy: spec.orderBy,
            k: spec.topK ?? 1,
            ranking: call?.fn === "rank" ? "rank" : "row_number",
            partitionNulls: "last",
          },
          shared,
          downstream,
        )
      : this.#makeSort(false);
  }

  #makeSort(ordinals: boolean): SortOperator {
    const spec = this.spec;
    this.#evaluator.keepRoom();
    const keys: SortColumn[] = [
      ...spec.partitionBy.map((column): SortColumn => ({
        column,
        direction: "asc",
        nulls: "last",
        collation: null,
      })),
      ...spec.orderBy,
      ...(ordinals
        ? [
            {
              column: spec.types.length,
              direction: "asc" as const,
              nulls: "last" as const,
              collation: null,
            },
          ]
        : []),
    ];
    return new SortOperator(
      {
        types: ordinals ? [...spec.types, { kind: "int64" }] : spec.types,
        keys,
        limit: null,
        offset: 0,
        withTies: false,
      },
      ordinals ? { ...this.#context, columnar: false } : this.#context,
      ordinals
        ? {
            push: (batch, transfer) =>
              this.#evaluator.push(
                { ...batch, columns: batch.columns.slice(0, spec.types.length) },
                transfer,
              ),
            ready: () => this.#evaluator.ready(),
            finish: () => this.#evaluator.finish(),
            abort: (reason) => this.#evaluator.abort(reason),
          }
        : this.#evaluator,
    );
  }

  /** Only an actual cut/fallback pays for stable continuation ordinals. */
  async #enableOrdinals(): Promise<void> {
    if (this.#ordinals) return;
    if (this.#sort instanceof GroupTopKOperator)
      this.#sort.abort(new Error("Window ranking route retired"));
    else this.#sort.discard();
    await this.#sort.closed;
    this.#boundedRanking = false;
    this.#evaluator.checkAborted();
    if (!this.#grant.allocate(WINDOW_ORDINAL_BYTES))
      throw new RangeError("Window ordinals must be admitted");
    this.#ordinals = new WindowOwner(
      new BigInt64Array(BATCH_ROWS),
      this.#grant,
      WINDOW_ORDINAL_BYTES,
    );
    this.#sort = this.#makeSort(true);
  }

  #pushFallback(batch: Batch, start: bigint): PushResult {
    return this.#sort.push(this.#boundedRanking ? batch : this.#withOrdinals(batch, start));
  }

  #withOrdinals(batch: Batch, start: bigint): Batch {
    const values = this.#ordinals?.value;
    if (!values) return batch;
    const selection = batch.selection;
    for (let i = 0; i < (selection?.count ?? batch.length); i++) {
      const row = selection ? (selection.rows[i] ?? 0) : i;
      values[row] = start + BigInt(i);
    }
    return {
      ...batch,
      columns: [
        ...batch.columns,
        {
          form: "flat",
          type: { kind: "int64" },
          length: batch.length,
          validity: null,
          data: { layout: "int64", values: { repr: "int64", values } },
        },
      ],
    };
  }

  get profile(): WindowProfile {
    const profile = this.#evaluator.profile;
    const sortProfile = this.#sort.profile;
    if (this.#boundedRanking || this.#groupedTopK !== null || this.#topKFinished) {
      const tk = this.#groupedTopK;
      const extraIn = this.#topKRowsIn + (tk !== null ? tk.rowsIn : 0);
      const extraRej = this.#topKRejected + (tk !== null ? tk.rejected : 0);
      const extraComp = this.#topKCompactions + (tk !== null ? tk.compactions : 0);
      profile.sort =
        extraIn > 0 || extraRej > 0 || extraComp > 0
          ? {
              ...sortProfile,
              rowsIn: this.spec.checkpointable
                ? Number(this.#nextOrdinal)
                : sortProfile.rowsIn + extraIn,
              rowsOut:
                tk !== null || this.#topKRowsIn > 0
                  ? profile.rowsOut + sortProfile.rowsOut
                  : sortProfile.rowsOut,
              rejected: sortProfile.rejected + extraRej,
              compactions: sortProfile.compactions + extraComp,
            }
          : sortProfile;
      profile.boundedRanking = true;
      // A checkpoint may replay fewer candidates than original arrivals.
      if (profile.groupedRows === 0) {
        profile.rowsIn = this.spec.checkpointable
          ? Number(this.#nextOrdinal)
          : tk !== null
            ? this.#topKRowsIn + tk.rowsIn
            : this.#topKRowsIn > 0
              ? this.#topKRowsIn + sortProfile.rowsIn
              : sortProfile.rowsIn;
        profile.rowsOut =
          tk !== null || (this.#topKRowsIn > 0 && profile.rowsOut > 0)
            ? profile.rowsOut + sortProfile.rowsOut
            : sortProfile.rowsOut;
      }
    } else {
      profile.sort = sortProfile;
      profile.boundedRanking = false;
    }
    profile.spilledBytes = this.#priorSpilledBytes + this.#evaluator.files.written;
    return profile;
  }

  /**
   * Hands off from `GroupedTopK` to `GroupedRows` when `groups * k` is large relative to the
   * input and buffering fits inside the room budget; drains reverse chunks so `topK` frees
   * memory as `grouped` fills, falling back to `this.#sort` if `GroupedRows` runs out of room.
   */
  async #switchTopKToGrouped(): Promise<void> {
    const topK = this.#groupedTopK;
    if (topK === null) return;
    this.#groupedTopK = null;
    let grouped: GroupedRows | null = null;
    let tmp: ColumnStore | null = null;
    let releaseLists: (() => void) | null = null;
    let switched = false;
    try {
      // Fast bulk path when no rows were evicted and the partition column was not skipped:
      // every row in `topK.store` is live, so drain whole chunks directly into `GroupedRows`
      // without materializing `liveRowIds` or gathering through a temporary `ColumnStore`.
      const allLiveDirect = topK.evicted === 0 && !topK.skippedPartition;
      const cols = this.spec.types.map((_, c) => c);
      if (allLiveDirect) {
        const liveCount = topK.store.rows;
        this.#topKRowsIn += topK.rowsIn - liveCount;
        this.#topKRejected += topK.rejected;
        this.#topKCompactions += topK.compactions + (topK.rowsIn > liveCount ? 1 : 0);
        topK.releaseTracking();
        try {
          grouped = new GroupedRows(
            this.spec.types,
            this.spec.partitionBy,
            this.spec.orderBy,
            new Charge(this.#context.grant),
            partitionRead(this.spec),
          );
        } catch (error) {
          if (!(error instanceof MemoryAdmissionError)) throw error;
          // Allocation failed; grouped stays null and drains straight to `#sort` below.
        }
        this.#evaluator.checkAborted();
        let fellBack = grouped === null;
        if (fellBack && this.spec.checkpointable && !this.#boundedRanking)
          await this.#enableOrdinals();
        const { store } = topK;
        // A tiny early-switch prefix (<= 4 chunks) drains forward so already-sorted streams keep
        // their sortedness in `GroupedRows`; larger prefixes drain in reverse and truncate as they
        // go so peak memory never doubles.
        const forward = store.chunkCount <= 4;
        const startC = forward ? 0 : store.chunkCount - 1;
        const stepC = forward ? 1 : -1;
        for (let c = startC; forward ? c < store.chunkCount : c >= 0; c += stepC) {
          const length = Math.min(store.chunkRows, store.rows - c * store.chunkRows);
          if (length > 0) {
            const columns: Vector[] = cols.map((col) => store.chunk(col, c));
            const batch: Batch = { length, columns, selection: null };
            const ord = BigInt(c * store.chunkRows);
            if (!fellBack && grouped !== null) {
              if (!grouped.add(batch)) {
                fellBack = true;
                this.#grouped = grouped;
                grouped = null;
                await this.#fallback();
                if (this.#pushFallback(batch, ord) === "blocked") await this.#sort.ready();
              }
            } else {
              if (this.#pushFallback(batch, ord) === "blocked") await this.#sort.ready();
            }
          }
          if (!forward) store.truncate(c * store.chunkRows);
          if (this.#pushSlice.due()) {
            await yieldTask();
            afterYield(this.#pushSlice.clock);
            this.#evaluator.checkAborted();
          }
        }
        if (!fellBack && grouped !== null) {
          this.#grouped = grouped;
          grouped = null;
          this.#lockedToGrouped = topK.lockGroupedSwitch;
          switched = true;
        }
        return;
      }

      const { ids, gids, offsets, count, release } = await runSliced(
        topK.liveRowIdsByChunkJob(this.#pushSlice, true),
        this.#pushSlice,
        () => this.#evaluator.checkAborted(),
      );
      releaseLists = release;
      this.#topKRowsIn += topK.rowsIn - count;
      this.#topKRejected += topK.rejected;
      this.#topKCompactions += topK.compactions + (topK.rowsIn > count ? 1 : 0);
      topK.releaseTracking();
      try {
        grouped = new GroupedRows(
          this.spec.types,
          this.spec.partitionBy,
          this.spec.orderBy,
          new Charge(this.#context.grant),
          partitionRead(this.spec),
        );
      } catch (error) {
        if (!(error instanceof MemoryAdmissionError)) throw error;
        // Allocation failed; grouped stays null and drains straight to `#sort` below.
      }
      const partCol = this.spec.partitionBy[0] ?? -1;
      const gather = new ColumnStore(topK.store.types, this.#evaluator.pool, {
        chunkRows: BATCH_ROWS,
        targetBytes: PACKED_BYTES,
        varlenBytes: 4096,
      });
      tmp = gather;
      this.#evaluator.checkAborted();
      let fellBack = grouped === null;
      if (fellBack && this.spec.checkpointable && !this.#boundedRanking)
        await this.#enableOrdinals();
      for (let c = topK.store.chunkCount - 1; c >= 0; c--) {
        let at = offsets[c] ?? 0;
        const end = offsets[c + 1] ?? 0;
        while (at < end) {
          gather.reset(this.#evaluator.pool.owes);
          const take = Math.min(BATCH_ROWS, end - at);
          let done = 0;
          while (done < take) {
            const added = gather.appendFrom(topK.store, cols, ids, at + done, take - done);
            if (added === 0) {
              if (done > 0) break;
              gather.reset(true);
              await this.#evaluator.io.need(
                gather.appendFromNeed(topK.store, cols, ids[at + done] ?? 0),
              );
              this.#evaluator.checkAborted();
              continue;
            }
            done += added;
          }
          const columns: Vector[] = this.spec.types.map((_, col) => gather.chunk(col, 0));
          if (topK.skippedPartition && partCol >= 0) {
            let partVec = topK.partitionColumnFor(gids, at, done, this.#evaluator.pool);
            while (partVec !== null && "needed" in partVec) {
              await this.#evaluator.io.need(partVec.needed);
              this.#evaluator.checkAborted();
              partVec = topK.partitionColumnFor(gids, at, done, this.#evaluator.pool);
            }
            if (partVec !== null) columns[partCol] = partVec;
          }
          const batch: Batch = { length: done, columns, selection: null };
          const ord = BigInt(at);
          if (!fellBack && grouped !== null) {
            if (!grouped.add(batch)) {
              fellBack = true;
              this.#grouped = grouped;
              grouped = null;
              await this.#fallback();
              if (this.#pushFallback(batch, ord) === "blocked") await this.#sort.ready();
            }
          } else {
            if (this.#pushFallback(batch, ord) === "blocked") await this.#sort.ready();
          }
          at += done;
          if (this.#pushSlice.due()) {
            await yieldTask();
            afterYield(this.#pushSlice.clock);
            this.#evaluator.checkAborted();
          }
        }
        topK.store.truncate(c * topK.store.chunkRows);
      }
      if (!fellBack && grouped !== null) {
        this.#grouped = grouped;
        grouped = null;
        this.#lockedToGrouped = topK.lockGroupedSwitch;
        switched = true;
      }
    } finally {
      releaseLists?.();
      tmp?.close();
      topK.close();
      if (!switched && grouped !== null) grouped.close();
    }
  }

  /**
   * Whether `GroupedRows` has accumulated enough rows per group that switching back to bounded
   * `GroupedTopK` will immediately discard a large fraction of buffered rows and cap all future
   * memory at `O(groups * k)`.
   */
  #canReturnToTopK(grouped: GroupedRows, onRefusal: boolean): boolean {
    if (!this.#topKEligible || this.#lockedToTopK) return false;
    if (!onRefusal && this.#lockedToGrouped) return false;
    const k = this.spec.topK ?? 0;
    if (k <= 0 || k > TOP_K_FAST_MAX) return false;
    const keptBound = grouped.groups * k;
    return onRefusal ? keptBound * 4 <= grouped.rows * 3 : keptBound * 2 <= grouped.rows;
  }

  /**
   * Returns from `GroupedRows` to `GroupedTopK`, draining reverse chunks and truncating
   * `GroupedRows` after each chunk so memory passes cleanly without doubling. Locks the
   * operator in `GroupedTopK` so it never oscillates. Returns true if `GroupedTopK` now owns
   * the rows; false if it had to fall back to `this.#sort` (or if `GroupedTopK` could not start).
   */
  async #switchGroupedToTopK(): Promise<boolean> {
    const grouped = this.#grouped;
    if (grouped === null) return false;
    this.#grouped = null;
    this.#lockedToTopK = true;
    grouped.releaseTracking();
    let topK: GroupedTopK | null = null;
    try {
      topK = new GroupedTopK(
        this.spec.types,
        this.spec.partitionBy,
        this.spec.orderBy,
        this.spec.topK ?? 1,
        this.#topKRanking,
        new Charge(this.#context.grant),
        partitionRead(this.spec),
      );
    } catch (error) {
      if (!(error instanceof MemoryAdmissionError)) throw error;
      // Allocation failed: drain `grouped` straight to `this.#sort` below.
    }
    const store = grouped.store;
    let fellBack = topK === null;
    try {
      this.#evaluator.checkAborted();
      if (fellBack && this.spec.checkpointable && !this.#boundedRanking)
        await this.#enableOrdinals();
      for (let c = store.chunkCount - 1; c >= 0; c--) {
        let columns = grouped.batchColumns(c, this.#evaluator.pool);
        while ("needed" in columns) {
          await this.#evaluator.io.need(columns.needed);
          this.#evaluator.checkAborted();
          columns = grouped.batchColumns(c, this.#evaluator.pool);
        }
        const length = Math.min(store.chunkRows, store.rows - c * store.chunkRows);
        const raw: Batch = { length, columns, selection: null };
        const ord = BigInt(c * store.chunkRows);
        if (length > 0) {
          if (!fellBack && topK !== null) {
            if (!topK.add(raw)) {
              fellBack = true;
              this.#groupedTopK = topK;
              topK = null;
              await this.#fallbackTopK();
              if (this.#pushFallback(raw, ord) === "blocked") await this.#sort.ready();
            }
          } else {
            if (this.#pushFallback(raw, ord) === "blocked") await this.#sort.ready();
          }
        }
        store.truncate(c * store.chunkRows);
        await yieldTask();
        this.#evaluator.checkAborted();
      }
      if (!fellBack && topK !== null) {
        this.#groupedTopK = topK;
        topK = null;
        return true;
      }
      return false;
    } finally {
      grouped.close();
      if (topK !== null) topK.close();
    }
  }

  /** Cooperatively compacts dead evicted rows in `#groupedTopK` in bounded slices. */
  #compactTopK(): MaybePromise<boolean> {
    const topK = this.#groupedTopK;
    if (!topK?.canCompact) return false;
    const slice = new Slice(YIELD_INTERVAL_MS);
    return runSliced(topK.compactJob(slice), slice, () => this.#evaluator.checkAborted());
  }

  /**
   * The grant refused `GroupedTopK` (or a checkpoint was requested): release tracking arrays,
   * then drain reverse chunks of surviving candidates to `GroupTopKOperator`, truncating
   * `topK.store` after each chunk so memory passes cleanly without forcing premature spills.
   */
  async #fallbackTopK(): Promise<void> {
    const topK = this.#groupedTopK;
    if (topK === null) return;
    this.#groupedTopK = null;
    let releaseLists: (() => void) | null = null;
    try {
      const { ids, gids, offsets, count, release } = await runSliced(
        topK.liveRowIdsByChunkJob(this.#pushSlice, true),
        this.#pushSlice,
        () => this.#evaluator.checkAborted(),
      );
      releaseLists = release;
      this.#topKRowsIn += topK.rowsIn - count;
      this.#topKRejected += topK.rejected;
      this.#topKCompactions += topK.compactions + (topK.rowsIn > count ? 1 : 0);
      topK.releaseTracking();
      const cols = this.spec.types.map((_, c) => c);
      const partCol = this.spec.partitionBy[0] ?? -1;
      // The sort copies what it is given and may borrow for it, so the rows are pushed from the
      // store itself (last chunk first, truncating after each chunk so memory passes cleanly).
      const { store } = topK;
      const mask = store.chunkMask;
      this.#evaluator.checkAborted();
      if (this.spec.checkpointable && !this.#boundedRanking) await this.#enableOrdinals();
      for (let k = store.chunkCount - 1; k >= 0; k--) {
        const from = offsets[k] ?? 0;
        const to = offsets[k + 1] ?? 0;
        const chunkLen = to - from;
        if (chunkLen > 0) {
          const columns: Vector[] = cols.map((c) => store.chunk(c, k));
          const length = Math.min(store.chunkRows, store.rows - k * store.chunkRows);
          const rows = new Uint16Array(chunkLen);
          for (let i = 0; i < chunkLen; i++) rows[i] = (ids[from + i] ?? 0) & mask;
          rows.sort();
          if (topK.skippedPartition && partCol >= 0) {
            const groups = new Int32Array(length);
            for (let i = from; i < to; i++) groups[(ids[i] ?? 0) & mask] = gids[i] ?? 0;
            let partVec = topK.partitionColumnFor(groups, 0, length, this.#evaluator.pool);
            while (partVec !== null && "needed" in partVec) {
              await this.#evaluator.io.need(partVec.needed);
              this.#evaluator.checkAborted();
              partVec = topK.partitionColumnFor(groups, 0, length, this.#evaluator.pool);
            }
            if (partVec !== null) columns[partCol] = partVec;
          }
          const selection = { rows, count: chunkLen };
          if (this.#pushFallback({ length, columns, selection }, BigInt(from)) === "blocked")
            await this.#sort.ready();
          await yieldTask();
          afterYield(this.#pushSlice.clock);
          this.#evaluator.checkAborted();
        }
        store.truncate(k * store.chunkRows);
      }
    } finally {
      releaseLists?.();
      topK.close();
    }
  }

  /**
   * The grant refused the grouped sort: its rows move to the sort operator (the last chunk
   * first, each freed once the sort has it, so memory passes from one to the other), and the
   * sort operator takes everything from here on.
   */
  async #fallback(): Promise<void> {
    const grouped = this.#grouped;
    if (grouped === null) return;
    this.#grouped = null;
    grouped.releaseTracking();
    this.#evaluator.profile.groupedFallbacks++;
    try {
      // Queued behind its fence: an abort may have landed before it started.
      this.#evaluator.checkAborted();
      if (this.spec.checkpointable && !this.#boundedRanking) await this.#enableOrdinals();
      const store = grouped.store;
      for (let k = store.chunkCount - 1; k >= 0; k--) {
        let columns = grouped.batchColumns(k, this.#evaluator.pool);
        while ("needed" in columns) {
          await this.#evaluator.io.need(columns.needed);
          columns = grouped.batchColumns(k, this.#evaluator.pool);
        }
        const length = Math.min(store.chunkRows, store.rows - k * store.chunkRows);
        const raw = { length, columns, selection: null };
        if (length > 0 && this.#pushFallback(raw, BigInt(k * store.chunkRows)) === "blocked")
          await this.#sort.ready();
        store.truncate(k * store.chunkRows);
        await yieldTask();
        this.#evaluator.checkAborted();
      }
    } finally {
      grouped.close();
    }
  }

  get closed(): Promise<void> {
    return (
      this.#aborting ??
      Promise.all([this.#sort.closed, this.#evaluator.closed]).then(() => undefined)
    );
  }

  /** PostgreSQL calculate_frame_offsets runs even for empty input, when first executed. */
  #start(): void {
    if (this.#started) return;
    for (const call of this.spec.functions) {
      if (RANKING.has(call.fn) || call.frame === null) continue;
      for (const bound of [call.frame.start, call.frame.end]) {
        if (bound.kind !== "preceding" && bound.kind !== "following") continue;
        if (bound.offset === null) throw new WindowError("frame offset must not be null", "22004");
        // RANGE's in_range checks the sign only when comparing two non-NULL keys.
        if (call.frame.unit !== "range" && (bound.offset < 0 || Number.isNaN(bound.offset)))
          throw new WindowError("frame offset must not be negative or NaN", "22013");
      }
    }
    this.#started = true;
  }

  /** Runs post-`add` maintenance (compaction, cost check, cooperative yield) after flushes complete. */
  #postTopKAdd(topK: GroupedTopK): MaybePromise<void> {
    if (this.#groupedTopK !== topK) return;
    const cap = this.spec.roomBytes ?? this.#grant.held;
    const grantCap = this.#grant.spillable ? Math.max(cap, this.#grant.held) : this.#grant.held;
    const otherAllocated = Math.max(0, this.#grant.allocated - topK.chargedBytes);
    const room = Math.max(0, Math.min(cap, grantCap) - otherAllocated);
    if (topK.needsCompaction(room)) {
      const compacting = this.#compactTopK();
      if (isPromise(compacting)) return compacting.then(() => undefined);
    }
    if (!this.#lockedToTopK && topK.rowsIn >= this.#nextTopKCostCheck) {
      const step =
        topK.rowsIn < 8_192
          ? 8_192 - topK.rowsIn
          : topK.rowsIn >= 32_768 && topK.rejected * 4 >= topK.rowsIn
            ? 16_384
            : 8_192;
      this.#nextTopKCostCheck = topK.rowsIn + step;
      if (
        topK.shouldSwitchToGroupedRows(room, this.spec.estimatedRows) &&
        groupedSortable(this.spec.types, this.spec.partitionBy, this.spec.orderBy)
      ) {
        return this.#switchTopKToGrouped();
      }
      if (topK.shouldFallbackToSpillSort(room, this.spec.estimatedRows)) {
        return this.#fallbackTopK();
      }
    }
    return;
  }

  #pushTopKNow(
    topK: GroupedTopK,
    batch: Batch,
    start: bigint,
    transfer?: Transfer,
  ): MaybePromise<void> {
    let added: boolean;
    try {
      added = topK.add(batch);
    } catch (error) {
      transfer?.release();
      throw error;
    }
    if (added) {
      transfer?.release();
      if (topK.hasPendingFlushes) {
        const flushed = runSliced(topK.flushPendingJob(this.#pushSlice), this.#pushSlice, () =>
          this.#evaluator.checkAborted(),
        );
        if (isPromise(flushed)) return flushed.then(() => this.#postTopKAdd(topK));
      }
      return this.#postTopKAdd(topK);
    }
    if (topK.canCompact) {
      return Promise.resolve().then(async () => {
        let handed = false;
        try {
          const compacted = await this.#compactTopK();
          this.#evaluator.checkAborted();
          if (compacted && this.#groupedTopK !== null && this.#groupedTopK.add(batch)) {
            handed = true;
            transfer?.release();
            const tk = this.#groupedTopK;
            if (tk.hasPendingFlushes) {
              const flushed = runSliced(tk.flushPendingJob(this.#pushSlice), this.#pushSlice, () =>
                this.#evaluator.checkAborted(),
              );
              if (isPromise(flushed)) await flushed;
            }
            return;
          }
          await this.#fallbackTopK();
          this.#evaluator.checkAborted();
          const input = this.#withOrdinals(batch, start);
          handed = true;
          if (this.#sort.push(input, transfer) === "blocked") return await this.#sort.ready();
        } catch (error) {
          if (!handed) transfer?.release();
          throw error;
        }
      });
    }
    return Promise.resolve()
      .then(() => this.#fallbackTopK())
      .then(
        () => {
          let input: Batch;
          try {
            this.#evaluator.checkAborted();
            input = this.#withOrdinals(batch, start);
          } catch (error) {
            transfer?.release();
            throw error;
          }
          if (this.#sort.push(input, transfer) === "blocked") return this.#sort.ready();
        },
        (error: unknown) => {
          transfer?.release();
          throw error;
        },
      );
  }

  #pushGroupedNow(
    grouped: GroupedRows,
    batch: Batch,
    start: bigint,
    transfer?: Transfer,
  ): MaybePromise<void> {
    let added: boolean;
    try {
      added = grouped.add(batch);
    } catch (error) {
      transfer?.release();
      throw error;
    }
    if (added) {
      transfer?.release();
      if (grouped.rows >= this.#nextGroupedRecheck) {
        this.#nextGroupedRecheck = grouped.rows + 32_768;
        if (this.#canReturnToTopK(grouped, false)) {
          return this.#switchGroupedToTopK().then(() => undefined);
        }
      }
      return;
    }
    if (this.#canReturnToTopK(grouped, true)) {
      return Promise.resolve()
        .then(() => this.#switchGroupedToTopK())
        .then(
          async (returned) => {
            let handed = false;
            try {
              this.#evaluator.checkAborted();
              if (returned && this.#groupedTopK !== null) {
                if (this.#groupedTopK.add(batch)) {
                  handed = true;
                  transfer?.release();
                  return;
                }
                await this.#fallbackTopK();
              } else if (this.#grouped !== null) {
                await this.#fallback();
              }
              this.#evaluator.checkAborted();
              const input = this.#withOrdinals(batch, start);
              handed = true;
              if (this.#sort.push(input, transfer) === "blocked") return await this.#sort.ready();
            } catch (error) {
              if (!handed) transfer?.release();
              throw error;
            }
          },
          (error: unknown) => {
            transfer?.release();
            throw error;
          },
        );
    }
    return Promise.resolve()
      .then(() => this.#fallback())
      .then(
        () => {
          let input: Batch;
          try {
            this.#evaluator.checkAborted();
            input = this.#withOrdinals(batch, start);
          } catch (error) {
            transfer?.release();
            throw error;
          }
          if (this.#sort.push(input, transfer) === "blocked") return this.#sort.ready();
        },
        (error: unknown) => {
          transfer?.release();
          throw error;
        },
      );
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    if (this.#checkpointed || this.#phaseWork || this.#finishing) {
      transfer?.release();
      throw new TypeError("Window input boundary is sealed");
    }
    const start = this.#nextOrdinal;
    if (this.spec.checkpointable)
      this.#nextOrdinal += BigInt(batch.selection?.count ?? batch.length);
    let handed = false;
    try {
      this.#start();
      const topK = this.#groupedTopK;
      if (topK !== null) {
        this.#evaluator.checkAborted();
        handed = true;
        const direct = this.#pushTopKNow(topK, batch, start, transfer);
        if (isPromise(direct)) {
          this.#pending = this.#track(direct);
          return "blocked";
        }
        return "ready";
      }
      const grouped = this.#grouped;
      if (grouped !== null) {
        this.#evaluator.checkAborted();
        handed = true;
        const direct = this.#pushGroupedNow(grouped, batch, start, transfer);
        if (isPromise(direct)) {
          this.#pending = this.#track(direct);
          return "blocked";
        }
        return "ready";
      }
      // A blocked sort still borrows the batch (and its ordinals) until it is ready.
      const input = this.#withOrdinals(batch, start);
      this.#pushing = true;
      let result: PushResult;
      try {
        handed = true;
        result = this.#sort.push(input, transfer);
      } finally {
        this.#pushing = false;
      }
      if (result === "blocked") this.#pending = this.#track(this.#sort.ready());
      return result;
    } catch (error) {
      if (!handed) transfer?.release();
      this.abort(error);
      throw error;
    }
  }

  ready(): Promise<void> {
    const pending = this.#pending;
    this.#pending = null;
    return (pending ?? this.#sort.ready()).catch((error: unknown) => {
      this.abort(error);
      throw error;
    });
  }

  #retireSort(): void {
    if (this.#sort instanceof GroupTopKOperator)
      this.#sort.abort(new Error("Window ranking route retired"));
    else this.#sort.discard();
  }

  #finishSort(): MaybePromise<void> {
    const inner = this.#sort.finish();
    if (!(this.#sort instanceof GroupTopKOperator)) return inner;
    const close = async () => {
      this.#evaluator.close();
      await this.closed;
    };
    return isPromise(inner) ? inner.then(close) : close();
  }

  finish(): MaybePromise<void> {
    if (this.#checkpointed || this.#phaseWork) throw new TypeError("Window input is checkpointed");
    this.#finishing = true;
    let result: MaybePromise<void>;
    try {
      // After an abort, only the abort may drop the ordinals (once the sort has closed).
      this.#evaluator.checkAborted();
      this.#dropOrdinals();
      this.#start();
      const topK = this.#groupedTopK;
      if (topK !== null) {
        const emitted = this.#evaluator.finishGroupedTopK(topK, () => this.#retireSort());
        const after = (done: boolean): MaybePromise<void> => {
          if (done) {
            this.#topKRowsIn += topK.rowsIn;
            this.#topKRejected += topK.rejected;
            this.#topKCompactions += topK.compactions;
            this.#topKFinished = true;
            this.#groupedTopK = null;
            return this.#sort.closed;
          }
          return this.#track(Promise.resolve().then(() => this.#fallbackTopK())).then(() =>
            this.#finishSort(),
          );
        };
        result = isPromise(emitted) ? emitted.then(after) : after(emitted);
      } else {
        const grouped = this.#grouped;
        if (grouped !== null) {
          // Once sorted, the sort operator is not needed: released before the evaluator ends.
          const sorted = this.#evaluator.finishGrouped(grouped, () => this.#retireSort());
          const after = (done: boolean): MaybePromise<void> => {
            if (done) {
              this.#grouped = null;
              return this.#sort instanceof GroupTopKOperator ? this.#sort.closed : undefined;
            }
            // The grant refused the sort's arrays: return to bounded GroupedTopK first when
            // `groups * k` discards enough rows, avoiding an unnecessary spill/full sort.
            if (this.#canReturnToTopK(grouped, true)) {
              return this.#track(
                Promise.resolve().then(async () => {
                  const returned = await this.#switchGroupedToTopK();
                  if (returned && this.#groupedTopK !== null) {
                    const tk = this.#groupedTopK;
                    const emitted = await this.#evaluator.finishGroupedTopK(tk, () =>
                      this.#retireSort(),
                    );
                    if (emitted) {
                      this.#topKRowsIn += tk.rowsIn;
                      this.#topKRejected += tk.rejected;
                      this.#topKCompactions += tk.compactions;
                      this.#topKFinished = true;
                      this.#groupedTopK = null;
                      return this.#sort.closed;
                    }
                    await this.#fallbackTopK();
                  } else if (this.#grouped !== null) {
                    await this.#fallback();
                  }
                  this.#dropOrdinals();
                  await this.#finishSort();
                }),
              );
            }
            return this.#track(Promise.resolve().then(() => this.#fallback())).then(() => {
              this.#dropOrdinals();
              return this.#finishSort();
            });
          };
          result = isPromise(sorted) ? sorted.then(after) : after(sorted);
        } else {
          result = this.#finishSort();
        }
      }
    } catch (error) {
      this.abort(error);
      throw error;
    }
    if (!isPromise(result)) return;
    return result.catch((error: unknown) => {
      this.abort(error);
      throw error;
    });
  }

  checkpoint(): Promise<WindowCheckpoint> {
    if (!this.spec.checkpointable || this.#finishing || this.#checkpointed || this.#phaseWork)
      return Promise.reject(
        new TypeError("Window checkpoint requires an unfinished input boundary"),
      );
    const work = (async () => {
      await this.ready();
      // The grouped store is in arrival order. Its reverse-chunk fallback needs
      // explicit ordinals; an untouched sort instead snapshots stable peer order.
      if (this.#groupedTopK && this.#groupedTopK.rowsIn > 0) await this.#fallbackTopK();
      if (this.#grouped && this.#grouped.rows > 0) await this.#fallback();
      const records = await this.#sort.checkpoint();
      try {
        this.#evaluator.checkAborted();
        this.#checkpointed = true;
        return new WindowCheckpoint(
          records,
          this.#nextOrdinal,
          this.profile.spilledBytes + this.profile.sort.spilledBytes,
          this.#ordinals !== null,
        );
      } catch (error) {
        await records.close();
        throw error;
      }
    })();
    this.#phaseWork = work;
    void work.then(
      () => {
        if (this.#phaseWork === work) this.#phaseWork = null;
      },
      () => {
        if (this.#phaseWork === work) this.#phaseWork = null;
      },
    );
    return work;
  }
  restore(saved: WindowCheckpoint): Promise<void> {
    if (
      !this.spec.checkpointable ||
      this.#started ||
      this.#phaseWork ||
      this.#finishing ||
      this.#restoreStarted
    )
      return Promise.reject(new TypeError("Window restore requires a new admitted operator"));
    this.#restoreStarted = true;
    const work = (async () => {
      // Buffered producers can hand off with no retained ancestor prefix, even
      // at plentiful memory. No rows need conversion: keep the ordinary route.
      if (saved.nextOrdinal === 0n && saved.records.tape.rows === 0) {
        await saved.close();
        this.#priorSpilledBytes = saved.spilledBytes;
        return;
      }
      this.#groupedTopK?.close();
      this.#groupedTopK = null;
      this.#grouped?.close();
      this.#grouped = null;
      // A proven bounded ranking needs only its best prefix candidates. A pre-finish
      // snapshot retains every relevant key/value, so replay into the bounded route is exact.
      // A row_number whose row identity matters has its explicit SQL tie-breaker in the key.
      // Explicit-ordinal snapshots from a general route still use its general continuation.
      const bounded = this.#boundedRanking && !saved.hasOrdinals;
      if (!bounded) await this.#enableOrdinals();
      let ordinal = 0n;
      await saved.records.read(this.#evaluator.io, async (columns, rows) => {
        // Before finish, sort runs are chronological, each stable for equal keys;
        // the resident tail follows them. Only peer order matters to a window.
        const batch = { columns, length: rows, selection: null };
        const input = bounded || saved.hasOrdinals ? batch : this.#withOrdinals(batch, ordinal);
        ordinal += BigInt(rows);
        if (this.#sort.push(input) === "blocked") await this.#sort.ready();
      });
      this.#evaluator.checkAborted();
      await saved.close();
      this.#nextOrdinal = saved.nextOrdinal;
      this.#priorSpilledBytes = saved.spilledBytes;
    })();
    this.#phaseWork = work;
    void work.then(
      () => {
        if (this.#phaseWork === work) this.#phaseWork = null;
      },
      () => {
        if (this.#phaseWork === work) this.#phaseWork = null;
      },
    );
    return work;
  }
  /** Input work the sort or a grouped fallback still borrows; abort waits for it. */
  #track(work: Promise<void>): Promise<void> {
    this.#inputWork = work;
    const clear = () => {
      if (this.#inputWork === work) this.#inputWork = null;
    };
    void work.then(clear, clear);
    return work;
  }
  #dropOrdinals(): void {
    this.#ordinals?.release();
    this.#ordinals = null;
  }
  abort(reason: unknown): void {
    this.#cancel.abort(reason);
    if (this.spec.checkpointable) {
      if (this.#aborting) return;
      const work = this.#phaseWork;
      this.#aborting = (async () => {
        await Promise.allSettled([work, this.#inputWork]);
        // A fallback may hand on to a tracked sort readiness: drain to the last.
        if (this.#inputWork) await this.#drainInput();
        // The evaluator may still borrow the grouped break buffer: close its owner only once
        // the evaluator has settled, as the non-checkpointable path does.
        const grouped = this.#grouped;
        this.#grouped = null;
        const groupedTopK = this.#groupedTopK;
        this.#groupedTopK = null;
        this.#sort.abort(reason);
        const errors: unknown[] = [];
        try {
          await this.#sort.closed;
        } catch (error) {
          errors.push(error);
        }
        // The sort may borrow the ordinals until it closes (a spill of a pushed batch).
        this.#dropOrdinals();
        this.#evaluator.abort(
          reason,
          grouped === null && groupedTopK === null
            ? undefined
            : () => {
                grouped?.close();
                groupedTopK?.close();
              },
        );
        try {
          await this.#evaluator.closed;
        } catch (error) {
          errors.push(error);
        }
        if (errors.length) throw new AggregateError(errors, "Window retirement failed");
      })();
      void this.#aborting.catch(() => undefined);
      return;
    }
    if (this.#aborting) return;
    // Input work owns its rows and borrowed batch until it settles (it stops at the signal).
    if (this.#inputWork || this.#pushing) {
      this.#aborting = (async () => {
        await Promise.resolve();
        await this.#drainInput();
        await (this.#retire(reason) ??
          Promise.all([this.#sort.closed, this.#evaluator.closed]).then(() => undefined));
      })();
      void this.#aborting.catch(() => undefined);
      return;
    }
    const retired = this.#retire(reason);
    if (retired !== null) {
      this.#aborting = retired;
      void retired.catch(() => undefined);
    }
  }
  async #drainInput(): Promise<void> {
    while (this.#inputWork) await this.#inputWork.catch(() => undefined);
  }
  /** The non-checkpointable retirement, once no input work remains. */
  #retire(reason: unknown): Promise<void> | null {
    this.#dropOrdinals();
    this.#sort.abort(reason);
    const grouped = this.#grouped;
    this.#grouped = null;
    const groupedTopK = this.#groupedTopK;
    this.#groupedTopK = null;
    if (this.#boundedRanking) {
      return (async () => {
        try {
          await this.#sort.closed;
        } finally {
          this.#evaluator.abort(
            reason,
            groupedTopK === null ? undefined : () => groupedTopK.close(),
          );
          await this.#evaluator.closed;
        }
      })();
    }
    this.#evaluator.abort(
      reason,
      grouped === null && groupedTopK === null
        ? undefined
        : () => {
            grouped?.close();
            groupedTopK?.close();
          },
    );
    return null;
  }
}

/** One function's per-batch output buffers. */
interface Output {
  /** Four 32-bit limbs a row: an integer AVG's coefficients. `f64` and `big` are views of it. */
  readonly limbs: Uint32Array<ArrayBuffer>;
  readonly f64: Float64Array;
  readonly f32: Float32Array<ArrayBuffer>;
  readonly i32: Int32Array;
  readonly big: BigInt64Array;
  readonly validity: Uint32Array;
  /** Value functions: the gathered values of one batch. */
  readonly gather: ColumnStore | null;
  readonly ids: Int32Array;
}

/** Rows `ids[at …]` of a store. */
interface StoreRows {
  store: ColumnStore;
  ids: Int32Array;
  at: number;
}

/**
 * The partition evaluator: the sort's downstream. Receives sorted rows, gathers one partition
 * at a time, computes its functions and pushes its rows with their results.
 */
class Evaluator implements Operator {
  readonly spec: WindowSpec;
  readonly charge: KeptCharge;
  readonly pool: Pool;
  readonly files: SpillFiles;
  readonly pages: PageWriter;
  readonly io: SpillIo;
  readonly slice = new Slice(YIELD_INTERVAL_MS);
  readonly #partKeys: readonly SortColumn[];
  /** The current partition's rows not spilled (spilled ones are `#run`'s pages, before them). */
  readonly #held: ColumnStore;
  #run: SpilledRun | null = null;
  /** The current partition streams: its rows go to `#run` as they arrive (`#staged`). */
  #streaming = false;
  #staged: ColumnStore | null = null;
  /** Argument columns of the partition (numeric functions, amounts, the RANGE key). */
  readonly #argColumns: readonly number[];
  readonly #args: ColumnStore;
  /** Value functions: the argument column of the partition, then a NULL row and the default. */
  readonly #sources: ReadonlyArray<ColumnStore | null>;
  /** Key columns of the last row taken (partition and peer tests across batches). */
  readonly #last: ColumnStore;
  readonly #keyColumns: readonly number[];
  #lastVectors: Vector[] = [];
  #rows = 0;
  #newGroup: WindowOwner<Uint8Array> | null = null;
  /** One batch's partition and peer boundaries (`markChanges`), charged (2 bytes a row). */
  #changes: WindowOwner<{ part: Uint8Array; peer: Uint8Array }>;
  /** A shifted input segment when a lazy default requires a row-level delivery boundary. */
  #defaultBatch: ColumnStore | null = null;
  /**
   * The output rows of small partitions, gathered into one batch: a partition of one row went
   * down as a batch of its own, and one sum per customer spent nearly all its time in pushes.
   * Batch targets ramp up from 1 row by 4x per flush up to `BATCH_ROWS` / `PACKED_BYTES`, so a
   * small `LIMIT` stops after a few partitions while a full query still amortizes pushes.
   * Partitions gathered into the same batch ARE evaluated before the batch goes down; `#packed`
   * flushes before a larger partition's rows, a loan, or an error, so if earlier rows already
   * satisfy a `LIMIT`, the later partition's error is suppressed.
   */
  #packed: ColumnStore | null = null;
  /** Minimum rows to gather into `#packed` before flushing; grows 4x per flush up to `BATCH_ROWS`. */
  #packTarget = 1;
  /** Offsets and defaults are evaluated after the rows before them were consumed: never packed. */
  readonly #packs: boolean;
  readonly #directPush: boolean;
  /** A push is on the stack: an error is the consumer's, which takes no more rows. */
  #pushing = false;
  #scratch: WindowOwner<Scratch> | null = null;
  #emitPage: WindowPage | null = null;
  readonly #hasDecimal: boolean;
  #decimalFrame: DecimalFrame | null = null;
  /** Per argument column: see `#findScales`. −1 where excluded rows need `DecimalFrame`. */
  readonly #scales: Array<number | null>;
  /** The most bytes one of this operator's numeric results took. */
  #widestResult = 96;
  #decimalResults: WindowOwner<Array<Array<DecimalResult | null> | undefined>> | null = null;
  /** Reservation for the kernel's exact arrays, including the results it leaves in scratch. */
  #wideResults: WindowOwner<Array<bigint[] | null>> | null = null;
  readonly #outputs: WindowOwner<Output[]>;
  /** Every input column (the grouped path's gathers). */
  readonly #allColumns: readonly number[];
  /**
   * The grouped path's gather of the held rows: the partition column skipped (−1), since a
   * partition's rows all share its value, which goes out as a constant (`#partitionValue`).
   */
  readonly #heldColumns: readonly number[];
  readonly #partitionColumn: number;
  #partitionStore: ColumnStore | null = null;
  #partitionValue: FlatVector | null = null;
  /** The grouped path's block of rows for a streaming partition (made when first needed). */
  #block: ColumnStore | null = null;
  #blockRows = 0;
  /** Held row ids of the grouped path's current block (its arguments copy from them). */
  readonly #identity = new Int32Array(BATCH_ROWS);
  #loan: Loan | null = null;
  /** What `keepRoom` keeps for good. */
  #room = 0;
  /** Every function can stream: a partition the grant cannot hold streams instead of borrowing. */
  readonly #canStream: boolean;
  readonly #canFastSingleRow: boolean;
  readonly #needsPeers: boolean;
  readonly #directShift: readonly boolean[];
  #argsMaterialized = false;
  #pending: Promise<void> | null = null;
  #aborted: unknown = undefined;
  #running = false;
  #active: Promise<unknown> | null = null;
  #draining: Promise<void> | null = null;
  #abortCleanup: (() => void) | undefined;
  #closed = false;
  #closing: Promise<void> | null = null;
  readonly profile: WindowProfile = {
    boundedRanking: false,
    rowsIn: 0,
    rowsOut: 0,
    partitions: 0,
    largestPartition: 0,
    spilledPartitions: 0,
    streamedPartitions: 0,
    spilledBytes: 0,
    peakHeldBytes: 0,
    loans: 0,
    groupedRows: 0,
    groupedFallbacks: 0,
    singleRowPartitions: 0,
    flagRefusals: 0,
    sort: {
      mode: "keys",
      rowsIn: 0,
      rowsOut: 0,
      rejected: 0,
      compactions: 0,
      runs: 0,
      mergePasses: 0,
      spilledBytes: 0,
      peakHeldBytes: 0,
      loans: 0,
      operandBytes: 0,
      thresholdBytes: 0,
    },
  };

  constructor(
    spec: WindowSpec,
    readonly context: WindowContext,
    readonly grant: Grant,
    readonly downstream: Operator,
  ) {
    this.spec = spec;
    this.#partKeys = spec.partitionBy.map((column): SortColumn => ({
      column,
      direction: "asc",
      nulls: "last",
      collation: null,
    }));
    this.charge = new KeptCharge(context.grant);
    // Flags, remembered keys, staging and output coexist in one prepaid step envelope.
    this.pool = new Pool(this.charge, POOL_BYTES, true);
    this.files = new SpillFiles(
      context.spill,
      context.queryId,
      loanGuardedSpillCharge(context.grant, this.charge),
    );
    this.pages = new PageWriter(this.pool, 16 * 1024);
    this.io = new SpillIo(this.pool, this.files, this.pages, context, () => {
      this.checkAborted();
    });
    this.#held = new ColumnStore(spec.types, this.charge);
    this.#allColumns = spec.types.map((_, c) => c);
    this.#partitionColumn = spec.partitionBy.length === 1 ? (spec.partitionBy[0] ?? -1) : -1;
    // Skipped only when nothing else reads it (else args and sources read it from the held rows).
    const skip = partitionRead(spec) ? -1 : this.#partitionColumn;
    this.#heldColumns = this.#allColumns.map((c) => (c === skip && c >= 0 ? -1 : c));
    this.#canStream = spec.functions.every((call) => streamable(spec, call) === null);
    this.#canFastSingleRow = spec.functions.every((call) => canFastSingleRowCall(spec.types, call));
    this.#packs = spec.functions.every((call) => !ordersOffset(call) && !ordersDefault(call));
    this.#directPush = this.#packs && spec.functions.every((call) => !VALUE.has(call.fn));
    this.#needsPeers = spec.functions.some((call) => {
      if (
        call.fn === "rank" ||
        call.fn === "dense_rank" ||
        call.fn === "percent_rank" ||
        call.fn === "cume_dist"
      )
        return true;
      if (
        call.fn === "lag" ||
        call.fn === "lead" ||
        call.fn === "row_number" ||
        call.fn === "ntile"
      )
        return false;
      if (call.frame === null) return true;
      return (
        call.frame.unit === "range" ||
        call.frame.unit === "groups" ||
        call.frame.exclude === "group" ||
        call.frame.exclude === "ties"
      );
    });
    this.#directShift = spec.functions.map((call) => {
      if (
        (call.fn !== "lag" && call.fn !== "lead") ||
        call.arg === null ||
        call.offsetValue !== undefined ||
        call.defaultValue !== undefined
      )
        return false;
      if (call.amount !== undefined && call.amount !== null && typeof call.amount !== "number")
        return false;
      const type = spec.types[call.arg];
      if (type === undefined) return false;
      return (
        type.kind === "int32" ||
        type.kind === "date" ||
        type.kind === "float64" ||
        type.kind === "float32"
      );
    });
    this.#hasDecimal = spec.functions.some((call) =>
      isDecimalWindow(call.fn, call.arg === null ? undefined : spec.types[call.arg]?.kind),
    );
    const columns = new Set<number>();
    for (const call of spec.functions) {
      if (call.arg !== null && !VALUE.has(call.fn)) columns.add(call.arg);
      if (call.amount !== undefined && call.amount !== null && typeof call.amount !== "number")
        columns.add(call.amount.column);
    }
    const rangeKey = spec.orderBy[0];
    if (rangeKey !== undefined && spec.functions.some((call) => call.frame?.unit === "range"))
      columns.add(rangeKey.column);
    this.#argColumns = [...columns];
    this.#scales = this.#argColumns.map(() => null);
    this.#args = new ColumnStore(
      this.#argColumns.map((c) => spec.types[c] ?? { kind: "int32", bits: 32 }),
      this.charge,
    );
    this.#sources = spec.functions.map((call) =>
      VALUE.has(call.fn) && call.arg !== null
        ? new ColumnStore([spec.types[call.arg] ?? { kind: "int32", bits: 32 }], this.charge)
        : null,
    );
    this.#keyColumns = [
      ...new Set([...spec.partitionBy, ...spec.orderBy.map((key) => key.column)]),
    ];
    this.#last = new ColumnStore(
      this.#keyColumns.map((c) => spec.types[c] ?? { kind: "int32", bits: 32 }),
      this.pool,
      { chunkRows: 1, varlenBytes: 64 },
    );
    const outputBytes = spec.functions.length * (BATCH_ROWS * 32 + 3 * WINDOW_FLOAT_STATE_BYTES);
    if (!this.charge.allocate(outputBytes + 2 * BATCH_ROWS))
      throw new RangeError("A window's minimum must be admitted");
    this.#changes = new WindowOwner(
      { part: new Uint8Array(BATCH_ROWS), peer: new Uint8Array(BATCH_ROWS) },
      this.charge,
      2 * BATCH_ROWS,
    );
    if (this.#changes.value !== null)
      this.#changes.own(this.#changes.value.part, this.#changes.value.peer);
    this.#outputs = new WindowOwner(
      spec.functions.map((call, f) => {
        const limbs = new Uint32Array(4 * BATCH_ROWS);
        return {
          limbs,
          f64: new Float64Array(limbs.buffer, 0, BATCH_ROWS),
          f32: new Float32Array(BATCH_ROWS),
          i32: new Int32Array(BATCH_ROWS),
          big: new BigInt64Array(limbs.buffer, 0, BATCH_ROWS),
          validity: new Uint32Array(BATCH_ROWS >>> 5),
          gather:
            this.#sources[f] === null
              ? null
              : new ColumnStore([call.type], this.pool, { varlenBytes: 4096 }),
          ids: new Int32Array(BATCH_ROWS),
        };
      }),
      this.charge,
      outputBytes,
    );
    for (const { limbs, f32, i32, validity, ids } of this.#outputs.value ?? [])
      this.#outputs.own(limbs, f32, i32, validity, ids);
  }

  /**
   * Holds what a partition needs besides the sort that feeds it: that sort may stay in memory, and
   * then keeps what it took until its last batch.
   */
  keepRoom(): void {
    const { types, functions } = this.spec;
    const room = windowMinimumBytes(types, functions.length) - sortMinimumBytes(types);
    if (!this.charge.keep(room)) throw new RangeError("A window's minimum must be admitted");
    this.#room = room;
  }

  checkAborted(): void {
    if (this.#aborted !== undefined)
      throw this.#aborted instanceof Error
        ? this.#aborted
        : new Error("Aborted", { cause: this.#aborted });
    this.context.signal?.throwIfAborted();
  }

  /** Runs a job against the worker's task clock (nothing here starts a slice). */
  #sliced<T>(job: SlicedJob<T>): MaybePromise<T> {
    // Even the first step can reenter abort through spill I/O or the downstream.
    this.#running = true;
    try {
      const result = runSliced(job, this.slice, () => {
        this.checkAborted();
      });
      if (!isPromise(result)) {
        this.checkAborted();
        return result;
      }
      const active = result
        .catch((error: unknown) => {
          // A rejected wait or abort check never reenters the generator. Unwind its
          // finally blocks only after the borrowed batch or in-flight I/O settles.
          const iterator: Iterator<Promise<void> | void, T, void> = job;
          iterator.return?.();
          throw error;
        })
        .finally(() => {
          this.#active = null;
        });
      this.#active = active;
      return active;
    } finally {
      this.#running = false;
    }
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    let result: MaybePromise<void>;
    try {
      this.checkAborted();
      if (this.context.stopped?.()) {
        transfer?.release();
        return "ready";
      }
      result = this.#sliced(this.#take(batch));
    } catch (error) {
      transfer?.release();
      this.abort(error);
      throw error;
    }
    if (!isPromise(result)) {
      transfer?.release();
      return "ready";
    }
    this.#pending = result.then(
      () => transfer?.release(),
      (error: unknown) => {
        transfer?.release();
        this.abort(error);
        throw error;
      },
    );
    return "blocked";
  }

  ready(): Promise<void> {
    const pending = this.#pending ?? Promise.resolve();
    this.#pending = null;
    return pending;
  }

  finish(): MaybePromise<void> {
    let result: MaybePromise<void>;
    try {
      this.checkAborted();
      result = this.#sliced(this.#finishJob());
    } catch (error) {
      this.abort(error);
      throw error;
    }
    const done = async () => {
      this.close();
      await this.closed;
      await this.downstream.finish();
    };
    const fail = (error: unknown): never => {
      this.abort(error);
      throw error;
    };
    if (isPromise(result)) return result.then(done, fail);
    return done().catch(fail);
  }

  *#finishJob(): SlicedJob<void> {
    this.#forget();
    yield* this.#flushPartition();
    yield* this.#pushPacked();
  }

  /**
   * Streaming grouped top-K emission (window-sort.ts): plans surviving candidates across
   * partitions, coalesces small partitions into dense batches, and pushes downstream.
   * False, with nothing emitted, when the grant refuses the plan arrays.
   */
  finishGroupedTopK(topK: GroupedTopK, onPlanned: () => void): MaybePromise<boolean> {
    let result: MaybePromise<boolean>;
    try {
      this.checkAborted();
      result = this.#sliced(this.#groupedTopKJob(topK, onPlanned));
    } catch (error) {
      this.abort(error, () => topK.close());
      throw error;
    }
    const done = async (emitted: boolean): Promise<boolean> => {
      if (!emitted) return false;
      topK.close();
      this.close();
      await this.closed;
      await this.downstream.finish();
      return true;
    };
    const fail = (error: unknown): never => {
      this.abort(error, () => topK.close());
      throw error;
    };
    if (isPromise(result)) return result.then(done, fail);
    return done(result).catch(fail);
  }

  *#groupedTopKJob(topK: GroupedTopK, onPlanned: () => void): SlicedJob<boolean> {
    const plan = yield* topK.planEmitJob(this.slice);
    if (plan === null) return false;
    onPlanned();
    const { ids, ranks, starts, groupOf, totalOut } = plan;
    this.profile.rowsIn += topK.rowsIn;
    this.profile.groupedRows += topK.rowsIn;
    if (totalOut === 0) return true;
    const call = this.spec.functions[0];
    const output = this.#outputs.value?.[0];
    if (call === undefined || output === undefined) throw new RangeError("No window output");
    const partCol = this.#partitionColumn;
    const skippedPart = topK.skippedPartition && partCol >= 0;
    const gatherCols = skippedPart ? this.#heldColumns : this.#allColumns;
    const batchGids = output.ids;
    const gatherStore = (this.#block ??= new ColumnStore(
      skippedPart
        ? this.spec.types.map((type, c) => (c === partCol ? { kind: "bool" } : type))
        : this.spec.types,
      this.pool,
      { chunkRows: BATCH_ROWS, targetBytes: PACKED_BYTES, varlenBytes: 4096 },
    ));
    // Coalesce consecutive partitions into batches of up to BATCH_ROWS rows.
    const groups = groupOf.length;
    let p = 0;
    let pPos = starts[0] ?? 0;
    try {
      while (p < groups && !this.context.stopped?.()) {
        const batchStart = pPos;
        let batchCount = 0;
        while (p < groups && batchCount < BATCH_ROWS) {
          const pEnd = starts[p + 1] ?? 0;
          const avail = pEnd - pPos;
          if (avail <= 0) {
            p++;
            pPos = starts[p] ?? pPos;
            continue;
          }
          const take = Math.min(avail, BATCH_ROWS - batchCount);
          if (skippedPart) batchGids.fill(groupOf[p] ?? 0, batchCount, batchCount + take);
          batchCount += take;
          pPos += take;
          if (pPos >= pEnd) {
            p++;
            pPos = starts[p] ?? pPos;
          }
        }
        if (batchCount === 0) break;
        gatherStore.reset(this.pool.owes);
        const step = new RowStep(this.io, "window", "a row of the first ranks");
        let added = gatherStore.appendFrom(topK.store, gatherCols, ids, batchStart, batchCount);
        while (added === 0) {
          gatherStore.reset(true);
          yield step.ask(gatherStore.appendFromNeed(topK.store, gatherCols, ids[batchStart] ?? 0));
          added = gatherStore.appendFrom(topK.store, gatherCols, ids, batchStart, 1);
        }
        step.end();
        if (added < batchCount) {
          // A refusal ends the batch at the rows it has: the next one goes on from there.
          batchCount = added;
          pPos = batchStart + added;
          while (p > 0 && (starts[p] ?? 0) > pPos) p--;
        }
        const columns: Vector[] = this.spec.types.map((_, c) => gatherStore.chunk(c, 0));
        if (skippedPart) {
          const partStep = new RowStep(this.io, "window", "a partition key dictionary");
          let partVec = topK.partitionColumnFor(batchGids, 0, batchCount, this.pool);
          while (partVec !== null && "needed" in partVec) {
            yield partStep.ask(partVec.needed);
            partVec = topK.partitionColumnFor(batchGids, 0, batchCount, this.pool);
          }
          partStep.end();
          if (partVec !== null) columns[partCol] = partVec;
        }
        const rankVec: FlatVector =
          call.type.kind === "int32"
            ? (() => {
                for (let i = 0; i < batchCount; i++) output.i32[i] = ranks[batchStart + i] ?? 0;
                return {
                  form: "flat",
                  type: call.type,
                  length: batchCount,
                  validity: null,
                  data: { layout: "i32", values: output.i32 },
                };
              })()
            : {
                form: "flat",
                type: call.type,
                length: batchCount,
                validity: null,
                data: {
                  layout: "int64",
                  values: {
                    repr: "safe",
                    values: ranks.subarray(batchStart, batchStart + batchCount),
                  },
                },
              };
        columns.push(rankVec);
        this.profile.rowsOut += batchCount;
        if (this.downstream.push({ length: batchCount, columns, selection: null }) === "blocked")
          yield this.downstream.ready();
        if (this.slice.due()) yield;
      }
    } finally {
      topK.releaseReconstruct();
    }
    return true;
  }

  /**
   * The grouped sort's path (window-sort.ts): orders the rows, takes each partition straight
   * from their store (one gather into the partition's stores), then finishes like `finish`.
   * False, with nothing emitted, when the grant refused the sort's arrays.
   */
  finishGrouped(rows: GroupedRows, onSorted: () => void): MaybePromise<boolean> {
    let result: MaybePromise<boolean>;
    try {
      this.checkAborted();
      result = this.#sliced(this.#groupedJob(rows, onSorted));
    } catch (error) {
      this.abort(error, () => rows.close());
      throw error;
    }
    const done = async (sorted: boolean): Promise<boolean> => {
      if (!sorted) return false;
      // The job no longer has aliases to the grouped sort's work arrays.
      rows.close();
      this.close();
      await this.closed;
      await this.downstream.finish();
      return true;
    };
    // The job may still borrow the rows' break buffer: they close before the grant does.
    const fail = (error: unknown): never => {
      this.abort(error, () => rows.close());
      throw error;
    };
    if (isPromise(result)) return result.then(done, fail);
    return done(result).catch(fail);
  }

  *#groupedJob(rows: GroupedRows, onSorted: () => void): SlicedJob<boolean> {
    const order = yield* rows.sortJob(this.slice);
    if (order === null) return false;
    onSorted();
    const { ids, starts, breaks, groupOf } = order;
    this.profile.rowsIn += rows.rows;
    this.profile.groupedRows += rows.rows;
    const soleCall = this.spec.functions.length === 1 ? this.spec.functions[0] : undefined;
    if (
      this.spec.streamRows === undefined &&
      soleCall?.frame === null &&
      (soleCall.fn === "row_number" || soleCall.fn === "rank" || soleCall.fn === "dense_rank") &&
      (this.spec.topK !== undefined || !this.#canFastSingleRow || rows.rows > starts.length - 1)
    ) {
      const topK =
        this.spec.topK !== undefined && Number.isSafeInteger(this.spec.topK) && this.spec.topK > 0
          ? this.spec.topK
          : null;
      yield* this.#emitGroupedRanking(rows, order, soleCall, topK);
      return true;
    }
    for (let p = 0; p + 1 < starts.length && !this.context.stopped?.(); p++) {
      const s = starts[p] ?? 0;
      const e = starts[p + 1] ?? 0;
      // Vectorized batch path for runs of consecutive 1-row partitions: avoids per-partition
      // gather, scratch evaluation, 1-row packing, and store resets.
      if (
        this.#canFastSingleRow &&
        e - s === 1 &&
        p + 2 < starts.length &&
        (starts[p + 2] ?? 0) - e === 1
      ) {
        let runEnd = p + 2;
        while (
          runEnd + 1 < starts.length &&
          (starts[runEnd + 1] ?? 0) - (starts[runEnd] ?? 0) === 1
        )
          runEnd++;
        yield* this.#emitSingleRowRun(rows, ids, starts, groupOf, p, runEnd);
        p = runEnd - 1;
        continue;
      }
      if (e > s && this.#partitionColumn >= 0) {
        // The partition's value, once: its rows go out with it as a constant.
        const value = (this.#partitionStore ??= new ColumnStore(
          [this.spec.types[this.#partitionColumn] ?? { kind: "int32", bits: 32 }],
          this.pool,
          { chunkRows: 1, varlenBytes: 64 },
        ));
        value.truncate(0);
        const one = rows.partitionValue(groupOf[p] ?? 0);
        if (one !== null) {
          while (value.append([one], null, 0, 1) < 1)
            yield this.io.need(value.appendNeed([one], 0));
          this.#partitionValue = value.chunk(0, 0);
        }
      }
      for (let at = s; at < e; at += BATCH_ROWS) {
        const count = Math.min(BATCH_ROWS, e - at);
        yield* this.#gatherFrom(rows.store, ids, at, count);
      }
      // The grouped sort owns these bytes until this job (including emission) settles.
      yield* this.#flushPartition(breaks.subarray(s, e));
      this.#partitionValue = null;
    }
    yield* this.#pushPacked();
    return true;
  }

  /**
   * Batch-coalesced emission for sole `row_number`/`rank`/`dense_rank` over `GroupedRows`:
   * avoids per-partition staging when there are many small partitions, and slices each
   * partition at `topK` (preserving boundary peers for `rank` and peer groups for `dense_rank`).
   */
  *#emitGroupedRanking(
    rows: GroupedRows,
    order: {
      readonly ids: Int32Array;
      readonly starts: Int32Array;
      readonly breaks: Uint8Array;
      readonly groupOf: Int32Array;
    },
    call: WindowFunctionSpec,
    topK: number | null,
  ): SlicedJob<void> {
    const { ids, starts, breaks, groupOf } = order;
    const output = this.#outputs.value?.[0];
    if (output === undefined) throw new RangeError("No window output");
    const partCol = this.#partitionColumn;
    const skippedPart = rows.skippedPartition && partCol >= 0;
    const gatherCols = skippedPart ? this.#heldColumns : this.#allColumns;
    const batchIds = this.#identity;
    const batchGids = output.ids;
    const batchF64 = output.f64;
    const batchI32 = output.i32;
    const isI32 = call.type.kind === "int32";
    const fn = call.fn;
    const gatherStore = (this.#block ??= new ColumnStore(
      skippedPart
        ? this.spec.types.map((type, c) => (c === partCol ? { kind: "bool" } : type))
        : this.spec.types,
      this.pool,
      { chunkRows: BATCH_ROWS, targetBytes: PACKED_BYTES, varlenBytes: 4096 },
    ));
    let batchCount = 0;
    let batchTarget = 1;
    const flushBatch = function* (self: Evaluator): SlicedJob<void> {
      if (batchCount === 0) return;
      const total = batchCount;
      batchCount = 0;
      const step = new RowStep(self.io, "window", "a row of grouped ranks");
      let done = 0;
      while (done < total) {
        gatherStore.reset(self.pool.owes);
        const most = step.held ? 1 : total - done;
        let added = gatherStore.appendFrom(rows.store, gatherCols, batchIds, done, most);
        while (added === 0) {
          gatherStore.reset(true);
          yield step.ask(gatherStore.appendFromNeed(rows.store, gatherCols, batchIds[done] ?? 0));
          added = gatherStore.appendFrom(rows.store, gatherCols, batchIds, done, 1);
        }
        step.end();
        const columns: Vector[] = self.spec.types.map((_, c) => gatherStore.chunk(c, 0));
        if (skippedPart) {
          const partStep = new RowStep(self.io, "window", "a partition key dictionary");
          let partVec = rows.partitionColumnFor(batchGids, done, added, self.pool);
          while (partVec !== null && "needed" in partVec) {
            yield partStep.ask(partVec.needed);
            partVec = rows.partitionColumnFor(batchGids, done, added, self.pool);
          }
          partStep.end();
          if (partVec !== null) columns[partCol] = partVec;
        }
        const rankVec: FlatVector = isI32
          ? {
              form: "flat",
              type: call.type,
              length: added,
              validity: null,
              data: { layout: "i32", values: done === 0 ? batchI32 : batchI32.subarray(done) },
            }
          : {
              form: "flat",
              type: call.type,
              length: added,
              validity: null,
              data: {
                layout: "int64",
                values: { repr: "safe", values: done === 0 ? batchF64 : batchF64.subarray(done) },
              },
            };
        columns.push(rankVec);
        self.profile.rowsOut += added;
        done += added;
        if (self.downstream.push({ length: added, columns, selection: null }) === "blocked")
          yield self.downstream.ready();
        if (self.context.stopped?.()) return;
      }
      if (batchTarget < BATCH_ROWS) batchTarget = Math.min(BATCH_ROWS, batchTarget * 4);
    };
    const groups = starts.length - 1;
    const fnKind = fn === "row_number" ? 0 : fn === "rank" ? 1 : 2;
    const maxK = topK ?? Number.POSITIVE_INFINITY;
    try {
      for (let p = 0; p < groups && !this.context.stopped?.(); p++) {
        const s = starts[p] ?? 0;
        const e = starts[p + 1] ?? 0;
        const gid = groupOf[p] ?? 0;
        let rank = 0;
        let i = s;
        const end = fnKind === 0 && topK !== null ? Math.min(e, s + topK) : e;
        while (i < end) {
          const room = batchTarget - batchCount;
          const chunkEnd = Math.min(end, i + room);
          let bc = batchCount;
          let broke = false;
          if (fnKind === 0) {
            if (isI32) {
              for (; i < chunkEnd; i++, bc++) {
                batchIds[bc] = ids[i] ?? 0;
                batchI32[bc] = i - s + 1;
              }
            } else {
              for (; i < chunkEnd; i++, bc++) {
                batchIds[bc] = ids[i] ?? 0;
                batchF64[bc] = i - s + 1;
              }
            }
          } else if (fnKind === 1) {
            for (; i < chunkEnd; i++) {
              if (i === s || (breaks[i] ?? 1) !== 0) rank = i - s + 1;
              if (rank > maxK) {
                broke = true;
                break;
              }
              batchIds[bc] = ids[i] ?? 0;
              if (isI32) batchI32[bc] = rank;
              else batchF64[bc] = rank;
              bc++;
            }
          } else {
            for (; i < chunkEnd; i++) {
              if (i === s || (breaks[i] ?? 1) !== 0) rank++;
              if (rank > maxK) {
                broke = true;
                break;
              }
              batchIds[bc] = ids[i] ?? 0;
              if (isI32) batchI32[bc] = rank;
              else batchF64[bc] = rank;
              bc++;
            }
          }
          if (skippedPart && bc > batchCount) batchGids.fill(gid, batchCount, bc);
          batchCount = bc;
          if (batchCount >= batchTarget) {
            yield* flushBatch(this);
            if (this.context.stopped?.()) return;
            if (this.slice.tick()) yield;
          }
          if (broke) break;
        }
        if (this.slice.tick()) yield;
      }
      yield* flushBatch(this);
    } finally {
      rows.releaseReconstruct();
    }
  }

  /**
   * Emits consecutive 1-row partitions `[pFrom .. pTo)` in dense `BATCH_ROWS` batches directly
   * from `rows.store`, bypassing per-partition `#held`/`#compute`/`#pack` cycles.
   */
  *#emitSingleRowRun(
    rows: GroupedRows,
    ids: Int32Array,
    starts: Int32Array,
    groupOf: Int32Array,
    pFrom: number,
    pTo: number,
  ): SlicedJob<void> {
    const outputs = this.#outputs.value;
    if (outputs === null) throw new RangeError("No window outputs");
    const partCol = this.#partitionColumn;
    const skippedPart = rows.skippedPartition && partCol >= 0;
    const gatherCols = skippedPart ? this.#heldColumns : this.#allColumns;
    const gatherStore = new ColumnStore(
      skippedPart
        ? this.spec.types.map((type, c) => (c === partCol ? { kind: "bool" } : type))
        : this.spec.types,
      this.pool,
      { chunkRows: BATCH_ROWS, targetBytes: Infinity, varlenBytes: 4096 },
    );
    let p = pFrom;
    try {
      while (p < pTo && !this.context.stopped?.()) {
        const batchStart = starts[p] ?? 0;
        const limitTarget = this.context.stopped !== undefined ? this.#packTarget : BATCH_ROWS;
        const want = Math.min(limitTarget, BATCH_ROWS, pTo - p);
        gatherStore.reset(true);
        const step = new RowStep(this.io, "window", "a single-row partition batch");
        let added = gatherStore.appendFrom(rows.store, gatherCols, ids, batchStart, want);
        while (added === 0) {
          gatherStore.reset(true);
          yield step.ask(gatherStore.appendFromNeed(rows.store, gatherCols, ids[batchStart] ?? 0));
          added = gatherStore.appendFrom(rows.store, gatherCols, ids, batchStart, 1);
        }
        step.end();
        const columns: Vector[] = this.spec.types.map((_, c) => gatherStore.chunk(c, 0));
        if (skippedPart) {
          const partStep = new RowStep(this.io, "window", "a partition key dictionary");
          let partVec = rows.partitionColumnFor(groupOf, p, added, this.pool);
          while (partVec !== null && "needed" in partVec) {
            yield partStep.ask(partVec.needed);
            partVec = rows.partitionColumnFor(groupOf, p, added, this.pool);
          }
          partStep.end();
          if (partVec !== null) columns[partCol] = partVec;
        }
        for (let f = 0; f < this.spec.functions.length; f++) {
          const call = this.spec.functions[f];
          const output = outputs[f];
          if (call === undefined || output === undefined) continue;
          columns.push(this.#singleRowVector(call, output, columns, added));
        }
        this.profile.partitions += added;
        this.profile.singleRowPartitions += added;
        if (this.#packs && added <= PACKED_PARTITION_ROWS) {
          if (!(yield* this.#pack(columns, added))) {
            yield* this.#pushPacked();
            yield* this.#deliver(columns, added);
          }
        } else {
          yield* this.#pushPacked();
          yield* this.#deliver(columns, added);
          if (this.#packTarget < BATCH_ROWS)
            this.#packTarget = Math.min(BATCH_ROWS, this.#packTarget * 4);
        }
        p += added;
        if (this.slice.due()) yield;
      }
    } finally {
      rows.releaseReconstruct();
      gatherStore.close();
    }
  }

  /** Vectorized 1-row-partition result for `call` across `count` single-row partitions. */
  #singleRowVector(
    call: WindowFunctionSpec,
    output: Output,
    columns: readonly Vector[],
    count: number,
  ): Vector {
    switch (call.fn) {
      case "row_number":
      case "rank":
      case "dense_rank":
        return call.type.kind === "int32"
          ? { form: "constant", type: call.type, length: count, value: CONST_I32_ONE }
          : { form: "constant", type: call.type, length: count, value: CONST_I64_ONE };
      case "percent_rank":
        return { form: "constant", type: call.type, length: count, value: CONST_F64_ZERO };
      case "cume_dist":
        return { form: "constant", type: call.type, length: count, value: CONST_F64_ONE };
      case "ntile":
        return { form: "constant", type: call.type, length: count, value: CONST_I32_ONE };
      case "lag":
      case "lead": {
        const offset = typeof call.amount === "number" ? call.amount : 1;
        if (offset === 0 && call.arg !== null) return columnOf(columns, call.arg);
        const fb = call.fallback;
        if (fb == null) return nullConstant(call.type, count);
        if (fb.form === "constant") return { ...fb, length: count };
        if (fb.form === "flat")
          return { form: "constant", type: call.type, length: count, value: fb };
        return nullConstant(call.type, count);
      }
      case "count_star":
        return { form: "constant", type: call.type, length: count, value: CONST_I64_ONE };
      case "count": {
        if (call.arg === null)
          return { form: "constant", type: call.type, length: count, value: CONST_I64_ONE };
        const arg = columnOf(columns, call.arg);
        if (arg.form === "constant") {
          const ok = arg.value.validity === null || ((arg.value.validity[0] ?? 0) & 1) === 1;
          if (ok) return { form: "constant", type: call.type, length: count, value: CONST_I64_ONE };
          output.f64.fill(0, 0, count);
          return {
            form: "flat",
            type: call.type,
            length: count,
            validity: null,
            data: {
              layout: "int64",
              values: { repr: "safe", values: output.f64.subarray(0, count) },
            },
          };
        }
        const bits = arg.validity;
        if (bits === null)
          return { form: "constant", type: call.type, length: count, value: CONST_I64_ONE };
        const dst = output.f64;
        for (let i = 0; i < count; i++) dst[i] = ((bits[i >>> 5] ?? 0) >>> (i & 31)) & 1;
        return {
          form: "flat",
          type: call.type,
          length: count,
          validity: null,
          data: { layout: "int64", values: { repr: "safe", values: dst.subarray(0, count) } },
        };
      }
      case "min":
      case "max":
      case "first_value":
      case "last_value":
        return columnOf(columns, call.arg ?? 0);
      case "nth_value":
        return call.amount === 1
          ? columnOf(columns, call.arg ?? 0)
          : nullConstant(call.type, count);
      case "sum": {
        const arg = columnOf(columns, call.arg ?? 0);
        if (call.type.kind === "int64" && arg.form === "flat" && arg.data.layout === "i32") {
          const src = arg.data.values;
          const dst = output.f64;
          for (let i = 0; i < count; i++) dst[i] = src[i] ?? 0;
          return {
            form: "flat",
            type: call.type,
            length: count,
            validity: arg.validity,
            data: { layout: "int64", values: { repr: "safe", values: dst.subarray(0, count) } },
          };
        }
        if (
          call.type.kind === "decimal" &&
          (call.type.scale === null || call.type.scale === 0) &&
          arg.form === "flat"
        ) {
          if (arg.data.layout === "i32") {
            const src = arg.data.values;
            const dst = output.f64;
            for (let i = 0; i < count; i++) dst[i] = src[i] ?? 0;
            return {
              form: "flat",
              type: call.type,
              length: count,
              validity: arg.validity,
              data: {
                layout: "decimal",
                scale: 0,
                scales: null,
                coefficients: { repr: "safe", values: dst.subarray(0, count) },
                specials: null,
              },
            };
          }
          if (arg.data.layout === "int64") {
            return {
              form: "flat",
              type: call.type,
              length: count,
              validity: arg.validity,
              data: {
                layout: "decimal",
                scale: 0,
                scales: null,
                coefficients:
                  arg.data.values.repr === "safe"
                    ? { repr: "safe", values: arg.data.values.values }
                    : { repr: "int64", values: arg.data.values.values },
                specials: null,
              },
            };
          }
        }
        return arg;
      }
      case "avg": {
        const arg = columnOf(columns, call.arg ?? 0);
        if (call.type.kind === "float64") {
          // PostgreSQL float8_accum starts with sum = +0, so avg(-0) = (+0 + -0) / 1 = +0.
          if (arg.form === "flat" && arg.data.layout === "f64") {
            const src = arg.data.values;
            const dst = output.f64;
            for (let i = 0; i < count; i++) {
              const v = src[i] ?? 0;
              dst[i] = v === 0 ? 0 : v;
            }
            return {
              form: "flat",
              type: call.type,
              length: count,
              validity: arg.validity,
              data: { layout: "f64", values: dst.subarray(0, count) },
            };
          }
          if (arg.form === "constant" && arg.value.data.layout === "f64") {
            const ok = arg.value.validity === null || ((arg.value.validity[0] ?? 0) & 1) === 1;
            if (ok && Object.is(arg.value.data.values[0] ?? 0, -0))
              return { form: "constant", type: call.type, length: count, value: CONST_F64_ZERO };
          }
          return arg;
        }
        if (arg.form !== "flat") throw new TypeError("Expected flat integer average argument");
        const bits = arg.validity;
        if (bits === null) {
          SINGLE_AVG_VALID.fill(1, 0, count);
        } else {
          for (let i = 0; i < count; i++)
            SINGLE_AVG_VALID[i] = ((bits[i >>> 5] ?? 0) >>> (i & 31)) & 1;
        }
        let exact: ((row: number) => bigint) | null = null;
        if (arg.data.layout === "i32") {
          const src = arg.data.values;
          for (let i = 0; i < count; i++) SINGLE_AVG_SUMS[i] = src[i] ?? 0;
        } else if (arg.data.layout === "int64") {
          if (arg.data.values.repr === "safe") {
            SINGLE_AVG_SUMS.set(arg.data.values.values.subarray(0, count), 0);
          } else {
            const bigs = arg.data.values.values;
            exact = (row) => bigs[row] ?? 0n;
          }
        }
        return integerAverages(
          call.type,
          SINGLE_AVG_SUMS,
          exact,
          ONE_DIVISORS,
          SINGLE_AVG_VALID,
          bits,
          0,
          count,
          output.limbs.subarray(0, 4 * count),
          new Uint16Array(output.f32.buffer, 0, count),
        );
      }
      default:
        throw new TypeError(`Unsupported single-row window function ${call.fn}`);
    }
  }

  /**
   * Copies the held rows' lazy arguments and direct-shift sources before the rows go to the run.
   * Where the copy does not fit beside the rows, they go first and it is read back from the run.
   * False: the partition streams.
   */
  *#materializeArgs(): SlicedJob<boolean> {
    if (this.#argsMaterialized) return true;
    const held = this.#held;
    const rowsOf = (k: number) => Math.min(held.chunkRows, held.rows - k * held.chunkRows);
    let copied = true;
    for (let k = 0; copied && k < held.chunkCount && rowsOf(k) > 0; k++) {
      const columns = this.spec.types.map((_, c) => held.chunk(c, k));
      copied = yield* this.#appendArgs(columns, rowsOf(k), false);
    }
    if (!copied) {
      if (this.#canStream) return false;
      this.#args.truncate(0);
      for (const [f, source] of this.#sources.entries())
        if (this.#directShift[f]) source?.truncate(0);
      yield this.#spillHeld();
      const run = this.#spilledRun();
      for (let p = 0, at = 0; p < run.pages.length; p++) {
        const page = yield* this.#readPage(run, p, at);
        try {
          yield* this.#appendArgs(page.columns, page.rows, true);
          at += page.rows;
        } finally {
          this.#emitPage = null;
          page.release();
        }
      }
    }
    this.#argsMaterialized = true;
    return true;
  }

  /** Appends the lazy arguments and direct-shift sources of `count` rows; false when refused. */
  *#appendArgs(columns: readonly Vector[], count: number, borrow: boolean): SlicedJob<boolean> {
    if (this.#argColumns.length > 0) {
      const args = this.#argColumns.map((c) => columnOf(columns, c));
      if (!(yield* this.#appendAll(this.#args, args, 0, count, false, borrow))) return false;
    }
    for (let f = 0; f < this.#sources.length; f++) {
      if (!this.#directShift[f]) continue;
      const source = this.#sources[f];
      const arg = this.spec.functions[f]?.arg ?? null;
      if (source === null || source === undefined || arg === null) continue;
      if (!(yield* this.#appendAll(source, [columnOf(columns, arg)], 0, count, false, borrow)))
        return false;
    }
    return true;
  }

  /** Page `p` of the partition's run, its first row `at`: owned by `#emitPage` until released. */
  *#readPage(run: SpilledRun, p: number, at: number): SlicedJob<WindowPage> {
    yield WindowPage.read(this.io, run, p, at, this.spec.types).then((page) => {
      if (this.#closed) page.release();
      else this.#emitPage = page;
    });
    const page = this.#emitPage;
    if (page === null) throw new RangeError("A window page was not read");
    return page;
  }

  /**
   * `#gather` for the grouped path: rows `ids[at … at + count)` of `store`. The held rows are
   * gathered first (the one random gather); arguments and direct-shift sources stay lazy in
   * `#held` unless `#held` spills.
   */
  *#gatherFrom(store: ColumnStore, ids: Int32Array, at: number, count: number): SlicedJob<void> {
    if (!this.#streaming && this.#rows + count > (this.spec.streamRows ?? STREAM_ROWS))
      yield* this.#startStream();
    if (this.#streaming) {
      yield* this.#stageFrom(store, ids, at, count);
      return;
    }
    if (this.#rows + count > BATCH_ROWS) yield* this.#releasePacked();
    const before = this.#held.rows;
    let spilled = false;
    let materializedAt: number | null = null;
    let done = 0;
    while (done < count) {
      done += this.#held.appendFrom(store, this.#heldColumns, ids, at + done, count - done);
      if (done >= count) break;
      if (yield* this.#releasePacked()) continue;
      spilled = true;
      if (!this.#argsMaterialized) {
        if (!(yield* this.#materializeArgs())) {
          // `#held` already holds `done` rows of this batch; count them before `#startStream()` spills.
          this.#rows += done;
          yield* this.#startStream();
          if (done < count) yield* this.#stageFrom(store, ids, at + done, count - done);
          return;
        }
        // `#materializeArgs()` copied `#held`, which already contained `done` rows of this batch.
        materializedAt = done;
      }
      if (this.#held.rows > 0) {
        yield this.#spillHeld();
        continue;
      }
      // Not even one row fits an empty store: it goes to the pages directly.
      const block = yield* this.#blockOf(store, ids, at + done, 1);
      yield this.#stageRow(
        this.spec.types.map((_, c) => block.chunk(c, 0)),
        0,
      );
      done++;
    }
    const given: StoreRows = { store, ids, at };
    let rows = given;
    if (!spilled) {
      // The block is the held rows before … before + count.
      const identity = this.#identity;
      for (let i = 0; i < count; i++) identity[i] = before + i;
      rows = { store: this.#held, ids: identity, at: 0 };
    }
    this.#rows += count;
    const matOffset = materializedAt ?? 0;
    if (
      this.#argsMaterialized &&
      this.#argColumns.length > 0 &&
      matOffset < count &&
      !(yield* this.#appendAllFrom(this.#args, rows, given, this.#argColumns, matOffset, count))
    ) {
      // The partition streams: the held rows (this block's included) go to its run.
      yield* this.#startStream();
      return;
    }
    // Taken now: a refusal below may copy the held rows' lazy arguments, these rows' included.
    const lazy = !this.#argsMaterialized;
    for (let f = 0; f < this.#sources.length; f++) {
      const isDirect = this.#directShift[f] === true;
      if (isDirect && lazy) continue;
      const target = this.#sources[f];
      const call = this.spec.functions[f];
      if (target === null || target === undefined || call?.arg === null || call === undefined)
        continue;
      const first = isDirect ? matOffset : 0;
      if (
        first < count &&
        !(yield* this.#appendAllFrom(target, rows, given, [call.arg], first, count))
      ) {
        yield* this.#startStream();
        return;
      }
    }
  }

  /**
   * `#appendAll` of `rows` from `first` up to `count`, by row ids (true when done; false: the
   * partition streams). The rows may be the held ones: once those leave memory, `rows` names the
   * same rows where they were `given`.
   */
  *#appendAllFrom(
    target: ColumnStore,
    rows: StoreRows,
    given: StoreRows,
    columns: readonly number[],
    first: number,
    count: number,
  ): SlicedJob<boolean> {
    let done = first;
    let reclaimed = -1;
    while (done < count) {
      done += target.appendFrom(rows.store, columns, rows.ids, rows.at + done, count - done);
      if (done >= count) return true;
      if (yield* this.#releasePacked()) continue;
      if (this.#canStream) return false;
      if (this.#held.rows > 0) {
        Object.assign(rows, given);
        yield* this.#spillRows();
        continue;
      }
      const id = rows.ids[rows.at + done] ?? 0;
      const need = target.appendFromNeed(rows.store, columns, id) + 64 * 1024;
      if (reclaimed !== done) {
        reclaimed = done;
        if (yield* this.#reclaim(need)) continue;
      }
      if (this.#loan !== null) throw noRoom("window", need, "a partition's arguments");
      yield* this.#borrow(need);
    }
    return true;
  }

  /**
   * Rows `ids[at …]` (up to `count`) of `store` copied into the block store (at least one), the
   * partition column skipped as in the held rows.
   */
  *#blockOf(
    store: ColumnStore,
    ids: Int32Array,
    at: number,
    count: number,
  ): SlicedJob<ColumnStore> {
    const block = (this.#block ??= new ColumnStore(this.spec.types, this.pool, {
      chunkRows: BATCH_ROWS,
      targetBytes: 64 * 1024,
      varlenBytes: 4096,
    }));
    block.truncate(0);
    const step = new RowStep(this.io, "window", "a row to stage");
    for (;;) {
      const taken = block.appendFrom(store, this.#heldColumns, ids, at, step.held ? 1 : count);
      if (taken > 0) {
        step.end();
        this.#blockRows = taken;
        return block;
      }
      block.truncate(0);
      yield step.ask(block.appendFromNeed(store, this.#heldColumns, ids[at] ?? 0));
    }
  }

  /** A streaming partition's rows from a store: staged to its run a block at a time. */
  *#stageFrom(store: ColumnStore, ids: Int32Array, at: number, count: number): SlicedJob<void> {
    let done = 0;
    while (done < count) {
      const block = yield* this.#blockOf(store, ids, at + done, Math.min(count - done, BATCH_ROWS));
      const taken = this.#blockRows;
      for (let k = 0; k < block.chunkCount; k++) {
        const columns = this.spec.types.map((_, c) => block.chunk(c, k));
        yield* this.#stage(columns, 0, Math.min(block.chunkRows, block.rows - k * block.chunkRows));
      }
      done += taken;
    }
  }

  // --- arrival ---------------------------------------------------------------------------

  /** Takes a sorted batch: finds partition and peer boundaries, gathers, finishes partitions. */
  *#take(batch: Batch): SlicedJob<void> {
    const count = batch.selection === null ? batch.length : batch.selection.count;
    if (batch.selection !== null) throw new TypeError("The sort pushes dense batches");
    this.profile.rowsIn += count;
    const columns = batch.columns;
    const types = this.spec.types;
    // Partition and peer boundaries for the whole batch, column by column (row 0 against the
    // last row taken).
    if (count > (this.#changes.value?.part.length ?? 0)) {
      // Only a batch past `BATCH_ROWS` grows them; the sort's output stores end at that.
      let held = this.charge.allocate(2 * count);
      if (!held && (yield* this.#releasePacked())) held = this.charge.allocate(2 * count);
      if (!held) throw noRoom("window", 2 * count, "a batch's boundary flags");
      const part = new Uint8Array(count);
      const peer = new Uint8Array(count);
      const grown = new WindowOwner({ part, peer }, this.charge, 2 * count);
      grown.own(part, peer);
      this.#changes.release();
      this.#changes = grown;
    }
    const changes = this.#changes.value;
    if (changes === null) throw new RangeError("Window boundary flags have been released");
    const { part: partChanged, peer: peerChanged } = changes;
    partChanged.fill(0, 0, count);
    peerChanged.fill(0, 0, count);
    markChanges(types, this.#partKeys, columns, count, partChanged);
    markChanges(types, this.spec.orderBy, columns, count, peerChanged);
    if (count > 0 && this.#rows > 0) {
      const prev = this.#lastVectors;
      partChanged[0] = keysEqual(types, this.#partKeys, prev, 0, columns, 0) ? 0 : 1;
      peerChanged[0] = keysEqual(types, this.spec.orderBy, prev, 0, columns, 0) ? 0 : 1;
    }
    this.#forget();
    let from = 0;
    for (let r = 0; r < count; r++) {
      if (this.#rows + (r - from) === 0) {
        if (!this.#flag(0, 1)) yield* this.#roomForFlags(0, 1);
        continue;
      }
      if (partChanged[r] === 1) {
        yield* this.#gather(columns, from, r - from);
        from = r;
        yield* this.#flushPartition();
        if (this.context.stopped?.()) return;
        if (!this.#flag(0, 1)) yield* this.#roomForFlags(0, 1);
        continue;
      }
      if (!this.#flag(this.#rows + (r - from), peerChanged[r] ?? 1)) {
        // The rows before this one join the partition first: they may have to leave memory.
        yield* this.#gather(columns, from, r - from);
        from = r;
        yield* this.#roomForFlags(this.#rows, peerChanged[r] ?? 1);
      }
      if ((r & 1023) === 1023 && this.slice.due()) yield;
    }
    yield* this.#gather(columns, from, count - from);
    if (count > 0) yield* this.#remember(columns, count - 1);
  }

  /**
   * Marks partition row `i` as starting a peer group (1) or not (0), growing the flags. False,
   * with nothing marked, when the grant refuses the growth (`#roomForFlags`).
   */
  #flag(i: number, value: number): boolean {
    // No function reads them, or a streaming partition finds its peers again as it is read.
    if (!this.#needsPeers || this.#streaming) return true;
    const length = this.#newGroup?.value?.length ?? 0;
    if (i >= length) {
      const size = Math.max(4096, length * 2, i + 1);
      // Charged in full while the old flags are copied (governor rule 4), then the old freed.
      const charge =
        size === 4096 && !this.pool.owes && this.pool.room >= size ? this.pool : this.charge;
      if (!charge.allocate(size)) return false;
      const grown = new Uint8Array(size);
      if (this.#newGroup?.value != null) grown.set(this.#newGroup.value);
      this.#newGroup?.release();
      this.#newGroup = new WindowOwner(grown, charge, size);
    }
    const flags = this.#newGroup?.value;
    if (flags != null) flags[i] = value;
    return true;
  }

  /**
   * `#flag(i, value)` was refused memory: gives back what the partition can work without. The
   * gathered output goes first; then the partition streams, which needs no flags, or, where a call
   * has no streamed form, its rows go to the run. Then others' reclaimable memory is asked for,
   * and last comes the one progress loan.
   */
  *#roomForFlags(i: number, value: number): SlicedJob<void> {
    this.profile.flagRefusals++;
    if ((yield* this.#releasePacked()) && this.#flag(i, value)) return;
    if (this.#canStream) {
      yield* this.#startStream();
      return;
    }
    if (this.#held.rows > 0) {
      yield* this.#spillRows();
      if (this.#flag(i, value)) return;
    }
    const need = Math.max(4096, 2 * i);
    if ((yield* this.#reclaim(need)) && this.#flag(i, value)) return;
    if (this.#loan === null) yield* this.#borrow(need);
    if (!this.#flag(i, value)) throw noRoom("window", need, "a partition's peer flags");
  }

  /** The kept key row is compared: room borrowed for it goes back before the next step borrows. */
  #forget(): void {
    if (!this.pool.owes) return;
    this.#lastVectors = [];
    this.io.reset(this.#last);
  }

  /** Keeps the key columns of the last row taken (the next batch's first row compares to it). */
  *#remember(columns: readonly Vector[], row: number): SlicedJob<void> {
    // No partition or order keys: every row is in one partition and a peer of every other.
    if (this.#keyColumns.length === 0) return;
    const last = this.#last;
    this.#lastVectors = [];
    this.io.reset(last);
    const keys = this.#keyColumns.map((c) => columnOf(columns, c));
    for (let asked = false; last.append(keys, null, row, 1) !== 1;) {
      if (yield* this.#releasePacked()) continue;
      const need = last.appendNeed(keys, row);
      if (asked) throw noRoom("window", need, "a row's keys");
      asked = true;
      yield this.io.need(need);
    }
    // Indexed like the input (keysEqual reads key columns only).
    const held = last.vectors();
    const vectors: Vector[] = [];
    this.#keyColumns.forEach((c, k) => {
      vectors[c] = columnOf(held, k);
    });
    this.#lastVectors = vectors;
  }

  /** Appends rows `from … from + count` of a batch to the partition (held, arguments, sources). */
  *#gather(columns: readonly Vector[], from: number, count: number): SlicedJob<void> {
    if (count <= 0) return;
    if (!this.#streaming && this.#rows + count > (this.spec.streamRows ?? STREAM_ROWS))
      yield* this.#startStream();
    if (this.#streaming) {
      yield* this.#stage(columns, from, count);
      return;
    }
    if (this.#rows + count > BATCH_ROWS) yield* this.#releasePacked();
    // Held rows: a partition past the grant spills them, in order.
    let materializedAt: number | null = null;
    let done = 0;
    while (done < count) {
      const taken = this.#held.append(columns, null, from + done, count - done);
      done += taken;
      if (done >= count) break;
      if (yield* this.#releasePacked()) continue;
      if (!this.#argsMaterialized) {
        if (!(yield* this.#materializeArgs())) {
          // `#held` already holds `done` rows of this batch; count them before `#startStream()` spills.
          this.#rows += done;
          yield* this.#startStream();
          yield* this.#stage(columns, from + done, count - done);
          return;
        }
        // `#materializeArgs()` copied `#held`, which already contained `done` rows of this batch.
        materializedAt = done;
      }
      if (this.#held.rows > 0) {
        yield this.#spillHeld();
        continue;
      }
      // Not even one row fits an empty store: it goes to the pages directly (bounded steps).
      yield this.#stageRow(columns, from + done);
      done++;
    }
    // Count all `count` held/spilled rows before any `#args`/`#sources` refusal can switch to streaming.
    this.#rows += count;
    const matOffset = materializedAt ?? 0;
    const matFrom = from + matOffset;
    const matCount = count - matOffset;
    // Non-direct sources always take every row; `#args` and direct-shift sources only once spilled.
    if (this.#argsMaterialized && this.#argColumns.length > 0 && matCount > 0) {
      const argVectors = this.#argColumns.map((c) => columnOf(columns, c));
      if (!(yield* this.#appendAll(this.#args, argVectors, matFrom, matCount, true))) {
        yield* this.#startStream();
        return;
      }
    }
    // Taken now: a refusal below may copy the held rows' lazy arguments, these rows' included.
    const lazy = !this.#argsMaterialized;
    for (let f = 0; f < this.#sources.length; f++) {
      const isDirect = this.#directShift[f] === true;
      if (isDirect && lazy) continue;
      const source = this.#sources[f];
      const call = this.spec.functions[f];
      if (source === null || source === undefined || call?.arg === null || call === undefined)
        continue;
      const srcFrom = isDirect ? matFrom : from;
      const srcCount = isDirect ? matCount : count;
      if (
        srcCount > 0 &&
        !(yield* this.#appendAll(source, [columnOf(columns, call.arg)], srcFrom, srcCount, true))
      ) {
        yield* this.#startStream();
        return;
      }
    }
  }

  /**
   * Appends every row to an argument or source store: true when done. `streamable`: on a
   * refusal, false (the caller streams the partition instead); else the held rows go to the run,
   * others' memory is reclaimed and one progress loan is taken, or false without `borrow`.
   */
  *#appendAll(
    store: ColumnStore,
    vectors: readonly Vector[],
    from: number,
    count: number,
    streamable = false,
    borrow = true,
  ): SlicedJob<boolean> {
    let done = 0;
    let reclaimed = -1;
    while (done < count) {
      done += store.append(vectors, null, from + done, count - done);
      if (done >= count) return true;
      if (yield* this.#releasePacked()) continue;
      if (!borrow || (streamable && this.#canStream)) return false;
      if (this.#held.rows > 0) {
        yield* this.#spillRows();
        continue;
      }
      // One bounded step (rule 5): the next row (its chunk, if it opens one) and headroom.
      const need = store.appendNeed(vectors, from + done) + 64 * 1024;
      if (reclaimed !== done) {
        reclaimed = done;
        if (yield* this.#reclaim(need)) continue;
      }
      if (this.#loan !== null) throw noRoom("window", need, "a partition's arguments");
      yield* this.#borrow(need);
    }
    return true;
  }

  /** Rows of a streaming partition go straight to its run. */
  *#stage(columns: readonly Vector[], from: number, count: number): SlicedJob<void> {
    const staged = (this.#staged ??= this.#staging());
    const run = this.#spilledRun();
    const header = { run: 0, partition: this.profile.partitions };
    yield this.io.stage(staged, run, header, columns, null, from, count);
    this.#rows += count;
  }

  /**
   * The partition outgrew `streamRows`: its rows so far go to the run, its per-row stores and
   * arrays are freed, and from now on rows go straight to the run.
   */
  *#startStream(): SlicedJob<void> {
    for (const call of this.spec.functions) {
      const why = streamable(this.spec, call);
      if (why !== null)
        throw new TypeError(
          `A window partition of more than ${String(this.spec.streamRows ?? STREAM_ROWS)} rows cannot stream ${why}`,
        );
    }
    if (this.#held.rows > 0) yield this.#spillHeld();
    this.#args.truncate(0);
    for (const source of this.#sources) source?.truncate(0);
    this.#dropScratch();
    this.#streaming = true;
  }

  #staging(): ColumnStore {
    return new ColumnStore(this.spec.types, this.pool, {
      chunkRows: 512,
      targetBytes: 64 * 1024,
      varlenBytes: 4096,
    });
  }

  /** Writes the held rows to the partition's run and empties the store. */
  async #spillHeld(): Promise<void> {
    const run = this.#spilledRun();
    const staging = this.#staging();
    const header = { run: 0, partition: this.profile.partitions };
    const held = this.#held;
    try {
      for (let k = 0; k < held.chunkCount; k++) {
        const vectors = this.spec.types.map((_, c) => held.chunk(c, k));
        const rows = Math.min(held.chunkRows, held.rows - k * held.chunkRows);
        await this.io.stage(staging, run, header, vectors, null, 0, rows);
      }
      await this.io.flush(staging, run, header);
    } finally {
      staging.close();
    }
    held.truncate(0);
    this.profile.spilledBytes = this.files.written;
  }

  async #stageRow(columns: readonly Vector[], row: number): Promise<void> {
    const run = this.#spilledRun();
    const staging = this.#staging();
    const header = { run: 0, partition: this.profile.partitions };
    try {
      await this.io.stage(staging, run, header, columns, null, row, 1);
      await this.io.flush(staging, run, header);
    } finally {
      staging.close();
    }
    this.profile.spilledBytes = this.files.written;
  }

  // --- a partition ------------------------------------------------------------------------

  /** Computes and emits the current partition, then empties it. */
  *#flushPartition(groupedBreaks?: Uint8Array): SlicedJob<void> {
    try {
      yield* this.#evaluatePartition(groupedBreaks);
    } catch (error) {
      // The rows before the failing partition come first: a LIMIT may need no more than those.
      if (this.#pushing) throw error;
      yield* this.#pushPacked();
      if (this.context.stopped?.() !== true) throw error;
      yield* this.#reset();
    }
  }

  *#evaluatePartition(groupedBreaks: Uint8Array | undefined): SlicedJob<void> {
    const n = this.#rows;
    if (n === 0) return;
    if (this.context.stopped?.()) {
      yield* this.#reset();
      return;
    }
    this.profile.partitions++;
    this.profile.largestPartition = Math.max(this.profile.largestPartition, n);
    if (this.#run !== null) this.profile.spilledPartitions++;
    if (this.#streaming) {
      yield* this.#streamPartition();
      yield* this.#reset();
      return;
    }
    let scratch = yield* this.#scratchFor(n);
    if (scratch === null) {
      // Its per-row arrays do not fit: the partition streams after all (all of it to the run).
      if (this.#held.rows > 0) yield this.#spillHeld();
      this.#args.truncate(0);
      for (const source of this.#sources) source?.truncate(0);
      this.#streaming = true;
      yield* this.#streamPartition();
      yield* this.#reset();
      return;
    }
    if (this.#needsPeers)
      fillPeers(scratch.peers, groupedBreaks ?? this.#newGroup?.value ?? new Uint8Array(0), n);
    else scratch.peers.n = n;
    if (this.#hasDecimal) yield* this.#findScales(n);
    // Exact arguments and potentially unsafe sums keep charged bigint arrays before they exist.
    const bytes = yield* this.#bigReservation(n);
    if (bytes > 0) {
      let held = this.charge.allocate(bytes);
      if (!held && (yield* this.#releasePacked())) held = this.charge.allocate(bytes);
      if (!held) {
        if (this.#canStream) {
          // Drop the local owner before streamResident releases the resident scratch.
          // eslint-disable-next-line no-useless-assignment
          scratch = null;
          yield* this.#streamResident();
          return;
        }
        if (!(yield* this.#allocateUnstreamed(bytes)))
          throw noRoom("window", bytes, "a partition's exact values");
      }
      this.#wideResults = new WindowOwner(scratch.big, this.charge, bytes);
    }
    const args = this.#extract(scratch, n);
    let fit: boolean;
    try {
      fit = yield* this.#compute(scratch, args, n);
      while (!fit && (yield* this.#makeRoom(n))) fit = yield* this.#compute(scratch, args, n);
    } finally {
      args.length = 0;
    }
    if (!fit) {
      if (!this.#canStream) throw noRoom("window", 8 * n, "a partition's numeric results");
      // The suspended generator must not retain buffers refunded by streamResident.
      // eslint-disable-next-line no-useless-assignment
      scratch = null;
      yield* this.#streamResident();
      return;
    }
    yield* this.#emit(scratch, n);
    // Reset may release scratch to repay a loan before awaiting spill deletion.
    // eslint-disable-next-line no-useless-assignment
    scratch = null;
    yield* this.#reset();
  }

  #spilledRun(): SpilledRun {
    return (this.#run ??= new SpilledRun(this.#hasDecimal ? this.charge : null));
  }

  /** Evaluates a streaming partition from its run (window-stream.ts). */
  *#streamPartition(): SlicedJob<void> {
    this.profile.streamedPartitions++;
    const run = this.#spilledRun();
    const staged = this.#staged;
    if (staged !== null) {
      yield this.io.flush(staged, run, { run: 0, partition: this.profile.partitions });
      staged.close();
      this.#staged = null;
    }
    const host: StreamHost = {
      io: this.io,
      charge: this.charge,
      pool: this.pool,
      slice: this.slice,
      stopped: () => this.context.stopped?.() === true,
      push: (columns, count) => this.#pushDense(columns, count),
      resultVector: (call, f, values, valid, big, count, divisors) => {
        const output = this.#outputs.value?.[f];
        if (output === undefined) throw new RangeError("No window output");
        return this.#vectorOf(call, output, values, valid, big, 0, count, false, divisors);
      },
    };
    const stream = new PartitionStream(this.spec, host);
    try {
      yield* stream.run(run);
    } finally {
      stream.close();
    }
  }

  /** The grouped path's partition column as a constant (its rows were gathered without it). */
  #withPartition(columns: Vector[], count: number): Vector[] {
    const value = this.#partitionValue;
    if (value !== null)
      columns[this.#partitionColumn] = { form: "constant", type: value.type, length: count, value };
    return columns;
  }

  *#pushDense(columns: Vector[], count: number): SlicedJob<void> {
    this.#withPartition(columns, count);
    yield* this.#pushPacked();
    yield* this.#deliver(columns, count);
  }

  *#deliver(columns: readonly Vector[], length: number): SlicedJob<void> {
    this.profile.rowsOut += length;
    this.#pushing = true;
    if (this.downstream.push({ length, columns, selection: null }) === "blocked")
      yield this.downstream.ready();
    this.#pushing = false;
  }

  /** Copies a small partition's output into `#packed`; false when it must go down by itself. */
  *#pack(columns: readonly Vector[], count: number): SlicedJob<boolean> {
    if (this.#packTarget === 1 && (this.#packed === null || this.#packed.rows === 0)) {
      this.#packTarget = 4;
      return false;
    }
    const packed = (this.#packed ??= new ColumnStore(
      [
        ...this.spec.types,
        // A sum's scale is its partition's own.
        ...this.spec.functions.map((call) =>
          call.type.kind === "decimal" ? { ...call.type, scale: null } : call.type,
        ),
      ],
      this.charge,
      { chunkRows: BATCH_ROWS, targetBytes: PACKED_BYTES, varlenBytes: 4096 },
    ));
    for (;;) {
      const before = packed.rows;
      if (packed.append(columns, null, 0, count) === count) {
        if (packed.rows >= this.#packTarget) yield* this.#pushPacked();
        return true;
      }
      // Full, or refused by the grant: a partition's rows stay together.
      packed.truncate(before);
      if (before === 0) return false;
      yield* this.#pushPacked();
      if (this.context.stopped?.()) return true;
    }
  }

  /** Sends the gathered rows of small partitions down. */
  *#pushPacked(): SlicedJob<void> {
    const packed = this.#packed;
    if (packed === null || packed.rows === 0) return;
    if (this.context.stopped?.() !== true) yield* this.#deliver(packed.vectors(), packed.rows);
    emptyWideChunks(packed);
    packed.reset();
    if (this.#packTarget < BATCH_ROWS)
      this.#packTarget = Math.min(BATCH_ROWS, this.#packTarget * 4);
  }

  /**
   * Sends the gathered output down and gives its memory back: when a partition grows past one
   * batch, and whenever one is refused memory. Partitions between the two sizes keep it, since
   * building it again for each of them costs more. False when there was none to give.
   */
  *#releasePacked(): SlicedJob<boolean> {
    if (this.#packed === null) return false;
    yield* this.#pushPacked();
    this.#closePacked();
    return true;
  }

  /**
   * The partition's numeric results were refused: gives back the next thing it can work without,
   * for `#compute` to start again. The gathered output goes first, then the rows themselves (to the
   * run); last comes the one progress loan. False when nothing is left, or when it can stream.
   */
  *#makeRoom(n: number): SlicedJob<boolean> {
    const had = this.#decimalResults?.byteLength ?? 0;
    this.#dropDecimalResults();
    if (yield* this.#releasePacked()) return true;
    if (this.#canStream) return false;
    if (this.#held.rows > 0) {
      yield* this.#spillRows();
      return true;
    }
    if (this.#loan !== null) return false;
    const results = this.spec.functions.filter((call) => this.#exactResults(call)).length;
    const need = results * (n * (8 + this.#widestResult) + 32 * BATCH_ROWS) + 64 * 1024;
    yield* this.#borrow(Math.max(64 * 1024, need - had));
    return true;
  }

  /**
   * Charges `bytes` for a partition that cannot stream, after giving back what it can work
   * without: its rows go to the run first. Then others' reclaimable memory is asked for (caches,
   * rows that can be flushed), and last comes the one (small) progress loan.
   */
  *#allocateUnstreamed(bytes: number): SlicedJob<boolean> {
    if (this.charge.allocate(bytes)) return true;
    if (this.#held.rows > 0) {
      yield* this.#spillRows();
      if (this.charge.allocate(bytes)) return true;
    }
    if ((yield* this.#reclaim(bytes)) && this.charge.allocate(bytes)) return true;
    if (this.#loan !== null) return false;
    yield* this.#borrow(bytes);
    return this.charge.allocate(bytes);
  }

  /** Asks for others' reclaimable memory: the statement fails without `bytes`. */
  *#reclaim(bytes: number): SlicedJob<boolean> {
    let room = false;
    if (this.grant.reclaimRoom !== undefined)
      yield this.grant.reclaimRoom(bytes, this.context.signal, true).then((made) => {
        room = made;
      });
    return room;
  }

  /** Sends the held rows of a partition that cannot stream to its run, their arguments kept. */
  *#spillRows(): SlicedJob<void> {
    if (this.#held.rows > 0) yield* this.#materializeArgs();
    if (this.#held.rows > 0) yield this.#spillHeld();
  }

  /**
   * One progress loan, after the gathered output went down and gave its memory back. Held whole
   * until it is repaid: the sort shares the grant, and would take what is not in use yet.
   */
  *#borrow(bytes: number): SlicedJob<void> {
    yield* this.#releasePacked();
    yield this.grant.borrow(bytes, this.context.signal).then((loan) => {
      this.#loan = loan;
      this.charge.holdMore(bytes);
      this.profile.loans++;
    });
  }

  #closePacked(): void {
    if (this.#packed !== null) emptyWideChunks(this.#packed);
    this.#packed?.close();
    this.#packed = null;
  }

  /** The partition scratch, grown (charged) to `n` rows and reused across partitions; null when the grant refuses it and the partition can stream. */
  *#scratchFor(n: number): SlicedJob<Scratch | null> {
    const current = this.#scratch;
    const previousCapacity = current?.value?.capacity ?? 0;
    if (previousCapacity >= n) return current?.value ?? null;
    let capacity = Math.max(n, 2 * (previousCapacity || 1024));
    let bytes = Scratch.bytes(capacity, this.spec.functions.length, this.#argColumns.length);
    // The new scratch is charged in full while the old one is live (governor rule 4), then
    // the old one's charge goes.
    let held = this.charge.allocate(bytes);
    if (!held && (yield* this.#releasePacked())) held = this.charge.allocate(bytes);
    if (!held) {
      if (this.#canStream) return null;
      // The last partition's scratch goes first, and this one's is no larger than its rows.
      current?.release();
      this.#scratch = null;
      capacity = n;
      bytes = Scratch.bytes(capacity, this.spec.functions.length, this.#argColumns.length);
      if (!(yield* this.#allocateUnstreamed(bytes)))
        throw noRoom("window", bytes, "a partition's rows");
    }
    const scratch = new Scratch(capacity, this.spec.functions.length, this.#argColumns.length);
    this.#scratch = new WindowOwner(scratch, this.charge, bytes);
    const peers = scratch.peers;
    this.#scratch.own(
      peers.start,
      peers.end,
      peers.group,
      peers.groupStart,
      peers.groupEnd,
      scratch.starts,
      scratch.ends,
      scratch.counts,
      scratch.prefix,
    );
    this.#scratch.ownAll(scratch.resultValues);
    this.#scratch.ownAll(scratch.resultValid);
    this.#scratch.ownAll(scratch.resultErrors);
    this.#scratch.ownAll(scratch.targets);
    this.#scratch.ownAll(scratch.argValues);
    this.#scratch.ownAll(scratch.argValid);
    this.#scratch.ownAll(scratch.amountValues);
    this.#scratch.ownAll(scratch.amountValid);
    current?.release();
    return scratch;
  }

  /** The argument columns as numbers (and bigints for int64 past 2^53). */
  /**
   * Reserve exact arguments and every prefix/result that can promote, including sums of
   * individually safe integers. n * max(abs(input)) bounds every integer frame/prefix sum.
   * Int64 inputs and an addressable JS array need at most 128 bits; 48 bytes per value/slot
   * is conservative for that width, rather than a universal arbitrary-bigint estimate.
   */
  *#bigReservation(n: number): SlicedJob<number> {
    const store = this.#argsMaterialized ? this.#args : this.#held;
    const magnitudes: number[] = [];
    const wide: boolean[] = [];
    let slots = 0;
    for (let a = 0; a < this.#argColumns.length; a++) {
      const argCol = this.#argColumns[a] ?? 0;
      const colIdx = this.#argsMaterialized ? a : argCol;
      const colKind = this.spec.types[argCol]?.kind;
      if (
        colKind !== "int32" &&
        colKind !== "int64" &&
        colKind !== "timestamp" &&
        colKind !== "time" &&
        colKind !== "date"
      ) {
        magnitudes[a] = 0;
        wide[a] = false;
        continue;
      }
      let max = 0;
      let exact = false;
      for (let k = 0; k < store.chunkCount; k++) {
        const vector = store.chunk(colIdx, k);
        const data = vector.data;
        if (data.layout !== "int64" && data.layout !== "i32") continue;
        for (let i = 0; i < vector.length; i++) {
          if (vector.validity !== null && ((vector.validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0)
            continue;
          const value =
            data.layout === "i32"
              ? (data.values[i] ?? 0)
              : data.values.repr === "safe"
                ? (data.values.values[i] ?? 0)
                : (data.values.values[i] ?? 0n);
          const number = Number(value);
          max = Math.max(max, Math.abs(number));
          exact ||= !Number.isSafeInteger(number);
        }
        if (this.slice.due()) yield;
      }
      magnitudes[a] = max;
      wide[a] = exact;
      if (exact) slots += n;
    }
    for (const call of this.spec.functions) {
      if (call.arg === null) continue;
      const a = this.#argColumns.indexOf(call.arg);
      if (
        (call.fn === "sum" || call.fn === "avg") &&
        (wide[a] || n * (magnitudes[a] ?? 0) >= SAFE_PREFIX)
      )
        slots += 2 * n + 1;
      else if ((call.fn === "min" || call.fn === "max") && wide[a]) slots += n;
    }
    return slots * BIGINT_BYTES;
  }

  /** Charge refusal switches the entire resident partition to bounded streamed evaluation. */
  *#streamResident(): SlicedJob<void> {
    this.#dropDecimalResults();
    this.#dropWideResults();
    this.#dropScratch();
    if (this.#held.rows > 0) yield this.#spillHeld();
    this.#args.truncate(0);
    for (const source of this.#sources) source?.truncate(0);
    this.#argsMaterialized = false;
    this.#streaming = true;
    yield* this.#streamPartition();
    yield* this.#reset();
  }

  /**
   * NUMERIC arguments that are safe integers of one scale, such as any column of prices: their
   * frames are then computed as integer frames are, and only the results get the scale. Where a
   * sum of all rows might not be safe, or a scale or special value differs, `DecimalFrame` reads
   * each value; also for the extremes of a frame with rows excluded, which it finds in fewer steps.
   */
  *#findScales(n: number): SlicedJob<void> {
    const store = this.#argsMaterialized ? this.#args : this.#held;
    this.#scales.fill(null);
    for (const call of this.spec.functions) {
      if (call.arg === null || !isDecimalWindow(call.fn, this.spec.types[call.arg]?.kind)) continue;
      const a = this.#argColumns.indexOf(call.arg);
      const excluded = (call.frame?.exclude ?? "no-others") !== "no-others";
      if (excluded && (call.fn === "min" || call.fn === "max")) this.#scales[a] = -1;
    }
    for (const [a, column] of this.#argColumns.entries()) {
      if (this.spec.types[column]?.kind !== "decimal" || this.#scales[a] === -1) continue;
      let scale: number | null = null;
      let max = 0;
      scan: for (let k = 0; k < store.chunkCount; k++) {
        const vector = store.chunk(this.#argsMaterialized ? a : column, k);
        const data = vector.data;
        if (data.layout !== "decimal") throw new TypeError("Expected NUMERIC values");
        const bits = vector.validity;
        for (let i = 0; i < vector.length; i++) {
          if (bits !== null && ((bits[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) continue;
          const own = scaleAt(data, i);
          scale ??= own;
          const magnitude = Math.abs(smallCoefficient(data, i));
          if (own !== scale || specialAt(data, i) !== 0 || !(magnitude * n < SAFE_PREFIX)) {
            scale = null;
            break scan;
          }
          if (magnitude > max) max = magnitude;
        }
        if (this.slice.due()) yield;
      }
      this.#scales[a] = scale;
    }
  }

  /** The one scale of a NUMERIC argument whose coefficients are read as integers, else null. */
  #scaleOf(column: number | null): number | null {
    const scale = column === null ? null : this.#scales[this.#argColumns.indexOf(column)];
    return scale === undefined || scale === -1 ? null : scale;
  }

  #extract(scratch: Scratch, n: number): NumberArg[] {
    const store = this.#argsMaterialized ? this.#args : this.#held;
    return this.#argColumns.map((origCol, a) => {
      const colIdx = this.#argsMaterialized ? a : origCol;
      const values = (scratch.argValues[a] ?? new Float64Array(0)).subarray(0, n);
      const valid = (scratch.argValid[a] ?? new Uint8Array(0)).subarray(0, n);
      let big: bigint[] | null = null;
      for (let k = 0; k < store.chunkCount; k++) {
        const vector = store.chunk(colIdx, k);
        const base = k * store.chunkRows;
        const bits = vector.validity;
        const data = vector.data;
        if (bits === null && big === null) {
          if (data.layout === "f64" || data.layout === "f32" || data.layout === "i32") {
            values.set(data.values.subarray(0, vector.length), base);
            valid.fill(1, base, base + vector.length);
            continue;
          }
          if (data.layout === "int64" && data.values.repr === "safe") {
            values.set(data.values.values.subarray(0, vector.length), base);
            valid.fill(1, base, base + vector.length);
            continue;
          }
        }
        for (let i = 0; i < vector.length; i++) {
          const ok = bits === null || ((bits[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0;
          valid[base + i] = ok ? 1 : 0;
          if (!ok) {
            values[base + i] = 0;
            continue;
          }
          switch (data.layout) {
            case "i32":
            case "f32":
            case "f64":
            case "bool":
              values[base + i] = data.values[i] ?? 0;
              break;
            case "int64":
              if (data.values.repr === "safe") values[base + i] = data.values.values[i] ?? 0;
              else {
                const v = data.values.values[i] ?? 0n;
                values[base + i] = Number(v);
                if (!Number.isSafeInteger(Number(v)) || BigInt(Number(v)) !== v) {
                  if (big === null) {
                    big = new Array<bigint>(n).fill(0n);
                    for (let j = 0; j < base + i; j++) big[j] = BigInt(values[j] ?? 0);
                  }
                }
                if (big !== null) big[base + i] = v;
              }
              break;
            case "decimal":
              // Only count reads a NUMERIC without one scale here: validity.
              values[base + i] = (this.#scales[a] ?? -1) >= 0 ? smallCoefficient(data, i) : 0;
              break;
            default:
              // Only count reads other types (check() keeps sums and extremes numeric): validity.
              values[base + i] = 0;
          }
          if (big !== null && !(data.layout === "int64" && data.values.repr === "int64"))
            big[base + i] = BigInt(values[base + i] ?? 0);
        }
      }
      return { values, valid, big };
    });
  }

  #argOf(args: readonly NumberArg[], column: number): NumberArg {
    const a = this.#argColumns.indexOf(column);
    const arg = args[a];
    if (arg === undefined) throw new RangeError("Window argument column not gathered");
    return arg;
  }

  /** An amount (lag/lead offset, ntile buckets, nth n) per row; null when absent. */
  #amountOf(
    call: WindowFunctionSpec,
    args: readonly NumberArg[],
    scratch: Scratch,
    f: number,
    n: number,
  ): NumberArg | null {
    const amount = call.amount;
    if (amount === undefined || amount === null) return null;
    if (typeof amount !== "number") return this.#argOf(args, amount.column);
    // A constant: the function's own amount arrays (charged with the scratch).
    const values = (scratch.amountValues[f] ?? new Float64Array(0)).subarray(0, n).fill(amount);
    const valid = (scratch.amountValid[f] ?? new Uint8Array(0)).subarray(0, n).fill(1);
    return { values, valid, big: null };
  }

  /** Whether the call's argument is read as integers, which a NUMERIC's coefficients may be. */
  #exact(call: WindowFunctionSpec): boolean {
    const type = call.arg === null ? undefined : this.spec.types[call.arg];
    return type !== undefined && (integral(type) || this.#scaleOf(call.arg) !== null);
  }

  /** Whether the call's results are numeric values of their own, one object a row. */
  #exactResults(
    call: WindowFunctionSpec,
  ): call is WindowFunctionSpec & { arg: number; fn: DecimalWindowKind } {
    return (
      call.arg !== null &&
      isDecimalWindow(call.fn, this.spec.types[call.arg]?.kind) &&
      this.#scaleOf(call.arg) === null
    );
  }

  *#compute(scratch: Scratch, args: readonly NumberArg[], n: number): SlicedJob<boolean> {
    const spec = this.spec;
    const peers = scratch.peers;
    const ordered = spec.orderBy.length > 0;
    const first = spec.orderBy[0];
    let key: RangeKey | null = null;
    if (first !== undefined && spec.functions.some((call) => call.frame?.unit === "range")) {
      const arg = this.#argOf(args, first.column);
      key = {
        values: arg.values,
        valid: arg.valid,
        big: arg.big,
        descending: first.direction === "desc",
        nullsFirst: first.nulls === "first",
        temporal: temporalKey(spec.types[first.column]),
      };
    }
    scratch.hasErrors = false;
    scratch.resultAllValid.fill(false);
    for (let f = 0; f < spec.functions.length; f++) {
      const call = spec.functions[f];
      if (call === undefined) continue;
      const errorFlags = scratch.resultErrors[f];
      if (errorFlags === undefined) throw new Error("Missing window error flags");
      const out: NumberResult = {
        values: (scratch.resultValues[f] ?? new Float64Array(0)).subarray(0, n),
        valid: (scratch.resultValid[f] ?? new Uint8Array(0)).subarray(0, n),
        big: null,
        errors: errorFlags.subarray(0, n),
        allValid: false,
        // Only value functions gather by `targets`; an integer AVG keeps its divisors there.
        ...(call.fn === "avg" && this.#exact(call)
          ? { counts: (scratch.targets[f] ?? new Int32Array(0)).subarray(0, n) }
          : {}),
      };
      if (RANKING.has(call.fn)) {
        const amount = this.#amountOf(call, args, scratch, f, n);
        yield* ranking(call.fn as RankingKind, peers, amount, out, this.slice);
        scratch.big[f] = null;
        if (out.allValid) scratch.resultAllValid[f] = true;
        continue;
      }
      const starts = scratch.starts.subarray(0, n);
      const ends = scratch.ends.subarray(0, n);
      const framed = call.fn !== "lag" && call.fn !== "lead";
      if (framed || call.frame !== null)
        yield* frameBounds(
          call.frame,
          spec.functions,
          ordered,
          peers,
          key,
          starts,
          ends,
          this.slice,
        );
      const exclude = call.frame?.exclude ?? "no-others";
      if (VALUE.has(call.fn)) {
        if (call.offsetValue !== undefined) continue;
        if (this.#directShift[f] && !this.#argsMaterialized) continue;
        const amount = this.#amountOf(call, args, scratch, f, n);
        const targets = (scratch.targets[f] ?? new Int32Array(0)).subarray(0, n);
        yield* valueRows(
          call.fn as ValueKind,
          peers,
          exclude,
          starts,
          ends,
          amount,
          targets,
          this.slice,
        );
        continue;
      }
      const arg = call.arg === null ? null : this.#argOf(args, call.arg);
      const type = call.arg === null ? null : spec.types[call.arg];
      if (this.#exactResults(call)) {
        out.errors?.fill(0);
        scratch.hasErrors = true;
        const initial = 8 * n + 32 * Math.min(n, BATCH_ROWS);
        if (!this.charge.allocate(initial)) return false;
        const heldResults = (this.#decimalResults ??= new WindowOwner<
          Array<Array<DecimalResult | null> | undefined>
        >([], this.charge, 0));
        const columns = heldResults.value;
        if (columns === null) throw new RangeError("Window frame results were released");
        heldResults.addCharge(initial);
        const a = this.#argColumns.indexOf(call.arg);
        const store = this.#argsMaterialized ? this.#args : this.#held;
        const storeCol = this.#argsMaterialized ? a : call.arg;
        const frame = (this.#decimalFrame = new DecimalFrame(
          call.fn,
          n,
          this.charge,
          this.slice,
          (row) => {
            const chunk = Math.floor(row / store.chunkRows);
            return {
              start: chunk * store.chunkRows,
              vector: store.chunk(storeCol, chunk),
            };
          },
        ));
        const results = (columns[f] = new Array<DecimalResult | null>(n));
        const ranges = [0, 0, 0, 0, 0, 0];
        try {
          for (let i = 0; i < n; i++) {
            const k = membersOf(
              exclude,
              i,
              starts[i] ?? 0,
              ends[i] ?? -1,
              peers.start[i] ?? i,
              peers.end[i] ?? i,
              ranges,
            );
            try {
              const value = yield* frame.evaluate(ranges, k);
              const bytes = value === null ? 0 : 64 + bigintBytes(value.coefficient);
              this.#widestResult = Math.max(this.#widestResult, bytes);
              if (bytes > 0 && !this.charge.allocate(bytes)) return false;
              heldResults.addCharge(bytes);
              results[i] = value;
            } catch (error) {
              if (!(error instanceof NumericOutOfRangeError)) throw error;
              errorFlags[i] = 2;
              break;
            }
            if (this.slice.due()) yield;
          }
        } finally {
          frame.close();
          this.#decimalFrame = null;
        }
        continue;
      }
      const exact = this.#exact(call);
      const mayOverflow = !exact && (call.fn === "sum" || isFloat8Final(call.fn));
      if (mayOverflow) {
        out.errors?.fill(0);
        scratch.hasErrors = true;
      }
      yield* aggregate(
        call.fn as AggregateKind,
        arg,
        exact,
        peers,
        exclude,
        starts,
        ends,
        out,
        this.slice,
        scratch,
        type?.kind === "float32",
      );
      scratch.big[f] = out.big;
      if (out.allValid) scratch.resultAllValid[f] = true;
    }
    return true;
  }

  // --- emission ---------------------------------------------------------------------------

  *#emit(scratch: Scratch, n: number): SlicedJob<void> {
    // Value functions gather from their sources: rows 0 … n − 1, then NULL, then the default.
    for (let f = 0; f < this.#sources.length; f++) {
      if (this.#directShift[f] && !this.#argsMaterialized) continue;
      const source = this.#sources[f];
      const call = this.spec.functions[f];
      if (source === null || source === undefined || call === undefined) continue;
      const type = source.types[0] ?? call.type;
      yield* this.#appendAll(source, [nullConstant(type, 1)], 0, 1);
      const fallback = call.fallback ?? nullConstant(type, 1);
      yield* this.#appendAll(source, [fallback], 0, 1);
    }
    let at = 0;
    const run = this.#run;
    if (run !== null) {
      for (let p = 0; p < run.pages.length && !this.context.stopped?.(); p++) {
        const page = yield* this.#readPage(run, p, at);
        try {
          // A page holds at most one staging chunk (512 rows): one batch.
          yield* this.#push(page.columns, scratch, at, page.rows, n);
          at += page.rows;
        } finally {
          this.#emitPage = null;
          page.release();
        }
      }
    }
    const store = this.#held;
    for (let k = 0; k < store.chunkCount && !this.context.stopped?.(); k++) {
      const columns = this.spec.types.map((_, c) => store.chunk(c, k));
      const rows = Math.min(store.chunkRows, store.rows - k * store.chunkRows);
      yield* this.#push(columns, scratch, at, rows, n);
      at += rows;
    }
  }

  /** Pushes `count` rows (their held columns) with the functions' results for rows `at …`. */
  *#push(
    held: readonly Vector[],
    scratch: Scratch,
    at: number,
    count: number,
    n: number,
  ): SlicedJob<void> {
    if (this.context.stopped?.()) return;
    // Deliver the valid prefix before inspecting a later frame. LIMIT may finish, or a
    // cursor may cancel while this prefix is borrowed, without ever requesting that row.
    if (scratch.hasErrors) {
      let prefix = count;
      let message = "value out of range: overflow";
      for (const errors of scratch.resultErrors)
        for (let i = 0; i < prefix; i++)
          if (errors[at + i]) {
            prefix = i;
            message =
              errors[at + i] === 2
                ? "value overflows numeric format"
                : "value out of range: overflow";
            break;
          }
      if (prefix < count) {
        if (prefix > 0) yield* this.#push(held, scratch, at, prefix, n);
        if (this.context.stopped?.()) return;
        throw new NumericOutOfRangeError(message);
      }
    }
    // Fast path for pure ranking/aggregate windows without VALUE gathers, offsets, or lazy
    // defaults: avoids per-partition closures, RowStep, #gathers, and #pushSome generator frames.
    if (this.#directPush) {
      const columns = this.#withPartition([...held], count);
      const outputs = this.#outputs.value;
      for (let f = 0; f < this.spec.functions.length; f++) {
        const call = this.spec.functions[f];
        const output = outputs?.[f];
        if (call === undefined || output === undefined) continue;
        columns.push(this.#resultVector(call, output, scratch, f, at, count));
      }
      try {
        if (this.#packs && count === n && n <= PACKED_PARTITION_ROWS) {
          if (yield* this.#pack(columns, count)) return;
        } else yield* this.#pushPacked();
        yield* this.#deliver(columns, count);
      } finally {
        this.#decimalResults?.releaseBuffers();
      }
      return;
    }
    // Non-volatile offsets evaluate for the whole batch at once; if a value or arena-memory error
    // occurs, deliver any earlier packed rows and fall back to per-row evaluation in order.
    let fallbackRange = false;
    let retirePerRow = false;
    let offsetsComputed = false;
    const hasPlainOffset = this.spec.functions.some(
      (call) => call.offsetValue !== undefined && call.plainOffset === true,
    );
    if (hasPlainOffset) {
      try {
        const batch: Batch = {
          length: count,
          columns: this.#withPartition([...held], count),
          selection: null,
        };
        for (let f = 0; f < this.spec.functions.length; f++) {
          const call = this.spec.functions[f];
          if (call?.offsetValue === undefined || call.plainOffset !== true) continue;
          const targets = scratch.targets[f];
          if (targets === undefined) throw new TypeError("Missing window value targets");
          this.#applyOffsets(call, call.offsetValue(batch), targets, at, 0, count, n);
        }
        offsetsComputed = true;
      } catch (error) {
        if (!expressionDataError(error) && !(error instanceof ExpressionMemoryError)) throw error;
        if (error instanceof ExpressionMemoryError) {
          this.context.retireVarlen?.();
          yield* this.#releasePacked();
          retirePerRow = true;
        } else {
          yield* this.#pushPacked();
        }
        if (this.context.stopped?.()) return;
        fallbackRange = true;
      }
    }
    // Volatile offsets and volatile defaults (or a batch that hit an error) evaluate one row at a
    // time after preceding output is consumed; non-volatile expressions stay batched.
    const splits =
      fallbackRange ||
      this.spec.functions.some(
        (call, f) =>
          ordersOffset(call) ||
          (ordersDefault(call) &&
            scratch.targets[f]?.subarray(at, at + count).includes(DEFAULT_ROW)),
      );
    const alone = (row: number) =>
      fallbackRange ||
      this.spec.functions.some(
        (call, f) =>
          ordersOffset(call) ||
          (ordersDefault(call) && scratch.targets[f]?.[at + row] === DEFAULT_ROW),
      );
    let from = 0;
    while (from < count && !this.context.stopped?.()) {
      let end = splits ? from + 1 : count;
      if (splits && !alone(from)) while (end < count && !alone(end)) end++;
      let gathers: Gather[];
      try {
        gathers = this.#gathers(held, scratch, at, from, end, n, offsetsComputed);
      } catch (error) {
        if (
          fallbackRange ||
          end - from <= 1 ||
          (!expressionDataError(error) && !(error instanceof ExpressionMemoryError))
        )
          throw error;
        const fromMemory = error instanceof ExpressionMemoryError;
        if (fromMemory) {
          this.context.retireVarlen?.();
          yield* this.#releasePacked();
        } else {
          yield* this.#pushPacked();
        }
        if (this.context.stopped?.()) return;
        for (let r = from; r < end && !this.context.stopped?.(); r++) {
          const rowGathers = this.#gathers(held, scratch, at, r, r + 1, n, offsetsComputed);
          yield* this.#pushSome(held, scratch, at, r, r + 1, n, rowGathers, false);
          if (fromMemory) this.context.retireVarlen?.();
        }
        from = end;
        continue;
      }
      from += yield* this.#pushSome(held, scratch, at, from, end, n, gathers, !fallbackRange);
      if (retirePerRow) this.context.retireVarlen?.();
    }
  }

  /**
   * Pushes held rows `from … end` (`first + from …` of the partition) as one batch, or as many of
   * them as there is room for, at least one, and returns how many. The batch's buffers are its
   * held rows, unless they are the first of `held`, and each function's gathered values.
   */
  *#pushSome(
    held: readonly Vector[],
    scratch: Scratch,
    first: number,
    from: number,
    end: number,
    n: number,
    gathers: Gather[],
    allowPack: boolean,
  ): SlicedJob<number> {
    const at = first + from;
    const segment =
      from === 0
        ? null
        : (this.#defaultBatch ??= new ColumnStore(this.spec.types, this.pool, {
            chunkRows: BATCH_ROWS,
            varlenBytes: 4096,
          }));
    const step = new RowStep(this.io, "window", "a row to emit");
    let count: number;
    for (;;) {
      count = step.held ? 1 : end - from;
      segment?.reset(true);
      for (const { values } of gathers) values.reset(true);
      if (segment !== null) count = segment.append(held, null, from, count);
      for (const gather of gathers) if (count > 0) count = gatherSome(gather, from, count);
      if (count > 0) break;
      // Not one row fits. All its values are one step: a second loan would have to wait for the
      // first, which these buffers hold.
      segment?.reset(true);
      for (const { values } of gathers) values.reset(true);
      let bytes = segment === null ? 0 : segment.appendNeed(held, from);
      for (const gather of gathers) bytes += gatherNeed(gather, from);
      yield step.ask(bytes);
    }
    step.end();
    // The buffers filled first may hold rows that a later one had no room for.
    segment?.truncate(count);
    for (const { values } of gathers) values.truncate(count);
    const columns = this.#withPartition([...(segment?.vectors() ?? held)], count);
    for (let f = 0; f < this.spec.functions.length; f++) {
      const call = this.spec.functions[f];
      const output = this.#outputs.value?.[f];
      if (call === undefined || output === undefined) continue;
      if (output.gather === null) {
        columns.push(this.#resultVector(call, output, scratch, f, at, count));
      } else if (this.#directShift[f] && !this.#argsMaterialized) {
        columns.push(this.#directShiftVector(call, output, at, count, n));
      } else {
        columns.push(columnOf(output.gather.vectors(), 0));
      }
    }
    try {
      if (this.#packs && allowPack && count === n && n <= PACKED_PARTITION_ROWS) {
        if (yield* this.#pack(columns, count)) return count;
      } else yield* this.#pushPacked();
      yield* this.#deliver(columns, count);
      return count;
    } finally {
      // Resident NUMERIC reserves one batch of output space, reused by the next push.
      this.#decimalResults?.releaseBuffers();
    }
  }

  /** Writes target row indices for rows `from … end` from an evaluated int4 offset vector. */
  #applyOffsets(
    call: WindowFunctionSpec,
    offset: Vector,
    targets: Int32Array,
    first: number,
    from: number,
    end: number,
    n: number,
  ): void {
    const isLag = call.fn === "lag";
    if (offset.form === "flat") {
      if (offset.data.layout !== "i32") throw new TypeError("Window offset must be int4");
      const values = offset.data.values;
      const bits = offset.validity;
      for (let i = from; i < end; i++) {
        const row = first + i;
        if (bits !== null && ((bits[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
          targets[row] = NULL_ROW;
        } else {
          const amount = values[i] ?? 0;
          const target = isLag ? row - amount : row + amount;
          targets[row] = target >= 0 && target < n ? target : DEFAULT_ROW;
        }
      }
      return;
    }
    if (offset.form === "constant") {
      if (!isValidSlot(offset, 0)) {
        targets.fill(NULL_ROW, first + from, first + end);
        return;
      }
      const flat = offset.value;
      if (flat.data.layout !== "i32") throw new TypeError("Window offset must be int4");
      const amount = flat.data.values[0] ?? 0;
      const delta = isLag ? -amount : amount;
      for (let i = from; i < end; i++) {
        const row = first + i;
        const target = row + delta;
        targets[row] = target >= 0 && target < n ? target : DEFAULT_ROW;
      }
      return;
    }
    const dict = offset.dictionary;
    if (dict.data.layout !== "i32") throw new TypeError("Window offset must be int4");
    const codes = offset.codes;
    const vecBits = offset.validity;
    const dictVals = dict.data.values;
    const dictBits = dict.validity;
    for (let i = from; i < end; i++) {
      const row = first + i;
      if (vecBits !== null && ((vecBits[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
        targets[row] = NULL_ROW;
        continue;
      }
      const slot = codes[i] ?? 0;
      if (dictBits !== null && ((dictBits[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0) {
        targets[row] = NULL_ROW;
      } else {
        const amount = dictVals[slot] ?? 0;
        const target = isLag ? row - amount : row + amount;
        targets[row] = target >= 0 && target < n ? target : DEFAULT_ROW;
      }
    }
  }

  /** What each function that returns a row's value reads for held rows `from … end`. */
  #gathers(
    held: readonly Vector[],
    scratch: Scratch,
    first: number,
    from: number,
    end: number,
    n: number,
    offsetsComputed: boolean,
  ): Gather[] {
    const gathers: Gather[] = [];
    const evaluate = (
      expression: NonNullable<WindowFunctionSpec["defaultValue"]>,
      rows: Uint16Array,
      count: number,
    ) =>
      expression({
        length: end,
        columns: this.#withPartition([...held], end),
        selection: { rows, count },
      });
    for (let f = 0; f < this.spec.functions.length; f++) {
      const call = this.spec.functions[f];
      const output = this.#outputs.value?.[f];
      if (call === undefined || !output?.gather) continue;
      if (this.#directShift[f] && !this.#argsMaterialized) continue;
      const source = this.#sources[f];
      const targets = scratch.targets[f];
      if (source === null || source === undefined || targets === undefined)
        throw new TypeError("Missing window value source");
      // The charged id scratch is the selection's storage first, then holds the gather's ids.
      const { ids } = output;
      const rows = new Uint16Array(ids.buffer, 0, BATCH_ROWS);
      if (call.offsetValue !== undefined && !(offsetsComputed && call.plainOffset === true)) {
        rows[0] = from;
        const offset = evaluate(call.offsetValue, rows, 1);
        this.#applyOffsets(call, offset, targets, first, from, from + 1, n);
      }
      let fallback: Vector | null = null;
      if (call.defaultValue !== undefined) {
        let selected = 0;
        for (let i = from; i < end; i++)
          if (targets[first + i] === DEFAULT_ROW) rows[selected++] = i;
        if (selected > 0)
          fallback =
            from === 0 && selected === end
              ? call.defaultValue({
                  length: end,
                  columns: this.#withPartition([...held], end),
                  selection: null,
                })
              : evaluate(call.defaultValue, rows, selected);
      }
      for (let i = from; i < end; i++) {
        const target = targets[first + i] ?? NULL_ROW;
        ids[i - from] = target === NULL_ROW ? n : target === DEFAULT_ROW ? n + 1 : target;
      }
      gathers.push({ values: output.gather, source, ids, fallback, fallbackId: n + 1 });
    }
    return gathers;
  }

  /** Direct resident LAG/LEAD shift for fixed-width i32/f64/f32 reading straight from `#held`. */
  #directShiftVector(
    call: WindowFunctionSpec,
    output: Output,
    at: number,
    count: number,
    n: number,
  ): FlatVector {
    const argCol = call.arg;
    if (argCol === null) throw new TypeError("Missing direct shift argument");
    const isLag = call.fn === "lag";
    const offset = typeof call.amount === "number" ? call.amount : 1;
    const store = this.#held;
    const type = call.type;
    const layout: "i32" | "f64" | "f32" =
      type.kind === "float64" ? "f64" : type.kind === "float32" ? "f32" : "i32";
    const dst = layout === "i32" ? output.i32 : layout === "f64" ? output.f64 : output.f32;
    let fbValid = false;
    let fbValue = 0;
    if (call.fallback !== null && call.fallback !== undefined && isValidSlot(call.fallback, 0)) {
      const [flat, slot] = slotOf(call.fallback, 0);
      fbValid = true;
      fbValue =
        (flat.data as { values: Int32Array | Float64Array | Float32Array }).values[slot] ?? 0;
    }
    // Ultra-fast single-chunk offset=1 path with non-null source and NULL fallback (e.g. win_lag_lead).
    // Only valid when the entire partition is emitted in one batch (`count === n`); split batches
    // (sibling dynamic default or error prefix) must fall through to read `target < n` from `#held`.
    if (store.chunkCount === 1 && at === 0 && count === n && offset === 1 && !fbValid) {
      const srcVec = store.chunk(argCol, 0);
      if (srcVec.validity === null) {
        const srcVals = (srcVec.data as { values: Int32Array | Float64Array | Float32Array })
          .values;
        const words = (count + 31) >>> 5;
        output.validity.fill(0xffff_ffff, 0, words);
        if (isLag) {
          dst[0] = 0;
          if (count > 1) dst.set(srcVals.subarray(0, count - 1), 1);
          output.validity[0] = 0xffff_fffe;
        } else {
          if (count > 1) dst.set(srcVals.subarray(1, count), 0);
          dst[count - 1] = 0;
          const last = count - 1;
          output.validity[last >>> 5] = (output.validity[last >>> 5] ?? 0) & ~(1 << (last & 31));
        }
        return layout === "i32"
          ? {
              form: "flat",
              type,
              length: count,
              validity: output.validity,
              data: { layout: "i32", values: output.i32 },
            }
          : layout === "f64"
            ? {
                form: "flat",
                type,
                length: count,
                validity: output.validity,
                data: { layout: "f64", values: output.f64 },
              }
            : {
                form: "flat",
                type,
                length: count,
                validity: output.validity,
                data: { layout: "f32", values: output.f32 },
              };
      }
    }
    const chunkRows = store.chunkRows;
    const words = (count + 31) >>> 5;
    output.validity.fill(0, 0, words);
    let allValid = true;
    const delta = isLag ? -offset : offset;
    let cachedChunk = -1;
    let srcVals: Int32Array | Float64Array | Float32Array | null = null;
    let srcBits: Uint32Array | null = null;
    for (let i = 0; i < count; i++) {
      const target = at + i + delta;
      if (target < 0 || target >= n) {
        if (fbValid) {
          dst[i] = fbValue;
          output.validity[i >>> 5] = (output.validity[i >>> 5] ?? 0) | (1 << (i & 31));
        } else {
          dst[i] = 0;
          allValid = false;
        }
        continue;
      }
      const chunkIdx = Math.floor(target / chunkRows);
      if (chunkIdx !== cachedChunk) {
        cachedChunk = chunkIdx;
        const vec = store.chunk(argCol, chunkIdx);
        srcVals = (vec.data as { values: Int32Array | Float64Array | Float32Array }).values;
        srcBits = vec.validity;
      }
      const slot = target - chunkIdx * chunkRows;
      if (srcBits !== null && ((srcBits[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0) {
        dst[i] = 0;
        allValid = false;
      } else {
        dst[i] = srcVals?.[slot] ?? 0;
        output.validity[i >>> 5] = (output.validity[i >>> 5] ?? 0) | (1 << (i & 31));
      }
    }
    const validity = allValid ? null : output.validity;
    return layout === "i32"
      ? { form: "flat", type, length: count, validity, data: { layout: "i32", values: output.i32 } }
      : layout === "f64"
        ? {
            form: "flat",
            type,
            length: count,
            validity,
            data: { layout: "f64", values: output.f64 },
          }
        : {
            form: "flat",
            type,
            length: count,
            validity,
            data: { layout: "f32", values: output.f32 },
          };
  }

  /** A numeric function's results for rows `at … at + count` as a vector of its type. */
  #resultVector(
    call: WindowFunctionSpec,
    output: Output,
    scratch: Scratch,
    f: number,
    at: number,
    count: number,
  ): FlatVector {
    const owner = this.#decimalResults;
    const decimal = owner?.value?.[f];
    if (owner !== null && decimal !== undefined)
      return decimalWindowVector(owner, call.type, decimal, count, at);
    return this.#vectorOf(
      call,
      output,
      scratch.resultValues[f] ?? new Float64Array(0),
      scratch.resultValid[f] ?? new Uint8Array(0),
      scratch.big[f] ?? null,
      at,
      count,
      scratch.resultAllValid[f] === true,
      call.fn === "avg" && this.#exact(call) ? (scratch.targets[f] ?? null) : null,
      this.#scaleOf(call.arg) ?? 0,
    );
  }

  /** Results `at … at + count` of `values` / `valid` / `big` as a vector of the call's type. */
  #vectorOf(
    call: WindowFunctionSpec,
    output: Output,
    values: Float64Array,
    valid: Uint8Array,
    big: bigint[] | null,
    at: number,
    count: number,
    knownAllValid = false,
    divisors: Int32Array | Float64Array | null = null,
    /** The scale of a NUMERIC result, whose coefficient or sum `values` holds. */
    scale = 0,
  ): FlatVector {
    let validity: Uint32Array | null;
    if (knownAllValid) {
      validity = null;
    } else {
      let allValid = true;
      output.validity.fill(0, 0, (count + 31) >>> 5);
      for (let i = 0; i < count; i++)
        if (valid[at + i] === 1)
          output.validity[i >>> 5] = (output.validity[i >>> 5] ?? 0) | (1 << (i & 31));
        else allValid = false;
      validity = allValid ? null : output.validity;
    }
    const type = call.type;
    switch (type.kind) {
      case "int32":
      case "date":
        for (let i = 0; i < count; i++) output.i32[i] = values[at + i] ?? 0;
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "i32", values: output.i32 },
        };
      case "float32":
        for (let i = 0; i < count; i++) output.f32[i] = values[at + i] ?? 0;
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "f32", values: output.f32 },
        };
      case "float64":
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "f64", values: values.subarray(at, at + count) },
        };
      case "int64":
      case "timestamp":
      case "time": {
        if (big === null)
          return {
            form: "flat",
            type,
            length: count,
            validity,
            data: {
              layout: "int64",
              values: { repr: "safe", values: values.subarray(at, at + count) },
            },
          };
        for (let i = 0; i < count; i++) output.big[i] = big[at + i] ?? 0n;
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "int64", values: { repr: "int64", values: output.big } },
        };
      }
      case "decimal": {
        if (divisors !== null && scale > 0)
          return decimalAverages(
            type,
            values,
            scale,
            divisors,
            valid,
            validity,
            at,
            count,
            output.limbs.subarray(0, 4 * count),
            new Uint16Array(output.f32.buffer, 0, count),
          );
        if (divisors !== null) {
          return integerAverages(
            type,
            values,
            big === null ? null : (row) => big[row] ?? 0n,
            divisors,
            valid,
            validity,
            at,
            count,
            output.limbs.subarray(0, 4 * count),
            new Uint16Array(output.f32.buffer, 0, count),
          );
        }
        // An exact sum or extreme: doubles while safe, else int64, else 128-bit limbs.
        let wide = false;
        let beyond64 = false;
        if (big !== null)
          for (let i = 0; i < count; i++) {
            const v = big[at + i] ?? 0n;
            if (v > 9007199254740991n || v < -9007199254740991n) wide = true;
            if (v > 9223372036854775807n || v < -9223372036854775808n) beyond64 = true;
          }
        const coefficients = !wide
          ? {
              repr: "safe" as const,
              values:
                big === null
                  ? values.slice(at, at + count)
                  : Float64Array.from({ length: count }, (_, i) => Number(big[at + i] ?? 0n)),
            }
          : !beyond64
            ? {
                repr: "int64" as const,
                values: BigInt64Array.from({ length: count }, (_, i) => big?.[at + i] ?? 0n),
              }
            : (() => {
                const limbs = new Uint32Array(count * 4);
                for (let i = 0; i < count; i++) setInt128(limbs, i, big?.[at + i] ?? 0n);
                return { repr: "int128" as const, limbs };
              })();
        return {
          form: "flat",
          type,
          length: count,
          validity,
          data: { layout: "decimal", scale, scales: null, coefficients, specials: null },
        };
      }
      default:
        throw new TypeError(`Window results of type ${type.kind} are not supported`);
    }
  }

  /** Empties the partition (held rows, run, arguments, sources) and repays a loan. */
  *#reset(): SlicedJob<void> {
    this.#dropDecimalResults();
    this.#dropWideResults();
    // Multi-chunk stores: truncate frees every chunk; single-chunk stores reuse chunk 0 across
    // partitions when no loan needs repayment. The held chunks were lent as the input columns.
    emptyWideChunks(this.#held);
    const reuse = this.#loan === null;
    if (reuse && this.#held.chunkCount === 1) this.#held.reset(true);
    else this.#held.truncate(0);
    if (this.#args.rows > 0) {
      if (reuse && this.#args.chunkCount === 1) this.#args.reset(true);
      else this.#args.truncate(0);
    }
    for (const source of this.#sources) {
      if (source !== null && source.rows > 0) {
        if (reuse && source.chunkCount === 1) source.reset(true);
        else source.truncate(0);
      }
    }
    this.#argsMaterialized = false;
    const run = this.#run;
    this.#run = null;
    this.#rows = 0;
    this.#streaming = false;
    this.#staged?.close();
    this.#staged = null;
    if (run !== null) yield this.files.release(run);
    this.profile.peakHeldBytes = Math.max(this.profile.peakHeldBytes, this.charge.peak);
    if (this.#loan !== null) {
      // The loan may back the packed output, the scratch and the peer flags: they go first.
      yield* this.#releasePacked();
      this.#dropScratch();
      this.charge.keep(this.#room);
      this.#loan.repay();
      this.#loan = null;
    }
  }

  #dropDecimalResults(): void {
    this.#decimalResults?.release();
    this.#decimalResults = null;
  }

  #dropWideResults(): void {
    this.#wideResults?.value?.fill(null);
    this.#wideResults?.release();
    this.#wideResults = null;
  }

  /** Frees the partition scratch and the peer flags (grown again by the next partition). */
  #dropScratch(): void {
    this.#scratch?.release();
    this.#scratch = null;
    this.#dropPeerFlags();
  }

  #dropPeerFlags(): void {
    this.#newGroup?.release();
    this.#newGroup = null;
  }

  // --- lifecycle -------------------------------------------------------------------------

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.profile.peakHeldBytes = Math.max(this.profile.peakHeldBytes, this.charge.peak);
    // Lent as batch columns: the held rows, value functions' gathers and default segments.
    emptyWideChunks(this.#held);
    this.#held.close();
    this.#args.close();
    for (const source of this.#sources) source?.close();
    for (const output of this.#outputs.value ?? []) {
      if (output.gather !== null) emptyWideChunks(output.gather);
      output.gather?.close();
    }
    this.#outputs.release();
    this.#block?.close();
    this.#block = null;
    this.#closePacked();
    this.#partitionStore?.close();
    this.#partitionStore = null;
    this.#partitionValue = null;
    this.#lastVectors.length = 0;
    this.#last.close();
    this.#staged?.close();
    this.#staged = null;
    this.#decimalFrame?.close();
    this.#decimalFrame = null;
    this.#emitPage?.release();
    this.#emitPage = null;
    this.#dropDecimalResults();
    this.#run?.closeRowIndex();
    this.#dropWideResults();
    this.#dropScratch();
    this.#changes.release();
    if (this.#defaultBatch !== null) emptyWideChunks(this.#defaultBatch);
    this.#defaultBatch?.close();
    this.#defaultBatch = null;
    this.pages.close();
    this.pool.close();
    this.charge.keep(0);
    // Last: the pool, or the room this window keeps, may be what the loan backs by now.
    this.#loan?.repay();
    this.#loan = null;
    this.profile.spilledBytes = this.files.written;
    this.#closing = this.files.closeAll().finally(() => {
      this.grant.close();
    });
    this.#closing.catch(() => undefined);
  }

  get closed(): Promise<void> {
    return this.#draining ?? this.#closing ?? Promise.resolve();
  }

  abort(reason: unknown, afterWork?: () => void): void {
    if (this.#aborted === undefined) this.#aborted = reason ?? new Error("Aborted");
    this.#abortCleanup ??= afterWork;
    if (this.#draining !== null) return;
    const close = () => {
      const cleanup = this.#abortCleanup;
      this.#abortCleanup = undefined;
      cleanup?.();
      this.close();
    };
    if (this.#running || this.#active !== null) {
      // Read #active in the next microtask, including when abort reentered the first step.
      this.#draining = Promise.resolve().then(async () => {
        await this.#active?.catch(() => undefined);
        close();
        await this.#closing;
      });
      void this.#draining.catch(() => undefined);
    } else close();
  }
}

/** The partition scratch: peers, frame bounds and per-function / per-argument arrays. */
class Scratch {
  readonly peers: Peers;
  readonly starts: Int32Array;
  readonly ends: Int32Array;
  readonly resultValues: Float64Array[];
  readonly resultValid: Uint8Array[];
  readonly resultErrors: Uint8Array[];
  readonly targets: Int32Array[];
  readonly argValues: Float64Array[];
  readonly argValid: Uint8Array[];
  readonly amountValues: Float64Array[];
  readonly amountValid: Uint8Array[];
  /** Exact results past 2^53 (bigints, charged with the scratch's per-row allowance). */
  readonly big: Array<bigint[] | null>;
  /** The aggregate kernels' prefix arrays (capacity + 1; the 12-byte per-row allowance). */
  readonly counts: Int32Array;
  readonly prefix: Float64Array;
  readonly resultAllValid: boolean[];
  hasErrors = false;

  static bytes(capacity: number, functions: number, args: number): number {
    // Peers (5 × 4), bounds (2 × 4), per function 23 (results, errors, targets, a constant amount), per
    // argument 9, and an allowance for the kernels' prefix arrays (12 per row).
    return capacity * (20 + 8 + 23 * functions + 9 * args + 12) + 12;
  }

  constructor(
    readonly capacity: number,
    functions: number,
    args: number,
  ) {
    this.peers = {
      n: 0,
      start: new Int32Array(capacity),
      end: new Int32Array(capacity),
      group: new Int32Array(capacity),
      groupStart: new Int32Array(capacity),
      groupEnd: new Int32Array(capacity),
      groups: 0,
    };
    this.starts = new Int32Array(capacity);
    this.ends = new Int32Array(capacity);
    this.resultValues = Array.from({ length: functions }, () => new Float64Array(capacity));
    this.resultValid = Array.from({ length: functions }, () => new Uint8Array(capacity));
    this.resultErrors = Array.from({ length: functions }, () => new Uint8Array(capacity));
    this.targets = Array.from({ length: functions }, () => new Int32Array(capacity));
    this.argValues = Array.from({ length: args }, () => new Float64Array(capacity));
    this.argValid = Array.from({ length: args }, () => new Uint8Array(capacity));
    this.amountValues = Array.from({ length: functions }, () => new Float64Array(capacity));
    this.amountValid = Array.from({ length: functions }, () => new Uint8Array(capacity));
    this.big = Array.from({ length: functions }, () => null);
    this.counts = new Int32Array(capacity + 1);
    this.prefix = new Float64Array(capacity + 1);
    this.resultAllValid = Array.from({ length: functions }, () => false);
  }
}

/** The values one function returns for a batch of rows, gathered from its argument by row id. */
interface Gather {
  readonly values: ColumnStore;
  readonly source: ColumnStore;
  /** For each row of the batch, the source row it returns. */
  readonly ids: Int32Array;
  /** The defaults, by held row, of the rows whose id is `fallbackId`. */
  readonly fallback: Vector | null;
  readonly fallbackId: number;
}

const FIRST_COLUMN: readonly number[] = [0];

/** Gathers the values of the batch's first `count` rows, or of as many as there is room for. */
function gatherSome(gather: Gather, from: number, count: number): number {
  const { values, source, ids, fallback, fallbackId } = gather;
  if (fallback === null) return values.appendFrom(source, FIRST_COLUMN, ids, 0, count);
  let done = 0;
  while (done < count) {
    const defaults = ids[done] === fallbackId;
    let end = done + 1;
    while (end < count && (ids[end] === fallbackId) === defaults) end++;
    const added = defaults
      ? values.append([fallback], null, from + done, end - done)
      : values.appendFrom(source, FIRST_COLUMN, ids, done, end - done);
    done += added;
    if (done < end) break;
  }
  return done;
}

/** Bytes the value of the batch's first row takes in an emptied store. */
function gatherNeed({ values, source, ids, fallback, fallbackId }: Gather, from: number): number {
  return fallback !== null && ids[0] === fallbackId
    ? values.appendNeed([fallback], from)
    : values.appendFromNeed(source, FIRST_COLUMN, ids[0] ?? 0);
}

function columnOf<T>(columns: readonly T[], c: number): T {
  const column = columns[c];
  if (column === undefined) throw new RangeError(`No column ${String(c)}`);
  return column;
}
