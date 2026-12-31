import {
  compileFastInitPlan,
  compileFastPoint,
  tryFastInitPlanSync,
  tryFastPoint,
} from "./fast-point.js";
import { resultFrameMetadataBytes } from "./result-sink.js";
import { MODIFY_TARGET_SET_BYTES, targetSetRoom, tracksTargets } from "./modify-target-set.js";
import { BatchInputSource, batchInputMinimumBytes, checkInputTypes } from "./batch-input.js";
import { NativeTargetGuard } from "./native-target-guard.js";
import { statementRuleReach } from "./statement-reach.js";
import {
  cursorMinimum,
  runIndexAccess,
  lookupSegments,
  type IndexRel,
  indexTuples,
  indexMetadata,
  indexFetchTarget,
  INDEX_KEY_FIXED_SLACK,
} from "./index-access.js";
import {
  UpsertWriter,
  UpsertExpressions,
  upsertTypes,
  upsertMetadata,
  upsertWorkspace,
} from "./modify-upsert.js";
import { MergeWriter, MergeExpressions, mergeMetadata, mergeWorkspace } from "./modify-merge.js";
import { rowHooksFor } from "./row-hooks.js";
import { clearTable, runTruncate } from "./modify-truncate.js";
import {
  ReturningWriter,
  returningShape,
  returningMetadata,
  MODIFY_ROWS,
} from "./modify-returning.js";
import {
  directModifyHandoff,
  MODIFY_SPOOL_BATCH_BYTES,
  MODIFY_SPOOL_RETURN_BATCH_BYTES,
  ModifySpool,
  modifySpoolBytes,
} from "./modify-spool.js";
import { Charge, Pool } from "./spill-pool.js";
import { FtsPlan, configurePlanFtsArena } from "./fts-plan.js";
import {
  columnInputBytes,
  expressionInputBytes,
  projectedInputBytes,
  sourceValueBytes,
  type InputSizes,
} from "./input-size-plan.js";
import {
  chooseExpansion,
  expansionDeliveredBytes,
  expansionMinimumBytes,
  expansionProgressBytes,
  expansionQuickBytes,
  expansionReserve,
  expansionStepBytes,
  expansionTightens,
  tightenExpansion,
  makesValues,
  widensValues,
  expansionSites,
  sitesUnderAggregates,
  type ExpansionReserve,
} from "./expansion.js";
import {
  captureTableStamps,
  hasPlanSizingObserver,
  isPlanSizingCacheEnabled,
  matchTableStamps,
  notifyPlanSizingObserver,
  putBoundedSizingEntry,
  type SizingSpace,
  type TableStamp,
} from "./plan-sizing-cache.js";
import { KeyLayout } from "./join-keys.js";
import { byteArrayGroupKey } from "./agg/json-array-key.js";
import {
  jsonGroupConsumer,
  jsonStructuralSort,
  singleGroupInput,
  type JsonStructuralSort,
} from "./json-group-size-plan.js";
import { canonicalJsonText } from "./json-canonical-plan.js";
import {
  JsonAggregateOperator,
  jsonAggregateMinimum,
  jsonAggregateLoans,
  isJsonAggregate,
} from "./agg/json.js";
import {
  childrenOf,
  Recursion,
  recursesOverWideValues,
  recursiveStep,
  relay,
  type RecursiveStep,
} from "./recursive.js";
import { RowSet } from "./row-set.js";
import { WorkQueue, workLayout } from "./work-queue.js";
import {
  canDirectJoinLookup,
  canDirectUniqueJoin,
  DirectJoinLookup,
  DirectUniqueJoin,
  findDirectJoinIndex,
  JoinLookup,
  lookupMinimumBytes,
  lookupScan,
  lookupSide,
  recursionLookupLimits,
} from "./join-lookup.js";
import type { JoinCheckpoint } from "./join-checkpoint.js";
import type { WindowCheckpoint } from "./window-checkpoint.js";
import { SeriesOperator } from "./series.js";
import { JsonRowsOperator, jsonRowsDemand } from "./json-rows.js";
import { rankingBounds, resolveRankingBound, type RankingBound } from "./window-topk-plan.js";
import { Slice, runSliced, type SlicedJob } from "./slices.js";
/** Immutable pipeline recipes; every execution instantiates its own operators and kernels. */
import type { MaybePromise } from "../access/key-index.js";
import { columnsRead } from "../ir/columns-read.js";
import { VOLATILE_OR_SEQUENCE_FUNCTIONS } from "../ir/functions.js";
import type {
  Bound,
  IndexBound,
  OrderedPage,
  PhysicalPlan,
  Rel,
  ScalarExpr,
  SortKey,
  WindowFrameBound,
} from "../ir/ir.js";
import { FEW_LOOKUP_KEYS, LOOKUP_BATCH_ROWS } from "../ir/costs.js";
import { ResultSink, resultRowStepBytes } from "./result-sink.js";
import { aggregateProgressLayout, simpleAggregateType } from "./agg/parameter-copies.js";
import { packAggregateInputs } from "./agg/input-layout.js";
import { aggregateSetOperations } from "./set-operations.js";
import { outputCopyLayout, checkpointDeliveryCopies } from "./output-copies.js";
import {
  ExceptOperator,
  exceptKeyLayout,
  exceptMinimumBytes,
  type ExceptCheckpoint,
} from "./except.js";
import { UnionAllOperator, unionAllMinimumBytes, type UnionAllCheckpoint } from "./set.js";
import {
  readValue,
  boundSource,
  boundSpan,
  LEAST_INTERVAL_BYTES,
  trackSizing,
  type ReadSource,
  type ReadBound,
  NO_ALLOCATION,
  readsEveryColumn,
} from "../page/read-bounds.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { deterministicAdmissionError } from "../memory-values.js";
import {
  batchTargetFor,
  MemoryAdmissionError,
  type Grant,
  type MemoryGovernor,
} from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import {
  RowExpressionHost,
  KeyStepCharge,
  StepCharge,
  allocatableFree,
  ensureRowExpressionHost,
  grantGrow,
} from "./row-expr-host.js";
import { jsonLiteralBytes, jsonInputsBounded, phaseRetainingParents } from "./json-plan.js";
import { JsonExpressions } from "./json-expressions.js";
import {
  JsonPhaseOperator,
  closeJsonPhase,
  JSON_PHASE_IO,
  JSON_PHASE_FIXED,
  type JsonPhase,
} from "./json-phase.js";
import {
  jsonExpression,
  expandingJsonExpression,
  nativeTextExpression,
  runsInFrame,
  slicedJsonInspect,
} from "../ir/json-expression.js";
import { operandsOf } from "../ir/operands.js";
import type { ByteCharge } from "../vector/varlen.js";
import { layoutOf, samePhysicalType, type PhysicalType } from "../types.js";
import {
  BATCH_ROWS,
  dataBytes,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { int64At } from "../vector/int64.js";
import {
  HybridAggregateOperator,
  chargeFixedPass,
  closeHybridPhase,
  type HybridPhase,
  HYBRID_IO_BYTES,
  LEAST_HYBRID_IO_BYTES,
} from "./agg/hybrid.js";
import { RestoredAggregateOperator, restoredMinimum, restoredLoans } from "./agg/restored.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import { scratchBytes } from "../page/select.js";
import { acquirePhasePool } from "./phase-pool.js";
import { AggregateOperator, type AggregateOptions } from "./agg/aggregate.js";
import {
  directDomainPays,
  DomainCountSumOperator,
  supportsDomainCountSum,
} from "./agg/domain-count-sum.js";
import { groupTopNShape, type GroupTopNSpec } from "./agg/group-top-n.js";
import {
  ExternalAggregateOperator,
  externalAggregateMinimum,
  externalAggregateLoans,
} from "./agg/external.js";
import { scalarHashMinimum, dictionaryHashShape, dictionaryHashMinimum } from "./agg/hash-bound.js";
import { externalCallArguments } from "./agg/external-call.js";
import { probeDictionaryGroups } from "./agg/dictionary-probe.js";
import { starDictionaryShape, type StarDictionaryShape } from "./star-shape.js";
import {
  starBound,
  starParameterFootprint,
  starPrimaryKeys,
  starPredicate,
  terminalStar,
  type StarBound,
} from "./star-bound.js";
import { StarDictionaryBooks } from "./star-dictionary.js";
import { starColumns } from "./star-pipeline.js";
import type { PartitionBounds } from "./agg/partition-probe.js";
import {
  PercentileOperator,
  supportsPercentile,
  percentileMinimum,
  type PercentileBound,
} from "./agg/percentile.js";
import {
  isOrderedSet,
  orderedSetArguments,
  orderedSetMinimumBytes,
  OrderedSetOperator,
} from "./agg/ordered-set.js";
import { ExecutionError, UnsupportedPlanError } from "./errors.js";
import { stackDepthError } from "../planning-error.js";
import {
  conjuncts,
  FilterOperator,
  ProjectOperator,
  PageProjectOperator,
  TransferHold,
} from "./filter.js";
import {
  HashJoin,
  hashJoinMinimumBytes,
  validateHashJoinSpec,
  type HashJoinSpec,
  type VectorPredicate,
} from "./join.js";
import { joinEitherOf } from "./join-either.js";
import { joinRangeOf } from "./join-range.js";
import {
  compileExpr,
  DeferredInitPlanError,
  PendingSequenceError,
  type CompileContext,
  type CallResolver,
} from "./kernels/compile.js";
import { bindCall } from "./kernels/bindings.js";
import {
  ExpressionMemoryError,
  OutputArena,
  isValidSlot,
  slotOf,
  type Compiled,
} from "./kernels/vectors.js";
import { releaseIdle, ReservedGrant, returnIdleOnReclaim } from "./admission.js";
import { growRequiredStep } from "./required-step.js";
import { LimitOperator } from "./limit.js";
import { numbersRows, RowOrdinalOperator, type RowCounter } from "./row-ordinal.js";
import { nullParameter, integerParameterBytes } from "./parameters.js";
import {
  bindKeySlots,
  fillKeySlots,
  KeySlotTap,
  keySetsOf,
  keySlotBytes,
  type KeySlotSource,
} from "./key-slots.js";
import { rowsBudget, runCtePlan } from "./cte-rows.js";
import { runPageAttempt } from "./page-attempt.js";
import { drive, isPromise, type BatchSource, type Operator, type PushResult } from "./pipeline.js";
import type { ScanPageConsumer } from "./page-consumer.js";
import { hasResidualFilter } from "./pushdown.js";
import {
  QueryRuntime,
  runInitPlan,
  throwExpressionAdmissionError,
  type Program,
  type ExpressionEnvelope,
  type OperatorIdentity,
  type OperatorInputs,
} from "./run.js";
import { operatorInputs, operatorsOver } from "./operator-inputs.js";
import { lateSortShape, type LateSortShape } from "./late-sort.js";
import { collectTopNConstProbes } from "../ir/can-raise.js";
import { pagedTable, pageLocators } from "./ordered-page.js";
import { LateFetchOperator, ORDINAL_TYPE } from "./late-fetch.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory/governor.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
import { sortMode } from "./sort-keys.js";
import { sortRowProgressBytes } from "./sort-progress.js";
import type { SortColumn } from "./sort-keys.js";
import {
  windowInputLayout,
  inputBindings,
  remapWindowFunction,
  literalWindowAmount,
} from "./window-input.js";
import {
  TableScan,
  EncodedTableScan,
  memoryScanBufferBytes,
  columnsOf,
  scanScratchBytes,
  type ScanTopNHint,
} from "./table-scan.js";
import {
  orderedSort,
  distinctColumns,
  repeatColumns,
  indexMinimums,
  indexReadTarget,
  admittedIndexMinimums,
  planIndexRange,
  legacyCursorMinimum,
  runIndexOrder,
  windowSegments,
  type IndexShape,
  type AdmittedIndexRead,
  type WindowSegments,
} from "./key-order.js";
import { holdsAcrossAdmission, PreparationGovernor } from "./preparation.js";
import { Turns } from "./turns.js";
import {
  WindowOperator,
  windowMinimumBytes,
  windowRetainingMinimumBytes,
  validateWindowSpec,
  type WindowFunctionSpec,
} from "./window.js";
import type { FrameBound } from "./window-frames.js";
import { intervalSign, temporalKey } from "./window-interval.js";

import { windowSuppliesOrder } from "./window-order.js";

/** Joins keep their full buffers while the plan's minimum is at most the room divided by this. */
const FULL_JOIN_SHARE = 16;

/** The most bytes a number of `type` takes as a decimal; null: its type sets no limit. */
function declaredDecimalBytes(type: PhysicalType): number | null {
  if (type.kind === "int32" || type.kind === "int64") return 32;
  return type.kind === "decimal" && type.precision !== null ? 16 + type.precision : null;
}

/** Whether `expr` can allocate variable-width intermediate/output buffers at runtime. */
function variableWidthExpr(expr: ScalarExpr): boolean {
  const computed = expr.op !== "column" && expr.op !== "literal" && expr.op !== "param";
  return (
    runsInFrame(expr) ||
    (computed && layoutOf(expr.type) === "varlen") ||
    operandsOf(expr).some(variableWidthExpr)
  );
}

/**
 * A value of variable width in the target of a small table, whose real widths take a read to know.
 * Most are far narrower. Wider ones split the at most `BATCH_ROWS` rows of the table into more
 * batches, down to a row in each, which costs less than a reservation for wide rows in every plan
 * over small tables. A row wider than the whole target has its room from the read bound
 * (`ReadSource.fullTarget`), not from here.
 */
const ROOMY_VALUE_BYTES = 512;
/** What a small table's scan may hold of `rows` rows: a batch of them all, and beside it each
 * column's page decoder (a lane of floats, the rows compared after decoding, a dictionary's
 * matches). */
function smallTableBytes(rows: number, input: readonly PhysicalType[]): number {
  const decoder = 8 * rows + scratchBytes(rows) + ((rows + 31) >>> 5) * 4;
  return input.reduce(
    (sum, type) =>
      sum + decoder + rows * (layoutOf(type) === "varlen" ? ROOMY_VALUE_BYTES : dataBytes(type, 1)),
    4096,
  );
}
/** The smallest target of a scan whose plan has no room for the usual one. */
const LEAST_BATCH_BYTES = 32 * 1024;
/** The target of a table's scan whose batches are `smaller` times smaller than the usual ones. */
function tableTarget(
  runtime: QueryRuntime,
  tableId: number,
  input: readonly PhysicalType[],
  smaller: number,
): number {
  const usual = batchTargetFor(runtime.sizingBytes, 4),
    stored = runtime.storedRows(tableId),
    target =
      smaller > 1
        ? Math.min(usual, Math.max(LEAST_BATCH_BYTES, Math.floor(usual / smaller)))
        : usual;
  return stored !== null && stored < BATCH_ROWS
    ? Math.min(target, smallTableBytes(stored, input))
    : target;
}
/** What the filter of a scan decodes a stored group's pages into, for each column that it reads.
 * It is held until the group ends (`ChunkReader.select`). */
const filterDecoderBytes = (columns: number, groupRows: number): number =>
  groupRows === 0
    ? 0
    : columns * (scratchBytes(Math.min(4096, groupRows)) + 4 * Math.ceil(groupRows / 32));
/** Retained rows choose a real byte target, not an asserted value-width bound. That target is an
 * estimate and may split a batch in two, so a source kept without need (`fullBatches`) reads its
 * ordinary batches. Any other table takes no more than the rows it holds need: a scan of a few
 * rows needs no whole batch. */
function sourceTarget(
  runtime: QueryRuntime,
  tableId: number,
  input: readonly PhysicalType[],
): number {
  const rows = runtime.residentSourceRows(tableId),
    cap = runtime.sizingBytes,
    target = tableTarget(runtime, tableId, input, runtime.smallerBatches);
  return rows === null || runtime.fullBatches
    ? target
    : Math.min(target, indexReadTarget(input, cap, rows));
}
type Stop = () => boolean;
/** `context` for a stage whose rows go to a consumer that is done once any of `stops` is. */
const untilStopped = (context: CompileContext, stops: readonly Stop[]): CompileContext =>
  stops.length === 0 ? context : { ...context, stopped: () => stops.some((stop) => stop()) };
type Recipe = (
  runtime: QueryRuntime,
  sink: Operator,
  stops: readonly Stop[],
  rowsNeeded?: () => number,
) => MaybePromise<void>;
/** `retire` closes the operator's buffers and grant before its pipeline ends. */
type Setup<T> = (context: CompileContext, grant: Grant, retire: () => void) => T;
const EMPTY: Batch = { length: 1, columns: [], selection: null };
const DISCARD: Operator = {
  push: (_batch, transfer) => {
    transfer?.release();
    return "ready";
  },
  ready: () => Promise.resolve(),
  finish: () => undefined,
  abort: () => undefined,
};

function then<T, U>(value: MaybePromise<T>, next: (value: T) => MaybePromise<U>): MaybePromise<U> {
  return isPromise(value) ? value.then(next) : next(value);
}

function at<T>(values: readonly T[], index: number): T {
  const value = values[index];
  if (value === undefined) throw new TypeError("IR column or argument is out of range");
  return value;
}
function types(rel: Rel): readonly PhysicalType[] {
  return rel.output.map((column) => column.type);
}
function columns(input: readonly PhysicalType[]): ScalarExpr[] {
  return input.map((type, index) => ({ op: "column", index, type }));
}

/** Never stamp the worker task clock here: construction can run in the middle of a task. */
class Resources {
  readonly arena: OutputArena;
  #closed = false;
  #closing: Promise<void> | undefined;
  readonly #releaseClose: (() => void) | undefined;
  readonly operators: Array<{ readonly closed: MaybePromise<void> }> = [];
  constructor(
    readonly grant: Grant,
    capacity: number,
  ) {
    // Native breaker's close must not retire still-borrowed compiler buffers.
    this.#releaseClose = grant instanceof ReservedGrant ? grant.holdClose() : undefined;
    this.arena = new OutputArena(
      {
        get allocated() {
          return grant.allocated;
        },
        allocate: (bytes) => grant.allocate(bytes),
        free: (bytes) => {
          if (grant.held !== 0) grant.free(bytes);
        },
      },
      capacity,
    );
  }
  close(): MaybePromise<void> {
    if (this.#closed) return this.#closing;
    this.#closed = true;
    const waiting: Array<Promise<void>> = [];
    for (const operator of this.operators) {
      const closed = operator.closed;
      if (isPromise(closed)) waiting.push(closed);
    }
    this.operators.length = 0;
    const release = () => {
      try {
        this.arena.close();
      } finally {
        this.#releaseClose?.();
        this.grant.close();
      }
    };
    // Inactive helpers stay synchronous. A cancelled driver may leave a helper at a
    // task yield: its input borrow must finish BEFORE this arena/grant is retired.
    if (waiting.length) return (this.#closing = Promise.allSettled(waiting).then(release));
    release();
  }
}

interface ArrayQuantifiedCacheSpec {
  readonly literalBytes: number;
  readonly paramSlots: readonly number[];
}

/** Collects constant/parameter `array_any`/`array_all` lookup cache requirements from an expression tree. */
function arrayQuantifiedCacheSpec(
  expr: ScalarExpr | ReadonlyArray<ScalarExpr | null | undefined> | null | undefined,
): ArrayQuantifiedCacheSpec {
  if (expr === null || expr === undefined) return { literalBytes: 0, paramSlots: [] };
  let literalBytes = 0;
  const paramSlots: number[] = [];
  const visit = (node: unknown): void => {
    if (node === null || typeof node !== "object" || ArrayBuffer.isView(node)) return;
    if (Array.isArray(node)) {
      for (const item of node) visit(item);
      return;
    }
    const exprNode = node as Partial<ScalarExpr>;
    if (
      exprNode.op === "call" &&
      (exprNode.fn === "array_any" || exprNode.fn === "array_all") &&
      Array.isArray(exprNode.args)
    ) {
      const arrArg = (exprNode.args as readonly ScalarExpr[])[1];
      if (arrArg?.op === "param") {
        paramSlots.push(arrArg.slot);
      } else if (arrArg?.op === "literal" && arrArg.value.data.layout === "varlen") {
        const len = (arrArg.value.data.offsets[1] ?? 0) - (arrArg.value.data.offsets[0] ?? 0);
        literalBytes += Math.max(64, len * 4);
      }
    }
    for (const value of Object.values(node)) visit(value);
  };
  visit(expr);
  return { literalBytes, paramSlots };
}

function arrayCacheParamExtra(
  spec: ArrayQuantifiedCacheSpec,
  copies = 1,
): ((slotBytes: readonly number[]) => number) | undefined {
  if (spec.paramSlots.length === 0) return undefined;
  return (slotBytes) => {
    let extra = 0;
    for (const slot of spec.paramSlots) extra += Math.max(64, (slotBytes[slot] ?? 0) * 4) * copies;
    return extra;
  };
}

/** Pre-admits governor room for constant/parameter `array_any`/`array_all` lookup caches when params are already bound. */
function arrayQuantifiedCacheBytes(
  spec: ArrayQuantifiedCacheSpec,
  params: CompileContext["params"],
  copies = 1,
): number {
  let total = spec.literalBytes * copies;
  for (const slotIndex of spec.paramSlots) {
    const slot = params.slots[slotIndex];
    if (slot?.data.layout === "varlen") {
      const len = (slot.data.offsets[1] ?? 0) - (slot.data.offsets[0] ?? 0);
      total += Math.max(64, len * 4) * copies;
    }
  }
  return total;
}

/** The NULLs a plan's expressions are measured with, made once: a plan has many expressions. */
const measuredParameters = new WeakMap<object, readonly FlatVector[]>();

/** The least read-ahead window that saves reads. */
const LEAST_WINDOW_BYTES = 1024 * 1024;
/** The cursor of each governor that has the least window although its share of the cap is less. */
const leastWindowOf = new WeakMap<MemoryGovernor, QueryRuntime>();

/** Whether `runtime` has, or now takes, its governor's one least window; the first to ask
 * keeps it until it ends. */
function takesLeastWindow(runtime: QueryRuntime): boolean {
  const { governor } = runtime.request;
  const holder = leastWindowOf.get(governor);
  if (holder !== undefined) return holder === runtime;
  runtime.dispose(() => {
    leastWindowOf.delete(governor);
  });
  leastWindowOf.set(governor, runtime);
  return true;
}
function nullParameters(plan: {
  readonly parameters: PhysicalPlan["parameters"];
}): readonly FlatVector[] {
  let slots = measuredParameters.get(plan);
  if (slots === undefined) {
    // One NULL per type: a statement can have tens of thousands of parameters.
    const byType = new Map<string, FlatVector>();
    slots = plan.parameters.map((type) => {
      const key = JSON.stringify(type);
      const known = byType.get(key) ?? nullParameter(type);
      byType.set(key, known);
      return known;
    });
    measuredParameters.set(plan, slots);
  }
  return slots;
}

/** Validate kernels with small compiler scratch, never constructing breaker pools or grants.
 * Kernel buffers are affine in capacity at multiples of 32 (validity words and power-of-two
 * decimal scratch included). Two small probes retain the fixed term and measure the per-row
 * term; execution still allocates its real buffers only from the admitted grant. */
export function measureCompilerBuffers<T>(
  plan: { readonly parameters: PhysicalPlan["parameters"]; readonly resolveCall: CallResolver },
  input: readonly PhysicalType[],
  capacity: number,
  setup: (context: CompileContext, charge: ByteCharge) => T,
  dispose: (value: T) => void,
  construct = "expression",
): number {
  const probe = (rows: number): number => {
    let bytes = 0;
    const charge: ByteCharge = {
      allocate: (n) => {
        bytes += n;
        return true;
      },
      free: (n) => {
        bytes -= n;
      },
    };
    const arena = new OutputArena(charge, rows);
    try {
      const value = setup(
        {
          arena,
          input,
          params: { slots: nullParameters(plan) },
          resolveCall: plan.resolveCall,
          measuring: true,
        },
        charge,
      );
      const retained = bytes;
      dispose(value);
      return retained;
    } catch (error) {
      const tooDeep = stackDepthError(error);
      if (tooDeep) throw tooDeep;
      if (error instanceof TypeError || error instanceof RangeError)
        throw new UnsupportedPlanError(error.message, { construct });
      throw error;
    } finally {
      arena.close();
    }
  };
  if (capacity <= 32) return probe(capacity);
  const first = probe(32),
    second = probe(64);
  return Math.ceil(first + ((second - first) * (capacity - 32)) / 32);
}

class BoundedGrant implements Grant {
  readonly #target: Grant;
  readonly #minimum: number;
  constructor(target: Grant, minimum: number) {
    this.#target = target;
    this.#minimum = minimum;
  }
  get label(): string {
    return this.#target.label;
  }
  get spillable(): boolean {
    return this.#target.spillable;
  }
  get held(): number {
    return this.#target.held;
  }
  get allocated(): number {
    return this.#target.allocated;
  }
  get loaned(): number {
    return this.#target.loaned;
  }
  get lendable(): number | undefined {
    return this.#target.lendable;
  }
  allocate(bytes: number): boolean {
    return this.#target.allocated + bytes <= this.#minimum && this.#target.allocate(bytes);
  }
  free(bytes: number): void {
    this.#target.free(bytes);
  }
  tryGrow(bytes: number): boolean {
    return this.#target.tryGrow(bytes);
  }
  makeRoom(bytes: number, signal?: AbortSignal): Promise<boolean> {
    if (this.#target.makeRoom === undefined) return Promise.resolve(false);
    return this.#target.makeRoom(bytes, signal);
  }
  reclaimRoom(bytes: number, signal?: AbortSignal, required?: boolean): Promise<boolean> {
    if (this.#target.reclaimRoom === undefined) return Promise.resolve(false);
    return this.#target.reclaimRoom(bytes, signal, required);
  }
  release(bytes: number): void {
    this.#target.release(bytes);
  }
  borrow(bytes: number, signal?: AbortSignal): ReturnType<Grant["borrow"]> {
    return this.#target.borrow(bytes, signal);
  }
  onReclaimRequest(callback: (bytes: number) => unknown): void {
    this.#target.onReclaimRequest(callback);
  }
  close(): void {
    this.#target.close();
  }
}

export function pureColumnProject(columns: readonly number[], downstream: Operator): Operator {
  const out = new Array<Vector>(columns.length);
  const hold = new TransferHold();
  return {
    get reclassifiesTransfers() {
      return downstream.reclassifiesTransfers === true;
    },
    push(batch, transfer) {
      if (transfer?.detachableBuffers) {
        const cols = columns.map((index) => {
          const v = batch.columns[index];
          if (v === undefined) throw new TypeError("Missing projected column");
          return v;
        });
        return downstream.push({ ...batch, columns: cols }, transfer);
      }
      const src = batch.columns;
      for (let c = 0; c < columns.length; c++) {
        const v = src[columns[c] ?? -1];
        if (v === undefined) throw new TypeError("Missing projected column");
        out[c] = v;
      }
      let result: PushResult;
      try {
        result = downstream.push({
          length: batch.length,
          columns: out,
          selection: batch.selection,
        });
      } catch (error) {
        transfer?.release();
        throw error;
      }
      return hold.after(result, transfer);
    },
    ready: () => hold.ready(downstream),
    finish: () => downstream.finish(),
    abort(reason) {
      hold.abort();
      downstream.abort(reason);
    },
  };
}

function instantiate<T>(
  runtime: QueryRuntime,
  rel: OperatorIdentity,
  input: readonly PhysicalType[],
  minimum: number,
  capacity: number,
  setup: Setup<T>,
  use: (value: T) => MaybePromise<void>,
  bounded = false,
): MaybePromise<void> {
  return then(
    runtime.admit(`${rel.op}#${String(rel.id)}`, Math.max(4096, minimum), true, rel),
    (grant) => {
      if (bounded) {
        // This complete workspace was admitted atomically. No hash resize may silently
        // depend on shared headroom; a bad certificate is an accounting defect.
        grant = new BoundedGrant(grant, minimum);
      }
      const resources = new Resources(grant, capacity);
      configurePlanFtsArena(runtime, resources.arena);
      runtime.dispose(() => resources.close());
      // Fixed buffers remain charged. Only unused holdings can be surrendered to another admission.
      returnIdleOnReclaim(grant);
      return runtime.resource(
        () => {
          const value = setup(
            {
              arena: resources.arena,
              ownOperator: (operator) => {
                resources.operators.push(operator);
                runtime.onAbort((reason) => operator.abort(reason));
              },
              params: runtime.params,
              input,
              ...(runtime.resolveCall === undefined ? {} : { resolveCall: runtime.resolveCall }),
              resolveInitPlan: (slot) => runtime.resolveInitPlan(slot),
              sequences: runtime.request.sequences,
              sequenceSession: runtime.request.sequenceSession,
              recordSequenceLsn: (lsn) => runtime.recordSequenceLsn(lsn),
            },
            grant,
            () => void resources.close(),
          );
          return use(value);
        },
        () => resources.close(),
      );
    },
  );
}

function requireModifyRuntime(runtime: QueryRuntime, rel: Extract<Rel, { op: "modify" }>): void {
  const statement = runtime.request.statement;
  if (!statement) return;
  if (rel.kind === "truncate") return;
  const rules = runtime.request.rowRules;
  const reach =
    rules === undefined ? statementRuleReach(statement.catalog, rel.tableId, rel) : null;
  if (
    (rules?.requiresTriggers ?? reach?.triggers ?? false) &&
    statement.firesTriggers !== true &&
    rowHooksFor(statement) === undefined
  )
    throw new UnsupportedPlanError("trigger firing requires its admitted native runtime");
  if (
    (rules?.requiresReferentialRuntime ?? reach?.unsupportedReferentialActions ?? false) &&
    statement.runsReferentialActions !== true
  )
    throw new UnsupportedPlanError("referential action requires its admitted native runtime");
}

function retryInitPlan(
  runtime: QueryRuntime,
  initialSlot: number,
  run: () => MaybePromise<void>,
): Promise<void> {
  return (async () => {
    const resolved = new Set<number>();
    let nextSlot = initialSlot;
    for (;;) {
      if (resolved.has(nextSlot))
        throw new Error(`DeferredInitPlanError rethrown after resolving slot ${String(nextSlot)}`);
      resolved.add(nextSlot);
      await runtime.resolveInitPlan(nextSlot);
      try {
        await run();
        return;
      } catch (error) {
        if (error instanceof DeferredInitPlanError) {
          nextSlot = error.slot;
          continue;
        }
        throw error;
      }
    }
  })();
}

function counted(runtime: QueryRuntime, rel: OperatorIdentity, sink: Operator): Operator {
  const profile = runtime.profile(rel);
  const room = runtime.countsResult === rel.id ? runtime.request.resultRoom : undefined;
  let pending: Promise<void> | null = null;
  return {
    get reclassifiesTransfers() {
      return sink.reclassifiesTransfers === true;
    },
    push(batch, transfer) {
      runtime.readBoundary();
      profile.rowsOut += batch.selection?.count ?? batch.length;
      profile.batchesOut++;
      room?.expects?.(profile.rowsOut);
      pending = null;
      try {
        return sink.push(batch, transfer);
      } catch (error) {
        if (error instanceof DeferredInitPlanError) {
          pending = retryInitPlan(runtime, error.slot, async () => {
            if (sink.push(batch, transfer) === "blocked") await sink.ready();
          });
          return "blocked";
        }
        throw error;
      }
    },
    ready: () => pending ?? sink.ready(),
    finish() {
      const retry = (slot: number) => retryInitPlan(runtime, slot, () => sink.finish());
      try {
        const result = sink.finish();
        return isPromise(result)
          ? result.catch((error: unknown) => {
              if (error instanceof DeferredInitPlanError) return retry(error.slot);
              throw error;
            })
          : result;
      } catch (error) {
        if (error instanceof DeferredInitPlanError) return retry(error.slot);
        throw error;
      }
    },
    abort: (reason) => sink.abort(reason),
  };
}

function countedPages(runtime: QueryRuntime, rel: OperatorIdentity, sink: Operator): Operator {
  const profile = runtime.profile(rel);
  const room = runtime.countsResult === rel.id ? runtime.request.resultRoom : undefined;
  const base = counted(runtime, rel, sink);
  const output: Operator & ScanPageConsumer = {
    get pageConsumer() {
      return !runtime.hasPendingInitPlans && sink.pageConsumer ? output : undefined;
    },
    canConsumePages(columns, rows, count, columnsMap) {
      return (
        !runtime.hasPendingInitPlans &&
        (sink.pageConsumer?.canConsumePages(columns, rows, count, columnsMap) ?? false)
      );
    },
    consumePages(columns, rows, count, columnsMap) {
      runtime.signal.throwIfAborted();
      runtime.readBoundary();
      profile.rowsOut += count;
      profile.batchesOut++;
      room?.expects?.(profile.rowsOut);
      const consumer = sink.pageConsumer;
      if (!consumer) throw new Error("Page consumer changed after preflight");
      return consumer.consumePages(columns, rows, count, columnsMap);
    },
    summaryColumns(chunks, columnsMap) {
      return runtime.hasPendingInitPlans
        ? null
        : (sink.pageConsumer?.summaryColumns?.(chunks, columnsMap) ?? null);
    },
    canConsumeGroupSummary(records, columnsMap) {
      return (
        !runtime.hasPendingInitPlans &&
        (sink.pageConsumer?.canConsumeGroupSummary?.(records, columnsMap) ?? false)
      );
    },
    consumeGroupSummary(records, rowCount, columnsMap) {
      runtime.signal.throwIfAborted();
      runtime.readBoundary();
      profile.rowsOut += rowCount;
      profile.batchesOut++;
      const consumer = sink.pageConsumer;
      if (!consumer?.consumeGroupSummary)
        throw new Error("Group summary consumer changed after preflight");
      return consumer.consumeGroupSummary(records, rowCount, columnsMap);
    },
    get reclassifiesTransfers() {
      return base.reclassifiesTransfers === true;
    },
    push: (batch, transfer) => base.push(batch, transfer),
    ready: () => base.ready(),
    finish: () => base.finish(),
    abort: (reason) => base.abort(reason),
  };
  return output;
}

/** Add non-column keys once, preserving the original columns at their original positions. */
function keyProjection(input: readonly PhysicalType[], expressions: readonly ScalarExpr[]) {
  const exprs = columns(input);
  const indexes = expressions.map((expr) => {
    if (expr.op === "column") return expr.index;
    const index = exprs.length;
    exprs.push(expr);
    return index;
  });
  return { exprs, indexes, types: exprs.map((expr) => expr.type) };
}
function order(keys: readonly SortKey[], indexes: readonly number[]): SortColumn[] {
  return keys.map((key, k) => ({
    column: at(indexes, k),
    direction: key.direction,
    nulls: key.nulls,
    collation: key.collation,
  }));
}

/**
 * A compiled join condition observes original left ++ right positions, excluding hidden keys. As in
 * a filter, each conjunct sees only the pairs the ones before it hold for: a NULL ends a pair like
 * a FALSE, though not inside an AND. With `threeValued`, the condition is one value instead.
 */
function condition(
  expr: ScalarExpr | null,
  context: CompileContext,
  left: number,
  extendedLeft: number,
  right: number,
  options?: {
    readonly host?: RowExpressionHost | null | undefined;
    readonly signal?: AbortSignal | undefined;
    readonly capBytes?: number | undefined;
    readonly onRefuse?: ((bytes: number) => never) | undefined;
    readonly threeValued?: boolean;
  },
): VectorPredicate | null {
  if (expr === null) return null;
  const host =
    options?.host ??
    (jsonExpression(expr) || slicedJsonInspect(expr)
      ? ensureRowExpressionHost(context.arena, { signal: options?.signal })
      : null);
  const parts = options?.threeValued === true ? [expr] : conjuncts(expr);
  const terms = parts.map((part) => compileExpr(part, context));
  const cols: Vector[] = [];
  const projected: { length: number; selection: Selection | null; columns: Vector[] } = {
    length: 0,
    selection: null,
    columns: cols,
  };
  const one: Selection = { rows: new Uint16Array(1), count: 1 };
  /** Narrows `sel` into `out`, which may be the same selection. */
  const select = (
    compiled: Compiled,
    batch: Batch,
    sel: Selection | null,
    out: Selection,
    unknown: boolean,
  ): Selection => {
    for (let c = 0; c < left; c++) cols[c] = at(batch.columns, c);
    for (let c = 0; c < right; c++) cols[left + c] = at(batch.columns, extendedLeft + c);
    projected.length = batch.length;
    projected.selection = sel;
    try {
      const vector = compiled.evaluate(projected, sel);
      const n = sel !== null ? sel.count : batch.length;
      const target = out.rows;
      let count = 0;
      if (vector.form === "flat") {
        const validity = vector.validity;
        if (unknown) {
          if (validity !== null) {
            if (sel === null) {
              for (let i = 0; i < n; i++) {
                if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) target[count++] = i;
              }
            } else {
              const src = sel.rows;
              for (let k = 0; k < n; k++) {
                const i = src[k] ?? 0;
                if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) target[count++] = i;
              }
            }
          }
        } else if (vector.data.layout === "bool") {
          const values = vector.data.values;
          if (sel === null) {
            if (validity === null) {
              for (let i = 0; i < n; i++) {
                target[count] = i;
                count += values[i] === 1 ? 1 : 0;
              }
            } else {
              for (let i = 0; i < n; i++) {
                if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) {
                  target[count] = i;
                  count += values[i] === 1 ? 1 : 0;
                }
              }
            }
          } else {
            const src = sel.rows;
            if (validity === null) {
              for (let k = 0; k < n; k++) {
                const i = src[k] ?? 0;
                target[count] = i;
                count += values[i] === 1 ? 1 : 0;
              }
            } else {
              for (let k = 0; k < n; k++) {
                const i = src[k] ?? 0;
                if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) !== 0) {
                  target[count] = i;
                  count += values[i] === 1 ? 1 : 0;
                }
              }
            }
          }
        }
      } else if (vector.form === "constant") {
        const valid = vector.value.validity === null || ((vector.value.validity[0] ?? 0) & 1) !== 0;
        const keep = unknown
          ? !valid
          : valid && vector.value.data.layout === "bool" && vector.value.data.values[0] === 1;
        if (keep) {
          if (sel === null) {
            for (let i = 0; i < n; i++) target[count++] = i;
          } else {
            const src = sel.rows;
            for (let k = 0; k < n; k++) target[count++] = src[k] ?? 0;
          }
        }
      } else {
        const dict = vector.dictionary;
        const dictVal = dict.validity;
        const vecVal = vector.validity;
        const codes = vector.codes;
        const boolValues = dict.data.layout === "bool" ? dict.data.values : null;
        for (let k = 0; k < n; k++) {
          const row = sel !== null ? (sel.rows[k] ?? 0) : k;
          const code = codes[row] ?? 0;
          const valid =
            (vecVal === null || ((vecVal[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0) &&
            (dictVal === null || ((dictVal[code >>> 5] ?? 0) & (1 << (code & 31))) !== 0);
          if (unknown ? !valid : valid && boolValues !== null && boolValues[code] === 1)
            target[count++] = row;
        }
      }
      out.count = count;
      return out;
    } catch (error) {
      if (!(error instanceof ExpressionMemoryError) || host === null) throw error;
      context.arena.retireVarlen();
      const n = sel?.count ?? batch.length;
      let count = 0;
      for (let k = 0; k < n; k++) {
        options?.signal?.throwIfAborted();
        const row = sel?.rows[k] ?? k;
        one.rows[0] = row;
        projected.selection = one;
        try {
          const vector = compiled.evaluate(projected, one);
          const [flat, at] = slotOf(vector, row);
          const valid = isValidSlot(flat, at);
          if (unknown ? !valid : valid && flat.data.layout === "bool" && flat.data.values[at] === 1)
            out.rows[count++] = row;
        } catch (rowError) {
          if (rowError instanceof ExpressionMemoryError) {
            const need = Math.max(rowError.bytes, host.consumeDenied());
            if (options?.onRefuse !== undefined) options.onRefuse(need);
            throw new MemoryAdmissionError("join predicate", need, options?.capBytes ?? 0);
          }
          throw rowError;
        } finally {
          context.arena.retireVarlen();
        }
      }
      out.count = count;
      return out;
    } finally {
      if (host !== null) context.arena.retireVarlen();
    }
  };
  const run = (batch: Batch, out: Selection, unknown: boolean): Selection => {
    let from = batch.selection;
    for (const term of terms) {
      from = select(term, batch, from, out, unknown);
      if (from.count === 0) break;
    }
    return out;
  };
  return {
    expr,
    leftColumns: left,
    filter: (batch, out) => run(batch, out, false),
    ...(terms.length > 1 ? {} : { unknown: (batch, out) => run(batch, out, true) }),
  };
}

function setupWindow(
  rel: Extract<Rel, { op: "window" }>,
  input: readonly PhysicalType[],
  scalarAmounts: boolean,
  initSlots: ReadonlySet<number>,
) {
  const amounts = rel.functions.map((call) =>
    scalarAmounts ? literalWindowAmount(call.args[call.fn === "ntile" ? 0 : 1]) : undefined,
  );
  const exprs: ScalarExpr[] = rel.orderBy.map((key) => key.expr);
  const positions = rel.functions.map((call, index) =>
    call.args.map((expr, argIndex) => {
      if ((argIndex === 1 || argIndex === 2) && (call.fn === "lag" || call.fn === "lead"))
        return -1;
      if (amounts[index] !== undefined && argIndex === (call.fn === "ntile" ? 0 : 1)) return -1;
      const at = exprs.length;
      exprs.push(expr);
      return at;
    }),
  );
  const keys = keyProjection(input, exprs);
  const functions = (context: CompileContext, validating: boolean): WindowFunctionSpec[] => {
    const lazy = (expr: ScalarExpr) => {
      const compiled = compileExpr(expr, context);
      const plain = !exprContainsVolatile(expr);
      // A volatile expression runs once: whatever subquery it reads is run before it.
      const reads = plain ? [] : [...initSlots].filter((slot) => readsSlot(expr, slot));
      const value = (batch: Batch): Vector => {
        for (const slot of reads)
          if (context.params.pendingInitSlots?.has(slot) === true)
            throw new DeferredInitPlanError(slot);
        return compiled.evaluate(batch, batch.selection);
      };
      return { plain, value };
    };
    return rel.functions.map((call, index) => {
      const args = positions[index] ?? [];
      const arg =
        call.fn === "ntile" ? null : args[0] === undefined ? null : at(keys.indexes, args[0]);
      const amountAt = call.fn === "ntile" ? args[0] : args[1];
      const fallback = call.args[2];
      const scalarAmount = amounts[index];
      const offset = call.args[1];
      const lazyOffset =
        (call.fn === "lag" || call.fn === "lead") &&
        offset !== undefined &&
        scalarAmount === undefined
          ? lazy(offset)
          : null;
      const lazyDefault =
        fallback !== undefined &&
        fallback.op !== "literal" &&
        (fallback.op !== "param" || initSlots.has(fallback.slot))
          ? lazy(fallback)
          : null;
      const frameBound = (bound: WindowFrameBound): FrameBound => {
        const expr = bound.offset;
        if (expr?.type.kind !== "interval") return { kind: bound.kind, offset: scalar(expr) };
        const compiled = compileExpr(expr, context);
        if (validating) return { kind: bound.kind, offset: 0 };
        const [flat, at] = slotOf(compiled.evaluate(EMPTY, null), 0);
        if (!isValidSlot(flat, at) || flat.data.layout !== "interval")
          return { kind: bound.kind, offset: null };
        const interval = {
          months: flat.data.months[at] ?? 0,
          days: flat.data.days[at] ?? 0,
          micros: int64At(flat.data.micros, at),
        };
        const key = temporalKey(rel.orderBy[0]?.expr.type);
        if (key === null)
          throw new UnsupportedPlanError("an INTERVAL frame offset over this key", {
            construct: "window",
          });
        return { kind: bound.kind, offset: intervalSign(interval, key), interval };
      };
      const scalar = (expr: ScalarExpr | null): number | null => {
        if (expr === null) return null;
        if (!["int32", "int64", "float32", "float64"].includes(expr.type.kind))
          throw new UnsupportedPlanError("a non-numeric window frame offset", {
            construct: "window",
          });
        const range = call.frame?.unit === "range";
        // Window RANGE execution represents RANGE offsets as doubles. A parameter might require
        // more than 53 bits; refuse that capability at prepare rather than discovering it after
        // reading input.
        if (range && expr.type.kind === "int64" && expr.op !== "literal")
          throw new UnsupportedPlanError("an int64 RANGE offset parameter", {
            construct: "window",
          });
        const compiled = compileExpr(expr, context);
        if (validating && !(range && expr.type.kind === "int64")) return 0;
        const result = compiled.evaluate(EMPTY, null);
        const [flat, at] = slotOf(result, 0);
        if (!isValidSlot(flat, at)) return null;
        const data = flat.data;
        if (data.layout === "int64") {
          const value = int64At(data.values, at);
          if (value < -BigInt(Number.MAX_SAFE_INTEGER) || value > BigInt(Number.MAX_SAFE_INTEGER)) {
            if (range)
              throw new UnsupportedPlanError("an inexact int64 RANGE offset", {
                construct: "window",
              });
            // ROWS/GROUPS count positions in a finite partition (at most a JS array's length).
            // Any larger positive offset reaches its edge; negative offsets retain PG's error.
            return value < 0n ? -Number.MAX_SAFE_INTEGER : Number.MAX_SAFE_INTEGER;
          }
          return Number(value);
        }
        if (data.layout === "i32" || data.layout === "f64" || data.layout === "f32")
          return data.values[at] ?? 0;
        throw new UnsupportedPlanError("a non-numeric window frame offset", {
          construct: "window",
        });
      };
      return {
        fn: call.fn,
        arg,
        type: call.type,
        ...(lazyOffset !== null
          ? {
              offsetValue: lazyOffset.value,
              ...(lazyOffset.plain ? { plainOffset: true as const } : {}),
            }
          : amountAt === undefined
            ? {}
            : amountAt === -1 && scalarAmount !== undefined
              ? { amount: scalarAmount }
              : { amount: { column: at(keys.indexes, amountAt) } }),
        ...(lazyDefault === null
          ? {}
          : {
              defaultValue: lazyDefault.value,
              ...(lazyDefault.plain ? { plainDefault: true as const } : {}),
            }),
        fallback:
          fallback === undefined || lazyDefault !== null
            ? null
            : validating
              ? (compileExpr(fallback, context), null)
              : compileExpr(fallback, context).evaluate(EMPTY, null),
        frame:
          call.frame === null
            ? null
            : {
                ...call.frame,
                start: frameBound(call.frame.start),
                end: frameBound(call.frame.end),
              },
      };
    });
  };
  return { ...keys, functions, orderBy: order(rel.orderBy, keys.indexes) };
}

/** Follow only row-preserving direct key projections; filters/joins/computed keys keep hashing. */
function domainSource(rel: Extract<Rel, { op: "aggregate" }>) {
  const group = rel.groupBy[0];
  if (group === undefined) return null;
  let index: number = group;
  let source = rel.input;
  while (source.op === "project") {
    const key: ScalarExpr | undefined = source.exprs[index];
    if (key?.op !== "column") return null;
    index = key.index;
    source = source.input;
  }
  if (
    source.op !== "scan" ||
    source.filter !== null ||
    source.runtimeFilters.length > 0 ||
    source.emitLocator
  )
    return null;
  const column = source.columns[index];
  return column === undefined ? null : { scan: source, column };
}

interface SafeFloatAvgRef {
  readonly aggIndex: number;
  readonly scanId: number;
  readonly scanColIndex: number;
}

/**
 * Traces direct float64 AVG arguments through row-preserving/row-reducing operators (`project`,
 * `filter`) back to a base `scan` column index (< 31). Never crosses joins, unions, or expressions.
 */
function traceSafeFloatAvgs(
  rel: Extract<Rel, { op: "aggregate" }>,
): readonly SafeFloatAvgRef[] | null {
  let refs: SafeFloatAvgRef[] | null = null;
  for (let k = 0; k < rel.aggregates.length; k++) {
    const call = rel.aggregates[k];
    if (
      call?.fn !== "avg" ||
      call.distinct ||
      call.filter !== null ||
      call.orderBy.length > 0 ||
      call.args.length !== 1
    )
      continue;
    const arg = call.args[0];
    if (arg?.op !== "column" || arg.type.kind !== "float64") continue;
    let index = arg.index;
    let source: Rel = rel.input;
    let ok = true;
    for (;;) {
      if (source.op === "filter") {
        source = source.input;
        continue;
      }
      if (source.op === "project") {
        const expr: ScalarExpr | undefined = source.exprs[index];
        if (expr?.op !== "column") {
          ok = false;
          break;
        }
        index = expr.index;
        source = source.input;
        continue;
      }
      break;
    }
    if (!ok || source.op !== "scan" || index < 0 || index >= 31 || index >= source.columns.length)
      continue;
    refs ??= [];
    refs.push({ aggIndex: k, scanId: source.id, scanColIndex: index });
  }
  return refs;
}

function resolveSafeFloatAvgs(
  refs: readonly SafeFloatAvgRef[] | null,
  runtime: { sourceSafeFloatMask(id: number): number },
): ReadonlySet<number> | undefined {
  if (refs === null) return undefined;
  let set: Set<number> | undefined;
  for (const ref of refs) {
    if ((runtime.sourceSafeFloatMask(ref.scanId) & (1 << ref.scanColIndex)) !== 0) {
      set ??= new Set();
      set.add(ref.aggIndex);
    }
  }
  return set;
}

export interface CompileOptions {
  /** False disables fast-point and fast-initPlan shortcuts as a differential test control. */
  readonly fastPoint?: boolean;
  /** False retains logical aggregate key copies for admission regression controls. */
  readonly aggregateInputPacking?: boolean;
  /** False retains ordinary TEXT producers for star-join diagnostic controls. */
  readonly starDictionary?: boolean;
  /** Diagnostic control for bounded sole rank/row_number windows. */
  readonly windowTopK?: boolean;
  /** Parent control for the resident full numeric columnar sort. */
  readonly columnarSort?: boolean;
  /** Keep the external ordered-set recipe for diagnostics. */
  readonly groupedPercentiles?: boolean;
  readonly lateSort?: boolean;
  /** True keeps the legacy unbounded diagnostic cursor recipe as a benchmark control. */
  readonly keyOrder?: boolean;
  readonly groupedDistinctBitmap?: boolean;
  readonly scalarByteDistinct?: boolean;
  readonly groupedUpdateFusion?: boolean;
  /** False retains per-row dictionary MIN/MAX updates as a benchmark control. */
  readonly batchDictionaryMinMax?: boolean;
  /** False retains the general hash recipe as a benchmark control. */
  readonly domainCountSum?: boolean;
  /**
   * How expanding expressions run (exec/expansion.ts). Unset: chosen for each execution.
   * `direct` and `spooled` compile only that plan.
   */
  readonly expansion?: "direct" | "spooled";
}
interface RecipeOptions extends CompileOptions {
  /** The controls as given: each init plan chooses for itself. */
  readonly controls: CompileOptions;
  /** A direct plan's other plan, for an execution whose cap cannot hold the direct one (resolved lazily). */
  readonly spooled?: () => Program | null;
  /** The sites a spooled plan still runs as batches (exec/expansion.ts `sitesUnderAggregates`). */
  readonly directSites?: ReadonlySet<number>;
}
// Page capability is selected at the aggregate recipe, then propagated only
// through its proved direct-column projections. No ordinary scan/project
// constructs page bindings, asks a capability getter or dispatches per batch.
function pageSource(rel: Rel, ftsEnabled: boolean): boolean {
  while (rel.op === "project") {
    const input = types(rel.input);
    if (
      !rel.exprs.every((expr) => {
        if (expr.op !== "column") return false;
        const type = input[expr.index];
        return type !== undefined && samePhysicalType(expr.type, type);
      })
    )
      return false;
    rel = rel.input;
  }
  return (
    rel.op === "scan" &&
    !rel.emitLocator &&
    !ftsEnabled &&
    !hasResidualFilter(rel.filter, types(rel), undefined, true)
  );
}
function pageReduction(rel: Extract<Rel, { op: "aggregate" }>, ftsEnabled: boolean): boolean {
  return (
    rel.groupBy.length === 0 &&
    rel.aggregates.length > 0 &&
    (rel.groupingSets === null ||
      (rel.groupingSets.length === 1 && rel.groupingSets[0]?.length === 0)) &&
    rel.aggregates.every((call) => {
      if (call.distinct || call.filter !== null || call.orderBy.length !== 0) return false;
      if (call.fn === "count_star") return call.args.length === 0;
      const arg = call.args[0];
      if (call.args.length !== 1 || arg?.op !== "column") return false;
      return (
        call.fn === "count" ||
        ((arg.type.kind === "int32" || arg.type.kind === "int64") &&
          (call.fn === "sum" || call.fn === "avg")) ||
        (arg.type.kind === "float64" && call.fn === "sum") ||
        (arg.type.kind === "decimal" && (call.fn === "sum" || call.fn === "avg"))
      );
    }) &&
    pageSource(rel.input, ftsEnabled)
  );
}

interface CachedPlanSizing<TChoice> {
  readonly sizingBytes: number;
  readonly capBytes: number;
  readonly reserveBytes: number;
  readonly outputBuffers: boolean;
  readonly retainUpFront: boolean;
  readonly expansion: ExpansionReserve | null;
  readonly expansionTightens: boolean;
  readonly activeIds: readonly number[];
  readonly fixedAdmissions: ReadonlyArray<{
    readonly relId: number;
    readonly minimum: number;
    readonly loanSlots: number;
  }>;
  readonly demandEntries: ReadonlyArray<readonly [number, number]>;
  readonly preRetainStamps: readonly TableStamp[];
  readonly retainedTableIds: readonly number[];
  readonly postRetainStamps: readonly TableStamp[];
  readonly useProbeFirst: boolean;
  readonly coarseValues: boolean;
  readonly bounds: ReadonlyMap<number, ReadBound>;
  readonly joinKeyColumnBytes: ReadonlyMap<number, ReadonlyMap<number, number>>;
  readonly jsonGroupColumnBytes: ReadonlyMap<number, ReadonlyMap<number, number>>;
  readonly resultColumnBytes: ReadonlyMap<number, ReadonlyMap<number, number>>;
  readonly boundedSourceRows: ReadonlyMap<number, ReadonlyMap<number, number>>;
  readonly resultCopyProgress: number | null;
  readonly io: number;
  readonly progress: number;
  readonly documentsProgress: number;
  readonly expansionProgress: number;
  readonly operatorInputs: ReadonlyMap<number, OperatorInputs>;
  readonly jsonWidth: number;
  readonly preChoiceEntryMinimums: readonly number[];
  readonly preChoiceEntryLoanSlots: readonly number[];
  readonly aggregateChoices: ReadonlyMap<number, TChoice> | null;
  readonly postChoiceEntryMinimums: readonly number[] | null;
  readonly postChoiceEntryLoanSlots: readonly number[] | null;
  readonly restored: number;
  readonly hasMemorySegmentScan: boolean;
}

function sameExpansionReserve(a: ExpansionReserve | null, b: ExpansionReserve | null): boolean {
  if (a === b) return true;
  if (a === null || b === null) return false;
  if (
    a.delivered !== b.delivered ||
    a.besideSource !== b.besideSource ||
    a.computes !== b.computes ||
    a.rows.size !== b.rows.size
  )
    return false;
  for (const [id, bytes] of a.rows) if (b.rows.get(id) !== bytes) return false;
  return true;
}

function sameActiveIds(cached: readonly number[], active: ReadonlySet<number>): boolean {
  if (cached.length !== active.size) return false;
  for (const id of cached) if (!active.has(id)) return false;
  return true;
}

function sameDemand(
  cached: ReadonlyArray<readonly [number, number]>,
  demand: ReadonlyMap<number, number>,
): boolean {
  if (cached.length !== demand.size) return false;
  for (const [id, rows] of cached) if (demand.get(id) !== rows) return false;
  return true;
}

function cloneNestedMap(
  source: ReadonlyMap<number, ReadonlyMap<number, number>>,
): Map<number, Map<number, number>> {
  const copy = new Map<number, Map<number, number>>();
  for (const [k, inner] of source) copy.set(k, new Map(inner));
  return copy;
}

function restoreNestedMap(
  target: Map<number, Map<number, number>>,
  source: ReadonlyMap<number, ReadonlyMap<number, number>>,
): void {
  target.clear();
  for (const [k, inner] of source) target.set(k, new Map(inner));
}

export function compilePlan(plan: PhysicalPlan, options: CompileOptions = {}): Program {
  return compileExpansion(plan, options, false);
}
/** Private native body/root producer: retain the complete MODIFY descriptor for source
 * admission, but construct no writer, rules, RETURNING or statement-end continuation. */
export function compileModificationInput(plan: PhysicalPlan): Program {
  if (plan.root.op !== "modify") throw new TypeError("Expected complete modification input");
  return compileExpansion(plan, {}, true);
}
/** Expanding expressions keep two plans; each execution picks one from its values' widths. */
function compileExpansion(
  plan: PhysicalPlan,
  options: CompileOptions,
  inputOnly: boolean,
): Program {
  const sites = options.expansion !== undefined || plan.volatile ? [] : expansionSites(plan.root);
  const recipe = { ...options, controls: options };
  const compile = (
    expansion: "direct" | "spooled",
    other: {
      readonly spooled?: () => Program | null;
      readonly directSites?: ReadonlySet<number>;
    } = {},
  ) => compileRecipe(plan, { ...recipe, expansion, ...other }, inputOnly);
  // A phase's memory is sized from stored values, and a recursion's values grow with its levels.
  if (options.expansion === undefined && !plan.volatile && recursesOverWideValues(plan.root)) {
    try {
      const direct = compile("direct");
      return sites.length === 0 ? direct : chooseExpansion(plan, sites, direct, null);
    } catch (error) {
      // Some kernels exist only as a resumable phase.
      if (!(error instanceof UnsupportedPlanError)) throw error;
    }
  }
  if (sites.length === 0) return compileRecipe(plan, recipe, inputOnly);
  let cachedSpooled:
    { readonly program: Program | null; readonly error: UnsupportedPlanError | null } | undefined;
  const resolveSpooledResult = () => {
    if (cachedSpooled === undefined) {
      try {
        cachedSpooled = { program: compile("spooled"), error: null };
      } catch (error) {
        if (error instanceof UnsupportedPlanError) cachedSpooled = { program: null, error };
        else throw error;
      }
    }
    return cachedSpooled;
  };
  const resolveSpooled = (): Program | null => resolveSpooledResult().program;
  let direct: Program;
  try {
    direct = compile("direct", { spooled: resolveSpooled });
  } catch (error) {
    if (!(error instanceof UnsupportedPlanError)) throw error;
    // Some kernels exist only as a resumable phase; when both direct and spooled are
    // unsupported, preserve the spooled plan's refusal message.
    const spooled = resolveSpooledResult();
    if (spooled.program !== null) return spooled.program;
    throw spooled.error ?? error;
  }
  const inner = sitesUnderAggregates(plan.root, sites, isJsonAggregate);
  if (inner.length === 0) return chooseExpansion(plan, sites, direct, resolveSpooled);
  const directSites = new Set(inner.map((site) => site.id));
  let cachedMixed: Program | null | undefined;
  const resolveMixed = (): Program | null => {
    if (cachedMixed === undefined) {
      try {
        cachedMixed = compile("spooled", { spooled: resolveSpooled, directSites });
      } catch (error) {
        if (error instanceof UnsupportedPlanError) cachedMixed = null;
        else throw error;
      }
    }
    return cachedMixed;
  };
  return chooseExpansion(plan, sites, direct, resolveSpooled, {
    sites: inner,
    program: resolveMixed,
  });
}
interface FastConstantPlan {
  readonly batch: Batch;
  readonly resultBytes: number;
}

/**
 * Compiles a zero-table, single-row pure-literal query (e.g. `SELECT 1`) into a single-grant
 * fast path that skips generic source sizing, `ReadStep`, `StepLoans`, and `Driver` setup while
 * preserving full governor admission, profiling, and cancellation invariants.
 */
function compileFastConstant(plan: PhysicalPlan): FastConstantPlan | null {
  if (
    plan.placeholderCount !== 0 ||
    plan.clockSlot !== null ||
    plan.initPlans.length !== 0 ||
    (plan.ftsParameters?.length ?? 0) !== 0
  )
    return null;
  let exprs: readonly ScalarExpr[];
  if (plan.root.op === "values") {
    if (plan.root.rows.length !== 1) return null;
    const row = plan.root.rows[0];
    if (row === undefined) return null;
    exprs = row;
  } else if (plan.root.op === "project" && plan.root.input.op === "values") {
    if (plan.root.input.rows.length !== 1) return null;
    const inner = plan.root.input.rows[0];
    if (!inner?.every((e) => e.op === "literal")) return null;
    exprs = plan.root.exprs;
  } else {
    return null;
  }
  const cols = exprs.length;
  if (cols !== plan.columns.length || cols > 32) return null;
  const vectors: Vector[] = new Array<Vector>(cols);
  let varlenBytes = 0;
  for (let i = 0; i < cols; i++) {
    const expr = exprs[i];
    if (expr?.op !== "literal") return null;
    const vec = expr.value;
    if (vec.length !== 1) return null;
    if (vec.data.layout === "decimal" && vec.data.coefficients.repr === "wide") return null;
    if (vec.data.layout === "varlen") {
      varlenBytes += vec.data.bytes.byteLength;
      if (varlenBytes > 4096) return null;
    }
    vectors[i] = vec;
  }
  const resultBytes = Math.max(4096, resultFrameMetadataBytes(cols) + cols * 256 + varlenBytes * 2);
  return { batch: { length: 1, columns: vectors, selection: null }, resultBytes };
}

/** Compile capability checks and recipes, never retaining a mutable kernel instance. */
function compileRecipe(plan: PhysicalPlan, options: RecipeOptions, inputOnly: boolean): Program {
  // Volatile plans always run the ordinary batch operators.
  const allDirect = plan.volatile || options.expansion === "direct";
  const isDirect = (rel: Rel): boolean => allDirect || options.directSites?.has(rel.id) === true;
  if (!plan.volatile && options.expansion !== "spooled")
    plan = { ...plan, root: aggregateSetOperations(plan.root) };
  if (options.aggregateInputPacking !== false)
    plan = { ...plan, root: packAggregateInputs(plan.root) };
  const fastPoint = inputOnly || options.fastPoint === false ? null : compileFastPoint(plan);
  const fastConstant = inputOnly || fastPoint !== null ? null : compileFastConstant(plan);
  const windowBounds =
    options.windowTopK === false || plan.volatile
      ? new Map<number, RankingBound>()
      : rankingBounds(plan.root, plan.placeholderCount);
  const bindings = new Map<string, ReturnType<typeof bindCall>>();
  const resolveCall: CallResolver = (fn, args) => {
    const key = fn + JSON.stringify(args);
    let binding = bindings.get(key);
    if (binding === undefined) {
      binding = bindCall(fn, args);
      bindings.set(key, binding);
    }
    return binding;
  };
  const compilation = { parameters: plan.parameters, resolveCall };

  const ftsBySlot =
    plan.ftsParameters !== undefined && plan.ftsParameters.length > 0
      ? new Map(plan.ftsParameters.map((mapping) => [mapping.slot, mapping]))
      : null;
  const keySlots = joinKeySlots(plan.root);
  /** Bytes the scans and filters reading a key slot keep for its lookup table (`keySlotBytes`). */
  const keySlotCache = (spec: ArrayQuantifiedCacheSpec, copies: number, cap: number): number =>
    spec.paramSlots.filter((slot) => keySlots.has(slot)).length * 4 * copies * keySlotBytes(cap);
  const compileInner = (entry: { readonly slot: number; readonly plan: Rel }) => {
    const referencedSet = new Set(collectRelParamSlots(entry.plan));
    // A key slot that nothing reads after all still has a join that fills it.
    for (const slot of joinKeySlots(entry.plan)) referencedSet.add(slot);
    if (ftsBySlot !== null) {
      for (const slot of [...referencedSet]) {
        const mapping = ftsBySlot.get(slot);
        if (mapping !== undefined) referencedSet.add(mapping.source);
      }
    }
    const referencedSlots = [...referencedSet].sort((a, b) => a - b);
    const slotMap = new Map<number, number>();
    for (let i = 0; i < referencedSlots.length; i++) {
      const parentSlot = at(referencedSlots, i);
      slotMap.set(parentSlot, i);
    }
    const remappedRoot =
      referencedSlots.length === 0 ? entry.plan : remapRelParamSlots(entry.plan, slotMap);
    const subParameters = referencedSlots.map((parentSlot) => at(plan.parameters, parentSlot));
    let subPlaceholderCount = 0;
    for (const parentSlot of referencedSlots) {
      if (parentSlot < plan.placeholderCount) subPlaceholderCount++;
    }
    const subClockSlot = plan.clockSlot !== null ? (slotMap.get(plan.clockSlot) ?? null) : null;
    let subFtsParameters: Array<{ readonly source: number; readonly slot: number }> | undefined;
    if (ftsBySlot !== null) {
      for (const parentSlot of referencedSlots) {
        const mapping = ftsBySlot.get(parentSlot);
        if (mapping === undefined) continue;
        (subFtsParameters ??= []).push({
          source: slotMap.get(mapping.source) ?? mapping.source,
          slot: slotMap.get(mapping.slot) ?? mapping.slot,
        });
      }
    }
    const subPlan: PhysicalPlan = {
      root: remappedRoot,
      columns: entry.plan.output,
      parameters: subParameters,
      placeholderCount: subPlaceholderCount,
      clockSlot: subClockSlot,
      ...(subFtsParameters !== undefined ? { ftsParameters: subFtsParameters } : {}),
      initPlans: [],
      catalogVersion: plan.catalogVersion,
      volatile: plan.volatile,
    };
    const fastInitSpec = options.fastPoint === false ? null : compileFastInitPlan(subPlan);
    return {
      slot: entry.slot,
      originalRoot: entry.plan,
      plan: subPlan,
      program: compilePlan(subPlan, options.controls),
      referencedSlots,
      slotMap,
      ...(fastInitSpec === null
        ? {}
        : {
            tryFastScalar: (parent: QueryRuntime) =>
              tryFastInitPlanSync(parent, subPlan, fastInitSpec, entry.slot, referencedSlots, true),
          }),
    };
  };
  const compiledInitPlans = plan.initPlans.map(compileInner);
  const compiledAttempts = (plan.pageAttempts ?? []).map((entry) => {
    const { attempt } = entry,
      { slotMap, ...compiled } = compileInner(entry);
    return {
      ...compiled,
      attempt: {
        ...attempt,
        limit: remapBoundSlot(attempt.limit, slotMap) ?? attempt.limit,
        outerLimit: remapBoundSlot(attempt.outerLimit, slotMap) ?? attempt.outerLimit,
      },
    };
  });
  const compiledCtePlans = (plan.ctePlans ?? []).map(compileInner);
  const ctePlanMap = new Map((plan.ctePlans ?? []).map((entry) => [entry.slot, entry.plan]));
  type CteTableRel = Extract<Rel, { op: "scan" | "keyLookup" | "indexRange" | "fetch" }>;
  const cteTableSources = new Map<number, CteTableRel>();
  if (ctePlanMap.size > 0) {
    const collectCteSources = (rel: Rel): void => {
      if (
        rel.op === "scan" ||
        rel.op === "keyLookup" ||
        rel.op === "indexRange" ||
        rel.op === "fetch"
      ) {
        cteTableSources.set(rel.id, rel);
      }
      for (const child of childrenOf(rel)) collectCteSources(child);
    };
    for (const cteRel of ctePlanMap.values()) collectCteSources(cteRel);
  }
  const withCteSizes = (base: Omit<InputSizes, "cte">): InputSizes => {
    if (ctePlanMap.size === 0) return base;
    const wrap = (visited: ReadonlySet<number>): InputSizes => ({
      ...base,
      cte(slot, column, coefficient) {
        const entry = ctePlanMap.get(slot);
        if (entry === undefined || visited.has(slot)) return null;
        const next = new Set(visited);
        next.add(slot);
        return columnInputBytes(entry, column, wrap(next), coefficient);
      },
    });
    return wrap(new Set());
  };
  const initSlots = new Set(compiledInitPlans.map((init) => init.slot));
  const volatileInitSlots = new Set<number>();
  for (const init of compiledInitPlans) {
    if (relContainsVolatile(init.originalRoot, volatileInitSlots)) {
      volatileInitSlots.add(init.slot);
    }
  }
  const planHasVolatile = relContainsVolatile(plan.root, volatileInitSlots);
  const admissions: Array<{
    rel: OperatorIdentity;
    minimum: number | ((cap: number, runtime: QueryRuntime) => number);
    owner: number;
    loanSlots: number;
    paramExtra?: (slotBytes: readonly number[]) => number;
  }> = [];
  const compoundColumns = new Map<number, number>();
  /**
   * Join output columns its consumer reads (absent: every column). The consumer is a direct
   * parent projection, or a parent inner join that passes on its own demand plus its keys.
   */
  const joinOutputDemand = new Map<number, ReadonlySet<number>>();
  let jsonRowsRead: ReadonlyMap<number, ReadonlySet<number>> | null = null;
  /** A semi, anti or mark join: its output is its left input's rows, and a flag. */
  const existence = ({ kind }: Extract<Rel, { op: "join" }>): boolean =>
    kind === "semi" || kind === "anti" || kind === "mark";
  /**
   * Columns of both inputs (`left ++ right`) a join's condition reads, or null where nothing the
   * join gathers can be left out: an outer join's, and one with a condition that also emits what
   * it gathers. An existence join gathers pairs for its condition alone.
   */
  const conditionColumns = (join: Extract<Rel, { op: "join" }>): ReadonlySet<number> | null => {
    const condition = [join.residual, join.filter ?? null].filter((expr) => expr !== null);
    if (existence(join)) return columnsRead(condition);
    const narrow = join.kind === "inner" || join.kind === "cross" || join.kind === "left";
    return narrow && condition.length === 0 ? new Set() : null;
  };
  /**
   * Columns of one stored input (`from` in `left ++ right`, `width` columns) that a join need not
   * gather: key-only columns it added past the input, and those nothing reads. A star rewrite
   * changes column types only, never positions.
   */
  const unusedOf = (join: Rel, from: number, width: number, storeWidth: number): number[] => {
    if (join.op !== "join") return [];
    const condition = conditionColumns(join);
    if (condition === null) return [];
    const read = existence(join) ? condition : joinOutputDemand.get(join.id);
    if (read === undefined && width >= storeWidth) return [];
    const out: number[] = [];
    for (let c = 0; c < storeWidth; c++) {
      if (c >= width || (read !== undefined && !read.has(from + c))) out.push(c);
    }
    return out;
  };
  const compoundCopies = new Map<number, number>();
  const rowCounters = new WeakMap<QueryRuntime, Map<number, RowCounter>>();
  const indexFetchOwners = new Set<number>();
  /** Dynamic `= ANY(...)` lookups whose optional sizing pass already proved selectivity overflow. */
  const arrayLookupOverflows = new WeakMap<QueryRuntime, Map<number, number>>();
  const arrayLookupLocators = new WeakMap<QueryRuntime, Map<number, Float64Array>>();
  const isPureArrayLookup = (rel: IndexRel, runtime: QueryRuntime): boolean =>
    rel.op === "keyLookup" &&
    rel.arrayKeys !== undefined &&
    (rel.keys[0]?.length ?? 0) === 0 &&
    rel.arrayKeys.type.kind === "array" &&
    (rel.arrayKeys.op === "literal" ||
      (rel.arrayKeys.op === "param" &&
        !runtime.params.pendingInitSlots?.has(rel.arrayKeys.slot) &&
        rel.arrayKeys.slot < plan.parameters.length));
  /** Lookups of keys the query lists whose memory was sized for a scan in their place. */
  const scannableLookups = new WeakMap<QueryRuntime, Set<number>>();
  /** Point and range lookups whose fetch is sized over only the segments their keys name. */
  const lookupSizing = new Map<
    number,
    {
      rel: IndexRel;
      keyMinimum: (runtime: QueryRuntime) => number;
      usesDeferredSlot: boolean;
    }
  >();
  interface IndexWorkspace {
    identity: OperatorIdentity;
    members: Array<{
      owner: number;
      rel: Extract<Rel, { op: "keyLookup" | "indexRange" }>;
      minimum: (cap: number, runtime: QueryRuntime) => number;
    }>;
    grants: WeakMap<QueryRuntime, MaybePromise<Grant>>;
  }
  const indexKeyPlans = new Map<number, IndexWorkspace>();
  const indexActive = new WeakMap<QueryRuntime, ReadonlySet<number>>();
  // These producers are serial: join builds its right input before probing its
  // left, and every wrapper completes its child before another producer starts. An
  // aggregation reads its input to the end before it emits, and a later phase of it reads
  // what it spilled, not the input again; the row counter only passes batches on.
  // Recursion, buffering windows and volatile plans retain independent workspaces.
  const serialIndexes = (rel: Rel): boolean => {
    if (["scan", "values", "input", "keyLookup", "indexRange"].includes(rel.op)) return true;
    if (rel.op === "join") return serialIndexes(rel.left) && serialIndexes(rel.right);
    if (rel.op === "setOp")
      return rel.kind === "except" && rel.inputs.length === 2 && rel.inputs.every(serialIndexes);
    if (rel.op === "window") return numbersRows(rel) && serialIndexes(rel.input);
    if (
      ["filter", "project", "aggregate", "sort", "limit", "modify"].includes(rel.op) &&
      "input" in rel
    )
      return serialIndexes(rel.input);
    return false;
  };
  const shareIndexes = !plan.volatile && serialIndexes(plan.root);
  let sharedIndexWorkspace: IndexWorkspace | null = null;
  /** Joins of a recursive step whose build side stays for the whole recursion. */
  const recursiveJoins = new Map<
    number,
    { readonly rel: Extract<Rel, { op: "recursive" }>; readonly shape: RecursiveStep }
  >();
  /** Those of a step that runs once per level: opens the join, then runs every level. */
  const keptJoinRecipes = new Map<
    number,
    (runtime: QueryRuntime, levels: () => MaybePromise<void>) => MaybePromise<void>
  >();
  const recursiveShares = new Map<number, { readonly owner: number; readonly columns: number }>();
  /** The running recursions of an execution, by work table. */
  const recursions = new WeakMap<QueryRuntime, Map<number, Recursion>>();
  /** A kept join's build side for one key, by join (exec/join-lookup.ts). */
  const recursiveLookups = new Map<number, Rel>();
  /** Parameter slots past the plan's own, for the keys of those lookups. */
  let localSlots = plan.parameters.length;
  for (const { slot } of plan.initPlans) localSlots = Math.max(localSlots, slot + 1);
  const optionalIndexSorts = new Map<number, (runtime: QueryRuntime) => boolean>();
  const sortRows = new Map<
    number,
    {
      input: Rel;
      exprs: readonly ScalarExpr[];
      types: readonly PhysicalType[];
      keys: readonly SortColumn[];
      held: boolean;
    }
  >();
  const keyedInputs = new Map<
    number,
    ReadonlyArray<{
      input: Rel;
      exprs: readonly ScalarExpr[];
      repeats: ReadonlyMap<number, number>;
    }>
  >();
  const variableColumns = (input: readonly PhysicalType[]) =>
    Math.max(
      1,
      input.filter((type) =>
        ["text", "bytes", "json", "array", "enum", "decimal"].includes(type.kind),
      ).length,
    );
  /** Operators that read one of their inputs to its end before the next. */
  const inTurn = new Set<number>();
  /** Non-recursive joins eligible for runtime probe-first batched index lookup. */
  const probeFirstCandidates = new Set<number>();
  /** Whether probe-first lookup is active for a given execution (off when memory is tight). */
  const probeFirstActive = new WeakMap<QueryRuntime, boolean>();
  const fixed = (
    rel: OperatorIdentity,
    minimum: number | ((cap: number, runtime: QueryRuntime) => number),
    owner = rel.id,
    loanSlots = 0,
    paramExtra?: (slotBytes: readonly number[]) => number,
  ) =>
    admissions.push({
      rel,
      minimum,
      owner,
      loanSlots,
      ...(paramExtra === undefined ? {} : { paramExtra }),
    });
  let nextPhysicalId = 0;
  const potentialHybridIds = new Set<number>();
  const fts = new FtsPlan(plan);
  const findIds = (rel: Rel): void => {
    if (!plan.volatile && (rel.op === "aggregate" || rel.op === "distinct"))
      potentialHybridIds.add(rel.id);
    fts.inspect(rel);
    nextPhysicalId = Math.max(nextPhysicalId, rel.id + 1);
    for (const child of childrenOf(rel)) findIds(child);
  };
  findIds(plan.root);
  const readSources = new Map<number, ReadSource>();
  /** The table scans of the plan, and how many columns the filter of each reads. */
  const scanFilterColumns = new Map<number, number>();
  const starPlanners = new Map<
    number,
    { shape: StarDictionaryShape; identity: OperatorIdentity }
  >();
  const starCompilers = new Map<number, number>();
  /** The bytes that a join's compact buffers save (`HashJoinSpec.compact`). */
  const compactSavings = new Map<number, number>();
  const starChoices = new WeakMap<
    QueryRuntime,
    { shape: StarDictionaryShape; identity: OperatorIdentity; bound: StarBound }
  >();
  const starBooks = new WeakMap<QueryRuntime, StarDictionaryBooks>();
  const scanTopN = new WeakMap<QueryRuntime, Map<number, ScanTopNHint>>();
  const withScanTopN = <T>(
    runtime: QueryRuntime,
    scanId: number,
    hint: ScanTopNHint | null,
    run: () => MaybePromise<T>,
  ): MaybePromise<T> => {
    if (hint === null) return run();
    let map = scanTopN.get(runtime);
    if (map === undefined) {
      map = new Map<number, ScanTopNHint>();
      scanTopN.set(runtime, map);
    }
    const prev = map.get(scanId);
    map.set(scanId, hint);
    const restore = (): void => {
      if (prev === undefined) map.delete(scanId);
      else map.set(scanId, prev);
    };
    try {
      const res = run();
      if (isPromise(res)) return res.finally(restore);
      restore();
      return res;
    } catch (error) {
      restore();
      throw error;
    }
  };
  const topNScanTarget = (
    rel: Extract<Rel, { op: "sort" }>,
  ): {
    readonly scanId: number;
    readonly column: number;
    readonly probes: readonly ScalarExpr[];
  } | null => {
    const first = rel.keys[0];
    if (first?.expr.op !== "column") return null;
    const probes: ScalarExpr[] = [];
    const safe = (expr: ScalarExpr): boolean => collectTopNConstProbes(expr, initSlots, probes);
    if (!rel.keys.every((key) => safe(key.expr))) return null;
    let col = first.expr.index;
    let cur: Rel = rel.input;
    for (;;) {
      if (cur.op === "project") {
        if (!cur.exprs.every(safe)) return null;
        const expr = cur.exprs[col];
        if (expr?.op !== "column") return null;
        col = expr.index;
        cur = cur.input;
      } else if (cur.op === "filter") {
        if (!safe(cur.predicate)) return null;
        cur = cur.input;
      } else if (cur.op === "scan") {
        if (cur.filter !== null && !safe(cur.filter)) return null;
        if (col < 0 || col >= cur.columns.length) return null;
        const field = cur.output[col];
        if (field === undefined || !samePhysicalType(field.type, first.expr.type)) return null;
        return { scanId: cur.id, column: col, probes };
      } else {
        return null;
      }
    }
  };
  const starRel = (runtime: QueryRuntime, rel: Rel): Rel =>
    starChoices.get(runtime)?.shape.typed.get(rel.id) ?? rel;
  const jsonWorkspaces = new Map<number, number>();
  const jsonParamSlots = new Map<number, ReadonlySet<number>>();
  const jsonWidths = new WeakMap<QueryRuntime, number>();

  // Late sort gives the logical scan's ID to its narrow key reader; the identity projection's
  // fetch source keeps the logical column ordinals. Sizing walks the logical plan, so every
  // source column it names resolves there.
  const lateResultSources = new Map<number, number>();
  const lateParamSorts: Array<Extract<Rel, { op: "sort" }>> = [];
  const sourceOf = (logical: number) => lateResultSources.get(logical) ?? logical;
  const ids = new Set<number>();
  // A terminal names-only projection forwards export ownership while retaining profile counts.
  const exportOwners = new WeakMap<Operator, ResultSink>();
  const groupTops = new Map<number, GroupTopNSpec>();
  let domainPlans = 0;
  interface AggregateStrategy {
    readonly kind: "hash" | "domain" | "external" | "hybrid" | "restore";
    readonly minimum: number;
    readonly loans: number;
  }
  const aggregateChoices = new WeakMap<QueryRuntime, Map<number, AggregateStrategy>>();
  const percentileChoices = new WeakMap<
    QueryRuntime,
    Map<number, { bound: PercentileBound; minimum: number }>
  >();
  const percentilePlanners = new Map<
    number,
    {
      rel: Extract<Rel, { op: "aggregate" }>;
      input: readonly PhysicalType[];
      compiler: number;
      shape: NonNullable<ReturnType<typeof dictionaryHashShape>>;
    }
  >();
  type Cut =
    | { readonly kind: "aggregate"; readonly rel: number; readonly phase: HybridPhase }
    | { readonly kind: "json"; readonly rel: number; readonly phase: JsonPhase };
  /** `ReadBound.progress` of the widest row the producer behind `cut` hands on; null: unknown. */
  const restoredProgress = (cut: Cut): number | null => {
    if (cut.kind === "json") return 4 * cut.phase.retainedBytes;
    const aggregate = aggregatePlanners.get(cut.rel)?.rel;
    const { columnBytes, callBytes } = cut.phase;
    if (aggregate === undefined || columnBytes === undefined || callBytes === undefined)
      return null;
    let row = 0;
    for (const key of aggregate.groupBy) {
      const type = aggregate.input.output[key]?.type;
      if (type === undefined) return null;
      if (type.kind === "uuid") continue;
      const bytes = declaredDecimalBytes(type) ?? columnBytes[key] ?? -1;
      if (bytes < 0) return null;
      row += bytes;
    }
    for (const [index, call] of aggregate.aggregates.entries()) {
      // The rows still to come can make a longer value than any seen. An extreme of a column is as
      // wide as its widest input, and a sum has at most 19 digits more than the numbers it adds.
      const [arg] = call.args;
      if (call.type.kind === "decimal") {
        const bytes = arg === undefined ? null : declaredDecimalBytes(arg.type);
        if (bytes === null || !["sum", "avg", "min", "max"].includes(call.fn)) return null;
        row += bytes + 64;
        continue;
      }
      if (!simpleAggregateType(call.type) && call.type.kind !== "uuid") return null;
      if (call.type.kind === "text" || call.type.kind === "bytes") {
        const bytes = arg?.op === "column" ? (columnBytes[arg.index] ?? -1) : -1;
        if ((call.fn !== "min" && call.fn !== "max") || bytes < 0) return null;
        row += Math.max(bytes, callBytes[index] ?? 0);
      }
    }
    return 4 * row;
  };
  const closePhase = (phase: HybridPhase | JsonPhase): Promise<void> =>
    "checkpoint" in phase ? closeHybridPhase(phase) : closeJsonPhase(phase);
  const jsonPlanners = new Map<number, number>();
  const jsonAggregateRecipes = new Map<
    number,
    {
      minimum: number;
      loans: number;
      rel: Extract<Rel, { op: "aggregate" }>;
      input: readonly PhysicalType[];
    }
  >();
  const jsonCapacities = new WeakMap<QueryRuntime, Map<number, number>>();
  const jsonFrontier = new WeakMap<QueryRuntime, number | null>();
  const nativeParentIds = new Set<number>();
  const jsonDescendants = new Set<number>();
  const hybridDescendants = new Set<number>();
  const findPhases = (rel: Rel): { readonly json: boolean; readonly hybrid: boolean } => {
    let json =
      (!isDirect(rel) &&
        ((rel.op === "project" && rel.exprs.some(expandingJsonExpression)) ||
          (rel.op === "filter" && expandingJsonExpression(rel.predicate)))) ||
      (rel.op === "aggregate" && rel.aggregates.some(isJsonAggregate));
    let hybrid = potentialHybridIds.has(rel.id);
    // The arms of a recursion run again for each level, so no phase can be cut inside them
    // (`phaseRetainingParents` stops there too).
    if (rel.op !== "recursive")
      for (const input of childrenOf(rel)) {
        const child = findPhases(input);
        json = child.json || json;
        hybrid = child.hybrid || hybrid;
      }
    if (json) jsonDescendants.add(rel.id);
    if (hybrid) hybridDescendants.add(rel.id);
    return { json, hybrid };
  };
  findPhases(plan.root);
  // Ordinary plans without possible JSON/hybrid cuts need no retention metadata.
  const {
    supported: phaseParents,
    excepts: exceptParents,
    joins: joinParents,
    windows: windowParents,
    unions: unionParents,
  } = jsonDescendants.size > 0 || potentialHybridIds.size > 0
    ? phaseRetainingParents(plan.root)
    : {
        supported: new Set<number>(),
        excepts: new Map<number, ReadonlySet<number>>(),
        joins: new Map<number, ReadonlySet<number>>(),
        windows: new Map<number, ReadonlySet<number>>(),
        unions: new Map<number, ReadonlySet<number>>(),
      };
  const unionAllRecipes = new Set<number>();
  const checkpointableWindows = new Set<number>();
  const registerPhaseProducer = (id: number): void => {
    for (const window of windowParents.get(id) ?? []) checkpointableWindows.add(window);
  };
  interface Phases {
    resume: Cut | null;
    pending: Cut | null;
    readonly excepts: Map<number, ExceptOperator>;
    readonly retained: Map<number, ExceptCheckpoint>;
    readonly joins: Map<number, HashJoin>;
    readonly windows: Map<number, WindowOperator>;
    readonly unions: Map<number, UnionAllOperator>;
    readonly savedJoins: Map<number, JoinCheckpoint>;
    readonly savedWindows: Map<number, WindowCheckpoint>;
    readonly savedUnions: Map<number, UnionAllCheckpoint>;
  }
  const phases = new WeakMap<QueryRuntime, Phases>();
  const armCanCut = (runtime: QueryRuntime, node: Rel): boolean => {
    const live = indexActive.get(runtime);
    if (live !== undefined && !live.has(node.id)) return false;
    const state = phases.get(runtime);
    const cut = state?.resume ?? null;
    if (node.id === cut?.rel) return cut.kind === "json" ? !cut.phase.emit : false;
    if (jsonPlanners.has(node.id)) return true;
    if (aggregateChoices.get(runtime)?.get(node.id)?.kind === "hybrid") return true;
    if ("inputs" in node) {
      const unionAll = node.kind === "union" && node.all;
      const start = unionAll
        ? (state?.unions.get(node.id)?.completedArms ??
          state?.savedUnions.get(node.id)?.completedArms ??
          0)
        : 0;
      for (let i = start; i < node.inputs.length; i++) {
        if (
          !unionAll &&
          i === 0 &&
          (state?.excepts.get(node.id)?.leftComplete || state?.retained.get(node.id)?.leftDone)
        )
          continue;
        const child = node.inputs[i];
        if (child && armCanCut(runtime, child)) return true;
      }
      return false;
    }
    if ("left" in node && "right" in node) {
      if (
        !(
          state?.joins.get(node.id)?.buildComplete || state?.savedJoins.get(node.id)?.buildComplete
        ) &&
        armCanCut(runtime, node.right)
      )
        return true;
      return armCanCut(runtime, node.left);
    }
    if ("input" in node) return armCanCut(runtime, node.input);
    return false;
  };
  const checkpointRetainingParents = async (state: Phases, cutRelId: number): Promise<void> => {
    for (const [id, parent] of state.excepts) {
      // A descendant may still be returning from finish(), awaiting this
      // cut. Only retaining ANCESTORS belong to this continuation.
      if (!exceptParents.get(cutRelId)?.has(id)) continue;
      const saved = await parent.checkpoint(),
        prior = state.retained.get(id);
      state.retained.set(id, saved);
      await prior?.records.close();
    }
    // Publish every saved owner BEFORE closing the old one or awaiting retirement.
    // Actors remain live until graph unwind; only ancestor IDs participate.
    for (const [id, parent] of state.joins) {
      if (!joinParents.get(cutRelId)?.has(id)) continue;
      const saved = await parent.checkpoint(),
        prior = state.savedJoins.get(id);
      state.savedJoins.set(id, saved);
      await prior?.close();
    }
    for (const [id, parent] of state.windows) {
      if (!windowParents.get(cutRelId)?.has(id)) continue;
      const saved = await parent.checkpoint(),
        prior = state.savedWindows.get(id);
      state.savedWindows.set(id, saved);
      await prior?.close();
    }
    for (const [id, parent] of state.unions) {
      if (!unionParents.get(cutRelId)?.has(id)) continue;
      const saved = await parent.checkpoint(),
        prior = state.savedUnions.get(id);
      state.savedUnions.set(id, saved);
      await prior?.close();
    }
  };

  // Both producer kinds use the same ancestor graph and native checkpoint ownership.
  const phaseCapable = new Set<number>();
  const markPhases = (rel: Rel): void => {
    if (phaseParents.has(rel.id) && (rel.op === "aggregate" || rel.op === "distinct"))
      phaseCapable.add(rel.id);
    for (const child of childrenOf(rel)) markPhases(child);
  };
  markPhases(plan.root);
  const aggregatePlanners = new Map<
    number,
    {
      readonly rel: Extract<Rel, { op: "aggregate" }>;
      readonly input: readonly PhysicalType[];
      readonly compiler: number;
      readonly output: AggregateOptions;
      readonly external: AggregateStrategy;
      readonly hybrid: AggregateStrategy | null;
      readonly fixed: boolean;
      readonly hashMinimum: number;
      readonly restore: AggregateStrategy;
      readonly scalar: number | null;
      readonly dictionary: ReturnType<typeof dictionaryHashShape>;
      readonly domain: ReturnType<typeof domainSource>;
    }
  >();
  // SQL SELECT * may retain an identity projection for output names. It neither retains
  // source batches nor re-reads them; computed/reordered projections and other consumers stop here.
  let terminalInput = plan.root;
  while (
    terminalInput.op === "project" &&
    terminalInput.exprs.length === terminalInput.input.output.length &&
    terminalInput.exprs.every((expr, k) => expr.op === "column" && expr.index === k)
  )
    terminalInput = terminalInput.input;
  /** The recipes of a kept join's index lookups, or null when it has none. */
  const lookupRecipe = (rel: Extract<Rel, { op: "join" }>) => {
    const { lookup } = rel,
      scan = lookupScan(rel.right);
    if (lookup === undefined || scan === null || plan.volatile) return null;
    const slots = lookup.keys.map(() => localSlots++),
      { side, found } = lookupSide(rel, slots, () => nextPhysicalId++),
      find = prepare(side),
      identity: OperatorIdentity = { id: nextPhysicalId++, op: "join", profileAs: rel },
      minimum = lookupMinimumBytes(slots.length);
    recursiveLookups.set(rel.id, side);
    // Its keys have no value before the first level, so nothing narrows what a lookup may read.
    lookupSizing.delete(found.id);
    fixed(identity, minimum, rel.id);
    return {
      gate: (
        runtime: QueryRuntime,
        join: HashJoin,
        build: Operator,
        keys: { readonly indexes: readonly number[] },
        whole: () => MaybePromise<void>,
      ) =>
        new JoinLookup({
          join,
          build,
          whole,
          keys: lookup.keys.map((key) => at(keys.indexes, key)),
          admit: () => runtime.admit(`join#${String(identity.id)}`, minimum, true, identity),
          limits: async (grant) =>
            recursionLookupLimits((await runtime.table(scan.tableId, grant)).liveRowCount),
          async find(key, sink) {
            for (const [k, slot] of slots.entries()) runtime.setLocalParameter(slot, at(key, k));
            const profile = runtime.profile(found),
              before = profile.rowsOut;
            await runtime.repeat(() => find(runtime, sink, []));
            const rows = profile.rowsOut - before;
            // They stand for the side's scan, which may never run.
            runtime.profile(scan).rowsOut += rows;
            return rows;
          },
        }),
    };
  };
  const prepare = (rel: Rel, pageScan = false): Recipe => {
    const own = prepareOwn(rel, pageScan);
    // Values that grow are computed in phases, whose order counts on each producer to run
    // (`jsonFrontier`).
    if (rel.op !== "project" || rel.attempt === undefined || jsonDescendants.has(rel.id))
      return own;
    const slot = rel.attempt;
    return (runtime, downstream, stops, rowsNeeded) =>
      then(runtime.pageRows(slot), (rows) =>
        rows === null
          ? own(runtime, downstream, stops, rowsNeeded)
          : rows.read(
              counted(runtime, rel, downstream),
              () => stops.some((stop) => stop()),
              runtime.signal,
            ),
      );
  };
  const prepareOwn = (rel: Rel, pageScan: boolean): Recipe => {
    if (rel.op === "sort" && !rel.withTies && windowSuppliesOrder(rel.input, rel.keys))
      rel = { ...rel, op: "limit" };

    if (ids.has(rel.id))
      throw new UnsupportedPlanError("a repeated relational operator id", { construct: "plan" });
    ids.add(rel.id);
    switch (rel.op) {
      case "modify": {
        if (!["insert", "update", "delete", "upsert", "merge", "truncate"].includes(rel.kind))
          throw new UnsupportedPlanError("modify kind or RETURNING", { construct: "modify" });
        if (rel.kind === "truncate") {
          if (rel.returning !== null)
            throw new UnsupportedPlanError("modify kind or RETURNING", { construct: "modify" });
          if (inputOnly && rel === plan.root) return prepare(rel.input);
          return (runtime, downstream) =>
            then(runTruncate(runtime, rel), () => downstream.finish());
        }
        const child = prepare(rel.input);
        if (inputOnly && rel === plan.root) return child;
        // A DELETE of every row drops the storage where nothing needs its rows (`clearTable`).
        const orClear = (visit: Recipe): Recipe =>
          rel.everyRow !== true
            ? visit
            : (runtime, downstream, stops) =>
                then(clearTable(runtime, rel), (rows) => {
                  if (rows === null) return visit(runtime, downstream, stops);
                  runtime.counts.deleted += rows;
                  return downstream.finish();
                });
        if (
          rel.returning !== null ||
          rel.kind === "upsert" ||
          rel.kind === "merge" ||
          rel.usesRules ||
          tracksTargets(rel)
        ) {
          if (
            rel.returning !== null &&
            rel.kind !== "insert" &&
            rel.kind !== "upsert" &&
            !rel.oldRow
          )
            throw new UnsupportedPlanError("RETURNING needs the original statement row");
          const shape =
            rel.kind === "merge"
              ? { start: 0, width: rel.input.output.length, types: types(rel.input) }
              : returningShape(rel);
          const exprs = rel.returning ?? [];
          const compiler =
            (rel.kind === "upsert"
              ? upsertMetadata(rel) + upsertWorkspace(rel)
              : rel.kind === "merge"
                ? mergeMetadata(rel) + mergeWorkspace(rel)
                : returningMetadata(rel)) +
            measureCompilerBuffers(
              compilation,
              shape.types,
              MODIFY_ROWS,
              (context) => {
                new RowExpressionHost(context.arena);
                if (rel.kind === "upsert") {
                  context.arena.flat({ kind: "locator", tableId: rel.tableId });
                  new UpsertExpressions(rel, { ...context, input: upsertTypes(rel) });
                } else if (rel.kind === "merge") {
                  context.arena.flat({ kind: "locator", tableId: rel.tableId });
                  new MergeExpressions(rel, context);
                }
                return new ProjectOperator(exprs, context, DISCARD);
              },
              (operator) => operator.abort(undefined),
            );
          const hasReturning = rel.returning !== null;
          const isDirectBatchInput = (node: Rel): boolean =>
            node.op === "input" || (node.op === "project" && isDirectBatchInput(node.input));
          const directBatchCandidate =
            (rel.kind === "insert" || rel.kind === "upsert") &&
            !hasReturning &&
            rel.onRepeat !== "first" &&
            plan.initPlans.length === 0 &&
            isDirectBatchInput(rel.input);
          const isDirectBatchModify = (runtime: QueryRuntime): boolean => {
            if (!directBatchCandidate) return false;
            const catalog = runtime.request.statement?.catalog;
            if (catalog !== undefined) {
              if (catalog.triggers.some((t) => t.tableId === rel.tableId)) return false;
              const table = catalog.table(rel.tableId);
              if (table?.foreignKeys.some((fk) => fk.parentTableId === rel.tableId)) return false;
            }
            return true;
          };
          const poolBase =
            compiler +
            modifySpoolBytes(rel.input.output.length) +
            (hasReturning ? modifySpoolBytes(rel.output.length) : 0);
          // Keep spill write-batch credit on `grant` outside `Pool` so bounded modify grants
          // (`#readBounds.has(rel.id)`) fund `ModifySpool`'s write batch without relying on
          // unbounded `extra` growth. Without RETURNING this reuses the 256 KiB previously
          // reserved for the unused `returned` spool (zero net minimum increase).
          const spillBatchBytes = hasReturning
            ? MODIFY_SPOOL_BATCH_BYTES + MODIFY_SPOOL_RETURN_BATCH_BYTES
            : MODIFY_SPOOL_BATCH_BYTES;
          const poolMinimum = (runtime: QueryRuntime) =>
            poolBase + (runtime.request.rowRules?.minimumBytes() ?? 0);
          const minimum = (runtime: QueryRuntime) => poolMinimum(runtime) + spillBatchBytes;
          compoundColumns.set(
            rel.id,
            Math.max(variableColumns(types(rel.input)), variableColumns(types(rel))),
          );
          compoundCopies.set(
            rel.id,
            2 * (variableColumns(types(rel)) + variableColumns(types(rel.input))),
          );
          fixed(rel, (_cap, runtime) => minimum(runtime));
          return orClear((runtime, _downstream, stops) => {
            requireModifyRuntime(runtime, rel);
            if (rel.kind === "upsert") {
              const table = runtime.request.statement?.catalog.table(rel.tableId);
              const conflict = rel.onConflict;
              if (
                table &&
                conflict?.assignments.some((assignment) =>
                  table.indexes.some(
                    (index) =>
                      (index.id === table.primaryKey || conflict.arbiters.includes(index.id)) &&
                      index.columnIds.includes(assignment.column),
                  ),
                )
              )
                throw new UnsupportedPlanError(
                  "ON CONFLICT DO UPDATE that sets a column of the primary key or of the conflict key: change the key with an UPDATE",
                );
            }
            return then(
              runtime.admit(`modify#${String(rel.id)}`, minimum(runtime), true, rel),
              (grant) => {
                if (!(grant instanceof ReservedGrant))
                  throw new TypeError("RETURNING needs atomic phase admission");
                const release = grant.holdClose();
                returnIdleOnReclaim(grant);
                const pool = new Pool(new Charge(grant), poolMinimum(runtime));
                const classifyModifyRefusal = (missing: number, available: number): never =>
                  throwExpressionAdmissionError(
                    runtime,
                    grant,
                    grant.label,
                    missing,
                    grant.allocated + missing,
                    Math.max(0, missing - available),
                    false,
                    0,
                    false,
                  );
                const direct = isDirectBatchModify(runtime);
                const input = direct
                  ? null
                  : new ModifySpool(
                      types(rel.input),
                      grant,
                      runtime.request.spill,
                      runtime.request.queryId,
                      runtime.signal,
                      pool,
                      2 +
                        (2 * variableColumns(types(rel))) /
                          Math.max(1, variableColumns(types(rel.input))) +
                        (runtime.request.rowRules?.progressCopies() ?? 0) /
                          Math.max(1, variableColumns(types(rel.input))),
                      classifyModifyRefusal,
                    );
                const returned = hasReturning
                  ? new ModifySpool(
                      types(rel),
                      grant,
                      runtime.request.spill,
                      runtime.request.queryId,
                      runtime.signal,
                      pool,
                      2,
                      classifyModifyRefusal,
                      undefined,
                      true,
                    )
                  : null;
                const arena = new OutputArena(pool, MODIFY_ROWS);
                const rowHost = new RowExpressionHost(arena, {
                  signal: runtime.signal,
                  grow: grantGrow(grant),
                  onRefuse: classifyModifyRefusal,
                });
                const statement = runtime.request.statement;
                const table = statement?.catalog.table(rel.tableId);
                if (!statement || !table) throw new TypeError("Missing RETURNING statement/table");
                const context: CompileContext = {
                  arena,
                  input: shape.types,
                  params: { slots: [] },
                  resolveCall,
                  sequences: runtime.request.sequences,
                  sequenceSession: runtime.request.sequenceSession,
                  recordSequenceLsn: (lsn) => runtime.recordSequenceLsn(lsn),
                };
                let writer: UpsertWriter | ReturningWriter | MergeWriter;
                try {
                  runtime.request.rowRules?.bind(
                    pool,
                    runtime.signal,
                    runtime.request.spill,
                    runtime.request.queryId,
                    { pool, grant },
                    targetSetRoom(runtime),
                  );
                  writer =
                    rel.kind === "upsert"
                      ? new UpsertWriter(
                          rel,
                          statement,
                          table,
                          context,
                          returned ?? _downstream,
                          pool,
                          grant,
                          runtime.request.reads,
                          runtime.signal,
                          runtime.counts,
                          runtime.request.rowRules,
                          rowHost,
                        )
                      : rel.kind === "merge"
                        ? new MergeWriter(
                            rel,
                            statement,
                            table,
                            context,
                            _downstream,
                            pool,
                            grant,
                            runtime.signal,
                            runtime.counts,
                            runtime.request.rowRules,
                            rowHost,
                          )
                        : new ReturningWriter(
                            rel,
                            statement,
                            table,
                            context,
                            returned ?? _downstream,
                            runtime.signal,
                            runtime.counts,
                            runtime.request.rowRules,
                            pool,
                            grant,
                            rel.uniqueTargets === true,
                            rowHost,
                          );
                } catch (error) {
                  return (async () => {
                    try {
                      await input?.close();
                      await returned?.close();
                    } finally {
                      arena.close();
                      try {
                        await runtime.request.rowRules?.close();
                      } finally {
                        pool.close();
                        release();
                        grant.close();
                      }
                    }
                    throw error;
                  })();
                }
                const handoff = input === null ? directModifyHandoff(writer) : null;
                const spool = handoff?.spool ?? input;
                const sink = handoff?.sink ?? input;
                if (spool === null || sink === null)
                  throw new TypeError("Missing modification sink");
                let retired: Promise<void> | null = null,
                  closed: Promise<void> | null = null;
                const retireInput = () =>
                  (retired ??= (async () => {
                    await writer.close();
                    await input?.close();
                    arena.close();
                  })());
                const close = () =>
                  (closed ??= (async () => {
                    try {
                      await retireInput();
                      await returned?.close();
                    } finally {
                      try {
                        await runtime.request.rowRules?.close();
                      } finally {
                        pool.close();
                        release();
                        grant.close();
                      }
                      runtime.modification = null;
                    }
                  })());
                runtime.modification = {
                  spool,
                  writer,
                  ...(returned === null ? {} : { returned }),
                  retireInput,
                  close,
                };
                runtime.onAbort((reason) => writer.abort(reason));
                return child(runtime, sink, stops);
              },
            );
          });
        }
        return orClear((runtime, downstream, stops) => {
          requireModifyRuntime(runtime, rel);
          const statement = runtime.request.statement;
          if (statement === null) throw new TypeError("modify requires a statement");
          const writer = statement.table(rel.tableId, {
            assigned: rel.assigned,
            onRepeat: rel.onRepeat,
            uniqueTargets: rel.uniqueTargets === true,
            ...(rel.kind !== "insert" && rel.uniqueTargets !== true
              ? { requireTrackedTargets: true }
              : {}),
          });
          let pending: Promise<void> | null = null;
          const sink: Operator = {
            push(batch, transfer) {
              runtime.signal.throwIfAborted();
              const kind = rel.kind as "insert" | "update" | "delete";
              let count: MaybePromise<number>;
              try {
                count = writer[kind](batch, null);
              } catch (error) {
                transfer?.release();
                throw error;
              }
              const record = (n: number) => {
                runtime.counts[
                  kind === "insert" ? "inserted" : kind === "update" ? "updated" : "deleted"
                ] += n;
                transfer?.release();
              };
              if (count instanceof Promise) {
                const inflight = count.then(
                  (n) => {
                    if (pending === inflight) pending = null;
                    record(n);
                  },
                  (error: unknown) => {
                    if (pending === inflight) pending = null;
                    transfer?.release();
                    throw error;
                  },
                );
                pending = inflight;
                return "blocked";
              }
              record(count);
              return "ready";
            },
            ready: () => pending ?? Promise.resolve(),
            finish: () =>
              pending !== null ? pending.then(() => downstream.finish()) : downstream.finish(),
            abort: (reason) => downstream.abort(reason),
          };
          const spool = runtime.modifyOutput?.(sink);
          if (!spool) throw new TypeError("Missing modification input spool");
          if (spool === sink) runtime.dispose(() => pending?.catch(() => undefined));
          return child(runtime, spool, stops);
        });
      }
      case "keyLookup":
      case "indexRange": {
        // Native index sources join the same whole-query reservation as scans. Key
        // materialisation/cursor and row-fetch loans are distinct: a live encoded
        // bound must never own the fetch borrower's only progress slot.
        if (
          options.keyOrder === true &&
          rel.op === "indexRange" &&
          rel.lower === null &&
          rel.upper === null &&
          !rel.emitLocator
        ) {
          const shape: IndexShape = {
            tableId: rel.tableId,
            columns: rel.columns,
            types: types(rel),
            source: { id: nextPhysicalId++, op: "indexRange", profileAs: rel },
            fetch: rel,
            restore: { id: nextPhysicalId++, op: "sort", profileAs: rel },
            descending: rel.descending,
            cursor: { id: nextPhysicalId++, op: "indexRange", profileAs: rel },
          };
          const placeholders = indexMinimums(shape, 1);
          for (let i = 0; i < placeholders.length; i++) {
            const entry = placeholders[i];
            if (!entry) throw new Error("index minimum");
            fixed(entry.rel, (cap) => indexMinimums(shape, cap)[i]?.minimum ?? 0, rel.id);
          }
          // Its cursor joins the query's complete admission (key-order.ts `IndexShape.cursor`).
          const cursor = shape.cursor;
          if (cursor)
            fixed(
              cursor,
              (_cap, runtime) => legacyCursorMinimum(runtime, shape, rel.indexId),
              rel.id,
            );
          return (runtime, sink, stops, demand) =>
            runIndexOrder(runtime, sink, shape, rel.indexId, null, 0, demand, () =>
              stops.some((stop) => stop()),
            );
        }
        const input = types(rel).slice(0, rel.columns.length);
        let compiler = 0;
        const measuredTuples =
          rel.op === "keyLookup" && rel.fallbackRange !== undefined
            ? [
                ...indexTuples(rel),
                ...(rel.fallbackRange.lower?.keys ? [rel.fallbackRange.lower.keys] : []),
                ...(rel.fallbackRange.upper?.keys ? [rel.fallbackRange.upper.keys] : []),
              ]
            : indexTuples(rel);
        for (const tuple of measuredTuples)
          compiler = Math.max(
            compiler,
            measureCompilerBuffers(
              compilation,
              [],
              1,
              (context) => {
                if (tuple.some(jsonExpression)) new RowExpressionHost(context.arena);
                return tuple.map((expr) => compileExpr(expr, context));
              },
              () => undefined,
            ),
          );
        const keyMinimum = (_cap: number, runtime: QueryRuntime) =>
          indexMetadata(rel) + compiler + 16384 + cursorMinimum(runtime, rel);
        let workspace = shareIndexes ? sharedIndexWorkspace : null;
        if (workspace === null) {
          workspace = {
            identity: { id: nextPhysicalId++, op: rel.op, profileAs: rel },
            members: [],
            grants: new WeakMap(),
          };
          const group = workspace;
          indexKeyPlans.set(group.identity.id, group);
          if (shareIndexes) sharedIndexWorkspace = group;
          fixed(
            group.identity,
            (cap, runtime) => {
              const live = indexActive.get(runtime);
              let bytes = 0;
              for (const member of group.members)
                if (live?.has(member.owner) !== false)
                  bytes = Math.max(bytes, member.minimum(cap, runtime));
              return bytes;
            },
            shareIndexes ? plan.root.id : rel.id,
          );
        }
        const group = workspace,
          keyIdentity = group.identity;
        group.members.push({ owner: rel.id, rel, minimum: keyMinimum });
        const keyBudget = (runtime: QueryRuntime): MaybePromise<Grant> => {
          const previous = group.grants.get(runtime);
          if (previous) return previous;
          const label = `${keyIdentity.op}#${String(keyIdentity.id)}`;
          const lasting = runtime.isLastingShare(label);
          const grant = runtime.admit(
            label,
            keyMinimum(runtime.sizingBytes, runtime),
            true,
            keyIdentity,
          );
          group.grants.set(runtime, grant);
          // One level of a recursion closes what it admitted itself (`QueryRuntime.repeat`), and the
          // next takes its workspace again. A share of the reservation stays open and is used on.
          if (!lasting)
            runtime.dispose(() => {
              group.grants.delete(runtime);
            });
          return grant;
        };
        indexFetchOwners.add(rel.id);
        lookupSizing.set(rel.id, {
          rel,
          keyMinimum: (runtime) => keyMinimum(runtime.governor.capBytes, runtime),
          usesDeferredSlot: collectRelParamSlots(rel).some((slot) => slot >= plan.placeholderCount),
        });
        const fullKeys = (runtime: QueryRuntime) => {
          const width = runtime.view.index(rel.tableId, rel.indexId).def.columnIds.length;
          if (rel.op !== "keyLookup") return false;
          if (rel.arrayKeys !== undefined) return (rel.keys[0]?.length ?? 0) + 1 === width;
          return rel.keys.every((tuple) => tuple.length === width);
        };
        const trackLocators = (runtime: QueryRuntime) =>
          plan.root.op !== "modify" &&
          rel.op === "keyLookup" &&
          (rel.arrayKeys !== undefined || rel.keys.length > FEW_LOOKUP_KEYS) &&
          fullKeys(runtime);
        const minimum = (cap: number, runtime: QueryRuntime) =>
          BATCH_ROWS * 32 +
          32768 +
          indexFetchTarget(cap) +
          (trackLocators(runtime) ? MODIFY_TARGET_SET_BYTES : 0);
        const scanOnly = rel.scanOnly ?? [];
        const read = [...input, ...scanOnly.map(({ type }) => type)];
        readSources.set(rel.id, {
          id: rel.id,
          tableId: rel.tableId,
          columns: [...rel.columns, ...scanOnly.map(({ id }) => id)],
          types: read,
          stagingBytes: memoryScanBufferBytes(read),
          windowBytes: 0,
          rows: null,
        });
        fixed(rel, minimum, rel.id);
        const sort =
          rel.op === "keyLookup"
            ? { id: nextPhysicalId++, op: "sort" as const, profileAs: rel }
            : null;
        // One complete-key probe is already in row-id/locator order, including
        // non-unique matches. Multiple probes, dynamic array probes, and composite-key
        // prefixes still need the bounded merge/dedup sort before a modification consumes them.
        const needsSort = (runtime: QueryRuntime) => {
          if (rel.op !== "keyLookup") return false;
          const width = runtime.view.index(rel.tableId, rel.indexId).def.columnIds.length;
          if (rel.arrayKeys === undefined && rel.keys.length === 1 && rel.keys[0]?.length === width)
            return false;
          return plan.root.op === "modify" || !fullKeys(runtime);
        };
        const sortMinimum = sortMinimumBytes([{ kind: "float64" }]);
        if (sort) {
          fixed(sort, sortMinimum, rel.id);
          optionalIndexSorts.set(sort.id, needsSort);
        }
        return (runtime, downstream, stops, rowsNeeded) => {
          if (stops.some((stop) => stop())) return downstream.finish();
          const locatorMap = arrayLookupLocators.get(runtime);
          const preprobedLocators = locatorMap?.get(rel.id);
          if (preprobedLocators !== undefined) locatorMap?.delete(rel.id);
          return runIndexAccess(
            runtime,
            rel,
            counted(runtime, rel, downstream),
            minimum(runtime.sizingBytes, runtime),
            keyIdentity,
            keyMinimum(runtime.sizingBytes, runtime),
            () => keyBudget(runtime),
            trackLocators(runtime),
            needsSort(runtime) ? sort : null,
            sortMinimum,
            () => stops.some((stop) => stop()),
            stops.length > 0,
            rowsNeeded,
            Math.min(sourceTarget(runtime, rel.tableId, input), 512 * 1024),
            arrayLookupOverflows.get(runtime)?.get(rel.id),
            preprobedLocators,
            scannableLookups.get(runtime)?.has(rel.id) === true,
            rel.page !== undefined && rel.page.instead !== true
              ? (table) => pageLocators(runtime, rel, table)
              : undefined,
            rel.page?.instead === true ? (table) => pagedTable(runtime, rel, table) : undefined,
          );
        };
      }
      case "recursive": {
        const input = types(rel),
          shape = recursiveStep(rel),
          base = prepare(rel.base);
        for (const id of shape.keptJoins) recursiveJoins.set(id, { rel, shape });
        const step = prepare(rel.step);
        const layout = workLayout(input),
          seenMinimum = rel.all ? 0 : RowSet.minimumBytes(input);
        // A queue and the UNION set each lend their own grant, so none waits for another.
        const share = (minimum: number): OperatorIdentity => {
          const identity: OperatorIdentity = {
            id: nextPhysicalId++,
            op: "recursive",
            profileAs: rel,
          };
          fixed(identity, minimum, rel.id);
          recursiveShares.set(identity.id, { owner: rel.id, columns: variableColumns(input) });
          return identity;
        };
        const queues = [share(layout.minimum), share(layout.minimum)] as const,
          members = rel.all ? null : share(seenMinimum);
        fixed(rel, Recursion.BYTES);
        const admit = (runtime: QueryRuntime, identity: OperatorIdentity, minimum: number) =>
          runtime.admit(`${identity.op}#${String(identity.id)}`, minimum, true, identity);
        // Kept joins open once around the levels (exec/recursive.ts); a streaming step opens
        // them itself, because it runs once.
        const opened = (runtime: QueryRuntime, body: () => MaybePromise<void>) =>
          shape.streaming
            ? body()
            : [...shape.keptJoins].reduceRight<() => MaybePromise<void>>(
                (inner, id) => () => {
                  const open = keptJoinRecipes.get(id);
                  if (open === undefined) throw new TypeError("missing kept join recipe");
                  return open(runtime, inner);
                },
                body,
              )();
        return (runtime, downstream, stops, rowsNeeded) =>
          instantiate(
            runtime,
            rel,
            input,
            Recursion.BYTES,
            BATCH_ROWS,
            (_, grant) => grant,
            async () => {
              const out = counted(runtime, rel, downstream),
                live = recursions.get(runtime) ?? new Map<number, Recursion>();
              recursions.set(runtime, live);
              const levelBytes = Math.floor(runtime.governor.capBytes / 8);
              let recursion: Recursion | null = null;
              const check = () => {
                  if (recursion === null) runtime.signal.throwIfAborted();
                  else recursion.check();
                },
                pace = () => recursion?.pace() ?? null;
              const open: WorkQueue[] = [];
              let seen: RowSet | null = null;
              try {
                for (const [index, identity] of queues.entries())
                  open.push(
                    new WorkQueue(input, index, {
                      grant: await admit(runtime, identity, layout.minimum),
                      spill: runtime.request.spill,
                      queryId: runtime.request.queryId,
                      signal: runtime.signal,
                      budget: { bytes: levelBytes },
                      check,
                      pace,
                    }),
                  );
                if (members !== null) {
                  const grant = await admit(runtime, members, seenMinimum);
                  seen = new RowSet(
                    input,
                    grant,
                    seenMinimum,
                    (bytes) =>
                      throwExpressionAdmissionError(
                        runtime,
                        grant,
                        "recursive UNION rows",
                        bytes,
                        bytes,
                        Math.max(0, bytes - grant.held),
                        true,
                      ),
                    runtime.signal,
                  );
                }
                const running = (recursion = new Recursion(
                  {
                    streaming: shape.streaming,
                    queues: [at(open, 0), at(open, 1)],
                    seen,
                    signal: runtime.signal,
                    stopped: () => stops.some((stop) => stop()),
                    ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
                  },
                  out,
                ));
                live.set(rel.workTable, running);
                runtime.onAbort((reason) => running.abort(reason));
                await base(runtime, running.base, stops, rowsNeeded);
                if (!running.ended())
                  await opened(runtime, () =>
                    running.run(() =>
                      shape.streaming
                        ? step(runtime, running.step, stops)
                        : runtime.repeat(() => step(runtime, running.step, stops)),
                    ),
                  );
                const profile = runtime.profile(rel);
                profile.spilledBytes += running.profile.spilledBytes;
                profile.spillPasses += running.profile.spillPasses;
                await out.finish();
              } catch (error) {
                recursion?.abort(error);
                throw error;
              } finally {
                live.delete(rel.workTable);
                seen?.close();
                await Promise.all(open.map((queue) => queue.close()));
              }
            },
          );
      }
      case "workTableScan":
        return (runtime, downstream) => {
          const recursion = recursions.get(runtime)?.get(rel.workTable);
          if (recursion === undefined) throw new TypeError("work table outside its recursion");
          return recursion.scan(counted(runtime, rel, downstream));
        };
      case "cteScan":
        return (runtime, downstream, stops) =>
          then(runtime.cteRows(rel.slot), (rows) =>
            rows.read(
              counted(runtime, rel, downstream),
              () => stops.some((stop) => stop()),
              runtime.signal,
            ),
          );
      case "series": {
        const input = types(rel.input),
          child = prepare(rel.input);
        const setup = (
          context: CompileContext,
          sink: Operator,
          options: ConstructorParameters<typeof SeriesOperator>[4] = {},
        ) => new SeriesOperator(rel.kind, input, context.arena, sink, options);
        const minimum = measureCompilerBuffers(
          compilation,
          [],
          BATCH_ROWS,
          (context) => setup(context, DISCARD),
          (operator) => operator.abort(undefined),
        );
        fixed(rel, Math.max(4096, minimum));
        return (runtime, downstream, stops, rowsNeeded) =>
          instantiate(
            runtime,
            rel,
            [],
            minimum,
            BATCH_ROWS,
            (context) =>
              setup(context, counted(runtime, rel, downstream), {
                signal: runtime.signal,
                stopped: () => stops.some((stop) => stop()),
                ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
              }),
            (operator) => {
              runtime.onAbort((reason) => operator.abort(reason));
              runtime.dispose(() => operator.closed);
              return then(child(runtime, operator, stops), () => undefined);
            },
          );
      }
      case "jsonRows": {
        const child = prepare(rel.input);
        const demand = (jsonRowsRead ??= jsonRowsDemand(plan.root)).get(rel.id);
        const minimum = measureCompilerBuffers(
          compilation,
          [],
          BATCH_ROWS,
          (context) => new JsonRowsOperator(rel, context.arena, DISCARD, { demand }),
          (operator) => operator.abort(undefined),
        );
        fixed(rel, Math.max(4096, minimum));
        return (runtime, downstream, stops, rowsNeeded) =>
          instantiate(
            runtime,
            rel,
            [],
            minimum,
            BATCH_ROWS,
            (context, grant) =>
              new JsonRowsOperator(rel, context.arena, counted(runtime, rel, downstream), {
                grant,
                demand,
                signal: runtime.signal,
                stopped: () => stops.some((stop) => stop()),
                ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
              }),
            (operator) => {
              runtime.onAbort((reason) => operator.abort(reason));
              runtime.dispose(() => operator.closed);
              return then(child(runtime, operator, stops), () => undefined);
            },
          );
      }
      case "input": {
        const outTypes = types(rel);
        checkInputTypes(outTypes);
        const minimum = batchInputMinimumBytes(outTypes);
        fixed(rel, minimum);
        return (runtime, downstream, stops) =>
          instantiate(
            runtime,
            rel,
            [],
            minimum,
            1,
            (_context, grant) => grant,
            (grant) => {
              const input = runtime.request.input;
              if (input === undefined)
                throw new TypeError("An input relation requires request.input");
              if (input.columns.length !== outTypes.length)
                throw new TypeError(
                  `Batch input column count (${String(input.columns.length)}) does not match plan (${String(outTypes.length)})`,
                );
              const source = new BatchInputSource({
                types: outTypes,
                input,
                grant,
                minimum,
                sizingBytes: runtime.sizingBytes,
                capBytes: runtime.governor.capBytes,
                usedBytes: () => runtime.governor.usedBytes,
                onRefuse: (bytes, ownNeed, borrowBytes, row) => {
                  // A write of one row holds the statement's other grants, the row's batch and
                  // the memtable step at once (`write/step-charge.ts`). Where they never fit
                  // together, closing a cursor cannot help.
                  let writeRowFloor = 0;
                  const { root } = runtime.plan;
                  if (row !== null && root.op === "modify" && root.kind !== "delete") {
                    const step =
                      (root.kind === "update"
                        ? null
                        : runtime.request.statement?.singleRowWriteFloor?.(
                            root.tableId,
                            row.payloads,
                          )) ?? 2 * row.payloads.reduce((sum, bytes) => sum + bytes, 0);
                    if (step > 0)
                      writeRowFloor =
                        runtime.ownGrantHeldBytes -
                        grant.held +
                        Math.max(minimum, row.batchBytes) +
                        step;
                  }
                  return throwExpressionAdmissionError(
                    runtime,
                    grant,
                    "batch input",
                    bytes,
                    ownNeed,
                    borrowBytes,
                    false,
                    writeRowFloor,
                    false,
                  );
                },
                signal: runtime.signal,
                stopped: () => stops.some((stop) => stop()),
              });
              runtime.onAbort(() => source.abort());
              runtime.dispose(() => source.release());
              runtime.pipeline();
              return drive(source, counted(runtime, rel, downstream), runtime.signal);
            },
          );
      }
      case "values": {
        const hasVariable = rel.rows.some((row) => row.some(jsonExpression));
        const compileRows = (context: CompileContext, charge: ByteCharge, signal?: AbortSignal) => {
          const grant = "tryGrow" in charge ? (charge as Grant) : undefined;
          const host = hasVariable
            ? new RowExpressionHost(context.arena, {
                signal,
                grow: grant ? grantGrow(grant) : undefined,
              })
            : null;
          return {
            rows: rel.rows.map((row) => row.map((expr) => compileExpr(expr, context))),
            host,
            arena: context.arena,
            grant,
          };
        };
        const minimum = measureCompilerBuffers(
          compilation,
          [],
          1,
          (context, charge) => compileRows(context, charge),
          () => undefined,
        );
        const rowCache = arrayQuantifiedCacheSpec(rel.rows.flat());
        fixed(
          rel,
          Math.max(4096, minimum + rowCache.literalBytes),
          rel.id,
          0,
          arrayCacheParamExtra(rowCache),
        );
        return (runtime, downstream, stops) =>
          instantiate(
            runtime,
            rel,
            [],
            minimum + arrayQuantifiedCacheBytes(rowCache, runtime.params),
            1,
            (context, grant) => compileRows(context, grant, runtime.signal),
            ({ rows, host, arena, grant }) => {
              let at = 0;
              const evaluateRowAsync = async (
                row: (typeof rows)[number],
                firstError?: DeferredInitPlanError | PendingSequenceError | ExpressionMemoryError,
              ): Promise<{ readonly batch: Batch }> => {
                host?.retire();
                if (grant) {
                  const idle = grant.held - Math.max(minimum, grant.allocated) - grant.loaned;
                  if (idle > 0) grant.release(idle);
                }
                const guard = retryGuard("values expression");
                let columns: Vector[];
                let need = 0;
                const handleError = async (error: unknown): Promise<void> => {
                  const retiredVarlen = arena.retireVarlenBytes();
                  if (error instanceof DeferredInitPlanError) {
                    await runtime.resolveInitPlan(error.slot);
                    return;
                  }
                  if (error instanceof PendingSequenceError) {
                    await error.wait;
                    return;
                  }
                  if (!(error instanceof ExpressionMemoryError)) throw error;
                  const denied = Math.max(retiredVarlen + error.bytes, host?.consumeDenied() ?? 0);
                  const free = grant ? allocatableFree(grant) : 0;
                  need = Math.max(need + Math.max(4096, denied), free + denied);
                  guard.round(need);
                  if (!grant)
                    throw deterministicAdmissionError(
                      "values expression",
                      need,
                      runtime.governor.capBytes,
                    );
                  const spare = grant.held - Math.max(minimum, grant.allocated) - grant.loaned;
                  if (spare > 0) grant.release(spare);
                  await growRequiredStep(runtime, grant, "values expression", need, {
                    allowProgress: false,
                  });
                };
                if (firstError !== undefined) await handleError(firstError);
                for (;;) {
                  runtime.signal.throwIfAborted();
                  try {
                    columns = [];
                    for (const expr of row)
                      columns.push(
                        host && host.nodeCount > 0
                          ? await host.evalAsync(() => expr.evaluate(EMPTY, null))
                          : expr.evaluate(EMPTY, null),
                      );
                    break;
                  } catch (error) {
                    await handleError(error);
                  }
                }
                return {
                  batch: {
                    length: 1,
                    columns,
                    selection: null,
                  },
                };
              };
              const source: BatchSource = {
                next() {
                  if (at === rows.length || stops.some((stop) => stop())) return null;
                  const row = rows[at++] ?? [];
                  if (host === null || host.nodeCount === 0) {
                    try {
                      return {
                        batch: {
                          length: 1,
                          columns: row.map((expr) => expr.evaluate(EMPTY, null)),
                          selection: null,
                        },
                      };
                    } catch (error) {
                      if (
                        error instanceof DeferredInitPlanError ||
                        error instanceof PendingSequenceError ||
                        error instanceof ExpressionMemoryError
                      ) {
                        return evaluateRowAsync(row, error);
                      }
                      throw error;
                    }
                  }
                  return evaluateRowAsync(row);
                },
                abort() {
                  at = rows.length;
                  host?.retire();
                },
              };
              runtime.onAbort((reason) => source.abort(reason));
              runtime.pipeline();
              return drive(source, counted(runtime, rel, downstream), runtime.signal);
            },
          );
      }
      case "scan": {
        // One recipe for both scan forms: a page-consuming parent (pageScan) selects encoded
        // pages and page counting; otherwise ordinary batches. Both size their target from the
        // bounded demand (sourceTarget), so the two forms cannot drift apart.
        const input = types(rel).slice(0, rel.columns.length),
          filter = rel.filter,
          count = pageScan ? countedPages : counted,
          Scan = pageScan ? EncodedTableScan : TableScan;
        // Only the terminal full-table export has no downstream consumer that may re-read.
        // Other scans keep their selective/cache policy; TableScan also handles deletion,
        // reader capability, memory refusal, pacing and cancellation fallbacks itself.
        const terminal =
          rel === terminalInput &&
          filter === null &&
          rel.runtimeFilters.length === 0 &&
          !rel.emitLocator;
        readSources.set(rel.id, {
          id: rel.id,
          tableId: rel.tableId,
          columns: rel.columns,
          types: input,
          stagingBytes: memoryScanBufferBytes(input),
          windowBytes: terminal ? 64 * 1024 * 1024 : 0,
          rows: null,
        });
        const kernelBytes =
          filter === null
            ? 0
            : measureCompilerBuffers(
                compilation,
                input,
                BATCH_ROWS,
                (context) => new FilterOperator(filter, context, DISCARD),
                (filter) => filter.abort(undefined),
              );
        const filterCache = arrayQuantifiedCacheSpec(filter);
        // The scan's own lists of positions, and the filter's.
        const scratch = scanScratchBytes(rel.emitLocator) + BATCH_ROWS * 8;
        // TableScan may compile both its disk residual predicate and its memory-segment predicate.
        fixed(
          rel,
          (_cap, runtime) =>
            kernelBytes * 2 +
            filterCache.literalBytes * 2 +
            keySlotCache(filterCache, 2, runtime.governor.capBytes) +
            sourceTarget(runtime, rel.tableId, input) +
            scratch,
          rel.id,
          0,
          arrayCacheParamExtra(filterCache, 2),
        );
        const scanRecipe: Recipe = (runtime, downstream, stops, rowsNeeded) => {
          if (stops.some((stop) => stop())) return downstream.finish();
          const target = sourceTarget(runtime, rel.tableId, input);
          const arrayCache = arrayQuantifiedCacheBytes(filterCache, runtime.params, 2);
          return instantiate(
            runtime,
            rel,
            input,
            kernelBytes * 2 + arrayCache + target + scratch,
            BATCH_ROWS,
            (context, grant, retire) => ({ context, grant, retire }),
            ({ context, grant, retire }) =>
              then(pagedTable(runtime, rel, runtime.table(rel.tableId, grant)), (table) => {
                const terminalFull = terminal && readsEveryColumn(rel.columns, table);
                const owner = terminalFull
                  ? downstream instanceof ResultSink
                    ? downstream
                    : exportOwners.get(downstream)
                  : undefined;
                const output = owner?.grant;
                const directories = directoryCacheFor(runtime.view.pages);
                const books = starBooks.get(runtime);
                const outputSink = books?.shape.columns.has(rel.id)
                  ? starColumns((batch) => books.encode(rel.id, batch), downstream)
                  : downstream;
                const countedSink = count(runtime, rel, outputSink);
                const pageConsumer =
                  pageScan && !fts.enabled && !books ? countedSink.pageConsumer : undefined;
                const scanDemand = pageConsumer
                  ? () => {
                      for (const stop of stops) if (stop()) return 0;
                      return rowsNeeded?.() ?? BATCH_ROWS;
                    }
                  : rowsNeeded;
                const topN = scanTopN.get(runtime)?.get(rel.id);
                const scan = new Scan({
                  table,
                  pages: runtime.readPages(runtime.view.pages),
                  reads: runtime.request.reads,
                  ...(directories === undefined
                    ? {}
                    : { directories, directoryOnce: !runtime.sourceRetains(rel.id) }),
                  ...(topN === undefined ? {} : { topN }),
                  budget: grant,
                  columns: rel.columns,
                  filter: bindKeySlots(rel.filter, keySlots, runtime.params.slots),
                  emitLocator: rel.emitLocator,
                  context,
                  loans: { borrow: (bytes) => grant.borrow(bytes, runtime.signal) },
                  growFilter: (bytes) =>
                    growRequiredStep(runtime, grant, "filter expression", bytes, {
                      allowBoundedExtra: true,
                    }),
                  // An aborted scan's read in flight settles before the execution does.
                  retire: (work) => {
                    trackSizing(runtime.signal, work);
                  },
                  // Larger batches remain restricted to explicit relinquishing export consumers.
                  targetBytes: runtime.request.outputBuffers
                    ? (owner?.terminalBatchTarget(2 * target) ?? target)
                    : target,
                  boundedMemory: true,
                  ...(pageConsumer === undefined ? {} : { pageConsumer }),
                  readWindowBytes: terminalFull ? runtime.sourceWindow(rel.id) : 0,
                  ...(output === undefined
                    ? {}
                    : {
                        transferOutputs: "dictionary" as const,
                        outputBudget: output,
                        ...(runtime.request.outputBuffers
                          ? { outputBuffers: runtime.request.outputBuffers }
                          : {}),
                        outputDictionary: (dictionary) => {
                          const demand = scanDemand?.();
                          if (
                            demand !== undefined &&
                            (demand <= 1 || demand * 2 < dictionary.length)
                          )
                            return false;
                          return owner?.admitDictionary(dictionary) ?? false;
                        },
                        borrowOutputOnRefusal: true,
                      }),
                  ...(scanDemand === undefined ? {} : { rowsNeeded: scanDemand }),
                  singleRows: runtime.sourceBatchRows(rel.id) !== undefined,
                  intervalRows: runtime.sourceSpanRows(rel.id) ?? BATCH_ROWS,
                  rowsAhead: () => rowsNeeded?.() ?? Infinity,
                  admitAhead: runtime.admitAhead,
                });
                return fts.scan(runtime, rel, scan, countedSink, stops, retire);
              }),
          );
        };
        scanFilterColumns.set(rel.id, filter === null ? 0 : new Set(columnsOf(filter)).size);
        return scanRecipe;
      }
      case "fts": {
        const child = prepare(rel.input),
          input = types(rel.input);
        const minimum = fts.minimum(input, rel.calls.length);
        fixed(rel, minimum);
        return (runtime, downstream, stops) =>
          instantiate(
            runtime,
            rel,
            input,
            minimum + fts.extra(runtime, rel.id),
            BATCH_ROWS,
            (context, grant) =>
              fts.operator(
                runtime,
                input,
                rel.calls,
                context,
                grant,
                counted(runtime, rel, downstream),
              ),
            (operator) => fts.corpus(runtime, rel, operator, () => child(runtime, operator, stops)),
          );
      }
      case "filter":
      case "project":
      case "limit": {
        // A projection over a join reads only these join output columns (output demand).
        // An expression the walker cannot classify leaves the join's full output demanded.
        if (rel.op === "project" && rel.input.op === "join") {
          const read = columnsRead(rel.exprs);
          if (read !== null) joinOutputDemand.set(rel.input.id, read);
        }
        const encoded = pageScan && rel.op === "project",
          count = encoded ? countedPages : counted,
          Project = encoded ? PageProjectOperator : ProjectOperator,
          originalChild = prepare(rel.input, encoded),
          input = types(rel.input);
        const targetColumn =
          inputOnly &&
          rel.op === "project" &&
          plan.root.op === "modify" &&
          plan.root.kind === "update" &&
          plan.root.onRepeat === "error" &&
          plan.root.input.id === rel.id &&
          !plan.root.uniqueTargets
            ? rel.exprs[0]
            : null;
        if (targetColumn && targetColumn.op !== "column")
          throw new UnsupportedPlanError("native body target locator projection");
        const child: Recipe = (runtime, downstream, stops, rowsNeeded) => {
          const target = runtime.nativeInputTargets;
          if (!targetColumn || !target)
            return originalChild(runtime, downstream, stops, rowsNeeded);
          const guard = new NativeTargetGuard(
            target,
            targetColumn.index,
            downstream,
            runtime.signal,
          );
          runtime.onAbort((reason) => guard.abort(reason));
          runtime.dispose(() => guard.close());
          return originalChild(runtime, guard, stops, rowsNeeded);
        };
        const exprs =
          rel.op === "project"
            ? jsonDescendants.size
              ? rel.exprs.map((expr) => canonicalJsonText(expr, rel.input))
              : rel.exprs
            : rel.op === "filter"
              ? jsonDescendants.size
                ? canonicalJsonText(rel.predicate, rel.input)
                : rel.predicate
              : [];
        const hasJsonExpr =
          rel.op !== "limit" &&
          (Array.isArray(exprs) ? exprs.some(jsonExpression) : jsonExpression(exprs as ScalarExpr));
        const hasSlicedInspect =
          !hasJsonExpr &&
          rel.op !== "limit" &&
          (Array.isArray(exprs)
            ? exprs.some(slicedJsonInspect)
            : slicedJsonInspect(exprs as ScalarExpr));
        if (hasJsonExpr && !isDirect(rel)) {
          const paramSlots = new Set<number>();
          if (
            rel.op === "project"
              ? (exprs as readonly ScalarExpr[]).some(
                  (expr) => !jsonInputsBounded(expr, rel.input, paramSlots, ctePlanMap),
                )
              : !jsonInputsBounded(exprs as ScalarExpr, rel.input, paramSlots, ctePlanMap)
          )
            throw new UnsupportedPlanError("JSON document without a bounded source envelope", {
              construct: "function",
            });
          let slots = 0;
          const minimum = measureCompilerBuffers(
            compilation,
            input,
            BATCH_ROWS,
            (context) => {
              const operator = new JsonExpressions(exprs, context, { bytes: 0 }, DISCARD);
              slots = operator.workspaceCount;
              return operator;
            },
            (operator) => operator.abort(undefined),
          );
          if (jsonDescendants.has(rel.id)) {
            // The serialized native TEXT row already exists before delivery. Keep
            // downstream progress intact; count only its actual mutable aliases here.
            const nativeTextOutput =
              rel.op === "project" &&
              (exprs as readonly ScalarExpr[]).every((expr) => expr.type.kind !== "json") &&
              (exprs as readonly ScalarExpr[]).some(nativeTextExpression);
            const deliveryCopies = nativeTextOutput
              ? checkpointDeliveryCopies(plan.root, rel)
              : undefined;
            if (!phaseParents.has(rel.id))
              throw new UnsupportedPlanError(
                "expanding JSON under a join/window retaining parent (checkpoint seam pending)",
                { construct: "function" },
              );
            const base = Math.max(4096, minimum) + JSON_PHASE_FIXED + 2 * JSON_PHASE_IO;
            jsonPlanners.set(rel.id, base);
            registerPhaseProducer(rel.id);
            fixed(rel, base);
            jsonWorkspaces.set(rel.id, 0);
            return (runtime, downstream, stops, rowsNeeded) => {
              const resume = phases.get(runtime)?.resume;
              const saved =
                resume?.kind === "json" && resume.rel === rel.id ? resume.phase : undefined;
              if (!saved && jsonFrontier.get(runtime) !== rel.id) {
                // An ancestor remains empty while the frontier spools. It needs no evaluator,
                // row buffers or I/O lane until a completed child is delivered in a new phase.
                const waiting: Operator = {
                  push: () => {
                    throw new Error("JSON frontier emitted before checkpoint");
                  },
                  ready: () => Promise.resolve(),
                  finish: () => undefined,
                  abort: () => undefined,
                };
                return child(runtime, waiting, stops, rel.op === "filter" ? undefined : rowsNeeded);
              }
              const capacity = saved?.emit ? 0 : (jsonCapacities.get(runtime)?.get(rel.id) ?? 4096);
              const retainedBytes = saved?.retainedBytes ?? 0;
              return instantiate(
                runtime,
                rel,
                input,
                base + capacity + (saved?.ownedDelivery ? 0 : retainedBytes),
                BATCH_ROWS,
                (context, grant) =>
                  new JsonPhaseOperator(
                    exprs,
                    context,
                    {
                      nativeTextOutput,
                      ...(deliveryCopies === undefined ? {} : { deliveryCopies }),
                      grant,
                      allocateResult: (bytes: number) => runtime.allocateResultOwned(bytes),
                      spill: runtime.request.spill,
                      queryId: runtime.request.queryId,
                      capacity,
                      quickBytes: expansionQuickBytes(runtime),
                      retainedBytes,
                      ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
                      stopped: () => stops.some((stop) => stop()),
                      progressBytes: runtime.retainedProgressEnvelope(),
                      signal: runtime.signal,
                      ...(saved ? { resume: saved } : {}),
                      dispose: (release) => runtime.dispose(release),
                      handoff: async (phase) => {
                        const state = phases.get(runtime);
                        if (!state || state.pending)
                          throw new Error("Missing/overlapping JSON phase owner");
                        state.pending = { kind: "json", rel: rel.id, phase };
                        await checkpointRetainingParents(state, rel.id);
                        runtime.beginHandoff();
                      },
                    },
                    types(rel),
                    count(runtime, rel, downstream),
                  ),
                (operator) => {
                  fts.borrow(runtime, rel.id, operator);
                  runtime.onAbort((reason) => operator.abort(reason));
                  runtime.dispose(async () => {
                    await operator.closed;
                    fts.forget(runtime, operator);
                  });
                  return (async () => {
                    try {
                      if (saved) await operator.resume();
                      else
                        await child(
                          runtime,
                          operator,
                          [...stops, () => operator.stopped],
                          rel.op === "filter" ? undefined : rowsNeeded,
                        );
                    } catch (error) {
                      if (!saved && operator.deferRowError(error)) {
                        await operator.finish();
                        return;
                      }
                      operator.abort(error);
                      await operator.closed.catch(() => undefined);
                      throw error;
                    } finally {
                      const profile = runtime.profile(rel);
                      profile.spilledBytes += operator.spilledBytes;
                      profile.spillPasses += operator.spillPasses;
                    }
                  })();
                },
              );
            };
          }
          const jsonExprCache = arrayQuantifiedCacheSpec(exprs);
          fixed(
            rel,
            Math.max(4096, minimum + jsonExprCache.literalBytes),
            rel.id,
            0,
            arrayCacheParamExtra(jsonExprCache),
          );
          jsonWorkspaces.set(rel.id, slots);
          if (paramSlots.size > 0) jsonParamSlots.set(rel.id, paramSlots);
          return (runtime, downstream, stops, rowsNeeded) =>
            instantiate(
              runtime,
              rel,
              input,
              minimum +
                arrayQuantifiedCacheBytes(jsonExprCache, runtime.params) +
                slots * (jsonWidths.get(runtime) ?? 1) +
                fts.extra(runtime, rel.id),
              BATCH_ROWS,
              (context) =>
                new JsonExpressions(
                  exprs,
                  context,
                  {
                    bytes: jsonWidths.get(runtime) ?? 1,
                    signal: runtime.signal,
                    stopped: () => stops.some((stop) => stop()),
                  },
                  count(runtime, rel, downstream),
                ),
              (operator) => {
                fts.borrow(runtime, rel.id, operator);
                runtime.onAbort((reason) => operator.abort(reason));
                runtime.dispose(async () => {
                  await operator.closed;
                  fts.forget(runtime, operator);
                });
                return (async () => {
                  try {
                    await child(
                      runtime,
                      operator,
                      stops,
                      rel.op === "filter" ? undefined : rowsNeeded,
                    );
                  } catch (error) {
                    operator.abort(error);
                    await operator.closed.catch(() => undefined);
                    throw error;
                  }
                })();
              },
            );
        }
        const computes = rel.op !== "limit" && makesValues(rel);
        let minimum = 4096;
        const setup = (
          context: CompileContext,
          sink: Operator,
          runtime?: QueryRuntime,
          grant?: Grant,
          stops: readonly Stop[] = [],
        ) => {
          context = untilStopped(context, stops);
          const rowHost =
            hasJsonExpr || hasSlicedInspect
              ? ensureRowExpressionHost(context.arena, {
                  signal: runtime?.signal,
                  grow: grant ? grantGrow(grant) : undefined,
                })
              : null;
          if (rowHost !== null && grant !== undefined && rel.op === "filter") {
            rowHost.useStep(new StepCharge(grant));
          }
          const progress =
            runtime && grant
              ? {
                  signal: runtime.signal,
                  available: () => runtime.projectionAvailable(grant),
                  ...(rowHost !== null ? { host: rowHost } : {}),
                  releaseIdle: () => {
                    const effectiveMinimum = Math.max(
                      4096,
                      minimum +
                        fts.extra(runtime, rel.id) +
                        expansionStepBytes(runtime, rel.id, computes),
                    );
                    const idle =
                      grant.held - Math.max(effectiveMinimum, grant.allocated) - grant.loaned;
                    if (idle > 0) grant.release(idle);
                  },
                  grow: (bytes: number) =>
                    growRequiredStep(
                      runtime,
                      grant,
                      rel.op === "filter" ? "filter expression" : "projection expression",
                      bytes,
                    ),
                }
              : undefined;
          let actualExprs = exprs;
          if (rel.op === "project") {
            const actual = runtime ? starRel(runtime, rel) : rel;
            if (actual.op !== "project") throw new Error("Star project changed operator");
            actualExprs =
              actual === rel
                ? exprs
                : jsonDescendants.size
                  ? actual.exprs.map((expr) => canonicalJsonText(expr, actual.input))
                  : actual.exprs;
            context = { ...context, input: types(actual.input) };
          }
          return (
            fts.expressions(actualExprs, context, sink, runtime, progress, stops) ??
            (rel.op === "filter"
              ? new FilterOperator(actualExprs as ScalarExpr, context, sink, rowHost, progress)
              : rel.op === "project"
                ? new Project(actualExprs as readonly ScalarExpr[], context, sink, progress)
                : new LimitOperator(null, 0, context.arena, sink))
          );
        };
        minimum = measureCompilerBuffers(
          compilation,
          input,
          BATCH_ROWS,
          (context) => setup(context, DISCARD),
          (operator) => operator.abort(undefined),
        );
        const exprCache = arrayQuantifiedCacheSpec(exprs);
        const least = Math.max(4096, minimum + exprCache.literalBytes);
        const pureMap =
          rel.op === "project" &&
          !encoded &&
          !hasJsonExpr &&
          !hasSlicedInspect &&
          !computes &&
          exprCache.literalBytes === 0 &&
          keySlots.size === 0 &&
          rel.exprs.length === rel.output.length &&
          rel.exprs.every((expr, k) => {
            if (expr.op !== "column") return false;
            const before = rel.input.output[expr.index];
            const after = rel.output[k];
            return (
              before !== undefined &&
              after !== undefined &&
              samePhysicalType(before.type, expr.type) &&
              samePhysicalType(expr.type, after.type)
            );
          })
            ? rel.exprs.map((expr) => (expr as Extract<ScalarExpr, { op: "column" }>).index)
            : null;
        if (pureMap === null) {
          fixed(
            rel,
            hasJsonExpr || computes || keySlots.size > 0
              ? (_cap, runtime) =>
                  least +
                  (hasJsonExpr || computes ? expansionStepBytes(runtime, rel.id, computes) : 0) +
                  keySlotCache(exprCache, 1, runtime.governor.capBytes)
              : least,
            rel.id,
            0,
            arrayCacheParamExtra(exprCache),
          );
        }
        const identity =
          rel.op === "project" &&
          rel.exprs.length === rel.input.output.length &&
          rel.output.length === rel.exprs.length &&
          rel.exprs.every((expr, k) => {
            const before = rel.input.output[k],
              after = rel.output[k];
            return (
              expr.op === "column" &&
              expr.index === k &&
              before !== undefined &&
              after !== undefined &&
              samePhysicalType(before.type, expr.type) &&
              samePhysicalType(expr.type, after.type)
            );
          });
        return (runtime, downstream, stops, rowsNeeded) => {
          if (rel.op === "limit" && runtime.bounds(rel).limit === 0) return downstream.finish();
          const owner =
            runtime.request.outputBuffers && identity
              ? downstream instanceof ResultSink
                ? downstream
                : exportOwners.get(downstream)
              : undefined;
          if (owner) {
            const output = count(runtime, rel, downstream);
            exportOwners.set(output, owner);
            return child(runtime, output, stops, rowsNeeded);
          }
          if (pureMap !== null) {
            const output = count(runtime, rel, downstream);
            return child(
              runtime,
              identity ? output : pureColumnProject(pureMap, output),
              stops,
              rowsNeeded,
            );
          }
          return instantiate(
            runtime,
            rel,
            input,
            minimum +
              arrayQuantifiedCacheBytes(exprCache, runtime.params) +
              fts.extra(runtime, rel.id) +
              expansionStepBytes(runtime, rel.id, computes),
            BATCH_ROWS,
            (context, grant) =>
              rel.op === "limit"
                ? new LimitOperator(
                    runtime.bounds(rel).limit,
                    runtime.bounds(rel).offset,
                    context.arena,
                    count(runtime, rel, downstream),
                  )
                : setup(context, count(runtime, rel, downstream), runtime, grant, stops),
            (operator) => {
              runtime.onAbort((reason) => operator.abort(reason));
              const childStops =
                operator instanceof LimitOperator ? [...stops, () => operator.done] : stops;
              const run = () =>
                childStops.some((stop) => stop())
                  ? operator.finish()
                  : child(
                      runtime,
                      operator,
                      childStops,
                      operator instanceof LimitOperator
                        ? () => operator.inputNeeded(rowsNeeded?.() ?? Infinity)
                        : rel.op === "filter"
                          ? undefined
                          : rowsNeeded,
                    );
              return fts.runExpressions(runtime, operator, run);
            },
          );
        };
      }
      case "aggregate":
      case "distinct": {
        const child = prepare(rel.input, rel.op === "aggregate" && pageReduction(rel, fts.enabled)),
          input = types(rel.input);
        if (rel.op === "distinct" && input.length === 0) {
          // Empty tuples form one class only when at least one arrived. Scalar aggregation
          // would invent its empty-input row. Consume the entire child (no early-stop hint).
          const minimum = 2 * BATCH_ROWS;
          fixed(rel, minimum);
          return (runtime, downstream) =>
            instantiate(
              runtime,
              rel,
              input,
              minimum,
              BATCH_ROWS,
              (context) =>
                new LimitOperator(1, 0, context.arena, counted(runtime, rel, downstream)),
              (operator) => {
                runtime.onAbort((reason) => operator.abort(reason));
                return child(runtime, operator, []);
              },
            );
        }
        const aggregate: Extract<Rel, { op: "aggregate" }> =
          rel.op === "aggregate"
            ? rel
            : {
                ...rel,
                op: "aggregate",
                groupBy: input.map((_, c) => c),
                groupingSets: null,
                aggregates: [],
              };
        if (aggregate.aggregates.some(isJsonAggregate)) {
          const minimum = jsonAggregateMinimum(aggregate, input),
            loans = jsonAggregateLoans(aggregate);
          const deliveryBase = JSON_PHASE_FIXED + 2 * JSON_PHASE_IO + 4096;
          jsonPlanners.set(rel.id, deliveryBase);
          jsonAggregateRecipes.set(rel.id, { minimum, loans, rel: aggregate, input });
          registerPhaseProducer(rel.id);
          fixed(rel, minimum, rel.id, loans);
          if (!phaseParents.has(rel.id))
            throw new UnsupportedPlanError("JSON aggregate phase parent", {
              construct: "aggregate",
            });
          return (runtime, downstream, stops, rowsNeeded) => {
            const resume = phases.get(runtime)?.resume;
            const saved =
              resume?.kind === "json" && resume.rel === rel.id ? resume.phase : undefined;
            if (!saved && jsonFrontier.get(runtime) !== rel.id) {
              const waiting: Operator = {
                push: () => {
                  throw new Error("JSON aggregate frontier emitted early");
                },
                ready: () => Promise.resolve(),
                finish: () => undefined,
                abort: () => undefined,
              };
              return child(runtime, waiting, stops);
            }
            const deliveryCopies = checkpointDeliveryCopies(plan.root, rel);
            const shared = (grant: Grant) => ({
              grant,
              ...(deliveryCopies ? { deliveryCopies } : {}),
              allocateResult: (bytes: number) => runtime.allocateResultOwned(bytes),
              spill: runtime.request.spill,
              queryId: runtime.request.queryId,
              capacity: saved ? 0 : runtime.sizingBytes,
              retainedBytes: saved?.retainedBytes ?? 0,
              progressBytes: runtime.retainedProgressEnvelope(),
              signal: runtime.signal,
              ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
              stopped: () => stops.some((stop) => stop()),
              dispose: (release: () => void | Promise<void>) => runtime.dispose(release),
              handoff: async (phase: JsonPhase) => {
                const state = phases.get(runtime);
                if (!state || state.pending)
                  throw new Error("Missing/overlapping JSON aggregate phase");
                const retaining =
                  (exceptParents.get(rel.id)?.size ?? 0) +
                    (joinParents.get(rel.id)?.size ?? 0) +
                    (windowParents.get(rel.id)?.size ?? 0) +
                    (unionParents.get(rel.id)?.size ?? 0) >
                  0;
                const admitted = retaining
                  ? {
                      ...phase,
                      progressBytes: Math.max(phase.progressBytes, 4 * phase.retainedBytes),
                    }
                  : phase;
                state.pending = { kind: "json" as const, rel: rel.id, phase: admitted };
                await checkpointRetainingParents(state, rel.id);
                runtime.beginHandoff();
              },
            });
            return instantiate(
              runtime,
              saved ? { id: rel.id, op: "project", profileAs: rel } : rel,
              input,
              saved ? deliveryBase : minimum,
              BATCH_ROWS,
              (context, grant) =>
                saved
                  ? new JsonPhaseOperator(
                      [],
                      context,
                      { ...shared(grant), resume: saved },
                      types(rel),
                      counted(runtime, rel, downstream),
                    )
                  : new JsonAggregateOperator(
                      aggregate,
                      context,
                      {
                        ...shared(grant),
                        loans: Array.from({ length: loans }, (_, slot) => runtime.loan(rel, slot)),
                      },
                      counted(runtime, rel, downstream),
                    ),
              (operator) => {
                runtime.onAbort((reason) => operator.abort(reason));
                runtime.dispose(() => operator.closed);
                return (async () => {
                  try {
                    if (operator instanceof JsonPhaseOperator) await operator.resume();
                    else await child(runtime, operator, [...stops, () => operator.stopped]);
                  } catch (error) {
                    operator.abort(error);
                    await operator.closed.catch(() => undefined);
                    throw error;
                  } finally {
                    const profile = runtime.profile(rel);
                    profile.spilledBytes += operator.spilledBytes;
                    profile.spillPasses += operator.spillPasses;
                  }
                })();
              },
            );
          };
        }
        if (aggregate.aggregates.some(isOrderedSet)) {
          const measured = measureCompilerBuffers(
            compilation,
            input,
            BATCH_ROWS,
            (context) => orderedSetArguments(aggregate, context),
            () => undefined,
            "aggregate",
          );
          const minimum = orderedSetMinimumBytes(aggregate, input) + measured;
          const loanSlots = aggregate.aggregates.length + 2;
          fixed(rel, minimum, rel.id, loanSlots);
          if (
            options.groupedPercentiles !== false &&
            !plan.volatile &&
            supportsPercentile(aggregate, input)
          ) {
            const shape = dictionaryHashShape({ ...aggregate, aggregates: [] }, input);
            if (shape !== null)
              percentilePlanners.set(rel.id, { rel: aggregate, input, compiler: measured, shape });
          }
          return (runtime, downstream) => {
            const selected = percentileChoices.get(runtime)?.get(rel.id);
            if (selected)
              return instantiate(
                runtime,
                rel,
                input,
                selected.minimum,
                BATCH_ROWS,
                (context, grant) =>
                  new PercentileOperator(
                    aggregate,
                    context,
                    grant,
                    selected.bound,
                    runtime.signal,
                    counted(runtime, rel, downstream),
                  ),
                (operator) => {
                  runtime.onAbort((reason) => operator.abort(reason));
                  runtime.dispose(() => operator.closed);
                  return (async () => {
                    try {
                      await child(runtime, operator, []);
                    } catch (error) {
                      operator.abort(error);
                      await operator.closed.catch(() => undefined);
                      throw error;
                    }
                  })();
                },
                true,
              );
            return instantiate(
              runtime,
              rel,
              input,
              minimum,
              BATCH_ROWS,
              (context, grant) =>
                new OrderedSetOperator(
                  aggregate,
                  context,
                  {
                    grant,
                    loans: Array.from({ length: loanSlots }, (_, slot) => runtime.loan(rel, slot)),
                    spill: runtime.request.spill,
                    queryId: runtime.request.queryId,
                    signal: runtime.signal,
                  },
                  counted(runtime, rel, downstream),
                ),
              (operator) => {
                runtime.onAbort((reason) => operator.abort(reason));
                runtime.dispose(() => operator.closed);
                return (async () => {
                  try {
                    await child(runtime, operator, []);
                  } catch (error) {
                    operator.abort(error);
                    // Disposal also observes cleanup failures; retain this statement's first error.
                    await operator.closed.catch(() => undefined);
                    throw error;
                  }
                })();
              },
            );
          };
        }
        const top = groupTops.get(rel.id);
        const outputOptions: AggregateOptions = {
          ...(top === undefined ? {} : { outputTopN: top }),
          groupedDistinctBitmap: options.groupedDistinctBitmap !== false,
          scalarByteDistinct: options.scalarByteDistinct !== false,
          groupedUpdateFusion: options.groupedUpdateFusion !== false,
          batchDictionaryMinMax: options.batchDictionaryMinMax !== false,
        };
        const domain =
          options.domainCountSum !== false &&
          rel.op === "aggregate" &&
          aggregate.groupingSets === null &&
          supportsDomainCountSum(aggregate, { input }, outputOptions)
            ? domainSource(rel)
            : null;
        const safeFloatAvgRefs =
          rel.op === "aggregate" && aggregate.groupingSets === null
            ? traceSafeFloatAvgs(aggregate)
            : null;
        if (domain !== null) {
          const source = readSources.get(domain.scan.id);
          if (source === undefined) throw new TypeError("Missing domain scan recipe");
          readSources.set(domain.scan.id, { ...source, domainColumn: domain.column });
          domainPlans++;
        }
        const minimum = measureCompilerBuffers(
          compilation,
          input,
          BATCH_ROWS,
          (context, grant) =>
            domain === null
              ? new AggregateOperator(aggregate, context, grant, DISCARD, outputOptions)
              : new DomainCountSumOperator(aggregate, context, grant, DISCARD, outputOptions),
          (operator) => operator.abort(undefined),
        );
        const star =
          options.starDictionary === false || rel.op !== "aggregate" || !terminalStar(plan, rel.id)
            ? null
            : starDictionaryShape(aggregate, plan.volatile);
        if (star) {
          const identity: OperatorIdentity = {
            id: nextPhysicalId++,
            op: "project",
            profileAs: rel,
          };
          starPlanners.set(rel.id, { shape: star, identity });
          starCompilers.set(rel.id, minimum);
          fixed(identity, 0, rel.id);
        }
        const externalCompiler = measureCompilerBuffers(
          compilation,
          input,
          BATCH_ROWS,
          (context) => aggregate.aggregates.map((call) => externalCallArguments(call, context)),
          () => undefined,
        );
        const external: AggregateStrategy = {
          kind: "external",
          minimum:
            externalCompiler + externalAggregateMinimum(aggregate, input, outputOptions.outputTopN),
          loans: externalAggregateLoans(aggregate, input, outputOptions.outputTopN),
        };
        const fixedHash =
          aggregate.groupBy.length <= 8 &&
          aggregate.groupBy.every((c) =>
            [
              "bool",
              "int32",
              "int64",
              "float32",
              "float64",
              "date",
              "time",
              "timestamp",
              "uuid",
            ].includes(input[c]?.kind ?? ""),
          ) &&
          aggregate.aggregates.every(
            (call) =>
              !call.distinct &&
              call.filter === null &&
              call.orderBy.length === 0 &&
              (call.fn === "count" ||
                call.fn === "count_star" ||
                (["sum", "avg"].includes(call.fn) &&
                  ["float32", "float64"].includes(call.args[0]?.type.kind ?? ""))),
          );
        // Without a handoff nothing can fund a larger pass later: what the first row of any keys
        // needs is part of the minimum.
        const firstRow =
          fixedHash && !phaseCapable.has(rel.id)
            ? measureCompilerBuffers(
                compilation,
                input,
                BATCH_ROWS,
                (context, grant) =>
                  chargeFixedPass(aggregate, context, grant, DISCARD, outputOptions),
                (pass) => pass.abort(undefined),
              )
            : 0;
        const hashMinimum = Math.max(minimum + (512 << 10), firstRow);
        const restore: AggregateStrategy = {
          kind: "restore",
          minimum: minimum + restoredMinimum(aggregate, input),
          loans: restoredLoans(aggregate),
        };
        aggregatePlanners.set(rel.id, {
          rel: aggregate,
          input,
          compiler: minimum,
          output: outputOptions,
          external,
          fixed: fixedHash,
          hashMinimum,
          restore,
          hybrid:
            !plan.volatile &&
            (phaseCapable.has(rel.id) || fixedHash) &&
            aggregate.groupingSets === null &&
            aggregate.aggregates.every(
              (call) =>
                call.orderBy.length === 0 &&
                (!call.distinct || call.fn === "count") &&
                call.args.every((arg) => arg.op === "column"),
            )
              ? {
                  kind: "hybrid",
                  // Only this producer phase exists now. The sorted restore graph
                  // is atomically admitted after eviction retires these grants; reserving
                  // its dormant sort lanes here would inflate a memory-fitting hash minimum.
                  minimum: hashMinimum + HYBRID_IO_BYTES,
                  loans: 2,
                }
              : null,
          scalar: plan.volatile ? null : scalarHashMinimum(aggregate, input, minimum),
          dictionary: plan.volatile ? null : dictionaryHashShape(aggregate, input),
          domain,
        });
        if (aggregatePlanners.get(rel.id)?.hybrid != null) registerPhaseProducer(rel.id);
        fixed(rel, external.minimum, rel.id, external.loans);
        const executeAggregate: Recipe = (runtime, downstream) => {
          const strategy = aggregateChoices.get(runtime)?.get(rel.id);
          if (strategy === undefined) throw new Error("Aggregation strategy was not admitted");
          return instantiate(
            runtime,
            rel,
            input,
            strategy.minimum,
            BATCH_ROWS,
            (context, grant) => {
              const target = counted(runtime, rel, downstream);
              const safeFloatAvgs = resolveSafeFloatAvgs(safeFloatAvgRefs, runtime);
              const config = {
                signal: runtime.signal,
                ...outputOptions,
                ...(safeFloatAvgs === undefined ? {} : { safeFloatAvgs }),
              };
              const selected = starChoices.get(runtime);
              if (selected?.shape.aggregate.id === rel.id) {
                // Equality IDs have no lexical order. The original parent sort/top-N sees
                // restored TEXT; never select groups by the encoded key values here.
                delete config.outputTopN;
                const actual = selected.shape.aggregate;
                return new AggregateOperator(
                  actual,
                  { ...context, input: types(actual.input) },
                  grant,
                  target,
                  config,
                );
              }
              if (strategy.kind === "restore") {
                const resume = phases.get(runtime)?.resume;
                if (resume?.kind !== "aggregate" || resume.rel !== rel.id)
                  throw new Error("Missing saved restoration phase");
                return new RestoredAggregateOperator(
                  aggregate,
                  context,
                  {
                    grant,
                    sharedStep: runtime.aggregateSharedStep(rel),
                    loans: Array.from({ length: strategy.loans }, (_, slot) =>
                      runtime.loan(rel, slot),
                    ),
                    spill: runtime.request.spill,
                    queryId: runtime.request.queryId,
                    signal: runtime.signal,
                  },
                  resume.phase,
                  target,
                );
              }
              if (strategy.kind === "hybrid") {
                const state = phases.get(runtime);
                if (!state) throw new Error("Missing aggregate phase execution");
                const resume =
                  state.resume?.kind === "aggregate" && state.resume.rel === rel.id
                    ? state.resume.phase
                    : undefined;
                return new HybridAggregateOperator(
                  aggregate,
                  context,
                  {
                    grant,
                    extras: Array.from({ length: strategy.loans }, (_, slot) =>
                      runtime.loan(rel, slot),
                    ),
                    hashMinimum: aggregatePlanners.get(rel.id)?.hashMinimum ?? 0,
                    progressBytes: runtime.operatorStep(rel),
                    ioMinimum: strategy.minimum - (aggregatePlanners.get(rel.id)?.hashMinimum ?? 0),
                    spill: runtime.request.spill,
                    queryId: runtime.request.queryId,
                    signal: runtime.signal,
                    fixed: aggregatePlanners.get(rel.id)?.fixed ?? false,
                    ...(resume === undefined ? {} : { resume }),
                    ...(phaseCapable.has(rel.id)
                      ? {
                          handoff: async (phase: HybridPhase) => {
                            if (state.pending) throw new Error("Concurrent aggregate handoffs");
                            state.pending = { kind: "aggregate", rel: rel.id, phase };
                            await checkpointRetainingParents(state, rel.id);
                            runtime.beginHandoff();
                          },
                        }
                      : {}),
                  },
                  target,
                  safeFloatAvgs === undefined ? outputOptions : { ...outputOptions, safeFloatAvgs },
                );
              }
              if (strategy.kind === "external")
                return new ExternalAggregateOperator(
                  aggregate,
                  context,
                  {
                    grant,
                    loans: Array.from({ length: strategy.loans }, (_, slot) =>
                      runtime.loan(rel, slot),
                    ),
                    spill: runtime.request.spill,
                    queryId: runtime.request.queryId,
                    signal: runtime.signal,
                  },
                  target,
                  outputOptions.outputTopN,
                );
              if (strategy.kind === "domain" && domain !== null) {
                const certificate = runtime.sourceDomain(domain.scan.id);
                if (certificate === undefined) throw new Error("Missing admitted exact domain");
                const operator = new DomainCountSumOperator(
                  aggregate,
                  context,
                  grant,
                  target,
                  config,
                );
                operator.bounds(certificate.low, certificate.high, certificate.rows);
                // Admitted direct, possibly for a sparse domain the general plan did not fit.
                operator.seal(true);
                return operator;
              }
              return new AggregateOperator(aggregate, context, grant, target, config);
            },
            (operator) => {
              runtime.onAbort((reason) => operator.abort(reason));
              if (
                !(operator instanceof ExternalAggregateOperator) &&
                !(operator instanceof HybridAggregateOperator) &&
                !(operator instanceof RestoredAggregateOperator)
              )
                return child(runtime, operator, []);
              runtime.dispose(() => operator.closed);
              return (async () => {
                try {
                  const state = phases.get(runtime);
                  if (
                    (operator instanceof HybridAggregateOperator ||
                      operator instanceof RestoredAggregateOperator) &&
                    state?.resume?.rel === rel.id
                  )
                    await operator.finish();
                  else await child(runtime, operator, []);
                  if (operator instanceof RestoredAggregateOperator) {
                    runtime.profile(rel).spilledBytes = operator.profile.spilledBytes;
                    runtime.profile(rel).spillPasses = operator.profile.spillPasses;
                  }
                  if (operator instanceof HybridAggregateOperator) {
                    runtime.profile(rel).spilledBytes = operator.profile.spilledBytes;
                    runtime.profile(rel).spillPasses =
                      operator.profile.passes + operator.profile.evictions;
                  }
                } catch (error) {
                  operator.abort(error);
                  await operator.closed.catch(() => undefined);
                  throw error;
                }
              })();
            },
            strategy.kind === "hash" || strategy.kind === "domain",
          );
        };
        return (runtime, downstream, stops) => {
          const selected = starChoices.get(runtime);
          if (selected?.shape.aggregate.id !== rel.id)
            return executeAggregate(runtime, downstream, stops);
          return instantiate(
            runtime,
            selected.identity,
            [],
            selected.bound.books,
            1,
            (_context, grant) => new StarDictionaryBooks(selected.shape, grant),
            (books) => {
              starBooks.set(runtime, books);
              return (async () => {
                try {
                  await executeAggregate(
                    runtime,
                    starColumns((batch) => books.decode(batch), downstream),
                    stops,
                  );
                } finally {
                  starBooks.delete(runtime);
                  books.close();
                }
              })();
            },
            true,
          );
        };
      }
      case "sort":
      case "window": {
        if (rel.op === "window" && numbersRows(rel)) {
          const child = prepare(rel.input),
            input = types(rel.input);
          // Its own identity: it needs none of the lanes a buffering window reserves.
          const identity = { id: nextPhysicalId++, op: "limit" as const, profileAs: rel };
          const minimum = measureCompilerBuffers(
            compilation,
            input,
            BATCH_ROWS,
            (context) => new RowOrdinalOperator(context.arena, { next: 1 }, DISCARD),
            (operator) => operator.abort(undefined),
          );
          fixed(identity, minimum, rel.id);
          return (runtime, downstream, stops, rowsNeeded) =>
            instantiate(
              runtime,
              identity,
              input,
              minimum,
              BATCH_ROWS,
              (context) => {
                let counters = rowCounters.get(runtime);
                if (counters === undefined) {
                  counters = new Map<number, RowCounter>();
                  rowCounters.set(runtime, counters);
                }
                let counter = counters.get(rel.id);
                if (counter === undefined) counters.set(rel.id, (counter = { next: 1 }));
                return new RowOrdinalOperator(
                  context.arena,
                  counter,
                  counted(runtime, rel, downstream),
                );
              },
              (operator) => {
                runtime.onAbort((reason) => operator.abort(reason));
                return child(runtime, operator, stops, rowsNeeded);
              },
            );
        }
        if (rel.op === "window") nativeParentIds.add(rel.id);
        if (rel.op === "sort") {
          const shape = groupTopNShape(rel);
          if (shape) groupTops.set(shape.aggregate.id, shape.spec);
        }
        const late = rel.op === "sort" && options.lateSort !== false ? lateSortShape(rel) : null;
        if (late !== null && rel.op === "sort") {
          if (late.hasParamLimit) lateParamSorts.push(rel);
          return prepareLate(rel, late);
        }
        const topNTarget = rel.op === "sort" ? topNScanTarget(rel) : null;
        const child = prepare(rel.input),
          input = types(rel.input);
        const keys =
          rel.op === "sort"
            ? keyProjection(
                input,
                rel.keys.map((key) => key.expr),
              )
            : setupWindow(rel, input, true, initSlots);
        const physical = windowInputLayout(keys.exprs, inputBindings(rel.input), true);
        const sortKeys = rel.op === "sort" ? order(rel.keys, keys.indexes.map(physical.index)) : [];
        if (
          rel.op === "sort" &&
          physical.types.every(simpleAggregateType) &&
          sortMode(physical.types, sortKeys) === "keys"
        )
          sortRows.set(rel.id, {
            input: rel.input,
            exprs: physical.exprs,
            types: physical.types,
            keys: sortKeys,
            held: rel.withTies,
          });
        const outputExprs = input.map((type, c): ScalarExpr => ({
          op: "column",
          index: physical.index(c),
          type,
        }));
        if (rel.op === "window")
          for (let k = 0; k < rel.functions.length; k++) {
            const type = rel.functions[k]?.type;
            if (type !== undefined)
              outputExprs.push({ op: "column", index: physical.types.length + k, type });
          }
        const make = (
          context: CompileContext,
          grant: Grant | null,
          downstream: Operator,
          runtime?: QueryRuntime,
          stops: readonly Stop[] = [],
        ) => {
          const extended = { ...context, input: keys.types };
          const output = new ProjectOperator(
            outputExprs,
            {
              ...context,
              input: [
                ...physical.types,
                ...(rel.op === "window" ? rel.functions.map((call) => call.type) : []),
              ],
            },
            downstream,
          );
          const bound = resolveRankingBound(windowBounds.get(rel.id), runtime?.params.slots);
          let estimatedWindowRows: number | undefined;
          if (rel.op === "window" && bound !== undefined && runtime !== undefined) {
            let cur: Rel = rel.input;
            while (cur.op === "project") cur = cur.input;
            if (cur.op === "scan" && cur.filter === null) {
              estimatedWindowRows = runtime.knownSourceRows(cur.tableId) ?? undefined;
            }
          }
          const windowSpec =
            rel.op === "window"
              ? {
                  types: physical.types,
                  ...(bound === undefined ? {} : { topK: bound }),
                  ...(estimatedWindowRows === undefined
                    ? {}
                    : { estimatedRows: estimatedWindowRows }),
                  ...(runtime === undefined ? {} : { roomBytes: runtime.sizingBytes }),
                  ...(checkpointableWindows.has(rel.id) ? { checkpointable: true } : {}),
                  partitionBy: rel.partitionBy.map(physical.index),
                  orderBy: (keys as ReturnType<typeof setupWindow>).orderBy.map((key) => ({
                    ...key,
                    column: physical.index(key.column),
                  })),
                  functions: (keys as ReturnType<typeof setupWindow>)
                    .functions(extended, runtime === undefined)
                    .map((call) => remapWindowFunction(call, physical.index, keys.types.length)),
                }
              : null;
          if (runtime === undefined || grant === null) {
            if (windowSpec === null) sortMode(physical.types, sortKeys);
            else {
              validateWindowSpec(windowSpec);
              sortMode(physical.types, [
                ...windowSpec.partitionBy.map((column) => ({
                  column,
                  direction: "asc" as const,
                  nulls: "last" as const,
                  collation: null,
                })),
                ...windowSpec.orderBy,
              ]);
            }
            return {
              operator: new ProjectOperator(physical.exprs, context, DISCARD),
              breaker: null,
            };
          }
          const shared = {
            grant,
            spill: runtime.request.spill,
            queryId: runtime.request.queryId,
            signal: runtime.signal,
          };
          let breaker: SortOperator | WindowOperator;
          if (rel.op === "sort")
            breaker = new SortOperator(
              {
                types: physical.types,
                keys: sortKeys,
                limit: runtime.bounds(rel).limit,
                offset: runtime.bounds(rel).offset,
                withTies: rel.withTies,
              },
              {
                ...shared,
                columnar: options.columnarSort !== false,
                columnarOwnership: true,
                columnarDictionaries: true,
                columnarCompression: true,
              },
              output,
            );
          else {
            if (windowSpec === null) throw new TypeError("missing window specification");
            breaker = new WindowOperator(
              windowSpec,
              {
                ...shared,
                stopped: () => stops.some((stop) => stop()),
                retireVarlen: () => context.arena.retireVarlen(),
                ...(context.resolveInitPlan === undefined
                  ? {}
                  : { resolveInitPlan: context.resolveInitPlan }),
              },
              output,
            );
          }
          return { operator: new ProjectOperator(physical.exprs, context, breaker), breaker };
        };
        const measured = measureCompilerBuffers(
          compilation,
          input,
          BATCH_ROWS,
          (context) => make(context, null, DISCARD),
          (value) => value.operator.abort(undefined),
          rel.op,
        );
        const base =
          rel.op === "sort"
            ? sortMinimumBytes(physical.types)
            : checkpointableWindows.has(rel.id)
              ? windowRetainingMinimumBytes(physical.types, rel.functions.length)
              : windowMinimumBytes(physical.types, rel.functions.length);
        // The operator helper already includes its constructor's fixed buffers. Add only
        // this recipe's kernel arena; adding all measured bytes would count pools twice.
        const minimum = base + measured;
        fixed(rel, minimum);
        return (runtime, downstream, stops) =>
          rel.op === "sort" && runtime.bounds(rel).limit === 0
            ? downstream.finish()
            : instantiate(
                runtime,
                rel,
                input,
                minimum + (phases.get(runtime)?.savedWindows.get(rel.id)?.minimumBytes ?? 0),
                BATCH_ROWS,
                (context, grant) =>
                  make(context, grant, counted(runtime, rel, downstream), runtime, stops),
                ({ operator, breaker }) => {
                  if (breaker === null) throw new TypeError("missing execution breaker");
                  runtime.onAbort((reason) => operator.abort(reason));
                  runtime.dispose(() => breaker.closed);
                  return (async () => {
                    const state = phases.get(runtime);
                    if (breaker instanceof WindowOperator) state?.windows.set(rel.id, breaker);
                    try {
                      const saved = state?.savedWindows.get(rel.id);
                      if (saved && breaker instanceof WindowOperator) {
                        await breaker.restore(saved);
                        if (state?.savedWindows.get(rel.id) === saved)
                          state.savedWindows.delete(rel.id);
                      }
                      const topNGate =
                        breaker instanceof SortOperator ? breaker.topNScanGate : null;
                      const activeTopN =
                        topNTarget !== null &&
                        topNGate !== null &&
                        (topNTarget.probes.length === 0 ||
                          probeTopNConstExprs(topNTarget.probes, runtime, resolveCall))
                          ? { column: topNTarget.column, gate: topNGate }
                          : null;
                      await withScanTopN(runtime, topNTarget?.scanId ?? -1, activeTopN, () =>
                        child(runtime, operator, []),
                      );
                      const p = breaker.profile,
                        out = runtime.profile(rel);
                      out.spilledBytes = p.spilledBytes + ("sort" in p ? p.sort.spilledBytes : 0);
                      out.spillPasses = "mergePasses" in p ? p.mergePasses : p.sort.mergePasses;
                    } catch (error) {
                      operator.abort(error);
                      await breaker.closed.catch(() => undefined);
                      throw error;
                    } finally {
                      state?.windows.delete(rel.id);
                    }
                  })();
                },
              );
      }
      case "join": {
        nativeParentIds.add(rel.id);
        const kept = recursiveJoins.get(rel.id);
        if (
          rel.algorithm === "nestedLoop" &&
          (rel.leftKeys.length !== 0 || rel.rightKeys.length !== 0)
        )
          throw new UnsupportedPlanError("a keyed nested-loop physical join", {
            construct: "join",
          });
        // A child join supplies only what this join's demand, condition and keys read.
        const read = joinOutputDemand.get(rel.id);
        const conditioned = conditionColumns(rel);
        if (conditioned !== null) {
          const width = rel.left.output.length;
          const demand = (child: Rel, keys: readonly ScalarExpr[], from: number): void => {
            const emitted = existence(rel) && from > 0 ? [] : read;
            if (child.op !== "join" || emitted === undefined) return;
            const columns = [...emitted, ...conditioned]
              .filter((c) => c >= from && c < from + child.output.length)
              .map((c) => c - from);
            // Keys the walker cannot classify leave that child fully demanded.
            const all = columnsRead(keys, new Set(columns));
            if (all !== null) joinOutputDemand.set(child.id, all);
          };
          demand(rel.left, rel.leftKeys, 0);
          demand(rel.right, rel.rightKeys, width);
        }
        const left = prepare(rel.left),
          right = prepare(rel.right),
          lt = types(rel.left),
          rt = types(rel.right);
        const lk = keyProjection(lt, rel.leftKeys),
          rk = keyProjection(rt, rel.rightKeys);
        compoundColumns.set(rel.id, Math.max(variableColumns(lk.types), variableColumns(rk.types)));
        const repeated = (indexes: readonly number[], input: readonly PhysicalType[]) => {
          const counts = new Map<number, number>();
          for (const index of indexes)
            if (
              ["text", "bytes", "json", "array", "enum", "decimal"].includes(at(input, index).kind)
            )
              counts.set(index, (counts.get(index) ?? 0) + 1);
          return new Map([...counts].filter(([, count]) => count > 1));
        };
        keyedInputs.set(rel.id, [
          { input: rel.left, exprs: lk.exprs, repeats: repeated(lk.indexes, lk.types) },
          { input: rel.right, exprs: rk.exprs, repeats: repeated(rk.indexes, rk.types) },
        ]);
        const lookup = kept === undefined ? null : lookupRecipe(rel);
        if (
          lookup === null &&
          canDirectJoinLookup(
            rel,
            kept !== undefined,
            plan.volatile,
            jsonDescendants,
            hybridDescendants,
          )
        ) {
          probeFirstCandidates.add(rel.id);
        }
        const correlated = rel.correlated ?? 0;
        const encodedGroup =
          rel.kind === "mark" &&
          correlated > 0 &&
          new KeyLayout(
            lk.indexes.slice(0, correlated).map((index) => at(lk.types, index)),
            rel.nullSafe.slice(0, correlated),
          ).family === "enc";
        compoundCopies.set(rel.id, encodedGroup ? 6 : 5);
        const make = (
          context: CompileContext,
          grant: Grant | null,
          downstream: Operator,
          runtime?: QueryRuntime,
          stops: readonly Stop[] = [],
          fallbackMinimum = 0,
        ) => {
          const actual = runtime ? starRel(runtime, rel) : rel;
          if (actual.op !== "join") throw new Error("Star join changed operator");
          const lt = types(actual.left),
            rt = types(actual.right);
          const leftIdentity = actual.leftKeys.every((expr) => expr.op === "column");
          const rightIdentity = actual.rightKeys.every((expr) => expr.op === "column");
          const lk = leftIdentity
            ? {
                exprs: null as readonly ScalarExpr[] | null,
                indexes: actual.leftKeys.map((expr) => (expr as { readonly index: number }).index),
                types: lt,
              }
            : keyProjection(lt, actual.leftKeys);
          const rk = rightIdentity
            ? {
                exprs: null as readonly ScalarExpr[] | null,
                indexes: actual.rightKeys.map((expr) => (expr as { readonly index: number }).index),
                types: rt,
              }
            : keyProjection(rt, actual.rightKeys);
          const directLookup =
            lookup !== null ||
            runtime === undefined ||
            grant === null ||
            probeFirstActive.get(runtime) !== true ||
            !probeFirstCandidates.has(rel.id) ||
            actual !== rel ||
            phases.get(runtime)?.savedJoins.has(rel.id) === true
              ? null
              : findDirectJoinIndex(rel, lk.indexes, runtime.view.catalog);
          const createHashJoin = () => {
            const predicateTypes =
              rel.residual !== null || (rel.filter !== undefined && rel.filter !== null)
                ? [...lt, ...rt]
                : lt;
            const hasVariableLeftKey = lk.exprs?.some(variableWidthExpr) === true;
            const hasVariableRightKey = rk.exprs?.some(variableWidthExpr) === true;
            const hasVariableKey = hasVariableLeftKey || hasVariableRightKey;
            const hasVariablePredicate =
              (rel.residual !== null && variableWidthExpr(rel.residual)) ||
              (rel.filter !== undefined && rel.filter !== null && variableWidthExpr(rel.filter));
            const predicateRowHost = hasVariablePredicate
              ? ensureRowExpressionHost(context.arena, {
                  signal: runtime?.signal,
                  grow: grant ? grantGrow(grant) : undefined,
                })
              : null;
            if (predicateRowHost !== null && grant !== null) {
              const step = new StepCharge(grant);
              context.arena.varlenCharge = step;
              predicateRowHost.useStep(step);
            }
            const predicateContext = { ...context, input: predicateTypes };
            const conditionOptions = {
              host: predicateRowHost,
              signal: runtime?.signal,
              capBytes: runtime?.governor.capBytes,
              onRefuse:
                runtime !== undefined && grant !== null
                  ? (need: number): never =>
                      throwExpressionAdmissionError(
                        runtime,
                        grant,
                        "join predicate",
                        need,
                        grant.allocated + need,
                        Math.max(0, need - allocatableFree(grant)),
                        false,
                        0,
                        false,
                      )
                  : undefined,
            };
            const spec: HashJoinSpec = {
              oldestFirst: plan.root.op === "modify" && plan.root.onRepeat === "first",
              kind: rel.kind === "cross" ? "inner" : rel.kind,
              probeTypes: lk.types,
              buildTypes: rk.types,
              probeKeys: lk.indexes,
              buildKeys: rk.indexes,
              nullSafe: rel.nullSafe,
              ...(rel.correlated === undefined ? {} : { correlated: rel.correlated }),
              residual: condition(
                rel.residual,
                predicateContext,
                lt.length,
                lk.types.length,
                rt.length,
                // [NOT] IN tells NULL from FALSE.
                { ...conditionOptions, threeValued: rel.kind === "mark" },
              ),
              range:
                rel.residual === null || rel.kind === "mark"
                  ? null
                  : joinRangeOf(
                      rel.residual,
                      lt.length,
                      (expr) => compileExpr(expr, predicateContext),
                      rel.nearest ?? null,
                    ),
              either:
                rel.residual === null || rel.either !== true
                  ? null
                  : joinEitherOf(rel.residual, lt.length, (expr) =>
                      compileExpr(expr, predicateContext),
                    ),
              filter: condition(
                rel.filter ?? null,
                predicateContext,
                lt.length,
                lk.types.length,
                rt.length,
                conditionOptions,
              ),
              // Runtime filters are optional acceleration; scans still evaluate every predicate.
              publishes: [],
              compact: runtime?.compactJoins.has(rel.id) === true,
              unusedBuild: unusedOf(actual, lt.length, rt.length, rk.types.length),
              unusedProbe: unusedOf(actual, 0, lt.length, lk.types.length),
            };
            if (runtime === undefined || grant === null) validateHashJoinSpec(spec);
            const join =
              runtime === undefined || grant === null
                ? null
                : new HashJoin(
                    spec,
                    {
                      grant,
                      spill: runtime.request.spill,
                      queryId: runtime.request.queryId,
                      relId: rel.id,
                      signal: runtime.signal,
                      resolveInitPlan: (slot) => runtime.resolveInitPlan(slot),
                    },
                    phases.get(runtime)?.savedJoins.get(rel.id),
                  );
            const outputIdentity =
              rel.kind === "mark" || rel.kind === "semi" || rel.kind === "anti"
                ? leftIdentity
                : leftIdentity && rightIdentity;
            // Isolate variable join-key expression arenas and step loans from HashJoin's grant so
            // HashJoin allocations into `grant.extra` can never collide with a key step loan's repay().
            const keyCharge = hasVariableKey ? new KeyStepCharge(context.arena.charge) : null;
            const keyArena = keyCharge !== null ? new OutputArena(keyCharge, BATCH_ROWS) : null;
            const keyRowHost =
              keyArena !== null
                ? new RowExpressionHost(keyArena, {
                    signal: runtime?.signal,
                    grow: grant ? grantGrow(grant) : undefined,
                  })
                : null;
            let keyGrant: Grant | null = null;
            const setKeyGrant = (dedicated: Grant) => {
              keyGrant = dedicated;
              keyRowHost?.useVariableGrant(dedicated);
              keyCharge?.useGrant(dedicated);
            };
            const keyProgress =
              runtime !== undefined && grant !== null && keyRowHost !== null
                ? {
                    available: () => allocatableFree(keyGrant ?? grant),
                    signal: runtime.signal,
                    host: keyRowHost,
                    releaseIdle: () => {
                      if (keyGrant !== null) releaseIdle(keyGrant);
                    },
                    grow: (bytes: number) =>
                      growRequiredStep(runtime, keyGrant ?? grant, "join key expression", bytes),
                  }
                : undefined;
            const buildTarget: Operator =
              join === null
                ? DISCARD
                : runtime === undefined || rel.keySlots === undefined
                  ? join.build
                  : new KeySlotTap(slots, keySetsOf(runtime, rel.id, slots.length), join.build);
            const build =
              rk.exprs === null
                ? buildTarget
                : new ProjectOperator(
                    rk.exprs,
                    {
                      ...context,
                      arena: hasVariableRightKey && keyArena ? keyArena : context.arena,
                      input: rt,
                    },
                    buildTarget,
                    hasVariableRightKey ? keyProgress : undefined,
                  );
            const gate =
              join === null || runtime === undefined
                ? null
                : lookup !== null
                  ? lookup.gate(runtime, join, build, lk, () => right(runtime, build, []))
                  : directLookup !== null && grant !== null
                    ? new DirectJoinLookup({
                        runtime,
                        join,
                        build,
                        grant,
                        spec: directLookup,
                        scan: rel.right as Extract<Rel, { op: "scan" }>,
                        whole: () => right(runtime, build, []),
                      })
                    : null;
            let outputTarget: Operator;
            if (outputIdentity) {
              outputTarget = downstream;
            } else {
              const output = columns(lk.types).slice(0, lt.length);
              if (rel.kind === "mark")
                output.push({ op: "column", index: lk.types.length, type: { kind: "bool" } });
              else if (rel.kind !== "semi" && rel.kind !== "anti")
                for (let c = 0; c < rt.length; c++)
                  output.push({
                    op: "column",
                    index: lk.types.length + c,
                    type: at(rt, c),
                  });
              const joinTypes =
                rel.kind === "mark"
                  ? [...lk.types, { kind: "bool" } as const]
                  : rel.kind === "semi" || rel.kind === "anti"
                    ? lk.types
                    : [...lk.types, ...rk.types];
              outputTarget = new ProjectOperator(
                output,
                { ...context, input: joinTypes },
                downstream,
              );
            }
            const joined = join?.probe(outputTarget);
            const probeTarget = joined === undefined ? DISCARD : (gate?.before(joined) ?? joined);
            const probe =
              lk.exprs === null
                ? probeTarget
                : new ProjectOperator(
                    lk.exprs,
                    {
                      ...untilStopped(context, stops),
                      arena: hasVariableLeftKey && keyArena ? keyArena : context.arena,
                      input: lt,
                    },
                    probeTarget,
                    hasVariableLeftKey ? keyProgress : undefined,
                  );
            return {
              join,
              build,
              probe,
              gate,
              directUnique: null as DirectUniqueJoin | null,
              spec,
              keyArena,
              setKeyGrant,
              hasVariableKey,
            };
          };
          if (
            runtime !== undefined &&
            grant !== null &&
            directLookup !== null &&
            canDirectUniqueJoin(rel, directLookup, leftIdentity, rightIdentity)
          ) {
            const directUnique = new DirectUniqueJoin({
              runtime,
              grant,
              fallbackMinimum,
              kind: rel.kind as "left" | "inner",
              spec: directLookup,
              scan: rel.right as Extract<Rel, { op: "scan" }>,
              downstream,
              createFallback: () => {
                const built = createHashJoin();
                if (built.join === null) throw new TypeError("missing fallback execution join");
                phases.get(runtime)?.joins.set(rel.id, built.join);
                return {
                  join: built.join,
                  build: built.build,
                  probe: built.join.probe(downstream),
                  whole: () => right(runtime, built.build, []),
                };
              },
            });
            return {
              join: null as HashJoin | null,
              build: DISCARD,
              probe: directUnique.probe(),
              gate: null as JoinLookup | DirectJoinLookup | null,
              directUnique,
              spec: null as HashJoinSpec | null,
              keyArena: null as OutputArena | null,
              setKeyGrant: () => undefined,
              hasVariableKey: false,
            };
          }
          return createHashJoin();
        };
        let base = 0;
        const measured = measureCompilerBuffers(
          compilation,
          lt,
          BATCH_ROWS,
          (context) => {
            const value = make(context, null, DISCARD);
            if (value.spec === null) throw new TypeError("missing join spec");
            base = hashJoinMinimumBytes(value.spec);
            compactSavings.set(
              rel.id,
              base - hashJoinMinimumBytes({ ...value.spec, compact: true }),
            );
            return value;
          },
          (value) => {
            value.probe.abort(undefined);
            value.build.abort(undefined);
            value.keyArena?.close();
          },
        );
        const slots: KeySlotSource[] = (rel.keySlots ?? []).map(({ slot, key }) => {
          const column = at(rk.indexes, key);
          return { slot, column, type: at(rk.types, column) };
        });
        const joinCache = arrayQuantifiedCacheSpec([rel.residual, rel.filter]);
        // The operator helper already includes its constructor's fixed buffers. Add only
        // this recipe's kernel arena; adding all measured bytes would count pools twice.
        const minimum = base + measured + joinCache.literalBytes;
        starCompilers.set(rel.id, measured);
        fixed(rel, minimum, rel.id, 0, arrayCacheParamExtra(joinCache));
        // A lookup reads the build side while probe rows wait.
        if (lookup === null) inTurn.add(rel.id);
        // `levels`: a join of a recursive step that runs once per level. The build stays for all of
        // them, and `levels` runs them.
        const run = (
          runtime: QueryRuntime,
          downstream: Operator,
          stops: Parameters<Recipe>[2],
          levels: ((join: HashJoin, probe: Operator) => MaybePromise<void>) | null,
        ): MaybePromise<void> => {
          const complete = starChoices.get(runtime)?.bound.joins.get(rel.id);
          const saved = runtime.compactJoins.has(rel.id) ? (compactSavings.get(rel.id) ?? 0) : 0;
          const admittedMin =
            (complete ?? minimum - saved) + arrayQuantifiedCacheBytes(joinCache, runtime.params);
          return instantiate(
            runtime,
            rel,
            lt,
            admittedMin,
            BATCH_ROWS,
            (context, grant) =>
              make(context, grant, counted(runtime, rel, downstream), runtime, stops, admittedMin),
            ({ join, build, probe, gate, directUnique, keyArena, setKeyGrant, hasVariableKey }) => {
              if (directUnique !== null) {
                runtime.onAbort((reason) => directUnique.abort(reason));
                runtime.dispose(() => directUnique.closed);
                return (async () => {
                  const state = phases.get(runtime);
                  try {
                    await directUnique.open();
                    if (runtime.handingOff) return;
                    if (
                      rel.skipEmptyProbe === true &&
                      rel.kind === "inner" &&
                      directUnique.emptyRight
                    ) {
                      checkEmptyProbeConstants(rel, runtime, resolveCall);
                      await probe.finish();
                    } else {
                      await left(runtime, probe, stops);
                    }
                    const fallback = directUnique.fallbackJoin;
                    if (fallback !== null) {
                      const p = fallback.profile,
                        out = runtime.profile(rel);
                      out.spilledBytes = p.spilledBytes;
                      out.spillPasses = p.spillPasses;
                    }
                  } catch (error) {
                    directUnique.abort(error);
                    await Promise.resolve(directUnique.closed).catch(() => undefined);
                    throw error;
                  } finally {
                    state?.joins.delete(rel.id);
                    directUnique.close();
                  }
                })();
              }
              if (join === null) throw new TypeError("missing execution join");
              runtime.onAbort((reason) => join.abort(reason));
              runtime.dispose(() => join.closed);
              return (async () => {
                const state = phases.get(runtime);
                state?.joins.set(rel.id, join);
                let dedicatedKeyGrant: Grant | null = null;
                try {
                  if (hasVariableKey) {
                    const [allocatedKeyGrant] = await runtime.governor.admitGroup({
                      label: `join-key#${String(rel.id)}`,
                      grants: [
                        {
                          label: `join-key#${String(rel.id)}`,
                          minimumBytes: 0,
                          spillable: true,
                        },
                      ],
                      signal: runtime.signal,
                    });
                    if (allocatedKeyGrant) {
                      dedicatedKeyGrant = allocatedKeyGrant;
                      runtime.keep(dedicatedKeyGrant);
                      returnIdleOnReclaim(dedicatedKeyGrant);
                      setKeyGrant(dedicatedKeyGrant);
                    }
                  }
                  const saved = state?.savedJoins.get(rel.id);
                  if (saved) {
                    await join.restore(saved);
                    if (state?.savedJoins.get(rel.id) === saved) state.savedJoins.delete(rel.id);
                  }
                  if (gate !== null) await gate.open();
                  else if (!join.buildComplete)
                    await runtime.inTurn(rel.id, rel.right.id, () => right(runtime, build, []));
                  if (runtime.handingOff) return;
                  if (slots.length > 0)
                    fillKeySlots(runtime, slots, keySetsOf(runtime, rel.id, slots.length));
                  if (levels !== null) {
                    await levels(join, probe);
                    await probe.finish();
                  } else if (
                    rel.skipEmptyProbe === true &&
                    (rel.kind === "inner" || rel.kind === "cross" || rel.kind === "semi") &&
                    join.buildComplete &&
                    join.profile.buildRows === 0
                  ) {
                    checkEmptyProbeConstants(rel, runtime, resolveCall);
                    await probe.finish();
                  } else {
                    // Every level of a recursion streams through this one run.
                    if (kept !== undefined)
                      recursions
                        .get(runtime)
                        ?.get(kept.rel.workTable)
                        ?.onRound(() => join.finishRound());
                    await left(runtime, probe, stops);
                  }
                  const p = join.profile,
                    out = runtime.profile(rel);
                  out.spilledBytes = p.spilledBytes;
                  out.spillPasses = p.spillPasses;
                } catch (error) {
                  join.abort(error);
                  await join.closed.catch(() => undefined);
                  throw error;
                } finally {
                  state?.joins.delete(rel.id);
                  const probeClosed = probe instanceof ProjectOperator ? probe.closed : undefined;
                  const buildClosed = build instanceof ProjectOperator ? build.closed : undefined;
                  if (probeClosed !== undefined || buildClosed !== undefined)
                    await Promise.allSettled([probeClosed, buildClosed]);
                  gate?.close();
                  keyArena?.close();
                  dedicatedKeyGrant?.close();
                }
              })();
            },
            complete !== undefined,
          );
        };
        if (kept === undefined || kept.shape.streaming)
          return (runtime, downstream, stops) => run(runtime, downstream, stops, null);
        const rounds = new WeakMap<
          QueryRuntime,
          { join: HashJoin; probe: Operator; output: ReturnType<typeof relay> }
        >();
        keptJoinRecipes.set(rel.id, (runtime, body) => {
          const output = relay();
          return run(runtime, output.sink, [], async (join, probe) => {
            rounds.set(runtime, { join, probe, output });
            try {
              await body();
            } finally {
              rounds.delete(runtime);
              output.to(null);
            }
          });
        });
        return (runtime, downstream, stops) => {
          const round = rounds.get(runtime);
          if (round === undefined) throw new TypeError("kept join outside its recursion");
          const { join, probe, output } = round;
          output.to(downstream);
          return left(
            runtime,
            {
              push: (batch, transfer) => probe.push(batch, transfer),
              ready: () => probe.ready(),
              finish: () => then(join.finishRound(), () => downstream.finish()),
              abort: (reason) => {
                probe.abort(reason);
              },
            },
            stops,
          );
        };
      }
      case "setOp": {
        // Lowering builds two-input set operations; fewer inputs is a malformed plan.
        if (rel.inputs.length < 2)
          throw new UnsupportedPlanError("a set operation over fewer than two inputs", {
            construct: "setOp",
          });
        if (rel.kind === "union" && rel.all) {
          // UNION ALL: every arm in order into one consumer; an arm's end is not the union's.
          // Lowering conforms each arm to the union's column types. When any arm can cut a
          // producer phase, UnionAllOperator tracks completed arms and checkpoints earlier arms
          // until no remaining arm can cut, preventing replay or loss in non-checkpointing parents.
          const arms = rel.inputs.map((input): Recipe => {
            const recipe = prepare(input);
            return (runtime, downstream, stops, rowsNeeded) =>
              runtime.inTurn(rel.id, input.id, () =>
                recipe(runtime, downstream, stops, rowsNeeded),
              );
          });
          inTurn.add(rel.id);
          const streamAll: Recipe = async (runtime, downstream, stops, rowsNeeded) => {
            const out = counted(runtime, rel, downstream);
            const arm: Operator = {
              get reclassifiesTransfers() {
                return out.reclassifiesTransfers === true;
              },
              push: (batch, transfer) => out.push(batch, transfer),
              ready: () => out.ready(),
              finish: () => undefined,
              abort: (reason) => {
                out.abort(reason);
              },
            };
            for (const recipe of arms) {
              if (stops.some((stop) => stop()) || runtime.handingOff) break;
              await recipe(runtime, arm, stops, rowsNeeded);
            }
            if (runtime.handingOff) return;
            await out.finish();
          };
          if (!jsonDescendants.has(rel.id) && !hybridDescendants.has(rel.id)) return streamAll;
          const input = types(rel);
          const minimum = unionAllMinimumBytes(input);
          nativeParentIds.add(rel.id);
          unionAllRecipes.add(rel.id);
          compoundColumns.set(rel.id, variableColumns(input));
          fixed(rel, minimum);
          return (runtime, downstream, stops, rowsNeeded) => {
            const state = phases.get(runtime);
            if (!state) return streamAll(runtime, downstream, stops, rowsNeeded);
            const saved = state.savedUnions.get(rel.id);
            return instantiate(
              runtime,
              rel,
              input,
              minimum + (saved?.minimumBytes ?? 0),
              1,
              (_context, grant) =>
                new UnionAllOperator(
                  input,
                  {
                    grant,
                    spill: runtime.request.spill,
                    queryId: runtime.request.queryId,
                    signal: runtime.signal,
                    stopped: () => stops.some((stop) => stop()),
                    ...(rowsNeeded === undefined ? {} : { rowsNeeded }),
                  },
                  counted(runtime, rel, downstream),
                ),
              (operator) => {
                runtime.onAbort((reason) => operator.abort(reason));
                runtime.dispose(() => operator.closed);
                return (async () => {
                  state.unions.set(rel.id, operator);
                  try {
                    const checkpoint = state.savedUnions.get(rel.id);
                    if (checkpoint) {
                      operator.restore(checkpoint);
                      if (state.savedUnions.get(rel.id) === checkpoint)
                        state.savedUnions.delete(rel.id);
                    }
                    const handingOff = () => runtime.handingOff;
                    for (let i = operator.completedArms; i < arms.length; i++) {
                      if (stops.some((stop) => stop()) || operator.stopped || handingOff()) break;
                      let laterCanCut = false;
                      for (let j = i; j < rel.inputs.length; j++) {
                        const armRel = rel.inputs[j];
                        if (armRel && armCanCut(runtime, armRel)) {
                          laterCanCut = true;
                          break;
                        }
                      }
                      if (!laterCanCut && !operator.flushed) {
                        await operator.flushToDownstream();
                        if (stops.some((stop) => stop()) || handingOff()) break;
                      }
                      const armRecipe = arms[i];
                      if (!armRecipe) continue;
                      if (operator.flushed) {
                        await armRecipe(runtime, operator.streamSink, stops, rowsNeeded);
                      } else {
                        const armStops = [...stops, () => operator.stopped];
                        const armDemand =
                          rowsNeeded === undefined
                            ? undefined
                            : () => Math.max(0, rowsNeeded() - operator.bufferedRows);
                        await armRecipe(runtime, operator.armSink, armStops, armDemand);
                      }
                      if (handingOff()) break;
                      await operator.completeArm();
                    }
                    if (handingOff()) {
                      await operator.retire();
                      return;
                    }
                    await operator.finish();
                    const profile = runtime.profile(rel);
                    profile.spilledBytes = operator.profile.spilledBytes;
                    profile.spillPasses = operator.profile.spillPasses;
                  } catch (error) {
                    operator.abort(error);
                    await operator.closed.catch(() => undefined);
                    throw error;
                  } finally {
                    state.unions.delete(rel.id);
                  }
                })();
              },
            );
          };
        }
        // EXCEPT, INTERSECT and distinct UNION: one hash-count operator (exec/except.ts).
        if (rel.inputs.length !== 2)
          throw new UnsupportedPlanError("a set operation over other than two inputs", {
            construct: "setOp",
          });
        const [leftInput, rightInput] = rel.inputs;
        if (leftInput === undefined || rightInput === undefined)
          throw new TypeError("Missing set operation arm");
        const input = types(rel);
        exceptKeyLayout(input, rel.kind.toUpperCase());
        compoundColumns.set(rel.id, variableColumns(input));
        const left = prepare(leftInput),
          right = prepare(rightInput);
        const minimum = exceptMinimumBytes(input);
        fixed(rel, minimum);
        inTurn.add(rel.id);
        return (runtime, downstream) =>
          instantiate(
            runtime,
            rel,
            input,
            minimum,
            1,
            (_context, grant) =>
              new ExceptOperator(
                input,
                rel.all,
                {
                  grant,
                  spill: runtime.request.spill,
                  queryId: runtime.request.queryId,
                  signal: runtime.signal,
                },
                counted(runtime, rel, downstream),
                rel.kind,
              ),
            (operator) => {
              runtime.onAbort((reason) => operator.abort(reason));
              runtime.dispose(() => operator.closed);
              return (async () => {
                const state = phases.get(runtime);
                state?.excepts.set(rel.id, operator);
                try {
                  const saved = state?.retained.get(rel.id);
                  if (saved) {
                    await operator.restore(saved);
                    state?.retained.delete(rel.id);
                  }
                  if (!operator.leftComplete)
                    await runtime.inTurn(rel.id, leftInput.id, () =>
                      left(runtime, operator.left, []),
                    );
                  if (runtime.handingOff) return;
                  await runtime.inTurn(rel.id, rightInput.id, () =>
                    right(runtime, operator.right, []),
                  );
                  const profile = runtime.profile(rel);
                  profile.spilledBytes = operator.profile.spilledBytes;
                  profile.spillPasses = operator.profile.spillPasses;
                } catch (error) {
                  operator.abort(error);
                  await operator.closed.catch(() => undefined);
                  throw error;
                } finally {
                  state?.excepts.delete(rel.id);
                }
              })();
            },
          );
      }
      default:
        throw new UnsupportedPlanError(`the ${rel.op} operator`, { construct: rel.op });
    }
  };
  function prepareLate(rel: Extract<Rel, { op: "sort" }>, shape: LateSortShape): Recipe {
    const { project, scan, narrow, keys, locator } = shape;
    if (ids.has(project.id))
      throw new UnsupportedPlanError("a repeated relational operator id", { construct: "plan" });
    ids.add(project.id);
    const child = prepare(narrow),
      input = types(narrow),
      payload = types(project);
    sortMode(input, keys);
    const restoreTypes = [...payload, ORDINAL_TYPE];
    sortMode(restoreTypes, [
      { column: payload.length, direction: "asc", nulls: "last", collation: null },
    ]);
    const restoreIdentity: OperatorIdentity = { id: nextPhysicalId++, op: "sort", profileAs: rel };
    const restoreMinimum = sortMinimumBytes(restoreTypes),
      sortMinimum = sortMinimumBytes(input);
    const fetchMinimum = (cap: number) =>
      batchTargetFor(cap, 4) +
      memoryScanBufferBytes(payload) +
      BATCH_ROWS * (80 + 8 * OBJECT_OVERHEAD_BYTES) +
      OBJECT_OVERHEAD_BYTES * (16 + 2 * payload.length);
    // The identity projection keeps the logical scan's column ordinals. Its wide
    // payload now belongs to the fetch source; the scan's ID reads only sort keys.
    lateResultSources.set(scan.id, project.id);
    readSources.set(project.id, {
      id: project.id,
      tableId: scan.tableId,
      columns: scan.columns,
      types: payload,
      windowBytes: 0,
      stagingBytes: memoryScanBufferBytes(payload),
      rows: null,
    });
    fixed(project, fetchMinimum);
    fixed(restoreIdentity, restoreMinimum, rel.id);
    fixed(rel, sortMinimum);
    return (runtime, downstream) =>
      runtime.bounds(rel).limit === 0
        ? downstream.finish()
        : instantiate(
            runtime,
            restoreIdentity,
            restoreTypes,
            restoreMinimum,
            BATCH_ROWS,
            (_context, grant) => grant,
            (restoreGrant) =>
              instantiate(
                runtime,
                project,
                input,
                fetchMinimum(runtime.sizingBytes),
                BATCH_ROWS,
                (context, grant) => {
                  const directories = directoryCacheFor(runtime.view.pages);
                  return new LateFetchOperator(
                    {
                      onePass: true,
                      snapshot: runtime.view,
                      readTable: () => runtime.table(scan.tableId, grant),
                      boundedMemory: true,
                      pages: runtime.readPages(runtime.view.pages),
                      admitAhead: runtime.admitAhead,
                      tableId: scan.tableId,
                      columns: scan.columns,
                      types: payload,
                      locator,
                      compile: context,
                      grant,
                      restoreGrant,
                      reads: runtime.request.reads,
                      ...(directories === undefined ? {} : { directories }),
                      spill: runtime.request.spill,
                      queryId: runtime.request.queryId,
                      targetBytes: batchTargetFor(runtime.sizingBytes, 4),
                      signal: runtime.signal,
                      onPipeline: () => runtime.pipeline(),
                    },
                    counted(runtime, project, downstream),
                  );
                },
                (fetch) => {
                  runtime.onAbort((reason) => fetch.abort(reason));
                  runtime.dispose(() => fetch.closed);
                  return instantiate(
                    runtime,
                    rel,
                    input,
                    sortMinimum,
                    BATCH_ROWS,
                    (_context, grant) =>
                      new SortOperator(
                        {
                          types: input,
                          keys,
                          limit: runtime.bounds(rel).limit,
                          offset: runtime.bounds(rel).offset,
                          withTies: false,
                        },
                        {
                          grant,
                          spill: runtime.request.spill,
                          queryId: runtime.request.queryId,
                          signal: runtime.signal,
                        },
                        counted(runtime, rel, fetch),
                      ),
                    (sort) => {
                      runtime.onAbort((reason) => sort.abort(reason));
                      runtime.dispose(() => sort.closed);
                      const firstKey = keys[0];
                      const topNGate = sort.topNScanGate;
                      return then(
                        withScanTopN(
                          runtime,
                          narrow.id,
                          firstKey !== undefined && topNGate !== null
                            ? { column: firstKey.column, gate: topNGate }
                            : null,
                          () => child(runtime, sort, []),
                        ),
                        () => {
                          const profile = runtime.profile(rel);
                          profile.spilledBytes = sort.profile.spilledBytes + fetch.spilledBytes;
                          profile.spillPasses = sort.profile.mergePasses + fetch.spillPasses;
                          runtime.profile(project).pagesRead = fetch.pagesRead;
                          profile.rowsOut = fetch.rowsOut;
                          profile.batchesOut = fetch.batchesOut;
                        },
                      );
                    },
                  );
                },
              ),
          );
  }
  const recipe = prepare(plan.root);
  const hasJson = jsonWorkspaces.size !== 0;
  const hasInputSizedJson = [...jsonWorkspaces.values()].some((slots) => slots > 0);
  const jsonConstants = hasJson ? jsonLiteralBytes(plan) : 0;
  // One document may feed several output columns in the same copied result row.
  const jsonProgressColumns = Math.max(1, plan.columns.length);
  // SQL may use the exact PK order only with a complete caller-admitted cursor.
  // Explicit native index sources use their complete general query recipe below.
  const ordered = options.keyOrder !== false ? orderedSort(plan) : null;
  const cursorIdentity: OperatorIdentity = {
    id: nextPhysicalId++,
    op: "indexRange",
    ...(ordered ? { profileAs: ordered.scan } : {}),
  };
  // Extra helper buffers must not turn a formerly admissible small-cap query into a refusal.
  // Both strategies are capability-checked at prepare; only their execution resources differ.
  const fallback =
    lateResultSources.size === 0 && domainPlans === 0
      ? null
      : compileRecipe(plan, { ...options, lateSort: false, domainCountSum: false }, inputOnly);
  const resultLayout = outputCopyLayout(plan.root);
  const resultCopies = hasInputSizedJson ? 1 : (resultLayout?.variableCopies ?? 1);
  // Precompute max plan-owned varlen literal bytes per enclosing Rel id once at compile time so
  // repeated executions never walk the immutable plan object graph.
  const planVarlenLiterals: Array<{ readonly id: number; readonly bytes: number }> = [];
  {
    const maxByRel = new Map<number, number>();
    const inspectedByRel = new Map<number, Set<object>>();
    const inspectCompile = (value: unknown, relId: number): void => {
      if (value === null || typeof value !== "object" || ArrayBuffer.isView(value)) return;
      let nextRelId = relId;
      if ("op" in value && "id" in value && typeof value.id === "number") nextRelId = value.id;
      let seen = inspectedByRel.get(nextRelId);
      if (seen === undefined) {
        seen = new Set();
        inspectedByRel.set(nextRelId, seen);
      }
      if (seen.has(value)) return;
      seen.add(value);
      if ("form" in value && value.form === "flat" && "data" in value) {
        const data = (value as { data: { layout: string; bytes?: Uint8Array } }).data;
        if (data.layout === "varlen") {
          const len = data.bytes?.byteLength ?? 0;
          if (len > (maxByRel.get(nextRelId) ?? 0)) maxByRel.set(nextRelId, len);
        }
        return;
      }
      if (Array.isArray(value)) {
        for (const item of value) inspectCompile(item, nextRelId);
        return;
      }
      const record = value as Record<string, unknown>;
      for (const key in record) {
        if (
          key === "output" ||
          key === "type" ||
          key === "columns" ||
          !Object.prototype.hasOwnProperty.call(record, key)
        )
          continue;
        inspectCompile(record[key], nextRelId);
      }
    };
    inspectCompile(plan.root, plan.root.id);
    for (const [id, bytes] of maxByRel) {
      if (bytes > 0) planVarlenLiterals.push({ id, bytes });
    }
  }
  // Precompute compile-time provenance and static row bytes for keyed inputs (joins/aggregates)
  // so repeated executions never re-walk the join chain per column on every reserve().
  interface CompiledKeyedArm {
    readonly arm: {
      readonly input: Rel;
      readonly exprs: readonly ScalarExpr[];
      readonly repeats: ReadonlyMap<number, number>;
    };
    readonly repeatedSources: ReadonlyArray<{
      readonly source: number;
      readonly index: number;
      readonly extra: number;
    }>;
    readonly repeatKeySources: ReadonlyArray<{ readonly source: number; readonly index: number }>;
    readonly staticRow: number | null | undefined;
  }
  const compiledKeyedInputs = new Map<number, readonly CompiledKeyedArm[]>();
  for (const [id, arms] of keyedInputs) {
    const compiledArms: CompiledKeyedArm[] = [];
    for (const arm of arms) {
      const counts = new Map<number, Map<number, number>>();
      const paramSeen = { value: false };
      const row = projectedInputBytes(arm.exprs, arm.input, {
        parameter: () => {
          paramSeen.value = true;
          return 0;
        },
        source(logical, index, coefficient) {
          const source = sourceOf(logical);
          let columns = counts.get(source);
          if (columns === undefined) {
            columns = new Map<number, number>();
            counts.set(source, columns);
          }
          columns.set(index, (columns.get(index) ?? 0) + coefficient);
          return 0;
        },
      });
      const repeatedSources: Array<{
        readonly source: number;
        readonly index: number;
        readonly extra: number;
      }> = [];
      for (const [source, columns] of counts)
        for (const [index, count] of columns)
          if (count > 1) repeatedSources.push({ source, index, extra: count - 1 });
      const repeatKeySources: Array<{ readonly source: number; readonly index: number }> = [];
      for (const column of arm.repeats.keys()) {
        const expr = arm.exprs[column];
        if (expr)
          expressionInputBytes(expr, arm.input, {
            parameter: () => 0,
            source(logical, index) {
              repeatKeySources.push({ source: sourceOf(logical), index });
              return 0;
            },
          });
      }
      compiledArms.push({
        arm,
        repeatedSources,
        repeatKeySources,
        staticRow: paramSeen.value ? undefined : row,
      });
    }
    compiledKeyedInputs.set(id, compiledArms);
  }
  let turns: Turns | null | undefined;
  let probeTurns: Turns | null | undefined;
  const planSizingCache = new WeakMap<SizingSpace, Array<CachedPlanSizing<AggregateStrategy>>>();
  const genericProgram: Program = (runtime, sink) => {
    runtime.resolveCall = resolveCall;
    // Register the cheaper twin (if any) before sizing, aggregate choice, or reservation starts
    // so every admission path (direct, phased, or inner plan) falls back through one mechanism.
    runtime.setReservationFallback(fallback);
    // LIMIT zero never opens its input. Keep capability checks at prepare, but do not reserve
    // buffers for those unreachable pipelines (including when zero is a bound parameter).
    const active = new Set<number>();
    const structuralSorts = new Map<number, JsonStructuralSort>();
    const visit = (rel: Rel): void => {
      // Lowering stores ORDER BY's LIMIT on its sort. Zero must not open even its pools.
      if ((rel.op === "sort" || rel.op === "limit") && runtime.bounds(rel).limit === 0) return;
      active.add(rel.id);
      if (jsonAggregateRecipes.size) {
        const sort = jsonStructuralSort(rel);
        if (sort) structuralSorts.set(rel.id, sort);
      }
      for (const child of childrenOf(rel)) visit(child);
      if (rel.op === "join") {
        const lookup = recursiveLookups.get(rel.id);
        if (lookup !== undefined) visit(lookup);
      }
    };
    visit(plan.root);
    if (
      fallback !== null &&
      lateParamSorts.some((rel) => {
        if (!active.has(rel.id)) return false;
        const lim = runtime.bounds(rel).limit;
        return lim === null || lim > BATCH_ROWS;
      })
    )
      return fallback(runtime, sink);
    indexActive.set(runtime, active);
    // Query-local scalar key bounds. They are populated by complete sizing passes,
    // before any execution grant exists; no native vectors/grants are retained here.
    const joinKeySources = new Map<number, Set<number>>();
    const joinKeyColumnBytes = new Map<number, Map<number, number>>();
    for (const [id, compiledArms] of compiledKeyedInputs) {
      if (!active.has(id)) continue;
      for (const compiled of compiledArms) {
        for (const entry of compiled.repeatedSources) {
          let keys = joinKeySources.get(entry.source);
          if (keys === undefined) {
            keys = new Set<number>();
            joinKeySources.set(entry.source, keys);
          }
          keys.add(entry.index);
        }
        for (const entry of compiled.repeatKeySources) {
          let keys = joinKeySources.get(entry.source);
          if (keys === undefined) {
            keys = new Set<number>();
            joinKeySources.set(entry.source, keys);
          }
          keys.add(entry.index);
        }
      }
      runtime.operatorColumnProgress(id, (slots, largest) => {
        let maximum = { row: 0, repeated: 0 };
        for (const compiled of compiledArms) {
          const { arm } = compiled;
          const base = { parameter: (slot: number) => slots[slot] ?? largest, source: () => 0 };
          const row =
            compiled.staticRow !== undefined
              ? compiled.staticRow
              : projectedInputBytes(arm.exprs, arm.input, base);
          if (row === null) return null;
          let rowExtra = row;
          for (const entry of compiled.repeatedSources) {
            const bytes = joinKeyColumnBytes.get(entry.source)?.get(entry.index);
            if (bytes === undefined) return null;
            rowExtra += entry.extra * bytes;
          }
          let bytes = 0;
          if (arm.repeats.size > 0) {
            for (const [column, count] of arm.repeats) {
              const expr = arm.exprs[column];
              const key = expr
                ? expressionInputBytes(expr, arm.input, {
                    ...base,
                    source: (source, index) =>
                      joinKeyColumnBytes.get(sourceOf(source))?.get(index) ?? null,
                  })
                : null;
              if (key === null) return null;
              bytes += (count - 1) * key;
            }
          }
          maximum = {
            row: Math.max(maximum.row, rowExtra),
            repeated: Math.max(maximum.repeated, bytes),
          };
        }
        return maximum;
      });
    }
    for (const [id, group] of indexKeyPlans)
      for (const member of group.members)
        if (active.has(member.owner)) {
          runtime.operatorStepOwner(id);
          runtime.operatorStepOwner(member.owner);
        }
    for (const [id, columns] of compoundColumns)
      if (active.has(id)) runtime.operatorParameterColumns(id, columns, compoundCopies.get(id));
    for (const [id, { owner, columns }] of recursiveShares)
      if (active.has(owner)) {
        runtime.operatorStepOwner(id);
        runtime.operatorParameterColumns(id, columns);
      }
    const singleValueSources = new Map<number, Set<number>>();
    // Source recipes may shrink to one row under pressure. Sort merge progress
    // still includes its encoded keys and retained WITH TIES boundary row.
    for (const [id, sort] of sortRows) {
      if (!active.has(id)) continue;
      for (const expr of sort.exprs)
        expressionInputBytes(expr, sort.input, {
          parameter: () => 0,
          source(logical, column) {
            const source = sourceOf(logical);
            const columns = joinKeySources.get(source) ?? new Set<number>();
            columns.add(column);
            joinKeySources.set(source, columns);
            const single = singleValueSources.get(source) ?? new Set<number>();
            single.add(column);
            singleValueSources.set(source, single);
            return 0;
          },
        });
    }
    const modification = plan.root;
    if (modification.op === "modify" && modification.deferGenerated && runtime.request.rowRules) {
      const rules = runtime.request.rowRules;
      for (let c = 0; c < modification.input.output.length; c++)
        columnInputBytes(modification.input, c, {
          parameter: () => 0,
          source(logical, column) {
            const source = sourceOf(logical);
            const columns = joinKeySources.get(source) ?? new Set<number>();
            columns.add(column);
            joinKeySources.set(source, columns);
            const modificationColumns = singleValueSources.get(source) ?? new Set<number>();
            modificationColumns.add(column);
            singleValueSources.set(source, modificationColumns);
            return 0;
          },
        });
      runtime.operatorParameterColumns(modification.id, 1, 2);
      runtime.operatorColumnProgress(modification.id, (slots, largest) => {
        const sizes = {
          parameter: (slot: number) => slots[slot] ?? largest,
          source: (source: number, column: number) =>
            joinKeyColumnBytes.get(sourceOf(source))?.get(column) ?? null,
        };
        const input: number[] = [];
        for (let c = 0; c < modification.input.output.length; c++) {
          const bytes = columnInputBytes(modification.input, c, sizes);
          if (bytes === null) return null;
          input.push(bytes);
        }
        const output = rules.outputProgress(modification, input);
        return output === null
          ? null
          : { row: input.reduce((a, b) => a + b, 0) + output + 65536, repeated: 0 };
      });
    }
    if (modification.op === "modify")
      // The modification's spool holds each input row on the result progress lane. Its bound is
      // composed column by column, never dropped: parameters, literals and concatenation keep
      // their exact sizes (concatenation sums its arguments), a table column takes its source
      // read's value bound, and a column no rule sizes is marked unknown (run.ts adds the
      // source/parameter envelope for it).
      runtime.modifyResultRow((slots, largest, source) => {
        const sizes = {
          parameter: (slot: number) => slots[slot] ?? largest,
          source: (id: number) => source(sourceOf(id)),
        };
        let known = 0,
          unknown = false;
        for (let c = 0; c < modification.input.output.length; c++) {
          const bytes = columnInputBytes(modification.input, c, sizes);
          if (bytes === null) unknown = true;
          else known += bytes;
        }
        return { known, unknown };
      });
    const jsonGroupSources = new Map<number, Set<number>>();
    const jsonGroupColumnBytes = new Map<number, Map<number, number>>();
    const resultSources = new Map<number, Set<number>>();
    const resultColumnBytes = new Map<number, Map<number, number>>();
    const resultWidth = (slots: readonly number[], largest: number, collect = false) => {
      const widths: number[] = [];
      for (let column = 0; column < plan.columns.length; column++) {
        const width = columnInputBytes(plan.root, column, {
          parameter: (slot) => slots[slot] ?? largest,
          source(logical, column) {
            const source = sourceOf(logical);
            if (collect) {
              const columns = resultSources.get(source) ?? new Set<number>();
              columns.add(column);
              resultSources.set(source, columns);
              return 0;
            }
            return resultColumnBytes.get(source)?.get(column) ?? null;
          },
          saved(id, column) {
            const cut = phases.get(runtime)?.resume;
            if (cut?.kind !== "aggregate" || cut.rel !== id) return undefined;
            const planner = aggregatePlanners.get(id);
            const columns = cut.phase.columnBytes;
            if (!planner || !columns) return undefined;
            const key = planner.rel.groupBy[column];
            if (key !== undefined) {
              const bytes = columns[key];
              return bytes !== undefined && bytes >= 0 ? bytes : undefined;
            }
            const callIndex = column - planner.rel.groupBy.length;
            const call = planner.rel.aggregates[callIndex];
            if (call && (call.fn === "min" || call.fn === "max") && call.args[0]?.op === "column") {
              const bytes = columns[call.args[0].index];
              const savedCall = cut.phase.callBytes?.[callIndex] ?? 0;
              return bytes !== undefined && bytes >= 0 ? Math.max(bytes, savedCall) : undefined;
            }
            return undefined;
          },
        });
        if (width === null) return null;
        widths.push(width);
      }
      return resultRowStepBytes(widths);
    };
    // The emitted row's own width: aggregate outputs and unreturned grouping keys, and plain
    // delivery whose every column has a bounded input width (a source column, a literal, a
    // parameter). An expanding kernel has none and keeps the source envelope. Plain delivery
    // measures its columns only once its minimum is over the cap (`resultSizing`), so a fitting
    // query sizes exactly as before; the result step then funds its own copy, not the source's
    // four-copy read envelope again.
    const aggregateResult = aggregatePlanners.size + jsonAggregateRecipes.size > 0;
    // A modification's result lane also funds its write step (exec/run.ts): it keeps its
    // envelope unless an aggregate recipe already applied.
    const knownResult =
      (aggregateResult || plan.root.op !== "modify") && resultWidth([], 0, true) !== null;
    // Plain delivery uses it only after the over-cap retry measured its columns (`resultSizing`):
    // until then a fitting query keeps its envelope, frame progress lane included.
    const plainSized = { on: false };
    if (aggregateResult) runtime.resultRowProgress((slots, largest) => resultWidth(slots, largest));
    else if (knownResult)
      runtime.resultRowProgress((slots, largest) =>
        plainSized.on ? resultWidth(slots, largest) : null,
      );
    let semanticActive = active;
    const jsonGroups = [...jsonAggregateRecipes.values()].filter(
      (p) => p.loans > 1 && active.has(p.rel.id),
    );
    const pairAllowance = (kind: string | undefined) =>
      kind === "json" ? 48 : kind === "array" ? 64 : 0;
    const semanticAggregates = new Map<
      number,
      {
        readonly rel: Extract<Rel, { op: "aggregate" }>;
        readonly input: readonly PhysicalType[];
        readonly keyColumns: readonly number[];
      }
    >();
    for (const [id, planner] of aggregatePlanners) {
      if (!active.has(id)) continue;
      const keyColumns = planner.rel.groupBy.filter(
        (key) => pairAllowance(planner.input[key]?.kind) > 0,
      );
      if (keyColumns.length === 0) continue;
      semanticAggregates.set(id, { rel: planner.rel, input: planner.input, keyColumns });
      for (const key of keyColumns) {
        columnInputBytes(
          planner.rel.input,
          key,
          withCteSizes({
            parameter: () => 0,
            source(logical, column) {
              const source = sourceOf(logical);
              const columns = jsonGroupSources.get(source) ?? new Set<number>();
              columns.add(column);
              jsonGroupSources.set(source, columns);
              return 0;
            },
          }),
        );
      }
    }
    for (const planner of jsonGroups) {
      const consumers = Array.from({ length: planner.loans }, (_, slot) =>
        jsonGroupConsumer(planner.rel, slot),
      );
      for (const key of new Set(consumers.flatMap((c) => c?.columns ?? []))) {
        if (
          !["text", "bytes", "json", "array", "enum", "decimal"].includes(
            planner.input[key]?.kind ?? "",
          )
        )
          continue;
        columnInputBytes(
          planner.rel.input,
          key,
          withCteSizes({
            parameter: () => 0,
            source(logical, column) {
              const source = sourceOf(logical);
              const columns = jsonGroupSources.get(source) ?? new Set<number>();
              columns.add(column);
              jsonGroupSources.set(source, columns);
              return 0;
            },
          }),
        );
      }
    }
    for (const sort of structuralSorts.values())
      for (const key of sort.keys)
        expressionInputBytes(
          key,
          sort.input,
          withCteSizes({
            parameter: () => 0,
            source(logical, column) {
              const source = sourceOf(logical);
              const columns = jsonGroupSources.get(source) ?? new Set<number>();
              columns.add(column);
              jsonGroupSources.set(source, columns);
              return 0;
            },
          }),
        );
    for (const planner of jsonGroups) runtime.helperOnlyProgress(planner.rel.id);
    let opaqueConsumerStep = 0;
    runtime.groupKeyProgress((id, loanSlot, slots, largest, minimum, ordinary) => {
      if (indexFetchOwners.has(id))
        return {
          complete: Math.max(
            0,
            (bounds.get(id)?.progress ?? 0) - indexFetchTarget(runtime.sizingBytes),
          ),
        };
      const indexKeys = indexKeyPlans.get(id);
      if (indexKeys?.members.some((member) => active.has(member.owner))) {
        let complete = 0;
        for (const member of indexKeys.members) {
          if (!active.has(member.owner)) continue;
          const sizeOf = (key: ScalarExpr): number | null => {
            const size = expressionInputBytes(key, member.rel, {
              parameter: (slot) => slots[slot] ?? largest,
              source: () => null,
            });
            if (key.op !== "cast") return size;
            const input = sizeOf(key.input);
            return size === null || input === null ? null : Math.max(size, input);
          };
          if (member.rel.op === "keyLookup" && member.rel.arrayKeys !== undefined) {
            let prefixWidth = 0;
            for (const expr of member.rel.keys[0] ?? []) {
              const size = sizeOf(expr);
              if (size === null) return { complete: ordinary };
              prefixWidth += size + 32;
            }
            const arrayExpr = member.rel.arrayKeys;
            const elemKind = arrayExpr.type.kind === "array" ? arrayExpr.type.element.kind : null;
            const fixedElem =
              elemKind !== null && !["text", "bytes", "decimal", "enum"].includes(elemKind);
            let need: number;
            if ((arrayExpr.op === "param" || arrayExpr.op === "literal") && fixedElem) {
              // Bare fixed-width array params/literals stream one element at a time without copying.
              need = 16 * prefixWidth + 64;
            } else if (arrayExpr.op === "param" || arrayExpr.op === "literal") {
              // When the array parameter is a JS array, bound per-element key memory by the
              // largest single leaf element (we stream one element at a time, never copying
              // the whole array into keyGrant). Fall back to total array size otherwise.
              let elemSize: number | null = null;
              if (arrayExpr.op === "param") {
                const raw = runtime.request.parameters[arrayExpr.slot];
                if (Array.isArray(raw)) {
                  let maxLeaf = 0;
                  let valid = true;
                  const stack: Array<{ readonly arr: unknown[]; readonly depth: number }> = [
                    { arr: raw, depth: 1 },
                  ];
                  while (stack.length > 0) {
                    const frame = stack.pop();
                    if (!frame) break;
                    if (frame.depth > 8) {
                      valid = false;
                      break;
                    }
                    for (const item of frame.arr) {
                      if (item === null || item === undefined) continue;
                      if (Array.isArray(item)) {
                        stack.push({ arr: item, depth: frame.depth + 1 });
                      } else if (typeof item === "string") {
                        const est = item.length * 4 + 4;
                        if (est > maxLeaf) maxLeaf = est;
                      } else if (item instanceof Uint8Array) {
                        const est = item.byteLength + 4;
                        if (est > maxLeaf) maxLeaf = est;
                      } else {
                        if (64 > maxLeaf) maxLeaf = 64;
                      }
                    }
                  }
                  if (valid) elemSize = maxLeaf;
                }
              }
              const size = elemSize ?? sizeOf(arrayExpr);
              if (size === null) return { complete: ordinary };
              // One element is encoded at a time (no full-array arena copy):
              // - text: no NUL escaping, KeyWriter growth overlap <= 3 * size;
              // - enum: text overlap + label decode scratch (2048 + 2 * payload);
              // - bytes: worst-case 2x NUL escaping + growth overlap <= 6 * size;
              // - decimal: decode scratch 4096 + 16 * significant (bounded by max PG numeric).
              const elemNeed =
                elemKind === "text"
                  ? 3 * size + 8192
                  : elemKind === "enum"
                    ? 4 * size + 8192
                    : elemKind === "decimal"
                      ? 4096 + 18 * Math.min(size, 75_000)
                      : 6 * size + 8192;
              need = 16 * prefixWidth + elemNeed;
            } else {
              const size = sizeOf(arrayExpr);
              if (size === null) return { complete: ordinary };
              need = 16 * (prefixWidth + size + 512);
            }
            complete = Math.max(complete, Math.max(0, need - INDEX_KEY_FIXED_SLACK));
            continue;
          }
          let bytes = 0;
          for (const tuple of indexTuples(member.rel)) {
            let width = 0;
            for (const expr of tuple) {
              const size = sizeOf(expr);
              if (size === null) return { complete: ordinary };
              width += size + 32;
            }
            bytes = Math.max(bytes, width);
          }
          // Two range bounds, UTF-8 escaping and geometric growth overlap. The
          // cursor keeps these buffers immutable while fetch owns another loan.
          complete = Math.max(complete, Math.max(0, 16 * bytes - INDEX_KEY_FIXED_SLACK));
        }
        return { complete };
      }
      const sort = sortRows.get(id);
      if (sort && loanSlot === undefined && minimum > 0 && active.has(id)) {
        const widths = sort.exprs.map((expr) =>
          expressionInputBytes(expr, sort.input, {
            parameter: (slot) => slots[slot] ?? largest,
            source: (source, column) =>
              joinKeyColumnBytes.get(sourceOf(source))?.get(column) ?? null,
          }),
        );
        const merge = sortRowProgressBytes(sort.types, sort.keys, widths, sort.held);
        if (merge !== null) return { complete: Math.max(ordinary, merge) };
      }
      // Internal JSON sorts release their shared semantic pair before yielding to
      // a group boundary. Only the host lane funds that workspace, once.
      // Most plans/borrowers have no semantic grouping workspace. Avoid walking all
      // source bounds or building size closures on their ordinary admission path.
      const semanticAgg = loanSlot === 1 ? semanticAggregates.get(id) : undefined;
      const semanticAggChoice = semanticAgg
        ? aggregateChoices.get(runtime)?.get(id)?.kind
        : undefined;
      const needsSemanticAggSort =
        semanticAgg !== undefined &&
        semanticActive.has(id) &&
        (semanticAggChoice === "hybrid" ||
          semanticAggChoice === "restore" ||
          semanticAggChoice === "external");
      if (loanSlot === undefined) {
        if (minimum === 0 || !semanticActive.has(id) || !structuralSorts.has(id)) return 0;
      } else if (
        !needsSemanticAggSort &&
        (!semanticActive.has(id) ||
          jsonFrontier.get(runtime) !== id ||
          !jsonGroups.some((p) => p.rel.id === id))
      )
        return 0;
      // An unresolved width is a source's value, a literal's, or an expression's output.
      let fallback = Math.max(largest, jsonConstants, expansionDeliveredBytes(runtime));
      for (const bound of bounds.values()) fallback = Math.max(fallback, bound.progress / 4);
      const sizes = withCteSizes({
        parameter: (slot: number) => slots[slot] ?? largest,
        source: (source: number, column: number) =>
          jsonGroupColumnBytes.get(sourceOf(source))?.get(column) ??
          (bounds.get(sourceOf(source))?.progress ?? 0) / 4,
        saved(id: number, column: number) {
          const cut = phases.get(runtime)?.resume;
          return cut?.kind === "json" && cut.phase.emit && cut.rel === id
            ? cut.phase.prefix.columnBytes(column)
            : undefined;
        },
      });
      if (needsSemanticAggSort) {
        // Restored/external DISTINCT & GROUP BY internal sorts decode JSONB/ARRAY keys in compare
        // mode; fund their two-page operand workspace on loanSlot 1.
        let semantic = 0;
        for (const key of semanticAgg.keyColumns) {
          const allowance = pairAllowance(semanticAgg.input[key]?.kind);
          if (allowance > 0) {
            semantic +=
              allowance * (columnInputBytes(semanticAgg.rel.input, key, sizes) ?? fallback) + 80;
          }
        }
        return semantic > 0 ? ordinary + semantic : 0;
      }
      if (loanSlot === undefined) {
        const sort = structuralSorts.get(id);
        if (!sort || !semanticActive.has(id) || minimum === 0) return 0;
        // Outer sorts/windows still decode their own keys after the aggregate cut.
        // Only that native borrower gets this workspace; it is never saved globally.
        let bytes = 0,
          opaque = false;
        for (const key of sort.keys) {
          const width = expressionInputBytes(key, sort.input, sizes);
          if (width === null) opaque = true;
          else bytes += pairAllowance(key.type.kind) * width + 80;
        }
        // An aggregate result does not exist until its checkpoint. Keep its legacy
        // native step while opaque; another literal/source prefix is not this key.
        // Exact checkpoint fields take over as soon as the producer exposes them.
        return Math.max(ordinary + bytes, opaque ? opaqueConsumerStep : 0);
      }
      for (const planner of jsonGroups) {
        if (planner.rel.id !== id || !semanticActive.has(planner.rel.id)) continue;
        if (jsonFrontier.get(runtime) !== planner.rel.id) continue;
        const consumer = jsonGroupConsumer(planner.rel, loanSlot);
        if (!consumer && loanSlot !== 0) return 0;
        const consumers = Array.from({ length: planner.loans }, (_, slot) =>
          jsonGroupConsumer(planner.rel, slot),
        ).filter(
          (c): c is NonNullable<typeof c> =>
            c !== null && !(c.boundary && singleGroupInput(planner.rel.input)),
        );
        let semantic = 0;
        for (const c of consumers)
          for (const [position, key] of c.keys.entries()) {
            const kind = planner.input[key]?.kind;
            const collation = c.collations?.[position];
            const allowance =
              c.boundary && byteArrayGroupKey(planner.input[key])
                ? 0
                : kind === "text" &&
                    collation &&
                    !["C", "POSIX", "default", "ucs_basic"].includes(collation)
                  ? 4
                  : pairAllowance(kind);
            if (allowance)
              semantic = Math.max(
                semantic,
                allowance * (columnInputBytes(planner.rel.input, key, sizes) ?? fallback) + 80,
              );
          }
        opaqueConsumerStep = Math.max(opaqueConsumerStep, ordinary + semantic);
        // This change belongs to decoded semantic keys. Keep ordinary-only plans
        // byte-for-byte in their existing admission model (including outer bounds).
        if (semantic === 0) return 0;
        const columns = loanSlot === 0 ? planner.input.map((_, i) => i) : consumer?.columns;
        if (!columns) return 0;
        // Encoded variable keys add a separate escaped-key column to each page;
        // wide NUMERIC also has coefficient copies. Preserve those existing compound
        // IO envelopes instead of treating their stored pages as three raw rows.
        if (columns.some((column) => planner.input[column]?.kind === "decimal"))
          return loanSlot === 0 ? ordinary + semantic : 0;
        if (
          loanSlot !== 0 &&
          consumer &&
          !consumer.keys.some((k) => ["json", "array"].includes(planner.input[k]?.kind ?? "")) &&
          consumer.keys.some((k) =>
            ["text", "bytes", "enum", "decimal"].includes(planner.input[k]?.kind ?? ""),
          )
        )
          return 0;
        let raw = 2048 + 256 * (columns.length + 1);
        for (const column of columns) {
          const kind = planner.input[column]?.kind;
          raw += ["text", "bytes", "json", "array", "enum", "decimal"].includes(kind ?? "")
            ? (columnInputBytes(planner.rel.input, column, sizes) ?? fallback)
            : 16;
        }
        // Host record IO/representative restoration and serialization are a compound
        // raw-row step. Internal sorts hold two pages and one output copy. Their
        // decoded pair is paid ONCE on lane0, never on every borrowing entry.
        return {
          complete: loanSlot === 0 ? 4 * raw + (512 << 10) + semantic : 3 * raw + (64 << 10),
        };
      }
      return 0;
    });
    /** What each aggregate that restores its rows makes of them. */
    const expressions = new Map<number, ExpressionEnvelope>();
    const hasAggregateProgress = [
      ...aggregatePlanners.keys(),
      ...[...jsonAggregateRecipes.values()].filter((p) => p.loans > 1).map((p) => p.rel.id),
    ].some((id) => active.has(id));
    const hasCompoundProgress = admissions.some(
      ({ rel }) => active.has(rel.id) && (rel.op === "join" || rel.op === "setOp"),
    );
    if (hasAggregateProgress || hasCompoundProgress) {
      // Inline values are <=64KiB by the stored format. This compound envelope is
      // for heavy operators only: plain page-export minimums are unchanged. Larger source steps
      // and owned parameter copies are added by the runtime's admitted progress rule.
      // Plan-owned literals can exceed the stored inline threshold. Their already-built
      // vectors give an exact byte bound without re-encoding or copying their payloads.
      let operatorLiteralBytes = 0;
      for (const entry of planVarlenLiterals) {
        if (active.has(entry.id) && entry.bytes > operatorLiteralBytes) {
          operatorLiteralBytes = entry.bytes;
        }
      }
      const literalBytes = Math.max(LARGE_VALUE_BYTES, operatorLiteralBytes);
      const jsonLiteralBytes = operatorLiteralBytes;
      if (hasCompoundProgress) runtime.operatorLiteralProgress(operatorLiteralBytes);
      let widest: ExpressionEnvelope = { bytes: 0, multiplicity: 1, sourceMultiplicity: 1 };
      for (const planner of [
        ...aggregatePlanners.values(),
        ...[...jsonAggregateRecipes.values()].filter((p) => p.loans > 1),
      ]) {
        if (!active.has(planner.rel.id)) continue;
        const json = jsonAggregateRecipes.has(planner.rel.id);
        const variable = planner.input.reduce((n, type, column) => {
          if (["text", "bytes", "json", "array", "enum", "decimal"].includes(type.kind)) {
            const width = json
              ? columnInputBytes(
                  planner.rel.input,
                  column,
                  withCteSizes({
                    parameter: () => 0,
                    source: () => 0,
                  }),
                )
              : null;
            return n + (json ? (width ?? jsonLiteralBytes) : literalBytes);
          }
          return n + 16;
        }, 0);
        const copies = new Map<number, number>();
        for (const column of planner.rel.groupBy) copies.set(column, (copies.get(column) ?? 0) + 1);
        // Ordinary row copies and semantic key operands have independent bounds.
        let multiplicity = 1;
        if (!json)
          for (const count of copies.values()) multiplicity = Math.max(multiplicity, count);
        // JSON literals are measured exactly: the stored inline ceiling is not a
        // lower bound on a one-byte key. Source/parameter/checkpoint bytes enter
        // through their own measured bounds. Wide representative restoration also
        // needs the native record metadata and bounded I/O workspace.
        const keyWorkspace =
          json && planner.rel.groupBy.length > 0
            ? 2048 + 2560 * planner.rel.groupBy.length + (512 << 10)
            : 0;
        const bytes = 4 * multiplicity * variable + keyWorkspace;
        // The source hint already bounds all selected columns together. Only a
        // repeated key position duplicates that whole prefix; extra inline/literal
        // and parameter output is added separately by the runtime.
        expressions.set(planner.rel.id, { bytes, multiplicity, sourceMultiplicity: multiplicity });
        widest = {
          bytes: Math.max(widest.bytes, bytes),
          multiplicity: Math.max(widest.multiplicity, multiplicity),
          sourceMultiplicity: Math.max(widest.sourceMultiplicity, multiplicity),
        };
      }
      if (hasAggregateProgress) runtime.progressEnvelope(widest);
    }
    turns = turns === undefined ? Turns.of(plan.root, inTurn, admissions) : turns;
    if (probeFirstCandidates.size > 0 && probeTurns === undefined) {
      const reducedInTurn = new Set<number>();
      for (const id of inTurn) if (!probeFirstCandidates.has(id)) reducedInTurn.add(id);
      probeTurns = Turns.of(plan.root, reducedInTurn, admissions);
    }
    let useProbeFirst = probeFirstCandidates.size > 0;
    runtime.readsInTurn(useProbeFirst ? (probeTurns ?? null) : turns);
    probeFirstActive.set(runtime, useProbeFirst);
    const entries = admissions
      .filter(
        (entry) =>
          active.has(entry.owner) && (optionalIndexSorts.get(entry.rel.id)?.(runtime) ?? true),
      )
      .map((entry) => ({
        rel: entry.rel,
        owner: entry.owner,
        loanSlots: entry.loanSlots,
        ...(entry.paramExtra === undefined ? {} : { paramExtra: entry.paramExtra }),
        minimum:
          typeof entry.minimum === "number"
            ? entry.minimum
            : entry.minimum(runtime.sizingBytes, runtime),
      }));
    runtime.compactSavings = compactSavings;
    const activeJsonParamSlots = new Set<number>();
    if (hasInputSizedJson)
      for (const [id, slots] of jsonWorkspaces) {
        if (slots <= 0 || !active.has(id)) continue;
        for (const slot of jsonParamSlots.get(id) ?? []) activeJsonParamSlots.add(slot);
      }
    let hasUnionLimit = false;
    if (unionAllRecipes.size > 0) {
      const findUnionLimit = (node: Rel, underLimit: boolean): void => {
        if (!active.has(node.id) || hasUnionLimit) return;
        if (underLimit && unionAllRecipes.has(node.id)) {
          hasUnionLimit = true;
          return;
        }
        const limited = underLimit || node.op === "limit";
        if (node.op === "join") {
          findUnionLimit(node.left, limited);
          findUnionLimit(node.right, limited);
        } else if ("inputs" in node) {
          for (const input of node.inputs) findUnionLimit(input, limited);
        } else if ("input" in node) findUnionLimit(node.input, limited);
      };
      findUnionLimit(plan.root, false);
    }
    // At most one unfinished JSON producer is active. Completed children are delivered
    // from files, while unopened ancestors/EXCEPT siblings have no native JSON buffers.
    const chooseJsonFrontier = (cut: Cut | null): number | null => {
      const state = phases.get(runtime);
      const search = (node: Rel): number | null => {
        if (!active.has(node.id)) return null;
        if (node.id === cut?.rel) return cut.kind === "json" && !cut.phase.emit ? node.id : null;
        const children =
          "inputs" in node
            ? node.kind === "union" && node.all
              ? node.inputs.slice(state?.savedUnions.get(node.id)?.completedArms ?? 0)
              : node.inputs.filter((_, i) => i !== 0 || !state?.retained.get(node.id)?.leftDone)
            : "left" in node && "right" in node
              ? state?.savedJoins.get(node.id)?.buildComplete
                ? [node.left]
                : [node.right, node.left]
              : "input" in node
                ? [node.input]
                : [];
        for (const child of children) {
          const next = search(child);
          if (next !== null) return next;
        }
        return jsonPlanners.has(node.id) ? node.id : null;
      };
      return search(plan.root);
    };
    const configureJson = (list: typeof entries, cut: Cut | null): void => {
      if (jsonPlanners.size === 0) return;
      const frontier = chooseJsonFrontier(cut);
      jsonFrontier.set(runtime, frontier);
      runtime.resultProgressEnvelope(
        frontier !== null && !hasUnionLimit ? 0 : (cut?.phase.progressBytes ?? null),
      );
      for (const entry of list) {
        const base = jsonPlanners.get(entry.rel.id);
        if (base === undefined) continue;
        const saved = cut?.kind === "json" && cut.rel === entry.rel.id ? cut.phase : null;
        const builder = jsonAggregateRecipes.get(entry.rel.id);
        if (builder)
          entry.rel = {
            id: entry.rel.id,
            op: saved?.emit || entry.rel.id !== frontier ? "project" : "aggregate",
            profileAs: { id: entry.rel.id, op: "aggregate" },
          };
        entry.minimum = saved
          ? base +
            (saved.emit ? 0 : (jsonCapacities.get(runtime)?.get(entry.rel.id) ?? saved.capacity)) +
            (saved.ownedDelivery ? 0 : saved.retainedBytes)
          : entry.rel.id === frontier
            ? (builder?.minimum ?? base + (jsonCapacities.get(runtime)?.get(entry.rel.id) ?? 4096))
            : 0;
        entry.loanSlots = !saved && entry.rel.id === frontier ? (builder?.loans ?? 0) : 0;
      }
    };
    const nativeBase = new Map(
      entries.map((entry) => [
        entry.rel.id,
        { minimum: entry.minimum, loanSlots: entry.loanSlots },
      ]),
    );
    const configureRetained = (list: typeof entries): number => {
      const state = phases.get(runtime);
      let progress = 0;
      for (const entry of list) {
        const saved =
          state?.savedJoins.get(entry.rel.id) ??
          state?.savedWindows.get(entry.rel.id) ??
          state?.savedUnions.get(entry.rel.id);
        if (!nativeParentIds.has(entry.rel.id)) continue;
        const base = nativeBase.get(entry.rel.id);
        if (!base) throw new Error("Missing retained-parent admission");
        const compact = runtime.compactJoins.has(entry.rel.id);
        entry.minimum =
          base.minimum -
          (compact ? (compactSavings.get(entry.rel.id) ?? 0) : 0) +
          (saved?.minimumBytes ?? 0);
        entry.loanSlots = base.loanSlots + (saved?.restoreLoanSlots ?? 0);
        progress = Math.max(progress, saved?.progressBytes ?? 0);
      }
      return progress;
    };
    configureJson(entries, null);
    const demand = new Map<number, number>();
    const findDemand = (node: Rel, need: number | null): void => {
      if (!active.has(node.id)) return;
      if (node.op === "recursive") {
        findDemand(node.base, need);
        return;
      }
      if (node.op === "scan") {
        if (need !== null && node.filter === null) demand.set(node.id, need);
        return;
      }
      if (node.op === "limit") {
        const bound = runtime.bounds(node);
        const count =
          bound.limit === null ? need : need === null ? bound.limit : Math.min(need, bound.limit);
        findDemand(node.input, count === null ? null : count + bound.offset);
        return;
      }
      if (node.op === "project") {
        findDemand(node.input, need);
        return;
      }
      if (node.op === "join") {
        findDemand(node.left, null);
        findDemand(node.right, null);
      } else if ("inputs" in node) {
        for (const input of node.inputs) findDemand(input, null);
      } else if ("input" in node) findDemand(node.input, null);
    };
    findDemand(plan.root, null);
    const sources = [...readSources.values()].filter((source) => active.has(source.id));
    const bounds = new Map<number, ReadBound>();
    // Publication-stable row facts survive producer retirement, without retaining input.
    const boundedSourceRows = new Map<number, Map<number, number>>();
    let boundedColumns: Map<number, Set<number>> | null = null;
    const aggregateLayout = (rel: Extract<Rel, { op: "aggregate" }>) =>
      aggregateProgressLayout(
        rel,
        (source, column) => boundedSourceRows.get(sourceOf(source))?.get(column) ?? null,
      );
    const configureChoice = (id: number, strategy: AggregateStrategy) => {
      const planner = aggregatePlanners.get(id);
      if (planner) runtime.aggregateProgress(id, strategy.kind, aggregateLayout(planner.rel));
    };
    /** The cap less what is held now, and less the room its caller wants. */
    const unusedRoom = (): number => {
      const { governor } = runtime.request;
      // A query can share its governor with the native write owner too. Try
      // smaller optional source recipes before queuing behind retained storage.
      // This pressure bound selects alternatives only: admission still waits
      // cancellably for temporary holders, and refusal uses the whole cap.
      const creditBytes =
        runtime.governor instanceof PreparationGovernor
          ? runtime.governor.preparationCreditBytes
          : 0;
      return Math.min(
        runtime.sizingBytes,
        Math.max(
          0,
          governor.capBytes - governor.usedBytes - runtime.resultRoomWanted + creditBytes,
        ),
      );
    };
    /**
     * Gives the plan's joins compact buffers when the full ones would take a large part of the
     * room: first those that read stored values alone, whose steps are bounded, and the others
     * only where the plan would not fit.
     */
    const fitJoins = (): void => {
      if (compactSavings.size === 0) return;
      const compact = (only: (id: number) => boolean): void => {
        for (const entry of entries) {
          const { id } = entry.rel,
            saved = compactSavings.get(id);
          if (saved === undefined || runtime.compactJoins.has(id) || !only(id)) continue;
          entry.minimum -= saved;
          runtime.compactJoins.add(id);
        }
      };
      if (!runtime.leastJoins && runtime.requiredBytes(entries) * FULL_JOIN_SHARE <= unusedRoom())
        return;
      const room = Math.min(unusedRoom(), runtime.servableBytes());
      compact((id) => runtime.leastJoins || runtime.readsStoredValues(id));
      if (runtime.requiredBytes(entries) > room) compact(() => true);
      // Without a source, no smaller read can make room.
      if (sources.length === 0 && runtime.requiredBytes(entries) > runtime.servableBytes())
        runtime.takeLeastJoins();
    };
    /** Gives the aggregates that may spill the least buffers to do it with. */
    let spillReduced = false;
    const wasSpillReduced = (): boolean => spillReduced;
    const leastSpillBuffers = (): void => {
      const choices = aggregateChoices.get(runtime);
      for (const entry of entries) {
        const { id } = entry.rel,
          choice = choices?.get(id),
          planner = aggregatePlanners.get(id);
        if (choice?.kind !== "hybrid" || planner === undefined) continue;
        const saved = choice.minimum - planner.hashMinimum - LEAST_HYBRID_IO_BYTES;
        if (saved <= 0) continue;
        entry.minimum -= saved;
        choices?.set(id, { ...choice, minimum: choice.minimum - saved });
        spillReduced = true;
      }
    };
    let choicesReady = false;
    /** A probe had no memory: the choice made without its answer is for this run only. */
    let probeRefused = false;
    const chooseAggregates = () => runSliced(choose(), new Slice(Infinity), () => undefined);
    const choose = function* (): SlicedJob<void> {
      const selectedPercentiles = new Map<number, { bound: PercentileBound; minimum: number }>();
      percentileChoices.set(runtime, selectedPercentiles);
      for (const entry of entries) {
        const planner = percentilePlanners.get(entry.rel.id);
        if (!planner) continue;
        const read = bounds.get(planner.shape.scanId);
        if (!read) continue;
        const proof = yield* readValue(
          probeDictionaryGroups(
            runtime.sourceView(),
            planner.shape.source,
            runtime.request.reads,
            runtime.governor,
            read,
            runtime.signal,
            `query#${String(runtime.request.queryId)}/percentile-domain-planning`,
          ),
        );
        if (proof === null) continue;
        const keys = dictionaryHashMinimum(
          { ...planner.rel, aggregates: [] },
          planner.input,
          planner.shape,
          proof,
          0,
          {},
        );
        if (keys === null) continue;
        const bound = { rows: proof.rows, groups: Math.max(1, proof.groups), keyMinimum: keys };
        const minimum = percentileMinimum(planner.rel, bound, planner.compiler);
        const saved = { minimum: entry.minimum, loanSlots: entry.loanSlots };
        entry.minimum = minimum;
        entry.loanSlots = 0;
        // Optional complete resident workspace: no private allocation or input has opened yet.
        if (runtime.minimumBytes(entries) <= runtime.sizingBytes)
          selectedPercentiles.set(entry.rel.id, { bound, minimum });
        else Object.assign(entry, saved);
      }
      const choices = new Map<number, AggregateStrategy>();
      aggregateChoices.set(runtime, choices);
      for (const entry of entries) {
        const planner = aggregatePlanners.get(entry.rel.id);
        if (!planner) continue;
        // Ordered DISTINCT/ordered-set transitions retain the SQL-ordered path.
        let strategy: AggregateStrategy = planner.hybrid ?? planner.external;
        if (planner.scalar !== null) strategy = { kind: "hash", minimum: planner.scalar, loans: 0 };
        else if (planner.domain !== null) {
          const certificate = runtime.sourceDomain(planner.domain.scan.id);
          if (certificate !== undefined) {
            const span = certificate.high - certificate.low + 1;
            if (Number.isInteger(span) && span >= 1 && span <= 1 << 22) {
              const direct: AggregateStrategy = {
                kind: "domain",
                minimum: planner.compiler + 256 * 1024 + 16 * span,
                loans: 0,
              };
              if (directDomainPays(span, certificate.rows)) strategy = direct;
              else {
                // A sparse domain prefers the ordinary aggregate, but only when admission can
                // grant the query's complete minimum (`servableNow`: the cap less lifetime
                // holdings, as for the optional recipe below); otherwise the smaller direct state
                // still answers.
                entry.minimum = strategy.minimum;
                entry.loanSlots = strategy.loans;
                if (
                  direct.minimum < strategy.minimum &&
                  runtime.minimumBytes(entries) > runtime.servableBytes()
                )
                  strategy = direct;
              }
            }
          }
        } else if (planner.dictionary !== null) {
          const read = bounds.get(planner.dictionary.scanId);
          if (read !== undefined) {
            const proof = yield* readValue(
              probeDictionaryGroups(
                runtime.sourceView(),
                planner.dictionary.source,
                runtime.request.reads,
                runtime.governor,
                read,
                runtime.signal,
                `query#${String(runtime.request.queryId)}/aggregate-domain-planning`,
                undefined,
                undefined,
                () => (probeRefused = true),
              ),
            );
            if (proof !== null) {
              const minimum = dictionaryHashMinimum(
                planner.rel,
                planner.input,
                planner.dictionary,
                proof,
                planner.compiler,
                planner.output,
              );
              if (minimum !== null) strategy = { kind: "hash", minimum, loans: 0 };
            }
          }
        }
        choices.set(entry.rel.id, strategy);
        configureChoice(entry.rel.id, strategy);
        entry.minimum = strategy.minimum;
        entry.loanSlots = strategy.loans;
      }
      fitJoins();
      // A certified hash workspace is optional. Prefer external spilling when it has a smaller
      // complete minimum and is what makes this execution admissible. No credit is held yet.
      while (runtime.requiredBytes(entries) > runtime.sizingBytes) {
        let best: (typeof entries)[number] | undefined,
          total = runtime.requiredBytes(entries);
        for (const entry of entries) {
          const planner = aggregatePlanners.get(entry.rel.id),
            prior = choices.get(entry.rel.id);
          const fallback = planner?.hybrid ?? planner?.external;
          if (!planner || !fallback || !prior || prior.kind === fallback.kind) continue;
          const saved = { minimum: entry.minimum, loanSlots: entry.loanSlots };
          entry.minimum = fallback.minimum;
          entry.loanSlots = fallback.loans;
          configureChoice(entry.rel.id, fallback);
          const candidate = runtime.requiredBytes(entries);
          Object.assign(entry, saved);
          configureChoice(entry.rel.id, prior);
          if (candidate < total) {
            best = entry;
            total = candidate;
          }
        }
        if (!best) break;
        const planner = aggregatePlanners.get(best.rel.id);
        const external = planner?.hybrid ?? planner?.external;
        if (!external) throw new Error("Missing external fallback");
        choices.set(best.rel.id, external);
        configureChoice(best.rel.id, external);
        best.minimum = external.minimum;
        best.loanSlots = external.loans;
      }
      // The phase after a hand-over restores one aggregate beside those that have not started.
      let restored = 0;
      for (const [id, choice] of choices)
        if (choice.kind === "hybrid")
          restored = Math.max(
            restored,
            (aggregatePlanners.get(id)?.restore.minimum ?? 0) - choice.minimum,
          );
      if (
        runtime.requiredBytes(entries) + restored >
        Math.min(unusedRoom(), runtime.servableBytes())
      )
        leastSpillBuffers();
      starChoices.delete(runtime);
      if (runtime.request.statement === null)
        for (const planner of starPlanners.values()) {
          const { shape, identity } = planner;
          if (
            !active.has(shape.aggregate.id) ||
            !starPrimaryKeys(shape, runtime.view.catalog) ||
            shape.scans.some((scan) => !starPredicate(scan.filter, plan.parameters))
          )
            continue;
          const parameterFootprint = yield* readValue(
            starParameterFootprint(
              plan,
              runtime.request.parameters,
              runtime.nativeParameters !== null,
              runtime.signal,
              runtime.governor.capBytes,
            ),
          );
          if (parameterFootprint === null) continue;
          const proofs = new Map<number, PartitionBounds>();
          for (const scan of shape.scans) {
            const read = bounds.get(scan.id);
            if (!read) break;
            const indices = scan.output.flatMap((column, index) =>
              column.type.kind === "text" ? [index] : [],
            );
            const proof = yield* readValue(
              probeDictionaryGroups(
                runtime.sourceView(),
                {
                  tableId: scan.tableId,
                  keys: indices.map((i) => at(scan.columns, i)),
                  types: indices.map((i) => at(scan.output, i).type),
                  payloads: [],
                },
                runtime.request.reads,
                runtime.governor,
                read,
                runtime.signal,
                `query#${String(runtime.request.queryId)}/star-domain-planning`,
                Number.MAX_SAFE_INTEGER,
                true,
              ),
            );
            if (proof === null) break;
            proofs.set(scan.id, proof);
          }
          const bound = starBound(
            shape,
            runtime.view.catalog,
            proofs,
            starCompilers,
            plan.parameters,
          );
          if (bound === null) continue;
          const minima = new Map([
            ...bound.joins,
            [identity.id, bound.books],
            [shape.aggregate.id, bound.aggregate],
          ]);
          const compact: number[] = [];
          const saved = entries.flatMap((entry) => {
            const minimum = minima.get(entry.rel.id);
            if (minimum === undefined) return [];
            const prior = { entry, minimum: entry.minimum, loanSlots: entry.loanSlots };
            entry.minimum = minimum;
            entry.loanSlots = 0;
            // The complete workspace is that of the full buffers.
            if (runtime.compactJoins.delete(entry.rel.id)) compact.push(entry.rel.id);
            return [prior];
          });
          const priorStrategy = choices.get(shape.aggregate.id);
          configureChoice(shape.aggregate.id, { kind: "hash", minimum: bound.aggregate, loans: 0 });
          if (
            runtime.minimumBytes(
              entries,
              parameterFootprint.bytes,
              parameterFootprint.largestSlot,
              parameterFootprint.slotBytes ?? [],
            ) > runtime.sizingBytes
          ) {
            if (priorStrategy) configureChoice(shape.aggregate.id, priorStrategy);
            for (const id of compact) runtime.compactJoins.add(id);
            for (const prior of saved) {
              prior.entry.minimum = prior.minimum;
              prior.entry.loanSlots = prior.loanSlots;
            }
            continue;
          }
          // All probe grants have closed. Only numeric facts survive this complete atomic
          // admission; no source buffer or private partial reservation waits for credit.
          choices.set(shape.aggregate.id, { kind: "hash", minimum: bound.aggregate, loans: 0 });
          starChoices.set(runtime, { shape, identity, bound });
          break;
        }
      choicesReady = true;
    };
    const needsChoices = aggregatePlanners.size + percentilePlanners.size > 0;
    /**
     * Reserves the plan's buffers. What the database holds for good can grow between the sizing
     * and the admission (a wide plan is sized for seconds): a plan is refused in its least form only.
     */
    const reserve = (chosen: typeof entries): MaybePromise<void> => {
      const refused = (error: unknown): MaybePromise<void> => {
        if (!(error instanceof MemoryAdmissionError && error.overCap && runtime.takeLeastJoins()))
          throw error;
        fitJoins();
        return runtime.reserve(chosen);
      };
      let reserved: MaybePromise<void>;
      try {
        reserved = runtime.reserve(chosen);
      } catch (error) {
        return refused(error);
      }
      return reserved instanceof Promise ? reserved.catch(refused) : reserved;
    };
    const execute = () =>
      then(needsChoices && !choicesReady ? chooseAggregates() : undefined, () => {
        if (
          ![...(aggregateChoices.get(runtime)?.values() ?? [])].some(
            (choice) => choice.kind === "hybrid",
          ) &&
          ![...jsonPlanners.keys()].some((id) => active.has(id))
        ) {
          const direct =
            unionAllRecipes.size === 0
              ? entries
              : entries.filter((entry) => !unionAllRecipes.has(entry.rel.id));
          return then(reserve(direct), () => recipe(runtime, sink, []));
        }
        runtime.enablePhases();
        const state: Phases = {
          resume: null,
          pending: null,
          excepts: new Map(),
          retained: new Map(),
          joins: new Map(),
          windows: new Map(),
          unions: new Map(),
          savedJoins: new Map(),
          savedWindows: new Map(),
          savedUnions: new Map(),
        };
        phases.set(runtime, state);
        const guarded: Operator = {
          reclassifiesTransfers: sink.reclassifiesTransfers === true,
          push: (batch, transfer) => sink.push(batch, transfer),
          ready: () => sink.ready(),
          finish: () => sink.finish(),
          abort: (reason) => {
            if (!runtime.isHandoff(reason)) sink.abort(reason);
          },
        };
        return (async () => {
          const idle = await acquirePhasePool(runtime.governor, runtime.signal);
          let failed = false,
            failure: unknown;
          try {
            await reserve(entries);
            await recipe(runtime, guarded, []);
            while (state.pending) {
              const cut: Cut = state.pending;
              // Keep a cleanup owner before clearing pending: producer suspension
              // itself awaits consumer credit and can reject on cancellation.
              state.resume = cut;
              state.pending = null;
              const remaining = new Set<number>();
              // Tables a later phase still reads (an EXCEPT's or a join's other input): their
              // retained source recipes stay for it (`suspendProducer`).
              const tablesRead = new Set<number>();
              const visitRemaining = (node: Rel): void => {
                remaining.add(node.id);
                if ("tableId" in node && typeof node.tableId === "number")
                  tablesRead.add(node.tableId);
                if (node.id === cut.rel) return;
                if ("inputs" in node) {
                  const unionAll = node.kind === "union" && node.all;
                  const start = unionAll ? (state.savedUnions.get(node.id)?.completedArms ?? 0) : 0;
                  for (let i = start; i < node.inputs.length; i++) {
                    if (!unionAll && i === 0 && state.retained.get(node.id)?.leftDone) continue;
                    const input = node.inputs[i];
                    if (input) visitRemaining(input);
                  }
                } else if ("left" in node && "right" in node) {
                  visitRemaining(node.left);
                  if (!state.savedJoins.get(node.id)?.buildComplete) visitRemaining(node.right);
                } else if (node.op === "recursive") {
                  // Its tables are read in the later phase too, so keep their recipes across the
                  // phase change. Only `tablesRead`: walked into `remaining`, its inputs'
                  // entries would join the next phase's reservation unnecessarily.
                  // An operator that borrows (an aggregate) is the exception: it takes its loans
                  // from that reservation alone.
                  readsIn(node.base, borrowers);
                  readsIn(node.step, borrowers);
                } else if ("input" in node) visitRemaining(node.input);
              };
              const readsIn = (node: Rel, kept: ReadonlySet<number>): void => {
                if (kept.has(node.id)) remaining.add(node.id);
                if ("tableId" in node && typeof node.tableId === "number")
                  tablesRead.add(node.tableId);
                if ("inputs" in node) for (const input of node.inputs) readsIn(input, kept);
                else if ("left" in node && "right" in node) {
                  readsIn(node.left, kept);
                  readsIn(node.right, kept);
                } else if (node.op === "recursive") {
                  readsIn(node.base, kept);
                  readsIn(node.step, kept);
                } else if ("input" in node) readsIn(node.input, kept);
              };
              const borrowers = new Set(
                entries.flatMap((entry) => (entry.loanSlots > 0 ? [entry.owner] : [])),
              );
              visitRemaining(plan.root);
              await runtime.suspendProducer(sink, idle.pool, tablesRead);
              // The lookups still to come share a workspace of the next phase's reservation; the
              // retired phase closed the last one.
              for (const group of indexKeyPlans.values()) group.grants.delete(runtime);
              const next = entries.filter(
                (entry) =>
                  remaining.has(entry.owner) &&
                  indexKeyPlans
                    .get(entry.rel.id)
                    ?.members.some((member) => remaining.has(member.owner)) !== false,
              );
              // What the next reservation leaves out is admitted as it starts, for what it was sized
              // to read, not for its buffers alone.
              runtime.sizedMinimums(entries.filter((entry) => !next.includes(entry)));
              if (cut.kind === "json") {
                const target = next.find((entry) => entry.rel.id === cut.rel),
                  base = jsonPlanners.get(cut.rel);
                if (!target || base === undefined) throw new Error("Missing JSON phase admission");
                target.minimum = base + cut.phase.capacity + cut.phase.retainedBytes;
                target.loanSlots = 0;
                let capacities = jsonCapacities.get(runtime);
                if (!capacities) {
                  capacities = new Map();
                  jsonCapacities.set(runtime, capacities);
                }
                capacities.set(
                  cut.rel,
                  cut.phase.emit
                    ? 0
                    : Math.max(cut.phase.capacity, 2 * (capacities.get(cut.rel) ?? 4096)),
                );
              } else {
                const aggregate = next.find((entry) => entry.rel.id === cut.rel);
                if (!aggregate) throw new Error("Missing restore aggregate admission");
                const restore = aggregatePlanners.get(cut.rel)?.restore;
                if (!restore) throw new Error("Missing admitted restoration recipe");
                aggregate.minimum = restore.minimum;
                aggregate.loanSlots = restore.loans;
                aggregateChoices.get(runtime)?.set(cut.rel, restore);
                const planner = aggregatePlanners.get(cut.rel);
                if (planner)
                  runtime.aggregateProgress(
                    cut.rel,
                    restore.kind,
                    aggregateProgressLayout(
                      planner.rel,
                      (source, column) =>
                        boundedSourceRows.get(sourceOf(source))?.get(column) ?? null,
                      cut.phase.columnBytes === undefined
                        ? undefined
                        : {
                            columns: cut.phase.columnBytes,
                            ...(cut.phase.callBytes === undefined
                              ? {}
                              : { calls: cut.phase.callBytes }),
                          },
                    ),
                  );
              }
              semanticActive = remaining;
              configureJson(next, cut);
              const parentProgress = configureRetained(next);
              // A cut in EXCEPT's left arm leaves its right input unopened. Carry the
              // original publication-stable bounds for those future sources into admission.
              let io = 0,
                progress = 0;
              for (const [id, bound] of bounds)
                if (remaining.has(id)) {
                  io = Math.max(io, bound.io);
                  progress = Math.max(progress, bound.progress);
                }
              const expanded = expansionProgressBytes(runtime, progress),
                restored = restoredProgress(cut);
              runtime.phaseMinimum(
                io,
                progress,
                Math.max(cut.phase.progressBytes, parentProgress, expanded),
                {
                  over: operatorsOver(plan.root, cut.rel),
                  progress: restored,
                  // A document's row can be wider than any the plan reads.
                  saved:
                    cut.kind === "json" && restored !== null && restored <= cut.phase.progressBytes
                      ? Math.max(parentProgress, restored)
                      : parentProgress,
                  expanded,
                },
              );
              if (jsonPlanners.size > 0) {
                const frontier = jsonFrontier.get(runtime) !== null;
                const suppressResult = frontier && !hasUnionLimit;
                if (cut.kind === "json" && cut.phase.ownedDelivery) {
                  const delivery =
                    unionAllRecipes.size > 0 && hasUnionLimit && frontier
                      ? Math.max(
                          cut.phase.deliveryBytes ?? 2 * cut.phase.retainedBytes,
                          cut.phase.progressBytes,
                        )
                      : (cut.phase.deliveryBytes ?? 2 * cut.phase.retainedBytes);
                  runtime.resultProgressEnvelope(
                    Math.max(
                      suppressResult ? cut.phase.retainedBytes : delivery,
                      suppressResult ? 0 : parentProgress,
                    ),
                    true,
                  );
                } else {
                  runtime.resultProgressEnvelope(
                    suppressResult ? 0 : Math.max(cut.phase.progressBytes, parentProgress),
                    false,
                  );
                }
              }
              const binding = cut.phase.parameters.phaseBinding(runtime.signal);
              const logicalInputs = binding.logicalBytes ?? binding.bytes;
              if (
                cut.kind === "json" &&
                !cut.phase.emit &&
                runtime.minimumBytes(next, logicalInputs, binding.largestSlot, binding.slotBytes) +
                  binding.bytes -
                  logicalInputs >
                  runtime.sizingBytes
              ) {
                // Geometric slack is optional. Only the exact complete minimum can refuse.
                jsonCapacities.get(runtime)?.set(cut.rel, cut.phase.capacity);
                configureJson(next, cut);
              }
              await runtime.restorePhase(next, binding, idle.pool);
              sink.resumeBudget();
              await recipe(runtime, guarded, []);
              // Close the resumed phase before dropping it from state.resume: a parent LIMIT
              // satisfied while replaying buffered UNION ALL arms can stop before the cutting
              // arm's producer restarts to consume and close its spill files.
              await closePhase(cut.phase);
              state.resume = null;
            }
          } catch (error) {
            failed = true;
            failure = error;
          }
          {
            // A resumed recipe may already have installed its next cut. Both
            // slots remain owned until the corresponding files have drained.
            const retained = new Set(
              [state.pending, state.resume].flatMap((cut) => (cut ? [cut.phase] : [])),
            );
            const cleanup = await Promise.allSettled([
              ...[...retained].map((phase) => closePhase(phase)),
              ...[...state.retained.values()].map((saved) => saved.records.close()),
              ...[...state.savedJoins.values()].map((saved) => saved.close()),
              ...[...state.savedWindows.values()].map((saved) => saved.close()),
              ...[...state.savedUnions.values()].map((saved) => saved.close()),
            ]);
            state.retained.clear();
            state.savedJoins.clear();
            state.savedWindows.clear();
            state.savedUnions.clear();
            state.joins.clear();
            state.windows.clear();
            state.unions.clear();
            phases.delete(runtime);
            idle.release();
            const errors = cleanup
              .filter((r): r is PromiseRejectedResult => r.status === "rejected")
              .map((r) => r.reason as unknown);
            if (failed) throw failure;
            if (errors.length) throw new AggregateError(errors, "Phase files failed to close");
          }
        })();
      });
    /** What to run in place of a recipe over what admission can ever grant, if there is anything. */
    const smallerProgram = (least: () => number, other: Program | null): Program | null => {
      const hasFallback = options.spooled !== undefined || other !== null;
      // Most statements have neither, and `servableBytes` is not cheap.
      if (!hasFallback && !expansionTightens(runtime)) return null;
      if (least() <= runtime.servableBytes()) return null;
      const smaller = options.spooled?.() ?? other;
      // There is no other plan after all: with nothing to tighten, this one would run itself again.
      if (smaller === null && !expansionTightens(runtime)) return null;
      if (smaller === null) tightenExpansion(runtime);
      return smaller ?? genericProgram;
    };
    if (sources.length === 0) {
      for (const entry of entries) entry.minimum += fts.extra(runtime, entry.rel.id);

      runtime.readMinimum(0, 0, expansionProgressBytes(runtime, 0));
      const smaller = smallerProgram(() => expansionMinimumBytes(runtime, entries), null);
      if (smaller !== null) {
        runtime.resetSizing();
        return smaller(runtime, sink);
      }
      runtime.compactJoins.clear();
      if (!hasJson) {
        if (!needsChoices) fitJoins();
        return execute();
      }
      const width = jsonConstants + 1;
      // Literal documents also bound result copies; no storage read contributes that size.
      runtime.readMinimum(
        0,
        hasInputSizedJson ? 4 * jsonConstants * jsonProgressColumns : 0,
        expansionProgressBytes(runtime, 0),
      );
      jsonWidths.set(runtime, width);
      if (hasInputSizedJson && activeJsonParamSlots.size > 0)
        runtime.jsonDocumentSizing(
          jsonWorkspaces,
          activeJsonParamSlots,
          jsonConstants,
          width,
          jsonProgressColumns,
          (boundWidth) => jsonWidths.set(runtime, boundWidth),
        );
      for (const entry of entries) entry.minimum += (jsonWorkspaces.get(entry.rel.id) ?? 0) * width;
      if (!needsChoices) fitJoins();
      return execute();
    }
    const sizeSources = function* (): SlicedJob<void> {
      const fixedAdmissions = entries.map(({ rel, minimum, loanSlots }) => ({
        relId: rel.id,
        minimum,
        loanSlots,
      }));
      const sourceTableIds: number[] = [];
      const seenTables = new Set<number>();
      for (const source of sources) {
        if (!seenTables.has(source.tableId)) {
          seenTables.add(source.tableId);
          sourceTableIds.push(source.tableId);
        }
      }
      const canUsePlanSizingCache =
        isPlanSizingCacheEnabled() &&
        !runtime.leastJoins &&
        runtime.request.endsByItself === true &&
        !fts.enabled &&
        !(cteTableSources.size > 0 && jsonGroupSources.size > 0) &&
        !sources.some((s) => lookupSizing.has(s.id)) &&
        !entries.some((e) => percentilePlanners.has(e.rel.id)) &&
        ![...starPlanners.values()].some((p) => active.has(p.shape.aggregate.id));
      const emitSizingEvent = (
        hit: boolean,
        ioVal: number,
        progressVal: number,
        docsProgressVal: number,
        expProgressVal: number,
        jsonWidthVal: number,
        hasMemScan: boolean,
      ): void => {
        if (!hasPlanSizingObserver()) return;
        notifyPlanSizingObserver({
          hit,
          leastJoins: runtime.leastJoins,
          hasFallback: fallback !== null,
          cacheEntries: planSizingCache.get(runtime.view.pages)?.length ?? 0,
          io: ioVal,
          progress: progressVal,
          documentsProgress: docsProgressVal,
          expansionProgress: expProgressVal,
          jsonWidth: jsonWidthVal,
          requiredBytes: runtime.requiredBytes(entries),
          hasMemorySegmentScan: hasMemScan,
          useProbeFirst,
          compactJoinIds: [...runtime.compactJoins].sort((a, b) => a - b),
          entryMinimums: entries.map((e) => e.minimum),
          entryLoanSlots: entries.map((e) => e.loanSlots),
          boundBytes: sources.map((s) => [s.id, bounds.get(s.id)?.bytes ?? 0] as const),
        });
      };
      const currentExpansion = expansionReserve(runtime);
      const currentExpansionTightens = expansionTightens(runtime);
      const finishSized = (knownMinimum?: number): SlicedJob<void> =>
        (function* () {
          // The optional recipe must fit what admission can ever grant this statement
          // (`servableNow`: the cap less lifetime holdings), not only the nominal cap. Above that
          // it would be refused where the ordinary recipe is served.
          const smaller = smallerProgram(
            () =>
              options.spooled === undefined
                ? (knownMinimum ?? runtime.requiredBytes(entries))
                : expansionMinimumBytes(runtime, entries),
            aggregatePlanners.size === 0 ? fallback : null,
          );
          if (smaller !== null) {
            runtime.resetSizing();
            return yield* readValue(smaller(runtime, sink));
          }
          return yield* readValue(execute());
        })();
      if (canUsePlanSizingCache && runtime.sourceView() === runtime.view) {
        const cachedList = planSizingCache.get(runtime.view.pages);
        if (cachedList !== undefined) {
          const { capBytes, reserveBytes } = runtime.request.governor;
          const outputBuffers = runtime.request.outputBuffers !== undefined;
          const retainUpFront = QueryRuntime.retainUpFront;
          let matched: CachedPlanSizing<AggregateStrategy> | null = null;
          for (let i = cachedList.length - 1; i >= 0; i--) {
            const candidate = cachedList[i];
            if (candidate === undefined) continue;
            if (
              candidate.sizingBytes !== runtime.sizingBytes ||
              candidate.capBytes !== capBytes ||
              candidate.reserveBytes !== reserveBytes ||
              candidate.outputBuffers !== outputBuffers ||
              candidate.retainUpFront !== retainUpFront ||
              candidate.expansionTightens !== currentExpansionTightens ||
              !sameExpansionReserve(candidate.expansion, currentExpansion) ||
              !sameActiveIds(candidate.activeIds, active) ||
              candidate.fixedAdmissions.length !== fixedAdmissions.length ||
              !sameDemand(candidate.demandEntries, demand)
            )
              continue;
            let sameFixed = true;
            for (let j = 0; j < fixedAdmissions.length; j++) {
              const a = candidate.fixedAdmissions[j];
              const b = fixedAdmissions[j];
              if (a === undefined || b === undefined) {
                sameFixed = false;
                break;
              }
              if (a.relId !== b.relId || a.minimum !== b.minimum || a.loanSlots !== b.loanSlots) {
                sameFixed = false;
                break;
              }
            }
            if (!sameFixed) continue;
            if (matchTableStamps(runtime.view, runtime.view.catalog, candidate.preRetainStamps)) {
              matched = candidate;
              break;
            }
          }
          if (matched !== null) {
            const resetForFresh = (): void => {
              bounds.clear();
              joinKeyColumnBytes.clear();
              jsonGroupColumnBytes.clear();
              resultColumnBytes.clear();
              boundedSourceRows.clear();
              plainSized.on = false;
              runtime.compactJoins.clear();
              runtime.sourceBounds(new Map());
              runtime.readMinimum(0, 0);
              aggregateChoices.delete(runtime);
              choicesReady = false;
              for (let j = 0; j < entries.length; j++) {
                const entry = entries[j];
                const fixed = fixedAdmissions[j];
                if (entry !== undefined && fixed !== undefined) {
                  entry.minimum = fixed.minimum;
                  entry.loanSlots = fixed.loanSlots;
                }
              }
              useProbeFirst = probeFirstCandidates.size > 0;
              runtime.readsInTurn(useProbeFirst ? (probeTurns ?? null) : (turns ?? null));
              probeFirstActive.set(runtime, useProbeFirst);
            };
            const applyAndCheckHeadroom = (): boolean => {
              useProbeFirst = matched.useProbeFirst;
              runtime.readsInTurn(useProbeFirst ? (probeTurns ?? null) : (turns ?? null));
              probeFirstActive.set(runtime, useProbeFirst);
              bounds.clear();
              for (const [k, v] of matched.bounds) bounds.set(k, v);
              restoreNestedMap(joinKeyColumnBytes, matched.joinKeyColumnBytes);
              restoreNestedMap(jsonGroupColumnBytes, matched.jsonGroupColumnBytes);
              restoreNestedMap(resultColumnBytes, matched.resultColumnBytes);
              restoreNestedMap(boundedSourceRows, matched.boundedSourceRows);
              plainSized.on = false;
              if (matched.resultCopyProgress !== null)
                runtime.resultCopySourceProgress(matched.resultCopyProgress);
              if (hasJson) jsonWidths.set(runtime, matched.jsonWidth);
              if (hasInputSizedJson && activeJsonParamSlots.size > 0)
                runtime.jsonDocumentSizing(
                  jsonWorkspaces,
                  activeJsonParamSlots,
                  jsonConstants,
                  matched.jsonWidth,
                  jsonProgressColumns,
                  (boundWidth) => jsonWidths.set(runtime, boundWidth),
                );
              runtime.compactJoins.clear();
              for (let j = 0; j < entries.length; j++) {
                const entry = entries[j];
                if (entry !== undefined) {
                  entry.minimum = matched.preChoiceEntryMinimums[j] ?? 0;
                  entry.loanSlots = matched.preChoiceEntryLoanSlots[j] ?? 0;
                }
              }
              runtime.sourceBounds(bounds);
              runtime.readMinimum(
                matched.io,
                matched.documentsProgress,
                matched.expansionProgress,
                matched.operatorInputs,
              );
              let cachedMin: number | undefined;
              if (useProbeFirst) {
                const probeMin = runtime.requiredBytes(entries);
                const servableNow =
                  runtime.request.governor.servableNow?.(runtime.waitingHoldings(), true) ??
                  Infinity;
                const availRoom = Math.min(unusedRoom(), servableNow);
                if (2 * (probeMin + matched.progress) > availRoom) return false;
              }
              if (needsChoices) {
                if (
                  matched.aggregateChoices === null ||
                  matched.postChoiceEntryMinimums === null ||
                  matched.postChoiceEntryLoanSlots === null
                )
                  return false;
                const choices = new Map(matched.aggregateChoices);
                aggregateChoices.set(runtime, choices);
                for (const [id, strategy] of choices) configureChoice(id, strategy);
                for (let j = 0; j < entries.length; j++) {
                  const entry = entries[j];
                  if (entry !== undefined) {
                    entry.minimum = matched.postChoiceEntryMinimums[j] ?? 0;
                    entry.loanSlots = matched.postChoiceEntryLoanSlots[j] ?? 0;
                  }
                }
                choicesReady = true;
                const aggMin = runtime.requiredBytes(entries);
                cachedMin = aggMin;
                if (aggMin > runtime.sizingBytes) return false;
                if (compactSavings.size > 0 && aggMin * FULL_JOIN_SHARE > unusedRoom())
                  return false;
                if (aggMin + matched.restored > Math.min(unusedRoom(), runtime.servableBytes()))
                  return false;
              } else {
                fitJoins();
              }
              const minimum = cachedMin ?? runtime.requiredBytes(entries);
              lastCachedMin = minimum;
              const servable = runtime.servableBytes();
              const room = Math.min(unusedRoom(), servable);
              const overCap = minimum > room;
              const tightHeadroom =
                !overCap &&
                matched.progress > 0 &&
                minimum + matched.progress > room - runtime.request.governor.reserveBytes;
              if (overCap || tightHeadroom) return false;
              if (matched.coarseValues && 2 * (minimum + matched.progress) > room) return false;
              return true;
            };
            let lastCachedMin: number | undefined;
            let hitOk = applyAndCheckHeadroom();
            if (hitOk && matched.retainedTableIds.length > 0) {
              yield* readValue(
                runtime.retryResidentSources(
                  matched.retainedTableIds.map((tableId) => ({ tableId })),
                  false,
                ),
              );
              if (
                !matchTableStamps(
                  runtime.sourceView(),
                  runtime.view.catalog,
                  matched.postRetainStamps,
                ) ||
                !applyAndCheckHeadroom()
              ) {
                hitOk = false;
              }
            }
            if (hitOk) {
              runtime.setHasMemorySegmentScan(matched.hasMemorySegmentScan);
              emitSizingEvent(
                true,
                matched.io,
                matched.progress,
                matched.documentsProgress,
                matched.expansionProgress,
                matched.jsonWidth,
                matched.hasMemorySegmentScan,
              );
              return yield* finishSized(lastCachedMin);
            }
            resetForFresh();
          }
        }
      }
      let preRetainStamps: readonly TableStamp[] | null = null;
      const retainedTables = new Set<number>();
      let pressuredRetry = false;
      let lastSized: {
        io: number;
        progress: number;
        documentsProgress: number;
        expansionProgress: number;
        jsonWidth: number;
        operatorInputs: ReadonlyMap<number, OperatorInputs>;
        resultCopyProgress: number | null;
        preChoiceMinimums: number[];
        preChoiceLoanSlots: number[];
        overCap: boolean;
        tightHeadroom: boolean;
      };
      /** The batches that the fixed minimum of each table scan has room for. */
      const usual = new Map(
        sources.flatMap((source) =>
          scanFilterColumns.has(source.id)
            ? [[source.id, sourceTarget(runtime, source.tableId, source.types)]]
            : [],
        ),
      );
      /** What the batches of each table scan need. The usual ones have room for what the scan's
       * filter decodes; smaller ones, and those of retained rows, have it beside them. */
      const batches = (): Map<number, number> =>
        new Map(
          sources.flatMap(({ id, tableId, types }) => {
            const columns = scanFilterColumns.get(id);
            if (columns === undefined) return [];
            const needed = Math.min(
              tableTarget(runtime, tableId, types, 1),
              sourceTarget(runtime, tableId, types) +
                filterDecoderBytes(columns, bounds.get(id)?.groupRows ?? 0),
            );
            return [
              [id, runtime.smallerBatches > 1 ? needed : Math.max(needed, usual.get(id) ?? 0)],
            ];
          }),
        );
      // A cursor keeps its window for as long as its caller leaves it open, read or not: a small
      // part of the cap. Where that is below the 1 MiB that saves reads, one cursor at a time gets
      // 1 MiB (from 64 MiB on), and the others none.
      const share = Math.floor(runtime.sizingBytes / 128);
      let mostWindow =
        runtime.request.endsByItself === true ? Infinity : share >= LEAST_WINDOW_BYTES ? share : 0;
      if (mostWindow === 0 && share >= LEAST_WINDOW_BYTES / 2)
        for (const source of sources) {
          if (source.windowBytes === 0) continue;
          const table = yield* readValue(
            runtime.sourceView().table(source.tableId, { budget: NO_ALLOCATION }),
          );
          if (readsEveryColumn(source.columns, table) && takesLeastWindow(runtime))
            mostWindow = LEAST_WINDOW_BYTES;
        }
      let windows = true,
        singleRows = false,
        // The last recipe before refusing: two copies of each out-of-line value, not the
        // four-copy envelope (page/read-bounds.ts `compactValues`).
        compactValues = false,
        resultSizing = false,
        // Single values are first bounded by their pages' lengths, which needs no page read.
        exactValues = false,
        coarseValues = false as boolean,
        // Skip the full indexRange sizing pre-scan when OrderedPage will read only a page from the
        // same index; enable it on retry if whole-table sizing exceeds the room.
        probePagedLookups = false,
        // A source's selected chunk was retained at sizing (`retainSourceRow`).
        rowRetained = false;
      const sizeBound: typeof boundSource = (
        view,
        source,
        governor,
        signal,
        target,
        prefixRows,
        caches,
      ) => {
        const coarse = source.singleValueBound === true && !exactValues;
        coarseValues ||= coarse;
        return boundSource(
          view,
          {
            ...source,
            ...(compactValues ? { compactValues: true } : {}),
            ...(coarse ? { coarseValue: true } : {}),
          },
          governor,
          signal,
          target,
          prefixRows,
          caches,
        );
      };
      // Whether lookups of many rows may become scans: not once a sizing with them was over the cap.
      let scanLookups = true;
      const boundedScans = new Set<number>();
      const collect = (rel: Rel): void => {
        if (rel.op === "scan" && rel.filter === null) boundedScans.add(rel.id);
        for (const child of childrenOf(rel)) collect(child);
      };
      collect(plan.root);
      // A cursor would hold the envelope for reading flushed recent rows for as long as its caller
      // leaves it open, although it never used it. It keeps the rows instead, before it is sized,
      // so it is sized once. A lookup keeps only the chunks its keys select (below).
      if (runtime.request.endsByItself !== true && plan.root.op !== "modify") {
        const whole = sources.filter((source) => !lookupSizing.has(source.id));
        if (whole.length > 0)
          runtime.fullBatches = yield* readValue(runtime.retryResidentSources(whole, false));
      }
      /** Halves the batches and read intervals of the plan's scans until the batches save `bytes`;
       * false when that changes nothing. */
      const smallerBatches = (bytes: number): boolean => {
        const total = (): number =>
          [...batches().values()].reduce((sum, target) => sum + target, 0);
        const before = total(),
          usual = batchTargetFor(runtime.sizingBytes, 4),
          tried = runtime.smallerBatches;
        while (
          before - total() < bytes &&
          Math.floor(usual / runtime.smallerBatches) > LEAST_BATCH_BYTES
        )
          runtime.smallerBatches *= 2;
        if (runtime.smallerBatches === tried) return false;
        const interval = intervalBytes();
        return (
          total() < before ||
          [...scanFilterColumns.keys()].some((id) => (bounds.get(id)?.bytes ?? 0) > interval)
        );
      };
      /** Kept rows need no publication envelope: the sizes chosen beside one are chosen again. */
      const usualSizes = (): void => {
        singleRows = false;
        compactValues = false;
        runtime.smallerBatches = 1;
      };
      /** About what the pages of a scan's read interval may hold. */
      const intervalBytes = (): number =>
        Math.max(LEAST_INTERVAL_BYTES, runtime.sizingBytes / 16 / runtime.smallerBatches);
      for (;;) {
        let io = 0,
          progress = 0;
        let passResultCopyProgress: number | null;
        let ftsSourceBytes = fts.declared;
        bounds.clear();
        arrayLookupOverflows.delete(runtime);
        arrayLookupLocators.delete(runtime);
        scannableLookups.delete(runtime);
        // Each lookup's segment list stays held (charged, a preparation admission) through every
        // sizing of its source in this pass, so none of them sizes the whole table.
        const held: Array<{ release(): void }> = [];
        const named = new Map<number, WindowSegments>();
        // A lookup names its segments and its selected locators (page/read-bounds.ts).
        const selection = (
          found: WindowSegments | undefined,
        ): { segments?: Uint32Array; locators?: Float64Array } =>
          found === undefined
            ? {}
            : {
                segments: found.segments,
                ...(found.locators === undefined ? {} : { locators: found.locators }),
              };
        const segmentsOf = (id: number) => selection(named.get(id));
        // Sources per table: a chunk retained for one source must cover the table's every read.
        const sourcesOf = new Map<number, number>();
        for (const source of sources)
          sourcesOf.set(source.tableId, (sourcesOf.get(source.tableId) ?? 0) + 1);
        try {
          for (const source of sources) {
            const lookup = lookupSizing.get(source.id);
            const sizeInterval = (spanRows: number, found?: WindowSegments, selectedRows = false) =>
              sizeBound(
                runtime.sourceView(),
                {
                  ...source,
                  ...(selectedRows ? { batchRows: 1 as const, selectedRow: true as const } : {}),
                  windowBytes: windows ? Math.min(source.windowBytes, mostWindow) : 0,
                  ...(singleRows && boundedScans.has(source.id) ? { batchRows: 1 as const } : {}),
                  ...(runtime.request.outputBuffers && source.windowBytes > 0
                    ? { retain: false }
                    : {}),
                  rows: demand.get(source.id) ?? null,
                  fullTarget: batchTargetFor(runtime.sizingBytes, 4),
                  ...(spanRows === BATCH_ROWS ? {} : { spanRows }),
                  ...selection(found),
                },
                runtime.governor,
                runtime.signal,
                // Index fetch owners admit exactly indexFetchTarget (see their minimum);
                // every other source takes the bounded-demand target.
                indexFetchOwners.has(source.id)
                  ? indexFetchTarget(runtime.sizingBytes)
                  : sourceTarget(runtime, source.tableId, source.types),
                BATCH_ROWS,
                runtime.metadataCaches(
                  source.retain !== false &&
                    !(runtime.request.outputBuffers && source.windowBytes > 0),
                  sources,
                ),
              );
            // A table scan of wide rows reads fewer of them at once, so its pages leave the
            // statement's other operators their memory. An export's whole windows come first.
            const sizeMain = (found?: WindowSegments, selectedRows = false) =>
              scanFilterColumns.has(source.id) && !(windows && source.windowBytes > 0)
                ? boundSpan(intervalBytes(), (span) => sizeInterval(span, found))
                : sizeInterval(BATCH_ROWS, found, selectedRows);
            const matches = { many: false };
            // A lookup's keys name its segments. The list and the sizing that follows are
            // preparation admissions: one that would wait while the list is held releases the whole
            // attempt and prepares again with a credit covering both (exec/preparation.ts). Without
            // the facade (a native body's prepaid shares) the source is sized whole.
            const found =
              lookup === undefined ||
              (!probePagedLookups &&
                lookup.rel.page !== undefined &&
                lookup.rel.page.instead !== true) ||
              !holdsAcrossAdmission(runtime.governor) ||
              lookup.usesDeferredSlot
                ? null
                : yield* readValue(
                    lookupSegments(
                      runtime,
                      plan,
                      lookup.rel,
                      lookup.keyMinimum(runtime),
                      undefined,
                      (arrayCount) => {
                        let map = arrayLookupOverflows.get(runtime);
                        if (map === undefined) {
                          map = new Map();
                          arrayLookupOverflows.set(runtime, map);
                        }
                        map.set(source.id, arrayCount);
                      },
                      () => {
                        matches.many = true;
                      },
                    ),
                  );
            const pureArrayLookup = lookup !== undefined && isPureArrayLookup(lookup.rel, runtime);
            const readsArray = lookup?.rel.op === "keyLookup" && lookup.rel.arrayKeys !== undefined;
            if (found !== null) {
              held.push(found);
              named.set(source.id, found);
              // Execution reads a few rows found here without looking their keys up again.
              if (
                (pureArrayLookup || !readsArray) &&
                found.locators !== undefined &&
                found.locators.length <= LOOKUP_BATCH_ROWS
              ) {
                let map = arrayLookupLocators.get(runtime);
                if (map === undefined) {
                  map = new Map();
                  arrayLookupLocators.set(runtime, map);
                }
                map.set(source.id, Float64Array.from(found.locators));
              }
              // A read's selected rows in one memtable chunk: retain that chunk up front, so the
              // read never funds the metadata of a publication it would not read (run.ts
              // `retainSourceRow`). Modifications keep the writer's own memtables unborrowed.
              // Only a table's one source: a second source of it (UNION ALL, a self-join) may read
              // another memtable, which the one chunk does not cover, and it keeps the
              // whole-table retry (`retryResidentSources`).
              const first = found.locators?.[0];
              if (
                plan.root.op !== "modify" &&
                first !== undefined &&
                found.locators !== undefined &&
                sourcesOf.get(source.tableId) === 1 &&
                oneChunk(found.locators) &&
                (yield* readValue(runtime.retainSourceRow(source.tableId, first)))
              ) {
                rowRetained = true;
                // The emitted-row sizing (below) switched on in this pass when no source before
                // this one was sized without it; otherwise the over-cap test reruns the pass.
                if (
                  source === sources[0] &&
                  !resultSizing &&
                  knownResult &&
                  (resultSources.size > 0 || !aggregateResult)
                ) {
                  resultSizing = true;
                  plainSized.on = true;
                }
              }
            }
            const segments = selection(found ?? undefined);
            // An index read takes a row at a time, unless a scan of batches may stand in for it.
            let selectedRows = false;
            if (lookup !== undefined)
              if (readsArray) selectedRows = pureArrayLookup && found?.locators !== undefined;
              else if (
                scanLookups &&
                found === null &&
                (lookup.rel.columns.length > 0 || lookup.rel.emitLocator === true) &&
                (matches.many || (lookup.rel.op === "keyLookup" && lookup.rel.keys.length > 1))
              ) {
                const scannable = scannableLookups.get(runtime) ?? new Set();
                scannableLookups.set(runtime, scannable.add(source.id));
              } else selectedRows = true;
            const bound: ReadBound = yield* readValue(sizeMain(found ?? undefined, selectedRows));
            bounds.set(source.id, bound);
            if (bound.batchRows === 1) {
              if (boundedColumns === null) {
                boundedColumns = new Map();
                for (const planner of aggregatePlanners.values())
                  if (active.has(planner.rel.id))
                    aggregateProgressLayout(planner.rel, (logical, column) => {
                      const id = sourceOf(logical);
                      const columns = boundedColumns?.get(id) ?? new Set<number>();
                      columns.add(column);
                      boundedColumns?.set(id, columns);
                      return null;
                    });
              }
              const values = new Map<number, number>();
              for (const column of boundedColumns.get(source.id) ?? []) {
                const name = source.columns[column],
                  type = source.types[column];
                if (name === undefined || type === undefined)
                  throw new Error("Missing aggregate source column");
                const cell = yield* readValue(
                  sizeBound(
                    runtime.sourceView(),
                    {
                      ...source,
                      columns: [name],
                      types: [type],
                      singleValueBound: true,
                      batchRows: 1,
                      stagingBytes: 0,
                      windowBytes: 0,
                      rows: demand.get(source.id) ?? null,
                      ...segments,
                    },
                    runtime.governor,
                    runtime.signal,
                    1,
                    1,
                    runtime.metadataCaches(source.retain !== false, sources),
                  ),
                );
                values.set(column, sourceValueBytes(cell));
              }
              boundedSourceRows.set(source.id, values);
            }
            if (fts.enabled)
              ftsSourceBytes = Math.max(
                ftsSourceBytes,
                yield* fts.sourceBytes(runtime, source, demand.get(source.id) ?? null),
              );

            const keyColumns = joinKeySources.get(source.id);
            if (keyColumns)
              for (const index of keyColumns) {
                const column = source.columns[index],
                  type = source.types[index];
                if (column === undefined || type === undefined)
                  throw new ExecutionError(
                    "Missing join key source column",
                    "MINNOW_RESULT_SIZING",
                    "XX000",
                  );
                const row = yield* readValue(
                  sizeBound(
                    runtime.sourceView(),
                    {
                      ...source,
                      ...(singleValueSources.get(source.id)?.has(index)
                        ? { singleValueBound: true, batchRows: 1 as const }
                        : {}),
                      columns: [column],
                      types: [type],
                      stagingBytes: 0,
                      windowBytes: 0,
                      rows: demand.get(source.id) ?? null,
                      ...segments,
                    },
                    runtime.governor,
                    runtime.signal,
                    batchTargetFor(runtime.sizingBytes, 4),
                    BATCH_ROWS,
                    runtime.metadataCaches(source.retain !== false, sources),
                  ),
                );
                const widths = joinKeyColumnBytes.get(source.id) ?? new Map<number, number>();
                widths.set(index, row.valueBytes ?? row.progress / 4);
                joinKeyColumnBytes.set(source.id, widths);
              }
            for (const column of jsonGroupSources.get(source.id) ?? []) {
              const name = source.columns[column],
                type = source.types[column];
              if (name === undefined || type === undefined)
                throw new Error("Missing semantic key column");
              const row = yield* readValue(
                sizeBound(
                  runtime.sourceView(),
                  {
                    ...source,
                    columns: [name],
                    singleValueBound: true,
                    types: [type],
                    stagingBytes: 0,
                    windowBytes: 0,
                    rows: demand.get(source.id) ?? null,
                    ...segments,
                  },
                  runtime.governor,
                  runtime.signal,
                  1,
                  1,
                ),
              );
              const columns = jsonGroupColumnBytes.get(source.id) ?? new Map<number, number>();
              columns.set(column, row.valueBytes ?? row.progress / 4);
              jsonGroupColumnBytes.set(source.id, columns);
            }
            for (const column of resultSizing ? (resultSources.get(source.id) ?? []) : []) {
              const name = source.columns[column],
                type = source.types[column];
              if (name === undefined || type === undefined)
                throw new ExecutionError("Missing result column", "MINNOW_RESULT_SIZING", "XX000");
              const row = yield* readValue(
                sizeBound(
                  runtime.sourceView(),
                  {
                    ...source,
                    batchRows: 1,
                    columns: [name],
                    types: [type],
                    stagingBytes: 0,
                    windowBytes: 0,
                    rows: demand.get(source.id) ?? null,
                    ...segments,
                  },
                  runtime.governor,
                  runtime.signal,
                  1,
                  1,
                  runtime.metadataCaches(source.retain !== false, sources),
                ),
              );
              const columns = resultColumnBytes.get(source.id) ?? new Map<number, number>();
              columns.set(column, Math.max(row.valueBytes ?? 0, row.progress / 4));
              resultColumnBytes.set(source.id, columns);
            }
            io = Math.max(io, bound.io);
            progress = Math.max(progress, bound.progress);
          }
          if (cteTableSources.size > 0) {
            for (const [sourceId, cols] of jsonGroupSources) {
              if (jsonGroupColumnBytes.has(sourceId)) continue;
              const rel = cteTableSources.get(sourceId);
              if (rel === undefined) continue;
              for (const column of cols) {
                const name = rel.columns[column];
                const output = rel.op === "fetch" ? rel.input.output.length + column : column;
                const type = rel.output[output]?.type;
                if (name === undefined || type === undefined) continue;
                const row = yield* readValue(
                  sizeBound(
                    runtime.sourceView(),
                    {
                      id: rel.id,
                      tableId: rel.tableId,
                      columns: [name],
                      singleValueBound: true,
                      types: [type],
                      batchRows: 1,
                      stagingBytes: 0,
                      windowBytes: 0,
                      rows: null,
                    },
                    runtime.governor,
                    runtime.signal,
                    1,
                    1,
                  ),
                );
                const columns = jsonGroupColumnBytes.get(sourceId) ?? new Map<number, number>();
                columns.set(column, row.valueBytes ?? row.progress / 4);
                jsonGroupColumnBytes.set(sourceId, columns);
              }
            }
          }
          if (resultCopies > 1 && resultLayout?.sourceBacked && !hasInputSizedJson) {
            let resultProgress = 0;
            for (const source of sources) {
              // The normal read bound includes a batch-sized output floor. Copy admission
              // needs a one-row envelope: otherwise 262 tiny aliases multiply that floor
              // into a fictitious >1-GiB minimum. This metadata-only, publication-stable
              // sizing pass releases every grant before complete execution admission.
              const row = yield* readValue(
                sizeBound(
                  runtime.sourceView(),
                  {
                    ...source,
                    windowBytes: 0,
                    rows: demand.get(source.id) ?? null,
                    ...segmentsOf(source.id),
                  },
                  runtime.governor,
                  runtime.signal,
                  1,
                  1,
                  runtime.metadataCaches(
                    source.retain !== false &&
                      !(runtime.request.outputBuffers && source.windowBytes > 0),
                    sources,
                  ),
                ),
              );
              resultProgress = Math.max(resultProgress, row.progress);
            }
            runtime.resultCopySourceProgress(resultProgress);
            passResultCopyProgress = resultProgress;
          } else {
            passResultCopyProgress = null;
          }
        } finally {
          for (const list of held) list.release();
        }
        fts.size(runtime, ftsSourceBytes);
        const jsonWidth = Math.max(jsonConstants, progress) + 1;
        if (hasJson) jsonWidths.set(runtime, jsonWidth);
        if (hasInputSizedJson && activeJsonParamSlots.size > 0)
          runtime.jsonDocumentSizing(
            jsonWorkspaces,
            activeJsonParamSlots,
            jsonConstants,
            jsonWidth,
            jsonProgressColumns,
            (boundWidth) => jsonWidths.set(runtime, boundWidth),
          );
        runtime.compactJoins.clear();
        const target = batches();
        for (const [index, entry] of entries.entries()) {
          // Each round chooses again, and a probe that succeeded in the last one may be refused in
          // this one: the slots a choice gave up come back with the plan that needs them.
          entry.loanSlots = fixedAdmissions[index]?.loanSlots ?? 0;
          entry.minimum =
            (fixedAdmissions[index]?.minimum ?? 0) +
            (target.get(entry.rel.id) ?? 0) -
            (usual.get(entry.rel.id) ?? 0) +
            (bounds.get(entry.rel.id)?.bytes ?? 0) +
            (hasJson ? (jsonWorkspaces.get(entry.rel.id) ?? 0) * jsonWidth : 0) +
            fts.extra(runtime, entry.rel.id);
        }
        const preChoiceMinimums = entries.map((e) => e.minimum);
        const preChoiceLoanSlots = entries.map((e) => e.loanSlots);
        runtime.sourceBounds(bounds);
        const documents = (bytes: number): number =>
          hasInputSizedJson ? Math.max(bytes, 4 * jsonConstants) * jsonProgressColumns : bytes;
        const documentsProgress = documents(progress);
        const expansionProgress = expansionProgressBytes(runtime, progress);
        const opInputs = operatorInputs(plan.root, {
          lookup: (rel) => recursiveLookups.get(rel.id),
          progress: (rel) => {
            const own = bounds.get(rel.id),
              late = bounds.get(sourceOf(rel.id));
            return own === undefined && late === undefined
              ? null
              : Math.max(own?.progress ?? 0, late?.progress ?? 0);
          },
          buildsJson: (rel) => (jsonWorkspaces.get(rel.id) ?? 0) > 0,
          documents,
          widens: (rel) => expansionStepBytes(runtime, rel.id) > 0,
          widened: (bytes) => expansionProgressBytes(runtime, bytes),
          expressions: (rel) => expressions.get(rel.id) ?? null,
          makes: widensValues,
        });
        runtime.readMinimum(io, documentsProgress, expansionProgress, opInputs);
        if (useProbeFirst) {
          const probeMin = runtime.requiredBytes(entries);
          const servableNow =
            runtime.request.governor.servableNow?.(runtime.waitingHoldings(), true) ?? Infinity;
          const availRoom = Math.min(unusedRoom(), servableNow);
          if (2 * (probeMin + progress) > availRoom) {
            useProbeFirst = false;
            runtime.readsInTurn(turns ?? null);
            probeFirstActive.set(runtime, false);
            pressuredRetry = true;
            continue;
          }
        }
        // Judge the chosen native lanes, not dormant external helpers. Selection
        // happens once on the ordinary path; only a sizing retry repeats it.
        spillReduced = false;
        if (needsChoices) yield* readValue(chooseAggregates());
        else fitJoins();
        const minimum = runtime.requiredBytes(entries);
        const servable = runtime.servableBytes();
        const room = Math.min(unusedRoom(), servable);
        const overCap = minimum > room;
        // Leave at least one row-width (`progress`) of headroom, so single-row expressions such as
        // `upper(body)` do not run out of room beside large batches or an unflushed memtable. They
        // grow into what is free, and the reserve is not.
        const tightHeadroom =
          !overCap &&
          progress > 0 &&
          minimum + progress > room - runtime.request.governor.reserveBytes;
        lastSized = {
          io,
          progress,
          documentsProgress,
          expansionProgress,
          jsonWidth,
          operatorInputs: opInputs,
          resultCopyProgress: passResultCopyProgress,
          preChoiceMinimums,
          preChoiceLoanSlots,
          overCap,
          tightHeadroom,
        };
        // Beyond half of what is servable now, the looser value bounds could choose a tighter
        // recipe or wait for memory the statement does not need: measure the values first.
        if (coarseValues && !exactValues && 2 * (minimum + progress) > room) {
          exactValues = true;
          pressuredRetry = true;
          continue;
        }
        if (
          (overCap || tightHeadroom) &&
          !probePagedLookups &&
          sources.some((source) => {
            const rel = lookupSizing.get(source.id)?.rel;
            return rel?.page !== undefined && rel.page.instead !== true;
          })
        ) {
          probePagedLookups = true;
          pressuredRetry = true;
          continue;
        }
        if ((overCap || tightHeadroom) && scannableLookups.get(runtime) !== undefined) {
          scanLookups = false;
          pressuredRetry = true;
          continue;
        }
        if (runtime.fullBatches && 4 * minimum > room) {
          // The rows were kept before there was a need. Whole batches are for when memory is
          // plenty: the statement may have more plans to run beside this one, or the caller more
          // cursors to open, and each needs what this one leaves.
          runtime.fullBatches = false;
          pressuredRetry = true;
          continue;
        }
        if (
          windows &&
          (overCap || tightHeadroom) &&
          [...bounds.values()].some((bound) => bound.windowBytes > 0)
        ) {
          // Coalesced export windows are optional. All sizing holds have ended: retry the
          // ordinary bounded batch before treating the execution minimum as over-cap.
          windows = false;
          pressuredRetry = true;
          continue;
        }
        if ((overCap || tightHeadroom) && smallerBatches(minimum + progress - room)) {
          pressuredRetry = true;
          continue;
        }
        if (
          // A retained chunk's read is sized below the envelope that made it over the cap: keep
          // the cheaper emitted-row sizing it took then.
          (overCap || tightHeadroom || rowRetained) &&
          knownResult &&
          !resultSizing &&
          (resultSources.size > 0 || !aggregateResult)
        ) {
          // Ordinary source-result copies keep the already proven read envelope.
          // Only a minimum with too little beside it needs these additional per-emitted-column facts.
          // Plain delivery takes the emitted-row recipe here even when its columns are all
          // fixed-width (no source column to measure): its result holds those columns, not
          // four copies of the widest value the source reads.
          resultSizing = true;
          plainSized.on = true;
          pressuredRetry = true;
          continue;
        }
        if (
          (overCap || tightHeadroom) &&
          !singleRows &&
          sources.some((source) => boundedScans.has(source.id))
        ) {
          // No producer is open. Shrink the real read step before declaring its complete
          // minimum irreducible: interval-wide multi-blob payloads need not coexist.
          // Enforce the same bound in TableScan, not just in the sizing arithmetic.
          singleRows = true;
          windows = false;
          pressuredRetry = true;
          continue;
        }
        // Preserve an existing cheaper strategy before changing source retention.
        if (
          (overCap || tightHeadroom) &&
          !(fallback !== null && aggregatePlanners.size === 0 && minimum > servable) &&
          (yield* readValue(runtime.retryResidentSources(sources, overCap)))
        ) {
          usualSizes();
          pressuredRetry = true;
          continue;
        }
        if ((overCap || tightHeadroom) && !compactValues) {
          // Size out-of-line values at the two copies a scan holds rather than the four-copy
          // envelope (e.g. a 64 MiB value at 256 MiB, or 4 x 5 MiB SELECT upper(body) at 64 MiB).
          compactValues = true;
          windows = false;
          pressuredRetry = true;
          continue;
        }
        if (minimum > servable && runtime.takeLeastJoins()) {
          pressuredRetry = true;
          continue;
        }
        // Opportunistically retain unretained memory segments even when the initial minimum
        // fits under the cap: avoiding a ~25 MiB publication envelope per scan leaves real
        // growth headroom for joins and aggregates immediately after bulk loads, without
        // waiting on credit (`wait = false`, `tryAdmit` only). A plan that fits only with smaller
        // batches takes its usual ones without that envelope. A cursor's sources were kept before
        // the first round, but for a lookup that became a scan.
        if (
          !overCap &&
          plan.root.op !== "modify" &&
          (runtime.request.endsByItself !== true ||
            runtime.smallerBatches > 1 ||
            entries.some(
              (entry) =>
                entry.rel.op === "aggregate" ||
                entry.rel.op === "sort" ||
                entry.rel.op === "window" ||
                (entry.rel.op === "join" &&
                  "algorithm" in entry.rel &&
                  entry.rel.algorithm === "hash"),
            ))
        ) {
          const unretained = sources.filter(
            (source) => bounds.get(source.id)?.unretainedMemory === true,
          );
          if (unretained.length > 0) {
            if (
              preRetainStamps === null &&
              retainedTables.size === 0 &&
              canUsePlanSizingCache &&
              !pressuredRetry &&
              runtime.sourceView() === runtime.view
            ) {
              // Safe after sizing only because MemorySegmentView.sizingIdentity() returns null
              // once a concurrent flush publishes the segment's rows, refusing mixed-state caching.
              preRetainStamps = captureTableStamps(
                runtime.view,
                runtime.view.catalog,
                sourceTableIds,
              );
            }
            if (yield* readValue(runtime.retryResidentSources(unretained, false))) {
              for (const source of unretained) retainedTables.add(source.tableId);
              usualSizes();
              continue;
            }
          }
        }
        break;
      }
      const hasMemorySegmentScan = sources.some(
        (source) => bounds.get(source.id)?.hasMemorySegment === true,
      );
      runtime.setHasMemorySegmentScan(hasMemorySegmentScan);
      if (
        canUsePlanSizingCache &&
        !probeRefused &&
        !pressuredRetry &&
        !lastSized.overCap &&
        !lastSized.tightHeadroom &&
        !runtime.fullBatches &&
        !rowRetained &&
        !resultSizing &&
        !singleRows &&
        !compactValues &&
        windows &&
        runtime.smallerBatches === 1 &&
        !runtime.leastJoins &&
        (!needsChoices || (runtime.compactJoins.size === 0 && !wasSpillReduced()))
      ) {
        if (retainedTables.size === 0 && preRetainStamps === null) {
          // Safe after sizing only because MemorySegmentView.sizingIdentity() returns null
          // once a concurrent flush publishes the segment's rows, refusing mixed-state caching.
          preRetainStamps =
            runtime.sourceView() === runtime.view
              ? captureTableStamps(runtime.view, runtime.view.catalog, sourceTableIds)
              : null;
        }
        const postRetainStamps =
          preRetainStamps === null
            ? null
            : retainedTables.size === 0
              ? preRetainStamps
              : captureTableStamps(runtime.sourceView(), runtime.view.catalog, sourceTableIds);
        if (preRetainStamps !== null && postRetainStamps !== null) {
          const currentChoices = needsChoices ? (aggregateChoices.get(runtime) ?? null) : null;
          let restored = 0;
          if (currentChoices !== null) {
            for (const [id, choice] of currentChoices)
              if (choice.kind === "hybrid")
                restored = Math.max(
                  restored,
                  (aggregatePlanners.get(id)?.restore.minimum ?? 0) - choice.minimum,
                );
          }
          putBoundedSizingEntry(planSizingCache, runtime.view.pages, {
            sizingBytes: runtime.sizingBytes,
            capBytes: runtime.request.governor.capBytes,
            reserveBytes: runtime.request.governor.reserveBytes,
            outputBuffers: runtime.request.outputBuffers !== undefined,
            retainUpFront: QueryRuntime.retainUpFront,
            expansion: currentExpansion,
            expansionTightens: currentExpansionTightens,
            activeIds: [...active],
            fixedAdmissions,
            demandEntries: [...demand.entries()],
            preRetainStamps,
            retainedTableIds: [...retainedTables],
            postRetainStamps,
            useProbeFirst,
            coarseValues,
            bounds: new Map(bounds),
            joinKeyColumnBytes: cloneNestedMap(joinKeyColumnBytes),
            jsonGroupColumnBytes: cloneNestedMap(jsonGroupColumnBytes),
            resultColumnBytes: cloneNestedMap(resultColumnBytes),
            boundedSourceRows: cloneNestedMap(boundedSourceRows),
            resultCopyProgress: lastSized.resultCopyProgress,
            io: lastSized.io,
            progress: lastSized.progress,
            documentsProgress: lastSized.documentsProgress,
            expansionProgress: lastSized.expansionProgress,
            operatorInputs: lastSized.operatorInputs,
            jsonWidth: lastSized.jsonWidth,
            preChoiceEntryMinimums: lastSized.preChoiceMinimums,
            preChoiceEntryLoanSlots: lastSized.preChoiceLoanSlots,
            aggregateChoices: currentChoices === null ? null : new Map(currentChoices),
            postChoiceEntryMinimums: needsChoices ? entries.map((e) => e.minimum) : null,
            postChoiceEntryLoanSlots: needsChoices ? entries.map((e) => e.loanSlots) : null,
            restored,
            hasMemorySegmentScan,
          });
        }
      }
      emitSizingEvent(
        false,
        lastSized.io,
        lastSized.progress,
        lastSized.documentsProgress,
        lastSized.expansionProgress,
        lastSized.jsonWidth,
        hasMemorySegmentScan,
      );
      return yield* finishSized();
    };
    return runSliced(sizeSources(), new Slice(Infinity), () => undefined);
  };
  const runOuter: Program = (runtime, sink) => {
    // Logical aliases own independent client buffers. Keep the admitted key-order
    // specialization on its existing unique-payload recipe; variable fanout uses
    // the generic compact sort plus complete result-copy sizing below.
    runtime.resultCopies(resultCopies);
    runtime.resolveCall = resolveCall;
    if (fastPoint !== null) {
      const fast = tryFastPoint(plan, fastPoint, runtime, sink, () =>
        genericProgram(runtime, sink),
      );
      if (fast !== false) return fast;
    }
    if (
      fastConstant !== null &&
      resultCopies === 1 &&
      runtime.needsAtomicResult &&
      runtime.request.parameters.length === 0 &&
      !runtime.isAborted
    ) {
      runtime.beginFastResultReservation(fastConstant.resultBytes);
      return then(runtime.reserve([]), () => {
        if (runtime.isAborted) {
          runtime.takeFastResultGrant()?.close();
          runtime.signal.throwIfAborted();
        }
        const grant = runtime.takeFastResultGrant();
        if (grant === null) return genericProgram(runtime, sink);
        runtime.installFastResult(grant);
        runtime.pipeline();
        const rootProfile = runtime.profile(plan.root);
        rootProfile.rowsOut += 1;
        rootProfile.batchesOut += 1;
        if (plan.root.op === "project") {
          const inputProfile = runtime.profile(plan.root.input);
          inputProfile.rowsOut += 1;
          inputProfile.batchesOut += 1;
        }
        const pushed = sink.push(fastConstant.batch);
        return pushed === "blocked" ? sink.ready().then(() => sink.finish()) : sink.finish();
      });
    }
    if (
      resultCopies > 1 ||
      compiledInitPlans.length > 0 ||
      keySlots.size > 0 ||
      runtime.hasPendingInitPlans
    )
      return genericProgram(runtime, sink);
    if (ordered === null) return genericProgram(runtime, sink);
    const { rel, scan, project } = ordered;
    const table = runtime.view.catalog.table(scan.tableId);
    const index = table?.indexes.find((entry) => entry.id === table.primaryKey);
    if (
      index?.kind !== "ordered" ||
      !index.unique ||
      index.columnIds.length !== rel.keys.length ||
      !ordered.keys.every((column, k) => column === index.columnIds[k])
    )
      return genericProgram(runtime, sink);
    // Validate both bounds before zero admission, including OFFSET with LIMIT 0.
    const bounds = runtime.bounds(rel);
    if (bounds.limit === 0) return then(runtime.reserve([]), () => sink.finish());
    return then(runtime.retryResidentSources([{ tableId: scan.tableId }]), () => {
      // A complete resident input of at most one chunk needs only the ordinary sort.
      // Avoid admitting both an index cursor and a dormant restore sort for this case.
      // The count chooses a recipe only: execution still visits every demanded row.
      const residentRows = runtime.residentSourceRows(scan.tableId);
      if (bounds.limit !== 1 && residentRows !== null && residentRows <= BATCH_ROWS)
        return genericProgram(runtime, sink);
      const once = distinctColumns(ordered.columns);
      const outputTypes = types(project);
      const shape: IndexShape = {
        tableId: scan.tableId,
        columns: once?.columns ?? ordered.columns,
        types: once
          ? outputTypes.filter((_, at) => once.outputs.indexOf(once.outputs[at] ?? -1) === at)
          : outputTypes,
        source: scan,
        fetch: project,
        restore: rel,
        descending: rel.keys[0]?.direction === "desc",
      };
      const cap = runtime.sizingBytes;
      const targetBytes = indexReadTarget(shape.types, cap, bounds.limit);
      const cursorRows = Math.min(BATCH_ROWS, bounds.limit ?? BATCH_ROWS);
      const inputs = integerParameterBytes(plan, runtime.request.parameters);
      // Keep the generic recipe without even opening an index reader when the fixed
      // optional buffers plus owned inputs already do not fit.
      if (
        inputs === null ||
        runtime.minimumBytes(indexMinimums(shape, cap, targetBytes, cursorRows), inputs) > cap
      )
        return genericProgram(runtime, sink);
      const reader = runtime.view.index(scan.tableId, index.id),
        direction = shape.descending ? "desc" : "asc";
      const residentSegments = runtime.residentSourceSegments(scan.tableId);
      const resident =
        residentRows !== null &&
        (residentRows <= BATCH_ROWS || (residentSegments !== null && residentSegments > 1)) &&
        bounds.limit === 1
          ? (reader.prepareResidentRange?.({ lower: null, upper: null }, direction) ?? null)
          : null;
      if (resident) runtime.dispose(() => resident.close());
      const range = resident ?? planIndexRange(reader, shape.descending);
      const run = (read?: AdmittedIndexRead) => {
        const entries = read ? admittedIndexMinimums(shape, cap, read) : indexMinimums(shape, cap);
        return then(runtime.reserve(entries), () =>
          then(
            runIndexOrder(
              runtime,
              once ? repeatColumns(sink, once.outputs) : sink,
              shape,
              index.id,
              bounds.limit,
              bounds.offset,
              undefined,
              undefined,
              read,
            ),
            () => {
              for (const projection of ordered.projects) {
                if (projection.id === project.id) continue;
                const profile = runtime.profile(projection),
                  output = runtime.profile(project);
                profile.rowsOut = output.rowsOut;
                profile.batchesOut = output.batchesOut;
              }
            },
          ),
        );
      };
      // The legacy diagnostic cursor does not enforce the admitted read target or
      // locator capacity. Keep its full-batch minimum and generic alternative.
      if (range === null)
        return options.keyOrder === true &&
          runtime.minimumBytes(indexMinimums(shape, cap), inputs) <= cap
          ? run()
          : genericProgram(runtime, sink);
      if (
        runtime.minimumBytes(indexMinimums(shape, cap, targetBytes, cursorRows), inputs) +
          range.minimumBytes >
        cap
      )
        return genericProgram(runtime, sink);
      const size = function* (): SlicedJob<void> {
        // A locator may name any group. A window of at most one cursor batch is read first
        // (its own released scratch grant, a fresh plan on this pinned view): only the
        // segments it names are sized. A larger or unbounded window sizes the whole source.
        // The window's own scratch must fit the cap: it may never refuse a query that whole-
        // source sizing admits. Only the preparation facade may hold the list across sizing.
        const sizingPlan =
          holdsAcrossAdmission(runtime.governor) &&
          resident === null &&
          bounds.limit !== null &&
          bounds.limit <= BATCH_ROWS &&
          range.minimumBytes + bounds.limit * Float64Array.BYTES_PER_ELEMENT <= cap
            ? planIndexRange(reader, shape.descending)
            : null;
        const window =
          sizingPlan !== null && bounds.limit !== null
            ? yield* readValue(
                windowSegments(
                  sizingPlan,
                  bounds.offset,
                  bounds.limit,
                  runtime.governor,
                  runtime.signal,
                ),
              )
            : undefined;
        // The window's segment list and the sizing that follows are both preparation admissions
        // (exec/preparation.ts): one that would wait while the list is held releases the whole
        // attempt and prepares again with a credit covering both, so sizing never waits holding.
        const sizePayload = (segments?: Uint32Array) =>
          boundSource(
            runtime.sourceView(),
            {
              id: project.id,
              tableId: scan.tableId,
              columns: shape.columns,
              types: shape.types,
              windowBytes: 0,
              stagingBytes: memoryScanBufferBytes(shape.types),
              rows: null,
              ...(segments === undefined ? {} : { segments }),
            },
            runtime.governor,
            runtime.signal,
            targetBytes,
            BATCH_ROWS,
            runtime.metadataCaches(),
          );
        let payload: ReadBound;
        if (window !== undefined)
          try {
            payload = yield* readValue(sizePayload(window.segments));
          } finally {
            window.release();
          }
        else payload = yield* readValue(sizePayload());
        const read: AdmittedIndexRead = {
          plan: range,
          cursor: cursorIdentity,
          payload,
          targetBytes,
          rows: cursorRows,
        };
        runtime.sourceBounds(new Map([[project.id, payload]]));
        runtime.readMinimum(payload.io, payload.progress);
        // Its batches do not shrink further: those of the generic recipe do, down to single rows.
        if (
          runtime.minimumBytes(admittedIndexMinimums(shape, cap, read), inputs) >
          runtime.servableBytes()
        ) {
          runtime.sourceBounds(new Map());
          runtime.readMinimum(0, 0);
          return yield* readValue(genericProgram(runtime, sink));
        }
        return yield* readValue(run(read));
      };
      return runSliced(size(), new Slice(Infinity), () => undefined);
    });
  };
  const program: Program =
    compiledInitPlans.length === 0 &&
    compiledAttempts.length === 0 &&
    compiledCtePlans.length === 0 &&
    !planHasVolatile &&
    keySlots.size === 0
      ? runOuter
      : (runtime, sink) => {
          for (const slot of keySlots)
            runtime.registerPendingInitPlan(slot, () =>
              Promise.reject(new Error(`Key slot ${String(slot)} read before its join filled it`)),
            );
          for (const init of compiledInitPlans) {
            runtime.registerPendingInitPlan(
              init.slot,
              () => runInitPlan(runtime, init),
              init.originalRoot,
            );
          }
          const budget = rowsBudget(runtime.request.governor.capBytes);
          for (const attempt of compiledAttempts)
            runtime.registerRowsPlan(attempt.slot, () => runPageAttempt(runtime, attempt, budget));
          for (const cte of compiledCtePlans)
            runtime.registerRowsPlan(cte.slot, () => runCtePlan(runtime, cte, budget));
          if (planHasVolatile) {
            runPureConstantValidation([], plan.root, runtime, resolveCall);
          }
          const first = runtime.beforeSizing?.();
          return first === undefined
            ? runOuter(runtime, sink)
            : first.then(() => runOuter(runtime, sink));
        };
  return fts.wrap(program, () => nextPhysicalId++);
}

/** Whether ascending `locators` all lie in one segment's one memory chunk (`BATCH_ROWS` rows). */
function oneChunk(locators: Float64Array): boolean {
  const first = locators[0],
    last = locators[locators.length - 1];
  if (first === undefined || last === undefined) return false;
  return (
    locatorSegment(first) === locatorSegment(last) &&
    Math.floor(locatorPosition(first) / BATCH_ROWS) ===
      Math.floor(locatorPosition(last) / BATCH_ROWS)
  );
}

const EMPTY_CONST_BATCH: Batch = { length: 1, columns: [], selection: null };

function boolConstExpr(value: boolean | null): Extract<ScalarExpr, { op: "literal" }> {
  if (value === null) {
    return { op: "literal", value: nullParameter({ kind: "bool" }), type: { kind: "bool" } };
  }
  return {
    op: "literal",
    value: {
      form: "flat",
      type: { kind: "bool" },
      length: 1,
      validity: null,
      data: { layout: "bool", values: new Uint8Array([value ? 1 : 0]) },
    },
    type: { kind: "bool" },
  };
}

function visitScalarExpr(expr: ScalarExpr, visit: (node: ScalarExpr) => boolean): boolean {
  if (visit(expr)) return true;
  switch (expr.op) {
    case "call":
    case "and":
    case "or":
      return expr.args.some((a) => visitScalarExpr(a, visit));
    case "cast":
      return visitScalarExpr(expr.input, visit);
    case "not":
    case "isNull":
      return visitScalarExpr(expr.arg, visit);
    case "compare":
    case "distinctFrom":
      return visitScalarExpr(expr.left, visit) || visitScalarExpr(expr.right, visit);
    case "like":
      return visitScalarExpr(expr.arg, visit) || visitScalarExpr(expr.pattern, visit);
    case "inList":
      return visitScalarExpr(expr.arg, visit) || expr.list.some((i) => visitScalarExpr(i, visit));
    case "case":
      return (
        expr.branches.some(
          (b) => visitScalarExpr(b.when, visit) || visitScalarExpr(b.then, visit),
        ) ||
        (expr.otherwise !== null && visitScalarExpr(expr.otherwise, visit))
      );
    default:
      return false;
  }
}

function exprContainsVolatile(expr: ScalarExpr, volatileInitSlots?: ReadonlySet<number>): boolean {
  return visitScalarExpr(
    expr,
    (node) =>
      (node.op === "param" && volatileInitSlots?.has(node.slot) === true) ||
      (node.op === "call" && VOLATILE_OR_SEQUENCE_FUNCTIONS.has(node.fn)),
  );
}

function readsSlot(expr: ScalarExpr, slot: number): boolean {
  return visitScalarExpr(expr, (node) => node.op === "param" && node.slot === slot);
}

function collectExprColumns(expr: ScalarExpr, out: Set<number>): void {
  visitScalarExpr(expr, (node) => {
    if (node.op === "column") out.add(node.index);
    return false;
  });
}

/** The slots the joins under `root` fill (`JoinRel.keySlots`). */
function joinKeySlots(root: Rel): ReadonlySet<number> {
  const out = new Set<number>();
  const visit = (node: Rel): void => {
    if (node.op === "join") for (const { slot } of node.keySlots ?? []) out.add(slot);
    for (const name of ["input", "left", "right", "base", "step", "outer", "inner"] as const) {
      const child = (node as Partial<Record<typeof name, unknown>>)[name];
      if (typeof child === "object" && child !== null && "op" in child) visit(child as Rel);
    }
    if (node.op === "setOp") for (const input of node.inputs) visit(input);
  };
  visit(root);
  return out;
}

function visitBound(bound: Bound | null, onSlot?: (slot: number) => void): void {
  if (bound?.kind === "param") onSlot?.(bound.slot);
  if (bound?.kind !== "end") return;
  visitBound(bound.limit, onSlot);
  visitBound(bound.offset, onSlot);
}

function visitPage(
  page: OrderedPage | undefined,
  onExpr: (expr: ScalarExpr) => boolean,
  onSlot?: (slot: number) => void,
): boolean {
  if (page === undefined) return false;
  visitBound(page.limit, onSlot);
  visitBound(page.offset, onSlot);
  return (
    [...(page.lower?.keys ?? []), ...(page.upper?.keys ?? [])].some(onExpr) ||
    (page.residual !== null && onExpr(page.residual))
  );
}

function visitRel(
  node: Rel,
  onExpr: (expr: ScalarExpr) => boolean,
  onSlot?: (slot: number) => void,
  includeExtras = true,
): boolean {
  const check = (expr: ScalarExpr | null | undefined): boolean =>
    expr !== null && expr !== undefined && onExpr(expr);
  const checkAll = (list: readonly ScalarExpr[] | null | undefined): boolean =>
    list?.some(onExpr) === true;
  if (node.op === "project" && node.attempt !== undefined) onSlot?.(node.attempt);
  if (node.op === "cteScan") onSlot?.(node.slot);
  switch (node.op) {
    case "scan":
      return check(node.filter) || visitPage(node.page, onExpr, onSlot);
    case "keyLookup":
      return (
        node.keys.some((t) => checkAll(t)) ||
        check(node.arrayKeys) ||
        checkAll(node.fallbackRange?.lower?.keys) ||
        checkAll(node.fallbackRange?.upper?.keys) ||
        visitPage(node.page, onExpr, onSlot)
      );
    case "indexRange":
      return (
        checkAll(node.lower?.keys) ||
        checkAll(node.upper?.keys) ||
        visitPage(node.page, onExpr, onSlot)
      );
    case "filter":
      return check(node.predicate) || visitRel(node.input, onExpr, onSlot, includeExtras);
    case "project":
      return checkAll(node.exprs) || visitRel(node.input, onExpr, onSlot, includeExtras);
    case "values":
      return node.rows.some((r) => checkAll(r));
    case "join":
      return (
        checkAll(node.leftKeys) ||
        checkAll(node.rightKeys) ||
        check(node.filter) ||
        check(node.residual) ||
        visitRel(node.left, onExpr, onSlot, includeExtras) ||
        visitRel(node.right, onExpr, onSlot, includeExtras)
      );
    case "aggregate":
      return (
        node.aggregates.some(
          (agg) =>
            checkAll(agg.args) ||
            check(agg.filter) ||
            (includeExtras && agg.orderBy.some((s) => check(s.expr))),
        ) || visitRel(node.input, onExpr, onSlot, includeExtras)
      );
    case "sort":
      visitBound(node.limit, onSlot);
      visitBound(node.offset, onSlot);
      return (
        node.keys.some((k) => check(k.expr)) || visitRel(node.input, onExpr, onSlot, includeExtras)
      );
    case "window":
      return (
        (includeExtras && node.orderBy.some((k) => check(k.expr))) ||
        node.functions.some(
          (w) =>
            checkAll(w.args) ||
            (includeExtras &&
              w.frame !== null &&
              (check(w.frame.start.offset) || check(w.frame.end.offset))),
        ) ||
        visitRel(node.input, onExpr, onSlot, includeExtras)
      );
    case "apply":
      return (
        node.bindings.some((b) => {
          onSlot?.(b.slot);
          return check(b.expr);
        }) ||
        check(node.quantified?.test) ||
        visitRel(node.outer, onExpr, onSlot, includeExtras) ||
        visitRel(node.inner, onExpr, onSlot, includeExtras)
      );
    case "recursive":
      return (
        visitRel(node.base, onExpr, onSlot, includeExtras) ||
        visitRel(node.step, onExpr, onSlot, includeExtras)
      );
    case "limit":
      visitBound(node.limit, onSlot);
      visitBound(node.offset, onSlot);
      return visitRel(node.input, onExpr, onSlot, includeExtras);
    case "modify":
      return (
        visitRel(node.input, onExpr, onSlot, includeExtras) ||
        checkAll(node.returning) ||
        (node.onConflict !== null &&
          (node.onConflict.assignments.some((a) => check(a.expr)) ||
            check(node.onConflict.where))) ||
        node.merge?.actions.some(
          (entry) =>
            check(entry.condition) ||
            ((entry.action.kind === "update" || entry.action.kind === "insert") &&
              checkAll(entry.action.values)),
        ) === true
      );
    case "fts":
      return (
        node.calls.some((c) => check(c.query)) ||
        visitRel(node.input, onExpr, onSlot, includeExtras)
      );
    case "series":
    case "jsonRows":
    case "fetch":
    case "distinct":
      return visitRel(node.input, onExpr, onSlot, includeExtras);
    case "setOp":
      return node.inputs.some((inp) => visitRel(inp, onExpr, onSlot, includeExtras));
    default:
      return false;
  }
}

function collectRelParamSlots(root: Rel): number[] {
  const slots = new Set<number>();
  visitRel(
    root,
    (expr) =>
      visitScalarExpr(expr, (node) => {
        if (node.op === "param") slots.add(node.slot);
        return false;
      }),
    (slot) => slots.add(slot),
  );
  return [...slots];
}

function relContainsVolatile(node: Rel, volatileInitSlots?: ReadonlySet<number>): boolean {
  return visitRel(node, (expr) => exprContainsVolatile(expr, volatileInitSlots), undefined, false);
}

function remapExprParamSlots(expr: ScalarExpr, slotMap: ReadonlyMap<number, number>): ScalarExpr {
  const map = (e: ScalarExpr) => remapExprParamSlots(e, slotMap);
  switch (expr.op) {
    case "param": {
      const mapped = slotMap.get(expr.slot);
      return mapped === undefined || mapped === expr.slot ? expr : { ...expr, slot: mapped };
    }
    case "call":
    case "and":
    case "or":
      return { ...expr, args: expr.args.map(map) };
    case "cast":
      return { ...expr, input: map(expr.input) };
    case "not":
    case "isNull":
      return { ...expr, arg: map(expr.arg) };
    case "compare":
    case "distinctFrom":
      return { ...expr, left: map(expr.left), right: map(expr.right) };
    case "like":
      return { ...expr, arg: map(expr.arg), pattern: map(expr.pattern) };
    case "inList":
      return { ...expr, arg: map(expr.arg), list: expr.list.map(map) };
    case "case":
      return {
        ...expr,
        branches: expr.branches.map((b) => ({ when: map(b.when), then: map(b.then) })),
        otherwise: expr.otherwise === null ? null : map(expr.otherwise),
      };
    default:
      return expr;
  }
}

function remapBoundSlot(bound: Bound | null, slotMap: ReadonlyMap<number, number>): Bound | null {
  if (bound?.kind === "param")
    return { kind: "param", slot: slotMap.get(bound.slot) ?? bound.slot };
  if (bound?.kind !== "end") return bound;
  return {
    ...bound,
    limit: remapBoundSlot(bound.limit, slotMap) ?? bound.limit,
    offset: remapBoundSlot(bound.offset, slotMap),
  };
}

function remapRelParamSlots(node: Rel, slotMap: ReadonlyMap<number, number>): Rel {
  if (node.op === "project" && node.attempt !== undefined)
    node = { ...node, attempt: slotMap.get(node.attempt) ?? node.attempt };
  const mapE = (expr: ScalarExpr) => remapExprParamSlots(expr, slotMap);
  const mapR = (rel: Rel) => remapRelParamSlots(rel, slotMap);
  const mapPage = ({ page }: { readonly page?: OrderedPage }): { page?: OrderedPage } => {
    if (page === undefined) return {};
    const end = (bound: IndexBound | null) =>
      bound === null ? null : { ...bound, keys: bound.keys.map(mapE) };
    return {
      page: {
        ...page,
        limit: remapBoundSlot(page.limit, slotMap) ?? page.limit,
        offset: remapBoundSlot(page.offset, slotMap),
        lower: end(page.lower),
        upper: end(page.upper),
        residual: page.residual === null ? null : mapE(page.residual),
      },
    };
  };
  switch (node.op) {
    case "scan":
      return node.filter === null && node.page === undefined
        ? node
        : { ...node, filter: node.filter === null ? null : mapE(node.filter), ...mapPage(node) };
    case "keyLookup":
      return {
        ...node,
        keys: node.keys.map((tuple) => tuple.map(mapE)),
        ...(node.arrayKeys === undefined ? {} : { arrayKeys: mapE(node.arrayKeys) }),
        ...(node.fallbackRange === undefined
          ? {}
          : {
              fallbackRange: {
                ...node.fallbackRange,
                lower:
                  node.fallbackRange.lower === null
                    ? null
                    : {
                        ...node.fallbackRange.lower,
                        keys: node.fallbackRange.lower.keys.map(mapE),
                      },
                upper:
                  node.fallbackRange.upper === null
                    ? null
                    : {
                        ...node.fallbackRange.upper,
                        keys: node.fallbackRange.upper.keys.map(mapE),
                      },
              },
            }),
        ...mapPage(node),
      };
    case "indexRange":
      return {
        ...node,
        lower: node.lower === null ? null : { ...node.lower, keys: node.lower.keys.map(mapE) },
        upper: node.upper === null ? null : { ...node.upper, keys: node.upper.keys.map(mapE) },
        ...mapPage(node),
      };
    case "filter":
      return { ...node, predicate: mapE(node.predicate), input: mapR(node.input) };
    case "project":
      return { ...node, exprs: node.exprs.map(mapE), input: mapR(node.input) };
    case "values":
      return { ...node, rows: node.rows.map((row) => row.map(mapE)) };
    case "join":
      return {
        ...node,
        leftKeys: node.leftKeys.map(mapE),
        rightKeys: node.rightKeys.map(mapE),
        ...(node.filter === undefined
          ? {}
          : { filter: node.filter === null ? null : mapE(node.filter) }),
        residual: node.residual === null ? null : mapE(node.residual),
        ...(node.keySlots === undefined
          ? {}
          : {
              keySlots: node.keySlots.map(({ slot, key }) => ({
                slot: slotMap.get(slot) ?? slot,
                key,
              })),
            }),
        left: mapR(node.left),
        right: mapR(node.right),
      };
    case "aggregate":
      return {
        ...node,
        aggregates: node.aggregates.map((agg) => ({
          ...agg,
          args: agg.args.map(mapE),
          filter: agg.filter === null ? null : mapE(agg.filter),
          orderBy: agg.orderBy.map((s) => ({ ...s, expr: mapE(s.expr) })),
        })),
        input: mapR(node.input),
      };
    case "sort":
      return {
        ...node,
        keys: node.keys.map((k) => ({ ...k, expr: mapE(k.expr) })),
        limit: remapBoundSlot(node.limit, slotMap),
        offset: remapBoundSlot(node.offset, slotMap),
        input: mapR(node.input),
      };
    case "window":
      return {
        ...node,
        orderBy: node.orderBy.map((k) => ({ ...k, expr: mapE(k.expr) })),
        functions: node.functions.map((w) => ({
          ...w,
          args: w.args.map(mapE),
          frame:
            w.frame === null
              ? null
              : {
                  ...w.frame,
                  start: {
                    ...w.frame.start,
                    offset: w.frame.start.offset === null ? null : mapE(w.frame.start.offset),
                  },
                  end: {
                    ...w.frame.end,
                    offset: w.frame.end.offset === null ? null : mapE(w.frame.end.offset),
                  },
                },
        })),
        input: mapR(node.input),
      };
    case "apply":
      return {
        ...node,
        bindings: node.bindings.map((b) => ({
          slot: slotMap.get(b.slot) ?? b.slot,
          expr: mapE(b.expr),
        })),
        quantified:
          node.quantified === null
            ? null
            : { ...node.quantified, test: mapE(node.quantified.test) },
        outer: mapR(node.outer),
        inner: mapR(node.inner),
      };
    case "recursive":
      return { ...node, base: mapR(node.base), step: mapR(node.step) };
    case "limit":
      return {
        ...node,
        limit: remapBoundSlot(node.limit, slotMap),
        offset: remapBoundSlot(node.offset, slotMap),
        input: mapR(node.input),
      };
    case "modify":
      return {
        ...node,
        input: mapR(node.input),
        returning: node.returning === null ? null : node.returning.map(mapE),
        onConflict:
          node.onConflict === null
            ? null
            : {
                ...node.onConflict,
                assignments: node.onConflict.assignments.map((a) => ({ ...a, expr: mapE(a.expr) })),
                where: node.onConflict.where === null ? null : mapE(node.onConflict.where),
              },
        ...(node.merge === undefined
          ? {}
          : {
              merge: {
                ...node.merge,
                actions: node.merge.actions.map((entry) => ({
                  ...entry,
                  condition: entry.condition === null ? null : mapE(entry.condition),
                  action:
                    entry.action.kind === "update" || entry.action.kind === "insert"
                      ? { ...entry.action, values: entry.action.values.map(mapE) }
                      : entry.action,
                })) as typeof node.merge.actions,
              },
            }),
      };
    case "fts":
      return {
        ...node,
        calls: node.calls.map((call) => ({ ...call, query: mapE(call.query) })),
        input: mapR(node.input),
      };
    case "series":
    case "jsonRows":
    case "fetch":
    case "distinct":
      return { ...node, input: mapR(node.input) };
    case "setOp":
      return { ...node, inputs: node.inputs.map(mapR) };
    case "cteScan":
      return { ...node, slot: slotMap.get(node.slot) ?? node.slot };
    default:
      return node;
  }
}

/**
 * Evaluates column-free, non-volatile subexpressions collected by `topNScanTarget` once before a
 * Top-N scan starts. If every probe succeeds, none of them can raise for any row, so block/page
 * pruning is sound. If any probe throws (invalid cast, overflow, or scratch overflow), pruning is
 * disabled for this execution so the unpruned scan preserves exact PostgreSQL error / short-circuit
 * semantics identically across memory and compacted layouts.
 */
function probeTopNConstExprs(
  probes: readonly ScalarExpr[],
  runtime: QueryRuntime,
  resolveCall: CallResolver,
): boolean {
  const scratchLimit = Math.min(256 * 1024, Math.max(64 * 1024, runtime.request.governor.capBytes));
  let scratchBytes = 0;
  const charge: ByteCharge = {
    allocate: (n) => {
      if (scratchBytes + n > scratchLimit) return false;
      scratchBytes += n;
      return true;
    },
    free: (n) => {
      scratchBytes = Math.max(0, scratchBytes - n);
    },
  };
  const arena = new OutputArena(charge, 1);
  const rowHost = ensureRowExpressionHost(arena, { signal: runtime.signal });
  const ctx: CompileContext = {
    arena,
    params: runtime.params,
    input: [],
    resolveCall,
  };
  try {
    for (const expr of probes) {
      compileExpr(expr, ctx).evaluate(EMPTY_CONST_BATCH, null);
    }
    return true;
  } catch (error) {
    if (runtime.signal.aborted) throw error;
    return false;
  } finally {
    rowHost.retire();
    arena.close();
  }
}

/**
 * Partially evaluates reachable pure-constant subexpressions of `rootExprs` / `rootRels`
 * (matching PostgreSQL's `eval_const_expressions`), propagating short-circuited constants into
 * enclosing operators and raising any SQL constant-folding error before volatile calls or skipped
 * empty-build hash-join probes run.
 */
function runPureConstantValidation(
  rootExprs: readonly ScalarExpr[],
  rootRel: Rel | null,
  runtime: QueryRuntime,
  resolveCall: CallResolver,
): void {
  const scratchLimit = Math.max(4 * 1024 * 1024, runtime.request.governor.capBytes);
  let scratchBytes = 0;
  const charge: ByteCharge = {
    allocate: (n) => {
      if (scratchBytes + n > scratchLimit) return false;
      scratchBytes += n;
      return true;
    },
    free: (n) => {
      scratchBytes = Math.max(0, scratchBytes - n);
    },
  };
  const arena = new OutputArena(charge, 1);
  const rowHost = ensureRowExpressionHost(arena, { signal: runtime.signal });
  const ctx: CompileContext = {
    arena,
    params: runtime.params,
    input: [],
    resolveCall,
  };

  type LitExpr = Extract<ScalarExpr, { op: "literal" }>;
  const readLit = (lit: LitExpr): { isNull: boolean; boolValue: boolean | null } => {
    const [flat, idx] = slotOf(lit.value, 0);
    if (!isValidSlot(flat, idx)) return { isNull: true, boolValue: null };
    if (flat.data.layout === "bool") {
      return { isNull: false, boolValue: flat.data.values[idx] !== 0 };
    }
    return { isNull: false, boolValue: null };
  };

  const evalNode = (expr: ScalarExpr): LitExpr | null => {
    const vec = compileExpr(expr, ctx).evaluate(EMPTY_CONST_BATCH, null);
    if (vec.form === "constant") {
      return { op: "literal", value: vec.value, type: expr.type };
    }
    if (vec.form === "flat") {
      return { op: "literal", value: vec, type: expr.type };
    }
    return null;
  };

  const visitedInitRels = new Set<Rel>();
  const foldExpr = (expr: ScalarExpr, owner: QueryRuntime): LitExpr | null => {
    switch (expr.op) {
      case "literal":
        return expr;
      case "column":
        return null;
      case "param": {
        const entry = owner.initPlanRelEntry(expr.slot);
        if (entry !== undefined && !visitedInitRels.has(entry.rel)) {
          visitedInitRels.add(entry.rel);
          walkRel(entry.rel, entry.owner, null);
        }
        return null;
      }
      case "and":
      case "or": {
        const stopOn = expr.op === "or";
        let allConst = true;
        let sawNull = false;
        for (const arg of expr.args) {
          const folded = foldExpr(arg, owner);
          if (folded !== null) {
            const info = readLit(folded);
            if (info.boolValue === stopOn) return boolConstExpr(stopOn);
            if (info.isNull) sawNull = true;
          } else {
            allConst = false;
          }
        }
        return allConst ? boolConstExpr(sawNull ? null : !stopOn) : null;
      }
      case "case": {
        let sawUnknownWhen = false;
        for (const branch of expr.branches) {
          const w = foldExpr(branch.when, owner);
          if (w !== null) {
            const info = readLit(w);
            if (info.isNull || info.boolValue === false) continue;
            if (info.boolValue === true) {
              const t = foldExpr(branch.then, owner);
              return !sawUnknownWhen ? t : null;
            }
          }
          foldExpr(branch.then, owner);
          sawUnknownWhen = true;
        }
        if (expr.otherwise !== null) {
          const o = foldExpr(expr.otherwise, owner);
          return !sawUnknownWhen ? o : null;
        }
        return !sawUnknownWhen
          ? { op: "literal", value: nullParameter(expr.type), type: expr.type }
          : null;
      }
      case "call": {
        if (expr.fn === "coalesce") {
          let sawUnknown = false;
          for (const arg of expr.args) {
            const folded = foldExpr(arg, owner);
            if (folded !== null) {
              if (!readLit(folded).isNull) {
                return !sawUnknown ? folded : null;
              }
            } else {
              sawUnknown = true;
            }
          }
          return !sawUnknown
            ? { op: "literal", value: nullParameter(expr.type), type: expr.type }
            : null;
        }
        const foldedArgs: LitExpr[] = [];
        let allConst = !VOLATILE_OR_SEQUENCE_FUNCTIONS.has(expr.fn);
        for (const arg of expr.args) {
          const f = foldExpr(arg, owner);
          if (f !== null) foldedArgs.push(f);
          else allConst = false;
        }
        return allConst ? evalNode({ ...expr, args: foldedArgs }) : null;
      }
      case "cast": {
        const inner = foldExpr(expr.input, owner);
        return inner !== null ? evalNode({ ...expr, input: inner }) : null;
      }
      case "not":
      case "isNull": {
        const inner = foldExpr(expr.arg, owner);
        return inner !== null ? evalNode({ ...expr, arg: inner }) : null;
      }
      case "compare":
      case "distinctFrom": {
        const l = foldExpr(expr.left, owner);
        const r = foldExpr(expr.right, owner);
        return l !== null && r !== null ? evalNode({ ...expr, left: l, right: r }) : null;
      }
      case "like": {
        const a = foldExpr(expr.arg, owner);
        const p = foldExpr(expr.pattern, owner);
        return a !== null && p !== null ? evalNode({ ...expr, arg: a, pattern: p }) : null;
      }
      case "inList": {
        const a = foldExpr(expr.arg, owner);
        const foldedList: LitExpr[] = [];
        let allConst = a !== null;
        for (const item of expr.list) {
          const f = foldExpr(item, owner);
          if (f !== null) foldedList.push(f);
          else allConst = false;
        }
        return allConst && a !== null ? evalNode({ ...expr, arg: a, list: foldedList }) : null;
      }
    }
  };

  const isExistsMarkRight = (node: Extract<Rel, { op: "join" }>): boolean => {
    if (node.kind !== "mark" || node.residual !== null) return false;
    if (node.right.op !== "project" || node.right.exprs.length !== 1) return false;
    const only = node.right.exprs[0];
    return only?.op === "literal";
  };

  const isHiddenSortTrimProject = (node: Extract<Rel, { op: "project" }>): boolean =>
    node.input.op === "sort" &&
    (node.hiddenTrim === true ||
      (node.exprs.length < node.input.output.length &&
        node.exprs.every((e, i) => e.op === "column" && e.index === i) &&
        node.input.output
          .slice(node.exprs.length)
          .every((col) => col.name.startsWith("\0order ") || col.name.startsWith("\0sort "))));

  /**
   * Mirrors PostgreSQL `simplify_EXISTS_query` eligibility: a direct EXISTS block with HAVING,
   * aggregates, window functions, set operations, OFFSET, or LIMIT 0 cannot discard its target
   * list or ORDER BY expressions.
   */
  const directExistsPreventsSimplify = (root: Rel): boolean => {
    let cur: Rel = root;
    let crossedTargetProject = false;
    for (;;) {
      switch (cur.op) {
        case "limit":
        case "sort":
          if (crossedTargetProject) return false;
          if (
            cur.offset !== null ||
            (cur.limit !== null && cur.limit.kind === "const" && cur.limit.value === 0)
          ) {
            return true;
          }
          cur = cur.input;
          continue;
        case "project":
          if (!crossedTargetProject && isHiddenSortTrimProject(cur)) {
            cur = cur.input;
            continue;
          }
          if (crossedTargetProject) return false;
          crossedTargetProject = true;
          cur = cur.input;
          continue;
        case "filter":
          if (crossedTargetProject && cur.input.op === "aggregate") return true;
          return false;
        case "aggregate":
          return cur.aggregates.length > 0;
        case "window":
          return true;
        case "setOp":
          return !crossedTargetProject;
        case "distinct":
          if (crossedTargetProject) return false;
          cur = cur.input;
          continue;
        default:
          return false;
      }
    }
  };

  const walkRel = (
    node: Rel,
    owner: QueryRuntime,
    usedCols: ReadonlySet<number> | null = null,
    inExists = false,
  ): void => {
    switch (node.op) {
      case "scan":
        if (node.filter !== null) foldExpr(node.filter, owner);
        return;
      case "keyLookup":
        for (const tuple of node.keys) {
          for (const k of tuple) foldExpr(k, owner);
        }
        if (node.arrayKeys !== undefined) foldExpr(node.arrayKeys, owner);
        if (node.fallbackRange !== undefined) {
          for (const k of node.fallbackRange.lower?.keys ?? []) foldExpr(k, owner);
          for (const k of node.fallbackRange.upper?.keys ?? []) foldExpr(k, owner);
        }
        return;
      case "indexRange":
        if (node.lower !== null) {
          for (const k of node.lower.keys) foldExpr(k, owner);
        }
        if (node.upper !== null) {
          for (const k of node.upper.keys) foldExpr(k, owner);
        }
        return;
      case "filter": {
        foldExpr(node.predicate, owner);
        if (usedCols === null) {
          walkRel(node.input, owner, null, inExists);
        } else {
          const childUsed = new Set(usedCols);
          collectExprColumns(node.predicate, childUsed);
          walkRel(node.input, owner, childUsed, inExists);
        }
        return;
      }
      case "project": {
        const childUsed = new Set<number>();
        for (let i = 0; i < node.exprs.length; i++) {
          if (usedCols !== null && !usedCols.has(i)) continue;
          const expr = at(node.exprs, i);
          foldExpr(expr, owner);
          collectExprColumns(expr, childUsed);
        }
        // Only keep `inExists` across a synthetic hidden-sort-column trimmer wrapping this block's
        // own `sort` (emitted by engine/query.ts `mint("order", ...)` or lower/query.ts `hiddenTrim`),
        // or a column-passthrough projection wrapping this block's own DISTINCT / GROUP BY.
        // A regular `project` above `sort` belongs to an outer SELECT over a nested derived table.
        const nextInExists =
          inExists &&
          (isHiddenSortTrimProject(node) ||
            ((node.input.op === "aggregate" || node.input.op === "distinct") &&
              node.exprs.every((e) => e.op === "column")));
        walkRel(node.input, owner, childUsed, nextInExists);
        return;
      }
      case "values":
        for (const row of node.rows) {
          for (let i = 0; i < row.length; i++) {
            if (usedCols !== null && !usedCols.has(i)) continue;
            foldExpr(at(row, i), owner);
          }
        }
        return;
      case "join":
        for (const k of node.leftKeys) foldExpr(k, owner);
        for (const k of node.rightKeys) foldExpr(k, owner);
        if (node.filter !== undefined && node.filter !== null) foldExpr(node.filter, owner);
        if (node.residual !== null) foldExpr(node.residual, owner);
        walkRel(node.left, owner, null, false);
        if (isExistsMarkRight(node) && node.right.op === "project") {
          // Skip the synthetic `[literal(true)]` mark-probe wrapper so `inExists` starts at the
          // EXISTS subquery itself when PostgreSQL's `simplify_EXISTS_query` is eligible.
          const simplify = !directExistsPreventsSimplify(node.right.input);
          walkRel(node.right.input, owner, simplify ? new Set<number>() : null, simplify);
        } else {
          walkRel(node.right, owner, null, false);
        }
        return;
      case "aggregate":
        if (inExists && usedCols !== null && usedCols.size === 0 && node.aggregates.length === 0) {
          walkRel(node.input, owner, usedCols, true);
          return;
        }
        for (const agg of node.aggregates) {
          for (const a of agg.args) foldExpr(a, owner);
          if (agg.filter !== null) foldExpr(agg.filter, owner);
          for (const s of agg.orderBy) foldExpr(s.expr, owner);
        }
        walkRel(node.input, owner, null, false);
        return;
      case "sort": {
        if (
          inExists &&
          (node.offset !== null ||
            (node.limit !== null && node.limit.kind === "const" && node.limit.value === 0))
        ) {
          for (const k of node.keys) foldExpr(k.expr, owner);
          walkRel(node.input, owner, null, false);
          return;
        }
        if (inExists && usedCols !== null && usedCols.size === 0) {
          walkRel(node.input, owner, usedCols, true);
          return;
        }
        for (const k of node.keys) foldExpr(k.expr, owner);
        if (usedCols === null) {
          walkRel(node.input, owner, null, false);
        } else {
          const childUsed = new Set(usedCols);
          for (const k of node.keys) collectExprColumns(k.expr, childUsed);
          walkRel(node.input, owner, childUsed, false);
        }
        return;
      }
      case "window":
        for (const k of node.orderBy) foldExpr(k.expr, owner);
        for (const w of node.functions) {
          for (const a of w.args) foldExpr(a, owner);
          if (w.frame !== null) {
            if (w.frame.start.offset !== null) foldExpr(w.frame.start.offset, owner);
            if (w.frame.end.offset !== null) foldExpr(w.frame.end.offset, owner);
          }
        }
        walkRel(node.input, owner, null, false);
        return;
      case "apply": {
        for (const b of node.bindings) foldExpr(b.expr, owner);
        if (node.quantified !== null) foldExpr(node.quantified.test, owner);
        walkRel(node.outer, owner, null, false);
        const simplifyApplyExists =
          node.mode === "exists" && !directExistsPreventsSimplify(node.inner);
        walkRel(
          node.inner,
          owner,
          simplifyApplyExists ? new Set<number>() : null,
          simplifyApplyExists,
        );
        return;
      }
      case "recursive":
        walkRel(node.base, owner, null, false);
        walkRel(node.step, owner, null, false);
        return;
      case "modify":
        walkRel(node.input, owner, null, false);
        if (node.returning !== null) {
          for (const e of node.returning) foldExpr(e, owner);
        }
        if (node.onConflict !== null) {
          for (const a of node.onConflict.assignments) foldExpr(a.expr, owner);
          if (node.onConflict.where !== null) foldExpr(node.onConflict.where, owner);
        }
        if (node.merge !== undefined) {
          for (const entry of node.merge.actions) {
            if (entry.condition !== null) foldExpr(entry.condition, owner);
            if (entry.action.kind === "update" || entry.action.kind === "insert") {
              for (const v of entry.action.values) foldExpr(v, owner);
            }
          }
        }
        return;
      case "limit":
        if (
          inExists &&
          (node.offset !== null ||
            (node.limit !== null && node.limit.kind === "const" && node.limit.value === 0))
        ) {
          walkRel(node.input, owner, null, false);
          return;
        }
        walkRel(node.input, owner, usedCols, inExists);
        return;
      case "distinct":
        walkRel(
          node.input,
          owner,
          inExists && usedCols !== null && usedCols.size === 0 ? usedCols : null,
          inExists,
        );
        return;
      case "fts":
        for (const call of node.calls) foldExpr(call.query, owner);
        walkRel(node.input, owner, null, false);
        return;
      case "series":
      case "jsonRows":
      case "fetch":
        walkRel(node.input, owner, null, false);
        return;
      case "setOp": {
        const isUnionAll = node.kind === "union" && node.all;
        const childUsed = isUnionAll ? usedCols : null;
        for (const inp of node.inputs) walkRel(inp, owner, childUsed, isUnionAll && inExists);
        return;
      }
      default:
        return;
    }
  };

  try {
    for (const expr of rootExprs) foldExpr(expr, runtime);
    if (rootRel !== null) walkRel(rootRel, runtime);
  } catch (error) {
    if (error instanceof ExpressionMemoryError) {
      throw new ExecutionError(error.message, "MINNOW_MEMORY_EXCEEDED", "53200");
    }
    throw error;
  } finally {
    rowHost.retire();
    arena.close();
  }
}

function checkEmptyProbeConstants(
  rel: Extract<Rel, { op: "join" }>,
  runtime: QueryRuntime,
  resolveCall: CallResolver,
): void {
  const exprs: ScalarExpr[] = [];
  for (const k of rel.leftKeys) exprs.push(k);
  if (rel.filter !== undefined && rel.filter !== null) exprs.push(rel.filter);
  if (rel.residual !== null) exprs.push(rel.residual);
  runPureConstantValidation(exprs, rel.left, runtime, resolveCall);
}
