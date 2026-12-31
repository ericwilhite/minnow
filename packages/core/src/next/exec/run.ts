/** One query's admissions, resources and the executed/delivered lifecycle. */
import { sharedError } from "../errors.js";
import { followAbort, ownedController, ownedOrNone } from "../signals.js";
import type { PhysicalType } from "../types.js";
import type { NativeInputTargets } from "./native-target-guard.js";
import type { NativeParameterBinding } from "./native-parameters.js";
import { ModifySpool, stepSpoolRows, modifySpoolBytes, wideRowStepBytes } from "./modify-spool.js";
import { tracksTargets } from "./modify-target-set.js";
import { sourceValueBytes } from "./input-size-plan.js";
import type { Operator, Transfer } from "./pipeline.js";
import { ColumnStore } from "./column-store.js";
import { sortRowView } from "./sort-row.js";
import { Charge, Pool } from "./spill-pool.js";
import { deterministicAdmissionError, MemoryAdmissionError } from "../memory-values.js";
import { allocatableFree, ensurePoolRoom } from "./row-expr-host.js";
import { isValidSlot } from "./kernels/vectors.js";
import type { Batch, FlatVector } from "../vector/vector.js";
import type { MaybePromise } from "../access/key-index.js";
import {
  RECIPE_INSTALL_BYTES,
  RECIPE_RUNTIME_BYTES,
  SnapshotReleasedError,
  wholeRecipeBytes,
} from "../access/snapshot.js";
import { sizingSettled, trackSizing } from "../page/read-bounds.js";
import { checkRetries, macrotaskEpoch } from "../memory/retry-guard.js";
import { QueryRoots, type RootColumns } from "../page/query-roots.js";
import { readTable } from "./read-table.js";
import type { ByteBudget } from "../access/space.js";
import type { Snapshot, TableSnapshot, TableReadRecipe } from "../access/snapshot.js";
import type { Bound, PhysicalPlan, Rel } from "../ir/ir.js";
import {
  BehindOwnWorkError,
  BesideOthersError,
  Governor,
  STORAGE_FULL_HOLDS,
  type CallerHoldings,
  type Grant,
  type LentHoldings,
  type Loan,
  type MemoryGovernor,
  type NativeGrantGroupOptions,
  type StatementHoldings,
} from "../memory/governor.js";
import { rowHooksFor, type RowTriggerHooks } from "./row-hooks.js";
import {
  baseGovernor,
  PreparationGovernor,
  PreparationWouldWait,
  preparationGovernor,
} from "./preparation.js";
import { TurnPool, type Turns } from "./turns.js";
import {
  CardinalityError,
  ExecutionError,
  ParameterBindError,
  PlanStaleError,
  QueryCancelledError,
  rowValueError,
} from "./errors.js";
import { WindowError } from "./window-frames.js";
import type {
  ExecuteRequest,
  Execution,
  ExecutionProfile,
  ExecutionState,
  ExecutionSummary,
  OperatorProfile,
} from "./executor.js";
import {
  integerParameter,
  nullParameter,
  parameterFootprint,
  prepareParameters,
  needsParameterSizing,
  PARAMETER_SIZING_BYTES,
  type ParameterBinding,
} from "./parameters.js";
import { RESULT_FRAME_TARGET_BYTES, RESULT_WINDOW_BYTES, ResultChannel } from "./result.js";
import type { ResultAllocator } from "./result-buffer.js";
import { ResultSink, resultFrameMetadataBytes, resultRowOverheadBytes } from "./result-sink.js";
import type { ParameterSlots, CallResolver } from "./kernels/compile.js";
import {
  releaseIdle,
  REQUIRED_STEP_LOAN_BYTES,
  ReservedGrant,
  returnIdleOnReclaim,
} from "./admission.js";
import type { CteRows } from "./cte-rows.js";
import type { PageRows } from "./page-attempt.js";
import { accountsOf, DeferredGrant, deferredResultAllocator } from "./deferred-grant.js";
import { ReadStep } from "./read-step.js";
import { admitWorkingSet } from "../memory/working-set.js";
import { DENY_ALL, MAX_BLOB_BYTES } from "../access/space.js";
import { refusedReadBytes } from "../page/read-ahead.js";
import { admitSpare } from "../page/columns-ahead.js";
import { StepLoans } from "../memory/step-loans.js";
import {
  aggregateLaneBytes,
  aggregateSharedBytes,
  type AggregateProgressLayout,
} from "./agg/parameter-copies.js";
import type { ReadBound } from "../page/read-bounds.js";

/** A set/join transition can retain an encoded key, its hash copy and a
 * doubling representative arena (or a replacement page). Admit that compound
 * working set up front; joins also retain the probe page while looking up its
 * key against that representative/table. Callers still preflight one loan,
 * never grow a live loan.
 * This does not change the global reserve or the capacity of unrelated operators. */
function progressCopies(rel: OperatorIdentity): number {
  return rel.op === "join" ? 5 : rel.op === "setOp" || rel.op === "jsonRows" ? 4 : 1;
}

/** Operators that borrow the memory of one row that does not fit their buffers. */
const STEP_OPERATORS = ["sort", "aggregate", "join", "window", "setOp", "modify", "jsonRows"];

/** One grant of an admission. */
type AdmissionPart = NativeGrantGroupOptions["grants"][number];
/** Bytes of values that an aggregate's input expressions make, beyond the sources' own. */
export interface ExpressionEnvelope {
  readonly bytes: number;
  /** Copies of a repeated group key in one row: of a parameter's value, and of a source's. */
  readonly multiplicity: number;
  readonly sourceMultiplicity: number;
}
/** The rows that can reach one operator: those of the sources and aggregates under it. */
export interface OperatorInputs {
  /** The largest `ReadBound.progress` under it. */
  readonly progress: number;
  /** Null without an aggregate in or under it. */
  readonly expressions: ExpressionEnvelope | null;
  /** The step of a row that a projection under it widened (exec/expansion.ts), else 0. */
  readonly expanded: number;
  /** Every value in them is one a source stores, so `progress` bounds it. */
  readonly stored: boolean;
}

/** The rows that the producer a phase restores hands to the operators over it. */
export interface RestoredRows {
  /** The producer and every operator over it. */
  readonly over: ReadonlySet<number>;
  /** The envelope (`ReadBound.progress`) of the widest row it measured; null when it can not tell. */
  readonly progress: number | null;
  /** The step of the widest row that an operator over it saved. */
  readonly saved: number;
  /** The step of the widest row that any projection of the plan makes. */
  readonly expanded: number;
}

/** The least step of a join with compact buffers: a page it reads back and the pairs it makes. */
const COMPACT_JOIN_STEP_BYTES = 256 * 1024;
/**
 * What such a join holds beside the copies of one wide row: the page the row is read from, and the
 * row's table and pairs. The full buffers have the room for it.
 */
const COMPACT_JOIN_FIXED_BYTES = 128 * 1024;

interface Reservation {
  readonly rel: OperatorIdentity;
  readonly minimum: number;
  readonly loanSlot?: number;
  /** Parameter-dependent extra fixed bytes (e.g. constant/param `array_any` lookup caches),
   * evaluated once parameter sizing has measured every slot under the governor. */
  readonly paramExtra?: (slotBytes: readonly number[]) => number;
}

type Mutable<T> = { -readonly [K in keyof T]: T[K] };

/** What a view keeps from release while its statement waits, by identity (`StatementHoldings`):
 * a view without a pin set (a test double) keeps no engine pin. */
function pinsOf(view: Snapshot | undefined): Pick<StatementHoldings, "pins"> {
  if (view?.pinSet === undefined) return {};
  return { pins: view.pinSet.bind(view) };
}

/** A modification's input row, composed column by column (exec/plan.ts): the bytes of every
 * column a rule sizes, and whether any column has none. `source` is a table column's bound. */
export type ModifyRowBound = (
  slots: readonly number[],
  largest: number,
  source: (id: number) => number | null,
) => { readonly known: number; readonly unknown: boolean };
export type MutableOperatorProfile = Mutable<OperatorProfile>;
/** Identity for physical helper operators as well as lowered relational nodes. */
export type OperatorIdentity = Pick<Rel, "id" | "op"> & {
  /** Private helper grants retain unique labels, but statistics belong to an IR operator. */
  readonly profileAs?: Pick<Rel, "id" | "op">;
};
/** A native input sink shares the producer protocol without client result encoding. */
export interface ProgramSink extends Operator {
  suspendBudget(): Promise<void>;
  resumeBudget(): void;
}
export type Program = ((runtime: QueryRuntime, sink: ProgramSink) => MaybePromise<void>) & {
  readonly atomic?: boolean;
};

export interface InitPlanSlot {
  readonly vector: FlatVector;
  readonly bytes: number;
  /** The rows of an attempt at a page (exec/page-attempt.ts), when they are kept. */
  readonly rows?: PageRows;
  /** The rows of a CTE computed once (exec/cte-rows.ts). */
  readonly cte?: CteRows;
}

interface ResourcePhase {
  readonly parent: ResourcePhase | null;
  readonly jobs: Array<() => MaybePromise<void>>;
  readonly aborters: Array<(reason: unknown) => void>;
}
const handoffReason = sharedError(() => new Error("Producer retired at aggregation phase handoff"));

/** Shared never-aborted signal for synchronous requests that do not allocate a per-request AbortController. */
export const NEVER_ABORTED_SIGNAL: AbortSignal = ownedController().signal;

const planColumnTypes = new WeakMap<PhysicalPlan, readonly PhysicalType[]>();
function columnTypesOf(plan: PhysicalPlan): readonly PhysicalType[] {
  let types = planColumnTypes.get(plan);
  if (types === undefined) {
    types = plan.columns.map((c) => c.type);
    planColumnTypes.set(plan, types);
  }
  return types;
}

/** Whether a modification input tree contains only pure batch `input` or single-row `values`
 * sources and projections (no table/index/CTE scans, joins, subqueries, or stateful breakers).
 * Multi-row `values` emits one row per batch, so it keeps `ModifySpool` to batch rows before
 * writing into memtables. */
function isPureBatchModifyInput(rel: Rel): boolean {
  switch (rel.op) {
    case "input":
      return true;
    case "values":
      return rel.rows.length <= 1;
    case "project":
      return isPureBatchModifyInput(rel.input);
    default:
      return false;
  }
}

const NO_SAVINGS: ReadonlyMap<number, number> = new Map();

/** Per-execution only: never retained by an immutable prepared plan. */
export class QueryRuntime {
  /** Test-only hook invoked whenever an optional plan falls back to its smaller twin on refusal. */
  static onReservationFallback:
    ((kind: "reserve" | "restart" | "inner-reserve" | "inner-restart") => void) | null = null;
  nativeInputTargets: NativeInputTargets | null = null;
  /** Input is materialized before native writes; only this bounded spool survives producer retirement. */
  modification: {
    spool: ModifySpool;
    writer: Operator;
    returned?: ModifySpool;
    /** Source's terminal SQL value error follows the fully sealed successful prefix. */
    terminalError?: ExecutionError;
    retireInput?(): Promise<void>;
    close?(): Promise<void>;
  } | null = null;
  modifyOutput: ((writer: Operator) => Operator) | null = null;
  readonly counts = { inserted: 0, updated: 0, deleted: 0 };
  sequenceLsn = 0;
  #onSequenceLsn: ((lsn: number) => void) | null = null;
  onSequenceLsn(listener: (lsn: number) => void): void {
    this.#onSequenceLsn = listener;
    if (this.sequenceLsn > 0) listener(this.sequenceLsn);
  }
  recordSequenceLsn(lsn: number): void {
    if (lsn > this.sequenceLsn) {
      this.sequenceLsn = lsn;
      this.#onSequenceLsn?.(lsn);
    }
  }
  #phaseCapable = false;
  #handoff = false;
  #scope: ResourcePhase | null = null;
  enablePhases(): void {
    if (this.#scope !== null) throw new Error("Phase capability must precede graph construction");
    this.#phaseCapable = true;
  }
  isHandoff(reason: unknown): boolean {
    return reason === handoffReason();
  }
  get handingOff(): boolean {
    return this.#handoff;
  }
  beginHandoff(): void {
    this.#handoff = true;
  }
  resumePhase(): void {
    this.#handoff = false;
  }
  /** Nested recipes retire their own readers/operators before returning native credit.
   * The snapshot pin belongs to Execution and is deliberately outside these scopes. */
  resource<T>(
    body: () => MaybePromise<T>,
    release: () => MaybePromise<void>,
    scoped = this.#phaseCapable,
  ): MaybePromise<T> {
    const scope: ResourcePhase | null = scoped
      ? { parent: this.#scope, jobs: [], aborters: [] }
      : null;
    if (scope) this.#scope = scope;
    let failed = false,
      reason: unknown;
    const finish = (): MaybePromise<void> => {
      if (!scope) return release();
      if (this.#scope !== scope) throw new Error("Producer scopes overlapped");
      this.#scope = scope.parent;
      if (scope.aborters.length === 0 && scope.jobs.length === 0) return release();
      const errors: unknown[] = [];
      const aborters = scope.aborters.splice(0);
      for (const abort of aborters) {
        if (this.#aborters !== null) {
          const index = this.#aborters.indexOf(abort);
          if (index >= 0) this.#aborters.splice(index, 1);
        }
        if (failed || this.#handoff || this.#aborted)
          try {
            abort(this.#aborted ? this.#reason : failed ? reason : handoffReason());
          } catch (error) {
            errors.push(error);
          }
      }
      const jobs = scope.jobs.splice(0).reverse();
      const drain = (at: number): MaybePromise<void> => {
        for (let i = at; i < jobs.length; i++) {
          try {
            const work = jobs[i]?.();
            if (work instanceof Promise)
              return work
                .catch((error: unknown) => {
                  errors.push(error);
                })
                .then(() => drain(i + 1));
          } catch (error) {
            errors.push(error);
          }
        }
        scope.aborters.length = 0;
        const retired = release();
        const report = () => {
          // The body's own error is the statement's: what cleaning up after it met does not hide it.
          if (errors.length > 0 && (!failed || this.isHandoff(reason)))
            throw new AggregateError(errors, "Producer phase cleanup failed");
        };
        return retired instanceof Promise ? retired.then(report) : report();
      };
      return drain(0);
    };
    let result: MaybePromise<T>;
    try {
      result = body();
    } catch (error) {
      failed = true;
      reason = error;
      const done = finish();
      if (done instanceof Promise)
        return done.then(() => {
          throw error;
        });
      throw error;
    }
    if (result instanceof Promise)
      return result
        .catch((error: unknown) => {
          failed = true;
          reason = error;
          throw error;
        })
        .finally(finish);
    const done = finish();
    return done instanceof Promise ? done.then(() => result) : result;
  }

  #repeating = false;
  /**
   * One run of a recipe that runs again, such as a recursive term once per level. What it opened
   * closes at its end, and every share it takes from the reservation is a lease that returns
   * there (`ReservedGrant.lease`), so the next run needs no new admission.
   */
  repeat(body: () => MaybePromise<void>): MaybePromise<void> {
    const outer = this.#repeating;
    this.#repeating = true;
    return this.resource(
      body,
      () => {
        this.#repeating = outer;
      },
      true,
    );
  }

  resolveCall: CallResolver | undefined;
  readonly params: ParameterSlots = { slots: [] };
  readonly profiles = new Map<number, MutableOperatorProfile>();
  #operatorGrants: Map<number, Grant[]> | null = null;
  readonly #grants: Grant[] = [];
  /** The room for the rows its caller keeps, once admitted. */
  #resultRoom: Grant | null = null;
  #dispose: Array<() => MaybePromise<void>> | null = null;
  #aborters: Array<(reason: unknown) => void> | null = null;
  #aborted = false;
  #reason: unknown;
  #closed = false;
  #peak = 0;
  #pipelines = 0;
  #wait = 0;
  #reserved: Map<string, ReservedGrant> | null = null;
  #phaseParts: Map<ReservedGrant, Grant> | null = null;
  #bounds: Map<number, { readonly limit: number | null; readonly offset: number }> | null = null;
  #initPlanSlots: Map<number, InitPlanSlot> | null = null;
  #initPlanGrants: Grant[] | null = null;
  #initPlanCleanups: Array<() => MaybePromise<void>> | null = null;
  #pendingInitPlans: Map<number, () => Promise<void>> | null = null;
  #pendingInitSlotSet: Set<number> | null = null;
  #parentInitRuntime: QueryRuntime | null = null;
  #inheritedSlotMap: readonly number[] = [];
  #inheritedInitLocalSlots: readonly number[] = [];
  #ftsSlotSet: ReadonlySet<number> | null | undefined = undefined;
  #ownedParamSlots = false;
  #initPlanRels: Map<number, Rel> | null = null;
  #sharedInitPlanRels = false;
  #initPlanInFlight: Map<number, Promise<void>> | null = null;
  #afterReservationFired = false;
  #fastReserveReq: { readonly scratchBytes: number; readonly resultBytes: number } | null = null;
  #fastResultReserveBytes: number | null = null;
  #fastGrants: { readonly scratch: Grant; readonly result: Grant | null } | null = null;
  #fastResultGrant: Grant | null = null;
  get hasPendingInitPlans(): boolean {
    return (
      (this.#pendingInitSlotSet !== null && this.#pendingInitSlotSet.size > 0) ||
      (this.#parentInitRuntime?.hasPendingInitPlans ?? false)
    );
  }
  get hasParentPendingInitPlans(): boolean {
    return this.#parentInitRuntime?.hasPendingInitPlans ?? false;
  }
  isPendingInitPlan(slot: number): boolean {
    if (this.#pendingInitSlotSet?.has(slot) === true) return true;
    const parent = this.#parentInitRuntime;
    if (parent === null) return false;
    const parentSlot = this.#inheritedSlotMap[slot];
    return parentSlot !== undefined && parent.isPendingInitPlan(parentSlot);
  }
  #activeInitPlans = 0;
  enterInitPlan(): void {
    this.#activeInitPlans++;
  }
  leaveInitPlan(): void {
    if (this.#activeInitPlans > 0) this.#activeInitPlans--;
  }
  hasActiveInitPlans(): boolean {
    return this.#activeInitPlans > 0;
  }
  #writeParamSlot(slot: number, vector: FlatVector): void {
    if (this.params.slots.length > 0 || slot >= 0) {
      if (!this.#ownedParamSlots) {
        this.params.slots = [...this.params.slots];
        this.#ownedParamSlots = true;
      }
      (this.params.slots as FlatVector[])[slot] = vector;
    }
  }
  /** Sets a parameter a recipe made for itself, past the plan's own slots. */
  setLocalParameter(slot: number, vector: FlatVector): void {
    this.#writeParamSlot(slot, vector);
  }
  registerPendingInitPlan(slot: number, runner: () => Promise<void>, rel?: Rel): void {
    if (this.#initPlanSlots?.has(slot) === true) return;
    (this.#pendingInitPlans ??= new Map()).set(slot, runner);
    const pendingSet = (this.#pendingInitSlotSet ??= new Set());
    pendingSet.add(slot);
    if (rel !== undefined) {
      if (this.#sharedInitPlanRels) {
        this.#initPlanRels = new Map(this.#initPlanRels);
        this.#sharedInitPlanRels = false;
      }
      (this.#initPlanRels ??= new Map()).set(slot, rel);
    }
    this.params.pendingInitSlots = pendingSet;
  }
  /** The rows of the CTE at `slot`, computed on the first call. */
  cteRows(slot: number): MaybePromise<CteRows> {
    const kept = (): CteRows => {
      const rows = this.initPlanValue(slot)?.cte;
      if (rows === undefined) throw new TypeError("A CTE has no plan");
      return rows;
    };
    return this.initPlanValue(slot) === undefined ? this.resolveInitPlan(slot).then(kept) : kept();
  }
  /** An attempt at a page, or the plan of a CTE: `run` computes it once an operator asks for its
   * rows (`pageRows`, `cteRows`). */
  registerRowsPlan(slot: number, run: () => Promise<void>): void {
    if (this.#initPlanSlots?.has(slot) === true) return;
    (this.#pendingInitPlans ??= new Map()).set(slot, run);
  }
  /** The rows of page attempt `slot`, computed on the first call; null when they are not kept. */
  pageRows(slot: number): MaybePromise<PageRows | null> {
    const kept = (): PageRows | null => {
      const rows = this.initPlanValue(slot)?.rows;
      return rows?.kept === true ? rows : null;
    };
    if (this.initPlanValue(slot) !== undefined || !this.#hasPlanFor(slot)) return kept();
    return this.resolveInitPlan(slot).then(kept);
  }
  #hasPlanFor(slot: number): boolean {
    if (this.#pendingInitPlans?.has(slot) === true) return true;
    const parent = this.#parentInitRuntime,
      parentSlot = this.#inheritedSlotMap[slot];
    return parent !== null && parentSlot !== undefined && parent.#hasPlanFor(parentSlot);
  }
  initPlanRelEntry(slot: number): { readonly rel: Rel; readonly owner: QueryRuntime } | undefined {
    const local = this.#initPlanRels?.get(slot);
    if (local !== undefined) return { rel: local, owner: this };
    const parent = this.#parentInitRuntime;
    if (parent === null) return undefined;
    const parentSlot = this.#inheritedSlotMap[slot];
    return parentSlot === undefined ? undefined : parent.initPlanRelEntry(parentSlot);
  }
  initPlanValue(slot: number): InitPlanSlot | undefined {
    const local = this.#initPlanSlots?.get(slot);
    if (local !== undefined) return local;
    const parent = this.#parentInitRuntime;
    if (parent === null) return undefined;
    const parentSlot = this.#inheritedSlotMap[slot];
    return parentSlot === undefined ? undefined : parent.initPlanValue(parentSlot);
  }
  resolveInitPlan(slot: number): Promise<void> {
    if (this.#initPlanSlots?.has(slot) === true) {
      if (this.#pendingInitSlotSet?.has(slot) === true) {
        return Promise.reject(
          new Error(`InitPlan slot ${String(slot)} is still marked pending after resolution`),
        );
      }
      return Promise.resolve();
    }
    const existing = this.#initPlanInFlight?.get(slot);
    if (existing !== undefined) return existing;
    const runner = this.#pendingInitPlans?.get(slot);
    if (runner === undefined) {
      const parent = this.#parentInitRuntime;
      const parentSlot = this.#inheritedSlotMap[slot];
      if (parent !== null && parentSlot !== undefined) {
        return parent.resolveInitPlan(parentSlot).then(() => {
          this.#pendingInitSlotSet?.delete(slot);
          const resolved = parent.initPlanValue(parentSlot);
          if (resolved !== undefined) this.#writeParamSlot(slot, resolved.vector);
        });
      }
      return Promise.reject(new RangeError(`InitPlan slot ${String(slot)} is not registered`));
    }
    const work = this.#beside(slot, runner()).finally(() => {
      this.#initPlanInFlight?.delete(slot);
      if (this.#initPlanSlots?.has(slot) === true) {
        this.#pendingInitPlans?.delete(slot);
        this.#pendingInitSlotSet?.delete(slot);
      }
    });
    (this.#initPlanInFlight ??= new Map()).set(slot, work);
    return work;
  }
  /**
   * Whether this plan can start over: an inner plan refused memory beside it then fails with
   * `InnerPlanRefused`, and is computed before this plan takes memory of its own (`computeFirst`).
   */
  startsOver = false;
  /** Nothing needs this plan: it may end (`ScanRefused`) instead of taking a slow way. */
  optional = false;
  #beside(slot: number, work: Promise<void>): Promise<void> {
    return work.catch((error: unknown) => {
      if (!refusedMemory(error)) throw error;
      // Another inner plan waits for this one: it gives its memory back and has it computed first.
      if (this.hasActiveInitPlans()) throw new NestedInitPlanWouldWait(slot);
      throw this.startsOver ? new InnerPlanRefused(this, slot, error) : error;
    });
  }
  /** Done when the inner plans are known, before anything is sized or asked for (`computeFirst`). */
  beforeSizing: (() => Promise<void>) | null = null;
  /** Has the inner plans at `slots` computed while this plan holds nothing, then goes on with `next`. */
  computeFirst(slots: Iterable<number>, next?: () => Promise<void>): void {
    const first = [...slots];
    if (first.length === 0) return;
    this.beforeSizing = async () => {
      this.beforeSizing = null;
      this.startsOver = false;
      for (const slot of first) await this.resolveInitPlan(slot);
      this.startsOver = true;
      await next?.();
    };
  }
  setInitPlanValue(
    slot: number,
    value: InitPlanSlot,
    grant?: Grant,
    cleanup?: () => MaybePromise<void>,
  ): void {
    (this.#initPlanSlots ??= new Map()).set(slot, value);
    this.#pendingInitPlans?.delete(slot);
    this.#pendingInitSlotSet?.delete(slot);
    this.#writeParamSlot(slot, value.vector);
    if (grant !== undefined) {
      (this.#initPlanGrants ??= []).push(grant);
      for (const account of accountsOf(grant)) this.#grants.push(account);
    }
    if (cleanup !== undefined) (this.#initPlanCleanups ??= []).push(cleanup);
  }
  /** The grants of the inner plans' values. */
  get keptRows(): readonly Grant[] {
    return this.#initPlanGrants?.flatMap(accountsOf) ?? [];
  }
  #getFtsSlotSet(): ReadonlySet<number> | null {
    if (this.#ftsSlotSet === undefined) {
      const mappings = this.plan.ftsParameters;
      this.#ftsSlotSet =
        mappings !== undefined && mappings.length > 0 ? new Set(mappings.map((m) => m.slot)) : null;
    }
    return this.#ftsSlotSet;
  }
  inheritInitPlans(parent: QueryRuntime, referencedSlots: readonly number[] = []): void {
    this.#parentInitRuntime = parent;
    this.#inheritedSlotMap = referencedSlots;
    const ftsSlots = parent.#getFtsSlotSet();
    const initLocals: number[] = [];
    for (let localSlot = 0; localSlot < referencedSlots.length; localSlot++) {
      const parentSlot = referencedSlots[localSlot];
      if (parentSlot === undefined || parentSlot < parent.plan.placeholderCount) continue;
      if (parentSlot === parent.plan.clockSlot || ftsSlots?.has(parentSlot) === true) continue;
      initLocals.push(localSlot);
      if (parent.isPendingInitPlan(parentSlot)) {
        (this.#pendingInitSlotSet ??= new Set()).add(localSlot);
      }
    }
    this.#inheritedInitLocalSlots = initLocals;
    if (this.#pendingInitSlotSet !== null && this.#pendingInitSlotSet.size > 0) {
      this.params.pendingInitSlots = this.#pendingInitSlotSet;
    }
  }
  #allocateResult: ResultAllocator | null = null;
  resultAllocator(allocate: ResultAllocator): void {
    this.#allocateResult = allocate;
  }
  allocateResultOwned(bytes: number) {
    if (this.#allocateResult === null) throw new Error("Missing result allocation recipe");
    return this.#allocateResult(bytes);
  }
  #atomicResult: DeferredGrant | null = null;
  #leastResult = 0;
  #window = 0;
  #readBytes = 0;
  #progressBytes = 0;
  /** The least row envelope of a statement whose parameters are parsed as JSON documents. */
  #documentProgress = 0;
  #savedProgressBytes = 0;
  #savedSteps: ReadonlyMap<number, number> | null = null;
  #restored: RestoredRows | null = null;
  #operatorInputs: ReadonlyMap<number, OperatorInputs> | null = null;
  /**
   * The joins this execution runs with compact buffers (`HashJoinSpec.compact`). One that reads
   * stored values alone reserves the step that its widest row needs, instead of 1 MiB at least.
   */
  readonly compactJoins = new Set<number>();
  /** The joins that can have compact buffers, with what those save. */
  compactSavings: ReadonlyMap<number, number> = NO_SAVINGS;
  /** Every join in its least form: else the plan is over what admission can ever grant. */
  leastJoins = false;
  /** Chooses `leastJoins`. False when that changes nothing. */
  takeLeastJoins(): boolean {
    if (this.leastJoins) return false;
    this.leastJoins = [...this.compactSavings.keys()].some(
      (id) => !this.compactJoins.has(id) || !this.readsStoredValues(id),
    );
    return this.leastJoins;
  }
  /** Whether every value that reaches operator `id` is one a source stores. */
  readsStoredValues(id: number): boolean {
    return this.#operatorInputs?.get(id)?.stored === true;
  }
  #resultProgressOverride: number | null = null;
  #resultOwnedMinimum = false;
  #resultCopies = 1;
  #resultRowProgress: ((slots: readonly number[], largest: number) => number | null) | null = null;
  #modifyResultRow: ModifyRowBound | null = null;
  /** A modification's input row bound, which its spool's progress loan must cover. */
  modifyResultRow(bound: ModifyRowBound): void {
    this.#modifyResultRow = bound;
  }
  /** Complete emitted row, already including logical aliases; unrelated input is not output. */
  resultRowProgress(bound: (slots: readonly number[], largest: number) => number | null): void {
    this.#resultRowProgress = bound;
  }
  #growthSlack = 0;
  #requiredStepDepth = 0;
  #hasMemorySegmentScan = false;
  get hasMemorySegmentScan(): boolean {
    return this.#hasMemorySegmentScan;
  }
  setHasMemorySegmentScan(value: boolean): void {
    this.#hasMemorySegmentScan = value;
  }
  /** Bytes this runtime currently holds for unpublished memory segments that a flush can release. */
  get memoryScanHeldBytes(): number {
    let bytes = 0;
    let hasLiveMemoryScan = false;
    if (this.#readBounds !== null && this.#operatorGrants !== null) {
      const seen = new Set<Grant>();
      for (const [id, bound] of this.#readBounds) {
        if (bound.hasMemorySegment !== true) continue;
        const grants = this.#operatorGrants.get(id);
        if (grants === undefined) continue;
        for (const grant of grants) {
          for (const account of accountsOf(grant)) {
            if (seen.has(account)) continue;
            seen.add(account);
            if (account.held > 0) {
              bytes += account.held;
              hasLiveMemoryScan = true;
            }
          }
        }
      }
    }
    if (hasLiveMemoryScan && this.#readStep !== null) bytes += this.#readBytes;
    if (this.#recipeGrants !== null) for (const grant of this.#recipeGrants) bytes += grant.held;
    return bytes;
  }
  /** Smaller result minima return credit to shared admission. Keep speculative
   * operator growth at its previous target instead of spending that saving on
   * a larger failed projection/hash attempt. No credit is held here: other
   * executions can use it. Protected complete steps are unchanged; optional
   * allocation denial selects existing split/spill, never a typed refusal. */
  projectionAvailable(grant: Grant): number {
    return Math.max(0, grant.held - grant.allocated - grant.loaned) + this.#growthRoom();
  }
  /**
   * Reclaims room for a required single-row step whose denial would raise a typed 53200 refusal
   * (rather than selecting a split or spill). Speculative `#growthSlack` must never turn a fitting
   * required step into a typed refusal, so it is suspended via a re-entrant depth counter only
   * for active required reclaim calls.
   */
  async reclaimForRequiredStep(
    grant: Grant,
    bytes: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    if (grant.reclaimRoom === undefined) return false;
    this.#requiredStepDepth += 1;
    try {
      return await grant.reclaimRoom(bytes, signal, true);
    } finally {
      this.#requiredStepDepth -= 1;
    }
  }
  /**
   * Temporarily grows `ReservedGrant.extra` for a required single-row expression step (such as a
   * pushed scan filter) while suspending speculative `#growthSlack`, even when `grant.bounded`
   * caps ordinary scan decode buffers.
   */
  async growRequiredExtra(grant: Grant, bytes: number, signal?: AbortSignal): Promise<Loan | null> {
    if (!(grant instanceof ReservedGrant)) return null;
    this.#requiredStepDepth += 1;
    try {
      return await grant.growRequiredExtra(bytes, signal);
    } finally {
      this.#requiredStepDepth -= 1;
    }
  }
  /**
   * The last resort of a required single-row step: a loan from the governor's reserve for what
   * `grant` lacks of `bytes`, if it is small and can be lent at once. Null otherwise: the step is
   * refused.
   */
  async borrowForRequiredStep(
    grant: Grant,
    bytes: number,
    signal?: AbortSignal,
  ): Promise<Loan | null> {
    const missing = bytes - allocatableFree(grant);
    if (
      !(grant instanceof ReservedGrant) ||
      missing <= 0 ||
      missing > Math.min(REQUIRED_STEP_LOAN_BYTES, this.governor.reserveBytes) ||
      this.governor.usedBytes + missing > this.governor.capBytes
    )
      return null;
    return await grant.borrowRequired(missing, signal);
  }
  /**
   * Waits for what `grant` lacks of `bytes` for a required step of a write or of a query that runs
   * for one, as the write's row reads do: beside all that the statement keeps, and refused where
   * nothing could serve it. False then, and for a read outside a write, which starts over instead
   * (`owner/starting-over.ts`).
   */
  async waitForRequiredStep(grant: Grant, bytes: number): Promise<boolean> {
    if (writerOf(this.request) === null) return false;
    const { statement } = this.request;
    const account = accountOf(grant);
    if (allocatableFree(grant) >= bytes) return true;
    // What is free here would be asked back while this waits: it is given back now and waited for
    // with the rest.
    releaseIdle(account);
    const minimumBytes = bytes - allocatableFree(grant);
    const { label } = grant;
    const start = performance.now();
    let credit: Grant | undefined;
    try {
      [credit] = await this.governor.admitGroup({
        label,
        grants: [{ label, minimumBytes, spillable: false }],
        signal: this.signal,
        holdings: () => statement?.waitingHoldings?.() ?? this.heldWhileWaiting(),
      });
      // Moving the credit and closing its grant serve the queue, which asks for idle memory.
      account.keepForStep?.();
      return (
        credit !== undefined &&
        this.governor.transferCredit(credit, account, minimumBytes) &&
        allocatableFree(grant) >= bytes
      );
    } catch (error) {
      if (error instanceof MemoryAdmissionError) return false;
      throw error;
    } finally {
      credit?.close();
      this.#wait += performance.now() - start;
    }
  }
  /**
   * The capacity this query sizes its working set for: batch targets, operator minima and the
   * choice of spilling alternatives. The whole cap, except where the governor says less is
   * available to it (a native body query sees what its root can afford beside the writer's
   * protected floor). Only sizing: admission still waits for, and refuses above, the cap.
   */
  get sizingBytes(): number {
    const governor = this.request.governor;
    return Math.min(governor.capBytes, governor.sizingBytes ?? governor.capBytes);
  }
  /** The room its caller wants beside the plan (`ResultRoom`): nothing once it was granted. */
  get resultRoomWanted(): number {
    return this.#resultRoom === null ? (this.request.resultRoom?.bytes ?? 0) : 0;
  }
  /**
   * The most that admission can ever grant this plan: the cap less lifetime holdings, what its
   * statement keeps, and the room its caller wants.
   */
  servableBytes(): number {
    return (
      Math.min(
        this.sizingBytes,
        this.request.governor.servableNow?.(this.waitingHoldings(), true) ?? Infinity,
      ) - this.resultRoomWanted
    );
  }
  #countsResult: number | null | undefined;
  /** The node whose rows are the result's, which a sort still collects (`ResultRoom.expects`). */
  get countsResult(): number | null {
    if (this.#countsResult !== undefined) return this.#countsResult;
    let node = this.plan.root;
    while (node.op === "project") node = node.input;
    return (this.#countsResult =
      this.request.resultRoom?.expects !== undefined &&
      node.op === "sort" &&
      node.limit === null &&
      node.offset === null
        ? node.input.id
        : null);
  }
  /** The part of an admission that asks for that room beside the `plan` bytes; null for none. */
  #resultRoomPart(plan: number): AdmissionPart | null {
    const wanted = this.resultRoomWanted;
    if (wanted === 0) {
      this.#cutResultRoom(plan);
      return null;
    }
    const servable =
      this.request.governor.servableNow?.(this.waitingHoldings(), true) ??
      this.request.governor.capBytes;
    // Not to the last byte: what is held for good can still grow a little while it waits.
    const most = servable - plan - Math.ceil(servable / 64);
    return {
      label: `query#${String(this.request.queryId)}/result/room`,
      minimumBytes: Math.max(0, Math.min(wanted, most)),
      spillable: false,
    };
  }
  /** The caller has the room from here on. It stays held while this plan waits. */
  #grantResultRoom(room: Grant): void {
    this.#resultRoom = room;
    this.#meter(room);
    this.request.resultRoom?.granted(room);
  }
  /**
   * Gives back what the plan lacks of `bytes` that it asks for beside the room: a later phase can
   * need more than the first, which the room was cut to, and nothing else will make space for it.
   */
  #cutResultRoom(bytes: number): void {
    const room = this.#resultRoom;
    if (room === null) return;
    const unused = room.held - room.allocated,
      servable = this.request.governor.servableNow?.(this.waitingHoldings(), true) ?? Infinity,
      missing = bytes - servable;
    if (missing > 0 && unused > 0)
      room.release(Math.min(unused, missing + Math.ceil((servable + room.held) / 64)));
  }
  /** Its caller has nothing in the room, and this plan never gives it anything (`ResultRoom`). */
  closeResultRoom(): void {
    this.#resultRoom?.close();
  }
  #growthRoom(): number {
    return Math.max(
      0,
      this.governor.capBytes -
        this.governor.reserveBytes -
        this.governor.usedBytes +
        (this.governor.evictableCacheBytes ?? 0) -
        (this.#requiredStepDepth > 0 ? 0 : this.#growthSlack),
    );
  }
  #resultCopySourceProgress: number | null = null;
  resultCopySourceProgress(bytes: number): void {
    this.#resultCopySourceProgress = bytes;
  }
  #reservationFallback: Program | null = null;
  get reservationFallback(): Program | null {
    return this.#reservationFallback;
  }
  setReservationFallback(program: Program | null): void {
    this.#reservationFallback = program;
  }
  /** Clears per-recipe sizing state before switching to an alternative program. */
  resetSizing(): void {
    this.#readBounds = null;
    this.#nonRetainingReads = false;
    this.#readBytes = 0;
    this.#progressBytes = 0;
    this.#documentProgress = 0;
    this.#savedProgressBytes = 0;
    this.#savedSteps = null;
    this.#restored = null;
    this.#operatorInputs = null;
    this.compactJoins.clear();
    this.compactSavings = NO_SAVINGS;
    this.leastJoins = false;
    this.smallerBatches = 1;
    this.#expressions = null;
    this.#turns = null;
    this.#resultCopySourceProgress = null;
    this.#resultRowProgress = null;
    this.#resultProgressOverride = null;
    this.#resultOwnedMinimum = false;
    this.#modifyResultRow = null;
    this.#jsonDocumentSizing = null;
    this.#hasMemorySegmentScan = false;
    this.#stepOwners = null;
    this.#aggregateLanes = null;
    this.#operatorProgress = null;
    this.#sharedAggregateSteps = null;
    this.#parameterSlotBytes = undefined;
    this.#growthSlack = 0;
    this.fullBatches = false;
    this.#reservationFallback = null;
  }
  resultCopies(copies: number): void {
    if (!Number.isSafeInteger(copies) || copies < 1)
      throw new TypeError("Positive result multiplicity required");
    this.#resultCopies = copies;
  }
  /** Whether a pure batch/VALUES insert can stream directly into the table writer without ModifySpool. */
  #directBatchInsert(): boolean {
    const root = this.plan.root;
    if (
      root.op !== "modify" ||
      root.kind !== "insert" ||
      root.returning !== null ||
      root.onConflict !== null ||
      root.usesRules ||
      root.onRepeat === "first" ||
      this.plan.initPlans.length > 0 ||
      !isPureBatchModifyInput(root.input)
    )
      return false;
    const catalog = this.request.statement?.catalog;
    if (catalog !== undefined) {
      if (catalog.triggers.some((t) => t.tableId === root.tableId)) return false;
      const table = catalog.table(root.tableId);
      if (table?.foreignKeys.some((fk) => fk.parentTableId === root.tableId)) return false;
    }
    return true;
  }

  /** Whether the modification's input is spooled (`ModifySpool`) before it is written. */
  spoolsModifyInput(): boolean {
    return (
      this.modifyOutput !== null &&
      this.plan.root.op === "modify" &&
      this.plan.root.returning === null &&
      this.plan.root.kind !== "upsert" &&
      this.plan.root.kind !== "merge" &&
      this.plan.root.kind !== "truncate" &&
      !this.plan.root.usesRules &&
      !tracksTargets(this.plan.root) &&
      !this.#directBatchInsert()
    );
  }

  #spoolBytes(): number {
    return this.spoolsModifyInput() && this.plan.root.op === "modify"
      ? modifySpoolBytes(this.plan.root.input.output.length)
      : 0;
  }

  #resultWindow(): number {
    // A buffered producer cannot offer a frame before its delivery handoff. Keep only
    // bounded empty-sink metadata, rather than an unused full consumer byte window.
    return (
      this.#spoolBytes() +
      (this.#resultProgressOverride === 0 ? Math.min(this.#window, 4096) : this.#window)
    );
  }
  #tighterResultRow(inputs: number, largest: number, slots: readonly number[]): number | null {
    if (this.#resultProgressOverride !== null) return null;
    const row = this.#resultRowProgress?.(slots, largest) ?? null;
    // Refine an existing complete recipe; a looser output estimate must not raise
    // the minimum/peak of a fitting query. Opaque/expanding delivery stays unchanged.
    return row !== null &&
      Math.max(MAX_BLOB_BYTES, row) <= this.#fallbackResultStep(inputs, largest)
      ? row
      : null;
  }
  #resultStep(inputs: number, largestInput: number, slots: readonly number[] = []): number {
    const row = this.#tighterResultRow(inputs, largestInput, slots);
    return row === null
      ? this.#fallbackResultStep(inputs, largestInput)
      : Math.max(MAX_BLOB_BYTES, row);
  }
  /**
   * The atomic result lanes the reservation admits (`#reserveBound`): the window, and the
   * progress lane beside it. A spooling modification's progress lane also covers one whole
   * spooled row on its own (`ModifySpool` borrows each row's step from it), beyond whatever
   * the window already holds. RETURNING, an upsert, rules and first-match UPDATE … FROM /
   * DELETE … USING spool on the modification operator's own grant and lanes instead.
   */
  #resultLanes(
    inputs: number,
    largestInput: number,
    slots: readonly number[],
  ): { window: number; progress: number } {
    const step = this.#resultStep(inputs, largestInput, slots);
    const emittedRow = this.#tighterResultRow(inputs, largestInput, slots);
    const spool = this.#spoolBytes();
    const frameWindow =
      this.#resultProgressOverride === 0 ? Math.min(this.#window, 4096) : this.#window;
    // ModifySpool reserves `spool` from `ResultSink.grant` throughout delivery; owned JSON/concat
    // delivery (`allocateOwnedResult`) allocates beside it from the same grant.
    const window =
      spool +
      Math.max(
        frameWindow,
        this.#resultOwnedMinimum
          ? step + resultFrameMetadataBytes(this.plan.columns.length)
          : emittedRow === null
            ? 0
            : Math.max(MAX_BLOB_BYTES, emittedRow),
      );
    const root = this.plan.root;
    let rowStep = 0;
    if (root.op === "modify" && this.spoolsModifyInput()) {
      // A table column is bounded by its source read's value bound (every decoded cell); a
      // source without one, or a column no rule sizes, adds the source/parameter envelope the
      // lane had before. The bound is never dropped for the whole row.
      const row = this.#modifyResultRow?.(slots, largestInput, (id) => {
        const bound = this.#readBounds?.get(id);
        return bound === undefined ? null : sourceValueBytes(bound);
      }) ?? { known: 0, unknown: true };
      rowStep = wideRowStepBytes(row.known + (row.unknown ? step : 0), root.input.output.length);
    }
    return { window, progress: Math.max(0, step - window, rowStep) };
  }
  #fallbackResultStep(inputs: number, largestInput: number): number {
    // Multiply the source/owned-value envelope, not the one-MiB blob floor.
    // Hundreds of tiny aliases need their actual frame minimum, not hundreds of blob loans.
    return this.#resultProgressOverride === null
      ? this.#stepBytes(
          inputs,
          Math.max(
            largestInput,
            this.#operatorLiteralBytes > 0
              ? this.#operatorLiteralBytes + 4096 + 256 * this.plan.columns.length
              : 0,
          ),
          {
            read: this.#resultCopySourceProgress ?? this.#planRead(),
            saved: this.#savedProgressBytes,
            expressions: this.#expressions,
            copies: this.#resultCopies,
            // Payload bounds exclude the binding-only UTF16 slice. Delivery must
            // independently fund frame metadata, fixed arrays, arena overlap and
            // promotions, including each field's minimum 64-byte arena.
            fixedBytes:
              resultRowOverheadBytes(this.plan.columns.length) + 64 * this.plan.columns.length,
          },
        )
      : // A JSON checkpoint bounds its complete serialized row, including repeated aliases.
        // Only an input/source envelope needs the separate logical copy multiplier.
        this.#resultProgressOverride * (this.#resultOwnedMinimum ? 1 : this.#resultCopies);
  }
  /** A checkpoint producer emits no result until its delivery phase is admitted. */
  resultProgressEnvelope(bytes: number | null, owned = false): void {
    this.#resultProgressOverride = bytes;
    this.#resultOwnedMinimum = owned;
  }
  retainedProgressEnvelope(): number {
    if (this.#operatorProgress === null) return 0;
    let bytes = 0;
    for (const step of this.#operatorProgress.values()) bytes = Math.max(bytes, step);
    return bytes;
  }
  #readStep: ReadStep | null = null;
  #operatorProgress: Map<number, number> | null = null;
  #readBounds: Map<number, ReadBound> | null = null;
  #nonRetainingReads = false;
  #queryRoots: QueryRoots | undefined;
  #sharedRoots: QueryRoots | undefined;

  /** Query-local selected facts may borrow owner validation; no sizing lease survives admission. */
  metadataCaches(retain = true, sources?: readonly RootColumns[]): QueryRoots | undefined {
    if (!retain || this.#closed || this.signal.aborted) return undefined;
    if (this.#queryRoots !== undefined) return this.#queryRoots;
    if (sources === undefined) return undefined;
    const roots = QueryRoots.forReader(this.governor, sources, this.view.pages);
    this.#queryRoots = roots;
    // Global cleanup runs last, after phase readers, in-flight jobs and caller pins drain.
    (this.#dispose ??= []).unshift(() => {
      roots.close();
      this.#queryRoots = undefined;
    });
    return roots;
  }

  /** `least`: the room for rows that a plan with no operator of its own reserves too. */
  atomicResult(grant: DeferredGrant, window: number, least = 0): void {
    this.#atomicResult = grant;
    this.#leastResult = least;
    this.#window = Math.min(window, RESULT_FRAME_TARGET_BYTES);
  }
  get needsAtomicResult(): boolean {
    return this.#atomicResult !== null;
  }
  beginFastReservation(scratchBytes: number, resultBytes: number): void {
    this.#fastReserveReq = { scratchBytes, resultBytes };
  }
  beginFastResultReservation(resultBytes: number): void {
    this.#fastResultReserveBytes = resultBytes;
  }
  takeFastGrants(): { readonly scratch: Grant; readonly result: Grant | null } | null {
    const grants = this.#fastGrants;
    this.#fastGrants = null;
    return grants;
  }
  takeFastResultGrant(): Grant | null {
    const grant = this.#fastResultGrant;
    this.#fastResultGrant = null;
    return grant;
  }
  installFastResult(grant: Grant): void {
    if (this.#atomicResult === null) throw new TypeError("No deferred result grant");
    this.#atomicResult.install(grant, () => undefined);
    if (this.governor instanceof PreparationGovernor) this.governor.finish();
  }
  finishFastReservation(): void {
    if (this.governor instanceof PreparationGovernor) this.governor.finish();
  }
  /**
   * The read step and the row envelope of the plan. `inputs` narrows the envelope of each operator
   * it names to what reaches that operator; the others get the plan's.
   */
  readMinimum(
    bytes: number,
    progress: number,
    savedProgress = 0,
    inputs: ReadonlyMap<number, OperatorInputs> | null = null,
  ): void {
    this.#readBytes = bytes;
    this.#progressBytes = progress;
    this.#savedProgressBytes = savedProgress;
    this.#operatorInputs = inputs;
    this.#knownWidths.clear();
    this.#savedSteps = null;
    this.#restored = null;
  }
  /**
   * `readMinimum` for a phase, over the inputs the statement was sized with. Its operators read the
   * rows they already had room for, so each keeps its step. Only those that `restored` reaches can
   * need more: its widest row was an estimate then, and is measured now.
   */
  phaseMinimum(
    bytes: number,
    progress: number,
    savedProgress: number,
    restored: RestoredRows,
  ): void {
    this.#readBytes = bytes;
    this.#progressBytes = progress;
    this.#savedProgressBytes = savedProgress;
    this.#knownWidths.clear();
    this.#savedSteps = this.#operatorProgress;
    this.#restored = restored;
  }
  readPages(pages: Snapshot["pages"]): Snapshot["pages"] {
    return this.#readBytes === 0
      ? pages
      : (this.#readStep?.reader(pages, this.#nonRetainingReads) ?? pages);
  }
  /** Free memory for the pages this query's scans read ahead (`TableScanOptions.admitAhead`). */
  readonly admitAhead = (bytes: number, giveBack: () => void): Grant | null =>
    admitSpare(this.governor, `query#${String(this.request.queryId)}/read-ahead`, bytes, giveBack);
  readBoundary(): void {
    this.#readStep?.beforeDownstream();
  }
  #sourceRecipes: Map<number, TableReadRecipe> | null = null;
  /** The grants of live source recipes: the query holds them until it closes, across phases. */
  #recipeGrants: Set<Grant> | null = null;
  /** Sizing and execution must use the SAME retained source; never reopen after publication. */
  sourceView(): Pick<Snapshot, "table" | "pages" | "released"> {
    if (this.#sourceRecipes === null || this.#sourceRecipes.size === 0) return this.view;
    const view = this.view;
    const recipes = this.#sourceRecipes;
    return {
      pages: view.pages,
      get released() {
        return view.released;
      },
      table: (id, options) => recipes.get(id)?.table ?? view.table(id, options),
    };
  }
  /** The retained sources read ordinary batches: they were kept before memory was short. */
  fullBatches = false;
  /** Scans take batches this many times smaller than usual: the plan has no room for those. */
  smallerBatches = 1;
  /** What the parameters will take (`requiredBytes`). */
  #inputs: Omit<ParameterBinding, "bind"> | null = null;
  /** Exact row count of an explicitly retained source, never a pruning certificate. */
  residentSourceRows(tableId: number): number | null {
    return this.#sourceRecipes?.get(tableId)?.table.liveRowCount ?? null;
  }
  #storedRows: Map<number, number | null> | null = null;
  /**
   * The rows the table's segments hold, deleted ones included; null when it takes a read to know.
   * As the first caller found it: the sizing and the read of a scan take the same target, whatever
   * becomes cached between them.
   */
  storedRows(tableId: number): number | null {
    const kept = this.#storedRows?.get(tableId);
    if (kept !== undefined) return kept;
    const rows = this.#knownRows(tableId, (table) => table.storedRowCount ?? null);
    (this.#storedRows ??= new Map()).set(tableId, rows);
    return rows;
  }
  /** Exact live row count when available synchronously from a retained or cached table view. */
  knownSourceRows(tableId: number): number | null {
    return this.#knownRows(tableId, (table) => table.liveRowCount);
  }
  #knownRows(tableId: number, count: (table: TableSnapshot) => number | null): number | null {
    const retained = this.#sourceRecipes?.get(tableId)?.table;
    if (retained !== undefined) return count(retained);
    try {
      const table = this.view.table(tableId, { budget: DENY_ALL });
      if (table instanceof Promise) {
        void table.catch(() => undefined);
        return null;
      }
      return count(table);
    } catch {
      return null;
    }
  }
  /** Segment count of an explicitly retained source, or null if not retained. */
  residentSourceSegments(tableId: number): number | null {
    const table = this.#sourceRecipes?.get(tableId)?.table;
    return table === undefined ? null : (table.segmentCount ?? table.segments.length);
  }
  /** Binds an admitted source-recipe grant to this runtime, closing it on failure or absence. */
  #bindSourceRecipe(
    tableId: number,
    grant: Grant,
    open: () => TableReadRecipe | null | undefined,
  ): boolean {
    try {
      this.signal.throwIfAborted();
      if (this.#closed) throw new QueryCancelledError();
      const recipe = open();
      if (!recipe) {
        grant.close();
        return false;
      }
      this.#meter(grant, undefined);
      (this.#recipeGrants ??= new Set()).add(grant);
      (this.#sourceRecipes ??= new Map()).set(tableId, {
        table: recipe.table,
        close: () => {
          this.#recipeGrants?.delete(grant);
          try {
            recipe.close();
          } finally {
            grant.close();
          }
        },
      });
      return true;
    } catch (error) {
      grant.close();
      throw error;
    }
  }

  retryResidentSources(
    sources: ReadonlyArray<{ readonly tableId: number }>,
    wait = true,
  ): MaybePromise<boolean> {
    if (!wait && (!QueryRuntime.retainUpFront || this.plan.root.op === "modify")) return false;
    let changed = false;
    const remaining = sources.values();
    const install = (tableId: number, table: TableSnapshot): MaybePromise<void> => {
      this.signal.throwIfAborted();
      if (this.#closed) throw new QueryCancelledError();
      if (!table.prepareRead) return;
      const recipeBytes = table.residentRecipeBytes?.();
      if (!wait && recipeBytes === 0) return;
      if (this.plan.root.op !== "modify" && (table.segmentCount ?? table.segments.length) === 1) {
        const installed = this.#retainWhole(tableId, table, wait);
        if (installed instanceof Promise)
          return installed.then((done) => {
            if (done) changed = true;
          });
        if (installed) changed = true;
        return;
      }
      // Counted without building the table's full segment list uncharged.
      let memory = table.residentSegmentCount ?? -1;
      if (memory < 0) {
        memory = 0;
        for (const segment of table.segments)
          if (segment.kind === "memory" && segment.rowCount > 0) memory++;
      }
      if (!wait && memory === 0) return;
      // The recipe builds no segment wrappers of its own; the ones a read uses are the
      // view's, built lazily as it reads them.
      const bytes =
        recipeBytes !== undefined && recipeBytes > 0
          ? recipeBytes
          : 8192 + memory * (1024 + table.columns.length * 16);
      const options = {
        label: `query#${String(this.request.queryId)}/source-recipe`,
        minimumBytes: bytes,
        spillable: false,
      };
      const bind = (grant: Grant) => {
        if (this.#bindSourceRecipe(tableId, grant, () => table.prepareRead?.({ budget: grant })))
          changed = true;
      };
      const grant = this.governor.tryAdmit(options);
      if (grant !== null) {
        bind(grant);
        return;
      }
      if (!wait) return;
      return this.governor.admit({ ...options, signal: this.signal }).then(bind);
    };
    const next = (): MaybePromise<boolean> => {
      for (let item = remaining.next(); !item.done; item = remaining.next()) {
        this.signal.throwIfAborted();
        const { tableId } = item.value;
        if (this.#sourceRecipes?.has(tableId) === true) continue;
        const table = this.view.table(tableId, { budget: DENY_ALL });
        const work =
          table instanceof Promise
            ? table.then((loaded) => install(tableId, loaded))
            : install(tableId, table);
        if (work instanceof Promise) return work.then(next);
      }
      return changed;
    };
    return next();
  }

  /** Test seam: false disables up-front key-read chunk retention (the over-cap retry,
   * `retryResidentSources`, still retains) as the admission-property baseline. */
  static retainUpFront = true;

  /**
   * Retains a one-segment table whole (`prepareRead()` without options), charged what it keeps:
   * the recipe at the table's measured price (`TableSnapshot.wholeRecipeBytes`: the physical
   * columns' references, or a published memtable's replacement group), this runtime's
   * bookkeeping of it (`RECIPE_INSTALL_BYTES`), and for the runtime's first recipe its backing
   * stores (`RECIPE_RUNTIME_BYTES`). False when the table gives no recipe.
   *
   * `wait` (the over-cap retry): the recipe is the read's own need there, not bytes it could do
   * without, so when its grant is not there at once it is admitted through the preparation
   * facade, which waits (holding nothing, or refused at once with 53200 when it could never be
   * served beside what the statement keeps). Declining there would fall back to worst-case
   * publication sizing and fail immediately when waiting would succeed.
   */
  #retainWhole(tableId: number, table: TableSnapshot, wait = false): MaybePromise<boolean> {
    const options = {
      label: `query#${String(this.request.queryId)}/source-recipe`,
      // What the recipe keeps (the table's own price: physical columns, or a published
      // replacement), what this runtime keeps to hold it, and its first recipe's backing stores
      // (`RECIPE_RUNTIME_BYTES`).
      minimumBytes:
        (table.wholeRecipeBytes?.() ?? wholeRecipeBytes(table.columns.length)) +
        RECIPE_INSTALL_BYTES +
        ((this.#sourceRecipes?.size ?? 0) === 0 ? RECIPE_RUNTIME_BYTES : 0),
      spillable: false,
    };
    const bind = (grant: Grant): boolean =>
      this.#bindSourceRecipe(tableId, grant, () => table.prepareRead?.());
    // Up-front retention is opportunistic: its grant is taken only when it is there at once;
    // otherwise the read proceeds without waiting for it. The over-cap retry waits (`wait`).
    const grant = this.governor.tryAdmit(options);
    if (grant !== null) return bind(grant);
    return wait ? this.governor.admit({ ...options, signal: this.signal }).then(bind) : false;
  }

  /**
   * Retains, up front, the memtable chunk holding a key read's selected row (`locator`), so the
   * read reads that resident data even if the memtable publishes before it opens, and its sizing
   * funds no publication it will never read (write/memory-read.ts: a retained chunk has no resident
   * envelope). The same retained source serves sizing and execution (`sourceView`) and is released
   * at the phase change after the producer that read it, or at query end. Only the recipe's
   * control is charged here (the chunk stays charged to the write owner), and only when its grant
   * is there at once. False when the row is not in an unpublished memtable chunk, or the grant is
   * not free: the read then takes the path it takes without retention.
   */
  retainSourceRow(tableId: number, locator: number): MaybePromise<boolean> {
    if (!QueryRuntime.retainUpFront || this.#sourceRecipes?.has(tableId) === true) return false;
    const install = (table: TableSnapshot): MaybePromise<boolean> => {
      this.signal.throwIfAborted();
      if (this.#closed) throw new QueryCancelledError();
      if (!table.prepareRead) return false;
      // A stored group's locator, or a published key: nothing to retain, nothing admitted or
      // built; checked before the one-segment shortcut below so stored or published keys never
      // build segment wrappers or retain published chunks.
      const bytes = table.readRecipeBytes
        ? table.readRecipeBytes(locator)
        : 8192 + 1024 + table.columns.length * 16;
      if (bytes === null) return false;
      // One segment: prefer the cheaper whole-table recipe (`#retainWhole`, matching the over-cap
      // retry) so admission stays monotonic in the cap. When it cannot (a memtable of more than
      // one chunk), fall back to the point recipe below.
      const point = (): MaybePromise<boolean> => {
        const options = {
          label: `query#${String(this.request.queryId)}/source-recipe`,
          minimumBytes: bytes,
          spillable: false,
        };
        const bind = (grant: Grant): boolean =>
          this.#bindSourceRecipe(tableId, grant, () =>
            table.prepareRead?.({ budget: grant, locator }),
          );
        // Opportunistic, as the whole recipe (`#retainWhole`): at once, or main's path.
        const grant = this.governor.tryAdmit(options);
        return grant === null ? false : bind(grant);
      };
      if (this.plan.root.op !== "modify" && (table.segmentCount ?? table.segments.length) === 1) {
        const whole = this.#retainWhole(tableId, table);
        if (whole instanceof Promise) return whole.then((done) => done || point());
        if (whole) return true;
      }
      return point();
    };
    const table = this.view.table(tableId, { budget: DENY_ALL });
    return table instanceof Promise ? table.then(install) : install(table);
  }

  table(id: number, budget: ByteBudget): MaybePromise<TableSnapshot> {
    const caches = this.#nonRetainingReads
      ? undefined
      : (this.metadataCaches(true) ??
        (this.#sharedRoots ??= QueryRoots.forReader(this.governor, [], this.view.pages)));
    const wrap = (table: TableSnapshot) =>
      readTable(
        table,
        this.readPages(this.view.pages),
        budget,
        () => {
          this.signal.throwIfAborted();
          if (this.view.released) throw new SnapshotReleasedError();
        },
        caches,
      );
    const table = this.#sourceRecipes?.get(id)?.table ?? this.view.table(id, { budget });
    return table instanceof Promise ? table.then(wrap) : wrap(table);
  }

  /** What `heldTable` takes from its grant. */
  async heldTableBytes(id: number): Promise<number> {
    if (this.#sourceRecipes?.has(id) === true) return 0;
    const table = await this.view.table(id, { budget: DENY_ALL });
    return table.residentRecipeBytes?.() ?? 0;
  }

  /**
   * The table with its unpublished rows held in memory until `close`: a read of some of them then
   * needs no room for pages. Null when there are none, or this query holds them already.
   */
  async heldTable(id: number, grant: Grant): Promise<TableReadRecipe | null> {
    if (this.#sourceRecipes?.has(id) === true) return null;
    const table = await this.view.table(id, { budget: DENY_ALL });
    return table.prepareRead?.({ budget: grant }) ?? null;
  }

  sourceBounds(bounds: ReadonlyMap<number, ReadBound>): void {
    this.#readBounds = bounds.size === 0 ? null : new Map(bounds);
    this.#nonRetainingReads = bounds.size === 1 && bounds.values().next().value?.retain === false;
  }
  sourceBatchRows(id: number): number | undefined {
    return this.#readBounds?.get(id)?.batchRows;
  }
  sourceSpanRows(id: number): number | undefined {
    return this.#readBounds?.get(id)?.spanRows;
  }
  sourceRetains(id: number): boolean {
    return this.#readBounds?.get(id)?.retain !== false;
  }
  sourceWindow(id: number): number {
    return this.#readBounds?.get(id)?.windowBytes ?? 0;
  }
  sourceDomain(id: number) {
    return this.#readBounds?.get(id)?.domain;
  }
  sourceSafeFloatMask(id: number): number {
    return this.#readBounds?.get(id)?.safeFloatMask ?? 0;
  }
  #expressions: ExpressionEnvelope | null = null;
  #operatorLiteralBytes = 0;
  #operatorParameterColumns: Map<number, number> | null = null;
  #operatorCopies: Map<number, number> | null = null;
  operatorParameterColumns(id: number, columns: number, copies?: number): void {
    (this.#operatorParameterColumns ??= new Map()).set(id, columns);
    if (copies !== undefined) (this.#operatorCopies ??= new Map()).set(id, copies);
  }
  operatorLiteralProgress(bytes: number): void {
    this.#operatorLiteralBytes = bytes;
  }
  #aggregateLanes: Map<
    number,
    { kind: "hybrid" | "external" | "restore"; layout: AggregateProgressLayout }
  > | null = null;
  #parameterSlotBytes: readonly number[] | undefined;
  #sharedAggregateSteps: Set<number> | null = null;
  aggregateSharedStep(rel: OperatorIdentity): boolean {
    return this.#sharedAggregateSteps?.has(rel.id) === true;
  }
  /** Complete variable-output envelope of the plan's aggregates; other plans have none. */
  progressEnvelope(expressions: ExpressionEnvelope): void {
    this.#expressions = expressions;
  }
  #helperOnlyProgress: Set<number> | null = null;
  /** This parent allocates fixed shares; all of its borrowers are explicit helpers. */
  helperOnlyProgress(id: number): void {
    (this.#helperOnlyProgress ??= new Set()).add(id);
  }
  #groupKeyProgress:
    | ((
        id: number,
        loanSlot: number | undefined,
        slots: readonly number[],
        largest: number,
        minimum: number,
        ordinary: number,
      ) => number | { complete: number })
    | null = null;
  /** Only the native consumer's lane owns its decoded semantic grouping operands. */
  groupKeyProgress(
    bound: (
      id: number,
      loanSlot: number | undefined,
      slots: readonly number[],
      largest: number,
      minimum: number,
      ordinary: number,
    ) => number | { complete: number },
  ): void {
    this.#groupKeyProgress = bound;
  }
  #stepBytes(
    inputs: number,
    largestInput: number,
    of: {
      readonly read: number;
      readonly saved: number;
      readonly expressions: ExpressionEnvelope | null;
      readonly copies?: number;
      readonly savedCopies?: number;
      readonly fixedBytes?: number;
      readonly least?: number;
    },
  ): number {
    const { read, saved, expressions, copies = 1, savedCopies = copies, fixedBytes = 0 } = of;
    const { least = MAX_BLOB_BYTES } = of;
    // ReadBound.progress already covers a complete source prefix, not one cell.
    // Add newly materialized inline/literal/owned-parameter columns; multiply only
    // for repeated group-key positions, never again for the number of source columns.
    const current =
      expressions === null
        ? Math.max(read, largestInput)
        : read * expressions.sourceMultiplicity +
          expressions.bytes +
          4 * inputs * expressions.multiplicity;
    // Fixed frame construction costs are funded once per step, whichever payload
    // envelope (a retired producer's saved step or the current one) dominates.
    return Math.max(least, Math.max(savedCopies * saved, copies * current) + fixedBytes);
  }
  /** The plan's whole read envelope: what an operator of unknown inputs, and the result, can get. */
  #planRead(): number {
    return Math.max(this.#progressBytes, this.#documentProgress);
  }
  #operatorStepBytes(
    rel: OperatorIdentity,
    inputs: number,
    largestInput: number,
    slots: readonly number[] = [],
  ): number {
    const own =
      this.#operatorInputs?.get(rel.id) ?? this.#operatorInputs?.get(rel.profileAs?.id ?? -1);
    // A step that an earlier phase had is whole: nothing is added to it.
    const kept = this.#savedSteps?.get(rel.id) ?? 0,
      expanded = kept > 0 ? 0 : (own?.expanded ?? this.#savedProgressBytes);
    const restored = this.#restored?.over.has(rel.id) === true ? this.#restored : null;
    const step = (read: number, expressions: ExpressionEnvelope | null, saved: number): number =>
      this.#rowStepBytes(rel, inputs, largestInput, slots, {
        read: Math.max(read, this.#documentProgress),
        expressions,
        saved,
      });
    if (own === undefined)
      return Math.max(
        kept,
        step(this.#progressBytes, this.#expressions, Math.max(expanded, restored?.saved ?? 0)),
      );
    if (restored === null) return Math.max(kept, step(own.progress, own.expressions, expanded));
    // The widest row of the whole plan is the most any operator is sized for.
    const widest = step(
      this.#progressBytes,
      this.#expressions,
      Math.max(restored.saved, restored.expanded),
    );
    return restored.progress === null
      ? Math.max(kept, expanded, widest)
      : Math.max(
          kept,
          expanded,
          Math.min(
            widest,
            step(
              Math.max(own.progress, restored.progress),
              own.expressions,
              Math.max(own.expanded, restored.saved),
            ),
          ),
        );
  }
  /** The step of an operator over rows of `read`, or of `saved` where that is more. */
  #rowStepBytes(
    rel: OperatorIdentity,
    inputs: number,
    largestInput: number,
    slots: readonly number[],
    of: {
      readonly read: number;
      readonly expressions: ExpressionEnvelope | null;
      readonly saved: number;
    },
  ): number {
    const { read, expressions, saved } = of;
    const copies = this.#operatorCopies?.get(rel.id) ?? progressCopies(rel);
    const columns = this.#columnWidths(rel.id, slots, largestInput);
    const compact = this.compactJoins.has(rel.id);
    const fixedBytes = compact ? COMPACT_JOIN_FIXED_BYTES : 0;
    // The width of a value that the plan makes is not known: 1 MiB is room for most.
    const least =
      compact && (this.leastJoins || this.readsStoredValues(rel.id))
        ? COMPACT_JOIN_STEP_BYTES
        : MAX_BLOB_BYTES;
    if (columns !== null)
      return Math.ceil(
        Math.max(
          least,
          saved + fixedBytes,
          copies * (read / 4 + columns.row + columns.repeated) + fixedBytes,
        ),
      );
    if (copies === 1)
      return this.#stepBytes(inputs, largestInput, { read, saved, expressions, least, fixedBytes });
    // ReadBound.progress and the aggregate expression/parameter envelope already
    // cover FOUR copies. A raw parameter largestSlot does not. Normalize those
    // units before applying this operator's compound bound, and never multiply
    // a checkpoint's already complete restore/replay envelope again.
    const variableColumns = this.#operatorParameterColumns?.get(rel.id) ?? 1;
    return Math.ceil(
      Math.max(
        copies * variableColumns * this.#operatorLiteralBytes,
        this.#stepBytes(
          Math.max(inputs, (largestInput * variableColumns) / (expressions?.multiplicity ?? 1)),
          largestInput * variableColumns,
          {
            read: expressions === null ? read / 4 : read,
            saved,
            expressions,
            copies: expressions === null ? copies : copies / 4,
            savedCopies: 1,
            least,
            fixedBytes,
          },
        ),
      ),
    );
  }
  #columnProgress: Map<
    number,
    (slots: readonly number[], largest: number) => { row: number; repeated: number } | null
  > | null = null;
  /** The widths that each operator's columns were found to have since the last `readMinimum`. */
  readonly #knownWidths = new Map<
    number,
    {
      readonly slots: readonly number[];
      readonly largest: number;
      readonly widths: { row: number; repeated: number } | null;
    }
  >();
  #columnWidths(
    id: number,
    slots: readonly number[],
    largest: number,
  ): { row: number; repeated: number } | null {
    const measure = this.#columnProgress?.get(id);
    if (measure === undefined) return null;
    const known = this.#knownWidths.get(id);
    if (
      known?.largest === largest &&
      known.slots.length === slots.length &&
      known.slots.every((bytes, slot) => bytes === slots[slot])
    )
      return known.widths;
    const widths = measure(slots, largest);
    this.#knownWidths.set(id, { slots, largest, widths });
    return widths;
  }
  operatorColumnProgress(
    id: number,
    bound: (slots: readonly number[], largest: number) => { row: number; repeated: number } | null,
  ): void {
    this.#knownWidths.delete(id);
    (this.#columnProgress ??= new Map()).set(id, bound);
  }
  aggregateProgress(id: number, kind: string, layout: AggregateProgressLayout): void {
    if (kind === "hybrid" || kind === "external" || kind === "restore") {
      (this.#aggregateLanes ??= new Map()).set(id, { kind, layout });
      this.#helperOnlyProgress?.delete(id);
    } else {
      this.#aggregateLanes?.delete(id);
      if (kind === "hash" || kind === "domain") this.helperOnlyProgress(id);
    }
  }
  #laneBytes(
    rel: OperatorIdentity,
    slot: number | undefined,
    baseline: number,
    slots: readonly number[] | undefined = this.#parameterSlotBytes,
    largest = 0,
    minimum = 0,
  ): number {
    if (
      slot === undefined &&
      rel.op === "aggregate" &&
      this.#helperOnlyProgress?.has(rel.id) === true
    )
      return 0;
    const recipe = this.#aggregateLanes?.get(rel.id);
    const ordinary = recipe
      ? aggregateLaneBytes(recipe.layout, recipe.kind, slot, baseline, slots)
      : baseline;
    return scopedProgress(
      ordinary,
      this.#groupKeyProgress?.(rel.id, slot, slots ?? [], largest, minimum, baseline) ?? 0,
    );
  }
  #stepOwners: Set<number> | null = null;
  /** A streaming source may own progress without an extra nested helper loan. */
  operatorStepOwner(id: number): void {
    (this.#stepOwners ??= new Set()).add(id);
  }
  operatorStep(rel: OperatorIdentity): number {
    return this.#operatorProgress?.get(rel.id) ?? 0;
  }
  /** The scoped lane, including its complete provenance recipe, was funded atomically. */
  operatorLoanBytes(rel: OperatorIdentity, slot = 0): number {
    return this.#laneBytes(rel, slot, this.operatorStep(rel), this.#parameterSlotBytes);
  }

  #jsonDocumentSizing: {
    readonly slots: ReadonlyMap<number, number>;
    readonly paramSlots: ReadonlySet<number>;
    readonly literalBytes: number;
    readonly baseWidth: number;
    readonly progressColumns: number;
    readonly onWidth: (width: number) => void;
  } | null = null;
  jsonDocumentSizing(
    slots: ReadonlyMap<number, number>,
    paramSlots: ReadonlySet<number>,
    literalBytes: number,
    baseWidth: number,
    progressColumns: number,
    onWidth: (width: number) => void,
  ): void {
    this.#jsonDocumentSizing = {
      slots,
      paramSlots,
      literalBytes,
      baseWidth,
      progressColumns,
      onWidth,
    };
  }
  #jsonParameterWidth(
    slotBytes: readonly number[] | undefined,
    largestSlot: number,
  ): { readonly extraWidth: number; readonly width: number; readonly minProgress: number } {
    const sizing = this.#jsonDocumentSizing;
    if (sizing === null || sizing.paramSlots.size === 0)
      return { extraWidth: 0, width: 0, minProgress: 0 };
    let paramBytes = 0;
    if (slotBytes && slotBytes.length > 0) {
      // Max across document slots suffices for the initial workspace bound; multi-parameter
      // constructors that expand beyond one document grow by cutting into a larger phase.
      for (const slot of sizing.paramSlots) paramBytes = Math.max(paramBytes, slotBytes[slot] ?? 0);
    } else paramBytes = largestSlot;
    const width = Math.max(sizing.baseWidth, paramBytes + 1);
    const minProgress = 4 * Math.max(sizing.literalBytes, paramBytes) * sizing.progressColumns;
    return { extraWidth: Math.max(0, width - sizing.baseWidth), width, minProgress };
  }
  minimumBytes(
    entries: ReadonlyArray<{ rel: OperatorIdentity; minimum: number; loanSlots?: number }>,
    inputs = 0,
    largestInput = 0,
    slots: readonly number[] = [],
  ): number {
    const jsonSizing = this.#jsonDocumentSizing;
    const jsonParams =
      slots.length > 0 || largestInput > 0
        ? this.#jsonParameterWidth(slots, largestInput)
        : { extraWidth: 0, width: 0, minProgress: 0 };
    const extraFor = (id: number) =>
      jsonParams.extraWidth > 0 && jsonSizing !== null
        ? (jsonSizing.slots.get(id) ?? 0) * jsonParams.extraWidth
        : 0;
    if (this.#atomicResult === null)
      return (
        inputs + entries.reduce((sum, entry) => sum + entry.minimum + extraFor(entry.rel.id), 0)
      );
    const turns = this.#turns,
      byNode = turns === null ? null : new Float64Array(turns.size);
    let operators = 0;
    const count = (rel: OperatorIdentity, bytes: number) => {
      if (turns === null || byNode === null) operators += bytes;
      else byNode[turns.nodeOf(rel.id)] = (byNode[turns.nodeOf(rel.id)] ?? 0) + bytes;
    };
    const priorDocuments = this.#documentProgress;
    this.#documentProgress = Math.max(priorDocuments, jsonParams.minProgress);
    try {
      for (const entry of entries) {
        const minimum = entry.minimum + extraFor(entry.rel.id);
        count(entry.rel, minimum);
        const canBorrow =
          (entry.loanSlots ?? 0) > 0 ||
          this.#stepOwners?.has(entry.rel.id) === true ||
          STEP_OPERATORS.includes(entry.rel.op);
        if (!canBorrow) continue;
        const progress = this.#operatorStepBytes(entry.rel, inputs, largestInput, slots);
        const lanes = Array.from({ length: entry.loanSlots ?? 0 }, (_, slot) =>
          this.#laneBytes(entry.rel, slot, progress, slots, largestInput, minimum),
        );
        const recipe = this.#aggregateLanes?.get(entry.rel.id);
        const shared = recipe
          ? aggregateSharedBytes(recipe.layout, recipe.kind, slots, lanes)
          : null;
        count(
          entry.rel,
          this.#laneBytes(entry.rel, undefined, progress, slots, largestInput, minimum) +
            (shared ?? lanes.reduce((sum, bytes) => sum + bytes, 0)),
        );
      }
      if (turns !== null && byNode !== null) operators = turns.peak(byNode);
      let result = this.#leastResult;
      if (this.plan.root.op === "modify" && this.spoolsModifyInput()) {
        // The spooled row's step sits beside the window, not inside it: count both lanes as the
        // reservation admits them.
        const lanes = this.#resultLanes(inputs, largestInput, slots);
        result = lanes.window + lanes.progress;
      } else if (entries.length > 0 || this.plan.root.op === "modify")
        result = Math.max(
          this.#resultWindow(),
          this.#resultStep(inputs, largestInput, slots) +
            (this.#resultOwnedMinimum ? resultFrameMetadataBytes(this.plan.columns.length) : 0),
        );
      return inputs + operators + this.#readBytes + result;
    } finally {
      this.#documentProgress = priorDocuments;
    }
  }

  /** Reserve all operator and nested loan slots in the same atomic minimum. */
  reserve(
    pipelines: ReadonlyArray<{
      readonly rel: OperatorIdentity;
      readonly minimum: number;
      readonly loanSlots?: number;
      readonly paramExtra?: (slotBytes: readonly number[]) => number;
    }>,
  ): MaybePromise<void> {
    if (this.#fastResultReserveBytes !== null) {
      const resultBytes = this.#fastResultReserveBytes;
      this.#fastResultReserveBytes = null;
      return this.#reserveFastResult(resultBytes);
    }
    if (this.#fastReserveReq !== null) {
      const req = this.#fastReserveReq;
      this.#fastReserveReq = null;
      return this.#reserveFast(req.scratchBytes, req.resultBytes);
    }
    // Zero-byte loan owners must be admitted before holding fixed buffers: a late admission
    // could queue behind another pipeline waiting for those same fixed bytes.
    const entries: Reservation[] = pipelines.flatMap((entry) => [
      {
        rel: entry.rel,
        minimum: entry.minimum,
        ...(entry.paramExtra === undefined ? {} : { paramExtra: entry.paramExtra }),
      },
      ...Array.from({ length: entry.loanSlots ?? 0 }, (_, loanSlot) => ({
        rel: entry.rel,
        minimum: 0,
        loanSlot,
      })),
    ]);
    if (this.nativeParameters || !needsParameterSizing(this.plan, this.request.parameters))
      return this.#sizeAndReserve(entries);
    const label = `query#${String(this.request.queryId)}/parameter-sizing`;
    const admitted = admitWorkingSet(this.governor, {
      label,
      includesProgress: true,
      signal: this.signal,
      grants: [{ label, minimumBytes: PARAMETER_SIZING_BYTES, spillable: false }],
    });
    const adopt = (parts: readonly Grant[]) => {
      const grant = parts[0];
      if (!grant) throw new Error("parameter sizing did not receive its native minimum");
      return this.#adopt(grant, undefined);
    };
    const scratch = admitted instanceof Promise ? admitted.then(adopt) : adopt(admitted);
    return scratch instanceof Promise
      ? scratch.then((grant) => this.#sizeAndReserve(entries, grant))
      : this.#sizeAndReserve(entries, scratch);
  }

  #sizeAndReserve(entries: readonly Reservation[], scratch?: Grant): MaybePromise<void> {
    let binding: MaybePromise<ParameterBinding>;
    try {
      binding =
        this.nativeParameters ??
        prepareParameters(
          this.plan,
          this.request.parameters,
          this.signal,
          this.governor.capBytes,
          scratch,
        );
    } catch (error) {
      scratch?.close();
      throw error;
    }
    const next = (value: ParameterBinding) => {
      scratch?.close();
      return this.#reserveBound(entries, value);
    };
    return binding instanceof Promise
      ? binding.then(next, (error: unknown) => {
          scratch?.close();
          throw error;
        })
      : next(binding);
  }

  /** A binding's widths with the scalar subqueries' values this execution has already read. */
  #effectiveWidths(binding: Omit<ParameterBinding, "bind">): {
    readonly slotBytes: readonly number[] | undefined;
    readonly largest: number;
    readonly logical: number;
  } {
    let effectiveSlotBytes = binding.slotBytes;
    let effectiveLargest = binding.largestSlot;
    let effectiveLogical = binding.logicalBytes ?? binding.bytes;
    if (
      (this.#initPlanSlots !== null && this.#initPlanSlots.size > 0) ||
      (this.#parentInitRuntime !== null && this.#inheritedInitLocalSlots.length > 0)
    ) {
      const slots = effectiveSlotBytes
        ? [...effectiveSlotBytes]
        : Array.from({ length: this.plan.parameters.length }, () => 512);
      const applySlot = (slot: number, entry: InitPlanSlot) => {
        const prior = slots[slot] ?? 0;
        const next = Math.max(prior, entry.bytes);
        slots[slot] = next;
        effectiveLogical += next - prior;
        if (next > effectiveLargest) effectiveLargest = next;
      };
      let touched = false;
      if (this.#initPlanSlots !== null) {
        for (const [slot, entry] of this.#initPlanSlots) {
          touched = true;
          applySlot(slot, entry);
        }
      }
      if (this.#parentInitRuntime !== null) {
        for (const localSlot of this.#inheritedInitLocalSlots) {
          if (this.#initPlanSlots?.has(localSlot) === true) continue;
          const parentSlot = this.#inheritedSlotMap[localSlot];
          if (parentSlot === undefined) continue;
          const entry = this.#parentInitRuntime.initPlanValue(parentSlot);
          if (entry !== undefined) {
            touched = true;
            applySlot(localSlot, entry);
          }
        }
      }
      if (touched) effectiveSlotBytes = slots;
    }
    return {
      slotBytes: effectiveSlotBytes,
      largest: effectiveLargest,
      logical: effectiveLogical,
    };
  }
  /** `minimumBytes` with the bytes `binding` adds when the reservation installs it. */
  boundMinimumBytes(
    entries: Parameters<QueryRuntime["minimumBytes"]>[0],
    binding: Omit<ParameterBinding, "bind">,
  ): number {
    const widths = this.#effectiveWidths(binding);
    return this.minimumBytes(entries, widths.logical, widths.largest, widths.slotBytes);
  }

  /** What a reservation of `entries` will ask for, with the statement's parameters. */
  requiredBytes(entries: Parameters<QueryRuntime["minimumBytes"]>[0]): number {
    const inputs = (this.#inputs ??=
      this.nativeParameters ?? parameterFootprint(this.plan, this.request.parameters));
    return (
      this.boundMinimumBytes(entries, inputs) + inputs.bytes - (inputs.logicalBytes ?? inputs.bytes)
    );
  }

  #reserveBound(
    entries: readonly Reservation[],
    binding: ParameterBinding,
    idleCredit?: Grant,
  ): MaybePromise<void> {
    const widths = this.#effectiveWidths(binding);
    const effectiveSlotBytes = widths.slotBytes,
      effectiveLargest = widths.largest,
      effectiveLogical = widths.logical;
    this.#parameterSlotBytes = effectiveSlotBytes;
    const jsonSizing = this.#jsonDocumentSizing;
    const jsonParams = this.#jsonParameterWidth(effectiveSlotBytes, effectiveLargest);
    if (jsonSizing !== null && jsonSizing.paramSlots.size > 0) {
      jsonSizing.onWidth(jsonParams.width);
      this.#documentProgress = Math.max(this.#documentProgress, jsonParams.minProgress);
    }
    const atomic = this.#atomicResult !== null;
    const progress = (rel: OperatorIdentity) =>
      atomic
        ? this.#operatorStepBytes(rel, effectiveLogical, effectiveLargest, effectiveSlotBytes)
        : 0;
    // A helper slot explicitly declares bounded variable output, including project/filter
    // wrappers. Fund each native borrower together, also after a phase restore. A parent
    // that only splits fixed shares does not need another unused progress lane.
    const explicitLoans = new Set(
      entries.filter((entry) => entry.loanSlot !== undefined).map((entry) => entry.rel.id),
    );
    const canBorrow = (rel: OperatorIdentity) =>
      explicitLoans.has(rel.id) ||
      this.#stepOwners?.has(rel.id) === true ||
      STEP_OPERATORS.includes(rel.op);
    this.#operatorProgress = new Map(
      entries.filter(({ rel }) => canBorrow(rel)).map(({ rel }) => [rel.id, progress(rel)]),
    );
    const { window, progress: resultProgress } =
      atomic && (entries.length > 0 || this.plan.root.op === "modify")
        ? this.#resultLanes(effectiveLogical, effectiveLargest, effectiveSlotBytes ?? [])
        : { window: this.#leastResult, progress: 0 };
    const prefix = `query#${String(this.request.queryId)}`;
    const parts: AdmissionPart[] = [];
    const add = (label: string, minimumBytes: number, spillable = false) => {
      const index = parts.length;
      parts.push({ label: `${prefix}/${label}`, minimumBytes, spillable });
      return index;
    };
    // With turns, what an operator holds is taken of one grant for all of them when it opens.
    const turns = atomic ? this.#turns : null,
      byNode = turns === null ? null : new Float64Array(turns.size),
      later: Array<{ label: string; minimumBytes: number; node: number }> = [];
    const addShare = (rel: OperatorIdentity, label: string, minimumBytes: number) => {
      if (turns === null || byNode === null) return add(label, minimumBytes);
      const node = turns.nodeOf(rel.id);
      byNode[node] = (byNode[node] ?? 0) + minimumBytes;
      later.push({ label: `${prefix}/${label}`, minimumBytes, node });
      return -later.length;
    };
    const part = (index: number) => (index < 0 ? later[-index - 1] : parts[index]);
    const parameterPart = add("parameters", binding.bytes);
    const ioPart = add("read-step", atomic ? this.#readBytes : 0);
    const resultParts = atomic
      ? {
          base: add("result/minimum", window),
          progress: add("result/progress", resultProgress),
          extra: add("result/growth", 0, true),
        }
      : null;
    const key = (entry: Reservation) =>
      `${entry.rel.op}#${String(entry.rel.id)}${entry.loanSlot === undefined ? "" : `/loan/${String(entry.loanSlot)}`}`;
    const sharedParts = new Map<number, number>();
    if (this.#aggregateLanes !== null) {
      for (const entry of entries) {
        if (entry.loanSlot !== undefined) continue;
        const recipe = this.#aggregateLanes.get(entry.rel.id);
        if (!recipe) continue;
        const baseline = this.#operatorProgress.get(entry.rel.id) ?? 0;
        const lanes = entries
          .filter((e) => e.rel.id === entry.rel.id && e.loanSlot !== undefined)
          .map((e) =>
            this.#laneBytes(
              e.rel,
              e.loanSlot,
              baseline,
              effectiveSlotBytes,
              effectiveLargest,
              e.minimum,
            ),
          );
        const peak = aggregateSharedBytes(
          recipe.layout,
          recipe.kind,
          this.#parameterSlotBytes,
          lanes,
        );
        if (peak !== null)
          sharedParts.set(entry.rel.id, addShare(entry.rel, `${key(entry)}/step-peak`, peak));
      }
    }
    this.#sharedAggregateSteps = sharedParts.size === 0 ? null : new Set(sharedParts.keys());
    const operators = entries.map((entry) => {
      const entryMinimum =
        entry.minimum +
        (entry.loanSlot === undefined && entry.paramExtra !== undefined
          ? entry.paramExtra(effectiveSlotBytes ?? [])
          : 0) +
        (entry.loanSlot === undefined && jsonParams.extraWidth > 0 && jsonSizing !== null
          ? (jsonSizing.slots.get(entry.rel.id) ?? 0) * jsonParams.extraWidth
          : 0);
      // A selected-row source's minimum already funds its complete read step
      // (page/read-bounds.ts `stepCovered`): its own lane funds nothing again. The shared
      // envelope (`#operatorProgress`, `#progressBytes`) is unchanged for every other operator.
      const covered = this.#readBounds?.get(entry.rel.id)?.stepCovered === true;
      const capacity =
        !covered && canBorrow(entry.rel)
          ? this.#laneBytes(
              entry.rel,
              entry.loanSlot,
              this.#operatorProgress?.get(entry.rel.id) ?? 0,
              effectiveSlotBytes,
              effectiveLargest,
              entryMinimum,
            )
          : 0;
      return {
        entry,
        capacity,
        base: addShare(entry.rel, `${key(entry)}/minimum`, entryMinimum),
        progress: addShare(
          entry.rel,
          `${key(entry)}/progress`,
          sharedParts.has(entry.rel.id) ? 0 : capacity,
        ),
        extra: add(`${key(entry)}/growth`, 0, true),
      };
    });
    const poolPart =
      turns === null || byNode === null ? null : add("operators", turns.peak(byNode));
    const roomPart = this.#resultRoomPart(
      parts.reduce((sum, { minimumBytes }) => sum + minimumBytes, 0),
    );
    if (roomPart !== null) parts.push(roomPart);
    const resultSaving =
      this.#resultProgressOverride === null
        ? Math.max(
            0,
            this.#fallbackResultStep(effectiveLogical, effectiveLargest) - window - resultProgress,
          )
        : 0;
    this.#growthSlack = resultSaving;
    const started = performance.now();
    const admitted = admitWorkingSet(this.governor, {
      label: `${prefix}/fixed-buffers`,
      ...(idleCredit === undefined ? {} : { idleCredit }),
      grants: parts,
      includesProgress: atomic,
      signal: this.signal,
      holdings: () => this.heldWhileWaiting(),
    });
    const install = (grants: readonly Grant[]): MaybePromise<void> => {
      if (this.#closed || this.signal.aborted) {
        for (const grant of grants) grant.close();
        this.signal.throwIfAborted();
        throw new TypeError("admission completed after query disposal");
      }
      const retained = new Set<Grant>();
      // Producer cleanup returns only unclaimed parts. Frames and their source leases can
      // outlive execution; each phase returns its own native parts when those buffers close.
      this.dispose(() => {
        for (const grant of grants) if (!retained.has(grant)) grant.close();
      });
      const room = roomPart === null ? undefined : grants[parts.length - 1];
      const own = room === undefined ? grants : grants.slice(0, -1);
      for (const grant of own)
        this.#meter(grant, undefined, true, room === undefined && grant === own.at(-1));
      if (room !== undefined) {
        retained.add(room);
        this.#grantResultRoom(room);
      }
      const governor = baseGovernor(this.governor);
      const pool =
        turns === null ||
        byNode === null ||
        poolPart === null ||
        grants[poolPart] === undefined ||
        !(governor instanceof Governor)
          ? null
          : new TurnPool(governor, turns, grants[poolPart], byNode);
      const taken = new Map<number, Grant>();
      const at = (index: number) => {
        const own = index < 0 ? later[-index - 1] : undefined;
        let grant = own === undefined ? grants[index] : taken.get(index);
        if (own !== undefined && grant === undefined) {
          grant = pool?.take(own.node, own.label, own.minimumBytes);
          if (grant !== undefined) {
            taken.set(index, grant);
            // Its bytes were counted with the pool's.
            this.#meter(grant, undefined, true, false);
          }
        }
        if (!grant) throw new TypeError("missing native minimum part");
        return grant;
      };
      const sharedUses = new Map<number, number>();
      const phase = (
        base: number,
        extra: number,
        extraProgress: number,
        bounded: boolean,
        shared?: { index: number; capacity: number },
      ) => {
        const fixed = at(base),
          growth = at(extra),
          lane = at(shared?.index ?? extraProgress);
        const capacity = shared?.capacity ?? part(extraProgress)?.minimumBytes ?? 0;
        // Installation is synchronous. Count constructed owners, so an interrupted
        // install cannot leave references for helpers that were never created.
        if (shared) sharedUses.set(shared.index, (sharedUses.get(shared.index) ?? 0) + 1);
        const share = new ReservedGrant(
          fixed,
          growth,
          part(base)?.minimumBytes ?? 0,
          atomic ? new StepLoans(lane, capacity, part(extraProgress)?.label ?? lane.label) : null,
          bounded,
          () => {
            if (shared) {
              const left = (sharedUses.get(shared.index) ?? 1) - 1;
              sharedUses.set(shared.index, left);
              if (left > 0) return;
            }
            lane.close();
          },
          true,
        );
        (this.#phaseParts ??= new Map()).set(share, lane);
        retained.add(fixed);
        retained.add(growth);
        retained.add(lane);
        return share;
      };
      if (resultParts && this.#atomicResult) {
        this.#atomicResult.install(
          phase(resultParts.base, resultParts.extra, resultParts.progress, false),
          () => undefined,
        );
      }
      if (atomic) {
        const io = at(ioPart);
        this.#readStep = new ReadStep(io, this.signal);
        this.dispose(() => {
          if (io.allocated !== 0) throw new Error("read-step credit still pinned at close");
          io.close();
        });
      }
      const parameterGrant = at(parameterPart);
      const bound = binding.bind(parameterGrant, this.request.statementTime);
      this.dispose(() => parameterGrant.close());
      const attach = (slots: ParameterSlots) => {
        this.#ownedParamSlots = false;
        let merged: FlatVector[] | undefined;
        if (this.#initPlanSlots !== null && this.#initPlanSlots.size > 0) {
          merged = [...slots.slots];
          this.#ownedParamSlots = true;
          for (const [slot, entry] of this.#initPlanSlots) merged[slot] = entry.vector;
        }
        if (this.#parentInitRuntime !== null && this.#inheritedInitLocalSlots.length > 0) {
          for (const localSlot of this.#inheritedInitLocalSlots) {
            if (this.#initPlanSlots?.has(localSlot) === true) continue;
            const parentSlot = this.#inheritedSlotMap[localSlot];
            if (parentSlot === undefined) continue;
            const entry = this.#parentInitRuntime.initPlanValue(parentSlot);
            if (entry !== undefined) {
              if (merged === undefined) {
                merged = [...slots.slots];
                this.#ownedParamSlots = true;
              }
              merged[localSlot] = entry.vector;
            }
          }
        }
        this.params.slots = merged ?? slots.slots;
        const open = ({ entry, base, progress: lane, extra, capacity }: (typeof operators)[0]) => {
          const sharedIndex = sharedParts.get(entry.rel.id);
          const share = phase(
            base,
            extra,
            lane,
            this.#readBounds?.has(entry.rel.id) === true,
            sharedIndex === undefined ? undefined : { index: sharedIndex, capacity },
          );
          this.#meter(share, entry.rel, false);
          (this.#reserved ??= new Map()).set(key(entry), share);
          return share;
        };
        if (pool === null || turns === null) {
          for (const operator of operators) {
            const share = open(operator);
            this.dispose(() => share.close());
          }
          return;
        }
        retained.add(pool.grant);
        this.#pool = pool;
        this.dispose(() => {
          this.#pool = null;
          pool.close();
        });
        const unopened = (this.#unopened = new Map<string, () => void>());
        const byRel = new Map<number, typeof operators>();
        for (const operator of operators) {
          const id = operator.entry.rel.id;
          let group = byRel.get(id);
          if (group === undefined) {
            group = [];
            byRel.set(id, group);
          }
          group.push(operator);
        }
        for (const [id, group] of byRel) {
          // The operators that run are listed in the plan's order, not in that of their turns.
          const first = group[0];
          if (first === undefined) continue;
          this.profile(first.entry.rel);
          const node = turns.nodeOf(id);
          // An operator's loans may share a lane, so they open with it.
          const openGroup = () => {
            for (const operator of group)
              if (unopened.delete(key(operator.entry))) pool.opened(node, open(operator));
          };
          for (const operator of group) unopened.set(key(operator.entry), openGroup);
        }
      };
      // The reservation is installed: preparation ends, and its unused credit returns.
      const installed = (slots: ParameterSlots) => {
        attach(slots);
        this.#reservationFallback = null;
        if (this.governor instanceof PreparationGovernor) this.governor.finish();
      };
      return bound instanceof Promise ? bound.then(installed) : installed(bound);
    };
    const reserved =
      admitted instanceof Promise
        ? admitted.then((grants) => {
            this.#wait += performance.now() - started;
            return install(grants);
          })
        : install(admitted);
    return this.#finishAfterReservation(reserved);
  }

  #finishAfterReservation(reserved: MaybePromise<void>): MaybePromise<void> {
    const after = this.#afterReservationFired ? null : QueryRuntime.afterReservation;
    if (after === null) return reserved;
    const queryId = this.request.queryId;
    const invokeAfter = () => {
      this.#afterReservationFired = true;
      return after(queryId);
    };
    return reserved instanceof Promise ? reserved.then(invokeAfter) : invokeAfter();
  }

  #admitFastWorkingSet(
    plan: readonly AdmissionPart[],
    includesProgress: boolean,
    install: (grants: readonly Grant[]) => void,
  ): MaybePromise<void> {
    const prefix = `query#${String(this.request.queryId)}`;
    const roomPart = this.#resultRoomPart(
      plan.reduce((sum, { minimumBytes }) => sum + minimumBytes, 0),
    );
    const started = performance.now();
    const admitted = admitWorkingSet(this.governor, {
      label: `${prefix}/fixed-buffers`,
      grants: roomPart === null ? plan : [...plan, roomPart],
      includesProgress,
      signal: this.signal,
      holdings: () => this.heldWhileWaiting(),
    });
    const adopt = (grants: readonly Grant[]): void => {
      if (this.#closed || this.isAborted) {
        for (const grant of grants) grant.close();
        this.signal.throwIfAborted();
        throw new TypeError("admission completed after query disposal");
      }
      const room = grants[plan.length];
      if (room !== undefined) this.#grantResultRoom(room);
      install(grants);
    };
    const reserved =
      admitted instanceof Promise
        ? admitted.then((grants) => {
            this.#wait += performance.now() - started;
            adopt(grants);
          })
        : adopt(admitted);
    return this.#finishAfterReservation(reserved);
  }

  #reserveFastResult(resultBytes: number): MaybePromise<void> {
    const prefix = `query#${String(this.request.queryId)}`;
    if (
      !this.isAborted &&
      !this.#closed &&
      this.resultRoomWanted === 0 &&
      Number.isSafeInteger(resultBytes) &&
      resultBytes >= 0 &&
      resultBytes <= this.governor.capBytes - this.governor.reserveBytes
    ) {
      const direct = this.governor.tryAdmit({
        label: `${prefix}/fast-result`,
        minimumBytes: resultBytes,
        spillable: true,
      });
      if (direct !== null) {
        this.#meter(direct);
        this.#fastResultGrant = direct;
        return this.#finishAfterReservation(undefined);
      }
    }
    return this.#admitFastWorkingSet(
      [{ label: `${prefix}/fast-result`, minimumBytes: resultBytes, spillable: true }],
      true,
      (grants) => {
        const result = grants[0];
        if (!result) throw new TypeError("missing fast result grant");
        this.#meter(result);
        this.#fastResultGrant = result;
      },
    );
  }

  #reserveFast(scratchBytes: number, resultBytes: number): MaybePromise<void> {
    const prefix = `query#${String(this.request.queryId)}`;
    const atomic = this.#atomicResult !== null;
    if (
      !this.isAborted &&
      !this.#closed &&
      this.resultRoomWanted === 0 &&
      Number.isSafeInteger(scratchBytes) &&
      scratchBytes >= 0 &&
      (!atomic || (Number.isSafeInteger(resultBytes) && resultBytes >= 0))
    ) {
      if (!atomic) {
        const scratch = this.governor.tryAdmit({
          label: `${prefix}/fast-scratch`,
          minimumBytes: scratchBytes,
          spillable: false,
        });
        if (scratch !== null) {
          this.#meter(scratch);
          this.#fastGrants = { scratch, result: null };
          return this.#finishAfterReservation(undefined);
        }
      } else {
        const total = scratchBytes + resultBytes;
        if (
          Number.isSafeInteger(total) &&
          total <= this.governor.capBytes - this.governor.reserveBytes
        ) {
          if (this.governor.tryAdmitPair !== undefined) {
            const pair = this.governor.tryAdmitPair(
              { label: `${prefix}/fast-scratch`, minimumBytes: scratchBytes, spillable: false },
              { label: `${prefix}/fast-result`, minimumBytes: resultBytes, spillable: true },
            );
            if (pair !== null) {
              const [scratch, result] = pair;
              this.#meter(scratch);
              this.#meter(result);
              this.#fastGrants = { scratch, result };
              return this.#finishAfterReservation(undefined);
            }
          } else {
            const whole = this.governor.tryAdmit({
              label: `${prefix}/fixed-buffers`,
              minimumBytes: total,
              spillable: false,
            });
            if (whole !== null) {
              let scratch: Grant | null;
              let result: Grant | null;
              let ok = false;
              try {
                scratch = this.governor.tryAdmit({
                  label: `${prefix}/fast-scratch`,
                  minimumBytes: 0,
                  spillable: false,
                });
                result =
                  scratch === null
                    ? null
                    : this.governor.tryAdmit({
                        label: `${prefix}/fast-result`,
                        minimumBytes: 0,
                        spillable: true,
                      });
                if (
                  scratch !== null &&
                  result !== null &&
                  this.governor.transferCredit(whole, scratch, scratchBytes) &&
                  this.governor.transferCredit(whole, result, resultBytes) &&
                  whole.held === 0
                ) {
                  ok = true;
                }
              } finally {
                whole.close();
              }
              if (ok && scratch !== null && result !== null) {
                this.#meter(scratch);
                this.#meter(result);
                this.#fastGrants = { scratch, result };
                return this.#finishAfterReservation(undefined);
              }
              scratch?.close();
              result?.close();
            }
          }
        }
      }
    }
    const grantsSpec: AdmissionPart[] = [
      { label: `${prefix}/fast-scratch`, minimumBytes: scratchBytes, spillable: false },
    ];
    if (atomic) {
      grantsSpec.push({
        label: `${prefix}/fast-result`,
        minimumBytes: resultBytes,
        spillable: true,
      });
    }
    return this.#admitFastWorkingSet(grantsSpec, atomic, (grants) => {
      const scratch = grants[0];
      if (!scratch) throw new TypeError("missing fast scratch grant");
      const result = atomic ? (grants[1] ?? null) : null;
      this.#meter(scratch);
      if (result !== null) this.#meter(result);
      this.#fastGrants = { scratch, result };
    });
  }

  /**
   * Test-only: awaited after a query's reservation is installed and before it executes, with its
   * query id. Lets a test change the database between a query's sizing and its reads (a memtable
   * publication beside a retained source). Null in production.
   */
  static afterReservation: ((queryId: number) => Promise<void>) | null = null;

  #signal: AbortSignal | null;
  #signalFactory: (() => AbortSignal) | null;
  #abortedCheck: (() => boolean) | null;

  get signal(): AbortSignal {
    let sig = this.#signal;
    if (sig === null) {
      if (this.#signalFactory === null) throw new TypeError("runtime signal missing");
      sig = this.#signalFactory();
      this.#signal = sig;
    }
    return sig;
  }

  get isAborted(): boolean {
    if (this.#aborted) return true;
    if (this.#signal !== null) return this.#signal.aborted;
    return this.#abortedCheck?.() ?? false;
  }

  constructor(
    readonly plan: PhysicalPlan,
    readonly request: ExecuteRequest,
    readonly view: Snapshot,
    signal: AbortSignal | { readonly signal: () => AbortSignal; readonly aborted: () => boolean },
    readonly nativeParameters: NativeParameterBinding | null = null,
    /** Where this runtime admits memory: the request's governor, or a QueryExecution's
     * preparation facade over it (exec/preparation.ts). `request.governor` stays the caller's. */
    readonly governor: MemoryGovernor = request.governor,
  ) {
    if (typeof (signal as AbortSignal).aborted === "boolean") {
      this.#signal = signal as AbortSignal;
      this.#signalFactory = null;
      this.#abortedCheck = null;
    } else {
      const lazy = signal as {
        readonly signal: () => AbortSignal;
        readonly aborted: () => boolean;
      };
      this.#signal = null;
      this.#signalFactory = lazy.signal;
      this.#abortedCheck = lazy.aborted;
    }
    if (nativeParameters && !nativeParameters.matches(plan))
      throw new TypeError("Native parameter binding belongs to another plan");
    // No owned parameter buffers exist until reserve() admits inputs and operators atomically.
    if (plan.clockSlot !== null && plan.parameters[plan.clockSlot]?.kind !== "timestamp")
      throw new TypeError("invalid statement clock slot");
  }

  /** Bind an active node's own bounds once, before deciding whether to open its input.
   * PostgreSQL recompute_limits checks OFFSET before LIMIT. Parameter type/range checks
   * precede those sign checks; a child's bounds are never requested when its parent is zero. */
  bounds(rel: {
    readonly id: number;
    readonly limit: Bound | null;
    readonly offset: Bound | null;
  }): {
    readonly limit: number | null;
    readonly offset: number;
  } {
    const prior = this.#bounds?.get(rel.id);
    if (prior !== undefined) return prior;
    const values = this.#boundsOf(rel);
    (this.#bounds ??= new Map()).set(rel.id, values);
    return values;
  }

  /** The value of one LIMIT; null when it limits nothing. */
  limitOf(limit: Bound): number | null {
    return this.#boundsOf({ limit, offset: null }).limit;
  }

  #boundsOf(rel: { readonly limit: Bound | null; readonly offset: Bound | null }): {
    readonly limit: number | null;
    readonly offset: number;
  } {
    if (
      (this.nativeParameters?.placeholderCount ?? this.request.parameters.length) !==
      this.plan.placeholderCount
    )
      throw new ParameterBindError(
        `Expected ${String(this.plan.placeholderCount)} parameters, received ${String(this.request.parameters.length)}`,
        null,
      );
    const read = (value: Bound | null, offset: boolean): number | null => {
      if (value === null) return offset ? 0 : null;
      if (value.kind === "const") return value.value;
      if (value.kind === "end") {
        const { limit, offset } = this.#boundsOf(value);
        return limit === null
          ? null
          : Math.min((limit + offset) * value.times + value.plus, Number.MAX_SAFE_INTEGER);
      }
      const integer = this.boundParameter(value.slot);
      if (integer === null) return offset ? 0 : null;
      // A finite relation cannot distinguish larger positive int8 bounds. Keep negative
      // values negative until the clause's SQLSTATE-specific sign check below.
      return typeof integer === "bigint" && integer > BigInt(Number.MAX_SAFE_INTEGER)
        ? Number.MAX_SAFE_INTEGER
        : Number(integer);
    };
    const limit = read(rel.limit, false),
      offset = read(rel.offset, true) ?? 0;
    if (offset < 0)
      throw new ExecutionError("OFFSET must not be negative", "MINNOW_INVALID_BOUND", "2201X");
    if (limit !== null && limit < 0)
      throw new ExecutionError("LIMIT must not be negative", "MINNOW_INVALID_BOUND", "2201W");
    if (!Number.isSafeInteger(offset) || (limit !== null && !Number.isSafeInteger(limit)))
      throw new TypeError("invalid LIMIT/OFFSET constant");
    return { limit, offset };
  }

  /** Reservation pruning needs integer bounds before materializing any vectors. */
  boundParameter(slot: number): number | bigint | null {
    if (this.nativeParameters) return this.nativeParameters.boundParameter(slot);
    const init = this.initPlanValue(slot);
    if (init !== undefined) {
      if (!isValidSlot(init.vector, 0)) return null;
      const data = init.vector.data;
      if (data.layout === "i32") return data.values[0] ?? 0;
      if (data.layout === "int64")
        return data.values.repr === "safe"
          ? (data.values.values[0] ?? 0)
          : (data.values.values[0] ?? 0n);
      throw new TypeError("LIMIT/OFFSET is not an integer");
    }
    const type = this.plan.parameters[slot];
    const value = this.request.parameters[slot];
    if (value === null) return null;
    if (type?.kind !== "int32" && type?.kind !== "int64")
      throw new TypeError("LIMIT/OFFSET is not an integer");
    if (value === undefined) throw new ParameterBindError("missing parameter", slot);
    // The value the slot binds (exec/parameters.ts): text takes the integer input function.
    const integer = integerParameter(type, value, slot);
    return typeof value === "number" ? value : integer;
  }

  profile(rel: OperatorIdentity): MutableOperatorProfile {
    const identity = rel.profileAs ?? rel;
    let profile = this.profiles.get(identity.id);
    if (profile === undefined) {
      profile = {
        relId: identity.id,
        op: identity.op,
        rowsOut: 0,
        batchesOut: 0,
        peakHeldBytes: 0,
        spilledBytes: 0,
        spillPasses: 0,
        pagesRead: 0,
        pagesPruned: 0,
        runtimeFilter: null,
      };
      this.profiles.set(identity.id, profile);
    }
    return profile;
  }

  #turns: Turns | null = null;
  /** The plan's operators that read their inputs in turn, before it reserves. */
  readsInTurn(turns: Turns | null): void {
    this.#turns = baseGovernor(this.governor) instanceof Governor ? turns : null;
  }
  #pool: TurnPool | null = null;
  /** The operators' shares that `#pool` still has, by label. */
  #unopened: Map<string, () => void> | null = null;
  #share(label: string): ReservedGrant | undefined {
    this.#unopened?.get(label)?.();
    return this.#reserved?.get(label);
  }
  /**
   * Runs `input`, one of the inputs that operator `rel` reads in turn: what is open under it when it
   * ends closes there, and the next one can use its memory.
   */
  inTurn(rel: number, input: number, body: () => MaybePromise<void>): MaybePromise<void> {
    const pool = this.#pool;
    if (pool?.turns.has(rel) !== true) return body();
    return this.resource(body, () => pool.end(pool.turns.nodeOf(input)), true);
  }

  /**
   * Whether `admit(label)` now gives the plan's own share, which stays open when the phase or the
   * recursion level that takes it ends. Any other grant closes with it.
   */
  isLastingShare(label: string): boolean {
    return (
      !this.#repeating &&
      (this.#reserved?.has(label) === true || this.#unopened?.has(label) === true)
    );
  }

  /** Independent loan owner installed by the atomic plan reservation. */
  loan(rel: OperatorIdentity, slot: number): Grant {
    const grant = this.#share(`${rel.op}#${String(rel.id)}/loan/${String(slot)}`);
    if (grant === undefined) throw new TypeError("Missing reserved operator loan slot");
    return this.#repeating ? grant.lease() : grant;
  }

  #sizedMinimums: Map<string, number> | null = null;
  /** The sized minimums of operators that no reservation names: `admit` asks for no less. */
  sizedMinimums(entries: Iterable<{ readonly rel: OperatorIdentity; readonly minimum: number }>) {
    this.#sizedMinimums = new Map(
      Array.from(entries, ({ rel, minimum }) => [`${rel.op}#${String(rel.id)}`, minimum]),
    );
  }

  admit(
    label: string,
    minimumBytes: number,
    spillable: boolean,
    rel?: OperatorIdentity,
  ): MaybePromise<Grant> {
    this.signal.throwIfAborted();
    const reserved = this.#share(label);
    if (reserved !== undefined) {
      if (!this.#repeating) this.#reserved?.delete(label);
      if (rel !== undefined) {
        const profile = this.profile(rel);
        profile.peakHeldBytes = Math.max(profile.peakHeldBytes, reserved.held);
      }
      return this.#repeating ? reserved.lease() : reserved;
    }
    const governor = this.governor;
    const options = {
      label: `query#${String(this.request.queryId)}/${label}`,
      minimumBytes: Math.max(minimumBytes, this.#sizedMinimums?.get(label) ?? 0),
      spillable,
    };
    const immediate = governor.tryAdmit(options);
    if (immediate !== null) return this.#adopt(immediate, rel);
    this.#cutResultRoom(options.minimumBytes);
    const start = performance.now();
    // The plan's reservation covers most operators. The rest (an operator inside a recursive CTE
    // once a later phase runs, `Phases` in exec/plan.ts) are admitted beside what it already
    // holds, so a request that can never fit beside that is refused here, not left waiting.
    const waiting = { ...options, signal: this.signal, holdings: () => this.heldWhileWaiting() };
    return governor.admit(waiting).then((grant) => {
      this.#wait += performance.now() - start;
      return this.#adopt(grant, rel);
    });
  }

  /**
   * What this statement keeps held while one of its requests waits: its accounted grants
   * (reserved shares are inside them) and, while it holds the writer turn, the writer's
   * (`MemoryGovernor.servableNow`).
   */
  waitingHoldings(): StatementHoldings {
    const writer = writerOf(this.request);
    // Memoize while the writer's holdings are unchanged to avoid rebuilding on every drain: its
    // grants array and its view's pin are read live.
    const memo = this.#holdingsMemo;
    if (memo !== null && memo.writer === writer) return withTriggers(this.request, memo.value);
    // What only this query's snapshot keeps (a flushed memtable's borrowed chunks, a dropped
    // table's rows) stays while it waits: it returns when the snapshot closes.
    const pins = pinsOf(this.view);
    const value: StatementHoldings =
      writer === null
        ? { grants: this.#grants, ...pins }
        : { grants: this.#grants, lent: writer, ...pins };
    this.#holdingsMemo = { writer, value };
    return withTriggers(this.request, value);
  }
  /**
   * What is kept while a request of this plan waits: `waitingHoldings` and, when plans run inside
   * each other, what every one of the statement's running plans holds: each waits for the plan it
   * needs. A request that could never be served beside those is refused, not left waiting for them.
   */
  heldWhileWaiting(): StatementHoldings {
    const own = this.waitingHoldings();
    if (this.#around === null && this.#inside === null) return own;
    const grants = new Set(own.grants);
    this.#outermost().#addHeld(grants);
    return { ...own, grants: [...grants] };
  }
  #outermost(): QueryRuntime {
    return this.#around === null ? this : this.#around.#outermost();
  }
  #addHeld(grants: Set<Grant>): void {
    for (const grant of this.#grants) grants.add(grant);
    if (this.#rowGrants !== null)
      for (const grant of this.#rowGrants())
        for (const account of accountsOf(grant)) grants.add(account);
    if (this.#inside !== null) for (const inner of this.#inside) inner.#addHeld(grants);
  }
  /**
   * This plan runs inside `parent` until it closes (`heldWhileWaiting`); `rowGrants` are the grants
   * that keep its rows.
   */
  runsWithin(parent: QueryRuntime, rowGrants: () => readonly Grant[]): void {
    this.#around = parent;
    this.#rowGrants = rowGrants;
    (parent.#inside ??= new Set()).add(this);
  }
  #around: QueryRuntime | null = null;
  #rowGrants: (() => readonly Grant[]) | null = null;
  #inside: Set<QueryRuntime> | null = null;
  #holdingsMemo: {
    readonly writer: ReturnType<typeof writerOf>;
    readonly value: StatementHoldings;
  } | null = null;

  /** Bytes currently held by this statement's own accounted grants (and lent writer, if any). */
  get ownHeldBytes(): number {
    const { grants, lent } = this.waitingHoldings();
    return heldBy(new Set([...grants, ...(lent?.grants ?? [])]));
  }

  /** `ownHeldBytes` without the writer's, which a write counts by itself, but with the space only
   * this statement's snapshot keeps. */
  get ownGrantHeldBytes(): number {
    const { grants, pins } = this.waitingHoldings();
    const set = pins?.();
    return heldBy(new Set(grants)) + (set === undefined ? 0 : Math.max(0, set.space.union([set])));
  }

  /** The result grant is tracked but survives pipeline disposal until result delivery. */
  resultGrant(grant: Grant): void {
    this.#meter(grant, undefined, this.#atomicResult === null);
  }

  /** One source-to-sink driver, independent of how many fixed or loan grants it owns. */
  pipeline(): void {
    this.#pipelines++;
  }

  dispose(cleanup: () => MaybePromise<void>): void {
    if (this.#closed) throw new TypeError("resource installed after query disposal");
    const dispose = (this.#dispose ??= []);
    if (!this.#scope) {
      dispose.push(cleanup);
      return;
    }
    let live = true;
    const once = () => {
      if (!live) return;
      live = false;
      const index = dispose.indexOf(once);
      if (index >= 0) dispose.splice(index, 1);
      return cleanup();
    };
    dispose.push(once);
    this.#scope.jobs.push(once);
  }

  onAbort(abort: (reason: unknown) => void): void {
    if (this.#aborted) abort(this.#reason);
    else if (!this.#scope) (this.#aborters ??= []).push(abort);
    else {
      const aborters = (this.#aborters ??= []);
      let live = true;
      const once = (reason: unknown) => {
        if (!live) return;
        live = false;
        const index = aborters.indexOf(once);
        if (index >= 0) aborters.splice(index, 1);
        abort(reason);
      };
      aborters.push(once);
      this.#scope.aborters.push(once);
    }
  }

  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    if (this.#aborters === null || this.#aborters.length === 0) return;
    // An abort must still reach every resource if one operator's cleanup itself fails.
    for (const abort of this.#aborters.splice(0)) {
      try {
        abort(reason);
      } catch {
        /* retain the execution's first failure */
      }
    }
  }

  /** Called only after the old graph unwound and parameter copies were checkpointed.
   * Neither this operation nor resource scopes release the owner-held snapshot pin. */
  async suspendProducer(
    sink: ProgramSink,
    idleCredit: Grant,
    /** Tables a later phase still reads: their source recipes stay. */
    tablesRead: ReadonlySet<number> = new Set(),
  ): Promise<void> {
    if (!this.#handoff || this.#scope !== null || this.#atomicResult === null)
      throw new Error("Producer graph must retire before phase admission");
    // The modification spool's buffers share the result reservation parked below. RETURNING and
    // ON CONFLICT also bind a writer, row rules and their own grant with the graph: none holds a
    // row yet, so they close here and the next phase binds them again.
    const modification = this.modification;
    if (modification !== null) {
      await modification.spool.handoff();
      await modification.returned?.handoff();
      await modification.close?.();
    }
    await sink.suspendBudget();
    const target = this.#atomicResult.detach();
    try {
      if (!(target instanceof ReservedGrant))
        throw new Error("Phase result has no native reservation");
      const lane = this.#phaseParts?.get(target);
      if (!lane) throw new Error("Missing native phase result parts");
      target.parkIdle(this.governor, idleCredit, lane);
      this.params.slots = [];
      this.#ownedParamSlots = false;
      await this.#releaseResources();
      this.#readStep = null;
      this.#readBytes = 0;
      this.#progressBytes = 0;
      this.#documentProgress = 0;
      this.#savedProgressBytes = 0;
      this.#reserved?.clear();
      this.#unopened = null;
      this.#phaseParts?.clear();
      // Peak statistics are scalar now. Do not retain closed grant wrappers, their
      // metering closures and per-phase arrays for every later restore admission.
      this.#grants.length = 0;
      // The producer that read the retained sources is gone. A source no later phase reads (the
      // next restores what was built from it) releases its recipe, retained chunks and grant now,
      // so no later phase holds unused recipe memory or lent writer chunks. A table a later phase
      // reads again (an EXCEPT's other input) keeps its recipe: that read was sized over the
      // retained source, which a publication meanwhile must not replace.
      if (this.#sourceRecipes !== null) {
        for (const [tableId, recipe] of this.#sourceRecipes)
          if (!tablesRead.has(tableId)) {
            recipe.close();
            this.#sourceRecipes.delete(tableId);
          }
      }
      if (this.#resultRoom !== null) this.#grants.push(this.#resultRoom);
      if (this.#recipeGrants !== null) {
        for (const grant of this.#recipeGrants) this.#grants.push(grant);
      }
      if (this.#initPlanGrants !== null) {
        for (const grant of this.#initPlanGrants)
          for (const account of accountsOf(grant)) this.#grants.push(account);
      }
      this.#operatorGrants?.clear();
    } catch (error) {
      target.close();
      throw error;
    }
  }

  /** A checkpoint-backed binding restores owned inputs, never request.parameters. */
  restorePhase(
    pipelines: ReadonlyArray<{
      readonly rel: OperatorIdentity;
      readonly minimum: number;
      readonly loanSlots?: number;
      readonly paramExtra?: (slotBytes: readonly number[]) => number;
    }>,
    binding: ParameterBinding,
    idleCredit: Grant,
  ): MaybePromise<void> {
    if (!this.#handoff || this.#scope !== null) throw new Error("No retired producer phase");
    const entries: Reservation[] = pipelines.flatMap((entry) => [
      {
        rel: entry.rel,
        minimum: entry.minimum,
        ...(entry.paramExtra === undefined ? {} : { paramExtra: entry.paramExtra }),
      },
      ...Array.from({ length: entry.loanSlots ?? 0 }, (_, loanSlot) => ({
        rel: entry.rel,
        minimum: 0,
        loanSlot,
      })),
    ]);
    const admitted = this.#reserveBound(entries, binding, idleCredit);
    return admitted instanceof Promise
      ? admitted.then(() => this.resumePhase())
      : this.resumePhase();
  }
  close(): MaybePromise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const around = this.#around;
    if (around !== null) around.#inside?.delete(this);
    this.#fastReserveReq = null;
    this.#fastResultReserveBytes = null;
    if (this.#fastGrants !== null) {
      this.#fastGrants.scratch.close();
      this.#fastGrants.result?.close();
      this.#fastGrants = null;
    }
    if (this.#fastResultGrant !== null) {
      this.#fastResultGrant.close();
      this.#fastResultGrant = null;
    }
    this.#bounds?.clear();
    this.nativeInputTargets = null;
    this.params.slots = [];
    this.#ownedParamSlots = false;
    const closeInitPlans = (): MaybePromise<void> => {
      const closing = (this.#initPlanCleanups?.splice(0).reverse() ?? [])
        .map((cleanup) => cleanup())
        .filter((work) => work instanceof Promise);
      if (closing.length > 0)
        return Promise.allSettled(closing).then((ends) => {
          forgetInitPlans();
          for (const end of ends) if (end.status === "rejected") throw end.reason;
        });
      forgetInitPlans();
    };
    const forgetInitPlans = () => {
      if (this.#initPlanGrants !== null)
        for (const grant of this.#initPlanGrants.splice(0).reverse()) grant.close();
      this.#initPlanSlots?.clear();
      this.#pendingInitPlans?.clear();
      this.#pendingInitSlotSet?.clear();
      this.#initPlanInFlight?.clear();
      this.#parentInitRuntime = null;
      this.#inheritedSlotMap = [];
      this.#inheritedInitLocalSlots = [];
      delete this.params.pendingInitSlots;
    };
    const closeSources = (): MaybePromise<void> => {
      let first: unknown,
        failed = false;
      if (this.#sourceRecipes !== null) {
        for (const recipe of this.#sourceRecipes.values()) {
          try {
            recipe.close();
          } catch (error) {
            if (!failed) {
              first = error;
              failed = true;
            }
          }
        }
        this.#sourceRecipes.clear();
      }
      const end = () => {
        if (failed) throw first;
      };
      const closing = closeInitPlans();
      if (closing instanceof Promise) return closing.then(end);
      end();
    };
    if (
      (this.#sourceRecipes === null || this.#sourceRecipes.size === 0) &&
      (this.#initPlanGrants === null || this.#initPlanGrants.length === 0) &&
      (this.#initPlanCleanups === null || this.#initPlanCleanups.length === 0)
    )
      return this.#releaseResources();
    const fail = (error: unknown): Promise<never> => {
      const end = (): never => {
        throw error;
      };
      try {
        const closing = closeSources();
        if (closing instanceof Promise) return closing.then(end, end);
      } catch {
        /* Preserve the first native cleanup failure. */
      }
      return end();
    };
    try {
      const work = this.#releaseResources();
      if (work instanceof Promise) return work.then(closeSources, fail);
    } catch (error) {
      return fail(error);
    }
    return closeSources();
  }
  #releaseResources(): MaybePromise<void> {
    if (this.#dispose === null || this.#dispose.length === 0) {
      if (this.#aborters !== null) this.#aborters.length = 0;
      return this.#readStep?.busy ? this.#readStep.closed : undefined;
    }
    const jobs = this.#dispose.splice(0).reverse();
    let first: unknown;
    let failed = false;
    const run = (at: number): MaybePromise<void> => {
      for (let i = at; i < jobs.length; i++) {
        try {
          const result = jobs[i]?.();
          if (result instanceof Promise)
            return result
              .catch((error: unknown) => {
                if (!failed) {
                  first = error;
                  failed = true;
                }
              })
              .then(() => run(i + 1));
        } catch (error) {
          if (!failed) {
            first = error;
            failed = true;
          }
        }
      }
      if (failed) throw first;
      if (this.#aborters !== null) this.#aborters.length = 0;
    };
    return this.#readStep?.busy ? this.#readStep.closed.then(() => run(0)) : run(0);
  }

  summary(synchronous: boolean): ExecutionProfile {
    return {
      operators: [...this.profiles.values()].map((p) => ({ ...p })),
      pipelines: this.#pipelines,
      memoryWaitMs: this.#wait,
      peakHeldBytes: this.#peak,
      synchronous,
    };
  }

  #adopt(grant: Grant, rel: OperatorIdentity | undefined, close = true): Grant {
    if (this.#closed || this.signal.aborted) {
      grant.close();
      this.signal.throwIfAborted();
      throw new TypeError("admission completed after query disposal");
    }
    this.#meter(grant, rel);
    if (close) this.dispose(() => grant.close());
    return grant;
  }

  /**
   * Counts `grant`, admitted beside the runtime's own, among what this execution holds while it
   * waits. Left out, it looks like another statement's, which would give it back.
   */
  keep(grant: Grant): void {
    this.#grants.push(grant);
  }

  #meter(grant: Grant, rel?: OperatorIdentity, account = true, counts = account): void {
    // A reserved share is already included in its fixed/extra real grants. Observe its
    // operator peak without double-counting the execution's holdings or loan wait time.
    if (account) this.#grants.push(grant);
    if (this.request.endsByItself === true) grant.takesIdle = true;
    const profile = rel === undefined ? undefined : this.profile(rel);
    let operatorGrants: Grant[] | undefined;
    if (profile !== undefined) {
      const map = (this.#operatorGrants ??= new Map<number, Grant[]>());
      operatorGrants = map.get(profile.relId);
      if (operatorGrants === undefined) {
        operatorGrants = [];
        map.set(profile.relId, operatorGrants);
      }
      operatorGrants.push(grant);
    }
    const grants = this.#grants;
    const observe = (counted = true) => {
      if (counted) {
        let total = 0;
        for (const g of grants) total += g.held;
        if (total > this.#peak) this.#peak = total;
      }
      if (profile !== undefined && operatorGrants !== undefined) {
        let opTotal = 0;
        for (const g of operatorGrants) opTotal += g.held;
        if (opTotal > profile.peakHeldBytes) profile.peakHeldBytes = opTotal;
      }
    };
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Invoked with original receiver via .call().
    const allocate = grant.allocate;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Invoked with original receiver via .call().
    const grow = grant.tryGrow;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Invoked with original receiver via .call().
    const borrow = grant.borrow;
    const optionalGrowth = account && this.#growthSlack > 0 && grant.label.endsWith("/growth");
    grant.allocate = (bytes) => {
      if (
        optionalGrowth &&
        this.#growthSlack > 0 &&
        bytes > Math.max(0, grant.held - grant.allocated) + this.#growthRoom()
      )
        return false;
      const before = grant.held;
      const ok = allocate.call(grant, bytes);
      if (grant.held !== before) observe();
      return ok;
    };
    grant.tryGrow = (bytes) => {
      if (optionalGrowth && this.#growthSlack > 0 && bytes > this.#growthRoom()) return false;
      const before = grant.held;
      const ok = grow.call(grant, bytes);
      if (grant.held !== before) observe();
      return ok;
    };
    if (grant.reclaimRoom !== undefined) {
      // eslint-disable-next-line @typescript-eslint/unbound-method -- Invoked with original receiver via .call().
      const reclaim = grant.reclaimRoom;
      grant.reclaimRoom = (bytes, signal, required) => {
        const free = Math.max(0, grant.held - grant.allocated - grant.loaned);
        const needed = Math.max(0, bytes - free);
        if (
          optionalGrowth &&
          this.#growthSlack > 0 &&
          needed > this.#growthRoom() &&
          needed <= this.governor.capBytes - this.governor.reserveBytes - this.governor.usedBytes
        )
          return Promise.resolve(false);
        const before = grant.held;
        return reclaim.call(grant, bytes, signal, required).then(async (freed) => {
          const waits = !freed && required === true && account && this.#requiredStepDepth === 0;
          const ok = freed || (waits && (await this.waitForRequiredStep(grant, bytes)));
          if (grant.held !== before) observe();
          return ok;
        });
      };
    }
    grant.borrow = (bytes, signal) => {
      const start = performance.now();
      return borrow.call(grant, bytes, signal).then((loan) => {
        if (account) this.#wait += performance.now() - start;
        observe();
        return loan;
      });
    };
    observe(counts);
  }
}

/** The grant that holds what a step allocates from `grant`. */
function accountOf(grant: Grant): Grant {
  let account = grant;
  while (account instanceof DeferredGrant && account.inner !== null) account = account.inner;
  return account instanceof ReservedGrant ? account.extra : account;
}

/**
 * The writer's holdings a statement keeps while it waits: a modification's statement's, or those
 * the owner passes with a query inside a writable transaction (both hold the writer turn).
 */
function writerOf(request: ExecuteRequest): LentHoldings | null {
  return request.statement === null
    ? (request.writerHoldings?.() ?? null)
    : (request.statement.writerHoldings?.() ?? null);
}

/**
 * `holdings` with what is kept for triggers beside the query: by its statement for the bodies still
 * to run, or, for the query of a body, by the statement that fired it (`outerGrants`).
 */
function withTriggers(request: ExecuteRequest, holdings: StatementHoldings): StatementHoldings {
  const { statement } = request;
  const kept =
    statement === null
      ? request.outerGrants?.()
      : (rowHooksFor(statement)?.grants ?? statement.triggerGrants?.());
  if (kept === undefined || kept.length === 0) return holdings;
  return { ...holdings, grants: [...new Set([...holdings.grants, ...kept])] };
}

function hasStatement(request: ExecuteRequest): boolean {
  return request.statement !== null;
}

// Synchronous cached executions never touch these maps or allocate fence state. Async
// launch/program promises already exist; weak keys cannot retain retired executions.
const launches = new WeakMap<QueryExecution, Promise<void>>();
/** The abort reason that retires one preparation attempt's runtime (never the execution). */
const RESTART = Symbol("query preparation restart");
const producers = new WeakMap<QueryExecution, Promise<void>>();
const retirements = new WeakMap<QueryExecution, Promise<void>>();

export class QueryExecution implements Execution {
  readonly results: ResultChannel;
  readonly delivered: Promise<void>;
  readonly executed: Promise<ExecutionSummary>;
  #controller: AbortController | null = null;
  #aborted = false;
  #abortReason: unknown;
  readonly #resolve: (summary: ExecutionSummary) => void;
  readonly #reject: (reason: unknown) => void;
  #state: ExecutionState = "running";
  #summary: ExecutionSummary | null = null;
  #runtime: QueryRuntime | null = null;
  #sink: ResultSink | null = null;
  #result: Grant | null = null;
  #modifySpool: ModifySpool | null = null;
  /** Preparation admissions never wait while holding (exec/preparation.ts). */
  #preparation: PreparationGovernor | null;
  /** Inner plans that found no memory beside this one: computed before it (`InnerPlanRefused`). */
  readonly #first = new Set<number>();
  /** Preparation restarts of this execution without a larger need (`#restart`, `checkRetries`). */
  #restarts = 0;
  #restartNeed = 0;
  #restartEpoch = -1;
  #atomic: { readonly result: DeferredGrant; readonly window: number } | null = null;
  #committed = false;
  #draining = false;
  #async = false;
  #settling = false;
  #delivered = false;
  #cancelled = false;

  constructor(
    readonly plan: PhysicalPlan,
    readonly request: ExecuteRequest,
    program: Program,
  ) {
    const modifying = plan.root.op === "modify";
    if (modifying ? !hasStatement(request) : request.snapshot === null || hasStatement(request))
      throw new TypeError(
        modifying ? "modify requires a statement" : "a query requires a read snapshot",
      );
    const view = request.statement?.view ?? request.snapshot;
    if (view === null) throw new TypeError("execution requires a view");
    const windowBytes = request.resultWindowBytes ?? RESULT_WINDOW_BYTES;
    if (!Number.isSafeInteger(windowBytes) || windowBytes <= 0)
      throw new TypeError("positive result window required");
    if (
      request.resultFrameRows !== undefined &&
      request.resultFrameRows !== null &&
      (!Number.isSafeInteger(request.resultFrameRows) || request.resultFrameRows <= 0)
    )
      throw new TypeError("positive result frame row limit required");
    let resolve: ((summary: ExecutionSummary) => void) | undefined,
      reject: ((reason: unknown) => void) | undefined;
    this.executed = new Promise<ExecutionSummary>((yes, no) => {
      resolve = yes;
      reject = no;
    });
    this.#resolve = resolve as (summary: ExecutionSummary) => void;
    this.#reject = reject as (reason: unknown) => void;
    this.executed.catch(() => undefined);
    this.#preparation = this.#newPreparation();
    this.results = new ResultChannel(plan.columns, {
      windowBytes,
      onCancel: (reason) => this.cancel(reason),
      onParked: (parked) => {
        this.#parked(parked);
      },
    });
    const watchSignal =
      request.signal !== undefined && request.signal !== NEVER_ABORTED_SIGNAL
        ? (ownedOrNone(request.signal) ?? null)
        : null;
    const onAbort = watchSignal === null ? null : () => this.cancel(request.signal?.reason);
    this.delivered = this.results.delivered.then(
      () => {
        this.#delivered = true;
        if (this.#modifySpool === null && this.#runtime?.modification === null) {
          this.#result?.close();
          if (watchSignal !== null && onAbort !== null)
            watchSignal.removeEventListener("abort", onAbort);
          return;
        }
        return (async () => {
          await this.#modifySpool?.close();
          await this.#runtime?.modification?.close?.();
          this.#result?.close();
          if (watchSignal !== null && onAbort !== null)
            watchSignal.removeEventListener("abort", onAbort);
        })();
      },
      async (error: unknown) => {
        this.#delivered = true;
        this.#sink?.discard(error);
        // A cancelled row reader may still be filling a result-owned backing allocation.
        // Producer cleanup fences its borrowed IO; frame credit alone cannot retire it.
        if (this.#sink?.ownsPartialResult || this.#modifySpool || this.#runtime?.modification)
          await this.executed.catch(() => undefined);
        await this.#modifySpool?.close();
        await this.#runtime?.modification?.close?.();
        this.#result?.close();
        if (watchSignal !== null && onAbort !== null)
          watchSignal.removeEventListener("abort", onAbort);
        throw error;
      },
    );
    this.delivered.catch(() => undefined);
    // While this execution runs its statement, the statement's write steps wait for memory
    // beside what it keeps: its runtime's holdings and its result grant (the modification's
    // spool drains after the producing runtime closes). A nested execution's registration is
    // restored to its outer's when it settles.
    const statement = request.statement;
    if (statement !== null) {
      this.#rowHooks = rowHooksFor(statement);
      this.#rowHooks?.within(() => [...this.callerHoldings().grants].flatMap(accountsOf));
      const outer = statement.waitHoldings ?? null;
      const own = (): StatementHoldings => {
        const holdings = this.#runtime?.waitingHoldings() ?? { grants: [], ...pinsOf(view) };
        const beside = [...(this.#rowHooks?.bodyGrants() ?? [])];
        if (this.#result !== null) beside.push(this.#result);
        return beside.length === 0
          ? holdings
          : { ...holdings, grants: [...new Set([...holdings.grants, ...beside])] };
      };
      const outerSignal = statement.waitSignal ?? null;
      statement.waitHoldings = own;
      statement.waitSignal = this.#signal();
      const restore = () => {
        if (statement.waitHoldings !== own) return;
        statement.waitHoldings = outer;
        statement.waitSignal = outerSignal;
      };
      // One refused before its writer was made has nobody else to close them.
      const failed = () => {
        restore();
        const hooks = this.#rowHooks;
        if (outer !== null || hooks === undefined) return;
        void this.settled().then(() => {
          hooks.close();
        });
      };
      void this.executed.then(restore, failed);
    }
    if (watchSignal !== null && onAbort !== null)
      watchSignal.addEventListener("abort", onAbort, { once: true });
    try {
      if (request.signal?.aborted === true) this.cancel(request.signal.reason);
      if (this.#aborted) throw this.#abortReason;
      if (view.catalog.version !== plan.catalogVersion)
        throw new PlanStaleError(plan.catalogVersion, view.catalog.version);
      this.#runtime = this.#newRuntime();
      if (program.atomic === true) {
        const deferred = new DeferredGrant(`query#${String(request.queryId)}/result`);
        this.#atomic = { result: deferred, window: windowBytes };
        this.#runtime.atomicResult(deferred, windowBytes);
        this.#start(deferred, program);
        return;
      }
      const options = {
        label: `query#${String(request.queryId)}/result`,
        minimumBytes: windowBytes,
        spillable: true,
      };
      const grant = request.governor.tryAdmit(options);
      if (grant === null) {
        this.#async = true;
        const launch = request.governor
          .admit({ ...options, signal: this.#signal() })
          .then(
            (g) => this.#start(g, program),
            (error: unknown) => this.#fail(error),
          )
          .catch((error: unknown) => this.#fail(error));
        launches.set(this, launch);
      } else this.#start(grant, program);
    } catch (error) {
      this.#fail(error);
    }
  }

  /** What fires the statement's row triggers, where its writer goes one row at a time. */
  #rowHooks: RowTriggerHooks | undefined;
  /** The unregistration of this execution's grants as held for its caller, while parked. */
  #unpark: (() => void) | null = null;

  /**
   * Its stream waits for its caller (a cursor's client has not taken its window of frames) or
   * stopped waiting: while it waits, everything this execution holds (its runtime's grants and
   * its result grant) is held for that caller, not by work running here
   * (`MemoryGovernor.waitForCaller`), so a write beside a paused cursor is not blocked waiting
   * for the abandoned-stream sweep.
   */
  #parked(parked: boolean): void {
    if (!parked) {
      const unpark = this.#unpark;
      this.#unpark = null;
      unpark?.();
      return;
    }
    if (this.#unpark !== null) return;
    const governor = this.request.governor;
    if (governor.waitForCaller === undefined) return;
    this.#unpark = governor.waitForCaller(() => this.callerHoldings());
  }

  /**
   * What this execution holds while it waits for its caller, or for the transaction a `nextval`
   * waits for: its runtime's accounted grants, its result grant, and what its snapshot keeps from release (its pins, by
   * identity).
   */
  callerHoldings(): CallerHoldings {
    const runtime = this.#runtime;
    const held = runtime?.waitingHoldings() ?? null;
    const view = this.request.statement?.view ?? this.request.snapshot ?? undefined;
    const pins = held?.pins ?? pinsOf(view).pins;
    const result = this.#result;
    const grants =
      held === null
        ? result === null
          ? []
          : [result]
        : result === null
          ? held.grants
          : [...held.grants, result];
    return pins === undefined ? { grants } : { grants, pins };
  }

  /** Resource retirement is independent of all existing outcome/delivery completions. */
  settled(): Promise<void> {
    let fence = retirements.get(this);
    if (fence === undefined) {
      fence = this.#retire();
      retirements.set(this, fence);
    }
    return fence;
  }

  #ensureController(): AbortController {
    let controller = this.#controller;
    if (controller === null) {
      controller = ownedController();
      if (this.#aborted) controller.abort(this.#abortReason);
      this.#controller = controller;
    }
    return controller;
  }

  #signal(): AbortSignal {
    return this.#ensureController().signal;
  }

  #abortSignal(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#abortReason = reason;
    this.#controller?.abort(reason);
  }

  async #retire(): Promise<void> {
    await launches.get(this)?.catch(() => undefined);
    // A queued launch can install its program after settled() was first requested.
    await producers.get(this)?.catch(() => undefined);
    await this.executed.catch(() => undefined);
    await this.delivered.catch(() => undefined);
    if (this.#controller !== null) await sizingSettled(this.#controller.signal);
    launches.delete(this);
    producers.delete(this);
  }

  get state(): ExecutionState {
    return this.#state;
  }
  get summary(): ExecutionSummary | null {
    return this.#summary;
  }
  acknowledgeCommit(): void {
    this.#committed = true;
    this.#drainReturning();
  }

  waitingHoldings(): StatementHoldings {
    return this.#runtime?.waitingHoldings() ?? { grants: [] };
  }

  usedSequence(): boolean {
    return (this.#runtime?.sequenceLsn ?? 0) > 0;
  }

  cancel(reason?: unknown): void {
    if (this.#delivered) return;
    const error = new QueryCancelledError(reason);
    if (this.#aborted) {
      this.#sink?.discard(error);
      this.results.cancel(reason);
      return;
    }
    this.#cancelled = true;
    this.#abortSignal(error);
    this.#runtime?.abort(error);
    this.#sink?.discard(error);
    this.results.cancel(reason);
    if (this.#state === "running") this.#state = "cancelled";
  }

  #start(grant: Grant, program: Program): void {
    if (this.#aborted) {
      grant.close();
      this.#fail(this.#abortReason);
      return;
    }
    const runtime = this.#runtime;
    if (runtime === null) throw new TypeError("execution runtime missing");
    this.#open(runtime, grant);
    try {
      const work = this.#attempt(program);
      if (work instanceof Promise) {
        this.#async = true;
        producers.set(this, work);
        work
          .then(
            () => this.#finish(),
            (error: unknown) => this.#sourceFailed(error),
          )
          .catch((error: unknown) => this.#fail(error));
      } else this.#finish();
    } catch (error) {
      this.#sourceFailed(error);
    }
  }

  /** The sink of `runtime`'s rows, over the grant that keeps them until they are read. */
  #open(runtime: QueryRuntime, grant: Grant): void {
    this.#result = grant;
    // An empty result window must not prevent admission of its producer. Allocated frame
    // bytes remain held until credit; unused holdings can be reclaimed at any time.
    returnIdleOnReclaim(grant);
    this.#sink = new ResultSink(
      columnTypesOf(this.plan),
      grant,
      this.results,
      Math.max(runtime.view.observedLsn, runtime.sequenceLsn),
      {
        deferEnd: true,
        maxRows: this.request.resultFrameRows ?? null,
        onRefuse: (needed, available) =>
          throwExpressionAdmissionError(
            runtime,
            grant,
            grant.label,
            needed,
            grant.allocated + needed,
            Math.max(0, needed - available),
            false,
            0,
            false,
            // A flush lowers what the scan reads, never the finished row beside its evaluated copy.
            false,
          ),
      },
    );
    this.#bind(runtime, grant);
  }

  #newPreparation(): PreparationGovernor | null {
    const preparation = preparationGovernor(
      this.request.governor,
      `query#${String(this.request.queryId)}`,
    );
    preparation?.besides(() => this.#beside());
    return preparation;
  }

  #newRuntime(): QueryRuntime {
    const view = this.request.statement?.view ?? this.request.snapshot;
    if (view === null) throw new TypeError("execution requires a view");
    const runtime = new QueryRuntime(
      this.plan,
      this.request,
      view,
      { signal: () => this.#signal(), aborted: () => this.#aborted },
      null,
      this.#preparation ?? this.request.governor,
    );
    return runtime;
  }

  /**
   * Ends an attempt that has not succeeded. Whatever comes after it (another attempt, or the read
   * once more when others have ended: owner/starting-over.ts) waits beside nothing that it held.
   */
  #abandon(runtime: QueryRuntime, reason: unknown): void {
    runtime.abort(reason);
    if (!this.results.offered) runtime.closeResultRoom();
  }

  /** One preparation attempt; a would-wait restarts it from scratch (exec/preparation.ts). */
  #attempt(program: Program): MaybePromise<void> {
    const runtime = this.#runtime,
      sink = this.#sink;
    if (runtime === null || sink === null) throw new TypeError("execution runtime missing");
    const again = (error: unknown): Promise<void> => {
      if (error instanceof InnerPlanRefused) return this.#startOver(error, program);
      if (this.#restartable(error)) return this.#restart(error, program);
      const fallback = this.#fallbackable(error);
      if (fallback !== null) return this.#fallbackTo(fallback);
      throw error;
    };
    let work: MaybePromise<void>;
    try {
      work = program(runtime, sink);
    } catch (error) {
      // Any other failure stays synchronous, exactly as without the facade.
      return again(error);
    }
    return work instanceof Promise ? work.catch(again) : work;
  }

  /** Begins again with the inner plan that found no memory beside this one computed first. */
  async #startOver({ slot, refusal }: InnerPlanRefused, program: Program): Promise<void> {
    const runtime = this.#runtime,
      atomic = this.#atomic;
    if (
      runtime === null ||
      atomic === null ||
      this.#aborted ||
      this.#sink?.rowCount !== 0 ||
      runtime.modification !== null ||
      this.#modifySpool !== null ||
      runtime.sequenceLsn > 0
    )
      throw refusal;
    this.#first.add(slot);
    this.#abandon(runtime, RESTART);
    await runtime.close();
    if (this.#controller !== null) await sizingSettled(this.#controller.signal);
    this.#sink.abort(RESTART);
    atomic.result.close();
    this.#preparation?.close();
    this.#preparation = this.#newPreparation();
    const result = new DeferredGrant(`query#${String(this.request.queryId)}/result`);
    this.#atomic = { ...atomic, result };
    const fresh = (this.#runtime = this.#newRuntime());
    fresh.atomicResult(result, atomic.window);
    this.#open(fresh, result);
    fresh.computeFirst(this.#first);
    return this.#attempt(program);
  }

  /** An unreserved optional recipe refused on admission can run its smaller twin cleanly. */
  #fallbackable(error: unknown): Program | null {
    const runtime = this.#runtime;
    const fallback = runtime?.reservationFallback ?? null;
    if (
      !(error instanceof MemoryAdmissionError) ||
      this.#aborted ||
      runtime === null ||
      fallback === null ||
      this.#sink === null ||
      this.#sink.rowCount !== 0 ||
      runtime.modification !== null ||
      runtime.sequenceLsn > 0
    )
      return null;
    return fallback;
  }

  /** Closes the refused attempt cleanly and restarts from scratch on its smaller fallback plan. */
  async #fallbackTo(fallback: Program): Promise<void> {
    const runtime = this.#runtime;
    if (runtime === null) throw new TypeError("execution runtime missing");
    QueryRuntime.onReservationFallback?.("reserve");
    this.#abandon(runtime, RESTART);
    await runtime.close();
    if (this.#controller !== null) await sizingSettled(this.#controller.signal);
    this.#preparation?.resetForFallback();
    this.#restartNeed = 0;
    this.#restarts = 0;
    this.#signal().throwIfAborted();
    const fresh = this.#newRuntime();
    if (this.#first.size > 0) fresh.computeFirst(this.#first);
    this.#runtime = fresh;
    if (this.#atomic !== null) fresh.atomicResult(this.#atomic.result, this.#atomic.window);
    const grant = this.#result;
    if (grant === null) throw new TypeError("execution result grant missing");
    this.#bind(fresh, grant);
    return this.#attempt(fallback);
  }

  /** A would-wait before the reservation installed: the attempt can be prepared again. */
  #restartable(error: unknown): error is PreparationWouldWait {
    return (
      error instanceof PreparationWouldWait &&
      this.#preparation !== null &&
      this.#preparation.preparing &&
      this.#runtime !== null &&
      this.#sink !== null
    );
  }

  /**
   * Releases everything the failed attempt holds (its recipes, scratch and credit), waits holding
   * nothing for a larger credit, and prepares again on a fresh runtime. Any other failure, or a
   * would-wait after the reservation was installed, is the execution's failure.
   */
  async #restart(error: PreparationWouldWait, program: Program): Promise<void> {
    const preparation = this.#preparation,
      runtime = this.#runtime,
      sink = this.#sink;
    if (preparation === null || runtime === null || sink === null) throw error;
    if (sink.rowCount !== 0 || runtime.modification)
      throw new Error("Query preparation restarted after it produced output");
    // Each restart waits for a larger credit; one that keeps restarting without one is a spin.
    // Progress: a restart for a larger need than any before, or after a macrotask (its wait ran a
    // timer or I/O), starts the count again: only microtask spins count.
    const epoch = macrotaskEpoch();
    if (error.needed > this.#restartNeed || epoch !== this.#restartEpoch) {
      this.#restartNeed = Math.max(this.#restartNeed, error.needed);
      this.#restartEpoch = epoch;
      this.#restarts = 0;
    } else this.#restarts++;
    checkRetries(`query#${String(this.request.queryId)} preparation`, this.#restarts);
    const fallback = runtime.sequenceLsn === 0 ? runtime.reservationFallback : null;
    this.#abandon(runtime, RESTART);
    await runtime.close();
    if (this.#controller !== null) await sizingSettled(this.#controller.signal);
    const view = runtime.view;
    let nextProgram = program;
    // Memory held for good can grow while a wide plan is sized, so that the credit it needs is never
    // served: the same plan is prepared in its least form then, before a smaller plan or a refusal.
    const regrow = async (): Promise<void> => {
      try {
        await preparation.regrow(error, this.#signal(), () => this.#beside(view));
      } catch (refusal) {
        if (!(refusal instanceof MemoryAdmissionError && refusal.overCap)) throw refusal;
        if (!runtime.takeLeastJoins()) throw refusal;
        if (this.#runtime !== null) this.#runtime.leastJoins = true;
      }
    };
    // The plans computed first need the room that the credit holds.
    if (this.#first.size === 0) {
      try {
        await regrow();
      } catch (regrowError) {
        if (fallback !== null && regrowError instanceof MemoryAdmissionError && !this.#aborted) {
          // An optional recipe (e.g. late-materialized wide Top-N) needed more memory than is
          // available beside concurrent holders. Prepare again from scratch with its smaller
          // ordinary fallback plan.
          QueryRuntime.onReservationFallback?.("restart");
          preparation.resetForFallback();
          this.#restartNeed = 0;
          this.#restarts = 0;
          nextProgram = fallback;
        } else {
          throw regrowError;
        }
      }
    } else preparation.returnCredit();
    this.#signal().throwIfAborted();
    const fresh = this.#newRuntime();
    if (nextProgram === program) {
      fresh.leastJoins = runtime.leastJoins;
      fresh.computeFirst(this.#first, regrow);
    } else if (this.#first.size > 0) fresh.computeFirst(this.#first);
    this.#runtime = fresh;
    if (this.#atomic !== null) fresh.atomicResult(this.#atomic.result, this.#atomic.window);
    const grant = this.#result;
    if (grant === null) throw new TypeError("execution result grant missing");
    this.#bind(fresh, grant);
    return this.#attempt(nextProgram);
  }

  /**
   * What this statement keeps while a preparation admission waits: its result grant, what its
   * snapshot keeps from release, and, while it holds the writer turn, the writer's
   * (exec/preparation.ts `besides`).
   */
  #beside(view = this.#runtime?.view): StatementHoldings {
    const writer = writerOf(this.request);
    const grants = [
      ...(this.#result === null ? [] : [this.#result]),
      ...(this.#runtime?.keptRows ?? []),
    ];
    const pins = pinsOf(view);
    return withTriggers(
      this.request,
      writer === null ? { grants, ...pins } : { grants, lent: writer, ...pins },
    );
  }

  /** Connects a (fresh) runtime to this execution's result grant and sink. */
  #bind(runtime: QueryRuntime, grant: Grant): void {
    runtime.startsOver = this.#atomic !== null;
    runtime.resultGrant(grant);
    runtime.onSequenceLsn((lsn) => this.#sink?.requireLsn(lsn));
    runtime.resultAllocator((bytes) => {
      const sink = this.#sink;
      if (sink === null) throw new Error("Missing result sink");
      return sink.allocateOwnedResult(bytes);
    });
    runtime.modifyOutput = (writer) => {
      if (this.plan.root.op !== "modify") throw new TypeError("Missing modification root");
      if (!runtime.spoolsModifyInput()) return writer;
      const types = this.plan.root.input.output.map((column) => column.type);
      this.#modifySpool = new ModifySpool(
        types,
        grant,
        this.request.spill,
        this.request.queryId,
        this.#signal(),
        undefined,
        1,
        undefined,
        this.plan.root.kind === "delete" || this.plan.root.kind === "update"
          ? stepSpoolRows(types)
          : undefined,
      );
      runtime.modification = { spool: this.#modifySpool, writer };
      return this.#modifySpool;
    };
    // A preparation restart retires only the attempt's runtime; the sink stays this execution's.
    runtime.onAbort((reason) => {
      if (reason !== RESTART) this.#sink?.abort(reason);
    });
  }

  #sourceFailed(error: unknown): void {
    if (error instanceof WindowError)
      error = new ExecutionError(error.message, "MINNOW_WINDOW_ERROR", error.code, {
        cause: error,
      });
    const modification = this.#runtime?.modification;
    if (!this.request.statement || !modification || !rowValueError(error) || this.#aborted) {
      this.#fail(error);
      return;
    }
    // Source kernels already delivered only rows before their failing row. Seal that prefix
    // before producer retirement, then replay it through row constraints and RETURNING first.
    // Cancellation, admission, unsupported plans and storage faults never select this path.
    modification.terminalError = error;
    this.#async = true;
    modification.spool
      .finish()
      .then(
        () => this.#finish(),
        (reason: unknown) => this.#fail(reason),
      )
      .catch((reason: unknown) => this.#fail(reason));
  }

  #finish(): void {
    if (this.#settling) return;
    if (this.#aborted) {
      this.#fail(this.#abortReason);
      return;
    }
    this.#settling = true;
    const complete = () => {
      if (this.request.statement === null && this.#aborted) {
        this.#settling = false;
        this.#fail(this.#abortReason);
        return;
      }
      const runtime = this.#runtime;
      if (runtime === null || this.#sink === null) throw new TypeError("execution runtime missing");
      // A successful statement end is the DML completion point. Cancellation after it
      // discards delivery, but must not report rollback of an already ended statement.
      if (!runtime.modification?.returned && (this.request.statement === null || !this.#aborted))
        this.#sink.complete();
      // A write that returns no rows keeps nothing past its end: the commit that follows at once
      // would count this as kept while it waits, and be refused beside it.
      if (
        this.request.statement !== null &&
        !runtime.modification?.returned &&
        this.#result?.allocated === 0
      )
        this.#result.close();
      this.#summary = {
        rowCount:
          this.request.statement === null
            ? this.#sink.rowCount
            : runtime.counts.inserted + runtime.counts.updated + runtime.counts.deleted,
        counts: { ...runtime.counts },
        requiresLsn: Math.max(runtime.view.observedLsn, runtime.sequenceLsn),
        profile: runtime.summary(!this.#async),
      };
      this.#state = "executed";
      this.#resolve(this.#summary);
      this.#drainReturning();
    };
    this.#preparation?.close();
    try {
      const close = () => this.#runtime?.close();
      const cleanup =
        this.request.statement === null
          ? close()
          : Promise.resolve(close()).then(() => {
              if (this.#aborted) throw this.#abortReason;
              const modification = this.#runtime?.modification;
              const write = modification
                ? modification.spool.drain(modification.writer)
                : Promise.resolve();
              return write
                .then(async () => {
                  await this.#modifySpool?.close();
                  await modification?.retireInput?.();
                  if (modification?.terminalError) {
                    const error = modification.terminalError;
                    delete modification.terminalError;
                    throw error;
                  }
                })
                .then(() => this.request.statement?.end(this.#signal()))
                .finally(() => this.request.rowRules?.close());
            });
      if (cleanup instanceof Promise) {
        this.#async = true;
        cleanup
          .then(complete, (error: unknown) => {
            this.#settling = false;
            this.#fail(error);
          })
          .catch((error: unknown) => {
            this.#settling = false;
            this.#fail(error);
          });
      } else complete();
    } catch (error) {
      this.#settling = false;
      this.#fail(error);
    }
  }

  #drainReturning(): void {
    const returned = this.#runtime?.modification?.returned;
    const sink = this.#sink;
    if (this.#state !== "executed" || this.#draining || !returned || !sink) return;
    if (this.request.returning === "atCommit" && !this.#committed && !this.#aborted) return;
    this.#draining = true;
    void returned
      .drain(sink, true)
      .then(() => sink.complete())
      .catch((error: unknown) => {
        sink.abort(error);
        this.results.fail(error);
      });
  }

  #fail(reason: unknown): void {
    if (this.#settling) return;
    this.#settling = true;
    const raw: unknown = this.#aborted ? this.#abortReason : reason;
    const refused = refusedReadBytes(raw);
    const error =
      raw instanceof WindowError
        ? new ExecutionError(raw.message, "MINNOW_WINDOW_ERROR", raw.code, { cause: raw })
        : refused === null
          ? raw
          : new MemoryAdmissionError("table read", refused, 0, "found no room for one step");
    if (!this.#aborted) this.#abortSignal(error);
    // No preparation credit outlives the execution.
    this.#preparation?.close();
    if (this.#runtime !== null) this.#abandon(this.#runtime, error);
    this.request.statement?.rollback();
    this.#sink?.abort(error);
    if (this.#cancelled) this.results.cancel(error);
    else this.results.fail(error);
    const reject = () => {
      this.#state = this.#cancelled ? "cancelled" : "failed";
      this.#reject(error);
    };
    try {
      const cleanup = this.#runtime?.close();
      if (cleanup instanceof Promise) cleanup.then(reject, reject).catch(reject);
      else reject();
    } catch {
      reject();
    }
  }
}

/** A known native helper can bound its complete step from its actual columns. */
function scopedProgress(ordinary: number, scoped: number | { complete: number }): number {
  return typeof scoped === "number" ? Math.max(ordinary, scoped) : scoped.complete;
}

/**
 * Signals that a nested initPlan could not immediately admit its preparation buffers while an
 * outer initPlan holds memory. The outer `runInitPlan` releases its buffers, resolves `slot`
 * while holding nothing, and restarts cleanly without deadlocking the governor.
 */
export class NestedInitPlanWouldWait extends Error {
  constructor(readonly slot: number) {
    super(`Nested initPlan slot ${String(slot)} requires outer initPlan memory release`);
    this.name = "NestedInitPlanWouldWait";
  }
}

/**
 * An inner plan was refused memory beside the plan that waits for its rows (`owner`), which itself
 * holds what is missing. That plan gives its memory back and starts over, with the inner plan
 * computed first, unless it has given a row or taken a number of a sequence: then the refusal
 * stands.
 */
export class InnerPlanRefused extends Error {
  constructor(
    readonly owner: QueryRuntime,
    readonly slot: number,
    readonly refusal: unknown,
  ) {
    super(`The inner plan of slot ${String(slot)} found no memory beside the plan that reads it`);
    this.name = "InnerPlanRefused";
  }
}

/** A refusal that other work does not end by itself (owner/starting-over.ts waits for that). */
const refusedMemory = (error: unknown): boolean =>
  error instanceof MemoryAdmissionError
    ? !(error instanceof BesideOthersError || error instanceof BehindOwnWorkError)
    : error instanceof ExecutionError && error.sqlState === "53200";

/** The request of a plan that runs inside `parent`'s execution, over the slots it reads. */
export function initPlanRequest(
  parent: QueryRuntime,
  referencedSlots: readonly number[],
): ExecuteRequest {
  const {
    rowRules: _dropRowRules,
    input: _dropInput,
    statement: _dropStatement,
    snapshot: _dropSnapshot,
    resultRoom: _dropResultRoom,
    ...baseRequest
  } = parent.request;
  void _dropRowRules;
  void _dropInput;
  void _dropStatement;
  void _dropSnapshot;
  void _dropResultRoom;
  const subParameters: Array<ExecuteRequest["parameters"][number]> = [];
  for (const parentSlot of referencedSlots) {
    if (parentSlot < parent.plan.placeholderCount) {
      const value = parent.request.parameters[parentSlot];
      if (value !== undefined) subParameters.push(value);
    }
  }
  const { statement } = parent.request;
  return {
    ...baseRequest,
    ...(statement === null
      ? {}
      : {
          // It runs for the write, and waits as the write does: beside all that it keeps.
          writerHoldings: () => writerOf(parent.request),
          outerGrants: () => [...(statement.waitingHoldings?.().grants ?? [])],
        }),
    parameters: subParameters,
    snapshot: parent.view,
    statement: null,
    signal: parent.signal,
  };
}

/** A plan inside another, compiled, with the slots of the outer plan it reads. */
export interface InnerPlan {
  readonly slot: number;
  readonly plan: PhysicalPlan;
  readonly program: Program;
  readonly referencedSlots: readonly number[];
  /** Optional synchronous fast-path evaluator for simple scalar initPlans. */
  readonly tryFastScalar?: (parent: QueryRuntime) => MaybePromise<"ok" | "bail">;
}

/** Where the rows of an inner plan go. */
export interface InnerRows {
  readonly sink: ProgramSink;
  /** The grant of the plan's own result buffers, which goes with the rows. */
  readonly result: () => DeferredGrant;
  /**
   * What its first row takes of that grant at least. The plan reserves it, so that a plan with no
   * operator waits for memory before it runs, rather than ask for some once its row is there.
   */
  readonly least?: number;
  /** That grant and any other that keeps rows: every wait of the plan names them. */
  readonly grants: () => readonly Grant[];
  /** Whether a row came. After that the plan is never run again for want of memory. */
  readonly started: () => boolean;
  /** Ends when no write to the store runs. */
  readonly settled: () => Promise<void>;
  /** Gives everything back, so that the statement may wait; `open` makes the store anew. */
  readonly discard: () => MaybePromise<void>;
  readonly open: () => MaybePromise<void>;
}

/**
 * Runs an inner plan to its end, beside the operators of `parent` that wait for its rows. Its
 * memory is asked for with all that the statement holds; while an outer inner plan runs, nothing
 * may wait, and `NestedInitPlanWouldWait` has that one give its memory back first.
 */
export async function runInnerPlan(
  parent: QueryRuntime,
  { slot, plan, program, referencedSlots }: InnerPlan,
  label: string,
  rows: InnerRows,
): Promise<void> {
  const subRequest = initPlanRequest(parent, referencedSlots);
  const holdings = () => {
    const outer = parent.heldWhileWaiting();
    const grants = new Set(outer.grants);
    for (const grant of rows.grants()) for (const account of accountsOf(grant)) grants.add(account);
    return { ...outer, grants: [...grants] };
  };
  const makePreparation = () => {
    const prep = preparationGovernor(parent.request.governor, label, () =>
      parent.hasActiveInitPlans(),
    );
    prep?.besides(holdings);
    return prep;
  };
  let preparation = makePreparation();
  let runtime: QueryRuntime | null = null;
  let restartNeed = 0;
  let restartEpoch = macrotaskEpoch();
  let restarts = 0;
  const resolvedNested = new Set<number>();
  /** Plans inside this one that found no memory beside it (`InnerPlanRefused`). */
  const first = new Set<number>();
  let waited: PreparationWouldWait | null = null;
  // The plan's own signal, so that before it waits it settles its own reads only (`trackSizing`).
  // A read of the statement's may be what waits for this plan's value: the search for an ordered
  // page resolves the subqueries of its conditions, and both waited for good.
  const own = ownedController(),
    unfollow = followAbort(parent.signal, () => {
      own.abort(parent.signal.reason);
    });
  const settled = () => sizingSettled(own.signal);
  const stop = async (error: unknown): Promise<void> => {
    runtime?.abort(error);
    await rows.settled().catch(() => undefined);
    await runtime?.close();
    runtime = null;
  };
  let activeProgram = program;
  try {
    for (;;) {
      parent.signal.throwIfAborted();
      runtime = new QueryRuntime(
        plan,
        subRequest,
        parent.view,
        own.signal,
        null,
        preparation ?? parent.request.governor,
      );
      const result = rows.result();
      runtime.inheritInitPlans(parent, referencedSlots);
      runtime.runsWithin(parent, () => rows.grants());
      runtime.atomicResult(result, 0, rows.least);
      runtime.resultGrant(result);
      runtime.resultAllocator(deferredResultAllocator(result, parent.signal));
      // What the statement answers or commits waits for the numbers this plan took.
      runtime.onSequenceLsn((lsn) => {
        parent.recordSequenceLsn(lsn);
      });
      runtime.startsOver = true;
      runtime.computeFirst(first, async () => {
        const wait = waited;
        waited = null;
        if (wait !== null) await preparation?.regrow(wait, parent.signal, holdings);
      });
      const again = async (error: unknown): Promise<void> => {
        await stop(error);
        preparation?.close();
        await rows.discard();
        await settled();
      };
      try {
        parent.enterInitPlan();
        try {
          await activeProgram(runtime, rows.sink);
          await rows.settled();
        } finally {
          parent.leaveInitPlan();
        }
        break;
      } catch (error) {
        if (error instanceof NestedInitPlanWouldWait && !resolvedNested.has(error.slot)) {
          // The plan starts over. Numbers a sequence gave would then be taken twice.
          if (runtime.sequenceLsn > 0) throw memoryExceeded(`${label} could not run`);
          resolvedNested.add(error.slot);
          await again(error);
          await parent.resolveInitPlan(error.slot);
          preparation = makePreparation();
          await rows.open();
          continue;
        }
        if (error instanceof InnerPlanRefused && error.owner === runtime) {
          if (runtime.sequenceLsn > 0) throw error.refusal;
          first.add(error.slot);
          waited = null;
          await again(error);
          preparation = makePreparation();
          await rows.open();
          continue;
        }
        const fallback = runtime.sequenceLsn === 0 ? runtime.reservationFallback : null;
        if (
          fallback !== null &&
          error instanceof MemoryAdmissionError &&
          !parent.signal.aborted &&
          !rows.started()
        ) {
          QueryRuntime.onReservationFallback?.("inner-reserve");
          waited = null;
          await stop(error);
          await settled();
          preparation?.resetForFallback();
          restartNeed = 0;
          restarts = 0;
          activeProgram = fallback;
          continue;
        }
        if (error instanceof PreparationWouldWait && parent.hasActiveInitPlans()) {
          throw new NestedInitPlanWouldWait(slot);
        }
        if (
          !(error instanceof PreparationWouldWait) ||
          preparation === null ||
          !preparation.preparing ||
          rows.started()
        )
          throw error;
        const epoch = macrotaskEpoch();
        if (error.needed > restartNeed || epoch !== restartEpoch) {
          restartNeed = Math.max(restartNeed, error.needed);
          restartEpoch = epoch;
          restarts = 0;
        } else restarts++;
        checkRetries(`${label} preparation`, restarts);
        await stop(error);
        await settled();
        if (first.size > 0) {
          preparation.returnCredit();
          waited = error;
        } else {
          try {
            await preparation.regrow(error, parent.signal, holdings);
          } catch (regrowError) {
            if (
              fallback !== null &&
              regrowError instanceof MemoryAdmissionError &&
              !parent.signal.aborted
            ) {
              QueryRuntime.onReservationFallback?.("inner-restart");
              preparation.resetForFallback();
              restartNeed = 0;
              restarts = 0;
              activeProgram = fallback;
              continue;
            }
            throw regrowError;
          }
        }
      }
    }
    preparation?.close();
    await runtime.close();
    runtime = null;
    parent.signal.throwIfAborted();
  } catch (error) {
    preparation?.close();
    await stop(error).catch(() => undefined);
    throw error;
  } finally {
    // What it still reads ends with the statement.
    const left = settled();
    if (left === undefined) unfollow();
    else void trackSizing(parent.signal, left.finally(unfollow));
  }
}

function heldBy(grants: ReadonlySet<Grant>): number {
  let bytes = 0;
  for (const grant of grants) bytes += grant.held;
  return bytes;
}

export const memoryExceeded = (message: string) =>
  new ExecutionError(`${message}: out of memory`, "MINNOW_MEMORY_EXCEEDED", "53200");

/**
 * Refuses a required single-row expression or result step: `overCap: true` when the statement alone
 * needs more than the cap can give it, else retryable, because other queries, open cursors, an
 * evictable cache, full browser storage, or (`flushServes`) unflushed recent rows the statement
 * reads hold memory whose release can serve the step.
 */
export function throwExpressionAdmissionError(
  runtime: QueryRuntime,
  grant: Grant,
  label: string,
  bytes: number,
  ownNeed: number,
  borrowBytes: number,
  allowBoundedExtra: boolean,
  statementFloor = 0,
  allowProgress = true,
  flushServes = runtime.hasMemorySegmentScan,
): never {
  const permanent = runtime.governor.permanentBytes ?? 0;
  const passing = runtime.governor.passingBytes ?? 0;
  const ordinaryUsable = Math.max(
    0,
    runtime.governor.capBytes - runtime.governor.reserveBytes - permanent,
  );
  const maxProgress =
    allowProgress && grant instanceof ReservedGrant && (allowBoundedExtra || !grant.bounded)
      ? (grant.progress?.capacity ?? 0)
      : 0;
  // A single growth step can reach ordinaryUsable via reclaimRoom/growRequiredExtra, plus
  // maxProgress via grant.borrow() only when the shortfall fits in maxProgress, or a small loan
  // from the reserve (`borrowForRequiredStep`).
  const lent = allowProgress && grant instanceof ReservedGrant ? REQUIRED_STEP_LOAN_BYTES : 0;
  const effectiveProgress =
    borrowBytes <= maxProgress ? maxProgress : borrowBytes <= lent ? lent : 0;
  const grantCap = Math.min(
    Math.max(0, runtime.governor.capBytes - permanent),
    ordinaryUsable + effectiveProgress,
  );
  const ownQueryHeld = runtime.ownHeldBytes;
  const otherWork =
    runtime.governor.otherWorkHeldBytes?.(runtime.waitingHoldings()) ??
    Math.max(0, runtime.governor.usedBytes - permanent - ownQueryHeld);
  const evictableCache = runtime.governor.evictableCacheBytes ?? 0;
  const ownStatementNeed = Math.max(ownQueryHeld - grant.held + ownNeed, statementFloor);
  const physicalFree = Math.max(0, runtime.governor.capBytes - runtime.governor.usedBytes);
  const ordinaryFree = Math.max(
    0,
    runtime.governor.capBytes -
      runtime.governor.reserveBytes -
      (runtime.governor.usedBytes - (runtime.governor.loanedBytes ?? 0)),
  );
  const available = Math.min(physicalFree, ordinaryFree + effectiveProgress);
  const boundedBlocked = !allowBoundedExtra && grant instanceof ReservedGrant && grant.bounded;
  const flushReclaimable = flushServes ? runtime.memoryScanHeldBytes : 0;
  if (
    boundedBlocked ||
    ownNeed > grantCap ||
    statementFloor > grantCap ||
    (otherWork === 0 && evictableCache === 0) ||
    ownStatementNeed - flushReclaimable > grantCap ||
    available + evictableCache + otherWork + flushReclaimable < borrowBytes
  ) {
    if (!boundedBlocked && passing > 0) {
      const permanentWithoutPassing = Math.max(0, permanent - passing);
      const ordinaryWithoutPassing = Math.max(
        0,
        runtime.governor.capBytes - runtime.governor.reserveBytes - permanentWithoutPassing,
      );
      const grantCapWithoutPassing = Math.min(
        Math.max(0, runtime.governor.capBytes - permanentWithoutPassing),
        ordinaryWithoutPassing + effectiveProgress,
      );
      if (
        ownNeed <= grantCapWithoutPassing &&
        statementFloor <= grantCapWithoutPassing &&
        ownStatementNeed - flushReclaimable <= grantCapWithoutPassing &&
        available + evictableCache + otherWork + flushReclaimable + passing >= borrowBytes
      ) {
        throw new MemoryAdmissionError(label, bytes, available, STORAGE_FULL_HOLDS);
      }
    }
    throw deterministicAdmissionError(
      label,
      Math.max(ownNeed, ownStatementNeed),
      grantCap,
      "needs more memory than the cap admits beside its own statement: plan smaller batches",
    );
  }
  throw new BesideOthersError(label, bytes, available);
}

/**
 * The first grant of an inner plan's result. While an outer inner plan runs it may not wait.
 */
export async function admitInner(
  parent: QueryRuntime,
  slot: number,
  options: { readonly label: string; readonly minimumBytes: number; readonly spillable: boolean },
): Promise<Grant> {
  const { governor } = parent.request;
  if (parent.hasActiveInitPlans()) {
    const grant = governor.tryAdmit(options);
    if (grant === null) throw new NestedInitPlanWouldWait(slot);
    return grant;
  }
  const [grant] = await admitWorkingSet(governor, {
    label: options.label,
    includesProgress: true,
    signal: parent.signal,
    holdings: () => parent.heldWhileWaiting(),
    grants: [options],
  });
  if (grant === undefined) throw new TypeError("An admission without a grant");
  return grant;
}

/** What a captured scalar takes at least: any value of fixed width. */
const SCALAR_BYTES = 512;

/**
 * Evaluates one uncorrelated initPlan scalar subquery before the outer operator starts,
 * enforcing PostgreSQL cardinality (0 rows -> NULL, 1 row -> value, >= 2 rows -> 21000)
 * and charging the buffered scalar value to the memory governor with zero leaked bytes.
 */
export async function runInitPlan(parent: QueryRuntime, inner: InnerPlan): Promise<void> {
  const { slot } = inner;
  parent.signal.throwIfAborted();
  const fast = inner.tryFastScalar?.(parent);
  if (fast === "ok") return;
  if (fast !== undefined && fast !== "bail" && (await fast) === "ok") return;
  const type = parent.plan.parameters[slot];
  if (type === undefined) throw new TypeError("Missing initPlan parameter slot type");
  const label = `query#${String(parent.request.queryId)}/init#${String(slot)}`;
  let deferred = new DeferredGrant(`${label}/result`);

  const capture: {
    count: number;
    bytes: number;
    pool: Pool | null;
    store: ColumnStore | null;
  } = { count: 0, bytes: SCALAR_BYTES, pool: null, store: null };
  let pending: Promise<void> = Promise.resolve();
  const closeCaptured = () => {
    capture.store?.close();
    capture.store = null;
    capture.pool?.close();
    capture.pool = null;
  };
  const sink: ProgramSink = {
    push(batch: Batch, transfer?: Transfer) {
      parent.signal.throwIfAborted();
      const count = batch.selection?.count ?? batch.length;
      if (count === 0) {
        transfer?.release();
        return "ready";
      }
      if (capture.count + count > 1) {
        transfer?.release();
        throw new CardinalityError();
      }
      capture.count = 1;
      const row = batch.selection?.rows[0] ?? 0;
      const col = batch.columns[0];
      if (!col) {
        transfer?.release();
        throw new TypeError("initPlan produced no column");
      }
      const view = sortRowView(col, row);
      pending = (async () => {
        try {
          const pool = (capture.pool = new Pool(new Charge(deferred), 0));
          const store = (capture.store = new ColumnStore([type], pool, {
            chunkRows: 1,
            targetBytes: 65536,
          }));
          const need = Math.max(SCALAR_BYTES, store.appendNeed([view], 0) + 128);
          capture.bytes = need;
          await ensurePoolRoom(pool, deferred, need, parent.signal);
          if (store.append([view], null, 0, 1) !== 1)
            throw new ExecutionError(
              "initPlan scalar value exceeded admitted memory",
              "MINNOW_MEMORY_EXCEEDED",
              "53200",
            );
        } finally {
          transfer?.release();
        }
      })();
      return "blocked";
    },
    ready: () => pending,
    finish: () => pending,
    abort() {
      /* Cleanup happens in finally below. */
    },
    async suspendBudget() {
      await pending;
    },
    resumeBudget() {
      /* No-op: scalar capture holds at most one row. */
    },
  };

  let keepDeferred = false;
  try {
    await runInnerPlan(parent, inner, label, {
      sink,
      result: () => deferred,
      least: SCALAR_BYTES,
      grants: () => [deferred],
      started: () => capture.count > 0,
      settled: () => pending,
      discard() {
        closeCaptured();
        deferred.close();
      },
      open() {
        capture.count = 0;
        capture.bytes = SCALAR_BYTES;
        pending = Promise.resolve();
        deferred = new DeferredGrant(`${label}/result`);
      },
    });

    if (capture.count === 0) {
      closeCaptured();
      deferred.close();
      const nullGrant = await admitInner(parent, slot, {
        label: `${label}/scalar`,
        minimumBytes: SCALAR_BYTES,
        spillable: false,
      });
      if (!nullGrant.allocate(SCALAR_BYTES)) {
        nullGrant.close();
        throw new ExecutionError(
          "initPlan scalar value exceeded admitted memory",
          "MINNOW_MEMORY_EXCEEDED",
          "53200",
        );
      }
      parent.setInitPlanValue(
        slot,
        { vector: nullParameter(type), bytes: SCALAR_BYTES },
        nullGrant,
        () => {
          nullGrant.free(SCALAR_BYTES);
        },
      );
      return;
    }

    const store = capture.store;
    const vec = store?.vectors()[0];
    if (!store || !vec) throw new TypeError("Missing captured initPlan scalar value");
    const exactNeed = Math.max(SCALAR_BYTES, capture.bytes);
    // Try transferring the single scalar row onto a tight exact-sized grant so the
    // sub-plan's result progress lane is freed immediately. Under a very tight cap where
    // two copies cannot coexist, retain the already-admitted deferred grant shrunk to exact use.
    const tightGrant = parent.request.governor.tryAdmit({
      label: `${label}/scalar`,
      minimumBytes: exactNeed,
      spillable: false,
    });
    if (tightGrant !== null) {
      let tightPool: Pool | null = null;
      let tightStore: ColumnStore | null = null;
      try {
        tightPool = new Pool(new Charge(tightGrant), exactNeed);
        tightStore = new ColumnStore([type], tightPool, {
          chunkRows: 1,
          targetBytes: exactNeed,
        });
        if (tightStore.append([vec], null, 0, 1) === 1) {
          const copied = tightStore.vectors()[0];
          if (!copied) throw new TypeError("Missing copied initPlan scalar");
          closeCaptured();
          deferred.close();
          const ownedStore = tightStore;
          const ownedPool = tightPool;
          parent.setInitPlanValue(slot, { vector: copied, bytes: exactNeed }, tightGrant, () => {
            ownedStore.close();
            ownedPool.close();
          });
          return;
        }
      } catch {
        // Fall through to retaining the already-admitted deferred grant.
      }
      tightStore?.close();
      tightPool?.close();
      tightGrant.close();
    }
    capture.pool?.trimStep();
    releaseIdle(deferred);
    keepDeferred = true;
    parent.setInitPlanValue(slot, { vector: vec, bytes: exactNeed }, deferred, closeCaptured);
  } catch (error) {
    if (!keepDeferred) {
      closeCaptured();
      deferred.close();
    }
    throw error;
  }
}
