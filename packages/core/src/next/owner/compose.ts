import { LiveRuntime } from "../live/runtime.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { attachConstEval } from "../lower/active-const-eval.js";
import { evalConstScalar } from "./const-eval.js";
import { withAddedDefault } from "./added-default.js";
import type { OwnerSnapshotOperations } from "./snapshot-connection.js";
import { statementRuleReach } from "../exec/statement-reach.js";
import {
  checkPlan,
  executeNativeCommand,
  NativeRefusal,
  rowHooksRefusal,
} from "./native-command.js";
import { triggerBatchPlan, type TriggerBatchPlan } from "./trigger-batch-plan.js";
import {
  BatchMemoryError,
  LEAST_BATCH_ROWS,
  ROW_BY_ROW_ROWS,
  TriggerBatches,
  type TriggerBatchOptions,
  triggerBatchTuning,
  triggerBatchWork,
} from "./trigger-batches.js";
import { EarlyInsertRefusal } from "../write/referential-order.js";
import { ActionsTogetherError, StatementImpl, type RowLimit } from "../write/transaction.js";
import { inspectReply, type OwnedAdminReply } from "./admin-reply.js";
import { resolveKeys } from "./resolve-keys.js";
import {
  checkTarget,
  mergeKeys,
  referenceUpdates,
  takeSource,
  type MergedRows,
  type MergeKeys,
  type MergeUpdate,
} from "./merge-keys.js";
import {
  followBatchKeys,
  followKeys,
  followKeysBytes,
  keyLiteral,
  type CurrentKey,
} from "./follow-keys.js";
import { batchInputMinimumBytes } from "../exec/batch-input.js";
import { followedReferences, keyTypes, tablesInKeys } from "../write/key-forwards.js";
import { need } from "../write/bytes.js";
import {
  constantUses,
  followedBody,
  keyUses,
  rewritten,
  rewrittenBody,
  withViews,
  type FollowedBodies,
  type FollowedBody,
  type KeyUse,
  type KeyUses,
} from "../lower/key-uses.js";
import { forwardsOf, type KeyForwards } from "../access/key-forwards.js";
import type { MaybePromise } from "../access/key-index.js";
import type { KeyChangeView } from "../live/key-stream.js";
import { describeCatalog, catalogDescriptionBytes } from "./catalog-description.js";
import { describeExplain, explainDescriptionBytes } from "./explain-description.js";
import { StatementRules } from "../exec/statement-rules.js";
import { QueryCancelledError, UnsupportedPlanError } from "../exec/errors.js";
import { registerRowHooks, rowHooksFor } from "../exec/row-hooks.js";
import { RunningReads, startingOver, type StartingOver } from "./starting-over.js";
import type { ModifyRel } from "../exec/modify-returning.js";
import { withOldRow } from "./old-row.js";
import { rowHooksTuning, rowHookTables, rowTriggerHooks } from "./row-trigger-hooks.js";
import type { FlatVector } from "../vector/vector.js";
import { INT64_MAX, INT64_MIN, type PhysicalType } from "../types.js";
import { triggersNeedOldRow, type TriggerBody } from "../access/trigger-def.js";
/**
 * The composition root's engine: `OwnerEngine` and `EngineSession` (engine.ts) over the planner
 * port (planner.ts), the executor (exec/executor.ts) and the write path
 * (access/write-path.ts). The protocol server (server.ts) drives it; nothing here knows about
 * ports, frames on the wire or the ledger's routing.
 *
 * ## What a statement does, by kind and session state
 * | Statement         | Autocommit (session idle)                                  | Inside a transaction                         |
 * | ----------------- | ---------------------------------------------------------- | -------------------------------------------- |
 * | query             | pin a read snapshot, execute, release after `executed`      | a retained write transaction's statement view; otherwise the read-only pin |
 * | modify            | begin (writer slot) → statement → execute (`atCommit`) → `executed` → `commit()` → durable (strict) → `acknowledgeCommit()` | statement → execute (`atExecuted`) |
 * | ddl               | begin → statement → `changeCatalog` → `end` → follow-up → commit | statement → `changeCatalog` → `end`   |
 * | BEGIN / COMMIT / ROLLBACK / SAVEPOINT … | session transaction state (below)    |                                              |
 * | SHOW / SET        | a one-row result / nothing                                  | same                                         |
 *
 * ## Session transaction state (PostgreSQL's)
 * - `idle` → BEGIN → `open`. A read-write BEGIN takes the writer slot at once; BEGIN READ ONLY
 *   takes no snapshot: its first statement that needs one pins it for the whole transaction, as
 *   PostgreSQL does (`#takeSnapshot`; `pinSnapshot` pins it at once).
 * - A failing statement inside `open` → `failed` (25P02 for every later statement) until ROLLBACK,
 *   or ROLLBACK TO a savepoint, which reopens it. COMMIT of a failed transaction rolls back and
 *   reports `ROLLBACK`, as PostgreSQL does.
 * - The idle timeout (`expire`) rolls back → `timedOut`: every statement fails with
 *   `TransactionIdleTimeoutError` until ROLLBACK (succeeds) or COMMIT (fails, commits nothing);
 *   either ends it.
 *
 * ## The commit boundary
 * `Run.reachedCommit` turns true just before `WriteTransaction.commit()` is called. Before it, the
 * run's signal aborts it (the execution cancels, the transaction rolls back); from it on the
 * signal is ignored. If an autocommit commit is refused cleanly with `MemoryAdmissionError` before
 * any WAL append or sequence side-effect and retries once after idle-writer reclaim, `reachedCommit`
 * resets to false until the retry reaches commit.
 *
 * ## The synchronous point read
 * `runNow` serves a `pointRead` query in an idle session (or a read-only transaction) inside the
 * call: pin, bind, `execute`; when the executor reports `state === "executed"` on return and the
 * delivery rule needs no wait, it polls the frames, releases the pin and returns them. Otherwise
 * the started execution continues as an ordinary `Run`: nothing is executed twice.
 */
import { ftsValue, FTS_WORKSPACE_BYTES } from "../exec/fts-value.js";
import { ftsSemantics } from "../fts-config.js";
import type { CatalogView, ColumnDef, TableDef } from "../access/catalog.js";
import type { AnyTable, SchemaDefinition, MigrationPlan } from "../../engine/schema.js";
import {
  deserializeSchema,
  serializeMigrationSteps,
  type WireMigrationStep,
  type WireSchema,
} from "../../engine/schema-wire.js";
import { migrateCatalog, type MigrationOptions } from "./catalog-migration.js";
import { inspectCatalog } from "../lower/catalog-schema.js";
import {
  ConstraintError,
  RepeatedTargetError,
  type ReferentialActions,
  type Statement,
  type StatementForwarding,
  type TableRules,
} from "../access/modify.js";
import type { Snapshot } from "../access/snapshot.js";
import type {
  Savepoint,
  SequenceAccess,
  WritePath,
  WriteTransaction,
} from "../access/write-path.js";
import {
  EXECUTOR_COSTS,
  type BatchInput,
  type Execution,
  type ExecutionSummary,
  type Executor,
  type PreparedPlan,
  type SequenceSession,
} from "../exec/executor.js";
import { PlanningError } from "../lower/errors.js";
import { nullLiteral } from "../lower/literals.js";
import { resultColumn } from "../lower/result.js";
import { createExecutor } from "../exec/create.js";
import { compileFastPoint } from "../exec/fast-point.js";
import { bindParameter } from "../exec/parameters.js";
import { compileTableRules } from "../exec/rules.js";
import { ResultChannel, type ResultFrame, type ResultStream } from "../exec/result.js";
import type { ChunkReads } from "../exec/scan.js";
import type { ExecutorCosts } from "../ir/costs.js";
import type { OutputColumn, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import {
  bindParameterized,
  type ParameterizedPlan,
  type NotParameterizable,
} from "../lower/parameterize.js";
import {
  failedPrepareTakesSnapshot,
  failedStatementTakesSnapshot,
} from "../lower/snapshot-rule.js";
import { statisticsDrifted, type PlanningStatistics } from "../lower/statistics.js";
import type { Grant, LentHoldings, MemoryGovernor, StatementHoldings } from "../memory/governor.js";
import { ReturnPool } from "../exec/return-pool.js";
import type { SpillService } from "../spill/contract.js";
import {
  PG_EPOCH_UNIX_MICROS,
  TIMESTAMP_END,
  TIMESTAMP_MIN,
  timestampFromDate,
} from "../temporal.js";
import type { LoweredRowLocking, TransactionModes } from "../lower/lowerer.js";
import {
  changedTransactionModes,
  guardedSequences,
  type AppliedTransactionModes,
} from "./transaction-modes.js";
import { RuleCache } from "./rule-cache.js";
import { PlanCache } from "./plan-cache.js";
import {
  bindLiveGate,
  createLiveGateEvaluator,
  type BoundLiveGate,
  type CachedPlanGate,
} from "../exec/live-gate-eval.js";
import type {
  EngineSession,
  LiveGateEvaluator,
  LiveQueryGate,
  OwnerEngine,
  PlannedStatement,
  Run,
  RunContext,
  RunOutcome,
  SyncRun,
} from "./engine.js";
import {
  InFailedTransactionError,
  NoActiveTransactionError,
  SavepointNotFoundError,
  ReadOnlyTransactionError,
  SequenceStateError,
  TransactionIdleTimeoutError,
} from "./errors.js";
import type { WireInputColumn } from "./frame.js";
import type { OwnerLedger } from "./outcomes.js";
import type {
  LoweredModify,
  LoweredQuery,
  LoweredStatement,
  StatementPlanner,
  PlannerContext,
} from "./planner.js";
import {
  DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS,
  type TransactionState,
  type BatchWrite,
  type WireColumnMeta,
  type WireUpsertConflictWhere,
  type WireValue,
  type ResolvedKeys,
} from "./protocol.js";

export interface ComposeOptions {
  readonly snapshots?: OwnerSnapshotOperations;
  /** Native composition closes sessions/spaces only after the path and all caches. */
  readonly closeStorage?: () => Promise<void>;
  /** Lowering (lower/create.ts `createLowerer()`), or a test double of its shape. */
  readonly planner: StatementPlanner;
  /**
   * The planning statistics lowering costs plans with (lower/statistics.ts), read synchronously
   * per table from the write path. Default: reads `writePath.statistics`.
   */
  readonly statistics?: PlanningStatistics;
  /** The executor's per-row costs the cost model reads; default the executor's own. */
  readonly costs?: ExecutorCosts;
  /** Real operator executor by default; protocol fixtures may inject a synthetic executor. */
  readonly executor?: Executor;
  readonly writePath: WritePath;
  readonly governor: MemoryGovernor;
  readonly spill: SpillService;
  readonly reads: ChunkReads;
  /**
   * The executor's row rules for a table at a catalog version. Default: exec `compileTableRules`
   * over the planner's `lowerTableRules`, cached by catalog identity (rule-cache.ts); the
   * composition passes them to every write statement.
   */
  readonly rules?: (catalog: CatalogView, tableId: number) => TableRules;
  /** Device clock in ms (the statement clock and the ledger's). */
  readonly now?: () => number;
  /** Shared templates, refusal markers and full-text plans retained across catalogs; default 512. */
  readonly planCacheSize?: number;
  /** Maximum retained plan/key/marker bytes; default 4 MiB. Zero disables retention. */
  readonly planCacheBytes?: number;
  /** The idle-transaction timeout the server applies (reported in errors). */
  readonly transactionIdleTimeoutMs?: number;
}

/** Public lowering strengths, rendered as SQL in an admission error. */
const ROW_LOCK_COMMANDS: Readonly<Record<Exclude<LoweredRowLocking, "none">, string>> = {
  keyShare: "SELECT FOR KEY SHARE",
  share: "SELECT FOR SHARE",
  noKeyUpdate: "SELECT FOR NO KEY UPDATE",
  update: "SELECT FOR UPDATE",
};
const EMPTY_PIN_OPTIONS: Readonly<{ atLeastLsn?: number }> = {};

const DEFAULT_TRANSACTION_MODES: AppliedTransactionModes = {
  readOnly: false,
  isolation: "repeatable read",
  deferrable: false,
};
type CachedPlan =
  | PlannedStatement
  | NotParameterizable
  | {
      readonly kind: "parameterized";
      readonly template: ParameterizedPlan;
      readonly planned: PlannedStatement;
    };
function boundParameters(
  statement: PlannedStatement,
  params: readonly WireValue[],
): readonly WireValue[] {
  const binding = statement.parameterization;
  // The public binder appends only number/bigint/string literals to these wire values.
  return binding === undefined
    ? params
    : (bindParameterized(binding.template, binding.text, params) as WireValue[]);
}

const toOutputColumns = (columns: readonly WireColumnMeta[]): OutputColumn[] =>
  columns.map((column) => ({ name: column.name, type: column.type, nullable: column.nullable }));

/** A finished stream with no frames: statements without rows. */
function emptyStream(): ResultStream {
  const channel = new ResultChannel([]);
  channel.end();
  return channel;
}

/** A run whose beginning is still being prepared; it changes nothing itself. */
function deferredRun(columns: readonly WireColumnMeta[], beginning: Promise<Run>): Run {
  const stream = new DeferredStream(toOutputColumns(columns));
  const run = makeRun(stream, false, columns);
  run.done = beginning.then(
    (begun) => {
      if (begun.columns !== undefined) run.columns = begun.columns;
      if (begun.catalogVersion !== undefined) run.catalogVersion = begun.catalogVersion;
      stream.attach(begun.results);
      return begun.done;
    },
    (error: unknown) => {
      stream.fail(error);
      throw error;
    },
  );
  run.done.catch(() => undefined);
  run.cleaned = beginning.then(
    (begun) => begun.cleaned,
    () => undefined,
  );
  return run;
}

/** A statement as it runs. */
interface Bound<Lowered> {
  readonly lowered: Lowered;
  readonly params: readonly WireValue[];
  /** True when at least one key named by this query resolved through a stored forward at its snapshot. */
  readonly hasForwards?: boolean;
  /** A batch write's rows, when they are not the caller's, and what gives back their memory. */
  readonly input?: BatchInput | undefined;
  readonly release?: () => void;
}
/**
 * The statement with the current keys in place of the retired ones it names, at a read's snapshot
 * or at a statement of the writing transaction; null when it can name none.
 */
type Follow<Lowered> = (view: Snapshot, writer: boolean) => Promise<Bound<Lowered>> | null;

/** An autocommit write whose statement runs. */
interface StartedWrite {
  readonly executed: Promise<{
    command: string;
    rowCount: number | null;
    counts: Record<string, number> | null;
    tables: readonly number[];
  }>;
  readonly results?: ResultStream;
  /** Updated output columns if the statement re-lowered against `tx.catalog`. */
  readonly columns?: readonly WireColumnMeta[];
  /** Catalog version the statement actually lowered against. */
  readonly catalogVersion?: number;
  readonly acknowledge: () => void;
  readonly abort: (reason: unknown) => void;
  /** The statement's execution has given back its resources (`Run.cleaned`). */
  readonly settled?: () => Promise<void>;
  /** Grants/pins held by the execution across `tx.commit()` (autocommit `atCommit` RETURNING). */
  readonly holdings?: () => StatementHoldings;
  /** True if the execution advanced/observed any non-transactional sequence LSN. */
  readonly usedSequence?: () => boolean;
  /** `NativeRun.refused`. */
  readonly refused?: () => boolean;
}

/** What is left of a `mergeKey` once the source row is gone. */
interface Merged {
  readonly rows: MergedRows;
  readonly updates: readonly MergeUpdate[];
}

interface Followed {
  readonly statement: PlannedStatement;
  readonly params: readonly WireValue[];
  readonly hasForwards?: boolean;
}
const kindChanged = () => new PlanningError("Statement kind changed after catalog update", "0A000");
function boundQuery({ statement, params, hasForwards }: Followed): Bound<LoweredQuery> {
  const { lowered } = statement;
  if (lowered.kind !== "query") throw kindChanged();
  return {
    lowered,
    params: boundParameters(statement, params),
    ...(hasForwards === true ? { hasForwards: true } : {}),
  };
}
/** Tables whose key forwards can resolve any key comparison in `uses` (including FK parents). */
function forwardedTablesOf(catalog: CatalogView, uses: readonly KeyUse[]): ReadonlySet<number> {
  const roots: number[] = [];
  for (const { tableId, columnIds } of uses) {
    roots.push(tableId);
    const table = catalog.table(tableId);
    if (table !== undefined) {
      for (const { parent } of followedReferences(catalog, table, columnIds)) roots.push(parent.id);
    }
  }
  return tablesInKeys(catalog, roots);
}
function boundModify({ statement, params }: Followed): Bound<LoweredModify> {
  const { lowered } = statement;
  if (lowered.kind !== "modify") throw kindChanged();
  return { lowered, params: boundParameters(statement, params) };
}

/** One frame of text values, for SHOW. */
function oneTextRow(column: WireColumnMeta, value: string): ResultStream {
  const channel = new ResultChannel(toOutputColumns([column]));
  const bytes = new TextEncoder().encode(value);
  const payload = {
    rowCount: 1,
    dictionaries: [],
    columns: [
      {
        form: "flat" as const,
        length: 1,
        validity: null,
        data: { layout: "varlen" as const, bytes, offsets: Int32Array.of(0, bytes.length) },
      },
    ],
  };
  channel.offer({ payload, requiresLsn: 0, free: () => undefined });
  channel.end();
  return channel;
}

/**
 * A result stream available before its execution exists (a write waits for the writer slot
 * first): it forwards to the execution's stream once attached.
 */
export class DeferredStream implements ResultStream {
  columns: readonly OutputColumn[];
  #target: ResultStream | null = null;
  #failure: unknown = null;
  #failed = false;
  #cancelled: { reason: unknown } | null = null;
  #onCancel: ((reason: unknown) => void) | null = null;
  #paced = false;
  #waiting: Array<() => void> = [];

  constructor(columns: readonly OutputColumn[]) {
    this.columns = columns;
  }

  /** Updates column metadata when an autocommit statement re-lowers against a newer catalog. */
  setColumns(columns: readonly OutputColumn[]): void {
    if (this.#target === null) this.columns = columns;
  }

  /** Attaches the stream once; later calls are ignored. */
  attach(target: ResultStream): void {
    if (this.#target !== null || this.#failed) return;
    this.#target = target;
    this.#onCancel = null;
    if (this.#paced) target.pacedByCaller?.();
    if (this.#cancelled !== null) target.cancel(this.#cancelled.reason);
    this.#wake();
  }

  /** Forwards pre-attachment cancellations to the active attempt (`#autocommit`). */
  setCancelHook(hook: ((reason: unknown) => void) | null): void {
    this.#onCancel = hook;
    if (this.#cancelled !== null && hook !== null) hook(this.#cancelled.reason);
  }

  get isCancelled(): boolean {
    return this.#cancelled !== null;
  }

  fail(error: unknown): void {
    if (this.#target !== null) return;
    this.#onCancel = null;
    this.#failed = true;
    this.#failure = error;
    this.#wake();
  }

  #wake(): void {
    for (const wake of this.#waiting.splice(0)) wake();
  }

  poll(): ResultFrame | null | undefined {
    if (this.#target !== null) return this.#target.poll();
    if (this.#failed) throw this.#failure;
    return undefined;
  }

  async next(): Promise<ResultFrame | null> {
    while (this.#target === null && !this.#failed)
      await new Promise<void>((resolve) => this.#waiting.push(resolve));
    if (this.#target === null) throw this.#failure;
    return this.#target.next();
  }

  cancel(reason?: unknown): void {
    if (this.#target !== null) this.#target.cancel(reason);
    else {
      this.#cancelled ??= { reason };
      this.#onCancel?.(reason);
    }
  }

  pacedByCaller(): void {
    if (this.#target !== null) this.#target.pacedByCaller?.();
    else this.#paced = true;
  }
}

class Sequences implements SequenceSession {
  readonly #current = new Map<number, bigint>();
  #last: bigint | null = null;

  current(sequenceId: number): bigint {
    const value = this.#current.get(sequenceId);
    if (value === undefined) throw new SequenceStateError("currval", sequenceId);
    return value;
  }

  last(): bigint {
    if (this.#last === null) throw new SequenceStateError("lastval", null);
    return this.#last;
  }

  record(sequenceId: number, value: bigint): void {
    this.#current.set(sequenceId, value);
    this.#last = value;
  }
}

/** µs since 2000-01-01 (temporal.ts) for a device time in ms. */
const statementTimeOf = (ms: number): bigint =>
  BigInt(Math.trunc(ms)) * 1000n - PG_EPOCH_UNIX_MICROS;

function countsOf(
  summary: Pick<ExecutionSummary, "rowCount">,
  lowered: LoweredModify,
  catalog: CatalogView,
): Record<string, number> {
  const table = lowered.writes[0];
  const name = table === undefined ? "rows" : (catalog.table(table)?.name ?? String(table));
  return { [name]: summary.rowCount };
}

/**
 * A map of affected rows per table, with no prototype: a table may be named "constructor" or
 * "__proto__", and its count must start from nothing rather than from an inherited member.
 */
function countMap(from?: Readonly<Record<string, number>>): Record<string, number> {
  return Object.assign(Object.create(null) as Record<string, number>, from);
}

export interface MemoryStats {
  readonly usedBytes: number;
  readonly capBytes: number;
  readonly peakBytes: number;
  readonly reserveBytes: number;
  readonly permanentBytes: number;
  readonly loanedBytes: number;
  readonly waitingRequests: number;
  readonly waitingBytes: number;
  readonly retainedBytes: number;
  readonly cacheResidentBytes: number;
  readonly memtableBytes: number;
  readonly frozenMemtableBytes: number;
  readonly borrowedChunkBytes: number;
  readonly queues: {
    readonly loans: number;
    readonly reads: number;
    readonly holders: number;
    readonly session: number;
    readonly admissions: number;
    readonly turnstile: number;
  };
}

/** Structured-clone-safe migration result crossing the worker/owner wire boundary. */
export interface WireMigrationPlan {
  readonly steps: readonly WireMigrationStep[];
}

const MIGRATE_LITERAL_REF_KEY = "$minnowLiteralRef";

function decodeMigrateLiteral(value: unknown, literals: readonly WireValue[]): unknown {
  if (
    typeof value === "object" &&
    value !== null &&
    !Array.isArray(value) &&
    Object.hasOwn(value, MIGRATE_LITERAL_REF_KEY)
  ) {
    const keys = Object.keys(value);
    const rawIndex = (value as Record<string, unknown>)[MIGRATE_LITERAL_REF_KEY];
    if (
      keys.length === 1 &&
      typeof rawIndex === "number" &&
      Number.isSafeInteger(rawIndex) &&
      rawIndex >= 0 &&
      rawIndex < literals.length
    ) {
      return literals[rawIndex];
    }
    throw new TypeError("Invalid migrate schema literal reference");
  }
  return value;
}

function decodeWireColumnLiterals(columns: unknown, literals: readonly WireValue[]): void {
  if (typeof columns !== "object" || columns === null || Array.isArray(columns)) return;
  for (const rawColumn of Object.values(columns as Record<string, unknown>)) {
    if (typeof rawColumn !== "object" || rawColumn === null || Array.isArray(rawColumn)) continue;
    const column = rawColumn as Record<string, unknown>;
    const defaultSpec = column.defaultSpec;
    if (
      typeof defaultSpec === "object" &&
      defaultSpec !== null &&
      !Array.isArray(defaultSpec) &&
      (defaultSpec as { kind?: unknown }).kind === "literal" &&
      Object.hasOwn(defaultSpec, "value")
    ) {
      (defaultSpec as { value: unknown }).value = decodeMigrateLiteral(
        (defaultSpec as { value: unknown }).value,
        literals,
      );
    }
    if (Object.hasOwn(column, "nativeDefaultValue")) {
      column.nativeDefaultValue = decodeMigrateLiteral(column.nativeDefaultValue, literals);
    }
    if (Object.hasOwn(column, "backfillValue")) {
      column.backfillValue = decodeMigrateLiteral(column.backfillValue, literals);
    }
    if (Object.hasOwn(column, "nativeBackfillValue")) {
      column.nativeBackfillValue = decodeMigrateLiteral(column.nativeBackfillValue, literals);
    }
  }
}

function decodeWireSchema(schemaJson: string, literals: readonly WireValue[]): WireSchema {
  let parsed: unknown;
  try {
    parsed = JSON.parse(schemaJson);
  } catch (error) {
    throw new TypeError("Invalid migrate schema payload", { cause: error });
  }
  if (
    typeof parsed !== "object" ||
    parsed === null ||
    !Array.isArray((parsed as { tables?: unknown }).tables) ||
    ((parsed as { views?: unknown }).views !== undefined &&
      !Array.isArray((parsed as { views?: unknown }).views))
  )
    throw new TypeError("Invalid migrate schema structure");
  for (const table of (parsed as { tables: unknown[] }).tables) {
    if (typeof table === "object" && table !== null && !Array.isArray(table)) {
      decodeWireColumnLiterals((table as { columns?: unknown }).columns, literals);
    }
  }
  const views = (parsed as { views?: unknown[] }).views;
  if (views !== undefined) {
    for (const view of views) {
      if (typeof view === "object" && view !== null && !Array.isArray(view)) {
        decodeWireColumnLiterals((view as { columns?: unknown }).columns, literals);
      }
    }
  }
  return parsed as WireSchema;
}

/** Owner-local schema entry point; the transport client remains a separate composition. */
export interface CatalogOwnerEngine extends OwnerEngine {
  /** Exclusive replacement only: no session or execution may survive this swap. */
  installWritePath(path: WritePath): void;
  migrate(
    definition: SchemaDefinition<readonly AnyTable[]>,
    options?: MigrationOptions,
  ): Promise<MigrationPlan>;
}
export function composeEngine(options: ComposeOptions): CatalogOwnerEngine {
  return new ComposedEngine(options);
}

class ComposedEngine implements CatalogOwnerEngine {
  createReturnPool(capBytes: number): ReturnPool {
    return new ReturnPool(this.#options.governor, capBytes);
  }
  readonly #options: Omit<ComposeOptions, "writePath"> & {
    writePath: WritePath;
    readonly executor: Executor;
  };
  readonly #now: () => number;
  readonly #plans: PlanCache<CachedPlan>;
  readonly #sessionPlans = new Set<PlanCache<PlannedStatement>>();
  /** Of the statements that ran while a key was retired. */
  readonly #keyUses: PlanCache<{ readonly uses: KeyUses | null }>;
  #statistics: PlanningStatistics;
  /** Compiled table rules for the committed catalog (rule-cache.ts). */
  readonly #rules: RuleCache;
  #prepared = new WeakMap<PhysicalPlan, PreparedPlan>();
  readonly #commitListeners = new Set<(tables: readonly number[]) => void>();
  #queryId = 0;
  #sessionId = 0;
  readonly runningReads = new RunningReads();

  constructor(options: ComposeOptions) {
    attachConstEval(options.planner, evalConstScalar);
    options.writePath.installFtsRenderer?.({
      ...ftsSemantics(),
      workspaceBytes: FTS_WORKSPACE_BYTES,
      render: ftsValue,
    });
    this.#options = { ...options, executor: options.executor ?? createExecutor() };
    // Read at each call: a test may put another clock in place once the database is open.
    this.#now = options.now ?? (() => Date.now());
    this.#statistics = options.statistics ?? {
      table: (tableId) => this.#options.writePath.statistics(tableId),
    };
    this.#rules = new RuleCache(options.governor);
    this.#plans = new PlanCache(options.governor, options.planCacheSize, options.planCacheBytes);
    this.#keyUses = new PlanCache(options.governor, options.planCacheSize, options.planCacheBytes);
  }

  get snapshots(): OwnerSnapshotOperations | undefined {
    return this.#options.snapshots;
  }

  installWritePath(path: WritePath): void {
    this.#plans.clear();
    this.#keyUses.clear();
    this.#rules.clear();
    for (const cache of this.#sessionPlans) cache.close();
    this.#sessionPlans.clear();
    this.#prepared = new WeakMap();
    this.#statistics = this.#options.statistics ?? {
      table: (tableId) => this.#options.writePath.statistics(tableId),
    };
    this.#options.writePath = path;
    path.installFtsRenderer?.({
      ...ftsSemantics(),
      workspaceBytes: FTS_WORKSPACE_BYTES,
      render: ftsValue,
    });
  }

  /**
   * A table's row rules at `catalog`: the composition's override, or lowering's rule expressions
   * compiled by the executor. Cached by catalog identity (rule-cache.ts): the committed catalog's
   * here, a transaction's own schema in `local` (the session's), anything else not at all.
   */
  rules(catalog: CatalogView, tableId: number, local: RuleCache | null = null): TableRules {
    const override = this.#options.rules;
    if (override !== undefined) return override(catalog, tableId);
    const compile = () => {
      const table = catalog.table(tableId);
      if (table === undefined)
        throw new TypeError(`Table ${String(tableId)} is not in the catalog`);
      const expressions = this.#options.planner.lowerTableRules(table, catalog);
      return { rules: compileTableRules(table, catalog.version, expressions), expressions };
    };
    if (catalog === this.#options.writePath.catalog)
      return this.#rules.get(catalog, tableId, compile, true);
    if (local !== null) return local.get(catalog, tableId, compile);
    return compile().rules;
  }

  /** The committed catalog's rule cache (tests). */
  get ruleCache(): RuleCache {
    return this.#rules;
  }

  get databaseId(): bigint {
    return this.#options.writePath.databaseId;
  }

  get durability() {
    return this.#options.writePath.durability;
  }

  get catalogVersion(): number {
    return this.#options.writePath.catalog.version;
  }

  get ledger(): OwnerLedger {
    return this.#options.writePath.ledger;
  }

  get writePath(): WritePath {
    return this.#options.writePath;
  }

  get options(): ComposeOptions {
    return this.#options;
  }

  get statistics(): PlanningStatistics {
    return this.#statistics;
  }

  now(): number {
    return this.#now();
  }

  nextQueryId(): number {
    return ++this.#queryId;
  }

  /** Per plan, for the catalog it last ran against; the stored bodies' plans, per catalog. */
  readonly #triggerBatches = new WeakMap<
    PhysicalPlan,
    { readonly catalog: CatalogView; readonly plan: TriggerBatchPlan | null }
  >();
  readonly #triggerBodies = new WeakMap<CatalogView, Map<TriggerBody, PhysicalPlan | null>>();
  readonly #liveGates = new WeakMap<PhysicalPlan, CachedPlanGate>();

  /** Derives or retrieves the skip gate for `plan` and binds `params`. */
  liveGate(
    plan: PhysicalPlan,
    reads: readonly number[],
    catalog: CatalogView,
    params: readonly WireValue[],
  ): LiveQueryGate | null {
    return bindLiveGate(plan, reads, catalog, params, this.#liveGates);
  }

  /** Per-dispatch evaluator for live-query skip gates. */
  createGateEvaluator(
    maxRows: number,
    charge: { allocate(bytes: number): boolean; free(bytes: number): void },
  ): LiveGateEvaluator {
    const evaluator = createLiveGateEvaluator(maxRows, charge);
    return {
      canSkip: (gate, event) => evaluator.canSkip(gate as BoundLiveGate, event),
      close: () => evaluator.close(),
    };
  }

  /** How the row triggers of `plan` run in batches, or null when it runs row by row. */
  triggerBatchPlan(
    plan: PhysicalPlan,
    catalog: CatalogView,
    rules: (tableId: number) => TableRules,
    bodies: FollowedBodies | null = null,
  ): TriggerBatchPlan | null {
    if (!triggerBatchTuning.enabled) return null;
    // Its plan is good for this statement only.
    if (bodies !== null) return this.#planTriggerBatches(plan, catalog, rules, bodies);
    const known = this.#triggerBatches.get(plan);
    if (known?.catalog === catalog) return known.plan;
    const batches = this.#planTriggerBatches(plan, catalog, rules);
    this.#triggerBatches.set(plan, { catalog, plan: batches });
    return batches;
  }

  #planTriggerBatches(
    plan: PhysicalPlan,
    catalog: CatalogView,
    rules: (tableId: number) => TableRules,
    followed: FollowedBodies | null = null,
  ): TriggerBatchPlan | null {
    let plans = this.#triggerBodies.get(catalog);
    if (plans === undefined || followed !== null) {
      plans = new Map<TriggerBody, PhysicalPlan | null>(plans);
      if (followed === null) this.#triggerBodies.set(catalog, plans);
      else for (const body of followed.keys()) plans.delete(body);
    }
    const known = plans;
    try {
      return triggerBatchPlan(plan, {
        catalog,
        rules,
        defaults: (table) => this.#options.planner.lowerTableRules(table, catalog).defaults ?? [],
        lower: (body) => {
          let lowered = known.get(body);
          if (lowered === undefined) {
            const { sql, catalog: read } = followedBody(followed, body, catalog);
            const result = this.#options.planner.lower(sql, {
              ...this.#context(read),
              parameterTypes: body.bindings.map((binding) => binding.type),
            });
            lowered = result.kind === "modify" ? result.plan : null;
            if (lowered !== null) checkPlan(lowered);
            known.set(body, lowered);
          }
          return lowered;
        },
      });
    } catch {
      return null; // Whatever it is, the row path meets it again and says so.
    }
  }

  nextSessionId(): number {
    return ++this.#sessionId;
  }

  #context(catalog: CatalogView, parameterTypes?: readonly PhysicalType[]): PlannerContext {
    return {
      catalog,
      statistics: this.#statistics,
      costs: this.#options.costs ?? EXECUTOR_COSTS,
      capBytes: this.#options.governor.capBytes,
      ...(parameterTypes === undefined ? {} : { parameterTypes }),
    };
  }

  /** Lowers without caching: plans against uncommitted schema state (session-private). */
  lower(
    text: string,
    catalog: CatalogView,
    parameterTypes?: readonly PhysicalType[],
  ): PlannedStatement {
    return toPlanned(this.#options.planner.lower(text, this.#context(catalog, parameterTypes)));
  }

  /** Where a planned statement compares keys with constants (lower/key-uses.ts). */
  keyUses(statement: PlannedStatement, catalog: CatalogView): KeyUses | null {
    const read = () => keyUses(statement.text, catalog, statement.parameters);
    // Another catalog of the same version is a transaction's own.
    if (catalog !== this.#options.writePath.catalog) return read();
    const key = `${String(catalog.version)}\u0000${statement.text}`;
    let known = this.#keyUses.get(key);
    if (known === undefined) {
      known = { uses: read() };
      this.#keyUses.set(key, known);
    }
    return known.uses;
  }

  #drifted(statement: LoweredStatement): boolean {
    return (
      "basis" in statement &&
      statement.basis.length > 0 &&
      statisticsDrifted(statement.basis, this.#statistics)
    );
  }

  /** Governor-charged cache for batch-write plans (insert, upsert, 1-row keyed update/delete). */
  batchWritePlan(key: string, catalog: CatalogView, build: () => LoweredModify): LoweredModify {
    if (catalog !== this.#options.writePath.catalog) return build();
    const cacheKey = `${String(catalog.version)}\u0000batch\u0000${key}`;
    const cached = this.#plans.get(cacheKey);
    if (
      cached !== undefined &&
      cached.kind !== "parameterized" &&
      cached.kind !== "notParameterizable" &&
      cached.lowered.kind === "modify"
    )
      return cached.lowered;
    const lowered = build();
    this.#plans.set(cacheKey, toPlanned(lowered));
    return lowered;
  }

  /** Public lowering results/markers use normalized keys; raw constants use full text only. */
  plan(
    text: string,
    catalog: CatalogView = this.#options.writePath.catalog,
    parameterTypes?: readonly PhysicalType[],
  ): PlannedStatement {
    const context = this.#context(catalog, parameterTypes);
    const paramTypes =
      context.parameterTypes === undefined ? "[]" : JSON.stringify(context.parameterTypes);
    const prefix = `${String(catalog.version)}\u0000${paramTypes}\u0000`;
    // Fast path for non-parameterizable / literal-free SQL (already cached under its exact text):
    // skips lexing in `parameterize(text)` on warm hits.
    const textKey = `${prefix}text\u0000${text}`;
    const exact = this.#plans.get(textKey);
    if (
      exact !== undefined &&
      exact.kind !== "parameterized" &&
      exact.kind !== "notParameterizable" &&
      !this.#drifted(exact.lowered)
    )
      return exact;
    for (let dml = true; ; dml = false) {
      const parameterized = this.#options.planner.parameterize(text, dml);
      if (parameterized !== null) {
        const key = `${prefix}normalized\u0000${parameterized.key}`;
        let cached = this.#plans.get(key);
        if (cached?.kind === "parameterized" && this.#drifted(cached.template.statement)) {
          this.#plans.delete(key);
          cached = undefined;
        }
        if (
          cached === undefined ||
          (cached.kind !== "parameterized" && cached.kind !== "notParameterizable")
        ) {
          const result = this.#options.planner.lowerParameterized(parameterized, context);
          cached =
            result.kind === "notParameterizable"
              ? result
              : {
                  kind: "parameterized",
                  template: result,
                  planned: toPlanned(result.statement),
                };
          this.#plans.set(key, cached);
        }
        if (cached.kind === "parameterized")
          return {
            ...cached.planned,
            text,
            parameterization: { template: cached.template, text: parameterized },
          };
      }
      if (!dml || parameterized?.dmlSlots === undefined) break;
    }
    if (exact !== undefined) this.#plans.delete(textKey);
    const planned = toPlanned(this.#options.planner.lower(text, context));
    this.#plans.set(textKey, planned);
    return planned;
  }

  prepare(plan: PhysicalPlan): PreparedPlan {
    let prepared = this.#prepared.get(plan);
    if (prepared === undefined) {
      prepared = this.#options.executor.prepare(plan);
      this.#prepared.set(plan, prepared);
    }
    return prepared;
  }

  keyChanges(): KeyChangeView {
    const path = this.#options.writePath;
    const pin = path.pin({ label: "key changes" });
    return {
      last: () => path.keyChanges.last(pin),
      after: (ordinal, options) => path.keyChanges.after(pin, ordinal, options),
      release: () => {
        pin.release();
      },
    };
  }

  durable(lsn: number): Promise<void> | null {
    if (this.#options.writePath.durability === "relaxed") return null;
    return this.#options.writePath.durable(lsn);
  }

  openSession(clientId: string, generation: number, sessionId?: string): EngineSession {
    return new ComposedSession(
      this,
      generation,
      sessionId ?? `${clientId}:${String(this.nextSessionId())}`,
    );
  }

  createPreparedCache() {
    return new PlanCache<{ readonly text: string; readonly planned: PlannedStatement }>(
      this.#options.governor,
      this.#options.planCacheSize,
      this.#options.planCacheBytes,
    );
  }

  privatePlans(): PlanCache<PlannedStatement> {
    const cache = new PlanCache<PlannedStatement>(
      this.#options.governor,
      this.#options.planCacheSize,
      this.#options.planCacheBytes,
    );
    this.#sessionPlans.add(cache);
    return cache;
  }

  closePrivatePlans(cache: PlanCache<PlannedStatement>): void {
    cache.close();
    this.#sessionPlans.delete(cache);
  }

  readonly #bodyUses = new WeakMap<CatalogView, ReadonlyMap<TriggerBody, KeyUses>>();

  /** Where the trigger bodies of `catalog` compare keys with constants that no row binds. */
  bodyKeyUses(catalog: CatalogView): ReadonlyMap<TriggerBody, KeyUses> {
    let known = this.#bodyUses.get(catalog);
    if (known === undefined) {
      const named = new Map<TriggerBody, KeyUses>();
      for (const { statements } of catalog.triggers)
        for (const body of statements) {
          const types = body.bindings.map(({ type }) => type);
          const uses = keyUses(body.sql, catalog, types);
          const constant = uses === null ? null : constantUses(uses);
          if (constant !== null) named.set(body, constant);
        }
      this.#bodyUses.set(catalog, (known = named));
    }
    return known;
  }

  tableRows(tableId: number): number {
    return this.#statistics.table(tableId)?.rowCount ?? 0;
  }

  readSet(statement: PlannedStatement): readonly number[] {
    const lowered = statement.lowered;
    if (lowered.kind !== "query" && lowered.kind !== "modify") return [];
    const { catalog, followsKeys } = this.#options.writePath;
    // (A statement of an older catalog runs again anyway.)
    if (!followsKeys || catalog.version !== statement.catalogVersion) return lowered.reads;
    const uses = this.keyUses(statement, catalog)?.uses ?? [];
    if (uses.length === 0) return lowered.reads;
    // Also before there is a forward: the first one may concern it.
    const named = forwardedTablesOf(catalog, uses);
    return [...lowered.reads, ...[...named].map(forwardsOf)];
  }

  #live: LiveRuntime | null = null;
  /** Runtimes `retireLive` detached whose cleanup is still running: `close` waits for them too. */
  readonly #retiring = new Set<Promise<void>>();
  get live(): LiveRuntime {
    const feed = this.#options.writePath.changes;
    if (feed === undefined)
      throw new TypeError("Native publication feed required for live queries");
    return (this.#live ??= new LiveRuntime(this, this.#options.governor, feed));
  }

  async retireLive(): Promise<void> {
    const live = this.#live;
    if (live === null) return;
    // Detach before waiting: a restore whose connection ended while this cleanup runs no longer
    // holds the reservation, and a subscription a later client opens meanwhile starts on a new
    // runtime, not on this closing one.
    this.#live = null;
    const closing = live.close();
    this.#retiring.add(closing);
    try {
      await closing;
    } finally {
      this.#retiring.delete(closing);
    }
  }

  onCommit(listener: (tables: readonly number[]) => void): () => void {
    const feed = this.#options.writePath.changes;
    if (feed !== undefined)
      return feed.observe((event) =>
        listener(
          event.catalog || event.unknown || event.replacement
            ? []
            : event.tables.slice(0, event.tableCount),
        ),
      );
    this.#commitListeners.add(listener);
    return () => this.#commitListeners.delete(listener);
  }

  committed(tables: readonly number[]): void {
    for (const listener of this.#commitListeners) {
      try {
        listener(tables);
      } catch {
        /* Observers do not own commit outcomes. */
      }
    }
  }

  admin(
    op: string,
    args: readonly WireValue[] = [],
    context?: RunContext,
    session?: EngineSession,
  ): Promise<unknown> {
    if (op === "resolveKeys") {
      const [table, keys] = args;
      if (args.length !== 2 || typeof table !== "string" || !Array.isArray(keys))
        return Promise.reject(new TypeError("Invalid resolveKeys arguments"));
      if (session?.resolveKeys === undefined || context === undefined)
        return Promise.reject(new TypeError("resolveKeys requires a SQL session"));
      return session.resolveKeys(table, keys as readonly WireValue[], context);
    }
    if (op === "describeCatalog" || op === "explain") {
      if (
        op === "describeCatalog"
          ? args.length !== 0
          : args.length !== 1 || typeof args[0] !== "string"
      )
        return Promise.reject(new TypeError(`Invalid ${op} arguments`));
      const catalog = () => {
        if (session === undefined) return this.#options.writePath.catalog;
        if (session.inspectionCatalog === undefined)
          throw new TypeError("Session inspection unavailable");
        return session.inspectionCatalog();
      };
      const version = () => catalog().version;
      if (op === "describeCatalog")
        return inspectReply(
          this.#options.governor,
          version,
          () => catalogDescriptionBytes(catalog()),
          () => describeCatalog(catalog()),
          context?.signal,
          () => session?.waitHoldings?.() ?? null,
        );
      const sql = args[0] as string;
      const plan = () => (session === undefined ? this.plan(sql) : session.plan(sql));
      return inspectReply(
        this.#options.governor,
        version,
        () => explainDescriptionBytes(plan()),
        () => describeExplain(plan()),
        context?.signal,
        () => session?.waitHoldings?.() ?? null,
      );
    }
    if (op === "catalog")
      return Promise.resolve(structuredClone(inspectCatalog(this.#options.writePath.catalog)));
    if (op === "storageStats") {
      if (args.length !== 0) return Promise.reject(new TypeError("Invalid storageStats arguments"));
      return Promise.resolve({ ...this.#options.writePath.stats() });
    }
    if (op === "memoryStats") {
      if (args.length !== 0) return Promise.reject(new TypeError("Invalid memoryStats arguments"));
      const governor = this.#options.governor;
      const write = this.#options.writePath.stats();
      const permanentBytes =
        "permanentBytes" in governor && typeof governor.permanentBytes === "number"
          ? governor.permanentBytes
          : 0;
      const loanedBytes =
        "loanedBytes" in governor && typeof governor.loanedBytes === "number"
          ? governor.loanedBytes
          : 0;
      const rawQueues =
        "queueLengths" in governor &&
        typeof governor.queueLengths === "object" &&
        governor.queueLengths !== null
          ? (governor.queueLengths as {
              readonly loans: number;
              readonly reads: number;
              readonly holders: number;
              readonly session: number;
              readonly admissions: number;
            })
          : { loans: 0, reads: 0, holders: 0, session: 0, admissions: 0 };
      const turnstile =
        "turnstileWaiters" in governor && typeof governor.turnstileWaiters === "number"
          ? governor.turnstileWaiters
          : 0;
      const stats: MemoryStats = {
        usedBytes: governor.usedBytes,
        capBytes: governor.capBytes,
        peakBytes: governor.peakBytes,
        reserveBytes: governor.reserveBytes,
        permanentBytes,
        loanedBytes,
        waitingRequests:
          rawQueues.loans +
          rawQueues.reads +
          rawQueues.holders +
          rawQueues.session +
          rawQueues.admissions +
          turnstile,
        waitingBytes: write.garbageBytes,
        retainedBytes: write.retainedBytes ?? 0,
        cacheResidentBytes: write.cacheResidentBytes ?? 0,
        memtableBytes: write.memtableBytes,
        frozenMemtableBytes: write.frozenMemtableBytes,
        borrowedChunkBytes: write.borrowedChunkBytes,
        queues: {
          loans: rawQueues.loans,
          reads: rawQueues.reads,
          holders: rawQueues.holders,
          session: rawQueues.session,
          admissions: rawQueues.admissions,
          turnstile,
        },
      };
      return Promise.resolve(stats);
    }
    if (op === "checkIntegrity") {
      if (args.length > 1 || (args.length === 1 && typeof args[0] !== "boolean"))
        return Promise.reject(new TypeError("Invalid checkIntegrity arguments"));
      if (this.#options.writePath.checkIntegrity === undefined)
        return Promise.reject(new TypeError("Integrity check is unavailable on this write path"));
      return this.#options.writePath.checkIntegrity({
        ...(context?.signal === undefined ? {} : { signal: context.signal }),
        ...(args.length === 1 ? { verifyIndexes: args[0] as boolean } : {}),
      });
    }
    if (op === "reindex") {
      if (args.length > 2) return Promise.reject(new TypeError("Invalid reindex arguments"));
      const rawTable = args[0] ?? null;
      const rawIndex = args[1] ?? null;
      if (
        (rawTable !== null && typeof rawTable !== "string") ||
        (rawIndex !== null && typeof rawIndex !== "string")
      )
        return Promise.reject(new TypeError("Invalid reindex arguments"));
      if (rawIndex !== null && rawTable === null)
        return Promise.reject(
          new TypeError("reindex requires tableName when indexName is specified"),
        );
      if (this.#options.writePath.reindex === undefined)
        return Promise.reject(new TypeError("Reindex is unavailable on this write path"));
      return this.#options.writePath
        .reindex({
          ...(rawTable === null ? {} : { tableName: rawTable }),
          ...(rawIndex === null ? {} : { indexName: rawIndex }),
          ...(context?.signal === undefined ? {} : { signal: context.signal }),
        })
        .then((report) => {
          if (report.changedTableIds.length > 0) this.committed(report.changedTableIds);
          return report;
        });
    }
    if (op === "compact") {
      if (args.length > 1) return Promise.reject(new TypeError("Invalid compact arguments"));
      const rawTable = args[0] ?? null;
      if (rawTable !== null && typeof rawTable !== "string")
        return Promise.reject(new TypeError("Invalid compact arguments"));
      if (this.#options.writePath.compact === undefined)
        return Promise.reject(new TypeError("Compaction is unavailable on this write path"));
      return this.#options.writePath.compact({
        ...(rawTable === null ? {} : { tableName: rawTable }),
        ...(context?.signal === undefined ? {} : { signal: context.signal }),
      });
    }
    if (op === "migrate") {
      if (args.length !== 5) return Promise.reject(new TypeError("Invalid migrate arguments"));
      const [schemaJson, rawLiterals, allowDestructive, schemaOwnsDatabase, expectedVersion] = args;
      if (
        typeof schemaJson !== "string" ||
        !Array.isArray(rawLiterals) ||
        typeof allowDestructive !== "boolean" ||
        typeof schemaOwnsDatabase !== "boolean" ||
        (expectedVersion !== null &&
          (typeof expectedVersion !== "number" || !Number.isSafeInteger(expectedVersion)))
      )
        return Promise.reject(new TypeError("Invalid migrate arguments"));
      let definition: SchemaDefinition<readonly AnyTable[]>;
      try {
        definition = deserializeSchema(
          decodeWireSchema(schemaJson, rawLiterals as readonly WireValue[]),
        );
      } catch (error) {
        return Promise.reject(error instanceof Error ? error : new TypeError(String(error)));
      }
      return this.migrate(definition, {
        allowDestructive,
        schemaOwnsDatabase,
        ...(expectedVersion === null ? {} : { expectedVersion }),
        ...(context?.signal === undefined ? {} : { signal: context.signal }),
      }).then((plan): WireMigrationPlan => ({ steps: serializeMigrationSteps(plan.steps) }));
    }
    return Promise.reject(new TypeError(`Admin operation ${op} is not available yet`));
  }

  async migrate(
    definition: SchemaDefinition<readonly AnyTable[]>,
    options: MigrationOptions = {},
  ): Promise<MigrationPlan> {
    const result = await migrateCatalog(
      this.#options.writePath,
      this.#options.planner,
      this.#options.governor,
      definition,
      options,
    );
    if (result.steps.length) this.committed(result.changedTables);
    return { steps: result.steps };
  }

  flushPending(): Promise<void> {
    return this.#options.writePath.flush();
  }

  async close(): Promise<void> {
    await Promise.all([...this.#retiring, this.#live?.close()]);
    try {
      await this.#options.writePath.close();
    } finally {
      // The committed catalog's rules go with the engine, whether or not the write path closed.
      this.#rules.close();
      this.#plans.close();
      this.#keyUses.close();
      for (const cache of this.#sessionPlans) cache.close();
      this.#sessionPlans.clear();
      await this.#options.closeStorage?.();
    }
  }
}

function controlOf(lowered: LoweredStatement): PlannedStatement["control"] {
  if (lowered.kind !== "transactionControl") return null;
  if (lowered.action === "begin" || lowered.action === "commit" || lowered.action === "rollback")
    return lowered.action;
  return "other";
}

function isSyncEligibleQuery(lowered: LoweredStatement): boolean {
  if (lowered.kind !== "query") return false;
  if (lowered.pointRead) return true;
  if (lowered.plan.volatile || lowered.plan.hasRowLocking === true) return false;
  if (
    lowered.reads.length === 0 &&
    lowered.plan.initPlans.length === 0 &&
    (lowered.plan.root.op === "values" ||
      (lowered.plan.root.op === "project" && lowered.plan.root.input.op === "values"))
  )
    return true;
  return compileFastPoint(lowered.plan) !== null;
}

function toPlanned(lowered: LoweredStatement): PlannedStatement {
  const columns =
    lowered.kind === "query" || lowered.kind === "modify"
      ? lowered.columns
      : lowered.kind === "utility" && lowered.show !== null
        ? [lowered.show.column]
        : [];
  return {
    text: lowered.text,
    kind: lowered.kind,
    columns,
    parameters: lowered.parameters,
    controlsTransaction: lowered.controlsTransaction,
    control: controlOf(lowered),
    catalogVersion: lowered.catalogVersion,
    lowered,
    pointRead: isSyncEligibleQuery(lowered),
  };
}

/** A `Run` whose `reachedCommit` the composition sets as it crosses the boundary. */
interface MutableRun extends Run {
  columns?: readonly WireColumnMeta[];
  catalogVersion?: number;
  done: Promise<RunOutcome>;
  cleaned?: Promise<void> | undefined;
  reachedCommit: boolean;
}

function makeRun(
  results: ResultStream,
  commits: boolean,
  columns?: readonly WireColumnMeta[],
  catalogVersion?: number,
): MutableRun {
  return {
    results,
    ...(columns === undefined ? {} : { columns }),
    ...(catalogVersion === undefined ? {} : { catalogVersion }),
    done: Promise.resolve({ command: "", rowCount: null, counts: null, lsn: null }),
    reachedCommit: false,
    commits,
  };
}

function failedRun(error: unknown): Run {
  const done = Promise.reject(error instanceof Error ? error : new Error(String(error)));
  done.catch(() => undefined);
  return { results: emptyStream(), done, reachedCommit: false, commits: false };
}

/** A query its caller closed early (`RunContext.closedEarly`): no rows counted, no commit. */
function closedEarlyOutcome(command: string): RunOutcome {
  return { command, rowCount: null, counts: null, lsn: null };
}

/**
 * A query's failure, unless its caller closed it early: then the cancellation the close caused
 * ends the query normally (PostgreSQL `CLOSE`), so it fails no transaction it runs in.
 */
function closedEarlyOr(error: unknown, context: RunContext, command: string): RunOutcome {
  if (context.closedEarly?.() === true) return closedEarlyOutcome(command);
  throw error;
}

/** What a statement on the trigger path (`#executeNativeOnTx`) leaves its caller. */
interface NativeRun {
  readonly returning: "atExecuted" | "atCommit";
  /** The execution that wrote the statement, with its RETURNING rows; null on the row path. */
  execution: Execution | null;
  /** Batches were refused memory after the writer gave back what it kept idle: running the whole
   * statement once more would only repeat that. */
  refused?: boolean;
}

/** Resolves once the execution that wrote a statement has given back its resources. */
async function retiredWith(
  executed: Promise<unknown>,
  run: Pick<NativeRun, "execution">,
): Promise<void> {
  await executed.catch(() => undefined);
  await (run.execution?.settled?.() ?? run.execution?.delivered);
}

class ComposedSession implements EngineSession {
  readonly ledgerSession;
  readonly sequences = new Sequences();
  readonly #engine: ComposedEngine;
  #state: TransactionState = "idle";
  /** Epoch of the session's transactions: each BEGIN opens the next one. */
  #transaction = 0;
  #modes: AppliedTransactionModes = { ...DEFAULT_TRANSACTION_MODES };
  #snapshotTaken = false;
  #hasWrites = false;
  readonly #sequenceAccess: SequenceAccess;
  /** Sequence access for `queryOnly` statements: they never change the database (RunContext). */
  readonly #readSequences: SequenceAccess;
  #tx: WriteTransaction | null = null;
  #readPin: Snapshot | null = null;
  #startedAtMs: number | null = null;
  readonly #runTimes = new WeakMap<RunContext, number>();
  /** Per run, for the transaction of its last attempt (`#followBodies`). */
  readonly #bodiesOf = new WeakMap<
    RunContext,
    { readonly tx: WriteTransaction; readonly bodies: FollowedBodies | null }
  >();
  /** Runs of `mergeKey`, whose references get their keys from its target. */
  readonly #merging = new WeakSet<RunContext>();
  /**
   * The last LSN an answer of this session rested on: its own commits, and what its writes saw of
   * others, which strict durability may not have stored yet. No later read sees less.
   */
  #seenLsn = 0;
  /**
   * Savepoints, oldest first. Names may repeat: the newest shadows older ones, and RELEASE or
   * ROLLBACK TO name the newest (PostgreSQL). A pinned read-only transaction's entries carry
   * no write-path savepoint; a transaction retaining earlier writes keeps its tokens. Each
   * entry keeps its access modes, write-prefix flag and counts.
   */
  #savepoints: Array<{
    readonly name: string;
    readonly savepoint: Savepoint | null;
    readonly modes: AppliedTransactionModes;
    readonly counts: Readonly<Record<string, number>>;
    readonly hasWrites: boolean;
  }> = [];
  /**
   * Plans against this transaction's own schema changes (uncommitted DDL): private to the
   * session, dropped when the transaction ends or rolls back to a savepoint.
   */
  #privatePlans: PlanCache<PlannedStatement> | null = null;
  /** Rules against this transaction's own schema changes, on the same lifetime as its plans. */
  #txRules: RuleCache | null = null;
  /** Affected rows per table of the open transaction, for its COMMIT's frame and outcome. */
  #txCounts: Record<string, number> = countMap();

  constructor(engine: ComposedEngine, generation: number, sessionId: string) {
    this.#engine = engine;
    const sessionSequences: SequenceAccess = {
      next: (id, count, out, offset, signal) =>
        (this.#tx?.sequences ?? engine.writePath.sequences).next(id, count, out, offset, signal),
      set: (id, value, isCalled, signal) =>
        (this.#tx?.sequences ?? engine.writePath.sequences).set(id, value, isCalled, signal),
    };
    this.#sequenceAccess = guardedSequences(sessionSequences, () => this.#modes.readOnly);
    this.#readSequences = guardedSequences(engine.writePath.sequences, () => true);
    this.ledgerSession = { sessionId, generation };
  }

  get snapshotLsn(): number | undefined {
    return this.#readPin?.observedLsn;
  }

  get transaction(): TransactionState {
    return this.#state;
  }

  get readOnly(): boolean {
    return this.#modes.readOnly;
  }

  /** The catalog this session's statements see. */
  #catalog(): CatalogView {
    return (
      this.#tx?.catalog ?? this.#readPin?.catalog ?? this.#writePath().catalogFor(this.#seenLsn)
    );
  }

  waitHoldings(): StatementHoldings | null {
    if (this.#state !== "open") return null;
    if (this.#tx !== null) return { grants: [], lent: this.#writePath().writerHoldings() };
    const pin = this.#readPin;
    if (pin === null) return null;
    // Track by identity, as every engine statement reports its snapshots, so two sessions sharing
    // one hold do not double-count it.
    const pinSet = pin.pinSet?.bind(pin);
    return pinSet === undefined ? { grants: [] } : { grants: [], pins: pinSet };
  }

  inspectionCatalog(): CatalogView {
    return this.#catalog();
  }

  get catalogVersion(): number {
    return this.#catalog().version;
  }

  /** Plans only: a statement takes the snapshot when it runs (`#guard`, `statementFailed`). */
  plan(text: string): PlannedStatement {
    return this.#planAt(text, this.#catalog());
  }

  #planAt(
    text: string,
    catalog: CatalogView,
    parameterTypes?: readonly PhysicalType[],
  ): PlannedStatement {
    // A transaction whose DDL moved its catalog past the committed one plans privately: another
    // transaction could reach the same version number with different contents.
    if (
      this.#tx === null ||
      catalog !== this.#tx.catalog ||
      catalog.version === this.#writePath().catalog.version
    )
      return this.#engine.plan(text, catalog, parameterTypes);
    const cache = (this.#privatePlans ??= this.#engine.privatePlans());
    const key =
      parameterTypes === undefined ? text : `${JSON.stringify(parameterTypes)}\u0000${text}`;
    const cached = cache.get(key);
    if (cached?.catalogVersion === catalog.version) return cached;
    if (cached !== undefined) cache.delete(key);
    const planned = this.#engine.lower(text, catalog, parameterTypes);
    cache.set(key, planned);
    return planned;
  }

  // ---- helpers ----

  #writePath(): WritePath {
    return this.#engine.writePath;
  }

  /** When a run began (epoch ms): one for all its attempts and the trigger bodies it fires. */
  #runTime(context: RunContext): number {
    let time = this.#runTimes.get(context);
    if (time === undefined) {
      time = this.#engine.now();
      this.#runTimes.set(context, time);
    }
    return time;
  }

  #forwarding(context: RunContext): StatementForwarding {
    return { now: this.#runTime(context), takesBack: this.#merging.has(context) };
  }

  /** The time of a run's statement; a transaction's statements have the time it began. */
  #statementTime(context: RunContext): bigint {
    return statementTimeOf(this.#startedAtMs ?? this.#runTime(context));
  }

  /**
   * The read-only transaction's pin, taken by its first statement that needs one: PostgreSQL's
   * transaction snapshot is "as of the start of the first non-transaction-control statement"
   * (Transaction Isolation, 13.2), so a commit between BEGIN and that statement is seen.
   */
  #transactionPin(): Snapshot {
    if (this.#state === "idle" || !this.#modes.readOnly || this.#tx !== null)
      throw new TypeError("No read-only transaction is open");
    this.#readPin ??= this.#writePath().pin(this.#pinOptions());
    return this.#readPin;
  }

  /**
   * The open transaction's first statement that needs a snapshot takes it: a read-only
   * transaction pins it now, and the isolation level is fixed (25001 after) in either.
   */
  #takeSnapshot(): void {
    if (this.#state !== "open") return;
    this.#snapshotTaken = true;
    if (this.#modes.readOnly && this.#tx === null) this.#transactionPin();
  }

  lastKeyChange(): MaybePromise<number> {
    const pin = this.#readPin;
    return pin === null ? 0 : this.#writePath().keyChanges.last(pin);
  }

  pinSnapshot(): void {
    this.#takeSnapshot();
  }

  statementFailed(text: string): void {
    // PostgreSQL takes the snapshot once the raw parse succeeds, before analysis or the run can
    // fail: next/ counts its failure as parsed, and the first words decide (lower/snapshot-rule.ts).
    if (failedStatementTakesSnapshot(text)) this.#takeSnapshot();
  }

  prepared(text: string, planned: PlannedStatement | null): void {
    // An extended-protocol Parse takes the snapshot for what it analyses (`analyze_requires_
    // snapshot`), parsed or failing analysis (PGlite): a query, a data change but TRUNCATE (a
    // utility statement), and CREATE TABLE AS in every form (its command tag is SELECT's, with or
    // without data, whether or not IF NOT EXISTS finds the table).
    const lowered = planned?.lowered;
    const takes =
      lowered === undefined
        ? failedPrepareTakesSnapshot(text)
        : lowered.kind === "query" ||
          (lowered.kind === "modify" && lowered.command !== "TRUNCATE") ||
          (lowered.kind === "ddl" && lowered.command === "SELECT");
    if (takes) this.#takeSnapshot();
  }

  async #beginWrite(options: Parameters<WritePath["begin"]>[0]): Promise<WriteTransaction> {
    const tx = await this.#writePath().begin(options);
    this.#seenLsn = Math.max(this.#seenLsn, tx.baseLsn);
    return tx;
  }

  #pinOptions() {
    return this.#seenLsn === 0 ? EMPTY_PIN_OPTIONS : { atLeastLsn: this.#seenLsn };
  }

  #rules(catalog: () => CatalogView) {
    return (tableId: number) => this.#engine.rules(catalog(), tableId, this.#privateRules());
  }

  /** Rules compiled against this transaction's own schema: dropped with it (rule-cache.ts). */
  #privateRules(): RuleCache {
    this.#txRules ??= new RuleCache(this.#engine.options.governor);
    return this.#txRules;
  }

  #execute(
    plan: PhysicalPlan,
    params: readonly WireValue[],
    context: RunContext,
    target:
      | {
          readonly snapshot: Snapshot;
          readonly statement: null;
          readonly writerHoldings?: () => LentHoldings | null;
          readonly outerGrants?: () => readonly Grant[];
        }
      | {
          readonly snapshot: null;
          readonly statement: Statement;
          readonly rowRules?: StatementRules;
        },
    returning: "atExecuted" | "atCommit",
    input?: BatchInput,
  ): Execution {
    const prepared = this.#engine.prepare(plan);
    const options = this.#engine.options;
    const statementTime =
      plan.clockSlot === null && plan.initPlans.length === 0 && plan.ctePlans === undefined
        ? 0n
        : this.#statementTime(context);
    let execution: Execution | undefined;
    // A read outside the writing transaction: while its nextval() waits for that transaction to
    // end, the transaction must not wait for what the read holds.
    const reportHeld = (sequenceId: number) =>
      this.#tx === null && options.writePath.sequences.waitsForTransaction?.(sequenceId) === true
        ? options.governor.waitForCaller?.(() => execution?.callerHoldings?.() ?? { grants: [] })
        : undefined;
    const sequences =
      context.queryOnly === true
        ? this.#readSequences
        : guardedSequences(
            this.#sequenceAccess,
            () => this.#modes.readOnly,
            context.signal,
            reportHeld,
          );
    if (target.statement === null) {
      execution = prepared.execute({
        parameters: params,
        statementTime,
        reads: options.reads,
        governor: options.governor,
        spill: options.spill,
        queryId: this.#engine.nextQueryId(),
        sequences,
        sequenceSession: this.sequences,
        signal: context.signal,
        resultWindowBytes: context.windowBytes,
        resultFrameRows: context.frameRows,
        ...(context.outputBuffers !== undefined ? { outputBuffers: context.outputBuffers } : {}),
        returning,
        ...(context.pacedByCaller !== true && !prepared.usesSequences
          ? { endsByItself: true }
          : {}),
        ...(context.resultRoom === undefined ? {} : { resultRoom: context.resultRoom }),
        snapshot: target.snapshot,
        statement: null,
        ...(target.writerHoldings !== undefined ? { writerHoldings: target.writerHoldings } : {}),
        ...(target.outerGrants !== undefined ? { outerGrants: target.outerGrants } : {}),
      });
      return execution;
    }
    return prepared.execute({
      parameters: params,
      ...(input !== undefined ? { input } : {}),
      statementTime,
      reads: options.reads,
      governor: options.governor,
      spill: options.spill,
      queryId: this.#engine.nextQueryId(),
      sequences,
      sequenceSession: this.sequences,
      signal: context.signal,
      resultWindowBytes: context.windowBytes,
      resultFrameRows: context.frameRows,
      ...(context.outputBuffers !== undefined ? { outputBuffers: context.outputBuffers } : {}),
      returning,
      snapshot: null,
      statement: target.statement,
      ...(target.rowRules !== undefined ? { rowRules: target.rowRules } : {}),
    });
  }

  /** Ends the open transaction's bookkeeping (after commit or rollback). */
  #endTransaction(): void {
    this.#tx = null;
    this.#readPin?.release();
    this.#readPin = null;
    this.#modes = { ...DEFAULT_TRANSACTION_MODES };
    this.#snapshotTaken = false;
    this.#hasWrites = false;
    this.#startedAtMs = null;
    this.#savepoints = [];
    this.#privatePlans?.clear();
    this.#txRules?.clear();
    this.#txCounts = countMap();
  }

  #guard(statement: PlannedStatement): Error | null {
    const lowered = statement.lowered;
    const ends =
      lowered.kind === "transactionControl" &&
      (lowered.action === "rollback" ||
        lowered.action === "commit" ||
        (lowered.action === "rollbackTo" && this.#state === "failed"));
    if (this.#state === "failed" && !ends) return new InFailedTransactionError();
    if (this.#state === "timedOut" && !ends)
      return new TransactionIdleTimeoutError(
        this.#engine.options.transactionIdleTimeoutMs ?? DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS,
      );
    // The planned kind decides, as PostgreSQL's does: a query or data statement takes the
    // snapshot at its analysis (`analyze_requires_snapshot`), a schema change when it runs
    // (`PlannedStmtRequiresSnapshot`, utility.c); transaction control, SET, RESET and SHOW take
    // none. Taken even when the effect is refused: PostgreSQL takes it before the executor's
    // read-only check, so a refused write inside a savepoint fixes what later statements see.
    // ROLLBACK TO restores access modes, never this transaction-wide boundary.
    if (lowered.kind === "query" || lowered.kind === "modify" || lowered.kind === "ddl")
      this.#takeSnapshot();
    const locking = lowered.rowLocking;
    if (this.#modes.readOnly && lowered.kind === "query" && locking !== "none")
      return new ReadOnlyTransactionError(ROW_LOCK_COMMANDS[locking]);
    if (this.#modes.readOnly && (lowered.kind === "modify" || lowered.kind === "ddl"))
      return new ReadOnlyTransactionError(lowered.command);
    return null;
  }

  /** Refuses every call but its end on a transaction that failed or timed out. */
  #checkUsable(): void {
    if (this.#state === "failed") throw new InFailedTransactionError();
    if (this.#state === "timedOut")
      throw new TransactionIdleTimeoutError(
        this.#engine.options.transactionIdleTimeoutMs ?? DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS,
      );
  }

  /**
   * Fails the transaction a statement belonged to when the statement fails. `owner` is that
   * transaction (its epoch), captured when the statement starts: "opens" for transaction control
   * that may open the one it fails, null for a statement outside any transaction, which never
   * fails one, even if a later transaction is open on the session when it settles (a read that
   * bypassed the session's queue: owner/server.ts).
   */
  #abortOnFailure<T>(
    promise: Promise<T>,
    owner: number | "opens" | null = this.#owner(),
  ): Promise<T> {
    return promise.catch((error: unknown) => {
      if (this.#state === "open" && (owner === "opens" || owner === this.#transaction))
        this.#state = "failed";
      throw error;
    });
  }

  /** The open transaction's epoch, or null outside one. */
  #owner(): number | null {
    return this.#state === "open" ? this.#transaction : null;
  }

  // ---- EngineSession ----

  runNow(
    statement: PlannedStatement,
    params: readonly WireValue[],
    context: RunContext,
  ): SyncRun | { readonly continued: Run } | null {
    const lowered = statement.lowered;
    if (lowered.kind !== "query" || !statement.pointRead) return null;
    const refused = this.#guard(statement);
    if (refused !== null) {
      this.fail();
      throw refused;
    }
    // READ ONLY may follow earlier writes. Their transaction view preserves the prefix;
    // that path cannot use a standalone snapshot or the synchronous shortcut.
    if (this.#tx !== null) return null;
    const inReadOnly = this.#state === "open" && this.#modes.readOnly;
    if (this.#state !== "idle" && !inReadOnly) return null;
    const pin = inReadOnly ? this.#transactionPin() : this.#writePath().pin(this.#pinOptions());
    const releasePin = () => {
      if (!inReadOnly) pin.release();
    };
    // If a concurrent DDL commit advanced the in-memory catalog ahead of the pinned durable
    // snapshot, fall back to `#query` which re-lowers against `pin.catalog`.
    if (pin.catalog.version !== lowered.plan.catalogVersion) {
      releasePin();
      return null;
    }
    const uses =
      this.#writePath().keyForwards(pin) === null
        ? null
        : this.#engine.keyUses(statement, pin.catalog);
    // A row found by its primary key has that key now. When there is none, the key may be old.
    if (uses !== null && !this.#findsByKey(lowered, uses, pin.catalog)) {
      releasePin();
      return null;
    }
    let execution: Execution;
    try {
      execution = this.#execute(
        lowered.plan,
        boundParameters(statement, params),
        context,
        { snapshot: pin, statement: null },
        "atExecuted",
      );
    } catch (error) {
      releasePin();
      if (inReadOnly) this.fail();
      throw error;
    }
    const summary = execution.summary;
    if (uses !== null && execution.state === "executed" && summary?.rowCount === 0) {
      for (let frame = execution.results.poll(); frame; frame = execution.results.poll())
        frame.release();
      releasePin();
      return null;
    }
    if (uses !== null && execution.state !== "executed") {
      execution.executed.catch(() => undefined);
      execution.cancel(new QueryCancelledError("The key is looked up as an old one"));
      void retiredWith(execution.executed, { execution }).finally(releasePin);
      return null;
    }
    const durability =
      execution.state === "executed" && summary !== null
        ? this.#engine.durable(summary.requiresLsn)
        : null;
    if (durability !== null) durability.catch(() => undefined);
    if (execution.state === "executed" && summary !== null && durability === null) {
      const frames: ResultFrame[] = [];
      for (let frame = execution.results.poll(); frame !== null; frame = execution.results.poll()) {
        if (frame === undefined) throw new TypeError("An executed query left a frame pending");
        frames.push(frame);
      }
      releasePin();
      return {
        frames,
        columns: lowered.columns,
        outcome: { command: lowered.command, rowCount: summary.rowCount, counts: null, lsn: null },
      };
    }
    const done = execution.executed
      .then(
        (result) => ({
          command: lowered.command,
          rowCount: result.rowCount,
          counts: null,
          lsn: null,
        }),
        (error: unknown) => closedEarlyOr(error, context, lowered.command),
      )
      .finally(releasePin);
    const guarded = inReadOnly ? this.#abortOnFailure(done) : done;
    guarded.catch(() => undefined);
    const continued: Run = {
      results: execution.results,
      get cleaned() {
        return execution.settled?.() ?? execution.delivered;
      },
      done: guarded,
      reachedCommit: false,
      commits: false,
    };
    return { continued };
  }

  run(statement: PlannedStatement, params: readonly WireValue[], context: RunContext): Run {
    // Captured before the statement runs: the transaction it belongs to, if any.
    const owner =
      this.#state === "open"
        ? this.#transaction
        : statement.lowered.kind === "transactionControl"
          ? "opens"
          : null;
    const run = this.#run(statement, params, context);
    // PostgreSQL: any error inside an open transaction aborts it (25P02 until it ends), whatever
    // raised it: a refusal, a missing savepoint, the statement itself.
    const done = this.#abortOnFailure(run.done, owner);
    done.catch(() => undefined);
    return {
      results: run.results,
      get columns() {
        return run.columns;
      },
      get catalogVersion() {
        return run.catalogVersion;
      },
      done,
      get cleaned() {
        return run.cleaned;
      },
      commits: run.commits,
      // Read live: the composition sets it as the run crosses the commit boundary.
      get reachedCommit() {
        return run.reachedCommit;
      },
    };
  }

  #run(statement: PlannedStatement, params: readonly WireValue[], context: RunContext): Run {
    const refused = this.#guard(statement);
    if (refused !== null) return failedRun(refused);
    const lowered = statement.lowered;
    if (this.#state === "open" && (lowered.kind === "modify" || lowered.kind === "ddl"))
      this.#hasWrites = true;
    switch (lowered.kind) {
      case "query":
        return this.#query(
          lowered,
          boundParameters(statement, params),
          context,
          (catalog) =>
            boundQuery({ statement: this.#relowerStatement(statement.text, catalog), params }),
          (view, writer) =>
            this.#followed(statement, params, view, writer, context)?.then(boundQuery) ?? null,
        );
      case "modify":
        return this.#modify(
          lowered,
          boundParameters(statement, params),
          context,
          undefined,
          (catalog) =>
            boundModify({ statement: this.#relowerStatement(statement.text, catalog), params }),
          (view, writer) =>
            this.#followed(statement, params, view, writer, context)?.then(boundModify) ?? null,
        );
      case "ddl":
        return this.#ddl(statement, lowered, context);
      case "transactionControl":
        return this.#control(lowered, context);
      case "utility":
        return {
          results:
            lowered.show === null
              ? emptyStream()
              : oneTextRow(
                  lowered.show.column,
                  lowered.show.column.name === "transaction_isolation"
                    ? this.#modes.isolation
                    : lowered.show.value,
                ),
          done: Promise.resolve({
            command: lowered.command,
            rowCount: lowered.show === null ? null : 1,
            counts: null,
            lsn: null,
          }),
          reachedCommit: false,
          commits: false,
        };
    }
  }

  #relowerStatement(text: string, catalog: CatalogView): PlannedStatement {
    return this.#planAt(text, catalog);
  }

  // ---- Statements that name a row by an old key (docs: sql/changing-keys) ----

  /** Whether the only key a query names is the primary key it looks its row up by. */
  #findsByKey({ plan }: LoweredQuery, { uses }: KeyUses, catalog: CatalogView): boolean {
    const [use] = uses;
    if (use === undefined || uses.length > 1 || this.#engine.prepare(plan).usesSequences)
      return false;
    let { root: rel } = plan;
    while (rel.op === "project" || rel.op === "filter") rel = rel.input;
    return (
      rel.op === "keyLookup" &&
      rel.tableId === use.tableId &&
      rel.arrayKeys === undefined &&
      rel.keys.length === 1 &&
      rel.indexId === catalog.table(rel.tableId)?.primaryKey &&
      use.columnIds.length === rel.keys[0]?.length
    );
  }

  /** Null when `statement` can name no retired key at `view`. */
  #followed(
    statement: PlannedStatement,
    params: readonly WireValue[],
    view: Snapshot,
    writer: boolean,
    context: RunContext,
  ): Promise<Followed> | null {
    const forwards = this.#writePath().keyForwards(view);
    if (forwards === null) return null;
    const planned =
      statement.catalogVersion === view.catalog.version
        ? statement
        : this.#planAt(statement.text, view.catalog);
    const uses = this.#engine.keyUses(planned, view.catalog);
    // Another number of values is an error of the statement.
    if (uses === null || params.length !== planned.parameters.length) return null;
    return this.#follow({ statement: planned, params }, uses, forwards, view, writer, context);
  }

  async #follow(
    { statement, params }: Followed,
    uses: KeyUses,
    forwards: KeyForwards,
    view: Snapshot,
    writer: boolean,
    context: RunContext,
  ): Promise<Followed> {
    const replaced = await this.#currentKeys(uses, params, forwards, view, writer, context);
    if (replaced.size === 0) return { statement, params };
    const { text, parameters, views } = rewritten(
      uses,
      new Map(
        [...replaced].map(([at, key]) => [
          at,
          uses.constants[at]?.view == null ? "" : keyLiteral(key),
        ]),
      ),
    );
    const slots = parameters.map((slot) => {
      if ("constant" in slot) return need(replaced.get(slot.constant));
      return {
        type: need(uses.parameterTypes[slot.parameter]),
        value: params[slot.parameter] ?? null,
      };
    });
    const types = slots.map(({ type }) => type);
    return {
      statement:
        views.size === 0
          ? this.#planAt(text, view.catalog, types)
          : this.#engine.lower(text, withViews(view.catalog, views), types),
      params: slots.map(({ value }) => value),
      hasForwards: true,
    };
  }

  /** The current keys for the retired ones among the constants of `uses` (follow-keys.ts). */
  async #currentKeys(
    uses: KeyUses,
    params: readonly WireValue[],
    forwards: KeyForwards,
    view: Snapshot,
    writer: boolean,
    context: RunContext,
  ): Promise<ReadonlyMap<number, CurrentKey>> {
    const { governor } = this.#engine.options;
    const { signal } = context;
    const grant = await this.#followingGrant(followKeysBytes(uses), view, writer, signal);
    try {
      const replaced = await followKeys({
        uses,
        params,
        forwards,
        catalog: view.catalog,
        now: this.#runTime(context),
        statementTime: this.#statementTime(context),
        governor,
        grant,
        signal,
      });
      signal.throwIfAborted();
      return replaced;
    } finally {
      grant.close();
    }
  }

  #followingGrant(
    minimumBytes: number,
    view: Snapshot,
    writer: boolean,
    signal: AbortSignal,
  ): Promise<Grant> {
    const pins = view.pinSet?.bind(view);
    const held = (): StatementHoldings =>
      writer
        ? { grants: [], lent: this.#writePath().writerHoldings() }
        : { grants: [], ...(pins === undefined ? {} : { pins }) };
    const { governor } = this.#engine.options;
    const options = {
      label: "followed keys",
      minimumBytes,
      spillable: true,
      holdings: () => this.waitHoldings() ?? held(),
    };
    const now = governor.tryAdmit(options);
    return now === null ? governor.admit({ ...options, signal }) : Promise.resolve(now);
  }

  /** What `#followBodies` found for a statement; null when its bodies run as they are. */
  #bodies(context: RunContext): FollowedBodies | null {
    return this.#bodiesOf.get(context)?.bodies ?? null;
  }

  /**
   * Has the trigger bodies that `root` fires name current keys: those that they compare with an old
   * key as they were written, by the forwards there are before the statement. Null when there is
   * nothing to do, or it is done.
   */
  #followBodies(
    tx: WriteTransaction,
    { root }: PhysicalPlan,
    context: RunContext,
  ): Promise<void> | null {
    if (root.op !== "modify" || this.#bodiesOf.get(context)?.tx === tx) return null;
    if (!this.#writePath().hasKeyForwards) return null;
    const named = this.#engine.bodyKeyUses(tx.catalog);
    if (named.size === 0 || !statementRuleReach(tx.catalog, root.tableId, root).triggers)
      return null;
    const followed = this.#atTransaction(tx, context, (view) => {
      const forwards = this.#writePath().keyForwards(view);
      if (forwards === null) return null;
      return (async () => {
        const bodies = new Map<TriggerBody, FollowedBody>();
        for (const [body, uses] of named) {
          const params = body.bindings.map(() => null);
          const replaced = await this.#currentKeys(uses, params, forwards, view, true, context);
          if (replaced.size > 0)
            bodies.set(
              body,
              rewrittenBody(uses, new Map([...replaced].map(([at, key]) => [at, keyLiteral(key)]))),
            );
        }
        return bodies.size === 0 ? null : bodies;
      })();
    });
    return followed?.then((bodies) => void this.#bodiesOf.set(context, { tx, bodies })) ?? null;
  }

  /** What `follow` gives at the state the open transaction is in; null when it gives nothing. */
  #atTransaction<T>(
    tx: WriteTransaction,
    context: RunContext,
    follow: (view: Snapshot, writer: boolean) => Promise<T> | null,
  ): Promise<T> | null {
    if (!this.#writePath().hasKeyForwards) return null;
    const statement = tx.statement({
      forwarding: this.#forwarding(context),
      readOnly: true,
      rules: this.#rules(() => statement.catalog),
      signal: context.signal,
    });
    let followed: Promise<T> | null;
    try {
      followed = follow(statement.view, true);
    } catch (error) {
      statement.rollback();
      throw error;
    }
    if (followed === null) {
      statement.rollback();
      return null;
    }
    return followed.then(
      async (value) => {
        await statement.end();
        return value;
      },
      (error: unknown) => {
        statement.rollback();
        throw error;
      },
    );
  }

  #query(
    lowered: LoweredQuery,
    params: readonly WireValue[],
    context: RunContext,
    relower?: (catalog: CatalogView) => Bound<LoweredQuery>,
    follow?: Follow<LoweredQuery>,
  ): Run {
    if (this.#state === "open" && this.#tx !== null) {
      const tx = this.#tx;
      if (follow !== undefined) {
        const followed = this.#atTransaction(tx, context, follow);
        if (followed !== null)
          return deferredRun(
            lowered.columns,
            followed.then((active) => this.#query(active.lowered, active.params, context)),
          );
      }
      const statement = tx.statement({
        forwarding: this.#forwarding(context),
        readOnly: true,
        rules: this.#rules(() => statement.catalog),
        signal: context.signal,
      });
      let execution: Execution;
      let activeLowered = lowered;
      try {
        const active =
          relower !== undefined && statement.view.catalog.version !== lowered.plan.catalogVersion
            ? relower(statement.view.catalog)
            : { lowered, params };
        activeLowered = active.lowered;
        // It holds the writer turn: the writer's holdings stay while it waits.
        execution = this.#execute(
          active.lowered.plan,
          active.params,
          context,
          {
            snapshot: statement.view,
            statement: null,
            writerHoldings: () => statement.writerHoldings?.() ?? null,
          },
          "atExecuted",
        );
      } catch (error) {
        statement.rollback();
        this.#state = "failed";
        return failedRun(error);
      }
      const done = execution.executed.then(
        async (summary) => {
          await statement.end();
          return {
            command: activeLowered.command,
            rowCount: summary.rowCount,
            counts: null,
            lsn: null,
          };
        },
        async (error: unknown) => {
          if (context.closedEarly?.() === true) {
            // Closed by its caller (PostgreSQL `CLOSE`): the statement ends as it would have,
            // keeping what it did (the row locks it took), and the transaction goes on.
            try {
              await statement.end();
            } catch {
              statement.rollback();
              throw error;
            }
            return closedEarlyOutcome(activeLowered.command);
          }
          statement.rollback();
          throw error;
        },
      );
      return {
        results: execution.results,
        columns: activeLowered.columns,
        catalogVersion: activeLowered.plan.catalogVersion,
        get cleaned() {
          return execution.settled?.() ?? execution.delivered;
        },
        done: this.#abortOnFailure(done),
        reachedCommit: false,
        commits: false,
      };
    }
    const inReadOnly = this.#state === "open" && this.#modes.readOnly;
    const takePin = () =>
      inReadOnly ? this.#transactionPin() : this.#writePath().pin(this.#pinOptions());
    let pin = takePin();
    let resting = false;
    const releasePin = () => {
      if (!inReadOnly && !resting) pin.release();
    };
    const bound = (): Bound<LoweredQuery> =>
      relower !== undefined && pin.catalog.version !== lowered.plan.catalogVersion
        ? relower(pin.catalog)
        : { lowered, params };
    const executed = (active: Bound<LoweredQuery>): Execution =>
      this.#execute(
        active.lowered.plan,
        active.params,
        context,
        { snapshot: pin, statement: null },
        "atExecuted",
      );
    const begin = (active: Bound<LoweredQuery>): Run => {
      let execution: Execution | StartingOver;
      let activeBound = active;
      const { plan } = active.lowered;
      try {
        execution = executed(active);
        // A sequence's numbers are not taken twice.
        if (execution.state === "running" && !this.#engine.prepare(plan).usesSequences)
          execution = startingOver(execution, {
            start: () => {
              if (resting) pin = takePin();
              resting = false;
              if (pin.catalog.version !== plan.catalogVersion) return null;
              const nextFollowed = follow?.(pin, false);
              if (nextFollowed != null)
                return nextFollowed.then((next) => {
                  activeBound = next;
                  return executed(next);
                });
              activeBound = bound();
              return executed(activeBound);
            },
            rest: () => {
              releasePin();
              resting = true;
            },
            signal: context.signal,
            running: this.#engine.runningReads,
            endsByItself: context.pacedByCaller !== true,
          });
      } catch (error) {
        releasePin();
        if (inReadOnly) this.#state = "failed";
        return failedRun(error);
      }
      const onExecuted =
        context.onLiveGate === undefined
          ? undefined
          : () => {
              context.onLiveGate?.(
                activeBound.hasForwards === true
                  ? null
                  : this.#engine.liveGate(
                      activeBound.lowered.plan,
                      activeBound.lowered.reads,
                      pin.catalog,
                      activeBound.params,
                    ),
              );
            };
      return this.#runOf(execution, active.lowered, context, releasePin, inReadOnly, onExecuted);
    };
    try {
      const followed = follow?.(pin, false) ?? null;
      if (followed === null) return begin(bound());
      return deferredRun(
        lowered.columns,
        followed.then(begin, (error: unknown) => {
          releasePin();
          throw error;
        }),
      );
    } catch (error) {
      releasePin();
      if (inReadOnly) this.#state = "failed";
      return failedRun(error);
    }
  }

  /** The run of a read outside the writing transaction; `release` gives back its snapshot. */
  #runOf(
    execution: Execution | StartingOver,
    lowered: LoweredQuery,
    context: RunContext,
    release: () => void,
    inReadOnly: boolean,
    onExecuted?: () => void,
  ): Run {
    const done = execution.executed
      .then(
        (summary) => {
          onExecuted?.();
          return {
            command: lowered.command,
            rowCount: summary.rowCount,
            counts: null,
            lsn: null,
          };
        },
        (error: unknown) => closedEarlyOr(error, context, lowered.command),
      )
      .finally(release);
    return {
      results: execution.results,
      columns: lowered.columns,
      catalogVersion: lowered.plan.catalogVersion,
      get cleaned() {
        return "delivered" in execution
          ? (execution.settled?.() ?? execution.delivered)
          : execution.settled();
      },
      done: inReadOnly ? this.#abortOnFailure(done) : done,
      reachedCommit: false,
      commits: false,
    };
  }

  #modify(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    batchInput?: BatchInput,
    relower?: (catalog: CatalogView) => Bound<LoweredModify>,
    follow?: Follow<LoweredModify>,
  ): Run {
    if (this.#state === "open" && this.#tx !== null) {
      const tx = this.#tx;
      if (follow !== undefined) {
        const followed = this.#atTransaction(tx, context, follow);
        if (followed !== null)
          return deferredRun(
            lowered.columns,
            followed.then((resolved) => {
              const input = "input" in resolved ? resolved.input : batchInput;
              const run = this.#modify(resolved.lowered, resolved.params, context, input);
              const { release } = resolved;
              if (release !== undefined)
                void Promise.allSettled([run.done, run.cleaned]).then(release);
              return run;
            }),
          );
      }
      const bodies = this.#followBodies(tx, lowered.plan, context);
      if (bodies !== null)
        return deferredRun(
          lowered.columns,
          bodies.then(() => this.#modify(lowered, params, context, batchInput, relower)),
        );
      let active: LoweredModify;
      let activeParams: readonly WireValue[];
      let activeInput: BatchInput | undefined;
      let openRoot: Extract<PhysicalPlan["root"], { op: "modify" }>;
      try {
        const resolved =
          relower !== undefined && tx.catalog.version !== lowered.plan.catalogVersion
            ? relower(tx.catalog)
            : { lowered, params };
        active = resolved.lowered;
        activeParams = resolved.params;
        activeInput = "input" in resolved ? resolved.input : batchInput;
        if (active.plan.root.op !== "modify") throw new TypeError("Missing modification root");
        openRoot = active.plan.root;
      } catch (error) {
        this.#state = "failed";
        return failedRun(error);
      }
      const reach = statementRuleReach(tx.catalog, openRoot.tableId, openRoot);
      if (reach.triggers || reach.unsupportedReferentialActions)
        return this.#nativeModify(active, activeParams, context, activeInput);
      const writePath = this.#writePath();
      const canRetryClean =
        Object.values(this.#txCounts).every((n) => n === 0) &&
        tx.isClean === true &&
        writePath.hasReclaimableIdleState?.() === true;
      const startAttempt = (): {
        readonly execution: Execution;
        readonly statement: Statement;
      } => {
        const rowRules = new StatementRules(
          tx.catalog,
          openRoot.tableId,
          this.#rules(() => tx.catalog),
          openRoot,
        );
        const statement = tx.statement({
          forwarding: this.#forwarding(context),
          rules: (id) => rowRules.table(id),
          targets: rowRules.targets,
          signal: context.signal,
        });
        try {
          const execution = this.#execute(
            active.plan,
            activeParams,
            context,
            { snapshot: null, statement, rowRules },
            "atExecuted",
            activeInput,
          );
          return { execution, statement };
        } catch (error) {
          rowHooksFor(statement)?.close();
          statement.rollback();
          throw error;
        }
      };
      if (!canRetryClean) {
        let started: { readonly execution: Execution; readonly statement: Statement };
        try {
          started = startAttempt();
        } catch (error) {
          this.#state = "failed";
          return failedRun(error);
        }
        const { execution, statement } = started;
        const done = execution.executed.then((summary) => {
          const counts = countsOf(summary, active, statement.catalog);
          for (const [table, rows] of Object.entries(counts))
            this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
          return { command: active.command, rowCount: summary.rowCount, counts, lsn: null };
        });
        return {
          results: execution.results,
          columns: active.columns,
          catalogVersion: active.plan.catalogVersion,
          done: this.#abortOnFailure(done),
          get cleaned() {
            return execution.settled?.() ?? execution.delivered;
          },
          reachedCommit: false,
          commits: false,
        };
      }
      // First statement of an explicit transaction while idle writer forecasts/memtables exist:
      // defer attaching results until `executed` succeeds so a pre-write 53200 can flush idle
      // writer state while keeping this transaction's writer slot and retry once cleanly.
      const stream = new DeferredStream(toOutputColumns(active.columns));
      let retired: Promise<void> | undefined;
      const runDone = (async (): Promise<RunOutcome> => {
        for (let attempt = 0; ; attempt++) {
          const startLsn = writePath.appliedLsn;
          let current: { readonly execution: Execution; readonly statement: Statement } | null =
            null;
          try {
            current = startAttempt();
            const { execution, statement } = current;
            retired = execution.settled?.() ?? execution.delivered;
            stream.setCancelHook((reason) => execution.cancel(reason));
            const summary = await execution.executed;
            stream.attach(execution.results);
            const counts = countsOf(summary, active, statement.catalog);
            for (const [table, rows] of Object.entries(counts))
              this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
            return { command: active.command, rowCount: summary.rowCount, counts, lsn: null };
          } catch (error) {
            stream.setCancelHook(null);
            const touchedSequence =
              writePath.appliedLsn !== startLsn || current?.execution.usedSequence?.() === true;
            current?.execution.cancel(error);
            await retired?.catch(() => undefined);
            const cancelled = () => context.signal.aborted || stream.isCancelled;
            if (
              attempt === 0 &&
              error instanceof MemoryAdmissionError &&
              !cancelled() &&
              !touchedSequence &&
              tx.isClean === true &&
              writePath.hasReclaimableIdleState?.() === true
            ) {
              retired = undefined;
              const reclaimAbort = new AbortController();
              const onAbort = () => reclaimAbort.abort(context.signal.reason);
              context.signal.addEventListener("abort", onAbort, { once: true });
              stream.setCancelHook((reason) => reclaimAbort.abort(reason));
              let reclaimed: boolean;
              try {
                reclaimed =
                  (await writePath
                    .reclaimIdleForRetry?.(reclaimAbort.signal, tx)
                    .catch(() => false)) ?? false;
              } finally {
                stream.setCancelHook(null);
                context.signal.removeEventListener("abort", onAbort);
              }
              if (reclaimed && !cancelled()) continue;
            }
            stream.fail(error);
            throw error;
          }
        }
      })();
      const tracked = this.#abortOnFailure(runDone);
      return {
        results: stream,
        columns: active.columns,
        catalogVersion: active.plan.catalogVersion,
        done: tracked,
        get cleaned() {
          return tracked.then(
            () => retired,
            () => retired,
          );
        },
        reachedCommit: false,
        commits: false,
      };
    }
    const start = (
      tx: WriteTransaction,
      bound: Bound<LoweredModify>,
    ): StartedWrite | Promise<StartedWrite> => {
      const begin = () =>
        this.#startModify(
          tx,
          batchInput === undefined ? bound : { input: batchInput, ...bound },
          context,
        );
      return this.#followBodies(tx, bound.lowered.plan, context)?.then(begin) ?? begin();
    };
    return this.#autocommit(
      lowered.columns,
      (tx) => {
        const followed = follow === undefined ? null : this.#atTransaction(tx, context, follow);
        if (followed !== null)
          return followed.then(async (active) => {
            const { release } = active;
            if (release === undefined) return start(tx, active);
            try {
              const started = await start(tx, active);
              void Promise.allSettled([started.executed, started.settled?.()]).then(release);
              return started;
            } catch (error) {
              release();
              throw error;
            }
          });
        return start(
          tx,
          relower !== undefined && tx.catalog.version !== lowered.plan.catalogVersion
            ? relower(tx.catalog)
            : { lowered, params },
        );
      },
      context,
    );
  }

  /** Starts a modification of an autocommit transaction, on the path its triggers and rules need. */
  #startModify(
    tx: WriteTransaction,
    { lowered: active, params: activeParams, input }: Bound<LoweredModify>,
    context: RunContext,
    firesTriggers = true,
  ): StartedWrite {
    const activeRoot = active.plan.root;
    if (activeRoot.op !== "modify") throw new TypeError("Missing modification root");
    if (firesTriggers) {
      const reach = statementRuleReach(tx.catalog, activeRoot.tableId, activeRoot);
      if (reach.triggers || reach.unsupportedReferentialActions)
        return this.#startNative(active, activeParams, context, tx, input);
    }
    const rowRules = new StatementRules(
      tx.catalog,
      activeRoot.tableId,
      this.#rules(() => tx.catalog),
      activeRoot,
    );
    const statement = tx.statement({
      forwarding: this.#forwarding(context),
      rules: (id) => rowRules.table(id),
      targets: rowRules.targets,
      signal: context.signal,
      ...(firesTriggers ? {} : { skipsTriggers: true }),
    });
    let execution: Execution;
    try {
      execution = this.#execute(
        active.plan,
        activeParams,
        context,
        { snapshot: null, statement, rowRules },
        "atCommit",
        input,
      );
    } catch (error) {
      rowHooksFor(statement)?.close();
      statement.rollback();
      throw error;
    }
    return {
      executed: execution.executed.then((summary) => ({
        command: active.command,
        rowCount: summary.rowCount,
        counts: countsOf(summary, active, statement.catalog),
        tables: active.writes,
      })),
      results: execution.results,
      columns: active.columns,
      catalogVersion: active.plan.catalogVersion,
      acknowledge: () => {
        execution.acknowledgeCommit();
      },
      holdings: () => execution.waitingHoldings?.() ?? { grants: [] },
      usedSequence: () => execution.usedSequence?.() === true,
      abort: (reason: unknown) => {
        execution.cancel(reason);
      },
      settled: () => execution.settled?.() ?? execution.delivered,
    };
  }

  /** `#executeNativeOnTx` as an autocommit statement (`#autocommit`). */
  #startNative(
    active: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
    batchInput?: BatchInput,
  ) {
    const run: NativeRun = { returning: "atCommit", execution: null };
    const executed = this.#executeNativeOnTx(active, params, context, tx, run, batchInput);
    return {
      executed,
      get results() {
        return run.execution?.results ?? emptyStream();
      },
      columns: active.columns,
      catalogVersion: active.plan.catalogVersion,
      acknowledge: () => run.execution?.acknowledgeCommit(),
      abort: (reason: unknown) => run.execution?.cancel(reason),
      settled: () => retiredWith(executed, run),
      holdings: () => run.execution?.waitingHoldings?.() ?? { grants: [] },
      usedSequence: () => run.execution?.usedSequence?.() === true,
      refused: () => run.refused === true,
    };
  }

  /** Has the statement fire the table's row triggers as it writes each row. */
  #fireRowTriggers(
    statement: Statement,
    rules: StatementRules,
    plan: PhysicalPlan,
    context: RunContext,
  ): void {
    if (!(statement instanceof StatementImpl))
      throw new TypeError("Row triggers need the native statement");
    const { options } = this.#engine;
    const bodies = this.#bodies(context);
    registerRowHooks(
      statement,
      rowTriggerHooks({
        plan,
        statement,
        rules,
        governor: options.governor,
        label: `trigger rows#${String(this.#engine.nextQueryId())}`,
        signal: context.signal,
        statementTime: this.#statementTime(context),
        sequences: guardedSequences(
          this.#sequenceAccess,
          () => this.#modes.readOnly,
          context.signal,
        ),
        sequenceSession: this.sequences,
        lower: (body) => {
          const { sql, catalog } = followedBody(bodies, body, statement.catalog);
          const lowered = options.planner.lower(sql, {
            catalog,
            statistics: this.#engine.statistics,
            costs: options.costs ?? EXECUTOR_COSTS,
            parameterTypes: body.bindings.map((b) => b.type),
          });
          if (lowered.kind !== "modify") throw new TypeError("A trigger body must write");
          return lowered.plan;
        },
        execute: (body, values, view, outerGrants) =>
          this.#execute(
            body,
            values,
            context,
            {
              snapshot: view,
              statement: null,
              writerHoldings: () => this.#writePath().writerHoldings(),
              outerGrants,
            },
            "atExecuted",
          ),
      }),
    );
  }

  /**
   * A statement whose rows fire triggers or explicit foreign-key actions, by the first of these
   * that takes it: many rows at a time (`#executeTriggerBatches`); one row at a time on the ordinary
   * writer (`#executeOnWriter`), where nothing its bodies and actions write has triggers too; one row
   * at a time by native-command.ts, which also nests, and keeps on disk what AFTER triggers need.
   * What that refuses (`NativeRefusal`) goes to the ordinary writer too. Each computes the statement
   * anew, and only the one that succeeds shows its values: `run.execution` has the rows of RETURNING.
   */
  async #executeNativeOnTx(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
    run: NativeRun,
    batchInput?: BatchInput,
  ) {
    const { root } = lowered.plan;
    const batches = this.#engine.triggerBatchPlan(
      lowered.plan,
      tx.catalog,
      this.#rules(() => tx.catalog),
      this.#bodies(context),
    );
    let rowLimit: RowLimit | null = null;
    /** What stopped the batches. */
    let stopped: unknown = null;
    if (batches !== null && root.op === "modify") {
      const batched = await this.#executeTriggerBatches(
        lowered,
        params,
        context,
        tx,
        batches,
        run,
        batchInput,
      );
      if (!("stopped" in batched)) return batched;
      stopped = batched.stopped;
      if (stopped instanceof MemoryAdmissionError)
        rowLimit = { rows: ROW_BY_ROW_ROWS, refusal: stopped };
      // No trigger fires: the writer finds the rule to name without going row by row.
      const isNamed =
        batches.events.length === 0 &&
        (stopped instanceof ConstraintError ||
          (stopped instanceof ActionsTogetherError && stopped.isRefused));
      for (let tries = 0; isNamed && tries < 2; tries++) {
        try {
          return await this.#executeOnWriter(
            lowered,
            params,
            context,
            tx,
            batches.tables,
            run,
            { rowLimit: null, actions: batches.actions, refusal: stopped as Error },
            batchInput,
          );
        } catch (error) {
          context.signal.throwIfAborted();
          if (error !== stopped && !(error instanceof MemoryAdmissionError)) throw error;
          await run.execution?.settled?.().catch(() => undefined);
          run.execution = null;
          if (error === stopped) break;
          if (tries === 0 && (await this.#reclaimIdle(tx, context.signal))) continue;
          // The batches met a broken rule, if not the first: no reason to run for minutes.
          if (stopped instanceof ConstraintError)
            rowLimit = { rows: ROW_BY_ROW_ROWS, refusal: stopped };
          break;
        }
      }
    }
    // Only the writer of a table with rules goes row by row.
    const byRow = (tables: readonly number[], modify: ModifyRel, plan = lowered.plan) =>
      this.#executeOnWriter(
        { ...lowered, plan: { ...plan, root: { ...modify, usesRules: true } } },
        params,
        context,
        tx,
        tables,
        run,
        { rowLimit, actions: batches?.actions ?? null, refusal: null },
        batchInput,
      );
    const hookTables =
      root.op === "modify" ? rowHookTables(tx.catalog, root, batches?.actions != null) : null;
    if (root.op === "modify" && hookTables !== null) {
      if (root.returning !== null || root.onConflict !== null) return byRow(hookTables, root);
      const table = tx.catalog.table(root.tableId);
      // (MERGE reads the whole row anyway.)
      const plan =
        table === undefined || root.kind === "merge"
          ? lowered.plan
          : withOldRow(lowered.plan, table);
      if (plan?.root.op === "modify" && rowHooksTuning.enabled) {
        try {
          return await byRow(hookTables, plan.root, plan);
        } catch (error) {
          // It keeps what AFTER triggers need in memory; the path below writes it out. That can also
          // insert the rows of a MERGE after the ones whose keys they take.
          context.signal.throwIfAborted();
          const isElsewhere =
            error instanceof MemoryAdmissionError
              ? error !== rowLimit?.refusal
              : error instanceof EarlyInsertRefusal;
          if (!isElsewhere) throw error;
          await run.execution?.settled?.().catch(() => undefined);
          run.execution = null;
        }
      }
    }
    // RETURNING that only batches can serve: run without it, the statement gives the error that
    // stopped the batches. Should it succeed, it is undone and refused below.
    const unreturned =
      batches !== null &&
      root.op === "modify" &&
      root.returning !== null &&
      root.onConflict === null;
    const options = this.#engine.options,
      queryId = this.#engine.nextQueryId();
    const result = await executeNativeCommand({
      transaction: tx,
      rootId: queryId,
      plan: unreturned
        ? { ...lowered.plan, columns: [], root: { ...root, returning: null, output: [] } }
        : lowered.plan,
      parameters: params,
      planner: options.planner,
      context: {
        catalog: tx.catalog,
        statistics: this.#engine.statistics,
        costs: options.costs ?? EXECUTOR_COSTS,
      },
      governor: options.governor,
      signal: context.signal,
      forwarding: this.#forwarding(context),
      rowLimit,
      bodies: this.#bodies(context),
      execution: {
        reads: options.reads,
        spill: options.spill,
        queryId,
        statementTime: this.#statementTime(context),
        sequences: guardedSequences(
          tx.sequences ?? this.#engine.writePath.sequences,
          () => this.#modes.readOnly,
          context.signal,
        ),
        sequenceSession: this.sequences,
        returning: "atExecuted",
        ...(batchInput === undefined ? {} : { input: batchInput }),
      },
    }).catch((error: unknown) => {
      if (error instanceof NativeRefusal) return error;
      throw error;
    });
    if (result instanceof NativeRefusal) {
      if (root.op !== "modify" || hookTables === null) {
        // Only batches can run it: what stopped them is its error, if it is one of SQL.
        const { sqlState } = (stopped ?? {}) as { readonly sqlState?: unknown };
        throw typeof sqlState === "string" ? stopped : result;
      }
      return byRow(hookTables, root);
    }
    if (unreturned) throw new UnsupportedPlanError(rowHooksRefusal("RETURNING"));
    return {
      command: lowered.command,
      rowCount: result.rowCount,
      counts: countsOf(result, lowered, tx.catalog),
      tables: result.tables,
    };
  }

  /**
   * Row by row takes milliseconds for each row, so what the writer keeps idle goes first: its
   * committed rows not flushed yet, and memory set aside for its next steps. A statement may start
   * beside those and still be refused later: it is then rolled back and tried once more.
   */
  async #reclaimIdle(tx: WriteTransaction, signal: AbortSignal): Promise<boolean> {
    const { writePath } = this.#engine;
    if (writePath.hasReclaimableIdleState?.() !== true) return false;
    const freed = await writePath.reclaimIdleForRetry?.(signal, tx).catch(() => false);
    signal.throwIfAborted();
    return freed === true;
  }

  /**
   * The statement on the ordinary write path, with its row triggers run for many rows at a time
   * (trigger-batches.ts), or what stopped it: it left nothing behind, and `#executeNativeOnTx` runs
   * the statement row by row, which decides its result or its error. Refused memory, it is tried
   * again without what the writer keeps idle, then in smaller batches; once too many rows were
   * changed for row by row (`ROW_BY_ROW_ROWS`), the refusal is the result.
   */
  async #executeTriggerBatches(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
    plan: TriggerBatchPlan,
    run: NativeRun,
    batchInput?: BatchInput,
  ) {
    const { root } = lowered.plan;
    if (root.op !== "modify") throw new TypeError("Missing modification root");
    let rows = triggerBatchTuning.rows;
    const options = (): TriggerBatchOptions => ({
      plan,
      rows,
      governor: this.#engine.options.governor,
      label: `triggers#${String(this.#engine.nextQueryId())}`,
      statementTime: this.#statementTime(context),
      sequences: guardedSequences(this.#sequenceAccess, () => this.#modes.readOnly, context.signal),
      sequenceSession: this.sequences,
      signal: context.signal,
      memoryComing: () => {
        const { writePath, options } = this.#engine;
        return (
          writePath.maintenanceRunning?.() === true ||
          options.governor.otherWorkHeldBytes?.({
            grants: [],
            lent: writePath.writerHoldings(),
          }) === 0
        );
      },
    });
    const { writePath } = this.#engine;
    // Not after a refusal: a transaction's COMMIT may be refused, and then nothing is tried again.
    if (this.#tx === tx)
      await writePath.flushCommittedRows?.(context.signal).catch((error: unknown) => {
        context.signal.throwIfAborted();
        if (!(error instanceof MemoryAdmissionError)) throw error;
      });
    let reclaimed = false;
    /** The last refusal of a try, and the most rows a refused try had changed. */
    let refusal: MemoryAdmissionError | null = null;
    let changed = 0;
    for (;;) {
      let triggers = TriggerBatches.start(options(), reclaimed);
      if (triggers === null && !reclaimed) {
        reclaimed = true;
        await this.#reclaimIdle(tx, context.signal);
        triggers = TriggerBatches.start(options(), true);
      }
      if (triggers === null) {
        if (refusal !== null) break;
        try {
          triggers = await TriggerBatches.startLater(options(), () => writePath.writerHoldings());
        } catch (error) {
          context.signal.throwIfAborted();
          if (!(error instanceof MemoryAdmissionError)) throw error;
          refusal = error;
          run.refused = true;
          break;
        }
      }
      const rowRules = new StatementRules(
        tx.catalog,
        root.tableId,
        this.#rules(() => tx.catalog),
        root,
      );
      const statement = tx.statement({
        forwarding: this.#forwarding(context),
        rules: (id) => rowRules.table(id),
        targets: rowRules.targets,
        signal: context.signal,
        triggers,
        actions: plan.actions,
      });
      if (!(statement instanceof StatementImpl))
        throw new TypeError("Trigger batches need the native statement");
      let execution: Execution | null = null;
      try {
        statement.stepRows = Math.min(statement.stepRows, rows);
        triggers.attach(statement);
        execution = this.#execute(
          lowered.plan,
          params,
          context,
          { snapshot: null, statement, rowRules },
          run.returning,
          batchInput,
        );
        run.execution = execution;
        const summary = await execution.executed;
        return {
          command: lowered.command,
          rowCount: summary.rowCount,
          counts: countsOf(summary, lowered, tx.catalog),
          tables: plan.tables,
        };
      } catch (error) {
        run.execution = null;
        execution?.cancel(error);
        statement.rollback();
        await execution?.settled?.().catch(() => undefined);
        context.signal.throwIfAborted();
        if (!(error instanceof MemoryAdmissionError)) {
          triggerBatchWork.fallbacks++;
          return { stopped: error };
        }
        refusal = error;
        changed = Math.max(changed, statement.changedRows);
        run.refused = true;
      } finally {
        await triggers.close();
      }
      if (!reclaimed) {
        reclaimed = true;
        if (await this.#reclaimIdle(tx, context.signal)) continue;
      }
      if (refusal instanceof BatchMemoryError && rows > LEAST_BATCH_ROWS) {
        rows = Math.max(LEAST_BATCH_ROWS, rows >>> 2);
        continue;
      }
      break;
    }
    if (changed > ROW_BY_ROW_ROWS) throw refusal;
    triggerBatchWork.fallbacks++;
    return { stopped: refusal };
  }

  /**
   * On the ordinary write path: one row at a time with its triggers between the rows, or with
   * `refusal`, where none fires, to find the rule that refuses the statement
   * (`StatementImpl.refusal`).
   */
  async #executeOnWriter(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
    tables: readonly number[],
    run: NativeRun,
    {
      rowLimit,
      actions,
      refusal,
    }: {
      readonly rowLimit: RowLimit | null;
      readonly actions: ReferentialActions | null;
      readonly refusal: Error | null;
    },
    batchInput?: BatchInput,
  ) {
    const { root } = lowered.plan;
    if (root.op !== "modify") throw new TypeError("Missing modification root");
    const rowRules = new StatementRules(
      tx.catalog,
      root.tableId,
      this.#rules(() => tx.catalog),
      root,
    );
    const statement = tx.statement({
      forwarding: this.#forwarding(context),
      rules: (id) => rowRules.table(id),
      targets: rowRules.targets,
      signal: context.signal,
      actions,
    });
    let execution: Execution;
    try {
      if (statement instanceof StatementImpl) {
        statement.rowLimit = rowLimit;
        statement.refusal = refusal;
      }
      if (refusal === null) this.#fireRowTriggers(statement, rowRules, lowered.plan, context);
      execution = this.#execute(
        lowered.plan,
        params,
        context,
        { snapshot: null, statement, rowRules },
        run.returning,
        batchInput,
      );
    } catch (error) {
      rowHooksFor(statement)?.close();
      statement.rollback();
      throw error;
    }
    run.execution = execution;
    const summary = await execution.executed;
    return {
      command: lowered.command,
      rowCount: summary.rowCount,
      counts: countsOf(summary, lowered, tx.catalog),
      tables,
    };
  }

  /** Same SQL/session/commit boundary as ordinary modifications; no public guard override. */
  #nativeModify(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    batchInput?: BatchInput,
    relower?: (catalog: CatalogView) => {
      readonly lowered: LoweredModify;
      readonly params: readonly WireValue[];
    },
  ): Run {
    if (this.#state === "open" && this.#tx !== null) {
      const tx = this.#tx;
      let active = lowered;
      let activeParams = params;
      try {
        if (relower !== undefined && tx.catalog.version !== lowered.plan.catalogVersion) {
          const resolved = relower(tx.catalog);
          active = resolved.lowered;
          activeParams = resolved.params;
        }
      } catch (error) {
        this.#state = "failed";
        return failedRun(error);
      }
      const run: NativeRun = { returning: "atExecuted", execution: null };
      const stream = new DeferredStream(toOutputColumns(active.columns));
      stream.setCancelHook((reason) => run.execution?.cancel(reason));
      const done = this.#executeNativeOnTx(active, activeParams, context, tx, run, batchInput).then(
        ({ command, rowCount, counts }) => {
          stream.attach(run.execution?.results ?? emptyStream());
          for (const [table, rows] of Object.entries(counts))
            this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
          return { command, rowCount, counts, lsn: null };
        },
        (error: unknown) => {
          stream.fail(error);
          throw error;
        },
      );
      return {
        results: stream,
        get cleaned() {
          return retiredWith(done, run);
        },
        columns: active.columns,
        catalogVersion: active.plan.catalogVersion,
        done: this.#abortOnFailure(done),
        reachedCommit: false,
        commits: false,
      };
    }
    return this.#autocommit(
      lowered.columns,
      (tx) => {
        const resolved =
          relower !== undefined && tx.catalog.version !== lowered.plan.catalogVersion
            ? relower(tx.catalog)
            : { lowered, params };
        return this.#startNative(resolved.lowered, resolved.params, context, tx, batchInput);
      },
      context,
    );
  }

  /**
   * An autocommit write: writer slot, the statement, then the commit boundary. `body` starts the
   * statement on the transaction and reports its completion; `acknowledge` lets RETURNING flow.
   */
  #autocommit(
    columns: readonly WireColumnMeta[],
    body: (tx: WriteTransaction) => StartedWrite | Promise<StartedWrite>,
    context: RunContext,
  ): Run {
    const stream = new DeferredStream(toOutputColumns(columns));
    const run = makeRun(stream, true, columns);
    const writePath = this.#writePath();
    let retired: Promise<void> | undefined;
    run.done = (async (): Promise<RunOutcome> => {
      for (let attempt = 0; ; attempt++) {
        let tx: WriteTransaction;
        try {
          tx = await this.#beginWrite({ signal: context.signal });
        } catch (error) {
          stream.fail(error);
          throw error;
        }
        const startLsn = writePath.appliedLsn;
        let started: StartedWrite | null = null;
        try {
          const begun = body(tx);
          started = begun instanceof Promise ? await begun : begun;
          const activeColumns = started.columns ?? columns;
          if (started.columns !== undefined) {
            run.columns = started.columns;
            stream.setColumns(toOutputColumns(started.columns));
          }
          if (started.catalogVersion !== undefined) run.catalogVersion = started.catalogVersion;
          retired = started.settled?.();
          stream.setCancelHook((reason) => started?.abort(reason));
          const executed = await started.executed;
          context.signal.throwIfAborted();
          run.reachedCommit = true;
          const receipt = await tx.commit(
            context.request === null
              ? null
              : {
                  ...context.request,
                  counts: executed.counts ?? {},
                  // Its RETURNING columns: the ledger keeps whether rows were returned (#replay).
                  returning: activeColumns.length > 0,
                  command: executed.command,
                },
            started.holdings,
          );
          if (writePath.durability === "strict") await receipt.durable;
          stream.attach(started.results ?? emptyStream());
          started.acknowledge();
          if (receipt.wrote) {
            this.#seenLsn = receipt.lsn;
            this.#engine.committed(executed.tables);
          }
          return {
            command: executed.command,
            rowCount: executed.rowCount,
            counts: executed.counts,
            lsn: receipt.wrote ? receipt.lsn : null,
          };
        } catch (error) {
          stream.setCancelHook(null);
          const touchedSequence =
            writePath.appliedLsn !== startLsn || started?.usedSequence?.() === true;
          started?.abort(error);
          if (!run.reachedCommit) {
            if (tx.rollbackAsync !== undefined) await tx.rollbackAsync();
            else tx.rollback();
          }
          // If an autocommit statement hit 53200 before touching any non-transactional sequence
          // while idle writer forecasts or committed unflushed memtables remain reclaimable,
          // retire the aborted attempt, flush the idle writer state once, and re-run cleanly.
          // Feasible statements then succeed on the first call, and truly over-cap statements
          // refuse deterministically without flipping on subsequent retries.
          const cancelled = () => context.signal.aborted || stream.isCancelled;
          if (
            attempt === 0 &&
            error instanceof MemoryAdmissionError &&
            started?.refused?.() !== true &&
            !cancelled() &&
            !touchedSequence &&
            writePath.hasReclaimableIdleState?.() === true
          ) {
            await retired?.catch(() => undefined);
            run.reachedCommit = false;
            retired = undefined;
            const reclaimAbort = new AbortController();
            const onAbort = () => reclaimAbort.abort(context.signal.reason);
            context.signal.addEventListener("abort", onAbort, { once: true });
            stream.setCancelHook((reason) => reclaimAbort.abort(reason));
            let reclaimed: boolean;
            try {
              reclaimed =
                (await writePath.reclaimIdleForRetry?.(reclaimAbort.signal).catch(() => false)) ??
                false;
            } finally {
              stream.setCancelHook(null);
              context.signal.removeEventListener("abort", onAbort);
            }
            if (reclaimed && !cancelled()) continue;
          }
          // The run's stream ends with the error either way: a spool behind a failed commit (or a
          // failed durability wait past the boundary) is discarded, never delivered.
          stream.fail(error);
          throw error;
        }
      }
    })();
    run.done.catch(() => undefined);
    // The body starts after the writer slot is won: its execution's fence is known once `done`
    // settles, and the run is clean only after that execution has retired its reads.
    run.cleaned = run.done.then(
      () => retired,
      () => retired,
    );
    return run;
  }

  /**
   * PostgreSQL looks names up again once it has waited for a lock (`RangeVarGetRelidExtended`), so
   * DDL runs on what the statement it waited for left. Here it waits for the writer's turn, and is
   * planned again when the catalog has moved since: a planned change names ids, and an ALTER's
   * holds the whole table definition, so one planned before another tab's ALTER would undo it.
   */
  #ddl(
    planned: PlannedStatement,
    first: Extract<LoweredStatement, { kind: "ddl" }>,
    context: RunContext,
  ): Run {
    const apply = async (
      tx: WriteTransaction,
    ): Promise<{ readonly tables: readonly number[]; readonly rowCount: number | null }> => {
      let lowered = first;
      if (tx.catalog.version !== planned.catalogVersion) {
        const fresh = this.#relowerStatement(planned.text, tx.catalog).lowered;
        if (fresh.kind !== "ddl") throw kindChanged();
        lowered = fresh;
      }
      const statement = tx.statement({
        forwarding: this.#forwarding(context),
        rules: this.#rules(() => statement.catalog),
        signal: context.signal,
      });
      try {
        if (lowered.change !== null)
          await statement.changeCatalog(
            lowered.added === undefined
              ? lowered.change
              : await withAddedDefault(lowered.change, lowered.added, {
                  statement,
                  holderChain: tx.holderChain,
                  governor: this.#engine.options.governor,
                  statementTime: this.#statementTime(context),
                  signal: context.signal,
                }),
          );
        await statement.end();
      } catch (error) {
        statement.rollback();
        throw error;
      }
      if (lowered.followUp !== null) {
        const written = this.#engine.lower(lowered.followUp, tx.catalog);
        const { statement: planned, params } = (await this.#atTransaction(
          tx,
          context,
          (view, writer) => this.#followed(written, [], view, writer, context),
        )) ?? { statement: written, params: [] };
        const followUp = planned.lowered;
        if (followUp.kind !== "modify") throw new TypeError("A DDL follow-up must be a write");
        if (followUp.plan.root.op !== "modify")
          throw new TypeError("Missing follow-up modification");
        const rowRules = new StatementRules(
          tx.catalog,
          followUp.plan.root.tableId,
          this.#rules(() => tx.catalog),
          followUp.plan.root,
        );
        const next = tx.statement({
          forwarding: this.#forwarding(context),
          rules: (id) => rowRules.table(id),
          targets: rowRules.targets,
          signal: context.signal,
        });
        const execution = this.#execute(
          followUp.plan,
          boundParameters(planned, params),
          context,
          { snapshot: null, statement: next, rowRules },
          "atExecuted",
        );
        try {
          const summary = await execution.executed;
          return { tables: [followUp.plan.root.tableId], rowCount: summary.rowCount };
        } finally {
          execution.results.cancel();
        }
      }
      return { tables: [], rowCount: null };
    };
    const outcome = { command: first.command, rowCount: null, counts: null, lsn: null };
    if (this.#state === "open" && this.#tx !== null) {
      const done = this.#abortOnFailure(
        apply(this.#tx).then(({ rowCount }) => ({ ...outcome, rowCount })),
      );
      return { results: emptyStream(), done, reachedCommit: false, commits: false };
    }
    return this.#autocommit(
      [],
      (tx) => ({
        executed: apply(tx).then(({ tables, rowCount }) => ({ ...outcome, rowCount, tables })),
        acknowledge: () => undefined,
        abort: () => undefined,
      }),
      context,
    );
  }

  #control(
    lowered: Extract<LoweredStatement, { kind: "transactionControl" }>,
    context: RunContext,
  ): Run {
    const done = (command: string): Run => ({
      results: emptyStream(),
      done: Promise.resolve({ command, rowCount: null, counts: null, lsn: null }),
      reachedCommit: false,
      commits: false,
    });
    switch (lowered.action) {
      case "begin": {
        if (this.#state !== "idle") return done(lowered.command); // PostgreSQL: a warning only
        const modes = changedTransactionModes(
          DEFAULT_TRANSACTION_MODES,
          lowered.modeItems,
          false,
          false,
        );
        const begun = this.begin(modes.readOnly, context.signal).then(() => {
          this.#modes = modes;
          return {
            command: lowered.command,
            rowCount: null,
            counts: null,
            lsn: null,
          };
        });
        return { results: emptyStream(), done: begun, reachedCommit: false, commits: false };
      }
      case "commit":
        return this.commit(context);
      case "rollback":
        return {
          results: emptyStream(),
          done: this.rollbackAsync().then(() => ({
            command: "ROLLBACK",
            rowCount: null,
            counts: null,
            lsn: null,
          })),
          reachedCommit: false,
          commits: false,
        };
      case "savepoint": {
        if (this.#state === "idle") return failedRun(new NoActiveTransactionError(lowered.command));
        this.#savepoints.push({
          name: lowered.savepoint ?? "",
          savepoint: this.#tx?.savepoint() ?? null,
          modes: { ...this.#modes },
          counts: countMap(this.#txCounts),
          hasWrites: this.#hasWrites,
        });
        return done(lowered.command);
      }
      case "rollbackTo":
      case "release": {
        if (this.#state === "idle") return failedRun(new NoActiveTransactionError(lowered.command));
        const name = lowered.savepoint ?? "";
        let index = this.#savepoints.length - 1;
        while (index >= 0 && this.#savepoints[index]?.name !== name) index--;
        const entry = this.#savepoints[index];
        if (entry === undefined) return failedRun(new SavepointNotFoundError(name));
        if (lowered.action === "release") {
          // Releases it and every savepoint after it.
          if (entry.savepoint !== null) this.#tx?.release(entry.savepoint);
          this.#savepoints.length = index;
          if (entry.modes.readOnly === this.#modes.readOnly) return done(lowered.command);
          // READ ONLY set below a savepoint ends with it.
          const restored = this.#applyModes(entry.modes, context.signal).then(() => ({
            command: lowered.command,
            rowCount: null,
            counts: null,
            lsn: null,
          }));
          return { results: emptyStream(), done: restored, reachedCommit: false, commits: false };
        } else {
          // Undoes everything after it; it stays, later ones go; counts as they were then.
          const tx = this.#tx;
          const restored = (async () => {
            if (entry.savepoint !== null && tx !== null) {
              if (tx.rollbackToAsync !== undefined) await tx.rollbackToAsync(entry.savepoint);
              else tx.rollbackTo(entry.savepoint);
              if (this.#tx !== tx)
                return {
                  command: lowered.command,
                  rowCount: null,
                  counts: null,
                  lsn: null,
                };
            }
            this.#savepoints.length = index + 1;
            this.#txCounts = countMap(entry.counts);
            this.#hasWrites = entry.hasWrites;
            this.#privatePlans?.clear();
            this.#txRules?.clear();
            if (this.#state === "failed") this.#state = "open";
            await this.#applyModes(entry.modes, context.signal);
            return {
              command: lowered.command,
              rowCount: null,
              counts: null,
              lsn: null,
            };
          })();
          return { results: emptyStream(), done: restored, reachedCommit: false, commits: false };
        }
      }
      case "setTransaction": {
        // Outside BEGIN this has no effect (PostgreSQL warns; this wire has no notices).
        if (this.#state === "idle") return done(lowered.command);
        let modes: AppliedTransactionModes;
        try {
          modes = changedTransactionModes(
            this.#modes,
            lowered.modeItems,
            this.#snapshotTaken,
            this.#savepoints.length > 0,
          );
        } catch (error) {
          return failedRun(error);
        }
        const changed = this.#applyModes(modes, context.signal).then(() => ({
          command: lowered.command,
          rowCount: null,
          counts: null,
          lsn: null,
        }));
        return { results: emptyStream(), done: changed, reachedCommit: false, commits: false };
      }
    }
  }

  /** Switch resources before publishing modes, including restoration by RELEASE and ROLLBACK TO. */
  async #applyModes(modes: TransactionModes, signal: AbortSignal): Promise<void> {
    const readOnly = modes.readOnly ?? this.#modes.readOnly;
    if (readOnly !== this.#modes.readOnly) {
      if (readOnly && !this.#hasWrites) {
        // After a statement, the snapshot it took: pinned while the writer turn is still held,
        // nothing has committed since. Before one, the first statement takes it
        // (`#transactionPin`).
        const pin = this.#snapshotTaken ? this.#writePath().pin(this.#pinOptions()) : null;
        this.#tx?.rollback();
        this.#tx = null;
        this.#readPin = pin;
        this.#savepoints = this.#savepoints.map((entry) => ({ ...entry, savepoint: null }));
      } else if (!readOnly && this.#tx === null) {
        // It holds the read pin while it waits for the turn (released once it has it).
        const tx = await this.#beginWrite({ signal, holdsCredit: this.#readPin !== null });
        this.#tx = tx;
        this.#readPin?.release();
        this.#readPin = null;
        this.#savepoints = this.#savepoints.map((entry) => ({
          ...entry,
          savepoint: tx.savepoint(),
        }));
      }
    }
    this.#modes = {
      readOnly,
      isolation: modes.isolation ?? this.#modes.isolation,
      // Without SERIALIZABLE (refused by lowering), DEFERRABLE has no execution effect.
      deferrable: modes.deferrable ?? this.#modes.deferrable,
    };
  }

  write(input: BatchWrite, context: RunContext): Run {
    const owner = this.#owner();
    const run = this.#write(input, context);
    const outcome = run.done.catch((error: unknown) => {
      throw repeatedKeyRefusal(error, input);
    });
    const done = this.#abortOnFailure(outcome, owner);
    done.catch(() => undefined);
    return {
      results: run.results,
      ...(run.columns === undefined ? {} : { columns: run.columns }),
      done,
      get cleaned() {
        return run.cleaned;
      },
      commits: run.commits,
      get reachedCommit() {
        return run.reachedCommit;
      },
    };
  }

  #write(input: BatchWrite, context: RunContext): Run {
    try {
      this.#checkUsable();
    } catch (error) {
      return failedRun(error);
    }
    this.#takeSnapshot();
    const command = batchWriteCommand(input);
    if (this.#modes.readOnly) return failedRun(new ReadOnlyTransactionError(command));
    let bound: {
      readonly lowered: LoweredModify;
      readonly params: readonly WireValue[];
      readonly batchInput: BatchInput | undefined;
    };
    try {
      validateBatchWriteInput(input);
      if (input.op === "merge") return this.#merge(input, context);
      bound = this.#lowerBatchWriteBound(input, this.#catalog());
    } catch (error) {
      return failedRun(error);
    }
    if (this.#state === "open") this.#hasWrites = true;
    return this.#modify(
      bound.lowered,
      bound.params,
      context,
      bound.batchInput,
      (catalog) => {
        const next = this.#lowerBatchWriteBound(input, catalog);
        return {
          lowered: next.lowered,
          params: next.params,
          input: next.batchInput,
        };
      },
      // An insert names no row, and an upsert's writer finds its rows.
      input.op === "insert" || input.op === "upsert"
        ? undefined
        : (view) => this.#followedBatch(input, view, context),
    );
  }

  /** A batch update or delete by its rows' current keys; null when it can name no retired one. */
  #followedBatch(
    input: BatchWrite,
    view: Snapshot,
    context: RunContext,
  ): Promise<Bound<LoweredModify>> | null {
    const forwards = this.#writePath().keyForwards(view);
    if (forwards === null) return null;
    const { catalog } = view;
    const table = tableNamed(catalog, input.table);
    const primary = table.indexes.find(({ id }) => id === table.primaryKey);
    const positions =
      input.keys?.map((_, k) => input.names.length + k) ??
      (primary?.columnIds ?? []).map((id) =>
        input.names.indexOf(need(table.columns.find((column) => column.id === id)).name),
      );
    // Without its key the write is refused, or has no rows.
    if (positions.length === 0 || positions.includes(-1)) return null;
    const follow = async (): Promise<Bound<LoweredModify>> => {
      const { governor } = this.#engine.options;
      const { signal } = context;
      const bytes = batchInputMinimumBytes(keyTypes(table));
      const grant = await this.#followingGrant(bytes, view, true, signal);
      let kept = false;
      try {
        const given = inputColumns(input);
        const keys = await followBatchKeys({
          table,
          keys: {
            columns: positions.map((at) => need(given[at])),
            rowCount: input.rowCount,
          },
          forwards,
          now: this.#runTime(context),
          governor,
          grant,
          signal,
        });
        const columns = given.map((column, at) => keys?.[positions.indexOf(at)] ?? column);
        const written = input.names.length;
        const rewritten: BatchWrite = {
          ...input,
          columns: columns.slice(0, written),
          ...(input.keys === undefined ? {} : { keys: columns.slice(written) }),
        };
        const bound = this.#lowerBatchWriteBound(rewritten, catalog);
        if (keys === null)
          return {
            lowered: bound.lowered,
            params: bound.params,
            input: bound.batchInput,
          };
        kept = true;
        return {
          lowered: bound.lowered,
          params: bound.params,
          input: bound.batchInput,
          release: () => {
            grant.close();
          },
        };
      } finally {
        if (!kept) grant.close();
      }
    };
    return follow();
  }

  /** `mergeKey` (merge-keys.ts). */
  #merge(input: BatchWrite, context: RunContext): Run {
    this.#merging.add(context);
    const start = (tx: WriteTransaction): StartedWrite => {
      let running: StartedWrite | null = null;
      let usedSequence = false;
      const run = async (update: MergeUpdate) => {
        context.signal.throwIfAborted();
        const lowered = this.#engine.options.planner.lower(update.sql, {
          catalog: tx.catalog,
          statistics: this.#engine.statistics,
          costs: this.#engine.options.costs ?? EXECUTOR_COSTS,
          parameterTypes: update.types,
        });
        if (lowered.kind !== "modify") throw kindChanged();
        const bodies = this.#followBodies(tx, lowered.plan, context);
        if (bodies !== null) await bodies;
        const started = this.#startModify(
          tx,
          { lowered, params: update.params },
          context,
          !update.ofTarget,
        );
        running = started;
        const done = await started.executed;
        started.acknowledge();
        await started.settled?.();
        usedSequence ||= started.usedSequence?.() === true;
        running = null;
        return done;
      };
      const merge = async () => {
        const table = tableNamed(tx.catalog, input.table);
        const counts: Record<string, number> = {};
        const tables = new Set<number>();
        const merged = await this.#takeMergeSource(tx, table, input, context);
        if (merged !== null) {
          counts[table.name] = 1;
          tables.add(table.id);
          for (const update of merged.updates) {
            const done = await run(update);
            for (const [name, count] of Object.entries(done.counts ?? {}))
              counts[name] = (counts[name] ?? 0) + count;
            for (const id of done.tables) tables.add(id);
          }
          await this.#atStatement(tx, context, (statement) =>
            checkTarget(statement, table, merged.rows),
          );
        }
        return { command: "MERGE", rowCount: null, counts, tables: [...tables] };
      };
      return {
        executed: merge(),
        acknowledge: () => undefined,
        abort: (reason) => running?.abort(reason),
        settled: () => running?.settled?.() ?? Promise.resolve(),
        usedSequence: () => usedSequence || running?.usedSequence?.() === true,
      };
    };
    if (this.#state !== "open" || this.#tx === null) return this.#autocommit([], start, context);
    this.#hasWrites = true;
    const started = start(this.#tx);
    const done = started.executed.then(({ command, counts }) => {
      for (const [table, rows] of Object.entries(counts ?? {}))
        this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
      return { command, rowCount: null, counts, lsn: null };
    });
    return {
      results: emptyStream(),
      done: this.#abortOnFailure(done),
      reachedCommit: false,
      commits: false,
    };
  }

  /** `work` as a statement of `tx`. */
  async #atStatement<T>(
    tx: WriteTransaction,
    context: RunContext,
    work: (statement: StatementImpl) => Promise<T>,
  ): Promise<T> {
    const statement = tx.statement({
      forwarding: this.#forwarding(context),
      rules: this.#rules(() => statement.catalog),
      signal: context.signal,
    });
    try {
      if (!(statement instanceof StatementImpl))
        throw new TypeError("mergeKey needs the native statement");
      const done = await work(statement);
      await statement.end();
      return done;
    } catch (error) {
      statement.rollback();
      throw error;
    }
  }

  async #takeMergeSource(
    tx: WriteTransaction,
    table: TableDef,
    input: BatchWrite,
    context: RunContext,
  ): Promise<Merged | null> {
    const { signal } = context;
    const types = keyTypes(table);
    const columns = need(input.keys);
    checkKeyWidth(table, columns.length);
    return this.#atStatement(tx, context, async (statement) => {
      const { view } = statement;
      const grant = await this.#followingGrant(batchInputMinimumBytes(types), view, true, signal);
      let keys: MergeKeys;
      try {
        keys = await mergeKeys({
          table,
          keys: { columns, rowCount: input.rowCount },
          forwards: this.#writePath().keyForwards(view),
          now: this.#runTime(context),
          governor: this.#engine.options.governor,
          grant,
          signal,
        });
      } finally {
        grant.close();
      }
      const rows = await takeSource(statement, table, keys);
      if (rows === null) return null;
      return { rows, updates: referenceUpdates(statement.catalog, table, rows) };
    });
  }

  resolveKeys(
    table: string,
    keys: readonly WireValue[],
    context: RunContext,
  ): Promise<OwnedAdminReply<ResolvedKeys>> {
    return this.#abortOnFailure(this.#resolveKeys(table, keys, context));
  }

  async #resolveKeys(
    name: string,
    keys: readonly WireValue[],
    context: RunContext,
  ): Promise<OwnedAdminReply<ResolvedKeys>> {
    this.#checkUsable();
    this.#takeSnapshot();
    const { signal } = context;
    const now = this.#runTime(context);
    const at = async (view: Snapshot): Promise<OwnedAdminReply<ResolvedKeys>> => {
      const reply = await resolveKeys({
        table: tableNamed(view.catalog, name),
        keys,
        forwards: this.#writePath().keyForwards(view),
        now,
        governor: this.#engine.options.governor,
        holdings: () => this.waitHoldings(),
        signal,
      });
      try {
        await this.#engine.durable(view.observedLsn);
        return reply;
      } catch (error) {
        reply.close();
        throw error;
      }
    };
    if (this.#state === "open" && this.#tx !== null) {
      const statement = this.#tx.statement({
        forwarding: { now },
        readOnly: true,
        rules: this.#rules(() => statement.catalog),
        signal,
      });
      try {
        const reply = await at(statement.view);
        await statement.end();
        return reply;
      } catch (error) {
        statement.rollback();
        throw error;
      }
    }
    if (this.#state === "open") return at(this.#transactionPin());
    const pin = this.#writePath().pin(this.#pinOptions());
    try {
      return await at(pin);
    } finally {
      pin.release();
    }
  }

  #lowerBatchWriteBound(
    input: BatchWrite,
    catalog: CatalogView,
  ): {
    readonly lowered: LoweredModify;
    readonly params: readonly WireValue[];
    readonly batchInput: BatchInput | undefined;
  } {
    const table = tableNamed(catalog, input.table);
    const returning = resolveBatchReturning(table, input.returning);
    const returningKey = input.returning === null ? null : [...input.returning];
    if (input.op === "insert" || input.op === "upsert") {
      const writeOp = input.op;
      const build = (): LoweredModify => {
        const options = this.#engine.options;
        const base = options.planner.lowerWrite(
          { table: input.table, op: writeOp, names: input.names },
          {
            catalog,
            statistics: this.#engine.statistics,
            costs: options.costs ?? EXECUTOR_COSTS,
          },
        );
        if (base.plan.root.op !== "modify") throw new TypeError("Missing batch modification root");
        let root = base.plan.root;
        if (input.op === "insert" && input.ignoreConflicts) {
          root = {
            ...root,
            kind: "upsert",
            onConflict: {
              arbiters: [],
              indexId: -1,
              action: "nothing",
              assignments: [],
              where: null,
            },
          };
        } else if (
          input.op === "upsert" &&
          input.conflictWhere !== undefined &&
          input.conflictWhere !== null
        ) {
          if (root.onConflict === null)
            throw new TypeError("Missing ON CONFLICT clause on lowered upsert");
          root = {
            ...root,
            onConflict: {
              ...root.onConflict,
              where: resolveBatchConflictWhere(table, input.conflictWhere),
            },
          };
        }
        if (returning !== null) {
          root = {
            ...root,
            returning: returning.exprs,
            output: returning.output,
          };
        }
        return {
          ...base,
          columns: returning?.columns ?? [],
          plan: {
            ...base.plan,
            root,
            columns: returning?.output ?? [],
          },
        };
      };
      const canCache = input.conflictWhere === undefined || input.conflictWhere === null;
      const lowered = canCache
        ? this.#engine.batchWritePlan(
            JSON.stringify([
              writeOp,
              input.table,
              input.ignoreConflicts,
              input.names,
              returningKey,
            ]),
            catalog,
            build,
          )
        : build();
      return {
        lowered,
        params: [],
        batchInput: { columns: inputColumns(input), rowCount: input.rowCount },
      };
    }
    if (input.rowCount === 1) {
      const single = tryParameterizedSingleKeyedModify(
        input,
        table,
        catalog,
        returning,
        returningKey,
        this.#engine,
      );
      if (single !== null) {
        return { lowered: single.lowered, params: single.params, batchInput: undefined };
      }
    }
    return {
      lowered: buildKeyedBatchModify(input, table, catalog, returning),
      params: [],
      batchInput: { columns: inputColumns(input), rowCount: input.rowCount },
    };
  }

  async begin(readOnly: boolean, signal: AbortSignal): Promise<void> {
    if (this.#state !== "idle")
      throw new TypeError("A transaction is already open in this session");
    // A read-only transaction takes its snapshot at its first statement (`#transactionPin`).
    if (!readOnly) this.#tx = await this.#beginWrite({ signal });
    this.#modes = { ...DEFAULT_TRANSACTION_MODES, readOnly };
    this.#snapshotTaken = false;
    this.#hasWrites = false;
    this.#startedAtMs = this.#engine.now();
    this.#transaction++;
    this.#state = "open";
  }

  commit(context: RunContext): Run {
    const state = this.#state;
    if (state === "idle")
      return {
        results: emptyStream(),
        done: Promise.resolve({ command: "COMMIT", rowCount: null, counts: null, lsn: null }),
        reachedCommit: false,
        commits: false,
      };
    if (state === "timedOut") {
      this.#state = "idle";
      return failedRun(
        new TransactionIdleTimeoutError(
          this.#engine.options.transactionIdleTimeoutMs ?? DEFAULT_TRANSACTION_IDLE_TIMEOUT_MS,
        ),
      );
    }
    if (state === "failed") {
      return {
        results: emptyStream(),
        done: this.rollbackAsync().then(() => ({
          command: "ROLLBACK",
          rowCount: null,
          counts: null,
          lsn: null,
        })),
        reachedCommit: false,
        commits: false,
      };
    }
    const tx = this.#tx;
    if (tx === null) {
      this.#endTransaction();
      this.#state = "idle";
      return {
        results: emptyStream(),
        done: Promise.resolve({ command: "COMMIT", rowCount: null, counts: null, lsn: null }),
        reachedCommit: false,
        commits: false,
      };
    }
    const run = makeRun(emptyStream(), true);
    const writePath = this.#writePath();
    run.reachedCommit = true;
    run.done = (async (): Promise<RunOutcome> => {
      try {
        const counts = this.#txCounts;
        const receipt = await tx.commit(
          context.request === null
            ? null
            : { ...context.request, counts, returning: false, command: "COMMIT" },
        );
        if (writePath.durability === "strict") await receipt.durable;
        if (receipt.wrote) this.#seenLsn = receipt.lsn;
        return {
          command: "COMMIT",
          rowCount: null,
          counts,
          lsn: receipt.wrote ? receipt.lsn : null,
        };
      } finally {
        this.#endTransaction();
        this.#state = "idle";
      }
    })();
    run.done.catch(() => undefined);
    return run;
  }

  rollback(): void {
    this.#tx?.rollback();
    this.#endTransaction();
    this.#state = "idle";
  }

  async rollbackAsync(): Promise<void> {
    const tx = this.#tx;
    if (tx !== null) {
      if (tx.rollbackAsync !== undefined) await tx.rollbackAsync();
      else tx.rollback();
      if (this.#tx !== tx) return;
    }
    this.#endTransaction();
    this.#state = "idle";
  }

  expire(): void {
    if (this.#state !== "open" && this.#state !== "failed") return;
    this.#tx?.rollback();
    this.#endTransaction();
    this.#state = "timedOut";
  }

  fail(): void {
    if (this.#state === "open") this.#state = "failed";
  }

  close(): void {
    try {
      this.rollback();
    } finally {
      if (this.#privatePlans !== null) this.#engine.closePrivatePlans(this.#privatePlans);
      this.#txRules?.close();
      this.#txRules = null;
    }
  }
}

function tableNamed(catalog: CatalogView, name: string): TableDef {
  const table = catalog.tableByName(name);
  if (table === undefined) throw new PlanningError(`relation "${name}" does not exist`, "42P01");
  return table;
}

const BATCH_CONFLICT_OPERATORS = new Set<string>(["=", "<>", "<", "<=", ">", ">=", "is", "is not"]);

const MAX_BATCH_WIRE_VALUE_DEPTH = 32;

function isBatchWireValue(value: unknown, depth = 0): value is WireValue {
  if (
    value === null ||
    typeof value === "boolean" ||
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "string" ||
    value instanceof Date ||
    value instanceof Uint8Array
  )
    return true;
  if (Array.isArray(value)) {
    if (depth >= MAX_BATCH_WIRE_VALUE_DEPTH) return false;
    for (const item of value) {
      if (!isBatchWireValue(item, depth + 1)) return false;
    }
    return true;
  }
  return false;
}

function validateConflictWhere(raw: unknown): void {
  if (typeof raw !== "object" || raw === null || Array.isArray(raw))
    throw new TypeError("Batch write conflictWhere must be an object");
  const candidate = raw as { column?: unknown; operator?: unknown; value?: unknown };
  if (typeof candidate.column !== "string" || candidate.column.length === 0)
    throw new TypeError("Batch write conflictWhere.column must be a non-empty string");
  if (typeof candidate.operator !== "string" || !BATCH_CONFLICT_OPERATORS.has(candidate.operator))
    throw new TypeError(`Invalid upsert conflictWhere operator: ${String(candidate.operator)}`);
  if (!isBatchWireValue(candidate.value))
    throw new TypeError("Batch write conflictWhere.value must be a valid parameter value");
  if (
    (candidate.operator === "is" || candidate.operator === "is not") &&
    candidate.value !== null &&
    typeof candidate.value !== "boolean"
  )
    throw new TypeError(
      `Batch write conflictWhere operator "${candidate.operator}" requires null or a boolean value`,
    );
}

const LITERAL_BIND_CHARGE = {
  allocate: () => true,
  free: () => undefined,
};

function resolveBatchConflictWhere(
  table: TableDef,
  conflictWhere: WireUpsertConflictWhere,
): ScalarExpr {
  const pos = table.columns.findIndex((candidate) => candidate.name === conflictWhere.column);
  const def = table.columns[pos];
  if (pos < 0 || def === undefined)
    throw new PlanningError(
      `column "${conflictWhere.column}" of relation "${table.name}" does not exist`,
      "42703",
    );
  const colExpr: ScalarExpr = { op: "column", index: pos, type: def.type };
  if (conflictWhere.operator === "is" || conflictWhere.operator === "is not") {
    if (conflictWhere.value === null) {
      return {
        op: "isNull",
        negated: conflictWhere.operator === "is not",
        arg: colExpr,
        type: { kind: "bool" },
      };
    }
    if (typeof conflictWhere.value !== "boolean")
      throw new TypeError(
        `Batch write conflictWhere operator "${conflictWhere.operator}" requires null or a boolean value`,
      );
    if (def.type.kind !== "bool")
      throw new PlanningError(
        `argument of IS ${conflictWhere.value ? "TRUE" : "FALSE"} must be type boolean`,
        "42804",
      );
    const literal: FlatVector = {
      form: "flat",
      type: { kind: "bool" },
      length: 1,
      validity: null,
      data: { layout: "bool", values: Uint8Array.of(conflictWhere.value ? 1 : 0) },
    };
    return {
      op: "distinctFrom",
      negated: conflictWhere.operator === "is",
      left: colExpr,
      right: { op: "literal", value: literal, type: { kind: "bool" } },
      type: { kind: "bool" },
    };
  }
  const literal = bindParameter(def.type, conflictWhere.value, 0, LITERAL_BIND_CHARGE);
  return {
    op: "compare",
    cmp: conflictWhere.operator,
    left: colExpr,
    right: { op: "literal", value: literal, type: def.type },
    collation: null,
    type: { kind: "bool" },
  };
}

/** A `db.update()` with two rows for one stored row fails as `typedTable().update()` does. */
function repeatedKeyRefusal(error: unknown, input: Pick<BatchWrite, "op" | "table">): unknown {
  return error instanceof RepeatedTargetError && input.op === "update"
    ? new TypeError(`Duplicate key in update: two rows address the same row of ${input.table}`)
    : error;
}

/** A batch write's columns as its plan reads them: the keys apart follow those of `names`. */
const inputColumns = ({ columns, keys = [] }: BatchWrite): readonly WireInputColumn[] => [
  ...columns,
  ...keys,
];

/** Refuses keys that have another number of values than the table's primary key. */
function checkKeyWidth(table: TableDef, width: number): void {
  const primary = table.indexes.find(({ id }) => id === table.primaryKey);
  if (primary === undefined)
    throw new PlanningError(`table "${table.name}" has no primary key`, "42P10");
  if (primary.columnIds.length !== width)
    throw new TypeError(
      `The primary key of "${table.name}" has ${String(primary.columnIds.length)} columns, not ${String(width)}`,
    );
}

function batchWriteCommand(raw: unknown): "INSERT" | "UPDATE" | "DELETE" | "MERGE" {
  if (typeof raw !== "object" || raw === null) return "INSERT";
  const op = (raw as { op?: unknown }).op;
  if (op === "merge") return "MERGE";
  return op === "delete" ? "DELETE" : op === "update" ? "UPDATE" : "INSERT";
}

function validateBatchWriteInput(raw: unknown): asserts raw is BatchWrite {
  if (typeof raw !== "object" || raw === null) throw new TypeError("Invalid batch write input");
  const input = raw as Record<string, unknown>;
  if (typeof input.table !== "string" || input.table.length === 0)
    throw new TypeError("Batch write table must be a non-empty string");
  if (
    input.op !== "insert" &&
    input.op !== "upsert" &&
    input.op !== "update" &&
    input.op !== "delete" &&
    input.op !== "merge"
  )
    throw new TypeError(`Invalid batch write op: ${String(input.op)}`);
  if (
    typeof input.rowCount !== "number" ||
    !Number.isSafeInteger(input.rowCount) ||
    input.rowCount < 0
  )
    throw new TypeError("Batch write rowCount must be a non-negative safe integer");
  if (!Array.isArray(input.names) || !Array.isArray(input.columns))
    throw new TypeError("Batch write names and columns must be arrays");
  if (input.names.length !== input.columns.length)
    throw new TypeError("Batch write names and columns lengths must match");
  if (input.op === "merge" ? !Array.isArray(input.keys) || input.rowCount !== 2 : false)
    throw new TypeError("A merge names two rows");
  if (input.keys !== undefined && !Array.isArray(input.keys))
    throw new TypeError("Batch write keys must be an array");
  if (input.keys !== undefined && input.op !== "update" && input.op !== "merge")
    throw new TypeError("Batch write keys are only supported on update");
  if (typeof input.ignoreConflicts !== "boolean")
    throw new TypeError("Batch write ignoreConflicts must be a boolean");
  if (input.conflictWhere !== undefined && input.conflictWhere !== null) {
    validateConflictWhere(input.conflictWhere);
  }
  if (
    input.returning !== null &&
    (!Array.isArray(input.returning) || input.returning.some((name) => typeof name !== "string"))
  )
    throw new TypeError("Batch write returning must be null or a string array");

  const seenNames = new Set<string>();
  for (const name of input.names as unknown[]) {
    if (typeof name !== "string") throw new TypeError("Batch write column names must be strings");
    if (seenNames.has(name)) throw new PlanningError("column specified more than once", "42701");
    seenNames.add(name);
  }

  const rows = input.rowCount;
  const validityWords = Math.ceil(rows / 32);
  const columns = [...(input.columns as unknown[]), ...((input.keys ?? []) as unknown[])];
  for (let i = 0; i < columns.length; i++) {
    const rawCol = columns[i];
    if (typeof rawCol !== "object" || rawCol === null)
      throw new TypeError(`Batch write column ${String(i)} must be an object`);
    const col = rawCol as Record<string, unknown>;
    switch (col.kind) {
      case "values":
        if (!Array.isArray(col.values) || col.values.length !== rows)
          throw new TypeError(`Batch write column ${String(i)} values length mismatch`);
        break;
      case "bool":
        if (!(col.values instanceof Uint8Array) || col.values.length !== rows)
          throw new TypeError(`Batch write column ${String(i)} bool buffer length mismatch`);
        if (
          col.validity !== null &&
          (!(col.validity instanceof Uint32Array) || col.validity.length < validityWords)
        )
          throw new TypeError(`Batch write column ${String(i)} validity length mismatch`);
        break;
      case "i32":
        if (!(col.values instanceof Int32Array) || col.values.length !== rows)
          throw new TypeError(`Batch write column ${String(i)} i32 buffer length mismatch`);
        if (
          col.validity !== null &&
          (!(col.validity instanceof Uint32Array) || col.validity.length < validityWords)
        )
          throw new TypeError(`Batch write column ${String(i)} validity length mismatch`);
        break;
      case "f64":
      case "date_ms":
        if (!(col.values instanceof Float64Array) || col.values.length !== rows)
          throw new TypeError(`Batch write column ${String(i)} ${col.kind} buffer length mismatch`);
        if (
          col.validity !== null &&
          (!(col.validity instanceof Uint32Array) || col.validity.length < validityWords)
        )
          throw new TypeError(`Batch write column ${String(i)} validity length mismatch`);
        break;
      case "i64":
        if (!(col.values instanceof BigInt64Array) || col.values.length !== rows)
          throw new TypeError(`Batch write column ${String(i)} i64 buffer length mismatch`);
        if (
          col.validity !== null &&
          (!(col.validity instanceof Uint32Array) || col.validity.length < validityWords)
        )
          throw new TypeError(`Batch write column ${String(i)} validity length mismatch`);
        break;
      case "utf8": {
        if (
          !(col.bytes instanceof Uint8Array) ||
          !(col.offsets instanceof Int32Array) ||
          col.offsets.length !== rows + 1
        )
          throw new TypeError(`Batch write column ${String(i)} utf8 buffer mismatch`);
        if (
          col.validity !== null &&
          (!(col.validity instanceof Uint32Array) || col.validity.length < validityWords)
        )
          throw new TypeError(`Batch write column ${String(i)} validity length mismatch`);
        let prev = 0;
        for (let r = 0; r <= rows; r++) {
          const offset = col.offsets[r] ?? -1;
          if (offset < prev || offset > col.bytes.length)
            throw new TypeError(`Batch write column ${String(i)} utf8 offsets are invalid`);
          prev = offset;
        }
        break;
      }
      default:
        throw new TypeError(`Unsupported batch write column kind: ${String(col.kind)}`);
    }
  }
}

function resolveBatchReturning(
  table: TableDef,
  returning: readonly string[] | null,
): {
  readonly exprs: ScalarExpr[];
  readonly output: OutputColumn[];
  readonly columns: WireColumnMeta[];
} | null {
  if (returning === null || returning.length === 0) return null;
  const exprs: ScalarExpr[] = [];
  const output: OutputColumn[] = [];
  const columns: WireColumnMeta[] = [];
  const pushColumn = (pos: number, def: ColumnDef) => {
    const outputCol: OutputColumn = { name: def.name, type: def.type, nullable: def.nullable };
    exprs.push({ op: "column", index: pos, type: def.type });
    output.push(outputCol);
    columns.push(resultColumn(outputCol, def.type.kind === "int64"));
  };
  for (const name of returning) {
    if (name === "*") {
      for (const [pos, def] of table.columns.entries()) pushColumn(pos, def);
      continue;
    }
    const pos = table.columns.findIndex((candidate) => candidate.name === name);
    const def = table.columns[pos];
    if (pos < 0 || def === undefined)
      throw new PlanningError(`column "${name}" does not exist`, "42703");
    pushColumn(pos, def);
  }
  return { exprs, output, columns };
}

const BATCH_KEY_LOOKUP_MAX = 8;
const BATCH_UTF8_DECODER = new TextDecoder("utf-8", { ignoreBOM: true });

function isBatchLookupKeyType(type: PhysicalType): boolean {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "int64":
    case "float32":
    case "float64":
    case "decimal":
    case "date":
    case "time":
    case "timestamp":
    case "text":
    case "bytes":
    case "uuid":
      return true;
    default:
      return false;
  }
}

function wireColumnLiteral(
  col: WireInputColumn,
  row: number,
  def: ColumnDef,
): ScalarExpr | null | "fallback" {
  const type = def.type;
  if (col.kind === "values") {
    const value = col.values[row];
    if (value === null || value === undefined) return null;
    if (
      (type.kind === "float64" || type.kind === "float32") &&
      typeof value === "number" &&
      Number.isNaN(value)
    )
      return "fallback";
    try {
      const bound = bindParameter(type, value, 0, LITERAL_BIND_CHARGE);
      return { op: "literal", value: bound, type };
    } catch {
      return "fallback";
    }
  }
  if (col.validity !== null && ((col.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) {
    return null;
  }
  if (col.kind === "i32" && type.kind === "int32" && type.bits === 32) {
    const value = col.values[row] ?? 0;
    return {
      op: "literal",
      value: {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "i32", values: Int32Array.of(value) },
      },
      type,
    };
  }
  if (col.kind === "i64" && type.kind === "int64") {
    const value = col.values[row] ?? 0n;
    return {
      op: "literal",
      value: {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "int64", values: { repr: "int64", values: BigInt64Array.of(value) } },
      },
      type,
    };
  }
  if (col.kind === "f64" && type.kind === "float64") {
    const value = col.values[row] ?? 0;
    if (Number.isNaN(value)) return "fallback";
    return {
      op: "literal",
      value: {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "f64", values: Float64Array.of(value) },
      },
      type,
    };
  }
  if (col.kind === "utf8" && type.kind === "text" && type.maxLength === undefined && !type.fixed) {
    const start = col.offsets[row] ?? 0;
    const end = col.offsets[row + 1] ?? start;
    return {
      op: "literal",
      value: {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: {
          layout: "varlen",
          bytes: col.bytes.slice(start, end),
          offsets: Int32Array.of(0, end - start),
        },
      },
      type,
    };
  }
  let raw: WireValue;
  switch (col.kind) {
    case "bool":
      raw = (col.values[row] ?? 0) !== 0;
      break;
    case "i32":
      raw = col.values[row] ?? 0;
      break;
    case "f64": {
      const value = col.values[row] ?? 0;
      if ((type.kind === "float64" || type.kind === "float32") && Number.isNaN(value))
        return "fallback";
      raw = value;
      break;
    }
    case "date_ms":
      raw = new Date(col.values[row] ?? 0);
      break;
    case "i64":
      raw = col.values[row] ?? 0n;
      break;
    case "utf8": {
      const start = col.offsets[row] ?? 0;
      const end = col.offsets[row + 1] ?? start;
      raw = BATCH_UTF8_DECODER.decode(col.bytes.subarray(start, end));
      break;
    }
  }
  try {
    const bound = bindParameter(type, raw, 0, LITERAL_BIND_CHARGE);
    return { op: "literal", value: bound, type };
  } catch {
    return "fallback";
  }
}

function extractBatchKeyLookupTuples(
  input: BatchWrite,
  primary: TableDef["indexes"][number],
  pkDefs: readonly ColumnDef[],
  pkInputPositions: readonly number[],
): ScalarExpr[][] | null {
  if (input.rowCount <= 0 || input.rowCount > BATCH_KEY_LOOKUP_MAX || primary.invalid === true)
    return null;
  for (const def of pkDefs) if (!isBatchLookupKeyType(def.type)) return null;

  const tuples: ScalarExpr[][] = [];
  const singleCol = pkDefs.length === 1;
  const columns = inputColumns(input);
  const singleColData = singleCol ? columns[pkInputPositions[0] ?? 0] : undefined;
  const seenI32 =
    singleCol && singleColData?.kind === "i32" && pkDefs[0]?.type.kind === "int32"
      ? new Set<number>()
      : null;
  const seenI64 =
    singleCol && singleColData?.kind === "i64" && pkDefs[0]?.type.kind === "int64"
      ? new Set<bigint>()
      : null;

  for (let row = 0; row < input.rowCount; row++) {
    if (seenI32 !== null && singleColData?.kind === "i32") {
      if (
        singleColData.validity !== null &&
        ((singleColData.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0
      )
        continue;
      const v = singleColData.values[row] ?? 0;
      if (seenI32.has(v)) continue;
      seenI32.add(v);
    } else if (seenI64 !== null && singleColData?.kind === "i64") {
      if (
        singleColData.validity !== null &&
        ((singleColData.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0
      )
        continue;
      const v = singleColData.values[row] ?? 0n;
      if (seenI64.has(v)) continue;
      seenI64.add(v);
    }
    const tuple: ScalarExpr[] = [];
    let hasNull = false;
    for (let i = 0; i < pkDefs.length; i++) {
      const col = columns[pkInputPositions[i] ?? 0];
      const def = pkDefs[i];
      if (col === undefined || def === undefined) return null;
      const lit = wireColumnLiteral(col, row, def);
      if (lit === "fallback") return null;
      if (lit === null) {
        hasNull = true;
        break;
      }
      tuple.push(lit);
    }
    if (!hasNull) tuples.push(tuple);
  }
  return tuples;
}

function isParameterizableType(type: PhysicalType): boolean {
  if (type.kind === "text") return type.fixed !== true;
  if (type.kind === "array") return isParameterizableType(type.element);
  return type.kind !== "locator";
}

function extractSingleWireParam(
  col: WireInputColumn,
  def: ColumnDef,
  allowNull: boolean,
): { readonly ok: true; readonly value: WireValue } | { readonly ok: false } {
  const type = def.type;
  if (!isParameterizableType(type)) return { ok: false };
  if (col.kind === "values") {
    const v = col.values[0];
    if (v === null || v === undefined) return allowNull ? { ok: true, value: null } : { ok: false };
    switch (type.kind) {
      case "float64":
        return typeof v === "number" && !Number.isNaN(v) ? { ok: true, value: v } : { ok: false };
      case "float32":
        return typeof v === "number" &&
          !Number.isNaN(v) &&
          (!Number.isFinite(v) || Number.isFinite(Math.fround(v)))
          ? { ok: true, value: v }
          : { ok: false };
      case "int32":
        return typeof v === "number" &&
          Number.isInteger(v) &&
          v >= -2_147_483_648 &&
          v <= 2_147_483_647
          ? { ok: true, value: v }
          : { ok: false };
      case "int64":
        return (typeof v === "bigint" && v >= INT64_MIN && v <= INT64_MAX) ||
          (typeof v === "number" && Number.isSafeInteger(v))
          ? { ok: true, value: v }
          : { ok: false };
      case "bool":
        return typeof v === "boolean" ? { ok: true, value: v } : { ok: false };
      case "text":
        return typeof v === "string" && type.maxLength === undefined && !type.fixed
          ? { ok: true, value: v }
          : { ok: false };
      case "timestamp": {
        if (!(v instanceof Date) || Number.isNaN(v.getTime())) return { ok: false };
        const micros = timestampFromDate(v);
        return micros >= TIMESTAMP_MIN && micros < TIMESTAMP_END
          ? { ok: true, value: v }
          : { ok: false };
      }
      default:
        return { ok: false };
    }
  }
  if (col.validity !== null && ((col.validity[0] ?? 0) & 1) === 0) {
    return allowNull ? { ok: true, value: null } : { ok: false };
  }
  switch (col.kind) {
    case "bool":
      return type.kind === "bool" ? { ok: true, value: (col.values[0] ?? 0) !== 0 } : { ok: false };
    case "i32":
      return type.kind === "int32" && type.bits === 32
        ? { ok: true, value: col.values[0] ?? 0 }
        : { ok: false };
    case "f64": {
      const value = col.values[0] ?? 0;
      if (Number.isNaN(value)) return { ok: false };
      if (type.kind === "float64") return { ok: true, value };
      return type.kind === "float32" &&
        (!Number.isFinite(value) || Number.isFinite(Math.fround(value)))
        ? { ok: true, value }
        : { ok: false };
    }
    case "i64":
      return type.kind === "int64" ? { ok: true, value: col.values[0] ?? 0n } : { ok: false };
    case "date_ms": {
      if (type.kind !== "timestamp") return { ok: false };
      const d = new Date(col.values[0] ?? 0);
      if (Number.isNaN(d.getTime())) return { ok: false };
      const micros = timestampFromDate(d);
      return micros >= TIMESTAMP_MIN && micros < TIMESTAMP_END
        ? { ok: true, value: d }
        : { ok: false };
    }
    case "utf8": {
      if (type.kind !== "text" || type.maxLength !== undefined || type.fixed) return { ok: false };
      const start = col.offsets[0] ?? 0;
      const end = col.offsets[1] ?? start;
      return { ok: true, value: BATCH_UTF8_DECODER.decode(col.bytes.subarray(start, end)) };
    }
  }
}

function tryParameterizedSingleKeyedModify(
  input: BatchWrite,
  table: TableDef,
  catalog: CatalogView,
  returning: ReturnType<typeof resolveBatchReturning>,
  returningKey: readonly string[] | null,
  engine: {
    batchWritePlan(key: string, catalog: CatalogView, build: () => LoweredModify): LoweredModify;
  },
): { readonly lowered: LoweredModify; readonly params: WireValue[] } | null {
  const op = input.op as "update" | "delete";
  const primary = table.indexes.find((index) => index.id === table.primaryKey);
  if (primary === undefined || primary.invalid === true) return null;
  if (input.keys !== undefined && input.keys.length !== primary.columnIds.length) return null;

  const targets: ColumnDef[] = [];
  for (const name of input.names) {
    const def = table.columns.find((candidate) => candidate.name === name);
    if (def === undefined) return null;
    targets.push(def);
  }
  const pkDefs: ColumnDef[] = [];
  for (const id of primary.columnIds) {
    const def = table.columns.find((candidate) => candidate.id === id);
    if (def === undefined || !isBatchLookupKeyType(def.type)) return null;
    pkDefs.push(def);
  }
  const pkInputPositions: number[] = [];
  for (let k = 0; k < pkDefs.length; k++) {
    if (input.keys !== undefined) {
      pkInputPositions.push(targets.length + k);
    } else {
      const pos = targets.indexOf(need(pkDefs[k]));
      if (pos < 0) return null;
      pkInputPositions.push(pos);
    }
  }
  const assignedTargets =
    op !== "update"
      ? []
      : input.keys !== undefined
        ? targets
        : targets.filter((def) => !primary.columnIds.includes(def.id));
  if (op === "update") {
    for (const def of assignedTargets) {
      if (def.generatedSql !== null || def.identityAlways === true) return null;
    }
  }

  const allCols = inputColumns(input);
  const params: WireValue[] = [];
  for (let i = 0; i < pkDefs.length; i++) {
    const col = allCols[pkInputPositions[i] ?? 0];
    const def = pkDefs[i];
    if (col === undefined || def === undefined) return null;
    const got = extractSingleWireParam(col, def, false);
    if (!got.ok) return null;
    params.push(got.value);
  }
  if (op === "update") {
    for (const def of assignedTargets) {
      const inputPos = targets.indexOf(def);
      const col = input.columns[inputPos];
      if (col === undefined) return null;
      const got = extractSingleWireParam(col, def, true);
      if (!got.ok) return null;
      params.push(got.value);
    }
  }

  const cacheKey = JSON.stringify([
    `${op}1`,
    input.table,
    input.keys !== undefined,
    input.names,
    returningKey,
  ]);
  const lowered = engine.batchWritePlan(cacheKey, catalog, () => {
    const generatedCols = table.columns.filter((def) => def.generatedSql !== null);
    const usesRules = catalog.tables.some(
      (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
    );
    const locatorType = { kind: "locator" as const, tableId: table.id };
    const locatorCol: OutputColumn = { name: "__locator", type: locatorType, nullable: false };
    const needOldRow =
      returning !== null ||
      (op === "update" && (generatedCols.length > 0 || table.checks.length > 0)) ||
      triggersNeedOldRow(catalog, table.id, op, false);
    const scanCols = needOldRow ? table.columns : pkDefs;
    const targetOutput: OutputColumn[] = [
      ...scanCols.map((def) => ({ name: def.name, type: def.type, nullable: def.nullable })),
      locatorCol,
    ];
    const targetScan: Rel = {
      op: "keyLookup",
      id: 1,
      tableId: table.id,
      indexId: primary.id,
      keys: [pkDefs.map((def, i) => ({ op: "param", slot: i, type: def.type }))],
      columns: scanCols.map((def) => def.id),
      emitLocator: true,
      output: targetOutput,
    };
    const locatorIndex = targetOutput.length - 1;
    const projectExprs: ScalarExpr[] = [{ op: "column", index: locatorIndex, type: locatorType }];
    const projectOutput: OutputColumn[] = [locatorCol];
    const assignedDefs: ColumnDef[] = [];
    const paramTypes: PhysicalType[] = pkDefs.map((def) => def.type);
    if (op === "update") {
      for (let i = 0; i < assignedTargets.length; i++) {
        const def = assignedTargets[i];
        if (def === undefined) continue;
        const slot = pkDefs.length + i;
        paramTypes.push(def.type);
        projectExprs.push({ op: "param", slot, type: def.type });
        projectOutput.push({ name: def.name, type: def.type, nullable: true });
        assignedDefs.push(def);
      }
      for (const def of generatedCols) {
        projectExprs.push(nullLiteral(def.type));
        projectOutput.push({ name: def.name, type: def.type, nullable: true });
        assignedDefs.push(def);
      }
    }
    if (needOldRow) {
      for (const [pos, def] of table.columns.entries()) {
        projectExprs.push({ op: "column", index: pos, type: def.type });
        projectOutput.push({ name: def.name, type: def.type, nullable: def.nullable });
      }
    }
    const projectRel: Rel = {
      op: "project",
      id: 4,
      input: targetScan,
      exprs: projectExprs,
      output: projectOutput,
    };
    const root: Rel = {
      op: "modify",
      id: 5,
      kind: op,
      tableId: table.id,
      usesRules,
      deferGenerated: generatedCols.length > 0,
      input: projectRel,
      assigned: assignedDefs.map((def) => def.id),
      onRepeat: op === "update" ? "error" : "first",
      uniqueTargets: false,
      onConflict: null,
      returning: returning?.exprs ?? null,
      ...(needOldRow ? { oldRow: true } : {}),
      output: returning?.output ?? [],
    };
    return {
      kind: "modify",
      text: "",
      catalogVersion: catalog.version,
      command: op === "delete" ? "DELETE" : "UPDATE",
      controlsTransaction: false,
      rowLocking: "none",
      parameters: paramTypes,
      columns: returning?.columns ?? [],
      reads: [table.id],
      basis: [],
      writes: [table.id],
      plan: {
        root,
        columns: returning?.output ?? [],
        parameters: paramTypes,
        placeholderCount: paramTypes.length,
        clockSlot: null,
        initPlans: [],
        catalogVersion: catalog.version,
        volatile: false,
      },
    };
  });
  return { lowered, params };
}

function buildKeyedBatchModify(
  input: BatchWrite,
  table: TableDef,
  catalog: CatalogView,
  returning: ReturnType<typeof resolveBatchReturning>,
): LoweredModify {
  const op = input.op as "update" | "delete";
  const primary = table.indexes.find((index) => index.id === table.primaryKey);
  if (primary === undefined)
    throw new PlanningError(`table "${table.name}" has no primary key to ${op} by`, "42P10");

  const targets: ColumnDef[] = input.names.map((name) => {
    const def = table.columns.find((candidate) => candidate.name === name);
    if (def === undefined)
      throw new PlanningError(
        `column "${name}" of relation "${table.name}" does not exist`,
        "42703",
      );
    return def;
  });

  const pkDefs: ColumnDef[] = primary.columnIds.map((id) => {
    const def = table.columns.find((candidate) => candidate.id === id);
    if (def === undefined)
      throw new PlanningError(`primary key column ${String(id)} vanished`, "XX000");
    return def;
  });

  const generatedCols = table.columns.filter((def) => def.generatedSql !== null);
  const usesRules = catalog.tables.some(
    (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
  );
  const locatorType = { kind: "locator" as const, tableId: table.id };
  const locatorCol: OutputColumn = { name: "__locator", type: locatorType, nullable: false };

  // Empty array-of-objects batch (`db.update("t", [])` / `db.delete("t", [])`): `names` is empty.
  if (input.rowCount === 0 && input.names.length === 0) {
    const needOldRow = returning !== null || triggersNeedOldRow(catalog, table.id, op, false);
    const oldCols: OutputColumn[] = needOldRow
      ? table.columns.map((def) => ({ name: def.name, type: def.type, nullable: def.nullable }))
      : [];
    const emptyValues: Rel = {
      op: "values",
      id: 1,
      rows: [],
      output: [locatorCol, ...oldCols],
    };
    const root: Rel = {
      op: "modify",
      id: 2,
      kind: op,
      tableId: table.id,
      usesRules,
      deferGenerated: generatedCols.length > 0,
      input: emptyValues,
      assigned: [],
      // A repeated key: db.delete() deletes the row once, db.update() refuses (`repeatedKeyRefusal`).
      onRepeat: op === "update" ? "error" : "first",
      uniqueTargets: false,
      onConflict: null,
      returning: returning?.exprs ?? null,
      ...(needOldRow ? { oldRow: true } : {}),
      output: returning?.output ?? [],
    };
    return {
      kind: "modify",
      text: "",
      catalogVersion: catalog.version,
      command: op === "delete" ? "DELETE" : "UPDATE",
      controlsTransaction: false,
      rowLocking: "none",
      parameters: [],
      columns: returning?.columns ?? [],
      reads: [table.id],
      basis: [],
      writes: [table.id],
      plan: {
        root,
        columns: returning?.output ?? [],
        parameters: [],
        placeholderCount: 0,
        clockSlot: null,
        initPlans: [],
        catalogVersion: catalog.version,
        volatile: false,
      },
    };
  }

  if (input.keys !== undefined) checkKeyWidth(table, input.keys.length);
  const pkInputPositions = pkDefs.map((pkDef, k) => {
    if (input.keys !== undefined) return targets.length + k;
    const pos = targets.indexOf(pkDef);
    if (pos < 0)
      throw new PlanningError(
        `batch ${op} on "${table.name}" requires primary key column "${pkDef.name}"`,
        "42P10",
      );
    return pos;
  });

  const assignedTargets =
    op !== "update"
      ? []
      : input.keys !== undefined
        ? targets
        : targets.filter((def) => !primary.columnIds.includes(def.id));
  if (op === "update") {
    for (const def of assignedTargets) {
      if (def.generatedSql !== null || def.identityAlways === true)
        throw new PlanningError(`column "${def.name}" can only be updated to DEFAULT`, "428C9");
    }
  }

  const needOldRow =
    returning !== null ||
    (op === "update" && (generatedCols.length > 0 || table.checks.length > 0)) ||
    triggersNeedOldRow(catalog, table.id, op, false);
  const scanCols = needOldRow ? table.columns : pkDefs;
  const pkScanPositions = pkDefs.map((pkDef) => {
    const pos = scanCols.indexOf(pkDef);
    if (pos < 0)
      throw new PlanningError(`primary key column "${pkDef.name}" missing from scan`, "XX000");
    return pos;
  });

  const targetOutput: OutputColumn[] = [
    ...scanCols.map((def) => ({ name: def.name, type: def.type, nullable: def.nullable })),
    locatorCol,
  ];
  const lookupKeys = extractBatchKeyLookupTuples(input, primary, pkDefs, pkInputPositions);
  const targetScan: Rel =
    lookupKeys === null
      ? {
          op: "scan",
          id: 1,
          tableId: table.id,
          columns: scanCols.map((def) => def.id),
          filter: null,
          runtimeFilters: [],
          emitLocator: true,
          output: targetOutput,
        }
      : lookupKeys.length === 0
        ? {
            op: "values",
            id: 1,
            rows: [],
            output: targetOutput,
          }
        : {
            op: "keyLookup",
            id: 1,
            tableId: table.id,
            indexId: primary.id,
            keys: lookupKeys,
            columns: scanCols.map((def) => def.id),
            emitLocator: true,
            output: targetOutput,
          };

  let joinSource: Rel;
  let leftWidth: number;
  let directUpdateExprs: ScalarExpr[] | null = null;
  if (input.rowCount === 1 && lookupKeys !== null) {
    if (op === "delete") {
      directUpdateExprs = [];
    } else {
      const exprs: ScalarExpr[] = [];
      let ok = true;
      for (const def of assignedTargets) {
        const inputPos = targets.indexOf(def);
        const col = input.columns[inputPos];
        if (col === undefined) {
          ok = false;
          break;
        }
        const lit = wireColumnLiteral(col, 0, def);
        if (lit === "fallback") {
          ok = false;
          break;
        }
        exprs.push(lit ?? nullLiteral(def.type));
      }
      if (ok) directUpdateExprs = exprs;
    }
  }

  if (directUpdateExprs !== null) {
    joinSource = targetScan;
    leftWidth = targetScan.output.length;
  } else {
    const inputRel: Rel = {
      op: "input",
      id: 2,
      output: [...targets, ...(input.keys === undefined ? [] : pkDefs)].map((def) => ({
        name: def.name,
        type: def.type,
        nullable: true,
      })),
    };

    joinSource = {
      op: "join",
      id: 3,
      kind: "inner",
      algorithm: "hash",
      left: targetScan,
      right: inputRel,
      leftKeys: pkDefs.map((def, i) => ({
        op: "column",
        index: pkScanPositions[i] ?? 0,
        type: def.type,
      })),
      rightKeys: pkDefs.map((def, i) => ({
        op: "column",
        index: pkInputPositions[i] ?? 0,
        type: def.type,
      })),
      nullSafe: pkDefs.map(() => false),
      residual: null,
      publishes: [],
      output: [...targetScan.output, ...inputRel.output],
    };
    leftWidth = targetScan.output.length;
  }

  const locatorIndex = leftWidth - 1;
  const projectExprs: ScalarExpr[] = [{ op: "column", index: locatorIndex, type: locatorType }];
  const projectOutput: OutputColumn[] = [locatorCol];

  const assignedDefs: ColumnDef[] = [];
  if (op === "update") {
    for (let i = 0; i < assignedTargets.length; i++) {
      const def = assignedTargets[i];
      if (def === undefined) continue;
      if (directUpdateExprs !== null) {
        const expr = directUpdateExprs[i];
        if (expr === undefined)
          throw new PlanningError("Missing direct update expression", "XX000");
        projectExprs.push(expr);
      } else {
        const inputPos = targets.indexOf(def);
        projectExprs.push({ op: "column", index: leftWidth + inputPos, type: def.type });
      }
      projectOutput.push({ name: def.name, type: def.type, nullable: true });
      assignedDefs.push(def);
    }
    for (const def of generatedCols) {
      projectExprs.push(nullLiteral(def.type));
      projectOutput.push({ name: def.name, type: def.type, nullable: true });
      assignedDefs.push(def);
    }
  }

  if (needOldRow) {
    for (const [pos, def] of table.columns.entries()) {
      projectExprs.push({ op: "column", index: pos, type: def.type });
      projectOutput.push({ name: def.name, type: def.type, nullable: def.nullable });
    }
  }

  const projectRel: Rel = {
    op: "project",
    id: 4,
    input: joinSource,
    exprs: projectExprs,
    output: projectOutput,
  };

  const root: Rel = {
    op: "modify",
    id: 5,
    kind: op,
    tableId: table.id,
    usesRules,
    deferGenerated: generatedCols.length > 0,
    input: projectRel,
    assigned: assignedDefs.map((def) => def.id),
    onRepeat: op === "update" ? "error" : "first",
    uniqueTargets: false,
    onConflict: null,
    returning: returning?.exprs ?? null,
    ...(needOldRow ? { oldRow: true } : {}),
    output: returning?.output ?? [],
  };

  return {
    kind: "modify",
    text: "",
    catalogVersion: catalog.version,
    command: op === "delete" ? "DELETE" : "UPDATE",
    controlsTransaction: false,
    rowLocking: "none",
    parameters: [],
    columns: returning?.columns ?? [],
    reads: [table.id],
    basis: [],
    writes: [table.id],
    plan: {
      root,
      columns: returning?.output ?? [],
      parameters: [],
      placeholderCount: 0,
      clockSlot: null,
      initPlans: [],
      catalogVersion: catalog.version,
      volatile: false,
    },
  };
}
