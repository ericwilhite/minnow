import { samePrepared } from "./engine.js";
import {
  arrivalDecision,
  lockSet,
  LockSetBuilder,
  lockSteps,
  RUN_AT_ONCE,
  type ArrivalDecision,
  type LockSet,
  ownedNamesHold,
  QueuedIndex,
} from "./locks.js";
import { relationExists } from "../lower/ddl.js";
import { PlanningError } from "../lower/errors.js";
import type { BeginOptions, HolderStatement, QueuedWriter } from "../access/write-path.js";
import type { PhysicalType } from "../types.js";
import { LiveRuntime } from "../live/runtime.js";
import type { OwnerSnapshotOperations } from "./snapshot-connection.js";
import { statementRuleReach } from "../exec/statement-reach.js";
import { nativeTriggerFiringEnabled } from "./native-trigger-gate.js";
import { executeNativeCommand } from "./native-command.js";
import { inspectReply } from "./admin-reply.js";
import { describeCatalog, catalogDescriptionBytes } from "./catalog-description.js";
import { describeExplain, explainDescriptionBytes } from "./explain-description.js";
import { StatementRules } from "../exec/statement-rules.js";
/**
 * The composition root's engine: `OwnerEngine` and `EngineSession` (engine.ts) over the planner
 * port (planner.ts, B6), the executor (exec/executor.ts, B4) and the write path
 * (access/write-path.ts, B3). The protocol server (server.ts) drives it; nothing here knows about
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
 * - `idle` → BEGIN → `open`. A read-write BEGIN takes the writer slot at once (ruling R11.2);
 *   BEGIN READ ONLY takes no snapshot: its first statement that needs one pins it for the whole
 *   transaction, as PostgreSQL does (`#takeSnapshot`; `pinSnapshot` pins it at once).
 * - A failing statement inside `open` → `failed` (25P02 for every later statement) until ROLLBACK,
 *   or ROLLBACK TO a savepoint, which reopens it. COMMIT of a failed transaction rolls back and
 *   reports `ROLLBACK`, as PostgreSQL does.
 * - The idle timeout (`expire`) rolls back → `timedOut`: every statement fails with
 *   `TransactionIdleTimeoutError` until ROLLBACK (succeeds) or COMMIT (fails, commits nothing);
 *   either ends it.
 *
 * ## The commit boundary (ruling R9)
 * `Run.reachedCommit` turns true just before `WriteTransaction.commit()` is called. Before it, the
 * run's signal aborts it (the execution cancels, the transaction rolls back); from it on the
 * signal is ignored.
 *
 * ## The synchronous point read (ruling R6)
 * `runNow` serves a `pointRead` query in an idle session (or a read-only transaction) inside the
 * call: pin, bind, `execute`; when B4 reports `state === "executed"` on return and the delivery
 * rule needs no wait, it polls the frames, releases the pin and returns them. Otherwise the
 * started execution continues as an ordinary `Run`: nothing is executed twice.
 */
import { ftsValue, FTS_WORKSPACE_BYTES } from "../exec/fts-value.js";
import { ftsSemantics } from "../fts-config.js";
import type { CatalogView } from "../access/catalog.js";
import type { AnyTable, SchemaDefinition, MigrationPlan } from "../../engine/schema.js";
import { migrateCatalog, type MigrationOptions } from "./catalog-migration.js";
import { inspectCatalog } from "../lower/catalog-schema.js";
import type { Statement, TableRules } from "../access/modify.js";
import type { Snapshot } from "../access/snapshot.js";
import type {
  Savepoint,
  SequenceAccess,
  WritePath,
  WriteTransaction,
} from "../access/write-path.js";
import {
  EXECUTOR_COSTS,
  type Execution,
  type ExecutionSummary,
  type Executor,
  type PreparedPlan,
  type SequenceSession,
} from "../exec/executor.js";
import { createExecutor } from "../exec/create.js";
import { compileTableRules } from "../exec/rules.js";
import { PlanShapeChangedError } from "../exec/errors.js";
import { ResultChannel, type ResultFrame, type ResultStream } from "../exec/result.js";
import type { ChunkReads } from "../exec/scan.js";
import type { ExecutorCosts } from "../ir/costs.js";
import type { OutputColumn, PhysicalPlan } from "../ir/ir.js";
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
import type { LentHoldings, MemoryGovernor, StatementHoldings } from "../memory/governor.js";
import { ReturnPool } from "../exec/return-pool.js";
import type { SpillService } from "../spill/contract.js";
import { PG_EPOCH_UNIX_MICROS } from "../temporal.js";
import type { LoweredRowLocking, TransactionModes } from "../lower/lowerer.js";
import {
  changedTransactionModes,
  guardedSequences,
  type AppliedTransactionModes,
} from "./transaction-modes.js";
import { RuleCache } from "./rule-cache.js";
import { PlanCache } from "./plan-cache.js";
import type {
  EngineSession,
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
  LoweredStatement,
  StatementPlanner,
  PlannerContext,
} from "./planner.js";
import type { TransactionState, WireColumnMeta, WireValue } from "./protocol.js";

export interface ComposeOptions {
  readonly snapshots?: OwnerSnapshotOperations;
  /** Native composition closes sessions/spaces only after the path and all caches. */
  readonly closeStorage?: () => Promise<void>;
  /** Lowering (lower/create.ts `createLowerer()`), or a test double of its shape. */
  readonly planner: StatementPlanner;
  /**
   * The planning statistics lowering costs plans with (lower/statistics.ts), read synchronously
   * per table; the write path provides them (ruling R17.7). Default: none, so lowering plans with
   * its defaults.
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
/** An autocommit write's body: starts the statement on the transaction holding the writer turn. */
type AutocommitBody = (
  tx: WriteTransaction,
  stream: DeferredStream,
) => {
  readonly executed: Promise<{
    command: string;
    rowCount: number | null;
    counts: Record<string, number> | null;
    tables: readonly number[];
  }>;
  readonly acknowledge: () => void;
  readonly abort: (reason: unknown) => void;
};

type LoweredDdl = Extract<LoweredStatement, { kind: "ddl" }>;

/** What a waiting write tells the writer queue (`BeginOptions`) of its arrival decision. */
function beginFlags(
  arrival: ArrivalDecision | undefined,
): Pick<BeginOptions, "ranAtOnce" | "held" | "waits" | "creating"> {
  return arrival === undefined || arrival.kind === "final"
    ? {}
    : {
        ranAtOnce: arrival.ranAtOnce,
        held: arrival.held === true,
        waits: arrival.kind === "wait" && arrival.granted !== true,
        creating: arrival.created,
      };
}

/**
 * A name an autocommit write creates, which another writer had already created, uncommitted, when
 * it arrived (`ArrivalDecision.racing`), is taken once it holds the turn: PostgreSQL's insertion
 * into its catalog's unique index waited for that writer and then failed (23505). A name that was
 * free when it arrived is decided on its turn by its own plan (an IF NOT EXISTS skip, or 42P07): a
 * writer ahead that created it later was not in that race (#69 r10 review P1 2: a conditional
 * CREATE answered 23505, which neither serial order gives).
 *
 * `plan` is the write's analysis on its turn, and its errors come first: PostgreSQL analyses the
 * statement (a view's or CREATE TABLE AS's query, an index's table and columns, a prepared
 * statement's revalidation) before it inserts the relation (#69 r12: a CREATE VIEW u AS … FROM t,
 * whose t a DROP run at once removed, answered 23505 where PostgreSQL answers 42P01). The planner
 * checks the created name after that analysis (lower/create.ts, lower/ddl.ts), so its refusal of
 * a racing name, taken (42P07) or of another kind (42809), is the race's 23505. So is a racing
 * CREATE OR REPLACE VIEW's refusal of the view it found there for its columns (42P16):
 * PostgreSQL never saw that writer's uncommitted view, and its insertion of a new one failed (#69
 * r13 review P2). Not its refusal of a cycle through that view (42P17), which no racing CREATE
 * reaches (#69 r14 review M2): its query would name a view depending on the uncommitted one, which
 * is the holder's own and not visible to it (42P01 at once), or a committed view the holder
 * replaces, whose lock it waits for first, and then it is no longer racing.
 */
function plannedOnTurn<T>(
  arrival: ArrivalDecision | undefined,
  catalog: CatalogView,
  plan: () => T,
): T {
  let planned: T;
  try {
    planned = plan();
  } catch (error) {
    if (error instanceof PlanningError && ["42P07", "42809", "42P16"].includes(error.sqlState))
      takenOnTurn(arrival, catalog);
    throw error;
  }
  takenOnTurn(arrival, catalog);
  return planned;
}

function takenOnTurn(arrival: ArrivalDecision | undefined, catalog: CatalogView): void {
  if (arrival === undefined || arrival.kind === "final") return;
  for (const name of arrival.racing)
    if (relationExists(catalog, name))
      throw new PlanningError(
        `duplicate key value violates unique constraint "pg_class_relname_nsp_index": relation "${name}" was created by another transaction first`,
        "23505",
      );
}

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
class DeferredStream implements ResultStream {
  readonly #columns: readonly OutputColumn[];
  #target: ResultStream | null = null;
  #failure: unknown = null;
  #failed = false;
  #cancelled: { reason: unknown } | null = null;
  #waiting: Array<() => void> = [];

  constructor(columns: readonly OutputColumn[]) {
    this.#columns = columns;
  }

  /** The attached stream's columns (a re-planned statement's), else the ones it was made with. */
  get columns(): readonly OutputColumn[] {
    return this.#target?.columns ?? this.#columns;
  }

  /** Attaches the stream once; later calls are ignored. */
  attach(target: ResultStream): void {
    if (this.#target !== null || this.#failed) return;
    this.#target = target;
    if (this.#cancelled !== null) target.cancel(this.#cancelled.reason);
    this.#wake();
  }

  fail(error: unknown): void {
    if (this.#target !== null) return;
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
    else this.#cancelled ??= { reason };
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
  #statistics: PlanningStatistics;
  /** Compiled table rules for the committed catalog (rule-cache.ts). */
  readonly #rules: RuleCache;
  #prepared = new WeakMap<PhysicalPlan, PreparedPlan>();
  readonly #commitListeners = new Set<(tables: readonly number[]) => void>();
  #queryId = 0;
  #sessionId = 0;

  constructor(options: ComposeOptions) {
    options.writePath.installFtsRenderer?.({
      ...ftsSemantics(),
      workspaceBytes: FTS_WORKSPACE_BYTES,
      render: ftsValue,
    });
    this.#options = { ...options, executor: options.executor ?? createExecutor() };
    this.#now = options.now ?? Date.now;
    this.#statistics = options.statistics ?? { table: () => null };
    this.#rules = new RuleCache(options.governor);
    this.#plans = new PlanCache(options.governor, options.planCacheSize, options.planCacheBytes);
  }

  get snapshots(): OwnerSnapshotOperations | undefined {
    return this.#options.snapshots;
  }

  installWritePath(path: WritePath): void {
    this.#plans.clear();
    this.#rules.clear();
    for (const cache of this.#sessionPlans) cache.close();
    this.#sessionPlans.clear();
    this.#prepared = new WeakMap();
    this.#statistics = { table: () => null };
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

  /** The turn holder's locks, built as its statements arrive (`arrivalDecision`). */
  #holderLocks: {
    readonly statements: readonly HolderStatement[];
    readonly committed: number;
    readonly builder: LockSetBuilder;
  } | null = null;
  readonly #queuedLocks = new WeakMap<
    readonly HolderStatement[],
    { readonly committed: number; readonly locks: LockSet }
  >();
  /** The writers queued at the last arrival, counted (`#queuedIndex`). */
  #queued: {
    readonly committed: number;
    readonly writers: QueuedWriter[];
    readonly index: QueuedIndex;
  } | null = null;

  /**
   * `mine`: the statements a waiting writer said it runs (`BeginOptions.statements`), deciding it
   * again (`BeginOptions.reconsider`): only the writers ahead of it count, as PostgreSQL's lock
   * queue puts a request behind those that came first.
   */
  arrivalDecision(text: string, mine?: readonly HolderStatement[]): ArrivalDecision {
    const path = this.#options.writePath;
    const statements = path.holderStatements ?? null;
    let queued = path.queuedWriters ?? [];
    if (mine !== undefined) {
      const at = queued.findIndex((w) => w.statements === mine);
      if (at >= 0) queued = queued.slice(0, at);
    }
    // No holder: its lock set, and the statements it holds, go with it.
    if (statements === null) this.#holderLocks = null;
    // No writer queued: the count of those that were goes too.
    if (queued.length === 0) this.#queued = null;
    if (statements === null && queued.length === 0) return RUN_AT_ONCE;
    const committed = path.catalog;
    const own = path.holderCatalog ?? null;
    let holder: LockSet | null = null;
    if (statements !== null) {
      // Built statement by statement: a new statement adds its own locks (#69 r9 review finding
      // 8). Another array (a savepoint's rollback replaced it), catalog or own catalog: anew.
      // Only a catalog changed (the holder's DDL): its statements are resolved again, not parsed
      // again (#69 r10 review P2).
      let cached = this.#holderLocks;
      if (
        cached?.statements !== statements ||
        cached.committed !== committed.version ||
        cached.builder.own !== own ||
        statements.length < cached.builder.seen
      ) {
        const parsed =
          cached?.statements === statements && statements.length >= cached.builder.seen
            ? cached.builder.parsed
            : [];
        cached = {
          statements,
          committed: committed.version,
          builder: new LockSetBuilder(committed, own, parsed),
        };
        this.#holderLocks = cached;
      }
      cached.builder.add(statements);
      holder = cached.builder.set;
    }
    return arrivalDecision(
      lockSteps(text),
      committed,
      own,
      holder,
      this.#queuedIndex(queued, committed),
    );
  }

  /**
   * `queued` counted (`QueuedIndex`), from the index the last arrival left: writers served from the
   * front are counted out and those that joined at the back counted in, so an arrival behind N
   * writers costs a comparison of each, not N lock sets read (#69 r17: 4,000 waiting INSERTs
   * queued in 2.2× main's time). Any other change (one cancelled, decided again or placed ahead of
   * another, a catalog change, or a writer leaving whose names a sequence behind it was named
   * after) counts them anew. Each writer's lock set, with the names those ahead of it create or own
   * taken (`LockSetBuilder`), is kept while its owned sequences still take the same names.
   */
  #queuedIndex(queued: readonly QueuedWriter[], committed: CatalogView): QueuedIndex {
    const cached = this.#queued;
    let writers: QueuedWriter[] = [],
      index = new QueuedIndex();
    if (cached?.committed === committed.version) {
      const first = queued[0];
      const served = first === undefined ? cached.writers.length : cached.writers.indexOf(first);
      const kept = cached.writers.length - served;
      let same = served >= 0 && kept <= queued.length;
      for (let i = 0; same && i < kept; i++) same = queued[i] === cached.writers[served + i];
      for (let i = 0; same && i < served; i++) {
        const w = cached.index.writers[i];
        same = w !== undefined && !cached.index.namesDependOn(w);
      }
      if (same) {
        ({ writers, index } = cached);
        writers.splice(0, served);
        index.shift(served);
      }
    }
    for (let i = writers.length; i < queued.length; i++) {
      const w = queued[i];
      if (w === undefined) continue;
      let entry = this.#queuedLocks.get(w.statements);
      if (
        entry?.committed !== committed.version ||
        (entry.locks.owned.length > 0 && !ownedNamesHold(entry.locks, committed, index.names))
      ) {
        // Read while it is built, before the names of this writer join it.
        entry = {
          committed: committed.version,
          locks: lockSet(w.statements, committed, null, index.names),
        };
        this.#queuedLocks.set(w.statements, entry);
      }
      writers.push(w);
      index.push({
        locks: entry.locks,
        ranAtOnce: w.ranAtOnce,
        held: w.held === true,
        creating: w.creating,
      });
    }
    this.#queued = { committed: committed.version, writers, index };
    return index;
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

  now(): number {
    return this.#now();
  }

  nextQueryId(): number {
    return ++this.#queryId;
  }

  nextSessionId(): number {
    return ++this.#sessionId;
  }

  #context(catalog: CatalogView, parameterTypes?: readonly PhysicalType[]): PlannerContext {
    return {
      catalog,
      statistics: this.#statistics,
      costs: this.#options.costs ?? EXECUTOR_COSTS,
      ...(parameterTypes === undefined ? {} : { parameterTypes }),
    };
  }

  /** Lowers without caching: plans against uncommitted schema state (session-private). */
  lower(
    text: string,
    catalog: CatalogView,
    parameterTypes?: readonly PhysicalType[],
  ): PlannedStatement {
    return toPlanned(
      this.#options.planner.lower(text, this.#context(catalog, parameterTypes)),
      catalog,
    );
  }

  #drifted(statement: LoweredStatement): boolean {
    return (
      "basis" in statement &&
      statement.basis.length > 0 &&
      statisticsDrifted(statement.basis, this.#statistics)
    );
  }

  /** Public lowering results/markers use normalized keys; raw constants use full text only. */
  plan(
    text: string,
    catalog: CatalogView = this.#options.writePath.catalog,
    parameterTypes?: readonly PhysicalType[],
  ): PlannedStatement {
    const context = this.#context(catalog, parameterTypes);
    const prefix = `${String(catalog.version)}\u0000${JSON.stringify(context.parameterTypes ?? [])}\u0000`;
    const parameterized = this.#options.planner.parameterize(text);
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
                planned: toPlanned(result.statement, catalog),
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
    const key = `${prefix}text\u0000${text}`;
    const cached = this.#plans.get(key);
    if (
      cached !== undefined &&
      cached.kind !== "parameterized" &&
      cached.kind !== "notParameterizable" &&
      !this.#drifted(cached.lowered)
    )
      return cached;
    if (cached !== undefined) this.#plans.delete(key);
    const planned = toPlanned(this.#options.planner.lower(text, context), catalog);
    this.#plans.set(key, planned);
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

  readSet(statement: PlannedStatement): readonly number[] {
    const lowered = statement.lowered;
    return lowered.kind === "query" || lowered.kind === "modify" ? lowered.reads : [];
  }

  #live: LiveRuntime | null = null;
  get live(): LiveRuntime {
    const feed = this.#options.writePath.changes;
    if (feed === undefined)
      throw new TypeError("Native publication feed required for live queries");
    return (this.#live ??= new LiveRuntime(this, this.#options.governor, feed));
  }

  async retireLive(): Promise<void> {
    const live = this.#live;
    await live?.close();
    this.#live = null;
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
    if (op === "storageStats") return Promise.resolve({ ...this.#options.writePath.stats() });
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
    await this.#live?.close();
    try {
      await this.#options.writePath.close();
    } finally {
      // The committed catalog's rules go with the engine, whether or not the write path closed.
      this.#rules.close();
      this.#plans.close();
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

/** The name of the user-defined type (an enum) `type` names, at any array depth; else null. */
function userTypeName(type: PhysicalType): string | null {
  if (type.kind === "enum") return type.name;
  return type.kind === "array" ? userTypeName(type.element) : null;
}

/**
 * Result columns with the catalog identity of the enum each names (`WireColumnMeta.typeId`), as
 * PostgreSQL's row description carries type OIDs: a prepared statement whose type was dropped and
 * created again, however alike, has a different result type (0A000 on re-analysis, #69 r10 review
 * P1 1). The same array when no column names one.
 */
function withTypeIds(
  columns: readonly WireColumnMeta[],
  catalog: CatalogView,
): readonly WireColumnMeta[] {
  if (columns.every((column) => userTypeName(column.type) === null)) return columns;
  return columns.map((column) => {
    const name = userTypeName(column.type);
    const id = name === null ? undefined : catalog.typeByName(name)?.id;
    return id === undefined ? column : { ...column, typeId: id };
  });
}

/** `PlannedStatement.parameterTypeIds`: absent when no parameter type names an enum. */
function parameterTypeIds(
  parameters: readonly PhysicalType[],
  catalog: CatalogView,
): ReadonlyArray<number | null> | undefined {
  if (parameters.every((type) => userTypeName(type) === null)) return undefined;
  return parameters.map((type) => {
    const name = userTypeName(type);
    return name === null ? null : (catalog.typeByName(name)?.id ?? null);
  });
}

function toPlanned(lowered: LoweredStatement, catalog: CatalogView): PlannedStatement {
  const typeIds = parameterTypeIds(lowered.parameters, catalog);
  const columns = withTypeIds(
    lowered.kind === "query" || lowered.kind === "modify"
      ? lowered.columns
      : lowered.kind === "utility" && lowered.show !== null
        ? [lowered.show.column]
        : [],
    catalog,
  );
  return {
    text: lowered.text,
    kind: lowered.kind,
    columns,
    parameters: lowered.parameters,
    ...(typeIds === undefined ? {} : { parameterTypeIds: typeIds }),
    controlsTransaction: lowered.controlsTransaction,
    control: controlOf(lowered),
    catalogVersion: lowered.catalogVersion,
    lowered,
    pointRead: lowered.kind === "query" && lowered.pointRead,
  };
}

/** A `Run` whose `reachedCommit` the composition sets as it crosses the boundary. */
interface MutableRun extends Run {
  done: Promise<RunOutcome>;
  reachedCommit: boolean;
  columns?: readonly WireColumnMeta[] | undefined;
}

function makeRun(results: ResultStream, commits: boolean): MutableRun {
  return {
    results,
    done: Promise.resolve({ command: "", rowCount: null, counts: null, lsn: null }),
    reachedCommit: false,
    commits,
    columns: undefined,
  };
}

function failedRun(error: unknown): Run {
  const done = Promise.reject(error instanceof Error ? error : new Error(String(error)));
  done.catch(() => undefined);
  return { results: emptyStream(), done, reachedCommit: false, commits: false };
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
  #tx: WriteTransaction | null = null;
  #readPin: Snapshot | null = null;
  #startedAtMs: number | null = null;
  #lastCommitLsn: number | null = null;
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
  #txCounts: Record<string, number> = {};

  constructor(engine: ComposedEngine, generation: number, sessionId: string) {
    this.#engine = engine;
    this.#sequenceAccess = guardedSequences(engine.writePath.sequences, () => this.#modes.readOnly);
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

  get lastCommitLsn(): number | null {
    return this.#lastCommitLsn;
  }

  /** The catalog this session's statements see. */
  #catalog(): CatalogView {
    return this.#tx?.catalog ?? this.#readPin?.catalog ?? this.#writePath().catalog;
  }

  waitHoldings(): StatementHoldings | null {
    if (this.#state !== "open") return null;
    if (this.#tx !== null) return { grants: [], lent: this.#writePath().writerHoldings() };
    const pin = this.#readPin;
    if (pin === null) return null;
    // By identity, as every engine statement reports its snapshots (#77 r3 review finding 2: as a
    // figure, two sessions keeping one hold counted it twice, a false 53200).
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
  plan(text: string, parameterTypes?: readonly PhysicalType[]): PlannedStatement {
    const catalog = this.#catalog();
    // A prepared statement re-planned keeps the parameter types its client binds with.
    if (parameterTypes !== undefined)
      return this.#tx === null || catalog.version === this.#writePath().catalog.version
        ? this.#engine.plan(text, catalog, parameterTypes)
        : this.#engine.lower(text, catalog, parameterTypes);
    // A transaction whose DDL moved its catalog past the committed one plans privately: another
    // transaction could reach the same version number with different contents.
    if (this.#tx === null || catalog.version === this.#writePath().catalog.version)
      return this.#engine.plan(text, catalog);
    const cache = (this.#privatePlans ??= this.#engine.privatePlans());
    const cached = cache.get(text);
    if (cached?.catalogVersion === catalog.version) return cached;
    if (cached !== undefined) cache.delete(text);
    const planned = this.#engine.lower(text, catalog);
    cache.set(text, planned);
    return planned;
  }

  // ---- helpers ----

  #writePath(): WritePath {
    return this.#engine.writePath;
  }

  #statementTime(): bigint {
    return statementTimeOf(this.#startedAtMs ?? this.#engine.now());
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

  #pinOptions() {
    return this.#lastCommitLsn === null ? {} : { atLeastLsn: this.#lastCommitLsn };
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
        }
      | {
          readonly snapshot: null;
          readonly statement: Statement;
          readonly rowRules?: StatementRules;
        },
    returning: "atExecuted" | "atCommit",
  ): Execution {
    const prepared = this.#engine.prepare(plan);
    const options = this.#engine.options;
    return prepared.execute({
      parameters: params,
      statementTime: this.#statementTime(),
      reads: options.reads,
      governor: options.governor,
      spill: options.spill,
      queryId: this.#engine.nextQueryId(),
      sequences: this.#sequenceAccess,
      sequenceSession: this.sequences,
      signal: context.signal,
      resultWindowBytes: context.windowBytes,
      resultFrameRows: context.frameRows,
      ...(context.outputBuffers ? { outputBuffers: context.outputBuffers } : {}),
      returning,
      ...target,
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
    this.#txCounts = {};
    // The finished transaction's query texts and statement array (#69 r10 review P2: kept by an
    // idle session until its next read).
    this.#notedReads = null;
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
      return new TransactionIdleTimeoutError(this.#engine.options.transactionIdleTimeoutMs ?? 0);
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

  /** Inside an open transaction a failure aborts it (PostgreSQL 25P02 afterwards). */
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
    if (lowered.kind !== "query" || !lowered.pointRead) return null;
    const refused = this.#guard(statement);
    if (refused !== null) {
      this.fail();
      throw refused;
    }
    // READ ONLY may follow earlier writes. Their transaction view preserves the prefix;
    // that path cannot use a standalone snapshot or the synchronous point-read shortcut.
    if (this.#tx !== null) return null;
    const inReadOnly = this.#state === "open" && this.#modes.readOnly;
    if (this.#state !== "idle" && !inReadOnly) return null;
    const pin = inReadOnly ? this.#transactionPin() : this.#writePath().pin(this.#pinOptions());
    const releasePin = () => {
      if (!inReadOnly) pin.release();
    };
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
    if (
      execution.state === "executed" &&
      summary !== null &&
      this.#engine.durable(summary.requiresLsn) === null
    ) {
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
    const run = makeRun(execution.results, false);
    const done = execution.executed.then((result) => ({
      command: lowered.command,
      rowCount: result.rowCount,
      counts: null,
      lsn: null,
    }));
    run.done = (inReadOnly ? this.#abortOnFailure(done) : done).finally(releasePin);
    return { continued: run };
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
      done,
      get cleaned() {
        return run.cleaned;
      },
      commits: run.commits,
      // Read live: the composition sets it as the run crosses the commit boundary.
      get reachedCommit() {
        return run.reachedCommit;
      },
      // Read live: an autocommit write re-planned on the catalog it runs on reports its plan's.
      get columns() {
        return run.columns;
      },
    };
  }

  /** The query texts noted for the holder's statements now (`#noteRead`): a new transaction or a
   * savepoint's rollback replaces that array, and the texts start again. */
  #notedReads: { readonly statements: unknown; readonly texts: Set<string> } | null = null;

  /** Notes a query the open transaction ran (`WriteTransaction.noteStatement`), each text once. */
  #noteRead(tx: WriteTransaction, text: string): void {
    const statements = this.#writePath().holderStatements ?? null;
    if (this.#notedReads?.statements !== statements)
      this.#notedReads = { statements, texts: new Set() };
    if (this.#notedReads.texts.has(text)) return;
    this.#notedReads.texts.add(text);
    tx.noteStatement?.(text);
  }

  #run(statement: PlannedStatement, params: readonly WireValue[], context: RunContext): Run {
    const refused = this.#guard(statement);
    if (refused !== null) return failedRun(refused);
    const lowered = statement.lowered;
    if (this.#state === "open" && (lowered.kind === "modify" || lowered.kind === "ddl"))
      this.#hasWrites = true;
    if (lowered.kind === "modify" || lowered.kind === "ddl") {
      if (!(this.#state === "open" && this.#tx !== null))
        return this.#autocommitWrite(statement, params, context);
      // What it locks, for statements arriving while this transaction holds the turn.
      this.#tx.noteStatement?.(statement.text);
    }
    // A query inside it locks what it reads (AccessShare) to the end: noted too, once per text
    // (#69 r9 review finding 6).
    if (lowered.kind === "query" && this.#state === "open" && this.#tx !== null)
      this.#noteRead(this.#tx, statement.text);
    switch (lowered.kind) {
      case "query":
        return this.#query(lowered, boundParameters(statement, params), context);
      case "modify":
        return this.#modify(lowered, boundParameters(statement, params), context);
      case "ddl":
        return this.#ddl(lowered, boundParameters(statement, params), context);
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

  #query(
    lowered: Extract<LoweredStatement, { kind: "query" }>,
    params: readonly WireValue[],
    context: RunContext,
  ): Run {
    if (this.#state === "open" && this.#tx !== null) {
      const tx = this.#tx;
      const statement = tx.statement({
        readOnly: true,
        rules: this.#rules(() => statement.catalog),
        signal: context.signal,
      });
      let execution: Execution;
      try {
        // It holds the writer turn: the writer's holdings stay while it waits.
        execution = this.#execute(
          lowered.plan,
          params,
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
          return { command: lowered.command, rowCount: summary.rowCount, counts: null, lsn: null };
        },
        (error: unknown) => {
          statement.rollback();
          throw error;
        },
      );
      return {
        results: execution.results,
        get cleaned() {
          return execution.settled?.() ?? execution.delivered;
        },
        done: this.#abortOnFailure(done),
        reachedCommit: false,
        commits: false,
      };
    }
    const inReadOnly = this.#state === "open" && this.#modes.readOnly;
    const pin = inReadOnly ? this.#transactionPin() : this.#writePath().pin(this.#pinOptions());
    const releasePin = () => {
      if (!inReadOnly) pin.release();
    };
    let execution: Execution;
    try {
      execution = this.#execute(
        lowered.plan,
        params,
        context,
        { snapshot: pin, statement: null },
        "atExecuted",
      );
    } catch (error) {
      releasePin();
      if (inReadOnly) this.#state = "failed";
      return failedRun(error);
    }
    const done = execution.executed
      .then((summary) => ({
        command: lowered.command,
        rowCount: summary.rowCount,
        counts: null,
        lsn: null,
      }))
      .finally(releasePin);
    return {
      results: execution.results,
      get cleaned() {
        return execution.settled?.() ?? execution.delivered;
      },
      done: inReadOnly ? this.#abortOnFailure(done) : done,
      reachedCommit: false,
      commits: false,
    };
  }

  /** Whether `lowered` runs on the native command path (triggers, referential actions). */
  #native(lowered: LoweredModify, catalog: CatalogView): boolean {
    const root = lowered.plan.root;
    if (root.op !== "modify" || !nativeTriggerFiringEnabled()) return false;
    const reach = statementRuleReach(catalog, root.tableId, root);
    return reach.triggers || reach.unsupportedReferentialActions;
  }

  /**
   * An autocommit write (a modification or DDL outside a transaction). It is planned when it
   * arrives, but it runs once it holds the writer turn, which may be after another
   * transaction's DDL committed: it then runs against the catalog it executes on, re-planned
   * from its text, as PostgreSQL plans a statement after taking its locks (a dropped table is
   * 42P01, a new index takes its row). Never PlanStaleError (exec/errors.ts: the owner
   * re-plans; nothing ran). A re-plan that changes what the client was told (result columns,
   * parameter types) is refused as PostgreSQL refuses it for a cached plan (0A000).
   */
  #autocommitWrite(
    statement: PlannedStatement,
    params: readonly WireValue[],
    context: RunContext,
  ): Run {
    const arrival = context.arrival;
    const arrived = statement.lowered;
    // A skip decided where it arrived (IF EXISTS of a name not visible, IF NOT EXISTS of one
    // taken), before any wait: PostgreSQL answers it at once, and no later catalog changes it.
    if (
      arrival !== undefined &&
      arrival.kind !== "wait" &&
      arrived.kind === "ddl" &&
      arrived.change === null &&
      arrived.followUp === null
    )
      return {
        results: emptyStream(),
        done: Promise.resolve({
          command: arrived.command,
          rowCount: null,
          counts: null,
          lsn: null,
        }),
        reachedCommit: true,
        commits: true,
      };
    // The columns it reports: its arrival plan's, until the plan it runs replaces them.
    const run: MutableRun = this.#autocommit(
      statement.columns,
      (tx, stream) => {
        // As decided last (`context.arrival`: again while it waited, when a writer ahead left).
        // It runs here, by name, on the catalog the holder left: next/'s outcome is the serial
        // order "the holder, then this write" (lead ruling 2026-12-01, #69 r8 review P1 1 and 2:
        // bound to the object found on arrival and voided when that was gone, it lost effects on
        // other tables and acknowledged a CREATE it never made; WAITING_WRITE_RUNS_AFTER_HOLDER).
        const current = plannedOnTurn(context.arrival, tx.catalog, () =>
          this.#replanned(statement, tx.catalog, context.prepared),
        );
        run.columns = current.columns;
        const lowered = current.lowered;
        const bound = boundParameters(current, params);
        if (lowered.kind === "ddl") return this.#ddlBody(lowered, bound, context, tx);
        if (lowered.kind !== "modify")
          throw new TypeError("A write statement re-planned as another kind");
        return this.#native(lowered, tx.catalog)
          ? this.#nativeBody(lowered, bound, context, tx)
          : this.#modifyBody(lowered, bound, context, tx, stream);
      },
      context,
      statement.text,
    );
    run.columns = statement.columns;
    return run;
  }

  runOnTurn(text: string, params: readonly WireValue[], context: RunContext): Run {
    if (this.#state !== "idle")
      throw new TypeError("Only an autocommit write is planned on its turn");
    const run: MutableRun = this.#autocommit(
      [],
      (tx, stream) => {
        // Planned now, on the catalog it runs on: its answer when this fails. A prepared one keeps
        // the parameter types its client binds with, and its result columns must be those its
        // client was told at prepare (0A000 otherwise), as PostgreSQL re-analyses it after the
        // lock it waited for (#69 r9 review P2 3).
        const prepared = context.prepared;
        const current = plannedOnTurn(context.arrival, tx.catalog, () => {
          const planned =
            prepared === undefined
              ? this.#engine.plan(text, tx.catalog)
              : this.#engine.plan(text, tx.catalog, prepared.parameters);
          if (prepared !== undefined && !samePrepared(planned, prepared))
            throw new PlanShapeChangedError();
          return planned;
        });
        run.columns = current.columns;
        const lowered = current.lowered;
        const bound = boundParameters(current, params);
        if (lowered.kind === "ddl") return this.#ddlBody(lowered, bound, context, tx);
        if (lowered.kind !== "modify")
          throw new TypeError("A statement planned on its turn is not a write");
        return this.#native(lowered, tx.catalog)
          ? this.#nativeBody(lowered, bound, context, tx)
          : this.#modifyBody(lowered, bound, context, tx, stream);
      },
      context,
      text,
    );
    run.columns = [];
    return run;
  }

  /** The session's open read-write transaction (autocommit writes run through #autocommitWrite). */
  #openTransaction(): WriteTransaction {
    if (this.#state !== "open" || this.#tx === null)
      throw new TypeError("A write outside a transaction runs as an autocommit write");
    return this.#tx;
  }

  /**
   * `statement` as planned against `catalog`: itself when it was, else re-planned from its text.
   * An unprepared statement re-plans freely: its client learns its columns with its result and
   * binds its parameters after planning (PostgreSQL's simple protocol). A prepared one keeps the
   * parameter types its client binds with, and its result columns must stay what its client was
   * told at prepare: else PostgreSQL's 0A000 ("cached plan must not change result type").
   */
  #replanned(
    statement: PlannedStatement,
    catalog: CatalogView,
    prepared: RunContext["prepared"],
  ): PlannedStatement {
    if (statement.catalogVersion === catalog.version) return statement;
    if (prepared === undefined) return this.#engine.plan(statement.text, catalog);
    const current = this.#engine.plan(statement.text, catalog, prepared.parameters);
    if (current.kind !== statement.kind || !samePrepared(current, prepared))
      throw new PlanShapeChangedError();
    return current;
  }

  /** A modification inside the session's open read-write transaction. */
  #modify(lowered: LoweredModify, params: readonly WireValue[], context: RunContext): Run {
    const tx = this.#openTransaction();
    if (this.#native(lowered, tx.catalog)) return this.#nativeModify(lowered, params, context);
    if (lowered.plan.root.op !== "modify") throw new TypeError("Missing modification root");
    const rowRules = new StatementRules(
      tx.catalog,
      lowered.plan.root.tableId,
      this.#rules(() => tx.catalog),
      lowered.plan.root,
    );
    const statement = tx.statement({
      rules: (id) => rowRules.table(id),
      targets: rowRules.targets,
      signal: context.signal,
    });
    let execution: Execution;
    try {
      execution = this.#execute(
        lowered.plan,
        params,
        context,
        { snapshot: null, statement, rowRules },
        "atExecuted",
      );
    } catch (error) {
      statement.rollback();
      this.#state = "failed";
      return failedRun(error);
    }
    const done = execution.executed.then((summary) => {
      const counts = countsOf(summary, lowered, statement.catalog);
      for (const [table, rows] of Object.entries(counts))
        this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
      return { command: lowered.command, rowCount: summary.rowCount, counts, lsn: null };
    });
    return {
      results: execution.results,
      done: this.#abortOnFailure(done),
      reachedCommit: false,
      commits: false,
    };
  }

  /** An autocommit modification's body on the transaction holding the writer turn. */
  #modifyBody(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
    stream: DeferredStream,
  ): ReturnType<AutocommitBody> {
    {
      if (lowered.plan.root.op !== "modify") throw new TypeError("Missing modification root");
      const rowRules = new StatementRules(
        tx.catalog,
        lowered.plan.root.tableId,
        this.#rules(() => tx.catalog),
        lowered.plan.root,
      );
      const statement = tx.statement({
        rules: (id) => rowRules.table(id),
        targets: rowRules.targets,
        signal: context.signal,
      });
      let execution: Execution;
      try {
        execution = this.#execute(
          lowered.plan,
          params,
          context,
          { snapshot: null, statement, rowRules },
          "atCommit",
        );
      } catch (error) {
        statement.rollback();
        throw error;
      }
      stream.attach(execution.results);
      return {
        executed: execution.executed.then((summary) => ({
          command: lowered.command,
          rowCount: summary.rowCount,
          counts: countsOf(summary, lowered, statement.catalog),
          tables: lowered.writes,
        })),
        acknowledge: () => {
          execution.acknowledgeCommit();
        },
        abort: (reason: unknown) => {
          execution.cancel(reason);
        },
      };
    }
  }

  /** Same SQL/session/commit boundary as ordinary modifications; no public guard override. */
  #nativeModify(lowered: LoweredModify, params: readonly WireValue[], context: RunContext): Run {
    const tx = this.#openTransaction();
    const done = this.#executeNative(lowered, params, context, tx).then(
      ({ command, rowCount, counts }) => {
        for (const [table, rows] of Object.entries(counts))
          this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
        return { command, rowCount, counts, lsn: null };
      },
    );
    return {
      results: emptyStream(),
      done: this.#abortOnFailure(done),
      reachedCommit: false,
      commits: false,
    };
  }

  /** An autocommit native command's body. */
  #nativeBody(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
  ): ReturnType<AutocommitBody> {
    return {
      executed: this.#executeNative(lowered, params, context, tx),
      acknowledge: () => undefined,
      abort: () => undefined,
    };
  }

  /** A native command (triggers, referential actions) on the transaction holding the turn. */
  async #executeNative(
    lowered: LoweredModify,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
  ) {
    const options = this.#engine.options,
      queryId = this.#engine.nextQueryId();
    const result = await executeNativeCommand({
      transaction: tx,
      rootId: queryId,
      plan: lowered.plan,
      parameters: params,
      planner: options.planner,
      context: {
        catalog: tx.catalog,
        statistics: options.statistics ?? { table: () => null },
        costs: options.costs ?? EXECUTOR_COSTS,
      },
      governor: options.governor,
      signal: context.signal,
      execution: {
        reads: options.reads,
        spill: options.spill,
        queryId,
        statementTime: this.#statementTime(),
        sequences: this.#sequenceAccess,
        sequenceSession: this.sequences,
        returning: "atExecuted",
      },
    });
    return {
      command: lowered.command,
      rowCount: result.rowCount,
      counts: countsOf(result, lowered, tx.catalog),
      tables: result.tables,
    };
  }

  /**
   * An autocommit write: writer slot, the statement, then the commit boundary. `body` starts the
   * statement on the transaction and reports its completion; `acknowledge` lets RETURNING flow.
   */
  #autocommit(
    columns: readonly WireColumnMeta[],
    body: AutocommitBody,
    context: RunContext,
    text: string,
  ): MutableRun {
    const stream = new DeferredStream(toOutputColumns(columns));
    const run = makeRun(stream, true);
    const writePath = this.#writePath();
    run.done = (async (): Promise<RunOutcome> => {
      let tx: WriteTransaction;
      // Decided again while it waits (`#reconsider`): answered at once when its wait is gone. Only
      // a statement that waits for a lock is decided again; the others wait on the caller's
      // signal itself (#69 r7 review P3 perf: a controller and a listener per autocommit write).
      const statements: readonly HolderStatement[] = [text];
      const arrival = context.arrival;
      const waits = arrival?.kind === "wait";
      const wait = waits ? new AbortController() : null;
      const forward = () => {
        wait?.abort(context.signal.reason);
      };
      if (wait !== null) {
        if (context.signal.aborted) forward();
        else context.signal.addEventListener("abort", forward, { once: true });
      }
      // Set inside the queue's callback, which the compiler cannot follow.
      const reconsidered: {
        settled: { readonly error: unknown } | { readonly command: string } | null;
      } = { settled: null };
      try {
        // What it locks, for statements arriving behind it (owner/locks.ts).
        tx = await writePath.begin({
          signal: wait?.signal ?? context.signal,
          statements,
          ...beginFlags(arrival),
          ...(wait !== null
            ? {
                reconsider: () => {
                  const answer = this.#reconsider(text, statements, context);
                  if (answer === null) return beginFlags(context.arrival);
                  reconsidered.settled = answer;
                  wait.abort(answer);
                  return null;
                },
              }
            : {}),
        });
      } catch (error) {
        const answer = reconsidered.settled;
        if (answer !== null && "command" in answer) {
          stream.attach(emptyStream());
          return { command: answer.command, rowCount: null, counts: null, lsn: null };
        }
        const failure = answer === null ? error : answer.error;
        stream.fail(failure);
        throw failure;
      } finally {
        if (wait !== null) context.signal.removeEventListener("abort", forward);
      }
      let started: ReturnType<typeof body> | null = null;
      try {
        started = body(tx, stream);
        const executed = await started.executed;
        context.signal.throwIfAborted();
        run.reachedCommit = true;
        const receipt = await tx.commit(
          context.request === null ? null : { ...context.request, counts: executed.counts ?? {} },
        );
        if (writePath.durability === "strict") await receipt.durable;
        started.acknowledge();
        // A body without rows (DDL) never attached a stream: the result is empty.
        stream.attach(emptyStream());
        if (receipt.wrote) {
          this.#lastCommitLsn = receipt.lsn;
          this.#engine.committed(executed.tables);
        }
        return {
          command: executed.command,
          rowCount: executed.rowCount,
          counts: executed.counts,
          lsn: receipt.wrote ? receipt.lsn : null,
        };
      } catch (error) {
        // The run's stream ends with the error either way: a spool behind a failed commit (or a
        // failed durability wait past the boundary) is discarded, never delivered.
        started?.abort(error);
        if (!run.reachedCommit) tx.rollback();
        stream.fail(error);
        throw error;
      }
    })();
    run.done.catch(() => undefined);
    return run;
  }

  /**
   * A waiting autocommit write decided again (`BeginOptions.reconsider`, #69 r7 review P1 4): a
   * writer ahead of it left the queue unserved, and PostgreSQL grants the lock it queued for
   * behind that one at once, resolving its names then. Its answer when that is final now (an
   * error, or the IF [NOT] EXISTS skip), else null with `context.arrival` updated.
   */
  #reconsider(
    text: string,
    statements: readonly HolderStatement[],
    context: RunContext,
  ): { readonly error: unknown } | { readonly command: string } | null {
    const next = this.#engine.arrivalDecision(text, statements);
    context.arrival = next;
    if (next.kind === "wait") return null;
    let planned: PlannedStatement;
    try {
      planned = this.#engine.plan(text, this.#writePath().catalog);
    } catch (error) {
      // Answered now, as at arrival: PostgreSQL runs it once its wait is gone (`run`), or answers
      // it from the catalog (`final`), and a planning error is its answer then (the generator's
      // DROP COLUMN of a missing column behind a cancelled waiter).
      return { error };
    }
    const lowered = planned.lowered;
    if (lowered.kind === "ddl" && lowered.change === null && lowered.followUp === null)
      return { command: lowered.command };
    return null;
  }

  /** DDL inside the session's open read-write transaction. */
  #ddl(lowered: LoweredDdl, params: readonly WireValue[], context: RunContext): Run {
    const outcome = { command: lowered.command, rowCount: null, counts: null, lsn: null };
    const done = this.#abortOnFailure(
      this.#applyDdl(lowered, params, context, this.#openTransaction()).then(() => outcome),
    );
    return { results: emptyStream(), done, reachedCommit: false, commits: false };
  }

  /** An autocommit DDL statement's body. */
  #ddlBody(
    lowered: LoweredDdl,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
  ): ReturnType<AutocommitBody> {
    return {
      executed: this.#applyDdl(lowered, params, context, tx).then(() => ({
        command: lowered.command,
        rowCount: null,
        counts: null,
        tables: [],
      })),
      acknowledge: () => undefined,
      abort: () => undefined,
    };
  }

  /** `params`: a CREATE TABLE AS's, bound to its follow-up INSERT … SELECT (#69 r10 review P3). */
  async #applyDdl(
    lowered: LoweredDdl,
    params: readonly WireValue[],
    context: RunContext,
    tx: WriteTransaction,
  ): Promise<void> {
    {
      const statement = tx.statement({
        rules: this.#rules(() => statement.catalog),
        signal: context.signal,
      });
      try {
        if (lowered.change !== null) await statement.changeCatalog(lowered.change);
        await statement.end();
      } catch (error) {
        statement.rollback();
        throw error;
      }
      if (lowered.followUp !== null) {
        // Against the transaction's catalog, which holds the table its change just made (an
        // autocommit CREATE TABLE AS has no session transaction to plan in).
        const plannedFollowUp = this.#engine.lower(
          lowered.followUp,
          tx.catalog,
          lowered.parameters,
        );
        const followUp = plannedFollowUp.lowered;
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
          rules: (id) => rowRules.table(id),
          targets: rowRules.targets,
          signal: context.signal,
        });
        const execution = this.#execute(
          followUp.plan,
          boundParameters(plannedFollowUp, params),
          context,
          { snapshot: null, statement: next, rowRules },
          "atExecuted",
        );
        // Its results are none of this statement's: release them once it has run (cancelling
        // first would cancel the run itself, 57014).
        await execution.executed;
        execution.results.cancel();
      }
    }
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
        this.rollback();
        return done("ROLLBACK");
      case "savepoint": {
        if (this.#state === "idle") return failedRun(new NoActiveTransactionError(lowered.command));
        this.#savepoints.push({
          name: lowered.savepoint ?? "",
          savepoint: this.#tx?.savepoint() ?? null,
          modes: { ...this.#modes },
          counts: { ...this.#txCounts },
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
        } else {
          // Undoes everything after it; it stays, later ones go; counts as they were then.
          if (entry.savepoint !== null) this.#tx?.rollbackTo(entry.savepoint);
          this.#savepoints.length = index + 1;
          this.#txCounts = { ...entry.counts };
          this.#hasWrites = entry.hasWrites;
          this.#privatePlans?.clear();
          this.#txRules?.clear();
          if (this.#state === "failed") this.#state = "open";
          const restored = this.#applyModes(entry.modes, context.signal).then(() => ({
            command: lowered.command,
            rowCount: null,
            counts: null,
            lsn: null,
          }));
          return { results: emptyStream(), done: restored, reachedCommit: false, commits: false };
        }
        return done(lowered.command);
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

  /** Switch resources before publishing modes, including restoration after ROLLBACK TO. */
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
        const tx = await this.#writePath().begin({ signal, holdsCredit: this.#readPin !== null });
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

  write(
    input: {
      readonly table: string;
      readonly op: "insert" | "upsert" | "update" | "delete";
      readonly names: readonly string[];
      readonly columns: readonly WireInputColumn[];
      readonly rowCount: number;
      readonly ignoreConflicts: boolean;
      readonly returning: readonly string[] | null;
    },
    context: RunContext,
  ): Run {
    void input;
    void context;
    return failedRun(
      new TypeError(
        "Batch writes need the planner's lowerWrite and the executor's input relation (IR request 3); not wired yet",
      ),
    );
  }

  async begin(readOnly: boolean, signal: AbortSignal): Promise<void> {
    if (this.#state !== "idle")
      throw new TypeError("A transaction is already open in this session");
    // A read-only transaction takes its snapshot at its first statement (`#transactionPin`).
    if (!readOnly) this.#tx = await this.#writePath().begin({ signal });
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
        new TransactionIdleTimeoutError(this.#engine.options.transactionIdleTimeoutMs ?? 0),
      );
    }
    if (state === "failed") {
      this.rollback();
      return {
        results: emptyStream(),
        done: Promise.resolve({ command: "ROLLBACK", rowCount: null, counts: null, lsn: null }),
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
          context.request === null ? null : { ...context.request, counts },
        );
        if (writePath.durability === "strict") await receipt.durable;
        if (receipt.wrote) this.#lastCommitLsn = receipt.lsn;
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
