import type { PhysicalType } from "../types.js";
import { prepareParameters, type ParameterShape } from "../exec/parameters.js";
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
  CommitRequest,
  Savepoint,
  SequenceAccess,
  WritePath,
  WriteTransaction,
} from "../access/write-path.js";
import type { RequestFailure } from "../format/log-frame.js";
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
import { unsupported } from "../lower/errors.js";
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
  readonly columns: readonly OutputColumn[];
  #target: ResultStream | null = null;
  #failure: unknown = null;
  #failed = false;
  #cancelled: { reason: unknown } | null = null;
  #waiting: Array<() => void> = [];

  constructor(columns: readonly OutputColumn[]) {
    this.columns = columns;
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

  get ledger(): OwnerLedger {
    return this.#options.writePath.ledger;
  }

  get writePath(): WritePath {
    return this.#options.writePath;
  }

  async recordFailure(
    request: Omit<CommitRequest, "counts" | "failure">,
    failure: RequestFailure,
    signal?: AbortSignal,
  ): Promise<void> {
    // No writer turn: a refusal changed nothing, and its record must not wait behind another
    // transaction (a cancelled waiting write is answered at once).
    signal?.throwIfAborted();
    const writePath = this.#options.writePath;
    const receipt = await writePath.recordOutcome({ ...request, counts: {}, failure });
    if (writePath.durability === "strict") await receipt.durable;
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

  #context(catalog: CatalogView): PlannerContext {
    return { catalog, statistics: this.#statistics, costs: this.#options.costs ?? EXECUTOR_COSTS };
  }

  /** Lowers without caching: plans against uncommitted schema state (session-private). */
  lower(
    text: string,
    catalog: CatalogView,
    parameterTypes?: ReadonlyArray<PhysicalType | null>,
  ): PlannedStatement {
    const context = this.#context(catalog);
    return toPlanned(
      this.#options.planner.lower(
        text,
        parameterTypes === undefined ? context : { ...context, parameterTypes },
      ),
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
    const context =
      parameterTypes === undefined
        ? this.#context(catalog)
        : { ...this.#context(catalog), parameterTypes };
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
    const planned = toPlanned(this.#options.planner.lower(text, context));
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
    pointRead: lowered.kind === "query" && lowered.pointRead,
  };
}

/** A `Run` whose `reachedCommit` the composition sets as it crosses the boundary. */
interface MutableRun extends Run {
  done: Promise<RunOutcome>;
  reachedCommit: boolean;
}

function makeRun(results: ResultStream, commits: boolean): MutableRun {
  return {
    results,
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
    // A transaction whose DDL moved its catalog past the committed one plans privately: another
    // transaction could reach the same version number with different contents.
    if (this.#tx === null || catalog.version === this.#writePath().catalog.version)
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
    // utility statement), and CREATE TABLE AS in every form: with data (tag `SELECT n`), WITH NO
    // DATA, or IF NOT EXISTS over an existing table (tag `CREATE TABLE AS`).
    const lowered = planned?.lowered;
    const takes =
      lowered === undefined
        ? failedPrepareTakesSnapshot(text)
        : lowered.kind === "query" ||
          (lowered.kind === "modify" && lowered.command !== "TRUNCATE") ||
          (lowered.kind === "ddl" &&
            (lowered.command === "SELECT" || lowered.command === "CREATE TABLE AS"));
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
        return this.#query(lowered, boundParameters(statement, params), context);
      case "modify":
        return this.#modify(lowered, boundParameters(statement, params), context);
      case "ddl":
        return this.#ddl(lowered, params, context);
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

  #modify(lowered: LoweredModify, params: readonly WireValue[], context: RunContext): Run {
    const root = lowered.plan.root;
    if (root.op === "modify" && nativeTriggerFiringEnabled()) {
      const reach = statementRuleReach(
        this.#tx?.catalog ?? this.#writePath().catalog,
        root.tableId,
        root,
      );
      if (reach.triggers || reach.unsupportedReferentialActions)
        return this.#nativeModify(lowered, params, context);
    }
    if (this.#state === "open" && this.#tx !== null) {
      const tx = this.#tx;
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
    return this.#autocommit(
      lowered.columns,
      (tx, stream) => {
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
      },
      context,
    );
  }

  /** Same SQL/session/commit boundary as ordinary modifications; no public guard override. */
  #nativeModify(lowered: LoweredModify, params: readonly WireValue[], context: RunContext): Run {
    const execute = async (tx: WriteTransaction) => {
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
    };
    if (this.#state === "open" && this.#tx !== null) {
      const done = execute(this.#tx).then(({ command, rowCount, counts }) => {
        for (const [table, rows] of Object.entries(counts))
          this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
        return { command, rowCount, counts, lsn: null };
      });
      return {
        results: emptyStream(),
        done: this.#abortOnFailure(done),
        reachedCommit: false,
        commits: false,
      };
    }
    return this.#autocommit(
      lowered.columns,
      (tx) => ({
        executed: execute(tx),
        acknowledge: () => undefined,
        abort: () => undefined,
      }),
      context,
    );
  }

  /**
   * An autocommit write: writer slot, the statement, then the commit boundary. `body` starts the
   * statement on the transaction and reports its completion; `acknowledge` lets RETURNING flow.
   */
  #autocommit(
    columns: readonly WireColumnMeta[],
    body: (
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
    },
    context: RunContext,
  ): Run {
    const stream = new DeferredStream(toOutputColumns(columns));
    const run = makeRun(stream, true);
    const writePath = this.#writePath();
    run.done = (async (): Promise<RunOutcome> => {
      let tx: WriteTransaction;
      try {
        tx = await writePath.begin({ signal: context.signal });
      } catch (error) {
        stream.fail(error);
        throw error;
      }
      let started: ReturnType<typeof body> | null = null;
      try {
        started = body(tx, stream);
        const executed = await started.executed;
        context.signal.throwIfAborted();
        run.reachedCommit = true;
        const request =
          context.request === null ? null : { ...context.request, counts: executed.counts ?? {} };
        const receipt = await tx.commit(request);
        // Recorded even when it changed nothing (format/ledger.ts "Outcomes by kind"): a resend
        // must replay this answer, never run again where it could now change something. With no
        // effect the commit wrote nothing and freed the transaction; the request alone is
        // recorded, as a refusal is, with the light standalone frame (#91 cost ruling).
        const recorded =
          request !== null && !receipt.wrote ? await writePath.recordOutcome(request) : receipt;
        if (writePath.durability === "strict") await recorded.durable;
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
          // The record's LSN when only the request was recorded: a replay answers it too.
          lsn: recorded.wrote ? recorded.lsn : null,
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

  #ddl(
    planned: Extract<LoweredStatement, { kind: "ddl" }>,
    params: readonly WireValue[],
    context: RunContext,
  ): Run {
    /**
     * DDL resolves whole under the writer turn (#69 r9: a waiting write runs by name after the
     * holder). Planned before the turn (autocommit), against a catalog the holder has since
     * changed, it is planned again against the turn's catalog, as PostgreSQL checks again after
     * its lock wait: an ALTER TABLE computed from the old definition overwrote the holder's
     * committed columns and their values, and a duplicate CREATE or a second DROP reached the
     * catalog's internal refusal (#87 r9 review). CREATE TABLE AS's columns, rows and tag come
     * from one plan of its query, made against the catalog it creates the table in (#87 review: a
     * queued copy kept the old column names and copied the renamed columns' values).
     */
    const ctas = planned.command === "SELECT" || planned.command === "CREATE TABLE AS";
    const apply = async (
      tx: WriteTransaction,
    ): Promise<{
      command: string;
      rowCount: number | null;
      target: string | null;
    }> => {
      let lowered = planned;
      if (tx.catalog.version !== planned.catalogVersion) {
        // Its parameters are typed against this catalog too, as PostgreSQL types them when it
        // analyses the statement (after the holder, in the serial order): a type inferred from
        // the old catalog bound a value the new column no longer compares equal to (#87 r2
        // review). A prepared handle keeps the types it was prepared with (PostgreSQL fixes a
        // prepared statement's parameter types); a re-plan they no longer fit is refused with
        // the planner's SQLSTATE, as PostgreSQL's re-analysis refuses it.
        const again = this.#engine.lower(
          planned.text,
          tx.catalog,
          context.preparedParameters === true ? planned.parameters : undefined,
        ).lowered;
        if (again.kind !== "ddl") throw new TypeError("DDL planned again as another kind");
        lowered = again;
      }
      // WITH NO DATA, or IF NOT EXISTS over an existing relation: no query runs, but its
      // parameters are bound as PostgreSQL's Bind binds them, before anything is created (#87 r2
      // review: a wrong count or an unparsable value created the table).
      if (ctas && lowered.followUp === null)
        await this.#bindOnly(lowered.parameters, params, context.signal);
      // A column whose PostgreSQL type depends on whether a parameter is NULL (CREATE TABLE AS
      // plans with the bound values): next/ types it for a non-NULL value and refuses a NULL,
      // never creating another type (testing/divergences.ts CTAS_TYPE_NEXT_CANNOT_CREATE).
      if (lowered.nonNullParameters?.some((slot) => params[slot] === null) === true)
        throw unsupported(
          "columnType",
          "CREATE TABLE AS of a column whose type PostgreSQL's planner takes from a NULL parameter",
        );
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
      const target = lowered.change?.kind === "createTable" ? lowered.change.table.name : null;
      if (lowered.followUp === null) return { command: lowered.command, rowCount: null, target };
      // CREATE TABLE AS fills the table it just created: the follow-up is planned against this
      // transaction's catalog, which has it (the committed one does not, in autocommit), with the
      // statement's own parameters.
      const plannedFollowUp = this.#engine.lower(lowered.followUp, tx.catalog, lowered.parameters);
      const followUp = plannedFollowUp.lowered;
      if (followUp.kind !== "modify") throw new TypeError("A DDL follow-up must be a write");
      if (followUp.plan.root.op !== "modify") throw new TypeError("Missing follow-up modification");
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
      let execution: Execution;
      try {
        execution = this.#execute(
          followUp.plan,
          boundParameters(plannedFollowUp, params),
          context,
          { snapshot: null, statement: next, rowRules },
          "atExecuted",
        );
      } catch (error) {
        next.rollback();
        throw error;
      }
      // The follow-up returns no rows. Its stream is read to the end, not cancelled: cancelling
      // it cancels the execution (exec/result.ts `ResultStream.cancel`).
      const drained = (async () => {
        for (;;) {
          const frame = await execution.results.next();
          if (frame === null) return;
          frame.release();
        }
      })();
      drained.catch(() => undefined);
      const summary = await execution.executed;
      await drained;
      return { command: lowered.command, rowCount: summary.rowCount, target };
    };
    /** A copy records its rows by target, so a replay reports `SELECT n` (server.ts `#replay`). */
    const countsOfCopy = (done: { rowCount: number | null; target: string | null }) =>
      done.rowCount === null || done.target === null ? null : { [done.target]: done.rowCount };
    if (this.#state === "open" && this.#tx !== null) {
      const done = this.#abortOnFailure(
        apply(this.#tx).then((result) => {
          const counts = countsOfCopy(result);
          for (const [table, rows] of Object.entries(counts ?? {}))
            this.#txCounts[table] = (this.#txCounts[table] ?? 0) + rows;
          // The statement's own count, recorded with its outcome: a resend inside the
          // transaction replays `SELECT n`, not a skip (#87 r2 review).
          return { command: result.command, rowCount: result.rowCount, counts, lsn: null };
        }),
      );
      return { results: emptyStream(), done, reachedCommit: false, commits: false };
    }
    return this.#autocommit(
      [],
      (tx) => ({
        executed: apply(tx).then((result) => {
          return {
            command: result.command,
            rowCount: result.rowCount,
            counts: countsOfCopy(result),
            tables: [],
          };
        }),
        acknowledge: () => undefined,
        abort: () => undefined,
      }),
      context,
    );
  }

  /**
   * Binds `params` to a statement's parameter types and discards them: the count (08P01) and
   * each value (22P02, 22003, ...) are checked exactly as an executed plan binds them, under a
   * charged grant.
   */
  async #bindOnly(
    types: readonly PhysicalType[],
    params: readonly WireValue[],
    signal: AbortSignal,
  ): Promise<void> {
    const shape: ParameterShape = {
      parameters: types,
      placeholderCount: types.length,
      clockSlot: null,
    };
    const governor = this.#engine.options.governor;
    const binding = await prepareParameters(shape, params, signal, governor.capBytes);
    const grant = await governor.admit({
      label: "CREATE TABLE AS parameters",
      minimumBytes: binding.bytes,
      spillable: false,
      signal,
    });
    try {
      await binding.bind(grant);
    } finally {
      grant.close();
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
