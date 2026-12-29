/**
 * Writing rows: how the executor's `modify` operator (ir/ir.ts) hands INSERT, UPDATE, DELETE,
 * upsert (ON CONFLICT) and MERGE to the write path, how conflicts come back, and how RETURNING is
 * produced.
 *
 * ## Division of labour
 * - **Executor:** evaluates every expression: values, defaults (lowering fills them), casts and
 *   range checks to the column type, generated columns, assignments, WHERE, ON CONFLICT's DO
 *   UPDATE SET/WHERE, MERGE conditions, RETURNING, and CHECK conditions (through `TableRules`,
 *   which the write path calls). It finds target rows (scan or `keyLookup` with locators).
 * - **Write path:** row identity and storage, NOT NULL, uniqueness (primary key, unique
 *   constraints), foreign keys and their actions (ON DELETE CASCADE / SET NULL, rekey follow),
 *   index maintenance, the "row affected twice" rule, and statement atomicity.
 *
 * ## Row identity
 * Rows are named by **locators of the statement's view** (`Statement.view`), the same values a
 * scan with `emitLocator` or an index probe produces; row ids stay internal. Every active row of an
 * update or delete batch must carry a valid locator (outer-join null rows are filtered first).
 * An UPDATE writes the row under a new row id (delete + insert); the executor never sees either.
 *
 * ## Batches (`Batch` from vector/vector.ts, borrowed for the call: the write path copies)
 * - `insert`: one column per table column in catalog order (`TableDef.columns`), each of exactly
 *   the column's physical type. Generated and default values already filled.
 * - `update`: column 0 is the locator; then one column per `assigned` column id (`TableWriter`
 *   options), in that order. The write path copies every other column from the old row.
 * - `delete`: column 0 is the locator.
 * - `conflicts`: the proposed rows, shaped like `insert`.
 * Only active rows (the batch's selection) are written. `written`, when given, receives the
 * physical rows actually written, ascending (capacity ≥ active rows): every active row for insert;
 * for update and delete, all but repeats skipped under `onRepeat: "first"`.
 *
 * ## When constraints are checked (PostgreSQL's non-deferrable timing)
 * - Immediately, in the call: type/shape errors (`TypeError`), NOT NULL, CHECK (via
 *   `TableRules.check` on the complete new row), the row-affected-twice rule.
 * - At `Statement.end()`: uniqueness and foreign keys, after every row of the statement is
 *   written, so a statement may swap two keys or insert a child before its parent. `end()` also
 *   runs foreign-key actions (cascades, SET NULL, rekey follow), recursively, as part of the same
 *   statement, calling `TableRules` of the tables they write.
 * ON CONFLICT is different by design: `conflicts` reports clashes on the arbiter indexes
 * immediately, against everything written so far, including this statement's earlier rows.
 *
 * ## Errors and atomicity
 * Constraint errors are the classes below (with PostgreSQL's SQLSTATE in `sqlState`). After any
 * error from a statement method, the statement is failed: its only valid call is `rollback()`,
 * which undoes all of its writes (statement-level atomicity). Whether the transaction continues
 * is the session's policy, not the write path's.
 *
 * ## RETURNING
 * The write path never materializes RETURNING. The executor evaluates it over the rows it
 * supplied (insert, update: the assigned values plus old values it fetched through the view) or
 * fetched (delete: the old row), restricted to `written`, into a charged, spillable result spool.
 * A statement has three completions: **executed** (`Statement.end()` resolved: every deferred
 * check passed), **committed** (the owner acknowledged the commit per durability mode, after
 * `WriteTransaction.commit`), **delivered**. The spool offers nothing before the owner calls the
 * executor's `acknowledgeCommit()`; on abort or rollback it is discarded. A duplicate request
 * answered from the ledger gets counts only (format/ledger.ts).
 *
 * ## Memory and async
 * The statement's writes live in the table's memtable as pending rows (snapshot.ts), charged to
 * the write path's grant. When a transaction's pending rows pass the memtable bounds, the write
 * path writes them as **staged groups**, with staged runs of their index puts, through the extent
 * space (readable by the transaction's later statements as memory segments re-pointed to the
 * staged group, at the same positions; committed through `publishedRows`, write-path.ts
 * "Commit"), so a bulk load is never resident whole. Calls return a Promise only when they must wait: reading index blocks for checks,
 * writing staged groups, or backpressure. One call at a time per statement; callers check their
 * cancellation signal between calls and `rollback()` on abort (which also aborts the statement's
 * staged writers).
 */
import { MinnowError } from "../../minnow-error.js";
import type { Batch, Selection, Vector } from "../vector/vector.js";
import type { CatalogChange, CatalogView } from "./catalog.js";
import type { MaybePromise } from "./key-index.js";
import type { Snapshot } from "./snapshot.js";
import type { Grant, LentHoldings, StatementHoldings } from "../memory/governor.js";
import type { TriggerEvent } from "./trigger-def.js";

export interface StatementOptions {
  /** Owner-classified query: retains a read view but may not open row or DDL writers.
   * Its presence alone cannot pin a dormant transaction's future write minimum. */
  readonly readOnly?: boolean;
  /**
   * The executor's row rules per table, compiled against the statement's catalog (the executor's
   * `compileTableRules(table, catalogVersion)`, cached per version): called for every row the
   * statement writes, including rows written by foreign-key actions.
   */
  readonly rules: (tableId: number) => TableRules;
  /** Admitted, bounded repeat tracking. Returns true if this native row ID was already seen.
   * Shared by every writer of the statement; the owner fences borrows before closing it. */
  readonly targets?: { testAndSet(tableId: number, rowId: number): MaybePromise<boolean> };
  /** Cancels waits inside the statement (backpressure, index reads). */
  readonly signal?: AbortSignal;
  /** Fires the row triggers of every table the statement writes, foreign-key actions included. */
  readonly triggers?: TableRowTriggers;
  /** No row it writes fires a trigger (the target row of `mergeKey`). */
  readonly skipsTriggers?: boolean;
  /** Runs the foreign-key actions that name a mode too. */
  readonly actions?: ReferentialActions | null;
  /** Absent, it reads the clock itself, and refuses every retired key. */
  readonly forwarding?: StatementForwarding;
}

/** What a statement does with key forwards. */
export interface StatementForwarding {
  /** When it runs (`ForwardingClock.now`). */
  readonly now: number;
  /** The keys it sets come from other rows (`mergeKey`): a retired one is taken back. */
  readonly takesBack?: boolean;
}

/**
 * The row triggers of one statement, run for many rows at a time (owner/trigger-batches.ts). The
 * write path hands over every row it wrote, once the row is in, and lets the triggers run between
 * two of its writes, before the foreign-key actions of the rows so far, and before the checks at
 * the statement's end. The owner gives it only where running them later than their own rows
 * cannot be told apart, and runs a statement that fails again without it.
 */
export interface TableRowTriggers {
  /** Columns of the old row the triggers of `event` read; null when none fires. */
  oldColumns(tableId: number, event: TriggerEvent): ReadonlySet<number> | null;
  /**
   * Copies `count` written rows (physical rows `rows`, or the first `count`): complete rows in
   * catalog order, the old ones with at least `oldColumns`. Throws when it cannot hold them.
   */
  capture(
    tableId: number,
    event: TriggerEvent,
    old: ReadonlyArray<Vector | undefined> | null,
    next: readonly Vector[] | null,
    rows: Uint16Array | null,
    count: number,
  ): void;
  /** Rows wait for their triggers. */
  readonly pending: boolean;
  /** Enough rows wait for `run` to be worth its cost now. */
  readonly due: boolean;
  /** Fires the triggers of every waiting row, through this statement's writers. */
  run(): Promise<void>;
  /** What the triggers keep held while the statement waits for memory. */
  readonly grants: readonly Grant[];
}

/**
 * ON DELETE SET DEFAULT and every explicit ON UPDATE action. Given only where no row is written by
 * two of them. With `triggers` they run for all parent rows of the statement together, and what
 * depends on the rows' order fails: the statement is then run again row by row
 * (exec/row-hooks.ts), its owner settling each row in its turn.
 */
export interface ReferentialActions {
  /** Per foreign key with SET DEFAULT: one value (row 0) for each of its columns, in order. */
  readonly defaults: ReadonlyMap<number, readonly Vector[]>;
}

export interface Statement {
  /** 1, 2, … within its transaction. */
  readonly ordinal: number;
  /** What the statement reads: a statement view (snapshot.ts). Released by `end`/`rollback`. */
  readonly view: Snapshot;
  /** The catalog including this transaction's DDL so far. */
  readonly catalog: CatalogView;
  /**
   * Separately pinned read of the current statement's own write prefix, for a trigger body.
   * Unlike view, includes this statement's writes. Consume/spool the complete body input
   * before performing its mutations: reads and mutations of a statement do not run concurrently.
   * This is a phase pin, an exception to Snapshot's immutable-read promise: its bound includes
   * mutable own writes. After any mutation begins it MUST NOT be read again, even through a
   * previously obtained table/index/segment; retain it only for inputView locator resolution.
   * Caller releases after read/writer borrows drain; end/rollback also invalidates the pin.
   */
  readOwn(): Snapshot;
  /**
   * A writer for one table. A statement may hold several writers of one table with different
   * options (MERGE); they share the statement's state: repeat detection, deferred checks.
   */
  table(tableId: number, options?: TableWriteOptions): TableWriter;
  /**
   * Applies one DDL change. Synchronous changes resolve at once; ones that read existing rows
   * (CREATE INDEX, ADD UNIQUE / CHECK / FOREIGN KEY / NOT NULL) scan through the write path and
   * may take long; `rules` validates new CHECKs. Later statements see the new catalog.
   */
  changeCatalog(change: CatalogChange): MaybePromise<{ readonly id: number | null }>;
  /** The statement fires its row triggers itself, or skips them (`StatementOptions`). */
  readonly firesTriggers?: boolean;
  /** Row triggers run in batches (`StatementOptions.triggers`). */
  readonly triggers?: TableRowTriggers | undefined;
  /** It runs explicit foreign-key actions itself too (`StatementOptions.actions`). */
  readonly runsReferentialActions?: boolean;
  /** Whether a change feed is open, so that each row this statement writes is owed to it (a live
   * query's re-keys). Absent: not known, so assume it is. */
  readonly changesWatched?: boolean;
  /** After an accepted UPDATE/DELETE/upsert (including its INSERT arm). Native delete undo
   * independently invalidates FTS. No accepted rows means no effect. Rolls back with rows. */
  noteFtsMutation(tableId: number, kind: "update" | "delete" | "upsert"): void;
  /** Runs deferred checks/FK actions and FTS preparation. Both the statement signal and
   * optional end signal cancel waits; cancellation keeps statement rollback available. */
  end(signal?: AbortSignal): Promise<void>;
  /** Undoes everything the statement wrote, including its DDL. Idempotent. */
  rollback(): void;
  /** Cooperative sliced statement rollback; safe alongside a concurrent sync `rollback()`. */
  rollbackAsync?(): Promise<void>;
  /**
   * The writer's holdings while this statement holds the writer turn (null for a read-only
   * statement): its grants, and the bytes of them it keeps however long the statement waits.
   * Part of what the statement cannot release while one of its requests waits
   * (`MemoryGovernor.servableNow`). Optional for statements without a native writer.
   */
  writerHoldings?(): LentHoldings | null;
  /** What it keeps for the triggers it runs in batches, beside its query (`writerHoldings`). */
  triggerGrants?(): readonly Grant[];
  /**
   * While a query executes this statement, what the statement keeps held if one of its write
   * steps waits for memory: its query's grants, its writer's holdings, what only its snapshot
   * keeps, its snapshots' pins by identity only (`StatementHoldings`: no figure, no retained
   * input). Set by the executing query (exec/run.ts), restored when it closes. Without it, a
   * write step refuses rather than wait.
   */
  waitHoldings?: (() => StatementHoldings) | null;
  /**
   * What this statement keeps held while one of its holder waits is pending (an identity
   * migration's scan, a range cursor's growth): `waitHoldings` with the writer's holdings, or the
   * writer's alone when no query runs it. Optional for statements without a native writer.
   */
  waitingHoldings?(): StatementHoldings;
  /** The executing query's cancellation, set and restored with `waitHoldings`: a write step's
   * memory wait ends with it. */
  waitSignal?: AbortSignal | null;
  /** The least the writer holds while it stores one row whose columns carry `columnPayloads`
   * bytes, in table column order. Null when they are not the table's columns. */
  singleRowWriteFloor?(tableId: number, columnPayloads: readonly number[]): number | null;
}

export interface TableWriteOptions {
  /** Locators from this statement's readOwn() pin, not its start view. A foreign pin,
   * even from the same transaction/path, is refused. Caller retains it through writes. */
  readonly inputView?: Snapshot;
  /** Columns an `update` batch assigns, in batch order after the locator. Default: none. */
  readonly assigned?: readonly number[];
  /**
   * A second update or delete of the same row within this statement: `"error"` throws
   * `CardinalityViolationError` (MERGE, ON CONFLICT DO UPDATE); `"first"` keeps the first and
   * skips the repeat (UPDATE … FROM, DELETE … USING). Default `"error"`.
   */
  readonly onRepeat?: "error" | "first";
  /** Caller proves one visit per original target; omit repeat tracking for a scan/probe.
   * Never set for a join, MERGE or ON CONFLICT input. */
  readonly uniqueTargets?: boolean;
  /** SQL streams without the unique-target proof require an admitted tracker. Refuse before
   * writer lookup when it is missing; the direct-native legacy Set is not a SQL fallback. */
  readonly requireTrackedTargets?: boolean;
  /** Rows of a trigger body: they may name a key that the statement has just retired. */
  readonly inBody?: boolean;
}

/**
 * The rows an `update` targets, as its caller already read them (ON CONFLICT DO UPDATE reads the
 * conflicting rows to evaluate its assignments): `values[c]` holds column `columnIds[c]` for every
 * table column in catalog order, its row k the one at `locators[k]` in the view the update's
 * locators come from. The update then uses them instead of reading the rows again. It does so only
 * when it finds each of its targets, in its own order, among `locators`, and the columns are the
 * table's; otherwise it reads the rows itself.
 */
export interface PrefetchedRows {
  readonly locators: readonly number[];
  readonly columnIds: readonly number[];
  /** Catalog-order vectors; slots outside `readColumns` are `undefined` (structurally unreadable). */
  readonly values: ReadonlyArray<Vector | undefined>;
  /** Columns populated in `values` (catalog column ids); absent means every column is populated. */
  readonly readColumns?: ReadonlySet<number>;
}

export interface TableWriter {
  readonly tableId: number;
  /** Returns the number of rows written. */
  insert(batch: Batch, written: Selection | null): MaybePromise<number>;
  update(
    batch: Batch,
    written: Selection | null,
    prefetched?: PrefetchedRows,
  ): MaybePromise<number>;
  delete(batch: Batch, written: Selection | null): MaybePromise<number>;
  /**
   * The rows at `locators` as the statement's view has them: a flat vector for every column
   * (or, when `columns` is given, flat vectors for those column ids and `undefined` for unread
   * columns so no downstream caller can mistake an unread column for a real value).
   */
  read(
    locators: readonly number[],
    columns?: ReadonlySet<number>,
  ): MaybePromise<ReadonlyArray<Vector | undefined>>;
  /**
   * ON CONFLICT: for each active proposed row, whether its key on one of `arbiters` (index ids,
   * tried in order; an empty list means every unique index, for a bare `DO NOTHING`) is already
   * taken by a live row, considering everything written so far in the transaction, including this
   * statement. A retired primary key is taken too. Writes nothing. See `ConflictOutput`.
   */
  conflicts(batch: Batch, arbiters: readonly number[], out: ConflictOutput): MaybePromise<void>;
  /**
   * Complete proposed rows (every column, catalog order) as they will be stored: with the current
   * keys in place of the retired ones their foreign keys name, and what is generated from them.
   * `rows` itself when there are none. For a caller that shows or checks rows before it writes them;
   * the writer does the same to what it is given.
   */
  followed?(rows: Batch, options?: FollowedOptions): MaybePromise<Batch>;
}

export interface FollowedOptions {
  /** An update's rows as they were, and the columns it assigns. */
  readonly update?: {
    readonly old: ReadonlyArray<Vector | undefined>;
    readonly assigned: readonly number[];
  };
  /**
   * What becomes of a retired primary key. By default a row whose key holds a replaced reference is
   * refused when the key was retired as given; any other is refused when it is written. `follow`:
   * the row gets the key's current name (an upsert by primary key). `keep`: it stays as given, for
   * `conflicts` to find.
   */
  readonly retired?: "follow" | "keep";
}

export const ConflictKind = {
  /** No live row holds the key: insert it. */
  none: 0,
  /** A row that existed before this statement holds it: `locators[k]` (DO UPDATE / DO NOTHING). */
  existing: 1,
  /**
   * A row this statement wrote holds it, or it is a retired primary key, which leads to a row of
   * another key. It is not in the statement's view, so it has no locator:
   * `locators[k]` is -1 and the kind decides alone. DO UPDATE must raise
   * `CardinalityViolationError`; DO NOTHING skips.
   */
  statement: 2,
  /**
   * The key is new, but an earlier active row of this batch proposes it too: `earlier[k]` is the
   * first such row (physical), which itself reports `none`. DO UPDATE raises
   * `CardinalityViolationError`; DO NOTHING skips.
   */
  batch: 3,
} as const;
export type ConflictKind = (typeof ConflictKind)[keyof typeof ConflictKind];

/**
 * Caller-owned, indexed by physical row of the batch (capacity ≥ batch length); slots of
 * inactive rows are untouched. `locators[k]` is a locator of the statement's view (fetch serves it
 * even when the row is one this statement wrote).
 */
export interface ConflictOutput {
  readonly kinds: Uint8Array;
  readonly locators: Float64Array;
  readonly earlier: Int32Array;
  /** The arbiter index that matched (for kinds 1–3). */
  readonly indexIds: Int32Array;
}

/**
 * The executor's bound rules for one table/statement. Immutable programs may be cached per
 * catalog identity/table; `bindTableRules` supplies execution-owned charged buffers. Close that
 * binding only after the last writer borrow and statement.end() FK actions. All
 * methods are synchronous kernels over a batch of complete new rows (every column, catalog
 * order); they must not retain the batch.
 */
export interface TableRules {
  /** Optional complete-row validator: physical rows, column NOT NULL/closed sets, named CHECKs. */
  validate?(batch: Batch, columnIds: readonly number[] | null): void;
  /** Optional cooperative async complete-row validator for variable-expression CHECKs. */
  validateAsync?(batch: Batch, columnIds: readonly number[] | null): Promise<void>;
  /**
   * CHECK constraints over the active rows: the first failing row (physical) and constraint id,
   * or null when all pass (NULL passes), ordered by physical row then PostgreSQL constraint
   * name. `columnIds`, when given, are the columns the write
   * changed: the rules may skip checks that read none of them.
   */
  check(
    batch: Batch,
    columnIds: readonly number[] | null,
  ): { readonly row: number; readonly checkId: number } | null;
  /**
   * Recomputes stored generated columns of rows the write path writes itself (foreign-key
   * actions changed `columnIds`), writing into the batch's own vectors (owned by the write path,
   * which allocated their writable wrappers for this call). Generated data may be replaced by
   * binding-owned buffers, valid until that binding's next generate/close; writer copies finish
   * before reuse. OLD and target wrappers must be distinct, even when their old data is shared).
   * A SQL data error in speculative batch generation is replayed by row: generated columns,
   * NOT NULL/closed sets, then CHECKs in constraint-name order. An earlier failure can therefore
   * throw its typed constraint error from generate(), before a later row's expression error.
   */
  generate(batch: Batch, columnIds: readonly number[]): void;
  /** Optional cooperative async generator for variable-expression stored generated columns. */
  generateAsync?(batch: Batch, columnIds: readonly number[]): Promise<void>;
}

export abstract class ConstraintError extends MinnowError {
  abstract override readonly sqlState: string;
  readonly tableName?: string;
  constructor(
    message: string,
    readonly tableId: number,
    tableName?: string,
  ) {
    super(message);
    if (tableName !== undefined) this.tableName = tableName;
  }
}

/** An object in a constraint error's message: its quoted name, else its catalog id. */
const label = (name: string | undefined, id: number): string =>
  name === undefined ? String(id) : `"${name}"`;

/** ` on table "t"`, or nothing when the table's name is not known. */
const ofTable = (preposition: "on" | "of", tableName: string | undefined): string =>
  tableName === undefined ? "" : ` ${preposition} table "${tableName}"`;

/** The most rows one write batch may carry: row positions and selections are 16-bit. */
export const MAX_WRITE_BATCH_ROWS = 0x10000;

/** 54000 (program limit exceeded). A write batch longer than `MAX_WRITE_BATCH_ROWS` is refused
 * before anything is written; the statement stays open for smaller batches. */
export class BatchTooLargeError extends MinnowError {
  readonly code = "MINNOW_BATCH_TOO_LARGE";
  override readonly sqlState = "54000";
  constructor(
    readonly rows: number,
    readonly limit: number = MAX_WRITE_BATCH_ROWS,
  ) {
    super(`A write batch of ${String(rows)} rows exceeds the ${String(limit)}-row limit`);
    this.name = "BatchTooLargeError";
  }
}

/** 23505. `key` is the equality-key bytes (decodable for the message; never null-containing). */
export class UniqueViolationError extends ConstraintError {
  readonly code = "MINNOW_UNIQUE_VIOLATION";
  readonly sqlState = "23505";
  readonly indexName?: string;
  readonly constraintName?: string;
  readonly columnName?: string;
  constructor(
    tableId: number,
    readonly indexId: number,
    readonly key: Uint8Array,
    names?: {
      readonly tableName?: string;
      readonly indexName?: string;
      readonly constraintName?: string;
      readonly columnName?: string;
    },
    /** No row has the key: it is an old key, kept for the row that had it. */
    isOldKey = false,
  ) {
    const indexLabel = label(names?.indexName, indexId);
    const table = ofTable("on", names?.tableName);
    const reason = isOldKey
      ? ": a row had this key until its key changed, and it still stands for that row (keyForwardRetentionMs)"
      : "";
    super(
      `Duplicate key in unique index ${indexLabel}${table}${reason}`,
      tableId,
      names?.tableName,
    );
    this.name = "UniqueViolationError";
    if (names?.indexName !== undefined) this.indexName = names.indexName;
    const constraint = names?.constraintName ?? names?.indexName;
    if (constraint !== undefined) this.constraintName = constraint;
    if (names?.columnName !== undefined) this.columnName = names.columnName;
  }
}

/**
 * 23503. `missingParent`: a reference names no parent row (`tableId` is the child). `referenced`:
 * a RESTRICT parent row is still referenced (`tableId` is the parent).
 */
export class ForeignKeyViolationError extends ConstraintError {
  readonly code = "MINNOW_FOREIGN_KEY_VIOLATION";
  readonly sqlState = "23503";
  readonly constraintName?: string;
  readonly childTableName?: string;
  constructor(
    tableId: number,
    readonly foreignKeyId: number,
    readonly problem: "missingParent" | "referenced",
    readonly key: Uint8Array,
    names?: {
      readonly tableName?: string;
      readonly constraintName?: string;
      readonly childTableName?: string;
    },
  ) {
    const fkLabel = label(names?.constraintName, foreignKeyId);
    const table = ofTable("on", names?.tableName);
    const detail =
      problem === "referenced" && names?.childTableName !== undefined
        ? `referenced by "${names.childTableName}"`
        : problem;
    super(`Foreign key ${fkLabel}${table} violated (${detail})`, tableId, names?.tableName);
    this.name = "ForeignKeyViolationError";
    if (names?.constraintName !== undefined) this.constraintName = names.constraintName;
    if (names?.childTableName !== undefined) this.childTableName = names.childTableName;
  }
}

/** 23001. Explicit RESTRICT refuses a referenced parent at its ordered RI event. */
export class RestrictViolationError extends ConstraintError {
  readonly code = "MINNOW_RESTRICT_VIOLATION";
  readonly sqlState = "23001";
  readonly constraintName?: string;
  readonly childTableName?: string;
  constructor(
    tableId: number,
    readonly foreignKeyId: number,
    readonly key: Uint8Array,
    names?: {
      readonly tableName?: string;
      readonly constraintName?: string;
      readonly childTableName?: string;
    },
  ) {
    const fkLabel = label(names?.constraintName, foreignKeyId);
    const table = ofTable("on", names?.tableName);
    super(`Foreign key ${fkLabel} restricts the parent change${table}`, tableId, names?.tableName);
    this.name = "RestrictViolationError";
    if (names?.constraintName !== undefined) this.constraintName = names.constraintName;
    if (names?.childTableName !== undefined) this.childTableName = names.childTableName;
  }
}

/** 23502. `row` is the physical batch row, or −1 for a row a foreign-key action wrote. */
export class NotNullViolationError extends ConstraintError {
  readonly code = "MINNOW_NOT_NULL_VIOLATION";
  readonly sqlState = "23502";
  readonly columnName?: string;
  constructor(
    tableId: number,
    readonly columnId: number,
    readonly row: number,
    names?: { readonly tableName?: string; readonly columnName?: string },
  ) {
    const colLabel = label(names?.columnName, columnId);
    const table = ofTable("of", names?.tableName);
    super(`Null value in non-null column ${colLabel}${table}`, tableId, names?.tableName);
    this.name = "NotNullViolationError";
    if (names?.columnName !== undefined) this.columnName = names.columnName;
  }
}

/** A closed text set is a column restriction, not a named enum with label-order comparison. */
export class ClosedSetViolationError extends ConstraintError {
  readonly code = "MINNOW_CLOSED_SET_VIOLATION";
  readonly sqlState = "23514";
  readonly columnName?: string;
  constructor(
    tableId: number,
    readonly columnId: number,
    readonly row: number,
    names?: { readonly tableName?: string; readonly columnName?: string },
  ) {
    const colLabel = label(names?.columnName, columnId);
    const table = ofTable("of", names?.tableName);
    super(`Value outside the closed set of column ${colLabel}${table}`, tableId, names?.tableName);
    this.name = "ClosedSetViolationError";
    if (names?.columnName !== undefined) this.columnName = names.columnName;
  }
}

/** 23514. `row` as for `NotNullViolationError`. */
export class CheckViolationError extends ConstraintError {
  readonly code = "MINNOW_CHECK_VIOLATION";
  readonly sqlState = "23514";
  readonly constraintName?: string;
  constructor(
    tableId: number,
    readonly checkId: number,
    readonly row: number,
    names?: { readonly tableName?: string; readonly constraintName?: string },
  ) {
    const checkLabel = label(names?.constraintName, checkId);
    const table = ofTable("on", names?.tableName);
    super(`Check constraint ${checkLabel}${table} violated`, tableId, names?.tableName);
    this.name = "CheckViolationError";
    if (names?.constraintName !== undefined) this.constraintName = names.constraintName;
  }
}

/**
 * 21000: a statement would update or delete one row twice (MERGE, ON CONFLICT DO UPDATE). Given
 * the command, the message is PostgreSQL's ("ON CONFLICT DO UPDATE command cannot affect row a
 * second time").
 */
export class CardinalityViolationError extends ConstraintError {
  readonly code = "MINNOW_CARDINALITY_VIOLATION";
  readonly sqlState = "21000";
  constructor(
    tableId: number,
    readonly row: number,
    command?: "ON CONFLICT DO UPDATE" | "MERGE",
    tableName?: string,
  ) {
    super(
      command === undefined
        ? "A command cannot affect a row a second time"
        : `${command} command cannot affect row a second time`,
      tableId,
      tableName,
    );
    this.name = "CardinalityViolationError";
  }
}

/** The input of one UPDATE or DELETE names a row twice (`onRepeat: "error"`). */
export class RepeatedTargetError extends CardinalityViolationError {}

/**
 * Resolves catalog table/column/constraint names for a constraint violation error so callers and
 * logs see human-readable names alongside the stable numeric IDs.
 */
export function uniqueViolationNames(
  catalog: CatalogView,
  tableId: number,
  indexId: number,
): {
  readonly tableName?: string;
  readonly indexName?: string;
  readonly constraintName?: string;
  readonly columnName?: string;
} {
  const table = catalog.table(tableId);
  if (table === undefined) return {};
  const index = table.indexes.find((candidate) => candidate.id === indexId);
  const columnName =
    index?.columnIds.length === 1
      ? table.columns.find((col) => col.id === index.columnIds[0])?.name
      : undefined;
  return {
    tableName: table.name,
    ...(index === undefined ? {} : { indexName: index.name, constraintName: index.name }),
    ...(columnName === undefined ? {} : { columnName }),
  };
}

export function foreignKeyViolationNames(
  catalog: CatalogView,
  tableId: number,
  foreignKeyId: number,
): {
  readonly tableName?: string;
  readonly constraintName?: string;
  readonly childTableName?: string;
} {
  const table = catalog.table(tableId);
  let constraintName: string | undefined;
  let childTableName: string | undefined;
  for (const candidate of catalog.tables) {
    const fk = candidate.foreignKeys.find((item) => item.id === foreignKeyId);
    if (fk !== undefined) {
      constraintName = fk.name;
      childTableName = candidate.name;
      break;
    }
  }
  return {
    ...(table === undefined ? {} : { tableName: table.name }),
    ...(constraintName === undefined ? {} : { constraintName }),
    ...(childTableName === undefined ? {} : { childTableName }),
  };
}
