import { sharedSignal } from "../signals.js";
import type { ChangeFeed, StatementLiveImages, StatementRekeys } from "../access/changes.js";
import { LiveImageCapture } from "./live-image-capture.js";
import { ftsMutationScan } from "./fts-undo.js";
import type { FtsClaimSeal } from "./fts-renderer.js";
import { pauseIfDue, sortInSlices, taskClock, yieldTask } from "../task.js";
/**
 * Write transactions, statements and table writers (access/write-path.ts, access/modify.ts).
 *
 * ## Pending changes live in the shared structures
 * A transaction writes straight into the tables' live memtables, key deltas and deletion maps,
 * every change tagged `pendingSeq(statement)` (access/snapshot.ts), so nothing is copied at commit
 * and no reader sees it. An **undo log** records each change; rollback (of the transaction, a
 * statement or to a savepoint) walks it backwards, and commit walks it forwards to restamp the
 * changes with the commit LSN and to build the log body.
 *
 * ## Constraint timing (access/modify.ts)
 * NOT NULL, CHECK (`TableRules.check`) and the row-affected-twice rule run in the call. Unique keys
 * and foreign keys are checked at `Statement.end()`: during the statement a key that collides with
 * a live row is only a suspect, re-verified at the end against everything the statement wrote.
 */
import { requireWritableCatalogInput } from "../access/catalog-capabilities.js";
import { indexLimitViolation, indexMaximumKeyBytes } from "./index-limits.js";
import { scanIndexHolders } from "./index-scan.js";
import { SMALL_COMMIT_BYTES, type BufferAllocator } from "./commit-buffers.js";
import {
  CatalogChangeError,
  supportIndexOf,
  updateAction,
  type CatalogChange,
  type ForeignKeyDef,
  type IndexDef,
  type ColumnDef,
  type TableDef,
} from "../access/catalog.js";
import type { MaybePromise } from "../access/key-index.js";
import {
  BatchTooLargeError,
  CheckViolationError,
  ConflictKind,
  ForeignKeyViolationError,
  ConstraintError,
  NotNullViolationError,
  RestrictViolationError,
  ClosedSetViolationError,
  MAX_WRITE_BATCH_ROWS,
  UniqueViolationError,
  foreignKeyViolationNames,
  uniqueViolationNames,
  type ConflictOutput,
  type FollowedOptions,
  type PrefetchedRows,
  type ReferentialActions,
  type Statement,
  type StatementOptions,
  type TableRules,
  type TableWriteOptions,
  type TableWriter,
  RepeatedTargetError,
} from "../access/modify.js";
import {
  type DeletionVector,
  type Segment,
  type Snapshot,
  MAX_STATEMENTS,
  pendingSeq,
  statementBound,
  PENDING_BASE,
} from "../access/snapshot.js";
import {
  ForwardColumn,
  KEY_FORWARDS_TABLE,
  KEY_FORWARDS_TABLE_ID,
} from "../access/key-forwards.js";
import {
  ForwardView,
  forwardColumns,
  primaryIndex,
  sameBytes,
  withRows,
  type KeyRow,
} from "./key-forwards.js";
import { KeyMoves, type ForwardWriter, type MovingStatement } from "./key-moves.js";
import {
  TransactionStateError,
  type CommitReceipt,
  type CommitRequest,
  type Savepoint,
  type SequenceAccess,
  type WriteTransaction,
} from "../access/write-path.js";
import type { BodyEffect } from "../format/log-frame.js";
import { encodeKeyBatch, firstKeyValue, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import { layoutOf, samePhysicalType } from "../types.js";
import type { WriteEvent } from "../access/statement-command.js";
import { int64At } from "../vector/int64.js";
import { compareBytes, varlenMatchesString } from "../vector/varlen.js";
import {
  allocateFlat,
  BATCH_TARGET_BYTES,
  dataBytes,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";
import { pinBytes } from "../storage/root-pins.js";
import type { ByteWriter } from "./bytes.js";
import { Catalog, encodeLogged, type LoggedChange } from "./catalog.js";
import {
  checkValueBytes,
  ColumnChunk,
  encodeColumn,
  gatherExactColumn,
  isNullAt,
  sourceSlot,
  MEMORY_CHUNK_ROWS,
} from "./columns.js";
import {
  loggedKeyBytes,
  PackedKeys,
  restampRows,
  unmarkRows,
  type DeletedRows,
  type DeletedRun,
} from "./deleted-rows.js";
import { KEY_DELTA_INITIAL_BYTES, type KeyDelta } from "./key-hash.js";
import { missingVector } from "./missing-value.js";
import type { IndexBuild, IndexFill } from "./index-build.js";
import type { Memtable } from "./memtable.js";
import type { Held } from "../format/reachable.js";
import type { MarkTable } from "./mark-table.js";
import * as stepCharges from "./step-charge.js";
import { FTS_ROW_UNDO_BYTES, type RowPlan, type StepTable } from "./step-charge.js";
import {
  KnownReadBytes,
  readRowColumns,
  readRows,
  scanProjectedSegments,
  type SoughtRows,
} from "./rows.js";
import type { TxSequenceOverlay } from "./sequences.js";
import { validateAlterNullability } from "./alter-validation.js";
import type { Shared, ViewPinSpace, WriteState } from "./state.js";
import {
  SnapshotImpl,
  ViewIndex,
  otherIndexLayersEndBefore,
  quoteTableMarks,
  segmentEnd,
  type TableSnapshotImpl,
} from "./view.js";
import { need, MemtableMemoryError, byteString, memoryRefusal } from "./bytes.js";
import type { PreparedWriteCredit } from "./credits.js";
import type {
  LentHoldings,
  PinSet,
  StatementHoldings,
  WaitingHoldings,
} from "../memory/governor.js";
import { NativePrimaryAdapter, type NativePrimaryScope } from "./primary-command.js";
import { isBudgetRefusal } from "./memory-read.js";
import { VERIFY_CACHED_BYTES } from "../storage/verify-cached.js";
import {
  actionPlan,
  canBatchSetNull,
  deleteOrderWork,
  EarlyInsertRefusal,
  earlyKeyRefusal,
  followersOf,
  keysOfParent,
  reusedKeyRefusal,
  type ActionPlan,
} from "./referential-order.js";
import { crossedKeys, crossedKeysRefusal, doKeysShare } from "./crossed-keys.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { HolderChain } from "../memory/governor.js";
import type {
  NativeWriteStepBoundary,
  NativeWriteStepOptions,
} from "../access/native-write-step.js";

/** Rows of the smallest step an UPDATE or DELETE is cut into for memory (`#inSteps`). */
const SMALL_STEP_ROWS = 256;
/**
 * A step of several rows the memory cap refused before it wrote anything: whoever chose its rows
 * does them in halves (`#readStep`). It does not fail the statement; its cause does, where the
 * rows cannot be cut further.
 */
class StepRefusedError extends Error {
  constructor(override readonly cause: MemoryAdmissionError) {
    super("A write step was refused memory", { cause });
    this.name = "StepRefusedError";
  }
}

/** Everything committed and pending (constraint checks see the whole transaction). */
export const ALL = PENDING_BASE + MAX_STATEMENTS;

/** What a write step's memory wait carries: the statement's holdings while it waits (the
 * governor refuses the wait typed when it could never be served beside them) and its signal. */
export interface RowsWait {
  /** Without it (no executing query registered) a step refuses rather than wait for rows. */
  readonly holdings?: () => WaitingHoldings;
  readonly signal?: AbortSignal;
}

/** What transactions need from the write path. */
export interface EngineHooks {
  /** Key forwarding (write/key-moves.ts); absent, no statement reads or records forwards. */
  readonly forwarding?: { readonly retentionMs: number; now(): number };
  /** Gives the forwards table its storage, once. */
  ensureForwards?(): void;
  /** The feed of commits, once somebody watches it. */
  readonly watched?: ChangeFeed | null;
  prepareNativeStep?(
    statement: StatementImpl,
    bytes: number,
    signal: AbortSignal,
    options?: NativeWriteStepOptions,
  ): Promise<NativeWriteStepBoundary>;
  checkNativeStepReady?(statement: StatementImpl): void;
  /** A statement closed (ended or rolled back): its forecasts may now be reclaimable. */
  statementEnded?(): void;
  /** The write owner's holdings, kept for whichever statement holds the writer turn. */
  writerHoldings?(): LentHoldings;
  /** Non-row writer holdings that stay beside a write step after relief flushes memtables. */
  nonRowRetainedBytes?(): number;
  /** What the governor has free above its reserve now (a constraint check's refusal reports it). */
  governorFree?(): number;
  closeNativeStep?(statement: StatementImpl): Promise<void>;
  readonly shared: Shared;
  /** The one key batch writers encode into (one writer at a time; consumed before reuse). */
  readonly keys: KeyBatch;
  state(): WriteState;
  committedCatalog(): Catalog;
  nextCatalogVersion(): number;
  /** Prepay schema-dependent metadata before synchronous DDL state changes. */
  prepareCatalog(catalog: Catalog): MaybePromise<void>;
  /** Rows a new memtable takes (`EngineInput.tuning.memtableRows`): sizes its summaries. */
  readonly memtableRows?: number;
  /**
   * The table's live memtable with room, freezing a full one first: `created` is set when this
   * call created the memtable (and `frozen` is the one it froze, if any).
   */
  liveMemtable(
    tableId: number,
    rows?: number,
  ): {
    readonly memtable: Memtable;
    readonly created: boolean;
    readonly frozen: Memtable | null;
  };
  /**
   * Undoes a freeze: drops `created` (now empty). `frozen` may become live again only if no
   * in-flight flush owns its immutable rows; later inserts otherwise use another memtable.
   */
  undoFreeze(tableId: number, created: Memtable, frozen: Memtable | null): void;
  /** Creates (or, with null, removes) the in-memory state of a table this transaction creates. */
  createTableState(def: TableDef | null, tableId: number): void;
  /**
   * TRUNCATE: replaces the table's storage with an empty state for this transaction; returns the
   * replaced state, which `restoreTableState` puts back when the truncate is undone.
   */
  truncateTableState(tableId: number, seq: number): unknown;
  restoreTableState(tableId: number, replaced: unknown): void;
  /** Transaction-local sequence overlays for TRUNCATE … RESTART IDENTITY and newly created sequences. */
  beginSequenceReset(
    owner: object,
    sequenceId: number,
    start: bigint,
    emit?: boolean,
  ): TxSequenceOverlay | undefined;
  undoSequenceReset(sequenceId: number, previous: TxSequenceOverlay | undefined): void;
  txSequenceResets(): ReadonlyArray<{
    readonly sequenceId: number;
    readonly reservedThrough: bigint;
  }>;
  transactionSequences(owner: object): SequenceAccess;
  /** Adds an index's delta to the table's live memtable (createIndex). */
  addIndexDelta(
    tableId: number,
    indexId: number,
  ): { memtable: Memtable; created: boolean; frozen: Memtable | null };
  /** What an index's entries for the rows a table has go to, within the build's memory bound. */
  indexFill(
    tableId: number,
    indexId: number,
    seq: number,
    check?: () => void,
    wait?: RowsWait,
  ): IndexFill;
  /** Puts a finished build's runs in its table's view: `undoFreeze` of the two undoes it. */
  installBuild(build: IndexBuild): { created: Memtable; frozen: Memtable | null };
  /** Ensures memtable memory for about `bytes` more before an insert (backpressure). */
  /** `rows`: the step's row count, for the rollback pins its freezes may reserve. `step`: the
   * caller's identity for this step, which `stepStored` names. */
  admit(
    bytes: number,
    growth?: () => number,
    wait?: RowsWait,
    rows?: number,
    step?: object,
  ): MaybePromise<void>;
  /** The step `admit` funded has made its last allocation, or failed: its rows' hold ends. Named
   * (`step`), it ends nothing once a later step was admitted: a statement rolled back while its step
   * was admitted reaches here after the next statement's step began. */
  stepStored?(step?: object): void;
  /** Begins the step `step` of `bytes` rows when they fit at once; false otherwise (never waits):
   * for working memory its statement can do without. `stepStored` ends it, as any other. */
  admitAtOnce?(bytes: number, step: object): boolean;
  /**
   * Runs a write-path row read (`readRows` / `segment.deletions`) on the writer's row budget,
   * retrying with grown/reclaimed/session-tier headroom on `ReadDeniedError`, `PageBudgetError`,
   * or `ParseBudgetError`, and surfacing genuine cap exhaustion as `MemoryAdmissionError` (53200).
   * `knownBytes`, when given, is a lower bound on what the read holds at once (`KnownReadBytes`):
   * a refusal it shows can never be served beside anything is deterministic (`overCap`).
   */
  readWithBudget?<T>(
    read: (checkKnown?: () => void) => MaybePromise<T>,
    wait?: RowsWait,
    knownBytes?: () => number,
  ): MaybePromise<T>;
  /** Reserves a state pin for a rollback's republication before an undo that needs one may be
   * recorded (a memtable freeze, a table created): its rollback never needs memory. */
  reserveRollback?(): void;
  /** The reserved pin now belongs to the undo just recorded (`reserveRollback`). */
  assignRollback?(): void;
  /** End-of-statement admission after producer borrows and check views retire. */
  prepareFtsMutation?(signal?: AbortSignal): MaybePromise<void>;
  /** Command primary prepayment, before the root borrows a decoded image. */
  reserveCommandRows?(
    bytes: number,
    growth: () => number,
    signal: AbortSignal,
  ): Promise<PreparedWriteCredit>;
  commit(
    tx: TransactionImpl,
    request: CommitRequest | null,
    holdings?: () => StatementHoldings,
  ): Promise<CommitReceipt>;
  release(tx: TransactionImpl): void;
  label(): string;
  advanceIdentity(sequenceId: number, atLeast: bigint): MaybePromise<void>;
}

export type Undo =
  | {
      readonly kind: "rows";
      /** Present only on native, funded entries; mutation rolls back with this accepted range. */
      ftsKeyed?: boolean;
      readonly statement: number;
      readonly tableId: number;
      readonly memtable: Memtable;
      readonly before: number;
      readonly count: number;
      readonly prevMemtableEpoch: number | undefined;
      /** True when live-query row images were captured for this insert step. */
      liveImageCovered?: boolean;
    }
  | {
      /** Entries `entry … entry + count − 1` of one delta, added in order. */
      readonly kind: "delta";
      readonly statement: number;
      readonly delta: KeyDelta;
      readonly entry: number;
      readonly count: number;
      /** True when every entry in this undo range is proven homogeneous (`#ownPutsOrOthers`). */
      readonly uniformOwn?: boolean;
    }
  | DeletedRows
  | {
      readonly kind: "freeze";
      readonly statement: number;
      readonly tableId: number;
      readonly created: Memtable;
      readonly frozen: Memtable | null;
    }
  | {
      readonly kind: "catalog";
      readonly statement: number;
      readonly before: Catalog;
      readonly logged: readonly LoggedChange[];
    }
  | {
      readonly kind: "indexDelta";
      readonly statement: number;
      readonly memtable: Memtable;
      readonly indexId: number;
      readonly prevMemtableEpoch: number | undefined;
    }
  | {
      /** A change staging made durable (a staged memtable's own index puts): nothing to undo. */
      readonly kind: "staged";
      readonly statement: number;
    }
  | {
      /** TRUNCATE's storage swap (`EngineHooks.truncateTableState`): undone by restoring it. */
      readonly kind: "truncate";
      readonly statement: number;
      readonly tableId: number;
      readonly replaced: unknown;
    }
  | {
      /** Transactional sequence overlay: undone by restoring the prior overlay. */
      readonly kind: "sequenceReset";
      readonly statement: number;
      readonly sequenceId: number;
      readonly previous: TxSequenceOverlay | undefined;
    }
  | {
      /** Keys a statement changed, for the feed: undone by giving their memory back. */
      readonly kind: "rekeys";
      readonly statement: number;
      readonly rekeys: StatementRekeys;
      readonly feed: ChangeFeed | null | undefined;
    }
  | {
      /** Row images captured for live-query skip evaluation; freed on rollback. */
      readonly kind: "liveImages";
      readonly statement: number;
      readonly liveImages: StatementLiveImages;
      readonly feed: ChangeFeed;
    };

/** What a commit's `publishedRows` effect names for one table (the engine's staging). */
export interface PublishedRows {
  readonly transaction: number;
  readonly rootSequence: number;
  readonly indexIds: readonly number[];
}

const settle = <T, R>(
  value: MaybePromise<T>,
  then: (value: T) => MaybePromise<R>,
): MaybePromise<R> => (value instanceof Promise ? value.then(then) : then(value));

function all(values: ReadonlyArray<MaybePromise<void>>): MaybePromise<void> {
  const pending = values.filter((value): value is Promise<void> => value instanceof Promise);
  return pending.length === 0 ? undefined : Promise.all(pending).then(() => undefined);
}

/** Row positions and selections are 16-bit: a longer batch would wrap them (row 65,536 read as
 * row 0) and write the wrong rows. Refused before anything is written. */
function checkBatchRows(batch: Batch): void {
  if (batch.length > MAX_WRITE_BATCH_ROWS) throw new BatchTooLargeError(batch.length);
}

/** A stored value past the 64 MiB value limit could never be flushed: it is refused (54000,
 * columns.ts `valueTooLarge`) before anything is written, at any memory cap. `names[k]` names
 * `batch.columns[first + k]`. The memtable's columns refuse it again for values the write path
 * makes itself (generated columns). */
function checkBatchValues(batch: Batch, first: number, names: (k: number) => string): void {
  const rows = batch.selection === null ? null : batch.selection.rows;
  const count = batch.selection === null ? batch.length : batch.selection.count;
  for (let c = first; c < batch.columns.length; c++) {
    const vector = batch.columns[c];
    if (vector !== undefined) checkValueBytes(vector, rows, count, names(c - first));
  }
}

/** Work an insert's first step runs before its rows, admitted with them: an UPDATE chunk's delete
 * half and parent-key checks (`#update`). `growth` prices the delete and insert together. */
interface StepPrefix {
  readonly bytes: number;
  growth(insert: RowPlan): number;
  run(): MaybePromise<void>;
}

function activeRows(batch: Batch): Uint16Array {
  if (batch.selection !== null) return batch.selection.rows.subarray(0, batch.selection.count);
  const rows = new Uint16Array(batch.length);
  for (let k = 0; k < batch.length; k++) rows[k] = k;
  return rows;
}

function hexId(bytes: Uint8Array): string {
  let out = "";
  for (const byte of bytes) out += byte.toString(16).padStart(2, "0");
  return out;
}

/** Undo entries up to which a commit restamps its deleted rows by their positions (`restamp`). */
const SMALL_COMMIT_UNDOS = 64;

export class TransactionImpl implements WriteTransaction {
  readonly baseLsn: number;
  state: WriteTransaction["state"] = "open";
  catalog: Catalog;
  readonly undo: Undo[] = [];
  /** Moves whenever entries already in `undo` leave it or change (a rollback, a staging's remap):
   * while it stands, what was read off an older entry still holds. */
  undoRewrites = 0;
  /** Count of `"delta"` undo entries lacking `uniformOwn: true` (`#ownPutsOrOthers` O(1) fast path). */
  nonUniformDeltaUndos = 0;
  #ftsUndoBytes = 0;
  /** Per table id: number of catalog undo entries in `undo` touching that table (O(1) staging epoch). */
  readonly tableCatalogEpoch = new Map<number, number>();
  /** Per memtable: single catalog epoch of its tx rows/indexDeltas, or -1 if mixed across epochs. */
  readonly memtableCatalogEpoch = new WeakMap<Memtable, number>();
  /** Working minimum retained through publication; rollback may leave safe spare credit. */
  ftsMutationPrepared = false;
  /** Last `governor.refusedGrowths` observed by `#admitRows` (detects real upstream growth pressure). */
  seenRefusedGrowths = 0;
  /** Last staging attempt refused for memory: do not retry the exact same candidates until
   * either the candidate set changes or free memory strictly increases. */
  stageRefused: {
    readonly memtables: readonly Memtable[];
    readonly governorFree: number;
    readonly rowFree: number;
  } | null = null;
  /** Length of `undo` accounted for by `pushUndo`/`undoTo` (detects direct test mutation). */
  #trackedUndoLen = 0;
  #truncateUndos = 0;
  #deleteUndos = 0;
  #catalogUndos = 0;
  readonly #touchedMemtables = new Set<Memtable>();
  readonly #touchedDeltas = new Set<KeyDelta>();
  readonly #touchedMarks = new Set<MarkTable>();
  readonly #touchedBuilds = new Set<IndexBuild>();
  readonly #deltaUndoRange = new WeakMap<KeyDelta, { first: number; last: number }>();
  /** Latest `"rows"` (`count > 0`) or `"deletes"` undo index per tableId; `-2` means stale after pop. */
  readonly #lastFtsUndo = new Map<number, number>();
  liveImages: LiveImageCapture | null = null;

  /** Watched columns for `tableId` if live-image capture is active and within bounds, else null. */
  liveWatchedFor(tableId: number, rowCount: number): readonly number[] | null {
    const feed = this.hooks.watched;
    if (!feed?.hasWatchedTables) return null;
    return (this.liveImages ??= new LiveImageCapture()).watchedFor(
      feed,
      tableId,
      rowCount,
      this.undo,
    );
  }

  /** Appends an undo entry and updates O(1) commit/restamp/remap/preflight trackers. */
  pushUndo(entry: Undo): void {
    const index = this.undo.length;
    this.undo.push(entry);
    if (this.#trackedUndoLen === index) this.#trackedUndoLen = index + 1;
    switch (entry.kind) {
      case "rows":
        this.#touchedMemtables.add(entry.memtable);
        if (entry.count > 0) this.#lastFtsUndo.set(entry.tableId, index);
        break;
      case "delta": {
        this.#touchedDeltas.add(entry.delta);
        const range = this.#deltaUndoRange.get(entry.delta);
        if (range === undefined)
          this.#deltaUndoRange.set(entry.delta, { first: index, last: index });
        else range.last = index;
        break;
      }
      case "deletes":
        this.#deleteUndos++;
        this.#lastFtsUndo.set(entry.tableId, index);
        break;
      case "freeze":
        if (entry.created.built !== null) this.#touchedBuilds.add(entry.created.built);
        break;
      case "truncate":
        this.#truncateUndos++;
        break;
      case "catalog":
        this.#catalogUndos++;
        break;
      default:
        break;
    }
  }

  /** Records a mark table that received pending deletion marks from this transaction. */
  noteDeletedMarks(marks: MarkTable): void {
    this.#touchedMarks.add(marks);
  }

  /** Records a catalog undo entry and advances affected tables' catalog epochs in O(1). */
  recordCatalogUndo(statement: number, before: Catalog, logged: readonly LoggedChange[]): void {
    advanceTableCatalogEpochs(this.tableCatalogEpoch, logged, 1);
    this.pushUndo({ kind: "catalog", statement, before, logged });
  }

  /** Associates `memtable` with `tableId`'s current catalog epoch (or -1 if mixed), returning the prior value. */
  markMemtableEpoch(tableId: number, memtable: Memtable): number | undefined {
    const epoch = this.tableCatalogEpoch.get(tableId) ?? 0;
    const prev = this.memtableCatalogEpoch.get(memtable);
    this.memtableCatalogEpoch.set(memtable, prev === undefined || prev === epoch ? epoch : -1);
    return prev;
  }

  /** Fund the embedded notification before native row append constructs its undo. */
  reserveFtsRowUndo(): void {
    if (!this.hooks.shared.budget.allocate(FTS_ROW_UNDO_BYTES))
      throw new MemtableMemoryError(FTS_ROW_UNDO_BYTES);
    this.#ftsUndoBytes += FTS_ROW_UNDO_BYTES;
  }
  releaseFtsRowUndo(): void {
    this.#ftsUndoBytes -= FTS_ROW_UNDO_BYTES;
    this.hooks.shared.budget.free(FTS_ROW_UNDO_BYTES);
  }
  /** Prepared and protected by the engine before either commit codec is called. */
  ftsEffect: Extract<BodyEffect, { kind: "fts" }> | null = null;
  ftsSeal: FtsClaimSeal | null = null;
  #ordinal = 0;
  #open: StatementImpl | null = null;
  // Statement.end retires the command scope before commit. Keep its funding policy
  // across that boundary; commit does not execute a future background merge.
  #lastNativeCommands = false;
  #savepointMap: Map<number, number> | null = null;

  /** An idle transaction retains its actual rows, not a future step's forecast. */
  get hasWritableStatement(): boolean {
    return this.#open !== null && !this.#open.readOnly;
  }

  /** A statement of it that writes, or its commit, runs. */
  get writing(): boolean {
    return this.hasWritableStatement || this.state === "committing";
  }

  /** True when this transaction has recorded zero uncommitted writes/DDL so far. */
  get isClean(): boolean {
    return this.undo.length === 0 && this.#open === null;
  }

  get #savepoints(): Map<number, number> {
    return (this.#savepointMap ??= new Map());
  }
  /** Requested on the transaction by the engine at commit. */
  readonly hooks: EngineHooks;
  readonly sequences: SequenceAccess;
  get holderChain(): HolderChain {
    return this.hooks.shared.holderChain;
  }

  constructor(hooks: EngineHooks, baseLsn: number) {
    this.hooks = hooks;
    this.baseLsn = baseLsn;
    this.sequences = hooks.transactionSequences(this);
    this.catalog = hooks.committedCatalog();
  }

  #requireOpen(): void {
    if (this.state !== "open") throw new TransactionStateError(`The transaction is ${this.state}`);
  }

  /** What the open statement keeps (`StatementImpl.keptWhileWaiting`); undefined with none. */
  keptWhileWaiting(): StatementHoldings | undefined {
    return this.#open?.keptWhileWaiting();
  }

  /** How a wait of the open statement goes (`StatementImpl.memoryWait`); undefined with none. */
  memoryWait(): RowsWait | undefined {
    return this.#open?.memoryWait();
  }

  statement(options: StatementOptions): StatementImpl {
    this.#requireOpen();
    if (this.#open !== null)
      throw new TransactionStateError("The previous statement has not ended");
    this.#ordinal += 1;
    const statement = new StatementImpl(this, this.#ordinal, options);
    this.#open = statement;
    return statement;
  }

  /** @internal */
  ended(statement: StatementImpl): void {
    if (this.#open === statement) {
      this.#lastNativeCommands = statement.nativeCommandMode;
      this.#open = null;
      this.hooks.statementEnded?.();
    }
  }

  get nativeCommands(): boolean {
    return this.#open?.nativeCommandMode ?? this.#lastNativeCommands;
  }

  checkCurrentStatement(statement: StatementImpl): void {
    this.#requireOpen();
    if (this.#open !== statement) throw new TransactionStateError("Foreign statement");
  }

  /** Owner close fences command callbacks before synchronous native rollback. */
  closeNativeCommands(): Promise<void> {
    return this.#open?.closeNativeCommands() ?? RESOLVED;
  }

  savepoint(): Savepoint {
    this.#requireOpen();
    if (this.#open !== null) throw new TransactionStateError("A statement is open");
    this.#savepoints.set(this.#ordinal, this.undo.length);
    return { statement: this.#ordinal };
  }

  /**
   * Staging replaced a memtable's key deltas (`replaced`: old delta → new delta and, per old
   * entry, its index in the new one or −1 for an own put the staged run now holds). Undo entries
   * keep their places (savepoints and statements hold undo lengths): an own-put entry becomes
   * `staged`, any other points at the new delta.
   */
  remapDeltas(replaced: ReadonlyMap<KeyDelta, { delta: KeyDelta; entries: Int32Array }>): void {
    this.undoRewrites++;
    let minFirst = 0;
    let maxLast = this.undo.length - 1;
    if (this.#trackedUndoLen === this.undo.length) {
      minFirst = this.undo.length;
      maxLast = -1;
      for (const old of replaced.keys()) {
        const range = this.#deltaUndoRange.get(old);
        if (range === undefined) continue;
        if (range.first < minFirst) minFirst = range.first;
        if (range.last > maxLast) maxLast = range.last;
      }
      if (maxLast < minFirst) return;
      if (maxLast >= this.undo.length) maxLast = this.undo.length - 1;
    }
    for (let k = minFirst; k <= maxLast; k++) {
      const entry = need(this.undo[k]);
      if (entry.kind !== "delta") continue;
      const map = replaced.get(entry.delta);
      if (map === undefined) continue;
      const first = map.entries[entry.entry] ?? -1;
      if (first < 0 && entry.uniformOwn !== true) this.nonUniformDeltaUndos--;
      if (first < 0) {
        this.undo[k] = { kind: "staged", statement: entry.statement };
      } else {
        this.undo[k] = { ...entry, delta: map.delta, entry: first };
        this.#touchedDeltas.add(map.delta);
        const range = this.#deltaUndoRange.get(map.delta);
        if (range === undefined) this.#deltaUndoRange.set(map.delta, { first: k, last: k });
        else {
          if (k < range.first) range.first = k;
          if (k > range.last) range.last = k;
        }
      }
    }
  }

  rollbackTo(savepoint: Savepoint): void {
    this.#requireOpen();
    if (this.#open !== null) throw new TransactionStateError("A statement is open");
    const length = this.#savepoints.get(savepoint.statement);
    if (length === undefined) throw new TransactionStateError("Unknown savepoint");
    this.undoTo(length);
    this.liveImages?.afterRollbackTo(this.undo);
    for (const statement of this.#savepoints.keys())
      if (statement > savepoint.statement) this.#savepoints.delete(statement);
  }

  /** Cooperative sliced savepoint rollback so rolling back large work never stalls the event loop. */
  async rollbackToAsync(savepoint: Savepoint): Promise<void> {
    this.#requireOpen();
    if (this.#open !== null) throw new TransactionStateError("A statement is open");
    const length = this.#savepoints.get(savepoint.statement);
    if (length === undefined) throw new TransactionStateError("Unknown savepoint");
    await this.undoToAsync(length);
    if (this.state !== "open") return;
    this.liveImages?.afterRollbackTo(this.undo);
    for (const statement of this.#savepoints.keys())
      if (statement > savepoint.statement) this.#savepoints.delete(statement);
  }

  release(savepoint: Savepoint): void {
    for (const statement of [...this.#savepoints.keys()])
      if (statement >= savepoint.statement) this.#savepoints.delete(statement);
  }

  /**
   * Index of the latest `"rows"` (`count > 0`) or `"deletes"` undo entry for `tableId` at or
   * after `from`, or -1 when none exists. O(1) while all undo mutations go through
   * `pushUndo`/`undoTo`, with an exact scan fallback after a pop or direct test mutation.
   */
  lastFtsUndoIndex(tableId: number, from: number): number {
    if (this.#trackedUndoLen === this.undo.length) {
      const tracked = this.#lastFtsUndo.get(tableId);
      if (tracked === undefined) return -1;
      if (tracked >= 0) return tracked >= from ? tracked : -1;
      for (let i = this.undo.length - 1; i >= 0; i--) {
        const e = this.undo[i];
        if (
          (e?.kind === "rows" && e.tableId === tableId && e.count > 0) ||
          (e?.kind === "deletes" && e.tableId === tableId)
        ) {
          this.#lastFtsUndo.set(tableId, i);
          return i >= from ? i : -1;
        }
      }
      this.#lastFtsUndo.delete(tableId);
      return -1;
    }
    for (let i = this.undo.length - 1; i >= from; i--) {
      const e = this.undo[i];
      if (
        (e?.kind === "rows" && e.tableId === tableId && e.count > 0) ||
        (e?.kind === "deletes" && e.tableId === tableId)
      )
        return i;
    }
    return -1;
  }

  #undoPopped(entry: Undo): void {
    if (this.#trackedUndoLen === this.undo.length + 1) this.#trackedUndoLen = this.undo.length;
    if (entry.kind === "rows" || entry.kind === "deletes") {
      if (this.undo.length === 0) this.#lastFtsUndo.clear();
      else {
        const tracked = this.#lastFtsUndo.get(entry.tableId);
        if (tracked !== undefined && tracked >= this.undo.length)
          this.#lastFtsUndo.set(entry.tableId, -2);
      }
    }
    if (entry.kind === "truncate") this.#truncateUndos--;
    else if (entry.kind === "deletes") this.#deleteUndos--;
    else if (entry.kind === "catalog") this.#catalogUndos--;
    else if (entry.kind === "freeze" && entry.created.built !== null)
      this.#touchedBuilds.delete(entry.created.built);
    if (entry.kind === "delta" && entry.uniformOwn !== true) this.nonUniformDeltaUndos--;
    undoEntry(this, entry);
    if (entry.kind === "rows" && entry.ftsKeyed !== undefined) this.releaseFtsRowUndo();
  }

  /** Undoes the log back to `length` entries. */
  undoTo(length: number): void {
    if (this.undo.length > length) {
      this.undoRewrites++;
      this.stageRefused = null;
    }
    while (this.undo.length > length) {
      const entry = this.undo.pop();
      if (entry === undefined) break;
      this.#undoPopped(entry);
    }
  }

  #isOpen(): boolean {
    return this.state === "open";
  }

  /** Undoes the log back to `length` entries, yielding on the shared task clock between slices. */
  async undoToAsync(length: number): Promise<void> {
    if (this.undo.length <= length) return;
    this.undoRewrites++;
    this.stageRefused = null;
    while (this.undo.length > length) {
      if (!this.#isOpen()) return;
      const top = this.undo[this.undo.length - 1];
      if (top === undefined) break;
      if (top.kind === "delta" && top.count > 256) {
        let remaining = top.count;
        while (remaining > 0) {
          const take = Math.min(256, remaining);
          const firstPop = top.entry + remaining - 1;
          const stop = firstPop - take;
          for (let added = firstPop; added > stop; added--) top.delta.pop(added);
          remaining -= take;
          if (remaining === 0) {
            this.undo.pop();
            if (this.#trackedUndoLen === this.undo.length + 1)
              this.#trackedUndoLen = this.undo.length;
            if (top.uniformOwn !== true) this.nonUniformDeltaUndos--;
          } else if (taskClock.due(WRITE_SLICE_MS)) {
            // Keep partial progress on the undo stack across the yield so a concurrent sync
            // rollback() (close / expire) pops only the remaining entries.
            this.undo[this.undo.length - 1] = { ...top, count: remaining };
            await yieldTask();
            if (!this.#isOpen() || this.undo.length <= length) return;
            break;
          }
        }
      } else {
        const entry = this.undo.pop();
        if (entry === undefined) break;
        this.#undoPopped(entry);
      }
      if (this.undo.length > length && taskClock.due(WRITE_SLICE_MS)) {
        await yieldTask();
      }
    }
  }

  async commit(
    request: CommitRequest | null,
    holdings?: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    this.#requireOpen();
    if (this.#open !== null) throw new TransactionStateError("A statement is still open");
    this.state = "committing";
    try {
      const receipt = await this.hooks.commit(this, request, holdings);
      // The engine consumed codecs, restamping and DDL iteration before releasing the slot.
      // Drop undo objects before refunding their embedded notification slots.
      this.undo.length = 0;
      this.#trackedUndoLen = 0;
      this.#truncateUndos = 0;
      this.#deleteUndos = 0;
      this.#catalogUndos = 0;
      this.#touchedMemtables.clear();
      this.#touchedDeltas.clear();
      this.#touchedMarks.clear();
      this.#touchedBuilds.clear();
      this.nonUniformDeltaUndos = 0;
      this.stageRefused = null;
      this.hooks.shared.budget.free(this.#ftsUndoBytes);
      this.#ftsUndoBytes = 0;
      this.state = "committed";
      return receipt;
    } catch (error) {
      this.state = "failed";
      throw error;
    }
  }

  rollback(): void {
    if (this.state !== "open") return;
    this.#open?.rollback();
    this.undoTo(0);
    this.state = "rolledBack";
    this.hooks.release(this);
  }

  /** Cooperative sliced transaction rollback; safe alongside a concurrent sync `rollback()`. */
  async rollbackAsync(): Promise<void> {
    if (!this.#isOpen()) return;
    if (this.#open !== null) await this.#open.rollbackAsync();
    if (!this.#isOpen()) return;
    await this.undoToAsync(0);
    if (!this.#isOpen()) return;
    this.state = "rolledBack";
    this.hooks.release(this);
  }

  /**
   * The log body's effects. Inserted columns are views into `scratch` (reused across commits):
   * valid until the body is encoded.
   */
  effects(
    scratch: ByteWriter,
    staged: (tableId: number) => PublishedRows | null = () => null,
    allocator?: BufferAllocator,
  ): BodyEffect[] {
    scratch.reset();
    const effects: BodyEffect[] = [];
    // Column byte ranges in `scratch` as (effect's column list, start, end) triples: views are
    // made once every column is encoded (the scratch buffer may grow and move until then).
    const columnLists: Uint8Array[][] = [];
    const spans: number[] = [];
    // Row changes accumulate between catalog changes and are emitted before each one, so the body
    // lists effects in the order the transaction made them (format/replay.ts "ordered effects").
    // Usually one memtable: a short list beats a map.
    const inserts: Array<{ memtable: Memtable; from: number; to: number }> = [];
    // A staged table's rows are one `publishedRows` effect, at its first staged memtable.
    const published = new Set<number>();
    let deletes: Map<number, Array<{ rowId: number; record: DeletedRows; row: number }>> | null =
      null;
    const emitRows = () => {
      for (const range of inserts) {
        const memtable = range.memtable;
        if (memtable.staged !== null) {
          if (published.has(memtable.tableId) || memtable.rowCount === 0) continue;
          published.add(memtable.tableId);
          const names = need(staged(memtable.tableId));
          effects.push({
            kind: "publishedRows",
            tableId: memtable.tableId,
            schemaVersion: memtable.schemaVersion,
            transaction: names.transaction,
            rootSequence: names.rootSequence,
            indexIds: names.indexIds,
          });
          continue;
        }
        for (let from = range.from; from < range.to;) {
          const chunk = Math.floor(from / MEMORY_CHUNK_ROWS);
          const slot = from % MEMORY_CHUNK_ROWS;
          const end = Math.min(range.to, (chunk + 1) * MEMORY_CHUNK_ROWS);
          const count = end - from;
          const columns: Uint8Array[] = [];
          const list = columnLists.length;
          columnLists.push(columns);
          for (const stored of memtable.chunks) {
            const chunkData = stored[chunk];
            if (chunkData === undefined)
              throw new RangeError("A pending memtable chunk is missing");
            const start = scratch.length;
            encodeColumn(chunkData.view(), slot, count, scratch);
            spans.push(list, start, scratch.length);
          }
          effects.push({
            kind: "rows",
            tableId: memtable.tableId,
            schemaVersion: memtable.schemaVersion,
            inserts: {
              firstRowId: memtable.firstRowId + from,
              rowCount: count,
              columns,
              columnIds: memtable.columns.map((column) => column.id),
            },
            deletes: null,
          });
          from = end;
        }
      }
      if (deletes !== null)
        for (const [tableId, list] of deletes) {
          const { schemaVersion, indexIds } = need(list[0]).record;
          list.sort((x, y) => x.rowId - y.rowId);
          const rowIds =
            allocator === undefined
              ? Float64Array.from(list, (item) => item.rowId)
              : new Float64Array(allocator.create(list.length * 8).buffer);
          if (allocator !== undefined)
            for (let k = 0; k < list.length; k++) rowIds[k] = need(list[k]).rowId;
          effects.push({
            kind: "rows",
            tableId,
            schemaVersion,
            inserts: null,
            deletes: {
              rowIds,
              indexIds,
              keys: list.map(({ record, row }) => record.keys.map((index) => index.key(row))),
            },
          });
        }
      inserts.length = 0;
      deletes?.clear();
    };
    const dropped = this.discardedByTruncate();
    for (const [at, entry] of this.undo.entries()) {
      switch (entry.kind) {
        case "rows": {
          if (dropped(at)) break;
          const range = inserts.find((candidate) => candidate.memtable === entry.memtable);
          if (range === undefined)
            inserts.push({
              memtable: entry.memtable,
              from: entry.before,
              to: entry.before + entry.count,
            });
          else range.to = entry.before + entry.count;
          break;
        }
        case "deletes": {
          if (dropped(at)) break;
          deletes ??= new Map();
          let list = deletes.get(entry.tableId);
          if (list === undefined) {
            list = [];
            deletes.set(entry.tableId, list);
          }
          for (let row = 0; row < entry.rowIds.length; row++)
            list.push({ rowId: entry.rowIds[row] ?? 0, record: entry, row });
          break;
        }
        case "catalog":
          emitRows();
          for (const change of entry.logged) effects.push(catalogEffect(change, allocator));
          break;
        default:
          break;
      }
    }
    emitRows();
    // Column bytes are final now: point the effects at views of the scratch buffer.
    for (let k = 0; k < spans.length; k += 3)
      need(columnLists[spans[k] ?? 0]).push(scratch.bytes.subarray(spans[k + 1], spans[k + 2]));
    for (const mutation of ftsMutationScan(this)) if (mutation !== null) effects.push(mutation);
    for (const reset of this.hooks.txSequenceResets()) {
      effects.push({
        kind: "sequence",
        sequenceId: reset.sequenceId,
        reservedThrough: reset.reservedThrough,
      });
    }
    // FTS effect must remain strictly last so `#sealFtsClaim` patches `invalidated` at the final byte.
    if (this.ftsEffect) effects.push(this.ftsEffect);
    return effects;
  }

  /**
   * Which undo entries a later TRUNCATE of their table in this transaction discarded: its earlier
   * rows and deletes went with the storage the truncate replaced, so no commit body carries them
   * (replay starts the table empty). Both body encoders (this file's small one and
   * stream-body.ts) and their sizing and delete-order passes use this one rule.
   */
  discardedByTruncate(): (at: number) => boolean {
    if (this.#trackedUndoLen === this.undo.length && this.#truncateUndos === 0)
      return NEVER_DISCARDED;
    let lastTruncate: Map<number, number> | null = null;
    for (let at = 0; at < this.undo.length; at++) {
      const entry = need(this.undo[at]);
      if (entry.kind === "truncate") (lastTruncate ??= new Map()).set(entry.tableId, at);
    }
    if (lastTruncate === null) return NEVER_DISCARDED;
    const last = lastTruncate;
    return (at) => {
      const entry = this.undo[at];
      if (entry === undefined) return false;
      if (entry.kind !== "rows" && entry.kind !== "deletes") return false;
      return (last.get(entry.tableId) ?? -1) > at;
    };
  }

  /** Sliced version of `discardedByTruncate()` for streaming commit plans (`prepareStreamPlan`). */
  async discardedByTruncateAsync(
    check: () => void = () => undefined,
  ): Promise<(at: number) => boolean> {
    if (this.#trackedUndoLen === this.undo.length && this.#truncateUndos === 0)
      return NEVER_DISCARDED;
    let lastTruncate: Map<number, number> | null = null;
    for (let at = 0; at < this.undo.length; at++) {
      if ((at & 511) === 0) {
        check();
        if (taskClock.due()) {
          await yieldTask();
          check();
        }
      }
      const entry = need(this.undo[at]);
      if (entry.kind === "truncate") (lastTruncate ??= new Map()).set(entry.tableId, at);
    }
    if (lastTruncate === null) return NEVER_DISCARDED;
    const last = lastTruncate;
    return (at) => {
      const entry = this.undo[at];
      if (entry === undefined) return false;
      if (entry.kind !== "rows" && entry.kind !== "deletes") return false;
      return (last.get(entry.tableId) ?? -1) > at;
    };
  }

  /** Conservative temporary object/array bound; large workspaces use the streaming codec. */
  commitWorkspaceBytes(): number {
    let bytes = 512;
    for (const entry of this.undo) {
      bytes += 64;
      if (entry.kind === "rows") {
        const chunks = Math.ceil(
          ((entry.before % MEMORY_CHUNK_ROWS) + entry.count) / MEMORY_CHUNK_ROWS,
        );
        bytes += chunks * (192 + entry.memtable.chunks.length * 192);
      } else if (entry.kind === "deletes")
        bytes += entry.rowIds.length * (160 + 64 * entry.keys.length);
      else if (entry.kind === "catalog") bytes += 192 * entry.logged.length;
      if (bytes > SMALL_COMMIT_BYTES) break;
    }
    return bytes;
  }

  /** Large metadata must be counted before the fast codec allocates definitions or row IDs. */
  needsCommitPreflight(): boolean {
    if (
      this.#trackedUndoLen === this.undo.length &&
      this.#deleteUndos === 0 &&
      this.#catalogUndos === 0
    )
      return false;
    let bytes = 0;
    for (const entry of this.undo) {
      if (entry.kind === "deletes") bytes += 8 * entry.rowIds.length + entry.keyBytes;
      else if (entry.kind === "catalog") {
        for (const change of entry.logged) bytes += jsonBound(change, SMALL_COMMIT_BYTES - bytes);
      }
      if (bytes > SMALL_COMMIT_BYTES) return true;
    }
    return false;
  }

  *loggedChanges(): Generator<LoggedChange> {
    if (this.#trackedUndoLen === this.undo.length && this.#catalogUndos === 0) return;
    for (const entry of this.undo) if (entry.kind === "catalog") yield* entry.logged;
  }

  /**
   * Restamps every pending change with `lsn` (after the frame is appended). Walks only the
   * bounded set of touched structures (memtables, key deltas, mark tables, index builds) instead
   * of scanning `tx.undo`, staying atomic and sub-millisecond even at 400k rows.
   */
  restamp(lsn: number): void {
    if (this.#trackedUndoLen === this.undo.length) {
      for (const memtable of this.#touchedMemtables) memtable.restamp(PENDING_BASE, lsn);
      for (const delta of this.#touchedDeltas) delta.restampPending(lsn);
      // A small commit's own rows first: then nothing is pending, and no table is walked.
      if (this.#deleteUndos > 0 && this.undo.length <= SMALL_COMMIT_UNDOS)
        for (const entry of this.undo) if (entry.kind === "deletes") restampRows(entry, lsn);
      for (const marks of this.#touchedMarks) marks.restampAllPending(lsn);
      for (const built of this.#touchedBuilds) built.seq = lsn;
      return;
    }
    // Fallback when a test mutated `tx.undo` directly.
    let last: Memtable | null = null;
    for (const entry of this.undo) {
      switch (entry.kind) {
        case "rows":
          if (entry.memtable !== last) entry.memtable.restamp(PENDING_BASE, lsn);
          last = entry.memtable;
          break;
        case "delta":
          entry.delta.restampRange(entry.entry, entry.entry + entry.count, lsn);
          break;
        case "deletes":
          restampRows(entry, lsn);
          break;
        case "freeze":
          if (entry.created.built !== null) entry.created.built.seq = lsn;
          break;
        default:
          break;
      }
    }
  }
}

/** Conservative JSON bound without an encoded allocation; exact counting is only on this lane. */
export function jsonBound(value: unknown, limit: number): number {
  if (typeof value === "string") return 2 + value.length * 6;
  if (typeof value === "bigint") return 20 + value.toString().length;
  if (value instanceof Uint8Array) return 16 + value.length * 4;
  if (typeof value !== "object" || value === null) return 32;
  let bytes = 2;
  for (const key in value) {
    if (!Object.hasOwn(value, key)) continue;
    bytes += key.length * 6 + 4 + jsonBound((value as Record<string, unknown>)[key], limit - bytes);
    if (bytes > limit) break;
  }
  return bytes;
}

function catalogEffect(change: LoggedChange, allocator?: BufferAllocator): BodyEffect {
  if (change.op === "alterTable")
    return {
      kind: "alterTable",
      tableId: change.table.id,
      schemaVersion: change.table.schemaVersion,
      definition: encodeLogged(change, allocator),
    };
  if (change.op === "createTable")
    return {
      kind: "createTable",
      tableId: change.table.id,
      definition: encodeLogged(change, allocator),
    };
  if (change.op === "dropTable")
    return {
      kind: "dropTable",
      tableId: change.tableId,
      definition: encodeLogged(change, allocator),
    };
  return { kind: "catalog", definition: encodeLogged(change, allocator) };
}

function touchedTableId(change: LoggedChange): number | null {
  switch (change.op) {
    case "createTable":
    case "alterTable":
      return change.table.id;
    case "dropTable":
    case "truncateTable":
    case "dropIndex":
    case "invalidateIndex":
      return change.tableId;
    case "createIndex":
      return change.index.tableId;
    default:
      return null;
  }
}

function advanceTableCatalogEpochs(
  epochs: Map<number, number>,
  logged: readonly LoggedChange[],
  delta: 1 | -1,
): void {
  if (logged.length === 1) {
    const id = touchedTableId(need(logged[0]));
    if (id === null) return;
    const next = (epochs.get(id) ?? 0) + delta;
    if (next <= 0) epochs.delete(id);
    else epochs.set(id, next);
    return;
  }
  const seen = new Set<number>();
  for (const change of logged) {
    const id = touchedTableId(change);
    if (id === null || seen.has(id)) continue;
    seen.add(id);
    const next = (epochs.get(id) ?? 0) + delta;
    if (next <= 0) epochs.delete(id);
    else epochs.set(id, next);
  }
}

function undoEntry(tx: TransactionImpl, entry: Undo): void {
  switch (entry.kind) {
    case "rows":
      entry.memtable.truncate(entry.before, pendingSeq(entry.statement));
      if (entry.prevMemtableEpoch === undefined) tx.memtableCatalogEpoch.delete(entry.memtable);
      else tx.memtableCatalogEpoch.set(entry.memtable, entry.prevMemtableEpoch);
      break;
    case "delta":
      for (let added = entry.entry + entry.count - 1; added >= entry.entry; added--)
        entry.delta.pop(added);
      break;
    case "deletes":
      unmarkRows(entry);
      break;
    case "freeze":
      tx.hooks.undoFreeze(entry.tableId, entry.created, entry.frozen);
      break;
    case "catalog":
      for (const change of entry.logged)
        if (change.op === "createTable") tx.hooks.createTableState(null, change.table.id);
      advanceTableCatalogEpochs(tx.tableCatalogEpoch, entry.logged, -1);
      tx.catalog = entry.before;
      break;
    case "indexDelta":
      entry.memtable.removeDelta(entry.indexId);
      if (entry.prevMemtableEpoch === undefined) tx.memtableCatalogEpoch.delete(entry.memtable);
      else tx.memtableCatalogEpoch.set(entry.memtable, entry.prevMemtableEpoch);
      break;
    case "staged":
      break;
    case "truncate":
      tx.hooks.restoreTableState(entry.tableId, entry.replaced);
      break;
    case "sequenceReset":
      tx.hooks.undoSequenceReset(entry.sequenceId, entry.previous);
      break;
    case "rekeys":
      entry.feed?.release(entry.rekeys.bytes);
      break;
    case "liveImages":
      tx.liveImages?.onUndo(entry.liveImages, entry.feed);
      break;
  }
}

const RESOLVED: Promise<void> = Promise.resolve();
const NEVER_DISCARDED = (): boolean => false;
const NO_ROWS: ReadonlyMap<number, Vector> = new Map();

/** A table's indexes that foreign keys name: enforced ones, and those that only follow. */
interface ReferencedIndexes {
  readonly enforced: Set<number>;
  readonly followed: Set<number>;
}
const NOT_REFERENCED: ReferencedIndexes = { enforced: new Set(), followed: new Set() };
/** Per catalog (immutable), by table id. */
const referencedOf = new WeakMap<Catalog, Map<number, ReferencedIndexes>>();

function referencedIndexes(catalog: Catalog, tableId: number): ReferencedIndexes {
  let tables = referencedOf.get(catalog);
  if (tables === undefined) {
    tables = new Map<number, ReferencedIndexes>();
    for (const table of catalog.tables)
      for (const fk of table.foreignKeys) {
        let indexes = tables.get(fk.parentTableId);
        if (indexes === undefined)
          tables.set(fk.parentTableId, (indexes = { enforced: new Set(), followed: new Set() }));
        (fk.enforced ? indexes.enforced : indexes.followed).add(fk.parentIndexId);
      }
    referencedOf.set(catalog, tables);
  }
  return tables.get(tableId) ?? NOT_REFERENCED;
}

/** An index definition read as non-unique (constraint checks count every live row). */
const nonUniqueOf = new WeakMap<IndexDef, IndexDef>();

function nonUnique(def: IndexDef): IndexDef {
  let read = nonUniqueOf.get(def);
  if (read === undefined) {
    read = { ...def, unique: false };
    nonUniqueOf.set(def, read);
  }
  return read;
}

// ── Statements ─────────────────────────────────────────────────────────────────────────────────

interface Suspect {
  readonly tableId: number;
  readonly indexId: number;
  readonly key: Uint8Array;
}

/** How many checks of each kind waited at some moment of a statement. */
export interface Unchecked {
  readonly suspects: number;
  readonly children: number;
  readonly parents: number;
}

interface FkCheck {
  readonly childTableId: number;
  /** The child row version the check is for: skipped if the statement deleted it since. */
  readonly rowId: number;
  /** Its row's turn among the rows checked with it: the row's id before the write, if it had one. */
  place: number;
  readonly fkId: number;
  readonly parentTableId: number;
  readonly parentIndexId: number;
  readonly key: Uint8Array;
}

interface ParentCheck {
  readonly parentTableId: number;
  readonly indexId: number;
  /** The key that left the parent (deleted, or changed by an UPDATE). */
  readonly key: Uint8Array;
  /** Its row's turn among the rows checked with it: the row's id. */
  place: number;
  /**
   * For a rekey (an UPDATE that changed the key): the new row, whose key columns the children's
   * references follow. Null for a delete.
   */
  readonly next: {
    readonly vectors: readonly Vector[];
    readonly row: number;
    /** Whether the UPDATE assigned a column, to this row and the others written with it. */
    readonly assigns: (columnId: number) => boolean;
  } | null;
}

/** Written rows whose foreign keys wait for their turn (`StatementImpl.turn`). */
export interface References {
  parents: ParentCheck[];
  children: FkCheck[];
  /** Both are in the order of their places. */
  readonly sorted: boolean;
}

/** A write's refusal of a row by a rule; anything else (memory, cancellation) is not one. */
function refused(error: unknown): Error {
  if (error instanceof ConstraintError) return error;
  throw error;
}

/** A child foreign key of a parent key's index, with the index its children are found by. */
interface ChildKey {
  readonly child: TableDef;
  readonly fk: ForeignKeyDef;
  readonly support: IndexDef;
}

const childKey = ({ child, fk }: Pick<ChildKey, "child" | "fk">): ChildKey => ({
  child,
  fk,
  support: need(child.indexes.find((index) => index.id === fk.supportIndexId)),
});

/**
 * What a scan of the children looks for: a first column with a value of one of the changed keys.
 * Null where that is not read from the keys, or a value is too long to be compared as stored.
 */
function soughtRows(
  parent: TableDef,
  { columnIds }: IndexDef,
  checks: readonly ParentCheck[],
  pause: () => MaybePromise<void>,
): SoughtRows | null {
  const indexId = need(checks[0]).indexId;
  const first = need(parent.indexes.find(({ id }) => id === indexId)).columnIds[0];
  const { type } = need(parent.columns.find(({ id }) => id === first));
  const values: Array<boolean | bigint | Uint8Array> = [];
  for (const { key } of checks) {
    const value = firstKeyValue(key, type);
    if (value === null || (value instanceof Uint8Array && value.length > LARGE_VALUE_BYTES))
      return null;
    values.push(value);
  }
  return { columnId: need(columnIds[0]), predicate: { op: "in", values }, pause };
}

/** Whether the action of a key writes a NULL where the column takes none (23502). */
const leavesNull = ({ child, fk }: ChildKey): boolean =>
  fk.onDelete === "setNull" &&
  child.columns.some(({ id, nullable }) => !nullable && fk.columnIds.includes(id));

/** Maximum child row ids buffered across all keys in one `#inOrder` chunk (charged to budget). */
const IN_ORDER_CHUNK_CHILDREN = MEMORY_CHUNK_ROWS;
/** The most rows one step of `#updated` takes where one row is refused: such a step is done again. */
const REPLAY_ROWS = 4096;
/** Lookups (in `#deleted`, with the children they find) between two `pauseIfDue` polls. */
const PAUSE_CHECK_STRIDE = 128;

/** Sorts `rowIds` ascending only when out of order, for contiguous segment reads and deletes. */
function sortAscendingIfNeeded(rowIds: number[]): number[] {
  for (let k = 1; k < rowIds.length; k++) {
    if ((rowIds[k - 1] ?? 0) > (rowIds[k] ?? 0)) {
      rowIds.sort((a, b) => a - b);
      break;
    }
  }
  return rowIds;
}

/** The turn of a child row that an action wrote: its parent row's, and the key's place there. */
interface RowTurn {
  readonly tableId: number;
  readonly rowId: number;
  readonly place: number;
  readonly key: number;
}

/** Rows in their order, and of one row its foreign keys in the order they were made. */
const byRowAndKey = (a: FkCheck, b: FkCheck): number => a.place - b.place || a.fkId - b.fkId;
const byRow = (a: ParentCheck, b: ParentCheck): number => a.place - b.place;

async function sortReferences(
  { parents, children }: Pick<References, "parents" | "children">,
  options: { readonly signal: AbortSignal } | undefined,
): Promise<void> {
  const sort = async <T>(checks: T[], compare: (a: T, b: T) => number): Promise<void> => {
    if (checks.every((check, k) => k === 0 || compare(need(checks[k - 1]), check) <= 0)) return;
    await sortInSlices(checks, compare, options);
  };
  await sort(parents, byRow);
  await sort(children, byRowAndKey);
}

/** What the writes of many rows' actions queued, as if each row's had been written in its turn. */
async function inTurns(
  written: readonly References[],
  turns: RowTurn[],
  options: { readonly signal: AbortSignal } | undefined,
): Promise<References> {
  await sortInSlices(
    turns,
    (a, b) => a.place - b.place || a.key - b.key || a.rowId - b.rowId,
    options,
  );
  const places = new Map<number, Map<number, number>>();
  for (const [place, { tableId, rowId }] of turns.entries()) {
    let ofTable = places.get(tableId);
    if (ofTable === undefined) places.set(tableId, (ofTable = new Map<number, number>()));
    ofTable.set(rowId, place);
  }
  const parents = written.flatMap((one) => one.parents);
  const children = written.flatMap((one) => one.children);
  for (const check of parents)
    check.place = need(places.get(check.parentTableId)?.get(check.place));
  for (const check of children)
    check.place = need(places.get(check.childTableId)?.get(check.place));
  await sortReferences({ parents, children }, options);
  return { parents, children, sorted: true };
}

/** The last row of the table that `view` shows; -1 for none. */
function lastRowId(view: SnapshotImpl, tableId: number): number {
  const { groups, memtables } = view.internalTable(tableId).tableView;
  let last = groups.count === 0 ? -1 : groups.get(groups.count - 1).lastRowId;
  for (const memtable of memtables) {
    const count = memtable.visibleRows(view.bound);
    if (count > 0) last = Math.max(last, memtable.firstRowId + count - 1);
  }
  return last;
}

/** Finds the check of `indexId` inside one parent row's slice `left[from … to)`. */
function findRowCheck(
  left: readonly ParentCheck[],
  from: number,
  to: number,
  indexId: number,
): ParentCheck | undefined {
  for (let k = from; k < to; k++) {
    const check = left[k];
    if (check?.indexId === indexId) return check;
  }
  return undefined;
}

/** Precomputed metadata for one child foreign key in `#inOrder`. */
interface OrderedKey extends ChildKey {
  readonly covering: boolean;
  readonly invalid: boolean;
  readonly asks: boolean;
  readonly leavesNull: boolean;
  readonly canBatchSetNull: boolean;
  readonly parentIndexUnique: boolean;
  readonly childHasRefs: boolean;
  readonly isSelfRef: boolean;
}

/** One row of a vector: a value an action writes. */
interface Cell {
  readonly vector: Vector;
  readonly row: number;
}

/**
 * Explicit actions run for all parent rows together (access/modify.ts `ReferentialActions`) met a
 * case whose end depends on the order of the rows, or a row that breaks a rule. The statement is
 * run again row by row, which says what happens.
 */
export class ActionsTogetherError extends Error {
  /** `isRefused`: row by row the statement is most likely refused too. */
  constructor(
    reason: string,
    readonly isRefused = false,
  ) {
    super(`Foreign-key actions run row by row: ${reason}`);
    this.name = "ActionsTogetherError";
  }
}

/**
 * A statement constraint check's own read refused memory (`#verify`'s lookups; `#deleted`'s and
 * `#follow`'s reads of a parent's key and its children's index): the typed refusal (53200), before
 * the statement's effect is kept. Only the check's reads: a cascade's or SET NULL's child write
 * keeps its own answer.
 */
function checkRefusal(error: unknown, available: number): never {
  if (isBudgetRefusal(error))
    throw new MemoryAdmissionError(
      "statement constraint check",
      error.bytes,
      // What the governor had free at the refusal (`EngineHooks.governorFree`), measured, not a
      // constant.
      available,
      // Not a batch too large, and not a claim about who holds the memory: the check cannot know,
      // and there may be no other session.
      "was refused memory for its read: retry once memory is free",
    );
  throw error;
}

/** Fallback 53200 refusal when a write-path row read runs on hooks without `readWithBudget`. */
function rowReadRefusal(error: unknown, available: number): never {
  if (isBudgetRefusal(error))
    throw new MemoryAdmissionError(
      "write path row read",
      Math.max(1, error.bytes),
      available,
      "was refused memory for its read: retry once memory is free",
    );
  throw error;
}

/**
 * Ends a statement that goes row by row for want of memory: past `rows` changes it is refused with
 * `refusal`, what stopped it from running in batches.
 */
export interface RowLimit {
  readonly rows: number;
  readonly refusal: Error;
}

export class StatementImpl implements Statement {
  readonly #checkRefusal = (error: unknown): never =>
    checkRefusal(error, this.tx.hooks.governorFree?.() ?? 0);
  readonly #rowReadRefusal = (error: unknown): never =>
    rowReadRefusal(error, this.tx.hooks.governorFree?.() ?? 0);
  /** Tables this statement truncated: checked against foreign keys when it ends. */
  #truncated: Set<number> | null = null;
  readonly ordinal: number;
  readonly seq: number;
  readonly tx: TransactionImpl;
  readonly #rules: (tableId: number) => TableRules;
  #signal: AbortSignal | undefined;
  waitHoldings: (() => StatementHoldings) | null = null;
  waitSignal: AbortSignal | null = null;
  /** Rows it inserted and deleted (an update does both), its triggers' and actions' too. */
  changedRows = 0;
  /** The most rows of a step: fewer once a step was refused memory (`#readStep`). */
  stepRows = MEMORY_CHUNK_ROWS;
  /** How many rows it may change before it ends with this refusal (`noteChanged`). */
  rowLimit: RowLimit | null = null;
  /**
   * What refused the same statement, which fires no triggers, when its foreign-key actions ran for all
   * rows together: this run finds the rule to name, and ends with this error where it finds none.
   */
  refusal: Error | null = null;
  /** The accounts of the native root that runs this statement (owner/native-command.ts). */
  rootGrants: (() => ReadonlyArray<import("../memory/governor.js").Grant>) | null = null;
  readonly #start: number;
  #state: "open" | "failed" | "ended" = "open";
  #writers: Map<string, TableWriterImpl> | null = null;
  #plain: TableWriterImpl | null = null;
  #commandMode = false;
  #commands: NativePrimaryAdapter | null = null;
  /** Row ids this statement updated or deleted, per table (row-affected-twice). */
  #touchedMap: Map<number, Set<number>> | null = null;
  readonly targets: StatementOptions["targets"];
  readonly readOnly: boolean;
  /** Row triggers run in batches (access/modify.ts `TableRowTriggers`). */
  readonly triggers: StatementOptions["triggers"];
  readonly #skipsTriggers: boolean;
  /** Foreign-key actions that name a mode; null where they are the owner's to run. */
  readonly actions: ReferentialActions | null;

  noteChanged(rows: number, tableId: number): void {
    if (tableId === KEY_FORWARDS_TABLE_ID) return;
    this.changedRows += rows;
    if (this.rowLimit !== null && this.changedRows > this.rowLimit.rows)
      throw this.rowLimit.refusal;
  }

  get firesTriggers(): boolean {
    // (With `refusal` there are none to fire.)
    return this.triggers !== undefined || this.refusal !== null || this.#skipsTriggers;
  }

  get runsReferentialActions(): boolean {
    return this.actions !== null;
  }

  /** Between two writes: runs the triggers of the rows so far once there are enough of them. */
  fireTriggers(): MaybePromise<void> {
    return this.triggers?.due === true ? this.triggers.run() : undefined;
  }

  get touched(): Map<number, Set<number>> {
    return (this.#touchedMap ??= new Map());
  }
  /** Every statement of a write transaction holds the writer turn (its transaction took it at
   * begin), and with it the write owner's holdings, a read-only one too. */
  writerHoldings(): LentHoldings | null {
    return this.tx.hooks.writerHoldings?.() ?? null;
  }

  triggerGrants(): ReadonlyArray<import("../memory/governor.js").Grant> {
    return this.triggers?.grants ?? [];
  }

  singleRowWriteFloor(tableId: number, columnPayloads: readonly number[]): number | null {
    const def = this.catalog.table(tableId);
    if (def?.columns.length !== columnPayloads.length) return null;
    const hooks = this.tx.hooks;
    const { indexById } = tableDefMeta(def);
    // A row of these widths, without its bytes: a step's charge reads only the offsets.
    const row = def.columns.map((column, c) => {
      const vector = allocateFlat(column.type, 1);
      if (vector.data.layout === "varlen") vector.data.offsets[1] = columnPayloads[c] ?? 0;
      return vector;
    });
    const step: StepTable = {
      def,
      invalid: (indexId) => this.catalog.index(indexId)?.invalid === true,
      live: () => hooks.state().tables.get(def.id)?.memtables.at(-1),
      memtableRows: hooks.memtableRows,
      key: (input, columnId) => need(input[need(indexById.get(columnId))]),
    };
    const oneRow: RowPlan = { rows: null, from: 0, count: 1 };
    const meta = stepCharges.rowMetadata(step, row, oneRow);
    const withLive = stepCharges.stepCharge(step, row, oneRow);
    const fresh =
      step.live() === undefined
        ? withLive
        : stepCharges.stepCharge({ ...step, live: () => undefined }, row, oneRow);
    return (
      meta +
      Math.min(withLive, fresh) +
      2 * pinBytes("current state") +
      (hooks.nonRowRetainedBytes?.() ?? 0)
    );
  }

  /**
   * What this statement keeps held while one of its holder waits is pending (a range cursor's
   * growth through its view, an identity migration's scan, a native root's step): the executing
   * query's holdings when one runs it (`waitHoldings`), with the writer's lent holdings, which
   * every statement of a write transaction keeps; else the writer's alone, beside what the
   * statement's view keeps from release.
   */
  waitingHoldings(): StatementHoldings {
    const writer = this.writerHoldings();
    const query = this.waitHoldings?.();
    const lent = query?.lent ?? writer ?? undefined;
    // The query names the triggers' too, once it has what it runs with.
    const grants = [...new Set([...(query?.grants ?? []), ...this.triggerGrants()])];
    // Every live view of the statement keeps its pin while it waits: its view, its `current()`
    // view (and one it replaced that a cursor still holds), its `readOwn()` prefix pins, and the
    // executing query's, each held object once (only the statement view counted).
    // By identity only (`StatementHoldings`): a figure could not say two keep one hold.
    const space = this.tx.hooks.shared.pins;
    const pins = () => this.#joined(space, [query?.pins?.(), ...this.#viewPins()]);
    return { grants, ...(lent === undefined ? {} : { lent }), pins };
  }

  /**
   * The join of `sources`, the same object while they are the same sets (each memoized by its
   * view or query): a waiting member keeps its identity from drain to drain, so the knot ledger
   * reuses its part (a new set on every call re-read every transaction member).
   * Its content is its sources', so an equal list joins to an equal set.
   */
  #joined(space: ViewPinSpace, sources: ReadonlyArray<PinSet | undefined>): PinSet {
    const sets = sources.filter((set): set is PinSet => set !== undefined);
    const last = this.#lastJoin;
    if (
      last !== null &&
      last.space === space &&
      last.sources.length === sets.length &&
      last.sources.every((set, i) => set === sets[i])
    )
      return last.set;
    const set = space.join(sets);
    this.#lastJoin = { space, sources: sets, set };
    return set;
  }
  #lastJoin: {
    readonly space: ViewPinSpace;
    readonly sources: readonly PinSet[];
    readonly set: PinSet;
  } | null = null;

  /** Every view this statement made whose pin is not released yet. */
  #views: SnapshotImpl[] = [];
  #track(view: SnapshotImpl): SnapshotImpl {
    this.#views = this.#views.filter((kept) => !kept.pinReleased);
    this.#views.push(view);
    return view;
  }
  *#viewPins(): Iterable<PinSet> {
    for (const view of this.#views) if (!view.pinReleased) yield view.pinSet();
  }

  #combinedSigA: AbortSignal | undefined;
  #combinedSigB: AbortSignal | null | undefined;
  #combinedSigOut: AbortSignal | undefined;

  #combinedSignal(): AbortSignal | undefined {
    const a = this.#signal;
    const b = this.waitSignal;
    if (a === undefined) return b ?? undefined;
    if (b === null) return a;
    if (a === this.#combinedSigA && b === this.#combinedSigB) return this.#combinedSigOut;
    // One composite per pair of the statement's signals, not one per write step, for every
    // pair (next/signals.ts `sharedSignal`; it cached only the last pair, so alternating
    // executors composed again on every switch).
    const combined = sharedSignal([a, b]);
    this.#combinedSigA = a;
    this.#combinedSigB = b;
    this.#combinedSigOut = combined;
    return combined;
  }

  /** Everything it keeps while the writer waits for growth on its behalf (`waitingHoldings`), its
   * native root's accounts included: none of it is running work (`MemoryGovernor.watchQuiet`). */
  keptWhileWaiting(): StatementHoldings {
    const holdings = this.waitingHoldings();
    return this.rootGrants === null
      ? holdings
      : { ...holdings, grants: [...holdings.grants, ...this.rootGrants()] };
  }

  /** How a write step of this statement may wait for memory (`EngineHooks.admit`): what an
   * executing query keeps held meanwhile, and the statement's cancellation. */
  memoryWait(): RowsWait | undefined {
    // The statement's holdings, its every live view's pins with the query's (the
    // query's alone left out a prefix view opened before it).
    const holdings = this.waitHoldings === null ? undefined : () => this.waitingHoldings();
    const signal = this.#combinedSignal();
    if (holdings === undefined && signal === undefined) return undefined;
    return {
      ...(holdings === undefined ? {} : { holdings }),
      ...(signal === undefined ? {} : { signal }),
    };
  }

  /**
   * Runs a write-path row read (`readRows` / `segment.deletions`) under the engine's bounded
   * retry/admission helper (`EngineHooks.readWithBudget`), carrying the statement's full
   * `waitingHoldings()` (always including `writerHoldings()` and live view pins) and cancellation
   * signal so transient concurrent read pressure waits cleanly in the session tier and genuine
   * cap exhaustion surfaces typed `MemoryAdmissionError` (53200).
   */
  readWithBudget<T>(
    read: (checkKnown?: () => void) => MaybePromise<T>,
    knownBytes?: () => number,
  ): MaybePromise<T> {
    const signal = this.#combinedSignal();
    const attempt = (checkKnown?: () => void): MaybePromise<T> => {
      this.#checkOpen();
      signal?.throwIfAborted();
      return read(checkKnown);
    };
    const hooks = this.tx.hooks;
    if (hooks.readWithBudget !== undefined) {
      const wait: RowsWait = {
        holdings: () => this.waitingHoldings(),
        ...(signal === undefined ? {} : { signal }),
      };
      return hooks.readWithBudget(attempt, wait, knownBytes);
    }
    try {
      const result = attempt();
      return result instanceof Promise ? result.catch(this.#rowReadRefusal) : result;
    } catch (error) {
      return this.#rowReadRefusal(error);
    }
  }

  readonly #withRoom = <T>(read: () => MaybePromise<T>): MaybePromise<T> =>
    this.readWithBudget(read);

  /** The index `def` of `table`: a lookup that is refused memory waits for room. */
  keyIndex(def: IndexDef, table: TableSnapshotImpl): ViewIndex {
    return new ViewIndex(def, table, this.#withRoom);
  }

  /**
   * Reads stored rows `rowIds` of `table` for UPDATE, DELETE, or index backfill. When `unchanged`
   * is provided (UPDATE), those columns keep their old values in the staged new rows, so UPDATE
   * holds both the read output and the new memtable copy simultaneously (`KnownReadBytes.totalFor`).
   */
  readRows(
    table: TableSnapshotImpl,
    rowIds: readonly number[],
    unchanged?: ReadonlySet<number>,
  ): MaybePromise<FlatVector[]> {
    // What the read learns it holds at once, kept across its retries (`KnownReadBytes`).
    const known = new KnownReadBytes();
    return this.readWithBudget(
      (checkKnown) => readRows(table, rowIds, undefined, true, known, checkKnown),
      () => (unchanged === undefined ? known.total : known.totalFor(unchanged)),
    );
  }

  /** As `readRows`, only the columns in `read`; every other slot is `undefined` (unreadable). */
  readRowColumns(
    table: TableSnapshotImpl,
    rowIds: readonly number[],
    read: ReadonlySet<number>,
    unchanged?: ReadonlySet<number>,
  ): MaybePromise<Array<FlatVector | undefined>> {
    const known = new KnownReadBytes();
    return this.readWithBudget(
      (checkKnown) => readRowColumns(table, rowIds, read, undefined, true, known, checkKnown, true),
      () => (unchanged === undefined ? known.total : known.totalFor(unchanged)),
    );
  }

  /** Whether this statement inserted row `rowId` of `tableId` (ON CONFLICT `statement`). */
  inserted(tableId: number, rowId: number): boolean {
    // Native IDs only advance. A row below the statement-visible high-water mark
    // cannot have been inserted by this statement. Do not rescan its entire growing
    // undo stream for every existing-row upsert; inspect only immutable view facts.
    if (rowId <= lastRowId(this.view, tableId)) return false;
    const undo = this.tx.undo;
    for (let k = this.#start; k < undo.length; k++) {
      const entry = undo[k];
      if (entry?.kind !== "rows" || entry.tableId !== tableId) continue;
      const first = entry.memtable.firstRowId + entry.before;
      if (rowId >= first && rowId < first + entry.count) return true;
    }
    return false;
  }
  /** Notification only: ordinary update/delete remain covered by their native undo. */
  noteFtsMutation(tableId: number, kind: "update" | "delete" | "upsert"): void {
    this.#checkOpen();
    switch (kind) {
      case "update":
      case "delete":
      case "upsert":
        break;
      default:
        throw new TypeError("Unknown FTS mutation kind");
    }
    if (!this.catalog.table(tableId)) throw new RangeError("Unknown FTS mutation table");
    const index = this.tx.lastFtsUndoIndex(tableId, this.#start);
    if (index < 0) return;
    const e = this.tx.undo[index];
    if (e?.kind === "rows" && e.tableId === tableId && e.count > 0) e.ftsKeyed = true;
    // No accepted row in this statement (including DO NOTHING): no history or allocation.
  }

  readonly suspects: Suspect[] = [];
  childChecks: FkCheck[] = [];
  parentChecks: ParentCheck[] = [];

  constructor(tx: TransactionImpl, ordinal: number, options: StatementOptions) {
    this.tx = tx;
    this.ordinal = ordinal;
    this.seq = pendingSeq(ordinal);
    this.#rules = options.rules;
    this.#signal = options.signal;
    this.targets = options.targets;
    this.readOnly = options.readOnly === true;
    this.triggers = options.triggers;
    this.actions = options.actions ?? null;
    this.#forwardingTime = options.forwarding?.now;
    this.takesKeys = options.forwarding?.takesBack === true;
    this.#skipsTriggers = options.skipsTriggers === true;
    this.#start = tx.undo.length;
    this.#startCatalog = tx.catalog;
  }

  #view: SnapshotImpl | null = null;
  /** The catalog when the statement began (what its view shows). */
  readonly #startCatalog: Catalog;
  /** Nonunique indexes invalidated during native command mode (catalog.version bumped only by them). */
  readonly #nativeInvalidatedIndexes = new Set<number>();

  /**
   * The statement view, made on first use (an INSERT of values never reads one). Rows are
   * visible by seq (`statementBound`), so a view made later shows what one made at the start
   * would; the catalog is the one the statement began with.
   */
  get view(): SnapshotImpl {
    if (this.#view !== null) return this.#view;
    this.#checkNotEnded();
    this.#view = new SnapshotImpl({
      state: this.tx.hooks.state(),
      bound: statementBound(this.ordinal),
      observedLsn: this.tx.baseLsn,
      catalog: this.#startCatalog,
      shared: this.tx.hooks.shared,
      label: `${this.tx.hooks.label()}/statement#${String(this.ordinal)}`,
      statementView: true,
      holdings: () => this.waitingHoldings(),
    });
    return this.#track(this.#view);
  }

  readonly #forwardingTime: number | undefined;
  /** `StatementForwarding.takesBack`. */
  readonly takesKeys: boolean;
  #moves: KeyMoves | null | undefined;

  /** What it does with key forwards; null where the write path keeps none. */
  get moves(): KeyMoves | null {
    if (this.#moves !== undefined) return this.#moves;
    const { forwarding } = this.tx.hooks;
    if (forwarding === undefined) return (this.#moves = null);
    return (this.#moves = new KeyMoves(this.#moving(), {
      now: this.#forwardingTime ?? forwarding.now(),
      retentionMs: forwarding.retentionMs,
    }));
  }

  /** Whether a forward may have been stored when it began (without a view, if there is none now). */
  get forwardsStored(): boolean {
    return (
      this.tx.hooks.state().tables.has(KEY_FORWARDS_TABLE_ID) && this.moves?.stored.any === true
    );
  }

  /** How key forwards are written: through a native root's row credit, or as any rows. */
  nativeForwards: ForwardWriter | null = null;

  #moving(): MovingStatement {
    // eslint-disable-next-line @typescript-eslint/no-this-alias -- The getters below name it.
    const statement = this;
    return {
      get view() {
        return statement.view;
      },
      current: () => statement.current(),
      forwardView: (view, settle) =>
        new ForwardView(
          view,
          statement.catalog,
          (table, rowIds, columnIds) => statement.readRowColumns(table, rowIds, columnIds),
          settle,
        ),
      lastRowBefore: (tableId) =>
        statement.view.state.tables.has(tableId) ? lastRowId(statement.view, tableId) : -1,
      holders: (table, key) =>
        new ViewIndex(
          nonUnique(need(primaryIndex(table))),
          statement.current().internalTable(table.id),
        ).countRange(key, 0, key.length),
      watch: () => {
        const feed = statement.tx.hooks.watched;
        // Somebody may watch before this transaction commits: their results then start over.
        const rekeys: StatementRekeys = { runs: feed == null ? null : [], bytes: 0 };
        statement.tx.pushUndo({ kind: "rekeys", statement: statement.ordinal, rekeys, feed });
        return feed == null ? null : { feed, rekeys };
      },
      get forwardWriter() {
        statement.tx.hooks.ensureForwards?.();
        return statement.nativeForwards ?? statement.table(KEY_FORWARDS_TABLE_ID).forwards;
      },
    };
  }

  get changesWatched(): boolean {
    return this.tx.hooks.watched != null;
  }

  get catalog(): Catalog {
    return this.tx.catalog;
  }

  rules(tableId: number): TableRules {
    return this.#rules(tableId);
  }

  /** Internal composition capability; no SQL caller installs it until its whole route is ready. */
  openNativeCommands(scope: Omit<NativePrimaryScope, "statement">): NativePrimaryAdapter {
    this.#checkOpen();
    if (this.readOnly) throw new TransactionStateError("A read-only statement cannot write");
    if (this.#commandMode || this.tx.undo.length !== this.#start)
      throw new TransactionStateError("Native command scope must precede statement writes");
    const commands = new NativePrimaryAdapter({ ...scope, statement: this });
    this.#commands = commands;
    this.#commandMode = true;
    return commands;
  }

  /** Existing/retained legacy writers must not bypass command ownership after installation. */
  checkLegacyWrite(): void {
    this.#checkOpen();
    if (this.readOnly) throw new TransactionStateError("A read-only statement cannot write");
    if (this.#commandMode)
      throw new TransactionStateError("Native command writes require their primary capability");
  }

  checkCommandPrimary(commands: NativePrimaryAdapter): void {
    this.#checkOpen();
    if (this.#commands !== commands)
      throw new TransactionStateError("Foreign native command primary capability");
  }

  async closeNativeCommands(): Promise<void> {
    const results = await Promise.allSettled([
      this.#commands?.close() ?? RESOLVED,
      this.tx.hooks.closeNativeStep?.(this) ?? RESOLVED,
    ]);
    const errors = results.flatMap((r) => (r.status === "rejected" ? [r.reason as unknown] : []));
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, "Native statement close failed");
  }

  get nativeCommandMode(): boolean {
    return this.#commandMode;
  }

  get nativeBaseCatalogVersion(): number | null {
    return this.#commandMode ? this.#startCatalog.version : null;
  }

  get nativeInvalidatedIndexes(): ReadonlySet<number> {
    return this.#nativeInvalidatedIndexes;
  }

  checkNativeFunding(): void {
    this.#checkOpen();
    this.tx.checkCurrentStatement(this);
  }

  /** No image, source borrow or loan may span this funding boundary. A source's
   * caller releases the witness before running SQL with its admitted workspace. */
  prepareNativeStep(
    bytes: number,
    signal: AbortSignal,
    options?: NativeWriteStepOptions,
  ): Promise<NativeWriteStepBoundary> {
    this.checkNativeFunding();
    // eslint-disable-next-line @typescript-eslint/unbound-method -- Explicit owner in call below.
    const prepare = this.tx.hooks.prepareNativeStep;
    if (!prepare) throw new TransactionStateError("Native write funding is unavailable");
    return prepare.call(this.tx.hooks, this, bytes, signal, options);
  }

  /** Every active view owned by this statement, irrespective of query pin order. */
  get nativeReaderCount(): number {
    let count = this.#view && !this.#view.released ? 1 : 0;
    if (this.#current && this.#current !== this.#view && !this.#current.released) count++;
    if (this.#ownReads) for (const view of this.#ownReads) if (!view.released) count++;
    return count;
  }

  /** Runs `work`; any error fails the statement (its only valid call is then `rollback`). */
  guard<T>(work: () => MaybePromise<T>): MaybePromise<T> {
    this.#checkOpen();
    try {
      const result = work();
      if (result instanceof Promise) return result.catch((error: unknown) => this.#failed(error));
      return result;
    } catch (error) {
      return this.#failed(error);
    }
  }

  #failed(error: unknown): never {
    if (error instanceof StepRefusedError) throw error;
    this.#fail();
    throw memoryRefusal(error);
  }

  /**
   * A failure marks an open statement failed (only rollback is valid after it). One rolled back
   * meanwhile stays ended: its pending write rejecting later must not make a second `rollback()`
   * undo again from its start, through statements its transaction ran since.
   */
  #fail(): void {
    if (this.#state === "open") this.#state = "failed";
  }

  /**
   * Continues a write step after `value`: at once when it is synchronous, else through `guard`
   * once it resolves. The statement or its transaction may have been rolled back during the await,
   * and nothing may be written for it after that (access/modify.ts `Statement.rollback`: "Undoes
   * everything the statement wrote"; access/write-path.ts `rollback`: "Undoes everything"). Every
   * continuation of the write path that writes after an await goes through here (an
   * insert appended rows after its unique-key probe, and they became durable).
   */
  after<T, R>(value: MaybePromise<T>, then: (value: T) => MaybePromise<R>): MaybePromise<R> {
    return value instanceof Promise
      ? value.then((resolved) => this.guard(() => then(resolved)))
      : then(value);
  }

  /**
   * An ended statement's views were released (`#releaseViews`): one made after it would be released
   * by nothing and keep what it pins (a foreign-key action resumed after a rollback made a
   * check view, which held the rolled-back memtables past close).
   */
  #checkNotEnded(): void {
    if (this.#state === "ended") throw new TransactionStateError("The statement is ended");
  }

  /** Throws once the statement ended or failed (a build's steps, between their awaits). */
  checkOpen(): void {
    this.#checkOpen();
  }

  #checkOpen(): void {
    if (this.#state !== "open") throw new TransactionStateError(`The statement is ${this.#state}`);
  }

  #current: SnapshotImpl | null = null;
  #ownReads: Set<SnapshotImpl> | null = null;
  #ownOrigins: WeakSet<SnapshotImpl> | null = null;
  #mutation = 0;

  /** Data-phase fence; locator translation keeps the pin alive through every write batch. */
  beginMutation(): void {
    if (this.#ownReads !== null) this.#mutation++;
  }

  /** Metadata-only data-phase fence. Unlike a pin it retains no native reader or
   * source; callers use it while unwinding and re-funding a representation retry. */
  readOwnCheck(): () => void {
    this.#checkOpen();
    this.#ownReads ??= new Set();
    const mutation = this.#mutation;
    return () => {
      this.#checkOpen();
      if (mutation !== this.#mutation)
        throw new TransactionStateError(
          "A current-prefix pin is locator-only after mutation begins",
        );
    };
  }

  readOwn(): SnapshotImpl {
    const checkRead = this.readOwnCheck();
    const view = this.#fresh(() => this.#ownReads?.delete(view), checkRead);
    (this.#ownReads ??= new Set()).add(view);
    (this.#ownOrigins ??= new WeakSet()).add(view);
    return view;
  }
  /** Native origin check, shared by construction and locator use; never trust matching IDs. */
  writerView(view: Snapshot): SnapshotImpl {
    this.#checkOpen();
    if (!(view instanceof SnapshotImpl) || !this.#ownOrigins?.has(view))
      throw new TransactionStateError("A writer inputView must come from this statement's readOwn");
    view.check();
    return view;
  }

  /**
   * A view of everything committed and pending, for checks: one per statement, replaced when the
   * write path's state changed (a freeze or publish), released with the statement. Callers must
   * not release it.
   */
  current(): SnapshotImpl {
    this.#checkNotEnded();
    const state = this.tx.hooks.state();
    if (
      this.#current !== null &&
      this.#current.state === state &&
      this.#current.catalog === this.tx.catalog
    )
      return this.#current;
    this.#current?.releaseInternal();
    this.#current = this.#fresh();
    return this.#current;
  }

  #fresh(onRelease?: () => void, checkRead?: () => void): SnapshotImpl {
    const view = new SnapshotImpl({
      state: this.tx.hooks.state(),
      bound: ALL,
      observedLsn: this.tx.baseLsn,
      catalog: this.tx.catalog,
      shared: this.tx.hooks.shared,
      label: `${this.tx.hooks.label()}/checks`,
      statementView: false,
      // Bound to the statement (above every LSN): a range cursor on it waits as the statement's
      // holder, with its holdings.
      holdings: () => this.waitingHoldings(),
      ...(onRelease === undefined ? {} : { onRelease }),
      ...(checkRead === undefined ? {} : { checkRead }),
    });
    return this.#track(view);
  }

  /** The row that has a primary key (equality bytes), or null. */
  async rowOfKey(table: TableDef, key: Uint8Array): Promise<number | null> {
    const found: number[] = [];
    const view = this.current().internalTable(table.id);
    const done = this.keyIndex(need(primaryIndex(table)), view).resolve(key, found);
    if (done instanceof Promise) await done;
    return found[0] ?? null;
  }

  /**
   * Takes away the row that `mergeKey` merges into another, and records the forward. (`old`,
   * `next`: the key columns of both.) It fires nothing, and its references do not count: the
   * caller moves them next.
   */
  async takeMerged(table: TableDef, rowId: number, old: KeyRow, next: KeyRow): Promise<void> {
    const waiting = this.parentChecks.length;
    const removed = this.table(table.id).deleteRow(rowId);
    if (removed instanceof Promise) await removed;
    this.parentChecks.length = waiting;
    const keys = this.moves?.changed(table, old, next, [rowId]) ?? null;
    if (keys !== null) await this.moves?.moved(table, keys, true);
  }

  table(tableId: number, options: TableWriteOptions = {}): TableWriterImpl {
    if (this.readOnly) throw new TransactionStateError("A read-only statement cannot write");
    if (this.#state !== "open") throw new TransactionStateError(`The statement is ${this.#state}`);
    if (options.requireTrackedTargets === true && this.targets === undefined)
      throw new TypeError("SQL modification requires admitted target tracking");
    if (options.inputView !== undefined) {
      const def = this.tx.catalog.table(tableId);
      if (def === undefined) throw new RangeError(`Table ${String(tableId)} does not exist`);
      // A body owns this writer/pin pair; never alias it with the start-view writer cache.
      return new TableWriterImpl(this, def, options);
    }
    // The common case (no options, the same table again) skips the keyed lookup.
    const plain =
      options.assigned === undefined &&
      options.onRepeat === undefined &&
      options.uniqueTargets !== true &&
      options.inBody !== true;
    if (plain && this.#plain?.tableId === tableId) return this.#plain;
    if (plain && this.#plain === null && this.#writers === null) {
      // The first writer of a statement needs no map.
      const def = this.tx.catalog.table(tableId);
      if (def === undefined) throw new RangeError(`Table ${String(tableId)} does not exist`);
      this.#plain = new TableWriterImpl(this, def, options);
      return this.#plain;
    }
    if (this.#writers === null) {
      this.#writers = new Map();
      if (this.#plain !== null)
        this.#writers.set(`${String(this.#plain.tableId)}::error:false`, this.#plain);
    }
    const key = `${String(tableId)}:${(options.assigned ?? []).join(",")}:${options.onRepeat ?? "error"}:${String(options.uniqueTargets === true)}${options.inBody === true ? ":body" : ""}`;
    let writer = this.#writers.get(key);
    if (writer === undefined) {
      const def = this.tx.catalog.table(tableId);
      if (def === undefined) throw new RangeError(`Table ${String(tableId)} does not exist`);
      writer = new TableWriterImpl(this, def, options);
      this.#writers.set(key, writer);
    }
    if (plain) this.#plain = writer;
    return writer;
  }

  /** Internal, logged and undoable: never drop a key from a planner-ready nonunique index. */
  invalidateIndexes(tableId: number, ids: readonly number[]): MaybePromise<void> {
    const before = this.tx.catalog;
    const version = this.tx.hooks.nextCatalogVersion();
    const logged: LoggedChange[] = ids
      .filter((id) => before.index(id)?.invalid !== true)
      .map((indexId, position) => ({
        op: "invalidateIndex",
        tableId,
        indexId,
        expectedVersion: position === 0 ? before.version : version,
        version,
      }));
    if (logged.length === 0) return;
    const catalog = logged.reduce((next, change) => next.apply(change, version), before);
    return this.after(this.tx.hooks.prepareCatalog(catalog), () => {
      this.tx.hooks.reserveRollback?.();
      this.tx.recordCatalogUndo(this.ordinal, before, logged);
      this.tx.catalog = catalog;
      if (this.#commandMode)
        for (const change of logged)
          if (change.op === "invalidateIndex") this.#nativeInvalidatedIndexes.add(change.indexId);
    });
  }

  changeCatalog(change: CatalogChange): MaybePromise<{ readonly id: number | null }> {
    return this.guard(() => {
      requireWritableCatalogInput(change);
      this.checkLegacyWrite();
      this.beginMutation();
      const before = this.tx.catalog;
      const { catalog, logged, id } = before.change(change, this.tx.hooks.nextCatalogVersion(), {
        validateForeignKeys: true,
      });
      const validate =
        change.kind === "alterTable"
          ? this.#validateAlter(before, catalog, change.tableId)
          : undefined;
      return settle(validate, () =>
        settle(this.tx.hooks.prepareCatalog(catalog), () =>
          this.guard(() => {
            this.tx.hooks.reserveRollback?.();
            this.tx.recordCatalogUndo(this.ordinal, before, logged);
            if (
              logged.some((change) => change.op === "createTable" || change.op === "truncateTable")
            )
              this.tx.hooks.assignRollback?.();
            this.tx.catalog = catalog;
            const built: IndexDef[] = [];
            for (const entry of logged) {
              if (entry.op === "createTable")
                this.tx.hooks.createTableState(entry.table, entry.table.id);
              if (entry.op === "createTable" || entry.op === "alterTable") {
                for (const seq of entry.sequences) {
                  const previous = this.tx.hooks.beginSequenceReset(
                    this.tx,
                    seq.id,
                    seq.start,
                    false,
                  );
                  this.tx.pushUndo({
                    kind: "sequenceReset",
                    statement: this.ordinal,
                    sequenceId: seq.id,
                    previous,
                  });
                }
              }
              if (entry.op === "putSequence" && before.sequence(entry.sequence.id) === undefined) {
                const previous = this.tx.hooks.beginSequenceReset(
                  this.tx,
                  entry.sequence.id,
                  entry.sequence.start,
                  false,
                );
                this.tx.pushUndo({
                  kind: "sequenceReset",
                  statement: this.ordinal,
                  sequenceId: entry.sequence.id,
                  previous,
                });
              }
              if (entry.op === "truncateTable") {
                const replaced = this.tx.hooks.truncateTableState(
                  entry.tableId,
                  pendingSeq(this.ordinal),
                );
                // Pushed after the catalog entry: undone first, so the storage is restored
                // before the catalog is.
                this.tx.pushUndo({
                  kind: "truncate",
                  statement: this.ordinal,
                  tableId: entry.tableId,
                  replaced,
                });
                if (change.kind === "truncateTable" && change.restartIdentity === true) {
                  for (const seq of catalog.sequences) {
                    if (seq.ownedBy?.tableId !== entry.tableId) continue;
                    const previous = this.tx.hooks.beginSequenceReset(this.tx, seq.id, seq.start);
                    this.tx.pushUndo({
                      kind: "sequenceReset",
                      statement: this.ordinal,
                      sequenceId: seq.id,
                      previous,
                    });
                  }
                }
                (this.#truncated ??= new Set()).add(entry.tableId);
                // The table's rows so far are gone, so their foreign-key checks go too: checks run
                // against the statement's final rows (access/modify.ts). Rows
                // written after the truncate add their own.
                let kept = 0;
                for (const check of this.childChecks)
                  if (check.childTableId !== entry.tableId) this.childChecks[kept++] = check;
                this.childChecks.length = kept;
              }
              if (entry.op === "createIndex") built.push(entry.index);
            }
            // (Only a table with a primary key has forwards.)
            const dropped = logged.flatMap((entry) =>
              entry.op === "dropTable" && before.table(entry.tableId)?.primaryKey != null
                ? [entry.tableId]
                : [],
            );
            const done = (): MaybePromise<{ readonly id: number | null }> =>
              built.length === 0 ? { id } : this.#backfills(built).then(() => ({ id }));
            return dropped.length === 0 || !this.forwardsStored
              ? done()
              : this.after(this.#forget(dropped), done);
          }),
        ),
      );
    });
  }

  async #forget(dropped: readonly number[]): Promise<void> {
    for (const tableId of dropped) await this.moves?.forget(tableId);
  }

  #validateAlter(before: Catalog, next: Catalog, tableId: number): MaybePromise<void> {
    const beforeTable = before.table(tableId);
    const nextTable = need(next.table(tableId));
    const currentTable = this.current().internalTable(tableId);
    const nullCheck = validateAlterNullability(currentTable, nextTable, () => this.#checkOpen());
    const addedEnforcedFks = nextTable.foreignKeys.filter(
      (fk) => fk.enforced && !beforeTable?.foreignKeys.some((prior) => prior.id === fk.id),
    );
    if (addedEnforcedFks.length === 0) return nullCheck;
    return settle(nullCheck, () =>
      this.#validateAlterForeignKeys(currentTable, nextTable, next, addedEnforcedFks),
    );
  }

  async #validateAlterForeignKeys(
    table: TableSnapshotImpl,
    nextTable: TableDef,
    nextCatalog: Catalog,
    addedFks: readonly ForeignKeyDef[],
  ): Promise<void> {
    const needed = new Set<number>();
    for (const fk of addedFks) for (const id of fk.columnIds) needed.add(id);
    const oldMeta = tableDefMeta(table.def);
    const wantedOld = new Set<number>();
    for (const id of needed) if (oldMeta.indexById.has(id)) wantedOld.add(id);
    const current = this.current();
    const writer = new TableWriterImpl(this, nextTable, {});
    const flush = async (ids: number[]): Promise<void> => {
      this.#checkOpen();
      const read = wantedOld.size > 0 ? await this.readRows(table, ids, wantedOld) : null;
      const vectors: Vector[] = nextTable.columns.map((column) => {
        if (!needed.has(column.id)) return missingVector(column, ids.length);
        const oldIdx = oldMeta.indexById.get(column.id);
        if (oldIdx !== undefined && read !== null) return need(read[oldIdx]);
        return missingVector(column, ids.length);
      });
      await writer
        .validateForeignKeys(addedFks, vectors, nextCatalog, current, nextTable.id)
        .catch(this.#checkRefusal);
    };
    let batchIds: number[] = [];
    for (const segment of table.segments) {
      this.#checkOpen();
      if (segment.liveRowCount === 0) continue;
      const deletions = await this.readWithBudget(() => segment.deletions());
      for (let position = 0; position < segment.rowCount; position++) {
        if (deletions?.isDeleted(position)) continue;
        batchIds.push(table.rowId(segment.index * 65_536 + position));
        if (batchIds.length === MEMORY_CHUNK_ROWS) {
          await flush(batchIds);
          batchIds = [];
        }
      }
      if (batchIds.length > 0) {
        await flush(batchIds);
        batchIds = [];
      }
    }
    this.#checkOpen();
  }

  /** One index after another: each may use the whole of a build's working memory. */
  async #backfills(indexes: readonly IndexDef[]): Promise<void> {
    for (const index of indexes) await this.#backfill(index);
  }

  /**
   * Index entries for every live row of a table that gains an index in this statement. They fill a
   * key delta of the build's own, which the live memtable takes at the end; an index past the
   * build's memory bound is written as sorted runs meanwhile (write/index-build.ts), which the
   * table's view takes instead.
   */
  async #backfill(index: IndexDef): Promise<void> {
    const def = need(this.tx.catalog.table(index.tableId));
    const fill = this.tx.hooks.indexFill(
      index.tableId,
      index.id,
      this.seq,
      () => {
        this.#checkOpen();
      },
      this.memoryWait(),
    );
    try {
      const table = this.current().internalTable(index.tableId);
      const writer = new TableWriterImpl(this, def, {});
      await scanProjectedSegments(
        table,
        new Set(index.columnIds),
        (read) => this.readWithBudget(read),
        // Rolled back during the reads: no entries for it (the guard refuses).
        (vectors, rows, rowIds, count) =>
          this.guard(() => writer.putBackfillKeys(index, vectors, rows, rowIds, fill, count)),
      );
      await this.guard(() => writer.finishBackfill(index, fill));
    } finally {
      await fill.close();
    }
  }

  /** Yields the task when it is due, and stops a build whose statement or signal has ended. */
  async pause(): Promise<void> {
    this.#combinedSignal()?.throwIfAborted();
    if (!taskClock.due()) return;
    await yieldTask();
    this.#checkOpen();
    this.#combinedSignal()?.throwIfAborted();
  }

  /** Undo already scanned for FTS-keyed entries, and whether one was found: a native root asks
   * at every step, so each entry is read once. A savepoint rollback can only shorten the undo. */
  #ftsScanned = 0;
  #ftsKeyed = false;
  /** Whether this statement's accepted writes so far need a statement-end FTS step (keyed
   * deletes and keyed row writes). A native root funds that step in its own last native step,
   * so the statement end never waits while the root holds credit. */
  needsFtsPreparation(): MaybePromise<boolean> {
    if (this.#ftsKeyed) return true;
    return this.#needsFtsPreparation(
      Math.max(this.#start, Math.min(this.#ftsScanned, this.tx.undo.length)),
    );
  }

  /** Statement ranges are disjoint: revisiting all older undo makes N statements quadratic.
   * Large current statements still share the worker clock and recheck cancellation on resume. */
  #needsFtsPreparation(from: number): MaybePromise<boolean> {
    this.#checkOpen();
    this.#signal?.throwIfAborted();
    for (let i = from; i < this.tx.undo.length; i++) {
      const e = this.tx.undo[i];
      if (e && (e.kind === "deletes" || (e.kind === "rows" && e.ftsKeyed === true))) {
        this.#ftsKeyed = true;
        return true;
      }
      this.#ftsScanned = i + 1;
      if ((i & 1023) === 1023 && taskClock.due())
        return yieldTask().then(() => this.#needsFtsPreparation(i + 1));
    }
    return false;
  }

  end(signal?: AbortSignal): Promise<void> {
    if (this.#truncated !== null) {
      const refused = this.#truncateRefusal(this.#truncated);
      // Through the failure guard: after the refusal only rollback is valid (access/modify.ts).
      // The guard fails the statement and throws synchronously (a closed statement's state error
      // instead of the refusal).
      if (refused !== null)
        try {
          void this.guard(() => {
            throw refused;
          });
        } catch (error) {
          return Promise.reject(error instanceof Error ? error : refused);
        }
    }
    this.tx.hooks.checkNativeStepReady?.(this);
    this.#signal =
      signal && this.#signal && signal !== this.#signal
        ? AbortSignal.any([this.#signal, signal])
        : (signal ?? this.#signal);
    const finish = (): MaybePromise<void> =>
      this.#moves?.wrote === true && this.#commands === null
        ? this.guard(() => this.after(this.#moves?.finish(), close))
        : close();
    const close = (): MaybePromise<void> =>
      this.guard(() => {
        this.tx.hooks.checkNativeStepReady?.(this);
        this.#releaseViews();
        // A rollback during either await ends the statement: it does not end again as written.
        return this.after(this.needsFtsPreparation(), (keyed) =>
          this.after(keyed ? this.tx.hooks.prepareFtsMutation?.(this.#signal) : undefined, () => {
            this.#signal?.throwIfAborted();
            this.#state = "ended";
            this.tx.ended(this);
          }),
        );
      });
    if (this.#commands !== null) {
      const commands = this.#commands;
      return Promise.resolve(
        this.guard(async () => {
          this.beginMutation();
          await commands.finishRoot(this.#signal);
          if (this.suspects.length || this.childChecks.length || this.parentChecks.length)
            throw new TransactionStateError(
              "Legacy deferred work escaped native command ownership",
            );
        }),
      ).then(finish);
    }
    if (
      this.suspects.length === 0 &&
      this.childChecks.length === 0 &&
      this.parentChecks.length === 0 &&
      this.triggers?.pending !== true
    ) {
      // Nothing to re-verify: end now (no check view, no promise chain).
      if (this.#state !== "open")
        throw new TransactionStateError(`The statement is ${this.#state}`);
      const pending = finish();
      return pending instanceof Promise ? pending : RESOLVED;
    }
    return Promise.resolve(
      this.guard(async () => {
        this.beginMutation();
        await this.#checkWritten(0);
      }),
    ).then(finish);
  }

  /**
   * PostgreSQL's TRUNCATE (heap_truncate_check_FKs): a table another table's enforced foreign key
   * references is truncated only with that table in the same statement (0A000 otherwise).
   */
  #truncateRefusal(truncated: ReadonlySet<number>): CatalogChangeError | null {
    for (const tableId of truncated) {
      const parent = this.tx.catalog.table(tableId);
      if (parent === undefined) continue;
      for (const child of this.tx.catalog.tables)
        if (
          child.id !== tableId &&
          !truncated.has(child.id) &&
          child.foreignKeys.some((key) => key.enforced && key.parentTableId === tableId)
        )
          return new CatalogChangeError(
            `cannot truncate a table referenced in a foreign key constraint: table "${child.name}" references "${parent.name}"`,
            "0A000",
          );
    }
    return null;
  }

  #releaseViews(): void {
    for (const view of this.#ownReads ?? []) view.releaseInternal();
    this.#ownReads = null;
    this.#ownOrigins = null;
    this.#view?.releaseInternal();
    this.#view = null;
    this.#current?.releaseInternal();
    this.#current = null;
  }

  /** What waits to be checked: the mark for `settle`. */
  unchecked(): Unchecked {
    return {
      suspects: this.suspects.length,
      children: this.childChecks.length,
      parents: this.parentChecks.length,
    };
  }

  /**
   * Acts on the foreign keys of the rows written since `from`, and checks them and those rows'
   * unique keys, as at the end of a statement: a trigger body is one.
   */
  settle(from: Unchecked): MaybePromise<void> {
    const { suspects, childChecks, parentChecks } = this;
    if (
      from.suspects === suspects.length &&
      from.children === childChecks.length &&
      from.parents === parentChecks.length
    )
      return undefined;
    return this.guard(async () => {
      this.beginMutation();
      this.childChecks = childChecks.splice(from.children);
      this.parentChecks = parentChecks.splice(from.parents);
      try {
        await this.#checkWritten(from.suspects);
      } finally {
        this.childChecks = childChecks;
        this.parentChecks = parentChecks;
      }
      suspects.length = from.suspects;
    });
  }

  /** Checks the unique keys written so far. */
  settleUnique(): MaybePromise<void> {
    if (this.suspects.length === 0) return undefined;
    return this.guard(() => this.#verify(this.suspects, []).catch(this.#checkRefusal));
  }

  /** The foreign keys that wait, to be given to `turn` or `putBack`; null for none. */
  takeReferences(): References | null {
    return this.childChecks.length + this.parentChecks.length === 0 ? null : this.#take();
  }

  putBack({ parents, children }: References): void {
    for (const check of parents) this.parentChecks.push(check);
    for (const check of children) this.childChecks.push(check);
  }

  /**
   * The turn of these foreign keys alone. What their writes call for goes to `later`: PostgreSQL
   * queues it behind all that waits already.
   */
  turn(references: References, later: (next: References) => void): MaybePromise<void> {
    return this.guard(async () => {
      this.beginMutation();
      // (A row that took the key of a deleted one was written later: its turn is still to come.)
      await this.#refuseReusedKeys(references.parents);
      await this.#turn(references, null, false, later);
    });
  }

  #take(): References {
    return {
      parents: this.parentChecks.splice(0),
      children: this.childChecks.splice(0),
      sorted: false,
    };
  }

  async #verify(suspects: readonly Suspect[], childChecks: readonly FkCheck[]): Promise<void> {
    if (suspects.length === 0 && childChecks.length === 0) return;
    const current = this.current();
    const lookup = async (tableId: number, indexId: number, key: Uint8Array): Promise<number> => {
      const table = current.internalTable(tableId);
      const def = table.def.indexes.find((index) => index.id === indexId);
      if (def === undefined) return 0;
      return this.keyIndex(nonUnique(def), table).countRange(key, 0, key.length);
    };
    /** Per stored segment that holds a row without its parent: which of its rows are gone. */
    const deletions = new Map<Segment, DeletionVector | null>();
    const isGone = async ({ childTableId, rowId }: FkCheck): Promise<boolean> => {
      const table = current.internalTable(childTableId);
      const locator = table.locator(rowId);
      const at = Math.floor(locator / 65_536);
      // (A memtable's segment has the rows of when the view first showed it, not those written since.)
      const memtable = table.tableView.memtables[at - table.tableView.groups.count];
      if (memtable !== undefined) return memtable.deletions.get(locator % 65_536) !== undefined;
      const segment = need(table.segments[at]);
      let gone = deletions.get(segment);
      if (gone === undefined) {
        gone = await this.readWithBudget(() => segment.deletions());
        deletions.set(segment, gone);
      }
      return gone?.isDeleted(locator % 65_536) === true;
    };
    let checked = 0;
    // Many rows are written together, key by key. PostgreSQL names the first row that breaks a rule.
    let repeated: Suspect | undefined;
    let repeatedBy = Infinity;
    for (const suspect of suspects) {
      if (repeated !== undefined && suspect.tableId !== repeated.tableId) continue;
      if ((++checked & 63) === 0 && taskClock.due()) await yieldTask();
      if ((await lookup(suspect.tableId, suspect.indexId, suspect.key)) < 2) continue;
      const by = await this.#secondHolder(current, suspect);
      if (by >= repeatedBy) continue;
      repeated = suspect;
      repeatedBy = by;
    }
    if (repeated !== undefined)
      throw new UniqueViolationError(
        repeated.tableId,
        repeated.indexId,
        repeated.key,
        uniqueViolationNames(this.catalog, repeated.tableId, repeated.indexId),
      );
    let broken: FkCheck | undefined;
    for (const check of childChecks) {
      if (
        broken !== undefined &&
        (byRowAndKey(check, broken) >= 0 || check.childTableId !== broken.childTableId)
      )
        continue;
      if ((++checked & 63) === 0 && taskClock.due()) await yieldTask();
      if (
        (await lookup(check.parentTableId, check.parentIndexId, check.key)) === 0 &&
        !(await isGone(check))
      )
        broken = check;
    }
    if (broken !== undefined)
      throw new ForeignKeyViolationError(
        broken.childTableId,
        broken.fkId,
        "missingParent",
        broken.key,
        foreignKeyViolationNames(this.catalog, broken.childTableId, broken.fkId),
      );
    // `current` belongs to the statement (released with it).
  }

  /** The row that repeated a key: the second to hold it, as row ids ascend in the order of writes. */
  async #secondHolder(view: SnapshotImpl, { tableId, indexId, key }: Suspect): Promise<number> {
    const table = view.internalTable(tableId);
    const def = need(table.def.indexes.find((index) => index.id === indexId));
    const rows = await this.keyIndex(nonUnique(def), table).holders(key, false);
    let first = Infinity;
    let second = Infinity;
    for (const row of rows)
      if (row < first) {
        second = first;
        first = row;
      } else if (row < second) second = row;
    return second;
  }

  /**
   * Foreign-key actions, run to a fixpoint before the checks (PostgreSQL runs them as the
   * statement's AFTER triggers), in rounds: each round takes every check queued so far (an action
   * may queue more: a cascade into a further table). Rows these actions write go through the same
   * writers, so their own constraints and actions apply.
   * - **Follow (a parent's key changed, ON UPDATE CASCADE).** Children follow their parent row's
   *   identity: for each child foreign key, the children of every key that changed in the round
   *   are found in one view before any of them is updated, so a key another parent took meanwhile
   *   (a swap, a shift, a rotation) never captures the wrong children. PostgreSQL's row-at-a-time
   *   cascade gives the same result for every statement it accepts.
   * - **Delete (a parent row left).** CASCADE, SET NULL, SET DEFAULT or RESTRICT per child foreign
   *   key; NO ACTION refuses only where no other row took the key. A statement that gives the key
   *   to another row while an action still has children to find by it is refused
   *   (`#refuseReusedKeys`).
   * - **Modes named by ON UPDATE, and SET DEFAULT** (`StatementOptions.actions`) join these two
   *   where the owner proved that no row is written by two of them.
   * Rounds end as PostgreSQL's row by row does unless one action changes what another finds: then
   * the actions run in its order (`#inOrder`; referential-order.ts says which it is). And they
   * refuse the same statements, not always by the same rule: PostgreSQL names the one it meets
   * first. Where two could refuse, a refused statement's actions are undone and run in its order,
   * with those that can lead to a refusal alone.
   * Every lookup reads the current view: an action can freeze a memtable or replace the state, and
   * a later action must see the rows it wrote.
   *
   * With them, checks the unique keys (from `first` on) and the foreign keys of the rows written.
   */
  async #checkWritten(first: number): Promise<void> {
    const { suspects } = this;
    const written = suspects.length;
    const verify = (): Promise<void> =>
      this.#verify(suspects.slice(first), this.childChecks).catch(this.#checkRefusal);
    const plan = (): ActionPlan => {
      const parents = new Set<number>();
      const moved = new Set<number>();
      for (const { parentTableId, indexId, next } of this.parentChecks)
        if (next === null) parents.add(parentTableId);
        else moved.add(indexId);
      return actionPlan(this.tx.catalog, parents, moved);
    };
    if (this.parentChecks.length === 0 && this.triggers?.pending !== true) return verify();
    await this.#refuseCircles();
    if (this.refusal === null) await this.#refuseCrossed(this.parentChecks);
    const deletes = this.parentChecks.some(({ next }) => next === null);
    const known = deletes ? plan() : null;
    if (this.triggers !== undefined) {
      // (Refused in a batch, the statement runs row by row: which rule is named is decided there.)
      if (known?.ordered === true)
        throw new ActionsTogetherError("an action changes what another one finds");
      await this.#rounds();
      return verify();
    }
    /** Runs the actions in PostgreSQL's order, up to the rule that refuses the statement. */
    const named = async ({ ordered, refusing }: ActionPlan): Promise<void> => {
      await this.#verify(suspects.slice(first), []).catch(this.#checkRefusal);
      await this.#refuseReusedKeys(this.parentChecks);
      const shifted = await this.#keysChangeHands();
      // PostgreSQL refuses it for the parents' unique key: it has no order for it.
      if (ordered && (shifted || written > first)) return;
      if (shifted) this.#moved = new Map();
      await this.#inOrder(ordered ? null : refusing, true);
      await verify();
    };
    if (this.refusal !== null) {
      await named(known ?? plan());
      throw this.refusal;
    }
    /** A MERGE deleted rows of its table and wrote others. */
    const mixed =
      deletes &&
      (this.childChecks.length > 0 || this.parentChecks.some(({ next }) => next !== null));
    // Rules that only ask are asked in PostgreSQL's order at no extra cost.
    if (known !== null && (known.ordered || (!known.writes && !mixed))) {
      if (VERIFY_CACHED_BYTES) deleteOrderWork.ordered++;
      // Every row meets the unique keys before the first action.
      await this.#verify(suspects.slice(first), []).catch(this.#checkRefusal);
      await this.#refuseReusedKeys(this.parentChecks);
      if ((await this.#heldKey()) !== null) await this.#followsFirst();
      else await this.#inOrder(null);
      return verify();
    }
    if (VERIFY_CACHED_BYTES && deletes) deleteOrderWork.together++;
    const parents = this.parentChecks.slice();
    if (known?.asksFirst === true && written === first && !mixed) {
      // No action changes what these find: they are weighed before the first write.
      await this.#inOrder(known.refusing);
      this.parentChecks = parents;
      await this.#rounds(known.refusing);
      return verify();
    }
    const children = this.childChecks.length;
    const undo = this.tx.undo.length;
    try {
      await this.#rounds();
      await verify();
    } catch (error) {
      const refusal = refused(error);
      this.#checkNotEnded();
      this.parentChecks = parents;
      const order = known ?? plan();
      if (order.refusals + Number(written > first) + Number(children > 0) < 2) throw refusal;
      this.childChecks.length = children;
      suspects.length = written;
      await this.#undoActions(undo);
      if (VERIFY_CACHED_BYTES) deleteOrderWork.again++;
      await named(order).catch((earlier: unknown) => {
        if (VERIFY_CACHED_BYTES && (earlier as Error).message !== refusal.message)
          deleteOrderWork.other++;
        throw earlier;
      });
      throw refusal;
    }
  }

  /**
   * Finds the first row written with a key of a parent, by its id; Infinity where none is. With the
   * key a row has now that is the row itself, once the unique keys have been checked.
   */
  #keyHolders(): {
    readonly of: (check: ParentCheck, key: Uint8Array) => Promise<number>;
    /** The key that the row of an UPDATE has now. */
    readonly keyNow: (check: ParentCheck) => Uint8Array;
  } {
    const view = this.current();
    const readerOf = this.#parentReaders();
    return {
      of: async ({ parentTableId, indexId }, key) => {
        const pause = pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal });
        if (pause !== undefined) await pause;
        const reading = readerOf(parentTableId, indexId, view)?.holders(key, false);
        const rows = await Promise.resolve(reading).catch(this.#checkRefusal);
        return rows?.reduce((first, row) => Math.min(first, row), Infinity) ?? Infinity;
      },
      keyNow: ({ parentTableId, indexId, next }) => {
        const table = need(this.tx.catalog.table(parentTableId));
        const { indexById } = tableDefMeta(table);
        const { columnIds } = need(table.indexes.find(({ id }) => id === indexId));
        const { vectors, row } = need(next);
        return this.#keyOf(
          columnIds.map((id) => need(vectors[need(indexById.get(id))])),
          row,
        );
      },
    };
  }

  /** Whether a row took a key before the row that held it got another one. */
  async #keysChangeHands(): Promise<boolean> {
    const holders = this.#keyHolders();
    for (const check of this.parentChecks) {
      if (check.next === null) continue;
      const taker = await holders.of(check, check.key);
      if (taker === Infinity) continue;
      if (taker < (await holders.of(check, holders.keyNow(check)))) return true;
    }
    return false;
  }

  /**
   * The order in which the rows of one statement could have been changed one by one, by their places
   * in `written` (each has the foreign keys of one row): a row that leaves a key before the one that
   * takes it, and otherwise as they are. Refuses the statement where there is none (`earlyKeyRefusal`), or
   * where it inserted a row that took a key early (`EarlyInsertRefusal`).
   */
  leaversFirst(written: readonly References[]): MaybePromise<Int32Array> {
    return this.guard(async () => {
      const holders = this.#keyHolders();
      const { catalog } = this.tx;
      const acts = ({ parentTableId, indexId, next }: ParentCheck): boolean =>
        next === null ||
        followersOf(catalog, parentTableId).some(
          ({ fk }) =>
            fk.parentIndexId === indexId && !["restrict", "noAction"].includes(updateAction(fk)),
        );
      const refused = ({ parentTableId }: ParentCheck): Error =>
        earlyKeyRefusal(need(catalog.table(parentTableId)));
      /** The id that a changed row has now; -1 where all its changed keys are NULL: it took none. */
      const idNow = async ({ parents }: References): Promise<number> => {
        for (const check of parents) {
          if (check.next === null) continue;
          const { vectors, row } = check.next;
          const table = need(catalog.table(check.parentTableId));
          const { columnIds } = need(table.indexes.find(({ id }) => id === check.indexId));
          const { indexById } = tableDefMeta(table);
          if (!columnIds.some((id) => isNullAt(need(vectors[need(indexById.get(id))]), row)))
            return holders.of(check, holders.keyNow(check));
        }
        return -1;
      };
      /** The changed rows by those ids. */
      const placeOf = new Map<number, number>();
      const ids: number[] = [];
      for (const [place, references] of written.entries()) {
        const id = await idNow(references);
        ids.push(id);
        placeOf.set(id, place);
      }
      /** Per row, the ones whose keys it took: a list through `rest`. */
      const first = new Int32Array(written.length).fill(-1);
      const leavers: number[] = [];
      const rest: number[] = [];
      for (const [place, { parents }] of written.entries())
        for (const check of parents) {
          if (!acts(check)) continue;
          const holder = await holders.of(check, check.key);
          if (holder === Infinity) continue;
          const taker = placeOf.get(holder);
          if (taker !== undefined) {
            leavers.push(place);
            rest.push(first[taker] ?? -1);
            first[taker] = leavers.length - 1;
          } else if (check.next === null || ids[place] === -1 || holder < need(ids[place]))
            // An inserted row, which has no place here.
            throw new EarlyInsertRefusal(need(catalog.table(check.parentTableId)));
        }
      const order = new Int32Array(written.length);
      let count = 0;
      /** 1: waits for a row it took a key from; 2: has its turn. */
      const state = new Uint8Array(written.length);
      const waiting: number[] = [];
      for (let place = 0; place < written.length; place++) {
        const pause = pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal });
        if (pause !== undefined) await pause;
        if (state[place] !== 0) continue;
        waiting.push(place);
        for (let row = waiting.at(-1); row !== undefined; row = waiting.at(-1)) {
          state[row] = 1;
          const at = first[row] ?? -1;
          if (at < 0) {
            state[row] = 2;
            order[count++] = row;
            waiting.pop();
            continue;
          }
          first[row] = need(rest[at]);
          const leaver = need(leavers[at]);
          if (state[leaver] === 1) throw refused(need(need(written[leaver]).parents[0]));
          if (state[leaver] === 0) waiting.push(leaver);
        }
      }
      return order;
    });
  }

  /**
   * Refuses a statement (a MERGE) that deleted a row and gave its key to another one, where an
   * action has to find the children of the deleted row by that key: those of the other row will
   * hold it too. RESTRICT refuses it here by its own rule, for the same reason; NO ACTION accepts
   * it. Of `checks`, no change of a key has reached the children yet: afterwards, children that hold
   * such a key came with the row that took it, and the actions of the deleted row pass them over.
   */
  async #refuseReusedKeys(checks: readonly ParentCheck[]): Promise<void> {
    for (const check of checks) {
      const { parentTableId, indexId, next } = check;
      if (next !== null || !this.#tableHasStatementInserts(parentTableId)) continue;
      const pause = pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal });
      if (pause !== undefined) await pause;
      const view = this.current();
      if (!(await this.#keyIsLive(check, view))) continue;
      for (const { child, fk } of keysOfParent(this.tx.catalog, parentTableId)) {
        if (fk.parentIndexId !== indexId || fk.onDelete === "noAction") continue;
        const key = childKey({ child, fk });
        const { rows, release } = await this.#children(key, check, view, () =>
          this.keyIndex(nonUnique(key.support), view.internalTable(child.id)),
        );
        const { length } = rows;
        release();
        if (length === 0) continue;
        if (this.triggers !== undefined)
          throw new ActionsTogetherError("a deleted key is held by another row", true);
        // A row that breaks a unique key is refused for that.
        await this.#verify(this.suspects, []).catch(this.#checkRefusal);
        if (fk.onDelete === "restrict") throw this.#refusal(key, check);
        throw reusedKeyRefusal(need(this.tx.catalog.table(parentTableId)), child);
      }
    }
  }

  /**
   * Refuses a statement that gives the key of one row to another where a changed key comes back to
   * itself through foreign keys, as in `id INT PRIMARY KEY REFERENCES p (id)`: what followed the one
   * row could not be told from what is to follow the other. PostgreSQL refuses it too, as it has no
   * order of the rows for such a key.
   */
  async #refuseCircles(): Promise<void> {
    const moved = new Set<number>();
    for (const { indexId, next } of this.parentChecks) if (next !== null) moved.add(indexId);
    if (moved.size === 0 || !actionPlan(this.tx.catalog, [], moved).circles) return;
    const held = await this.#heldKey();
    if (held === null) return;
    throw new UniqueViolationError(
      held.parentTableId,
      held.indexId,
      held.key,
      uniqueViolationNames(this.catalog, held.parentTableId, held.indexId),
    );
  }

  /**
   * Refuses the statement if its actions may write one column of a child row over two paths
   * (crossed-keys.ts). `written`: the rows it wrote itself, before the first action has run.
   */
  refuseCrossed(written: readonly References[]): MaybePromise<void> {
    return this.guard(() => this.#refuseCrossed(written.flatMap(({ parents }) => parents)));
  }

  async #refuseCrossed(checks: readonly ParentCheck[]): Promise<void> {
    const first = checks.find(({ next }) => next !== null);
    if (first === undefined) return;
    // (A single row has one order.)
    if (checks.every(({ next, place }) => next === null || place === first.place)) return;
    if (!doKeysShare(this.tx.catalog)) return;
    /** By the changed key. */
    const rows = new Map<number, ParentCheck[]>();
    const writes = new Set<(columnId: number) => boolean>();
    for (const check of checks) {
      if (check.next === null) continue;
      writes.add(check.next.assigns);
      const same = rows.get(check.indexId);
      if (same === undefined) rows.set(check.indexId, [check]);
      else same.push(check);
    }
    const table = need(this.tx.catalog.table(first.parentTableId));
    const changed = new Set(
      table.indexes.flatMap(({ id, columnIds }) =>
        rows.has(id) ? columnIds.filter((one) => [...writes].some((assigns) => assigns(one))) : [],
      ),
    );
    for (const keys of crossedKeys(this.tx.catalog, table, changed)) {
      const isTaken = keys.row !== null && (await this.#heldKey(rows.get(keys.row) ?? [])) !== null;
      if (keys.row !== null && !isTaken) continue;
      // A row that breaks a unique key is refused for that.
      await this.#verify(this.suspects, []).catch(this.#checkRefusal);
      throw crossedKeysRefusal(table, keys, isTaken);
    }
  }

  /** The first changed key that another row holds now. */
  async #heldKey(checks: readonly ParentCheck[] = this.parentChecks): Promise<ParentCheck | null> {
    const view = this.current();
    for (const check of checks) {
      if (check.next === null) continue;
      const pause = pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal });
      if (pause !== undefined) await pause;
      if (await this.#keyIsLive(check, view)) return check;
    }
    return null;
  }

  /**
   * The actions in order, for a statement that also gave the key of one row to another: one by one,
   * a child that followed its parent to that key would then follow the row that had it. So all
   * children that follow are found in one view, before any of them changes. PostgreSQL ends with
   * the same rows where it updates the rows in an order that its unique keys allow, and then deletes.
   */
  async #followsFirst(): Promise<void> {
    const { parents, children } = this.#take();
    this.#uniqueLater = true;
    await this.#follow(parents.filter(({ next }) => next !== null));
    const followed = this.#take();
    const left = parents.filter(({ next }) => next === null);
    await this.#inOrder(null, false, [{ parents: left, children, sorted: false }, followed]);
  }

  /** Back to where the undo log had `length` entries, after a refusal. */
  async #undoActions(length: number): Promise<void> {
    await this.tx.undoToAsync(length);
    this.#checkNotEnded();
    this.#state = "open";
  }

  /** The actions of many rows at a time, round by round, but for the keys `asked` already. */
  async #rounds(asked: ReadonlySet<number> | null = null): Promise<void> {
    while (this.parentChecks.length > 0 || this.triggers?.pending === true) {
      if (this.triggers?.pending === true) await this.triggers.run();
      const round = this.parentChecks.splice(0);
      await this.#refuseReusedKeys(round);
      const follows = round.filter((check) => check.next !== null);
      if (follows.length > 0) await this.#follow(follows);
      if (follows.length < round.length)
        await this.#deleted(
          round.filter((check) => check.next === null),
          asked,
        );
    }
  }

  /**
   * The actions as PostgreSQL runs them: parent row by parent row, of each its foreign keys in the
   * order they were made. What an action's writes call for waits behind all that is asked already.
   * With `only`, the other foreign keys are passed over. `isRefused`: some rule refuses the
   * statement. `queue`: what the statement, and then each action, queued.
   */
  async #inOrder(
    only: ReadonlySet<number> | null,
    isRefused = false,
    queue: References[] = [this.#take()],
  ): Promise<void> {
    const [own] = queue;
    // (The walk meets what it adds.)
    for (const item of queue) {
      // (The statement's own were looked at before the first action.)
      if (item !== own) await this.#refuseReusedKeys(item.parents);
      // No action changes what another one finds: rows of both kinds go together.
      const parts = isRefused && only !== null ? [item] : await this.#byKind(item);
      for (const part of parts) await this.#turn(part, only, isRefused, (next) => queue.push(next));
      item.parents = [];
      item.children = [];
    }
  }

  /**
   * The rows of `item` in their order, cut where rows that left follow on rows that were written, or
   * the other way round.
   */
  async #byKind(item: References): Promise<References[]> {
    const { parents, children, sorted } = item;
    const left = parents.filter((check) => check.next === null);
    if (left.length === 0 || (left.length === parents.length && children.length === 0))
      return [item];
    if (!sorted)
      await sortReferences(item, this.#signal === undefined ? undefined : { signal: this.#signal });
    const parts: References[] = [];
    for (let parent = 0, child = 0; parent < parents.length || child < children.length;) {
      const from = { parent, child };
      // Of one row, what it was written with comes first.
      const isLeft = (): boolean =>
        parents[parent]?.next === null &&
        (parents[parent]?.place ?? 0) < (children[child]?.place ?? Infinity);
      if (isLeft()) while (isLeft()) parent++;
      else
        while (!isLeft() && (parent < parents.length || child < children.length))
          if ((parents[parent]?.place ?? Infinity) <= (children[child]?.place ?? Infinity))
            parent++;
          else child++;
      parts.push({
        parents: parents.slice(from.parent, parent),
        children: children.slice(from.child, child),
        sorted: true,
      });
    }
    return parts;
  }

  /**
   * One item of the queue: the keys that changed with the references their rows hold, then the
   * rows that left.
   *
   * The latter in memory-bounded chunks: for each chunk of parent rows, looks up matching children once per
   * key on the current view, simulates PostgreSQL's exact row-by-row order in memory (filtering rows
   * already deleted earlier in the chunk, stopping on the first violation or on any write that could
   * fail or alias an earlier write in the chunk), and applies the chunk's proven-independent writes
   * together while preserving PostgreSQL's exact FIFO queue order for grandchildren.
   */
  async #turn(
    item: References,
    only: ReadonlySet<number> | null,
    isRefused: boolean,
    later: (next: References) => void,
  ): Promise<void> {
    // No action changes what another one finds: rows of both kinds go together, and fewer of them
    // after each refusal.
    if (isRefused && only !== null) {
      await this.#updated(item, only, true, later);
      return;
    }
    const readerOf = this.#readers();
    const parentReaderOf = this.#parentReaders();
    const signalOpt = this.#signal === undefined ? undefined : { signal: this.#signal };
    const budget = this.tx.hooks.shared.budget;
    const constants = new Map<ChildKey, readonly Cell[]>();
    const valuesFor = (key: ChildKey, check: ParentCheck): readonly Cell[] | null => {
      if (key.fk.onDelete === "cascade") return null;
      if (key.fk.onDelete === "setNull") {
        let values = constants.get(key);
        if (values === undefined) {
          values = need(this.#sameForEveryChild(key.child, key.fk, "setNull", []));
          constants.set(key, values);
        }
        return values;
      }
      return this.#sameForEveryChild(key.child, key.fk, key.fk.onDelete, [check]);
    };
    const written = (): void => {
      const next = this.takeReferences();
      if (next !== null) later(next);
    };
    const isParentKeyLive = (
      key: OrderedKey,
      check: ParentCheck,
      view: SnapshotImpl,
      parentHasInserts: boolean,
    ): MaybePromise<boolean> => {
      if (!parentHasInserts && key.parentIndexUnique) return false;
      const reader = parentReaderOf(check.parentTableId, check.indexId, view);
      if (reader === null) return false;
      try {
        const count = reader.countRange(check.key, 0, check.key.length);
        return count instanceof Promise ? count.then((n) => n > 0, this.#checkRefusal) : count > 0;
      } catch (error) {
        return this.#checkRefusal(error);
      }
    };
    const computeKeyBounds = (
      left: readonly ParentCheck[],
      from: number,
      to: number,
      indexId: number,
    ): [Uint8Array | null, Uint8Array | null] => {
      let low: Uint8Array | null = null;
      let high: Uint8Array | null = null;
      for (let at = from; at < to; at++) {
        const check = need(left[at]);
        if (check.indexId !== indexId) continue;
        const k = check.key;
        if (low === null || compareBytes(k, 0, k.length, low, 0, low.length) < 0) low = k;
        if (high === null || compareBytes(k, 0, k.length, high, 0, high.length) > 0) high = k;
      }
      return [low, high];
    };
    // Direct single-row execution from key `fromKey` onwards on `this.current()`.
    const runRowDirect = async (
      left: readonly ParentCheck[],
      from: number,
      to: number,
      keys: readonly OrderedKey[],
      fromKey: number,
    ): Promise<void> => {
      for (let j = fromKey; j < keys.length; j++) {
        const key = need(keys[j]);
        const check = findRowCheck(left, from, to, key.fk.parentIndexId);
        if (check === undefined) continue;
        const view = this.current();
        const looked = this.#childHolders(
          key,
          check.key,
          view,
          key.invalid ? null : readerOf(key, view),
        );
        const held = looked instanceof Promise ? await looked : looked;
        const rows = isHeldResult(held) ? held.value : held;
        try {
          if (rows.length === 0) continue;
          const live = isParentKeyLive(
            key,
            check,
            this.current(),
            this.#tableHasStatementInserts(check.parentTableId),
          );
          if (live instanceof Promise ? await live : live) continue;
          if (key.asks) throw this.#refusal(key, check);
          const values = valuesFor(key, check);
          await this.#narrowing(rows.length, rows.length, rows.length, (from, to) =>
            this.#act(key, rows.slice(from, to), values),
          );
          if (key.fk.onDelete === "setDefault") await this.#defaultLeft(key, need(values), [check]);
          written();
        } finally {
          if (isHeldResult(held)) held.release();
        }
      }
    };

    const follows: ParentCheck[] = [];
    const left: ParentCheck[] = [];
    for (const check of item.parents) {
      if (check.next !== null) follows.push(check);
      else left.push(check);
    }
    if (follows.length + item.children.length > 0)
      await this.#updated({ ...item, parents: follows }, only, isRefused, later);
    const [first] = left;
    if (first === undefined) return;
    if (!item.sorted) {
      let sorted = true;
      for (let k = 1; k < left.length; k++) {
        if ((k & 4095) === 0) {
          const p = pauseIfDue(signalOpt);
          if (p !== undefined) await p;
        }
        if ((left[k - 1]?.place ?? 0) > (left[k]?.place ?? 0)) {
          sorted = false;
          break;
        }
      }
      if (!sorted) {
        if (left.length <= 4096) {
          left.sort((a, b) => a.place - b.place);
        } else {
          // Checks arrive index-by-index in ascending runs of places: partition by indexId and merge
          // in O(N) when temporary references fit the budget, else sort in-place in slices.
          const mergeBytes = left.length * 8;
          if (this.#takeScratch(mergeBytes)) {
            try {
              const byIndex = new Map<number, ParentCheck[]>();
              for (let k = 0; k < left.length; k++) {
                if ((k & 4095) === 0) {
                  const p = pauseIfDue(signalOpt);
                  if (p !== undefined) await p;
                }
                const check = need(left[k]);
                let bucket = byIndex.get(check.indexId);
                if (bucket === undefined) byIndex.set(check.indexId, (bucket = []));
                bucket.push(check);
              }
              const buckets = [...byIndex.values()];
              for (const bucket of buckets) {
                let bucketSorted = true;
                for (let k = 1; k < bucket.length; k++) {
                  if ((k & 4095) === 0) {
                    const p = pauseIfDue(signalOpt);
                    if (p !== undefined) await p;
                  }
                  if ((bucket[k - 1]?.place ?? 0) > (bucket[k]?.place ?? 0)) {
                    bucketSorted = false;
                    break;
                  }
                }
                if (!bucketSorted)
                  await sortInSlices(bucket, (a, b) => a.place - b.place, signalOpt);
              }
              if (buckets.length === 1) {
                const onlyBucket = need(buckets[0]);
                for (let k = 0; k < onlyBucket.length; k++) left[k] = need(onlyBucket[k]);
              } else {
                const cursors = new Int32Array(buckets.length);
                for (let out = 0; out < left.length; out++) {
                  if ((out & 4095) === 0) {
                    const p = pauseIfDue(signalOpt);
                    if (p !== undefined) await p;
                  }
                  let best = -1;
                  let bestPlace = Infinity;
                  for (let b = 0; b < buckets.length; b++) {
                    const pos = cursors[b] ?? 0;
                    const bucket = need(buckets[b]);
                    if (pos < bucket.length) {
                      const { place } = need(bucket[pos]);
                      if (place < bestPlace) {
                        bestPlace = place;
                        best = b;
                      }
                    }
                  }
                  const chosen = need(buckets[best]);
                  const pos = cursors[best] ?? 0;
                  left[out] = need(chosen[pos]);
                  cursors[best] = pos + 1;
                }
              }
            } finally {
              budget.free(mergeBytes);
            }
          } else {
            await sortInSlices(left, (a, b) => a.place - b.place, signalOpt);
          }
        }
      }
    }
    const parentTableId = first.parentTableId;
    const parentDef = need(this.tx.catalog.table(parentTableId));
    const rawKeys = keysOfParent(this.tx.catalog, parentTableId)
      .filter(({ fk }) => only?.has(fk.id) !== false)
      .map(childKey);
    if (rawKeys.length === 0) return;
    const byChild = new Map<number, ForeignKeyDef[]>();
    for (const { child, fk } of rawKeys) {
      let list = byChild.get(child.id);
      if (list === undefined) byChild.set(child.id, (list = []));
      list.push(fk);
    }
    const keys: OrderedKey[] = rawKeys.map((ck) => {
      const parentIndex = parentDef.indexes.find((idx) => idx.id === ck.fk.parentIndexId);
      const mode = ck.fk.onDelete;
      const isSelfRef = ck.child.id === parentTableId;
      return {
        ...ck,
        covering: ck.support.columnIds.length > ck.fk.columnIds.length,
        invalid: this.tx.catalog.index(ck.support.id)?.invalid === true,
        asks: mode === "restrict" || mode === "noAction",
        leavesNull: leavesNull(ck),
        canBatchSetNull:
          !isSelfRef && canBatchSetNull(ck.child, ck.fk, byChild.get(ck.child.id) ?? []),
        parentIndexUnique: parentIndex?.unique === true && parentIndex.invalid !== true,
        childHasRefs: followersOf(this.tx.catalog, ck.child.id).length > 0,
        isSelfRef,
      };
    });

    let parentHasInserts = this.#tableHasStatementInserts(parentTableId);

    // ── Fast path: every key only asks (or always refuses NOT NULL). Nothing can write. ──
    if (keys.every((k) => k.asks || k.leavesNull)) {
      for (let pos = 0; pos < left.length;) {
        const pause = pauseIfDue(signalOpt);
        if (pause !== undefined) await pause;
        this.#signal?.throwIfAborted();
        let end = pos;
        let chunkRows = 0;
        while (end < left.length && chunkRows < MEMORY_CHUNK_ROWS) {
          const place = left[end]?.place;
          while (left[end]?.place === place) end++;
          chunkRows++;
        }
        if (chunkRows === 1) {
          await runRowDirect(left, pos, end, keys, 0);
          pos = end;
          continue;
        }
        // (The next call of `current` may release it: none before the chunk is done.)
        const view = this.current();
        // The first parent row a key refuses, as its checks `left[bestFrom … bestTo)`: a later
        // key is asked of the rows before it alone. (Walked again for each key: no list of rows.)
        let bestRow = chunkRows;
        let bestFrom = end;
        let bestTo = end;
        let bestKeyIndex = -1;
        let bestCheck: ParentCheck | null = null;
        for (let keyIdx = 0; keyIdx < keys.length && bestRow > 0; keyIdx++) {
          const key = need(keys[keyIdx]);
          const reader = key.invalid ? null : readerOf(key, view);
          const pruneRuns = reader !== null && !key.covering && bestRow > 1 && reader.hasRuns();
          if (pruneRuns) {
            const [low, high] = computeKeyBounds(left, pos, bestFrom, key.fk.parentIndexId);
            reader.skipRunsOutside(low, high);
          }
          try {
            for (let i = 0, from = pos, to = pos; from < bestFrom; i++, from = to) {
              const place = left[from]?.place;
              while (left[to]?.place === place) to++;
              if ((i & (PAUSE_CHECK_STRIDE - 1)) === PAUSE_CHECK_STRIDE - 1) {
                const p = pauseIfDue(signalOpt);
                if (p !== undefined) await p;
                this.#signal?.throwIfAborted();
              }
              const check = findRowCheck(left, from, to, key.fk.parentIndexId);
              if (check === undefined) continue;
              const looked = this.#childHolders(key, check.key, view, reader);
              const held = looked instanceof Promise ? await looked : looked;
              let hasChild: boolean;
              if (isHeldResult(held)) {
                hasChild = held.value.length > 0;
                held.release();
              } else {
                hasChild = held.length > 0;
              }
              if (!hasChild) continue;
              const live = isParentKeyLive(key, check, view, parentHasInserts);
              if (live instanceof Promise ? await live : live) continue;
              bestRow = i;
              bestFrom = from;
              bestTo = to;
              bestKeyIndex = keyIdx;
              bestCheck = check;
              break;
            }
          } finally {
            if (pruneRuns) reader.skipRunsOutside(null, null);
          }
        }
        if (bestCheck !== null) {
          if (VERIFY_CACHED_BYTES) deleteOrderWork.askOnlyBatched++;
          const bestKey = need(keys[bestKeyIndex]);
          if (bestKey.asks) throw this.#refusal(bestKey, bestCheck);
          await runRowDirect(left, bestFrom, bestTo, keys, bestKeyIndex);
        }
        pos = end;
      }
      return;
    }

    // ── General path: at least one key writes (CASCADE / SET NULL / SET DEFAULT). ──
    const perKeyCap = Math.max(64, Math.floor(IN_ORDER_CHUNK_CHILDREN / Math.max(1, keys.length)));
    const maxChunkParents = Math.min(MEMORY_CHUNK_ROWS >>> 1, perKeyCap);
    let adaptiveCap = maxChunkParents;
    /** A chunk's lists: where its rows and each key's children begin, and `children` of each. */
    const chunkBytes = (rows: number, children: number): number =>
      (1 + keys.length) * (rows + 1) * 4 + keys.length * (rows + children * 24) + 512;
    for (let pos = 0; pos < left.length;) {
      const pause = pauseIfDue(signalOpt);
      if (pause !== undefined) await pause;
      this.#signal?.throwIfAborted();
      parentHasInserts = this.#tableHasStatementInserts(parentTableId);
      // Self-referencing delete when the parent table received inserts in this statement can
      // change `#isParentKeyLive` for a later parent row in the same chunk: step row by row.
      if (parentHasInserts && keys.some((k) => k.isSelfRef)) {
        let to = pos;
        const place = left[pos]?.place;
        while (left[to]?.place === place) to++;
        await runRowDirect(left, pos, to, keys, 0);
        pos = to;
        continue;
      }
      // Count up to `adaptiveCap` parent rows in this chunk.
      let chunkRows = 0;
      let scan = pos;
      while (scan < left.length && chunkRows < adaptiveCap) {
        const place = left[scan]?.place;
        while (left[scan]?.place === place) scan++;
        chunkRows++;
      }
      if (chunkRows <= 1) {
        await runRowDirect(left, pos, scan, keys, 0);
        pos = scan;
        continue;
      }
      // All of the chunk's lists are charged before its first lookup; a smaller chunk where they
      // do not fit now, down to a single row, which keeps none.
      let keyCap = perKeyCap;
      let chargedBytes = chunkBytes(chunkRows, keyCap);
      while (chunkRows > 1 && !this.#takeScratch(chargedBytes)) {
        chunkRows >>>= 1;
        keyCap = Math.max(chunkRows, keyCap >>> 1);
        chargedBytes = chunkBytes(chunkRows, keyCap);
      }
      if (chunkRows <= 1) {
        let to = pos;
        const place = left[pos]?.place;
        while (left[to]?.place === place) to++;
        await runRowDirect(left, pos, to, keys, 0);
        pos = to;
        continue;
      }
      try {
        const rowStarts = new Int32Array(chunkRows + 1);
        let cur = pos;
        for (let i = 0; i < chunkRows; i++) {
          rowStarts[i] = cur;
          const place = left[cur]?.place;
          while (left[cur]?.place === place) cur++;
        }
        rowStarts[chunkRows] = cur;

        // Phase 1: Batch lookup of all keys in this chunk against one snapshot.
        const view = this.current();
        const keyRows: number[][] = keys.map(() => []);
        const keyOffsets: Int32Array[] = keys.map(() => new Int32Array(chunkRows + 1));
        const liveCache = parentHasInserts ? new Map<number, Uint8Array>() : null;
        let activeRows = chunkRows;

        for (let j = 0; j < keys.length && activeRows > 0; j++) {
          const key = need(keys[j]);
          const rowsOut = need(keyRows[j]);
          const offs = need(keyOffsets[j]);
          const reader = key.invalid ? null : readerOf(key, view);
          let keyBuffered = 0;
          const pruneRuns = reader !== null && !key.covering && activeRows > 1 && reader.hasRuns();
          if (pruneRuns) {
            const [low, high] = computeKeyBounds(
              left,
              pos,
              rowStarts[activeRows] ?? cur,
              key.fk.parentIndexId,
            );
            reader.skipRunsOutside(low, high);
          }
          try {
            for (let i = 0; i < activeRows; i++) {
              if ((i & (PAUSE_CHECK_STRIDE - 1)) === PAUSE_CHECK_STRIDE - 1) {
                const p = pauseIfDue(signalOpt);
                if (p !== undefined) await p;
                this.#signal?.throwIfAborted();
              }
              offs[i] = rowsOut.length;
              const check = findRowCheck(
                left,
                rowStarts[i] ?? 0,
                rowStarts[i + 1] ?? 0,
                key.fk.parentIndexId,
              );
              if (check === undefined) continue;
              const looked = this.#childHolders(key, check.key, view, reader);
              const held = looked instanceof Promise ? await looked : looked;
              const foundRows = isHeldResult(held) ? held.value : held;
              try {
                if (foundRows.length === 0) continue;
                let live = false;
                if (liveCache !== null || !key.parentIndexUnique) {
                  let states = liveCache?.get(key.fk.parentIndexId);
                  if (states === undefined && liveCache !== null) {
                    states = new Uint8Array(chunkRows);
                    liveCache.set(key.fk.parentIndexId, states);
                  }
                  const cached = states?.[i] ?? 0;
                  if (cached === 0) {
                    const checked = isParentKeyLive(key, check, view, parentHasInserts);
                    live = checked instanceof Promise ? await checked : checked;
                    if (states !== undefined) states[i] = live ? 2 : 1;
                  } else {
                    live = cached === 2;
                  }
                }
                if (live) continue;
                // (The first row runs by itself where its own children are too many.)
                if (keyBuffered + foundRows.length > keyCap) {
                  activeRows = i;
                  if (VERIFY_CACHED_BYTES && i > 0) deleteOrderWork.chunkShrunk++;
                  break;
                }
                keyBuffered += foundRows.length;
                for (const rowId of foundRows) rowsOut.push(rowId);
              } finally {
                if (isHeldResult(held)) held.release();
              }
            }
            offs[activeRows] = rowsOut.length;
          } finally {
            if (pruneRuns) reader.skipRunsOutside(null, null);
          }
        }

        if (activeRows === 0) {
          const firstEnd = rowStarts[1] ?? pos;
          budget.free(chargedBytes);
          chargedBytes = 0;
          await runRowDirect(left, pos, firstEnd, keys, 0);
          pos = firstEnd;
          // (What the keys before it found was found in vain: as for a chunk cut short, below.)
          adaptiveCap = Math.min(maxChunkParents, 2);
          continue;
        }

        // Phase 2: Simulate PostgreSQL's exact row-by-row order across `0 .. activeRows - 1`.
        const deletedInChunk = new Map<number, Set<number>>();
        const pendingDeletes = new Map<number, number[]>();
        const updatedInChunk = new Map<number, Set<number>>();
        const pendingUpdates = new Map<OrderedKey, number[]>();
        const deleteSeq = new Map<number, Map<number, number>>();
        const updateSeq = new Map<number, Map<number, number>>();
        let nextSeq = 0;
        let totalPending = 0;
        let barrier: { readonly i: number; readonly j: number } | null = null;
        const liveBuf: number[] = [];

        sim: for (let i = 0; i < activeRows; i++) {
          if ((i & 255) === 255) {
            const p = pauseIfDue(signalOpt);
            if (p !== undefined) await p;
            this.#signal?.throwIfAborted();
          }
          for (let j = 0; j < keys.length; j++) {
            const offs = need(keyOffsets[j]);
            const start = offs[i] ?? 0;
            const end = offs[i + 1] ?? 0;
            if (start === end) continue;
            const key = need(keys[j]);
            const rowsOut = need(keyRows[j]);
            const tableId = key.child.id;
            const delSet = deletedInChunk.get(tableId);
            liveBuf.length = 0;
            if (delSet === undefined) {
              for (let k = start; k < end; k++) liveBuf.push(need(rowsOut[k]));
            } else {
              for (let k = start; k < end; k++) {
                const rowId = need(rowsOut[k]);
                if (!delSet.has(rowId)) liveBuf.push(rowId);
              }
              if (VERIFY_CACHED_BYTES && liveBuf.length < end - start)
                deleteOrderWork.inChunkFiltered++;
            }
            if (liveBuf.length === 0) continue;

            if (key.asks) {
              const check = need(
                findRowCheck(left, rowStarts[i] ?? 0, rowStarts[i + 1] ?? 0, key.fk.parentIndexId),
              );
              throw this.#refusal(key, check);
            }
            if (key.fk.onDelete === "cascade") {
              const updSet = updatedInChunk.get(tableId);
              if (updSet !== undefined) {
                let hitsUpdated = false;
                for (const rowId of liveBuf) {
                  if (updSet.has(rowId)) {
                    hitsUpdated = true;
                    break;
                  }
                }
                if (hitsUpdated) {
                  barrier = { i, j };
                  break sim;
                }
              }
              let set = delSet;
              if (set === undefined) deletedInChunk.set(tableId, (set = new Set()));
              let list = pendingDeletes.get(tableId);
              if (list === undefined) pendingDeletes.set(tableId, (list = []));
              let seqMap = key.childHasRefs ? deleteSeq.get(tableId) : undefined;
              if (key.childHasRefs && seqMap === undefined)
                deleteSeq.set(tableId, (seqMap = new Map<number, number>()));
              for (const rowId of liveBuf) {
                if (set.has(rowId)) continue;
                set.add(rowId);
                list.push(rowId);
                totalPending++;
                seqMap?.set(rowId, nextSeq++);
              }
              continue;
            }
            if (key.canBatchSetNull) {
              let updSet = updatedInChunk.get(tableId);
              if (updSet !== undefined) {
                let hitsUpdated = false;
                for (const rowId of liveBuf) {
                  if (updSet.has(rowId)) {
                    hitsUpdated = true;
                    break;
                  }
                }
                if (hitsUpdated) {
                  barrier = { i, j };
                  break sim;
                }
              }
              if (updSet === undefined) updatedInChunk.set(tableId, (updSet = new Set()));
              let list = pendingUpdates.get(key);
              if (list === undefined) pendingUpdates.set(key, (list = []));
              let seqMap = key.childHasRefs ? updateSeq.get(tableId) : undefined;
              if (key.childHasRefs && seqMap === undefined)
                updateSeq.set(tableId, (seqMap = new Map<number, number>()));
              for (const rowId of liveBuf) {
                updSet.add(rowId);
                list.push(rowId);
                totalPending++;
                seqMap?.set(rowId, nextSeq++);
              }
              continue;
            }
            // SET NULL that can fail / shares a column / self-ref, or SET DEFAULT: flush prefix
            // and execute this action directly on `this.current()`.
            barrier = { i, j };
            break sim;
          }
        }

        // Phase 3: Release lookup scratch before write admission; retain only pending row-id charge.
        const nextPos =
          barrier === null ? (rowStarts[activeRows] ?? cur) : (rowStarts[barrier.i + 1] ?? cur);
        const barrierFrom = barrier === null ? 0 : (rowStarts[barrier.i] ?? pos);
        const barrierTo = barrier === null ? 0 : (rowStarts[barrier.i + 1] ?? pos);
        const pendingBytes = totalPending * 8;
        if (chargedBytes > pendingBytes) {
          budget.free(chargedBytes - pendingBytes);
          chargedBytes = pendingBytes;
        }
        // Release references to lookup arrays before awaiting writes.
        keyRows.length = 0;
        keyOffsets.length = 0;
        deletedInChunk.clear();
        updatedInChunk.clear();

        if (pendingDeletes.size > 0 || pendingUpdates.size > 0) {
          const chunkEmitted: ParentCheck[] = [];
          for (const [tableId, rowIds] of pendingDeletes) {
            const p = pauseIfDue(signalOpt);
            if (p !== undefined) await p;
            if (VERIFY_CACHED_BYTES) deleteOrderWork.batchedWrites++;
            sortAscendingIfNeeded(rowIds);
            this.#acted++;
            const def = need(this.tx.catalog.table(tableId));
            await new TableWriterImpl(this, def, { onRepeat: "first" }).applyDelete(rowIds);
            for (const emitted of this.parentChecks.splice(0)) chunkEmitted.push(emitted);
          }
          for (const [key, rowIds] of pendingUpdates) {
            const p = pauseIfDue(signalOpt);
            if (p !== undefined) await p;
            if (VERIFY_CACHED_BYTES) deleteOrderWork.batchedWrites++;
            sortAscendingIfNeeded(rowIds);
            await this.#act(key, rowIds, valuesFor(key, first));
            for (const emitted of this.parentChecks.splice(0)) chunkEmitted.push(emitted);
          }
          if (chunkEmitted.length > 0) {
            const seqOf = (check: ParentCheck): number =>
              (check.next !== null ? updateSeq : deleteSeq)
                .get(check.parentTableId)
                ?.get(check.place) ?? 0;
            chunkEmitted.sort((a, b) => seqOf(a) - seqOf(b));
            // Split into contiguous runs of (parentTableId, isFollow) so each queue item keeps
            // PostgreSQL's exact FIFO trigger order across tables and delete/update events.
            let runStart = 0;
            while (runStart < chunkEmitted.length) {
              const head = need(chunkEmitted[runStart]);
              const headFollow = head.next !== null;
              let runEnd = runStart + 1;
              while (runEnd < chunkEmitted.length) {
                const candidate = need(chunkEmitted[runEnd]);
                if (
                  candidate.parentTableId !== head.parentTableId ||
                  (candidate.next !== null) !== headFollow
                )
                  break;
                runEnd++;
              }
              later({
                parents:
                  runStart === 0 && runEnd === chunkEmitted.length
                    ? chunkEmitted
                    : chunkEmitted.slice(runStart, runEnd),
                children: [],
                sorted: true,
              });
              runStart = runEnd;
            }
          }
        }

        if (chargedBytes > 0) {
          budget.free(chargedBytes);
          chargedBytes = 0;
        }

        if (barrier !== null) {
          if (VERIFY_CACHED_BYTES) deleteOrderWork.barriers++;
          await runRowDirect(left, barrierFrom, barrierTo, keys, barrier.j);
        }
        // A chunk that was cut short, by its children or by a barrier, looked up rows in vain:
        // the next one takes twice what this one ran, so all of them look up a few times the rows.
        const ran = barrier === null ? activeRows : barrier.i + 1;
        adaptiveCap = Math.min(maxChunkParents, (ran < chunkRows ? ran : adaptiveCap) * 2);
        pos = nextPos;
      } finally {
        if (chargedBytes > 0) budget.free(chargedBytes);
      }
    }
  }

  /**
   * The turns of rows whose keys changed or left, and of the references rows hold: of one row what
   * its keys call for, key by key, then its own references. As many rows at a time as are not
   * refused, and down to the one that is: `isRefused` says that there is one. (Rows that left come
   * here with it alone, and with `only`: `#turn`.)
   */
  async #updated(
    { parents, children, sorted }: References,
    only: ReadonlySet<number> | null,
    isRefused: boolean,
    later: (next: References) => void,
  ): Promise<void> {
    const signalOpt = this.#signal === undefined ? undefined : { signal: this.#signal };
    if (!sorted) await sortReferences({ parents, children }, signalOpt);
    /** Where each row's changed keys and references begin. */
    const starts: Array<{ readonly parent: number; readonly child: number }> = [];
    for (let parent = 0, child = 0; ;) {
      starts.push({ parent, child });
      const place = Math.min(
        parents[parent]?.place ?? Infinity,
        children[child]?.place ?? Infinity,
      );
      if (place === Infinity) break;
      while (parents[parent]?.place === place) parent++;
      while (children[child]?.place === place) child++;
    }
    const rows = starts.length - 1;
    // (With no `only`, an action may change what another finds: rows together would hide it.)
    const most = !isRefused ? rows : only === null ? 1 : REPLAY_ROWS;
    await this.#narrowing(rows, isRefused ? Math.min(most, 64) : most, most, async (from, to) => {
      const { parent, child } = need(starts[from]);
      const end = need(starts[to]);
      const turns: RowTurn[] | null = to - from > 1 ? [] : null;
      const next: References[] = [];
      const wrote = (): void => {
        const references = this.takeReferences();
        if (references !== null) next.push(references);
      };
      const mine = parents.slice(parent, end.parent);
      const left = mine.filter((check) => check.next === null);
      if (left.length < mine.length)
        await this.#follow(
          left.length === 0 ? mine : mine.filter((check) => check.next !== null),
          only,
          turns,
          wrote,
        );
      if (left.length > 0) await this.#left(left, only, turns, wrote);
      await this.#verify([], children.slice(child, end.child)).catch(this.#checkRefusal);
      if (turns === null) for (const one of next) later(one);
      else if (next.length > 0) later(await inTurns(next, turns, signalOpt));
    });
  }

  /**
   * What the foreign keys of rows that left call for, key by key, where no action changes what
   * another one finds. `turns` and `wrote` are `#follow`'s.
   */
  async #left(
    checks: readonly ParentCheck[],
    only: ReadonlySet<number> | null,
    turns: RowTurn[] | null,
    wrote: () => void,
  ): Promise<void> {
    const readerOf = this.#readers();
    const keys = [...new Set(checks.map(({ parentTableId }) => parentTableId))]
      .flatMap((parentId) => keysOfParent(this.tx.catalog, parentId))
      .filter(({ fk }) => only?.has(fk.id) !== false)
      .map(childKey);
    const done = new Set<ChildKey>();
    for (const [at, key] of keys.entries()) {
      if (done.has(key)) continue;
      const { child, fk } = key;
      // A row that two CASCADE keys reach is deleted in the turn of the first parent row.
      const same =
        turns !== null && fk.onDelete === "cascade"
          ? keys.filter((other) => other.child.id === child.id && other.fk.onDelete === "cascade")
          : [key];
      const view = this.current();
      const rows = new Map<number, RowTurn>();
      for (const one of same) {
        done.add(one);
        const order = same.length === 1 ? at : keys.indexOf(one);
        for (const check of checks) {
          if (check.indexId !== one.fk.parentIndexId) continue;
          const pause = pauseIfDue(
            this.#signal === undefined ? undefined : { signal: this.#signal },
          );
          if (pause !== undefined) await pause;
          const { place } = check;
          const found = await this.#children(one, check, view, () => readerOf(one, view));
          try {
            if (found.rows.length === 0) continue;
            if (await this.#keyIsLive(check, view)) continue;
            if (one.fk.onDelete === "restrict" || one.fk.onDelete === "noAction")
              throw this.#refusal(one, check);
            for (const rowId of found.rows) {
              const earlier = rows.get(rowId);
              if (earlier !== undefined && earlier.place <= place) continue;
              rows.set(rowId, { tableId: child.id, rowId, place, key: order });
            }
          } finally {
            found.release();
          }
        }
      }
      if (rows.size === 0) continue;
      const ids = [...rows.keys()];
      const mine = checks.filter((check) => check.indexId === fk.parentIndexId);
      const values =
        fk.onDelete === "cascade"
          ? null
          : need(this.#sameForEveryChild(child, fk, fk.onDelete, mine));
      if (turns === null)
        await this.#narrowing(ids.length, ids.length, ids.length, (from, to) =>
          this.#act(key, ids.slice(from, to), values),
        );
      else {
        for (const turn of rows.values()) turns.push(turn);
        await this.#act(key, sortAscendingIfNeeded(ids), values);
      }
      if (fk.onDelete === "setDefault") await this.#defaultLeft(key, need(values), mine);
      wrote();
    }
  }

  /**
   * Runs `step` over `count` rows, `size` of them at first and up to `most` then. A refused step is
   * undone and made smaller, down to the first row that is refused: its refusal is thrown.
   */
  async #narrowing(
    count: number,
    size: number,
    most: number,
    step: (from: number, to: number) => Promise<void>,
  ): Promise<void> {
    /** Rows of the last refused step that are still to do: the refused one is among them. */
    let suspect = 0;
    for (let from = 0; from < count;) {
      const pause = pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal });
      if (pause !== undefined) await pause;
      const rows = Math.min(size, count - from);
      const undo = this.tx.undo.length;
      const waiting = this.unchecked();
      try {
        await step(from, from + rows);
      } catch (error) {
        const refusal = refused(error);
        if (rows === 1) throw refusal;
        this.#checkNotEnded();
        this.suspects.length = waiting.suspects;
        this.parentChecks.length = waiting.parents;
        this.childChecks.length = waiting.children;
        await this.#undoActions(undo);
        suspect = rows;
        size = rows >>> 1;
        continue;
      }
      from += rows;
      suspect = Math.max(0, suspect - rows);
      size = suspect > 0 ? Math.max(1, suspect >>> 1) : Math.min(most, size * 4);
    }
  }

  /**
   * Charges `bytes` of working memory `#inOrder` can do without: as any write's memory in a step
   * that holds them before they are allocated, but one that never waits. False when they are not
   * there at once.
   */
  #takeScratch(bytes: number): boolean {
    this.#checkOpen();
    const hooks = this.tx.hooks;
    const step = {};
    if (hooks.admitAtOnce?.(bytes, step) === false) return false;
    try {
      return hooks.shared.budget.allocate(bytes);
    } finally {
      hooks.stepStored?.(step);
    }
  }

  /** One parent-index reader per index while the view stands (`#inOrder`, `#deleted`). */
  #parentReaders(): (tableId: number, indexId: number, view: SnapshotImpl) => ViewIndex | null {
    let cachedView: SnapshotImpl | null = null;
    let mutation = -1;
    let readers: Map<number, ViewIndex | null> | null = null;
    return (tableId, indexId, current) => {
      if (current !== cachedView || mutation !== this.#acted) readers?.clear();
      cachedView = current;
      mutation = this.#acted;
      if (readers?.has(indexId) === true) return readers.get(indexId) ?? null;
      const parent = current.internalTable(tableId);
      const def = parent.def.indexes.find((index) => index.id === indexId);
      const reader = def === undefined ? null : this.keyIndex(nonUnique(def), parent);
      (readers ??= new Map()).set(indexId, reader);
      return reader;
    };
  }

  /** One reader per index of the caller's view, until an action writes. */
  #readers(): (key: ChildKey, view: SnapshotImpl) => ViewIndex {
    let cachedView: SnapshotImpl | null = null;
    let mutation = -1;
    const readers = new Map<number, ViewIndex>();
    return ({ child, support }, current) => {
      if (current !== cachedView || mutation !== this.#acted) readers.clear();
      cachedView = current;
      mutation = this.#acted;
      let reader = readers.get(support.id);
      if (reader === undefined) {
        reader = this.keyIndex(nonUnique(support), current.internalTable(child.id));
        readers.set(support.id, reader);
      }
      return reader;
    };
  }

  /** Writes of foreign-key actions so far (`#readers`). */
  #acted = 0;
  /** Whether the unique keys the actions write are checked at the end only (`#followsFirst`). */
  #uniqueLater = false;
  /**
   * Where rows took keys that others had yet to leave, and the statement is refused: per child
   * table the key that writes it, and the last row there was before (row ids ascend in the order of
   * writes). A later row followed its parent already: it stays, and may hold a unique key together
   * with one that is still to follow. Null for all other statements.
   */
  #moved: Map<number, { readonly keyId: number; last: number }> | null = null;

  /** Tables into which this statement has inserted at least one row (incrementally scanned). */
  #insertedTables: Set<number> | null = null;
  #insertedUndoSeen = -1;
  #insertedUndoRewrites = -1;

  #tableHasStatementInserts(tableId: number): boolean {
    const undo = this.tx.undo;
    if (
      this.#insertedUndoSeen < 0 ||
      this.#insertedUndoRewrites !== this.tx.undoRewrites ||
      undo.length < this.#insertedUndoSeen
    ) {
      this.#insertedTables = null;
      this.#insertedUndoSeen = this.#start;
      this.#insertedUndoRewrites = this.tx.undoRewrites;
    }
    for (; this.#insertedUndoSeen < undo.length; this.#insertedUndoSeen++) {
      const entry = undo[this.#insertedUndoSeen];
      if (entry?.kind === "rows") (this.#insertedTables ??= new Set()).add(entry.tableId);
    }
    return this.#insertedTables?.has(tableId) === true;
  }

  /** What `key` does to the children `rows`, whose parents left: `values` where it writes them. */
  async #act(
    key: ChildKey,
    rows: readonly number[],
    values: readonly Cell[] | null,
  ): Promise<void> {
    const { child, fk } = key;
    this.#acted++;
    const writer = new TableWriterImpl(this, child, { onRepeat: "first" }, true);
    if (fk.onDelete === "cascade") {
      await writer.applyDelete(rows);
      return;
    }
    const { suspects } = this.unchecked();
    await writer.applyUpdate(rows, fk.columnIds, need(values), true);
    await this.#uniqueAtOnce(suspects);
  }

  /**
   * The unique keys an action wrote since the mark: PostgreSQL refuses them before it asks what the
   * children's own rows call for.
   */
  async #uniqueAtOnce(from: number): Promise<void> {
    if (this.triggers !== undefined || this.#uniqueLater || this.suspects.length <= from) return;
    await this.#verify(this.suspects.splice(from), []).catch(this.#checkRefusal);
  }

  /** The refusal of RESTRICT (23001) or NO ACTION (23503): children still hold the key. */
  #refusal(
    { fk }: Pick<ChildKey, "fk">,
    { parentTableId, key }: ParentCheck,
    mode: ForeignKeyDef["onUpdate"] = fk.onDelete,
  ): Error {
    const names = foreignKeyViolationNames(this.catalog, parentTableId, fk.id);
    return mode === "restrict"
      ? new RestrictViolationError(parentTableId, fk.id, key, names)
      : new ForeignKeyViolationError(parentTableId, fk.id, "referenced", key, names);
  }

  /**
   * Children of a statement's changed parent keys follow them (see `#checkWritten`). One view serves
   * every child foreign key of the round: each child row's new reference
   * values are computed from the parents' original keys before any child is updated, and a row
   * that several foreign keys reach (sharing a column or not) is updated once, with all of them.
   *
   * For the rows' turns (`#updated`): with `turns` null, the checks are of one row and its keys act
   * in the order they were made; else `turns` gets the turn of every child row written. `wrote` is
   * called after each table's rows are.
   */
  async #follow(
    checks: readonly ParentCheck[],
    only: ReadonlySet<number> | null = null,
    turns?: RowTurn[] | null,
    wrote?: () => void,
  ): Promise<void> {
    const view = this.current();
    /** Child table → row id → column id → its new value. */
    type NewValues = Map<number, Cell>;
    const plans = new Map<number, Map<number, NewValues>>();
    /** Per child table, what SET DEFAULT wrote for which keys that left. */
    const defaults = new Map<number, Array<() => Promise<void>>>();
    /** A key of the one row that refuses it, after the ones before have acted. */
    let refusal: Error | null = null;
    const keys = [...new Set(checks.map(({ parentTableId }) => parentTableId))]
      .flatMap((parentId) => followersOf(this.tx.catalog, parentId))
      .filter(({ fk }) => only?.has(fk.id) !== false);
    for (const [at, reference] of keys.entries()) {
      if (refusal !== null) break;
      const { child, fk } = reference;
      const mine = checks.filter((check) => check.indexId === fk.parentIndexId);
      if (mine.length === 0) continue;
      const support = supportIndexOf(child, fk);
      const index =
        support === null ? null : this.keyIndex(nonUnique(support), view.internalTable(child.id));
      const scanned = support === null ? await this.#scanChildren(reference, mine) : null;
      const mode = this.runsReferentialActions ? updateAction(fk) : "follow";
      const same = this.#sameForEveryChild(child, fk, mode, mine);
      let moved = this.#moved?.get(child.id);
      if (this.#moved !== null && moved === undefined)
        this.#moved.set(child.id, (moved = { keyId: fk.id, last: lastRowId(view, child.id) }));
      // (What two keys write is not known by its place.)
      if (moved !== undefined && moved.keyId !== fk.id) moved.last = Infinity;
      if (mode === "setDefault" && this.triggers === undefined) {
        let asked = defaults.get(child.id);
        if (asked === undefined) defaults.set(child.id, (asked = []));
        asked.push(() => this.#defaultLeft(childKey(reference), need(same), mine));
      }
      for (const check of mine) {
        const pause = pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal });
        if (pause !== undefined) await pause;
        const { rows: children, release } =
          support === null
            ? { rows: scanned?.get(check) ?? [], release: () => undefined }
            : await this.#children({ child, fk, support }, check, view, () => need(index));
        try {
          if (children.length === 0) continue;
          if (mode === "restrict" || mode === "noAction") {
            // NO ACTION asks whether another row took the key; RESTRICT does not.
            if (mode === "noAction" && (await this.#keyIsLive(check, view))) continue;
            if (this.triggers !== undefined)
              throw new ActionsTogetherError("a changed key is still referenced", true);
            refusal = this.#refusal({ fk }, check, mode);
            if (turns !== null) throw refusal;
            break;
          }
          const parent = need(this.tx.catalog.table(check.parentTableId));
          const parentMeta = tableDefMeta(parent);
          const parentKey = need(parent.indexes.find(({ id }) => id === check.indexId));
          let rows = plans.get(child.id);
          if (rows === undefined) plans.set(child.id, (rows = new Map<number, NewValues>()));
          for (const rowId of children) {
            if (rowId > (moved?.last ?? Infinity)) continue;
            let columns = rows.get(rowId);
            if (columns === undefined) {
              rows.set(rowId, (columns = new Map() as NewValues));
              turns?.push({ tableId: child.id, rowId, place: check.place, key: at });
            }
            fk.columnIds.forEach((columnId, k) => {
              if (columns.has(columnId)) return; // a shared column: the same original key
              if (same !== null) {
                columns.set(columnId, need(same[k]));
                return;
              }
              const parentColumn = parentKey.columnIds[k];
              const parentIdx =
                parentColumn === undefined ? -1 : (parentMeta.indexById.get(parentColumn) ?? -1);
              columns.set(columnId, {
                vector: need(check.next?.vectors[parentIdx]),
                row: check.next?.row ?? 0,
              });
            });
          }
        } finally {
          release();
        }
      }
    }
    for (const [childId, rows] of plans) {
      const def = need(this.tx.catalog.table(childId));
      const writer = new TableWriterImpl(this, def, { onRepeat: "first" }, true);
      // Group rows that update the same set of columns so we batch updates per chunk instead of
      // running one TableWriterImpl + readRows + admitStep per child row.
      const groups = new Map<
        string,
        {
          readonly columnIds: number[];
          readonly rowIds: number[];
          readonly cols: Array<Array<{ readonly vector: Vector; readonly row: number }>>;
        }
      >();
      for (const [rowId, columns] of rows) {
        const columnIds = [...columns.keys()].sort((a, b) => a - b);
        const sig = columnIds.join(",");
        let group = groups.get(sig);
        if (group === undefined) {
          group = {
            columnIds,
            rowIds: [],
            cols: columnIds.map(() => []),
          };
          groups.set(sig, group);
        }
        group.rowIds.push(rowId);
        for (let k = 0; k < columnIds.length; k++) {
          need(group.cols[k]).push(need(columns.get(need(columnIds[k]))));
        }
      }
      this.#acted++;
      // (A default is one key for all: no row is still to leave it.)
      const unique = async (from: number): Promise<void> => {
        if (this.#moved === null || defaults.has(childId)) await this.#uniqueAtOnce(from);
      };
      const { suspects } = this.unchecked();
      for (const group of groups.values()) {
        const { rowIds, columnIds, cols } = group;
        if (turns !== null) await writer.applyFollowBatch(rowIds, columnIds, cols, true);
        else
          await this.#narrowing(rowIds.length, rowIds.length, rowIds.length, async (from, to) => {
            const { suspects } = this.unchecked();
            const values = cols.map((list) => list.slice(from, to));
            await writer.applyFollowBatch(rowIds.slice(from, to), columnIds, values, true);
            await unique(suspects);
          });
      }
      await unique(suspects);
      for (const ask of defaults.get(childId) ?? []) await ask();
      wrote?.();
    }
    if (refusal !== null) throw refusal;
  }

  /**
   * SET DEFAULT may write the very key that left. PostgreSQL asks at once whether a row still holds
   * it, as NO ACTION does.
   */
  async #defaultLeft(
    key: ChildKey,
    values: readonly Cell[],
    checks: readonly ParentCheck[],
  ): Promise<void> {
    const check = this.#keyAmong(values, checks);
    if (check === undefined) return;
    const view = this.current();
    const { rows, release } = await this.#children(key, check, view, () =>
      this.keyIndex(nonUnique(key.support), view.internalTable(key.child.id)),
    );
    const held = rows.length > 0;
    release();
    if (held && !(await this.#keyIsLive(check, view))) throw this.#refusal(key, check, "noAction");
  }

  /** The check, if there is one, of the key that `values` make. */
  #keyAmong(values: readonly Cell[], checks: readonly ParentCheck[]): ParentCheck | undefined {
    const key = byteString(
      this.#keyOf(
        values.map(({ vector }) => vector),
        0,
      ),
    );
    return checks.find((check) => byteString(check.key) === key);
  }

  #keyOf(columns: readonly Vector[], row: number): Uint8Array {
    const { keys } = this.tx.hooks;
    const encoded = encodeKeyBatch(
      "equality",
      columns.map((vector) => ({ vector, direction: "asc", nulls: "first" })),
      { length: row + 1, selection: null },
      keys,
      row,
    );
    if (!encoded.done && encoded.reason === "denied")
      throw new MemtableMemoryError(encoded.requiredBytes);
    return keys.key(0).slice();
  }

  /** What SET NULL and SET DEFAULT write, one value per column of `fk`; null for other modes. */
  #sameForEveryChild(
    child: TableDef,
    fk: ForeignKeyDef,
    mode: ForeignKeyDef["onUpdate"],
    checks: readonly ParentCheck[],
  ): readonly Cell[] | null {
    if (mode === "setNull")
      return fk.columnIds.map((columnId) => ({
        vector: nullVector(need(child.columns.find((column) => column.id === columnId)).type),
        row: 0,
      }));
    if (mode !== "setDefault") return null;
    const values = need(this.actions?.defaults.get(fk.id));
    const cells = values.map((vector) => ({ vector, row: 0 }));
    // Children moved to a key that leaves too meet the action again, or are refused: which of
    // them depends on the order of the parent rows.
    if (this.triggers !== undefined && this.#keyAmong(cells, checks) !== undefined)
      throw new ActionsTogetherError("the default is a key that leaves", true);
    return cells;
  }

  /**
   * Child row ids holding `keyBytes`: probes `reader` synchronously when valid, or scans the child
   * table when `key.invalid` is true. Valid hits return the array directly (no wrapper allocation).
   */
  #childHolders(
    key: {
      readonly child: TableDef;
      readonly fk: ForeignKeyDef;
      readonly covering: boolean;
      readonly invalid: boolean;
    },
    keyBytes: Uint8Array,
    view: SnapshotImpl,
    reader: ViewIndex | null,
  ): MaybePromise<readonly number[] | Held<readonly number[]>> {
    if (key.invalid)
      return scanIndexHolders(view.internalTable(key.child.id), key.fk.columnIds, keyBytes).catch(
        this.#checkRefusal,
      );
    try {
      const found = need(reader).holders(keyBytes, key.covering);
      return found instanceof Promise ? found.catch(this.#checkRefusal) : found;
    } catch (error) {
      return this.#checkRefusal(error);
    }
  }

  /**
   * The rows of `key`'s child table that hold the key that left. A covering supporting index holds
   * the reference as a key prefix; one still being built is not read.
   */
  async #children(
    { child, fk, support }: ChildKey,
    check: ParentCheck,
    view: SnapshotImpl,
    reader: () => ViewIndex,
  ): Promise<{ readonly rows: readonly number[]; readonly release: () => void }> {
    const invalid = this.tx.catalog.index(support.id)?.invalid === true;
    const looked = this.#childHolders(
      { child, fk, covering: support.columnIds.length > fk.columnIds.length, invalid },
      check.key,
      view,
      invalid ? null : reader(),
    );
    const held = looked instanceof Promise ? await looked : looked;
    return isHeldResult(held)
      ? { rows: held.value, release: () => held.release() }
      : { rows: held, release: () => undefined };
  }

  /**
   * The child rows that hold the key of each of `checks`, where no index finds them: one pass over
   * the referencing columns for all of them, which skips stored data without such a value.
   */
  async #scanChildren(
    { child, fk }: Pick<ChildKey, "child" | "fk">,
    checks: readonly ParentCheck[],
  ): Promise<Map<ParentCheck, readonly number[]>> {
    const parent = need(this.tx.catalog.table(fk.parentTableId));
    const key = need(parent.indexes.find(({ id }) => id === fk.parentIndexId));
    const index: IndexDef = { ...key, tableId: child.id, columnIds: fk.columnIds };
    const writer = new TableWriterImpl(this, child, {});
    const wanted = new Map<string, number[]>();
    const found = new Map<ParentCheck, readonly number[]>();
    for (const check of checks) {
      const name = byteString(check.key);
      let rows = wanted.get(name);
      if (rows === undefined) wanted.set(name, (rows = []));
      found.set(check, rows);
    }
    const only = wanted.size === 1 ? need(checks[0]).key : null;
    const pause = (): MaybePromise<void> =>
      this.guard(() =>
        pauseIfDue(this.#signal === undefined ? undefined : { signal: this.#signal }),
      );
    // Not the view of the checks: it was made before the statement's last rows.
    const view = this.#fresh();
    try {
      await scanProjectedSegments(
        view.internalTable(child.id),
        new Set(fk.columnIds),
        (read) => this.readWithBudget(read),
        (vectors, rows, rowIds, count) =>
          this.guard(() => {
            writer.findKeys(index, vectors, rows, count, wanted, only, (at) =>
              typeof rowIds === "number" ? rowIds + at : need(rowIds[at]),
            );
            return pause();
          }),
        soughtRows(parent, index, checks, pause),
      );
    } catch (error) {
      return this.#checkRefusal(error);
    } finally {
      view.releaseInternal();
    }
    return found;
  }

  /** Whether a row of the parent holds the key that left it: another row took it. */
  async #keyIsLive(check: ParentCheck, view: SnapshotImpl): Promise<boolean> {
    const parent = view.internalTable(check.parentTableId);
    const key = parent.def.indexes.find((index) => index.id === check.indexId);
    if (key === undefined) return false;
    try {
      const reader = this.keyIndex(nonUnique(key), parent);
      return (await reader.countRange(check.key, 0, check.key.length)) > 0;
    } catch (error) {
      return this.#checkRefusal(error);
    }
  }

  /**
   * Parent rows left: CASCADE, SET NULL, SET DEFAULT or RESTRICT per child foreign key (see
   * `#checkWritten`), key by key. The children of many keys are written together where that is the same
   * (`#together`): a write has fixed costs (a view, an admission, an undo record) that one or two
   * children do not pay for.
   */
  async #deleted(checks: readonly ParentCheck[], asked: ReadonlySet<number> | null): Promise<void> {
    /** Per parent index. */
    const references = new Map<
      number,
      {
        readonly keys: ReadonlyArray<
          ChildKey & { readonly covering: boolean; readonly invalid: boolean }
        >;
        readonly together: boolean;
        readonly parentIndexUnique: boolean;
      }
    >();
    /** Children found and not yet written (no row twice: nothing says a key leaves only once). */
    const waiting = new Map<ChildKey, Set<number>>();
    let waitingFor = -1;
    const constants = new Map<ChildKey, readonly Cell[]>();
    const readerOf = this.#readers();
    const parentReaderOf = this.#parentReaders();
    const signalOpt = this.#signal === undefined ? undefined : { signal: this.#signal };
    const write = async (key: ChildKey, rows: readonly number[]): Promise<void> => {
      let values = constants.get(key);
      if (values === undefined && key.fk.onDelete !== "cascade") {
        values = need(this.#sameForEveryChild(key.child, key.fk, key.fk.onDelete, checks));
        constants.set(key, values);
      }
      await this.#act(key, rows, values ?? null);
    };
    const writeWaiting = async (atLeast: number): Promise<void> => {
      for (const [key, rows] of waiting) {
        if (rows.size < atLeast) continue;
        waiting.delete(key);
        await write(key, [...rows]);
      }
    };
    /** Keys looked up and children found since the statement last offered to yield. */
    let work = PAUSE_CHECK_STRIDE;
    for (const check of checks) {
      if (work >= PAUSE_CHECK_STRIDE) {
        work = 0;
        const pause = pauseIfDue(signalOpt);
        if (pause !== undefined) await pause;
      }
      work++;
      // Another index's keys may be held by the same children.
      if (check.indexId !== waitingFor) await writeWaiting(0);
      waitingFor = check.indexId;
      let reference = references.get(check.indexId);
      if (reference === undefined) {
        const raw = keysOfParent(this.tx.catalog, check.parentTableId)
          .filter(({ fk }) => fk.parentIndexId === check.indexId && asked?.has(fk.id) !== true)
          .map(childKey);
        const parentIndex = this.tx.catalog
          .table(check.parentTableId)
          ?.indexes.find((index) => index.id === check.indexId);
        reference = {
          keys: raw.map((ck) => ({
            ...ck,
            covering: ck.support.columnIds.length > ck.fk.columnIds.length,
            invalid: this.tx.catalog.index(ck.support.id)?.invalid === true,
          })),
          together:
            this.#together(check.parentTableId, raw) ||
            (this.triggers === undefined &&
              raw.length === 1 &&
              raw[0]?.fk.onDelete === "cascade" &&
              !this.#tableHasStatementInserts(check.parentTableId)),
          parentIndexUnique: parentIndex?.unique === true && parentIndex.invalid !== true,
        };
        references.set(check.indexId, reference);
      }
      const { keys, together, parentIndexUnique } = reference;
      // Whether another row took the key: the children that hold it are its own (`#refuseReusedKeys`).
      let live: boolean | null = null;
      for (const key of keys) {
        const { fk } = key;
        const view = this.current();
        // The view is read now: an earlier action may have rewritten these children.
        const looked = this.#childHolders(
          key,
          check.key,
          view,
          key.invalid ? null : readerOf(key, view),
        );
        const held = looked instanceof Promise ? await looked : looked;
        const children = isHeldResult(held) ? held.value : held;
        try {
          if (children.length === 0) continue;
          work += children.length;
          // (Asked before this key's first write, so of the view its own actions found.)
          if (live === null) {
            if (parentIndexUnique && !this.#tableHasStatementInserts(check.parentTableId)) {
              live = false;
            } else {
              const parentReader = parentReaderOf(check.parentTableId, check.indexId, view);
              if (parentReader === null) {
                live = false;
              } else {
                try {
                  const count = parentReader.countRange(check.key, 0, check.key.length);
                  live =
                    count instanceof Promise
                      ? await count.then((n) => n > 0, this.#checkRefusal)
                      : count > 0;
                } catch (error) {
                  this.#checkRefusal(error);
                }
              }
            }
          }
          if (live) continue;
          if (fk.onDelete === "restrict" || fk.onDelete === "noAction")
            throw this.#refusal(key, check);
          // (A NULL that a column does not take is refused at once.)
          if (!together || leavesNull(key)) {
            await write(key, children);
            continue;
          }
          let rows = waiting.get(key);
          if (rows === undefined) waiting.set(key, (rows = new Set()));
          for (const row of children) rows.add(row);
        } finally {
          if (isHeldResult(held)) held.release();
        }
      }
      await writeWaiting(MEMORY_CHUNK_ROWS);
    }
    await writeWaiting(0);
  }

  /**
   * Whether the children of several keys of one parent index may be written at once: no write
   * changes what a later key finds, as each table is reached by one of `keys` and none is the
   * parent. (Which row breaks a rule first is kept: a write asks its rows in their order.)
   */
  #together(parentTableId: number, keys: readonly ChildKey[]): boolean {
    const tables = new Set([parentTableId, ...keys.map(({ child }) => child.id)]);
    return tables.size === keys.length + 1;
  }

  rollback(): void {
    if (this.#state === "ended" && !this.#undoing) return;
    if (!this.#undoing) {
      this.#commands?.checkRollbackReady();
      this.tx.hooks.checkNativeStepReady?.(this);
    }
    this.tx.undoTo(this.#start);
    this.#state = "ended";
    this.#undoing = false;
    this.#releaseViews();
    this.tx.ended(this);
  }

  #isEnded(): boolean {
    return this.#state === "ended";
  }

  /** Ended, with `rollbackAsync` still undoing what it wrote. */
  #undoing = false;

  #isUndoing(): boolean {
    return this.#undoing;
  }

  /** Cooperative sliced statement rollback; safe alongside a concurrent sync `rollback()`. */
  async rollbackAsync(): Promise<void> {
    if (this.#isEnded()) return;
    this.#commands?.checkRollbackReady();
    this.tx.hooks.checkNativeStepReady?.(this);
    // Ended first: a step of this statement that goes on between two slices of the undo is refused,
    // rather than writing what the undo has passed.
    this.#state = "ended";
    this.#undoing = true;
    await this.tx.undoToAsync(this.#start);
    if (!this.#isUndoing()) return; // `rollback()` finished it meanwhile.
    this.#undoing = false;
    this.#releaseViews();
    this.tx.ended(this);
  }
}

// ── Table writers ──────────────────────────────────────────────────────────────────────────────

interface TableDefMeta {
  readonly indexById: Map<number, number>;
  readonly columnIds: readonly number[];
}

const TABLE_DEF_META = new WeakMap<TableDef, TableDefMeta>();

function tableDefMeta(def: TableDef): TableDefMeta {
  let meta = TABLE_DEF_META.get(def);
  if (meta === undefined) {
    const indexById = new Map<number, number>();
    const columnIds: number[] = new Array<number>(def.columns.length);
    for (let i = 0; i < def.columns.length; i++) {
      const col = need(def.columns[i]);
      indexById.set(col.id, i);
      columnIds[i] = col.id;
    }
    meta = { indexById, columnIds };
    TABLE_DEF_META.set(def, meta);
  }
  return meta;
}

function isIdentitySelection(rows: Uint16Array): boolean {
  for (let i = 0; i < rows.length; i++) {
    if (rows[i] !== i) return false;
  }
  return true;
}

/** Gathers `rows` from `vector` into an exact-sized `FlatVector` (avoiding 2,048-slot chunks). */
function gatherExactFlatVector(
  type: TableDef["columns"][number]["type"],
  vector: Vector,
  rows: Uint16Array,
): FlatVector {
  const n = rows.length;
  if (layoutOf(type) === "decimal") {
    const chunk = new ColumnChunk(type);
    chunk.append(vector, rows, 0, n);
    return chunk.view();
  }
  return gatherExactColumn(type, n, (slot, out) => {
    sourceSlot(vector, rows[slot] ?? 0, out);
  });
}

/** Slice interval for bulk write loops (keeps event-loop turns under 8 ms without yield overhead). */
const WRITE_SLICE_MS = 2;

/** The old versions of rows an update writes again. */
interface ReplacedRows {
  readonly rowIds: readonly number[];
  readonly old: ReadonlyArray<Vector | undefined>;
  /** Unique indexes whose keys the new versions keep. */
  readonly sameKeys: ReadonlySet<number> | undefined;
  /** Whether the update writes this column. */
  readonly assigns: (columnId: number) => boolean;
  /** A foreign-key action writes them. */
  readonly acts: boolean;
}

export class TableWriterImpl implements TableWriter {
  readonly tableId: number;
  readonly #meta: TableDefMeta;
  readonly #keys: KeyBatch;
  readonly #assigned: readonly number[];
  readonly #onRepeat: "error" | "first";
  readonly #inputView: SnapshotImpl | null;
  readonly #uniqueTargets: boolean;
  /** What becomes of a retired primary key that a row is written with. */
  readonly #retired: "refuse" | "take";
  // One scalar cursor per existing writer: repeated one-row upserts must not leave
  // a row effect per input for the bounded commit encoder's repeated passes.
  #lastRowsUndo = -1;
  #lastRowsCatalog = -1;
  #lastRowsCommand = 0;
  /** Coalesces taskClock.due() checks across repeated 1-row upsert/update calls. */
  #singleClockTick = 0;
  /** This table's indexes that enforced foreign keys name. */
  readonly #referenced: ReadonlySet<number>;
  /** Those that foreign keys name which only follow a changed key. */
  readonly #followed: ReadonlySet<number>;

  constructor(
    readonly statement: StatementImpl,
    readonly def: TableDef,
    options: TableWriteOptions,
    /** The rows get their keys from others (their parents): retired ones too. */
    takesKeys = statement.takesKeys,
  ) {
    this.tableId = def.id;
    this.#retired = takesKeys ? "take" : "refuse";
    this.#meta = tableDefMeta(def);
    this.#keys = statement.tx.hooks.keys;
    this.#assigned = options.assigned ?? [];
    this.#inputView =
      options.inputView === undefined ? null : statement.writerView(options.inputView);
    this.#onRepeat = options.onRepeat ?? "error";
    this.#uniqueTargets = options.uniqueTargets === true;
    const { enforced, followed } = referencedIndexes(statement.catalog, def.id);
    this.#referenced = enforced;
    this.#followed = followed;
    this.#keyed = def.primaryKey !== null || def.foreignKeys.length > 0;
    this.#inBody = options.inBody === true;
    const hooks = statement.tx.hooks;
    this.#step = {
      def,
      invalid: (indexId) => statement.catalog.index(indexId)?.invalid === true,
      live: () => hooks.state().tables.get(def.id)?.memtables.at(-1),
      memtableRows: hooks.memtableRows,
      key: (input, columnId) => need(input[this.#columnIndex(columnId)]),
    };
  }

  /** This table as an insert step sees it (write/step-charge.ts). */
  readonly #step: StepTable;

  #columnIndex(columnId: number): number {
    const index = this.#meta.indexById.get(columnId);
    if (index === undefined)
      throw new RangeError(`Table ${this.def.name} has no column ${String(columnId)}`);
    return index;
  }

  /** Pure conservative one-row sizing. No native/image input is retained across admission. */
  commandPrimarySizing(
    commands: NativePrimaryAdapter,
    event: WriteEvent,
    widths: readonly number[],
  ): { readonly bytes: number; readonly growth: () => number } {
    this.statement.checkCommandPrimary(commands);
    let indexBytes = 0;
    for (const index of this.def.indexes) {
      if (this.statement.catalog.index(index.id)?.invalid === true) continue;
      indexBytes += Math.max(65536, 3 * indexMaximumKeyBytes(index, this.def));
    }
    const bytes =
      65536 * this.def.columns.length +
      indexBytes +
      (event === "delete" ? 0 : 2 * widths.reduce((n, width) => n + width, 0));
    return {
      bytes,
      growth: () => {
        const live = this.statement.tx.hooks.state().tables.get(this.tableId)?.memtables.at(-1);
        if (live?.state !== "live") return 0;
        let growth = 0;
        if (event !== "delete")
          for (const [c, width] of widths.entries()) {
            const chunk = live.chunks[c]?.at(-1),
              arena = chunk?.arena;
            if (!chunk || !arena) continue;
            const wanted = (chunk.offsets?.[chunk.length] ?? 0) + width;
            if (wanted <= arena.length) continue;
            let size = arena.length * 2;
            while (size < wanted) size *= 2;
            growth += size;
          }
        for (const index of this.def.indexes) {
          if (this.statement.catalog.index(index.id)?.invalid === true) continue;
          const delta = live.deltas.get(index.id);
          // At most an old tombstone plus a new put; cover every delta backing-array resize
          // and ordered-node split, including the old/new overlap, before the primary call.
          if (delta !== undefined)
            growth += stepCharges.tombstoneBytes(
              delta,
              2,
              2 * indexMaximumKeyBytes(index, this.def),
            );
        }
        return growth;
      },
    };
  }

  /** Full physical images supplied by the root. No legacy row read/copy/deferred queues.
   * Root already ran BEFORE and generation; complete-row constraints still run here. */
  async commandPrimary(
    commands: NativePrimaryAdapter,
    event: WriteEvent,
    oldRowId: number | null,
    old: Batch | null,
    next: Batch | null,
    widths: readonly number[],
    changed: readonly number[] | null,
    signal: AbortSignal,
    checkCommand: () => void,
    commandId: number,
  ): Promise<number | null> {
    this.statement.checkCommandPrimary(commands);
    checkCommand();
    if (!Number.isSafeInteger(commandId) || commandId < 1)
      throw new TypeError("Invalid native row command identity");
    this.statement.beginMutation();
    const ids = this.def.columns.map((column) => column.id);
    if ((event !== "insert") !== (old !== null) || (event !== "delete") !== (next !== null))
      throw new TypeError("Native primary image sides do not match the write");
    for (const input of [old, next]) {
      if (!input) continue;
      if (input.length !== 1 || input.selection !== null)
        throw new TypeError("Native primary requires one complete physical row");
      this.#checkShape(input.columns, 0, ids);
    }
    if (next) {
      for (const [c, vector] of next.columns.entries())
        if (
          layoutOf(vector.type) === "varlen" &&
          stepCharges.inputBytes(vector, { rows: null, from: 0, count: 1 }) > (widths[c] ?? -1)
        )
          throw new TypeError("Native row exceeded its prepared byte bound");
      const validated = this.#validate(next.columns, null, 1, changed);
      if (validated instanceof Promise) await validated;
      for (const index of this.def.indexes) {
        if (this.statement.catalog.index(index.id)?.invalid === true) continue;
        const failure = indexLimitViolation(index, this.def, next.columns, null, 0, 1);
        if (failure) throw failure;
      }
    }
    signal.throwIfAborted();
    const undoStart = this.statement.tx.undo.length;
    const liveCols = this.statement.tx.liveWatchedFor(this.tableId, 1);
    if (oldRowId !== null) {
      const pin = this.statement.readOwn();
      try {
        const table = pin.internalTable(this.tableId),
          locator = table.locator(oldRowId),
          segment = table.segments[Math.floor(locator / 65536)],
          position = locator % 65536;
        const deleted =
          segment?.kind === "memory"
            ? (() => {
                const seq = (segment as unknown as { memtable: Memtable }).memtable.deletions.get(
                  position,
                );
                return seq !== undefined && seq <= pin.bound;
              })()
            : (await segment?.deletions())?.isDeleted(position) === true;
        if (!segment || position >= segment.rowCount || deleted)
          throw new TransactionStateError("Native primary target changed before continuation");
        signal.throwIfAborted();
        checkCommand();
        await this.#deleteRows(table, [oldRowId], need(old).columns);
      } finally {
        pin.release();
      }
    }
    let inserted: number | null = null;
    if (next) {
      await this.#advanceIdentities(next.columns, null, 1);
      await this.#insertRows(
        next.columns,
        { rows: null, from: 0, count: 1 },
        true,
        (rowId) => {
          inserted = rowId;
        },
        commandId,
      );
    }
    signal.throwIfAborted();
    if (liveCols !== null)
      this.statement.tx.liveImages?.capture(
        this.statement.tx.hooks.watched,
        this.statement.tx.undo,
        this.statement.ordinal,
        this.def,
        liveCols,
        old?.columns ?? null,
        next?.columns ?? null,
        null,
        0,
        1,
        null,
        undoStart,
        (entry) => this.statement.tx.pushUndo(entry),
      );
    if (event !== "insert" && this.tableId !== KEY_FORWARDS_TABLE_ID)
      this.statement.noteFtsMutation(this.tableId, event);
    return inserted;
  }

  #checkShape(columns: readonly Vector[], offset: number, columnIds: readonly number[]): void {
    if (columns.length !== offset + columnIds.length)
      throw new TypeError(
        `Expected ${String(offset + columnIds.length)} columns, got ${String(columns.length)}`,
      );
    columnIds.forEach((columnId, k) => {
      const column = this.def.columns[this.#columnIndex(columnId)];
      const vector = columns[offset + k];
      if (
        column === undefined ||
        vector === undefined ||
        !samePhysicalType(column.type, vector.type)
      )
        throw new TypeError(
          `Column ${String(columnId)} of ${this.def.name} received a vector of another type`,
        );
    });
  }

  /** NOT NULL and CHECK over complete new rows. */
  #validate(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    length: number,
    changed: readonly number[] | null,
  ): MaybePromise<void> {
    if (
      this.def.checks.length > 0 ||
      this.def.columns.some((column) => column.generatedSql !== null)
    ) {
      const rules = this.statement.rules(this.tableId);
      if (rules.validateAsync) {
        return rules.validateAsync(
          { columns, length, selection: rows === null ? null : { rows, count: rows.length } },
          changed,
        );
      }
      if (rules.validate) {
        rules.validate(
          { columns, length, selection: rows === null ? null : { rows, count: rows.length } },
          changed,
        );
        return;
      }
    }
    try {
      this.#validateColumns(columns, rows, length);
    } catch (error) {
      if (!(error instanceof NotNullViolationError || error instanceof ClosedSetViolationError))
        throw error;
      // The common path remains columnar. Replay a column violation in row order, then
      // check the complete valid prefix before reporting it. CHECK already guarantees
      // row/name order (including expression errors). Generated errors replay in TableRules.
      // Borrow selected rows directly; no row list, payload copy or admission on failure.
      const count = rows?.length ?? length;
      for (let k = 0; k < count; k++) {
        try {
          this.#validateColumns(columns, rows, length, k, 1);
        } catch (precise) {
          if (!(
            precise instanceof NotNullViolationError || precise instanceof ClosedSetViolationError
          ))
            throw precise;
          this.#checkConstraints(
            columns,
            rows === null ? null : rows.subarray(0, k),
            rows === null ? k : length,
            changed,
          );
          throw precise;
        }
      }
      throw error; // deterministic physical input must reproduce the violation
    }
    this.#checkConstraints(columns, rows, length, changed);
  }

  #validateColumns(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    length: number,
    from = 0,
    count = rows?.length ?? length,
  ): void {
    this.def.columns.forEach((column, c) => {
      if (column.nullable && column.allowedValues === undefined) return;
      const vector = need(columns[c]);
      if (vector.form === "flat" && vector.validity === null && column.allowedValues === undefined)
        return;
      for (let k = from; k < from + count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (isNullAt(vector, row)) {
          if (!column.nullable)
            throw new NotNullViolationError(this.tableId, column.id, row, {
              tableName: this.def.name,
              columnName: column.name,
            });
          continue;
        }
        if (column.allowedValues !== undefined) {
          const slot = { flat: null as FlatVector | null, index: -1 };
          sourceSlot(vector, row, slot);
          const data = slot.flat.data;
          if (data.layout !== "varlen")
            throw new TypeError("A closed text set received a non-text vector");
          if (!column.allowedValues.some((label) => varlenMatchesString(data, slot.index, label)))
            throw new ClosedSetViolationError(this.tableId, column.id, row, {
              tableName: this.def.name,
              columnName: column.name,
            });
        }
      }
    });
  }

  #checkConstraints(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    length: number,
    changed: readonly number[] | null,
  ): void {
    if (this.def.checks.length === 0) return;
    const selection: Selection | null = rows === null ? null : { rows, count: rows.length };
    const failure = this.statement
      .rules(this.tableId)
      .check({ length, columns, selection }, changed);
    if (failure !== null) {
      const checkDef = this.def.checks.find((c) => c.id === failure.checkId);
      throw new CheckViolationError(this.tableId, failure.checkId, failure.row, {
        tableName: this.def.name,
        ...(checkDef === undefined ? {} : { constraintName: checkDef.name }),
      });
    }
  }

  insert(batch: Batch, written: Selection | null): MaybePromise<number> {
    checkBatchRows(batch);
    checkBatchValues(batch, 0, (k) => this.def.columns[k]?.name ?? String(k));
    return this.statement.guard(() => {
      this.statement.checkLegacyWrite();
      this.statement.beginMutation();
      this.#checkShape(batch.columns, 0, this.#meta.columnIds);
      const contiguous =
        batch.selection === null &&
        batch.length <= MAX_WRITE_BATCH_ROWS &&
        batch.columns.every((vector) => vector.form === "flat");
      const rows = contiguous ? null : activeRows(batch);
      const count = rows?.length ?? batch.length;
      if (written !== null && count > written.rows.length)
        throw new RangeError(
          `Insert count ${String(count)} exceeds written selection capacity ${String(written.rows.length)}`,
        );
      if (this.#follows)
        return this.statement.after(this.#followedInsert(batch), (followed) =>
          this.#insert(followed, rows, count, written),
        );
      return this.#insert(batch, rows, count, written);
    });
  }

  #insert(
    batch: Batch,
    rows: Uint16Array | null,
    count: number,
    written: Selection | null,
  ): MaybePromise<number> {
    const done = (): MaybePromise<number> =>
      this.#writeSliceDue(count) ? yieldTask().then(() => count) : count;
    return this.statement.after(this.#validate(batch.columns, rows, batch.length, null), () => {
      const pending = this.insertRows(batch.columns, rows, count);
      if (written !== null) {
        if (rows === null) for (let k = 0; k < count; k++) written.rows[k] = k;
        else written.rows.set(rows);
        written.count = count;
      }
      const { triggers } = this.statement;
      if (triggers === undefined) return settle(pending, done);
      return this.statement.after(pending, () => {
        triggers.capture(this.tableId, "insert", null, batch.columns, rows, count);
        return this.statement.after(this.statement.fireTriggers(), done);
      });
    });
  }

  /** Whether a stored forward can concern this table's rows. */
  readonly #keyed: boolean;
  readonly #inBody: boolean;

  get #follows(): boolean {
    const { statement } = this;
    return (
      this.#keyed && (statement.forwardsStored || (this.#inBody && statement.moves?.wrote === true))
    );
  }

  followed(rows: Batch, { update, retired }: FollowedOptions = {}): MaybePromise<Batch> {
    if (!this.#follows) return rows;
    if (this.def.foreignKeys.length === 0 && retired !== "follow") return rows;
    return this.statement.guard(() => this.#replaced(rows, update ?? null, retired ?? "refuse"));
  }

  /** `rows` with current keys (`followed`); what is generated from them is in vectors of its own. */
  async #replaced(
    rows: Batch,
    update: FollowedOptions["update"] | null,
    retired: "refuse" | "take" | "follow" | "keep",
  ): Promise<Batch> {
    const { length, selection } = rows;
    const replaced = await need(this.statement.moves).follow(
      this.def,
      rows.columns,
      length,
      selection === null ? null : selection.rows.subarray(0, selection.count),
      update == null ? null : new Set(update.assigned),
      update?.old ?? null,
      retired,
      this.#inBody,
    );
    if (replaced === null) return rows;
    const { columns: defs } = this.def;
    const own = (vector: Vector) => withRows(vector, length, NO_ROWS);
    const columns = rows.columns.map(
      (vector, c) =>
        replaced.get(c) ?? (need(defs[c]).generatedSql === null ? vector : own(vector)),
    );
    if (defs.every(({ generatedSql }) => generatedSql === null)) return { ...rows, columns };
    const rules = this.statement.rules(this.tableId);
    const changed = [...replaced.keys()].map((c) => need(defs[c]).id);
    const followed: Batch = { ...rows, columns };
    const generated = rules.generateAsync
      ? rules.generateAsync(followed, changed)
      : rules.generate(followed, changed);
    if (generated instanceof Promise) await generated;
    // The rules reuse their buffers.
    return {
      ...rows,
      columns: columns.map((vector, c) =>
        need(defs[c]).generatedSql === null ? vector : own(vector),
      ),
    };
  }

  /** Rows about to be inserted (`#replaced`), whose primary keys must not be retired. */
  async #followedInsert(batch: Batch): Promise<Batch> {
    const followed = await this.#replaced(batch, null, "refuse");
    const rows = batch.selection?.rows.subarray(0, batch.selection.count) ?? null;
    const count = rows?.length ?? batch.length;
    await need(this.statement.moves).claim(this.def, followed.columns, rows, count, null);
    return followed;
  }

  /** The forwards table's rows, written as steps of the statement (`KeyMoves`). */
  get forwards(): ForwardWriter {
    const ids = KEY_FORWARDS_TABLE.columns.map(({ id }) => id);
    return {
      insert: (rows) =>
        this.statement.guard(() => this.insertRows(forwardColumns(rows), null, rows.length)),
      update: (rows) =>
        this.statement.guard(() => {
          const columns = forwardColumns(rows.map(({ next }) => next));
          const moved: number[] = [
            ForwardColumn.toRef,
            ForwardColumn.toValues,
            ForwardColumn.noticedTo,
          ];
          if (rows.some(({ old, next }) => !sameBytes(old.fromRef, next.fromRef)))
            moved.push(ForwardColumn.fromRef);
          const at = Uint16Array.from(rows, (_, k) => k);
          return this.#update(
            rows.map(({ old }) => old.rowId),
            moved.map((c) => need(ids[c])),
            moved.map((c) => ({ vector: need(columns[c]), rows: at })),
            false,
          );
        }),
      delete: (rows) => this.statement.guard(() => this.#delete(rows.map(({ rowId }) => rowId))),
    };
  }

  /** A typed schema's identity column follows the values written into it: its sequence continues
   * after the largest. Before the rows are stored, so no failure leaves it behind them. */
  #advanceIdentities(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
  ): MaybePromise<unknown> {
    const advances: Array<MaybePromise<void>> = [];
    for (const [position, column] of this.def.columns.entries())
      if (column.autoIncrement === true && column.identitySequence !== null) {
        let maximum = 0n;
        const vector = need(columns[position]),
          slot = { flat: null as FlatVector | null, index: -1 };
        for (let k = 0; k < count; k++) {
          const row = rows?.[k] ?? k;
          sourceSlot(vector, row, slot);
          if (slot.index < 0) continue;
          const data = slot.flat.data;
          let value: bigint;
          if (data.layout === "int64") value = int64At(data.values, slot.index);
          else if (data.layout === "i32" || data.layout === "f64") {
            const number = data.values[slot.index] ?? 0;
            if (!Number.isSafeInteger(number))
              throw new CatalogChangeError("An auto-increment value must be a safe whole number");
            value = BigInt(number);
          } else throw new TypeError("Auto-increment input has another layout");
          if (value > maximum) maximum = value;
        }
        advances.push(
          this.statement.tx.hooks.advanceIdentity(column.identitySequence, maximum + 1n),
        );
      }
    return all(advances);
  }

  /** Appends complete validated rows; null denotes their contiguous physical range.
   * One plan is active at a time under the single-writer contract (EngineHooks.keys). The
   * owner prepays its fixed OBJECT_OVERHEAD_BYTES allowance through admission and settlement. */
  insertRows(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count = rows?.length ?? 0,
    /** The versions these rows replace (`#update`). */
    replaced?: ReplacedRows,
    /** Work the rows' first step runs before them, charged with it (`#update`'s delete half). */
    prefix?: StepPrefix,
  ): MaybePromise<void> {
    this.statement.checkLegacyWrite();
    return this.statement.after(this.#advanceIdentities(columns, rows, count), () =>
      this.statement.after(this.#prepareKeyLimits(this.def.indexes, columns, rows, 0, count), () =>
        this.#insertPreparedRows(columns, rows, count, replaced, prefix),
      ),
    );
  }

  #insertPreparedRows(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
    replaced?: ReplacedRows,
    prefix?: StepPrefix,
  ): MaybePromise<void> {
    const runStep = (plan: RowPlan, stepPrefix: StepPrefix | undefined): MaybePromise<void> => {
      const step = {};
      return settle(
        this.#admitStep(columns, plan, step, stepPrefix),
        // Through the guard: admission may wait (memory relief stages), and a rollback meanwhile
        // ended the statement. Rows inserted after it would stay pending in the live memtable, and
        // the next commit there would restamp them as its own.
        () =>
          this.#stored(step, () =>
            this.statement.guard(() => {
              const prefixed = stepPrefix?.run();
              const doInsert = () => this.#insertRows(columns, plan, false, undefined, 0, replaced);
              return prefixed instanceof Promise
                ? prefixed.then(() => this.statement.guard(doInsert))
                : doInsert();
            }),
          ),
      );
    };
    if (count <= MEMORY_CHUNK_ROWS) {
      const plan: RowPlan = { rows, from: 0, count },
        bytes = stepCharges.estimate(this.#step, columns, plan);
      if (
        bytes <= BATCH_TARGET_BYTES ||
        count <= 1 ||
        !stepCharges.wideKeys(this.#step, columns, plan)
      ) {
        return runStep(plan, prefix);
      }
    }
    // Keep ordinary batches unchanged. Wide borrowed input is admitted and staged in byte
    // slices, never as one oversized native column/key arena or incomplete key batch.
    let offset = 0;
    const next = (): MaybePromise<void> =>
      this.statement.guard(() => {
        while (offset < count) {
          let plan: RowPlan = {
            rows,
            from: offset,
            count: Math.min(MEMORY_CHUNK_ROWS, count - offset),
          };
          let bytes = stepCharges.estimate(this.#step, columns, plan);
          while (
            plan.count > 1 &&
            bytes > BATCH_TARGET_BYTES &&
            stepCharges.wideKeys(this.#step, columns, plan)
          ) {
            plan = { rows, from: offset, count: Math.ceil(plan.count / 2) };
            bytes = stepCharges.estimate(this.#step, columns, plan);
          }
          offset += plan.count;
          // The first slice's step carries the prefix.
          const first = prefix;
          prefix = undefined;
          const pending = runStep(plan, first);
          if (pending instanceof Promise) return pending.then(next);
          if (offset < count && taskClock.due(WRITE_SLICE_MS)) return yieldTask().then(next);
        }
      });
    return next();
  }

  /** Admits an insert step of `plan`'s rows, with the work `prefix` runs first. */
  #admitStep(
    columns: readonly Vector[],
    plan: RowPlan,
    step: object,
    prefix: StepPrefix | undefined,
  ): MaybePromise<void> {
    const admitted = this.statement.tx.hooks.admit(
      stepCharges.rowMetadata(this.#step, columns, plan) + (prefix?.bytes ?? 0),
      prefix === undefined
        ? () => stepCharges.stepCharge(this.#step, columns, plan)
        : () => prefix.growth(plan),
      this.statement.memoryWait(),
      plan.count,
      step,
    );
    return prefix === undefined ? admitted : this.#first(admitted, plan.count);
  }

  /** The admission of the first step for `count` rows whose caller can cut them (`#readStep`). */
  #first(admitted: MaybePromise<void>, count: number): MaybePromise<void> {
    if (!(admitted instanceof Promise) || count <= SMALL_STEP_ROWS) return admitted;
    return admitted.catch((error: unknown) => {
      const refusal = memoryRefusal(error);
      throw refusal instanceof MemoryAdmissionError ? new StepRefusedError(refusal) : error;
    });
  }

  /** Runs an admitted step and ends its hold once it has stored its rows or failed
   * (`EngineHooks.stepStored`). */
  #stored(step: object, work: () => MaybePromise<void>): MaybePromise<void> {
    const hooks = this.statement.tx.hooks;
    let result: MaybePromise<void>;
    try {
      result = work();
    } catch (error) {
      hooks.stepStored?.(step);
      throw error;
    }
    if (!(result instanceof Promise)) {
      hooks.stepStored?.(step);
      return result;
    }
    return result.then(
      () => {
        hooks.stepStored?.(step);
      },
      (error: unknown) => {
        hooks.stepStored?.(step);
        throw error;
      },
    );
  }

  #insertRows(
    columns: readonly Vector[],
    plan: RowPlan,
    command = false,
    inserted?: (rowId: number, count: number) => void,
    commandId = 0,
    replaced?: ReplacedRows,
  ): MaybePromise<void> {
    const tx = this.statement.tx,
      seq = this.statement.seq;
    const undoStart = tx.undo.length;
    const liveCols =
      !command && replaced === undefined ? tx.liveWatchedFor(this.tableId, plan.count) : null;
    this.statement.noteChanged(plan.count, this.tableId);
    const rowIds: number[] | null = !command && this.def.foreignKeys.length > 0 ? [] : null;
    let done = 0;
    const next = (): MaybePromise<void> => {
      while (done < plan.count) {
        // A freeze is undone by republishing: its pin is reserved first (rollback never waits).
        tx.hooks.reserveRollback?.();
        const { memtable, created, frozen } = tx.hooks.liveMemtable(
          this.tableId,
          plan.count - done,
        );
        if (created) {
          tx.pushUndo({
            kind: "freeze",
            statement: this.statement.ordinal,
            tableId: this.tableId,
            created: memtable,
            frozen,
          });
          tx.hooks.assignRollback?.();
        }
        const take = Math.min(memtable.capacity, plan.count - done),
          before = memtable.rowCount;
        const previous = tx.undo[this.#lastRowsUndo];
        const coalesce =
          previous?.kind === "rows" &&
          previous.ftsKeyed !== undefined &&
          previous.statement === this.statement.ordinal &&
          previous.memtable === memtable &&
          previous.before + previous.count === before &&
          this.#lastRowsCatalog === this.statement.catalog.version &&
          this.#lastRowsCommand === commandId &&
          (previous.liveImageCovered === true) === (liveCols !== null);
        // FTS reserves one embedded flag per retained entry, not per append. An
        // extension keeps its funded flag (including true) and needs no new slot.
        if (!coalesce) tx.reserveFtsRowUndo();
        try {
          memtable.append(columns, plan.rows, plan.from + done, take);
          memtable.mark(seq);
        } catch (error) {
          if (!coalesce) tx.releaseFtsRowUndo();
          throw error;
        }
        if (coalesce) {
          tx.undo[this.#lastRowsUndo] = { ...previous, count: previous.count + take };
        } else {
          this.#lastRowsUndo = tx.undo.length;
          this.#lastRowsCatalog = this.statement.catalog.version;
          this.#lastRowsCommand = commandId;
          const prevMemtableEpoch = tx.markMemtableEpoch(this.tableId, memtable);
          tx.pushUndo({
            kind: "rows",
            ftsKeyed: false,
            statement: this.statement.ordinal,
            tableId: this.tableId,
            memtable,
            before,
            count: take,
            prevMemtableEpoch,
          });
        }
        const firstRowId = memtable.firstRowId + before;
        inserted?.(firstRowId, take);
        if (rowIds !== null) for (let k = 0; k < take; k++) rowIds.push(firstRowId + k);
        const put = this.#putValidKeys(
          this.def.indexes,
          columns,
          plan.rows,
          firstRowId,
          memtable,
          plan.from + done,
          take,
          command,
          replaced?.sameKeys,
        );
        done += take;
        // The next take is written after the probe's read: only while the statement is open.
        if (put instanceof Promise) return put.then(() => this.statement.guard(next));
        if (done < plan.count && taskClock.due(WRITE_SLICE_MS))
          return yieldTask().then(() => this.statement.guard(next));
      }
      if (liveCols !== null)
        tx.liveImages?.capture(
          tx.hooks.watched,
          tx.undo,
          this.statement.ordinal,
          this.def,
          liveCols,
          null,
          columns,
          plan.rows,
          plan.from,
          plan.count,
          null,
          undoStart,
          (entry) => tx.pushUndo(entry),
        );
      if (rowIds !== null)
        this.#childChecks(
          columns,
          plan.rows === null ? null : plan.rows.subarray(plan.from, plan.from + plan.count),
          rowIds,
          plan.rows === null ? plan.from : 0,
          plan.count,
          replaced,
          plan.from,
        );
    };
    return next();
  }

  #keyColumns(index: IndexDef, columns: ReadonlyArray<Vector | undefined>): KeyColumn[] {
    return index.columnIds.map((columnId) => ({
      vector: need(columns[this.#columnIndex(columnId)]),
      direction: "asc",
      nulls: "first",
    }));
  }

  /** Encodes the keys of `index` for `rows` (physical rows of `columns`, or all when null). */
  /** KeyBatch's byte target is a work boundary, never a limit on a borrowed mutation batch.
   * Each yielded view is borrowed until the next iteration; consumers copy only retained keys.
   * Allocation refusal is distinct from a full batch and never silently drops a completed tail. */
  *#encode(
    index: IndexDef,
    columns: ReadonlyArray<Vector | undefined>,
    rows: Uint16Array | null,
    count: number,
    from = 0,
    take = (rows?.length ?? count) - from,
  ): Generator<{ keys: KeyBatch; offset: number; count: number }> {
    const keys = this.#keys,
      selection = rows === null ? null : { rows, count: from + take };
    try {
      for (let cursor = from; cursor < from + take;) {
        const result = encodeKeyBatch(
          "equality",
          this.#keyColumns(index, columns),
          { length: rows === null ? from + take : count, selection },
          keys,
          cursor,
        );
        if (!result.done && result.reason === "denied")
          throw new MemtableMemoryError(result.requiredBytes);
        if (result.encoded === 0) throw new Error("A nonempty key batch made no progress");
        yield { keys, offset: cursor - from, count: result.encoded };
        cursor += result.encoded;
      }
    } finally {
      // Keep warm up to KEY_WRITER_WARM_BYTES (64 KiB) while shrinking oversized buffers back to
      // 4 KiB once their keys are used (LIVE_KEY_BATCH_UNADMITTED_GROWTH, `liveKeyBatchBytes`).
      keys.writer.reset();
    }
  }

  /**
   * Adds the rows whose key is among `wanted` (`only`: the one that is) to its list. `rows` and
   * `count` choose the rows of `columns`; `idOf` gives the row id of each.
   */
  findKeys(
    index: IndexDef,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    count: number,
    wanted: ReadonlyMap<string, number[]>,
    only: Uint8Array | null,
    idOf: (at: number) => number,
  ): void {
    const held = only === null ? null : need(wanted.get(byteString(only)));
    const length = columns[0]?.length ?? count;
    for (const { keys, offset, count: part } of this.#encode(
      index,
      columns,
      rows,
      length,
      0,
      count,
    ))
      for (let k = 0; k < part; k++) {
        if (only === null) wanted.get(byteString(keys.key(k)))?.push(idOf(offset + k));
        else {
          const from = keys.offsets[k] ?? 0;
          const to = keys.offsets[k + 1] ?? 0;
          if (
            to - from === only.length &&
            compareBytes(keys.writer.bytes, from, to, only, 0, to - from) === 0
          )
            held?.push(idOf(offset + k));
        }
      }
  }

  async validateForeignKeys(
    fks: readonly ForeignKeyDef[],
    columns: readonly Vector[],
    catalog: Catalog,
    current: SnapshotImpl,
    childTableId: number,
  ): Promise<void> {
    const count = columns[0]?.length ?? 0;
    if (count === 0) return;
    for (const fk of fks) {
      const parent = catalog.table(fk.parentTableId);
      const parentIndex = parent?.indexes.find((index) => index.id === fk.parentIndexId);
      if (parentIndex === undefined) continue;
      const parentSnapshot = current.internalTable(fk.parentTableId);
      const parentView = this.statement.keyIndex(nonUnique(parentIndex), parentSnapshot);
      const index: IndexDef = { ...parentIndex, tableId: childTableId, columnIds: fk.columnIds };
      for (const { keys, offset, count: part } of this.#encode(index, columns, null, count)) {
        for (let k = 0; k < part; k++) {
          const row = offset + k;
          if (this.#hasNullKey(index, columns, row)) continue;
          const key = keys.key(k);
          if ((await parentView.countRange(key, 0, key.length)) === 0) {
            throw new ForeignKeyViolationError(
              childTableId,
              fk.id,
              "missingParent",
              key.slice(),
              foreignKeyViolationNames(this.statement.catalog, childTableId, fk.id),
            );
          }
        }
      }
    }
  }

  #hasNullKey(index: IndexDef, columns: ReadonlyArray<Vector | undefined>, row: number): boolean {
    for (const columnId of index.columnIds)
      if (isNullAt(need(columns[this.#columnIndex(columnId)]), row)) return true;
    return false;
  }

  /**
   * Puts index entries for new rows (`rows` of `columns`) into `memtable`'s deltas, and records
   * unique suspects. `rowIds` lists the rows' ids, or is the first of consecutive ids.
   */
  putKeys(
    indexes: readonly IndexDef[],
    columns: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    memtable: Memtable,
    from = 0,
    count = rows?.length ?? (typeof rowIds === "number" ? 0 : rowIds.length),
  ): MaybePromise<void> {
    return this.statement.after(this.#prepareKeyLimits(indexes, columns, rows, from, count), () =>
      this.#putValidKeys(indexes, columns, rows, rowIds, memtable, from, count),
    );
  }

  /**
   * Puts one projected segment chunk's keys into an index build (`IndexFill`), in parts of
   * its step's bytes; the delta's order is made once, at the end (`finishBackfill`) or as a
   * piece is written.
   */
  putBackfillKeys(
    index: IndexDef,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    fill: IndexFill,
    count: number,
  ): MaybePromise<void> {
    if (count === 0 || this.#invalidated(index)) return undefined;
    return this.statement.after(this.#prepareKeyLimits([index], columns, rows, 0, count), () =>
      this.#fillKeys(index, columns, rows, rowIds, fill, count),
    );
  }

  #invalidated(index: IndexDef): boolean {
    return this.statement.catalog.index(index.id)?.invalid === true;
  }

  async #fillKeys(
    index: IndexDef,
    columns: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    fill: IndexFill,
    count: number,
  ): Promise<void> {
    if (this.#invalidated(index)) return;
    const noNulls = index.columnIds.every((id) => {
      const vector = columns[this.#columnIndex(id)];
      return vector?.form === "flat" && vector.validity === null;
    });
    for (let from = 0; from < count;) {
      let plan: RowPlan = { rows, from, count: count - from };
      let bytes = stepCharges.keyBytes(this.#step, columns, plan, index.columnIds);
      while (bytes > fill.stepBytes && plan.count > 1) {
        plan = { rows, from, count: plan.count >>> 1 };
        bytes = stepCharges.keyBytes(this.#step, columns, plan, index.columnIds);
      }
      if (!fill.takes(plan.count, bytes)) await this.#spill(index, fill);
      const batchGrowth = stepCharges.keyBatchGrowth(this.#step, plan, bytes, [
        { columns, columnIds: index.columnIds },
      ]);
      if (fill.delta === null)
        await this.#fillStep(
          () => KEY_DELTA_INITIAL_BYTES + fill.deltaObjects,
          () => {
            fill.open();
          },
        );
      const delta = fill.open();
      await this.#fillStep(
        () => delta.appendBytes(plan.count, plan.count, bytes) + batchGrowth,
        () => {
          for (const { keys, offset, count: part } of this.#encode(
            index,
            columns,
            rows,
            columns[0]?.length ?? count,
            from,
            plan.count,
          ))
            delta.addUnorderedBatch(
              keys.writer.bytes,
              keys.offsets,
              part,
              rowIds,
              from + offset,
              this.statement.seq,
              noNulls
                ? undefined
                : (k) => {
                    const at = from + offset + k;
                    return this.#hasNullKey(index, columns, rows === null ? at : (rows[at] ?? 0));
                  },
            );
        },
      );
      from += plan.count;
      await this.statement.pause();
    }
  }

  /** Runs `work` once `growth` bytes are admitted for it, unless its statement ended meanwhile. */
  async #fillStep(growth: () => number, work: () => MaybePromise<void>, rows = 0): Promise<void> {
    const step = {};
    const admitted = this.statement.tx.hooks.admit(
      0,
      growth,
      this.statement.memoryWait(),
      rows,
      step,
    );
    if (admitted instanceof Promise) await admitted;
    await this.#stored(step, () => this.statement.guard(work));
  }

  /** Writes what the build holds as a piece; a unique key two rows hold ends it at once. */
  async #spill(index: IndexDef, fill: IndexFill): Promise<void> {
    if (index.unique) this.#refuseRepeated(index, fill.delta?.repeatedKey() ?? null);
    await fill.spill();
    this.statement.checkOpen();
  }

  #refuseRepeated(index: IndexDef, key: Uint8Array | null): void {
    if (key === null) return;
    throw new UniqueViolationError(
      this.tableId,
      index.id,
      key,
      uniqueViolationNames(this.statement.catalog, this.tableId, index.id),
    );
  }

  /** Ends an index build: its entries go to the live memtable, or its runs to the table's view. */
  async finishBackfill(index: IndexDef, fill: IndexFill): Promise<void> {
    if (fill.build !== null && !this.#invalidated(index)) return this.#installBuild(index, fill);
    const { hooks } = this.statement.tx;
    const delta = this.#invalidated(index) ? null : fill.delta;
    if (delta !== null && delta.entryCount > 0)
      await this.#fillStep(
        () => delta.bulkOrderBytes(),
        () =>
          delta.buildBulkOrderInSlices(() => {
            this.statement.checkOpen();
          }),
      );
    const openBytes = () => {
      const live = hooks.state().tables.get(this.tableId)?.memtables.at(-1);
      if (live !== undefined && stepCharges.memtableTakes(live, this.def.schemaVersion, 1))
        return live.deltas.has(index.id) ? 0 : KEY_DELTA_INITIAL_BYTES + live.deltaObjects;
      return stepCharges.emptyMemtableBytes({ def: this.def, memtableRows: hooks.memtableRows });
    };
    await this.#fillStep(openBytes, () => {
      const tx = this.statement.tx;
      const statement = this.statement.ordinal;
      hooks.reserveRollback?.();
      const { memtable, created, frozen } = hooks.addIndexDelta(this.tableId, index.id);
      if (created) {
        tx.pushUndo({
          kind: "freeze",
          statement,
          tableId: this.tableId,
          created: memtable,
          frozen,
        });
        hooks.assignRollback?.();
      }
      const prevMemtableEpoch = tx.markMemtableEpoch(this.tableId, memtable);
      tx.pushUndo({
        kind: "indexDelta",
        statement,
        memtable,
        indexId: index.id,
        prevMemtableEpoch,
      });
      if (delta === null || delta.entryCount === 0) return undefined;
      fill.adopt(memtable, index.id);
      tx.nonUniformDeltaUndos++;
      tx.pushUndo({ kind: "delta", statement, delta, entry: 0, count: delta.entryCount });
      // Brand-new unique index has no prior runs/memtables: duplicates exist iff entryCount > keyCount.
      return index.unique && delta.entryCount > delta.keyCount
        ? this.#suspect(index, delta, 0, delta.entryCount)
        : undefined;
    });
  }

  async #installBuild(index: IndexDef, fill: IndexFill): Promise<void> {
    await this.#spill(index, fill);
    const build = need(fill.build);
    if (index.unique) this.#refuseRepeated(index, await build.repeatedKey());
    const { tx, ordinal: statement } = this.statement;
    await this.#fillStep(
      () => 0,
      () => {
        tx.hooks.reserveRollback?.();
        const { created, frozen } = tx.hooks.installBuild(build);
        fill.installed();
        tx.pushUndo({ kind: "freeze", statement, tableId: this.tableId, created, frozen });
        tx.hooks.assignRollback?.();
      },
      1,
    );
  }

  #prepareKeyLimits(
    indexes: readonly IndexDef[],
    columns: readonly Vector[],
    rows: Uint16Array | null,
    from: number,
    count: number,
  ): MaybePromise<void> {
    const invalid: number[] = [];
    for (const index of indexes) {
      if (this.statement.catalog.index(index.id)?.invalid === true) continue;
      const failure = indexLimitViolation(index, this.def, columns, rows, from, count);
      if (failure !== null) {
        if (index.unique) throw failure;
        invalid.push(index.id);
      }
    }
    return this.statement.invalidateIndexes(this.tableId, invalid);
  }

  #putValidKeys(
    indexes: readonly IndexDef[],
    columns: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    memtable: Memtable,
    from: number,
    count: number,
    command = false,
    sameKeys?: ReadonlySet<number>,
    startIdx = 0,
    startCursor = from,
    startIndexFirst = -1,
  ): MaybePromise<void> {
    const tx = this.statement.tx;
    const seq = this.statement.seq;
    const total = columns[0]?.length ?? count;
    const end = from + count;
    const selection = rows === null ? null : { rows, count: end };
    const uniformOwn =
      typeof rowIds === "number" &&
      rowIds >= memtable.firstRowId &&
      rowIds + count <= memtable.firstRowId + memtable.rowCount;
    const keys = this.#keys;
    for (let idx = startIdx; idx < indexes.length; idx++) {
      const index = need(indexes[idx]);
      if (this.statement.catalog.index(index.id)?.invalid === true) continue;
      const delta = memtable.deltas.get(index.id);
      if (delta === undefined) continue;
      const noNulls = index.columnIds.every((id) => {
        const vector = columns[this.#columnIndex(id)];
        return vector?.form === "flat" && vector.validity === null;
      });
      const keyCols = this.#keyColumns(index, columns);
      let cursor = idx === startIdx ? startCursor : from;
      const indexFirst =
        idx === startIdx && startIndexFirst >= 0 ? startIndexFirst : delta.entryCount;
      while (cursor < end) {
        const batchFirst = delta.entryCount;
        try {
          const result = encodeKeyBatch(
            "equality",
            keyCols,
            { length: rows === null ? end : total, selection },
            keys,
            cursor,
          );
          if (!result.done && result.reason === "denied")
            throw new MemtableMemoryError(result.requiredBytes);
          if (result.encoded === 0) throw new Error("A nonempty key batch made no progress");
          const offset = cursor - from;
          const part = result.encoded;
          const appended =
            typeof rowIds === "number" &&
            noNulls &&
            delta.addOrderedBatch(keys.writer.bytes, keys.offsets, part, rowIds + offset, seq);
          if (!appended)
            delta.addBatch(
              keys.writer.bytes,
              keys.offsets,
              part,
              rowIds,
              offset,
              seq,
              false,
              noNulls
                ? undefined
                : (k) => {
                    const at = from + offset + k;
                    return this.#hasNullKey(index, columns, rows === null ? at : (rows[at] ?? 0));
                  },
            );
          cursor += part;
        } finally {
          keys.writer.reset();
          // Record completed entries even if a later allocation throws or we yield mid-index.
          const addedNow = delta.entryCount - batchFirst;
          if (addedNow > 0) {
            if (!uniformOwn) tx.nonUniformDeltaUndos++;
            tx.pushUndo({
              kind: "delta",
              statement: this.statement.ordinal,
              delta,
              entry: batchFirst,
              count: addedNow,
              uniformOwn,
            });
          }
        }
        if (cursor < end && taskClock.due(WRITE_SLICE_MS)) {
          const nextIdx = idx;
          const nextCursor = cursor;
          return yieldTask().then(() =>
            this.statement.guard(() =>
              this.#putValidKeys(
                indexes,
                columns,
                rows,
                rowIds,
                memtable,
                from,
                count,
                command,
                sameKeys,
                nextIdx,
                nextCursor,
                indexFirst,
              ),
            ),
          );
        }
      }
      const added = delta.entryCount - indexFirst;
      if (added > 0 && !command && index.unique && sameKeys?.has(index.id) !== true) {
        const check =
          added === 1
            ? this.#suspectOne(index, delta, indexFirst)
            : this.#suspect(index, delta, indexFirst, delta.entryCount);
        if (check !== undefined) {
          const nextIdx = idx + 1;
          return check.then(() =>
            nextIdx < indexes.length
              ? this.statement.guard(() =>
                  this.#putValidKeys(
                    indexes,
                    columns,
                    rows,
                    rowIds,
                    memtable,
                    from,
                    count,
                    command,
                    sameKeys,
                    nextIdx,
                  ),
                )
              : undefined,
          );
        }
      }
      if (idx + 1 < indexes.length && taskClock.due(WRITE_SLICE_MS)) {
        const nextIdx = idx + 1;
        return yieldTask().then(() =>
          this.statement.guard(() =>
            this.#putValidKeys(
              indexes,
              columns,
              rows,
              rowIds,
              memtable,
              from,
              count,
              command,
              sameKeys,
              nextIdx,
            ),
          ),
        );
      }
    }
    return undefined;
  }

  /**
   * Records every key of delta entries `from … to − 1` that more than one live row holds now
   * (re-verified at the end of the statement). The keys are read from the delta's arena, which
   * keeps them (no copies).
   */
  #suspectOne(index: IndexDef, delta: KeyDelta, from: number): Promise<void> | undefined {
    // Retained writers across DDL keep the existing catalog/view checks.
    if (this.statement.catalog.table(this.tableId) !== this.def)
      return this.#suspect(index, delta, from, from + 1);
    const slot = delta.keyOf(from);
    if (delta.head(slot) === from && delta.nextEntry(from) < 0) {
      const key = delta.keyBytes(slot);
      const table = need(this.statement.tx.hooks.state().tables.get(this.tableId));
      // A synchronous range/chain proof needs no snapshot, pin, reader or skipped-run Set.
      if (otherIndexLayersEndBefore(table, index.id, key, delta)) return undefined;
    }
    return this.#suspect(index, delta, from, from + 1);
  }

  /** The existing batch checker, with the single-key proof outside its hot body. */
  #suspect(index: IndexDef, delta: KeyDelta, from: number, to: number): Promise<void> | undefined {
    const current = this.statement.current();
    const reader = this.statement.keyIndex(nonUnique(index), current.internalTable(this.tableId));
    // The batch's key range, compared in the arena (views only for the two bounds).
    const bytes = delta.keyArena();
    let low = delta.keyOf(from);
    let high = low;
    const proven = to <= delta.ascendingEntryPrefix;
    if (proven) high = delta.keyOf(to - 1);
    for (let entry = from + 1; !proven && entry < to; entry++) {
      const slot = delta.keyOf(entry);
      const start = delta.keyStart(slot);
      const end = delta.keyEnd(slot);
      if (delta.ascendingKeys) {
        if (slot < low) low = slot;
        if (slot > high) high = slot;
      } else {
        if (compareBytes(bytes, start, end, bytes, delta.keyStart(low), delta.keyEnd(low)) < 0)
          low = slot;
        if (compareBytes(bytes, start, end, bytes, delta.keyStart(high), delta.keyEnd(high)) > 0)
          high = slot;
      }
    }
    const lowKey = delta.keyBytes(low);
    const highKey = delta.keyBytes(high);
    // No other layer can hold the batch's keys (perf step 3): a key is a suspect only if its own
    // chain in this delta holds another entry, so most keys need no lookup at all. When the batch
    // also lies in the strictly ascending distinct-key prefix, every entry is the sole entry of its
    // key and no scan is needed at all.
    const alone = !reader.othersOverlap(lowKey, highKey, delta);
    if (proven && alone) return undefined;
    reader.skipRunsOutside(lowKey, highKey);
    const run = (first: number): Promise<void> | undefined => {
      for (let entry = first; entry < to; entry++) {
        if (entry > first && ((entry - first) & 255) === 0 && taskClock.due(WRITE_SLICE_MS))
          return yieldTask().then(() => this.statement.guard(() => run(entry)));
        const slot = delta.keyOf(entry);
        if (alone && delta.head(slot) === entry && delta.nextEntry(entry) < 0) continue;
        const found = reader.countRange(
          delta.keyArena(),
          delta.keyStart(slot),
          delta.keyEnd(slot),
          delta.keyHash(slot),
          delta.keyBloomHash(slot),
        );
        if (found instanceof Promise)
          return found.then((count) => {
            if (count > 1)
              this.statement.suspects.push({
                tableId: this.tableId,
                indexId: index.id,
                key: delta.keyBytes(slot).slice(),
              });
            return run(entry + 1);
          });
        if (found > 1)
          this.statement.suspects.push({
            tableId: this.tableId,
            indexId: index.id,
            key: delta.keyBytes(slot).slice(),
          });
      }
      return undefined;
    };
    return run(from);
  }

  #childChecks(
    columns: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[],
    from: number,
    take: number,
    /** The versions these rows replace, the first of them at `replacedFrom`. */
    replaced: ReplacedRows | undefined,
    replacedFrom: number,
  ): void {
    const total = columns[0]?.length ?? from + take;
    if (!this.def.foreignKeys.some(({ enforced }) => enforced)) return;
    /**
     * The last version from before the statement. A later one may wait for its own check, which does
     * not look at versions that are gone: the one that replaces it is checked for all it holds.
     */
    const before = replaced === undefined ? 0 : lastRowId(this.statement.view, this.tableId);
    const isOwn = (at: number): boolean => (replaced?.rowIds[replacedFrom + at] ?? 0) > before;
    let anyOwn = false;
    if (replaced !== undefined) for (let at = 0; at < take && !anyOwn; at++) anyOwn = isOwn(at);
    for (const fk of this.def.foreignKeys) {
      if (!fk.enforced) continue;
      // PostgreSQL checks no reference that an UPDATE left as it was.
      const assigned = replaced === undefined || fk.columnIds.some(replaced.assigns);
      if (!assigned && !anyOwn) continue;
      const parent = this.statement.catalog.table(fk.parentTableId);
      const parentIndex = parent?.indexes.find((index) => index.id === fk.parentIndexId);
      if (parentIndex === undefined) continue;
      // Encode the child columns in the parent key's order (same types: DDL checked).
      const index: IndexDef = { ...parentIndex, tableId: this.tableId, columnIds: fk.columnIds };
      /** Of an UPDATE's own rows, the keys they held. (An action's changed.) */
      const held: Uint8Array[] | null = replaced === undefined || replaced.acts ? null : [];
      if (held !== null)
        for (const { keys, count: part } of this.#encode(
          index,
          need(replaced).old,
          null,
          need(replaced).rowIds.length,
          replacedFrom,
          take,
        ))
          for (let k = 0; k < part; k++) held.push(keys.key(k).slice());
      for (const { keys, offset, count: part } of this.#encode(
        index,
        columns,
        rows,
        total,
        from,
        take,
      ))
        for (let k = 0; k < part; k++) {
          const at = offset + k,
            row = rows === null ? from + at : (rows[from + at] ?? 0);
          if (this.#hasNullKey(index, columns, row)) continue;
          const key = keys.key(k);
          if (!anyOwn || !isOwn(at)) {
            if (!assigned) continue;
            const was = held?.[at];
            if (was !== undefined && compareBytes(key, 0, key.length, was, 0, was.length) === 0)
              continue;
          }
          this.statement.childChecks.push({
            childTableId: this.tableId,
            rowId: rowIds[at] ?? 0,
            place: replaced?.rowIds[replacedFrom + at] ?? rowIds[at] ?? 0,
            fkId: fk.id,
            parentTableId: fk.parentTableId,
            parentIndexId: fk.parentIndexId,
            key: key.slice(),
          });
        }
    }
  }

  /** Row ids of the active rows' locators (column 0), applying the row-affected-twice rule. */
  #targets(batch: Batch): MaybePromise<{ rows: Uint16Array; rowIds: number[] }> {
    const locators = batch.columns[0];
    if (
      locators?.form !== "flat" ||
      locators.data.layout !== "f64" ||
      locators.type.kind !== "locator"
    )
      throw new TypeError("Column 0 must be a flat locator vector");
    const snapshot = this.#inputView ?? this.statement.view;
    snapshot.check();
    const view = snapshot.internalTable(this.tableId);
    // Locators of a storage generation this statement's TRUNCATE replaced name rows that are gone
    // (row ids continue past them, so none names a row of the new generation): they target
    // nothing, as a row already removed is skipped (a saved locator deleted the
    // replacement row).
    const gone =
      view.tableView.generation !==
      this.statement.tx.hooks.state().tables.get(this.tableId)?.generation;
    const locatorValues = locators.data.values;
    const tracker = this.#uniqueTargets ? undefined : this.statement.targets;
    let touched =
      this.#uniqueTargets || tracker ? undefined : this.statement.touched.get(this.tableId);
    if (!this.#uniqueTargets && !tracker && touched === undefined) {
      touched = new Set();
      this.statement.touched.set(this.tableId, touched);
    }
    const kept: number[] = [];
    const rowIds: number[] = [];
    const active = activeRows(batch);
    // Row ids less locators, for the segment of the last one: locators come in runs of a segment.
    let segment = -1;
    let base = 0;
    const visit = (from: number): MaybePromise<void> => {
      for (let k = from; k < active.length; k++) {
        const row = need(active[k]);
        if (
          locators.validity !== null &&
          ((locators.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0
        )
          throw new TypeError("An update or delete target has a null locator");
        snapshot.check();
        if (gone) continue;
        const locator = locatorValues[row] ?? 0;
        if (Math.floor(locator / 65_536) !== segment) {
          base = view.rowId(locator) - locator;
          segment = Math.floor(locator / 65_536);
        }
        const rowId = base + locator;
        const keep = (seen: boolean) => {
          if (seen) {
            if (this.#onRepeat === "error") throw new RepeatedTargetError(this.tableId, row);
            return;
          }
          touched?.add(rowId);
          kept.push(row);
          rowIds.push(rowId);
        };
        const seen = tracker?.testAndSet(this.tableId, rowId) ?? touched?.has(rowId) ?? false;
        if (seen instanceof Promise)
          return seen.then((value) => {
            snapshot.check();
            keep(value);
            return visit(k + 1);
          });
        keep(seen);
      }
    };
    return settle(visit(0), () => ({ rows: Uint16Array.from(kept), rowIds }));
  }

  read(
    locators: readonly number[],
    columns?: ReadonlySet<number>,
  ): MaybePromise<Array<FlatVector | undefined>> {
    const table = (this.#inputView ?? this.statement.view).internalTable(this.tableId);
    const rowIds = locators.map((locator) => table.rowId(locator));
    if (columns === undefined || columns.size >= this.def.columns.length) {
      return this.statement.readRows(table, rowIds);
    }
    return this.statement.readRowColumns(table, rowIds, columns);
  }

  update(
    batch: Batch,
    written: Selection | null,
    prefetched?: PrefetchedRows,
  ): MaybePromise<number> {
    checkBatchRows(batch);
    checkBatchValues(batch, 1, (k) => {
      const id = this.#assigned[k];
      return this.def.columns.find((column) => column.id === id)?.name ?? String(id);
    });
    return this.statement.guard(() => {
      this.statement.checkLegacyWrite();
      this.statement.beginMutation();
      this.#checkShape(batch.columns, 1, this.#assigned);
      return this.statement.after(this.#targets(batch), ({ rows, rowIds }) => {
        if (written !== null) {
          written.rows.set(rows);
          written.count = rows.length;
        }
        if (rowIds.length === 0) return 0;
        const sources = this.#assigned.map((_, k) => ({
          vector: need(batch.columns[k + 1]),
          rows,
        }));
        const old = this.#prefetchedOld(
          batch,
          rows,
          prefetched,
          this.#updateOldColumnIds(this.#assigned, false),
        );
        const update = (from: number, to: number) =>
          to - from === rowIds.length
            ? this.#update(rowIds, this.#assigned, sources, false)
            : this.#update(
                rowIds.slice(from, to),
                this.#assigned,
                sources.map(({ vector }) => ({ vector, rows: rows.slice(from, to) })),
                false,
              );
        const { triggers } = this.statement;
        const finish = (): MaybePromise<number> =>
          this.#writeSliceDue(rowIds.length)
            ? yieldTask().then(() => rowIds.length)
            : rowIds.length;
        const pending =
          old === undefined
            ? this.#inSteps(rowIds.length, this.def.columns, update)
            : this.#update(rowIds, this.#assigned, sources, false, old);
        if (triggers === undefined) return settle(pending, finish);
        return this.statement.after(pending, () =>
          this.statement.after(this.statement.fireTriggers(), finish),
        );
      });
    });
  }

  /**
   * The caller's read of the rows this update targets (`PrefetchedRows`), used as the old versions
   * an update tombstones, compares and keeps unassigned values from, as `readRows` would return
   * them. Undefined, so the rows are read, unless every target is among them (the view the
   * locators come from, `#targets`, is the one they were read in; a row this statement already
   * rewrote is a repeat, refused there) and the values are this table's columns in catalog order.
   * The caller's vectors must stay unchanged until the update settles; they are copied where only
   * some rows are targets, and where the table has referenced keys (below).
   */
  #prefetchedOld(
    batch: Batch,
    rows: Uint16Array,
    prefetched: PrefetchedRows | undefined,
    neededIds: ReadonlySet<number>,
  ): Array<Vector | undefined> | undefined {
    if (prefetched === undefined) return undefined;
    const locators = batch.columns[0];
    if (locators?.form !== "flat" || locators.data.layout !== "f64") return undefined;
    const { columns } = this.def;
    const { columnIds, values, readColumns } = prefetched;
    if (
      columnIds.length !== columns.length ||
      values.length !== columns.length ||
      columns.some((column, c) => columnIds[c] !== column.id)
    )
      return undefined;
    if (readColumns !== undefined) {
      for (const id of neededIds) if (!readColumns.has(id)) return undefined;
    }
    for (let c = 0; c < columns.length; c++) {
      const column = need(columns[c]);
      if (readColumns !== undefined && !neededIds.has(column.id)) continue;
      if (values[c] === undefined) return undefined;
    }
    const found = new Uint16Array(rows.length);
    let at = -1;
    for (const [k, row] of rows.entries()) {
      at = prefetched.locators.indexOf(locators.data.values[row] ?? -1, at + 1);
      if (at < 0) return undefined;
      found[k] = at;
    }
    // Nothing keeps the old rows past the step unless a referenced key changes: then parent-key
    // checks keep the new rows' vectors (`#parentChecksForChange`), which reuse unassigned old
    // ones, until the statement ends. Borrow otherwise; the caller's buffers live until the
    // update settles.
    if (
      this.#handedOn(this.#assigned, false).size === 0 &&
      found.length === prefetched.locators.length &&
      columns.every(
        (column, c) =>
          (readColumns !== undefined && !neededIds.has(column.id)) || values[c]?.form === "flat",
      )
    )
      return columns.map((column, c) =>
        readColumns !== undefined && !neededIds.has(column.id) ? undefined : values[c],
      );
    return columns.map((column, c) => {
      if (readColumns !== undefined && !neededIds.has(column.id)) return undefined;
      const chunk = new ColumnChunk(column.type);
      chunk.append(need(values[c]), found, 0, found.length);
      return chunk.view();
    });
  }

  /**
   * Old-row columns an update actually needs: unassigned columns (carried forward into the new
   * row), every index's key columns (tombstones, parent-key checks, unique-swap checks, live
   * rekeys, and enforced foreign keys — every enforced FK has a supporting index in `table.indexes`
   * per access/catalog.ts), trigger-read OLD columns, and generated targets when `generate` runs
   * inside `#update`.
   */
  #updateOldColumnIds(columnIds: readonly number[], generate: boolean): Set<number> {
    const assignedIds = new Set(columnIds);
    const needed = new Set<number>();
    for (const column of this.def.columns) {
      if (!assignedIds.has(column.id) || (generate && column.generatedSql !== null)) {
        needed.add(column.id);
      }
    }
    for (const index of this.def.indexes) {
      for (const id of index.columnIds) needed.add(id);
    }
    const triggerOld = this.statement.triggers?.oldColumns(this.tableId, "update");
    if (triggerOld != null) {
      for (const id of triggerOld) needed.add(id);
    }
    const liveWatched = this.statement.tx.hooks.watched?.watchedColumns(this.tableId);
    if (liveWatched != null) {
      for (const id of liveWatched) needed.add(id);
    }
    return needed;
  }

  /**
   * Batched update for `ON UPDATE CASCADE` (`#follow`): updates `rowIds` in chunks of
   * `MEMORY_CHUNK_ROWS`, where `perColumn[c][r]` gives the new `{ vector, row }` for column
   * `columnIds[c]` of `rowIds[r]`.
   */
  async applyFollowBatch(
    rowIds: readonly number[],
    columnIds: readonly number[],
    perColumn: ReadonlyArray<ReadonlyArray<{ readonly vector: Vector; readonly row: number }>>,
    generate: boolean,
  ): Promise<void> {
    this.statement.checkLegacyWrite();
    for (let from = 0, size: number; from < rowIds.length; from += size) {
      size = this.statement.stepRows;
      const ids = rowIds.slice(from, from + size);
      const n = ids.length;
      const identity = new Uint16Array(n);
      for (let i = 0; i < n; i++) identity[i] = i;
      const sources = columnIds.map((columnId, c) => {
        const list = need(perColumn[c]);
        const first = need(list[from]);
        let sameVector = true;
        for (let i = 1; i < n; i++) {
          if (list[from + i]?.vector !== first.vector) {
            sameVector = false;
            break;
          }
        }
        if (sameVector) {
          const rows = new Uint16Array(n);
          for (let i = 0; i < n; i++) rows[i] = list[from + i]?.row ?? 0;
          return { vector: first.vector, rows };
        }
        const colDef = need(this.def.columns[this.#columnIndex(columnId)]);
        const chunk = new ColumnChunk(colDef.type);
        const one = new Uint16Array(1);
        for (let i = 0; i < n; i++) {
          const item = need(list[from + i]);
          one[0] = item.row;
          chunk.append(item.vector, one, 0, 1);
        }
        return { vector: chunk.view(), rows: identity };
      });
      const done = this.statement.guard(() => this.#update(ids, columnIds, sources, generate));
      if (done instanceof Promise) await done;
      await this.statement.fireTriggers();
    }
  }

  /**
   * An update a foreign-key action writes: every row gets the same value per assigned column
   * (`row` of `vector`), and stored generated columns are recomputed (`TableRules.generate`).
   * Row ids are this table's current rows; more than a chunk is done chunk by chunk.
   */
  async applyUpdate(
    rowIds: readonly number[],
    columnIds: readonly number[],
    values: ReadonlyArray<{ readonly vector: Vector; readonly row: number }>,
    generate: boolean,
  ): Promise<void> {
    this.statement.checkLegacyWrite();
    for (let from = 0, size: number; from < rowIds.length; from += size) {
      size = this.statement.stepRows;
      const ids = rowIds.slice(from, from + size);
      const rows = new Uint16Array(ids.length);
      const sources = values.map((value) => {
        rows.fill(value.row);
        return { vector: value.vector, rows: rows.slice() };
      });
      const done = this.statement.guard(() => this.#update(ids, columnIds, sources, generate));
      if (done instanceof Promise) await done;
      await this.statement.fireTriggers();
    }
  }

  /** A delete a foreign-key action writes (ON DELETE CASCADE). */
  async applyDelete(rowIds: readonly number[]): Promise<void> {
    this.statement.checkLegacyWrite();
    for (let from = 0, size: number; from < rowIds.length; from += size) {
      size = this.statement.stepRows;
      const ids = rowIds.slice(from, from + size);
      const done = this.statement.guard(() => this.#delete(ids));
      if (done instanceof Promise) await done;
      await this.statement.fireTriggers();
    }
  }

  /**
   * Rewrites rows `rowIds`: column `columnIds[c]` takes `sources[c].vector` at physical rows
   * `sources[c].rows[k]` for row k; the others keep their old values.
   */
  #update(
    rowIds: readonly number[],
    columnIds: readonly number[],
    sources: ReadonlyArray<{ readonly vector: Vector; readonly rows: Uint16Array }>,
    generate: boolean,
    /** The old rows when the caller read them already (`#prefetchedOld`). */
    prefetched?: Array<Vector | undefined>,
  ): MaybePromise<void> {
    const halves = (from: number, to: number) =>
      this.#update(
        rowIds.slice(from, to),
        columnIds,
        sources.map(({ vector, rows }) => ({ vector, rows: rows.slice(from, to) })),
        generate,
      );
    const current = this.statement.current();
    const table = current.internalTable(this.tableId);
    const assignedIds = new Set(columnIds);
    const unchangedIds = new Set<number>();
    for (const column of this.def.columns) {
      if (!assignedIds.has(column.id) && !(generate && column.generatedSql !== null)) {
        unchangedIds.add(column.id);
      }
    }
    const readIds = this.#updateOldColumnIds(columnIds, generate);
    return this.#readStep(
      rowIds.length,
      () =>
        prefetched ??
        (readIds.size >= this.def.columns.length
          ? this.statement.readRows(table, rowIds, unchangedIds)
          : this.statement.readRowColumns(table, rowIds, readIds, unchangedIds)),
      halves,
      (old) => {
        const assigned = new Map(columnIds.map((columnId, k) => [this.#columnIndex(columnId), k]));
        const columns: FlatVector[] = this.def.columns.map((column, c) => {
          const k = assigned.get(c);
          // Generated outputs replace data in this wrapper. OLD must keep its own wrapper
          // for deletion, parent-key comparisons and rollback; underlying bytes stay borrowed.
          if (k === undefined) {
            const previous = need(old[c]);
            if (previous.form !== "flat") throw new TypeError("Missing flat old column");
            return generate && column.generatedSql !== null ? { ...previous } : previous;
          }
          const source = need(sources[k]);
          if (
            source.vector.form === "flat" &&
            layoutOf(column.type) !== "decimal" &&
            source.vector.length === source.rows.length &&
            isIdentitySelection(source.rows) &&
            // The caller fills its vectors again; children read their new key when the statement ends.
            !this.#isReferenced(column.id)
          ) {
            return generate && column.generatedSql !== null ? { ...source.vector } : source.vector;
          }
          return gatherExactFlatVector(column.type, source.vector, source.rows);
        });
        const written = (
          columns: FlatVector[],
          columnIds: readonly number[],
          generate: boolean,
        ): MaybePromise<void> => this.#updateRows(rowIds, columnIds, old, columns, generate);
        if (!this.#follows) return written(columns, columnIds, generate);
        return this.statement.after(
          this.#followedUpdate(columnIds, old, columns, rowIds.length),
          (followed) =>
            followed === null
              ? written(columns, columnIds, generate)
              : written(followed.columns, followed.columnIds, true),
        );
      },
    );
  }

  /**
   * An update's new rows with current keys for the old ones that the foreign keys it assigns name;
   * null when there are none. A foreign key it assigns in part names a key with its other columns,
   * so more columns than assigned may change. Claims the primary keys (`KeyMoves.claim`).
   */
  async #followedUpdate(
    columnIds: readonly number[],
    old: ReadonlyArray<Vector | undefined>,
    columns: readonly FlatVector[],
    length: number,
  ): Promise<{ columns: FlatVector[]; columnIds: readonly number[] } | null> {
    const moves = need(this.statement.moves);
    const batch: Batch = { length, columns, selection: null };
    const next = await this.#replaced(batch, { old, assigned: columnIds }, this.#retired);
    const changed =
      next === batch
        ? columnIds
        : this.def.columns.flatMap(({ id, generatedSql }, c) =>
            columnIds.includes(id) || (generatedSql === null && next.columns[c] !== columns[c])
              ? [id]
              : [],
          );
    if (primaryIndex(this.def)?.columnIds.some((id) => changed.includes(id)) === true)
      await moves.claim(this.def, next.columns, null, length, old, this.#retired === "take");
    return next === batch ? null : { columns: next.columns as FlatVector[], columnIds: changed };
  }

  #moved(
    old: ReadonlyArray<Vector | undefined>,
    next: readonly Vector[],
    rowIds: readonly number[],
  ): MaybePromise<void> {
    const { moves } = this.statement;
    const keys = moves?.changed(this.def, old, next, rowIds) ?? null;
    return keys === null ? undefined : moves?.moved(this.def, keys);
  }

  /** Writes complete new versions (`columns`) of rows `rowIds`, which were `old`. */
  #updateRows(
    rowIds: readonly number[],
    columnIds: readonly number[],
    old: ReadonlyArray<Vector | undefined>,
    columns: FlatVector[],
    generate: boolean,
  ): MaybePromise<void> {
    const all = Uint16Array.from({ length: rowIds.length }, (_, k) => k);
    const rules = generate ? this.statement.rules(this.tableId) : null;
    const batch: Batch = { length: rowIds.length, columns, selection: null };
    const generated = rules?.generateAsync
      ? rules.generateAsync(batch, columnIds)
      : rules?.generate(batch, columnIds);
    return this.statement.after(generated, () =>
      this.statement.after(this.#validate(columns, all, rowIds.length, columnIds), () => {
        const removal: stepCharges.DeleteStep = {
          old,
          next: columns,
          plan: { rows: null, from: 0, count: rowIds.length },
          referenced: this.#handedOn(columnIds, generate),
          kept: new Set(this.#keptIndexes(columnIds, generate).map((index) => index.id)),
        };
        const assigns = (columnId: number): boolean => this.#assigns(columnIds, generate, columnId);
        // Every old version is tombstoned before any new version is inserted (unique-key swaps,
        // trigger and change-feed order, arbiters against old versions rely on it). A delete half
        // whose tombstone keys fit one step runs, with its parent-key checks, in its insert half's
        // (first) step, admitted for all of them before any allocates (LIVE_KEY_WRITER_UNSTEPPED):
        // never refused between its halves. A wider one runs as its own steps (`#deleteSlices`),
        // all before the first insert slice.
        const undoStart = this.statement.tx.undo.length;
        const liveCols = this.statement.tx.liveWatchedFor(this.tableId, rowIds.length);
        const slices = this.#deleteSlices(removal);
        const remove = (plan: RowPlan): MaybePromise<void> =>
          this.statement.after(
            this.#deleteRows(
              this.statement.current().internalTable(this.tableId),
              rowIds,
              old,
              plan.from,
              plan.count,
            ),
            () => {
              this.#parentChecksForChange(removal, columns, assigns, rowIds, plan.from, plan.count);
            },
          );
        const combined: stepCharges.DeleteStep = { ...removal, combined: true };
        const deleted =
          slices.length === 1 ? undefined : this.#deleteSteps(removal, rowIds, slices, remove);
        const added = this.statement.after(deleted, () =>
          this.insertRows(
            columns,
            all,
            all.length,
            {
              rowIds,
              old,
              sameKeys: this.#sameKeys(columnIds, generate),
              assigns,
              acts: generate,
            },
            slices.length > 1
              ? undefined
              : {
                  bytes: stepCharges.deleteMetadata(this.#step, combined),
                  growth: (plan) => {
                    const marks = this.#markBytes(rowIds);
                    return (
                      stepCharges.deleteGrowth(this.#step, combined, marks) +
                      stepCharges.updateInsertGrowth(this.#step, columns, plan, combined, marks)
                    );
                  },
                  run: () => remove(removal.plan),
                },
          ),
        );
        return this.statement.after(added, () => {
          if (this.tableId === KEY_FORWARDS_TABLE_ID) return undefined;
          if (liveCols !== null)
            this.statement.tx.liveImages?.capture(
              this.statement.tx.hooks.watched,
              this.statement.tx.undo,
              this.statement.ordinal,
              this.def,
              liveCols,
              old,
              columns,
              null,
              0,
              rowIds.length,
              (colId) => this.#assigns(columnIds, generate, colId),
              undoStart,
              (entry) => this.statement.tx.pushUndo(entry),
            );
          if (rowIds.length > 0) this.statement.noteFtsMutation(this.tableId, "update");
          this.statement.triggers?.capture(
            this.tableId,
            "update",
            old,
            columns,
            null,
            rowIds.length,
          );
          return primaryIndex(this.def)?.columnIds.some((id) =>
            this.#assigns(columnIds, generate, id),
          )
            ? this.#moved(old, columns, rowIds)
            : undefined;
        });
      }),
    );
  }

  /** Whether a foreign key references a key that holds this column. */
  #isReferenced(columnId: number): boolean {
    return (
      this.#referenced.size + this.#followed.size > 0 &&
      this.def.indexes.some(
        (index) =>
          (this.#referenced.has(index.id) || this.#followed.has(index.id)) &&
          index.columnIds.includes(columnId),
      )
    );
  }

  /**
   * The indexes whose old and new keys an update assigning `columnIds` keeps for the foreign keys
   * that name them. One that only NOT ENFORCED keys name is among them where the update writes it.
   */
  #handedOn(columnIds: readonly number[], generate: boolean): ReadonlySet<number> {
    if (this.#followed.size === 0) return this.#referenced;
    const written = this.def.indexes.filter(
      (index) =>
        this.#followed.has(index.id) &&
        index.columnIds.some((id) => this.#assigns(columnIds, generate, id)),
    );
    return written.length === 0
      ? this.#referenced
      : new Set([...this.#referenced, ...written.map(({ id }) => id)]);
  }

  /**
   * The unique indexes an update assigning `columnIds` cannot change: none of their key columns is
   * assigned, or recomputed as a generated column (`generate`). Its new versions keep those keys,
   * and their old versions are tombstoned in the same step, so each key keeps the live holders it
   * had before the step. Probing it again (`#suspect`) could only find a duplicate an earlier step
   * created, and that step recorded the key as a suspect, which the statement's end verifies; a
   * pre-existing duplicate cannot exist once a statement has verified. Plain UPDATEs of non-key
   * columns and ON CONFLICT DO UPDATE (whose arbiter key cannot be assigned) skip the probe.
   */
  #sameKeys(columnIds: readonly number[], generate: boolean): ReadonlySet<number> | undefined {
    let same: Set<number> | undefined;
    for (const index of this.#keptIndexes(columnIds, generate))
      if (index.unique) (same ??= new Set()).add(index.id);
    return same;
  }

  /** The indexes, unique or not, whose keys an update assigning `columnIds` keeps (`#sameKeys`'s
   * rule): its new versions' keys are their old versions' keys. */
  #keptIndexes(columnIds: readonly number[], generate: boolean): IndexDef[] {
    return this.def.indexes.filter(
      (index) => !index.columnIds.some((id) => this.#assigns(columnIds, generate, id)),
    );
  }

  #assigns(columnIds: readonly number[], generate: boolean, columnId: number): boolean {
    return (
      columnIds.includes(columnId) ||
      (generate && this.def.columns[this.#columnIndex(columnId)]?.generatedSql != null)
    );
  }

  delete(batch: Batch, written: Selection | null): MaybePromise<number> {
    checkBatchRows(batch);
    return this.statement.guard(() => {
      this.statement.checkLegacyWrite();
      this.statement.beginMutation();
      if (batch.columns.length !== 1)
        throw new TypeError("A delete batch holds the locator column only");
      return this.statement.after(this.#targets(batch), ({ rows, rowIds }) => {
        if (written !== null) {
          written.rows.set(rows);
          written.count = rows.length;
        }
        if (rowIds.length === 0) return 0;
        const remove = (from: number, to: number) =>
          this.#delete(to - from === rowIds.length ? rowIds : rowIds.slice(from, to));
        const { triggers } = this.statement;
        const finish = (): MaybePromise<number> =>
          this.#writeSliceDue(rowIds.length)
            ? yieldTask().then(() => rowIds.length)
            : rowIds.length;
        const pending = this.#inSteps(
          rowIds.length,
          this.#deleteColumnDefs(
            this.statement.tx.hooks.watched?.watchedColumns(this.tableId) ?? null,
          ),
          remove,
        );
        if (triggers === undefined) return settle(pending, finish);
        return this.statement.after(pending, () =>
          this.statement.after(this.statement.fireTriggers(), finish),
        );
      });
    });
  }

  /** The widest row of a step so far, in bytes of its old version (`#inSteps`). */
  #oldRowBytes = 0;

  /**
   * Runs a batch of `count` rows in steps that hold about `BATCH_TARGET_BYTES` of old rows, of
   * which each reads `columns`: where one of them has no fixed width, a small first step shows how
   * wide the rows are; then up to a chunk goes at once. The cost of a step
   * (a read, an admission, an undo record, an index-order merge) is paid by many rows, and a wide
   * table's rows are still held a few at a time.
   */
  #inSteps(
    count: number,
    columns: readonly ColumnDef[],
    step: (from: number, to: number) => MaybePromise<void>,
  ): MaybePromise<void> {
    if (this.#oldRowBytes === 0 && columns.every(({ type }) => layoutOf(type) !== "varlen"))
      this.#oldRowBytes = columns.reduce((bytes, { type }) => bytes + dataBytes(type, 1), 1);
    let from = 0;
    const next = (): MaybePromise<void> => {
      while (from < count) {
        const bytes = this.#oldRowBytes;
        const rows =
          bytes === 0
            ? SMALL_STEP_ROWS
            : Math.min(
                this.statement.stepRows,
                Math.max(SMALL_STEP_ROWS, Math.floor(BATCH_TARGET_BYTES / bytes)),
              );
        const to = Math.min(count, from + rows);
        const done = step(from, to);
        from = to;
        if (done instanceof Promise) return done.then(() => this.statement.guard(next));
        if (from < count && taskClock.due(WRITE_SLICE_MS))
          return yieldTask().then(() => this.statement.guard(next));
      }
    };
    return next();
  }

  /**
   * Reads a step's `count` old rows and gives them to `write`. A read the memory cap refused is
   * done in halves (`half`, each a step of its own) down to `SMALL_STEP_ROWS`: nothing is written
   * before the read, and a statement's steps may be cut anywhere (its unique, foreign-key and
   * FTS checks wait for its end).
   */
  #readStep<T extends ReadonlyArray<Vector | undefined>>(
    count: number,
    read: () => MaybePromise<T>,
    half: (from: number, to: number) => MaybePromise<void>,
    writeRows: (old: T) => MaybePromise<void>,
  ): MaybePromise<void> {
    const statement = this.statement;
    const use = (old: T): MaybePromise<void> => {
      let bytes = 0;
      for (const vector of old)
        if (vector?.form === "flat")
          bytes += dataBytes(
            vector.type,
            count,
            vector.data.layout === "varlen" ? (vector.data.offsets[count] ?? 0) : 0,
          );
      this.#oldRowBytes = Math.max(this.#oldRowBytes, 1, bytes / count);
      return writeRows(old);
    };
    const halves = (): MaybePromise<void> => {
      const middle = count >>> 1;
      return statement.guard(() => statement.after(half(0, middle), () => half(middle, count)));
    };
    const refused = (error: unknown): MaybePromise<void> => {
      if (!(error instanceof MemoryAdmissionError) || count <= SMALL_STEP_ROWS) throw error;
      return halves();
    };
    const unwritten = (error: unknown): MaybePromise<void> => {
      if (!(error instanceof StepRefusedError)) throw error;
      statement.stepRows = Math.min(statement.stepRows, Math.max(SMALL_STEP_ROWS, count >>> 1));
      return halves();
    };
    const write = (rows: T): MaybePromise<void> => {
      let written: MaybePromise<void>;
      try {
        written = use(rows);
      } catch (error) {
        return unwritten(error);
      }
      return written instanceof Promise ? written.catch(unwritten) : written;
    };
    let old: MaybePromise<T>;
    try {
      old = read();
    } catch (error) {
      return refused(error);
    }
    if (!(old instanceof Promise)) return write(old);
    return old.then((rows) => statement.guard(() => write(rows)), refused);
  }

  /** The columns of every index's key. */
  #keyColumnDefs(): ColumnDef[] {
    return this.def.columns.filter(({ id }) =>
      this.def.indexes.some((index) => index.columnIds.includes(id)),
    );
  }

  /** What a delete reads of its old rows: index keys, trigger columns, and watched live columns. */
  #deleteColumnDefs(liveCols: readonly number[] | null = null): ColumnDef[] {
    const fired = this.statement.triggers?.oldColumns(this.tableId, "delete");
    const keys = this.#keyColumnDefs();
    if (fired == null && (liveCols === null || liveCols.length === 0)) return keys;
    return this.def.columns.filter(
      (column) =>
        fired?.has(column.id) === true ||
        liveCols?.includes(column.id) === true ||
        keys.includes(column),
    );
  }

  deleteRow(rowId: number): MaybePromise<void> {
    return this.statement.guard(() => {
      this.statement.beginMutation();
      return this.#delete([rowId]);
    });
  }

  /** Deletes current rows `rowIds` (≤ a chunk) and queues the keys they free for FK actions. */
  #delete(rowIds: readonly number[]): MaybePromise<void> {
    const current = this.statement.current();
    const liveCols = this.statement.tx.liveWatchedFor(this.tableId, rowIds.length);
    // Only what it uses of the old rows: every index's key (the referenced and the primary one's
    // are among them), trigger columns, and watched live columns.
    const read = new Set(this.#deleteColumnDefs(liveCols).map((column) => column.id));
    return this.#readStep(
      rowIds.length,
      () => this.statement.readRowColumns(current.internalTable(this.tableId), rowIds, read),
      (from, to) => this.#delete(rowIds.slice(from, to)),
      (old) => {
        const undoStart = this.statement.tx.undo.length;
        const removal: stepCharges.DeleteStep = {
          old,
          plan: { rows: null, from: 0, count: rowIds.length },
          referenced: this.#referenced,
        };
        const slices = this.#deleteSlices(removal);
        const removed = this.#deleteSteps(removal, rowIds, slices, (plan, k) =>
          this.statement.after(
            this.#deleteRows(
              this.statement.current().internalTable(this.tableId),
              rowIds,
              old,
              plan.from,
              plan.count,
            ),
            () => {
              for (const index of this.def.indexes)
                if (this.#referenced.has(index.id)) {
                  for (const { keys, offset, count } of this.#encode(
                    index,
                    old,
                    null,
                    rowIds.length,
                    plan.from,
                    plan.count,
                  ))
                    for (let r = 0; r < count; r++)
                      if (!this.#hasNullKey(index, old, plan.from + offset + r))
                        this.statement.parentChecks.push({
                          parentTableId: this.tableId,
                          indexId: index.id,
                          key: keys.key(r).slice(),
                          place: need(rowIds[plan.from + offset + r]),
                          next: null,
                        });
                }
              if (k === slices.length - 1 && rowIds.length > 0)
                this.statement.noteFtsMutation(this.tableId, "delete");
            },
          ),
        );
        const { triggers } = this.statement;
        if (triggers === undefined && liveCols === null) return removed;
        return this.statement.after(removed, () => {
          if (liveCols !== null)
            this.statement.tx.liveImages?.capture(
              this.statement.tx.hooks.watched,
              this.statement.tx.undo,
              this.statement.ordinal,
              this.def,
              liveCols,
              old,
              null,
              null,
              0,
              rowIds.length,
              null,
              undoStart,
              (entry) => this.statement.tx.pushUndo(entry),
            );
          triggers?.capture(this.tableId, "delete", old, null, null, rowIds.length);
        });
      },
    );
  }

  /**
   * A delete chunk's steps (LIVE_KEY_WRITER_UNSTEPPED): the whole chunk, or, while its widest
   * tombstone keys pass the batch target (`deleteKeyBytes`), halves of it, as an insert's wide
   * steps are (`#insertPreparedRows`). One step charged every row's tombstones at the live bound
   * could pass the cap where each of its halves fits: a wide UPDATE of 80 rows of 16,384-character
   * keys over two indexes was charged 51,711,708 B at a 64 MiB cap and refused, though main wrote it.
   */
  #deleteSlices(removal: stepCharges.DeleteStep): RowPlan[] {
    const slices: RowPlan[] = [];
    const total = removal.plan.count;
    for (let from = 0; from < total;) {
      let plan: RowPlan = { rows: null, from, count: total - from };
      while (
        plan.count > 1 &&
        stepCharges.deleteKeyBytes(this.#step, { ...removal, plan }) > BATCH_TARGET_BYTES
      )
        plan = { rows: null, from, count: Math.ceil(plan.count / 2) };
      slices.push(plan);
      from += plan.count;
    }
    return slices;
  }

  /**
   * Runs a delete chunk's `slices` in order, each its own step admitted before it allocates (its
   * tombstones, marks, key batch and copies charged the row account on demand, and were refused
   * 53200 part way beside a finite holder instead of waiting for it), and `run` inside each.
   */
  #deleteSteps(
    removal: stepCharges.DeleteStep,
    rowIds: readonly number[],
    slices: readonly RowPlan[],
    run: (plan: RowPlan, k: number) => MaybePromise<void>,
  ): MaybePromise<void> {
    let k = 0;
    const next = (): MaybePromise<void> =>
      this.statement.guard(() => {
        while (k < slices.length) {
          const at = k++;
          const plan = need(slices[at]);
          const slice: stepCharges.DeleteStep = { ...removal, plan };
          const ids = rowIds.slice(plan.from, plan.from + plan.count);
          const step = {};
          const admitted = this.statement.tx.hooks.admit(
            stepCharges.deleteMetadata(this.#step, slice),
            () => stepCharges.deleteGrowth(this.#step, slice, this.#markBytes(ids)),
            this.statement.memoryWait(),
            // Relief may publish the live memtable, so keep credit for a publication even if
            // the existing receiver would take the tombstones before admission.
            1,
            step,
          );
          const pending = settle(
            at === 0 ? this.#first(admitted, removal.plan.count) : admitted,
            () => this.#stored(step, () => this.statement.guard(() => run(plan, at))),
          );
          if (pending instanceof Promise) return pending.then(next);
          if (k < slices.length && taskClock.due(WRITE_SLICE_MS)) return yieldTask().then(next);
        }
      });
    return next();
  }

  /**
   * What marking `rowIds` deleted charges at its peak (`markTablesPeak`): each memtable's and each
   * durable group's mark table, found as `#deleteRows` finds them, every row counted new.
   * Read the published state directly: after relief we may need to price a new group, and making
   * a snapshot for that quote would charge a new metadata pin before admission.
   */
  #writeSliceDue(count: number): boolean {
    if (count <= 1 && (++this.#singleClockTick & 31) !== 0) return false;
    return taskClock.due(WRITE_SLICE_MS);
  }

  #markBytes(rowIds: readonly number[]): number {
    if (rowIds.length === 0) return 0;
    const table = need(this.statement.tx.hooks.state().tables.get(this.tableId));
    return quoteTableMarks(table, rowIds, 0, rowIds.length, this.statement.seq);
  }

  /** For rows whose referenced key changed (an UPDATE), the old key must not be left referenced. */
  #parentChecksForChange(
    { old, referenced, kept }: stepCharges.DeleteStep,
    next: readonly Vector[],
    assigns: (columnId: number) => boolean,
    rowIds: readonly number[],
    from = 0,
    take = rowIds.length - from,
  ): void {
    const count = rowIds.length;
    for (const index of this.def.indexes) {
      if (!referenced.has(index.id) || kept?.has(index.id) === true) continue;
      const oldKeys: Uint8Array[] = [];
      for (const { keys, count: part } of this.#encode(index, old, null, count, from, take))
        for (let k = 0; k < part; k++) oldKeys.push(keys.key(k).slice());
      for (const { keys, offset, count: part } of this.#encode(
        index,
        next,
        null,
        count,
        from,
        take,
      ))
        for (let k = 0; k < part; k++) {
          const at = from + offset + k;
          if (this.#hasNullKey(index, old, at)) continue;
          const key = need(oldKeys[at - from]),
            now = keys.key(k);
          const same = key.length === now.length && key.every((byte, b) => byte === now[b]);
          if (!same)
            this.statement.parentChecks.push({
              parentTableId: this.tableId,
              indexId: index.id,
              key,
              place: need(rowIds[at]),
              next: { vectors: next, row: at, assigns },
            });
        }
    }
  }

  /** Tombstones every index entry of the rows `from … from + count` of `rowIds` (and of `old`) and
   * marks them deleted, pending. Yields on the shared task clock between indexes/batches. */
  #deleteRows(
    table: TableSnapshotImpl,
    rowIds: readonly number[],
    old: ReadonlyArray<Vector | undefined>,
    from = 0,
    count = rowIds.length,
  ): MaybePromise<void> {
    const tx = this.statement.tx;
    const ids = from === 0 && count === rowIds.length ? rowIds : rowIds.slice(from, from + count);
    this.statement.noteChanged(count, this.tableId);
    // Tombstones go to the newest memtable, full or not (no freeze just for them).
    // When no live memtable exists yet, record a rollback freeze entry so statement or
    // transaction rollback drops the emptied memtable and returns all its delta memory.
    tx.hooks.reserveRollback?.();
    const { memtable: live, created, frozen } = tx.hooks.liveMemtable(this.tableId, 0);
    if (created) {
      tx.pushUndo({
        kind: "freeze",
        statement: this.statement.ordinal,
        tableId: this.tableId,
        created: live,
        frozen,
      });
      tx.hooks.assignRollback?.();
    }
    return this.#deleteRowsLoop(table, live, ids, old, from, from + count, [], 0, from, false);
  }

  #deleteRowsLoop(
    table: TableSnapshotImpl,
    live: Memtable,
    ids: readonly number[],
    old: ReadonlyArray<Vector | undefined>,
    from: number,
    end: number,
    keys: PackedKeys[],
    startIdx: number,
    startCursor: number,
    yielded: boolean,
  ): MaybePromise<void> {
    const tx = this.statement.tx;
    const seq = this.statement.seq;
    const indexes = this.def.indexes;
    const batchKeys = this.#keys;
    for (let idx = startIdx; idx < indexes.length; idx++) {
      const index = need(indexes[idx]);
      let packed: PackedKeys;
      let cursor: number;
      if (idx === startIdx && startCursor > from) {
        packed = need(keys[idx]);
        cursor = startCursor;
      } else {
        packed = new PackedKeys(ids.length);
        keys.push(packed);
        if (this.statement.catalog.index(index.id)?.invalid === true) {
          packed.skip(ids.length);
          continue;
        }
        cursor = from;
      }
      const noNulls = index.columnIds.every((id) => {
        const vector = need(old[this.#columnIndex(id)]);
        return vector.form === "flat" && vector.validity === null;
      });
      const delta = live.deltas.get(index.id);
      const keyCols = this.#keyColumns(index, old);
      while (cursor < end) {
        const batchFirst = delta?.entryCount ?? 0;
        try {
          const result = encodeKeyBatch(
            "equality",
            keyCols,
            { length: end, selection: null },
            batchKeys,
            cursor,
          );
          if (!result.done && result.reason === "denied")
            throw new MemtableMemoryError(result.requiredBytes);
          if (result.encoded === 0) throw new Error("A nonempty key batch made no progress");
          const offset = cursor - from;
          const part = result.encoded;
          const bytes = batchKeys.writer.bytes;
          const offsets = batchKeys.offsets;
          const isNull = noNulls
            ? undefined
            : (k: number) => this.#hasNullKey(index, old, from + offset + k);
          packed.append(bytes, offsets, part, isNull);
          delta?.addBatch(bytes, offsets, part, ids, offset, seq, true, isNull);
          cursor += part;
        } finally {
          batchKeys.writer.reset();
          if (delta !== undefined && delta.entryCount > batchFirst)
            tx.pushUndo({
              kind: "delta",
              statement: this.statement.ordinal,
              delta,
              entry: batchFirst,
              count: delta.entryCount - batchFirst,
              uniformOwn: true,
            });
        }
        if (cursor < end && taskClock.due(WRITE_SLICE_MS)) {
          const nextIdx = idx;
          const nextCursor = cursor;
          return yieldTask().then(() =>
            this.statement.guard(() =>
              this.#deleteRowsLoop(
                table,
                live,
                ids,
                old,
                from,
                end,
                keys,
                nextIdx,
                nextCursor,
                true,
              ),
            ),
          );
        }
      }
      if (idx + 1 < indexes.length && taskClock.due(WRITE_SLICE_MS)) {
        const nextIdx = idx + 1;
        return yieldTask().then(() =>
          this.statement.guard(() =>
            this.#deleteRowsLoop(table, live, ids, old, from, end, keys, nextIdx, from, true),
          ),
        );
      }
    }
    let ascending = true;
    for (let k = 1; k < ids.length && ascending; k++) ascending = (ids[k - 1] ?? 0) < (ids[k] ?? 0);
    const positions = new Uint16Array(ids.length);
    const runs: DeletedRun[] = [];
    tx.pushUndo({
      kind: "deletes",
      statement: this.statement.ordinal,
      tableId: this.tableId,
      schemaVersion: this.def.schemaVersion,
      indexIds: indexes.map((index) => index.id),
      rowIds: ids,
      positions,
      runs,
      keys,
      keyBytes: loggedKeyBytes(keys, ids.length),
      ascending,
    });
    const currentTable = yielded ? this.statement.current().internalTable(this.tableId) : table;
    const view = currentTable.tableView;
    for (let k = 0; k < ids.length;) {
      const locator = currentTable.locator(ids[k] ?? 0);
      const at = Math.floor(locator / 65_536);
      const segment = currentTable.segments[at];
      // The segment's row ids: its first, and the next segment's.
      const base = (ids[k] ?? 0) - (locator % 65_536);
      const segEnd = segmentEnd(view, at);
      let to = k;
      for (; to < ids.length; to++) {
        const rowId = ids[to] ?? 0;
        if (rowId < base || rowId >= segEnd) break;
        positions[to] = rowId - base;
      }
      if (segment?.kind === "memory") {
        const memtable = (segment as unknown as { memtable: Memtable }).memtable;
        const run = { memtable, from: k, to: k };
        runs.push(run);
        memtable.deletions.setRun(positions, k, to, seq, run);
        k = to;
        tx.noteDeletedMarks(memtable.deletions);
      } else if (segment?.kind === "group") {
        const deletes = view.groupDeletes;
        const groupId = segment.group.groupId;
        const run = { memtable: null, deletes, groupId, from: k, to: k };
        runs.push(run);
        const marks = deletes.addRun(groupId, positions, k, to, seq, run);
        k = to;
        if (marks !== undefined) tx.noteDeletedMarks(marks);
      } else throw new RangeError("A deleted row names no segment");
    }
    return undefined;
  }

  conflicts(batch: Batch, arbiters: readonly number[], out: ConflictOutput): MaybePromise<void> {
    checkBatchRows(batch);
    if (
      batch.length > out.kinds.length ||
      batch.length > out.locators.length ||
      batch.length > out.earlier.length ||
      batch.length > out.indexIds.length
    )
      throw new RangeError(
        `Conflict batch length ${String(batch.length)} exceeds ConflictOutput capacity`,
      );
    return this.statement.guard(() => {
      this.statement.checkLegacyWrite();
      this.#checkShape(
        batch.columns,
        0,
        this.def.columns.map((column) => column.id),
      );
      const indexes =
        arbiters.length === 0
          ? this.def.indexes.filter((index) => index.unique)
          : arbiters.map((id) => {
              const index = this.def.indexes.find((candidate) => candidate.id === id);
              if (!index?.unique)
                throw new RangeError(`Index ${String(id)} is not a unique key of ${this.def.name}`);
              return index;
            });
      const rows = activeRows(batch);
      return this.statement.after(this.#validate(batch.columns, rows, batch.length, null), () => {
        // Reject before encoding/copying arbiter keys, just as the insertion path does.
        for (const index of indexes) {
          const failure = indexLimitViolation(index, this.def, batch.columns, rows, 0, rows.length);
          if (failure) throw failure;
        }
        const plan: RowPlan = { rows, from: 0, count: rows.length };
        const noNulls = indexes.map((index) =>
          index.columnIds.every((id) => {
            const vector = batch.columns[this.#columnIndex(id)];
            return vector?.form === "flat" && vector.validity === null;
          }),
        );
        const step = {};
        let keyed: EncodedArbiterKeys[] = [];
        // The arbiters' keys are encoded and copied in a step of their own, admitted before the
        // first (LIVE_KEY_WRITER_UNSTEPPED): the key batch grew on the row account on demand, and
        // was refused 53200 beside a finite holder instead of waiting for it.
        const encoded = settle(
          this.statement.tx.hooks.admit(
            stepCharges.arbiterMetadata(this.#step, batch.columns, plan, indexes),
            () => stepCharges.arbiterGrowth(this.#step, batch.columns, plan, indexes),
            this.statement.memoryWait(),
            0,
            step,
          ),
          () =>
            this.#stored(step, () => {
              keyed = indexes.map((): EncodedArbiterKeys => ({
                slabs: [],
                slabOf: new Uint16Array(rows.length),
                starts: new Int32Array(rows.length),
                ends: new Int32Array(rows.length),
                minSlab: 0,
                minStart: 0,
                minEnd: 0,
                maxSlab: 0,
                maxStart: 0,
                maxEnd: 0,
                hasKey: false,
                strictlyAscending: true,
                prevSlab: 0,
                prevStart: 0,
                prevEnd: 0,
              }));
              let idx = 0;
              let iter: Iterator<{ keys: KeyBatch; offset: number; count: number }> | null = null;
              const encodeMore = (): MaybePromise<void> =>
                this.statement.guard(() => {
                  while (idx < indexes.length) {
                    const index = need(indexes[idx]);
                    const enc = need(keyed[idx]);
                    const indexNoNulls = noNulls[idx] === true;
                    iter ??= this.#encode(index, batch.columns, rows, batch.length)[
                      Symbol.iterator
                    ]();
                    for (;;) {
                      const nextChunk = iter.next();
                      if (nextChunk.done === true) {
                        iter = null;
                        idx++;
                        break;
                      }
                      const { keys, offset, count } = nextChunk.value;
                      const offsets = keys.offsets;
                      const totalBytes = offsets[count] ?? 0;
                      const slab = keys.writer.bytes.subarray(0, totalBytes).slice();
                      const slabIdx = enc.slabs.length;
                      enc.slabs.push(slab);
                      const slabOf = enc.slabOf;
                      const starts = enc.starts;
                      const ends = enc.ends;
                      for (let k = 0; k < count; k++) {
                        const at = offset + k;
                        const row = rows[at] ?? 0;
                        if (!indexNoNulls && this.#hasNullKey(index, batch.columns, row)) {
                          ends[at] = -1;
                          continue;
                        }
                        const s = offsets[k] ?? 0;
                        const e = offsets[k + 1] ?? 0;
                        slabOf[at] = slabIdx;
                        starts[at] = s;
                        ends[at] = e;
                        if (!enc.hasKey) {
                          enc.hasKey = true;
                          enc.minSlab = enc.maxSlab = enc.prevSlab = slabIdx;
                          enc.minStart = enc.maxStart = enc.prevStart = s;
                          enc.minEnd = enc.maxEnd = enc.prevEnd = e;
                        } else {
                          const prevSlab = need(enc.slabs[enc.prevSlab]);
                          const cmpPrev = compareBytes(
                            prevSlab,
                            enc.prevStart,
                            enc.prevEnd,
                            slab,
                            s,
                            e,
                          );
                          if (cmpPrev < 0) {
                            if (enc.strictlyAscending) {
                              enc.maxSlab = slabIdx;
                              enc.maxStart = s;
                              enc.maxEnd = e;
                            } else if (
                              compareBytes(
                                slab,
                                s,
                                e,
                                need(enc.slabs[enc.maxSlab]),
                                enc.maxStart,
                                enc.maxEnd,
                              ) > 0
                            ) {
                              enc.maxSlab = slabIdx;
                              enc.maxStart = s;
                              enc.maxEnd = e;
                            }
                          } else {
                            enc.strictlyAscending = false;
                            if (
                              compareBytes(
                                slab,
                                s,
                                e,
                                need(enc.slabs[enc.minSlab]),
                                enc.minStart,
                                enc.minEnd,
                              ) < 0
                            ) {
                              enc.minSlab = slabIdx;
                              enc.minStart = s;
                              enc.minEnd = e;
                            }
                            if (
                              compareBytes(
                                slab,
                                s,
                                e,
                                need(enc.slabs[enc.maxSlab]),
                                enc.maxStart,
                                enc.maxEnd,
                              ) > 0
                            ) {
                              enc.maxSlab = slabIdx;
                              enc.maxStart = s;
                              enc.maxEnd = e;
                            }
                          }
                          enc.prevSlab = slabIdx;
                          enc.prevStart = s;
                          enc.prevEnd = e;
                        }
                      }
                      if (taskClock.due(WRITE_SLICE_MS)) return yieldTask().then(encodeMore);
                    }
                  }
                  return undefined;
                });
              return encodeMore();
            }),
        );
        const retired =
          this.statement.forwardsStored && indexes.some(({ id }) => id === this.def.primaryKey)
            ? this.statement.moves?.retiredRows(this.def, batch.columns, rows, rows.length)
            : undefined;
        return this.statement.after(encoded, () =>
          this.statement.after(retired, (taken) =>
            settle(this.#decideConflicts(indexes, rows, keyed, taken, out), () =>
              this.#writeSliceDue(rows.length) ? yieldTask() : undefined,
            ),
          ),
        );
      });
    });
  }

  /** `conflicts`' decisions over the arbiter keys its step encoded (`keyed`). */
  #decideConflicts(
    indexes: readonly IndexDef[],
    rows: Uint16Array,
    keyed: readonly EncodedArbiterKeys[],
    retired: ReadonlySet<number> | undefined,
    out: ConflictOutput,
  ): MaybePromise<void> {
    const current = this.statement.current();
    const table = current.internalTable(this.tableId);
    const view = this.statement.view.internalTable(this.tableId);
    const viewIndexes = indexes.map((index) => this.statement.keyIndex(index, table));
    for (const row of retired ?? []) {
      out.kinds[row] = ConflictKind.statement;
      out.locators[row] = -1;
      out.indexIds[row] = need(this.def.primaryKey);
    }
    const multiRow = rows.length > 1;
    const indexCount = indexes.length;
    const overlaps = new Array<boolean>(indexCount);
    const needsDupCheck = new Array<boolean>(indexCount);
    let anyOverlap = false;
    let anyDupCheck = false;
    for (let i = 0; i < indexCount; i++) {
      const enc = need(keyed[i]);
      if (!enc.hasKey) {
        overlaps[i] = false;
        needsDupCheck[i] = false;
        continue;
      }
      const minKey = need(enc.slabs[enc.minSlab]).subarray(enc.minStart, enc.minEnd);
      const maxKey = need(enc.slabs[enc.maxSlab]).subarray(enc.maxStart, enc.maxEnd);
      const reader = need(viewIndexes[i]);
      const ov = reader.othersOverlap(minKey, maxKey, null);
      const dup = multiRow && !enc.strictlyAscending;
      overlaps[i] = ov;
      needsDupCheck[i] = dup;
      if (ov) {
        anyOverlap = true;
        reader.skipRunsOutside(minKey, maxKey);
      }
      if (dup) anyDupCheck = true;
    }
    // Fast path: when no arbiter key range overlaps any stored/in-memory layer and every arbiter
    // is strictly ascending within the batch, no row can conflict with stored or earlier batch rows.
    if (!anyOverlap && !anyDupCheck) {
      for (const row of rows) if (retired?.has(row) !== true) out.kinds[row] = ConflictKind.none;
      return undefined;
    }
    const seen = anyDupCheck
      ? needsDupCheck.map((needed) => (needed ? new Map<number | string, number>() : null))
      : null;
    const rowKeys = anyDupCheck ? new Array<number | string | undefined>(indexCount) : null;
    const found: number[] = [];
    const decide = (k: number, from = 0, resolved = false): MaybePromise<void> => {
      for (; k < rows.length; k++) {
        const row = rows[k] ?? 0;
        if (retired?.has(row) === true) continue;
        if (from === 0) out.kinds[row] = ConflictKind.none;
        for (let i = from; i < indexCount; i++) {
          const enc = need(keyed[i]);
          const end = enc.ends[k] ?? -1;
          if (end < 0) {
            if (rowKeys !== null) rowKeys[i] = undefined;
            continue;
          }
          const slab = need(enc.slabs[enc.slabOf[k] ?? 0]);
          const start = enc.starts[k] ?? 0;
          if (overlaps[i] === true) {
            if (!resolved) {
              const result = need(viewIndexes[i]).resolveRange(slab, start, end, found);
              // Completion already filled `found`, even when optional cache admission failed.
              if (result instanceof Promise) return result.then(() => decide(k, i, true));
            }
            resolved = false;
            if (found.length > 0) {
              const rowId = need(found[0]);
              // A row this statement wrote is not in the statement's view (it may lie in a
              // memtable the view never had): it has no locator, and its kind decides alone.
              const statement = this.statement.inserted(this.tableId, rowId);
              out.kinds[row] = statement ? ConflictKind.statement : ConflictKind.existing;
              out.locators[row] = statement ? -1 : view.locator(rowId);
              out.indexIds[row] = need(indexes[i]).id;
              break;
            }
          }
          const map = seen?.[i] ?? null;
          if (map !== null && rowKeys !== null) {
            const mapKey = shortKeyOrStringRange(slab, start, end);
            rowKeys[i] = mapKey;
            const earlier = map.get(mapKey);
            if (earlier !== undefined) {
              out.kinds[row] = ConflictKind.batch;
              out.earlier[row] = earlier;
              out.indexIds[row] = need(indexes[i]).id;
              break;
            }
          }
        }
        if (seen !== null && rowKeys !== null && out.kinds[row] === ConflictKind.none) {
          for (let i = 0; i < indexCount; i++) {
            const mapKey = rowKeys[i];
            const map = seen[i];
            if (mapKey !== undefined && map !== null && map !== undefined && !map.has(mapKey))
              map.set(mapKey, row);
          }
        }
        from = 0;
        if ((k & 127) === 127 && k + 1 < rows.length && taskClock.due(WRITE_SLICE_MS))
          return yieldTask().then(() => this.statement.guard(() => decide(k + 1, 0, false)));
      }
      return undefined;
    };
    const clearSkips = (): void => {
      if (!anyOverlap) return;
      for (let i = 0; i < indexCount; i++) {
        if (overlaps[i] === true) viewIndexes[i]?.skipRunsOutside(null, null);
      }
    };
    try {
      const done = decide(0);
      if (done instanceof Promise) return done.finally(clearSkips);
      clearSkips();
      return done;
    } catch (error) {
      clearSkips();
      throw error;
    }
  }
}

interface EncodedArbiterKeys {
  readonly slabs: Uint8Array[];
  readonly slabOf: Uint16Array;
  readonly starts: Int32Array;
  readonly ends: Int32Array;
  minSlab: number;
  minStart: number;
  minEnd: number;
  maxSlab: number;
  maxStart: number;
  maxEnd: number;
  hasKey: boolean;
  strictlyAscending: boolean;
  prevSlab: number;
  prevStart: number;
  prevEnd: number;
}

/** Packs keys of <= 6 bytes into a unique safe integer (length + bytes <= 51 bits) to avoid string allocs. */
function shortKeyOrStringRange(slab: Uint8Array, start: number, end: number): number | string {
  const len = end - start;
  if (len <= 6) {
    let acc = len;
    for (let b = start; b < end; b++) acc = acc * 256 + (slab[b] ?? 0);
    return acc;
  }
  return byteString(slab.subarray(start, end));
}

/** A one-row vector of `type` whose only value is NULL. */
function nullVector(type: import("../types.js").PhysicalType): Vector {
  const chunk = new ColumnChunk(type);
  chunk.append(
    {
      form: "constant",
      type,
      length: 1,
      value: { ...chunk.view(0), length: 1, validity: new Uint32Array(1) },
    },
    null,
    0,
    1,
  );
  return chunk.view();
}

function isHeldResult<T>(value: readonly T[] | Held<readonly T[]>): value is Held<readonly T[]> {
  return !Array.isArray(value);
}

export { hexId };
