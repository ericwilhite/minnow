import { MinnowError } from "../../minnow-error.js";
import { abortable } from "../exec/pipeline.js";
import { linkSignals, ownedController, ownedOrNone, sharedSignal } from "../signals.js";
import { idleGarbageOverBound } from "./idle-garbage.js";
import { RetrySpinError, retryGuard } from "../memory/retry-guard.js";
import { StagedExtents, EMPTY_STAGED_EXTENTS } from "./staged-extents.js";
import {
  captureWriterExtents,
  capturedWriterReferences,
  type CapturedWriterExtents,
} from "../storage/writer-extents.js";
import { CHANGE_FEED_BYTES, ChangeFeed } from "../access/changes.js";
import { freshDatabaseIdentity } from "../format/database-identity.js";
import type { RetirementInventory } from "../storage/retirement-contract.js";
import { FTS_MUTATION_BASE_BYTES, FtsMutations, type FtsMutationCommit } from "./fts-mutations.js";
import { ftsMutationScan } from "./fts-undo.js";
import { checkpointFtsMutations } from "./fts-mutation-checkpoint.js";
import { ftsReplayCoverage } from "./fts-replay.js";
import { FTS_PUBLICATION_MINIMUM_BYTES } from "./fts-minimum.js";
import type { FtsWriteRenderer } from "../access/fts-write.js";
import { compatibleFtsRenderer, stableFtsRenderer, type FtsClaimSeal } from "./fts-renderer.js";
import {
  prepareFtsInserts,
  hasFtsWrites,
  hasFtsInserts,
  hasFtsKeyedWrites,
  ftsPrepareMinimum,
  FTS_PREPARE_DESCRIPTOR_BYTES,
} from "./fts-prepare.js";
import {
  readFtsJournal,
  writeFtsJournal,
  walkFtsJournal,
  FTS_JOURNAL_ENTRIES,
  FTS_JOURNAL_WORKSPACE_BYTES,
} from "../format/fts-journal.js";
import { indexLimitViolation, indexMaximumKeyBytes } from "./index-limits.js";
/**
 * The write path (access/write-path.ts): one engine per open database, in the owner.
 *
 * - **Writer slot.** `begin()` queues FIFO; the holder's transaction writes into the shared
 *   structures under pending seqs (transaction.ts).
 * - **Commit.** The transaction's effects become one log transaction (body.ts, log.ts); its changes
 *   are restamped to the commit LSN once the complete body is appended, before releasing the
 *   writer slot. Small fitting commits keep the synchronous encoding path.
 * - **Flush.** A frozen memtable whose rows and deltas are committed, durable, and not shared with
 *   a transaction that continues into the next memtable is written as a column group (page
 *   format's `GroupWriter`) plus one run per index (in continuation pieces when its fences would
 *   pass one run's index cap), published in a new root through the extent
 *   space, and its readers are re-pointed (ruling R16.3).
 * - **Recovery** (`openWritePath`): the single log scan, truncation and replay of startup step 4.
 */
import { decodeDeletionBitmap } from "../format/deletion-bitmap.js";
import {
  ArenaPool,
  DetachedCharge,
  groupRootOf,
  LazyGroupRoot,
  Memtable,
  MEMTABLE_ROWS,
  type StagedPart,
} from "./memtable.js";
import { encodeDelta } from "./delta-run.js";
import {
  checkIndex,
  IndexSortError,
  roomOf,
  SORT_FAN_IN,
  withRoom,
  type IndexCheckHost,
  type IndexCheckInput,
  type SortState,
} from "./index-check.js";
import { INDEX_BUILD_BYTES, IndexBuild, IndexFill } from "./index-build.js";
import {
  KeyDelta,
  keyDeltaInitialBytes,
  residualOrderBytes,
  type ResidualPlan,
} from "./key-hash.js";
import { ReplayColumnMappings, type ReplayColumnMapping } from "./replay-columns.js";

/** The metadata an open with a root of `rootLength` bytes is admitted with. */
function openMetadataBytes(rootLength: number): number {
  return RUN_ENCODER_MINIMUM + 4096 + 2 * parseCharge(rootLength) + 5 * (rootLength + 512);
}

/**
 * `openWritePath`'s input plus internal tuning for tests (never a public dial): smaller memtables
 * make crash sweeps cross many flushes and publishes in a short scenario.
 */
export type EngineInput = OpenWritePathInput & {
  /** Owner composition resumes initial background work only after ready is delivered. */
  readonly deferInitialMaintenance?: boolean;
  /** Permanent grants the owner already holds beside this engine (scratch control). Bound
   * before the write minimum is admitted, so open, load and recovery growth count them. */
  readonly ownerHoldings?: () => number;
  /**
   * Grants the caller keeps through the owner minimum's wait and drops after open (an import's
   * funding during its reopen): the minimum's precheck counts them and its bound names them.
   */
  readonly ownerKept?: () => readonly Grant[];
  /** Ends the owner minimum's wait when it aborts; an admission that fits at once is served. */
  readonly waitSignal?: AbortSignal;
  readonly tuning?: {
    readonly memtableRows?: number;
    /** Tests: actual buffer ownership, independent of the governor charge. */
    readonly onCommitBuffer?: (buffer: Uint8Array, live: boolean) => void;
    /**
     * Index run merges (merge.ts): `auto` (the default) merges whenever a level is in debt;
     * `manual` only in `runMaintenance()`; `off` never (benchmark baselines). The policy fields
     * shrink merges for tests.
     */
    readonly merges?: Partial<MergePolicy> & {
      readonly mode?: "auto" | "manual" | "off";
      /** Level-0 runs of one index at which writers wait for merges (default 3 × fan-in). */
      readonly stallRuns?: number;
    };
    /**
     * Row-group compaction policy (compact.ts): defaults to `merges.mode ?? "auto"`.
     */
    readonly compaction?: Partial<CompactionPolicy>;
    /** Tests: awaited by a flush after it wrote its groups, before it takes the publish lock. */
    readonly beforeFlushPublish?: () => Promise<void>;
    /** Tests: pause around root catalog-cut selection at an existing asynchronous boundary. */
    readonly rootSelectionBoundary?: (
      phase: "before" | "after",
      kind: PublicationKind,
    ) => Promise<void>;
    /** Log bytes past which the log is recycled (default `LOG_RECYCLE_BYTES`). */
    readonly logRecycleBytes?: number;
    /** Tests: called after each R25 prepare, before the root is encoded; a throw fails there. */
    readonly afterDeltaPrepared?: (kind: PublicationKind, sequence: number) => void;
    /**
     * Tests: a publication began ("started"), its root switch became durable ("switched"), and
     * it left its post-switch section ("settled"); nothing between the last two may be refused.
     */
    readonly publicationSwitch?: (
      phase: "started" | "switched" | "settled",
      kind: PublicationKind,
    ) => void;
    /** Tests: called as a publication funds its post-switch pins, before it charges them; a
     * throw is a refusal of that funding. */
    readonly beforeFundPins?: (kind: PublicationKind) => void;
    /** The garbage floor of the idle publish (ruling R10; default `IDLE_GARBAGE_BYTES`). */
    readonly idleGarbageBytes?: number;
    /**
     * Tests: called at each step of a staging publication, for part `part` (the memtable's index
     * among those it stages in its table; −1 for the directory); a throw fails there.
     */
    readonly stageFault?: (step: "group" | "runs" | "directory", part: number) => void;
    /**
     * Tests: groups per page of a staged directory (default `GROUPS_PER_PAGE`), so a staging of a
     * few memtables writes the multi-page directory a transaction of thousands of them does.
     */
    readonly stagedDirectoryPageGroups?: number;
    /**
     * Tests: metadata a flush charges, beyond its own, from the start of writing its groups until
     * it ends (0 when absent). A charge above the writer's idle credit makes the flush's growth
     * wait in the governor while it is still writing.
     */
    readonly flushMetadataBytes?: () => number;
    /**
     * Tests: credit a merge asks for beyond its working bytes when it acquires its credit, before
     * it runs (0 when absent): its preparation's growth waits in the governor.
     */
    readonly mergeCreditBytes?: () => number;
    /**
     * Tests: called before the state without a dropped table is published; true refuses that
     * state's pin once, as metadata pressure would (the drop is deferred, `#dropTableState`).
     */
    readonly beforeDropPublish?: () => boolean;
  };
};
import { CatalogChangeError, type IndexDef, type TableDef } from "../access/catalog.js";
import { FROZEN_MEMTABLE_CAP_BYTES, MAX_LSN, PENDING_BASE } from "../access/snapshot.js";
import type { Space, SpacePin, ByteBudget } from "../access/space.js";
import type { TableRules } from "../access/modify.js";
import {
  WritePathClosedError,
  WritePathFailedError,
  TransactionStateError,
  type BeginOptions,
  type CheckIntegrityOptions,
  type ColumnSummary,
  type CommitReceipt,
  type CommitRequest,
  type CompactOptions,
  type CompactReport,
  type CorruptIndexReport,
  type Durability,
  type ExtentDeltaResult,
  type ExtentDeltaSink,
  type IntegrityReport,
  type InvalidIndexReport,
  type OpenWritePathInput,
  type PinOptions,
  type ReindexOptions,
  type ReindexReport,
  type SequenceAccess,
  type TableSummary,
  type WritePath,
  type WritePathStats,
  type WriteTransaction,
} from "../access/write-path.js";
import { RequestLedger } from "../format/ledger.js";
import {
  LOG_HEADER_BYTES,
  LogCorruptionError,
  newestLogHeader,
  RECOVERY_SCAN_BYTES,
  scanLogIncremental,
  type BodyEffect,
  type CommitFrameBody,
  type LogScanSummary,
} from "../format/log-frame.js";
import {
  MANIFEST_FORMAT_VERSION,
  PageEncoding,
  type BlobRef,
  type ExtentRef,
  type GroupRef,
  type GroupRoot,
  type IndexRoot,
  type ManifestRoot,
  type RunRef,
  type TableRoot,
} from "../format/manifest.js";
import { Replayer, type Effect } from "../format/replay.js";
import { walkReachable, type ManifestReader } from "../format/reachable.js";
import { KeyBatch } from "../keys/key-encoding.js";
import {
  OBJECT_OVERHEAD_BYTES,
  MemoryAdmissionError,
  type Grant,
  type LentHoldings,
  type Loan,
  type MemoryGovernor,
  type StatementHoldings,
  QUIET_TICK_MS,
  QUIET_TICKS,
  type WaitingHoldings,
} from "../memory/governor.js";
import { deterministicAdmissionError } from "../memory-values.js";
import { CommandMaintenance, waitCommandMaintenance } from "./command-wait.js";
import { WriteCredits, WRITE_ROW_STEP_BYTES, type PreparedWriteCredit } from "./credits.js";
import { NATIVE_WRITE_STEP_BYTES, NativeWriteSteps } from "./native-step.js";
import { FIXED_CACHE_BYTES } from "../storage/page-cache.js";
import { pinBytes } from "../storage/root-pins.js";
import type {
  NativeWriteStepBoundary,
  NativeWriteStepOptions,
} from "../access/native-write-step.js";
import { RunSink } from "./run-output.js";
import { writeStepMinimum, type WriteStepMinimum } from "./minimum.js";
import {
  MetadataAllocationTooLargeError,
  MetadataBudget,
  MetadataPressure,
  releaseIdle,
} from "./budget.js";
import { nativeGroupOptions } from "./group-options.js";
import { claimWriteOwner } from "./owner-claim.js";
import { GroupWriter } from "../page/writer.js";
import {
  DATA_ALIGN,
  OwnershipLostError,
  StoreCorruptionError,
  type StoreSession,
} from "../storage/contract.js";
import { quotaRefusal, type StoreQuotaError, writesRefused } from "../storage-errors.js";
import { checkLogHeaderSlots } from "../storage/durable-header.js";
import { countOperations, operationsOf } from "../storage/operations.js";
import { ExtentListKeeper, type ExtentList } from "../storage/extent-list.js";
import { ReadDeniedError, type ExtentWriter } from "../storage/extents.js";
import { PageCorruptionError } from "../page/format.js";
import { PageBudgetError } from "../page/reader.js";
import { layoutOf } from "../types.js";
import type { Vector } from "../vector/vector.js";
import { compareBytes } from "../vector/varlen.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { missingVector } from "./missing-value.js";
import { decodeBody, encodeBody } from "./body.js";
import {
  COMMIT_MINIMUM_BYTES,
  SEQUENCE_LOG_BYTES,
  CommitBuffers,
  SMALL_COMMIT_BYTES,
  StreamCommit,
  COMMIT_BUFFER_OVERHEAD,
} from "./commit-buffers.js";
import { ByteWindow } from "./window.js";
import { orderFits, prepareStreamPlan, sortDeleteOrder, streamBody } from "./stream-body.js";
import { MemtableMemoryError } from "./bytes.js";
import { IndexCorruptionError, type MaybePromise } from "../access/key-index.js";
import { ByteWriter } from "./bytes.js";
import { Catalog, decodeLogged, type LoggedChange } from "./catalog.js";
import {
  CatalogBuffers,
  catalogStorageParts,
  catalogStorageEvents,
  writeCatalogStorage,
} from "./catalog-storage.js";
import { decodeCatalogParts } from "./catalog-stream.js";
import { decodeColumn, MEMORY_CHUNK_ROWS } from "./columns.js";
import { KEY_DELTA_INITIAL_BYTES, KEY_DELTA_OBJECT_BYTES } from "./key-hash.js";
import { ReplayReadBudget, type ReplayRetry } from "./replay-read-budget.js";
import {
  emptyMemtableBytes,
  deltaKeys,
  deltaGrowth,
  keyBytes,
  keyBytesBound,
  markTablesPeak,
  memtableTakes,
  putKeys,
  replayEntryBytes,
  liveStepBound,
  KeyLookup,
  LookupBytes,
  lookupBatchBytes,
  lookupWidth,
  coarseLiveBound,
  coarseTable,
  type CoarseTable,
  stagedGroupBytes,
  stepCharge,
  tombstoneBytes,
  type RowPlan,
  type StepTable,
} from "./step-charge.js";
import { IDLE_FLUSH_MS, LogAppender, type LogIncarnation, type LogPosition } from "./log.js";
import { BlobCache, fullBlobKey } from "../format/blob-cache.js";
import {
  decodeGroupIndex,
  decodeGroupPage,
  decodeGroupRoot,
  decodeManifestRoot,
  encodeGroupRoot,
  encodeManifestRoot,
  directoryPageGroups,
  GROUPS_PER_PAGE,
  isEmptyDirectory,
  ParseBudgetError,
  parseCharge,
  decodeTableStatistics,
  encodeTableStatistics,
  ManifestCorruptionError,
  writeGroupDirectory,
  type GroupPageEntry,
} from "../format/manifest-codec.js";
import { manifestReader, MetadataReader, bindMetadataCaches } from "../format/metadata-reader.js";
import { parsePage } from "../page/decode.js";
import { parseDirectory } from "../page/directory.js";
import { createDirectoryCache } from "../page/directory-cache.js";
import { inflateInto, inflatedLength } from "../page/gzip.js";
import { decodePointer, partsOf } from "../page/large-value.js";
import { readIndexedRows, readRowRoots } from "./rows.js";
import { isBudgetRefusal } from "./memory-read.js";
import { RunBuilder, RunReader, RUN_ENCODER_MINIMUM, type RunSummary } from "./runs.js";
import { Sequences, type TxSequenceOverlay } from "./sequences.js";
import {
  compactFrom,
  DEFAULT_MERGE_POLICY,
  levelZero,
  MERGE_FIXED_BYTES,
  MERGE_INPUT_BYTES,
  mergeWorkingBytes,
  MergeAbortedError,
  mergeRuns,
  mergeSortedRuns,
  planMerge,
  runExtent,
  type MergePlan,
  type MergePolicy,
  sortedMergeWorkingBytes,
  sortedRunLists,
  sortedRuns,
} from "./merge.js";
import {
  compactGroupBatch,
  DEFAULT_COMPACTION_POLICY,
  groupMaxExtentEnd,
  groupMaxExtentLength,
  groupStoredBytes,
  MAX_DEAD_DROPS_PER_PASS,
  measureSliceBytes,
  planGroupCompaction,
  relocateFtsCheckpoint,
  relocateTailGroup,
  type CompactionPolicy,
  type GroupCompactionPlan,
} from "./compact.js";
import { addGroup, cloneTotals, tableStatistics, type Totals } from "./table-totals.js";
import { taskClock, yieldTask } from "../task.js";
import { residentChanged } from "./resident-epoch.js";
import { VERIFY_CACHED_BYTES } from "../storage/verify-cached.js";
import { GroupDirectory } from "./groups.js";
import { MarkTable } from "./mark-table.js";
import {
  GroupDeletes,
  groupDeletions,
  groupHasDeletesAfter,
  ReaderRegistry,
  StalePinFigureError,
  ViewPinSpace,
  type Shared,
  type TableView,
  type WriteState,
} from "./state.js";
import {
  hexId,
  TransactionImpl,
  StatementImpl,
  jsonBound,
  type EngineHooks,
  type PublishedRows,
  type RowsWait,
} from "./transaction.js";
import { SEGMENT_WRAPPER_BYTES, SnapshotImpl, type TableSnapshotImpl } from "./view.js";
import { charged, need } from "./bytes.js";

/**
 * Log bytes past which the write path recycles the log (access/write-path.ts "Log recycling"):
 * every table is flushed through the log's end, a root covering it switches to a new incarnation,
 * and the log is reset. The log stays within about this plus what accumulates while a recycle
 * waits for the writer slot. Chosen so the open's log scan stays under ~100 ms
 * (scripts/write-log-scan-bench.mts, Node, memory store, load ~16: a full 32 MiB log cost 303 ms of
 * write-path open, 8 MiB 89 ms, 4 MiB 77 ms, of which ~70 ms is fixed); a 5M-row keyed load
 * recycles 4 times instead of once, at the same write amplification.
 */
export const LOG_RECYCLE_BYTES = 8 * 1024 * 1024;

/**
 * Ruling R10: on an idle database whose retired space waiting for the next publish passes
 * max(this, 5% of the data space), the write path publishes one no-change root so it becomes
 * reusable.
 */
export const IDLE_GARBAGE_BYTES = 16 * 1024 * 1024;

/** A row group with an extent past a tail relocation's cutoff. */
interface TailGroup {
  readonly tableId: number;
  readonly at: number;
  readonly group: GroupRef;
  readonly maxEnd: number;
  readonly maxExtent: number;
  readonly storedBytes: number;
}

/** Index run pieces `compact()` merges at once, unless two sorted runs have more between them. */
const COMPACT_MERGE_PIECES = 16;
/** The write path's working memory admitted at open (scan buffer, key batches, metadata). */
const MINIMUM_BYTES = RECOVERY_SCAN_BYTES + 4 * 1024 * 1024;
/** What `probeStorage` asks the browser for: a flush's worth, never less than one small one. */
const ROOM_PROBE_MIN_BYTES = 1024 * 1024;
const ROOM_PROBE_MAX_BYTES = 32 * 1024 * 1024;
const ROOM_PROBE_BLOCK_BYTES = 64 * 1024;
/** Pending-build record, boxed LSNs and map capacity, including its retained DROP boundary. */
const PENDING_INDEX_BYTES = 256;
/**
 * Resident bytes one extent costs a retirement walk's inventory (`#tableExtents`): the ref object
 * and its numbers, the inventory array slot, the dedup set entry, and the copies into the
 * publication's retired list and the pending retirements.
 */
const RETIREMENT_ENTRY_BYTES = 160;
/**
 * The most a replay step's cheap bound may be before its exact charge is used instead. The bound
 * counts every key as new (no hashing); over shared keys it can be far above the step (#70 round
 * 12, the lead's ruling on the review's quote law: a shared-key delete step was bound at 25.5 MB
 * for 334 KB, an index's insert step at 6.5 MB for 2 MB). Below the slack a step may have anyway
 * (one key batch, 1.5 MiB), the bound costs no capacity the exact charge would not. Only keys make
 * them differ, so a table without an index keeps the bound.
 */
const CHEAP_BOUND_BYTES = 1024 * 1024;
/** Key bytes, or bound key-delta growth, past which an insert step's cheap bound may be far over
 * its exact charge (`#replayRows`). */
const KEYED_BOUND_BYTES = CHEAP_BOUND_BYTES / 4;

/**
 * In test builds (`VERIFY_CACHED_BYTES`), every replay step charged its cheap bound is checked
 * against its exact charge: never below it, and at most twice it plus `CHEAP_BOUND_BYTES` (the
 * bound counts every key new and text keys at twice their size, and is kept past 1 MiB only when
 * keys are small). The lead's ruling on #70 round 13: the fast path skips the exact charge, so
 * a bound that fell under it would charge less than replay stores, unseen.
 */
const CHEAP_BOUND_FACTOR = 2;

/** A replay step's cheap bound was outside its exact charge's range (test builds only). */
export class ReplayBoundError extends Error {
  constructor(bound: number, exact: number, precise?: number | null) {
    super(
      precise === undefined
        ? `A replay step's cheap bound (${String(bound)} B) is outside its exact charge's range (${String(exact)} B)`
        : `A replay step's coarse bound (${String(bound)} B) is below its live bound (${String(precise)} B) or that below its exact charge (${String(exact)} B)`,
    );
    this.name = "ReplayBoundError";
  }
}

/** The key deltas `memtable` holds (`KeyDelta.bytes`). */
function deltaBytes(memtable: Memtable | undefined): number {
  let bytes = 0;
  if (memtable !== undefined) for (const delta of memtable.deltas.values()) bytes += delta.bytes;
  return bytes;
}

/** One merge to run: every run of `plan.level` of one index. */
interface MergeJob {
  readonly state: TableState;
  readonly indexId: number;
  readonly plan: MergePlan;
  readonly inputs: readonly RunRef[];
}

/** No key vectors: what `#replayStepTables`' tables hold between commits. */
const NO_VECTORS: readonly Vector[] = [];

/** `#replayStepTables`' tables for one table, and what they were built for. */
interface ReplayStepTables {
  readonly def: TableDef;
  readonly catalog: Catalog;
  readonly state: TableState;
  readonly physicalDef: TableDef;
  /** The commit's key column vectors (`StepTable.key` reads them). */
  readonly keys: { indexed: readonly Vector[] };
  readonly step: StepTable;
  readonly fresh: StepTable;
  readonly boundStep: StepTable;
  readonly boundFresh: StepTable;
  /** What a step's coarse bound reads of the table (`coarseLiveBound`). */
  readonly coarse: CoarseTable;
}

interface TableState {
  readonly tableId: number;
  view: TableView;
  /** The table's durable root, or null until a root first includes it. */
  root: TableRoot | null;
  /** LSN of the transaction that created it (0: before the root at open). */
  createdLsn: number;
  flushedThroughLsn: number;
  nextRowId: number;
  nextGroupId: number;
  /** The pages of its durable group directory (`root.groups`), in row-id order. */
  pages: readonly GroupPageEntry[];
  /**
   * Bytes charged for `pages` (`pageIndexBytes`) on the metadata grant. The groups themselves are
   * charged by their directory chunks (groups.ts), refcounted by the write states that hold them.
   */
  metadataBytes: number;
  /** Large transactions' staged rows not yet folded into `groups`, by staging id. */
  stagings: Map<number, Staging>;
  /**
   * TRUNCATE (`truncateTableState`): the state this one replaced while the truncate is pending
   * (in its transaction, then until its commit is durable), else null. Roots, their cuts and
   * maintenance use the committed end of this chain (`#committedState`); a pending table is not
   * flushed, merged or staged, so no root carries an uncommitted or undurable truncate.
   */
  pendingTruncate: TableState | null;
  /**
   * The LSN of the committed TRUNCATE that made this state (null for any other state), loaded from
   * and carried by its root entry (`TableRoot.truncatedThroughLsn`).
   */
  truncatedLsn: number | null;
  /**
   * The table's storage generation: unique to this state within the write path (a TRUNCATE's
   * empty state is a new one; a rollback puts the replaced state, and its generation, back).
   * Every maintenance product (`#productOf`), every root's table entry (`#carriersBy`,
   * `#rootGenerations`) and every view link names the generation it belongs to, and a root cut,
   * an adoption and a retirement compare it: the table id and schema version cannot tell two
   * generations apart (TRUNCATE keeps both).
   */
  readonly generation: number;
  /** The state whose `view.replaced` links this one (a TRUNCATE's successor), else null. */
  successor: TableState | null;
}

/** Pins and residual deltas a staging publication made and has not installed yet. */
interface Provisional {
  readonly pins: SpacePin[];
  readonly deltas: KeyDelta[];
}

/**
 * One large transaction's staged rows in one table (format/replay.ts "Large transactions"): the
 * memtables staged so far and the root entry that lists them (`TableRoot.staged`).
 */
interface Staging {
  readonly id: number;
  /** Staged memtables in row-id order (a rollback may leave some empty or out of the view). */
  memtables: Memtable[];
  /** Descriptor ownership outlives rollback removing a memtable/data pin. */
  sources: StagedExtents[];
  /** The entry as the table's root has it (null until a root first lists it). */
  entry: TableRoot["staged"][number] | null;
  /** The entry's directory blobs (index and pages): retired when it is rewritten or folded. */
  directory: ExtentRef[];
  /** Sequence of the root that published `entry` (a commit's `publishedRows` names it). */
  rootSequence: number;
}

/**
 * Resident bytes of a table's directory page index (full pages plus a geometric partial tail:
 * a page `BlobRef`, its extent, row-id range and counts), charged before it is
 * materialized. V8 measures about 193 B per decoded entry with its array slot; 512 B covers any
 * field shape (four objects of at most 8 fields, every number a heap double). Appending to an
 * existing full-page/tail directory adds at most log2(GROUPS_PER_PAGE) + 1 partial entries.
 */
const PAGE_ENTRY_BYTES = 512;
const pageIndexBytes = (pages: number): number => pages * PAGE_ENTRY_BYTES;

/** `TableRoot.groups` of a table without groups (format/manifest-codec.ts: nothing is read). */
const EMPTY_DIRECTORY: BlobRef = {
  extent: { offset: 0, length: 0 },
  offset: 0,
  length: 0,
  checksum: 0,
};

function blobKey(ref: BlobRef): string {
  return `${String(ref.extent.offset)}:${String(ref.offset)}:${String(ref.length)}:${String(ref.checksum)}`;
}

function sameExtent(a: ExtentRef, b: ExtentRef): boolean {
  return a.offset === b.offset && a.length === b.length;
}

/**
 * About what staging `memtable` leaves in memory (`KeyDelta.residualStats` without its walk over
 * every entry): each index's entries beyond one for each of its rows, which mark older rows gone.
 */
function stagedResidualBytes(memtable: Memtable): number {
  let bytes = 0;
  for (const delta of memtable.deltas.values()) {
    const left = delta.entryCount - memtable.rowCount;
    if (left <= 0) continue;
    const arena = Math.ceil((left * delta.keyEnd(delta.keyCount - 1)) / delta.keyCount);
    const size = { keys: left, entries: left, arena };
    bytes +=
      keyDeltaInitialBytes(size, memtable.deltaObjects) +
      residualOrderBytes({ ...size, ascendingLinear: false }).peak;
  }
  return bytes;
}

/** No temporary array: catalog-sized delta maps already own their traversal storage. */
function hasDeltaEntries(memtable: Memtable): boolean {
  for (const delta of memtable.deltas.values()) if (delta.entryCount > 0) return true;
  return false;
}

/** The highest seq of anything in a memtable (rows, delta entries). */
function maxSeq(memtable: Memtable, rows: number): number {
  // The smallest bound that shows every row, from the marks (at most MAX_LSN: committed rows).
  let max = Math.max(Math.min(memtable.seqCovering(rows), MAX_LSN), memtable.built?.seq ?? 0);
  for (const delta of memtable.deltas.values()) {
    if (delta.entryCount > 0) max = Math.max(max, delta.maxSeq());
  }
  return max;
}

const RESOLVED: Promise<void> = Promise.resolve();
/** What a replayed commit's decoded logged column is replaced with (`#replayRows`). */
const NO_BYTES = new Uint8Array(0);

/** A commit's receipt: its durability promise is made when first read (most callers never do). */
class Receipt implements CommitReceipt {
  readonly wrote = true;
  #durable: Promise<void> | null = null;

  constructor(
    readonly lsn: number,
    readonly appender: LogAppender,
  ) {}

  get durable(): Promise<void> {
    return (this.#durable ??= this.appender.stored(this.lsn) ?? RESOLVED);
  }
}

/** One holder's share of a state's space pin; the last release drops the pin. */
class StatePin implements SpacePin {
  #released = false;

  constructor(
    readonly entry: { readonly pin: SpacePin; count: number },
    readonly label: string,
    readonly pins: Map<WriteState, unknown>,
    readonly state: WriteState,
    /** The last holder of the state is gone: its generation's metadata is released. */
    readonly onLast: (state: WriteState) => void,
  ) {}

  get generation(): number {
    return this.entry.pin.generation;
  }

  get released(): boolean {
    return this.#released;
  }

  release(): void {
    if (this.#released) return;
    this.#released = true;
    this.entry.count -= 1;
    if (this.entry.count > 0) return;
    this.entry.pin.release();
    this.pins.delete(this.state);
    this.onLast(this.state);
  }
}

/** The lowest seq of anything in a memtable (its first rows or delta entries), or Infinity. */
function minSeq(memtable: Memtable): number {
  // The bound that shows its first row, from the marks (a pending seq when it holds only
  // pending rows; Infinity when none is marked).
  let min = memtable.rowCount > 0 ? memtable.seqCovering(1) : (memtable.built?.seq ?? Infinity);
  for (const delta of memtable.deltas.values()) {
    if (delta.entryCount > 0) min = Math.min(min, delta.minSeq());
  }
  return min;
}

/**
 * The seq the entries after `memtables[from - 1]` start at, or Infinity when there are none. A
 * memtable with none of its own says nothing about the next: the one an index build replayed
 * into is empty once its entries went to sorted runs, and stands between that commit's builds.
 */
function nextSeq(memtables: readonly Memtable[], from: number): number {
  for (let k = from; k < memtables.length; k++) {
    const seq = minSeq(need(memtables[k]));
    if (seq !== Infinity) return seq;
  }
  return Infinity;
}

/** The commit credit recovery keeps: the log appender's header buffer, built when it ends. */
const RECOVERY_COMMIT_BYTES = LOG_HEADER_BYTES + COMMIT_BUFFER_OVERHEAD;
/** The objects one sequence reservation makes while it is encoded, and the longest body it has. */
const SEQUENCE_WORKSPACE_BYTES = 1024;
const SEQUENCE_BODY_BYTES = 64;

/**
 * Opening needs more memory than the cap allows for the rows it must replay from the log: they
 * stay in memory until recovery ends. The data is intact; a larger memory cap opens it. A typed
 * memory refusal (53200), with a message that says what to do.
 *
 * `bytes` and `capacity` are the refused admission's (write/credits.ts `growTo`): everything the
 * write path holds through that replay step plus the step, against the capacity it was measured
 * in (the cap less its reserve, or the whole cap for progress). So `bytes > capacity`, and an open
 * at any cap that leaves less than `bytes` for it is refused at the same step.
 */
/** What a replay read reads (`#replayRead` keeps an estimate per kind). */
type ReplayReadKind = "deletions" | "directory" | "root" | "rows";

/** Test observation: how many opens are replaying their log now (the replay allocation oracle,
 * testing/replay-allocations.ts, attributes by it; a stack frame misses `.then` continuations). */
export const REPLAY_ACTIVITY = {
  replaying: 0,
  holding: 0,
  bounded: false,
  /** The step being admitted chose between its bound and its exact charge
   * (`#replayStepBounded`): with `bounded` false, it took the exact charge (#70 round 9 review:
   * the generator counted every step not charged a bound as that fallback). */
  considered: false,
  /** Steps that took that exact charge, counted as the decision is made. */
  fallbacks: 0,
  /** Steps whose cheap bound was checked against their exact charge (test builds). */
  boundChecks: 0,
  /** Set by the allocation oracle: a bound step also computes its exact charge (`exact`). */
  observing: false,
  exact: 0,
  /** Insert steps that ran at once on their coarse bound (`coarseLiveBound`, `#replayRows`). */
  coarse: 0,
  /** A step admitted on its coarse bound is running (tests read it from other work: it must
   * never be seen, as the step never yields). */
  coarseHeld: false,
  /** Tests: the precise-bound engine, with no coarse path (the equivalence it keeps). */
  precise: false,
  /** Tests: called as each replayed insert step begins, before it is admitted. */
  step: null as (() => void) | null,
  /** Set by the heap oracle: called as a logged commit's body is decoded, its encoded copy
   * dropped (#70 round 10 review: the decoder's working set was sampled only at the next step). */
  decoded: null as (() => void) | null,
};

export class ReplayMemoryError extends MemoryAdmissionError {
  /**
   * Opens refused by the fallback (`fromEscaped`), counted for tests: replay admits every
   * allocation it makes, so a budget refusal that reaches the open is a missing admission. The
   * replay generator requires this to stay 0.
   */
  static fallbacks = 0;
  /**
   * A budget refusal that escaped replay, typed (53200) for the caller, with the refusal as its
   * `cause`. It names no requirement and advises no larger cap: replay admits every allocation it
   * makes, so such a refusal is a missing admission, which a larger cap need not cure (#70 round
   * 8: the round-7 message named the row account's credit as the cap and advised raising it).
   * It exists so that an admission replay lacks never fails the open untyped.
   */
  static fromEscaped(error: unknown, rows: Grant): ReplayMemoryError | null {
    if (
      error instanceof ReplayMemoryError ||
      !(
        error instanceof ReadDeniedError ||
        error instanceof PageBudgetError ||
        error instanceof ParseBudgetError ||
        error instanceof MemtableMemoryError ||
        error instanceof MemoryAdmissionError
      )
    )
      return null;
    ReplayMemoryError.fallbacks++;
    const typed = new ReplayMemoryError(
      Math.max(rows.held, rows.allocated + rows.loaned) + Math.max(1, error.bytes),
      rows.held,
      error,
    );
    return typed;
  }

  /** `escaped`: the budget refusal a fallback stands for (`fromEscaped`), its `cause`. */
  constructor(bytes: number, capacity: number, escaped?: Error) {
    super("log replay", bytes, capacity);
    // One decimal, unless the two round alike (#70 round 8 review: 30,352,108 and 30,277,632 bytes
    // both read 28.9 MiB): then up to three, and the exact bytes if those still agree.
    const MIB = 1024 * 1024;
    let digits = 1;
    while (digits < 3 && (bytes / MIB).toFixed(digits) === (capacity / MIB).toFixed(digits))
      digits++;
    const exact = (bytes / MIB).toFixed(digits) === (capacity / MIB).toFixed(digits);
    const mib = (n: number) =>
      exact ? `${n.toLocaleString("en-US")} bytes` : `${(n / MIB).toFixed(digits)} MiB`;
    if (escaped === undefined)
      this.message =
        `Opening this database needs at least ${mib(bytes)} to replay its recently written ` +
        `rows, more than its memory cap allows for them (${mib(capacity)}). The data is ` +
        `intact; open it with a larger memory cap.`;
    else {
      this.message =
        `Opening this database was refused memory while replaying its recently written rows ` +
        `(${escaped.message}). The data is intact; opening it again replays every row.`;
      Object.defineProperty(this, "cause", { value: escaped, configurable: true, writable: true });
    }
  }
}

export class WritePathImpl implements WritePath, EngineHooks {
  #ftsRenderer: FtsWriteRenderer | null = null;
  #ftsPending: { transaction: number; ref: BlobRef; lsn: number; invalidated: boolean } | null =
    null;
  #ftsUnclaimed = false;
  #ftsMetadataBytes = 0;
  #ftsMutations: FtsMutations | null = null;
  #ftsMutationCommit: { tx: TransactionImpl; reservation: FtsMutationCommit } | null = null;
  #ftsCoveredLsn = 0;
  readonly #ftsCoveredBy = new WeakMap<ManifestRoot, number>();
  installFtsRenderer(renderer: FtsWriteRenderer): void {
    this.#ftsRenderer = compatibleFtsRenderer(renderer);
  }

  readonly durability: Durability;
  readonly ledger: RequestLedger;
  readonly sequences: Sequences;
  readonly shared: Shared;
  /** What views' pins keep, by identity (`Shared.pins`): the writer's holdings name it. */
  #pins!: ViewPinSpace;
  readonly keys: KeyBatch;
  /** Reused per commit: inserted column bytes, then the encoded body. */
  readonly #columns: ByteWriter;
  readonly #body: ByteWriter;
  readonly #sequenceBody: ByteWriter;
  readonly #commitBuffers: CommitBuffers;
  readonly #commitRuns = new Set<Promise<unknown>>();
  /**
   * The commit waits in the governor. Every commit is a statement's or a session's own work
   * (`commit`), so while it waits there it is never independent owner work that could free credit
   * for itself (`#ownWorkIdle`); in its other phases (such as FTS scans) this is 0, so concurrent
   * readers still see active work.
   */
  #statementCommitWaits = 0;
  #commitEncoding = 0;
  #metadataWriters = 0;
  #runReadersPending = 0;
  readonly #commitTemporaries: Uint8Array[] = [];
  readonly #commitAllocator = {
    create: (bytes: number) => {
      const buffer = this.#commitBuffers.create(bytes);
      this.#commitTemporaries.push(buffer);
      return buffer;
    },
    release: (buffer: Uint8Array) => this.#commitBuffers.release(buffer),
    reserve: (bytes: number) => this.#commitBuffers.reserve(bytes),
  };
  readonly #commitAbort = ownedController();
  /** Ends every integrity check, running or queued: `close()` was asked for, or the lifetime ended. */
  readonly #checkAbort = ownedController();
  readonly #abortCommit = () => {
    this.#commitAbort.abort(this.#signal?.reason);
    this.#checkAbort.abort(this.#signal?.reason);
  };
  readonly #session: StoreSession;
  readonly #space: Space;
  readonly #credits: WriteCredits;
  readonly #nativeSteps: NativeWriteSteps;
  readonly #nativeProgress = (growth = false) => this.#nativeSteps.changed(growth);
  readonly #grant: Grant;
  readonly #arenaPool: ArenaPool;
  readonly #now: () => number;
  readonly #signal: AbortSignal | undefined;
  /** What recovery's waits honour: the lifetime signal and, until the open returns, the open's
   * own (`OpenWritePathInput.openSignal`). */
  #recoverySignal: AbortSignal | undefined;
  #appender!: LogAppender;
  #catalog: Catalog;
  /** The catalog of the current root (as of its global LSN). */
  #baseCatalog: Catalog;
  readonly #catalogHistory: Array<{ lsn: number; catalog: Catalog }> = [];
  #version: number;
  readonly #tables = new Map<number, TableState>();
  #replayColumns: ReplayColumnMappings<ReplayStepTables> | null = null;
  /** While replaying: the row-account bytes the commit being replayed holds (`#recover`). */
  #replayHeld: { bytes: number } | null = null;
  #state!: WriteState;
  #root: ManifestRoot;
  #failure: Error | null = null;
  /** Storage is full: what every writer is refused with (`#stopWriting`). */
  #full: StoreQuotaError | null = null;
  #refusedWrites = 0;
  #probedBytes = 0;
  #onStorageFull: ((refusal: StoreQuotaError) => void) | null = null;
  #closed = false;
  #closing: Promise<void> | null = null;
  #holder: TransactionImpl | null = null;
  /** Writers and maintenance waiting for the slot, FIFO; `take` claims it for the waiter. */
  readonly #queue: Array<{
    resolve: () => void;
    reject: (error: Error) => void;
    take: () => void;
  }> = [];
  #flushes: Promise<void> = Promise.resolve();
  readonly #commandLogMaintenance = new CommandMaintenance();
  #flushScheduled = false;
  readonly #runReaders = new Map<string, RunReader | Promise<RunReader>>();
  /** The same readers by `RunRef` identity (the hot path: no key string per probe). */
  readonly #runsByRef = new WeakMap<RunRef, RunReader>();
  /**
   * The long-lived charge for metadata the engine keeps resident (the root, every table's
   * directory state), apart from the evictable caches: a grant of its own, so it shows under its
   * label. MetadataBudget sheds idle write reservations before retrying a refused growth;
   * every resident byte is still charged before it exists.
   */
  readonly #metadataGrant: Grant;
  readonly #metadataBudget: MetadataBudget;
  /**
   * Decoded roots and their parse charges, refcounted by the write states that hold them (review
   * B3-p2a-3 #2): an older root stays charged until the last reader of its generation closes. A
   * root starts with one reference, owned by its publication until a state installs it.
   */
  readonly #roots = new Map<ManifestRoot, { refs: number; readonly bytes: number }>();
  /** Group roots, directory pages and indexes: decoded once, cached under the governor. */
  readonly #metadata: MetadataReader;
  readonly #unbindMetadataCaches: () => void;
  readonly #metadataCaches: ReadonlyArray<BlobCache<unknown>>;
  /** Planning totals per table (from `TableRoot.statistics` at open; updated at each flush). */
  readonly #summaries = new Map<number, Map<number, Totals>>();
  #labels = 0;
  /** Published memtables older readers may still hold (deltas, borrowed chunks). */
  readonly #published = new Set<Memtable>();
  /** Memtables whose release a held release has claimed (`#claimRelease`). */
  readonly #releaseClaimed = new WeakSet<Memtable>();
  readonly #governorCap: number;
  readonly #governor: Pick<
    MemoryGovernor,
    "admit" | "admitGroup" | "capBytes" | "reserveBytes" | "usedBytes" | "refusedGrowths"
  >;
  readonly #memtableRows: number;
  /** `EngineInput.tuning.flushMetadataBytes`. */
  readonly #flushMetadataBytes: (() => number) | null;
  /** `EngineInput.tuning.mergeCreditBytes`. */
  readonly #mergeCreditBytes: (() => number) | null;
  /** `EngineInput.tuning.beforeDropPublish`. */
  readonly #beforeDropPublish: (() => boolean) | null;
  /** `EngineInput.tuning.stagedDirectoryPageGroups`. */
  readonly #stagedDirectoryPageGroups: number;
  /** Rows a new memtable takes (`EngineHooks.memtableRows`). */
  get memtableRows(): number {
    return this.#memtableRows;
  }
  /** True while open replays the log (no flush runs before the appender exists). */
  #recovering = true;
  readonly #mergePolicy: MergePolicy;
  readonly #mergeMode: "auto" | "manual" | "off";
  readonly #stallRuns: number;
  readonly #compactionPolicy: CompactionPolicy;
  #compacting = false;
  #compactionRunning: Promise<void> | null = null;
  #compactionTimer: ReturnType<typeof setTimeout> | null = null;
  #compactionConsecutiveFailures = 0;
  readonly #compactionNoOpGroups = new WeakSet<GroupDirectory>();
  readonly #compactionNoOpFtsGroups = new WeakSet<GroupDirectory>();
  readonly #fullCompactionNoOpGroups = new WeakSet<GroupDirectory>();
  #tailRelocateNoOp: {
    readonly root: ManifestRoot;
    readonly freeBytes: number;
    readonly tableName: string | undefined;
  } | null = null;
  readonly #beforeFlushPublish: (() => Promise<void>) | null;
  readonly #rootSelectionBoundary:
    ((phase: "before" | "after", kind: PublicationKind) => Promise<void>) | null;
  readonly #logRecycleBytes: number;
  /** The running log recycle, if any. */
  #recycling: Promise<void> | null = null;
  readonly #idleGarbageBytes: number;
  readonly #extentDeltas: ExtentDeltaSink | null;
  /** Ruling R25: the committed extent list every root this write path publishes carries. */
  readonly #lists: ExtentListKeeper;
  readonly #afterDeltaPrepared: ((kind: PublicationKind, sequence: number) => void) | null;
  readonly #publicationSwitch:
    ((phase: "started" | "switched" | "settled", kind: PublicationKind) => void) | null;
  readonly #beforeFundPins: ((kind: PublicationKind) => void) | null;
  readonly #stageFault: NonNullable<EngineInput["tuning"]>["stageFault"] | null;
  /** R25 attempts so far (the initial root of a new store was attempt 1). */
  #attempts = 1;
  /** A sink's commit or abort threw: the write path fails (a durable publication stays installed). */
  readonly #sinkFailed = (error: ExtentSinkError): void => {
    this.#fail(error);
  };
  readonly #nextAttempt = (): number => ++this.#attempts;
  /** The armed idle-publish check (R10), if any. */
  #idleTimer: ReturnType<typeof setTimeout> | null = null;
  /** An idle publication the timer started and that has not finished. */
  #idleRun: Promise<void> | null = null;
  /** Set after an idle publish retires unclaimed staging so one more idle publish releases R8 waitingBytes. */
  #unclaimedReclaimPending = false;
  /** `performance.now()` of the last commit (idleness for R10). */
  #lastCommitAt = 0;
  /** True while maintenance (a log recycle) holds the writer slot. */
  #maintenanceHolds = false;
  /** The merge chain (one merge at a time, beside the flush chain). */
  #merges: Promise<void> = Promise.resolve();
  #mergeScheduled = false;
  /**
   * The publish lock: a flush and a merge each build their root from the current state, publish
   * and install it while holding it, so neither builds on a root the other is replacing.
   */
  #locked: Promise<void> = Promise.resolve();
  /** Maintenance counters (benchmarks, tests): bytes written by flushes and merges, merges. */
  readonly maintenance = {
    flushes: 0,
    /** Bytes every flush wrote (groups, runs, directory, catalog). */
    flushBytes: 0,
    /** Of those, index runs. */
    flushRunBytes: 0,
    flushRunEntries: 0,
    merges: 0,
    /** Merges whose inputs reached the oldest run (tombstones dropped). */
    bottomMerges: 0,
    /** Merges whose output was split into several runs. */
    splitMerges: 0,
    mergeEntriesIn: 0,
    mergeEntriesOut: 0,
    /** Entries a put and its tombstone cancelled. */
    mergeCancelled: 0,
    mergeBytes: 0,
    /** Task yields merges took (R23 slices). */
    mergeSlices: 0,
    /** Flushes published while a merge was running. */
    flushesDuringMerge: 0,
    /** Merges published while a flush was writing (the flush then builds on the merged runs). */
    mergesDuringFlush: 0,
    /** Merges dropped at publish because their inputs changed (a drop). */
    mergesAbandoned: 0,
    /** Flushes abandoned at publish after a table drop or catalog change. */
    flushesAbandoned: 0,
    /** Abandoned flushes that retry against a changed catalog definition. */
    flushesCatalogChanged: 0,
    /**
     * Abandoned flushes whose root cut no longer admitted them (rows reached a quiet table with an
     * older index build, or DDL changed what the cut's catalog requires); they retry.
     */
    flushesCutMoved: 0,
    /** Root selections declined at the cut (`#cutAdmits` or the publisher's own admission). */
    rootCutsDeclined: 0,
    /** Roots declined after assembly because a table they change was dropped meanwhile. */
    rootOwnersDropped: 0,

    /** Stage publications (large transactions' rows written before commit), rows staged, folds. */
    stages: 0,
    stagedRows: 0,
    stagedFolds: 0,
    /** Staging an open found no commit for (dropped and retired). */
    stagingDropped: 0,
    /** Staged memtables a commit's restage truncated (tail deleted) or dropped (emptied). */
    stagedTruncations: 0,
    stagedMemtablesDropped: 0,
    /** Stagings a rollback dropped; staged commits replayed at open. */
    stagingRollbacks: 0,
    /** Write steps that waited in the governor for rows relief could not free (`#waitForRows`). */
    rowWaits: 0,
    /** Pins a write step's freezes funded from its hold (`#stepPin`). */
    stepPins: 0,
    publishedReplays: 0,
    /** Index builds replayed under a root whose catalog had them (`#replayCoveredBuild`). */
    coveredBuilds: 0,
    /** Recovery identity work; physical mappings exclude decoded per-effect vectors. */
    replayMappingBuilds: 0,
    replayMappingHits: 0,
    replayMappingBytes: 0,
    replayMappingPeakBytes: 0,
    replayMappingEvictions: 0,
    /** Delta entries staged memtables kept resident (tombstones of older rows). */
    stagedResidualEntries: 0,
    /** Flushes held because their table is newer than the root an index build holds back. */
    flushesHeld: 0,
    /** Index builds on quiet tables a published root settled (empty index, checkpoint moved). */
    buildsSettled: 0,
    /** Merges that failed before their publish (inputs kept), and the last failure's message. */
    mergeFailures: 0,
    lastMergeFailure: null as string | null,
    /** Log recycles completed, and the log bytes each one cut. */
    recycles: 0,
    recycledBytes: 0,
    /** Recycles given up before switching (an index build not yet published). */
    recyclesAbandoned: 0,
    /** Tables a recycle flushed, and tables it only moved the checkpoint of. */
    recycleFlushedTables: 0,
    recycleQuietTables: 0,
    /** Frames appended while a recycle switched incarnations (written to the new log). */
    deferredFrames: 0,
    /** Runs written for memtables without rows (their tombstones). */
    rowlessRuns: 0,
    /** No-change roots published on an idle database to free waiting space (R10). */
    idlePublishes: 0,
    /** Dead row groups (`liveRowCount === 0`) dropped and retired automatically. */
    groupsDropped: 0,
    /** Row-group compaction passes completed. */
    compactions: 0,
    /** Old groups rewritten by row-group compaction. */
    groupsCompacted: 0,
    /** Dense groups written by row-group compaction. */
    groupsCreatedByCompaction: 0,
    /** Total bytes written by row-group compaction and tail relocation. */
    compactionBytes: 0,
    /** High-offset extents relocated to low free holes (OPFS file shrinking). */
    tailRelocations: 0,
    /** Background compaction failures that did not fail the write path, and the last error. */
    compactionFailures: 0,
    lastCompactionFailure: null as string | null,
    mergeMs: 0,
    mergesByLevel: [] as number[],
  };
  #merging = false;
  /** Flushes writing their groups (started, not yet holding the publish lock). */
  #flushesWriting = 0;
  /** Publications (flushes that reached a durable root). */
  publications = 0;

  private constructor(
    input: EngineInput,
    credits: WriteCredits,
    grant: Grant,
    commitBuffers: CommitBuffers,
    root: ManifestRoot,
    catalog: Catalog,
    metadata: {
      readonly grant: Grant;
      readonly budget: MetadataBudget;
      readonly rootCharge: number;
      readonly lists: ExtentListKeeper;
    },
  ) {
    this.#credits = credits;
    // The owner's queued growth names its holdings by the figure a statement holding the turn
    // counts them by: one function for what the writer keeps (#71 r3 P1).
    credits.bindOwner(() => this.writerHoldings());
    credits.bindStatementGrants(() => [...this.#keptWhileWaiting().grants]);
    // Per-work release: the owner's work running now beyond what waits in the governor for growth.
    credits.bindRunningWork(() =>
      Math.max(0, this.#flushesWriting + (this.#merging ? 1 : 0) - credits.queuedOwnWork),
    );
    this.#session = countOperations(input.session);
    const operations = operationsOf(this.#session);
    this.#unwatchQuiet = input.governor.watchQuiet?.({
      still: () => !this.#closed && operations.inFlight === 0,
      moved: () => operations.moved + taskClock.resumed,
      keeps: () => this.#keptWhileWaiting(),
      taken: () => this.#slotBusy,
      idleTransaction: () => this.#holder?.writing === false,
    });
    this.#commitBuffers = commitBuffers;
    this.#columns = new ByteWriter(64 * 1024, commitBuffers, SMALL_COMMIT_BYTES);
    this.#body = new ByteWriter(64 * 1024, commitBuffers, SMALL_COMMIT_BYTES);
    this.#sequenceBody = new ByteWriter(256, commitBuffers, SMALL_COMMIT_BYTES);
    this.#metadataGrant = metadata.grant;
    this.#metadataBudget = metadata.budget;
    this.#lists = metadata.lists;
    this.#roots.set(root, { refs: 1, bytes: metadata.rootCharge });
    this.durability = input.options.durability;
    this.#memtableRows = input.tuning?.memtableRows ?? MEMTABLE_ROWS;
    this.#stagedDirectoryPageGroups = input.tuning?.stagedDirectoryPageGroups ?? GROUPS_PER_PAGE;
    this.#flushMetadataBytes = input.tuning?.flushMetadataBytes ?? null;
    this.#mergeCreditBytes = input.tuning?.mergeCreditBytes ?? null;
    this.#beforeDropPublish = input.tuning?.beforeDropPublish ?? null;
    this.#space = input.space;
    this.#grant = grant;
    // One insertion plan can survive admission at a time (EngineHooks.keys' single-writer
    // contract). Prepay its record in the owner account, rather than add Promise cleanup to
    // every chunk. This is allocated scratch, not just held admission headroom.
    charged(grant, OBJECT_OVERHEAD_BYTES);
    this.#nativeSteps = new NativeWriteSteps({
      charge: grant,
      governor: input.governor,
      holderChain: credits.holderChain,
      holdings: (owner) => {
        if (!(owner instanceof StatementImpl))
          throw new TransactionStateError("Foreign native funding statement");
        return owner.waitingHoldings();
      },
      check: (owner) => this.#checkNativeStep(owner),
      protectedBytes: () => this.#protectedNativeBytes(),
      stabilize: (owner, bytes, capacity, signal) =>
        this.#stabilizeNativeStep(owner, bytes, capacity, signal),
    });
    // Credit transitions (a merge step returned, headroom retired) can make forecasts retirable.
    credits.onNativeStepChange((growth) => {
      this.#nativeProgress(growth);
      this.#reclaimable();
    });
    this.#arenaPool = new ArenaPool(
      grant,
      Math.min(8 * 1024 * 1024, Math.floor(input.governor.capBytes / 32)),
    );
    const caches = {
      validatedRoots: true,
      directories: createDirectoryCache(input.governor),
      groupRoots: new BlobCache<GroupRoot>(
        (cache) => input.governor.registerCache(cache),
        fullBlobKey,
        "group root cache",
      ),
      groupPages: new BlobCache<readonly GroupRef[]>(
        (cache) => input.governor.registerCache(cache),
        undefined,
        "group page cache",
      ),
      groupIndexes: new BlobCache<readonly GroupPageEntry[]>(
        (cache) => input.governor.registerCache(cache),
        undefined,
        "group index cache",
      ),
    };
    this.#metadataCaches = [
      caches.groupRoots,
      caches.groupPages,
      caches.groupIndexes,
      caches.directories,
    ];
    this.#metadata = new MetadataReader(input.space, caches);
    this.#governorCap = input.governor.capBytes;
    this.#governor = input.governor;
    const merges = input.tuning?.merges;
    this.#mergePolicy = { ...DEFAULT_MERGE_POLICY, ...merges };
    this.#mergeMode = merges?.mode ?? "auto";
    this.#stallRuns = merges?.stallRuns ?? 3 * this.#mergePolicy.fanIn;
    const compaction = input.tuning?.compaction;
    this.#compactionPolicy = {
      ...DEFAULT_COMPACTION_POLICY,
      mode: merges?.mode ?? "auto",
      ...compaction,
    };
    this.#beforeFlushPublish = input.tuning?.beforeFlushPublish ?? null;
    this.#rootSelectionBoundary = input.tuning?.rootSelectionBoundary ?? null;
    this.#logRecycleBytes = input.tuning?.logRecycleBytes ?? LOG_RECYCLE_BYTES;
    this.#idleGarbageBytes = input.tuning?.idleGarbageBytes ?? IDLE_GARBAGE_BYTES;
    this.#extentDeltas = input.extentDeltas ?? null;
    this.#afterDeltaPrepared = input.tuning?.afterDeltaPrepared ?? null;
    this.#publicationSwitch = input.tuning?.publicationSwitch ?? null;
    this.#beforeFundPins = input.tuning?.beforeFundPins ?? null;
    this.#stageFault = input.tuning?.stageFault ?? null;
    this.#now = input.options.now ?? Date.now;
    this.#signal = input.options.signal;
    ownedOrNone(this.#signal)?.addEventListener("abort", this.#abortCommit, { once: true });
    // One shared composite per open (next/signals.ts `sharedSignal`), never a listened-on
    // `AbortSignal.any` (#84).
    this.#recoverySignal =
      input.openSignal === undefined || input.openSignal === input.options.signal
        ? input.options.signal
        : input.options.signal === undefined
          ? input.openSignal
          : sharedSignal([input.options.signal, input.openSignal]);
    this.#root = root;
    this.#catalog = catalog;
    this.#baseCatalog = catalog;
    this.#version = catalog.version;
    this.ledger = RequestLedger.restore(root.clients, this.#now());
    this.sequences = new Sequences({
      check: () => this.#check(),
      definition: (id) => this.#catalog.sequence(id) ?? this.#holder?.catalog.sequence(id),
      logReservation: (sequenceId, reservedThrough) =>
        this.#logSequence(sequenceId, reservedThrough),
      now: this.#now,
    });
    for (const { sequenceId, reservedThrough } of root.sequences)
      this.sequences.restore(sequenceId, reservedThrough, root.globalLsn);
    this.keys = new KeyBatch(grant);
    const space = input.space;
    space.onRefused = (refusal) => this.#stopWriting(refusal);
    // A reader closing can release what only older readers kept (a dropped table's memtables,
    // retired run readers): wake reclaim for it, as any transition that frees credit does.
    const readers = new ReaderRegistry(
      () => {
        this.#nativeProgress();
        this.#reclaimable();
      },
      // What readers keep from release changed (one closed, or a hold was added): a waiting
      // request's bound changed with it, whatever the writer is doing (`#readersChanged`).
      () => this.#readersChanged(),
    );
    this.shared = {
      governor: input.governor,
      holderChain: credits.holderChain,
      space,
      budget: grant,
      readers,
      pins: (this.#pins = new ViewPinSpace(
        readers,
        (states) => this.#blockedStateBytes(states),
        () => this.#stateBytesVersion,
      )),
      pinState: (state, label) => this.#pinState(state, label),
      blockedStateBytes: (states) => this.#blockedStateBytes(states),
      runReader: (ref) => this.#runReader(ref, undefined, true),
      groupRoot: (ref, budget) => this.#metadata.groupRoot(ref, budget),
      bitmap: (ref, rowCount, budget) => this.#bitmap(ref, rowCount, budget),
    };
    this.#unbindMetadataCaches = bindMetadataCaches(input.space, caches);
  }

  #logSequence(sequenceId: number, reservedThrough: bigint): MaybePromise<number> {
    // Never a wait in the governor: the statement that asks holds its memory meanwhile, and may
    // be what the wait would be for. The commit account always keeps this room
    // (`SEQUENCE_LOG_BYTES`); while queued frames use it, their drain gives it back. A recycle
    // that itself waits in the governor defers no frame (`#yieldRecycle`).
    if (this.#credits.queuedOwnWork > 0) this.#yieldRecycle();
    const { held, allocated, loaned } = this.#commitBuffers.grant;
    const free = held - allocated - loaned;
    const needs = SEQUENCE_WORKSPACE_BYTES + this.#appender.appendNeeds(SEQUENCE_BODY_BYTES);
    if (free < needs) {
      const drained = this.#appender.drain();
      if (drained === null) throw new MemoryAdmissionError("sequence log", needs, free);
      return drained.then(() => {
        this.#check();
        return this.#logSequence(sequenceId, reservedThrough);
      });
    }
    if (!this.#commitBuffers.grant.allocate(SEQUENCE_WORKSPACE_BYTES))
      throw new Error("Bounded sequence workspace was exhausted");
    try {
      const lsn = this.#appender.append(
        encodeBody(
          {
            request: null,
            effects: [{ kind: "sequence", sequenceId, reservedThrough }],
          },
          this.#sequenceBody,
        ),
      );
      // Standalone frames count toward the log bound too (review B3-p2b-1 #5).
      if (lsn instanceof Promise)
        return lsn.then((value) => {
          this.#wroteInSession = true;
          this.#afterAppend();
          return value;
        });
      this.#wroteInSession = true;
      this.#afterAppend();
      return lsn;
    } finally {
      this.#commitBuffers.grant.free(SEQUENCE_WORKSPACE_BYTES);
    }
  }

  // ── Open and recovery ────────────────────────────────────────────────────────────────────

  /**
   * Test observation only (null in production): an admitted step's relief awaiting the flushes it
   * scheduled (`#relieve`), by the step's admission token (`admit`'s `token`), with the tables whose
   * frozen memtables it awaits; then, once that wait ends however it ends, the same token with
   * null. A flush another loop runs for those memtables (one begun before the step) runs on the
   * step's behalf while the window is open (next/write/step-hold.test.ts `watchStepWaits`).
   */
  static observeRelief: ((step: object, flushing: readonly number[] | null) => void) | null = null;

  /**
   * Test observation only (null in production): runs each flush of a table, from its funding to
   * its end, and each merge attempt inside `nameWork(kind, table, …)`, so a test can name the work
   * a governor request was made for. A flush's metadata growth and a merge's grow the writer's
   * accounts under the same labels, made outside every step; only this tells them apart. A merge
   * is named too because it is scheduled at a flush's end and would inherit that flush's context
   * (next/write/step-hold.test.ts `watchStepWaits`).
   */
  static nameWork:
    (<T>(kind: "flush" | "merge", table: number, work: () => Promise<T>) => Promise<T>) | null =
    null;

  /** Simulated crash (test support): the abandoned engine never closes, as when its worker
   * dies with its governor; a new engine may then claim the same governor. */
  static abandonForCrash(path: WritePathImpl): void {
    path.#ownerClaim?.release();
    path.#credits.holderChain.close();
  }

  #ownerClaim: { release(): void } | null = null;

  static async open(input: EngineInput): Promise<WritePathImpl> {
    const claim = claimWriteOwner(input.governor);
    try {
      return await WritePathImpl.#open(input, claim);
    } catch (error) {
      claim.release();
      // Nothing above an open can fund its metadata and try again: the cap is too small (53200).
      if (error instanceof ParseBudgetError)
        throw new MemoryAdmissionError(
          "Opening the database",
          error.bytes,
          input.governor.capBytes - input.governor.usedBytes,
          "has no memory for its metadata",
        );
      throw error;
    }
  }

  static async #open(input: EngineInput, claim: { release(): void }): Promise<WritePathImpl> {
    const raw = input.space.root?.byteLength ?? 512;
    // Bound before the minimum is admitted: open, load and recovery growth all count the
    // storage floor and the owner's existing permanent grants (scratch control).
    let engine: WritePathImpl | null = null;
    const holdings = () =>
      engine === null
        ? FIXED_CACHE_BYTES + input.space.stats.permanentBytes + (input.ownerHoldings?.() ?? 0)
        : engine.#mandatoryOwnerBytes();
    const credits = await WriteCredits.open(
      input.governor,
      {
        rows: MINIMUM_BYTES,
        metadata: openMetadataBytes(raw),
        commits: COMMIT_MINIMUM_BYTES,
        merge:
          input.tuning?.merges?.mode === "off"
            ? 0
            : MERGE_FIXED_BYTES +
              (input.tuning?.merges?.fanIn ?? DEFAULT_MERGE_POLICY.fanIn) * MERGE_INPUT_BYTES,
      },
      input.options.signal,
      holdings,
      undefined,
      {
        ...(input.ownerKept === undefined ? {} : { kept: input.ownerKept }),
        ...(input.waitSignal === undefined ? {} : { waitSignal: input.waitSignal }),
      },
    );
    const grant = credits.rows;
    const metadataGrant = credits.metadata;
    credits.bindWorkingMinimum(() =>
      engine === null
        ? { rows: MINIMUM_BYTES, commits: COMMIT_MINIMUM_BYTES }
        : {
            rows: engine.#recovering ? MINIMUM_BYTES : 0,
            // A running attempt must finish or unwind before its prepaid window moves.
            metadata: Math.max(
              engine.#metadataWriters > 0 ||
                credits.hasMergeStep ||
                engine.#commitEncoding > 0 ||
                (!engine.#recovering && engine.#appender.hasPendingWork)
                ? metadataGrant.held
                : 0,
              // A refused metadata attempt's funded credit, until that attempt settles.
              engine.#metadataBudget.fundedBytes,
            ),
            // Recovery keeps what the log appender takes from the commit window when recovery
            // ends (its header buffer) beside the buffers already allocated there: growth that
            // waits during the open must not release it first (that left the appender's buffer
            // unfunded). Only that: the rest of the window is idle until the first commit, and
            // replay may need it.
            commits: engine.#recovering
              ? engine.#commitBuffers.grant.allocated + RECOVERY_COMMIT_BYTES
              : engine.#commitEncoding > 0
                ? COMMIT_MINIMUM_BYTES
                : // Full storage left its frames in memory: they stay, with what storing them takes.
                  engine.#appender.refused !== null
                  ? engine.#commitBuffers.grant.allocated + engine.#appender.recoverNeeds
                  : // The window of a commit whose frames are not written yet, or the smaller room
                    // that logged a sequence reservation (`#logSequence`): what is held stays, and
                    // no growth asks for a whole window on its account.
                    engine.#appender.hasPendingWork
                    ? Math.min(COMMIT_MINIMUM_BYTES, engine.#commitBuffers.grant.held)
                    : 0,
          },
    );
    const reclaimWriter = (requestedBytes?: number) => {
      if (engine !== null) engine.#arenaPool.clear();
      if (engine === null || !engine.#canRetireIdleForecasts()) return credits.reclaimRows();
      // Retire idle forecasts first; only spill live memtables/unpublished state when idle
      // forecast reclamation alone does not leave enough room for the waiting request.
      // When `released > 0` and the request already fits under `capBytes`, return so the
      // governor can immediately admit `includesProgress` waiters (which use `capBytes`) without
      // starting a background flush (`#spilling = true`) that would block an immediately
      // following post-write reader. If a waiter uses `capBytes - reserveBytes` and still
      // cannot fit, the release-triggered re-drain invokes `reclaimWriter` again with
      // `released === 0`, which then spills idle memtables.
      const released = credits.reclaimIdleForecasts();
      const available = Math.max(0, input.governor.capBytes - input.governor.usedBytes);
      if (released === 0 || requestedBytes === undefined || requestedBytes > available) {
        engine.#spillIdleMemtables();
      }
      return released;
    };
    grant.onReclaimRequest(reclaimWriter);
    grant.onIdleRequest?.(() => {
      // An open transaction keeps what its commit was promised, between its statements too.
      if (engine === null || engine.#holder !== null || !engine.#canRetireIdleForecasts()) return;
      credits.reclaimIdleForecasts();
      // Rows still in memory are written out in the background, for the next statement's growth;
      // a few of them are not worth a flush each time a query meets its limit.
      if (grant.allocated > input.governor.capBytes >>> 4) engine.#spillIdleMemtables();
    });
    // Before any growth wait: pooled arenas are live but dependent (rebuilt on demand), so
    // they are released rather than kept through the wait. Memtable rows, cached run
    // readers and in-flight buffers remain required inputs counted in the complete minimum.
    credits.bindLiveRelief(() => {
      if (engine !== null) engine.#arenaPool.clear();
    });
    metadataGrant.onReclaimRequest(() => {
      const retire = () =>
        engine !== null && engine.#canRetireIdleForecasts()
          ? credits.reclaimIdleMetadata()
          : credits.reclaimMetadata();
      if (engine === null || engine.#ftsMutations === null) return retire();
      return engine.#ftsMutations.reclaim().then(retire);
    });
    const metadataBudget = new MetadataBudget(
      metadataGrant,
      reclaimWriter,
      input.governor.capBytes,
      (wanted, funding) =>
        credits.growTo(metadataGrant, wanted, undefined, false, false, undefined, funding),
      () => {
        // Freed metadata (a snapshot's pins, readers or a dropped table's charge) is credit a
        // queued request may now reclaim.
        if (engine) {
          engine.#nativeProgress();
          engine.#reclaimable();
        }
      },
      (wanted, funding) => {
        credits.growAhead(wanted, funding);
      },
    );
    let commitBuffers: CommitBuffers | null = null;
    try {
      commitBuffers = new CommitBuffers(credits.commits, input.tuning?.onCommitBuffer);
      const { space, session } = input;
      let rootCharge = 0;
      let root: ManifestRoot;
      let catalog: Catalog;
      let lists: ExtentListKeeper;
      if (space.root === null) {
        const logLength = session.logLength();
        const [header0, header1] = await session.readLogHeaders();
        const hasLogHeader =
          header0?.some((byte) => byte !== 0) === true ||
          header1?.some((byte) => byte !== 0) === true;
        if (logLength > 0 || hasLogHeader)
          throw new StoreCorruptionError(
            "Cannot initialize a fresh store: durable WAL exists with no valid root",
          );
        lists = new ExtentListKeeper([], { reader: space, budget: metadataBudget });
        catalog = Catalog.empty();
        const { writer, catalogRef } = await metadataBudget.retry(
          async () => {
            const writer = space.beginWrite("initial root");
            const catalogRef = await writeCatalogStorage(
              writer,
              catalog,
              metadataBudget,
              input.options.signal,
            );
            return { writer, catalogRef };
          },
          () => input.options.signal?.throwIfAborted(),
        );
        const salt = (crypto.getRandomValues(new Uint32Array(1))[0] ?? 1) >>> 0;
        root = {
          formatVersion: MANIFEST_FORMAT_VERSION,
          databaseId: freshDatabaseIdentity(metadataBudget),
          fts: { checkpoint: null, staged: null },
          sequence: 1,
          epoch: session.epoch,
          log: { salt, firstLsn: 1, rootSequence: 1 },
          globalLsn: 0,
          catalogVersion: 0,
          catalog: catalogRef,
          nextTableId: 1,
          sequences: [],
          tables: [],
          clients: [],
          extentList: [],
        };
        await session.resetLog();
        const sink: { failure: ExtentSinkError | null } = { failure: null };
        const delta = new DeltaPublication(
          "initial",
          input.extentDeltas ?? null,
          lists,
          () => 1,
          input.tuning?.afterDeltaPrepared ?? null,
          (error) => {
            sink.failure ??= error;
          },
          metadataGrant,
        );
        let failed: unknown = null;
        try {
          root = { ...root, extentList: await delta.prepare(root.sequence, writer, []) };
          const bytes = encodeManifestRoot(root);
          rootCharge = parseCharge(bytes.length);
          await metadataBudget.retry(
            () => {
              if (!metadataBudget.allocate(rootCharge)) throw new ParseBudgetError(rootCharge);
            },
            () => {
              if (input.options.signal?.aborted) throw input.options.signal.reason;
            },
          );
          await delta.publish(space, bytes, writer, []);
        } catch (error) {
          failed = error;
        } finally {
          await delta.settle();
        }
        // A sink that failed to settle is the open's failure, as it is the write path's later.
        if (sink.failure !== null) throw sink.failure;
        if (failed !== null)
          throw failed instanceof Error
            ? failed
            : new Error("The first root failed", { cause: failed });
      } else {
        // The decoded root stays resident for the session: its parse charge stays with it.
        const parsed = await metadataBudget.retry(
          () => decodeManifestRoot(need(space.root), metadataBudget),
          () => {
            if (input.options.signal?.aborted) throw input.options.signal.reason;
          },
        );
        rootCharge = parsed.charge;
        root = parsed.value;
        // Built from the durable root's list, never from earlier callbacks (ruling R25).
        lists = new ExtentListKeeper(root.extentList, { reader: space, budget: metadataBudget });
        catalog = await metadataBudget.retry(
          async () => {
            const buffers = new CatalogBuffers(metadataBudget);
            try {
              return Catalog.fromStored(
                await decodeCatalogParts(
                  catalogStorageParts(root.catalog, space, metadataBudget, input.options.signal),
                  buffers,
                  input.options.signal ? { signal: input.options.signal } : undefined,
                ),
                metadataBudget,
              );
            } finally {
              buffers.close();
            }
          },
          () => input.options.signal?.throwIfAborted(),
        );
      }
      if (
        catalog.version !== root.catalogVersion ||
        catalog.counters.nextTableId !== root.nextTableId
      )
        throw new ManifestCorruptionError("Catalog version/counters disagree with manifest root");
      engine = new WritePathImpl(input, credits, grant, commitBuffers, root, catalog, {
        grant: metadataGrant,
        budget: metadataBudget,
        rootCharge,
        lists,
      });
      // The writer holder chain belongs to the owner claim: a close that fails before its accounts
      // are returned still frees both, so recovery can reopen a writer on this governor.
      engine.#ownerClaim = {
        release: () => {
          claim.release();
          credits.holderChain.close();
        },
      };
      if (input.ownerHoldings !== undefined) engine.#ownerHoldings.add(input.ownerHoldings);
      await engine.#load();
      // The open's signal reaches every wait recovery makes, the metadata minimum's included.
      await engine.#prepareMinimum(undefined, engine.#recoverySignal);
      REPLAY_ACTIVITY.replaying++;
      try {
        await engine.#recover();
      } catch (error) {
        throw ReplayMemoryError.fromEscaped(error, engine.#grant) ?? error;
      } finally {
        engine.#releaseLookup();
        REPLAY_ACTIVITY.replaying--;
        // Replay steps keep their state pin prepaid from one to the next (`#replayStep`): the
        // last one's goes now. An open that replayed no step keeps the headroom it prepared
        // (`#prepareMinimum`), as before.
        if (engine.#replayPinKept) {
          engine.#replayPinKept = false;
          credits.retireMetadataHeadroom(0);
        }
      }
      await engine.#validateRunLimits();
      engine.#recovering = false;
      // Space refused before `onRefused` was set (an IndexedDB write settles later): known now.
      const refused = quotaRefusal(input.space.failed);
      if (refused !== null) engine.#stopWriting(refused);
      // The open's own signal ends with the open: the path keeps only its lifetime signal.
      engine.#recoverySignal = engine.#signal;
      // scanLogIncremental has returned its buffer. Its open-only reservation
      // cannot remain ahead of an independently admitted query after readiness. The log of
      // sequences takes its room from it first.
      credits.keepSequenceLog(SEQUENCE_LOG_BYTES);
      credits.retireRowsMinimum(MINIMUM_BYTES - RECOVERY_SCAN_BYTES);
      // Lifetime holdings (GOVERNOR-WAIT-POLICY): the page cache's fixed slabs, permanent
      // storage and the resident metadata stay charged until close, whatever reclaim asks, so
      // an admission only their release could serve is refused at once. The owner's own
      // holdings (scratch control) are registered by the owner, never counted twice here.
      const ready = engine;
      engine.#unregisterLifetime =
        input.governor.registerPermanent?.(
          () => ready.#lifetimeBytes(),
          "write path lifetime",
          undefined,
          {
            grants: credits.grants(),
            bytes: () => ready.#lifetimeInGrants(),
            passing: () => ready.#fullHeldBytes(),
          },
        ) ?? null;
      if (input.deferInitialMaintenance !== true) engine.startInitialMaintenance();
      return engine;
    } catch (error) {
      if (engine !== null) {
        engine.#closed = true;
        engine.#unwatchQuiet?.();
        ownedOrNone(engine.#signal)?.removeEventListener("abort", engine.#abortCommit);
        await engine.#releaseOwned();
      }
      commitBuffers?.close();
      credits.close();
      throw error;
    }
  }

  async #load(): Promise<void> {
    const root = this.#root;
    const built: GroupDirectory[] = [];
    const batchCap = Math.min(256 * 1024, Math.max(0, Math.floor(this.#governorCap / 16)));
    const readWithFallback = async (
      refs: readonly BlobRef[],
      consume: (index: number, bytes: Uint8Array) => Promise<void>,
    ): Promise<void> => {
      if (refs.length === 0) return;
      if (refs.length > 1 && batchCap > 0) {
        let lease: Awaited<ReturnType<Space["read"]>> | null = null;
        try {
          lease = await this.#space.read(refs, { budget: this.#grant });
        } catch (error) {
          if (!(error instanceof ReadDeniedError)) throw error;
          // Fall back to single-blob reads when the cap cannot lease the whole batch at once.
        }
        if (lease !== null) {
          try {
            for (let i = 0; i < refs.length; i++) {
              await consume(i, need(lease.bytes[i]));
            }
            return;
          } finally {
            lease.release();
          }
        }
      }
      for (let i = 0; i < refs.length; i++) {
        const ref = need(refs[i]);
        const lease = await this.#space.read([ref], { budget: this.#grant });
        try {
          await consume(i, need(lease.bytes[0]));
        } finally {
          lease.release();
        }
      }
    };
    try {
      // Partition tables into bounded read batches so multi-table opens (e.g. 200 tables) coalesce
      // group indexes, statistics, and group directory pages into a handful of storage reads.
      let cursor = 0;
      while (cursor < root.tables.length) {
        if (cursor > 0 && taskClock.due()) await yieldTask();
        const chunkTables: TableRoot[] = [];
        const stage1Refs: BlobRef[] = [];
        const groupIndexSlot: number[] = [];
        const statsSlot: number[] = [];
        let stage1Bytes = 0;
        while (cursor < root.tables.length && chunkTables.length < 128) {
          const table = need(root.tables[cursor]);
          if (this.#catalog.table(table.tableId)?.schemaVersion !== table.schemaVersion)
            throw new ManifestCorruptionError(
              "Table replay schema disagrees with checkpoint catalog",
            );
          const hasGroups = !isEmptyDirectory(table.groups);
          const needBytes = (hasGroups ? table.groups.length : 0) + (table.statistics?.length ?? 0);
          if (chunkTables.length > 0 && stage1Bytes + needBytes > batchCap) break;
          chunkTables.push(table);
          if (hasGroups) {
            groupIndexSlot.push(stage1Refs.length);
            stage1Refs.push(table.groups);
          } else {
            groupIndexSlot.push(-1);
          }
          if (table.statistics !== null) {
            statsSlot.push(stage1Refs.length);
            stage1Refs.push(table.statistics);
          } else {
            statsSlot.push(-1);
          }
          stage1Bytes += needBytes;
          cursor += 1;
        }

        const chunkPages: Array<readonly GroupPageEntry[]> = chunkTables.map(() => []);
        const chunkMetadataBytes: number[] = chunkTables.map(() => 0);
        const chunkStats: Array<ReturnType<typeof decodeTableStatistics> | null> = chunkTables.map(
          () => null,
        );
        const chunkBuilders: Array<ReturnType<typeof GroupDirectory.builder> | null> =
          chunkTables.map(() => null);
        let committedCount = 0;

        try {
          // Stage 1: read group indexes and table statistics for the whole chunk in one batch.
          const slotOwner = new Array<{ kind: "groupIndex" | "stats"; tableIndex: number }>(
            stage1Refs.length,
          );
          for (let i = 0; i < chunkTables.length; i++) {
            const gSlot = need(groupIndexSlot[i]);
            if (gSlot >= 0) slotOwner[gSlot] = { kind: "groupIndex", tableIndex: i };
            const sSlot = need(statsSlot[i]);
            if (sSlot >= 0) slotOwner[sSlot] = { kind: "stats", tableIndex: i };
          }
          await readWithFallback(stage1Refs, async (slot, bytes) => {
            const owner = need(slotOwner[slot]);
            const i = owner.tableIndex;
            const table = need(chunkTables[i]);
            if (owner.kind === "groupIndex") {
              const parsed = await this.#metadataRetry(
                () => decodeGroupIndex(bytes, this.#grant),
                this.#recoverySignal,
              );
              const pagesBytes = pageIndexBytes(parsed.value.length);
              try {
                await this.#metadataRetry(
                  () => this.#chargeMetadata(pagesBytes),
                  this.#recoverySignal,
                );
              } finally {
                this.#grant.free(parsed.charge);
              }
              chunkMetadataBytes[i] = pagesBytes;
              chunkPages[i] = [...parsed.value];
            } else {
              const parsed = await this.#metadataRetry(
                () => decodeTableStatistics(bytes, this.#metadataBudget),
                this.#recoverySignal,
              );
              chunkStats[i] = parsed;
              if (parsed.value.groupCount !== table.groupCount)
                throw new ManifestCorruptionError(
                  `Table ${String(table.tableId)}'s statistics cover ${String(parsed.value.groupCount)} of ${String(table.groupCount)} groups`,
                );
            }
          });
          for (const table of chunkTables) {
            if (table.statistics === null && table.groupCount > 0)
              throw new ManifestCorruptionError(
                `Table ${String(table.tableId)} has groups but no statistics`,
              );
          }

          // Stage 2: read all group directory pages for the chunk in bounded batches.
          const pageTasks: Array<{ tableIndex: number; ref: BlobRef }> = [];
          for (let i = 0; i < chunkTables.length; i++) {
            const pages = need(chunkPages[i]);
            if (pages.length === 0) continue;
            const table = need(chunkTables[i]);
            chunkBuilders[i] = GroupDirectory.builder(this.#metadataBudget).expect(
              table.groupCount,
            );
            for (const page of pages) pageTasks.push({ tableIndex: i, ref: page.ref });
          }
          let pCursor = 0;
          while (pCursor < pageTasks.length) {
            const batchRefs: BlobRef[] = [];
            const batchOwners: number[] = [];
            let batchBytes = 0;
            while (pCursor < pageTasks.length && batchRefs.length < 256) {
              const task = need(pageTasks[pCursor]);
              if (batchRefs.length > 0 && batchBytes + task.ref.length > batchCap) break;
              batchRefs.push(task.ref);
              batchOwners.push(task.tableIndex);
              batchBytes += task.ref.length;
              pCursor += 1;
            }
            await readWithFallback(batchRefs, async (slot, bytes) => {
              const builder = need(chunkBuilders[need(batchOwners[slot])]);
              const parsed = await this.#metadataRetry(
                () => decodeGroupPage(bytes, this.#grant),
                this.#recoverySignal,
              );
              try {
                for (const group of parsed.value) {
                  await this.#metadataRetry(() => builder.add(group), this.#recoverySignal);
                }
              } finally {
                this.#grant.free(parsed.charge);
              }
            });
          }

          // Finalize each table in the chunk.
          for (let i = 0; i < chunkTables.length; i++) {
            const table = need(chunkTables[i]);
            const pages = need(chunkPages[i]);
            const builder = chunkBuilders[i] ?? null;
            let groups = GroupDirectory.EMPTY;
            if (builder !== null) {
              groups = await this.#metadataRetry(() => builder.finish(), this.#recoverySignal);
              chunkBuilders[i] = null;
              built.push(groups);
            }
            const runs = new Map<number, readonly RunRef[]>();
            for (const index of [table.keyIndex, ...table.secondaryIndexes])
              if (index !== null) runs.set(index.indexId, index.runs);
            const generation = this.#nextGeneration++;
            const stats = chunkStats[i] ?? null;
            const state: TableState = {
              tableId: table.tableId,
              view: {
                tableId: table.tableId,
                generation,
                groups,
                runs,
                groupDeletes: new GroupDeletes(this.#grant),
                foldedThrough: table.flushedThroughLsn,
                groupSources: new Map(),
                memtables: [],
              },
              root: table,
              createdLsn: 0,
              flushedThroughLsn: table.flushedThroughLsn,
              nextRowId: table.nextRowId,
              nextGroupId: groups.nextGroupId,
              stagings: new Map(),
              pages,
              metadataBytes: need(chunkMetadataBytes[i]) + (stats?.charge ?? 0),
              pendingTruncate: null,
              truncatedLsn: table.truncatedThroughLsn === 0 ? null : table.truncatedThroughLsn,
              generation,
              successor: null,
            };
            if (stats !== null) {
              residentChanged();
              this.#summaries.set(
                table.tableId,
                new Map(stats.value.columns.map((column) => [column.columnId, { ...column }])),
              );
            }
            this.#tables.set(table.tableId, state);
            this.#rootGenerations.set(table.tableId, state.generation);
            committedCount = i + 1;
          }
        } catch (error) {
          for (let i = committedCount; i < chunkTables.length; i++) {
            chunkBuilders[i]?.abandon();
            const mb = chunkMetadataBytes[i] ?? 0;
            if (mb > 0) this.#chargeMetadata(-mb);
            const st = chunkStats[i] ?? null;
            if (st !== null) this.#metadataBudget.free(st.charge);
          }
          throw error;
        }
      }
      this.#publishState();
    } finally {
      // The first state holds them now (or the open failed and nothing does).
      for (const directory of built) directory.releaseCreation();
      this.#releaseRoot(root);
    }
  }

  /** Table publication may lead the global catalog checkpoint. Resolve path limits only
   * after catalog WAL replay; dropped indexes can still have retired runs in the physical
   * state and must not be mistaken for dangling live catalog entries. The root codec has
   * already checked their structural extent bounds, independently of SQL path admission. */
  async #validateRunLimits(): Promise<void> {
    for (const state of this.#tables.values()) {
      const def = this.#catalog.table(state.tableId);
      if (def === undefined) continue;
      for (const index of def.indexes) {
        const maximum = indexMaximumKeyBytes(index, def);
        function* runs() {
          yield* state.view.runs.get(index.id) ?? [];
          for (const memtable of state.view.memtables)
            yield* memtable.staged?.runs.get(index.id) ?? [];
        }
        for (const run of runs()) {
          this.#check();
          if ((run.keyStorage?.maxKeyBytes ?? 0) > maximum)
            throw new ManifestCorruptionError("Run key capacity exceeds its catalog path");
          if (taskClock.due()) await yieldTask();
        }
      }
    }
  }

  async #recover(): Promise<void> {
    const root = this.#root;
    const session = this.#session;
    const checkpoint = {
      rootSequence: root.sequence,
      // Recovery's metadata waits take the open's signal (#70 round 5).
      ftsThroughLsn: await this.#metadataRetry(
        () =>
          ftsReplayCoverage(
            root.fts.checkpoint,
            this.#metadataBudget,
            this.#space,
            this.#recoverySignal,
          ),
        this.#recoverySignal,
      ),
      globalLsn: root.globalLsn,
      nextTableId: root.nextTableId,
      tables: new Map(
        root.tables.map((table) => [
          table.tableId,
          {
            flushedThroughLsn: table.flushedThroughLsn,
            schemaVersion: table.schemaVersion,
            staged: new Map(
              table.staged.map((staged) => [
                staged.transaction,
                { indexIds: staged.indexRuns.map((runs) => runs.indexId) },
              ]),
            ),
          },
        ]),
      ),
    };
    this.#ftsCoveredLsn = checkpoint.ftsThroughLsn;
    const replayer = new Replayer(checkpoint);
    for (const table of root.tables)
      for (const staged of table.staged)
        this.#nextStagingId = Math.max(this.#nextStagingId, staged.transaction + 1);
    const headers = await session.readLogHeaders();
    checkLogHeaderSlots(headers, LogCorruptionError);
    let parts: Uint8Array[] = [];
    let unfunded: ReplayMemoryError | null = null;
    /** Bytes of the commit being read that are charged to the row account (its frames' copies,
     * then its decoded blobs; `#replayRows` drops the logged columns' once decoded). */
    const held = { bytes: 0 };
    this.#replayHeld = held;
    const mappings = await this.#metadataRetry(
      () => new ReplayColumnMappings<ReplayStepTables>(this.#metadataBudget),
      this.#recoverySignal,
    );
    this.#replayColumns = mappings;
    let summary: LogScanSummary;
    try {
      summary = await scanLogIncremental(
        { length: session.logLength(), read: (offset, length) => session.readLog(offset, length) },
        headers,
        root.log,
        {
          // A commit's body is held from its first frame until it is replayed: each frame's
          // copy, their concatenation, and decodeBody's copies of its blobs are replay steps,
          // charged to the row account before they are made and freed when the commit is done
          // (#70 round 8: uncharged, a logged 15 MiB value held 46 MiB no account saw).
          // Synchronous unless its hold waits: a promise and a turn per frame were a measurable
          // part of a replay of small commits (#70 round 13).
          part: (frame) => {
            if (unfunded !== null) {
              this.#recoverySignal?.throwIfAborted();
              return;
            }
            const keep = () => {
              parts.push(frame.body.slice());
              held.bytes += frame.body.length;
            };
            const hold = this.#replayHold(frame.body.length);
            if (hold !== undefined)
              return hold.then(keep, (error: unknown) => {
                this.#recoverySignal?.throwIfAborted();
                if (!(error instanceof ReplayMemoryError)) throw error;
                // Still validate the frame chain. A torn suffix needs none of its
                // buffers; a complete transaction must report the original refusal.
                unfunded = error;
                parts = [];
                this.#grant.free(held.bytes);
                held.bytes = 0;
              });
            keep();
          },
          commit: async (_transaction, lastLsn) => {
            if (unfunded !== null) throw unfunded;
            // The encoded body, dropped once decoded: a suspended commit keeps its locals alive.
            const encoded: { bytes: Uint8Array | null } = { bytes: null };
            if (parts.length === 1) encoded.bytes = need(parts[0]);
            else {
              {
                const hold = this.#replayHold(held.bytes);
                if (hold !== undefined) await hold;
              }
              encoded.bytes = concat(parts);
              this.#grant.free(held.bytes);
            }
            parts = [];
            const length = encoded.bytes.length;
            // decodeBody copies every blob of the body: charged before, the body freed after.
            {
              const hold = this.#replayHold(length);
              if (hold !== undefined) await hold;
            }
            let body: CommitFrameBody;
            try {
              body = decodeBody(encoded.bytes);
            } finally {
              encoded.bytes = null;
              this.#grant.free(held.bytes);
              held.bytes = length;
            }
            REPLAY_ACTIVITY.decoded?.();
            try {
              await this.#replay(replayer, lastLsn, body);
            } finally {
              this.#grant.free(held.bytes);
              held.bytes = 0;
            }
          },
          abandon: () => {
            unfunded = null;
            parts = [];
            this.#grant.free(held.bytes);
            held.bytes = 0;
          },
        },
        this.#grant,
      );
    } finally {
      this.maintenance.replayMappingBuilds = mappings.builds;
      this.maintenance.replayMappingHits = mappings.hits;
      this.maintenance.replayMappingPeakBytes = mappings.peakBytes;
      this.maintenance.replayMappingEvictions = mappings.evictions;
      mappings.close();
      this.#replayColumns = null;
      this.#replayHeld = null;
      this.maintenance.replayMappingBytes = mappings.bytes;
    }
    Replayer.checkCoverage(checkpoint, summary.lastLsn);
    for (const indexId of this.#coveredKeysOwed)
      if (this.#catalog.index(indexId) !== undefined)
        throw new LogCorruptionError("Oversized index key lacks a logged invalidation or build");
    this.#coveredKeysOwed.clear();
    // Staging no frame claimed: its transaction never committed. The first root leaves it out
    // and retires its rows and runs together.
    for (const unclaimed of replayer.unclaimedStaging()) {
      const state = this.#tables.get(unclaimed.tableId);
      const table = state?.root;
      const entry = table?.staged.find((staged) => staged.transaction === unclaimed.transaction);
      if (state === undefined || table == null || entry === undefined) continue;
      // Its extents are found by a walk of the entry, done by the first root (after the open,
      // which reads no group root: review B3-p2c-1 #2).
      this.#unclaimedWalks.push({
        ...table,
        groups: EMPTY_DIRECTORY,
        groupCount: 0,
        liveRowCount: 0,
        keyIndex: null,
        secondaryIndexes: [],
        statistics: null,
        staged: [entry],
      });
      state.root = { ...table, staged: table.staged.filter((staged) => staged !== entry) };
      this.maintenance.stagingDropped += 1;
    }
    this.#ftsUnclaimed = this.#root.fts.staged !== null && this.#ftsPending === null;
    if (session.logLength() > summary.validEnd) await session.truncateLog(summary.validEnd);
    const { header, nextSlot } = newestLogHeader(headers, root.log.salt);
    const position: LogPosition = {
      salt: root.log.salt,
      chain: summary.chain,
      end: summary.validEnd,
      lastLsn: summary.lastLsn,
      generation: (header?.generation ?? 0) + 1,
      nextSlot,
      acked:
        header === null
          ? { end: 0, chain: root.log.salt >>> 0, lsn: root.log.firstLsn - 1 }
          : { end: header.ackEnd, chain: header.ackChain, lsn: header.ackLsn },
      rootSequence: root.log.rootSequence,
    };
    this.#appender = new LogAppender(
      session,
      position,
      this.durability === "strict",
      (error) => {
        this.#fail(error);
      },
      this.#commitBuffers,
      () => this.#check(),
      () => {
        this.#credits.retireMetadataHeadroom(0);
        // Pending log work has drained: the commit forecasts may now be retirable.
        this.#reclaimable();
      },
      () => this.#holder !== null || this.#claimed,
    );
  }

  /**
   * Indexes whose oversized nonunique key this body's replay met while they were still valid. The
   * writer invalidated each of them in the same commit (transaction.ts `invalidateIndexes`), so
   * replaying that logged invalidation discharges it. One still owed when the body ends means the
   * log lacks it. The final catalog is no proof: the commit may have dropped the index after
   * invalidating it, and a dropped index looks the same whether or not it was invalidated.
   */
  #replayInvalidationsOwed = new Set<number>();
  /**
   * The same debt for a commit the root's catalog covers, whose rows replay under that later
   * catalog: the index may be one a later effect builds (`#replayCoveredBuild`), when no row had
   * the key any more. That build discharges it and owes what it meets itself; what is still owed
   * for an index that exists once the log ends is corruption.
   */
  readonly #coveredKeysOwed = new Set<number>();
  async #replay(replayer: Replayer, lsn: number, body: CommitFrameBody): Promise<void> {
    this.#replayInvalidationsOwed.clear();
    const effects: Effect[] = body.effects.map((effect) => replayEffect(effect));
    if (body.request !== null) effects.push({ kind: "request" });
    const decisions = replayer.next(lsn, effects);
    // Validate the entire atomic catalog chain before applying any row/sequence/catalog effect.
    let predecessor = this.#catalog.version;
    let firstCatalog = true;
    /** Each table this body truncates: the position of its last replayed truncate. */
    const truncated = new Map<number, number>();
    for (let i = 0; i < body.effects.length; i++) {
      const effect = need(body.effects[i]);
      if (
        decisions[i] &&
        (effect.kind === "catalog" ||
          effect.kind === "createTable" ||
          effect.kind === "dropTable" ||
          effect.kind === "alterTable")
      ) {
        const change = need(decodeCatalogEffect(effect));
        if (
          change.expectedVersion !== predecessor ||
          (firstCatalog && change.version <= predecessor)
        )
          throw new LogCorruptionError("A logged catalog change has the wrong predecessor");
        predecessor = change.version;
        firstCatalog = false;
        if (change.op === "truncateTable") truncated.set(change.tableId, i);
      }
    }
    let ftsClaimed = false;
    for (let i = 0; i < body.effects.length; i++) {
      const effect = need(body.effects[i]);
      if (effect.kind !== "fts" || decisions[i] !== true) continue;
      if (ftsClaimed) throw new LogCorruptionError("Duplicate FTS claim in one commit");
      ftsClaimed = true;
      const ref = this.#root.fts.staged;
      if (ref === null || this.#root.sequence < effect.rootSequence)
        throw new LogCorruptionError("FTS claim lacks protected staging");
      const held = await this.#metadataRetry(
        () => readFtsJournal(ref, this.#metadataBudget, this.#space, this.#recoverySignal),
        this.#recoverySignal,
      );
      try {
        const page = held.value;
        if (page.kind !== "prepared" || page.transaction !== effect.transaction)
          throw new LogCorruptionError("FTS claim has wrong staged transaction");
      } finally {
        held.release();
      }
      // Validate the complete protected preparation before exposing any effect of this body (a
      // refused walk is walked again once its metadata is admitted: it keeps nothing).
      await this.#metadataRetry(async () => {
        for await (const event of walkFtsJournal(
          ref,
          false,
          this.#metadataBudget,
          this.#space,
          this.#recoverySignal,
        ))
          void event;
      }, this.#recoverySignal);
      if (this.#ftsMetadataBytes === 0) {
        await this.#metadataRetry(() => this.#chargeMetadata(512), this.#recoverySignal);
        this.#ftsMetadataBytes = 512;
      }
      if (this.#ftsPending !== null) throw new LogCorruptionError("FTS staging claimed twice");
      this.#ftsPending = {
        transaction: effect.transaction,
        ref,
        lsn,
        invalidated: effect.invalidated,
      };
    }
    if (
      body.effects.some(
        (effect, index) => effect.kind === "ftsMutation" && decisions[index] === true,
      )
    ) {
      // Their metadata is admitted as recovery's (it waits, or refuses with 53200): replay runs
      // beside other holders and queued admissions, where a bare charge can be refused.
      const mutations = await this.#metadataRetry(
        () => this.#ensureFtsMutations(),
        this.#recoverySignal,
      );
      const signal = this.#signal;
      const inlineReservation = await this.#metadataRetry(
        () =>
          mutations.prepare(function* () {
            for (let index = 0; index < body.effects.length; index++) {
              if ((index & 1023) === 0) yield null;
              const effect = body.effects[index];
              if (effect?.kind !== "ftsMutation" || decisions[index] !== true) continue;
              for (let prior = 0; prior < index; prior++) {
                if ((prior & 1023) === 0) yield null;
                const old = body.effects[prior];
                if (old?.kind === "ftsMutation" && old.tableId === effect.tableId)
                  throw new LogCorruptionError("Duplicate FTS mutation in one commit");
              }
              yield effect;
            }
          }, signal),
        this.#recoverySignal,
      );
      mutations.commit(inlineReservation, lsn);
      await mutations.release(inlineReservation);
    }
    let published: Set<number> | null = null;
    for (let k = 0; k < body.effects.length; k++) {
      const effect = need(body.effects[k]);
      if (decisions[k] !== true) {
        if (effect.kind === "catalog") await this.#replayCoveredBuild(effect, lsn);
        continue;
      }
      switch (effect.kind) {
        case "createTable":
        case "alterTable":
        case "catalog":
        case "dropTable":
          await this.#replayCatalog(effect, lsn, (tableId) => (truncated.get(tableId) ?? -1) > k);
          break;
        case "sequence":
          this.sequences.restore(effect.sequenceId, effect.reservedThrough, lsn);
          break;
        case "rows":
          await this.#replayRows(effect, lsn);
          break;
        case "publishedRows":
          await this.#replayPublished(effect, lsn);
          (published ??= new Set()).add(effect.tableId);
          break;
      }
    }
    if (this.#replayInvalidationsOwed.size > 0)
      throw new LogCorruptionError("Oversized nonunique key lacks logged invalidation");
    // As at commit: a staged commit's live tail freezes, so its fold can run once replay ends.
    for (const tableId of published ?? []) {
      const state = this.#tables.get(tableId);
      const last = state?.view.memtables[state.view.memtables.length - 1];
      if (state !== undefined && last?.state === "live" && last.rowCount > 0) {
        last.state = "frozen";
        last.measure();
        // A step, so the state pin it publishes is prepaid (as #replayPublished's own view).
        await this.#replayStep(0, () => {
          this.#setView(state, { ...state.view });
        });
      }
    }
    for (const build of this.#builds) {
      const state = build.seq === lsn ? this.#tables.get(build.tableId) : undefined;
      if (state !== undefined)
        await this.#replayStep(0, () => {
          this.#freezeBuildTail(state);
        });
    }
    if (body.request !== null && decisions[body.effects.length] === true)
      this.ledger.record(hexId(body.request.clientId), body.request.sequence, {
        kind: "committed",
        lsn,
        counts: body.request.counts,
        returning: body.request.returning,
        command: body.request.command,
        recordedAtMs: this.#now(),
      });
  }

  /**
   * `truncatedLater`: whether a later effect of this body truncates the table. Such a truncate
   * replaces the storage a build in this body backfilled, and the writer elides the inserts and
   * deletes it discards (transaction.ts body encoding), so the rows replay holds then are not the
   * rows the build saw: replay skips that obsolete backfill, and rows after the truncate get the
   * index's entries as they replay.
   */
  async #replayCatalog(
    effect: BodyEffect,
    lsn: number,
    truncatedLater: (tableId: number) => boolean,
  ): Promise<void> {
    const change = decodeCatalogEffect(effect);
    if (change === null) return;
    // The two facts `#replayInvalidationsOwed` rests on, checked as each change applies. An index
    // id is never reused (catalog.ts counters), so a discharge names one index's lifetime; and an
    // invalid index stays invalid until it is dropped (no writer path rebuilds under the same id),
    // so a later definition cannot undo the invalidation a discharge counted.
    if (change.op === "createIndex" && change.index.id < this.#catalog.counters.nextIndexId)
      throw new LogCorruptionError("A logged index reuses a retired index id");
    if (change.op === "alterTable" || change.op === "createTable") {
      const prior = this.#catalog.table(change.table.id);
      const listed = new Set<number>();
      for (const index of change.table.indexes) {
        const old = prior?.indexes.find((candidate) => candidate.id === index.id);
        // A table definition names its own indexes or fresh ones, each once, never another's or a
        // retired id.
        if (
          listed.has(index.id) ||
          (old === undefined && index.id < this.#catalog.counters.nextIndexId)
        )
          throw new LogCorruptionError("A logged index reuses a retired index id");
        listed.add(index.id);
        // An ALTER builds no index itself: the writer logs each index an ALTER adds (a rebuilt
        // foreign-key support index) as a createIndex before it (`#planAlterTable`), whose
        // replay builds its entries. A fresh id in the ALTER would name an index with none.
        if (old === undefined && change.op === "alterTable")
          throw new LogCorruptionError("A logged ALTER adds an index it did not build");
        if (index.invalid !== true && old?.invalid === true)
          throw new LogCorruptionError("A logged ALTER presents an invalid index as valid");
      }
      // Nor does an ALTER drop one itself: each index it removes is logged as a dropIndex before it
      // (`#planAlterTable`), which replay has applied, so it lists every index the table has now.
      if (
        change.op === "alterTable" &&
        prior?.indexes.some((index) => !listed.has(index.id)) === true
      )
        throw new LogCorruptionError("A logged ALTER leaves out an index it did not drop");
    }
    const catalog = this.#catalog.apply(change, change.version);
    this.#replayColumns?.synchronize(catalog);
    this.#version = Math.max(this.#version, change.version);
    this.#catalog = catalog;
    this.#catalogHistory.push({ lsn, catalog });
    if (change.op === "invalidateIndex") this.#replayInvalidationsOwed.delete(change.indexId);
    // Every state this publishes pins it: a replay step, so the pin is prepaid (#70 round 6:
    // beside a queued admission an unpaid pin failed the open untyped, MetadataPressure).
    if (change.op === "createTable") {
      await this.#replayStep(0, () => {
        this.createTableState(change.table, change.table.id);
      });
      const state = this.#tables.get(change.table.id);
      if (state !== undefined) {
        state.createdLsn = lsn;
        state.flushedThroughLsn = lsn - 1;
      }
    }
    if (change.op === "dropTable")
      await this.#replayStep(0, () => {
        this.#dropTableState(change.tableId);
      });
    // A TRUNCATE publishes the table's next state, which pins: a replay step, as above.
    if (change.op === "truncateTable")
      await this.#replayStep(0, () => {
        this.#replayTruncate(change.tableId, lsn);
      });
    if (change.op === "dropSequence") this.sequences.drop(change.sequenceId);
    if (change.op === "createIndex") {
      const state = this.#tables.get(change.index.tableId);
      // A root whose table checkpoint covers the build has its entries in the runs already.
      if (state !== undefined && state.flushedThroughLsn < lsn) {
        if (!truncatedLater(change.index.tableId))
          await this.#backfill(change.index.tableId, change.index.id, lsn);
        const newlyCreatedEmpty =
          state.createdLsn === lsn && state.root === null && state.view.groups.count === 0;
        if (!newlyCreatedEmpty)
          await this.#metadataRetry(
            () => this.#rememberIndex(change.index.tableId, change.index.id, lsn),
            this.#recoverySignal,
          );
      }
    }
    if (change.op === "dropIndex")
      await this.#replayStep(0, () => {
        this.#dropIndexBuild(change.indexId, lsn);
      });
  }

  /**
   * A createIndex the root's catalog already has, on a table whose checkpoint is below it: a table
   * made (or truncated) by the commit that indexes it starts at that commit's LSN less one, and
   * holds no root back. All its rows replay, but under a catalog that has the index before its
   * build. A row deleted before the build put an entry then, and its logged DELETE names no
   * tombstone for an index that did not exist: the index would return the row (or a unique one
   * refuse its key). So the index is built here, where the commit built it, from the rows there
   * are now, and what replay put in it until now goes.
   */
  async #replayCoveredBuild(effect: BodyEffect, lsn: number): Promise<void> {
    const change = decodeCatalogEffect(effect);
    if (change?.op !== "createIndex") return;
    const { id, tableId } = change.index;
    const state = this.#tables.get(tableId);
    if (
      state === undefined ||
      state.flushedThroughLsn >= lsn ||
      this.#catalog.table(tableId)?.indexes.some((index) => index.id === id) !== true ||
      (state.view.runs.get(id)?.length ?? 0) > 0
    )
      return;
    for (const memtable of state.view.memtables) memtable.removeDelta(id);
    this.#coveredKeysOwed.delete(id);
    await this.#backfill(tableId, id, lsn);
    this.maintenance.coveredBuilds += 1;
  }

  /**
   * Replay of TRUNCATE at `lsn`: the table's rows so far are replaced by an empty state, unless
   * its root entry is that storage or a later one (`TableRoot.truncatedThroughLsn` ≥ `lsn`). The
   * checkpoint cannot decide it: the new storage's is `lsn` − 1 until it flushes (#88 r2 review
   * P1: replay truncated a root's staged rows again, and their commit found no staging). The
   * replaced root's extents are retired by the next root, which carries the empty table.
   */
  #replayTruncate(tableId: number, lsn: number): void {
    const replaced = this.#tables.get(tableId);
    if (replaced === undefined || (replaced.truncatedLsn ?? 0) >= lsn) return;
    this.truncateTableState(tableId, PENDING_BASE);
    const state = need(this.#tables.get(tableId));
    state.pendingTruncate = null;
    state.truncatedLsn = lsn;
    state.createdLsn = lsn;
    state.flushedThroughLsn = lsn - 1;
    const { replaced: _replaced, ...view } = state.view;
    void _replaced;
    this.#setView(state, view);
    this.#summaries.delete(tableId);
    replaced.successor = null;
    // The next root carries this generation and retires the loaded root's entry for the replaced
    // one (`#rootGenerations` still names it).
    this.#releaseTableState(replaced);
  }

  /**
   * Replay of createIndex: entries for every live row, with the creating commit's seq. They fill
   * the live memtable's delta; an index past a build's memory bound goes to sorted runs, as when
   * it was created (write/index-build.ts).
   */
  async #backfill(tableId: number, indexId: number, seq: number): Promise<void> {
    // The index's key delta, and its memtable when one opens; publishing it pins the state. A
    // step charged both (#70 round 7: charged 0, beside a queued admission the new memtable's
    // key delta was refused untyped, MemtableMemoryError).
    const { memtable } = await this.#replayStep(this.#indexDeltaBytes(tableId, indexId), () =>
      this.addIndexDelta(tableId, indexId),
    );
    const def = this.#catalog.table(tableId);
    const index = def?.indexes.find((candidate) => candidate.id === indexId);
    if (def === undefined || index === undefined) return;
    // The lookup batch its chunks' keys are found in (`#holdLookup`), before the snapshot.
    {
      const hold = this.#holdLookup(def);
      if (hold !== undefined) await hold;
    }
    const fill = this.indexFill(tableId, indexId, seq);
    try {
      await this.#backfillRows(tableId, def, index, memtable, fill, seq);
      if (fill.build === null || this.#catalog.index(indexId)?.invalid === true) return;
      await this.#spillReplayed(memtable, indexId, fill);
      const build = fill.build;
      await this.#replayStep(0, () => {
        this.installBuild(build);
      });
      fill.installed();
    } finally {
      await fill.close();
    }
  }

  /** Writes the entries `memtable` holds of a replayed build as a piece, and frees their delta. */
  async #spillReplayed(memtable: Memtable, indexId: number, fill: IndexFill): Promise<void> {
    const delta = memtable.deltas.get(indexId);
    if (delta === undefined || delta.entryCount === 0) return;
    await fill.write(delta);
    memtable.removeDelta(indexId);
    await this.#replayStep(KEY_DELTA_INITIAL_BYTES + memtable.deltaObjects, () => {
      memtable.addDelta(indexId);
    });
  }

  async #backfillRows(
    tableId: number,
    def: TableDef,
    index: IndexDef,
    memtable: Memtable,
    fill: IndexFill,
    seq: number,
  ): Promise<void> {
    const snapshot = this.#internalSnapshot();
    let wrappers = 0;
    try {
      const table = snapshot.internalTable(tableId);
      // The snapshot's segment list, built on first use, one wrapper a segment: charged before it
      // is built, for the build's life (#70 round 8 review: per-group objects, uncharged).
      const listBytes =
        (table.tableView.groups.count + table.tableView.memtables.length) * SEGMENT_WRAPPER_BYTES;
      {
        const hold = this.#replayHold(listBytes);
        if (hold !== undefined) await hold;
      }
      wrappers = listBytes;
      const step: StepTable = {
        def,
        invalid: (indexId) => this.#catalog.index(indexId)?.invalid === true,
        live: () => memtable,
        memtableRows: this.#memtableRows,
        replay: true,
        backfill: true,
        lookup: () => this.#lookup,
        key: (vectors, columnId) =>
          need(vectors[def.columns.findIndex((column) => column.id === columnId)]),
      };
      // One segment at a time, one chunk of its live row ids at a time: a chunk never crosses a
      // segment, so each read is one group's pages (#70 round 7), and the ids held are one
      // chunk's, not the table's (#70 round 8: every live row id was collected before the first
      // step, uncharged, 80 MiB at 10 M rows).
      for (const segment of table.segments) {
        // Read as replay reads (#70 round 7: read outside any step, beside a queued admission a
        // group's deletion bitmap was refused untyped, ReadDeniedError).
        const deletions = await this.#replayRead("deletions", (budget) =>
          segment.deletions(budget),
        );
        let ids: number[] = [];
        for (let position = 0; position < segment.rowCount; position++) {
          if (deletions?.isDeleted(position)) continue;
          ids.push(table.rowId(segment.index * 65_536 + position));
          if (ids.length === MEMORY_CHUNK_ROWS) {
            await this.#backfillChunk(table, def, index, memtable, step, ids, fill, seq);
            ids = [];
          }
        }
        if (ids.length > 0)
          await this.#backfillChunk(table, def, index, memtable, step, ids, fill, seq);
        // Done with this group: its root and decoded entry go now, not at the snapshot's release,
        // so the build keeps one group's metadata, not every group's (#70 round 8 review: about
        // 2.9 KB a group, unbounded in the group count).
        if (segment.kind === "group" && "dropRoot" in segment)
          (segment as { dropRoot(): void }).dropRoot();
      }
    } finally {
      snapshot.releaseInternal();
      this.#grant.free(wrappers);
    }
  }

  /** One chunk of a backfill (`#backfill`): its rows read, then their entries stored. */
  async #backfillChunk(
    table: TableSnapshotImpl,
    def: TableDef,
    index: IndexDef,
    memtable: Memtable,
    step: StepTable,
    ids: readonly number[],
    fill: IndexFill,
    seq: number,
  ): Promise<void> {
    await this.#replayRead("root", (budget) => readRowRoots(table, ids, budget));
    // Only the index's key columns (#70 round 8: every column's pages and values were read).
    const keyColumns = new Set(index.columnIds);
    const read = await this.#replayRead("rows", (budget) =>
      readIndexedRows(table, ids, budget, keyColumns),
    );
    try {
      await this.#backfillEntries(def, index, memtable, step, read.vectors, ids, fill, seq);
    } finally {
      // The chunk's key vectors, charged by the read, are garbage once its entries are stored.
      this.#grant.free(read.charged);
    }
  }

  /** The entries of one backfill chunk (`#backfillChunk`), from the key vectors just read. */
  async #backfillEntries(
    def: TableDef,
    index: IndexDef,
    memtable: Memtable,
    step: StepTable,
    vectors: readonly Vector[],
    ids: readonly number[],
    fill: IndexFill,
    seq: number,
  ): Promise<void> {
    // The chunk's entries, from the values just read: the index's delta growth, the key batch
    // that encodes them and their leaves. A key an earlier chunk stored adds an entry, not a key
    // (INDEX_BACKFILL_EXISTING_KEY_RECHARGE: a chunk repeating one stored key was charged a key
    // arena's doubling).
    for (let from = 0; from < ids.length;) {
      let plan = { rows: null, from, count: ids.length - from };
      while (keyBytes(step, vectors, plan, index.columnIds) > fill.stepBytes && plan.count > 1)
        plan = { rows: null, from, count: plan.count >>> 1 };
      let delta = memtable.deltas.get(index.id);
      let added = deltaKeys(step, vectors, plan, index.columnIds, delta);
      const grown = delta?.appendBytes(added.keys, added.entries, added.keyBytes) ?? 0;
      if (delta !== undefined && delta.entryCount > 0 && delta.bytes + grown > fill.bound) {
        // The keys pricing found are in the delta that goes.
        this.#lookup?.forget();
        await this.#spillReplayed(memtable, index.id, fill);
        delta = memtable.deltas.get(index.id);
        added = deltaKeys(step, vectors, plan, index.columnIds, delta);
      }
      const bytes =
        (delta?.appendBytes(added.keys, added.entries, added.keyBytes) ?? 0) +
        replayEntryBytes({ ...step, def: { ...def, indexes: [index] } }, vectors, plan);
      const to = from + plan.count;
      await this.#replayStep(bytes, () => {
        this.#putEntries(def, [index], memtable, vectors, from, to, ids, 0, seq);
      });
      from = to;
      // The open stays responsive, and its host sees it move on (`reportProgress`).
      if (taskClock.due()) await yieldTask();
    }
  }

  /** What `addIndexDelta` makes: the index's empty key delta, or a whole empty memtable when the
   * live one cannot take a row (it decides as `liveMemtable` does, for one row). */
  #indexDeltaBytes(tableId: number, indexId: number): number {
    const def = this.#catalog.table(tableId);
    if (def === undefined) return 0;
    const live = this.#tables.get(tableId)?.view.memtables.at(-1);
    if (live !== undefined && memtableTakes(live, def.schemaVersion, 1))
      return live.deltas.has(indexId) ? 0 : KEY_DELTA_INITIAL_BYTES + live.deltaObjects;
    // A memtable recovery opens charges its key deltas' objects too (`liveMemtable`).
    return emptyMemtableBytes({ def, memtableRows: this.#memtableRows, replay: this.#recovering });
  }

  /**
   * A read recovery makes from stored rows (a group's deletions, a staged commit's directory, an
   * index backfill's rows), charged to the write path's row account. Each attempt is a replay
   * step (`#replayStep`) admitted `bytes`, and reads through a budget capped at them
   * (`ReplayReadBudget`): it allocates no more than it was admitted, so a denied attempt needed
   * more than `bytes` (`floor`), whatever else the account held (#70 round 7: attempts drew on all
   * of the account's free credit, so the floor was the size of one refused request while every
   * attempt was a full read, and after 16 attempts the refusal escaped untyped). A read keeps
   * nothing once it settles, so a retry repeats it whole; callers keep a read to one segment so
   * that what it needs does not depend on how its parts interleave.
   *
   * A retry is admitted the floor plus the first request the attempt was refused, at least twice
   * the floor, starting from what the last read of its kind held at most (a replay's reads of one
   * kind are about one group each). When that does not fit, the most that fits is tried while it is above the
   * floor; otherwise the open is refused (53200) naming the floor plus one byte. Every retry is
   * admitted more than the one before, so the loop ends at the cap.
   */
  async #replayRead<T>(
    kind: ReplayReadKind,
    read: (budget: ByteBudget) => MaybePromise<T>,
  ): Promise<T> {
    let bytes = this.#replayReadEstimates.get(kind) ?? 0,
      floor = -1,
      capped = false,
      retries: ReplayRetry | null = null;
    for (;;) {
      const budget: ReplayReadBudget = new ReplayReadBudget(this.#grant, bytes, retries);
      try {
        const value = await this.#replayStep(bytes, () => read(budget));
        this.#replayReadEstimates.set(kind, budget.peak);
        return value;
      } catch (error) {
        if (error instanceof ReplayMemoryError) {
          // Its own admission was refused: `error.bytes` is what the step needed held at once,
          // of which `bytes` was this attempt's.
          const fits = bytes - (error.bytes - error.capacity);
          if (fits <= floor)
            throw new ReplayMemoryError(error.bytes - (bytes - floor) + 1, error.capacity);
          bytes = Math.max(0, fits);
          capped = true;
          retries = { attempt: budget, after: "admission" };
          continue;
        }
        // The read path's budget refusals: the extent read's (ReadDeniedError), the chunk
        // reader's directory charge (PageBudgetError), a staged group index's parse charge
        // (ParseBudgetError). Only this attempt's budget refuses within an admitted step.
        if (
          !(
            error instanceof ReadDeniedError ||
            error instanceof PageBudgetError ||
            error instanceof ParseBudgetError
          ) ||
          !budget.refusedRequest(error.bytes)
        )
          throw error;
        // The request that failed this attempt (#70 round 8: the first refusal, which the reader
        // may have tolerated, an optional view it decoded without).
        budget.fatal = Math.max(1, error.bytes);
        floor = bytes;
        const asked = bytes + budget.fatal;
        bytes = capped ? asked : Math.max(2 * bytes, asked);
        retries = { attempt: budget, after: "denied" };
      }
    }
  }

  /** The most the last replay read of each kind held: the next starts there (`#replayRead`). */
  readonly #replayReadEstimates = new Map<ReplayReadKind, number>();

  /**
   * The key batch replay's exact charge looks a step's keys up in (`StepTable.lookup`), and the
   * bytes admitted for it (`#holdLookup`): held for the rest of the replay, so pricing a step never
   * borrows credit the row account could give back between steps (#124 review P2-1: with that
   * credit reclaimed the lookup was refused, every key priced new, and a store that reopens
   * without the reclaim was refused at 19 MiB).
   */
  #lookup: KeyLookup | undefined = undefined;
  readonly #lookupBytes = new LookupBytes();

  /** Holds a lookup batch as wide as the longest key `def`'s indexes accept (`lookupWidth`),
   * admitted as a replay hold; a wider table later grows it. */
  #holdLookup(def: TableDef): MaybePromise<void> {
    const width = lookupWidth(def);
    if (width === 0 || (this.#lookup?.width ?? 0) >= width) return;
    const bytes = lookupBatchBytes(width) - this.#lookupBytes.size;
    const build = () => {
      this.#lookup?.close();
      this.#lookupBytes.size += bytes;
      this.#lookup = new KeyLookup(this.#lookupBytes, width);
    };
    const hold = this.#replayHold(bytes);
    if (hold === undefined) build();
    else return hold.then(build);
  }

  /** Gives the lookup batch's bytes back once replay ends. */
  #releaseLookup(): void {
    this.#lookup?.close();
    this.#lookup = undefined;
    this.#grant.free(this.#lookupBytes.size);
    this.#lookupBytes.size = 0;
  }

  /**
   * Charges `bytes` the replay keeps beyond any one step (a commit's body, its decoded columns):
   * admitted as a replay step and allocated in the row account; the caller frees them.
   */
  #replayHold(bytes: number): MaybePromise<void> {
    // Within the credit the row account already holds, the hold is that credit's: allocated at once,
    // with no admission (it publishes no state, so it needs no pin). A step per copy cost replay
    // about a fifth of its time (#70 round 8 review: 22-28% slower opens). Only a hold that would
    // grow the account is a step, admitted as every growth is.
    const grant = this.#grant;
    if (grant.held - grant.allocated - grant.loaned >= bytes) {
      REPLAY_ACTIVITY.holding++;
      try {
        if (grant.allocate(bytes)) return;
      } finally {
        REPLAY_ACTIVITY.holding--;
      }
    }
    return this.#replayStep(bytes, () => {
      if (!this.#grant.allocate(bytes))
        throw new TypeError("A replay step's admitted bytes could not be allocated");
    });
  }

  /**
   * Runs one replay step that stores up to `bytes` more in the write path's row account (rows,
   * tombstones, index entries, the reads that rebuild them). Replay cannot flush what it replays,
   * so it admits the step first: from the row account's headroom or the owner's idle forecasts at
   * once, else by waiting for another holder as the writer's own growth (cancellable through the
   * open's signal). When the step could never fit beside what the write path holds, the open is
   * refused (53200, `ReplayMemoryError`); the log is untouched and a larger cap opens it.
   *
   * The admitted bytes stay kept from reclaim until the step ends (`holdRowsWhileWaiting`, as
   * `#waitForRows` keeps a waiting write's): a queued admission's reclaim could otherwise return
   * them as soon as they are granted, and the growth would ask again forever. The state pin a step
   * may publish (a new memtable) is prepaid as metadata headroom before it runs.
   */
  /**
   * `#replayStep` charged `bound` when the row account can hold it at once, else `exact()`: a
   * step that fits charges its cheap upper bound (`StepTable.bound`), and one that must wait, or
   * is refused, charges and names what it stores (#70 round 9: computing the exact charge of
   * every step was about a fifth of a replay's time).
   */
  #replayStepBounded<T>(
    bound: number,
    exact: () => number,
    work: () => MaybePromise<T>,
  ): MaybePromise<T> {
    const grant = this.#grant;
    const free = grant.held - grant.allocated - grant.loaned;
    const fits = free >= bound || grant.tryGrow(bound - free);
    // Test observation: the allocation oracle reads these as the step begins (synchronously),
    // with the exact charge a refusal would name (computed only when it observes).
    REPLAY_ACTIVITY.bounded = fits;
    REPLAY_ACTIVITY.considered = true;
    if (!fits) REPLAY_ACTIVITY.fallbacks++;
    try {
      if (fits && (REPLAY_ACTIVITY.observing || VERIFY_CACHED_BYTES)) {
        const charge = exact();
        REPLAY_ACTIVITY.exact = charge;
        if (VERIFY_CACHED_BYTES) {
          REPLAY_ACTIVITY.boundChecks++;
          if (bound < charge || bound > CHEAP_BOUND_FACTOR * charge + CHEAP_BOUND_BYTES)
            throw new ReplayBoundError(bound, charge);
        }
      }
      // The fast path: the bound fits the row account's free credit and the state pin is still
      // prepaid, so the step cannot wait. It holds its bytes as any step does and runs at once,
      // with no headroom check, pin preparation or extra turn (#70 round 11: a wide-row replay's
      // per-step admission was about 6 µs a commit).
      // Run synchronously, no reclaim can come between the admission and the work's end, so a
      // step that returns at once holds no floor and makes no promise (#70 round 12 review, P2:
      // the floor and the wrapper cost a wide-row replay 6.4% CPU). One that goes on
      // asynchronously keeps its bound from then (at least what the floor before it kept).
      if (fits && this.#replayPinKept && free >= bound) {
        this.#recoverySignal?.throwIfAborted();
        // Observed (the allocation oracle, testing/replay-allocations.ts), it holds its bound as a
        // step that waits does, so the oracle sees what admitted its allocations; for synchronous
        // work the two are the same, as no reclaim can come between.
        const observed = REPLAY_ACTIVITY.observing
          ? this.#credits.holdRowsWhileWaiting(bound)
          : null;
        let result: MaybePromise<T>;
        try {
          result = work();
        } catch (error) {
          observed?.();
          throw error;
        }
        if (!(result instanceof Promise)) {
          observed?.();
          return result;
        }
        return result.finally(observed ?? this.#credits.holdRowsWhileWaiting(bound));
      }
      return this.#replayStep(fits ? bound : exact(), work);
    } finally {
      REPLAY_ACTIVITY.bounded = false;
      REPLAY_ACTIVITY.considered = false;
    }
  }

  /** Whether a replay step's state pin is still prepaid (`#replayStep`). */
  #replayPinKept = false;

  async #replayStep<T>(bytes: number, work: () => MaybePromise<T>): Promise<T> {
    const signal = this.#recoverySignal;
    signal?.throwIfAborted();
    const keep = this.#credits.holdRowsWhileWaiting(bytes);
    try {
      try {
        if (!this.#headroom(bytes)) {
          // A step that waits first gives back the pin the step before it kept prepaid, so it
          // waits holding only what a single step holds.
          if (this.#replayPinKept) {
            this.#replayPinKept = false;
            this.#credits.retireMetadataHeadroom(0);
          }
          await this.#credits.growTo(
            this.#grant,
            this.#grant.allocated + this.#grant.loaned + bytes,
            signal,
          );
        }
        const pin = this.#credits.prepareMetadata(REPLAY_PIN_BYTES, signal);
        if (pin instanceof Promise) await pin;
        this.#replayPinKept = true;
      } catch (error) {
        if (error instanceof MemoryAdmissionError && !(error instanceof ReplayMemoryError))
          throw new ReplayMemoryError(error.bytes, error.capacity);
        throw error;
      }
      return await work();
    } finally {
      // The pin stays prepaid for the next step (the open retires it when replay ends):
      // returning and regrowing it every step cost a wide-row replay about 6% (#70 round 9).
      keep();
    }
  }

  async #replayRows(effect: Extract<BodyEffect, { kind: "rows" }>, lsn: number): Promise<void> {
    const def = this.#catalog.table(effect.tableId);
    const state = this.#tables.get(effect.tableId);
    if (def === undefined || state === undefined)
      throw new LogCorruptionError(`Rows for table ${String(effect.tableId)}, which replay lacks`);
    const inserts = effect.inserts;
    if (inserts !== null) {
      const pending = this.#metadataRetry(
        () => need(this.#replayColumns).get(def, effect.schemaVersion, inserts.columnIds),
        this.#recoverySignal,
      );
      const mapping = pending instanceof Promise ? await pending : pending;
      const physicalDef = mapping.definition;
      // Decoding copies each column's values (vector/column-codec.ts): at most its blob, a word
      // per row of representation change, and its objects. A replay step charges that first; it
      // is freed once the rows are stored (#70 round 8: uncharged before). A varlen column's
      // values are not copied but viewed in its logged blob, which stays charged as the body's
      // (`held`) while any view of it lives: its values add nothing here.
      const held = this.#replayHeld;
      const shared = new Set<number>();
      let decodedBytes = 0;
      for (let c = 0; c < physicalDef.columns.length; c++) {
        const position = need(mapping.sourcePositions[c]);
        const share = held !== null && layoutOf(need(physicalDef.columns[c]).type) === "varlen";
        if (share) shared.add(position);
        decodedBytes +=
          (share ? 0 : need(inserts.columns[position]).length) +
          8 * inserts.rowCount +
          4 * OBJECT_OVERHEAD_BYTES;
      }
      {
        const hold = this.#replayHold(decodedBytes);
        if (hold !== undefined) await hold;
      }
      // The viewed blobs' bytes, kept charged until the decoded vectors that view them go.
      let viewed = 0;
      try {
        // A varlen column's values are a view of its logged blob, not a copy (a wide-row replay
        // copied every value twice): the memtable copies them into its arenas and keeps no view
        // (`ColumnChunk.append`).
        const columns = physicalDef.columns.map((column, c) => {
          const position = need(mapping.sourcePositions[c]);
          const vector = decodeColumn(
            need(inserts.columns[position]),
            column.type,
            shared.has(position),
          );
          if (vector.length !== inserts.rowCount)
            throw new LogCorruptionError("A logged insert column has the wrong row count");
          return vector;
        });
        // Decoded: the logged columns' copies (decodeBody's) are no longer read, so they and their
        // charge go before the rows are stored (#70 round 8: a 9 MiB value held its logged copy,
        // its decoded vector and its arena at once). A blob a decoded vector views stays live, and
        // so stays charged, until that vector goes (below).
        if (held !== null) {
          const logged = inserts.columns as Uint8Array[];
          let dropped = 0;
          for (let k = 0; k < logged.length; k++) {
            if (shared.has(k)) viewed += need(logged[k]).length;
            else dropped += need(logged[k]).length;
            logged[k] = NO_BYTES;
          }
          dropped = Math.min(dropped, held.bytes);
          held.bytes -= dropped;
          this.#grant.free(dropped);
        }
        if (def.indexes.length > 0) {
          const hold = this.#holdLookup(def);
          if (hold !== undefined) await hold;
        }
        // Indexes use the current catalog's operands, without materializing an added
        // missing value per row. Physical memtable storage remains the old ID subset.
        const indexed =
          def.indexes.length === 0
            ? []
            : def.columns.map((column, c) => {
                const position = need(mapping.indexPositions[c]);
                return position < 0
                  ? missingVector(column, inserts.rowCount)
                  : need(columns[position]);
              });
        const { step, fresh, boundStep, boundFresh, coarse } = this.#replayStepTables(
          mapping,
          def,
          state,
          indexed,
        );
        let done = 0;
        while (done < inserts.rowCount) {
          const count = Math.min(MEMORY_CHUNK_ROWS, inserts.rowCount - done);
          REPLAY_ACTIVITY.step?.();
          // A step past a gap in row ids (a rolled-back staging's) opens a new memtable there
          // (`#liveAt`) instead of growing the live one: admit whichever it may do.
          const live = state.view.memtables.at(-1);
          const continues =
            live?.state === "live" && live.firstRowId + live.rowCount === inserts.firstRowId + done;
          // The coarse fast path (#70 round 16): a step into the live memtable's last chunks whose
          // coarse bound (`coarseLiveBound`: no scan of its input rows, no allocation) fits the row
          // account's free credit, with the state pin still prepaid, runs at once. The precise
          // bound is at most the coarse one, so the precise path would run it at once too, from
          // the same free credit and with no growth or wait, whatever waits in the governor
          // (`#replayStepBounded`'s fast path asks no queue): admission order and waits are the
          // precise engine's. It allocates exactly what that path does; only the bound differs.
          // It must not yield while it runs on the coarse amount: no other work may see it. It
          // cannot today: `#replayInsertStep` returns its count synchronously (its type), as do
          // `liveMemtable`, `#liveAt` and `#putEntries`. A step that may yield takes the precise
          // path instead.
          // The `#replayPinKept` test is a guard, not a reachable branch today: a step the coarse
          // bound prices lands in live chunks that hold rows, which only an earlier replayed step
          // stored, and every step leaves the pin prepaid (`#replayStep` gives it back only while
          // its own step waits, and prepares it again before that step's work). Removing the test
          // changes no generated schedule (#70 round 16 review); it stays so that a later path
          // that ends the pin cannot run a step on a pin it does not hold.
          if (continues && this.#replayPinKept && !REPLAY_ACTIVITY.precise) {
            const grant = this.#grant;
            const bound = coarseLiveBound(coarse, live, columns, indexed, done, count);
            if (bound <= grant.held - grant.allocated - grant.loaned) {
              this.#recoverySignal?.throwIfAborted();
              REPLAY_ACTIVITY.coarse++;
              let observed: (() => void) | null = null;
              if (REPLAY_ACTIVITY.observing || VERIFY_CACHED_BYTES) {
                const plan = { rows: null, from: done, count };
                const precise = liveStepBound(boundStep, columns, plan);
                const exact =
                  stepCharge(step, columns, plan) + replayEntryBytes(step, columns, plan);
                if (VERIFY_CACHED_BYTES) {
                  REPLAY_ACTIVITY.boundChecks++;
                  if (precise === null || bound < precise || precise < exact)
                    throw new ReplayBoundError(bound, exact, precise);
                }
                REPLAY_ACTIVITY.bounded = true;
                REPLAY_ACTIVITY.considered = true;
                REPLAY_ACTIVITY.exact = exact;
                // The allocation oracle sees what the precise engine admits the step for (its live
                // bound, or its exact charge where keys make them differ): the coarse amount is
                // never held or charged, only compared with the free credit.
                if (REPLAY_ACTIVITY.observing)
                  observed = this.#credits.holdRowsWhileWaiting(
                    precise === null ||
                      this.#keyedStep(precise, boundStep, columns, plan, live, continues)
                      ? exact
                      : precise,
                  );
              }
              REPLAY_ACTIVITY.coarseHeld = true;
              try {
                done += this.#replayInsertStep(
                  state,
                  effect,
                  physicalDef,
                  def,
                  columns,
                  indexed,
                  done,
                  count,
                  lsn,
                );
              } finally {
                REPLAY_ACTIVITY.coarseHeld = false;
                REPLAY_ACTIVITY.bounded = false;
                REPLAY_ACTIVITY.considered = false;
                observed?.();
              }
              continue;
            }
          }
          const plan = { rows: null, from: done, count };
          const charge = (table: StepTable, opening: StepTable) =>
            Math.max(
              stepCharge(table, columns, plan),
              continues ? 0 : stepCharge(opening, columns, plan),
            ) + replayEntryBytes(table, columns, plan);
          // Past `CHEAP_BOUND_BYTES`, the exact charge is the bound when keys can make them differ:
          // the bound counts every row a new key at twice its varlen bytes, and so may resize a
          // key delta (doubling what it holds) where the exact keys do not (#70 round 12: 2,048
          // rows beside a 16,384-key backfilled delta were bound at 6.5 MB for 2.3 MB). Key bytes
          // and bound delta growth within a quarter of it cannot; wide values with small keys keep
          // the cheap bound (a key-only test made every wide row's step compute both, +8% replay
          // time).
          // A step into the live memtable's last chunk is priced in one pass (`liveStepBound`);
          // test builds check it is the same number as the general charge.
          const fused = continues ? liveStepBound(boundStep, columns, plan) : null;
          if (VERIFY_CACHED_BYTES && fused !== null && fused !== charge(boundStep, boundFresh))
            throw new Error(
              `A replay step's live bound (${String(fused)} B) differs from its charge (${String(charge(boundStep, boundFresh))} B)`,
            );
          const cheap = fused ?? charge(boundStep, boundFresh);
          const keyed = this.#keyedStep(cheap, boundStep, columns, plan, live, continues);
          // Awaited only when it waits: a step that fits runs at once (#70: an await a step was a
          // turn a commit).
          const stepped = this.#replayStepBounded(
            keyed ? charge(step, fresh) : cheap,
            () => charge(step, fresh),
            () =>
              this.#replayInsertStep(
                state,
                effect,
                physicalDef,
                def,
                columns,
                indexed,
                done,
                count,
                lsn,
              ),
          );
          done += stepped instanceof Promise ? await stepped : stepped;
        }
      } finally {
        // The cached step tables (`#replayStepTables`) give the commit's key vectors back with
        // its charge: kept, they held its decoded columns, a large value too, past the charge.
        if (mapping.steps !== null) mapping.steps.keys.indexed = NO_VECTORS;
        this.#grant.free(decodedBytes);
        // The decoded vectors go with this block, and with them the blobs they viewed.
        if (held !== null && viewed > 0) {
          viewed = Math.min(viewed, held.bytes);
          held.bytes -= viewed;
          this.#grant.free(viewed);
        }
      }
    }
    const deletes = effect.deletes;
    if (deletes !== null) await this.#replayDeletes(def, state, effect, lsn, deletes);
  }

  async #replayDeletes(
    def: TableDef,
    state: TableState,
    effect: Extract<BodyEffect, { kind: "rows" }>,
    lsn: number,
    deletes: NonNullable<Extract<BodyEffect, { kind: "rows" }>["deletes"]>,
  ): Promise<void> {
    {
      const ids = deletes.indexIds ?? def.indexes.map((index) => index.id);
      const step: StepTable = {
        def,
        invalid: (indexId) => this.#catalog.index(indexId)?.invalid === true,
        live: () => state.view.memtables.at(-1),
        memtableRows: this.#memtableRows,
        replay: true,
        key: () => {
          throw new Error("Tombstones carry their keys");
        },
      };
      // Each key of rows `from` … `to - 1`: walked in a decoded body's section, no array per key
      // (#70 round 10 review), else read from the lists a live write logged.
      const visit = (
        from: number,
        to: number,
        key: (row: number, index: number, bytes: Uint8Array, start: number, length: number) => void,
      ): void => {
        const section = deletes.section;
        if (section !== undefined) {
          section.visit(from, to, key);
          return;
        }
        const lists = deletes.keys;
        for (let k = from; k < to; k++) {
          const keys = lists[k] ?? [];
          for (let i = 0; i < keys.length; i++) {
            const bytes = need(keys[i]);
            key(k, i, bytes, 0, bytes.length);
          }
        }
      };
      // Per index: the chunk's entries and their key bytes (the bound's one pass).
      const entries = new Float64Array(ids.length);
      const keyBytes = new Float64Array(ids.length);
      for (let from = 0; from < deletes.rowIds.length; from += MEMORY_CHUNK_ROWS) {
        const to = Math.min(deletes.rowIds.length, from + MEMORY_CHUNK_ROWS);
        // Tombstones go to the newest memtable (one opens when none is live): admit each
        // index's delta growth for this chunk's keys, and the memtable when it opens.
        // Freeze a delta-heavy live memtable before a single KeyDelta crosses 32,768 entries so
        // bulk delete replay does not trigger a multi-MiB 262k->524k slot resize spike.
        let live = state.view.memtables.at(-1);
        let usable = live?.state === "live" && live.schemaVersion === def.schemaVersion;
        if (usable && live !== undefined) {
          let maxDelta = 0;
          for (const delta of live.deltas.values())
            if (delta.entryCount > maxDelta) maxDelta = delta.entryCount;
          if (maxDelta > 0 && maxDelta + (to - from) > 32_768) {
            live.state = "frozen";
            live.measure();
            await this.#replayStep(0, () => {
              this.#setView(state, { ...state.view });
            });
            live = undefined;
            usable = false;
          }
        }
        // `bound`: every tombstone a new key (`StepTable.bound`, admitted when it fits at once);
        // else each key counted once (#70 round 6), the charge a wait or a refusal names.
        // The chunk's deletion marks, charged as their tables grow (`MarkTable`): a memtable's own
        // and each durable group's (#70 round 11 review, P1: with no index, nothing else in the
        // charge grew with the deletes; round 12 review, P1: a memtable's marks were uncharged,
        // and many group maps past a growth point held more than 32 B a mark).
        const activeLive = usable ? live : undefined;
        const marks = this.#markQuote(state, deletes.rowIds, from, to, lsn);
        const charge = (bound: boolean): number => {
          let bytes = (activeLive !== undefined ? 0 : emptyMemtableBytes(step)) + marks;
          if (bound) {
            // One plain pass over the chunk's keys for every index: no hash, no map (#70 round 9:
            // the per-index closure and map cost about 1% of a replay of updates).
            entries.fill(0);
            keyBytes.fill(0);
            visit(from, to, (_row, i, _bytes, _start, length) => {
              if (length === 0 || i >= ids.length) return;
              entries[i] = (entries[i] ?? 0) + 1;
              keyBytes[i] = (keyBytes[i] ?? 0) + length;
            });
            for (let i = 0; i < ids.length; i++) {
              const delta = activeLive?.deltas.get(need(ids[i]));
              const count = entries[i] ?? 0;
              bytes += tombstoneBytes(delta, count, keyBytes[i] ?? 0, count);
            }
            return bytes;
          }
          ids.forEach((indexId, i) => {
            // Each tombstone is an entry; its key is new only when no earlier one in this chunk
            // and no entry the live delta holds has it (KeyDelta.add shares a key).
            const delta = activeLive?.deltas.get(indexId);
            const seen = new Map<number, Uint8Array[]>();
            let entries = 0,
              keys = 0,
              keyBytes = 0;
            visit(from, to, (_row, index, bytes, start, length) => {
              if (index !== i || length === 0) return;
              entries++;
              const key = bytes.subarray(start, start + length);
              const hash = xxHash32(key, 0, 0, length) | 0;
              const bucket = seen.get(hash);
              if (
                bucket?.some((other) => compareBytes(other, 0, other.length, key, 0, length) === 0)
              )
                return;
              if (bucket === undefined) seen.set(hash, [key]);
              else bucket.push(key);
              if (delta !== undefined && delta.find(key, 0, length, hash) >= 0) return;
              keys++;
              keyBytes += length;
            });
            bytes += tombstoneBytes(delta, entries, keyBytes, keys);
          });
          return bytes;
        };
        // Past `CHEAP_BOUND_BYTES` the exact charge, each key counted once, is the bound.
        const cheap = charge(true);
        const stepped = this.#replayStepBounded(
          cheap > CHEAP_BOUND_BYTES ? charge(false) : cheap,
          () => charge(false),
          () => {
            const memtable = this.liveMemtable(effect.tableId, 0).memtable;
            const deltas = ids.map((indexId) => memtable.deltas.get(indexId));
            visit(from, to, (row, i, bytes, start, length) => {
              if (length === 0) return;
              deltas[i]?.add(bytes, start, start + length, need(deletes.rowIds[row]), lsn, true);
            });
            for (let k = from; k < to; k++) this.#markDeleted(state, need(deletes.rowIds[k]), lsn);
          },
        );
        if (stepped instanceof Promise) await stepped;
      }
    }
  }

  /** Whether a replayed insert step whose cheap bound is `cheap` is admitted for its exact charge
   * instead (`#replayRows`): past `CHEAP_BOUND_BYTES`, when its keys or the key delta growth they
   * may bound exceed `KEYED_BOUND_BYTES`. */
  #keyedStep(
    cheap: number,
    boundStep: StepTable,
    columns: readonly Vector[],
    plan: RowPlan,
    live: Memtable | undefined,
    continues: boolean,
  ): boolean {
    if (cheap <= CHEAP_BOUND_BYTES) return false;
    const keys = keyBytesBound(boundStep, columns, plan, CHEAP_BOUND_BYTES);
    // The bound's delta growth is at most a doubling of the deltas there are and twice the step's
    // key bytes: small deltas and keys skip computing it (wide rows' steps).
    return (
      keys > KEYED_BOUND_BYTES ||
      (2 * (continues ? deltaBytes(live) : 0) + 2 * keys > KEYED_BOUND_BYTES &&
        deltaGrowth(boundStep, columns, plan) > KEYED_BOUND_BYTES)
    );
  }

  /** The tables a replayed insert's steps are charged by (`#replayRows`), built once per table,
   * catalog and stored columns while replay runs: building them, and finding each key column and
   * invalid index by a search, for every commit was about a twentieth of a replay of small commits
   * (#70 round 13). Only the commit's key column vectors change. They live on the stored columns'
   * mapping (`ReplayColumnMapping.steps`), which charged them before they exist and drops them
   * with itself (#70 round 16 review, P2: a map of its own kept them, uncharged, to the end of
   * recovery). */
  #replayStepTables(
    mapping: ReplayColumnMapping<ReplayStepTables>,
    def: TableDef,
    state: TableState,
    indexed: readonly Vector[],
  ): ReplayStepTables {
    let tables = mapping.steps;
    const physicalDef = mapping.definition;
    const catalog = this.#catalog;
    if (
      tables?.def !== def ||
      tables.catalog !== catalog ||
      tables.state !== state ||
      tables.physicalDef !== physicalDef
    ) {
      // Replay stores rows as an insert does, so it admits what each step stores first
      // (write/step-charge.ts): stored columns are the logged ones, keys the current catalog's.
      // A replayed catalog change (CREATE or DROP INDEX) is a new catalog: they are built again.
      const positions = new Map(def.columns.map((column, c) => [column.id, c]));
      const invalid = new Set(
        def.indexes
          .filter((index) => catalog.index(index.id)?.invalid === true)
          .map((index) => index.id),
      );
      const keys = { indexed };
      const step: StepTable = {
        def: { ...physicalDef, indexes: def.indexes },
        invalid: (indexId) => invalid.has(indexId),
        live: () => state.view.memtables.at(-1),
        memtableRows: this.#memtableRows,
        replay: true,
        lookup: () => this.#lookup,
        key: (_, columnId) => need(keys.indexed[positions.get(columnId) ?? -1]),
      };
      const fresh: StepTable = { ...step, live: () => undefined };
      const coarse = coarseTable(step, (columnId) => {
        const position = positions.get(columnId) ?? -1;
        return { position, type: need(def.columns[position]).type };
      });
      tables = {
        def,
        catalog,
        state,
        physicalDef,
        keys,
        step,
        fresh,
        boundStep: { ...step, bound: true },
        boundFresh: { ...fresh, bound: true },
        coarse,
      };
      mapping.steps = tables;
    }
    tables.keys.indexed = indexed;
    return tables;
  }

  /** One admitted step of a logged insert (`#replayRows`): the rows `done` … `done + count` of
   * `columns`, into the live memtable (or a new one past a gap); returns how many it stored. */
  #replayInsertStep(
    state: TableState,
    effect: Extract<BodyEffect, { kind: "rows" }>,
    physicalDef: TableDef,
    def: TableDef,
    columns: readonly Vector[],
    indexed: readonly Vector[],
    done: number,
    count: number,
    lsn: number,
  ): number {
    const inserts = need(effect.inserts);
    let { memtable } = this.liveMemtable(effect.tableId, count, physicalDef);
    const logged = inserts.firstRowId + done;
    // Staging moves the root's next row id past its rows; after a rollback the ids it used
    // (never committed) may be used again by rows logged but not flushed. An empty memtable
    // starts at the logged row then, never before what precedes it.
    if (
      memtable.rowCount === 0 &&
      logged < memtable.firstRowId &&
      logged >= this.#rowFloor(state, memtable)
    )
      memtable = this.#liveAt(state, logged, physicalDef);
    // Row ids a rolled-back staging used and the next rows skipped: a forward gap.
    if (memtable.firstRowId + memtable.rowCount < logged)
      memtable = this.#liveAt(state, logged, physicalDef);
    const next = memtable.firstRowId + memtable.rowCount;
    if (next !== inserts.firstRowId + done)
      throw new LogCorruptionError(
        `Logged rows of table ${String(effect.tableId)} start at row ${String(inserts.firstRowId + done)}, not ${String(next)}`,
      );
    const take = Math.min(memtable.capacity, count);
    const before = memtable.rowCount;
    memtable.append(columns, null, done, take);
    memtable.mark(lsn);
    // The step's rows are `done … done + take` of the input and the row ids after `before`: a
    // range, not lists of both (#70 round 16 review, P2: a 2,047-row step held 8 KiB of row ids
    // and 4 KiB of rows beside its key batch, outside its coarse bound, even with no index).
    this.#putEntries(
      def,
      def.indexes,
      memtable,
      indexed,
      done,
      done + take,
      null,
      memtable.firstRowId + before - done,
      lsn,
    );
    return take;
  }

  /**
   * Replay of a large transaction's commit (format/replay.ts "Large transactions"): its staged
   * groups become staged memtables committed at `lsn`, after the memtables replayed so far, in
   * row-id order; a later flush folds them in (with `flushedThroughLsn ≥ lsn`).
   */
  async #replayPublished(
    effect: Extract<BodyEffect, { kind: "publishedRows" }>,
    lsn: number,
  ): Promise<void> {
    const def = this.#catalog.table(effect.tableId);
    const state = this.#tables.get(effect.tableId);
    const entry = state?.root?.staged.find((staged) => staged.transaction === effect.transaction);
    if (def === undefined || state === undefined || entry === undefined)
      throw new LogCorruptionError(
        `Transaction ${String(effect.transaction)} is not staged for table ${String(effect.tableId)}`,
      );
    const refs: GroupRef[] = [];
    let directory: ExtentRef[] = [];
    if (!isEmptyDirectory(entry.groups)) {
      // Read as replay reads (`#replayRead`): a denied read retries with its need admitted.
      const index = await this.#replayRead("directory", (budget) =>
        this.#metadata.groupIndex(entry.groups, budget),
      );
      try {
        directory = directoryExtents(entry.groups, index.value);
        for (const page of index.value) {
          const held = await this.#replayRead("directory", (budget) =>
            this.#metadata.groupPage(page.ref, budget),
          );
          try {
            for (const group of held.value) refs.push(group);
          } finally {
            held.release();
          }
        }
      } finally {
        index.release();
      }
    }
    const memtables = [...state.view.memtables];
    const last = memtables[memtables.length - 1];
    let dropped: Memtable | null = null;
    if (last?.state === "live") {
      if (this.#isEmptyMemtable(last)) {
        memtables.pop();
        dropped = last;
      } else {
        last.state = "frozen";
        last.measure();
      }
    }
    // A replayed delete can create a rowless delta carrier at the root's nextRowId,
    // beyond groups whose earlier commit still needs replay. It occupies no row ids;
    // preserve its tombstones, but check overlap against actual stored rows only.
    let end = 0;
    for (let at = memtables.length - 1; at >= 0; at--) {
      const memtable = need(memtables[at]);
      if (memtable.rowCount === 0) continue;
      end = memtable.rowIdEnd;
      break;
    }
    const staged: Memtable[] = [];
    const stepOf: StepTable = {
      def,
      invalid: (indexId) => this.#catalog.index(indexId)?.invalid === true,
      live: () => undefined,
      memtableRows: this.#memtableRows,
      replay: true,
      key: () => {
        throw new RangeError("A staged memtable's admission reads no keys");
      },
    };
    for (const [k, ref] of refs.entries()) {
      if (ref.firstRowId < end)
        throw new LogCorruptionError("Staged rows overlap rows replayed before them");
      // Read when first needed (rows read, or the fold's statistics): an open reads no group
      // root (R25; review B3-p2c-1 #2).
      const groupRoot = new LazyGroupRoot(async (budget = this.#grant) => {
        const held = await this.#metadata.groupRoot(ref.root, budget);
        try {
          return held.value;
        } finally {
          held.release();
        }
      });
      // Each group's memtable is a replay step (#70 round 5: a commit of ~1,000 groups with 12
      // indexes made 15.5 MiB of memtables and key deltas outside any admitted step): its group's
      // deletions are read first, as a read is (`#replayRead`), then its memtable and key deltas
      // are admitted (`emptyMemtableBytes`) and made, with its state pin prepaid.
      const bits =
        ref.deletions === null
          ? null
          : await this.#replayRead("deletions", (budget) =>
              this.#bitmap(need(ref.deletions), ref.rowCount, budget),
            );
      // And its deletion marks, one per bit set, in a table it makes (#70 round 12 review, P1).
      let deleted = 0;
      if (bits !== null)
        for (let word = 0; word < Math.ceil(ref.rowCount / 32); word++) {
          let v = (bits[word] ?? 0) >>> 0;
          if (word === Math.ceil(ref.rowCount / 32) - 1 && ref.rowCount % 32 !== 0)
            v &= (2 ** (ref.rowCount % 32) - 1) >>> 0;
          while (v !== 0) {
            v &= v - 1;
            deleted++;
          }
        }
      const memtable = await this.#replayStep(stagedGroupBytes(stepOf, deleted), () => {
        const memtable = new Memtable(
          def.id,
          ref.firstRowId,
          effect.schemaVersion,
          def.columns,
          def.indexes.map((index) => index.id),
          this.#grant,
          this.#memtableRows,
          this.#arenaPool,
          false,
          this.#nativeProgress,
          KEY_DELTA_OBJECT_BYTES,
        );
        memtable.firstReader = this.shared.readers.next;
        memtable.rowCount = ref.rowCount;
        memtable.storedRows = ref.rowCount;
        memtable.mark(lsn);
        if (bits !== null)
          for (let position = 0; position < ref.rowCount; position++)
            if (((bits[position >>> 5] ?? 0) & (1 << (position & 31))) !== 0)
              memtable.deletions.set(position, lsn);
        // Every staged run of the commit is visible with its rows: the first memtable holds them.
        const runs = new Map<number, readonly RunRef[]>(
          k === 0 ? entry.indexRuns.map((index) => [index.indexId, index.runs]) : [],
        );
        const pin = this.#space.pin(`staged t${String(def.id)}`, this.#pinBudget);
        memtable.staged = {
          stagingId: effect.transaction,
          group: ref,
          groupRoot,
          runs,
          pin,
          extents: EMPTY_STAGED_EXTENTS,
        };
        memtable.published = { group: ref, groupRoot, runs: new Map(), pin };
        memtable.state = "staged";
        return memtable;
      });
      staged.push(memtable);
      end = memtable.rowIdEnd;
    }
    state.nextRowId = Math.max(state.nextRowId, end);
    // Publishing the view pins its state: a step, so the pin is prepaid (a queued admission's
    // reclaim took the headroom it would use; #70 round 5's generator, MINNOW_SEED=1).
    await this.#replayStep(0, () => {
      this.#setView(state, { ...state.view, memtables: [...memtables, ...staged] });
    });
    if (dropped !== null) this.#dropMemtable(dropped);
    this.maintenance.publishedReplays += 1;
    state.stagings.set(effect.transaction, {
      id: effect.transaction,
      memtables: staged,
      sources: staged.map((memtable) => need(memtable.staged).extents),
      entry,
      directory,
      rootSequence: this.#root.sequence,
    });
  }

  /**
   * At most what marking rows `rowIds[from … to)` deleted charges at its peak: each target table's
   * net growth (`MarkTable.quote`, every row counted new), plus the largest array a resize copies
   * from, since the tables resize one at a time. The last target's row range is kept, so a run of
   * rows in one memtable or group costs no search per row.
   */
  #markQuote(
    state: TableState,
    rowIds: ArrayLike<number>,
    from: number,
    to: number,
    seq?: number,
  ): number {
    const view = state.view;
    const counts = new Map<MarkTable | number, { added: number; maxPos: number }>();
    let first = 0,
      end = 0;
    let target: MarkTable | number | null = null;
    for (let k = from; k < to; k++) {
      const rowId = need(rowIds[k]);
      if (target === null || rowId < first || rowId >= end) {
        target = null;
        for (const memtable of view.memtables)
          if (rowId >= memtable.firstRowId && rowId < memtable.firstRowId + memtable.rowCount) {
            target = memtable.deletions;
            first = memtable.firstRowId;
            end = first + memtable.rowCount;
            break;
          }
        if (target === null) {
          const at = view.groups.indexOfRow(rowId);
          // An unknown row fails when it is marked (`#markDeleted`); nothing to quote.
          if (at < 0) continue;
          target = view.groups.groupId(at);
          first = view.groups.firstRowId(at);
          end = first + view.groups.rowCount(at);
        }
      }
      const pos = rowId - first;
      const entry = counts.get(target);
      if (entry === undefined) counts.set(target, { added: 1, maxPos: pos });
      else {
        entry.added++;
        if (pos > entry.maxPos) entry.maxPos = pos;
      }
    }
    const quotes: Array<{ net: number; copied: number }> = [];
    for (const [table, { added, maxPos }] of counts)
      quotes.push(
        MarkTable.quote(
          typeof table === "number" ? view.groupDeletes.byGroup.get(table) : table,
          added,
          seq,
          maxPos,
        ),
      );
    return markTablesPeak(quotes);
  }

  #markDeleted(state: TableState, rowId: number, seq: number): void {
    for (const memtable of state.view.memtables)
      if (rowId >= memtable.firstRowId && rowId < memtable.firstRowId + memtable.rowCount) {
        memtable.deletions.set(rowId - memtable.firstRowId, seq);
        return;
      }
    const groups = state.view.groups;
    const at = groups.indexOfRow(rowId);
    if (at < 0) throw new LogCorruptionError(`A logged delete names unknown row ${String(rowId)}`);
    state.view.groupDeletes.add(groups.groupId(at), rowId - groups.firstRowId(at), seq);
  }

  /** Rows `from … to` of `vectors` into each valid index's key delta at `seq`. Row `at` is row id
   * `rowIds[at]`, or `firstId + at` when `rowIds` is null. */
  #putEntries(
    def: TableDef,
    indexes: TableDef["indexes"],
    memtable: Memtable,
    vectors: readonly Vector[],
    from: number,
    to: number,
    rowIds: readonly number[] | null,
    firstId: number,
    seq: number,
  ): void {
    // No valid index: no key batch.
    let work = false;
    for (const index of indexes) work ||= index.invalid !== true;
    if (!work) return;
    const keys = new KeyBatch(this.#grant);
    try {
      for (const index of indexes) {
        if (index.invalid === true) continue;
        if (indexLimitViolation(index, def, vectors, null, from, to - from) !== null) {
          if (seq <= this.#root.globalLsn) this.#coveredKeysOwed.add(index.id);
          else if (index.unique)
            throw new LogCorruptionError("Logged unique key exceeds its catalog limit");
          else this.#replayInvalidationsOwed.add(index.id);
          continue;
        }
        const delta = memtable.deltas.get(index.id);
        if (delta === undefined) continue;
        const columns: Array<{ vector: Vector; direction: "asc"; nulls: "first" }> = [];
        for (const columnId of index.columnIds) {
          let at = 0;
          while (at < def.columns.length && def.columns[at]?.id !== columnId) at++;
          columns.push({ vector: need(vectors[at]), direction: "asc", nulls: "first" });
        }
        putKeys(delta, columns, from, to, keys, rowIds, firstId, seq, this.#lookup);
      }
    } finally {
      keys.close();
      this.#lookup?.forget();
    }
  }

  // ── State ────────────────────────────────────────────────────────────────────────────────

  /** The engine's own reference on the current state's pin (views of it reuse that pin). */
  #currentPin: SpacePin | null = null;

  /** `budget`: a publication's pre-switch funding (`#fundPins`); otherwise the pin is charged
   * now, which callers outside a publication's switch may retry. */
  #publishState(budget: ByteBudget = this.#pinBudget): void {
    const tables = new Map<number, TableView>();
    for (const [id, state] of this.#tables) tables.set(id, state.view);
    const next: WriteState = { root: this.#root, tables };
    // Funded before it is exposed (review 10): the pin's charge may be refused (the caller's
    // metadata retry then grows and publishes again); until it succeeds the previous state, already
    // pinned, stays current, so a concurrent begin() or snapshot never pins an unfunded state.
    const pin = this.#pinState(next, STATE_PIN, budget);
    if (this.#root.fts.staged === null) {
      this.#ftsPending = null;
      this.#ftsUnclaimed = false;
    }
    this.#state = next;
    // A step's need was evaluated on the state this one replaces (`growth` reads the live
    // memtable): its record goes with it, so a step whose statement is open never reuses it stale.
    // The one place a state is published, so by construction (#89 r7 review: the record's state
    // checks M4 and M6 survived). Reached when staging publishes between `admit`'s record and
    // `#funded`, where a live step's need was never seen to change; it guards that need against a
    // background `#freezeBuilds` of the step's table, which no test reaches. A statement rolled back
    // while its step waited undoes its rows in place, publishing nothing, so that step may reuse a
    // stale record; it stores nothing (`#current`, then its guard), so the outcome is the same
    // (#89 r8 review P3-1).
    this.#stepNeedAt = null;
    this.#stateBytesVersion++;
    const previous = this.#currentPin;
    this.#currentPin = pin;
    previous?.release();
    if (this.#droppedStates.size > 0) this.#finishDrops();
    // A state without the finalized TRUNCATEs' links is current: their replaced states go once
    // older readers are done (`#finalizeTruncate`).
    for (const replaced of this.#replacedStates.splice(0)) this.#releaseTableState(replaced);
  }

  #setView(state: TableState, view: TableView, budget?: ByteBudget): void {
    this.#putView(state, view);
    this.#publishState(budget);
  }

  /** `#setView` without the publication: the caller publishes (`#publishDeferred`). */
  #putView(state: TableState, view: TableView): void {
    state.view = view;
    // A TRUNCATE's successor links this state's view for older readers: it follows, so the
    // published state retains the view (and directory) a maintenance install or a finalize gave
    // the replaced state, and a rollback that restores it finds what it last had (#88 review).
    for (let linked = state; linked.successor !== null; linked = linked.successor) {
      const successor = linked.successor;
      const link = successor.view.replaced;
      if (link === undefined) break;
      successor.view = { ...successor.view, replaced: { view: linked.view, lsn: link.lsn } };
    }
  }

  state(): WriteState {
    return this.#state;
  }

  committedCatalog(): Catalog {
    return this.#catalog;
  }

  get catalog(): Catalog {
    // A refused schema change stays in memory, above what was stored: never planned against.
    if (this.#full !== null && this.durability === "strict")
      return this.#catalogAt(this.durableLsn);
    return this.#catalog;
  }

  advanceIdentity(sequenceId: number, atLeast: bigint): MaybePromise<void> {
    const result = this.sequences.advanceFor(this.#holder, sequenceId, atLeast);
    return result instanceof Promise ? result.then(() => undefined) : undefined;
  }

  nextCatalogVersion(): number {
    this.#version += 1;
    return this.#version;
  }

  label(): string {
    this.#labels += 1;
    return `tx#${String(this.#labels)}`;
  }

  #def(tableId: number): TableDef {
    const def = this.#holder?.catalog.table(tableId) ?? this.#catalog.table(tableId);
    if (def === undefined) throw new CatalogChangeError(`Table ${String(tableId)} does not exist`);
    return def;
  }

  /**
   * The memtable `rows` new rows go to (0: tombstones only, never a freeze). A memtable that
   * cannot take them all and holds none of the open transaction's rows freezes first, so a
   * transaction's batch never straddles two memtables unless the transaction already wrote rows in
   * the full one (then the flush waits for both: format/replay.ts per-table checkpoints).
   */
  liveMemtable(
    tableId: number,
    rows = 1,
    definition?: TableDef,
  ): { memtable: Memtable; created: boolean; frozen: Memtable | null } {
    const state = this.#tables.get(tableId);
    if (state === undefined) throw new RangeError(`Table ${String(tableId)} has no state`);
    const memtables = state.view.memtables;
    const last = memtables[memtables.length - 1];
    const def = definition ?? this.#def(tableId);
    // The rule replay's charges size by (write/step-charge.ts `memtableTakes`).
    if (last !== undefined && memtableTakes(last, def.schemaVersion, rows))
      return { memtable: last, created: false, frozen: null };
    let frozen: Memtable | null = null;
    let dropped: Memtable | null = null;
    const base =
      this.#recovering && last?.state === "live" && this.#isEmptyMemtable(last)
        ? ((dropped = last), memtables.slice(0, -1))
        : memtables;
    if (dropped === null && last?.state === "live") {
      last.state = "frozen";
      last.measure();
      frozen = last;
    }
    const prev = base[base.length - 1];
    const firstRowId =
      prev === undefined ? state.nextRowId : Math.max(state.nextRowId, prev.rowIdEnd);
    const memtable = new Memtable(
      tableId,
      firstRowId,
      def.schemaVersion,
      def.columns,
      def.indexes.map((index) => index.id),
      this.#grant,
      this.#memtableRows,
      this.#arenaPool,
      definition !== undefined && def.columns !== this.#def(tableId).columns,
      this.#nativeProgress,
      // Replay's key deltas charge their objects beside their arrays, as a staged group's do (#70
      // round 10 review: 512 tables of four indexes held 9.2 MB more than charged).
      this.#recovering ? KEY_DELTA_OBJECT_BYTES : 0,
    );
    memtable.firstReader = this.shared.readers.next;
    this.#freezing(() => {
      this.#setView(state, { ...state.view, memtables: [...base, memtable] });
    });
    if (dropped !== null) this.#dropMemtable(dropped);
    if (frozen !== null && !this.#recovering) this.#scheduleFlush();
    return { memtable, created: true, frozen };
  }

  /** Whether a memtable holds no rows, no index delta entries, no deletions, and no build runs. */
  #isEmptyMemtable(memtable: Memtable): boolean {
    return (
      memtable.rowCount === 0 &&
      !hasDeltaEntries(memtable) &&
      memtable.deletions.size === 0 &&
      memtable.built === null
    );
  }

  /** Releases a detached empty memtable once no reader holds the view that contained it. */
  #dropMemtable(memtable: Memtable): void {
    const held = this.#claimRelease([memtable]);
    this.#holdRelease(
      () => {
        for (const item of held) item.releaseAll();
      },
      () => this.#memtableReleaseBytes(held),
      "resident",
    );
  }

  /** The first row id `memtable` may start at: past the non-empty memtables before it and every group. */
  #rowFloor(state: TableState, memtable: Memtable): number {
    const memtables = state.view.memtables;
    const at = memtables.indexOf(memtable);
    for (let k = at - 1; k >= 0; k--) {
      const previous = need(memtables[k]);
      if (previous.rowCount > 0) return previous.rowIdEnd;
    }
    const groups = state.view.groups;
    return groups.count > 0 ? groups.get(groups.count - 1).lastRowId + 1 : 1;
  }

  /** A live memtable starting at `firstRowId` (replay past a gap): the current one ends first. */
  #liveAt(state: TableState, firstRowId: number, definition?: TableDef): Memtable {
    const memtables = [...state.view.memtables];
    const last = memtables[memtables.length - 1];
    let dropped: Memtable | null = null;
    if (last?.state === "live") {
      if (this.#isEmptyMemtable(last)) {
        memtables.pop();
        dropped = last;
      } else {
        last.state = "frozen";
        last.measure();
      }
    }
    const def = definition ?? this.#def(state.tableId);
    const memtable = new Memtable(
      state.tableId,
      firstRowId,
      def.schemaVersion,
      def.columns,
      def.indexes.map((index) => index.id),
      this.#grant,
      this.#memtableRows,
      this.#arenaPool,
      definition !== undefined && def.columns !== this.#def(state.tableId).columns,
      this.#nativeProgress,
      this.#recovering ? KEY_DELTA_OBJECT_BYTES : 0,
    );
    memtable.firstReader = this.shared.readers.next;
    this.#setView(state, { ...state.view, memtables: [...memtables, memtable] });
    if (dropped !== null) this.#dropMemtable(dropped);
    return memtable;
  }

  undoFreeze(tableId: number, created: Memtable, frozen: Memtable | null): void {
    const state = this.#tables.get(tableId);
    if (state === undefined) return;
    const memtables = state.view.memtables.filter((memtable) => memtable !== created);
    let runs = state.view.runs;
    if (created.built !== null) {
      // An index build's place: its runs leave the view with it.
      const kept = new Map(runs);
      kept.delete(created.built.indexId);
      runs = kept;
      this.#releaseBuild(created.built);
    }
    // The emptied memtable leaves: its memory returns once no older reader can reach it.
    if (memtables.length !== state.view.memtables.length) {
      const held = this.#claimRelease([created]);
      this.#holdRelease(
        () => {
          for (const memtable of held) memtable.releaseAll();
        },
        () => this.#memtableReleaseBytes(held),
        "resident",
      );
    }
    if (
      frozen !== null &&
      frozen.state === "frozen" &&
      // A flush may already have copied its rows. Appending after revival would let that
      // publication remove rows it never encoded. Keep it immutable until the flush settles.
      !this.#flushing.has(state) &&
      memtables[memtables.length - 1] === frozen &&
      !frozen.full
    )
      frozen.state = "live";
    this.#withRollbackReserve(() => {
      this.#setView(state, { ...state.view, runs, memtables });
    });
  }

  createTableState(def: TableDef | null, tableId: number): void {
    if (def === null) {
      this.#tables.delete(tableId);
      this.#withRollbackReserve(() => {
        this.#publishState();
      });
      return;
    }
    const generation = this.#nextGeneration++;
    this.#tables.set(tableId, {
      tableId,
      view: {
        tableId,
        generation,
        groups: GroupDirectory.EMPTY,
        runs: new Map(),
        groupDeletes: new GroupDeletes(this.#grant),
        foldedThrough: 0,
        groupSources: new Map(),
        memtables: [],
      },
      root: null,
      createdLsn: 0,
      flushedThroughLsn: 0,
      nextRowId: 1,
      nextGroupId: 1,
      stagings: new Map(),
      pages: [],
      metadataBytes: 0,
      pendingTruncate: null,
      truncatedLsn: null,
      generation,
      successor: null,
    });
    this.#publishState();
  }

  // ── TRUNCATE (catalog op `truncateTable`) ──────────────────────────────────────────────────

  /**
   * Replaces the table's storage with an empty state for the open transaction (TRUNCATE): its
   * own later statements write and read the new state; every reader bounded below `seq` (the
   * truncating statement's own pending sequence: committed readers, and the statement's own
   * start view whenever it is first read) still reads the replaced one through the view's
   * `replaced` link. Returns the replaced state, which `restoreTableState` puts back on rollback.
   * Row ids continue past every id the replaced state has handed out, unflushed memtables
   * included (format/manifest.ts "Groups": row ids are never reused).
   */
  truncateTableState(tableId: number, seq: number): unknown {
    const replaced = this.#tables.get(tableId);
    if (replaced === undefined) throw new RangeError(`Table ${String(tableId)} has no state`);
    let nextRowId = Math.max(replaced.nextRowId, replaced.root?.nextRowId ?? 0);
    for (const memtable of replaced.view.memtables)
      nextRowId = Math.max(nextRowId, memtable.rowIdEnd);
    const generation = this.#nextGeneration++;
    const state: TableState = {
      tableId,
      view: {
        tableId,
        generation,
        groups: GroupDirectory.EMPTY,
        runs: new Map(),
        // Charged as every state's marks are (#70: a mark is memory the table holds).
        groupDeletes: new GroupDeletes(this.#grant),
        foldedThrough: 0,
        groupSources: new Map(),
        memtables: [],
        replaced: { view: replaced.view, lsn: seq },
      },
      root: null,
      createdLsn: 0,
      flushedThroughLsn: 0,
      nextRowId,
      nextGroupId: 1,
      stagings: new Map(),
      pages: [],
      metadataBytes: 0,
      pendingTruncate: replaced,
      truncatedLsn: null,
      generation,
      successor: null,
    };
    this.#tables.set(tableId, state);
    replaced.successor = state;
    try {
      this.#publishState();
    } catch (error) {
      replaced.successor = null;
      this.#tables.set(tableId, replaced);
      throw error;
    }
    return replaced;
  }

  /** Undoes `truncateTableState` (rollback, ROLLBACK TO): the replaced state is current again. */
  restoreTableState(tableId: number, replaced: unknown): void {
    const previous = replaced as TableState;
    const current = this.#tables.get(tableId);
    previous.successor = null;
    this.#tables.set(tableId, previous);
    this.#withRollbackReserve(() => {
      this.#publishState();
    });
    if (current !== undefined && current !== previous) this.#releaseTableState(current);
  }

  /** `state` is current for its table, or a state a pending TRUNCATE of it replaced. */
  #ownsState(state: TableState): boolean {
    if (this.#releasedStates.has(state)) return false;
    for (
      let current = this.#tables.get(state.tableId) ?? null;
      current !== null;
      current = current.pendingTruncate
    )
      if (current === state) return true;
    return false;
  }

  /** The state roots, cuts and adoption use for `state`'s table: the committed end of its chain. */
  #committedState(state: TableState): TableState {
    let current = state;
    while (current.pendingTruncate !== null) current = current.pendingTruncate;
    return current;
  }

  #committedTable(tableId: number): TableState | undefined {
    const state = this.#tables.get(tableId);
    return state === undefined ? undefined : this.#committedState(state);
  }

  /**
   * Every table state still owned: the current ones, the states pending TRUNCATEs replaced, and
   * those finalized TRUNCATEs replaced while the current state still links them.
   */
  *#ownedStates(): Generator<TableState> {
    for (const state of this.#tables.values())
      for (
        let current: TableState | null = state;
        current !== null;
        current = current.pendingTruncate
      )
        yield current;
    yield* this.#replacedStates;
  }

  /** States whose memory a TRUNCATE, rollback or DROP already handed to `#releaseTableState`. */
  readonly #releasedStates = new WeakSet<TableState>();
  /** Of those, the ones whose memory has not been released yet (`#unknownReleases`). */
  #statesReleasing = 0;
  /** Pins on published groups that older readers were re-pointed to (`WritePathStats`). */
  #repointPins = 0;
  /** Held releases running now (`#holdRelease`): each free in one drains the governor. */
  #releasesRunning = 0;

  /**
   * `ReaderRegistry.holdUntilOlderClose`, counted while its release runs: the registry forgets a
   * hold before running it, and each free inside wakes the governor, which reads the writer's
   * figure with part of it freed (`#unknownReleases`). Once it has run the queue is woken: the
   * conservative figures count again, and a waiting request is decided again beside them.
   */
  #holdRelease(
    release: () => void,
    bytes?: () => number,
    figure?: "resident" | "live",
    since?: number,
  ): void {
    this.shared.readers.holdUntilOlderClose(
      () => {
        this.#releasesRunning++;
        try {
          release();
        } finally {
          this.#releasesRunning--;
          if (!this.#closed) this.#credits.notifyReclaimable();
        }
      },
      bytes,
      figure,
      since,
    );
  }

  /**
   * Whether memory a finite holder's release returns lies in the writer's accounts without an
   * account naming it: an older reader's held release (`ReaderRegistry.holdUntilOlderClose`), or a
   * replaced or dropped table state whose release waits (`#releaseTableState`). The conservative
   * figures (`#stayingRowBytes`, `#stayingMetadataBytes`) then count only what they name, never
   * more than stays; the release wakes the queue when it runs.
   */
  #unknownReleases(): boolean {
    return (
      this.shared.readers.heldPins > 0 || this.#statesReleasing > 0 || this.#releasesRunning > 0
    );
  }

  /**
   * Gives back a state no longer current (a committed TRUNCATE's predecessor, a rolled-back
   * truncate's empty state): its memtables, staging sources and metadata charge, once older
   * readers are done (they may still read it), and after a flush still writing it (it abandons).
   */
  #releaseTableState(state: TableState): void {
    if (this.#releasedStates.has(state)) return;
    this.#releasedStates.add(state);
    // Neither owned nor current from here until `release` runs, which may wait for older readers
    // and then for its flush: what it returns is finite, but no account names it meanwhile.
    this.#statesReleasing++;
    for (const staging of state.stagings.values())
      for (const source of staging.sources) source.release();
    state.stagings.clear();
    this.#holdRelease(
      () => {
        const release = () => {
          try {
            for (const memtable of state.view.memtables) {
              memtable.releaseAll();
              if (memtable.built !== null) void this.#discardBuild(memtable.built);
            }
            // Its deletion marks, which those readers also read: durable rows', and those of
            // published memtables still a group source.
            state.view.groupDeletes.clear();
            for (const source of state.view.groupSources.values()) source.deletions.clear();
            this.#chargeMetadata(-state.metadataBytes);
            state.metadataBytes = 0;
            residentChanged();
            this.#dropRunReaders([...state.view.runs.values()].flat());
          } finally {
            this.#statesReleasing--;
            if (!this.#closed) this.#credits.notifyReclaimable();
          }
        };
        const flushing = this.#flushing.get(state);
        if (flushing === undefined) release();
        else void flushing.then(release, release);
      },
      () => this.#tableStateBytes(state),
      "resident",
    );
  }

  /**
   * At commit (LSN `lsn`) of a transaction that truncated `tableId`: the states its transaction
   * made between are dropped, and the table's view reads the last committed state below `lsn`.
   * The table stays pending until `lsn` is durable (`#finalizeTruncate`): until then no root may
   * carry the empty table, as a DROP keeps its table until durable.
   */
  #commitTruncate(tableId: number, lsn: number): void {
    const state = this.#tables.get(tableId);
    if (state?.pendingTruncate == null || state.truncatedLsn !== null) return;
    let predecessor = state.pendingTruncate;
    while (predecessor.pendingTruncate !== null && predecessor.truncatedLsn === null) {
      this.#releaseTableState(predecessor);
      predecessor = predecessor.pendingTruncate;
    }
    state.pendingTruncate = predecessor;
    state.truncatedLsn = lsn;
    predecessor.successor = state;
    this.#setView(state, { ...state.view, replaced: { view: predecessor.view, lsn } });
    const wait = this.#appender.durable(lsn);
    if (wait === null) this.#finalizeTruncate(state);
    else
      void wait.then(
        () => {
          this.#finalizeTruncate(state);
        },
        () => undefined,
      );
  }

  /**
   * A committed TRUNCATE is durable: the empty state is the table's committed state. The next
   * root carries its generation, and so retires everything the root before it reached for the
   * replaced generation (`#nextRootIf`, from the exact table entry that root installed). The
   * replaced state's memory goes once older readers are done. Earlier pending truncates finalize
   * first. The link to it leaves the state's view even when a younger transaction's truncate owns
   * the table now (its link follows, `#setView`): a rollback of that one must not bring it back.
   *
   * The table's committed state changes here, synchronously; only the state without the link is
   * published through `#publishDeferred`, as a DROP's: its pin may be refused for metadata, and
   * the published state keeps the link (and the replaced state its memory) until a later one
   * without it is current. A refusal is never an unhandled rejection, and never leaves the
   * truncate pending: a pending one holds every root below it (`#rootLsn`), and so other tables'
   * flushes (#88 r4 review P2).
   */
  #finalizeTruncate(state: TableState): void {
    const predecessor = state.pendingTruncate;
    if (predecessor === null || state.truncatedLsn === null || this.#closed) return;
    if (predecessor.pendingTruncate !== null) this.#finalizeTruncate(predecessor);
    if (predecessor.pendingTruncate !== null) return; // still pending (closed meanwhile)
    const lsn = state.truncatedLsn;
    state.pendingTruncate = null;
    state.createdLsn = lsn;
    state.flushedThroughLsn = Math.max(state.flushedThroughLsn, lsn - 1);
    // Dropped meanwhile (or by the same commit): its DROP retires what the durable root reached.
    // The chain is cut above, so a DROP whose state work runs later (strict: once it is durable)
    // no longer reaches the replaced state: it is released here (#88 r5 review P2: it was held
    // until close). Releasing twice is a no-op.
    if (this.#releasedStates.has(state) || this.#catalog.table(state.tableId) === undefined) {
      this.#releaseTableState(predecessor);
      return;
    }
    this.#summaries.delete(state.tableId);
    predecessor.successor = null;
    this.#replacedStates.push(predecessor);
    if (state.view.replaced !== undefined) {
      const { replaced: _replaced, ...view } = state.view;
      void _replaced;
      this.#putView(state, view);
    }
    this.#publishDeferred();
    this.#scheduleFlush();
  }

  /** States finalized TRUNCATEs replaced, until a state without their links is current. */
  readonly #replacedStates: TableState[] = [];

  /** The LSN of the oldest committed TRUNCATE that is still pending in a table's chain, if any. */
  #pendingTruncateLsn(): number | null {
    let lowest: number | null = null;
    for (const head of this.#tables.values())
      for (let state: TableState | null = head; state !== null; state = state.pendingTruncate)
        if (state.pendingTruncate !== null && state.truncatedLsn !== null)
          lowest = lowest === null ? state.truncatedLsn : Math.min(lowest, state.truncatedLsn);
    return lowest;
  }

  /**
   * Every committed TRUNCATE whose LSN is durable, finalized now (a root's cut covers it). One may
   * lie under a younger transaction's open truncate of the same table: the chain is walked, and
   * finalizing the youngest durable one finalizes those before it.
   */
  #finalizeDurableTruncates(): void {
    for (const head of this.#tables.values())
      for (let state: TableState | null = head; state !== null; state = state.pendingTruncate)
        if (
          state.pendingTruncate !== null &&
          state.truncatedLsn !== null &&
          state.truncatedLsn <= this.durableLsn
        ) {
          this.#finalizeTruncate(state);
          break;
        }
  }

  /**
   * CREATE INDEX builds whose entries are still only in a memtable delta (ruling 1): a root's
   * global checkpoint stays below their LSN until their table's checkpoint covers them, so a
   * reopen replays the build. A build on a table its own commit made or truncated is not here:
   * its frame replays the table whole (`#replayCoveredBuild`). DROP cancels the current index,
   * not an older catalog's obligation:
   * retain the marker until publication either carries its build or checkpoints its DROP.
   */
  readonly #pendingIndexes = new Map<
    number,
    { readonly tableId: number; readonly lsn: number; droppedAt: number | null }
  >();

  #rememberIndex(tableId: number, indexId: number, lsn: number): void {
    this.#chargeMetadata(PENDING_INDEX_BYTES); // before allocating the record/map entry
    this.#pendingIndexes.set(indexId, { tableId, lsn, droppedAt: null });
  }

  #forgetIndex(indexId: number): void {
    if (this.#pendingIndexes.delete(indexId)) this.#chargeMetadata(-PENDING_INDEX_BYTES);
  }

  #dropIndexBuild(indexId: number, lsn: number): void {
    const pending = this.#pendingIndexes.get(indexId);
    if (pending === undefined) return;
    // No checkpoint can split the effects of one logged transaction.
    if (pending.lsn === lsn) this.#forgetIndex(indexId);
    else pending.droppedAt = lsn;
  }

  /**
   * Funds the pins a publication makes after its point of no return (the durable switch to its
   * new root), before that point. Once the root is durable the state that names it must publish,
   * so nothing after the switch may be refused: a refused charge there cannot be retried, and it
   * failed the write path (a recycle's state pin under metadata pressure). The budget hands out
   * only these bytes; a pin it cannot cover is an invariant error, not a refusal. `release`
   * returns what the publication did not use (a failure before the switch uses none).
   */
  #fundPins(kind: PublicationKind, labels: readonly string[]): PinFunding {
    this.#beforeFundPins?.(kind);
    const funded = labels.reduce((sum, label) => sum + pinBytes(label), 0);
    this.#chargeMetadata(funded);
    let remaining = funded;
    return {
      budget: {
        ordinarySource: () => this.#metadataGrant,
        allocate: (bytes: number) => {
          if (bytes > remaining)
            throw new Error(
              `A pin after a publication's switch needs ${String(bytes)} bytes it was not funded`,
            );
          remaining -= bytes;
          return true;
        },
        free: (bytes: number) => {
          this.#chargeMetadata(-bytes);
        },
      },
      release: () => {
        if (remaining > 0) this.#chargeMetadata(-remaining);
        remaining = 0;
      },
    };
  }

  /** Pins use the metadata owner's admission policy. */
  readonly #pinBudget = {
    ordinarySource: () => this.#metadataGrant,
    allocate: (bytes: number) => {
      this.#chargeMetadata(bytes);
      return true;
    },
    free: (bytes: number) => this.#chargeMetadata(-bytes),
  };

  /** Reclaim dormant forecasts only while no native step can still consume them. */
  #reclaimWake = false;
  /** A transition that can make forecasts retirable (a writable statement or transaction
   * ending, maintenance, a metadata writer, commit encoding, a flush or merge finishing) wakes
   * the governor, so a queued admission is offered the reclaim it now allows instead of waiting
   * for an unrelated release. Deferred to a microtask: never re-enter the governor mid-operation. */
  /**
   * Own running work ended (`WriteCredits.bindRunningWork`): what the writer holds beside its queued
   * growth is now counted exactly, so every bound beside it is decided again. Not gated on
   * idleness as `#reclaimable` is: the queued growth keeps the writer busy.
   */
  #runningWorkEnded(): void {
    if (this.#runningWake) return;
    this.#runningWake = true;
    queueMicrotask(() => {
      this.#runningWake = false;
      if (!this.#closed) this.#credits.notifyReclaimable();
    });
  }
  #runningWake = false;

  #reclaimable(): void {
    if (this.#reclaimWake) return;
    this.#reclaimWake = true;
    queueMicrotask(() => {
      this.#reclaimWake = false;
      this.#retryDeferred();
      if (this.#full !== null && !this.#closed && this.#canRetireIdleForecasts()) {
        // Nothing is written again before a reopen: no forecast of a next write is worth keeping.
        this.#arenaPool.clear();
        this.#credits.reclaimIdleForecasts();
      }
      if (!this.#closed && this.#holder === null && this.#canRetireIdleForecasts()) {
        // Release pooled arenas and dormant post-flush writer credit above the fixed floors once
        // idle holdings exceed their floors, returning multi-MiB bulk-load spikes promptly before
        // `#room` evicts hot page caches or starves the next statement's expression grant.
        const highWaterRows = this.#credits.rowMinimum * 3;
        const mergeExcess =
          this.#credits.merge.held >
          Math.max(this.#credits.minimum.merge, this.#credits.activeMergeBytes);
        if (mergeExcess || this.#credits.rows.held - this.#credits.rows.allocated > highWaterRows) {
          this.#arenaPool.clear();
          this.#credits.reclaimIdleAboveFloors(true);
        }
      }
      // Idle forecasts may retire; and the writer's holdings are now exactly known, so a
      // request waiting beside its turn can be decided (`NativeGrantGroupOptions.holdings`).
      if (!this.#closed && this.#ownWorkIdle()) this.#credits.notifyReclaimable();
    });
  }

  /** Deferred like `#reclaimable`, but not gated on the writer's own work: a reader's pins are
   * not the writer's, so a running flush or merge must not hold back the queue's new answer
   * (served at last, or refused at once). */
  #readersWake = false;
  #readersChanged(): void {
    if (this.#readersWake) return;
    this.#readersWake = true;
    queueMicrotask(() => {
      this.#readersWake = false;
      this.#retryDeferred();
      if (!this.#closed) this.#credits.notifyReclaimable();
    });
  }

  #canRetireIdleForecasts(): boolean {
    // This is a phase boundary, not a guess that a pending writer will soon finish.
    // A queued/retrying preparation must either recheck its own admission or keep
    // its prepaid workspace through the actual step. Idle readers own allocations.
    return (
      !this.#recovering &&
      this.#holder?.hasWritableStatement !== true &&
      !this.#claimed &&
      !this.#maintenanceHolds &&
      this.#metadataWriters === 0 &&
      !this.#credits.hasMergeStep &&
      this.#commitEncoding === 0 &&
      !this.#appender.hasPendingWork &&
      this.#commitRuns.size === 0 &&
      this.#minimumRuns.size === 0 &&
      this.#flushing.size === 0 &&
      !this.#flushScheduled &&
      !this.#mergeScheduled &&
      !this.#merging &&
      !this.#spilling &&
      // A holder excludes maintenance from the single writer slot. A recycler
      // queued behind that holder owns no step and cannot pin future credit.
      (this.#recycling === null || this.#holder !== null) &&
      this.#idleRun === null &&
      this.#runReadersPending === 0
    );
  }

  /**
   * Retry only after an operation has aborted its provisional writer and released its lock.
   * `statementWaits`: an executing statement awaits it (its growth is refused at once, transient,
   * rather than left waiting for an outside event: `WriteCredits.growTo`).
   */
  #metadataRetry<T>(
    work: () => MaybePromise<T>,
    signal?: AbortSignal,
    statementWaits = false,
    holdings?: () => WaitingHoldings,
    /** The growth may use the progress reserve (`WriteCredits.growTo`). */
    includesProgress = false,
  ): MaybePromise<T> {
    return this.#metadataBudget.retry(
      work,
      () => {
        signal?.throwIfAborted();
        this.#signal?.throwIfAborted();
        // The initial load precedes construction of the appender in recovery. The path is not
        // exposed to close yet; open's abort signal is still checked at every suspension.
        if (this.#recovering) {
          this.#checkOpening();
          return;
        }
        // Reads grow metadata too, and go on once storage is full; a writer's next step checks.
        this.#checkReadable();
      },
      signal !== undefined || statementWaits || holdings !== undefined
        ? (wanted, funding) => {
            const grow = this.#credits.growTo(
              this.#metadataGrant,
              wanted,
              signal,
              includesProgress,
              statementWaits,
              holdings,
              funding,
            );
            return holdings === undefined ? grow : this.#withStatementCommitWait(grow);
          }
        : undefined,
    );
  }

  async #metadataAsync<T>(
    work: () => Promise<T>,
    signal?: AbortSignal,
    statementWaits = false,
    holdings?: () => WaitingHoldings,
  ): Promise<T> {
    try {
      return await this.#metadataRetry(work, signal, statementWaits, holdings);
    } finally {
      this.#credits.retireMetadataHeadroom(0);
    }
  }

  readonly #minimumRuns = new Set<Promise<void>>();
  /**
   * The minimum runs that wait only for a statement's own metadata growth, the one carrying its
   * holdings (`#prepareMinimum`), or for a run that does: work of the statement's, never of the
   * owner's (`#ownWorkIdle`). Each is in `#minimumRuns` too.
   */
  readonly #statementMinimums = new Set<Promise<void>>();
  #minimumState: WriteState | null = null;
  #minimumCatalog: Catalog | null = null;
  #minimumMetadata = 0;
  #minimumReaders = 0;

  // This cached check is deliberately closure-free: single-row writes take it repeatedly.
  #prepareMinimum(
    catalog = this.#holder?.catalog ?? this.#catalog,
    signal?: AbortSignal,
    includesProgress = false,
    holdings?: () => WaitingHoldings,
    /**
     * An executing statement awaits this minimum (its begin, step, catalog change, statement end
     * or commit): its growth is refused at once, transient, rather than left waiting for an
     * outside event (`WriteCredits.prepareMetadata`). Flushes, merges and recovery leave it unset.
     */
    statementWaits = false,
  ): MaybePromise<void> {
    if (this.#minimumState !== this.#state || this.#minimumCatalog !== catalog) {
      const refreshed = this.#recalculateMinimum(catalog, signal, holdings !== undefined);
      if (refreshed instanceof Promise)
        return this.#trackMinimum(
          refreshed.then(() =>
            this.#prepareMinimum(catalog, signal, includesProgress, holdings, statementWaits),
          ),
          holdings !== undefined,
        );
    }
    const native = this.#nativeSteps.funding || this.#holder?.nativeCommands;
    // Native producer/rule steps do not run a future background merge. Its real
    // acquireMerge prepares the exact step again; active merge credit stays protected.
    if (native) this.#credits.reclaimNativeStep();
    const headroom = this.#metadataHeadroom(catalog);
    // Provisional writer work settles before any metadata growth waits (governor rules 4/5/7:
    // open work may not wait for more credit). When this step's metadata would have to wait to
    // grow while a flush has its writer open, it waits for the running flushes (not the chain
    // behind them, nor merges, whose idle publication waits for the writer turn), then prepares
    // again.
    const deficit = this.#credits.metadata.allocated + headroom - this.#credits.metadata.held;
    const queued = this.#credits.queuedGrowth;
    if (
      !native &&
      deficit > 0 &&
      this.#flushing.size > 0 &&
      // A flush waiting for its own credit is funding, its writer not open (rules 4/5/7): it may
      // wait for memory this statement holds, so this step does not wait for it.
      queued.ordinary + queued.progress === 0 &&
      !(this.#credits.governor.canAdmitNow?.(deficit, false) ?? true)
    ) {
      // Until the flushes end, or one of them queues growth after all (an open flush whose
      // publication meets pressure unwinds its writer and funds again): then this step stops
      // waiting for it and prepares again, its growth bounded by the governor.
      const listening: { unsubscribe?: () => void } = {};
      const ended = new Promise<void>((resolve) => {
        listening.unsubscribe = this.#credits.onQueuedGrowth(resolve);
        void Promise.allSettled([...this.#flushing.values()]).then(() => {
          resolve();
        });
      }).finally(() => {
        listening.unsubscribe?.();
      });
      // The flushes it waits for count as the owner's (`#flushing`).
      return this.#trackMinimum(
        (signal === undefined ? ended : waitCommandMaintenance(ended, signal)).then(() =>
          this.#prepareMinimum(catalog, signal, includesProgress, holdings, statementWaits),
        ),
        holdings !== undefined,
      );
    }
    // A statement's step carries its statement's holdings: the governor refuses its growth
    // (53200) when it could never be served beside them, the owner's queued growth included.
    const metadata = native
      ? this.#credits.prepareNativeMinimum(headroom, signal, includesProgress, statementWaits)
      : this.#credits.prepareMetadata(headroom, signal, false, holdings, statementWaits);
    if (metadata instanceof Promise) {
      // Only a statement's metadata growth carries its holdings; a native step's is the owner's
      // growth, and its step's credit is reclaimed when it ends.
      const statement = !native && holdings !== undefined;
      return this.#trackMinimum(
        metadata.then(() => {
          if (native) this.#credits.reclaimNativeStep();
        }),
        statement,
      );
    }
    if (native) this.#credits.reclaimNativeStep();
    // A future background merge admits its own complete step after cold readers open.
    return undefined;
  }

  #metadataHeadroom(catalog: Catalog): number {
    // Commit installs these records synchronously after logging. Keep their credit private
    // alongside the next publication step, so DROP/CREATE churn cannot consume that minimum.
    let newBuilds = 0;
    if (catalog !== this.#catalog)
      for (const table of catalog.tables) {
        const committed = this.#catalog.table(table.id);
        for (const index of table.indexes)
          if (!committed?.indexes.some((existing) => existing.id === index.id)) newBuilds++;
      }
    return (
      Math.max(
        this.#minimumMetadata,
        this.#holder?.ftsMutationPrepared === true ||
          (this.#ftsMutations?.appliedLsn ?? 0) > this.#ftsCoveredLsn
          ? FTS_PUBLICATION_MINIMUM_BYTES
          : 0,
      ) +
      newBuilds * PENDING_INDEX_BYTES +
      // A transaction's next rollback pin (`reserveRollback`) is taken from this step's headroom.
      (this.#holder !== null && this.#rollbackSpare === 0 ? pinBytes(STATE_PIN) : 0)
    );
  }

  /**
   * Metadata charged for the state pins a rollback's republications need: one per recorded
   * undo that republishes (a memtable freeze, a table the transaction created, a table it
   * staged), since a live snapshot may keep the pin each republication replaces. `#rollbackSpare`
   * is funded before an action that may record such an undo (`reserveRollback`) and becomes that
   * undo's pin when it is recorded (`assignRollback`); all are freed when the transaction ends.
   * A rollback's republication spends one (`#withRollbackReserve`) and takes nothing back.
   */
  #rollbackSpare = 0;
  #rollbackAssigned = 0;
  /** Tables of the holder's staging that have a rollback pin. */
  readonly #rollbackStaged = new Set<number>();

  #chargeRollbackPin(): void {
    const bytes = pinBytes(STATE_PIN);
    try {
      this.#chargeMetadata(bytes);
    } catch (error) {
      // Refused before the step that would need it: the typed memory refusal (53200).
      if (error instanceof ParseBudgetError) throw new MemtableMemoryError(bytes);
      throw error;
    }
  }

  reserveRollback(): void {
    if (this.#rollbackSpare > 0 || this.#holder === null) return;
    this.#freezing(() => {
      this.#chargeRollbackPin();
    });
    this.#rollbackSpare = pinBytes(STATE_PIN);
  }

  assignRollback(): void {
    if (this.#rollbackSpare === 0) return;
    this.#rollbackSpare = 0;
    this.#rollbackAssigned += 1;
  }

  /** Runs one republication of a rollback on a pin reserved for it. */
  #withRollbackReserve(publish: () => void): void {
    if (this.#rollbackAssigned > 0) {
      this.#rollbackAssigned -= 1;
      this.#chargeMetadata(-pinBytes(STATE_PIN));
    } else if (this.#rollbackSpare > 0) {
      this.#rollbackSpare = 0;
      this.#chargeMetadata(-pinBytes(STATE_PIN));
    }
    publish();
  }

  #releaseRollbackPins(): void {
    const pins = this.#rollbackAssigned + (this.#rollbackSpare > 0 ? 1 : 0);
    this.#rollbackAssigned = 0;
    this.#rollbackSpare = 0;
    this.#rollbackStaged.clear();
    if (pins > 0) this.#chargeMetadata(-pins * pinBytes(STATE_PIN));
  }

  #recalculateMinimum(
    catalog: Catalog,
    signal?: AbortSignal,
    /** For a statement's step (`#statementMinimums`). */
    statement = false,
  ): MaybePromise<void> {
    const state = this.#state;
    const readers = this.#minimumReaders;
    // Calculation may yield; reuse the state's existing pin so publication cannot release
    // its directory buffers until navigation has finished. This takes no new space pin.
    const pin = this.#pinState(state, "write minimum");
    const install = (minimum: WriteStepMinimum): MaybePromise<void> => {
      pin.release();
      if (state !== this.#state || readers !== this.#minimumReaders)
        return this.#recalculateMinimum(catalog, signal, statement);
      this.#minimumMetadata = minimum.metadata;
      this.#minimumState = state;
      this.#minimumCatalog = catalog;
      return;
    };
    let minimum: MaybePromise<WriteStepMinimum>;
    try {
      minimum = writeStepMinimum(
        state,
        catalog,
        this.#space.root?.byteLength ?? 512,
        this.#mergePolicy.fanIn,
        this.#mergeMode !== "off",
        this.#runsByRef,
        this.#mergeReaderBytes,
        () => {
          signal?.throwIfAborted();
          this.#signal?.throwIfAborted();
          if (this.#closed) throw new WritePathClosedError();
          if (this.#recovering) this.#checkOpening();
          else this.#checkReadable();
        },
      );
    } catch (error) {
      pin.release();
      throw error;
    }
    if (minimum instanceof Promise)
      return this.#trackMinimum(
        minimum.then(install, (error: unknown) => {
          pin.release();
          throw error;
        }),
        statement,
      );
    return install(minimum);
  }

  #trackMinimum(run: Promise<void>, statement = false): Promise<void> {
    this.#minimumRuns.add(run);
    if (statement) this.#statementMinimums.add(run);
    void run
      .finally(() => {
        this.#minimumRuns.delete(run);
        this.#statementMinimums.delete(run);
        this.#nativeProgress();
        this.#reclaimable();
        this.#credits.notifyReclaimable();
      })
      .catch(() => undefined);
    return run;
  }

  readonly #ownerHoldings = new Set<() => number>();

  /** The owner registers a permanent grant it keeps beside this engine (scratch control).
   * Returns the unregistration, for when the owner closes that grant. */
  retainOwnerHoldings(bytes: () => number): () => void {
    this.#ownerHoldings.add(bytes);
    return () => this.#ownerHoldings.delete(bytes);
  }

  #unregisterLifetime: (() => void) | null = null;
  readonly #unwatchQuiet: (() => void) | undefined;

  /** Charged until close and never released on a reclaim request (GOVERNOR-WAIT-POLICY,
   * lifetime holdings): the page cache's fixed slabs, permanent storage, the current state's
   * resident metadata and pin; the deletion marks of durable rows, which only a flush folds into
   * bitmaps and which an idle writer's spill does not touch (#70 round 12: a table with no
   * memtable left them, and a request for the whole cap waited on them); the engine's fixed
   * controls on the rows grant; the resident commit
   * writers and the log header on the commit buffers. Only what lives until close, or for as long
   * as the current state needs it, never what a finite holder releases: not run readers or
   * table metadata kept only by older snapshots (they go when those close), FTS mutation entries
   * (metadata reclaim drops them once a publication covers them), pending index records (a
   * publication settles them), pooled arenas (reclaim clears them), memtable content (the idle
   * spill flushes it), or anything a statement, commit, flush or merge holds while it runs. */
  #lifetimeBytes(): number {
    return FIXED_CACHE_BYTES + this.#space.stats.permanentBytes + this.#lifetimeInGrants();
  }

  /** The part of `#lifetimeBytes` charged inside `this.#credits.grants()` (outside caches). */
  #lifetimeInGrants(): number {
    return (
      this.#metadataLifetimeBytes() +
      this.#rowsLifetimeBytes() +
      this.#marksLifetimeBytes() +
      this.#commitsLifetimeBytes() +
      this.#fullHeldBytes()
    );
  }

  /**
   * What full storage (`#stopWriting`) keeps in memory until a reopen: rows
   * no flush will take, acknowledged frames no log holds, and FTS records no publication will
   * cover. Nothing running here gives them back, so a request that fits only without them is
   * refused at once. It fits again once there is room (`grantHoldings.passing`).
   */
  #fullHeldBytes(): number {
    if (this.#full === null || this.#closed) return 0;
    return (
      this.#fullHeldRowBytes() + (this.#ftsMutations?.keptBytes ?? 0) + this.#appender.heldBytes
    );
  }

  #fullHeldRowBytes(): number {
    let total = 0;
    if (this.#full !== null && !this.#closed)
      for (const state of this.#ownedStates())
        for (const memtable of state.view.memtables)
          total += memtable.bytes + memtable.deletions.bytes;
    return total;
  }

  /**
   * The part of `#lifetimeBytes` charged to the metadata account: the current root, the FTS
   * metadata and mutation base, the owned states' metadata and group directories, the run readers
   * the owned states' runs use, the change feed (its base and the rekey history it keeps for live
   * queries; listener cells are their subscribers' holdings) and the current state's pin.
   */
  #metadataLifetimeBytes(): number {
    let metadata =
      (this.#roots.get(this.#root)?.bytes ?? 0) +
      this.#ftsMetadataBytes +
      (this.#ftsMutations === null ? 0 : FTS_MUTATION_BASE_BYTES);
    for (const state of this.#ownedStates())
      metadata += state.metadataBytes + state.view.groups.chargedBytes;
    return (
      metadata +
      this.#lifetimeReaderBytes() +
      (this.#changes === null ? 0 : CHANGE_FEED_BYTES + this.#changes.historyBytes) +
      (this.#currentPin === null ? 0 : (this.#statePins.get(this.#state)?.pin.bytes ?? 0))
    );
  }

  /** An open run reader joined or left `#runReaders`. */
  #runReadersChanged(): void {
    this.#readersVersion++;
    residentChanged();
  }
  #readersVersion = 0;
  /** `#lifetimeReaderBytes` as last summed, and what it was summed from. */
  #readerBytesAt: {
    readonly version: number;
    readonly runs: ReadonlyArray<TableView["runs"]>;
    readonly bytes: number;
  } | null = null;

  /**
   * The bytes of `#lifetimeReaders`. Every admission and every step of the governor's drain asks
   * for it, and a table written under pressure has thousands of small runs: summed each time, it
   * was two thirds of the work of statements beside each other at 24 MiB. A view's runs never
   * change in place, and a reader's bytes are fixed.
   */
  #lifetimeReaderBytes(): number {
    const last = this.#readerBytesAt;
    if (last !== null && last.version === this.#readersVersion && this.#ownsRuns(last.runs)) {
      // Test builds sum it again: a stale figure would refuse, or overcommit, somewhere else.
      if (VERIFY_CACHED_BYTES && last.bytes !== this.#sumLifetimeReaders())
        throw new RangeError("The kept sum of the run readers' bytes is stale");
      return last.bytes;
    }
    const runs: Array<TableView["runs"]> = [];
    for (const state of this.#ownedStates()) runs.push(state.view.runs);
    const bytes = this.#sumLifetimeReaders();
    this.#readerBytesAt = { version: this.#readersVersion, runs, bytes };
    return bytes;
  }
  #sumLifetimeReaders(): number {
    let bytes = 0;
    for (const reader of this.#lifetimeReaders()) bytes += reader.bytes;
    return bytes;
  }
  /** Whether `runs` are those of the owned states' views, in order. */
  #ownsRuns(runs: ReadonlyArray<TableView["runs"]>): boolean {
    let at = 0;
    for (const state of this.#ownedStates()) if (runs[at++] !== state.view.runs) return false;
    return at === runs.length;
  }

  /** The open run readers the owned states' runs use (each once). */
  #lifetimeReaders(): Set<RunReader> {
    const readers = new Set<RunReader>();
    for (const state of this.#ownedStates())
      for (const runs of state.view.runs.values())
        for (const run of runs) {
          const reader = this.#runReaders.get(blobKey(run.entries));
          if (reader !== undefined && !(reader instanceof Promise)) readers.add(reader);
        }
    return readers;
  }

  /**
   * The deletion marks the tables' states keep until a flush folds them (current states, and those
   * a TRUNCATE replaced until they are released), charged to the row
   * account (part of `#lifetimeBytes`): durable rows' (`GroupDeletes`) and the published group
   * sources' (`TableView.groupSources`). An idle writer's spill does not touch them.
   */
  #marksLifetimeBytes(): number {
    let bytes = 0;
    for (const state of this.#ownedStates()) {
      bytes += state.view.groupDeletes.bytes;
      for (const source of state.view.groupSources.values()) bytes += source.deletions.bytes;
    }
    return bytes;
  }

  #mandatoryOwnerBytes(): number {
    let total = FIXED_CACHE_BYTES + this.#space.stats.permanentBytes;
    for (const bytes of this.#ownerHoldings) total += bytes();
    return total;
  }

  /** Non-evictable storage accounts are part of the same compound native owner.
   * Cached pages/foreign read leases remain temporary governor pressure, not this floor. */
  #protectedNativeBytes(headroom?: number): number {
    return (
      this.#credits.nativeProtectedBytes(headroom) +
      FIXED_CACHE_BYTES +
      this.#space.stats.permanentBytes
    );
  }

  #checkNativeStep(owner: object): asserts owner is StatementImpl {
    this.#check();
    if (!(owner instanceof StatementImpl) || this.#holder !== owner.tx)
      throw new TransactionStateError("Foreign native funding statement");
    owner.checkNativeFunding();
  }

  prepareNativeStep(
    owner: StatementImpl,
    bytes: number,
    signal: AbortSignal,
    options?: NativeWriteStepOptions,
  ): Promise<NativeWriteStepBoundary> {
    return this.#nativeSteps.prepare(owner, bytes, signal, options);
  }

  checkNativeStepReady(owner: StatementImpl): void {
    this.#nativeSteps.checkReady(owner);
  }

  closeNativeStep(owner: StatementImpl): Promise<void> {
    return this.#nativeSteps.closeOwner(owner, new TransactionStateError("Native funding closed"));
  }

  /** Only a root whose data/producer leases have retired calls this operation. Relief
   * changes representation, not accepted effects; staging keeps the shared undo exact. */
  async #stabilizeNativeStep(
    owner: object,
    rootBytes: number,
    capacity: number,
    signal: AbortSignal,
  ): Promise<void> {
    // A native root's statement end must never wait while the root holds credit. Once the
    // statement holds FTS-keyed undo, this compound step funds the statement-end FTS minimum
    // beside the root's bytes, against the root's own capacity; ending then finds it held.
    this.#checkNativeStep(owner);
    const holder = owner.tx;
    let funded = false;
    if (!holder.ftsMutationPrepared && this.#ftsRelevant(holder.catalog)) {
      const keyed = owner.needsFtsPreparation();
      if (keyed instanceof Promise ? await keyed : keyed) {
        holder.ftsMutationPrepared = funded = true;
        this.#nativeSteps.changed(true);
      }
    }
    try {
      await this.#stabilizeNativeStepOnce(owner, rootBytes, capacity, signal);
    } catch (error) {
      if (funded) {
        // A refused or cancelled step owns no future FTS step (as in prepareFtsMutation).
        holder.ftsMutationPrepared = false;
        this.#credits.retireMetadataHeadroom(
          Math.max(
            this.#minimumMetadata,
            (this.#ftsMutations?.appliedLsn ?? 0) > this.#ftsCoveredLsn
              ? FTS_PUBLICATION_MINIMUM_BYTES
              : 0,
          ),
        );
      }
      throw error;
    }
  }

  async #stabilizeNativeStepOnce(
    owner: object,
    rootBytes: number,
    capacity: number,
    signal: AbortSignal,
  ): Promise<void> {
    const guard = retryGuard("native step stabilization");
    // The first reader that opened after relief last lowered what this path keeps.
    let later: number | null = null;
    for (;;) {
      guard.retry();
      this.#checkNativeStep(owner);
      signal.throwIfAborted();
      this.#arenaPool.clear();
      const catalog = owner.catalog;
      if (this.#minimumState !== this.#state || this.#minimumCatalog !== catalog)
        await this.#recalculateMinimum(catalog, signal);
      this.#checkNativeStep(owner);
      signal.throwIfAborted();
      const headroom = this.#metadataHeadroom(catalog),
        needed =
          this.#credits.nativeProtectedBytes(headroom) +
          FIXED_CACHE_BYTES +
          this.#space.stats.permanentBytes,
        // What relief cannot lower: the funded row step, the commit window in use, an active
        // merge, the metadata headroom and the cache's fixed slabs (writer floors steps 1-3).
        mandatory =
          FIXED_CACHE_BYTES +
          this.#credits.nativeRowFloorBytes +
          this.#credits.nativeCommitBytes +
          this.#credits.activeMergeBytes +
          headroom;
      if (
        mandatory + rootBytes > capacity &&
        !this.#credits.hasActiveMerge &&
        !this.#credits.hasLoans
      )
        throw new MemoryAdmissionError("native root and writer", mandatory + rootBytes, capacity);
      if (needed + rootBytes <= capacity && !this.#credits.hasLoans) {
        // This route proved the entire root +native compound step fits the same
        // selected capacity. Replenishing its own metadata is part of that step.
        await this.#prepareMinimum(
          catalog,
          signal,
          capacity === this.#credits.governor.capBytes,
          undefined,
          true,
        );
        this.#credits.reclaimNativeStep();
        // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- Native commit/maintenance can acquire a loan across the metadata await.
        if (!this.#credits.metadataReady || this.#credits.hasLoans) continue;
        if (this.#minimumState !== this.#state || this.#minimumCatalog !== owner.catalog) continue;
        if (this.#protectedNativeBytes() + rootBytes <= capacity) return;
        continue;
      }
      // A single relief pass freezes/stages eligible data and drains committed flush
      // work. Zero requests no spare row arena and never admits the root a second time.
      const state = this.#state,
        rows = this.#grant.allocated;
      await this.#relieve(0, undefined, signal);
      this.#checkNativeStep(owner);
      signal.throwIfAborted();
      this.#arenaPool.clear();
      this.#credits.reclaimNativeStep();
      if (state !== this.#state || this.#grant.allocated < rows) {
        later = null;
        continue;
      }

      // Relief may have returned the old metadata forecast. Compare the next
      // complete step, not merely the currently funded (smaller) footprint, or
      // an intrinsic refusal spins forever trying to admit the missing headroom.
      const nextBytes = this.#protectedNativeBytes(this.#metadataHeadroom(owner.catalog));
      if (nextBytes + rootBytes <= capacity && !this.#credits.hasLoans) continue;
      const version = this.#nativeSteps.version;
      later ??= this.shared.readers.next;
      // Rows this statement's own reads borrow stay as long as it waits: only others can leave. A
      // reader that came later holds nothing that relief replaced: it is not waited for, or a
      // stream of them would keep this statement, and the memory it holds, for good.
      if (
        this.shared.readers.countBefore(later) > owner.nativeReaderCount ||
        this.#credits.hasActiveMerge ||
        this.#credits.hasLoans ||
        this.#flushing.size > 0 ||
        this.#stagingRuns.size > 0
      ) {
        // Any of these may be a merge's or a flush's, which may wait for what this root holds.
        await this.#besideOwnWork((ends) => this.#nativeSteps.wait(version, ends), signal);
        continue;
      }
      throw new MemoryAdmissionError("native root and writer", nextBytes + rootBytes, capacity);
    }
  }

  /** Admit the proposed schema before DDL mutates synchronous state/pins. */
  prepareCatalog(catalog: Catalog): MaybePromise<void> {
    const wait = this.#holder?.memoryWait();
    return this.#prepareMinimum(catalog, wait?.signal, false, wait?.holdings, true);
  }

  /** Charges (or returns) resident metadata bytes; async owners handle temporary pressure. */
  #chargeMetadata(bytes: number): void {
    if (bytes < 0) this.#metadataBudget.free(-bytes);
    else if (bytes > 0)
      try {
        if (!this.#metadataBudget.allocate(bytes)) throw new ParseBudgetError(bytes);
      } catch (error) {
        if (!this.#stepPin(bytes)) {
          // A freeze's pin neither the metadata account nor a step's hold can fund: the typed
          // refusal (53200), as a rollback reserve's (`#chargeRollbackPin`). It escaped as an
          // untyped ParseBudgetError from a step's freeze (#89 r3 review P2-1), and from UPDATE's
          // delete half, which freezes before its step's hold (#89 r4 review P2-3).
          if (this.#freeze && error instanceof ParseBudgetError)
            throw new MemtableMemoryError(bytes);
          throw error;
        }
        if (!this.#metadataBudget.allocate(bytes)) throw new ParseBudgetError(bytes);
      }
  }

  /**
   * A transaction's freeze is charging its pins (`reserveRollback`, `liveMemtable`'s publication):
   * refused, the typed 53200, before the freeze's effect; and the only charges `#stepPin` funds,
   * within a step's hold (#89 r3 review P3-4: any charge of one pin could spend them). Replay's
   * freezes keep the metadata retry's `ParseBudgetError`.
   */
  #freeze = false;
  #freezing<T>(charge: () => T): T {
    if (this.#recovering) return charge();
    this.#freeze = true;
    try {
      return charge();
    } finally {
      this.#freeze = false;
    }
  }

  /**
   * A pin an admitted step's freeze needs (its rollback reserve, the new state's pin), funded from
   * the credit its hold keeps for them (`#stepPins`) when the metadata account cannot grow beside
   * a queued admission the step was admitted ahead of. Whether it moved that credit.
   */
  #stepPin(bytes: number): boolean {
    if (!this.#freeze || this.#stepHold === null || this.#stepPins === 0) return false;
    if (bytes > pinBytes(STATE_PIN)) return false;
    const floor = this.#credits.rowWaitFloor;
    if (!this.#credits.governor.transferCredit(this.#grant, this.#metadataBudget.grant, bytes))
      return false;
    this.#stepPins -= 1;
    this.maintenance.stepPins += 1;
    // The hold keeps its floor less the pin moved: the rows the step has appended are in that floor
    // already. Its whole need held again counted them twice, above what the row account holds (#89
    // r3 review P2-2).
    const rows = this.#credits.rows;
    const previous = this.#stepHold;
    this.#stepHold = this.#credits.holdRowsWhileWaiting(
      Math.max(0, floor - bytes - rows.allocated - rows.loaned),
    );
    this.#stepNeedAt = null;
    previous();
    return true;
  }

  /**
   * Removes a dropped table's state: it leaves the engine's tables at once (a flush or merge of it
   * abandons at its publish), and the state without it is published. That state's pin may be
   * refused for metadata (`MetadataPressure`): the previous state, already pinned, stays current
   * and the drop waits in `#droppedStates`, published by the next state that is (any publication,
   * or `#publishDeferred` on a release). Its release work runs once a state without it is current
   * (`#finishDrops`). A refusal is never an unhandled rejection (#77 review P1).
   */
  #dropTableState(tableId: number): void {
    // Its pending index records go at once: they need no pin, and kept through a deferral they
    // would hold the root's LSN back (`#rootLsn`) and stop flushes and the log's recycle (#77 r2
    // review P3).
    for (const [indexId, pending] of this.#pendingIndexes)
      if (pending.tableId === tableId) this.#forgetIndex(indexId);
    const state = this.#tables.get(tableId);
    this.#tables.delete(tableId);
    this.#droppedStates.set(tableId, state);
    this.#publishDeferred();
    // Its builds may have held back other tables' frozen rows, and no write may follow.
    if (!this.#recovering && this.#hasFrozen()) this.#scheduleFlush();
  }

  /** Dropped tables whose state without them is not yet current (`#dropTableState`). */
  readonly #droppedStates = new Map<number, TableState | undefined>();

  /** Whether a published state still has a dropped table or a finalized TRUNCATE's link. */
  #deferred(): boolean {
    return this.#droppedStates.size > 0 || this.#replacedStates.length > 0;
  }

  /**
   * Publishes the state without the dropped tables and the finalized TRUNCATEs' links, if its pin
   * is funded now.
   */
  #publishDeferred(): void {
    if (!this.#deferred() || this.#closed) return;
    try {
      if (this.#beforeDropPublish?.() === true) throw new MetadataPressure(0, 0);
      this.#publishState();
    } catch (error) {
      if (!(error instanceof MetadataPressure)) throw error;
      // Refused for metadata: the retry grows the credit and publishes again (one at a time).
      if (this.#deferredRetry) return;
      const retried = this.#metadataRetry(() => {
        if (this.#deferred() && !this.#closed) this.#publishState();
      });
      if (!(retried instanceof Promise)) return;
      this.#deferredRetry = true;
      void retried.then(
        () => {
          this.#deferredRetry = false;
        },
        (failure: unknown) => {
          this.#deferredRetry = false;
          // Closed meanwhile: nothing to keep. Its growth refused (53200): it stays deferred, and
          // a release wake tries it again (`#retryDeferred`). Else the path fails, typed.
          if ((failure as { sqlState?: string }).sqlState === "53200") return;
          if (!this.#closed) this.#fail(failure);
        },
      );
    }
  }
  #deferredRetry = false;

  /** Pending index builds (tests observe a dropped table's going, never by timing). */
  get pendingIndexBuilds(): number {
    return this.#pendingIndexes.size;
  }

  /** A publication deferred for metadata, tried again on a release (a wake); never throws. */
  #retryDeferred(): void {
    try {
      this.#publishDeferred();
    } catch (error) {
      if (!this.#closed) this.#fail(error);
    }
  }

  /** A state without the dropped tables is current: their release work runs. */
  #finishDrops(): void {
    const dropped = [...this.#droppedStates];
    this.#droppedStates.clear();
    for (const [tableId, state] of dropped) {
      this.#summaries.delete(tableId);
      // Older readers may still read its memtables (ruling 5): their memory goes when they close,
      // and after a flush of the table still writing them (it abandons at its publish). A pending
      // TRUNCATE's replaced states go with it.
      for (let current = state ?? null; current !== null; current = current.pendingTruncate)
        this.#releaseTableState(current);
    }
  }

  /**
   * Removes a dropped table's state once `wait` (the drop's durability) resolves, or now. Never
   * an unhandled rejection: a failure other than the metadata refusal `#dropTableState` defers
   * fails the path, typed (#77 review P1).
   */
  #dropTableStateLater(tableId: number, wait: Promise<unknown> | null): void {
    const drop = () => {
      if (this.#catalog.table(tableId) === undefined && this.#tables.has(tableId))
        this.#dropTableState(tableId);
    };
    if (wait === null) {
      drop();
      return;
    }
    void wait.then(
      () => {
        try {
          drop();
        } catch (error) {
          if (!this.#closed) this.#fail(error);
        }
      },
      // The drop's durability failed: the path has failed already (the appender's failure).
      () => undefined,
    );
  }

  /** The flush writing each table now, if any (a drop releases the table's memory after it). */
  readonly #flushing = new Map<TableState, Promise<void>>();

  addIndexDelta(
    tableId: number,
    indexId: number,
  ): { memtable: Memtable; created: boolean; frozen: Memtable | null } {
    const result = this.liveMemtable(tableId);
    if (!result.memtable.deltas.has(indexId)) result.memtable.addDelta(indexId);
    return result;
  }

  // ── Index builds past their memory bound (write/index-build.ts) ────────────────────────────

  /** Builds neither published nor given back yet: close returns what they hold. */
  readonly #builds = new Set<IndexBuild>();
  /** Settles when the last integrity check asked for has ended (`checkIntegrity`). */
  #checking: Promise<void> = Promise.resolve();

  /** What an index build keeps in memory: an eighth of the cap, at most `INDEX_BUILD_BYTES`. */
  get indexBuildBytes(): number {
    return Math.min(INDEX_BUILD_BYTES, Math.floor(this.#governorCap / 8));
  }

  /**
   * What fills an index of `tableId` from its rows (`IndexFill`). `check` throws once the caller's
   * statement has ended; `wait` is that statement's memory wait (absent in recovery).
   */
  indexFill(
    tableId: number,
    indexId: number,
    seq: number,
    check: () => void = () => undefined,
    wait?: RowsWait,
  ): IndexFill {
    const closing = this.#recovering ? this.#recoverySignal : this.#commitAbort.signal;
    const signal =
      closing === undefined
        ? (wait?.signal ?? new AbortController().signal)
        : wait?.signal === undefined
          ? closing
          : sharedSignal([closing, wait.signal]);
    const verify = () => {
      if (this.#recovering) this.#checkOpening();
      else this.#check();
      check();
    };
    return new IndexFill(
      this.#grant,
      this.indexBuildBytes,
      () => {
        const build = new IndexBuild(tableId, indexId, seq, {
          space: this.#space,
          budget: this.#metadataBudget,
          policy: this.#mergePolicy,
          signal,
          check: verify,
          step: (work) => this.#trackStaging(this.#buildStep(work, wait)),
          preflight: (bytes) => {
            this.#metadataBudget.preflightAllocation(bytes);
          },
        });
        this.#builds.add(build);
        return build;
      },
      (build) => this.#discardBuild(build),
      this.#recovering ? KEY_DELTA_OBJECT_BYTES : 0,
    );
  }

  /** One step of a build: its writer is provisional work, as a flush's is. */
  async #buildStep<T>(work: () => Promise<T>, wait: RowsWait | undefined): Promise<T> {
    const attempt = async () => {
      this.#metadataWriters++;
      try {
        return await work();
      } finally {
        this.#metadataWriters--;
        this.#reclaimable();
      }
    };
    // Recovery keeps the state pin its steps prepaid (`#replayStep`) in the metadata headroom.
    if (this.#recovering) return await this.#metadataRetry(attempt, this.#recoverySignal);
    return await this.#metadataAsync(attempt, wait?.signal, true, wait?.holdings);
  }

  /** Gives back a build's memory and extents: no view can read its runs (any more). */
  #discardBuild(build: IndexBuild): Promise<void> {
    return this.#trackStaging(
      build.discard().finally(() => {
        this.#builds.delete(build);
      }),
    );
  }

  /** `#discardBuild` once no older reader can use the runs, whose open readers go with them. */
  #releaseBuild(build: IndexBuild): void {
    const runs = build.runs;
    this.#holdRelease(
      () => {
        this.#dropRunReaders(runs);
        void this.#discardBuild(build);
      },
      () => (this.#builds.has(build) ? build.heldBytes + this.#runReaderBytes(runs) : 0),
      "resident",
    );
  }

  /**
   * Puts a finished build's runs in its table's view, under every later entry of the index: the
   * live memtable freezes, and a rowless frozen one after it holds the build's place
   * (`Memtable.built`). Undone by `undoFreeze`, as a freeze is.
   */
  installBuild(build: IndexBuild): { created: Memtable; frozen: Memtable | null } {
    const state = this.#tables.get(build.tableId);
    if (state === undefined) throw new RangeError(`Table ${String(build.tableId)} has no state`);
    const memtables = state.view.memtables;
    const last = memtables[memtables.length - 1];
    const def = this.#def(build.tableId);
    let dropped: Memtable | null = null;
    const base =
      this.#recovering && last?.state === "live" && this.#isEmptyMemtable(last)
        ? ((dropped = last), memtables.slice(0, -1))
        : memtables;
    const prev = base[base.length - 1];
    const created = new Memtable(
      build.tableId,
      prev === undefined ? state.nextRowId : Math.max(state.nextRowId, prev.rowIdEnd),
      def.schemaVersion,
      def.columns,
      [],
      this.#grant,
      this.#memtableRows,
      this.#arenaPool,
    );
    created.firstReader = this.shared.readers.next;
    created.state = "frozen";
    created.built = build;
    const frozen = dropped === null && last?.state === "live" ? last : null;
    if (frozen !== null) {
      frozen.state = "frozen";
      frozen.measure();
    }
    try {
      this.#freezing(() => {
        this.#setView(state, {
          ...state.view,
          runs: withBuiltRuns(new Map(state.view.runs), [created]),
          memtables: [...base, created],
        });
      });
    } catch (error) {
      if (frozen !== null) frozen.state = "live";
      throw error;
    }
    if (dropped !== null) this.#dropMemtable(dropped);
    if (frozen !== null && !this.#recovering) this.#scheduleFlush();
    return { created, frozen };
  }

  /**
   * Freezes the committed live memtable after an index build's of the same commit: a commit flushes
   * whole, so the build's runs could not go to a root before it.
   */
  #freezeBuildTail(state: TableState): boolean {
    const memtables = state.view.memtables;
    const last = memtables[memtables.length - 1];
    if (
      last?.state !== "live" ||
      last.visibleRows(MAX_LSN) < last.rowCount ||
      !memtables.some((memtable) => memtable.built !== null && memtable.state !== "published")
    )
      return false;
    last.state = "frozen";
    last.measure();
    this.#setView(state, { ...state.view });
    return true;
  }

  /**
   * Bytes charged for the current generation's resident metadata: the root, every table's
   * directory state, and the opened runs' resident parts.
   */
  get residentMetadataBytes(): number {
    let total =
      (this.#roots.get(this.#root)?.bytes ?? 0) +
      this.#pendingIndexes.size * PENDING_INDEX_BYTES +
      this.#ftsMetadataBytes +
      (this.#ftsMutations?.bytes ?? 0);
    for (const state of this.#ownedStates())
      total += state.metadataBytes + state.view.groups.chargedBytes;
    // The resident parts of the index runs opened (fences, block refs, Bloom filters).
    for (const reader of this.#runReaders.values())
      if (!(reader instanceof Promise)) total += reader.bytes;
    return total;
  }

  #releaseRoot(root: ManifestRoot): void {
    const entry = this.#roots.get(root);
    if (entry === undefined) return;
    entry.refs -= 1;
    if (entry.refs > 0) return;
    this.#roots.delete(root);
    this.#chargeMetadata(-entry.bytes);
  }

  /** A write state now holds its root and every table's directory chunks (one reference each). */
  #retainState(state: WriteState): void {
    const root = this.#roots.get(state.root);
    if (root !== undefined) root.refs += 1;
    for (const view of state.tables.values())
      for (const each of linkedViews(view)) each.groups.retain();
  }

  /**
   * What pins of `states` keep from release (`Shared.blockedStateBytes`): each pinned non-current
   * state's space pin, root, group directories and chunks, each object once, except what the
   * current state references (the writer keeps it whatever readers do).
   */
  #blockedStateBytes(states: Iterable<WriteState>): number {
    const current = this.#state;
    // One state (a view's): memoized while no state is pinned or released and the current state
    // stays (#71 r8 perf). A directory's and a chunk's charges are fixed once retained.
    // Read once: the caller may pass any iterable, an iterator included (#71 r9 review P3).
    const list: readonly WriteState[] = Array.isArray(states)
      ? (states as readonly WriteState[])
      : [...states];
    const one = list.length === 1 ? (list[0] ?? null) : null;
    if (one !== null) {
      if (this.#stateBytesMemo.version !== this.#stateBytesVersion)
        this.#stateBytesMemo = { version: this.#stateBytesVersion, bytes: new Map() };
      const known = this.#stateBytesMemo.bytes.get(one);
      if (known !== undefined && !VERIFY_CACHED_BYTES) return known;
      const bytes = this.#stateBytesOf([one], current);
      // Test builds read it again on every hit: a memo kept past a change throws.
      if (known !== undefined && known !== bytes) throw new StalePinFigureError(known, bytes);
      this.#stateBytesMemo.bytes.set(one, bytes);
      return bytes;
    }
    return this.#stateBytesOf(list, current);
  }

  /** Bumped whenever a state is pinned or released, or the current state changes. */
  #stateBytesVersion = 0;
  #stateBytesMemo: { version: number; readonly bytes: Map<WriteState, number> } = {
    version: -1,
    bytes: new Map(),
  };

  #stateBytesOf(states: Iterable<WriteState>, current: WriteState): number {
    // Pins of the current state keep nothing a reader returns: no directory scan for them.
    const pinned: WriteState[] = [];
    for (const state of states)
      if (state !== current && this.#statePins.has(state)) pinned.push(state);
    if (pinned.length === 0) return 0;
    const currentDirs = new Set<object>();
    const currentChunks = new Set<object>();
    for (const view of current.tables.values())
      for (const each of linkedViews(view)) {
        currentDirs.add(each.groups);
        for (const chunk of each.groups.chunks) currentChunks.add(chunk);
      }
    const seen = new Set<object>();
    let bytes = 0;
    const count = (object: object, charge: number) => {
      if (seen.has(object)) return;
      seen.add(object);
      bytes += charge;
    };
    const currentRootPin = this.#rootPins.get(current.root)?.pin;
    for (const state of pinned) {
      const held = this.#statePins.get(state);
      if (held === undefined) continue;
      const rootPin = this.#rootPins.get(state.root)?.pin;
      if (rootPin !== undefined && rootPin !== currentRootPin) count(rootPin, rootPin.bytes ?? 0);
      const root = this.#roots.get(state.root);
      if (root !== undefined && state.root !== current.root) count(root, root.bytes);
      // A TRUNCATE's replaced views stay reachable through `replaced` (`linkedViews`).
      for (const view of state.tables.values())
        for (const { groups } of linkedViews(view)) {
          if (!currentDirs.has(groups)) count(groups, groups.charge);
          for (const chunk of groups.chunks)
            if (!currentChunks.has(chunk)) count(chunk, chunk.charge);
        }
    }
    return bytes;
  }

  /** The last holder of `state` is gone. */
  #releaseState(state: WriteState): void {
    for (const view of state.tables.values())
      for (const each of linkedViews(view)) each.groups.release();
    this.#releaseRoot(state.root);
  }

  /** Total bytes of every table's memtables (live, frozen, retained). */
  #memtableBytes(): number {
    let total = 0;
    for (const state of this.#ownedStates())
      for (const memtable of state.view.memtables) total += memtable.bytes;
    return total;
  }

  /** The cap on memtable bytes across tables: a quarter of the memory cap, at least 16 MiB. */
  get #memtableCap(): number {
    return Math.max(16 * 1024 * 1024, Math.floor(this.#governorCap / 4));
  }

  /**
   * Ensures the write path's grant can take `bytes` more memtable memory before an insert
   * (ruling 6): grows the grant, and when the governor refuses, freezes the largest live
   * memtables and flushes committed rows or stages pending rows. Recomputes capacity growth
   * after relief so a small next batch never carries the old arena's resize estimate. Throws
   * `MemtableMemoryError` when nothing more can be freed.
   */
  admit(
    bytes: number,
    growth?: () => number,
    wait?: RowsWait,
    rows?: number,
    token?: object,
  ): MaybePromise<void> {
    // This step owns the hold, its pins and its need's record until `stepStored` (`#step`).
    const step = token ?? {};
    this.#step = step;
    // The pins its freezes need beyond what the metadata step prepays: for each memtable its rows
    // may open, its rollback reserve and the new state's pin, held with its rows (`#stepPin`).
    // `#insertRows` opens at most ceil(rows ÷ `#memtableRows`) memtables, each with the new state's
    // pin, and reserves a rollback pin on a round only once the previous reserve was assigned to a
    // memtable it opened: a first round that continues the transaction's memtable reserves one the
    // next round then uses. Two per memtable opened, exactly (#89 r3 review P3-1: the `+ 1` held
    // two spare pins; an instrumented count over 604 steps never exceeded this, and met it in 479).
    this.#stepExecutionPins = rows === undefined ? 0 : 2 * Math.ceil(rows / this.#memtableRows);
    this.#stepPins = this.#stepExecutionPins;
    // The step's rows are held from here to its last allocation (`stepStored`): a growth its
    // relief or its wait is granted lands in the row account, and the drain that granted it may
    // serve a queued admission whose reclaim would take them back before the append (G1). Until
    // relief has run, only the idle credit already held: the full need would count the rows of a
    // memtable relief is about to flush beside the step's, in the writer's minimum, and refuse
    // the metadata minimum as above the cap.
    this.#holdStep(bytes, growth, true);
    let admitted: MaybePromise<void>;
    try {
      const prepared = this.#prepareMinimum(undefined, wait?.signal, false, wait?.holdings, true);
      admitted =
        prepared instanceof Promise
          ? this.#admitAfterMinimum(prepared, bytes, growth, step, wait)
          : this.#heldRows(bytes, growth, step);
      // Funded at once: `#funded` held its full need in the same turn.
      if (!(admitted instanceof Promise)) return admitted;
    } catch (error) {
      this.stepStored();
      throw error;
    }
    // One continuation for both outcomes, as main's one `catch` (#89 r6 review P3-2: four chained
    // promises per step). Relief could not free enough: with the statement's holdings, wait for
    // the rest in the governor rather than refuse (a finite holder, another connection's read, may
    // hold it). A failure ends the step's hold (a superseded step's ends nothing of the current's).
    const holdings = wait?.holdings;
    const failed = (error: unknown): never => {
      this.stepStored(step);
      throw error;
    };
    return admitted.then(
      () => {
        this.#rearm(bytes, growth, step);
      },
      (error: unknown) => {
        if (holdings === undefined || !(error instanceof MemtableMemoryError)) return failed(error);
        return this.#waitForRows(bytes, growth, holdings, wait?.signal, step).then(() => {
          this.#rearm(bytes, growth, step);
        }, failed);
      },
    );
  }

  /**
   * The step's hold once its asynchronous admission resolves: its need again, as the step will
   * charge it after relief (`growth` is recomputed), unless the turn that funded it held it on the
   * state still published (`#stepNeedAt`, dropped by a publication). A hold that throws is
   * released with the step (#89 r2 review P3-2: left set, it kept the row account's idle credit
   * from reclaim).
   */
  #rearm(bytes: number, growth: (() => number) | undefined, step: object): void {
    try {
      this.#current(step);
      if (this.#stepNeedAt?.held !== true) this.#holdStep(bytes, growth);
    } catch (error) {
      this.stepStored(step);
      throw error;
    }
  }

  /**
   * The step that owns the hold, its pins and its need's record, from its `admit` to its
   * `stepStored`. A statement rolled back while its step waited (at any await, without an abort:
   * `rollback-at-await.test.ts`) left that step's admission running; once served, it used and
   * replaced the next step's hold and record, read that step's need, and ended its hold in flight,
   * so the next step was refused 53200 where main writes it (#89 r6 review P2-2). Each continuation
   * of a step now checks that it is still the current one (`#current`) before it holds, records or
   * takes credit, and a superseded one fails with its ended statement's error. The caller names
   * the step (`admit`'s `token`): a statement rolled back after its step was admitted, before it
   * stored its rows, reached `stepStored` after the next step began and ended that one's hold.
   */
  #step: object | null = null;

  #current(step: object): void {
    if (this.#step !== step) throw new TransactionStateError("The statement is ended");
  }

  /**
   * The admitted step's rows, kept from reclaim until it has stored them (`stepStored`): between
   * the admission and the append, a queued admission's reclaim took them back, and the step was
   * refused part way for rows it had been admitted (R* PR 3a, G1).
   */
  #stepHold: (() => void) | null = null;

  /**
   * Pins a step's freezes may still need beyond its metadata step's (`admit`): their credit is
   * held with its rows, and a pin the metadata account cannot grow for beside a queued admission
   * is moved from it (`#stepPin`; #89 r2 review P2-2, G2: a step crossing memtables was refused
   * part way beside a queued request, 346 bytes, although it completes alone).
   */
  #stepPins = 0;
  /** What the mutation needs when it starts. Relief may spend fallback pins to freeze live
   * memtables, but the final quote must fund the mutation's full quota again. */
  #stepExecutionPins = 0;
  /** The step's rows and its full execution pin quota, quoted before the mutation starts. */
  #stepNeed(bytes: number, growth: (() => number) | undefined): number {
    return bytes + (growth?.() ?? 0) + this.#stepExecutionPins * pinBytes(STATE_PIN);
  }

  #holdStep(bytes: number, growth: (() => number) | undefined, heldOnly = false): void {
    if (!heldOnly) {
      this.#holdNeed(this.#stepNeed(bytes, growth), true);
      return;
    }
    // Its idle credit, if any, before the need: none idle holds nothing, and `growth` (the step's
    // columns walked) is not evaluated for it (#89 r4 review P3-1).
    const rows = this.#credits.rows;
    const idle = Math.max(0, rows.held - rows.allocated - rows.loaned);
    if (idle === 0) {
      this.#holdNeed(0);
      return;
    }
    const full = this.#stepNeed(bytes, growth);
    this.#holdNeed(Math.min(full, idle));
    this.#stepNeedAt = { need: full, held: false };
  }

  /**
   * The step's need as last evaluated on the state still published (`#publishState` drops it), and
   * whether the step's hold is that full need: `#funded`'s headroom check reuses the need `admit`'s
   * idle-credit hold evaluated, and `admit`'s re-arm is skipped when the turn that funded the step
   * held its full need. `growth` reads only the live memtable, and every freeze,
   * relief and staging publishes a new state, so a step funded at once walks its columns once, as
   * on main (#89 r4 review P2-1: twice, the SQL 64-row upsert +5% to +8%; #89 r5: the re-arm after
   * an asynchronous minimum walked them again for every step, the 1-row write INSERT +4%).
   */
  #stepNeedAt: {
    readonly need: number;
    readonly held: boolean;
  } | null = null;

  #holdNeed(need: number, full = false): void {
    const previous = this.#stepHold;
    this.#stepHold = this.#credits.holdRowsWhileWaiting(need);
    this.#stepNeedAt = full ? { need, held: true } : null;
    if (full) this.#stepPins = this.#stepExecutionPins;
    previous?.();
  }

  /**
   * The step's rows: funded (`#admitRows`), its relief run under the idle-credit hold `admit`
   * took, and its full need held in the same turn as the headroom check that funds them, once
   * relief has run (`#funded`), so no queued admission is served between the two. Held through
   * relief, the full need counted beside the memtable relief flushes in the writer's minimum, and
   * a flush whose metadata had to grow was refused as above the cap and failed the write path
   * (#89 r2 review P1). Held only once `admit` resumes, a queued admission served by relief's last
   * drain reclaimed the rows first (H7).
   */
  #heldRows(bytes: number, growth: (() => number) | undefined, step: object): MaybePromise<void> {
    return this.#admitRows(bytes, growth, undefined, step);
  }

  /** Whether the step's rows fit now (`#headroom`); for a step (`admit`), its full need is then
   * held in the same turn. */
  #funded(bytes: number, growth: (() => number) | undefined, step?: object): boolean {
    if (step !== undefined) this.#current(step);
    // A step's need is evaluated once for both (#89 r4 review P3-1: `growth` ran for each), and
    // once with `admit`'s hold while nothing was published between (`#stepNeedAt`).
    const known = this.#stepNeedAt;
    this.#stepNeedAt = null;
    const need =
      step === undefined
        ? bytes + (growth?.() ?? 0)
        : (known?.need ?? this.#stepNeed(bytes, growth));
    if (!this.#headroom(need)) return false;
    if (step !== undefined) this.#holdNeed(need, true);
    return true;
  }

  /**
   * Holds `bytes` more beside the admitted step's hold, or beside a native command's prepared row
   * step (`WriteCredits.extendRowStep`), when the governor grants them at once: never a wait, so
   * a live re-key capture (`#reserveRekeys` in write/transaction.ts) can skip its work if they do
   * not fit now. False when they do not fit now, or no step is admitted.
   */
  reserveBeside(bytes: number): boolean {
    if (bytes <= 0) return true;
    this.#check();
    if (this.#stepHold === null) return this.#credits.extendRowStep(bytes);
    const rows = this.#credits.rows;
    const held = Math.max(0, this.#credits.rowWaitFloor - rows.allocated - rows.loaned);
    if (!this.#headroom(held + bytes)) return false;
    const previous = this.#stepHold;
    this.#stepHold = this.#credits.holdRowsWhileWaiting(held + bytes);
    this.#stepNeedAt = null;
    previous();
    return true;
  }

  /**
   * Admits the step `step` of `bytes` rows when the row account has them, or grows by them at once:
   * false otherwise, and beside another step. It neither waits nor relieves (nothing is flushed,
   * reclaimed or taken from the other accounts), as its caller does without the memory: the chunks
   * of a statement's foreign-key actions (`#takeScratch` in write/transaction.ts). Held to
   * `stepStored`, as `admit`'s.
   */
  admitAtOnce(bytes: number, step: object): boolean {
    this.#check();
    if (this.#step !== null) return false;
    const rows = this.#credits.rows;
    const missing = bytes - (rows.held - rows.allocated - rows.loaned);
    if (missing > 0 && !rows.tryGrow(missing)) return false;
    this.#step = step;
    this.#holdNeed(bytes);
    return true;
  }

  /** Test observation only: an admitted step's rows are held (`admit` to `stepStored`). */
  get stepHeld(): boolean {
    return this.#stepHold !== null;
  }

  stepStored(step?: object): void {
    // A superseded step's end ends nothing of the current step's (#89 r6 review P2-2).
    if (step !== undefined && this.#step !== step) return;
    this.#step = null;
    const release = this.#stepHold;
    this.#stepHold = null;
    this.#stepPins = 0;
    this.#stepExecutionPins = 0;
    this.#stepNeedAt = null;
    release?.();
  }

  /**
   * Runs a write-path row read (`readRows` / `segment.deletions`) on the writer's row account
   * (`this.#grant`). The uncontended fast path runs synchronously/directly with zero extra
   * admission overhead; on a budget refusal (`ReadDeniedError`, `PageBudgetError`,
   * `ParseBudgetError`) it obtains row-account headroom (immediate grow / arena-pool clear /
   * idle-forecast transfer, then session-tier admission carrying the statement's `holdings` and
   * `signal`) while protecting the acquired headroom from reclaim until the retry runs, returns
   * any extra unused credit on exit, and surfaces genuine cap exhaustion as a typed
   * `MemoryAdmissionError` (53200).
   */
  readWithBudget<T>(
    read: (checkKnown?: () => void) => MaybePromise<T>,
    wait?: RowsWait,
    knownBytes?: () => number,
  ): MaybePromise<T> {
    const checkKnown =
      knownBytes === undefined
        ? undefined
        : () => {
            const overflow = this.#knownReadOverflow(knownBytes, wait?.holdings);
            if (overflow !== null) throw overflow;
          };
    const attempt = (): MaybePromise<T> => read(checkKnown);
    const verifyKnown = (value: T): T => {
      checkKnown?.();
      return value;
    };
    try {
      const result = attempt();
      if (!(result instanceof Promise)) return verifyKnown(result);
      return result.then(verifyKnown, (error: unknown) => {
        if (!isBudgetRefusal(error)) throw error;
        return this.#retryReadWithBudget(attempt, error, wait, knownBytes).then(verifyKnown);
      });
    } catch (error) {
      if (!isBudgetRefusal(error)) throw error;
      return this.#retryReadWithBudget(attempt, error, wait, knownBytes).then(verifyKnown);
    }
  }

  /**
   * Maximum row-read working set an ordinary request can fit beside registered lifetime holdings,
   * the calling statement's own active grants (counted once on underlying `GrantImpl`s), and the
   * writer's non-reclaimable metadata floors (`readRetainedBytes`: staying metadata allocations
   * and `openMetadataFloorBytes`; resident memtable rows can flush and idle commit/merge credit is
   * transferable via `fundFromIdle`). All of these remain charged on an idle database too.
   */
  #readAdmits(holdings: (() => WaitingHoldings) | undefined): number {
    const governor = this.#credits.governor;
    const usable = governor.capBytes - governor.reserveBytes - (governor.permanentBytes ?? 0);
    let statementOwn = 0;
    if (holdings !== undefined) {
      try {
        statementOwn = governor.grantsHeldBytes?.(holdings().grants) ?? 0;
      } catch {
        statementOwn = 0;
      }
    }
    const writerRetained = this.#credits.readRetainedBytes(this.#stayingMetadataBytes());
    return Math.max(0, usable - statementOwn - writerRetained);
  }

  /**
   * Returns a deterministic admission error when `knownBytes()` (strict lower bound from
   * `KnownReadBytes`) exceeds `#readAdmits(holdings)`, independent of whether `PageCache` was warm
   * or cold.
   */
  #knownReadOverflow(
    knownBytes: () => number,
    holdings: (() => WaitingHoldings) | undefined,
  ): MemoryAdmissionError | null {
    let known: number;
    try {
      known = knownBytes();
    } catch {
      return null;
    }
    if (known <= 0) return null;
    const admits = this.#readAdmits(holdings);
    if (!(known > admits)) return null;
    return deterministicAdmissionError(
      "write path row read",
      known,
      admits,
      "reads more rows at once than the memory cap admits: plan smaller batches",
    );
  }

  /**
   * A row read's refusal, deterministic (`overCap`) when what the read is known to hold at once
   * (`knownBytes`, a strict lower bound: `KnownReadBytes`) exceeds `#readAdmits(holdings)` (the
   * cap less reserve, registered lifetime holdings, the statement's own active grants, and the
   * writer's non-reclaimable open-transaction metadata headroom). Every other refusal is returned
   * as is.
   */
  #readRefusal(
    error: unknown,
    knownBytes: (() => number) | undefined,
    holdings: (() => WaitingHoldings) | undefined,
  ): unknown {
    if (!(error instanceof MemoryAdmissionError) || error.overCap || knownBytes === undefined)
      return error;
    return this.#knownReadOverflow(knownBytes, holdings) ?? error;
  }

  async #retryReadWithBudget<T>(
    read: () => MaybePromise<T>,
    firstError: PageBudgetError | ReadDeniedError | ParseBudgetError,
    wait?: RowsWait,
    knownBytes?: () => number,
  ): Promise<T> {
    const signal = wait?.signal;
    const holdings = wait?.holdings;
    const governor = this.#credits.governor;
    const guard = retryGuard("write path row read");
    const freeNow = () => Math.max(0, this.#grant.held - this.#grant.allocated);
    const refusalOf = (
      error: PageBudgetError | ReadDeniedError | ParseBudgetError,
    ): MemoryAdmissionError =>
      new MemoryAdmissionError(
        "write path row read",
        Math.max(1, error.bytes),
        this.governorFree(),
        "was refused memory for its read: retry once memory is free",
      );

    const beforeHeld = this.#grant.held;
    let hold: (() => void) | null = null;
    const setHold = (bytes: number): void => {
      if (this.#stepHold !== null) return;
      const previous = hold;
      hold = this.#credits.holdRowsWhileWaiting(bytes);
      previous?.();
    };
    const clearHold = (): void => {
      const release = hold;
      hold = null;
      release?.();
    };

    let lastError: PageBudgetError | ReadDeniedError | ParseBudgetError = firstError;
    let floor = freeNow();
    let target = floor + Math.max(1, firstError.bytes);
    let capped = false;
    let clampedForFloor = false;
    let extraCreditHeld = false;
    let countedWait = false;

    try {
      for (;;) {
        signal?.throwIfAborted();
        this.#check();
        guard.round(this.#grant.held);

        // 1. Obtain at least `target` free bytes in `this.#grant`:
        //    first via immediate headroom (`tryGrow` + `#arenaPool.clear()` + `fundFromIdle`),
        //    then via session-tier admission bounded by `holdings` and `signal` (never holding
        //    back new admissions behind the writer's own credit, and immediately refusing 53200
        //    on genuine cap exhaustion).
        if (this.#headroom(target)) {
          extraCreditHeld = true;
        } else if (holdings === undefined) {
          const reclaimed = (await this.#grant.reclaimRoom?.(target, signal)) ?? false;
          signal?.throwIfAborted();
          this.#check();
          if (!reclaimed && !this.#headroom(target))
            throw this.#readRefusal(refusalOf(lastError), knownBytes, holdings);
          extraCreditHeld = true;
        } else {
          const deficit = target - freeNow();
          if (deficit > 0) {
            // Keep our existing idle row credit from being reclaimed for this admission itself.
            setHold(freeNow());
            let credit: Grant | undefined;
            try {
              if (!countedWait) {
                countedWait = true;
                this.maintenance.rowWaits += 1;
              }
              credit = await this.#admitBeside("write path row read", deficit, holdings, signal);
            } catch (error) {
              if (error instanceof MemoryAdmissionError) {
                // If an estimate overshot usable capacity, clamp once to the maximum that fits
                // when it still strictly exceeds `floor`; otherwise the cap is genuinely exhausted.
                const overflow = Math.max(1, error.bytes - Math.max(0, error.capacity));
                const fits = target - overflow;
                if (!clampedForFloor && fits > floor && fits < target) {
                  capped = true;
                  clampedForFloor = true;
                  target = fits;
                  continue;
                }
              }
              throw this.#readRefusal(error, knownBytes, holdings);
            }
            try {
              signal?.throwIfAborted();
              this.#check();
              const incoming = credit === undefined ? 0 : credit.held - credit.allocated;
              // Protect the transferred credit BEFORE `credit.close()` drains the governor.
              setHold(freeNow() + incoming);
              if (credit === undefined || !governor.transferCredit(credit, this.#grant, incoming))
                throw new Error("Admitted row-read credit was not transferred");
              extraCreditHeld = true;
            } finally {
              credit?.close();
            }
          }
        }

        // Hold acquired headroom against reclaim while the retry runs.
        const available = freeNow();
        const allocatedBefore = this.#grant.allocated;
        setHold(available);

        // 2. Retry the read.
        try {
          const result = read();
          return result instanceof Promise ? await result : result;
        } catch (error) {
          if (!isBudgetRefusal(error)) throw error;
          lastError = error;
          const afterFree = freeNow();
          // If earlier segments cached their GroupRoot during the failed attempt (`allocated`
          // increased), those bytes stay held and are not re-allocated on retry; `afterFree` is
          // the transient headroom that was insufficient for the remaining work.
          floor =
            this.#grant.allocated > allocatedBefore
              ? afterFree
              : Math.max(floor, available, afterFree);
          clampedForFloor = false;
          const asked = floor + Math.max(1, error.bytes);
          target = capped ? asked : Math.max(floor * 2, asked);
        }
      }
    } finally {
      clearHold();
      if (extraCreditHeld && !this.#closed) {
        const keep = Math.max(beforeHeld, this.#credits.nativeRowFloorBytes);
        releaseIdle(this.#grant, keep);
      }
    }
  }

  /**
   * One admission of a write path wait (`#retryReadWithBudget`, `#waitForRows`) for `bytes`,
   * carrying the statement's `holdings`: served once finite holders release, refused (53200) when
   * no finite holder's release could ever serve it (GOVERNOR-WAIT-POLICY point 5, `#breakKnots`),
   * cancelled with the statement.
   *
   * The governor's refusal is only as exact as every holder's figure. Three gaps were found here
   * (60 rows of 5 MiB at the default cap, then `UPDATE t SET n = n + 1`): an earlier UPDATE's
   * rollback pin in the same transaction (now in `#stayingMetadataBytes`), the idle credit the
   * storage space's startup budget kept after `checkIntegrity` (now returned on a reclaim request,
   * native-boot.ts), and an open live query's per-subscription records, which nothing evicts (now
   * counted as staying: `EvictableCache.pinnedBytes`). A wait that a gap would leave without end is
   * refused by the governor's quiet watch (`MemoryGovernor.watchQuiet`).
   */
  async #admitBeside(
    label: string,
    bytes: number,
    holdings: () => WaitingHoldings,
    signal: AbortSignal | undefined,
  ): Promise<Grant | undefined> {
    const [grant] = await this.#credits.governor.admitGroup({
      label,
      grants: [{ label, minimumBytes: bytes, spillable: false }],
      holdings,
      ...(signal === undefined ? {} : { signal }),
    });
    return grant;
  }

  /**
   * Waits for the rows a step needs beyond what relief freed, as an ordinary admission carrying
   * the statement's holdings: refused (53200, before the step's effect) when it could never be
   * served beside them (GOVERNOR-WAIT-POLICY point 5), else served once finite holders release,
   * and cancelled with the statement. Not holder growth: a reader's own growth (its read steps,
   * the writer metadata it opens run readers with) is served before it, and a query waits for
   * an admission holding nothing (rule 2), so no reader waits on it. Its credit then moves to
   * the row account.
   */
  async #waitForRows(
    bytes: number,
    growth: (() => number) | undefined,
    holdings: () => WaitingHoldings,
    signal: AbortSignal | undefined,
    step: object,
  ) {
    const governor = this.#credits.governor;
    this.maintenance.rowWaits += 1;
    const guard = retryGuard("write path memtable wait");
    {
      for (;;) {
        signal?.throwIfAborted();
        this.#check();
        this.#current(step);
        const need = this.#stepNeed(bytes, growth);
        if (this.#headroom(need)) {
          // Held in the turn that found it fits, as `#funded` does (#89 r3 review P3-2: on the first
          // round only `admit`'s idle-credit hold covered it until the re-arm, microtasks later).
          this.#holdStep(bytes, growth);
          return;
        }
        // Progress: the free row credit it reached (it rises as the waits are served).
        guard.round(this.#grant.held - this.#grant.allocated);
        // The rows it holds stay while it waits, and after, until it stores them (the step's
        // hold, `admit`): reclaim for this very admission must not return them (it did, and the
        // step asked again forever), nor a later admission's before the append (G1).
        this.#holdNeed(need);
        const free = this.#grant.held - this.#grant.allocated;
        let credit: Grant | undefined;
        try {
          credit = await this.#admitBeside("write path memtable", need - free, holdings, signal);
        } catch (error) {
          // Rows a snapshot kept came back while it waited: they are this step's credit now, and
          // it asks again for what it still lacks.
          if (
            error instanceof MemoryAdmissionError &&
            !this.#closed &&
            this.#grant.held - this.#grant.allocated > free
          )
            continue;
          throw error;
        }
        try {
          this.#check();
          // Served after its statement ended and a later step began: the credit is closed, and
          // the later step's hold stays its own.
          this.#current(step);
          if (
            credit === undefined ||
            !governor.transferCredit(credit, this.#grant, credit.held - credit.allocated)
          )
            throw new Error("Admitted memtable credit was not transferred");
        } finally {
          credit?.close();
        }
      }
    }
  }

  /** Root has retired producer/image borrows before this cancellable native prepayment.
   * The returned reservation survives reclaim while the root decodes its one row. */
  async reserveCommandRows(
    bytes: number,
    growth: () => number,
    signal: AbortSignal,
  ): Promise<PreparedWriteCredit> {
    signal.throwIfAborted();
    await this.#prepareMinimum(undefined, signal, false, undefined, true);
    // The rows this step is admitted stay out of reclaim until `protectRows` installs its floor:
    // a drain the growth's own close starts may ask the row account to reclaim, and would take
    // back the idle bytes just grown (an untyped "Prepared row progress must already be
    // admitted", council R3).
    const keep = this.#credits.holdRowsWhileWaiting(bytes + WRITE_ROW_STEP_BYTES + growth());
    try {
      try {
        await this.#admitRows(bytes + WRITE_ROW_STEP_BYTES, growth, signal);
      } catch (error) {
        if (!(error instanceof MemtableMemoryError)) throw error;
        // Relief has already staged releasable native rows. A competing root may still own
        // ordinary capacity; wait in FIFO order with this command's cancellation signal.
        await this.#credits.growTo(
          this.#grant,
          this.#grant.allocated + this.#grant.loaned + bytes + WRITE_ROW_STEP_BYTES + growth(),
          signal,
          false,
          true,
        );
      }
      this.#check();
      signal.throwIfAborted();
      return this.#credits.protectRows(bytes + growth());
    } catch (error) {
      keep();
      this.#credits.reclaimRows();
      throw error;
    } finally {
      keep();
    }
  }

  #admitAfterMinimum(
    prepared: Promise<void>,
    bytes: number,
    growth: (() => number) | undefined,
    step: object,
    wait?: RowsWait,
  ): Promise<void> {
    return prepared.then(
      () => this.#heldRows(bytes, growth, step),
      (error: unknown) => {
        if (!(error instanceof MemoryAdmissionError)) throw error;
        this.#current(step);
        this.#freezeOversizedLive();
        const candidates = this.#stageCandidates();
        if (candidates === null || !this.#canAttemptStage(candidates)) throw error;
        return this.#stage(candidates, wait?.signal).then(() => {
          this.#current(step);
          const retry = this.#prepareMinimum(undefined, wait?.signal, false, wait?.holdings, true);
          return retry instanceof Promise
            ? retry.then(() => this.#heldRows(bytes, growth, step))
            : this.#heldRows(bytes, growth, step);
        });
      },
    );
  }

  /** The frozen bytes a transaction may keep resident before its memtables stage eagerly. */
  #eagerStageBytes(): number {
    return FROZEN_MEMTABLE_CAP_BYTES;
  }

  /** Minimum live memtable size that `#freezeOversizedLive()` will freeze on real growth pressure. */
  #oversizedLiveBytes(): number {
    return Math.min(FROZEN_MEMTABLE_CAP_BYTES, Math.floor(this.#governorCap / 8));
  }

  /** Whether `#shouldStageEagerly` could answer true: every unstaged frozen memtable counted, a
   * superset of the candidates it is given. */
  #frozenPastBound(): boolean {
    if (this.#memtableRows < MEMTABLE_ROWS) return true;
    const cap = this.#eagerStageBytes();
    let total = 0;
    for (const state of this.#tables.values())
      for (const memtable of state.view.memtables)
        if (memtable.state === "frozen" && memtable.staged === null) {
          total += memtable.bytes;
          if (total >= cap) return true;
        }
    return false;
  }

  #shouldStageEagerly(candidates: ReadonlyMap<TableState, readonly Memtable[]>): boolean {
    if (this.#memtableRows < MEMTABLE_ROWS) return true;
    const cap = this.#eagerStageBytes();
    let total = 0;
    for (const list of candidates.values())
      for (const memtable of list) {
        total += memtable.bytes;
        if (total >= cap) return true;
      }
    return false;
  }

  /** Freezes a bulk live memtable (`rowCount >= 64`) of the open transaction whose bytes exceed
   * `#eagerStageBytes()`, invoked only after another grant in the statement actually had a growth
   * refused (so ordinary writes never fragment memtables or inflate bytes written). */
  #freezeOversizedLive(): boolean {
    const tx = this.#holder;
    if (tx === null || tx.undo.length === 0 || this.#recovering || this.#closed) return false;
    const cap = this.#oversizedLiveBytes();
    if (this.#grant.allocated < cap) return false;
    let froze = false;
    for (const state of this.#tables.values()) {
      if (state.pendingTruncate !== null) continue;
      const last = state.view.memtables[state.view.memtables.length - 1];
      if (last?.state !== "live" || last.staged !== null || last.rowCount < 64 || last.bytes < cap)
        continue;
      const epoch = tx.memtableCatalogEpoch.get(last);
      if (epoch === undefined || epoch < 0) continue;
      const committed = this.#catalog.table(state.tableId);
      const now = tx.catalog.table(state.tableId);
      if (
        committed === undefined ||
        now?.schemaVersion !== committed.schemaVersion ||
        committed.indexes.some((index) => !now.indexes.some((other) => other.id === index.id))
      )
        continue;
      const currentEpoch = tx.tableCatalogEpoch.get(state.tableId) ?? 0;
      const firstStaged = state.view.memtables.find((m) => m.staged !== null);
      if (firstStaged !== undefined) {
        const stagedEpoch = tx.memtableCatalogEpoch.get(firstStaged);
        if (stagedEpoch !== epoch || stagedEpoch !== currentEpoch) continue;
      }
      if (!this.#flushable(state, state.flushedThroughLsn)) continue;
      const mixedCommittedTail =
        last.visibleRows(MAX_LSN) > 0 && last.visibleRows(MAX_LSN) < last.rowCount;
      if (!mixedCommittedTail && !this.#stageable(tx, last)) continue;
      last.state = "frozen";
      last.measure();
      try {
        this.#freezing(() => {
          this.#setView(state, { ...state.view });
        });
        froze = true;
      } catch {
        last.state = "live";
      }
    }
    return froze;
  }

  #admitRows(
    bytes: number,
    growth?: () => number,
    signal?: AbortSignal,
    step?: object,
  ): MaybePromise<void> {
    signal?.throwIfAborted();
    this.#check();
    // Freeze & stage a bulk oversized live memtable ONLY when another grant in this statement
    // actually had a growth refused since our last admission (e.g. expression OutputArena hitting
    // pressure on a wide statement); ordinary writes with zero refused growths take the untouched
    // path with zero fragmentation or extra bytes written.
    const tx = this.#holder;
    const refusedNow = this.#governor.refusedGrowths ?? 0;
    const noteRefused = () => {
      if (tx !== null) tx.seenRefusedGrowths = this.#governor.refusedGrowths ?? 0;
    };
    const finishAfterStage = (): MaybePromise<void> => {
      if (this.#funded(bytes, growth, step)) {
        noteRefused();
        return undefined;
      }
      return this.#relieve(bytes, growth, signal, step).finally(noteRefused);
    };
    const afterStageRefusal = (error: unknown): MaybePromise<void> => {
      if (!this.#isStageMemoryRefusal(error)) throw error;
      return finishAfterStage();
    };
    if (tx !== null && refusedNow !== tx.seenRefusedGrowths) {
      tx.seenRefusedGrowths = refusedNow;
      if (this.#freezeOversizedLive()) {
        const pressured = this.#stageCandidates();
        if (pressured !== null && this.#canAttemptStage(pressured))
          return this.#stage(pressured, signal).then(finishAfterStage, afterStageRefusal);
      }
    }
    // Stage eagerly only when unstaged frozen rows exceed the memory bound (or reduced memtable
    // tuning is active), or while there is still room to stage them; otherwise keep them resident
    // while funded and stage lazily on pressure.
    const last = this.#stageBeforeRoomEnds(bytes, growth);
    const eager = last || this.#frozenPastBound() ? this.#stageCandidates() : null;
    if (eager !== null && (last || this.#shouldStageEagerly(eager)) && this.#canAttemptStage(eager))
      return this.#stage(eager, signal).then(finishAfterStage, afterStageRefusal);
    if (this.#funded(bytes, growth, step)) {
      noteRefused();
      return;
    }
    const stage = eager ?? this.#stageCandidates();
    if (stage !== null && this.#canAttemptStage(stage))
      return this.#stage(stage, signal).then(finishAfterStage, afterStageRefusal);
    return this.#relieve(bytes, growth, signal, step).finally(noteRefused);
  }

  #tryGrowRows(bytes: number): boolean {
    const before = this.#governor.refusedGrowths ?? 0;
    const grew = this.#grant.tryGrow(bytes);
    if (!grew && this.#holder !== null) {
      const delta = (this.#governor.refusedGrowths ?? 0) - before;
      if (delta > 0) this.#holder.seenRefusedGrowths += delta;
    }
    return grew;
  }

  #headroom(bytes: number): boolean {
    const free = this.#grant.held - this.#grant.allocated;
    if (free >= bytes || this.#tryGrowRows(bytes - free)) return true;
    this.#arenaPool.clear();
    const reclaimed = this.#grant.held - this.#grant.allocated;
    if (reclaimed >= bytes || this.#tryGrowRows(bytes - reclaimed)) return true;
    // No free memory left: the owner's own idle commit and merge forecasts fund its rows
    // (as `WriteCredits.growTo` does before a wait) rather than refusing beside them.
    return this.#credits.fundFromIdle(this.#grant, this.#grant.allocated + bytes);
  }

  /** `step`: an admitted step's (`#funded`: its full need held once its rows fit). */
  async #relieve(
    bytes: number,
    growth?: () => number,
    signal?: AbortSignal,
    step?: object,
  ): Promise<void> {
    // Past 8 attempts, relief goes on while an attempt froze something; it ends, because each
    // attempt that goes on froze a non-empty live memtable and none gains rows while relief runs
    // (the one writer waits here). Stopped at 8, a step whose relief was spread over more than 16
    // live memtables waited in the governor for memory relief would free (#89 r8 review P2-1:
    // 40 of 128 KiB, stalled while the other holder kept its memory; main the same).
    let froze = 1;
    for (let attempt = 0; attempt < 8 || froze > 0; attempt++) {
      signal?.throwIfAborted();
      const live = [...this.#tables.values()]
        .map((state) => state.view.memtables[state.view.memtables.length - 1])
        .filter(
          (memtable): memtable is Memtable => memtable?.state === "live" && memtable.rowCount > 0,
        )
        .sort((a, b) => b.bytes - a.bytes);
      // A refused pin stops the freezing, not the relief: what was frozen before it is staged and
      // flushed as usual, and the refusal is thrown only when that did not fund the step. Thrown at
      // once, it left the frozen memtable with no flush, and the step waited in the governor for
      // memory its own flush would free (#89 r6 review P2-1: stalled, then 53200, where it writes
      // in 56 ms without the refusal). Thrown only when this attempt froze nothing: when what it
      // froze did not fund the step, the next attempt freezes the rest, the refused memtable
      // first; thrown after one attempt, the step waited in the governor for memory relief would
      // free (#89 r7 review P2-1: stalled while the other holder kept its memory).
      let refused: unknown = null;
      froze = 0;
      for (const memtable of live.slice(0, 2)) {
        const state = need(this.#tables.get(memtable.tableId));
        memtable.state = "frozen";
        // Its pin, as a step's freeze's: funded within a step's hold (`#stepPin`), else the typed
        // refusal (53200) with the memtable live again and the previous state still published. It
        // escaped as an untyped ParseBudgetError (#89 r4 review P2-2).
        try {
          this.#freezing(() => {
            this.#setView(state, { ...state.view });
          });
        } catch (error) {
          memtable.state = "live";
          refused = error;
          break;
        }
        froze++;
      }
      // A byte-limited live memtable may freeze before its row limit, including pending
      // transaction rows. Freezing is representation-only; row/delta undo still names it,
      // and staging remaps those records before releasing their native buffers.
      const stage = this.#stageCandidates();
      if (stage !== null && this.#canAttemptStage(stage)) {
        try {
          await this.#stage(stage, signal);
        } catch (error) {
          if (!this.#isStageMemoryRefusal(error)) throw error;
        }
      }
      signal?.throwIfAborted();
      this.#scheduleFlush();
      const observe = step === undefined ? null : WritePathImpl.observeRelief;
      observe?.(
        need(step),
        [...this.#tables.values()]
          .filter((state) => state.view.memtables.some((memtable) => memtable.state === "frozen"))
          .map((state) => state.tableId),
      );
      try {
        if (signal) {
          // These operations own only committed data/log work. They remain owned by the
          // write path when this command cancels; no command buffer/undo is abandoned.
          await this.#commandLogMaintenance.wait(() => this.#appender.flush(), signal);
        } else await this.#appender.flush();
        await this.#awaitFlushes(signal);
      } finally {
        observe?.(need(step), null);
      }
      this.#check();
      if (this.#funded(bytes, growth, step)) return;
      if (refused !== null && froze === 0)
        throw refused instanceof Error
          ? refused
          : new Error("Relief's freeze was refused", { cause: refused });
    }
    // The whole charge the step asked: its base and its growth, recomputed as last tried.
    throw new MemtableMemoryError(
      bytes + (growth?.() ?? 0),
      Math.max(0, this.#grant.held - this.#grant.allocated),
    );
  }

  /** What stays held while a statement waits: all the open one keeps, or the writer's alone. */
  #keptWhileWaiting(): WaitingHoldings {
    return this.#holder?.keptWhileWaiting() ?? { grants: [], lent: this.writerHoldings() };
  }

  #awaitFlushes(signal: AbortSignal | undefined): Promise<void> {
    return this.#awaitOwnWork(this.#flushes, signal);
  }

  /** `#besideOwnWork` for `work` of the writer's own: its flushes, its merges, a spill. */
  async #awaitOwnWork(work: Promise<unknown>, signal: AbortSignal | undefined): Promise<void> {
    const settled = work.then(() => undefined);
    await this.#besideOwnWork((ends) => waitCommandMaintenance(settled, ends), signal);
  }

  /**
   * A statement's `wait` for the writer's own work. That work may have to grow its memory: when
   * the governor says the growth can never be served beside what the statement keeps, or beside a
   * parked cursor (`ownerWorkBlocked`), for `QUIET_TICKS` ticks without progress, the statement is
   * refused (53200) rather than left waiting for work that waits for it. The work stays queued and
   * runs once the statement unwinds or the cursor ends. The ticks let work that is only writing
   * end first: another growth of the owner's may be the one that is blocked. `applies`: whether
   * the wait is for the writer's own work now.
   */
  async #besideOwnWork(
    wait: (signal: AbortSignal) => Promise<void>,
    signal: AbortSignal | undefined,
    applies: () => boolean = () => true,
  ): Promise<void> {
    const governor = this.#credits.governor;
    const refused = ownedController();
    const linked = linkSignals(signal === undefined ? [refused.signal] : [signal, refused.signal]);
    const operations = operationsOf(this.#session);
    // Storage at work is progress too; a flush that computes counts as running (`workRunning`).
    const read = () => (governor.progressStamp ?? 0) + operations.moved;
    let stamp = read(),
      quiet = 0;
    const unwatch = governor.waitForWork?.({
      label: "write path wait",
      applies,
      bytes: () => this.#credits.queuedGrowth.ordinary + this.#credits.queuedGrowth.progress,
      refuse: (error) => {
        refused.abort(error);
      },
    });
    const timer = setInterval(() => {
      const last = stamp;
      stamp = read();
      try {
        const error =
          stamp === last && operations.inFlight === 0 && applies()
            ? governor.ownerWorkBlocked?.(this.#credits.holderChain, this.#keptWhileWaiting())
            : null;
        if (error == null) quiet = 0;
        else if (++quiet >= QUIET_TICKS) refused.abort(error);
      } catch (error) {
        refused.abort(error);
      }
    }, QUIET_TICK_MS);
    (timer as { unref?: () => void }).unref?.();
    try {
      await wait(linked.signal);
    } finally {
      unwatch?.();
      clearInterval(timer);
      linked.release();
    }
  }

  // ── Public API ───────────────────────────────────────────────────────────────────────────

  get appliedLsn(): number {
    return this.#appender.lastLsn;
  }

  get durableLsn(): number {
    return this.#appender.durableLsn;
  }

  get failure(): Error | null {
    return this.#failure ?? this.#appender.failure;
  }

  get storageFull(): StoreQuotaError | null {
    return this.#full;
  }

  get unsavedCommits(): StoreQuotaError | null {
    return this.#appender.unsaved ? this.#full : null;
  }

  /** Calls refused because storage is full: whether someone waits for room, or nobody does. */
  get refusedWrites(): number {
    return this.#refusedWrites;
  }

  /** Bytes the checks for room (`probeStorage`) have written, at most, successful or not. */
  get probedBytes(): number {
    return this.#probedBytes;
  }

  /** Nothing may be written or published any more: the path failed, or its storage is full. */
  get #halted(): boolean {
    return this.failure !== null || this.#full !== null;
  }

  /** Before every step that writes. */
  #check(): void {
    this.#checkReadable();
    if (this.#full !== null) {
      this.#refusedWrites += 1;
      throw this.#full;
    }
  }

  /** Throws what a write would now fail with; counts as one that was refused (`refusedWrites`). */
  checkWritable(): void {
    this.#check();
  }

  /** Before a read: full storage does not stop it (access/write-path.ts "Full storage"). */
  #checkReadable(): void {
    if (this.#closed) throw new WritePathClosedError();
    const failure = this.failure;
    if (failure !== null) throw failure;
  }

  /**
   * After a commit's frames are in the log. Storage that is full by now, or a close, stops what
   * comes after them, not them: the log may still store them, so the commit takes effect in memory
   * like any other and only its receipt says whether it is stored. "Nothing was stored" here could
   * be untrue at the next open. A failed path's own error already says that nobody knows.
   */
  #checkAppended(): void {
    const failure = this.failure;
    if (failure !== null) throw failure;
  }

  /** Recovery, before the appender exists. */
  #checkOpening(): void {
    const failure = this.#failure ?? this.#full;
    if (failure !== null) throw failure;
  }

  /**
   * What stops the write path, whichever work met it. Refused space freezes it (`#stopWriting`); any
   * other failure is sticky and only a reopen ends it. What a frozen path's stopped work still
   * throws is a consequence, not a second failure, unless the log's outcome became unknown or
   * ownership was lost.
   */
  #fail(error: unknown): void {
    const unknown = error instanceof WritePathFailedError;
    const refusal = unknown ? null : quotaRefusal(error);
    if (refusal !== null) this.#stopWriting(refusal);
    else if (this.#full === null || unknown || error instanceof OwnershipLostError)
      this.#failure ??= typedFailure(error);
  }

  /**
   * What a call reports when it threw `error`: the refusal, once full storage stopped it. The step
   * that met it is often not the call's own, and later steps throw what that led to. A failure of
   * the path (a commit whose outcome is unknown) stays what it is.
   */
  #reasonFor(error: unknown): unknown {
    if (this.failure !== null || error instanceof WritePathFailedError) return error;
    if (quotaRefusal(error) !== null) this.#fail(error);
    return this.#full ?? error;
  }

  /**
   * The browser refused space (access/write-path.ts "Full storage"). From here on nothing is
   * written, published or freed through this path, so what is stored stays exactly as a crash at
   * this moment would leave it, and every state a snapshot can pin stays readable. Writers get
   * the refusal, those already waiting (for the slot, for memory only a flush frees) included.
   */
  #stopWriting(refusal: StoreQuotaError): void {
    if (this.#full !== null || this.#closed) return;
    const full = writesRefused(refusal);
    this.#full = full;
    this.#space.refuse?.(refusal);
    if (this.#idleTimer !== null) clearTimeout(this.#idleTimer);
    this.#idleTimer = null;
    if (this.#compactionTimer !== null) clearTimeout(this.#compactionTimer);
    this.#compactionTimer = null;
    this.#nativeSteps.cancel(full);
    this.#commitAbort.abort(full);
    for (const waiter of this.#queue.splice(0)) waiter.reject(full);
    this.#onStorageFull?.(full);
  }

  onStorageFull(listener: (refusal: StoreQuotaError) => void): void {
    this.#onStorageFull = listener;
    if (this.#full !== null) listener(this.#full);
  }

  /**
   * Asks the browser for room again: settles the log, stores what relaxed commits acknowledged
   * before the refusal, then writes past the end of the stored data as many bytes as the unflushed
   * rows take (within `ROOM_PROBE_MIN_BYTES` and `ROOM_PROBE_MAX_BYTES`) and gives them back.
   * Resolves when all of it fitted: a reopen can then go on writing. Rejects with the refusal
   * otherwise, and nothing changed.
   */
  async probeStorage(): Promise<void> {
    if (this.#full === null) return;
    this.#checkReadable();
    this.#probedBytes += this.#appender.unsavedBytes;
    await this.#appender.recover();
    const bytes = Math.min(
      ROOM_PROBE_MAX_BYTES,
      Math.max(
        ROOM_PROBE_MIN_BYTES,
        Math.ceil(this.#memtableBytes() / ROOM_PROBE_BLOCK_BYTES) * ROOM_PROBE_BLOCK_BYTES,
      ),
    );
    const start = Math.ceil((await this.#session.dataLength()) / DATA_ALIGN) * DATA_ALIGN;
    const block = new Uint8Array(ROOM_PROBE_BLOCK_BYTES);
    let refused = false;
    try {
      // The last block first: where a file is charged by its length, too little room shows at once.
      for (let at = bytes - block.length; at >= 0; at -= block.length) {
        this.#checkReadable();
        await this.#session.writeData(start + at, block);
        this.#probedBytes += block.length;
        await yieldTask();
      }
      await this.#session.flushLog();
    } catch (error) {
      refused = true;
      throw error;
    } finally {
      if (!this.#closed) {
        if (refused) await this.#appender.recover();
        await this.#session.releaseData([{ offset: start, length: bytes }]);
      }
    }
  }

  /** The committed catalog visible at `lsn` (≥ the root's global LSN). */
  #catalogAt(lsn: number): Catalog {
    for (let k = this.#catalogHistory.length - 1; k >= 0; k--) {
      const entry = this.#catalogHistory[k];
      if (entry !== undefined && entry.lsn <= lsn) return entry.catalog;
    }
    return this.#baseCatalog;
  }

  /**
   * After a publication: every table's root is the published one (a root may reconcile a table it
   * did not otherwise change, review B3-p2b-3 C3), so later publications build on what is durable.
   */
  #adoptTableRoots(root: ManifestRoot): void {
    // Each entry goes to the generation the root carried for it, fixed at its cut: never to a
    // state a TRUNCATE made since (#88 review: a sibling's root reattached retired storage).
    const carried = this.#carriersBy.get(root);
    if (carried === undefined) throw new TypeError("An adopted root must name its carriers");
    for (const table of root.tables) {
      const state = carried.states.get(table.tableId);
      if (state === undefined) continue;
      // Construction is provisional; only this post-publication adoption installs it.
      state.root = table;
      state.flushedThroughLsn = Math.max(state.flushedThroughLsn, table.flushedThroughLsn);
    }
    this.#rootGenerations.clear();
    for (const [tableId, generation] of carried.generations)
      this.#rootGenerations.set(tableId, generation);
    const ftsCovered = this.#ftsCoveredBy.get(root);
    if (ftsCovered !== undefined) {
      this.#ftsCoveredLsn = Math.max(this.#ftsCoveredLsn, ftsCovered);
      this.#ftsMutations?.covered(this.#ftsCoveredLsn);
    }
    this.maintenance.buildsSettled += this.#settles.get(root) ?? 0;
    this.#unclaimedReclaimPending = false;
    const drained = this.#drainedBy.get(root);
    if (drained !== undefined) {
      const gone = new Set(drained);
      this.#pendingRetire = this.#pendingRetire.filter((extent) => !gone.has(extent));
    }
    // An index build a durable table checkpoint covers has its entries in that table's runs.
    for (const [indexId, pending] of this.#pendingIndexes) {
      const table = root.tables.find((candidate) => candidate.tableId === pending.tableId);
      if (
        (pending.droppedAt !== null && root.globalLsn >= pending.droppedAt) ||
        (table !== undefined &&
          table.flushedThroughLsn >= pending.lsn &&
          (table.keyIndex?.indexId === indexId ||
            table.secondaryIndexes.some((index) => index.indexId === indexId)))
      )
        this.#forgetIndex(indexId);
    }
  }

  /** Forgets catalog history a root at `globalLsn` covers. */
  #pruneCatalogs(globalLsn: number): void {
    let last = -1;
    for (let k = 0; k < this.#catalogHistory.length; k++)
      if ((this.#catalogHistory[k]?.lsn ?? Infinity) <= globalLsn) last = k;
    if (last < 0) return;
    this.#baseCatalog = (this.#catalogHistory[last] as { catalog: Catalog }).catalog;
    this.#catalogHistory.splice(0, last + 1);
  }

  pin(options: PinOptions = {}): SnapshotImpl {
    this.#checkReadable();
    const applied = this.appliedLsn;
    let bound = this.durability === "strict" ? this.durableLsn : applied;
    // Once storage is full, a strict commit above the durable LSN was refused: never raised to.
    if (options.atLeastLsn !== undefined && (this.#full === null || this.durability !== "strict"))
      bound = Math.max(bound, Math.min(options.atLeastLsn, applied));
    return new SnapshotImpl({
      state: this.#state,
      bound,
      observedLsn: bound,
      catalog: this.#catalogAt(bound),
      shared: this.shared,
      label: options.label ?? "read",
      statementView: false,
    });
  }

  #internalSnapshot(): SnapshotImpl {
    return new SnapshotImpl({
      state: this.#state,
      bound: MAX_LSN,
      // Internal: never delivered, so it observes nothing a client could wait for.
      observedLsn: 0,
      catalog: this.#catalog,
      shared: this.shared,
      label: "write path",
      statementView: false,
    });
  }

  /** The writer slot is held (by a transaction or by maintenance). */
  get #slotBusy(): boolean {
    return this.#holder !== null || this.#maintenanceHolds || this.#claimed;
  }

  /** A writer that has its turn and waits on backpressure holds the slot already. */
  #claimed = false;

  /** Writers waiting now for the slot (`begin`); one at the turnstile is not one of them. */
  get waitingWriters(): number {
    return this.#queue.length;
  }

  #checkNotClosing(): void {
    if (this.#drainingClose || this.#closed) throw new WritePathClosedError();
  }

  async begin(options: BeginOptions = {}): Promise<TransactionImpl> {
    this.#checkNotClosing();
    this.#check();
    // A new transaction holds nothing yet: past continuous writers, a waiting new admission may
    // close the turnstile (bounded fairness, GOVERNOR-WAIT-POLICY).
    // A writer that keeps credit while it waits (`holdsCredit`) skips it: a request may wait for
    // that credit, and the turnstile would wait for that request.
    const gate =
      options.holdsCredit === true ? null : this.shared.governor.turnstile?.(options.signal);
    if (gate !== null && gate !== undefined) await gate;
    // Beside a recycle or a compaction that holds the slot: that is the writer's own work too.
    if (this.#slotBusy || this.#queue.length > 0)
      await this.#besideOwnWork(
        (ends) => this.#takeSlot("writer", ends),
        options.signal,
        () => this.#maintenanceHolds,
      );
    else await this.#takeSlot("writer", options.signal);
    try {
      this.#checkNotClosing();
      this.#check();
      await this.#prepareMinimum(this.#catalog, options.signal, false, undefined, true);
      options.signal?.throwIfAborted();
      this.#checkNotClosing();
      this.#check();
      // Backpressure: frozen memtables awaiting publication past their cap, or memtables across
      // every table past theirs, make writers wait (ruling 6). None of it needs the slot.
      // Every round changes state or ends the wait, and yields a task (review B3-p2b-3 C1): a
      // commit spanning memtables can only flush whole, so when the boundary is blocked by the
      // live memtable that commit continues into, that (committed) tail is frozen too.
      // At tight caps (<= 24 MiB), when a table with variable-length columns holds committed
      // memtables >= `#eagerStageBytes()` and governor headroom is tight (< 3 MiB, with no
      // external holder holding memory), freeze and flush them before the next statement's
      // SELECT/expression phase runs so wide writes do not starve OutputArena.
      const hasVarlenCommittedMemtables = () => {
        if (
          this.#governorCap > 22 * 1024 * 1024 ||
          this.#memtableBytes() < this.#oversizedLiveBytes() ||
          this.governorFree() >= 3 * 1024 * 1024
        )
          return false;
        let hasVarlen = false;
        for (const state of this.#tables.values()) {
          if (
            state.view.memtables.length > 0 &&
            this.#catalog.table(state.tableId)?.columns.some((c) => layoutOf(c.type) === "varlen")
          ) {
            hasVarlen = true;
            break;
          }
        }
        if (!hasVarlen) return false;
        const writerHeld =
          this.#credits.rows.held +
          this.#credits.metadata.held +
          this.#credits.commits.held +
          this.#credits.merge.held +
          this.#credits.activeMergeBytes +
          this.#credits.ownerHoldingsBytes +
          this.#space.stats.cache.residentBytes;
        return this.#governor.usedBytes <= writerHeld + 512 * 1024;
      };
      while (this.#frozenBytes() > FROZEN_MEMTABLE_CAP_BYTES || hasVarlenCommittedMemtables()) {
        if (this.#nextFlushReady() === null) {
          // A freeze's state pin waits for its metadata (#freezeBlockingTails / #freezeBuilds).
          const froze = this.#metadataRetry(
            () => {
              if (this.#freezeBlockingTails() || this.#freezeBuilds()) return true;
              if (!hasVarlenCommittedMemtables()) return false;
              let frozeLive = false;
              for (const state of this.#tables.values()) {
                if (this.#liveContent(state) === null) continue;
                this.#freezeLive(state);
                frozeLive = true;
              }
              return frozeLive;
            },
            options.signal,
            true,
          );
          if (!(froze instanceof Promise ? await froze : froze)) break;
        }
        const before = this.#flushProgress();
        this.#scheduleFlush();
        await this.#awaitOwnWork(this.#waitFlushStep(), options.signal);
        await yieldTask();
        this.#checkNotClosing();
        this.#check();
        if (this.#flushProgress() === before) break;
      }
      if (this.#memtableBytes() > this.#memtableCap)
        await this.#relieve(0, undefined, options.signal);
      // Level-0 runs past their stall bound make writers wait for merges (merges never wait on
      // writers, so this cannot deadlock).
      // The wait is on a real signal (one merge step) with a task yield per round, and ends
      // when no merge is left that could reduce the count (review B3-p2b-2 B2).
      while (this.#mergeMode === "auto" && this.#levelZeroMax() >= this.#stallRuns) {
        if (this.#nextMerge() === null) break;
        this.#scheduleMerge();
        await this.#awaitOwnWork(this.#waitMergeStep(), options.signal);
        await yieldTask();
        this.#checkNotClosing();
        this.#check();
      }
      this.#checkNotClosing();
      this.#check();
    } catch (error) {
      this.#claimed = false;
      this.#reclaimable();
      // The turn ends here (cancelled, or refused while it waited for backpressure): reported as
      // any turn's end is, so the turnstile sees the writer idle (#77 review P2).
      this.#endTurn();
      throw error;
    }
    this.#claimed = false;
    this.#reclaimable();
    const tx = new TransactionImpl(this, this.appliedLsn);
    tx.seenRefusedGrowths = this.#governor.refusedGrowths ?? 0;
    this.#holder = tx;
    // GOVERNOR-WAIT-POLICY point 6, checked: no other holder chain grows while this is open.
    this.#credits.holderChain.transactionOpen = true;
    return tx;
  }

  /** Waits (FIFO) until the slot is free; the caller takes it before its next await. */
  /**
   * Takes the slot for a writer (`claimed`, until its transaction exists) or for maintenance:
   * at once when it is free and nobody waits, else in FIFO order. The hand-off claims the slot for
   * the next waiter in the same step that frees it, so nothing can take it between (a writer and a
   * recycle both holding it would deadlock: the recycle defers the writer's commit frames).
   */
  async #takeSlot(kind: "writer" | "maintenance", signal?: AbortSignal): Promise<void> {
    const take = () => {
      if (kind === "writer") this.#claimed = true;
      else this.#maintenanceHolds = true;
    };
    if (!this.#slotBusy && this.#queue.length === 0) {
      take();
      return;
    }
    if (signal?.aborted === true) {
      const reason: unknown = signal.reason;
      throw reason instanceof Error ? reason : new Error("Aborted", { cause: reason });
    }
    // The waiter's listener goes on the caller signal's owned signal (next/signals.ts), and is
    // removed when the slot is handed over (#84 round 3 review, P2: a successful hand-off left it
    // on the caller's signal, which kept every closed write path reachable while the signal
    // lived, 32 paths and 256 listeners on one caller).
    const owned = ownedOrNone(signal);
    await new Promise<void>((resolve, reject) => {
      const cancel = (): void => {
        const index = this.#queue.indexOf(waiter);
        if (index >= 0) {
          this.#queue.splice(index, 1);
          const reason: unknown = signal?.reason;
          reject(reason instanceof Error ? reason : new Error("Aborted", { cause: reason }));
        }
      };
      // Every way out removes the listener: the hand-off, and a close's rejection (#84 round 4
      // review: closing with queued writers left 56 listeners and every closed path reachable).
      const waiter = {
        resolve: () => {
          owned?.removeEventListener("abort", cancel);
          resolve();
        },
        reject: (error: Error) => {
          owned?.removeEventListener("abort", cancel);
          reject(error);
        },
        take,
      };
      this.#queue.push(waiter);
      owned?.addEventListener("abort", cancel, { once: true });
    });
  }

  /**
   * Ends a turn of the writer slot (a writer's, or maintenance's: a log recycle): frees the slot
   * and reports the end to the governor's turnstile (`MemoryGovernor.writerTurnEnded`), idle when
   * nobody waits for the slot it passes on (the next holder is installed only once it resumes).
   * Every place that frees the slot goes through here, so no end goes unreported (#77 r3 review
   * P1: a recycle freed it silently, and the turnstile stayed closed behind an unrelated read).
   */
  #endTurn(): void {
    const idle = this.#queue.length === 0;
    this.#passSlot();
    this.shared.governor.writerTurnEnded?.(idle);
    if (idle) this.#scheduleGroupCompaction();
  }

  /** Frees the slot and hands it to the next waiter, claimed for it in the same step. */
  #passSlot(): void {
    const next = this.#queue.shift();
    if (next === undefined) return;
    next.take();
    next.resolve();
  }

  beginSequenceReset(
    owner: object,
    sequenceId: number,
    start: bigint,
    emit = true,
  ): TxSequenceOverlay | undefined {
    return this.sequences.beginTxReset(owner, sequenceId, start, emit);
  }

  undoSequenceReset(sequenceId: number, previous: TxSequenceOverlay | undefined): void {
    this.sequences.undoTxReset(sequenceId, previous);
  }

  txSequenceResets(): ReadonlyArray<{
    readonly sequenceId: number;
    readonly reservedThrough: bigint;
  }> {
    return this.sequences.txResetEffects();
  }

  transactionSequences(owner: object): SequenceAccess {
    return this.sequences.forTransaction(owner);
  }

  release(tx: TransactionImpl): void {
    if (this.#holder !== tx) return;
    this.sequences.clearTxResets();
    // Staging a commit did not claim (a rollback, or a commit that failed before its frame).
    const staging = this.#txStaging.get(tx);
    if (staging !== undefined) {
      this.#txStaging.delete(tx);
      this.#dropStaging(staging);
    }
    if (
      tx.ftsEffect !== null &&
      this.#ftsPending?.transaction === tx.ftsEffect.transaction &&
      this.#ftsPending.lsn === 0
    )
      this.#ftsUnclaimed = true;
    this.#releaseRollbackPins();
    this.#holder = null;
    this.#credits.holderChain.transactionOpen = false;
    this.#reclaimable();
    // Background growth that waited beside it is decided again (`WriteCredits.growTo`).
    if (this.#credits.queuedBackground > 0) this.#runningWorkEnded();
    this.#endTurn();
    // A frozen memtable may have waited for this writer's pending rows.
    if (this.#hasFrozen()) this.#scheduleFlush();
  }

  /** A value that changes whenever a flush makes progress (see the flush loop's invariant). */
  #flushProgress(): string {
    return `${String(this.publications)}:${String(this.maintenance.flushesAbandoned)}:${String(this.durableLsn)}`;
  }

  /**
   * Whether `state`'s committed live memtable shares an LSN boundary with its preceding frozen
   * memtables, preventing `#nextFlush()` from flushing those frozen memtables on their own.
   */
  #isBlockingTail(state: TableState): boolean {
    if (this.#catalog.table(state.tableId) === undefined || state.pendingTruncate !== null)
      return false;
    const memtables = state.view.memtables;
    const last = memtables[memtables.length - 1];
    if (
      last?.state !== "live" ||
      (last.rowCount === 0 && !hasDeltaEntries(last)) ||
      last.visibleRows(MAX_LSN) < last.rowCount ||
      maxSeq(last, last.rowCount) > MAX_LSN
    )
      return false;
    let frozenMax = 0;
    let sawFrozen = false;
    for (let k = 0; k < memtables.length - 1; k++) {
      const m = need(memtables[k]);
      if (!awaitsFlush(m)) return false;
      if (m.visibleRows(MAX_LSN) < m.rowCount) return false;
      const mMax = maxSeq(m, m.rowCount);
      if (mMax > MAX_LSN) return false;
      frozenMax = Math.max(frozenMax, mMax);
      sawFrozen = true;
    }
    return sawFrozen && minSeq(last) <= frozenMax;
  }

  /** Whether any table has frozen memtables blocked solely by a committed straddling live tail. */
  #hasBlockedFrozenTail(): boolean {
    if (this.#holder !== null) return false;
    for (const state of this.#tables.values()) {
      if (this.#isBlockingTail(state)) return true;
    }
    return false;
  }

  /**
   * Freezes the live memtable of every table whose frozen memtables cannot flush because their
   * last commit continues into it (its rows are all committed). True when it froze one.
   */
  #freezeBlockingTails(): boolean {
    const targets: Array<{ readonly state: TableState; readonly last: Memtable }> = [];
    for (const state of this.#tables.values()) {
      if (!this.#isBlockingTail(state)) continue;
      targets.push({ state, last: need(state.view.memtables[state.view.memtables.length - 1]) });
    }
    if (targets.length === 0) return false;
    const saved = targets.map(({ state }) => state.view);
    for (const { state, last } of targets) {
      last.state = "frozen";
      last.measure();
      this.#putView(state, { ...state.view });
    }
    try {
      this.#publishState();
    } catch (error) {
      for (let i = 0; i < targets.length; i++) {
        const entry = need(targets[i]);
        entry.last.state = "live";
        this.#putView(entry.state, need(saved[i]));
      }
      throw error;
    }
    return true;
  }

  #hasFrozen(): boolean {
    for (const state of this.#tables.values())
      for (const memtable of state.view.memtables) if (awaitsFlush(memtable)) return true;
    return false;
  }

  /** Whether an FTS publication can follow this transaction's writes: an FTS index in the
   * catalog, FTS state in the root, or FTS mutations not yet covered (writeStepMinimum's test). */
  #ftsRelevant(catalog: Catalog): boolean {
    const fts = this.#state.root.fts;
    return (
      catalog.fts.length > 0 ||
      fts.checkpoint !== null ||
      fts.staged !== null ||
      (this.#ftsMutations?.appliedLsn ?? 0) > this.#ftsCoveredLsn
    );
  }

  /** Accepted keyed writes reserve their whole future publication phase before command end.
   * Check/source views have retired; no borrowed vector or second loan crosses this wait. */
  statementEnded(): void {
    this.#reclaimable();
  }

  /**
   * The writer's holdings, one object for the engine's life (#71 r10 perf: a statement's memo of
   * what it keeps, and the governor's walks, compare owners by identity; a query inside a writable
   * transaction got a new object per call and never memoized). Its grants are read live.
   */
  writerHoldings(): LentHoldings {
    return (this.#writerHoldings ??= this.#makeWriterHoldings());
  }

  maintenanceRunning(): boolean {
    return (
      this.#flushing.size > 0 ||
      this.#flushScheduled ||
      this.#merging ||
      this.#mergeScheduled ||
      this.#spilling
    );
  }

  hasReclaimableIdleState(): boolean {
    if (this.#closed || this.#halted) return false;
    if (
      this.#hasFrozen() ||
      this.#unpublishedIdleState() ||
      this.#flushing.size > 0 ||
      this.#flushScheduled ||
      this.#flushesWriting > 0 ||
      this.#merging ||
      this.#mergeScheduled ||
      this.#spilling ||
      this.#commitRuns.size > 0 ||
      this.#appender.hasPendingWork
    )
      return true;
    let reclaimable = this.#arenaPool.bytes + this.#credits.reclaimableIdleForecastBytes();
    for (const state of this.#tables.values()) {
      const live = this.#liveContent(state);
      if (live !== null) reclaimable += live.bytes + live.deletions.bytes;
      else {
        const empty = this.#emptyLiveMemtable(state);
        if (empty !== null) reclaimable += empty.bytes;
      }
    }
    return reclaimable >= 262_144;
  }

  async reclaimIdleForRetry(signal?: AbortSignal, cleanTx?: WriteTransaction): Promise<boolean> {
    signal?.throwIfAborted();
    const cleanHolder =
      cleanTx !== undefined &&
      cleanTx instanceof TransactionImpl &&
      this.#holder === cleanTx &&
      cleanTx.isClean
        ? cleanTx
        : undefined;
    const canReclaim = () =>
      !this.#closed &&
      !this.#halted &&
      (this.#holder === null ||
        (cleanHolder !== undefined && this.#holder === cleanHolder && cleanHolder.isClean));
    if (!canReclaim()) return false;
    const awaitWork = (work: Promise<unknown>) => this.#awaitOwnWork(work, signal);
    let reclaimed = false;
    if (this.#arenaPool.bytes > 0) {
      this.#arenaPool.clear();
      reclaimed = true;
    }
    if (this.#canRetireIdleForecasts()) {
      if (this.#credits.reclaimIdleForecasts() > 0) reclaimed = true;
    } else if (this.#credits.reclaimRows() > 0) {
      reclaimed = true;
    }
    if (this.#commitRuns.size > 0) {
      reclaimed = true;
      await awaitWork(Promise.allSettled(this.#commitRuns));
      if (!canReclaim()) return reclaimed;
    }
    if (this.#appender.hasPendingWork) {
      const wait = this.#appender.durable(this.#appender.lastLsn);
      if (wait !== null) {
        reclaimed = true;
        await awaitWork(wait);
        if (!canReclaim()) return reclaimed;
      }
    }
    if (
      this.#hasFrozen() ||
      this.#flushing.size > 0 ||
      this.#flushScheduled ||
      this.#flushesWriting > 0
    ) {
      reclaimed = true;
      if (this.#hasFrozen()) this.#scheduleFlush();
      await awaitWork(this.#flushes);
      if (!canReclaim()) return reclaimed;
    }
    if (this.#merging || this.#mergeScheduled) {
      reclaimed = true;
      await awaitWork(this.#merges);
      if (!canReclaim()) return reclaimed;
    }
    const spilled = this.#spillIdleMemtables(cleanHolder);
    if (spilled && this.#spillRun !== null) {
      reclaimed = true;
      await awaitWork(this.#spillRun);
      if (!canReclaim()) return reclaimed;
    }
    if (this.#flushing.size > 0 || this.#flushScheduled || this.#flushesWriting > 0) {
      reclaimed = true;
      await awaitWork(this.#flushes);
      if (!canReclaim()) return reclaimed;
    }
    if (this.#merging || this.#mergeScheduled) {
      reclaimed = true;
      await awaitWork(this.#merges);
      if (!canReclaim()) return reclaimed;
    }
    if (this.#arenaPool.bytes > 0) {
      this.#arenaPool.clear();
      reclaimed = true;
    }
    if (this.#canRetireIdleForecasts()) {
      if (this.#credits.reclaimIdleForecasts() > 0) reclaimed = true;
    } else if (this.#credits.reclaimRows() > 0) {
      reclaimed = true;
    }
    return reclaimed;
  }

  /** `WritePath.flushCommittedRows`. */
  async flushCommittedRows(signal: AbortSignal): Promise<void> {
    if (this.#closed || this.#halted) return;
    const committed: Array<{ readonly state: TableState; readonly memtable: Memtable }> = [];
    let bytes = 0;
    for (const state of this.#tables.values()) {
      for (const memtable of state.view.memtables)
        if (memtable.visibleRows(MAX_LSN) === memtable.rowCount) bytes += memtable.bytes;
      const memtable = this.#liveContent(state);
      if (memtable !== null && memtable.visibleRows(MAX_LSN) === memtable.rowCount)
        committed.push({ state, memtable });
    }
    if (bytes < this.#governorCap / 8) return;
    for (const { state, memtable } of committed) {
      memtable.state = "frozen";
      try {
        this.#freezing(() => {
          this.#setView(state, { ...state.view });
        });
      } catch {
        // No memory for its pin: it stays as it was, and those frozen before it are flushed.
        memtable.state = "live";
        break;
      }
    }
    this.#scheduleFlush();
    await this.#commandLogMaintenance.wait(() => this.#appender.flush(), signal);
    await this.#awaitFlushes(signal);
    this.#check();
  }

  async #withStatementCommitWait<T>(work: Promise<T>): Promise<T> {
    this.#statementCommitWaits++;
    try {
      return await work;
    } finally {
      this.#statementCommitWaits--;
    }
  }

  governorFree(): number {
    const governor = this.#governor;
    return Math.max(0, governor.capBytes - governor.reserveBytes - governor.usedBytes);
  }
  #writerHoldings: LentHoldings | null = null;

  #makeWriterHoldings(): LentHoldings {
    const credits = this.#credits;
    // Its readers' holds and state pins are retired rows, run readers and roots it holds (read
    // live: this object may be made before the space is).
    const space = () => this.#pins;
    return {
      get pins() {
        return space();
      },
      get grants() {
        return credits.grants();
      },
      retained: (pinned) => {
        const queued = credits.queuedGrowth;
        // Its own work running besides what waits returns what the owner holds when it ends, and
        // that end decides every bound again: until then, count none (as while it runs alone).
        if (queued.ordinary + queued.progress > 0 && credits.workRunning) return 0;
        if (queued.ordinary + queued.progress === 0)
          // The marks are lifetime holdings on the row grant too: deducted with its controls (#70
          // round 12 review, P2: counted in the lifetime and again as retained row credit).
          return credits.retainedWhileOpen(
            this.#rowsLifetimeBytes() + this.#marksLifetimeBytes() + this.#fullHeldRowBytes(),
            Math.max(0, this.#stayingRowBytes() - this.#fullHeldRowBytes()),
            this.#ownWorkIdle(),
            this.#stayingMetadataBytes(),
            this.#returningRowBytes(),
          );
        // The owner's work waits in the governor for growth, served before the statement's
        // requests: until it is served it frees nothing, and neither does the work that holds
        // what it waits beside (a flush's frozen rows, a merge's inputs). Everything the owner
        // holds stays, beyond its registered lifetime holding (which lies inside these grants and
        // the caches, and `usableCapacity` already subtracts). Never too little: a request that
        // other running work could have made room for may be refused, none waits forever.
        let held = 0;
        for (const grant of credits.grants()) held += grant.held;
        const lifetimeInGrants =
          this.#lifetimeBytes() - FIXED_CACHE_BYTES - this.#space.stats.permanentBytes;
        // What the statement's snapshots pin (retired memtables, run readers, superseded state)
        // is charged to these grants too: the statement counts it already.
        return Math.max(0, held - lifetimeInGrants - pinned);
      },
    };
  }

  /** The resident commit writers and log buffers charged to the commit account, and the room it
   * keeps for sequence reservations (part of `#lifetimeBytes`). */
  #commitsLifetimeBytes(): number {
    const writer = (bytes: ByteWriter) =>
      bytes.bytes.byteLength === 0 ? 0 : bytes.bytes.byteLength + COMMIT_BUFFER_OVERHEAD;
    const resident =
      writer(this.#columns) +
      writer(this.#body) +
      writer(this.#sequenceBody) +
      this.#appender.residentBytes;
    return resident + this.#credits.sequenceLogBytes(resident);
  }

  /** The lifetime controls charged to the row account (part of `#lifetimeBytes`). */
  #rowsLifetimeBytes(): number {
    return (
      OBJECT_OVERHEAD_BYTES + NATIVE_WRITE_STEP_BYTES + ArenaPool.overhead + this.keys.residentBytes
    );
  }

  /**
   * Memtable rows of the current tables, which stay while a statement holds the writer turn and
   * the writer runs no work of its own: only a flush frees them, none is running then, and none
   * starts on its own (the idle spill needs the turn free; a flush must cover a whole commit, so
   * frozen memtables whose commit reaches the live memtable wait for it to freeze). A dropped
   * table's memtables are not the current tables': its snapshots release them.
   */
  #stayingRowBytes(): number {
    let total = 0;
    for (const state of this.#ownedStates())
      // Its rows and their deletion marks (charged beside `bytes`, `Memtable.deletions`).
      for (const memtable of state.view.memtables)
        total += memtable.bytes + memtable.deletions.bytes;
    // Counted conservatively, as `#stayingMetadataBytes` counts the metadata account: every
    // allocated byte of the row account except its lifetime controls and marks and the pooled
    // arenas its reclaim clears, named or not (the memtable rows above, a statement's own row
    // read caches, an earlier statement's rows its transaction keeps). Left out, 32 B of an
    // earlier write in the same transaction were counted as finite and a request waited for them
    // forever (servable-beside-writer.test.ts). While an older reader's release is held, what it
    // returns (a retired memtable, a dropped table's rows) is not known by account: the memtable
    // rows alone then.
    if (this.#unknownReleases()) return total;
    return Math.max(
      total,
      this.#grant.allocated -
        this.#rowsLifetimeBytes() -
        this.#marksLifetimeBytes() -
        this.#arenaPool.bytes,
    );
  }

  /**
   * Row bytes that come back when the snapshots reading them close: what the open readers keep
   * from release (`ReaderRegistry.blockedBytes`), as far as the row account holds it beyond what
   * stays. Their pins count these bytes already (`ViewPinSpace`).
   */
  #returningRowBytes(): number {
    const { readers } = this.shared;
    if (readers.heldPins === 0) return 0;
    const unnamed =
      this.#grant.allocated -
      this.#rowsLifetimeBytes() -
      this.#marksLifetimeBytes() -
      this.#arenaPool.bytes -
      this.#stayingRowBytes();
    return unnamed <= 0 ? 0 : Math.min(unnamed, readers.heldBytes());
  }

  /**
   * Metadata allocations that stay while a statement holds the writer turn and the writer runs no
   * work of its own, beyond the lifetime holding (`#metadataLifetimeBytes`), counted
   * conservatively: every allocated byte of the metadata account except the lifetime holding and
   * what a finite holder's release or the metadata reclaim returns. What returns:
   * - the FTS mutation records the metadata reclaim frees (covered by a publication; the rest,
   *   `FtsMutations.keptBytes`, stay: only a publication covers them, and none runs then);
   * - what older snapshots keep (`#blockedStateBytes` of every pinned state that is not the
   *   current one: their pins, roots and group directories), and the open run readers no owned
   *   state's runs use: they go as those snapshots close;
   * - the change feed's listener cells: their subscribers' holdings (a live runtime registers its
   *   own as a lifetime holding; counted here too, they were counted twice).
   * Everything else stays, named or not: a transaction's rollback pins and pending index records,
   * the rekeys it prepared for the feed, the FTS records above. Left out, each was counted as
   * finite, and a write path row read asked for the last bytes the order said would come back and
   * waited forever beside its own writer (60 rows of 5 MiB at the default cap: the FTS records, then
   * an earlier UPDATE's rollback pin in the same transaction).
   *
   * While a finite release is pending (`#unknownReleases`: an older reader's held release, a
   * state a TRUNCATE, rollback or DROP replaced), what it returns is not known by account: only
   * the FTS records are counted then (never more than stays), and the figure is conservative again
   * once it runs (its release wakes the queue).
   */
  #stayingMetadataBytes(): number {
    const mutations = this.#ftsMutations;
    // Full storage counts them in the lifetime holding (`#fullHeldBytes`).
    const kept = this.#full !== null ? 0 : (mutations?.keptBytes ?? 0);
    if (this.#unknownReleases()) return kept;
    const reclaimable =
      mutations === null ? 0 : Math.max(0, mutations.bytes - FTS_MUTATION_BASE_BYTES - kept);
    const older: WriteState[] = [];
    for (const state of this.#statePins.keys()) if (state !== this.#state) older.push(state);
    let readers = 0;
    const stayingReaders = this.#lifetimeReaders();
    const addStagedReaders = (memtable: Memtable) => {
      if (memtable.staged === null) return;
      for (const runs of memtable.staged.runs.values())
        for (const run of runs) {
          const reader = this.#runReaders.get(blobKey(run.entries));
          if (reader !== undefined && !(reader instanceof Promise)) stayingReaders.add(reader);
        }
    };
    for (const state of this.#ownedStates()) {
      for (const memtable of state.view.memtables) addStagedReaders(memtable);
      for (const staging of state.stagings.values())
        for (const memtable of staging.memtables) addStagedReaders(memtable);
    }
    for (const reader of this.#runReaders.values())
      if (!(reader instanceof Promise) && !stayingReaders.has(reader)) readers += reader.bytes;
    const finite =
      reclaimable +
      (older.length === 0 ? 0 : this.#blockedStateBytes(older)) +
      readers +
      (this.#changes?.listenerBytes ?? 0);
    return Math.max(
      kept,
      this.#credits.metadata.allocated - this.#metadataLifetimeBytes() - finite,
    );
  }

  /** Test entry only: one write path wait's admission (`#admitBeside`) for `bytes` beside
   * `holdings`, its credit closed once served. */
  async waitBeside(
    bytes: number,
    holdings: () => WaitingHoldings,
    signal?: AbortSignal,
  ): Promise<void> {
    const credit = await this.#admitBeside("write path wait", bytes, holdings, signal);
    credit?.close();
  }

  /** Test observation only: the metadata a waiting statement's writer keeps beyond its lifetime
   * holding and its steps (`#stayingMetadataBytes`). */
  get stayingMetadataBytes(): number {
    return this.#stayingMetadataBytes();
  }

  /**
   * The writer runs no work of its own that could free or move its credit before a statement
   * holding the turn ends: no flush, merge, commit encoding, log append, metadata step, run
   * reader load or recovery. Such work may move idle credit between the writer's accounts and
   * release it, or retire the metadata step it prepaid. A statement's own metadata minimum
   * waiting beside its holdings is the statement's (`#statementMinimums`), not such work.
   *
   * Work queued behind the turn does not count: it runs only once the statement ends, so it frees
   * nothing for it (review #51). A recycle or other maintenance counts only once it holds the
   * writer slot (`#maintenanceHolds`), not while it waits for it (`#recycling`). Flushes and
   * merges never wait for the turn: they count. The idle spill and idle publication count while
   * they run: with a statement holding the turn they re-check and return at once.
   */
  #ownWorkIdle(): boolean {
    return (
      !this.#recovering &&
      !this.#claimed &&
      !this.#maintenanceHolds &&
      this.#metadataWriters === 0 &&
      !this.#credits.hasMergeStep &&
      this.#commitEncoding === 0 &&
      !this.#appender.hasPendingWork &&
      (this.#commitRuns.size === 0 || this.#statementCommitWaits > 0) &&
      this.#minimumRuns.size === this.#statementMinimums.size &&
      this.#flushing.size === 0 &&
      !this.#flushScheduled &&
      !this.#flushLoop &&
      !this.#mergeScheduled &&
      !this.#merging &&
      !this.#spilling &&
      this.#idleRun === null &&
      this.#runReadersPending === 0
    );
  }

  prepareFtsMutation(signal?: AbortSignal): MaybePromise<void> {
    this.#check();
    signal?.throwIfAborted();
    if (this.#holder === null) throw new Error("FTS mutation without native writer");
    const tx = this.#holder,
      wasPrepared = tx.ftsMutationPrepared;
    // Without an FTS index or FTS state, no publication can follow: nothing to reserve.
    if (!this.#ftsRelevant(tx.catalog)) return undefined;
    // A native root funded this minimum in its last native step (#stabilizeNativeStep); waiting
    // here, while the root still holds its credit, would be hold-and-wait.
    if (tx.nativeCommands && !wasPrepared)
      throw new TransactionStateError(
        "A native root's statement end found its FTS minimum unfunded",
      );
    tx.ftsMutationPrepared = true;
    const refused = (error: unknown): never => {
      // A failed admission owns no future FTS step. Do not leave an unfunded minimum
      // blocking ordinary work after statement rollback in this same transaction.
      tx.ftsMutationPrepared = wasPrepared;
      this.#credits.retireMetadataHeadroom(
        Math.max(
          this.#minimumMetadata,
          this.#holder?.ftsMutationPrepared === true ||
            (this.#ftsMutations?.appliedLsn ?? 0) > this.#ftsCoveredLsn
            ? FTS_PUBLICATION_MINIMUM_BYTES
            : 0,
        ),
      );
      throw error;
    };
    try {
      // Native roots fund every step against the whole cap; so does their statement end.
      const admission = this.#prepareMinimum(
        tx.catalog,
        signal,
        tx.nativeCommands,
        tx.memoryWait()?.holdings,
        true,
      );
      return admission instanceof Promise ? admission.catch(refused) : admission;
    } catch (error) {
      return refused(error);
    }
  }

  #changes: ChangeFeed | null = null;
  get liveRekeys(): boolean {
    return this.#changes !== null;
  }
  /** Lazily funded before registration; the native writer is the only publication authority. */
  get changes(): ChangeFeed {
    return (this.#changes ??= ChangeFeed.create(this.#metadataBudget, this.appliedLsn));
  }

  #commitExceedsOrdinary(tx: TransactionImpl): boolean {
    if (this.#credits.commits.held >= this.#credits.minimum.commits) return false;
    const headroom = this.#metadataHeadroom(tx.catalog);
    const metaWanted = Math.max(
      this.#credits.metadata.allocated + this.#credits.metadata.loaned,
      this.#credits.metadata.allocated + headroom,
    );
    const rowsWanted = this.#credits.rows.allocated + this.#credits.rows.loaned;
    const commitsWanted = this.#credits.minimum.commits;
    const mergeWanted = this.#credits.merge.allocated + this.#credits.merge.loaned;
    const complete =
      rowsWanted +
      metaWanted +
      commitsWanted +
      mergeWanted +
      this.#credits.activeMergeBytes +
      this.#credits.ownerHoldingsBytes;
    const loaned =
      this.#credits.rows.loaned +
      this.#credits.metadata.loaned +
      this.#credits.commits.loaned +
      this.#credits.merge.loaned;
    const ordinary = this.#credits.governor.capBytes - this.#credits.governor.reserveBytes;
    return complete - loaned > ordinary;
  }

  /**
   * Before commit preparation asks for `COMMIT_MINIMUM_BYTES`, frees stageable live memtables
   * (and drains committed flushes) whenever retained rows would otherwise push the commit step's
   * complete minimum past ordinary capacity (53200).
   */
  async #relieveForCommit(tx: TransactionImpl, holdings: () => StatementHoldings): Promise<void> {
    if (!this.#commitExceedsOrdinary(tx)) return;
    this.#arenaPool.clear();
    for (let attempt = 0; attempt < 16 && this.#commitExceedsOrdinary(tx); attempt++) {
      this.#check();
      const beforeRows = this.#grant.allocated;
      const live = [...this.#tables.values()]
        .map((state) => state.view.memtables[state.view.memtables.length - 1])
        .filter(
          (memtable): memtable is Memtable => memtable?.state === "live" && memtable.rowCount > 0,
        )
        .sort((a, b) => b.bytes - a.bytes);
      let froze = 0;
      for (const memtable of live.slice(0, 2)) {
        const state = need(this.#tables.get(memtable.tableId));
        memtable.state = "frozen";
        try {
          this.#freezing(() => {
            this.#setView(state, { ...state.view });
          });
        } catch {
          memtable.state = "live";
          break;
        }
        froze++;
      }
      const stage = this.#stageCandidates();
      if (stage !== null) await this.#stage(stage, this.#commitAbort.signal, holdings);
      this.#scheduleFlush();
      await this.#appender.flush();
      await this.#awaitFlushes(this.#commitAbort.signal);
      this.#check();
      if (froze === 0 && stage === null && this.#grant.allocated >= beforeRows) break;
    }
  }

  commit(
    tx: TransactionImpl,
    request: CommitRequest | null,
    holdings?: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    // A session waits for every commit, whether or not a statement still keeps memory beside it
    // (a COMMIT, DDL and CREATE TABLE AS keep none): its growth is always a statement's. Named as
    // the owner's own it was never refused, and waited for good for what only the writer holds.
    const commitHoldings = (): StatementHoldings => {
      const extra = holdings?.();
      return {
        grants: extra?.grants ?? [],
        lent: extra?.lent ?? this.writerHoldings(),
        ...(extra?.pins === undefined ? {} : { pins: extra.pins }),
      };
    };
    this.#changes?.prepare(tx, tx.undo);
    if (hasFtsWrites(tx))
      return this.#trackCommit(this.#commitFts(tx, request, commitHoldings), tx);
    const run = (): Promise<CommitReceipt> => {
      const staging = this.#txStaging.get(tx);
      if (staging === undefined)
        return this.#commitNow(tx, request, () => null, false, commitHoldings);
      // A large transaction: its staging is made exact first, then its frame names that root.
      return this.#restage(tx, staging, commitHoldings).then(
        (names) =>
          this.#commitNow(
            tx,
            request,
            (tableId) => names.get(tableId) ?? null,
            false,
            commitHoldings,
          ),
        (error: unknown) => {
          tx.undoTo(0);
          this.release(tx);
          throw error;
        },
      );
    };
    if (this.#commitExceedsOrdinary(tx)) {
      return this.#trackCommit(this.#relieveForCommit(tx, commitHoldings).then(run), tx);
    }
    return run();
  }

  #ensureFtsMutations(): FtsMutations {
    if (this.#ftsMutations === null) {
      this.#ftsMutations = FtsMutations.create(this.#metadataBudget);
      this.#ftsMutations.covered(this.#ftsCoveredLsn);
    }
    return this.#ftsMutations;
  }

  async #commitFts(
    tx: TransactionImpl,
    request: CommitRequest | null,
    holdings: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    const minimum = this.#prepareMinimum(tx.catalog, undefined, false, holdings, true);
    if (minimum instanceof Promise) {
      await this.#withStatementCommitWait(minimum);
    }
    let reservation: FtsMutationCommit | null = null;
    const keyed = await hasFtsKeyedWrites(tx, { signal: this.#commitAbort.signal });
    const mutations = keyed
      ? await this.#metadataAsync(async () => this.#ensureFtsMutations(), undefined, true, holdings)
      : null;
    try {
      if (mutations !== null) {
        reservation = await this.#metadataAsync(
          () => mutations.prepare(() => ftsMutationScan(tx), this.#commitAbort.signal),
          undefined,
          true,
          holdings,
        );
        this.#ftsMutationCommit = { tx, reservation };
      }
      if (this.#commitExceedsOrdinary(tx)) await this.#relieveForCommit(tx, holdings);
      const staging = this.#txStaging.get(tx);
      const names = staging === undefined ? null : await this.#restage(tx, staging, holdings);
      if (await hasFtsInserts(tx, { signal: this.#commitAbort.signal })) {
        const previous = this.#ftsPending;
        if (previous && previous.lsn > 0) await this.#appender.durable(previous.lsn);
        let seal = await this.#metadataAsync(() => this.#stageFts(tx), undefined, true, holdings);
        // The outer retry/admission await is part of preparation too. Seal the claim only
        // after it resumes, before dispatching to the row encoder.
        if (
          !seal.invalidatesAll &&
          (seal.renderer !== this.#ftsRenderer ||
            !stableFtsRenderer(seal.renderer, seal.workspaceBytes))
        )
          seal = await this.#metadataAsync(
            () => this.#stageFts(tx, false),
            undefined,
            true,
            holdings,
          );
        tx.ftsSeal = seal;
      }
      // Reference-free keyed effects require no manifest publication, even if a flush is
      // currently publishing. Stream them without a transaction-sized descriptor array.
      return await (keyed
        ? this.#streamCommit(tx, request, (tableId) => names?.get(tableId) ?? null, holdings)
        : this.#commitNow(tx, request, (tableId) => names?.get(tableId) ?? null, false, holdings));
    } finally {
      tx.ftsSeal = null;
      if (this.#ftsMutationCommit?.tx === tx) this.#ftsMutationCommit = null;
      if (reservation !== null) await mutations?.release(reservation);
    }
  }

  async #stageFts(tx: TransactionImpl, allowPreparation = true): Promise<FtsClaimSeal> {
    this.#publicationSwitch?.("started", "fts");
    let funding: PinFunding | null = null;
    let switchedRoot = false;
    this.#check();
    if (this.#ftsMetadataBytes === 0) {
      this.#chargeMetadata(512);
      this.#ftsMetadataBytes = 512;
    }
    const compact =
      FTS_JOURNAL_WORKSPACE_BYTES +
      FTS_JOURNAL_ENTRIES * FTS_PREPARE_DESCRIPTOR_BYTES +
      64 * 1024 +
      1024 * Math.ceil((tx.catalog.fts.length + tx.catalog.tables.length) / FTS_JOURNAL_ENTRIES);
    const renderer = compatibleFtsRenderer(this.#ftsRenderer);
    const rendererWorkspace = renderer?.workspaceBytes ?? 0;
    const wanted = renderer ? ftsPrepareMinimum(renderer) : compact;
    // Optional accelerator work takes a complete existing/try-grown step; never waits while
    // borrowing source rows. If it cannot fit, fund only the compact invalidation path.
    const available = this.#metadataGrant.held - this.#metadataGrant.allocated;
    const complete =
      allowPreparation &&
      renderer !== null &&
      (available >= wanted || this.#metadataGrant.tryGrow(wanted - available));
    const bytes = complete ? wanted : compact;
    this.#chargeMetadata(bytes);
    let ownedWorkspace = bytes;
    let used =
      (complete ? renderer.workspaceBytes : 0) + FTS_JOURNAL_ENTRIES * FTS_PREPARE_DESCRIPTOR_BYTES;
    let sealedBytes = 0;
    let retryCompact = false;
    let invalidatesAll = !complete;
    let published = false;
    const scratch: ByteBudget = {
      allocate: (n) => {
        if (used + n > bytes) throw new ParseBudgetError(n);
        used += n;
        return true;
      },
      free: (n) => {
        used -= n;
        if (used < 0) throw new Error("FTS workspace freed twice");
      },
    };
    let unlock: (() => void) | null = null;
    let writer: ExtentWriter | null = null,
      madeRoot: ManifestRoot | null = null;
    const delta = new DeltaPublication(
      "fts",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
    );
    try {
      unlock = await this.#lock();
      this.#check();
      writer = this.#space.beginWrite("FTS preparation", { ownershipBudget: this.#metadataBudget });
      this.#metadataWriters++;
      const write = writer.write.bind(writer);
      writer.write = async (parts) => {
        // Prepay the returned extent/blob records and the writer's retained extent array,
        // including geometric growth overlap, before storage constructs those records.
        scratch.allocate(1024);
        sealedBytes += 1024;
        return write(parts);
      };
      const transaction = this.#root.sequence + 1;
      const preparation = await prepareFtsInserts(
        tx,
        transaction,
        scratch,
        writer,
        complete ? renderer : null,
        rendererWorkspace,
        this.#commitAbort.signal,
      );
      invalidatesAll = preparation?.invalidatesAll ?? true;
      writer.write = write;
      // Rendering, token arrays and append frontiers have retired. Only sealed writer
      // descriptors remain owned through the distinct root-publication phase.
      this.#chargeMetadata(-(bytes - sealedBytes));
      ownedWorkspace = sealedBytes;
      this.#check();
      if (preparation === null) {
        await writer.abort();
        return { renderer, workspaceBytes: rendererWorkspace, invalidatesAll: true };
      }
      const prepared = preparation.ref;
      const retired: ExtentRef[] = [];
      let root = await this.#nextRoot(writer, retired, new Map(), delta);
      this.#check();
      // An earlier unclaimed preparation is not a committed delta. Retire only its own tree;
      // checkpoint pages and claimed preparations remain reached from the committed chain.
      if (root.fts.staged !== null) delta.retireFts(root.fts.staged);
      root = this.#carryRootTracking(root, { ...root, fts: { ...root.fts, staged: prepared } });
      const publicationWriter = writer;
      root = await this.#listed(
        root,
        (sequence) => delta.prepare(sequence, publicationWriter, retired),
        delta,
      );
      this.#check();
      const encoded = encodeManifestRoot(root),
        charge = parseCharge(encoded.length);
      this.#chargeMetadata(charge);
      this.#roots.set(root, { refs: 1, bytes: charge });
      madeRoot = root;
      const pending = { transaction, ref: prepared, lsn: 0, invalidated: false };
      const effect = {
        kind: "fts" as const,
        transaction,
        rootSequence: root.sequence,
        invalidated: false,
      };
      funding = this.#fundPins("fts", [STATE_PIN]);
      await delta.publish(this.#space, encoded, writer, retired);
      switchedRoot = true;
      this.#publicationSwitch?.("switched", "fts");
      published = true;
      this.#root = root;
      this.#pruneCatalogs(root.globalLsn);
      this.#adoptTableRoots(root);
      this.#ftsPending = pending;
      this.#ftsUnclaimed = false;
      this.#publishState(funding.budget);
      // This is the claim-preparation seal: no await may separate this capability check
      // from making the protected effect available to the row WAL encoder.
      if (
        complete &&
        !preparation.invalidatesAll &&
        !stableFtsRenderer(renderer, rendererWorkspace)
      )
        retryCompact = true;
      else tx.ftsEffect = effect;
    } catch (error) {
      if (writer?.state === "open") await writer.abort().catch(() => undefined);
      if (
        complete &&
        !published &&
        error instanceof ParseBudgetError &&
        this.#space.failed === null
      )
        retryCompact = true;
      else throw error;
    } finally {
      const hadWriter = writer !== null;
      try {
        funding?.release();
        await delta.settle();
        if (madeRoot) this.#releaseRoot(madeRoot);
        unlock?.();
        // Drop sealed descriptor references before refund or retry.
        writer = null;
        if (ownedWorkspace) this.#chargeMetadata(-ownedWorkspace);
      } finally {
        if (hadWriter) {
          this.#metadataWriters--;
          this.#reclaimable();
          this.#credits.retireMetadataHeadroom(0);
        }
        // The post-switch section ends with the whole cleanup (tests: nothing in it is refused).
        if (switchedRoot) this.#publicationSwitch?.("settled", "fts");
      }
    }
    if (retryCompact) return this.#stageFts(tx, false);
    return { renderer, workspaceBytes: rendererWorkspace, invalidatesAll };
  }

  #commitNow(
    tx: TransactionImpl,
    request: CommitRequest | null,
    staged: (tableId: number) => PublishedRows | null,
    preflighted: boolean,
    holdings: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    try {
      this.#check();
      const minimum = this.#prepareMinimum(tx.catalog, undefined, false, holdings, true);
      if (minimum instanceof Promise)
        return this.#commitAfterMinimum(minimum, tx, request, staged, preflighted, holdings);
      const commit = this.#credits.prepareCommit(this.#commitAbort.signal, holdings);
      if (commit instanceof Promise)
        return this.#commitAfterMinimum(commit, tx, request, staged, preflighted, holdings);
      const workspace = tx.commitWorkspaceBytes();
      if (workspace > SMALL_COMMIT_BYTES)
        return this.#trackCommit(this.#streamCommit(tx, request, staged, holdings), tx);
      if (
        !preflighted &&
        (tx.needsCommitPreflight() ||
          (request !== null && jsonBound(request.counts, SMALL_COMMIT_BYTES) > SMALL_COMMIT_BYTES))
      )
        return this.#trackCommit(this.#preflightCommit(tx, request, staged, holdings), tx);
      let body: Uint8Array;
      if (!this.#commitBuffers.grant.allocate(workspace))
        throw new Error("Bounded commit workspace was exhausted");
      const temporaries = this.#commitTemporaries;
      try {
        const effects = tx.effects(this.#columns, staged, this.#commitAllocator);
        if (effects.length === 0) {
          this.release(tx);
          this.#afterAppend();
          return Promise.resolve({ wrote: false, lsn: tx.baseLsn, durable: Promise.resolve() });
        }
        body = encodeBody({ request, effects }, this.#body);
      } catch (error) {
        if (!(error instanceof StreamCommit)) throw error;
        return this.#trackCommit(this.#streamCommit(tx, request, staged, holdings), tx);
      } finally {
        for (const buffer of temporaries) this.#commitBuffers.release(buffer);
        temporaries.length = 0;
        this.#commitBuffers.grant.free(workspace);
      }
      const lsn = this.#appender.append(
        body,
        tx.ftsEffect === null ? undefined : (last) => this.#sealFtsClaim(tx, last),
      );
      if (lsn instanceof Promise)
        return this.#trackCommit(
          lsn.then((value) => {
            this.#checkAppended();
            return this.#finishCommit(tx, request, value);
          }),
          tx,
        );
      return Promise.resolve(this.#finishCommit(tx, request, lsn));
    } catch (error) {
      tx.undoTo(0);
      this.release(tx);
      return Promise.reject(error instanceof Error ? error : new Error(String(error)));
    }
  }

  #commitAfterMinimum(
    minimum: Promise<void>,
    tx: TransactionImpl,
    request: CommitRequest | null,
    staged: (tableId: number) => PublishedRows | null,
    preflighted: boolean,
    holdings: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    const waited = this.#withStatementCommitWait(minimum);
    return this.#trackCommit(
      waited.then(() => this.#commitNow(tx, request, staged, preflighted, holdings)),
      tx,
    );
  }

  async #preflightCommit(
    tx: TransactionImpl,
    request: CommitRequest | null,
    staged: (tableId: number) => PublishedRows | null,
    holdings: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    let length: number;
    this.#commitEncoding++;
    try {
      length = await this.#encodepreflightCommit(tx, request, staged);
    } finally {
      this.#commitEncoding--;
      this.#reclaimable();
      this.#credits.retireMetadataHeadroom(0);
    }
    this.#check();
    if (length > SMALL_COMMIT_BYTES || tx.commitWorkspaceBytes() > SMALL_COMMIT_BYTES)
      return this.#streamCommit(tx, request, staged, holdings);
    return this.#commitNow(tx, request, staged, true, holdings);
  }

  async #encodepreflightCommit(
    tx: TransactionImpl,
    request: CommitRequest | null,
    staged: (tableId: number) => PublishedRows | null,
  ): Promise<number> {
    const releaseWorkspace = this.#commitBuffers.reserve(16 * 1024);
    const scratch = this.#commitBuffers.create(4096);
    try {
      const counter = new ByteWindow(scratch.subarray(0, 0), 0, scratch);
      await streamBody(tx, request, staged, counter, () => this.#check());
      return counter.length;
    } finally {
      this.#commitBuffers.release(scratch);
      releaseWorkspace();
    }
  }

  #trackCommit(run: Promise<CommitReceipt>, tx: TransactionImpl): Promise<CommitReceipt> {
    const settled = run.catch((error: unknown) => {
      tx.undoTo(0);
      this.release(tx);
      throw error;
    });
    this.#commitRuns.add(settled);
    void settled
      .finally(() => {
        this.#commitRuns.delete(settled);
        if (this.#commitRuns.size === 0) this.#credits.dropCommitFunding();
        this.#nativeProgress();
        this.#reclaimable();
        this.#credits.notifyReclaimable();
      })
      .catch(() => undefined);
    return settled;
  }

  async #streamCommit(
    tx: TransactionImpl,
    request: CommitRequest | null,
    staged: (tableId: number) => PublishedRows | null,
    holdings: () => StatementHoldings,
  ): Promise<CommitReceipt> {
    // Keyed FTS mutations enter here directly. A preceding read may have
    // reclaimed the dormant WAL forecast; fund it again before any codec buffer.
    // Recheck after an admission await because another phase may have used it.
    const guard = retryGuard("commit preparation");
    for (;;) {
      guard.retry();
      const metadata = this.#prepareMinimum(tx.catalog, undefined, false, holdings, true);
      if (metadata instanceof Promise) {
        await this.#withStatementCommitWait(metadata);
        continue;
      }
      const ready = this.#credits.prepareCommit(this.#commitAbort.signal, holdings);
      if (!(ready instanceof Promise)) break;
      await this.#withStatementCommitWait(ready);
    }
    this.#commitEncoding++;
    try {
      return await this.#encodestreamCommit(tx, request, staged);
    } finally {
      this.#commitEncoding--;
      this.#reclaimable();
      this.#credits.retireMetadataHeadroom(0);
    }
  }

  async #encodestreamCommit(
    tx: TransactionImpl,
    request: CommitRequest | null,
    staged: (tableId: number) => PublishedRows | null,
  ): Promise<CommitReceipt> {
    const releaseWorkspace = this.#commitBuffers.reserve(16 * 1024);
    const scratch = this.#commitBuffers.create(4096);
    let orderBytes: Uint8Array | null = null;
    let loan: Loan | null = null;
    try {
      const plan = await prepareStreamPlan(tx, staged, () => this.#check());
      let deletes = 0;
      let unordered = false;
      let fits = true;
      for (const effect of plan.effects) {
        if (effect.kind === "deletes") {
          deletes += effect.count;
          if (!effect.ordered) unordered = true;
          if (!orderFits(effect)) fits = false;
        }
      }
      let order: Uint32Array | undefined;
      if (deletes > 0 && unordered && fits && deletes * 4 <= this.#credits.governor.reserveBytes) {
        loan = await this.#commitBuffers.grant.borrow(deletes * 4, this.#commitAbort.signal);
        this.#check();
        orderBytes = this.#commitBuffers.create(deletes * 4);
        order = new Uint32Array(orderBytes.buffer);
        await sortDeleteOrder(tx, staged, order, () => this.#check(), plan);
      }
      const counter = new ByteWindow(scratch.subarray(0, 0), 0, scratch);
      const effectCount = await streamBody(
        tx,
        request,
        staged,
        counter,
        () => this.#check(),
        undefined,
        plan,
      );
      if (effectCount === 0) {
        this.release(tx);
        this.#afterAppend();
        return { wrote: false, lsn: tx.baseLsn, durable: Promise.resolve() };
      }
      this.#check();
      const lsn = await this.#appender.appendStream(
        counter.length,
        async (body, offset) => {
          this.#check();
          await streamBody(
            tx,
            request,
            staged,
            new ByteWindow(body, offset, scratch),
            () => this.#check(),
            order,
            plan,
          );
        },
        tx.ftsEffect === null ? undefined : (last) => this.#sealFtsClaim(tx, last),
      );
      this.#checkAppended();
      return this.#finishCommit(tx, request, lsn);
    } finally {
      if (orderBytes !== null) this.#commitBuffers.release(orderBytes);
      loan?.repay();
      this.#commitBuffers.release(scratch);
      releaseWorkspace();
    }
  }

  /** Called only by the serialized appender, after its last await and before assigning LSN. */
  #sealFtsClaim(tx: TransactionImpl, last: Uint8Array): void {
    this.#check();
    const seal = tx.ftsSeal,
      effect = tx.ftsEffect;
    if (seal === null || effect === null || last.length === 0)
      throw new Error("Missing FTS publication seal");
    const invalidated =
      effect.invalidated ||
      (!seal.invalidatesAll &&
        (seal.renderer !== this.#ftsRenderer ||
          !stableFtsRenderer(seal.renderer, seal.workspaceBytes)));
    // The registered FTS effect is the last effect and its boolean is the last body byte,
    // even when a multipart boundary splits its identity. The patch never resizes the body.
    last[last.length - 1] = invalidated ? 1 : 0;
    if (invalidated) tx.ftsEffect = { ...effect, invalidated };
  }

  #finishCommit(tx: TransactionImpl, request: CommitRequest | null, lsn: number): CommitReceipt {
    const inline = this.#ftsMutationCommit;
    if (inline?.tx === tx) this.#ftsMutations?.commit(inline.reservation, lsn);
    if (tx.ftsEffect !== null) {
      const pending = this.#ftsPending;
      if (pending?.transaction !== tx.ftsEffect.transaction)
        throw new Error("FTS publication lost before commit");
      pending.lsn = lsn;
      pending.invalidated = tx.ftsEffect.invalidated;
    }
    tx.restamp(lsn);
    // Claimed by the frame. A staged commit spans memtables, and a commit flushes whole: its
    // live tail (committed now) freezes, so the fold can run at once.
    if (this.#txStaging.delete(tx))
      for (const state of this.#tables.values()) {
        const last = state.view.memtables[state.view.memtables.length - 1];
        if (
          last?.state === "live" &&
          last.rowCount > 0 &&
          last.visibleRows(MAX_LSN) === last.rowCount &&
          state.view.memtables.some((memtable) => memtable.staged !== null)
        ) {
          last.state = "frozen";
          last.measure();
          this.#setView(state, { ...state.view });
        }
      }
    for (const build of this.#builds) {
      const state = build.seq === lsn ? this.#tables.get(build.tableId) : undefined;
      if (state !== undefined) this.#freezeBuildTail(state);
    }
    if (tx.catalog !== this.#catalog) {
      this.#catalog = tx.catalog;
      this.#catalogHistory.push({ lsn, catalog: tx.catalog });
      for (const change of tx.loggedChanges()) {
        if (change.op === "createTable") {
          const state = this.#tables.get(change.table.id);
          if (state !== undefined) {
            state.createdLsn = lsn;
            state.flushedThroughLsn = lsn - 1;
          }
        }
        if (change.op === "truncateTable") this.#commitTruncate(change.tableId, lsn);
        if (change.op === "dropTable") {
          // Until the drop is durable a strict reader may pin below it, and under either
          // durability a root may claim an LSN below it and a power loss then lose the drop: the
          // root must have the table as its state is (its rows' checkpoint, its index builds).
          this.#dropTableStateLater(change.tableId, this.#appender.durable(lsn));
        }
        {
          if (change.op === "dropSequence") {
            // A strict pin, or a root a power loss leaves, can still contain the old definition
            // until this DROP is durable. Its nontransactional capture must retain the
            // already-emitted horizon meanwhile.
            const sequenceId = change.sequenceId;
            const wait = this.#appender.durable(lsn);
            if (wait === null) this.sequences.drop(sequenceId);
            else
              void wait.then(
                () => {
                  if (this.#catalog.sequence(sequenceId) === undefined)
                    this.sequences.drop(sequenceId);
                },
                () => undefined,
              );
          }
          if (
            change.op === "createIndex" &&
            this.#catalog
              .table(change.index.tableId)
              ?.indexes.some((index) => index.id === change.index.id)
          ) {
            const state = this.#tables.get(change.index.tableId);
            // Made in this commit: its frame replays whole, this build too (`#replayCoveredBuild`).
            const newlyCreatedEmpty =
              state?.createdLsn === lsn && state.root === null && state.view.groups.count === 0;
            if (!newlyCreatedEmpty) this.#rememberIndex(change.index.tableId, change.index.id, lsn);
          }
          if (change.op === "dropIndex") this.#dropIndexBuild(change.indexId, lsn);
        }
      }
    }
    this.sequences.commitTxResets(lsn);
    this.#changes?.install(tx, lsn);
    this.#wroteInSession = true;
    this.#afterAppend();
    this.#lastCommitAt = performance.now();
    const receipt = new Receipt(lsn, this.#appender);
    if (request !== null) {
      const record = () => {
        this.ledger.record(hexId(request.clientId), request.sequence, {
          kind: "committed",
          lsn,
          counts: request.counts,
          returning: request.returning,
          command: request.command,
          recordedAtMs: this.#now(),
        });
      };
      if (this.durability === "strict") void receipt.durable.then(record, () => undefined);
      else record();
    }
    this.release(tx);
    this.#changes?.notify();
    return receipt;
  }

  durable(lsn: number): Promise<void> | null {
    return this.#appender.durable(lsn);
  }

  /** Waits until everything appended is durable and no flush can run (tests, benchmarks, close). */
  async quiesce(): Promise<void> {
    for (;;) {
      await this.#recycling;
      await this.#stagingDrops;
      await this.#appender.flush();
      await this.#flushes;
      await this.#merges;
      this.#check();
      const merging = this.#mergeMode === "auto" && this.#nextMerge() !== null;
      if (
        this.#nextFlushReady() === null &&
        !merging &&
        this.#appender.durableLsn >= this.#appender.lastLsn
      )
        return;
      this.#scheduleFlush();
      this.#scheduleMerge();
      // compact() holds the merges back: without a task of its own it would never finish.
      if (this.#compacting) await yieldTask();
    }
  }

  /** Whether a flush could run now, ignoring durability waits. */
  #nextFlushReady(): true | null {
    const held: TableState[] = [];
    for (const state of this.#tables.values()) {
      const prefix = this.#frozenFlushPrefix(state);
      if (prefix === null) continue;
      const to = Math.max(prefix.through, state.flushedThroughLsn);
      if (this.#flushable(state, to)) return true;
      held.push(state);
    }
    for (const state of held)
      if (
        this.#publishableEntries(state, Math.max(this.durableLsn, this.#appender.lastLsn)) !== null
      )
        return true;
    return null;
  }

  flush(): Promise<void> {
    return this.#appender.flush();
  }

  statistics(tableId: number): TableSummary | null {
    const def = this.#catalog.table(tableId);
    let state = this.#tables.get(tableId);
    if (def === undefined || state === undefined) return null;
    // The committed table: an open transaction's TRUNCATE is not yet (a committed one is, even
    // before it is durable).
    while (state.pendingTruncate !== null && state.truncatedLsn === null)
      state = state.pendingTruncate;
    // Only groups with deletions above the bitmaps are visited (not every group).
    let rowCount = state.view.groups.liveRowCount;
    const changed = new Set<number>(state.view.groupDeletes.byGroup.keys());
    for (const groupId of state.view.groupSources.keys()) changed.add(groupId);
    for (const groupId of changed) rowCount -= groupDeletions(state.view, groupId, MAX_LSN).length;
    for (const memtable of state.view.memtables)
      rowCount += memtable.rowCount - memtable.deletions.size;
    const totals = this.#summaries.get(tableId);
    const columns = new Map(def.columns.map((column) => [column.id, column]));
    const liveRows = Math.max(0, rowCount);
    return {
      rowCount: liveRows,
      column: (columnId): ColumnSummary | null => {
        const column = columns.get(columnId);
        const total = totals?.get(columnId);
        if (column === undefined) return null;
        const fixed = fixedWidth(column.type);
        if (total === undefined || liveRows === 0)
          return { nullCount: 0, distinct: null, min: null, max: null, averageWidth: fixed ?? 16 };
        return {
          nullCount: Math.min(total.nullCount, liveRows),
          distinct: null,
          min: total.unbounded ? null : total.min,
          max: total.unbounded ? null : total.max,
          averageWidth: fixed ?? (total.values === 0 ? 16 : total.bytes / total.values),
        };
      },
    };
  }

  #initialMaintenanceStarted = false;

  /** Idempotent owner-ready lifecycle hook; standalone opens start automatically. */
  startInitialMaintenance(): void {
    if (this.#initialMaintenanceStarted || this.#closed) return;
    this.#initialMaintenanceStarted = true;
    // Preserve B3's later-task fold scheduling. The owner may additionally hold all initial
    // flush/merge/recycle work until its ready message has actually reached the page.
    this.#flushes = this.#flushes.then(
      () => new Promise<void>((resolve) => setTimeout(resolve, 0)),
    );
    this.#scheduleFlush();
    this.#scheduleMerge();
    this.#scheduleGroupCompaction();
    if (this.#appender.end >= this.#logRecycleBytes) this.#maybeRecycle();
    if (this.#hasUnclaimedStaging()) this.#armIdlePublish();
  }

  /** In-flight state; completed counters alone do not identify startup work. */
  get maintenanceState() {
    return {
      initialStarted: this.#initialMaintenanceStarted,
      merging: this.#merging,
      flushes: this.#flushesWriting,
      recycling: this.#recycling !== null,
    };
  }

  stats(): WritePathStats {
    let memtableBytes = 0;
    let frozen = 0;
    let runs = 0;
    for (const state of this.#ownedStates()) {
      for (const memtable of state.view.memtables) {
        memtableBytes += memtable.bytes;
        if (awaitsFlush(memtable)) frozen += 1;
      }
      for (const list of state.view.runs.values()) runs += levelZero(list);
    }
    const space = this.#space.stats;
    return {
      appliedLsn: this.appliedLsn,
      durableLsn: this.durableLsn,
      logBytes: this.#appender.end,
      memtableBytes,
      frozenMemtables: frozen,
      frozenMemtableBytes: this.#frozenBytes(),
      borrowedChunkBytes: [...this.#published].reduce(
        (sum, memtable) => sum + memtable.borrowedBytes,
        0,
      ),
      repointedReaders: this.#repointPins > 0 ? this.shared.readers.count : 0,
      repointPins: this.#repointPins,
      levelZeroRuns: runs,
      garbageBytes: space.waitingBytes,
      pins: space.pinCount,
      oldestPin: space.oldestPin,
      backpressure:
        this.#frozenBytes() > FROZEN_MEMTABLE_CAP_BYTES ||
        (this.#mergeMode === "auto" && this.#levelZeroMax() >= this.#stallRuns),
      retainedBytes: space.retainedBytes,
      cacheResidentBytes: space.cache.residentBytes,
    };
  }

  /**
   * One check at a time. Two would share the one thread, so neither would end sooner, and each
   * could hold memory the other waits for, or that the other's storage audit is then refused.
   */
  async checkIntegrity(options?: CheckIntegrityOptions): Promise<IntegrityReport> {
    const closing = this.#checkAbort.signal;
    closing.throwIfAborted();
    const caller = options?.signal;
    caller?.throwIfAborted();
    const signal = caller === undefined ? closing : sharedSignal([closing, caller]);
    const before = this.#checking;
    let done!: () => void;
    const ended = new Promise<void>((resolve) => {
      done = resolve;
    });
    // A check cancelled in the queue ends at once; the next still waits for the one before it.
    this.#checking = before.then(() => ended);
    try {
      await abortable(before, signal);
      return await this.#checkIntegrity(options?.verifyIndexes ?? true, signal);
    } catch (error) {
      // A step that was refused memory names only itself, in a class of its own that no caller
      // knows. To the caller it is the check that did not get its memory, and no sign of damage.
      if (!isBudgetRefusal(error)) throw error;
      throw new MemoryAdmissionError(
        "checkIntegrity",
        Math.max(1, error.bytes),
        this.governorFree(),
        "was refused memory: run it again once memory is free",
      );
    } finally {
      done();
    }
  }

  async #checkIntegrity(verifyIndexes: boolean, signal: AbortSignal): Promise<IntegrityReport> {
    signal.throwIfAborted();
    const issues: string[] = [];
    let storageOk = true;
    const storageChecked = this.#full === null;
    let storageError: string | null = null;
    if (this.#failure !== null) {
      storageOk = false;
      storageError = this.#failure.message;
      issues.push(storageError);
    } else if (this.#space.failed !== null && this.#full === null) {
      storageOk = false;
      storageError = this.#space.failed.message;
      issues.push(storageError);
    } else if (this.#full === null) {
      try {
        await this.#space.audit(signal);
      } catch (error) {
        signal.throwIfAborted();
        // The audit sorts what every root reaches in the owner's own scratch pages. Refused room
        // for them says nothing about the data: the rows and indexes are still checked below.
        const refusal = quotaRefusal(error);
        if (refusal !== null) {
          this.#stopWriting(refusal);
          return this.#checkIntegrity(verifyIndexes, signal);
        }
        if (!isDamage(error)) throw error;
        storageOk = false;
        storageError = error instanceof Error ? error.message : String(error);
        issues.push(storageError);
      }
    }
    signal.throwIfAborted();
    const invalidIndexes: InvalidIndexReport[] = [];
    const corruptIndexes: CorruptIndexReport[] = [];
    let checkedTables = 0;
    let checkedIndexes = 0;

    if (!storageOk) {
      for (const table of this.#catalog.tables) {
        checkedTables++;
        if (!this.#tables.has(table.id))
          issues.push(
            `Missing table state for catalog table "${table.name}" (id ${String(table.id)})`,
          );
        for (const index of table.indexes) {
          checkedIndexes++;
          if (index.invalid === true) {
            invalidIndexes.push({
              table: table.name,
              index: index.name,
              tableId: table.id,
              indexId: index.id,
            });
            issues.push(`Invalid index "${index.name}" on table "${table.name}"`);
          }
        }
      }
      return {
        ok: false,
        storageOk,
        storageChecked,
        storageError,
        invalidIndexes,
        corruptIndexes,
        issues,
        checkedTables,
        checkedIndexes,
      };
    }

    // Waits here while it holds nothing, and again as each index's comparison begins (`openScan`),
    // while it holds `kept` and its snapshot alone.
    const grants = await this.#governor.admitGroup({
      label: "checkIntegrity",
      grants: [
        { label: "checkIntegrity", minimumBytes: CHECK_REPORT_BYTES, spillable: false },
        { label: "checkIntegrity data", minimumBytes: CHECK_DATA_BYTES, spillable: true },
      ],
      signal,
    });
    const [kept, dataGrant] = grants.map(need) as [Grant, Grant];
    const sorts: SortState = { refused: false, asksRoom: true };
    let snapshot: SnapshotImpl | null = null;
    try {
      if (!kept.allocate(CHECK_REPORT_BYTES)) throw new ReadDeniedError(CHECK_REPORT_BYTES);
      snapshot = this.pin({ label: "checkIntegrity", atLeastLsn: this.appliedLsn });
      // Only the snapshot is read from here on: a table dropped since is still whole in it.
      const dataError = await this.#verifyTableDataIntegrity(snapshot, dataGrant, issues, signal);
      dataGrant.close();
      if (dataError !== null) {
        storageOk = false;
        storageError = dataError;
      }
      if (!verifyIndexes || !storageOk) {
        for (const table of snapshot.catalog.tables) {
          checkedTables++;
          if (!snapshot.state.tables.has(table.id))
            issues.push(
              `Missing table state for catalog table "${table.name}" (id ${String(table.id)})`,
            );
          for (const index of table.indexes) {
            checkedIndexes++;
            if (index.invalid === true) {
              invalidIndexes.push({
                table: table.name,
                index: index.name,
                tableId: table.id,
                indexId: index.id,
              });
              issues.push(`Invalid index "${index.name}" on table "${table.name}"`);
            }
          }
        }
        return {
          ok:
            storageOk &&
            invalidIndexes.length === 0 &&
            corruptIndexes.length === 0 &&
            issues.length === 0,
          storageOk,
          storageChecked,
          storageError,
          invalidIndexes,
          corruptIndexes,
          issues,
          checkedTables,
          checkedIndexes,
        };
      }
      for (const def of snapshot.catalog.tables) {
        signal.throwIfAborted();
        checkedTables++;
        if (!snapshot.state.tables.has(def.id)) {
          issues.push(`Missing table state for catalog table "${def.name}" (id ${String(def.id)})`);
          for (const index of def.indexes) {
            checkedIndexes++;
            if (index.invalid === true) {
              invalidIndexes.push({
                table: def.name,
                index: index.name,
                tableId: def.id,
                indexId: index.id,
              });
              issues.push(`Invalid index "${index.name}" on table "${def.name}"`);
            }
          }
          continue;
        }
        const table = snapshot.internalTable(def.id);
        for (const index of def.indexes) {
          signal.throwIfAborted();
          checkedIndexes++;
          if (index.invalid === true) {
            invalidIndexes.push({
              table: def.name,
              index: index.name,
              tableId: def.id,
              indexId: index.id,
            });
            issues.push(`Invalid index "${index.name}" on table "${def.name}"`);
            continue;
          }
          await this.#verifyIndexIntegrity(
            { snapshot, table, def, index, kept, signal, sorts },
            corruptIndexes,
            issues,
          );
        }
      }
    } finally {
      snapshot?.release();
      for (const grant of grants) grant.close();
    }

    return {
      ok: invalidIndexes.length === 0 && corruptIndexes.length === 0 && issues.length === 0,
      storageOk,
      storageChecked,
      storageError,
      invalidIndexes,
      corruptIndexes,
      issues,
      checkedTables,
      checkedIndexes,
    };
  }

  /**
   * Stream-verifies blob checksums for all live table groups (group root, deletion bitmap,
   * row-id column, column directories, sketches, summaries, dictionaries, column pages, and
   * out-of-line large-value parts) directly against storage so on-disk corruption in non-indexed
   * columns is never masked by cached reads or index-only checks.
   */
  async #verifyTableDataIntegrity(
    snapshot: SnapshotImpl,
    checkGrant: Grant,
    issues: string[],
    signal: AbortSignal,
  ): Promise<string | null> {
    // Some of the grant is allocated from the start: no request of it then waits for memory another
    // holder pins (index-check.ts `checkRoom`).
    if (!checkGrant.allocate(CHECK_DATA_BYTES)) throw new ReadDeniedError(CHECK_DATA_BYTES);
    let buffer = new Uint8Array(CHECK_DATA_BYTES);
    let bufferCharged = CHECK_DATA_BYTES;
    let firstError: string | null = null;
    const allocCheck = (bytes: number): Promise<void> =>
      withRoom(
        checkGrant,
        (budget) => {
          if (!budget.allocate(bytes)) throw new ReadDeniedError(bytes);
        },
        signal,
      );
    const ensureBuffer = async (size: number): Promise<void> => {
      if (size <= buffer.length) return;
      const needed = size - bufferCharged;
      await allocCheck(needed);
      bufferCharged += needed;
      buffer = new Uint8Array(size);
    };
    const verifyRawBlob = async (
      offset: number,
      length: number,
      checksum: number,
      label: string,
    ): Promise<Uint8Array> => {
      signal.throwIfAborted();
      if (length === 0) {
        if (xxHash32(NO_BYTES) !== checksum)
          throw new StoreCorruptionError(
            `Corrupt table data blob (${label}) at offset ${String(offset)}: checksum mismatch`,
          );
        return NO_BYTES;
      }
      await ensureBuffer(length);
      const view = buffer.subarray(0, length);
      await this.#session.readDataInto(offset, view);
      if (xxHash32(view) !== checksum)
        throw new StoreCorruptionError(
          `Corrupt table data blob (${label}) at offset ${String(offset)}: checksum mismatch`,
        );
      return view;
    };
    const verifyBlobRef = (ref: BlobRef, label: string): Promise<Uint8Array> =>
      verifyRawBlob(ref.extent.offset + ref.offset, ref.length, ref.checksum, label);

    try {
      for (const def of snapshot.catalog.tables) {
        signal.throwIfAborted();
        if (!snapshot.state.tables.has(def.id)) continue;
        const table = snapshot.internalTable(def.id);
        const groups = table.tableView.groups;
        for (let g = 0; g < groups.count; g++) {
          signal.throwIfAborted();
          if (taskClock.due()) {
            await yieldTask();
            signal.throwIfAborted();
          }
          const group = groups.get(g);
          const groupLabel = `table "${def.name}" group ${String(group.groupId)}`;
          let rootCharge = 0;
          try {
            const rootBytes = await verifyBlobRef(group.root, `${groupLabel} root`);
            const parsedRoot = await withRoom(
              checkGrant,
              (budget) => decodeGroupRoot(rootBytes, budget),
              signal,
            );
            rootCharge = parsedRoot.charge;
            const groupRoot = parsedRoot.value;
            if (group.deletions !== null)
              await verifyBlobRef(group.deletions, `${groupLabel} deletions`);
            if (groupRoot.rowIds.kind === "column")
              await verifyBlobRef(groupRoot.rowIds.ref, `${groupLabel} rowIds`);
            for (const column of groupRoot.columns) {
              signal.throwIfAborted();
              if (taskClock.due()) {
                await yieldTask();
                signal.throwIfAborted();
              }
              const colLabel = `${groupLabel} column ${String(column.columnId)}`;
              const dirBytes = await verifyBlobRef(column.directory, `${colLabel} directory`);
              const directory = parseDirectory(dirBytes, column.data.length);
              if (column.distinctSketch !== null)
                await verifyBlobRef(column.distinctSketch, `${colLabel} distinctSketch`);
              if (column.aggregateSummary !== null)
                await verifyBlobRef(column.aggregateSummary, `${colLabel} aggregateSummary`);
              const chunkBase = column.data.extent.offset + column.data.offset;
              if (directory.dictionary !== null) {
                await verifyRawBlob(
                  chunkBase + directory.dictionary.offset,
                  directory.dictionary.length,
                  directory.dictionary.checksum,
                  `${colLabel} dictionary`,
                );
              }
              for (let p = 0; p < directory.pages.length; p++) {
                signal.throwIfAborted();
                if (taskClock.due()) {
                  await yieldTask();
                  signal.throwIfAborted();
                }
                const page = need(directory.pages[p]);
                const pageBytes = await verifyRawBlob(
                  chunkBase + page.offset,
                  page.length,
                  page.checksum,
                  `${colLabel} page ${String(p)}`,
                );
                if (page.largeRegion !== undefined) {
                  let rawPage: Uint8Array;
                  let pageCopyCharge = 0;
                  try {
                    const isGzip = (page.encoding & PageEncoding.gzip) !== 0;
                    const rawLen = isGzip ? inflatedLength(pageBytes) : pageBytes.length;
                    await allocCheck(rawLen);
                    pageCopyCharge = rawLen;
                    if (isGzip) {
                      rawPage = new Uint8Array(rawLen);
                      await inflateInto(pageBytes, rawPage);
                    } else {
                      rawPage = pageBytes.slice();
                    }
                    const view = parsePage(
                      rawPage,
                      page,
                      directory.tag,
                      directory.scale,
                      directory.dictionary?.rowCount,
                    );
                    if (view.large !== null && view.unsigned !== null && view.data !== null) {
                      for (let row = 0; row < view.rowCount; row++) {
                        if (((view.large[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
                        const pointer = decodePointer(
                          view.data,
                          view.unsigned[row] ?? 0,
                          view.unsigned[row + 1] ?? 0,
                        );
                        for (const part of partsOf(pointer)) {
                          await verifyRawBlob(
                            chunkBase + part.offset,
                            part.length,
                            part.checksum,
                            `${colLabel} page ${String(p)} large value`,
                          );
                        }
                      }
                    }
                  } finally {
                    if (pageCopyCharge > 0) checkGrant.free(pageCopyCharge);
                  }
                }
              }
            }
          } catch (error) {
            signal.throwIfAborted();
            if (!isDamage(error)) throw error;
            const message = error instanceof Error ? error.message : String(error);
            firstError ??= message;
            issues.push(message);
          } finally {
            if (rootCharge > 0) checkGrant.free(rootCharge);
          }
        }
      }
    } finally {
      checkGrant.free(bufferCharged);
    }
    return firstError;
  }

  async #verifyIndexIntegrity(
    input: IndexCheckInput,
    corruptIndexes: CorruptIndexReport[],
    issues: string[],
  ): Promise<void> {
    const { def, index, signal } = input;
    const host: IndexCheckHost = {
      governor: this.#governor,
      pieceBytes: this.indexBuildBytes,
      check: () => {
        this.#checkReadable();
      },
      startSort: (grant) => this.#checkSort(input, grant),
      endSort: (sort) => this.#discardBuild(sort),
      hasDiskRoom: (bytes) => this.#hasTemporaryRoom(bytes, input),
      writeWaitedMs: () => this.#credits.waitedMs,
    };
    const corrupt = (missing: number | null, orphans: number | null, issue: string) => {
      corruptIndexes.push({
        table: def.name,
        index: index.name,
        tableId: def.id,
        indexId: index.id,
        missingEntries: missing,
        orphanEntries: orphans,
      });
      issues.push(`Index "${index.name}" on table "${def.name}" ${issue}`);
    };
    try {
      const { missing, orphans } = await checkIndex(host, input);
      if (missing > 0 || orphans > 0)
        corrupt(
          missing,
          orphans,
          `disagrees with table rows (${String(missing)} missing, ${String(orphans)} orphan)`,
        );
    } catch (error) {
      signal.throwIfAborted();
      if (error instanceof IndexSortError) throw error.cause;
      if (!isDamage(error)) throw error;
      const message = error instanceof Error ? error.message : String(error);
      corrupt(null, null, `failed verification before completion: ${message}`);
    }
  }

  /**
   * Whether `bytes` of temporary data leave `DISK_HEADROOM_BYTES` for other writes, as far as the
   * platform says: a write of the database itself that finds the store full stops all writes.
   */
  async #hasTemporaryRoom(
    bytes: number,
    { sorts, signal }: Pick<IndexCheckInput, "sorts" | "signal">,
  ): Promise<boolean> {
    if (this.#full !== null) return false;
    if (!sorts.asksRoom) return true;
    const room = await roomOf(this.#session, signal);
    // One that did not answer in time may never do: a check waits for it once, not for each piece.
    if (room === "late") sorts.asksRoom = false;
    if (typeof room !== "number") return true;
    // A file keeps the length it has: what is free inside it is stored already.
    const inside = this.#session.reclaimsInterior === true ? 0 : this.#space.stats.freeBytes;
    return room + inside >= bytes + DISK_HEADROOM_BYTES;
  }

  /** The sorted runs of a check's expected entries: an index build of the check's own memory. */
  #checkSort({ def, index, signal }: IndexCheckInput, grant: Grant): IndexBuild {
    // No commit's sequence: nothing publishes these runs.
    const sort = new IndexBuild(def.id, index.id, -1, {
      space: this.#space,
      budget: grant,
      policy: { ...this.#mergePolicy, fanIn: SORT_FAN_IN },
      signal,
      check: () => {
        this.#checkReadable();
      },
      step: (work) => this.#trackStaging(work()),
      preflight: (bytes) => {
        if (!grant.allocate(bytes)) throw new ReadDeniedError(bytes);
        grant.free(bytes);
      },
    });
    this.#builds.add(sort);
    return sort;
  }

  async reindex(options: ReindexOptions = {}): Promise<ReindexReport> {
    try {
      return await this.#reindex(options);
    } catch (error) {
      throw this.#reasonFor(error);
    }
  }

  async #reindex(options: ReindexOptions): Promise<ReindexReport> {
    this.#check();
    const signal = options.signal;
    signal?.throwIfAborted();
    if (options.indexName !== undefined && options.tableName === undefined)
      throw new TypeError("reindex requires tableName when indexName is specified");

    const tx = await this.begin({
      label: "reindex",
      ...(signal === undefined ? {} : { signal }),
    });
    let committed = false;
    try {
      signal?.throwIfAborted();
      const catalog = tx.catalog;
      const referencedByFk = new Set<number>();
      for (const table of catalog.tables)
        for (const fk of table.foreignKeys) {
          referencedByFk.add(fk.parentIndexId);
          if (fk.supportIndexId !== null) referencedByFk.add(fk.supportIndexId);
        }
      const isRebuildable = (table: TableDef, index: IndexDef): boolean =>
        index.role === "secondary" &&
        table.primaryKey !== index.id &&
        !referencedByFk.has(index.id);

      const targets: Array<{ readonly table: TableDef; readonly index: IndexDef }> = [];
      if (options.tableName !== undefined) {
        const table = catalog.tableByName(options.tableName);
        if (table === undefined)
          throw new CatalogChangeError(`Table "${options.tableName}" does not exist`, "42P01");
        if (options.indexName !== undefined) {
          const index = table.indexes.find((candidate) => candidate.name === options.indexName);
          if (index === undefined)
            throw new CatalogChangeError(
              `Index "${options.indexName}" does not exist on table "${table.name}"`,
              "42P01",
            );
          if (!isRebuildable(table, index))
            throw new CatalogChangeError(
              `Index "${index.name}" on table "${table.name}" belongs to a constraint or foreign key and cannot be reindexed independently`,
              "2BP01",
            );
          targets.push({ table, index });
        } else {
          for (const index of table.indexes)
            if (isRebuildable(table, index)) targets.push({ table, index });
        }
      } else {
        for (const table of catalog.tables)
          for (const index of table.indexes)
            if (isRebuildable(table, index)) targets.push({ table, index });
      }

      if (targets.length === 0) {
        tx.rollback();
        return { rebuilt: [], stillInvalid: [], changedTableIds: [] };
      }

      const stmt = tx.statement({
        rules: () => REINDEX_EMPTY_RULES,
        ...(signal === undefined ? {} : { signal }),
      });
      const rebuilt: InvalidIndexReport[] = [];
      const stillInvalid: InvalidIndexReport[] = [];
      const changedTables = new Set<number>();
      try {
        for (const { table, index } of targets) {
          signal?.throwIfAborted();
          await stmt.changeCatalog({ kind: "dropIndex", indexId: index.id });
          const created = await stmt.changeCatalog({
            kind: "createIndex",
            index: {
              name: index.name,
              tableId: table.id,
              columnIds: index.columnIds,
              unique: index.unique,
              role: "secondary",
              ...(index.keyLimit === undefined ? {} : { keyLimit: index.keyLimit }),
              ...(index.directions === undefined ? {} : { directions: index.directions }),
              ...(index.nulls === undefined ? {} : { nulls: index.nulls }),
              ...(index.managed === undefined ? {} : { managed: index.managed }),
            },
          });
          const newId = created.id ?? index.id;
          const nextIndex = tx.catalog.index(newId);
          const entry: InvalidIndexReport = {
            table: table.name,
            index: index.name,
            tableId: table.id,
            indexId: newId,
          };
          changedTables.add(table.id);
          if (nextIndex?.invalid === true) stillInvalid.push(entry);
          else rebuilt.push(entry);
        }
        await stmt.end(signal);
      } catch (error) {
        stmt.rollback();
        throw error;
      }

      const receipt = await tx.commit(null);
      committed = true;
      if (this.durability === "strict") await receipt.durable;
      return {
        rebuilt,
        stillInvalid,
        changedTableIds: [...changedTables],
      };
    } catch (error) {
      if (!committed) tx.rollback();
      throw error;
    }
  }

  /**
   * The write path's own resident bytes: memtables and the resident parts of the index runs it
   * has opened (fences, block refs, Bloom filters). Pages and run blocks live in the space's cache,
   * which the governor accounts for apart.
   */
  residentBytes(): number {
    let total = 0;
    for (const state of this.#ownedStates())
      for (const memtable of state.view.memtables) total += memtable.bytes;
    for (const reader of this.#runReaders.values())
      if (!(reader instanceof Promise)) total += reader.bytes;
    return total;
  }

  #frozenBytes(): number {
    let total = 0;
    for (const state of this.#tables.values())
      for (const memtable of state.view.memtables)
        if (awaitsFlush(memtable)) total += memtable.bytes;
    return total;
  }

  get databaseId(): bigint {
    return this.#root.databaseId;
  }

  close(): Promise<void> {
    this.#checkAbort.abort(new WritePathClosedError());
    // A closed engine never waits for growth: even a failed close frees the governor for
    // recovery's new engine (owner/native.ts reopens after an indeterminate import).
    return (this.#closing ??= this.#closeNow().finally(() => this.#ownerClaim?.release()));
  }

  #drainingClose = false;
  #wroteInSession = false;

  async #closeNow(): Promise<void> {
    if (this.#closed) return;
    // If this session wrote to the log and a log recycle is already running or due
    // (`>= logRecycleBytes`) on an idle, healthy database (no open/queued writer), let it
    // finish before marking closed so reopen avoids replaying an oversized WAL and restarting
    // the same multi-table recycle on top of queries. Read-only opens skip this so opening and
    // closing over a crash tail neither stalls close nor mutates the unrecycled log.
    const isHealthy = (): boolean => !this.#halted;
    if (
      this.#wroteInSession &&
      this.#holder === null &&
      !this.#claimed &&
      isHealthy() &&
      this.#queue.length === 0
    ) {
      this.#drainingClose = true;
      if (this.#commitRuns.size > 0) await Promise.allSettled(this.#commitRuns);
      if (
        isHealthy() &&
        (this.#recycling !== null || this.#appender.end >= this.#logRecycleBytes)
      ) {
        if (this.#recycling === null) this.#maybeRecycle();
        await this.#recycling;
      }
    }
    this.#closed = true;
    this.#unregisterLifetime?.();
    this.#unregisterLifetime = null;
    this.#unwatchQuiet?.();
    this.#nativeSteps.cancel(new WritePathClosedError());
    this.#credits.cancel(new WritePathClosedError());
    this.#commitAbort.abort(new WritePathClosedError());
    let commandFailure: { reason: unknown } | null = null;
    try {
      await this.#holder?.closeNativeCommands();
    } catch (reason) {
      // The adapter fences its work and retires its own metadata before rejecting.
      // Native rollback/accounts still close even when a controller cleanup reports an error.
      commandFailure = { reason };
    }
    ownedOrNone(this.#signal)?.removeEventListener("abort", this.#abortCommit);
    if (this.#idleTimer !== null) clearTimeout(this.#idleTimer);
    this.#idleTimer = null;
    if (this.#compactionTimer !== null) clearTimeout(this.#compactionTimer);
    this.#compactionTimer = null;
    // A sliced admission calculation retains its input state until cancellation settles.
    await Promise.allSettled(this.#minimumRuns);
    // Staging owns memtables until its writer has settled. Rollback may release them.
    await Promise.allSettled(this.#stagingRuns);
    await Promise.allSettled(this.#commitRuns);
    // Stopped above: once the last has ended, no check reads the store or holds its memory.
    await this.#checking;
    await this.sequences.settled();
    this.#holder?.rollback();
    for (const waiter of this.#queue.splice(0)) waiter.reject(new WritePathClosedError());
    await this.#recycling;
    await this.#compactionRunning;
    await this.#flushes;
    await this.#stagingDrops;
    // A running merge stops at its next slice and aborts its writer.
    await this.#merges;
    // An idle publication already started finishes (or, not yet publishing, sees close and
    // stops) before anything is released: nothing publishes after close resolves.
    await this.#idleRun;
    // An idle spill already started (freeze, flush, no-change publication) finishes or, not yet
    // publishing, sees close and stops, like the idle publication.
    await this.#spillRun;
    await this.#flushes;
    try {
      if (this.#appender.failure === null) await this.#appender.close();
      // Relaxed commits a failed log never stored: their callers were told they had committed.
      else if (this.durability === "relaxed" && this.durableLsn < this.appliedLsn)
        throw this.#appender.failure;
    } finally {
      this.keys.close();
      this.#currentPin?.release();
      this.#currentPin = null;
      this.#unbindMetadataCaches();
      for (const cache of this.#metadataCaches) cache.close();
      this.#lists.close();
      for (const source of this.#pendingStagedSources) {
        source.queued = false;
        source.release();
      }
      this.#pendingStagedSources = [];
      for (const state of this.#ownedStates()) {
        for (const staging of state.stagings.values())
          for (const source of staging.sources) source.release();
        state.stagings.clear();
      }
      for (const state of this.#ownedStates())
        for (const memtable of state.view.memtables) memtable.staged?.extents.close();
      for (const memtable of this.#published) memtable.staged?.extents.close();
      await Promise.allSettled(this.#stagingRuns);
      for (const build of this.#builds) build.settle();
      this.#builds.clear();
      this.#ftsPending = null;
      this.#changes?.close();
      this.#changes = null;
      await this.#ftsMutations?.close();
      this.#ftsMutations = null;
      this.#ftsRenderer = null;
      this.#chargeMetadata(-this.#ftsMetadataBytes);
      this.#ftsMetadataBytes = 0;
      await this.#nativeSteps.close();
      this.#metadataGrant.close();
      this.#columns.close();
      this.#body.close();
      this.#sequenceBody.close();
      this.#commitBuffers.close();
      this.#grant.free(OBJECT_OVERHEAD_BYTES);
      // A read pin belongs to its caller until execution settles. Closing this
      // writer cannot free arrays still retained by that reader. Hand the existing
      // native row account and arena pool to the older-reader release fence; no
      // copies, new credit or wait on a reader that may itself be awaiting close().
      this.#arenaPool.clear();
      this.#grant.onReclaimRequest(() => {
        this.#arenaPool.clear();
        return releaseIdle(this.#grant);
      });
      releaseIdle(this.#grant);
      this.#credits.close({ keepRowsForReaders: true });
      // Readers keep the closed engine's rows; a new engine may take the governor.
      this.#ownerClaim?.release();
      const owned = [...this.#ownedStates()];
      this.#holdRelease(() => {
        for (const state of owned)
          for (const memtable of state.view.memtables) memtable.releaseAll();
        for (const memtable of this.#published) memtable.releaseAll();
        this.#arenaPool.close();
        this.#grant.close();
      });
    }
    if (commandFailure) throw commandFailure.reason;
  }

  /** A refused open has no caller-owned readers: release native owners before their grants.
   * Normal close instead defers resident ownership until existing read pins release.
   * This does not touch the appender or publish: open may fail before either is ready. */
  async #releaseOwned(): Promise<void> {
    this.keys.close();
    for (const state of this.#ownedStates())
      for (const memtable of state.view.memtables) memtable.releaseAll();
    for (const memtable of this.#published) memtable.releaseAll();
    this.#currentPin?.release();
    this.#currentPin = null;
    this.#unbindMetadataCaches();
    for (const cache of this.#metadataCaches) cache.close();
    this.#lists.close();
    for (const build of this.#builds) build.settle();
    this.#builds.clear();
    this.#ftsPending = null;
    await this.#ftsMutations?.close();
    this.#ftsMutations = null;
    this.#ftsRenderer = null;
    this.#chargeMetadata(-this.#ftsMetadataBytes);
    this.#ftsMetadataBytes = 0;
    await this.#nativeSteps.close();
    this.#metadataGrant.close();
    this.#columns.close();
    this.#body.close();
    this.#sequenceBody.close();
    this.#commitBuffers.close();
    this.#arenaPool.close();
    this.#grant.free(OBJECT_OVERHEAD_BYTES);
    this.#grant.close();
    this.#credits.close();
    this.#ownerClaim?.release();
  }

  // ── Shared caches ────────────────────────────────────────────────────────────────────────

  /**
   * One space pin per live `ManifestRoot`, shared by every `WriteState` that references that root.
   * Inside `space.publish()`, `RootPins.advance()` moves `space.generation` from `G` to `G + 1`
   * before `publish()` returns; any concurrent `#publishState()` during that window still sees
   * `this.#root === R_G` and MUST reuse `R_G`'s pin at generation `G` instead of pinning `G + 1`
   * and letting ticket `G + 1` reclaim `R_G`'s retired extents (e.g. deletion bitmaps) while
   * readers holding that `WriteState` are still scanning them.
   */
  readonly #rootPins = new Map<ManifestRoot, { pin: SpacePin; count: number }>();
  readonly #statePins = new Map<WriteState, { pin: SpacePin; count: number }>();

  #pinRoot(root: ManifestRoot, label: string, budget: ByteBudget): SpacePin {
    let held = this.#rootPins.get(root);
    if (held === undefined) {
      held = { pin: this.#space.pin(label, budget), count: 0 };
      this.#rootPins.set(root, held);
    }
    held.count += 1;
    let released = false;
    const pinBytesValue = held.pin.bytes;
    return {
      label,
      get generation() {
        return held.pin.generation;
      },
      ...(pinBytesValue === undefined ? {} : { bytes: pinBytesValue }),
      get released() {
        return released;
      },
      release: () => {
        if (released) return;
        released = true;
        held.count -= 1;
        if (held.count > 0) return;
        held.pin.release();
        this.#rootPins.delete(root);
      },
    };
  }

  #pinState(state: WriteState, label: string, budget: ByteBudget = this.#pinBudget): SpacePin {
    let held = this.#statePins.get(state);
    if (held === undefined) {
      held = { pin: this.#pinRoot(state.root, label, budget), count: 0 };
      this.#statePins.set(state, held);
      this.#stateBytesVersion++;
      this.#retainState(state);
    }
    held.count += 1;
    return new StatePin(held, label, this.#statePins, state, (released) => {
      this.#stateBytesVersion++;
      this.#releaseState(released);
    });
  }

  /**
   * `site` names the opener's reads (`READ_SITES`; diagnostics and tests).
   *
   * `reading`: a statement's read opens it, while the statement keeps its own memory. Left waiting
   * like the owner's work, two lookups waited for good for 104 bytes beside a parked cursor, for
   * memory they held themselves. So the growth is part of their read step: it may use the progress
   * reserve, and is refused (53200) rather than left waiting for an outside event.
   */
  #runReader(ref: RunRef, site?: string, reading = false): RunReader | Promise<RunReader> {
    const known = this.#runsByRef.get(ref);
    if (known !== undefined) return known;
    const key = blobKey(ref.entries);
    const cached = this.#runReaders.get(key);
    if (cached !== undefined) {
      if (!(cached instanceof Promise)) this.#rememberReader(ref, cached);
      return cached;
    }
    // Its resident parts are charged to the metadata grant before they are built (runs.ts), and
    // its reads too: a refusal is metadata pressure, which this retry waits out, never a
    // ReadDeniedError failing the merge (or flush) that opened it.
    const opened = this.#metadataRetry(
      () => RunReader.open(this.#space, ref, this.#metadataBudget, this.#metadataBudget, site),
      undefined,
      reading,
      undefined,
      reading,
    );
    if (opened instanceof Promise) {
      this.#runReadersPending++;
      const pending = opened
        .then((reader) => {
          // A drop while it opened took the entry away: give the charge back.
          if (this.#runReaders.get(key) === pending) {
            this.#runReaders.set(key, reader);
            this.#runReadersChanged();
            this.#rememberReader(ref, reader);
          } else this.#chargeMetadata(-reader.bytes);
          return reader;
        })
        .finally(() => {
          this.#runReadersPending--;
          this.#reclaimable();
          this.#credits.notifyReclaimable();
          this.#nativeProgress();
        });
      this.#runReaders.set(key, pending);
      pending.catch(() => {
        this.#runReaders.delete(key);
        this.#runReadersChanged();
      });
      return pending;
    }
    this.#runReaders.set(key, opened);
    this.#runReadersChanged();
    this.#rememberReader(ref, opened);
    return opened;
  }

  /** `#runReader` for the owner's own work. It may join an open that a read began: when that one is
   * refused for memory, it opens its own, which waits. */
  async #ownRunReader(ref: RunRef, site?: string): Promise<RunReader> {
    for (;;) {
      const joined = this.#runReaders.get(blobKey(ref.entries)) instanceof Promise;
      try {
        return await this.#runReader(ref, site);
      } catch (error) {
        if (!joined || !(error instanceof MemoryAdmissionError)) throw error;
      }
    }
  }

  #rememberReader(ref: RunRef, reader: RunReader): void {
    if (this.#runsByRef.has(ref)) return;
    this.#runsByRef.set(ref, reader);
    this.#minimumReaders++;
    this.#minimumState = null;
    this.#nativeProgress(true);
  }

  /** `budget` pays for the read (default: the write path's rows grant). A flush passes the
   * metadata budget, so a refusal is metadata pressure its retry unwinds and waits out. */
  #bitmap(
    ref: BlobRef,
    rowCount: number,
    budget: ByteBudget = this.#grant,
    site?: string,
  ): Uint32Array | Promise<Uint32Array> {
    const peeked = this.#space.peek(ref, site === undefined ? undefined : { site });
    const decode = (bytes: Uint8Array) => decodeDeletionBitmap(bytes, rowCount);
    if (peeked !== null) return decode(peeked);
    return readBlob(this.#space, ref, budget, site).then(decode);
  }

  // ── Flush and publish ────────────────────────────────────────────────────────────────────

  /** The flush loop is running (between `#scheduleFlush`'s start and its end). */
  #flushLoop = false;
  readonly #flushStepWaiters = new Set<() => void>();

  #notifyFlushStep(): void {
    if (this.#flushStepWaiters.size === 0) return;
    for (const wake of [...this.#flushStepWaiters]) {
      this.#flushStepWaiters.delete(wake);
      wake();
    }
  }

  #waitFlushStep(): Promise<void> {
    if (!this.#flushLoop && !this.#flushScheduled) return this.#flushes;
    return new Promise<void>((resolve) => {
      this.#flushStepWaiters.add(resolve);
    });
  }

  #scheduleFlush(): void {
    if (this.#flushScheduled || this.#closed) return;
    this.#flushScheduled = true;
    this.#flushes = this.#flushes.then(async () => {
      this.#flushScheduled = false;
      this.#flushLoop = true;
      try {
        for (;;) {
          if (this.#halted || this.#closed) return;
          // Choosing the next flush may publish a state (#freezeBuilds), whose pin is metadata:
          // a refusal there waits for the metadata and chooses again (#70 round 8: outside this
          // try it rejected the chain without a failure, so the loop never flushed again and
          // close() threw the raw ParseBudgetError with 18 MB still held).
          let work: Promise<void> | null;
          try {
            const chosen = this.#metadataRetry(() => ({ work: this.#nextFlush() }), this.#signal);
            work = (chosen instanceof Promise ? await chosen : chosen).work;
          } catch (error) {
            if (!this.closed) this.#fail(error);
            return;
          }
          if (work === null) {
            this.#armIdlePublish();
            return;
          }
          const before = this.#flushProgress();
          try {
            await work;
          } catch (error) {
            // A cut that no longer fits is declined, not thrown (`#nextRootIf`). What still
            // fails a flush fails the write path (the store, the extent-list sink), typed: an
            // invariant's bare TypeError or RangeError arrives as WritePathInvariantError.
            if (!this.closed) this.#fail(error);
            return;
          }
          this.#notifyFlushStep();
          // Invariant: every flush the loop runs makes progress (a publication, an abandoned
          // flush of a dropped table, or durability for a wait); otherwise it stops rather than
          // spin.
          if (this.#flushProgress() === before) return;
        }
      } finally {
        this.#flushLoop = false;
        this.#notifyFlushStep();
        // The flushed memtables' arenas are now idle credit a queued admission may reclaim.
        this.#reclaimable();
      }
    });
  }

  #spilling = false;
  /** The running idle spill; close waits for it (nothing publishes after close resolves). */
  #spillRun: Promise<void> | null = null;
  /** The last logged change an idle-spill publication was made for (none: -1). */
  #spillPublishedAt = -1;
  /** `publications` after it: one held below that change is tried again once another came. */
  #spillPublication = -1;

  /** Idle state only a publication releases, not yet published for: FTS mutation entries past
   * the covered LSN, or pending index records. */
  #unpublishedIdleState(): boolean {
    const last = this.#appender.lastLsn;
    if (
      this.#spillPublishedAt === last &&
      (this.#root.globalLsn >= last || this.#spillPublication === this.publications)
    )
      return false;
    const mutations = this.#ftsMutations;
    return (
      this.#pendingIndexes.size > 0 ||
      (mutations !== null && Math.min(mutations.appliedLsn, this.durableLsn) > this.#ftsCoveredLsn)
    );
  }

  /** The table's live memtable when it holds unflushed content of any kind: rows, index key
   * deltas (inserts, tombstones, updates) or deletions (no transaction is open: all committed). */
  #liveContent(state: TableState): Memtable | null {
    if (state.pendingTruncate !== null) return null; // flushes once its truncate is durable
    const memtable = state.view.memtables[state.view.memtables.length - 1];
    return memtable?.state === "live" &&
      (memtable.rowCount > 0 || hasDeltaEntries(memtable) || memtable.deletions.size > 0)
      ? memtable
      : null;
  }

  /** An empty live memtable still retaining preallocated delta buffers (for example after rollback). */
  #emptyLiveMemtable(state: TableState): Memtable | null {
    if (state.pendingTruncate !== null) return null;
    const memtable = state.view.memtables[state.view.memtables.length - 1];
    return memtable?.state === "live" &&
      memtable.rowCount === 0 &&
      !hasDeltaEntries(memtable) &&
      memtable.deletions.size === 0 &&
      memtable.bytes > 0
      ? memtable
      : null;
  }

  /**
   * Reclaim on an idle writer (GOVERNOR-WAIT-POLICY, lifetime holdings): unflushed memtable rows
   * are credit only a flush frees, and without another write no flush comes, so a queued
   * admission would wait on them indefinitely. They are spilled instead: frozen and flushed, as
   * memtable pressure does (`#relieve`). Only with no transaction on the write slot, so every
   * frozen row is committed. Deferred out of the governor's drain: republishing the state
   * charges its pin, which may need the metadata grant to grow.
   */
  #spillIdleMemtables(cleanHolder?: TransactionImpl): boolean {
    if (this.#spilling) return true;
    const canHold = () =>
      this.#holder === null ||
      (cleanHolder !== undefined && this.#holder === cleanHolder && cleanHolder.isClean);
    if (this.#closed || this.#halted || !canHold()) return false;
    if (
      ![...this.#tables.values()].some(
        (state) => this.#liveContent(state) !== null || this.#emptyLiveMemtable(state) !== null,
      ) &&
      !this.#unpublishedIdleState()
    )
      return false;
    this.#spilling = true;
    this.#spillRun = Promise.resolve()
      .then(() =>
        this.#metadataRetry(() => {
          // Re-checked on every attempt: a transaction may take the slot while this waits.
          if (!canHold()) return false;
          let frozen = false;
          const dropped: Memtable[] = [];
          const prevViews: Array<{ state: TableState; view: TableView }> = [];
          for (const state of this.#tables.values()) {
            const memtable = this.#liveContent(state);
            if (memtable !== null) {
              memtable.state = "frozen";
              state.view = { ...state.view };
              frozen = true;
              continue;
            }
            const empty = this.#emptyLiveMemtable(state);
            if (empty !== null) {
              prevViews.push({ state, view: state.view });
              state.view = {
                ...state.view,
                memtables: state.view.memtables.slice(0, -1),
              };
              dropped.push(empty);
            }
          }
          // Republished even when an earlier attempt froze and then failed to pin.
          try {
            this.#publishState();
          } catch (error) {
            for (const { state, view } of prevViews) state.view = view;
            throw error;
          }
          if (dropped.length > 0) {
            const held = this.#claimRelease(dropped);
            this.#holdRelease(
              () => {
                for (const memtable of held) memtable.releaseAll();
              },
              () => this.#memtableReleaseBytes(held),
              "resident",
            );
          }
          return frozen || this.#hasFrozen();
        }),
      )
      .then(async (frozen) => {
        if (frozen) {
          this.#scheduleFlush();
          await this.#flushes;
        }
        // State only a publication releases (uncovered FTS mutation entries, unsettled index
        // records): one root with no table changes, once per logged change, so repeated reclaim
        // requests never publish in a loop.
        if (!this.#closed && !this.#halted && canHold() && this.#unpublishedIdleState()) {
          const at = this.#appender.lastLsn;
          // The root claims what is durable: before that it would settle nothing of `at`'s.
          await this.#appender.durable(at);
          // Marked only once published: a skipped publication (a transaction took the slot)
          // leaves the state eligible for the next idle reclaim.
          if (
            await this.#metadataAsync(() =>
              this.#publishUnchanged("idle spill", () => !this.closed && canHold()),
            )
          ) {
            this.#spillPublishedAt = at;
            this.#spillPublication = this.publications;
          }
        }
      })
      .catch((error: unknown) => {
        if (!this.closed) this.#fail(error);
      })
      .finally(() => {
        this.#spilling = false;
        this.#reclaimable();
      });
    return true;
  }

  /**
   * The shortest frozen prefix of `state` that ends at a commit boundary at or past `from`; the
   * longest one when none reaches it, and null when no frozen prefix ends at a boundary.
   */
  #frozenFlushPrefix(
    state: TableState,
    from = 0,
  ): {
    readonly set: readonly Memtable[];
    readonly through: number;
    readonly complete: boolean;
  } | null {
    if (this.#catalog.table(state.tableId) === undefined) return null;
    // A pending TRUNCATE's table flushes once the truncate is durable (`#finalizeTruncate`).
    if (state.pendingTruncate !== null) return null;
    const memtables = state.view.memtables;
    const set: Memtable[] = [];
    let through = 0;
    let longest: { set: readonly Memtable[]; through: number; complete: boolean } | null = null;
    for (let k = 0; k < memtables.length; k++) {
      const memtable = need(memtables[k]);
      if (!awaitsFlush(memtable)) break;
      const rows = memtable.rowCount;
      if (memtable.visibleRows(MAX_LSN) < rows) break; // pending rows
      through = Math.max(through, maxSeq(memtable, rows));
      // Committed rows can share a frozen delta with an earlier statement's pending
      // tombstone. Its marker is not an LSN; wait for commit/rollback, not log durability.
      if (through > MAX_LSN) break;
      set.push(memtable);
      if (nextSeq(memtables, k + 1) > through) {
        longest = { set: set.slice(), through, complete: k + 1 === memtables.length };
        if (through >= from) return longest;
      }
    }
    return longest;
  }

  /**
   * A table not in `changed` whose unflushed index build holds the root of a flush of `changed` at
   * `globalLsn`; null when no other table does.
   */
  #blockingBuild(
    changed: ReadonlyMap<number, { readonly flushedThroughLsn: number }>,
    globalLsn: number,
  ): TableState | null {
    for (const pending of this.#pendingIndexes.values()) {
      if (changed.has(pending.tableId)) continue;
      if (pending.droppedAt !== null && globalLsn >= pending.droppedAt) continue;
      const state = this.#committedTable(pending.tableId);
      if (state === undefined || state.flushedThroughLsn >= pending.lsn || quietTable(state))
        continue;
      return state;
    }
    return null;
  }

  /**
   * The flush that publishes `seed`, which cannot publish as it is, with every table that must be
   * in the same root: tables that indexed each other's commits (`createIndex` on several tables in
   * one `migrate()`) hold each other back, and a table whose stored index was replaced needs a
   * root past that commit. `wait` when only commits that are not durable yet are missing; null
   * when no flush can publish `seed` now.
   */
  #coFlushBatch(
    seed: TableState,
  ): { readonly entries: readonly FlushBatchEntry[] } | { readonly wait: Promise<void> } | null {
    const entries = this.#publishableEntries(seed, this.durableLsn);
    if (entries !== null) return { entries };
    const last = this.#appender.lastLsn;
    if (last <= this.durableLsn || this.#publishableEntries(seed, last) === null) return null;
    const wait = this.#appender.durable(last);
    return wait === null ? null : { wait };
  }

  /**
   * The flush entries of the lowest root that carries `seed`'s frozen rows, were the log durable
   * through `durableLsn`; null when no set of tables can publish them.
   *
   * It ends: a root's LSN (`#rootLsn`) is the ceiling or lies just below a pending build, so there
   * is one cut to try for each build and one more, and each is one pass over the builds.
   *
   * It finds a set when one exists. Let S publish `seed` in a root at G, which is one of the cuts.
   * No build may hold a root at G, so S covers each build that would, and `#flushEntriesAt(G)`
   * takes exactly those tables, each with its shortest prefix that covers them. S's is as long or
   * longer. So its root claims G or more, and what `#flushable` asks for holds at any higher LSN
   * and for any shorter prefix that covers the same builds. No order of the builds or tables
   * matters: a search that grows one table at a time has to guess which.
   *
   * With no transaction open, everything frozen and the log durable, the ceiling always works:
   * every table can cover every build of its own. So rows wait only for one of those three.
   */
  #publishableEntries(seed: TableState, durableLsn: number): readonly FlushBatchEntry[] | null {
    const ceiling = this.#rootCeiling(durableLsn);
    const cuts = new Set([ceiling]);
    for (const pending of this.#pendingIndexes.values())
      cuts.add(Math.min(ceiling, Math.max(pending.lsn - 1, this.#root.globalLsn)));
    // The lowest first: it needs the fewest tables, so the least memory.
    for (const cut of [...cuts].sort((a, b) => a - b)) {
      const entries = this.#flushEntriesAt(seed, cut, durableLsn);
      if (entries !== null) return entries;
    }
    return null;
  }

  /**
   * `seed` and every table with a build that holds a root at `cut`, each with its shortest frozen
   * prefix that covers those builds; null when that set cannot publish.
   */
  #flushEntriesAt(
    seed: TableState,
    cut: number,
    durableLsn: number,
  ): readonly FlushBatchEntry[] | null {
    const covers = new Map<TableState, number>([[seed, 0]]);
    for (const pending of this.#pendingIndexes.values()) {
      if (pending.lsn > cut || (pending.droppedAt !== null && cut >= pending.droppedAt)) continue;
      const state = this.#committedTable(pending.tableId);
      if (state === undefined) return null;
      if (state.flushedThroughLsn >= pending.lsn || (state !== seed && quietTable(state))) continue;
      covers.set(state, Math.max(covers.get(state) ?? 0, pending.lsn));
    }
    const entries: FlushBatchEntry[] = [];
    const changed = new Map<number, { readonly flushedThroughLsn: number }>();
    for (const [state, lsn] of covers) {
      // A pending TRUNCATE replaced it: that table flushes once the truncate is settled.
      if (this.#tables.get(state.tableId) !== state) return null;
      const prefix = this.#frozenFlushPrefix(state, lsn);
      let through = Math.max(prefix?.through ?? 0, state.flushedThroughLsn);
      if (through < lsn) {
        // All it has is older than the build: with no transaction to add to it, that covers it.
        const whole = prefix === null ? state.view.memtables.length === 0 : prefix.complete;
        if (!whole) return null;
        through = lsn;
      }
      if (through > durableLsn) return null;
      entries.push({ state, set: prefix?.set ?? [], through });
      changed.set(state.tableId, { flushedThroughLsn: through });
    }
    const globalLsn = this.#rootLsn(changed, durableLsn);
    return entries.every((entry) => this.#flushable(entry.state, entry.through, globalLsn))
      ? entries
      : null;
  }

  #flushBatchByteCap(): number {
    return Math.min(FLUSH_BATCH_MAX_BYTES, Math.max(0, Math.floor(this.#governorCap / 8)));
  }

  /** The next table flush (or chunked multi-table batch) that can run now, or a wait for durability. */
  #nextFlush(): Promise<void> | null {
    const held: TableState[] = [];
    const ready: FlushBatchEntry[] = [];
    const readyChanged = new Map<number, { readonly flushedThroughLsn: number }>();
    let readyGlobalLsn = -1;
    let readyBytes = 0;
    let durableWait: Promise<void> | null = null;
    const byteCap = this.#flushBatchByteCap();
    for (const state of this.#tables.values()) {
      if (this.#catalog.table(state.tableId) === undefined) continue;
      // A pending TRUNCATE's table flushes once the truncate is durable (`#finalizeTruncate`).
      if (state.pendingTruncate !== null) continue;
      const memtables = state.view.memtables;
      const set: Memtable[] = [];
      let through = 0;
      for (let k = 0; k < memtables.length; k++) {
        const memtable = need(memtables[k]);
        if (!awaitsFlush(memtable)) break;
        const rows = memtable.rowCount;
        if (memtable.visibleRows(MAX_LSN) < rows) break; // pending rows
        through = Math.max(through, maxSeq(memtable, rows));
        // Committed rows can share a frozen delta with an earlier statement's pending
        // tombstone. Its marker is not an LSN; wait for commit/rollback, not log durability.
        if (through > MAX_LSN) break;
        set.push(memtable);
        if (nextSeq(memtables, k + 1) > through) {
          if (through > this.durableLsn) {
            const wait = this.#appender.durable(through);
            if (wait === null) continue;
            durableWait ??= wait;
            break;
          }
          const to = Math.max(through, state.flushedThroughLsn);
          const entryBytes = memtableSetBytes(set);
          if (
            ready.length > 0 &&
            (ready.length >= FLUSH_BATCH_MAX_TABLES || readyBytes + entryBytes > byteCap)
          )
            return this.#flushBatch(ready, true);
          readyChanged.set(state.tableId, { flushedThroughLsn: to });
          const nextGlobalLsn = this.#rootLsn(readyChanged);
          const admits =
            this.#flushable(state, to, nextGlobalLsn) &&
            (ready.length === 0 ||
              nextGlobalLsn === readyGlobalLsn ||
              ready.every((entry) => this.#flushable(entry.state, entry.through, nextGlobalLsn)));
          if (!admits) {
            readyChanged.delete(state.tableId);
            if (ready.length === 0) {
              this.maintenance.flushesHeld += 1;
              // Waits for an index build elsewhere; that table's flush settles it.
              if (this.#freezeBuilds()) return this.#nextFlush();
              held.push(state);
            }
            break;
          }
          ready.push({ state, set, through: to });
          readyGlobalLsn = nextGlobalLsn;
          readyBytes += entryBytes;
          break;
        }
      }
    }
    if (ready.length > 0) return this.#flushBatch(ready, true);
    for (const state of held) {
      const plan = this.#coFlushBatch(state);
      if (plan === null) continue;
      if ("entries" in plan) return this.#flushBatch(plan.entries);
      durableWait ??= plan.wait;
    }
    return durableWait;
  }

  #flushBatch(entries: readonly FlushBatchEntry[], allowFallback = false): Promise<void> {
    const first = need(entries[0]);
    const named = WritePathImpl.nameWork;
    const execute =
      allowFallback && entries.length > 1
        ? () => this.#writeFlushBatchWithFallback(entries)
        : () => this.#metadataAsync(() => this.#writeFlushBatch(entries));
    const flush = named === null ? execute() : named("flush", first.state.tableId, execute);
    for (const entry of entries) this.#flushing.set(entry.state, flush);
    const done = () => {
      for (const entry of entries)
        if (this.#flushing.get(entry.state) === flush) this.#flushing.delete(entry.state);
      this.#nativeProgress();
      this.#reclaimable();
      this.#credits.notifyReclaimable();
    };
    void flush.then(done, done);
    return flush;
  }

  /**
   * Flushes one table for compaction, whose caller holds the writer slot, with every table whose
   * index build holds it back (`#compactionFlushEntries`). On the flush chain, after `earlier`
   * (which the caller waits for in its own way): an idle reclaim, a finalized TRUNCATE or a
   * rollback schedules a flush at any time, and two flushes of one table would both fold its frozen
   * memtables and retire its directory and statistics. What the earlier flushes left is chosen when
   * it runs; nothing runs once the caller gave up. `dropped` receives the dead groups each table
   * lost.
   */
  async #flushForCompaction(
    state: TableState,
    wait: (earlier: Promise<void>) => Promise<void>,
    signal?: AbortSignal,
    statementWaits = false,
    dropped?: Map<number, number>,
  ): Promise<void> {
    const earlier = this.#flushes;
    let waiting = true;
    const flush = earlier.then(async () => {
      if (
        !waiting ||
        this.#compactionStopped() ||
        this.#tables.get(state.tableId) !== state ||
        state.pendingTruncate !== null ||
        quietTable(state)
      )
        return;
      await this.#metadataAsync(
        async () => {
          const entries = this.#compactionFlushEntries(state);
          if (entries === null) return;
          await this.#writeFlushBatch(entries, { switched: false, dropped });
        },
        signal,
        statementWaits,
      );
    });
    this.#flushes = flush.catch(() => undefined);
    try {
      await wait(earlier);
    } catch (error) {
      waiting = false;
      throw error;
    }
    await flush;
  }

  /**
   * What compaction flushes to empty `state`, through the durable log: its memtables, and those of
   * every table whose unflushed index build holds that flush's root back (one transaction that
   * indexed several tables leaves no table able to flush alone). No transaction is open, so each
   * live memtable is committed and is frozen here; a refused pin leaves nothing half done and the
   * caller's metadata retry chooses again. Null when a pending TRUNCATE holds it back.
   */
  #compactionFlushEntries(state: TableState): FlushBatchEntry[] | null {
    const entries: FlushBatchEntry[] = [];
    const changed = new Map<number, { readonly flushedThroughLsn: number }>();
    for (let next: TableState | null = state; ;) {
      if (next?.pendingTruncate !== null) return null;
      this.#freezeLive(next);
      const through = Math.max(next.flushedThroughLsn, this.durableLsn);
      entries.push({ state: next, set: next.view.memtables.filter(awaitsFlush), through });
      changed.set(next.tableId, { flushedThroughLsn: through });
      const globalLsn = this.#rootLsn(changed);
      if (entries.every((entry) => this.#flushable(entry.state, entry.through, globalLsn)))
        return entries;
      next = this.#blockingBuild(changed, globalLsn);
    }
  }

  async #writeFlushBatchWithFallback(entries: readonly FlushBatchEntry[]): Promise<void> {
    const publishState = { switched: false };
    try {
      try {
        await this.#writeFlushBatch(entries, publishState);
        return;
      } finally {
        this.#credits.retireMetadataHeadroom(0);
      }
    } catch (error) {
      if (
        publishState.switched ||
        !isFlushBatchFundingRefusal(error) ||
        this.#closed ||
        this.#halted
      )
        throw error;
    }
    // The multi-table batch could not be funded immediately (low cap or memory pressure): fall
    // back to flushing each table individually through the retrying metadata budget path.
    for (const entry of entries) {
      this.#check();
      if (this.#catalog.table(entry.state.tableId) === undefined) continue;
      const set = entry.set.filter(awaitsFlush);
      if (set.length === 0 && quietTable(entry.state)) continue;
      await this.#metadataAsync(() =>
        this.#writeFlushBatch([{ state: entry.state, set, through: entry.through }]),
      );
    }
  }

  async #writeFlushBatch(
    entries: readonly FlushBatchEntry[],
    publishState?: { switched: boolean; readonly dropped?: Map<number, number> | undefined },
  ): Promise<void> {
    if (entries.length === 0) return;
    this.#publicationSwitch?.("started", "flush");
    let funding: PinFunding | null = null;
    let switchedRoot = false;
    let activeEntries = [...entries];
    let changedLsn: Map<number, { flushedThroughLsn: number }>;
    let plans: Array<{
      readonly state: TableState;
      readonly view: TableView;
      /** What this flush replaces and retires, still the table's when it publishes. */
      readonly pages: TableState["pages"];
      readonly statistics: BlobRef | null;
      readonly set: readonly Memtable[];
      readonly through: number;
      readonly historical: TableDef;
      def: TableDef;
    }>;
    for (;;) {
      if (activeEntries.length === 0) return;
      changedLsn = new Map(
        activeEntries.map((entry) => [entry.state.tableId, { flushedThroughLsn: entry.through }]),
      );
      const initialGlobalLsn = this.#rootLsn(changedLsn);
      const initialCatalog = this.#catalogAt(initialGlobalLsn);
      plans = [];
      const kept: typeof activeEntries = [];
      for (const entry of activeEntries) {
        const current = this.#catalog.table(entry.state.tableId);
        const historical = initialCatalog.table(entry.state.tableId);
        if (
          current === undefined ||
          historical === undefined ||
          this.#tables.get(entry.state.tableId) !== entry.state ||
          !this.#flushable(entry.state, entry.through, initialGlobalLsn)
        )
          continue;
        kept.push(entry);
        plans.push({
          state: entry.state,
          view: entry.state.view,
          pages: entry.state.pages,
          statistics: entry.state.root?.statistics ?? null,
          set: entry.set,
          through: entry.through,
          historical,
          def: current,
        });
      }
      if (kept.length === activeEntries.length) break;
      activeEntries = kept;
    }
    let definitionCharge = 0;
    let testCharge = 0;
    const writerLabel =
      plans.length === 1
        ? `flush t${String(need(plans[0]).state.tableId)}`
        : `flush ${plans.map((plan) => `t${String(plan.state.tableId)}`).join(",")}`;
    const writer = this.#space.beginWrite(writerLabel, {
      ownershipBudget: this.#metadataBudget,
    });
    this.#metadataWriters++;
    const outputs: RunSummary[] = [];
    const retired: ExtentRef[] = [];
    // Directory chunks and the root this publication made: it owns them until a state holds them.
    const createdList: GroupDirectory[] = [];
    // The directory each flush derives its next one from, held until it ends.
    const pinnedList: GroupDirectory[] = [];
    let madeRoot: ManifestRoot | null = null;
    let unlock: (() => void) | null = null;
    const delta = new DeltaPublication(
      "flush",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
      this.#space,
    );
    this.#flushesWriting += 1;
    let writing = true;
    try {
      // Pin every plan's starting GroupDirectory synchronously before the first await: a
      // concurrent TRUNCATE or DROP TABLE may finalize and publish a state without this table
      // state (releasing its GroupDirectory to 0 refs) while the batch yields on metadata retry,
      // `taskClock.due()`, or an earlier plan's async writes. The publish lock check below then
      // abandons the stale batch cleanly and `finally` releases every entry in `pinnedList`.
      for (const plan of plans) {
        plan.view.groups.retain();
        pinnedList.push(plan.view.groups);
      }
      if (this.#flushMetadataBytes !== null) {
        const bytes = this.#flushMetadataBytes();
        if (bytes > 0) {
          await this.#metadataRetry(() => {
            this.#chargeMetadata(bytes);
          });
          testCharge = bytes;
        }
      }
      const encodedPlans: Array<{
        readonly plan: (typeof plans)[number];
        readonly published: Map<
          Memtable,
          { group: GroupRef; root: GroupRoot; runs: Map<number, RunRef[]> }
        >;
        readonly rowless: Map<Memtable, Map<number, RunRef[]>>;
        readonly foldedStagings: Set<number>;
        readonly newGroups: GroupRef[];
        readonly groups: GroupDirectory;
        readonly liveRowCount: number;
        readonly directory: TableRoot["groups"];
        readonly pages: TableState["pages"];
        readonly totals: ReturnType<typeof cloneTotals>;
        readonly statistics: BlobRef | null;
        readonly statisticsCharge: number;
        readonly nextGroupId: number;
        readonly droppedGroups: number;
      }> = [];

      for (const plan of plans) {
        if (taskClock.due()) {
          await yieldTask();
          this.#check();
        }
        const { state, view, set, through, historical } = plan;
        let def: TableDef = plan.def;
        // DROP changes the current schema, not the older catalog selected for this root. The
        // still-owned backfill deltas must be encoded when that catalog requires their index.
        if (
          historical.indexes.some(
            (index) => !def.indexes.some((current) => current.id === index.id),
          )
        ) {
          const charge = 512 + 32 * (historical.indexes.length + def.indexes.length);
          this.#chargeMetadata(charge);
          definitionCharge += charge;
          const indexes = [...def.indexes];
          for (const index of historical.indexes)
            if (!indexes.some((current) => current.id === index.id)) indexes.push(index);
          def = { ...def, indexes };
          plan.def = def;
        }
        const newGroups: GroupRef[] = [];
        const published = new Map<
          Memtable,
          { group: GroupRef; root: GroupRoot; runs: Map<number, RunRef[]> }
        >();
        let nextGroupId = state.nextGroupId;
        /** Runs of memtables without rows (a recycle flushes their tombstones). */
        const rowless = new Map<Memtable, Map<number, RunRef[]>>();
        /** Staging ids whose staged memtables this flush folds into the table's groups. */
        const foldedStagings = new Set<number>();
        const encodeMemtableRuns = async (
          memtable: Memtable,
          skipEmpty: boolean,
        ): Promise<Map<number, RunRef[]>> => {
          const runs = new Map<number, RunRef[]>();
          for (const index of def.indexes) {
            const delta = memtable.deltas.get(index.id);
            if (delta === undefined || (skipEmpty && delta.entryCount === 0)) continue;
            const run = await encodeDelta(
              delta,
              through,
              null,
              () => this.#check(),
              this.#metadataBudget,
              writer,
              outputs,
            );
            if (run.length > 0) runs.set(index.id, run);
          }
          return runs;
        };
        for (const memtable of set) {
          if (memtable.rowCount === 0) {
            const runs = await encodeMemtableRuns(memtable, true);
            if (runs.size > 0) rowless.set(memtable, runs);
            this.maintenance.rowlessRuns += runs.size;
            continue;
          }
          const part = memtable.staged;
          if (part !== null) {
            // A committed large transaction's staged rows: the group and its runs are written
            // already; deletions since staging are folded into its bitmap, and the other entries
            // the memtable kept (tombstones of older rows) become a run of their own.
            foldedStagings.add(part.stagingId);
            const base =
              part.group.deletions === null
                ? null
                : // As below: through the metadata budget, so pressure is retried.
                  await this.#bitmap(
                    part.group.deletions,
                    part.group.rowCount,
                    this.#metadataBudget,
                    READ_SITES.flushBitmap,
                  );
            const isSet = (position: number) =>
              base !== null && ((base[position >>> 5] ?? 0) & (1 << (position & 31))) !== 0;
            const deleted = memtable
              .deletedUnder(through, memtable.rowCount)
              .filter((position) => !isSet(position));
            let deletions = part.group.deletions;
            if (deleted.length > 0) {
              deletions = await this.#writeBitmap(writer, memtable.storedRows, base, deleted);
              if (part.group.deletions !== null) retired.push(part.group.deletions.extent);
            }
            const group: GroupRef = {
              ...part.group,
              groupId: nextGroupId++,
              liveRowCount: part.group.liveRowCount - deleted.length,
              deletions,
            };
            const runs = await encodeMemtableRuns(memtable, false);
            // Staged runs of an index dropped since staging do not fold: they are retired here.
            const indexIds = new Set(def.indexes.map((index) => index.id));
            for (const [indexId, list] of part.runs)
              if (!indexIds.has(indexId)) for (const run of list) retired.push(runExtent(run));
            newGroups.push(group);
            // Through the metadata budget too: a refusal by the rows' would fail the write path.
            const root = await groupRootOf(part.groupRoot, this.#metadataBudget);
            published.set(memtable, { group, root, runs });
            this.maintenance.stagedFolds += 1;
            continue;
          }
          const groupRoot = await this.#writeGroup(writer, memtable);
          const rootBlob = need((await writer.write([encodeGroupRoot(groupRoot)])).blobs[0]);
          const deleted = memtable.deletedUnder(through, memtable.rowCount);
          let deletions: BlobRef | null = null;
          if (deleted.length > 0)
            deletions = await this.#writeBitmap(writer, memtable.rowCount, null, deleted);
          const group: GroupRef = {
            groupId: nextGroupId++,
            firstRowId: memtable.firstRowId,
            lastRowId: memtable.firstRowId + memtable.rowCount - 1,
            rowCount: memtable.rowCount,
            liveRowCount: memtable.rowCount - deleted.length,
            root: rootBlob,
            deletions,
          };
          const runs = await encodeMemtableRuns(memtable, false);
          newGroups.push(group);
          published.set(memtable, { group, root: groupRoot, runs });
        }
        // Fold deletions (≤ through) of older groups into their bitmaps: only groups with pending
        // deletions are visited (review B3-p2a-2 #5), and the first changed one bounds page reuse.
        // In auto compaction mode, any durable group whose liveRowCount reaches 0 (with no
        // deletions past `through`) is dropped from the directory and its extents retired at once.
        const before = view.groups;
        const changes = new Map<number, GroupRef | null>();
        let firstChanged = before.count + newGroups.length;
        let droppedGroups = 0;
        const autoDropDead = this.#compactionPolicy.mode === "auto";
        const candidates = new Set<number>(view.groupDeletes.byGroup.keys());
        for (const groupId of view.groupSources.keys()) candidates.add(groupId);
        if (autoDropDead) {
          for (let at = 0; at < before.count; at++) {
            if (before.liveRows(at) === 0) candidates.add(before.groupId(at));
          }
        }
        for (const groupId of [...candidates].sort((x, y) => x - y)) {
          const at = before.indexOfGroupId(groupId);
          if (at < 0) continue;
          const folded = groupDeletions(view, groupId, through);
          const group = before.get(at);
          if (folded.length === 0 && group.liveRowCount > 0) continue;
          const nextLive = group.liveRowCount - folded.length;
          if (autoDropDead && nextLive <= 0 && !groupHasDeletesAfter(view, groupId, through)) {
            await this.#collectGroupExtents(group, retired);
            changes.set(at, null);
            droppedGroups += 1;
            firstChanged = Math.min(firstChanged, at);
            continue;
          }
          if (folded.length === 0) continue;
          const old =
            group.deletions === null
              ? null
              : // Charged to the metadata budget before it is read: under pressure the flush
                // unwinds and retries (#metadataAsync), never failing the write path.
                await this.#bitmap(
                  group.deletions,
                  group.rowCount,
                  this.#metadataBudget,
                  READ_SITES.flushBitmap,
                );
          const deletions = await this.#writeBitmap(writer, group.rowCount, old, folded);
          if (group.deletions !== null) retired.push(group.deletions.extent);
          changes.set(at, {
            ...group,
            deletions,
            liveRowCount: nextLive,
          });
          firstChanged = Math.min(firstChanged, at);
        }
        firstChanged = Math.min(firstChanged, before.count);
        // The next generation's directory: unchanged chunks shared, changed ones and the tail
        // copied, each charged before it is allocated (review B3-p2a-3 #1, #2, #6). This publication
        // owns the new chunks' creation references until a state holds them (or it fails).
        const groups = before.with(changes, newGroups, this.#metadataBudget);
        createdList.push(groups);
        const liveRowCount = groups.liveRowCount;
        const { directory, pages } = await this.#writeDirectory(
          writer,
          state,
          groups,
          firstChanged,
          retired,
        );
        // The table's planning totals with the new groups, stored with the root (`statistics`), so
        // an open never reads group roots for them. When dead groups were dropped, recompute totals
        // across surviving groups so dropped data no longer skews min/max/nullCount/averageWidth.
        let totals: Map<number, Totals>;
        if (groups.count === 0) {
          totals = new Map();
        } else if (droppedGroups > 0) {
          const knownRoots = new Map<number, GroupRoot>();
          for (const entry of published.values()) knownRoots.set(entry.group.groupId, entry.root);
          totals = await this.#recomputeTableTotals(groups, knownRoots);
        } else {
          totals = cloneTotals(this.#summaries.get(state.tableId));
          for (const entry of published.values()) addGroup(totals, entry.root);
        }
        let statistics: BlobRef | null = state.root?.statistics ?? null;
        let statisticsCharge = 0;
        if (groups.count === 0) {
          if (statistics !== null) retireOnce(retired, [statistics.extent]);
          statistics = null;
        } else if (newGroups.length > 0 || droppedGroups > 0 || statistics === null) {
          const bytes = encodeTableStatistics(tableStatistics(groups.count, totals));
          statisticsCharge = parseCharge(bytes.length);
          const old = statistics;
          statistics = need((await writer.write([bytes])).blobs[0]);
          if (old !== null) retireOnce(retired, [old.extent]);
        } else if (state.root !== null)
          statisticsCharge = state.metadataBytes - pageIndexBytes(state.pages.length);

        encodedPlans.push({
          plan,
          published,
          rowless,
          foldedStagings,
          newGroups,
          groups,
          liveRowCount,
          directory,
          pages,
          totals,
          statistics,
          statisticsCharge,
          nextGroupId,
          droppedGroups,
        });
      }
      // From here to the install, the root is built from the current state: a merge that
      // published while this flush wrote its groups has replaced runs (`state.view.runs`, not the
      // view this flush started from).
      if (this.#beforeFlushPublish !== null)
        await operationsOf(this.#session).during(this.#beforeFlushPublish());
      unlock = await this.#lock();
      this.#flushesWriting -= 1;
      writing = false;
      this.#runningWorkEnded();
      // A table dropped while this flush wrote its groups publishes nothing: the next root
      // retires everything the dropped table reached, and these groups would be reachable from
      // no root (found by the R25 delta test: extents retired twice). Its memtables go with the
      // drop.
      // Compaction and tail relocation replace a table's directory, pages and statistics, and
      // retire the old ones, off the flush chain: a flush made from those publishes nothing, or it
      // would retire them again and bring the replaced groups back. What it flushed still waits.
      if (
        encodedPlans.some(
          ({ plan }) =>
            this.#tables.get(plan.state.tableId) !== plan.state ||
            plan.state.view.groups !== plan.view.groups ||
            plan.state.pages !== plan.pages ||
            (plan.state.root?.statistics ?? null) !== plan.statistics,
        )
      ) {
        await writer.abort();
        this.maintenance.flushesAbandoned += 1;
        return;
      }
      // Revalidate definitions under the publication lock. Another build may advance the
      // selected catalog past DROP, or DDL may change the current indexes, while encoding yields.
      const validatedLsn = this.#rootLsn(changedLsn);
      const validated = this.#catalogAt(validatedLsn);
      if (
        encodedPlans.some(
          (item) =>
            !this.#flushAdmits(
              item.plan.state,
              item.plan.def,
              item.plan.through,
              validated,
              validatedLsn,
            ),
        )
      ) {
        await writer.abort();
        this.maintenance.flushesAbandoned += 1;
        this.maintenance.flushesCatalogChanged += 1;
        return;
      }
      if (this.#merging) this.maintenance.flushesDuringMerge += 1;
      const changedRoots = new Map<number, TableRoot>();
      const builtItems: Array<{
        readonly item: (typeof encodedPlans)[number];
        readonly runs: Map<number, readonly RunRef[]>;
        readonly nextRowId: number;
      }> = [];
      for (const item of encodedPlans) {
        const { state, set, through, def } = item.plan;
        const runs = new Map<number, readonly RunRef[]>();
        for (const index of def.indexes) {
          // One run per memtable that had entries, in memtable order (oldest first); a run may be
          // several pieces (`encodeDelta`), which stay in key order when the list turns newest first.
          const fresh = set.flatMap((memtable) => {
            const own =
              item.published.get(memtable)?.runs.get(index.id) ??
              item.rowless.get(memtable)?.get(index.id) ??
              [];
            // A folded memtable's staged puts are older than the entries it kept. Only a memtable
            // this flush folds (a dropped staged memtable's runs are retired, not the table's).
            const staged =
              memtable.staged !== null && item.published.has(memtable)
                ? (memtable.staged.runs.get(index.id) ?? [])
                : [];
            return [...staged, ...own];
          });
          // An index build this root does not cover yet stays out of it, with its table's
          // checkpoint below the build; the view keeps its runs (`withBuiltRuns` below).
          const older =
            unpublishedBuild(state.view, index.id, set) === null
              ? (state.view.runs.get(index.id) ?? [])
              : [];
          runs.set(index.id, [...newestFirst(fresh), ...older]);
        }
        for (const { built } of set)
          if (built !== null && runs.has(built.indexId))
            for (const written of built.writers) delta.adopt(written);
        let nextRowId = Math.max(state.nextRowId, state.root?.nextRowId ?? 0);
        for (const group of item.newGroups) nextRowId = Math.max(nextRowId, group.lastRowId + 1);
        // Other transactions' staging stays listed; a folded one leaves with its directory.
        for (const id of item.foldedStagings) {
          const staging = state.stagings.get(id);
          if (
            staging === undefined ||
            staging.memtables.some((memtable) => memtable.rowCount > 0 && !set.includes(memtable))
          )
            throw new TypeError("A commit's staged rows must fold in one flush");
          for (const extent of staging.directory) retired.push(extent);
        }
        const tableRoot: TableRoot = {
          tableId: state.tableId,
          schemaVersion: def.schemaVersion,
          nextRowId,
          flushedThroughLsn: through,
          truncatedThroughLsn: state.truncatedLsn ?? 0,
          liveRowCount: item.liveRowCount,
          groups: item.directory,
          groupCount: item.groups.count,
          staged: (state.root?.staged ?? []).filter(
            (staged) => !item.foldedStagings.has(staged.transaction),
          ),
          keyIndex: indexRoot(def, def.primaryKey, runs),
          secondaryIndexes: def.indexes
            .filter((index) => index.id !== def.primaryKey)
            .map((index) => indexRoot(def, index.id, runs))
            .filter((index): index is IndexRoot => index !== null),
          statistics: item.statistics,
        };
        changedRoots.set(state.tableId, this.#madeFrom(state, tableRoot));
        builtItems.push({ item, runs, nextRowId });
      }
      // The root takes its cut after its own awaits. Rows may reach a quiet table with an older
      // index build meanwhile, and hold the cut below a table's catalog entry. A cut that selects
      // another catalog than the one validated is checked again in its own observation, and the
      // flush retries if it no longer fits.
      const admits = (globalLsn: number) => {
        const selected = this.#catalogAt(globalLsn);
        return encodedPlans.every(
          (item) =>
            selected === validated ||
            this.#catalog.table(item.plan.state.tableId) === undefined ||
            this.#flushAdmits(
              item.plan.state,
              item.plan.def,
              item.plan.through,
              selected,
              globalLsn,
            ),
        );
      };
      const next = await this.#nextRootIf(writer, retired, changedRoots, delta, null, admits);
      // Catalog commits do not take the publication lock. Root preparation can yield and select
      // a durable cut after DROP, even after the validation above succeeded: such a root cannot
      // own any of this flush's output ("dropped"), and is discarded BEFORE its list is prepared.
      // A coherent older root which still contains the table remains publishable.
      if (typeof next === "string") {
        await writer.abort();
        this.maintenance.flushesAbandoned += 1;
        if (next === "cut") this.maintenance.flushesCutMoved += 1;
        return;
      }
      let root = next;
      root = await this.#listed(
        root,
        (sequence) => delta.prepare(sequence, writer, retired),
        delta,
      );
      const rootBytes = encodeManifestRoot(root);
      // The resident state this publish adds (page index growth, the new root) is charged first.
      // The pending publication owns both charges across the await (review B3-p2a-3 #3): they
      // pass to the table state and the new write state when it installs, or are refunded.
      const growths = builtItems.map(({ item }) => {
        const metadataBytes = pageIndexBytes(item.pages.length) + item.statisticsCharge;
        const growth = metadataBytes - item.plan.state.metadataBytes;
        return { metadataBytes, growth, positiveGrowth: Math.max(0, growth) };
      });
      const totalPositiveGrowth = growths.reduce((sum, entry) => sum + entry.positiveGrowth, 0);
      const rootCharge = parseCharge(rootBytes.length);
      // Funded first: a refusal here leaves nothing else charged (the finally releases funding).
      const repointLabels = builtItems.map(({ item }) => repointPin(item.plan.state.tableId));
      funding = this.#fundPins("flush", [...repointLabels, STATE_PIN]);
      this.#chargeMetadata(totalPositiveGrowth);
      try {
        this.#chargeMetadata(rootCharge);
      } catch (error) {
        this.#chargeMetadata(-totalPositiveGrowth);
        throw error;
      }
      this.#roots.set(root, { refs: 1, bytes: rootCharge });
      madeRoot = root;
      try {
        await delta.publish(this.#space, rootBytes, writer, retired);
        switchedRoot = true;
        if (publishState !== undefined) publishState.switched = true;
        this.#publicationSwitch?.("switched", "flush");
      } catch (error) {
        this.#chargeMetadata(-totalPositiveGrowth);
        throw error;
      }
      // A table dropped while the publish was in flight never holds the new page index: its own
      // charge went (or goes) with the drop, so the growth is refunded here.
      this.maintenance.flushes += 1;
      this.maintenance.flushBytes += writer.bytes;
      for (const { item } of builtItems) {
        this.maintenance.groupsDropped += item.droppedGroups;
        if (item.droppedGroups > 0)
          publishState?.dropped?.set(item.plan.state.tableId, item.droppedGroups);
        for (const runs of [
          ...[...item.published.values()].map((entry) => entry.runs),
          ...item.rowless.values(),
        ])
          for (const pieces of runs.values())
            for (const run of pieces) {
              this.maintenance.flushRunBytes += runExtent(run).length;
              this.maintenance.flushRunEntries += run.entryCount;
            }
      }
      this.#root = root;
      this.#pruneCatalogs(root.globalLsn);
      this.#adoptTableRoots(root);
      for (let index = 0; index < builtItems.length; index++) {
        const { item, runs, nextRowId } = need(builtItems[index]);
        const { state, set, through } = item.plan;
        const { metadataBytes, growth, positiveGrowth } = need(growths[index]);
        const repoint = need(repointLabels[index]);
        // Live: the table's current state, or one a pending TRUNCATE replaced (still owned; older
        // readers and a rollback reach it through the successor's link).
        const live = this.#ownsState(state);
        if (live) {
          if (growth < 0) this.#chargeMetadata(growth);
          state.metadataBytes = metadataBytes;
          residentChanged();
          this.#summaries.set(state.tableId, item.totals);
        } else this.#chargeMetadata(-positiveGrowth);
        // Re-point readers in the same step the publish resolves (ruling R16.3).
        const pin: SpacePin = this.#space.pin(repoint, funding.budget);
        const flushed = [...set];
        // Older readers keep the published group (pin) and the memtables' key deltas (ruling 2).
        for (const memtable of flushed) this.#published.add(memtable);
        // A published memtable becomes its group's source (below): its marks outlive its rows,
        // since a statement on an older view may still mark it (a later seq the source carries).
        for (const memtable of item.published.keys()) {
          memtable.marksOutlive = true;
          memtable.deletions.pruneAt = through;
        }
        // Folded deletions stay for every reader older than this publication.
        const folded = state.view.groupDeletes;
        this.#holdRelease(() => {
          folded.prune(through);
        });
        // A memtable, only for those that can hold it (`Memtable.firstReader`).
        for (const memtable of flushed)
          this.#holdRelease(
            () => {
              memtable.releaseAll();
              // Its marks up to `through` are in its group's bitmap: only later ones stay for the
              // views that read it as a source (#70 round 12 review: an idle writer kept them all).
              if (memtable.marksOutlive) {
                memtable.deletions.prune(through);
                memtable.deletions.pruneAt = null;
              }
              this.#published.delete(memtable);
            },
            // What stays charged after the publish below: borrowed chunks, the key deltas and the
            // marks (`Memtable.releaseBytes`, `MarkTable.prunedBytes`), and its staging pin.
            () =>
              this.#memtableReleaseBytes([memtable]) +
              (memtable.marksOutlive ? memtable.deletions.prunedBytes(through) : 0),
            "resident",
            memtable.firstReader,
          );
        // And the published group they are read from there (#82 round 4 review, P1: left out, a
        // phase that could never fit waited on it instead of being refused).
        this.#repointPins++;
        this.#holdRelease(
          () => {
            this.#repointPins--;
            pin.release();
          },
          () => pin.bytes ?? 0,
          "resident",
          flushed.reduce((first, { firstReader }) => Math.min(first, firstReader), Infinity),
        );
        for (const memtable of set) {
          const entry = item.published.get(memtable);
          if (entry !== undefined) {
            memtable.published = {
              group: entry.group,
              groupRoot: entry.root,
              runs: entry.runs,
              pin,
            };
          }
          memtable.state = "published";
          memtable.release();
        }
        state.pages = item.pages;
        state.flushedThroughLsn = through;
        state.nextGroupId = item.nextGroupId;
        state.nextRowId = nextRowId;
        for (const id of item.foldedStagings) {
          for (const source of state.stagings.get(id)?.sources ?? []) source.release();
          state.stagings.delete(id);
        }
        // Rebuilt from the view as it is now: memtables, deletions and sources added during the
        // flush stay (the flush only removes what it published).
        const current = state.view;
        const sources = new Map(current.groupSources);
        // A source whose deletions are all folded now has nothing left to say (later deletions of
        // its rows go to groupDeletes): drop it, so a flush visits only groups that changed.
        const dropped: Memtable[] = [];
        for (const [groupId, source] of sources) {
          let pending = false;
          for (const seq of source.deletions.values()) if (seq > through) pending = true;
          if (!pending) {
            sources.delete(groupId);
            dropped.push(source);
          }
        }
        // Its marks go once no view that reads it as a source remains.
        if (dropped.length > 0)
          this.#holdRelease(
            () => {
              for (const source of dropped) source.deletions.clear();
            },
            // Each byte once: a pending prune of the flush that published it may free them first.
            () => dropped.reduce((sum, source) => sum + source.deletions.unclaimedBytes(), 0),
            "resident",
          );
        for (const [memtable, entry] of item.published) sources.set(entry.group.groupId, memtable);

        // The root names the builds of `set` now; one whose index was dropped goes instead.
        for (const { built } of set) {
          if (built === null) continue;
          if (runs.has(built.indexId)) {
            built.settle();
            this.#builds.delete(built);
          } else this.#releaseBuild(built);
        }
        const memtables = current.memtables.filter((memtable) => !set.includes(memtable));
        const nextView: TableView = {
          tableId: state.tableId,
          generation: state.generation,
          groups: item.groups,
          runs: withBuiltRuns(runs, memtables),
          groupDeletes: current.groupDeletes,
          foldedThrough: through,
          groupSources: sources,
          memtables,
        };
        if (live) this.#putView(state, nextView);
        else state.view = nextView;
      }
      // The new state retains the root and (for live tables) the directories' chunks.
      this.#publishState(funding.budget);
      this.publications += 1;
    } catch (error) {
      if (writer.state === "open") await writer.abort().catch(() => undefined);
      throw error;
    } finally {
      try {
        for (const output of outputs) output.release();
        if (definitionCharge > 0) this.#chargeMetadata(-definitionCharge);
        if (testCharge > 0) this.#chargeMetadata(-testCharge);
        funding?.release();
        await delta.settle();
        for (const created of createdList) created.releaseCreation();
        for (const pinned of pinnedList) pinned.release();
        if (madeRoot !== null) this.#releaseRoot(madeRoot);
        unlock?.();
        if (writing) {
          this.#flushesWriting -= 1;
          this.#runningWorkEnded();
        }
      } finally {
        this.#metadataWriters--;
        this.#reclaimable();
        this.#credits.retireMetadataHeadroom(0);
        // The post-switch section ends with the whole cleanup (tests: nothing in it is refused).
        if (switchedRoot) this.#publicationSwitch?.("settled", "flush");
      }
    }
    this.#compactionConsecutiveFailures = 0;
    this.#scheduleMerge();
    this.#scheduleGroupCompaction();
  }

  // ── Staged large transactions (format/replay.ts "Large transactions") ─────────────────────

  /** Staging ids: unique per open write path, above every id a root at open listed. */
  #nextStagingId = 1;
  /** The open transaction's staging id, once it staged anything. */
  readonly #txStaging = new WeakMap<TransactionImpl, number>();
  /** Staging an open dropped (no frame claimed it), whose extents the first root walks. */
  #unclaimedWalks: TableRoot[] = [];
  /** Extents of dropped staging the durable root still reaches: retired by the next root. */
  #pendingRetire: ExtentRef[] = [];
  #pendingStagedSources: StagedExtents[] = [];
  /** Rollbacks' staging drops, each under the publish lock (close and quiesce wait for them). */
  #stagingDrops: Promise<void> = Promise.resolve();

  /**
   * Frozen memtables holding only the open transaction's rows that can be staged now, per table.
   * The table must already exist in the committed catalog with the same schema version and all
   * committed indexes still present (newly created indexes in this transaction are allowed), a
   * root must be able to carry the table now (`#flushable`), and every staged memtable must come
   * after any catalog change to this table in `tx.undo` so `publishedRows` is never emitted before
   * a `CREATE INDEX` whose runs it carries (or pulled before a later catalog change). Every earlier
   * memtable with the transaction's rows after the last table catalog change must be staged
   * already, except a first one that also holds committed rows, so the commit's effects stay in
   * row-id order.
   */
  #stageCandidates(): Map<TableState, Memtable[]> | null {
    const tx = this.#holder;
    if (tx === null || this.#recovering || this.#closed) return null;
    let out: Map<TableState, Memtable[]> | null = null;
    for (const state of this.#tables.values()) {
      // A table this transaction truncated keeps its rows resident: a staging root would carry
      // its empty storage before the truncate commits.
      if (state.pendingTruncate !== null) continue;
      const committed = this.#catalog.table(state.tableId);
      const now = tx.catalog.table(state.tableId);
      if (
        committed === undefined ||
        now?.schemaVersion !== committed.schemaVersion ||
        committed.indexes.some((index) => !now.indexes.some((other) => other.id === index.id))
      )
        continue;
      // All staged memtables of a table emit as one `publishedRows` effect at the first staged
      // memtable in `tx.undo`. Every staged memtable of this table must therefore belong to one
      // pure catalog epoch (no table catalog change before or between them), checked in O(1)
      // per memtable via TransactionImpl.memtableCatalogEpoch instead of rescanning `tx.undo`.
      let stagedEpoch: number | null = null;
      let targetEpoch: number | null = null;
      for (const memtable of state.view.memtables) {
        const epoch = tx.memtableCatalogEpoch.get(memtable);
        if (memtable.staged !== null) {
          if (epoch === undefined || epoch < 0) {
            stagedEpoch = -1;
            break;
          }
          stagedEpoch = epoch;
        } else if (epoch !== undefined) {
          targetEpoch = epoch;
        }
      }
      const currentEpoch = tx.tableCatalogEpoch.get(state.tableId) ?? 0;
      if (stagedEpoch !== null && (stagedEpoch < 0 || stagedEpoch !== currentEpoch)) continue;
      const allowedEpoch = stagedEpoch ?? targetEpoch;
      if (allowedEpoch === null || allowedEpoch < 0) continue;
      let list: Memtable[] | null = null;
      let staged = false;
      for (const memtable of state.view.memtables) {
        if (memtable.staged !== null) {
          staged = true;
          continue;
        }
        const committedRows = memtable.visibleRows(MAX_LSN);
        if (committedRows === memtable.rowCount) continue;
        const epoch = tx.memtableCatalogEpoch.get(memtable);
        if (epoch !== allowedEpoch) {
          if (!staged) continue;
          break;
        }
        if (committedRows > 0 && !staged) continue; // the first memtable, holding committed rows
        if (memtable.state !== "frozen" || committedRows > 0 || !this.#stageable(tx, memtable))
          break;
        (list ??= []).push(memtable);
        staged = true;
      }
      if (list !== null && this.#flushable(state, state.flushedThroughLsn))
        (out ??= new Map()).set(state, list);
    }
    return out;
  }

  /**
   * Whether each undo entry into `memtable`'s deltas is all own puts (the staged run takes them)
   * or all other entries (they stay resident): staging remaps entries, never splits one. A frozen
   * memtable gains no entry, so its answer holds until the undo log is rewritten: every admission
   * past the staging bound asks, and each walk covers the whole transaction.
   */
  #stageable(tx: TransactionImpl, memtable: Memtable): boolean {
    if (memtable.rowCount === 0) return false;
    let entries = 0;
    for (const delta of memtable.deltas.values()) entries += delta.entryCount;
    const known = this.#stageableOf.get(memtable);
    if (
      known?.tx === tx &&
      known.rewrites === tx.undoRewrites &&
      known.rows === memtable.rowCount &&
      known.entries === entries
    )
      return known.answer;
    const answer = this.#ownPutsOrOthers(tx, memtable);
    this.#stageableOf.set(memtable, {
      tx,
      rewrites: tx.undoRewrites,
      rows: memtable.rowCount,
      entries,
      answer,
    });
    return answer;
  }

  readonly #stageableOf = new WeakMap<
    Memtable,
    {
      readonly tx: TransactionImpl;
      readonly rewrites: number;
      readonly rows: number;
      readonly entries: number;
      readonly answer: boolean;
    }
  >();

  /** `#stageable`'s walk over the undo log. */
  #ownPutsOrOthers(tx: TransactionImpl, memtable: Memtable): boolean {
    if (tx.nonUniformDeltaUndos === 0) return true;
    const first = memtable.firstRowId;
    const end = first + memtable.rowCount;
    const deltas = new Set(memtable.deltas.values());
    for (const entry of tx.undo) {
      if (entry.kind !== "delta" || entry.uniformOwn === true || !deltas.has(entry.delta)) continue;
      const delta = entry.delta;
      const own = (at: number) =>
        !delta.isTombstone(at) && delta.rowId(at) >= first && delta.rowId(at) < end;
      const kind = own(entry.entry);
      for (let at = entry.entry + 1; at < entry.entry + entry.count; at++)
        if (own(at) !== kind) return false;
    }
    return true;
  }

  /** Stages `candidates` (from `admit`, the writer's own call): one publication. */
  #stagingRuns = new Set<Promise<unknown>>();

  #trackStaging<T>(run: Promise<T>): Promise<T> {
    this.#stagingRuns.add(run);
    void run
      .finally(() => {
        this.#stagingRuns.delete(run);
        this.#nativeProgress();
      })
      .catch(() => undefined);
    return run;
  }

  /** What a staging may take now: free memory, and the writer's own credit nothing uses. */
  #stageRoom(): number {
    const { rows, metadata } = this.#credits;
    return this.governorFree() + rows.held - rows.allocated + metadata.held - metadata.allocated;
  }

  /**
   * Whether the transaction's frozen rows have to be staged before a step of `bytes` and `growth`
   * takes its memory: afterwards there would be no room for the index entries staging one of the
   * memtables leaves (`stagedResidualBytes`), which are built beside it. Staged only once memory
   * ran out, a bulk UPDATE of an indexed column was refused at sizes that fit.
   */
  #stageBeforeRoomEnds(bytes: number, growth: (() => number) | undefined): boolean {
    if (this.#holder === null) return false;
    // No memtable leaves more than it holds.
    const room = this.#stageRoom() - bytes;
    if (room >= 2 * this.#grant.allocated) return false;
    let most = 0;
    for (const state of this.#tables.values())
      for (const memtable of state.view.memtables)
        if (memtable.state === "frozen" && memtable.staged === null)
          most = Math.max(most, stagedResidualBytes(memtable));
    return most > 0 && room - most < (growth?.() ?? 0);
  }

  /** Current free row headroom (idle credit + pooled arenas) for stage-refusal change detection. */
  #stageRowFree(): number {
    return Math.max(0, this.#grant.held - this.#grant.allocated) + this.#arenaPool.bytes;
  }

  /** Flattens a candidate map into a deterministic memtable list for refusal comparison. */
  #flattenCandidates(candidates: ReadonlyMap<TableState, readonly Memtable[]>): Memtable[] {
    const out: Memtable[] = [];
    for (const list of candidates.values()) for (const m of list) out.push(m);
    return out;
  }

  /** Whether `candidates` may attempt staging: skips retrying a candidate set previously refused
   * for memory until either the candidate list changes or free memory strictly increases. */
  #canAttemptStage(candidates: ReadonlyMap<TableState, readonly Memtable[]>): boolean {
    const tx = this.#holder;
    const refused = tx?.stageRefused ?? null;
    if (tx === null || refused === null) return true;
    const memtables = this.#flattenCandidates(candidates);
    const sameList =
      memtables.length === refused.memtables.length &&
      memtables.every((m, i) => m === refused.memtables[i]);
    if (
      !sameList ||
      this.governorFree() > refused.governorFree ||
      this.#stageRowFree() > refused.rowFree
    ) {
      tx.stageRefused = null;
      return true;
    }
    return false;
  }

  #isStageMemoryRefusal(error: unknown): boolean {
    return (
      error instanceof MemtableMemoryError ||
      error instanceof MemoryAdmissionError ||
      error instanceof MetadataAllocationTooLargeError
    );
  }

  #recordStageRefusal(
    candidates: ReadonlyMap<TableState, readonly Memtable[]>,
    error: unknown,
  ): void {
    const tx = this.#holder;
    if (tx === null) return;
    if (this.#isStageMemoryRefusal(error)) {
      tx.stageRefused = {
        memtables: this.#flattenCandidates(candidates),
        governorFree: this.governorFree(),
        rowFree: this.#stageRowFree(),
      };
    }
  }

  #stage(
    candidates: ReadonlyMap<TableState, readonly Memtable[]>,
    signal?: AbortSignal,
    holdings?: () => StatementHoldings,
  ): Promise<void> {
    // The rows of the step this makes room for come after it, and are asked for again: the credit
    // idle for them would be missing here, and both would be refused.
    if (this.#stepHold !== null) this.#holdNeed(0);
    // A table this staging adds is dropped by republishing if the transaction rolls back: its
    // pin is reserved first.
    try {
      for (const state of candidates.keys())
        if (this.#holder !== null && !this.#rollbackStaged.has(state.tableId)) {
          this.#chargeRollbackPin();
          this.#rollbackAssigned += 1;
          this.#rollbackStaged.add(state.tableId);
        }
    } catch (error) {
      this.#recordStageRefusal(candidates, error);
      // eslint-disable-next-line @typescript-eslint/prefer-promise-reject-errors -- Preserve the refusal's identity (MemtableMemoryError).
      return Promise.reject(error);
    }
    return this.#trackStaging(
      this.#metadataAsync(
        () => this.#stageNow(candidates, signal),
        signal,
        true,
        holdings ?? this.#holder?.memoryWait()?.holdings,
      ).then(
        () => {
          if (this.#holder !== null) this.#holder.stageRefused = null;
        },
        (error: unknown) => {
          this.#recordStageRefusal(candidates, error);
          throw error;
        },
      ),
    );
  }

  async #stageNow(
    candidates: ReadonlyMap<TableState, readonly Memtable[]>,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    const tx = need(this.#holder);
    // Without any memtable staged or dropped since they were chosen.
    const pending = new Map<TableState, Memtable[]>();
    for (const [state, list] of candidates) {
      const remaining = list.filter((m) => m.staged === null && state.view.memtables.includes(m));
      if (remaining.length > 0) pending.set(state, remaining);
    }
    if (pending.size === 0) return;
    const unlock = await this.#lock();
    try {
      this.#check();
      signal?.throwIfAborted();
      await this.#publishStaging(tx, pending, false);
      this.#check();
    } finally {
      unlock();
    }
  }

  /**
   * At commit: brings every table's staging of `tx` up to date (memtables a rollback emptied
   * dropped, truncated ones' tails marked deleted, their runs rewritten without them) and returns
   * what each table's `publishedRows` names. The rows' only durable form is then exactly the
   * committed rows.
   */
  #restage(
    tx: TransactionImpl,
    id: number,
    holdings: () => WaitingHoldings,
  ): Promise<Map<number, PublishedRows>> {
    return this.#trackStaging(
      this.#metadataAsync(() => this.#restageNow(tx, id), undefined, true, holdings),
    );
  }

  async #restageNow(tx: TransactionImpl, id: number): Promise<Map<number, PublishedRows>> {
    // Truncation rewrites these inputs with a provisional writer. Open their
    // cold metadata first, so a retry never waits while retaining that writer
    // or the publication lock. The transaction still owns each staged part.
    for (const state of this.#tables.values()) {
      const staging = state.stagings.get(id);
      if (staging === undefined) continue;
      for (const memtable of staging.memtables) {
        this.#check();
        if (taskClock.due()) await yieldTask();
        if (memtable.rowCount === 0 || memtable.rowCount >= memtable.storedRows) continue;
        for (const runs of need(memtable.staged).runs.values())
          for (const run of runs) {
            await this.#runReader(run, undefined, true);
            this.#check();
            if (taskClock.due()) await yieldTask();
          }
      }
    }
    const unlock = await this.#lock();
    try {
      this.#check();
      await this.#publishStaging(tx, new Map(), true);
      this.#check();
    } finally {
      unlock();
    }
    const out = new Map<number, PublishedRows>();
    for (const state of this.#tables.values()) {
      const staging = state.stagings.get(id);
      if (staging?.entry == null) continue;
      out.set(state.tableId, {
        transaction: id,
        rootSequence: staging.rootSequence,
        indexIds: staging.entry.indexRuns.map((runs) => runs.indexId),
      });
    }
    return out;
  }

  /**
   * The committed root of `state` a stage's rows are added to. One with no rows may lack an index
   * its checkpoint covers: a TRUNCATE after the index covers it, and another table's index build
   * held the last root below both. Each index is empty there, so the root gets an empty one for
   * every index of every catalog its cut may select, a dropped one's too while the cut can be
   * below the DROP (assembly leaves out what the cut and the current catalog both lack).
   */
  #stagingBase(state: TableState, def: TableDef): TableRoot {
    let root =
      state.root ??
      emptyTableRoot(def, state.nextRowId, state.flushedThroughLsn, state.truncatedLsn ?? 0);
    if (!hasNoRows(root)) return root;
    root = withEmptyIndexes(root, def);
    for (const catalog of [this.#baseCatalog, ...this.#catalogHistory.map((at) => at.catalog)]) {
      const then = catalog.table(state.tableId);
      if (then !== undefined) root = withEmptyIndexes(root, then);
    }
    return root;
  }

  /**
   * One root with `tx`'s staging brought up to date in each table it touches: `adds` written as
   * staged groups and runs; memtables a rollback emptied or removed dropped (their extents
   * retired); with `final`, truncated memtables' tails marked deleted. The caller holds the lock.
   */
  async #publishStaging(
    tx: TransactionImpl,
    adds: ReadonlyMap<TableState, readonly Memtable[]>,
    final: boolean,
  ): Promise<void> {
    let id = this.#txStaging.get(tx);
    const tables = new Set<TableState>(adds.keys());
    if (id !== undefined)
      for (const state of this.#tables.values()) if (state.stagings.has(id)) tables.add(state);
    if (tables.size === 0) return;
    // Measure residual key-delta sizes and preflight metadata headroom BEFORE opening a writer
    // or writing any group/run extents to storage, so a memory refusal discards 0 disk bytes.
    const residualPlans = new Map<Memtable, Map<number, ResidualPlan>>();
    let runningRetained = 0;
    let peakResidualBytes = 0;
    for (const [state, list] of adds) {
      if (this.#tables.get(state.tableId) !== state) continue;
      for (const memtable of list) {
        const first = memtable.firstRowId;
        const end = first + memtable.rowCount;
        const plans = new Map<number, ResidualPlan>();
        for (const [indexId, old] of memtable.deltas) {
          const plan = await old.residualStats(first, end, () => this.#check());
          plans.set(indexId, plan);
          const base = keyDeltaInitialBytes(
            plan.entries > 0 ? plan : { keys: 0, entries: 0, arena: 0 },
            memtable.deltaObjects,
          );
          const order = residualOrderBytes(plan);
          const peakHere = runningRetained + base + order.peak;
          if (peakHere > peakResidualBytes) peakResidualBytes = peakHere;
          runningRetained += base + order.retained;
        }
        residualPlans.set(memtable, plans);
      }
    }
    if (peakResidualBytes > 0) this.#metadataBudget.preflightAllocation(peakResidualBytes);
    id ??= this.#nextStagingId++;
    this.#publicationSwitch?.("started", "stage");
    const writer = this.#space.beginWrite("stage", { ownershipBudget: this.#metadataBudget });
    this.#metadataWriters++;
    const write = writer.write.bind(writer);
    writer.write = async (...args) => {
      this.#check();
      const result = await write(...args);
      this.#check();
      return result;
    };
    const delta = new DeltaPublication(
      "stage",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
    );
    const retired: ExtentRef[] = [];
    const changed = new Map<number, TableRoot>();
    const installs: Array<() => void> = [];
    const releases: Array<() => void> = [];
    const remaps = new Map<KeyDelta, { delta: KeyDelta; entries: Int32Array }>();
    // What the new parts hold before they are installed (review B3-p2c-1 #1): a failure at any
    // step, writing any part, gives every pin and residual delta back.
    const owned: Provisional = { pins: [], deltas: [] };
    const outputs: RunSummary[] = [];
    let switchedRoot = false;
    let installed = false;
    let madeRoot: ManifestRoot | null = null;
    let funding: PinFunding | null = null;
    try {
      for (const state of tables) {
        if (this.#tables.get(state.tableId) !== state) continue;
        const def = this.#catalog.table(state.tableId);
        if (def === undefined) continue;
        const staging: Staging = state.stagings.get(id) ?? {
          id,
          memtables: [],
          sources: [],
          entry: null,
          directory: [],
          rootSequence: 0,
        };
        const kept: Memtable[] = [];
        const dropped: Memtable[] = [];
        for (const memtable of staging.memtables)
          (memtable.rowCount > 0 && state.view.memtables.includes(memtable) ? kept : dropped).push(
            memtable,
          );
        const parts = new Map<Memtable, StagedPart>();
        const residuals = new Map<
          Memtable,
          Map<number, { readonly delta: KeyDelta; readonly charge: DetachedCharge }>
        >();
        await delta.retireStagedSources(
          dropped.map((memtable) => need(memtable.staged).extents),
          this.#commitAbort.signal,
        );
        // Tails a rollback truncated: deleted in the group's bitmap, gone from its runs.
        let rewrote = false;
        if (final)
          for (const memtable of kept) {
            const part = need(memtable.staged);
            if (part.group.liveRowCount === memtable.rowCount) continue;
            parts.set(
              memtable,
              await this.#truncateStaged(writer, memtable, part, retired, outputs, owned),
            );
            this.#check();
            rewrote = true;
            this.maintenance.stagedTruncations += 1;
          }
        for (const [part, memtable] of (adds.get(state) ?? []).entries()) {
          const written = await this.#writeStaged(
            writer,
            def,
            memtable,
            id,
            owned,
            part,
            outputs,
            residualPlans.get(memtable),
          );
          this.#check();
          parts.set(memtable, written.part);
          residuals.set(memtable, written.residual);
          for (const [old, map] of written.remaps) remaps.set(old, map);
        }
        if (dropped.length === 0 && !rewrote && (adds.get(state)?.length ?? 0) === 0) continue;
        const memtables = [...kept, ...(adds.get(state) ?? [])];
        const partOf = (memtable: Memtable) => parts.get(memtable) ?? need(memtable.staged);
        for (const extent of staging.directory) retired.push(extent);
        let entry: TableRoot["staged"][number] | null = null;
        let directory: ExtentRef[] = [];
        if (memtables.length > 0) {
          this.#stageFault?.("directory", -1);
          const refs = memtables.map((memtable, k) => ({
            ...partOf(memtable).group,
            groupId: k + 1,
          }));
          const written = await writeGroupDirectory(
            writer,
            refs,
            [],
            "packed",
            this.#stagedDirectoryPageGroups,
          );
          this.#check();
          directory = directoryExtents(written.ref, written.pages);
          // Also an index the transaction created since its rows took entries: `memtable.deltas`
          // is a superset of `partOf(memtable).runs` and includes indexes with zero staged keys,
          // so the root names every run staged and the fold covers and retires them.
          const indexIds = new Set<number>(def.indexes.map((index) => index.id));
          for (const memtable of memtables)
            for (const indexId of memtable.deltas.keys()) indexIds.add(indexId);
          const sortedIndexIds = [...indexIds].sort((a, b) => a - b);
          entry = {
            transaction: id,
            firstRowId: need(refs[0]).firstRowId,
            rowCount: refs.reduce((sum, ref) => sum + ref.rowCount, 0),
            groups: written.ref,
            indexRuns: sortedIndexIds.map((indexId) => ({
              indexId,
              runs: memtables.flatMap((memtable) => partOf(memtable).runs.get(indexId) ?? []),
            })),
          };
        }
        const base = this.#stagingBase(state, def);
        let end = 0;
        for (const memtable of memtables) end = Math.max(end, memtable.rowIdEnd);
        const others = base.staged.filter((staged) => staged.transaction !== id);
        const tableRoot: TableRoot = {
          ...base,
          nextRowId: Math.max(base.nextRowId, end),
          staged: entry === null ? others : [...others, entry],
        };
        changed.set(state.tableId, this.#madeFrom(state, tableRoot));
        const stagingId = id;
        const sources = memtables.map((memtable) => partOf(memtable).extents);
        installs.push(() => {
          for (const source of sources) source.retain();
          for (const source of staging.sources) source.release();
          // #adoptTableRoots installed the reconciled durable entry, not this draft.
          state.nextRowId = Math.max(state.nextRowId, end);
          const replacedRuns: RunRef[] = [];
          for (const [memtable, part] of parts) {
            if (memtable.staged !== null) {
              if (memtable.staged.pin !== part.pin) memtable.staged.pin.release();
              for (const runs of memtable.staged.runs.values())
                for (const run of runs) replacedRuns.push(run);
            }
            memtable.staged = part;
            memtable.published = {
              group: part.group,
              groupRoot: part.groupRoot,
              runs: new Map(),
              pin: part.pin,
            };
            const residual = residuals.get(memtable);
            if (residual !== undefined) {
              memtable.storedRows = memtable.rowCount;
              memtable.state = "staged";
              memtable.release();
              memtable.replaceTransferredDeltas(residual, (bytes) => {
                if (!this.#credits.governor.transferCredit(this.#metadataGrant, this.#grant, bytes))
                  throw new Error("Staged residual credit was not transferred");
              });
              for (const { delta: d } of residual.values())
                this.maintenance.stagedResidualEntries += d.entryCount;
              this.maintenance.stagedRows += memtable.rowCount;
            }
          }
          this.maintenance.stagedMemtablesDropped += dropped.length;
          if (entry === null) state.stagings.delete(stagingId);
          else
            state.stagings.set(stagingId, {
              ...staging,
              memtables,
              sources,
              entry,
              directory,
              rootSequence: 0, // set below
            });
          // The root is durable, so nothing here may be refused: the funded publication below
          // shows the new view.
          releases.push(this.#discardStagedRows(state, dropped));
          if (replacedRuns.length > 0)
            releases.push(() => {
              this.#holdRelease(
                () => {
                  this.#dropRunReaders(replacedRuns);
                },
                () => this.#runReaderBytes(replacedRuns),
                "resident",
              );
            });
        });
      }
      if (changed.size === 0) {
        await writer.abort();
        return;
      }
      const selected = await this.#nextRootIf(writer, retired, changed, delta, null, null);
      if (typeof selected === "string") {
        // Only this transaction writes while it stages, so its tables cannot leave the cut.
        // A declined stage leaves its rows resident (memory relief tries again or refuses with
        // 53200); a commit cannot publish around its staging.
        await writer.abort();
        if (final)
          throw new WritePathInvariantError(
            `A commit's staging root was declined (${selected}): its tables left the cut`,
          );
        return;
      }
      let root = selected;
      this.#check();
      root = await this.#listed(
        root,
        (sequence) => delta.prepare(sequence, writer, retired),
        delta,
      );
      this.#check();
      const bytes = encodeManifestRoot(root);
      if (!final) this.#requireReopen(bytes.length);
      const charge = parseCharge(bytes.length);
      this.#chargeMetadata(charge);
      this.#roots.set(root, { refs: 1, bytes: charge });
      madeRoot = root;
      funding = this.#fundPins("stage", [STATE_PIN]);
      await delta.publish(this.#space, bytes, writer, retired);
      switchedRoot = true;
      this.#publicationSwitch?.("switched", "stage");
      this.#root = root;
      this.#pruneCatalogs(root.globalLsn);
      this.#adoptTableRoots(root);
      for (const install of installs) install();
      installed = true; // the memtables own the pins and residual deltas now
      this.#publishState(funding.budget);
      for (const release of releases) release();
      this.#credits.reclaimRows();
      for (const state of tables) {
        const staging = state.stagings.get(id);
        if (staging !== undefined) staging.rootSequence = root.sequence;
      }
      tx.remapDeltas(remaps);
      this.#txStaging.set(tx, id);
      this.maintenance.stages += 1;
      // Rolled back while this publication was in flight: rollback found no staging to drop yet
      // (it is recorded only now), and the slot is another transaction's. Drop it as rollback
      // would: the next root leaves it out and retires its extents (#86 r3 review: an orphaned
      // staging stayed in the root, and its memory was never returned).
      if (tx.state === "rolledBack") {
        this.#txStaging.delete(tx);
        this.#dropStaging(id);
      }
      this.publications += 1;
    } catch (error) {
      if (writer.state === "open") await writer.abort().catch(() => undefined);
      throw error;
    } finally {
      try {
        funding?.release();
        await delta.settle();
        if (madeRoot !== null) this.#releaseRoot(madeRoot);
        for (const output of outputs) output.release();
        if (!installed) {
          for (const pin of owned.pins) pin.release();
          for (const residual of owned.deltas) residual.releaseCharge();
        }
      } finally {
        this.#metadataWriters--;
        this.#reclaimable();
        this.#credits.retireMetadataHeadroom(0);
        if (switchedRoot) this.#publicationSwitch?.("settled", "stage");
      }
    }
  }

  /**
   * Refuses a staging whose root of `length` bytes this cap could not open again. Each staged
   * memtable adds a run for each index to the root, and a rollback, a crash or a close leaves them
   * there until a later publication: an open that has no room for them would need a larger cap.
   */
  #requireReopen(length: number): void {
    const { rows, commits, merge } = this.#credits.minimum;
    let needed =
      rows +
      commits +
      merge +
      openMetadataBytes(length) +
      FIXED_CACHE_BYTES +
      this.#space.permanentBytesAtOpen(length, parseCharge(length));
    for (const holdings of this.#ownerHoldings) needed += holdings();
    const capacity = this.#governor.capBytes - this.#governor.reserveBytes;
    if (needed > capacity) throw new MemoryAdmissionError("write staging root", needed, capacity);
  }

  #trackStagedExtentCleanup(pending: Promise<void>): void {
    this.#stagingRuns.add(pending);
    void pending.then(
      () => this.#stagingRuns.delete(pending),
      (error: unknown) => {
        this.#stagingRuns.delete(pending);
        this.#sinkFailed(new ExtentSinkError(error));
      },
    );
  }
  #ownStagedExtents(
    captured: CapturedWriterExtents,
    base: SpacePin,
  ): { extents: StagedExtents; pin: SpacePin } {
    const extents = new StagedExtents(captured, (pending) =>
      this.#trackStagedExtentCleanup(pending),
    );
    return {
      extents,
      pin: {
        generation: base.generation,
        label: base.label,
        // What releasing it frees, as the pin it wraps says (#82 round 6 review, P1: the wrapper
        // left it out, so a flush's held release did not count it).
        get bytes(): number {
          return base.bytes ?? 0;
        },
        get released() {
          return base.released;
        },
        release() {
          if (base.released) return;
          base.release();
          extents.release();
        },
      },
    };
  }
  #queueStagedExtents(source: StagedExtents): void {
    if (source.empty || source.queued) return;
    source.retain();
    source.queued = true;
    this.#pendingStagedSources.push(source);
  }
  async #stagePendingRetirements(delta: DeltaPublication): Promise<void> {
    if (this.#pendingStagedSources.length === 0) return;
    const selected = this.#pendingStagedSources.slice();
    await delta.retireStagedSources(selected, this.#commitAbort.signal, () => {
      for (let i = 0; i < selected.length; i++)
        if (this.#pendingStagedSources[i] !== selected[i])
          throw new Error("Changed staged retirement prefix");
      this.#pendingStagedSources = this.#pendingStagedSources.slice(selected.length);
      for (const source of selected) {
        source.queued = false;
        source.release();
      }
      selected.length = 0;
    });
  }

  /**
   * Writes one frozen memtable of pending rows as a staged group and runs of its own puts; the
   * other delta entries go to residual deltas (same order, so undo can be remapped). Its pin and
   * residual deltas are recorded in `owned` as they are made: provisional until installed.
   */
  async #writeStaged(
    writer: ExtentWriter,
    _def: TableDef,
    memtable: Memtable,
    stagingId: number,
    owned: Provisional,
    index: number,
    outputs: RunSummary[],
    precomputedPlans?: ReadonlyMap<number, ResidualPlan>,
  ): Promise<{
    part: StagedPart;
    residual: Map<number, { readonly delta: KeyDelta; readonly charge: DetachedCharge }>;
    remaps: Map<KeyDelta, { delta: KeyDelta; entries: Int32Array }>;
  }> {
    const from = writer.extentOrdinal ?? writer.extents.length;
    this.#stageFault?.("group", index);
    const groupRoot = await this.#writeGroup(writer, memtable);
    this.#check();
    const rootBlob = need((await writer.write([encodeGroupRoot(groupRoot)])).blobs[0]);
    this.#check();
    const first = memtable.firstRowId;
    const end = first + memtable.rowCount;
    const runs = new Map<number, RunRef[]>();
    const residual = new Map<
      number,
      { readonly delta: KeyDelta; readonly charge: DetachedCharge }
    >();
    const remaps = new Map<KeyDelta, { delta: KeyDelta; entries: Int32Array }>();
    this.#stageFault?.("runs", index);
    for (const [indexId, old] of memtable.deltas) {
      const run = await encodeDelta(
        old,
        Infinity,
        (rowId, tombstone) => !tombstone && rowId >= first && rowId < end,
        () => this.#check(),
        this.#metadataBudget,
        writer,
        outputs,
      );
      if (run.length > 0) {
        this.#check();
        runs.set(indexId, run);
      }
      // Use the precomputed exact residual dimensions (or compute if absent) so the frozen
      // residual delta avoids power-of-2 doubling overhead and builds packed 64/64 order leaves.
      const pre =
        precomputedPlans?.get(indexId) ??
        (await old.residualStats(first, end, () => this.#check()));
      const { keys: residualKeys, entries: residualEntries, arena: residualArena } = pre;
      // Allocate provisional residual deltas on `#metadataBudget` via `DetachedCharge` so
      // pressure triggers `#metadataRetry` / `growTo` (or clean 53200) instead of failing
      // mid-stage on `#grant` after writing disk extents; install() transfers credit atomically.
      const charge = new DetachedCharge(this.#metadataBudget);
      const next = new KeyDelta(
        charge,
        memtable.deltaObjects,
        residualEntries > 0
          ? { keys: residualKeys, entries: residualEntries, arena: residualArena }
          : { keys: 0, entries: 0, arena: 0 },
      );
      owned.deltas.push(next);
      const entries = new Int32Array(old.entryCount).fill(-1);
      if (residualEntries > 0) {
        await old.copyResidualInto(next, first, end, entries, () => this.#check());
        await next.buildBulkOrderInSlices(() => this.#check());
      }
      residual.set(indexId, { delta: next, charge });
      remaps.set(old, { delta: next, entries });
    }
    const group: GroupRef = {
      groupId: 0,
      firstRowId: first,
      lastRowId: end - 1,
      rowCount: memtable.rowCount,
      liveRowCount: memtable.rowCount,
      root: rootBlob,
      deletions: null,
    };
    const captured = await captureWriterExtents(
      writer,
      this.#metadataBudget,
      { signal: this.#commitAbort.signal },
      from,
    );
    let retained: { extents: StagedExtents; pin: SpacePin };
    try {
      retained = this.#ownStagedExtents(
        captured,
        this.#space.pin(`staged t${String(memtable.tableId)}`, this.#pinBudget),
      );
    } catch (error) {
      await captured.release();
      throw error;
    }
    owned.pins.push(retained.pin);
    const part: StagedPart = {
      stagingId,
      group,
      groupRoot,
      runs,
      pin: retained.pin,
      extents: retained.extents,
    };
    return { part, residual, remaps };
  }

  /** A staged memtable whose tail a rollback truncated: tail deleted in a bitmap, runs filtered. */
  async #truncateStaged(
    writer: ExtentWriter,
    memtable: Memtable,
    part: StagedPart,
    retired: ExtentRef[],
    outputs: RunSummary[],
    owned: Provisional,
  ): Promise<StagedPart> {
    const from = writer.extentOrdinal ?? writer.extents.length;
    const live = memtable.rowCount;
    const tail = Array.from({ length: memtable.storedRows - live }, (_, k) => live + k);
    const deletions = await this.#writeBitmap(writer, memtable.storedRows, null, tail);
    this.#check();
    const old: ExtentRef[] = [];
    if (part.group.deletions !== null) old.push(part.group.deletions.extent);
    const end = memtable.firstRowId + live;
    const runs = new Map<number, RunRef[]>();
    for (const [indexId, list] of part.runs) {
      const kept: RunRef[] = [];
      // Whether a piece of the run being filtered was kept: a later piece continues it only then
      // (a filtered-out first piece leaves the next one first).
      let continued = false;
      for (const run of list) {
        old.push(runExtent(run));
        if (run.continues !== true) continued = false;
        const reader = await this.#ownRunReader(run);
        this.#check();
        // No split: a filtered piece holds at most what the piece did, which fit.
        const builder = new RunBuilder(false, false, this.#metadataBudget, run.encoding ?? 1);
        const sink = new RunSink(builder, writer, runExtent(run).length, outputs);
        try {
          await reader.cursor(
            this.#space,
            this.#grant,
            (key, rowId, tombstone) => {
              if (rowId < end) builder.add(key, rowId, tombstone);
              return false;
            },
            null,
            () => sink.drain(),
          );
          this.#check();
          for (const encoded of await sink.finish()) {
            kept.push(continued ? { ...encoded, continues: true } : encoded);
            continued = true;
          }
        } finally {
          builder.close();
        }
      }
      if (kept.length > 0) runs.set(indexId, kept);
    }
    for (const extent of old) retired.push(extent);
    const fresh = await captureWriterExtents(
      writer,
      this.#metadataBudget,
      { signal: this.#commitAbort.signal },
      from,
    );
    let combined: RetirementInventory;
    try {
      const source = async function* (budget: ByteBudget, signal: AbortSignal) {
        yield* part.extents.references(budget, { signal });
        yield* capturedWriterReferences(fresh, budget, { signal });
      };
      combined = await this.#space.prepareRetirements(
        source(this.#metadataBudget, this.#commitAbort.signal),
        {
          budget: this.#metadataBudget,
          retained: old,
          retainedOwner: true,
          signal: this.#commitAbort.signal,
        },
      );
    } finally {
      await fresh.release();
    }
    const captured: CapturedWriterExtents = {
      added: [],
      addedInventory: combined,
      release: () => combined.release(),
    };
    let retained: { extents: StagedExtents; pin: SpacePin };
    try {
      retained = this.#ownStagedExtents(
        captured,
        this.#space.pin(`restaged t${String(memtable.tableId)}`, this.#pinBudget),
      );
    } catch (error) {
      await captured.release();
      throw error;
    }
    owned.pins.push(retained.pin);
    return {
      ...part,
      group: { ...part.group, deletions, liveRowCount: live },
      runs,
      pin: retained.pin,
      extents: retained.extents,
    };
  }

  /**
   * Drops `id`'s staging after its transaction rolled back (or failed before its frame). A state a
   * pending TRUNCATE replaced is searched too: a stage installs into its cut's committed state, and
   * a rollback of that truncate would bring the staging back (#88 r3: found by the generator).
   */
  #dropStaging(id: number): void {
    const drops: Array<{ state: TableState; staging: Staging }> = [];
    for (const state of this.#ownedStates()) {
      const staging = state.stagings.get(id);
      if (staging === undefined) continue;
      state.stagings.delete(id);
      drops.push({ state, staging });
      this.#withRollbackReserve(() => {
        const release = this.#discardStagedRows(state, staging.memtables);
        this.#publishState();
        release();
      });
    }
    if (drops.length === 0) return;
    this.maintenance.stagingRollbacks += 1;
    // The durable root still lists them: the next root leaves them out and retires their extents
    // (under the lock, so no publication in flight adopts the old entry back).
    this.#stagingDrops = this.#stagingDrops.then(
      async () => {
        let unlock: (() => void) | undefined;
        try {
          unlock = await this.#lock();
          for (const { state, staging } of drops) {
            if (staging.entry === null) continue;
            // Publications that ran while this waited for the lock may already have left the entry
            // out of the durable root and retired its extents: a root without the table retires
            // everything the table's previous root reached, staged entries included. Retiring them
            // again would release extents the extent list no longer names (ruling R25: an extent
            // is released by one publication).
            const listed = this.#root.tables
              .find((table) => table.tableId === state.tableId)
              ?.staged.some((entry) => entry.transaction === id);
            if (listed === true) {
              for (const extent of staging.directory) this.#pendingRetire.push(extent);
              for (const source of staging.sources) this.#queueStagedExtents(source);
            }
            if (state.root !== null)
              state.root = {
                ...state.root,
                staged: state.root.staged.filter((staged) => staged.transaction !== id),
              };
          }
        } finally {
          unlock?.();
          for (const { staging } of drops) for (const source of staging.sources) source.release();
        }
      },
      (error: unknown) => {
        for (const { staging } of drops) for (const source of staging.sources) source.release();
        throw error;
      },
    );
  }

  /**
   * Rolled-back staged rows leave; unrelated delta entries do not. A rowless live memtable may
   * have held committed tombstones or earlier statements' entries before these rows arrived.
   * Keep such a residual frozen until the ordinary rowless flush publishes it. Its staged puts
   * remain hidden by the empty visible prefix, and its pin stays held until older readers close.
   * The caller publishes the changed view, then runs what this returns, which gives the rows back.
   */
  #discardStagedRows(state: TableState, memtables: readonly Memtable[]): () => void {
    if (memtables.length === 0) return () => undefined;
    const gone = new Set(memtables);
    for (const memtable of memtables)
      if (
        memtable.rowCount === 0 &&
        state.view.memtables.includes(memtable) &&
        hasDeltaEntries(memtable)
      ) {
        gone.delete(memtable);
        memtable.state = "frozen";
      }
    this.#putView(state, {
      ...state.view,
      memtables: state.view.memtables.filter((memtable) => !gone.has(memtable)),
    });
    return () => {
      const held = this.#claimRelease(gone);
      if (held.length === 0) return;
      const stagedRuns: RunRef[] = [];
      for (const memtable of held)
        if (memtable.staged !== null)
          for (const runs of memtable.staged.runs.values())
            for (const run of runs) stagedRuns.push(run);
      this.#holdRelease(
        () => {
          for (const memtable of held) memtable.releaseAll();
          if (stagedRuns.length > 0) this.#dropRunReaders(stagedRuns);
        },
        () => this.#memtableReleaseBytes(held) + this.#runReaderBytes(stagedRuns),
        "resident",
      );
    };
  }

  // ── Idle maintenance (ruling R10) ───────────────────────────────────────────────────────

  /** Whether the write path has failed (a call, so a check after an await is not narrowed away). */
  #hasFailed(): boolean {
    return this.#halted;
  }

  /** True once `close` began. */
  get closed(): boolean {
    return this.#closed;
  }

  #garbageOverBound(): boolean {
    return idleGarbageOverBound(this.#space, this.#idleGarbageBytes);
  }

  #hasUnclaimedStaging(): boolean {
    return this.#unclaimedWalks.length > 0 || this.#ftsUnclaimed || this.#pendingRetire.length > 0;
  }

  #needsIdlePublish(): boolean {
    return this.#garbageOverBound() || this.#hasUnclaimedStaging() || this.#unclaimedReclaimPending;
  }

  /**
   * Arms one idle check `IDLE_FLUSH_MS` from now when retired space waits past its bound,
   * unclaimed staging from recovery awaits cleanup, or LSN-straddling frozen memtables wait on a
   * committed live tail; called when maintenance runs out of work and on idle reopen. Nothing is
   * armed otherwise, so an idle database has no timer at all.
   */
  #armIdlePublish(): void {
    if (this.#idleTimer !== null || this.#closed || this.#halted || this.#recovering) return;
    if (!this.#needsIdlePublish() && !this.#hasBlockedFrozenTail()) return;
    this.#idleTimer = setTimeout(() => {
      this.#idleTimer = null;
      // Decided before any metadata step: ending one retires the prepaid headroom, which is a
      // waiting statement's while it holds the turn (`WriteCredits.retainedWhileOpen` counts it).
      try {
        if (!this.#idleDue()) return;
      } catch (error) {
        this.#fail(error);
        return;
      }
      // Kept, so close() waits for a publication the timer already started (review B3-p2b-2 B3).
      const run = this.#metadataAsync(() => this.#idlePublish())
        .catch((error: unknown) => {
          this.#fail(error);
        })
        .finally(() => {
          if (this.#idleRun === run) this.#idleRun = null;
          this.#reclaimable();
          this.#credits.notifyReclaimable();
        });
      this.#idleRun = run;
    }, IDLE_FLUSH_MS);
    (this.#idleTimer as { unref?: () => void }).unref?.();
  }

  /** Whether nothing runs or is due: no writer, maintenance, flush, merge or unflushed commit. */
  #idle(): boolean {
    return (
      !this.#slotBusy &&
      this.#queue.length === 0 &&
      this.#recycling === null &&
      this.#compactionRunning === null &&
      !this.#merging &&
      this.#flushesWriting === 0 &&
      this.#nextFlushReady() === null &&
      (this.#mergeMode !== "auto" || this.#nextMerge() === null) &&
      this.#appender.durableLsn >= this.#appender.lastLsn
    );
  }

  /**
   * Whether an idle check has work it may do now. Busy (a writer, maintenance, unflushed commits,
   * or a commit within the interval), it looks again after the interval. Once settled, nothing
   * stays armed until new work arrives.
   */
  #idleDue(): boolean {
    if (this.#closed || this.#halted) return false;
    if (!this.#needsIdlePublish() && !this.#hasBlockedFrozenTail()) return false;
    if (
      this.#idle() &&
      (this.#lastCommitAt === 0 || performance.now() - this.#lastCommitAt >= IDLE_FLUSH_MS)
    )
      return true;
    this.#armIdlePublish();
    return false;
  }

  /**
   * Freezes committed LSN-straddling tails blocking frozen memtables on idle, or publishes one
   * no-change root when idle and garbage is over bound or unclaimed staging awaits cleanup (R10).
   */
  async #idlePublish(): Promise<void> {
    if (!this.#idleDue()) return;
    if (this.#hasBlockedFrozenTail() && this.#freezeBlockingTails()) {
      this.#scheduleFlush();
      return;
    }
    if (!this.#needsIdlePublish()) return;
    const hadUnclaimed = this.#hasUnclaimedStaging();
    // The lock may wait: closed, or garbage reclaimed by a publish meanwhile.
    if (
      await this.#publishUnchanged("idle publish", () => !this.closed && this.#needsIdlePublish())
    ) {
      this.maintenance.idlePublishes += 1;
      if (hadUnclaimed && this.#space.stats.waitingBytes > 0) this.#unclaimedReclaimPending = true;
      if (this.#needsIdlePublish() || this.#hasBlockedFrozenTail()) this.#armIdlePublish();
    }
  }

  /** Publishes one root with no table changes (its FTS checkpoint and index settlements still
   * apply), if `wanted` still holds once the publication lock is held. */
  async #publishUnchanged(label: string, wanted: () => boolean): Promise<boolean> {
    this.#publicationSwitch?.("started", "idle");
    let funding: PinFunding | null = null;
    let switchedRoot = false;
    let madeRoot: ManifestRoot | null = null;
    let writer: ExtentWriter | null = null;
    const delta = new DeltaPublication(
      "idle",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
    );
    const unlock = await this.#lock();
    this.#metadataWriters++;
    // Everything from here to the `finally` may be refused memory, the writer's own inventory
    // included, and the caller's metadata retry comes back for the lock: a refusal that kept it
    // made the retry, and every later publication, wait for a lock nobody would release.
    try {
      if (!wanted()) return false;
      writer = this.#space.beginWrite(label, { ownershipBudget: this.#metadataBudget });
      const publicationWriter = writer;
      const released: ExtentRef[] = [];
      let root = await this.#nextRoot(writer, released, new Map(), delta);
      root = await this.#listed(
        root,
        (sequence) => delta.prepare(sequence, publicationWriter, released),
        delta,
      );
      const bytes = encodeManifestRoot(root);
      const charge = parseCharge(bytes.length);
      this.#chargeMetadata(charge);
      this.#roots.set(root, { refs: 1, bytes: charge });
      madeRoot = root;
      funding = this.#fundPins("idle", [STATE_PIN]);
      await delta.publish(this.#space, bytes, writer, released);
      switchedRoot = true;
      this.#publicationSwitch?.("switched", "idle");
      this.#root = root;
      this.#pruneCatalogs(root.globalLsn);
      this.#adoptTableRoots(root);
      this.#publishState(funding.budget);
      return true;
    } catch (error) {
      if (writer?.state === "open") await writer.abort().catch(() => undefined);
      throw error;
    } finally {
      try {
        funding?.release();
        await delta.settle();
        if (madeRoot !== null) this.#releaseRoot(madeRoot);
        unlock();
      } finally {
        this.#metadataWriters--;
        this.#reclaimable();
        this.#credits.retireMetadataHeadroom(0);
        // The post-switch section ends with the whole cleanup (tests: nothing in it is refused).
        if (switchedRoot) this.#publicationSwitch?.("settled", "idle");
      }
    }
  }

  // ── Log recycling ───────────────────────────────────────────────────────────────────────

  /**
   * After any append (a commit, a standalone sequence frame) or an empty commit: past the log
   * bound, a recycle is scheduled (one at a time; appends deferred by a running recycle start
   * none).
   */
  #afterAppend(): void {
    if (this.#appender.end >= this.#logRecycleBytes) this.#maybeRecycle();
  }

  /** Starts a log recycle unless one is running (or the write path cannot run one). */
  #maybeRecycle(): void {
    if (this.#recycling !== null || this.#closed || this.#recovering || this.#halted) return;
    this.#recycling = this.#metadataAsync(() => this.#recycleLog())
      .catch((error: unknown) => {
        if (this.#closed) return; // a close refused its wait for the slot
        // Its flushes run here directly, not through the flush loop: classified the same way
        // (#86 r3 review: a recycle's flush failure reached callers as a bare TypeError).
        this.#fail(error);
      })
      .finally(() => {
        this.#recycling = null;
        this.#reclaimable();
        this.#credits.notifyReclaimable();
        this.#armIdlePublish();
      });
  }

  /** The recycle has begun its root: its deferred frames belong to the new log from here on. */
  #recycleSwitching = false;

  /**
   * Gives the frames a running recycle deferred to the log it was to replace, while the owner's
   * work waits in the governor for memory. The recycle flushes every table first, and that growth
   * may be what waits: for memory of the very statement whose sequence reservation was deferred,
   * and which waits for the reservation to be durable before its rows are delivered. The recycle
   * goes on flushing, then gives up, and a later append starts another. Not once its root is being
   * prepared: nothing waits in the governor from there on.
   */
  #yieldRecycle(): void {
    if (this.#appender.recycling && !this.#recycleSwitching) this.#appender.abandonRecycle();
  }

  /** Recycles the log now (tests); resolves when it is done or was not possible. */
  recycleLog(): Promise<void> {
    this.#maybeRecycle();
    return this.#recycling ?? Promise.resolve();
  }

  /**
   * Recycles the log (access/write-path.ts "Log recycling", DECISIONS.md difference 4):
   * 1. takes the writer slot (no commit runs meanwhile; sequence frames keep coming);
   * 2. fixes the cut: every later append is deferred by the appender (log.ts "Recycling"), and
   *    everything through the cut is made durable;
   * 3. flushes every table through the cut (rows, tombstones, folded deletions), or, for a table
   *    with nothing in memory, only moves its checkpoint to the cut;
   * 4. publishes a root whose global state and every table are checkpointed at the cut and which
   *    names a new incarnation (new salt, first LSN cut + 1, its own sequence);
   * 5. only once that publish resolved, resets the log and starts the new incarnation with the
   *    deferred frames.
   * A crash before 4 resolves recovers from the old root and log; after it, from the new root with
   * an empty (or old-salt) log. An index build whose entries are not yet in runs keeps the global
   * checkpoint below it; then the recycle gives up and the deferred frames go to the old log. They
   * go there too when the owner's work waits for memory before step 4 (`#yieldRecycle`).
   */
  async #recycleLog(): Promise<void> {
    this.#publicationSwitch?.("started", "recycle");
    let funding: PinFunding | null = null;
    await this.#takeSlot("maintenance");
    if (this.#closed) {
      this.#maintenanceHolds = false;
      this.#reclaimable();
      this.#endTurn();
      return;
    }
    let failure: unknown = null;
    let incarnation: LogIncarnation | null = null;
    let unlock: (() => void) | null = null;
    let madeRoot: ManifestRoot | null = null;
    const delta = new DeltaPublication(
      "recycle",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
    );
    let writer: ExtentWriter | null = null;
    // The other order: frames are deferred already when the growth queues.
    const unsubscribe = this.#credits.onQueuedGrowth(() => {
      if (this.#appender.deferredCount > 0) this.#yieldRecycle();
    });
    try {
      this.#check();
      const bytes = this.#appender.end;
      const cut = this.#appender.beginRecycle();
      await this.#appender.flushEncoded();
      // A flush in flight finishes first. The recycle then flushes each table's frozen and live
      // memtables itself, through the cut: a frozen memtable whose last commit continues into the
      // live one cannot flush alone, so waiting for the ordinary flushes to drain them would never
      // end.
      await this.#flushes;
      this.#check();
      // Every committed TRUNCATE is durable now (no transaction is open, and a close fails the
      // check above): its empty state is the table's committed one before the recycle's root is
      // built, so none holds the root below the cut (`#rootLsn`; the cut's check below).
      this.#finalizeDurableTruncates();
      const quiet = new Map<number, TableRoot>();
      // Tables with an index build first: until they flush, the others' roots may be held back.
      const building = new Set(
        [...this.#pendingIndexes.values()].map((pending) => pending.tableId),
      );
      const states = [...this.#tables.values()].sort(
        (a, b) => Number(building.has(b.tableId)) - Number(building.has(a.tableId)),
      );
      const toFlush: TableState[] = [];
      for (const state of states) {
        const def = this.#catalog.table(state.tableId);
        if (def === undefined) continue;
        if (quietTable(state)) {
          this.maintenance.recycleQuietTables += 1;
          // This checkpoint belongs to the provisional recycle root. Other flushes
          // must not mistake it for a published checkpoint and settle an index build.
          const atCut = this.#catalogAt(cut).table(state.tableId);
          if (atCut !== undefined)
            quiet.set(
              state.tableId,
              this.#madeFrom(state, {
                ...(state.root === null
                  ? emptyTableRoot(atCut, state.nextRowId, cut, state.truncatedLsn ?? 0)
                  : withCatalogIndexes(state.root, atCut, true)),
                flushedThroughLsn: cut,
              }),
            );
          continue;
        }
        this.#freezeLive(state);
        toFlush.push(state);
      }
      const byteCap = this.#flushBatchByteCap();
      const remaining = new Set(toFlush);
      for (;;) {
        const chunk: FlushBatchEntry[] = [];
        const changed = new Map<number, { readonly flushedThroughLsn: number }>();
        let globalLsn = -1;
        let chunkBytes = 0;
        for (const state of toFlush) {
          if (!remaining.has(state)) continue;
          if (this.#catalog.table(state.tableId) === undefined || state.flushedThroughLsn >= cut) {
            remaining.delete(state);
            continue;
          }
          const set = state.view.memtables.filter(awaitsFlush);
          if (set.length === 0 && quietTable(state)) {
            remaining.delete(state);
            continue;
          }
          const entryBytes = memtableSetBytes(set);
          if (
            chunk.length > 0 &&
            (chunk.length >= FLUSH_BATCH_MAX_TABLES || chunkBytes + entryBytes > byteCap)
          )
            break;
          changed.set(state.tableId, { flushedThroughLsn: cut });
          const nextGlobalLsn = this.#rootLsn(changed);
          const admits =
            this.#flushable(state, cut, nextGlobalLsn) &&
            (chunk.length === 0 ||
              nextGlobalLsn === globalLsn ||
              chunk.every((entry) => this.#flushable(entry.state, entry.through, nextGlobalLsn)));
          if (!admits) {
            changed.delete(state.tableId);
            continue;
          }
          chunk.push({ state, set, through: cut });
          globalLsn = nextGlobalLsn;
          chunkBytes += entryBytes;
        }
        if (chunk.length === 0) break;
        for (const entry of chunk) remaining.delete(entry.state);
        this.maintenance.recycleFlushedTables += chunk.length;
        // On the flush chain, with whatever is still frozen when it runs.
        const flush = this.#flushes.then(async () => {
          const fresh = chunk
            .map((entry) => ({
              state: entry.state,
              set: entry.state.view.memtables.filter(awaitsFlush),
              through: cut,
            }))
            .filter((entry) => entry.set.length > 0 || !quietTable(entry.state));
          if (fresh.length > 0) await this.#flushBatch(fresh, true);
        });
        this.#flushes = flush.catch(() => undefined);
        await flush;
        this.#check();
      }
      const stillDeferred = [...remaining].filter(
        (state) =>
          this.#catalog.table(state.tableId) !== undefined && state.flushedThroughLsn < cut,
      );
      if (stillDeferred.length > 0) {
        this.maintenance.recycleFlushedTables += stillDeferred.length;
        const flush = this.#flushes.then(async () => {
          const batch = stillDeferred.map((state) => ({
            state,
            set: state.view.memtables.filter(awaitsFlush),
            through: cut,
          }));
          if (batch.some((entry) => entry.set.length > 0 || !quietTable(entry.state)))
            await this.#flushBatch(batch);
        });
        this.#flushes = flush.catch(() => undefined);
        await flush;
        this.#check();
      }
      unlock = await this.#lock();
      // Every table must now be checkpointed at the cut (or have nothing to checkpoint), and no
      // index build may wait for its runs; otherwise the log cannot go yet.
      const uncovered = [...this.#tables.values()].some(
        (state) =>
          this.#catalog.table(state.tableId) !== undefined &&
          !quiet.has(state.tableId) &&
          state.flushedThroughLsn < cut,
      );
      const unbuilt = [...this.#pendingIndexes.values()].some(
        (pending) =>
          (quiet.get(pending.tableId)?.flushedThroughLsn ??
            this.#tables.get(pending.tableId)?.flushedThroughLsn ??
            0) < pending.lsn,
      );
      if (unbuilt || uncovered || !this.#appender.recycling) {
        this.maintenance.recyclesAbandoned += 1;
        return;
      }
      this.#recycleSwitching = true;
      for (const [tableId, prepared] of quiet) {
        const state = this.#tables.get(tableId);
        const atCut = this.#catalogAt(cut).table(tableId);
        if (
          state === undefined ||
          atCut === undefined ||
          (state.root !== null && state.root.flushedThroughLsn >= cut)
        )
          quiet.delete(tableId);
        else
          quiet.set(
            tableId,
            this.#madeFrom(state, {
              ...withCatalogIndexes(state.root ?? prepared, atCut, true),
              flushedThroughLsn: cut,
            }),
          );
      }
      writer = this.#space.beginWrite("log recycle", { ownershipBudget: this.#metadataBudget });
      this.#metadataWriters++;
      const salt = (crypto.getRandomValues(new Uint32Array(1))[0] ?? 1) >>> 0 || 1;
      const sequence = this.#root.sequence + 1;
      incarnation = { salt, firstLsn: cut + 1, rootSequence: sequence };
      const retired: ExtentRef[] = [];
      const selected = await this.#nextRootIf(writer, retired, quiet, delta, incarnation, null);
      if (typeof selected === "string") {
        // The recycle holds the writer slot, but DDL committed before it took the slot can still
        // change what its cut's catalog requires: it abandons, as when a build is unflushed.
        await writer.abort();
        this.maintenance.recyclesAbandoned += 1;
        return;
      }
      let root = selected;
      if (
        root.globalLsn !== cut ||
        root.tables.some((table) => table.flushedThroughLsn < cut) ||
        root.sequence !== sequence
      )
        throw new RangeError("A log recycle's root does not cover the log it would reset");
      const recycling = writer;
      root = await this.#listed(
        root,
        (sequence) => delta.prepare(sequence, recycling, retired),
        delta,
      );
      const rootBytes = encodeManifestRoot(root);
      const rootCharge = parseCharge(rootBytes.length);
      this.#chargeMetadata(rootCharge);
      this.#roots.set(root, { refs: 1, bytes: rootCharge });
      madeRoot = root;
      funding = this.#fundPins("recycle", [STATE_PIN]);
      await delta.publish(this.#space, rootBytes, writer, retired);
      this.#publicationSwitch?.("switched", "recycle");
      this.#root = root;
      this.#pruneCatalogs(root.globalLsn);
      this.#adoptTableRoots(root);
      this.#publishState(funding.budget);
      // The root covering the old log is durable: only now may the log go.
      await this.#session.resetLog();
      this.maintenance.deferredFrames += this.#appender.deferredCount;
      await this.#appender.finishRecycle(incarnation);
      this.maintenance.recycles += 1;
      this.maintenance.recycledBytes += bytes;
    } catch (error) {
      failure = error;
      if (writer?.state === "open") await writer.abort().catch(() => undefined);
      throw error;
    } finally {
      try {
        unsubscribe();
        this.#recycleSwitching = false;
        // Which log a reopen reads is the root's to say (log.ts "Recycling"), not this work's: its
        // publish can fail after the root was written, and the deferred frames, sequence values
        // already handed out among them, must never go to a log no reopen reads.
        const refusal = quotaRefusal(failure);
        if (delta.rootWritten === "no") this.#appender.abandonRecycle();
        else if (delta.rootWritten === "yes" && incarnation !== null && refusal !== null)
          this.#appender.refuseRecycle(incarnation, refusal);
        else this.#appender.failRecycle(failure);
        funding?.release();
        await delta.settle();
        if (madeRoot !== null) this.#releaseRoot(madeRoot);
        unlock?.();
        this.#maintenanceHolds = false;
        this.#reclaimable();
        this.#endTurn();
      } finally {
        if (writer !== null) {
          this.#metadataWriters--;
          this.#reclaimable();
          this.#credits.retireMetadataHeadroom(0);
        }
        // The post-switch section ends with the whole cleanup (tests: nothing in it is refused).
        if (delta.rootWritten === "yes") this.#publicationSwitch?.("settled", "recycle");
      }
    }
  }

  // ── Merges (merge.ts) ───────────────────────────────────────────────────────────────────

  /** Takes the publish lock; resolves with its release. */
  async #lock(): Promise<() => void> {
    const previous = this.#locked;
    let release!: () => void;
    this.#locked = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    return release;
  }

  #scheduleMerge(): void {
    if (this.#mergeMode === "auto" && !this.#compacting) this.#runMerges();
  }

  /** Runs merges until no level is in debt (any mode but `off`); resolves when they stop. */
  runMaintenance(): Promise<void> {
    this.#runMerges();
    return this.#merges;
  }

  #mergeLoop = false;
  readonly #mergeStepWaiters = new Set<() => void>();

  #notifyMergeStep(): void {
    if (this.#mergeStepWaiters.size === 0) return;
    for (const wake of [...this.#mergeStepWaiters]) {
      this.#mergeStepWaiters.delete(wake);
      wake();
    }
  }

  #waitMergeStep(): Promise<void> {
    if (!this.#mergeLoop && !this.#mergeScheduled) return this.#merges;
    return new Promise<void>((resolve) => {
      this.#mergeStepWaiters.add(resolve);
    });
  }

  #runMerges(): void {
    if (this.#mergeScheduled || this.#closed || this.#mergeMode === "off") return;
    this.#mergeScheduled = true;
    this.#merges = this.#merges.then(async () => {
      this.#mergeScheduled = false;
      this.#mergeLoop = true;
      try {
        this.#reclaimable();
        for (;;) {
          if (this.#halted || this.#closed) return;
          const job = this.#nextMerge();
          if (job === null) {
            this.#armIdlePublish();
            return;
          }
          // A merge that fails before its publish leaves its inputs as they are (review B3-p2b-1
          // #3): it is retried once with a quarter of the split bound, then its inputs are left
          // alone. Only a failed publish (the space failed) fails the write path.
          let done = false;
          for (const divisor of [1, 4]) {
            try {
              const merge = () =>
                this.#metadataRetry(() =>
                  this.#merge(job.state, job.indexId, job.plan, job.inputs, divisor),
                );
              const named = WritePathImpl.nameWork;
              await (named === null
                ? merge()
                : named("merge", job.state.tableId, async () => merge()));
              done = true;
              break;
            } catch (error) {
              if (error instanceof MergeAbortedError) return;
              // Closing ends a merge that waits; nothing about the merge failed.
              if (error instanceof WritePathClosedError) return;
              // A retry loop that spun is an invariant failure (test builds): never retried, never
              // left behind as a merge failure; the write path fails with it.
              if (error instanceof RetrySpinError) {
                this.#fail(error);
                return;
              }
              // The extent-list sink failed: never published around (access/write-path.ts).
              if (error instanceof ExtentSinkError) {
                this.#fail(error);
                return;
              }
              // The publish failed (the space refuses everything after) or something else failed.
              if (this.#space.failed !== null || this.#hasFailed()) {
                this.#fail(error);
                return;
              }
              this.maintenance.mergeFailures += 1;
              this.maintenance.lastMergeFailure =
                error instanceof Error ? error.message : String(error);
            }
          }
          if (!done) this.#unmergeable.add(need(job.inputs[0]));
          this.#notifyMergeStep();
        }
      } catch (error) {
        if (!this.closed) this.#fail(error);
      } finally {
        this.#mergeLoop = false;
        this.#notifyMergeStep();
      }
    });
  }

  /** First inputs of merges that failed twice: not tried again until their level changes. */
  readonly #unmergeable = new WeakSet<RunRef>();

  /** The lowest level in debt across every table's indexes, or null. */
  #nextMerge(): MergeJob | null {
    let best: MergeJob | null = null;
    for (const state of this.#tables.values()) {
      const def = this.#catalog.table(state.tableId);
      if (def === undefined || state.root === null || state.pendingTruncate !== null) continue;
      for (const index of def.indexes) {
        if (unpublishedBuild(state.view, index.id) !== null) continue;
        const runs = state.view.runs.get(index.id) ?? [];
        const plan = planMerge(runs, this.#mergePolicy.fanIn);
        if (plan !== null && this.#unmergeable.has(need(runs[plan.from]))) continue;
        if (plan !== null && (best === null || plan.level < best.plan.level))
          best = { state, indexId: index.id, plan, inputs: runs.slice(plan.from, plan.to) };
      }
    }
    return best;
  }

  /** The most level-0 runs any index has (writers wait at `#stallRuns`). */
  #levelZeroMax(): number {
    let most = 0;
    for (const state of this.#tables.values()) {
      const def = this.#catalog.table(state.tableId);
      if (def === undefined) continue;
      for (const index of def.indexes) {
        const runs = state.view.runs.get(index.id) ?? [];
        // Level-0 runs whose merge failed twice are not debt writers can wait out (review
        // B3-p2b-2 B2): no merge will reduce them until a new flush changes the level, which a
        // waiting writer would prevent.
        const first = runs[0];
        if (first?.level === 0 && this.#unmergeable.has(first)) continue;
        most = Math.max(most, levelZero(runs));
      }
    }
    return most;
  }

  /**
   * The most resident run metadata (fences, block refs, Bloom filters) one merge opens beyond what
   * is open already. An index of wide keys has as much of it as a quarter of its size: past this,
   * a merge reads its inputs in order through their directories (`mergeSortedRuns`) instead.
   */
  get #mergeReaderBytes(): number {
    return Math.max(4 * 1024 * 1024, Math.floor(this.#governorCap / 16));
  }

  /** The open readers of a merge's inputs, or null when it streams them (`#mergeReaderBytes`). */
  async #mergeReaders(inputs: readonly RunRef[]): Promise<RunReader[] | null> {
    let missing = 0;
    for (const ref of inputs)
      if (!this.#runsByRef.has(ref)) missing += RunReader.residentBound(ref);
    if (missing > this.#mergeReaderBytes) return null;
    const readers: RunReader[] = [];
    for (const ref of inputs) {
      if (readers.length > 0 && taskClock.due()) {
        await yieldTask();
        this.#check();
      }
      readers.push(await this.#ownRunReader(ref, READ_SITES.mergeRun));
    }
    return readers;
  }

  #mergeBytes(inputs: readonly RunRef[], readers: readonly RunReader[] | null): number {
    return readers === null
      ? sortedMergeWorkingBytes(sortedRunLists(inputs))
      : mergeWorkingBytes(inputs);
  }

  #mergeInputs(
    inputs: readonly RunRef[],
    readers: readonly RunReader[] | null,
    merge: Omit<Parameters<typeof mergeRuns>[0], "readers">,
  ): ReturnType<typeof mergeRuns> {
    return readers === null
      ? mergeSortedRuns({ ...merge, runs: sortedRunLists(inputs) })
      : mergeRuns({ ...merge, readers });
  }

  async #merge(
    state: TableState,
    indexId: number,
    plan: MergePlan,
    inputs: readonly RunRef[],
    /** The split bound is divided by this (a retry after a failure). */
    divisor = 1,
  ): Promise<void> {
    const current = state.view.runs.get(indexId) ?? [],
      at = current.indexOf(need(inputs[0]));
    if (
      this.#tables.get(state.tableId) !== state ||
      at < 0 ||
      inputs.some((run, k) => current[at + k] !== run)
    )
      return;
    // Cold-reader admission can await before the private merge account exists.
    // Keep this selected generation and its cached reader charges owned meanwhile;
    // concurrent DROP/flush may replace the live view but cannot retire these inputs.
    const pinned = this.#internalSnapshot();
    try {
      await this.#mergePinned(state, indexId, plan, inputs, divisor);
    } finally {
      pinned.release();
    }
  }

  async #mergePinned(
    state: TableState,
    indexId: number,
    plan: MergePlan,
    inputs: readonly RunRef[],
    divisor: number,
  ): Promise<void> {
    this.#publicationSwitch?.("started", "merge");
    let funding: PinFunding | null = null;
    let switchedRoot = false;
    const started = performance.now();
    // This actual phase, rather than a previous flush's unused high-water credit,
    // funds run metadata and publication before any private merge state exists.
    await this.#prepareMinimum();
    // Opening run metadata may need admission. Do it before the private merge
    // grant and provisional writer exist; its retry cannot retain either one.
    const readers = await this.#mergeReaders(inputs);
    const grant = await this.#credits.acquireMerge(
      `merge t${String(state.tableId)} i${String(indexId)}`,
      this.#mergeBytes(inputs, readers) + (this.#mergeCreditBytes?.() ?? 0),
    );
    let writer: ExtentWriter;
    try {
      writer = this.#space.beginWrite(`merge t${String(state.tableId)} i${String(indexId)}`, {
        ownershipBudget: this.#metadataBudget,
        budget: grant,
      });
      this.#metadataWriters++;
    } catch (error) {
      this.#credits.releaseMerge(grant);
      throw error;
    }
    let output: Awaited<ReturnType<typeof mergeRuns>> | null = null;
    let unlock: (() => void) | null = null;
    let madeRoot: ManifestRoot | null = null;
    let mergeCreditReleased = false;
    const delta = new DeltaPublication(
      "merge",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
    );
    this.#merging = true;
    try {
      output = await this.#mergeInputs(inputs, readers, {
        space: this.#space,
        writer,
        grant,
        outputBudget: this.#metadataBudget,
        level: plan.level + 1,
        bottom: plan.bottom,
        policy:
          divisor === 1
            ? this.#mergePolicy
            : {
                ...this.#mergePolicy,
                splitBytes: Math.floor(this.#mergePolicy.splitBytes / divisor),
              },
        stopped: () => this.#closed || this.#halted,
        signal: this.#commitAbort.signal,
      });
      unlock = await this.#lock();
      // The inputs must still be where they were: contiguous in the current list of a live table
      // whose root holds the index (a drop or DROP INDEX meanwhile abandons the merge).
      const current = state.view.runs.get(indexId) ?? [];
      const at = current.indexOf(need(inputs[0]));
      const root = state.root;
      const holds =
        root !== null &&
        (root.keyIndex?.indexId === indexId ||
          root.secondaryIndexes.some((index) => index.indexId === indexId));
      if (
        this.#tables.get(state.tableId) !== state ||
        this.#catalog.table(state.tableId)?.indexes.some((index) => index.id === indexId) !==
          true ||
        !holds ||
        at < 0 ||
        inputs.some((run, k) => current[at + k] !== run)
      ) {
        await writer.abort();
        this.maintenance.mergesAbandoned += 1;
        return;
      }
      // Flushes only prepend: inputs that reached the oldest run still do.
      const runs = [...current.slice(0, at), ...output.runs, ...current.slice(at + inputs.length)];
      const withRuns = (index: IndexRoot): IndexRoot =>
        index.indexId === indexId ? { ...index, runs } : index;
      const tableRoot: TableRoot = {
        ...root,
        keyIndex: root.keyIndex === null ? null : withRuns(root.keyIndex),
        secondaryIndexes: root.secondaryIndexes.map(withRuns),
      };
      const retired: ExtentRef[] = inputs.map(runExtent);
      // The cut is chosen after the awaits above: a DROP TABLE committed meanwhile leaves the
      // merged run with no table root to own it ("dropped", #86 review), and the cut's catalog
      // must still find every index it names in this table root ("cut"). Either way the merge
      // abandons before its list is prepared; a declined cut leaves these inputs until their
      // level changes, so the merge loop does not retry the same declined job at once.
      const selected = await this.#nextRootIf(
        writer,
        retired,
        new Map([[state.tableId, this.#madeFrom(state, tableRoot)]]),
        delta,
        null,
        null,
      );
      if (typeof selected === "string") {
        await writer.abort();
        this.maintenance.mergesAbandoned += 1;
        if (selected === "cut") this.#unmergeable.add(need(inputs[0]));
        return;
      }
      let next = selected;
      next = await this.#listed(
        next,
        (sequence) => delta.prepare(sequence, writer, retired),
        delta,
      );
      const rootBytes = encodeManifestRoot(next);
      const rootCharge = parseCharge(rootBytes.length);
      this.#chargeMetadata(rootCharge);
      this.#roots.set(next, { refs: 1, bytes: rootCharge });
      madeRoot = next;
      funding = this.#fundPins("merge", [STATE_PIN]);
      await delta.publish(this.#space, rootBytes, writer, retired);
      switchedRoot = true;
      this.#publicationSwitch?.("switched", "merge");
      this.#root = next;
      this.#pruneCatalogs(next.globalLsn);
      this.#adoptTableRoots(next);
      const viewRuns = new Map(state.view.runs);
      viewRuns.set(indexId, runs);
      this.#setView(state, { ...state.view, runs: viewRuns }, funding.budget);
      // Readers older than this publication may still read the inputs (their pins keep the
      // extents); the inputs' resident parts go once they close.
      this.#holdRelease(
        () => {
          this.#dropRunReaders(inputs);
        },
        () => this.#runReaderBytes(inputs),
        "resident",
      );
      output.release(); // the published root now owns and accounts its boundary keys
      // The merge is complete. Retire its working credit before a future metadata/
      // merge forecast can wait behind a query that needs this very credit.
      this.#credits.releaseMerge(grant);
      mergeCreditReleased = true;
      const counters = this.maintenance;
      counters.merges += 1;
      if (this.#flushesWriting > 0) counters.mergesDuringFlush += 1;
      if (plan.bottom) counters.bottomMerges += 1;
      if (output.runs.length > 1) counters.splitMerges += 1;
      counters.mergeEntriesIn += output.entriesIn;
      counters.mergeEntriesOut += output.entriesOut;
      counters.mergeCancelled += output.cancelled;
      counters.mergeBytes += output.bytesWritten;
      counters.mergeSlices += output.slices;
      counters.mergesByLevel[plan.level] = (counters.mergesByLevel[plan.level] ?? 0) + 1;
      counters.mergeMs += performance.now() - started;
    } catch (error) {
      if (writer.state === "open") await writer.abort().catch(() => undefined);
      throw error;
    } finally {
      try {
        this.#merging = false;
        this.#runningWorkEnded();
        this.#reclaimable();
        funding?.release();
        await delta.settle();
        if (madeRoot !== null) this.#releaseRoot(madeRoot);
        unlock?.();
        output?.release();
        if (!mergeCreditReleased) this.#credits.releaseMerge(grant);
      } finally {
        this.#metadataWriters--;
        this.#reclaimable();
        this.#credits.retireMetadataHeadroom(0);
        this.#nativeProgress();
        // The post-switch section ends with the whole cleanup (tests: nothing in it is refused).
        if (switchedRoot) this.#publicationSwitch?.("settled", "merge");
      }
    }
  }

  // ── Row-group compaction & OPFS tail-extent relocation (compact.ts) ───────────────────────

  async #waitBackgroundForCompact(work: Promise<void>, signal?: AbortSignal): Promise<void> {
    signal?.throwIfAborted();
    if (this.#credits.governor.watchOutsideBlock === undefined) {
      if (signal !== undefined) await waitCommandMaintenance(work, signal);
      else await work;
      return;
    }
    const stopWatch: { fn: (() => void) | null } = { fn: null };
    const blocked = new Promise<never>((_, reject) => {
      stopWatch.fn =
        this.#credits.governor.watchOutsideBlock?.(this.#credits.holderChain, (error) => {
          reject(error);
        }) ?? null;
    });
    blocked.catch(() => undefined);
    try {
      const raced = Promise.race([work, blocked]);
      if (signal !== undefined) await waitCommandMaintenance(raced, signal);
      else await raced;
    } finally {
      stopWatch.fn?.();
    }
  }

  /**
   * Explicitly compacts the database (or a single table): flushes pending writes/deletes, drops
   * 100%-dead row groups, rewrites sparse/fragmented groups into dense groups with fresh
   * monotonic `rowId`s, refreshes table planning statistics, merges index runs, and relocates
   * high-offset tail extents into lower free space so OPFS/disk data files physically shrink.
   */
  async compact(options: CompactOptions = {}): Promise<CompactReport> {
    try {
      return await this.#compact(options);
    } catch (error) {
      throw this.#reasonFor(error);
    }
  }

  async #compact(options: CompactOptions): Promise<CompactReport> {
    this.#check();
    const signal = options.signal;
    signal?.throwIfAborted();
    const bytesBefore = this.#space.stats.dataBytes;
    const touchedTables = new Set<number>();
    let groupsDropped = 0;
    let groupsRewritten = 0;
    let groupsCreated = 0;
    let groupsRelocated = 0;
    let indexRunsMerged = 0;
    let statisticsRefreshed = 0;

    await this.#takeSlot("maintenance", signal);
    let holdingSlot = true;
    this.#compacting = true;
    try {
      this.#check();
      signal?.throwIfAborted();

      // Drain in-flight background maintenance before taking exclusive control.
      // `#compacting = true` prevents Phase 0 flushes from scheduling new background merges
      // that would contend for the single merge credit.
      // Respect caller cancellation and fail fast with transient `MemoryAdmissionError` if
      // background flushes/merges are parked waiting on memory held by parked cursors.
      await this.#waitBackgroundForCompact(this.#flushes, signal);
      await this.#waitBackgroundForCompact(this.#merges, signal);
      if (this.#compactionRunning !== null)
        await this.#waitBackgroundForCompact(this.#compactionRunning, signal);
      this.#check();
      signal?.throwIfAborted();

      await this.#appender.flushEncoded();
      this.#finalizeDurableTruncates();

      // Resolve target table(s) against the current committed catalog.
      const targets: number[] = [];
      if (options.tableName !== undefined) {
        const def = this.#catalog.tableByName(options.tableName);
        if (def === undefined)
          throw new CatalogChangeError(`Table "${options.tableName}" does not exist`, "42P01");
        targets.push(def.id);
      } else {
        for (const def of this.#catalog.tables) targets.push(def.id);
      }

      // Phase 0: Flush dirty tables (pending-index tables first) and sync catalog changes so
      // dropped tables/indexes and dead groups retire their extents cleanly.
      const building = new Set(
        [...this.#pendingIndexes.values()].map((pending) => pending.tableId),
      );
      const flushOrder = [...this.#tables.values()]
        .filter((state) => options.tableName === undefined || targets.includes(state.tableId))
        .sort((a, b) => Number(building.has(b.tableId)) - Number(building.has(a.tableId)));
      for (const state of flushOrder) {
        this.#check();
        signal?.throwIfAborted();
        if (this.#catalog.table(state.tableId) === undefined || state.pendingTruncate !== null)
          continue;
        if (quietTable(state)) continue;
        const dropped = new Map<number, number>();
        await this.#flushForCompaction(
          state,
          (earlier) => this.#waitBackgroundForCompact(earlier, signal),
          signal,
          true,
          dropped,
        );
        for (const [tableId, groups] of dropped) {
          groupsDropped += groups;
          touchedTables.add(tableId);
          statisticsRefreshed += 1;
        }
      }
      this.#check();

      // Publish catalog/staging updates if the root lags behind committed DDL (e.g. DROP TABLE).
      if (this.#root.catalogVersion !== this.#catalog.version || this.#hasUnclaimedStaging()) {
        await this.#metadataAsync(
          () => this.#publishUnchanged("compact sync", () => !this.#closed),
          signal,
          true,
        );
      }

      // Release waiting extents from Phase 0 / prior drops into FreeSpaceMap before compacting.
      await this.#reclaimWaitingOnce(signal);

      const maxGroupBytes = this.#effectiveMaxGroupBytes();
      const maxPassBytes = this.#effectiveMaxPassBytes(true);

      // Phase 0b: Pre-collapse multi-run indexes & reclaim before rewriting row groups so old
      // interleaved level-0 index runs do not fragment the lower free holes freed in Phase 1.
      let preMerged = false;
      for (const tableId of targets) {
        this.#check();
        signal?.throwIfAborted();
        const state = this.#tables.get(tableId);
        const def = this.#catalog.table(tableId);
        if (state === undefined || def === undefined || state.root === null) continue;
        for (const index of def.indexes) {
          const maxPrePasses = Math.max(8, (state.view.runs.get(index.id)?.length ?? 0) + 2);
          for (let pass = 0; pass < maxPrePasses; pass++) {
            this.#check();
            signal?.throwIfAborted();
            const runs = state.view.runs.get(index.id) ?? [];
            // The pieces of one split output are one sorted run: merging them again changes nothing.
            if (sortedRuns(runs, 0, runs.length) <= 1) break;
            const from = compactFrom(runs, COMPACT_MERGE_PIECES);
            const merged = await this.#metadataAsync(
              () => this.#compactMergeIndexRuns(state, index.id, from, runs.length, true, signal),
              signal,
              true,
            );
            if (!merged) break;
            touchedTables.add(tableId);
            indexRunsMerged += 1;
            preMerged = true;
            if (this.#space.stats.waitingBytes >= maxGroupBytes) {
              await this.#reclaimWaitingOnce(signal);
            }
          }
        }
      }
      if (preMerged) await this.#reclaimWaitingOnce(signal);

      // Phase 1: Drop dead groups & rewrite sparse/fragmented groups in byte-bounded passes,
      // reclaiming between passes so subsequent passes reuse freed space instead of growing peak size.
      // Termination is guaranteed without leaving uncoalesced remainders for a second call:
      // - Stage 1a strictly decreases dead + tombstone groups (new groups have 0 tombstones).
      // - Stage 1b (`requireGroupReduction`) strictly decreases `groups.count`, and any
      //   non-reducing selection is excluded (`no-reduction`) and cached as a directory no-op.
      const settledPhase1 = new Set<number>();
      for (const tableId of targets) {
        this.#check();
        signal?.throwIfAborted();
        const state = this.#tables.get(tableId);
        const def = this.#catalog.table(tableId);
        if (
          state === undefined ||
          def === undefined ||
          state.root === null ||
          state.pendingTruncate !== null ||
          state.stagings.size > 0 ||
          !quietTable(state)
        )
          continue;
        const hasFts = this.#catalog.fts.some((f) => f.tableId === tableId);
        if (!hasFts && this.#fullCompactionNoOpGroups.has(state.view.groups)) {
          settledPhase1.add(tableId);
          continue;
        }
        const excluded = new Set<number>();
        let tableStatsRefreshed = false;
        let settledCleanly = false;
        for (;;) {
          this.#check();
          signal?.throwIfAborted();
          let plan: GroupCompactionPlan | null;
          if (hasFts) {
            plan = this.#deadOnlyPlan(state.view.groups);
          } else {
            const groupBytes = await this.#metadataAsync(
              () => this.#measureGroupBytes(state.view.groups, signal),
              signal,
              true,
            );
            plan = planGroupCompaction(
              state.view.groups,
              this.#compactionPolicy,
              true,
              this.#memtableRows,
              excluded.size > 0 ? excluded : undefined,
              { groupBytes, maxGroupBytes, maxPassBytes },
            );
          }
          if (plan === null) {
            settledCleanly = true;
            break;
          }
          const pass = await this.#metadataAsync(
            () => this.#compactTablePass(state, def, plan, signal),
            signal,
            true,
          );
          if (pass.kind === "stale") break;
          if (pass.kind === "no-reduction") {
            for (const id of pass.groupIds) excluded.add(id);
            continue;
          }
          touchedTables.add(tableId);
          groupsDropped += pass.dropped;
          groupsRewritten += pass.rewritten;
          groupsCreated += pass.created;
          tableStatsRefreshed = true;
          if (this.#space.stats.waitingBytes > 0) {
            await this.#reclaimWaitingOnce(signal);
          }
        }
        if (settledCleanly && !hasFts) {
          this.#fullCompactionNoOpGroups.add(state.view.groups);
          settledPhase1.add(tableId);
        }
        if (tableStatsRefreshed) statisticsRefreshed += 1;
      }

      // Phase 2: Collapse multi-run indexes (and single-run indexes on empty tables) to bottom runs.
      for (const tableId of targets) {
        this.#check();
        signal?.throwIfAborted();
        const state = this.#tables.get(tableId);
        const def = this.#catalog.table(tableId);
        if (state === undefined || def === undefined || state.root === null) continue;
        for (const index of def.indexes) {
          const maxMergePasses = Math.max(8, (state.view.runs.get(index.id)?.length ?? 0) + 2);
          for (let pass = 0; pass < maxMergePasses; pass++) {
            this.#check();
            signal?.throwIfAborted();
            const runs = state.view.runs.get(index.id) ?? [];
            const emptyTableHasRun =
              state.view.groups.liveRowCount === 0 && runs.some((run) => run.entryCount > 0);
            if (sortedRuns(runs, 0, runs.length) <= 1 && !emptyTableHasRun) break;
            const from = compactFrom(runs, COMPACT_MERGE_PIECES);
            const merged = await this.#metadataAsync(
              () => this.#compactMergeIndexRuns(state, index.id, from, runs.length, true, signal),
              signal,
              true,
            );
            if (!merged) break;
            touchedTables.add(tableId);
            indexRunsMerged += 1;
            if (this.#space.stats.waitingBytes >= maxGroupBytes) {
              await this.#reclaimWaitingOnce(signal);
            }
          }
        }
      }

      // Release Phase 1 & Phase 2 retired extents into FreeSpaceMap before tail relocation.
      await this.#reclaimWaitingOnce(signal);

      // Phase 3: OPFS tail-extent relocation into strictly lower free holes so data file truncates
      // monotonically and converges idempotently without ping-ponging.
      // Memoize settled `(root, freeBytes, tableName)` so repeated idle calls do 0 I/O instead of
      // retrying copy-then-abort relocations against unchanged holes.
      const tailMemo = this.#tailRelocateNoOp;
      const skipTailRelocate =
        tailMemo !== null &&
        tailMemo.root === this.#root &&
        tailMemo.freeBytes === this.#space.stats.freeBytes &&
        tailMemo.tableName === options.tableName &&
        this.#space.stats.waitingBytes === 0;
      if (!skipTailRelocate) {
        let stalledRounds = 0;
        for (let round = 0; round < 8; round++) {
          this.#check();
          signal?.throwIfAborted();
          const beforeStats = this.#space.stats;
          if (beforeStats.freeBytes < 16 * 1024) break;
          const liveBytes = Math.max(
            0,
            beforeStats.dataBytes -
              beforeStats.freeBytes -
              beforeStats.waitingBytes -
              beforeStats.releasingBytes -
              beforeStats.writerBytes,
          );
          const worthRelocating =
            beforeStats.freeBytes >=
              Math.max(64 * 1024, Math.floor(beforeStats.dataBytes * 0.05)) ||
            (beforeStats.freeBytes >= 16 * 1024 && liveBytes < beforeStats.dataBytes * 0.5);
          if (!worthRelocating) break;
          const cutoff = Math.max(liveBytes, beforeStats.dataBytes - beforeStats.freeBytes);
          const holes = this.#space.freeSpaceBelow?.(beforeStats.dataBytes) ?? {
            total: beforeStats.freeBytes,
            largest: beforeStats.freeBytes,
          };
          if (holes.total < 16 * 1024 || holes.largest < 4096) break;
          const moved = await this.#relocateTailPass(
            targets,
            cutoff,
            beforeStats.dataBytes,
            options.tableName === undefined,
            signal,
          );
          if (moved.groups === 0 && moved.runs === 0 && !moved.metadata) break;
          groupsRelocated += moved.groups;
          indexRunsMerged += moved.runs;
          for (const id of moved.tables) touchedTables.add(id);
          await this.#reclaimWaitingOnce(signal);
          if (beforeStats.dataBytes - this.#space.stats.dataBytes >= 16 * 1024) {
            stalledRounds = 0;
          } else if (moved.metadata && stalledRounds === 0) {
            // One round of packing tiny mid-file metadata blobs into the low zone may coalesce
            // surrounding free holes so the next round can move tail groups and truncate EOF.
            stalledRounds = 1;
          } else {
            break;
          }
        }
        // Tail relocation preserves group counts, tombstones, and decoded byte sizes verbatim, so
        // re-mark Phase-1-settled tables' new GroupDirectory instances to keep Call 2 truly O(1).
        for (const tableId of settledPhase1) {
          const state = this.#tables.get(tableId);
          if (state !== undefined && quietTable(state)) {
            this.#fullCompactionNoOpGroups.add(state.view.groups);
          }
        }
        this.#tailRelocateNoOp = {
          root: this.#root,
          freeBytes: this.#space.stats.freeBytes,
          tableName: options.tableName,
        };
      }

      const shouldRecycleWal =
        options.tableName === undefined &&
        this.#appender.end > 0 &&
        this.#pendingIndexes.size === 0 &&
        !this.#closed &&
        !this.#halted &&
        signal?.aborted !== true;
      const report = {
        tablesCompacted: touchedTables.size,
        groupsDropped,
        groupsRewritten,
        groupsCreated,
        groupsRelocated,
        indexRunsMerged,
        statisticsRefreshed,
        bytesBefore,
        bytesAfter: this.#space.stats.dataBytes,
      };
      if (!shouldRecycleWal) return report;
      // Release the maintenance slot so `#recycleLog()` can acquire it cleanly, truncate the
      // already-checkpointed WAL back to header-only (`1024 B`), and refresh the tail-relocate
      // no-op memo against the recycled root only if no concurrent writes intervened.
      // Tracked through `this.#recycling` so `close()` awaits it and `#maybeRecycle()` cannot
      // overlap. Uses `statementWaits = true` so exhausted parked-cursor memory refuses promptly.
      const preRecycleRoot = this.#root;
      const preRecycleLastLsn = this.#appender.lastLsn;
      holdingSlot = false;
      this.#compacting = false;
      this.#maintenanceHolds = false;
      this.#reclaimable();
      this.#endTurn();
      let recycleCompleted = false;
      if (this.#recycling === null && !this.#recovering && !this.#compactionStopped()) {
        const run = this.#metadataAsync(() => this.#recycleLog(), signal, true);
        const tracked = run
          .catch(() => undefined)
          .finally(() => {
            if (this.#recycling === tracked) this.#recycling = null;
            this.#reclaimable();
            this.#credits.notifyReclaimable();
            this.#armIdlePublish();
          });
        this.#recycling = tracked;
        try {
          await run;
          recycleCompleted = true;
        } catch (error) {
          if (error instanceof MemoryAdmissionError) return report;
          throw error;
        }
      }
      if (
        recycleCompleted &&
        this.#appender.lastLsn === preRecycleLastLsn &&
        this.#root.sequence === preRecycleRoot.sequence + 1 &&
        this.#root.catalogVersion === preRecycleRoot.catalogVersion
      ) {
        this.#tailRelocateNoOp = {
          root: this.#root,
          freeBytes: this.#space.stats.freeBytes,
          tableName: options.tableName,
        };
      }
      return {
        ...report,
        bytesAfter: this.#space.stats.dataBytes,
      };
    } finally {
      if (holdingSlot) {
        this.#compacting = false;
        this.#maintenanceHolds = false;
        this.#reclaimable();
        this.#endTurn();
      }
      // A compaction refused or cancelled after it froze a memtable leaves its flush to the loop.
      if (this.#hasFrozen()) this.#scheduleFlush();
      this.#scheduleMerge();
      this.#scheduleGroupCompaction();
    }
  }

  /** Effective byte cap per compacted output group, bounded by governorCap / 16 so scans fit on tight caps. */
  #effectiveMaxGroupBytes(): number {
    return Math.min(
      this.#compactionPolicy.maxGroupBytes,
      Math.max(1024 * 1024, Math.floor(this.#governorCap / 16)),
    );
  }

  /** Effective live-byte budget per compaction publication pass. */
  #effectiveMaxPassBytes(full: boolean): number {
    const groupCap = this.#effectiveMaxGroupBytes();
    return full ? Math.min(this.#compactionPolicy.maxFullBytesPerPass, groupCap) : groupCap;
  }

  /** Measures durable stored bytes for each group in `groups` (identical across sessions and reopen). */
  async #measureGroupBytes(
    groups: GroupDirectory,
    signal?: AbortSignal,
  ): Promise<Map<number, number>> {
    const out = new Map<number, number>();
    for (let at = 0; at < groups.count; at++) {
      this.#check();
      signal?.throwIfAborted();
      if (taskClock.due()) {
        await yieldTask();
        this.#check();
        signal?.throwIfAborted();
      }
      const group = groups.get(at);
      const held = await this.#metadata.groupRoot(group.root, this.#metadataBudget);
      try {
        const stored = groupStoredBytes(group, held.value);
        const decoded = held.value.decodedBytes ?? 0;
        out.set(at, Math.max(stored, decoded));
      } finally {
        held.release();
      }
    }
    return out;
  }

  /**
   * Publishes one reclaim root (if space has waitingBytes) and settles background reclaim. The
   * caller of `compact()` awaits it, so memory a reader waiting for its caller keeps refuses it.
   */
  async #reclaimWaitingOnce(signal?: AbortSignal): Promise<void> {
    if (this.#space.stats.waitingBytes > 0 && !this.#closed && !this.#halted) {
      await this.#metadataAsync(
        () =>
          this.#publishUnchanged(
            "compact reclaim",
            () => !this.#closed && this.#space.stats.waitingBytes > 0,
          ),
        signal,
        true,
      );
    }
    if (this.#space.settled !== undefined && !this.#closed && !this.#halted) {
      await this.#space.settled();
    }
  }

  #deadOnlyPlan(groups: GroupDirectory): GroupCompactionPlan | null {
    const indices: number[] = [];
    for (let at = 0; at < groups.count && indices.length < MAX_DEAD_DROPS_PER_PASS; at++) {
      if (groups.liveRows(at) === 0) indices.push(at);
    }
    return indices.length > 0 ? { indices, liveRows: 0 } : null;
  }

  /** Schedules one cooperative background compaction pass when auto compaction finds debt. */
  #scheduleGroupCompaction(): void {
    if (
      this.#compactionPolicy.mode !== "auto" ||
      this.#compacting ||
      this.#closed ||
      this.#recovering ||
      this.#halted ||
      this.#compactionRunning !== null ||
      this.#compactionConsecutiveFailures >= 5
    )
      return;
    if (this.#nextBackgroundCompaction() === null) return;
    let run: Promise<void> | null = null;
    run = (async () => {
      let failed = false;
      let progressed = false;
      try {
        progressed = await this.#runBackgroundCompaction();
      } catch (error) {
        if (this.#closed || error instanceof MergeAbortedError) return;
        if (error instanceof RetrySpinError || error instanceof ExtentSinkError) {
          this.#fail(error);
          return;
        }
        if (this.#space.failed !== null || this.#hasFailed()) {
          this.#fail(error);
          return;
        }
        this.maintenance.compactionFailures += 1;
        this.maintenance.lastCompactionFailure =
          error instanceof Error ? error.message : String(error);
        this.#compactionConsecutiveFailures += 1;
        failed = true;
      } finally {
        if (this.#compactionRunning === run) this.#compactionRunning = null;
        this.#reclaimable();
        this.#credits.notifyReclaimable();
      }
      // Continue immediately only when this pass actually made progress; back off exponentially
      // after failures; stop cleanly when no progress was made so we never spin a 0 ms timer
      // (a subsequent flush/write/turn will re-schedule compaction).
      if (
        (progressed || failed) &&
        !this.#closed &&
        !this.#halted &&
        !this.#compacting &&
        !this.#slotBusy &&
        this.#compactionPolicy.mode === "auto" &&
        this.#queue.length === 0 &&
        this.#compactionConsecutiveFailures < 5 &&
        this.#nextBackgroundCompaction() !== null &&
        this.#compactionTimer === null
      ) {
        const delayMs = failed
          ? Math.min(60_000, 250 * 2 ** (this.#compactionConsecutiveFailures - 1))
          : 0;
        this.#compactionTimer = setTimeout(() => {
          this.#compactionTimer = null;
          this.#scheduleGroupCompaction();
        }, delayMs);
        (this.#compactionTimer as { unref?: () => void }).unref?.();
      }
    })();
    this.#compactionRunning = run;
  }

  #nextBackgroundCompaction(): {
    readonly state: TableState;
    readonly def: TableDef;
    readonly plan: GroupCompactionPlan;
  } | null {
    for (const state of this.#tables.values()) {
      const def = this.#catalog.table(state.tableId);
      if (
        def === undefined ||
        state.root === null ||
        state.pendingTruncate !== null ||
        state.stagings.size > 0
      )
        continue;
      const hasFts = this.#catalog.fts.some((f) => f.tableId === state.tableId);
      const noOpCache = hasFts ? this.#compactionNoOpFtsGroups : this.#compactionNoOpGroups;
      if (noOpCache.has(state.view.groups)) continue;
      const excluded = new Set<number>(state.view.groupDeletes.byGroup.keys());
      for (const gid of state.view.groupSources.keys()) excluded.add(gid);
      const plan = hasFts
        ? this.#deadOnlyPlan(state.view.groups)
        : planGroupCompaction(
            state.view.groups,
            this.#compactionPolicy,
            false,
            this.#memtableRows,
            excluded.size > 0 ? excluded : undefined,
          );
      if (plan !== null) return { state, def, plan };
      if (excluded.size === 0) noOpCache.add(state.view.groups);
    }
    return null;
  }

  /** Whether background compaction should stop (a method call so TS never narrows across awaits). */
  #compactionStopped(): boolean {
    return this.#closed || this.#halted;
  }

  async #runBackgroundCompaction(): Promise<boolean> {
    if (this.#compactionStopped() || this.#recovering) return false;
    // Never preempt an active or queued writer; wait for a quiet slot.
    if (this.#slotBusy || this.#queue.length > 0) return false;
    const initial = this.#nextBackgroundCompaction();
    if (initial === null) return false;

    await this.#takeSlot("maintenance");
    try {
      if (this.#compactionStopped()) return false;
      await this.#flushes;
      if (this.#compactionStopped()) return false;
      await this.#appender.flushEncoded();
      this.#finalizeDurableTruncates();

      const candidate = this.#nextBackgroundCompaction();
      if (candidate === null) return false;
      const { state, def } = candidate;
      // Flush any live/frozen memtable or pending deletes on this table so GroupDirectory
      // rowId ordering and WAL replay checkpoints remain strictly monotonic.
      if (!quietTable(state)) await this.#flushForCompaction(state, (earlier) => earlier);
      if (
        this.#compactionStopped() ||
        this.#tables.get(state.tableId) !== state ||
        !quietTable(state)
      )
        return false;
      const freshDef = this.#catalog.table(state.tableId);
      if (freshDef?.schemaVersion !== def.schemaVersion) return false;
      const hasFts = this.#catalog.fts.some((f) => f.tableId === state.tableId);
      const noOpCache = hasFts ? this.#compactionNoOpFtsGroups : this.#compactionNoOpGroups;
      let freshPlan: GroupCompactionPlan | null;
      if (hasFts) {
        freshPlan = this.#deadOnlyPlan(state.view.groups);
      } else {
        const groupBytes = await this.#metadataAsync(() =>
          this.#measureGroupBytes(state.view.groups),
        );
        freshPlan = planGroupCompaction(
          state.view.groups,
          this.#compactionPolicy,
          false,
          this.#memtableRows,
          undefined,
          {
            groupBytes,
            maxGroupBytes: this.#effectiveMaxGroupBytes(),
            maxPassBytes: this.#effectiveMaxPassBytes(false),
          },
        );
      }
      if (freshPlan === null) {
        noOpCache.add(state.view.groups);
        return false;
      }
      const pass = await this.#metadataAsync(() =>
        this.#compactTablePass(state, freshDef, freshPlan),
      );
      if (pass.kind !== "published") {
        if (pass.kind === "no-reduction") noOpCache.add(state.view.groups);
        return false;
      }
      this.#compactionConsecutiveFailures = 0;
      this.#scheduleMerge();
      this.#armIdlePublish();
      return true;
    } finally {
      this.#maintenanceHolds = false;
      this.#reclaimable();
      this.#endTurn();
    }
  }

  /**
   * Shared maintenance publication lifecycle for compaction, compact-merges, and tail relocation:
   * opens an `ExtentWriter` and `DeltaPublication`, coordinates publication lock + root listing +
   * metadata/pin funding + switch notifications, aborts on error, and settles cleanup deterministically.
   */
  async #publishMaintenance<T>(input: {
    readonly label: string;
    readonly budget?: ByteBudget;
    readonly run: (ctx: {
      readonly writer: ExtentWriter;
      readonly delta: DeltaPublication;
      readonly retired: ExtentRef[];
      readonly lock: () => Promise<void>;
      readonly commit: (options: {
        readonly selected: ManifestRoot;
        readonly positiveMetadataGrowth?: number;
        readonly install: (root: ManifestRoot, funding: PinFunding) => void;
      }) => Promise<void>;
    }) => Promise<T>;
    readonly cleanup?: () => void;
  }): Promise<T> {
    this.#publicationSwitch?.("started", "compact");
    const pub: {
      funding: PinFunding | null;
      switchedRoot: boolean;
      madeRoot: ManifestRoot | null;
      unlock: (() => void) | null;
    } = {
      funding: null,
      switchedRoot: false,
      madeRoot: null,
      unlock: null,
    };
    const writer = this.#space.beginWrite(input.label, {
      ownershipBudget: this.#metadataBudget,
      ...(input.budget === undefined ? {} : { budget: input.budget }),
    });
    this.#metadataWriters++;
    const retired: ExtentRef[] = [];
    const delta = new DeltaPublication(
      "compact",
      this.#extentDeltas,
      this.#lists,
      this.#nextAttempt,
      this.#afterDeltaPrepared,
      this.#sinkFailed,
      this.#pinBudget,
    );
    try {
      return await input.run({
        writer,
        delta,
        retired,
        lock: async () => {
          pub.unlock = await this.#lock();
        },
        commit: async ({ selected, positiveMetadataGrowth = 0, install }) => {
          const root = await this.#listed(
            selected,
            (sequence) => delta.prepare(sequence, writer, retired),
            delta,
          );
          const rootBytes = encodeManifestRoot(root);
          const rootCharge = parseCharge(rootBytes.length);
          const funding = this.#fundPins("compact", [STATE_PIN]);
          pub.funding = funding;
          if (positiveMetadataGrowth > 0) this.#chargeMetadata(positiveMetadataGrowth);
          try {
            this.#chargeMetadata(rootCharge);
          } catch (error) {
            if (positiveMetadataGrowth > 0) this.#chargeMetadata(-positiveMetadataGrowth);
            throw error;
          }
          this.#roots.set(root, { refs: 1, bytes: rootCharge });
          pub.madeRoot = root;
          try {
            await delta.publish(this.#space, rootBytes, writer, retired);
            pub.switchedRoot = true;
            this.#publicationSwitch?.("switched", "compact");
          } catch (error) {
            if (positiveMetadataGrowth > 0) this.#chargeMetadata(-positiveMetadataGrowth);
            throw error;
          }
          this.#root = root;
          this.#pruneCatalogs(root.globalLsn);
          this.#adoptTableRoots(root);
          install(root, funding);
        },
      });
    } catch (error) {
      if (writer.state === "open") await writer.abort().catch(() => undefined);
      throw error;
    } finally {
      try {
        pub.funding?.release();
        await delta.settle();
        if (pub.madeRoot !== null) this.#releaseRoot(pub.madeRoot);
        pub.unlock?.();
        input.cleanup?.();
      } finally {
        this.#metadataWriters--;
        this.#reclaimable();
        this.#credits.retireMetadataHeadroom(0);
        if (pub.switchedRoot) this.#publicationSwitch?.("settled", "compact");
      }
    }
  }

  async #compactTablePass(
    state: TableState,
    def: TableDef,
    plan: GroupCompactionPlan,
    signal?: AbortSignal,
  ): Promise<
    | {
        readonly kind: "published";
        readonly dropped: number;
        readonly rewritten: number;
        readonly created: number;
      }
    | { readonly kind: "no-reduction"; readonly groupIds: readonly number[] }
    | { readonly kind: "stale" }
  > {
    if (
      this.#tables.get(state.tableId) !== state ||
      state.root === null ||
      state.pendingTruncate !== null ||
      !quietTable(state) ||
      plan.indices.length === 0
    )
      return { kind: "stale" };

    const before = state.view.groups;
    before.retain();
    const outputs: RunSummary[] = [];
    const createdRef: { dir: GroupDirectory | null } = { dir: null };
    try {
      return await this.#publishMaintenance({
        label: `compact t${String(state.tableId)}`,
        run: async ({ writer, delta, retired, lock, commit }) => {
          const selectedGroups: GroupRef[] = [];
          let droppedCount = 0;
          let rewrittenCount = 0;
          let selectedTombstones = 0;
          for (const at of plan.indices) {
            const group = before.get(at);
            selectedGroups.push(group);
            if (group.liveRowCount === 0) droppedCount += 1;
            else rewrittenCount += 1;
            selectedTombstones += Math.max(0, group.rowCount - group.liveRowCount);
            await this.#collectGroupExtents(group, retired);
          }

          const requireGroupReduction = droppedCount === 0 && selectedTombstones === 0;
          let newGroups: readonly GroupRef[] = [];
          let newRoots: ReadonlyMap<number, GroupRoot> = new Map();
          let runsByIndex: ReadonlyMap<number, readonly RunRef[]> = new Map();
          let nextGroupId = state.nextGroupId;
          let nextRowId = Math.max(state.nextRowId, need(state.root).nextRowId);

          if (plan.liveRows > 0) {
            const batch = await compactGroupBatch({
              space: this.#space,
              metadata: this.#metadata,
              writer,
              budget: this.#metadataBudget,
              def,
              selectedGroups,
              startGroupId: nextGroupId,
              startRowId: nextRowId,
              estimatedTotalLiveRows: plan.liveRows,
              targetGroupRows: this.#compactionPolicy.targetGroupRows,
              maxGroupBytes: this.#effectiveMaxGroupBytes(),
              requireGroupReduction,
              gzip: this.#compactionPolicy.gzip,
              encodeDelta: (keyDelta, chk, ws, w, out) =>
                encodeDelta(keyDelta, Infinity, null, chk, ws, w, out),
              outputs,
              check: () => this.#check(),
              ...(signal === undefined ? {} : { signal }),
            });
            if (
              batch.abortedNoReduction ||
              (requireGroupReduction && batch.newGroups.length >= selectedGroups.length)
            ) {
              await writer.abort();
              return { kind: "no-reduction", groupIds: selectedGroups.map((g) => g.groupId) };
            }
            newGroups = batch.newGroups;
            newRoots = batch.newRoots;
            runsByIndex = batch.runsByIndex;
            nextGroupId = batch.nextGroupId;
            nextRowId = batch.nextRowId;
          }

          const changes = new Map<number, GroupRef | null>();
          for (const at of plan.indices) changes.set(at, null);
          const firstChanged = Math.min(need(plan.indices[0]), before.count);
          const groups = before.with(changes, newGroups, this.#metadataBudget);
          createdRef.dir = groups;
          const liveRowCount = groups.liveRowCount;
          const { directory, pages } = await this.#writeDirectory(
            writer,
            state,
            groups,
            firstChanged,
            retired,
          );

          let totals: Map<number, Totals>;
          let statistics: BlobRef | null = need(state.root).statistics;
          let statisticsCharge = 0;
          if (groups.count === 0) {
            totals = new Map();
            if (statistics !== null) retireOnce(retired, [statistics.extent]);
            statistics = null;
          } else {
            totals = await this.#recomputeTableTotals(groups, newRoots);
            const statBytes = encodeTableStatistics(tableStatistics(groups.count, totals));
            statisticsCharge = parseCharge(statBytes.length);
            const old = statistics;
            statistics = need((await writer.write([statBytes])).blobs[0]);
            if (old !== null) retireOnce(retired, [old.extent]);
          }

          await lock();
          const currentDef = this.#catalog.table(state.tableId);
          if (
            this.#tables.get(state.tableId) !== state ||
            state.root === null ||
            currentDef?.schemaVersion !== def.schemaVersion ||
            currentDef.indexes.length !== def.indexes.length ||
            currentDef.indexes.some((idx, k) => idx.id !== def.indexes[k]?.id) ||
            state.view.groups !== before ||
            !quietTable(state)
          ) {
            await writer.abort();
            return { kind: "stale" };
          }

          const runs = new Map<number, readonly RunRef[]>();
          for (const index of def.indexes) {
            const fresh = runsByIndex.get(index.id) ?? [];
            const existing = state.view.runs.get(index.id) ?? [];
            runs.set(index.id, fresh.length > 0 ? [...newestFirst(fresh), ...existing] : existing);
          }

          const tableRoot: TableRoot = {
            tableId: state.tableId,
            schemaVersion: def.schemaVersion,
            nextRowId,
            flushedThroughLsn: state.flushedThroughLsn,
            truncatedThroughLsn: state.truncatedLsn ?? 0,
            liveRowCount,
            groups: directory,
            groupCount: groups.count,
            staged: state.root.staged,
            keyIndex: indexRoot(def, def.primaryKey, runs),
            secondaryIndexes: def.indexes
              .filter((index) => index.id !== def.primaryKey)
              .map((index) => indexRoot(def, index.id, runs))
              .filter((index): index is IndexRoot => index !== null),
            statistics,
          };

          const selected = await this.#nextRootIf(
            writer,
            retired,
            new Map([[state.tableId, this.#madeFrom(state, tableRoot)]]),
            delta,
            null,
            null,
          );
          if (typeof selected === "string") {
            await writer.abort();
            return { kind: "stale" };
          }
          const metadataBytes = pageIndexBytes(pages.length) + statisticsCharge;
          const growth = metadataBytes - state.metadataBytes;
          await commit({
            selected,
            positiveMetadataGrowth: Math.max(0, growth),
            install: (_root, funding) => {
              if (growth < 0) this.#chargeMetadata(growth);
              state.metadataBytes = metadataBytes;
              state.pages = pages;
              state.nextGroupId = nextGroupId;
              state.nextRowId = nextRowId;
              // The next insert appends to it, after the ids the rewritten rows took.
              for (const memtable of state.view.memtables) memtable.skipRowIds(nextRowId);
              residentChanged();
              this.#summaries.set(state.tableId, totals);
              this.#setView(state, { ...state.view, groups, runs }, funding.budget);
              this.maintenance.compactions += 1;
              this.maintenance.groupsDropped += droppedCount;
              this.maintenance.groupsCompacted += rewrittenCount;
              this.maintenance.groupsCreatedByCompaction += newGroups.length;
              this.maintenance.compactionBytes += writer.bytes;
            },
          });

          return {
            kind: "published",
            dropped: droppedCount,
            rewritten: rewrittenCount,
            created: newGroups.length,
          };
        },
        cleanup: () => {
          for (const output of outputs) output.release();
          createdRef.dir?.releaseCreation();
          createdRef.dir = null;
        },
      });
    } finally {
      for (const output of outputs) output.release();
      createdRef.dir?.releaseCreation();
      before.release();
    }
  }

  /** Merges `runs[from, to)` of `indexId` (used by explicit `compact()` and tail relocation). */
  async #compactMergeIndexRuns(
    state: TableState,
    indexId: number,
    from: number,
    to: number,
    bottom: boolean,
    signal?: AbortSignal,
    mustLandBelow?: number,
  ): Promise<boolean> {
    const current = state.view.runs.get(indexId) ?? [];
    if (from < 0 || to > current.length || from >= to) return false;
    if (unpublishedBuild(state.view, indexId) !== null) return false;
    const inputs = current.slice(from, to);
    // Ensure no background merge still holds the single merge credit before acquiring it.
    await this.#merges;
    await this.#prepareMinimum(undefined, signal, false, undefined, true);
    const readers = await this.#mergeReaders(inputs);
    const grant = await this.#credits.acquireMerge(
      `compact-merge t${String(state.tableId)} i${String(indexId)}`,
      this.#mergeBytes(inputs, readers),
      signal,
      true,
    );
    let output: Awaited<ReturnType<typeof mergeRuns>> | null = null;
    let mergeCreditReleased = false;
    const releaseMergeResources = () => {
      output?.release();
      output = null;
      if (!mergeCreditReleased) {
        mergeCreditReleased = true;
        this.#credits.releaseMerge(grant);
      }
    };
    const mergeSignal =
      signal === undefined
        ? this.#commitAbort.signal
        : sharedSignal([this.#commitAbort.signal, signal]);
    try {
      return await this.#publishMaintenance({
        label: `compact-merge t${String(state.tableId)} i${String(indexId)}`,
        budget: grant,
        run: async ({ writer, delta, retired, lock, commit }) => {
          let maxInputLevel = 0;
          for (const r of inputs) if (r.level > maxInputLevel) maxInputLevel = r.level;
          const targetLevel =
            from === 0 && to === current.length ? 1 : Math.min(255, maxInputLevel + 1);
          output = await this.#mergeInputs(inputs, readers, {
            space: this.#space,
            writer,
            grant,
            outputBudget: this.#metadataBudget,
            level: targetLevel,
            bottom,
            policy: this.#mergePolicy,
            stopped: () => this.#closed || this.#halted || signal?.aborted === true,
            signal: mergeSignal,
          });
          if (mustLandBelow !== undefined) {
            let newMaxEnd = 0;
            for (const run of output.runs) {
              const ext = runExtent(run);
              const end = ext.offset + ext.length;
              if (end > newMaxEnd) newMaxEnd = end;
            }
            if (newMaxEnd >= mustLandBelow) {
              await writer.abort();
              return false;
            }
          }
          await lock();
          const latest = state.view.runs.get(indexId) ?? [];
          const at = latest.indexOf(need(inputs[0]));
          const root = state.root;
          const holds =
            root !== null &&
            (root.keyIndex?.indexId === indexId ||
              root.secondaryIndexes.some((idx) => idx.indexId === indexId));
          if (
            this.#tables.get(state.tableId) !== state ||
            !holds ||
            at < 0 ||
            inputs.some((run, k) => latest[at + k] !== run)
          ) {
            await writer.abort();
            return false;
          }
          const runs = [
            ...latest.slice(0, at),
            ...output.runs,
            ...latest.slice(at + inputs.length),
          ];
          const withRuns = (idx: IndexRoot): IndexRoot =>
            idx.indexId === indexId ? { ...idx, runs } : idx;
          const tableRoot: TableRoot = {
            ...root,
            keyIndex: root.keyIndex === null ? null : withRuns(root.keyIndex),
            secondaryIndexes: root.secondaryIndexes.map(withRuns),
          };
          for (const run of inputs) retired.push(runExtent(run));
          const selected = await this.#nextRootIf(
            writer,
            retired,
            new Map([[state.tableId, this.#madeFrom(state, tableRoot)]]),
            delta,
            null,
            null,
          );
          if (typeof selected === "string") {
            await writer.abort();
            return false;
          }
          const mergedOutput = output;
          await commit({
            selected,
            install: (_next, funding) => {
              const viewRuns = new Map(state.view.runs);
              viewRuns.set(indexId, runs);
              this.#setView(state, { ...state.view, runs: viewRuns }, funding.budget);
              this.#holdRelease(
                () => {
                  this.#dropRunReaders(inputs);
                },
                () => this.#runReaderBytes(inputs),
                "resident",
              );
              releaseMergeResources();
              this.maintenance.merges += 1;
              if (bottom) this.maintenance.bottomMerges += 1;
              this.maintenance.mergeBytes += mergedOutput.bytesWritten;
            },
          });
          return true;
        },
        cleanup: releaseMergeResources,
      });
    } finally {
      releaseMergeResources();
    }
  }

  /**
   * Relocates any live row group, index run, directory, statistics blob, catalog blob, or FTS
   * checkpoint whose extent end exceeds `cutoff` ONLY when it fits into tracked free space
   * strictly below its current offset, guaranteeing monotonic shrinkage and idempotent convergence.
   */
  async #relocateTailPass(
    targetTableIds: readonly number[],
    cutoff: number,
    dataBytes: number,
    allowCatalogRelocate: boolean,
    signal?: AbortSignal,
  ): Promise<{
    readonly groups: number;
    readonly runs: number;
    readonly metadata: boolean;
    readonly tables: ReadonlySet<number>;
  }> {
    let groupsMoved = 0;
    let runsMoved = 0;
    const touched = new Set<number>();

    // 1. Relocate tail-resident index runs only when they fit inside lower free space.
    for (const tableId of targetTableIds) {
      this.#check();
      signal?.throwIfAborted();
      const state = this.#tables.get(tableId);
      const def = this.#catalog.table(tableId);
      if (state === undefined || def === undefined || state.root === null) continue;
      for (const index of def.indexes) {
        const runs = state.view.runs.get(index.id) ?? [];
        if (runs.length === 0) continue;
        let maxRunEnd = 0;
        let totalRunBytes = 0;
        let maxRunExtent = 0;
        for (const run of runs) {
          const ext = runExtent(run);
          if (ext.offset + ext.length > maxRunEnd) maxRunEnd = ext.offset + ext.length;
          totalRunBytes += ext.length;
          if (ext.length > maxRunExtent) maxRunExtent = ext.length;
        }
        if (maxRunEnd <= cutoff) continue;
        const avail = this.#space.freeSpaceBelow?.(maxRunEnd);
        if (avail !== undefined && (avail.largest < maxRunExtent || avail.total < totalRunBytes))
          continue;
        const merged = await this.#metadataAsync(
          () =>
            this.#compactMergeIndexRuns(state, index.id, 0, runs.length, true, signal, maxRunEnd),
          signal,
          true,
        );
        if (merged) {
          runsMoved += 1;
          touched.add(tableId);
          this.maintenance.tailRelocations += 1;
        }
      }
    }

    // 2. Relocate tail-resident row groups one writer at a time (highest tail offset first).
    //    Each group uses its own writer so a group that cannot land strictly lower aborts cleanly
    //    without ever leaving unreachable extents in a published extent list.
    const tailCandidates = await this.#metadataAsync(
      () => this.#tailGroups(targetTableIds, cutoff, signal),
      signal,
      true,
    );
    tailCandidates.sort((a, b) => b.maxEnd - a.maxEnd);

    for (const candidate of tailCandidates) {
      this.#check();
      signal?.throwIfAborted();
      const avail = this.#space.freeSpaceBelow?.(candidate.maxEnd);
      if (
        avail !== undefined &&
        (avail.largest < candidate.maxExtent || avail.total < candidate.storedBytes)
      )
        continue;
      const moved = await this.#metadataAsync(
        () =>
          this.#relocateSingleTailGroup(
            candidate.tableId,
            candidate.at,
            candidate.group,
            candidate.maxEnd,
            signal,
          ),
        signal,
        true,
      );
      if (moved) {
        groupsMoved += 1;
        touched.add(candidate.tableId);
      }
    }

    // 3. Relocate tail-resident FTS checkpoint in its own writer (aborts cleanly unless strictly lower).
    let ftsMoved = false;
    if (
      allowCatalogRelocate &&
      this.#root.fts.checkpoint !== null &&
      this.#root.fts.staged === null
    ) {
      ftsMoved = await this.#metadataAsync(
        () => this.#relocateTailFtsCheckpoint(cutoff, signal),
        signal,
        true,
      );
    }

    // 4. Relocate tail-resident directories, statistics, and catalog blobs when lower free space
    //    holds them strictly below their prior offsets.
    const remainingHoles = this.#space.freeSpaceBelow?.(dataBytes) ?? {
      total: this.#space.stats.freeBytes,
      largest: this.#space.stats.freeBytes,
    };
    const movedResult =
      remainingHoles.total >= 4096 && remainingHoles.largest >= 4096
        ? await this.#metadataAsync(
            () =>
              this.#relocateTailMetadata(
                targetTableIds,
                cutoff,
                remainingHoles,
                allowCatalogRelocate,
                signal,
              ),
            signal,
            true,
          )
        : { metadata: false, tables: new Set<number>() };
    const metadataMoved = ftsMoved || movedResult.metadata;
    for (const id of movedResult.tables) touched.add(id);

    return { groups: groupsMoved, runs: runsMoved, metadata: metadataMoved, tables: touched };
  }

  /**
   * The row groups of `tableIds` with an extent past `cutoff`. Runs in the caller's metadata retry:
   * a root read the budget refuses unwinds here and is listed again once credit is granted.
   */
  async #tailGroups(
    tableIds: readonly number[],
    cutoff: number,
    signal?: AbortSignal,
  ): Promise<TailGroup[]> {
    const found: TailGroup[] = [];
    for (const tableId of tableIds) {
      this.#check();
      signal?.throwIfAborted();
      const state = this.#tables.get(tableId);
      if (
        state === undefined ||
        this.#catalog.table(tableId) === undefined ||
        state.root === null ||
        state.pendingTruncate !== null ||
        state.stagings.size > 0
      )
        continue;
      const before = state.view.groups;
      before.retain();
      try {
        for (let at = 0; at < before.count; at++) {
          this.#check();
          signal?.throwIfAborted();
          const group = before.get(at);
          const held = await this.#metadata.groupRoot(group.root, this.#metadataBudget);
          try {
            const maxEnd = groupMaxExtentEnd(group, held.value);
            if (maxEnd <= cutoff) continue;
            found.push({
              tableId,
              at,
              group,
              maxEnd,
              maxExtent: groupMaxExtentLength(group, held.value),
              storedBytes: groupStoredBytes(group, held.value),
            });
          } finally {
            held.release();
          }
        }
      } finally {
        before.release();
      }
    }
    return found;
  }

  /** Relocates a tail-resident FTS checkpoint chain in its own writer, aborting unless strictly lower. */
  async #relocateTailFtsCheckpoint(cutoff: number, signal?: AbortSignal): Promise<boolean> {
    const startingFtsCheckpoint = this.#root.fts.checkpoint;
    if (startingFtsCheckpoint === null || this.#root.fts.staged !== null) return false;

    return this.#publishMaintenance({
      label: "compact tail fts",
      run: async ({ writer, delta, retired, lock, commit }) => {
        const movedFts = await relocateFtsCheckpoint({
          space: this.#space,
          writer,
          budget: this.#metadataBudget,
          checkpoint: startingFtsCheckpoint,
          cutoff,
          check: () => this.#check(),
          ...(signal === undefined ? {} : { signal }),
        });
        if (movedFts === null || movedFts.newMaxEnd >= movedFts.oldMaxEnd) {
          await writer.abort();
          return false;
        }
        retireOnce(retired, movedFts.retired);

        await lock();
        const latestFts: ManifestRoot["fts"] = this.#root.fts;
        if (latestFts.staged !== null || latestFts.checkpoint !== startingFtsCheckpoint) {
          await writer.abort();
          return false;
        }
        const selected = await this.#nextRootIf(
          writer,
          retired,
          new Map(),
          delta,
          null,
          null,
          false,
          movedFts.checkpoint,
        );
        if (typeof selected === "string") {
          await writer.abort();
          return false;
        }
        await commit({
          selected,
          install: (_root, funding) => {
            residentChanged();
            this.#publishState(funding.budget);
            this.maintenance.tailRelocations += 1;
            this.maintenance.compactionBytes += writer.bytes;
          },
        });
        return true;
      },
    });
  }

  /** Relocates a single tail-resident row group in its own writer, aborting cleanly if it cannot land strictly lower. */
  async #relocateSingleTailGroup(
    tableId: number,
    at: number,
    expectedGroup: GroupRef,
    oldMaxEnd: number,
    signal?: AbortSignal,
  ): Promise<boolean> {
    const state = this.#tables.get(tableId);
    const def = this.#catalog.table(tableId);
    if (
      state === undefined ||
      def === undefined ||
      state.root === null ||
      state.pendingTruncate !== null ||
      state.stagings.size > 0
    )
      return false;

    const before = state.view.groups;
    if (at >= before.count || before.get(at).groupId !== expectedGroup.groupId) return false;
    before.retain();
    const createdRef: { dir: GroupDirectory | null } = { dir: null };
    try {
      return await this.#publishMaintenance({
        label: `compact tail g${String(expectedGroup.groupId)}`,
        run: async ({ writer, delta, retired, lock, commit }) => {
          const relocated = await relocateTailGroup({
            space: this.#space,
            metadata: this.#metadata,
            writer,
            budget: this.#metadataBudget,
            def,
            group: expectedGroup,
            gzip: this.#compactionPolicy.gzip,
            check: () => this.#check(),
            ...(signal === undefined ? {} : { signal }),
          });
          if (relocated === null) {
            await writer.abort();
            return false;
          }
          const newMaxEnd = groupMaxExtentEnd(relocated.group, relocated.root);
          if (newMaxEnd >= oldMaxEnd) {
            await writer.abort();
            return false;
          }
          await this.#collectGroupExtents(expectedGroup, retired);
          const changes = new Map<number, GroupRef | null>([[at, relocated.group]]);
          const groups = before.with(changes, [], this.#metadataBudget);
          createdRef.dir = groups;
          const rewritten = await this.#writeDirectory(writer, state, groups, at, retired);

          await lock();
          const latest = this.#tables.get(tableId);
          if (latest !== state || latest.root === null || latest.view.groups !== before) {
            await writer.abort();
            return false;
          }
          const tableRoot: TableRoot = {
            ...latest.root,
            groups: rewritten.directory,
            groupCount: groups.count,
            liveRowCount: groups.liveRowCount,
          };
          const selected = await this.#nextRootIf(
            writer,
            retired,
            new Map([[tableId, this.#madeFrom(state, tableRoot)]]),
            delta,
            null,
            null,
          );
          if (typeof selected === "string") {
            await writer.abort();
            return false;
          }
          const statisticsCharge = state.metadataBytes - pageIndexBytes(state.pages.length);
          const metadataBytes = pageIndexBytes(rewritten.pages.length) + statisticsCharge;
          const growth = metadataBytes - state.metadataBytes;
          await commit({
            selected,
            positiveMetadataGrowth: Math.max(0, growth),
            install: (_root, funding) => {
              if (growth < 0) this.#chargeMetadata(growth);
              state.metadataBytes = metadataBytes;
              state.pages = rewritten.pages;
              this.#putView(state, { ...state.view, groups });
              residentChanged();
              this.#publishState(funding.budget);
              this.maintenance.tailRelocations += 1;
              this.maintenance.compactionBytes += writer.bytes;
            },
          });
          return true;
        },
        cleanup: () => {
          createdRef.dir?.releaseCreation();
          createdRef.dir = null;
        },
      });
    } finally {
      createdRef.dir?.releaseCreation();
      before.release();
    }
  }

  /** Relocates tail-resident directories, statistics, and catalog blobs into strictly lower holes. */
  async #relocateTailMetadata(
    targetTableIds: readonly number[],
    cutoff: number,
    holes: { readonly total: number; readonly largest: number },
    allowCatalogRelocate: boolean,
    signal?: AbortSignal,
  ): Promise<{
    readonly metadata: boolean;
    readonly tables: ReadonlySet<number>;
  }> {
    const pinnedList: GroupDirectory[] = [];
    try {
      return await this.#publishMaintenance({
        label: "compact tail relocate",
        run: async ({ writer, delta, retired, lock, commit }) => {
          let holeBudget = holes.total;
          const largestHole = holes.largest;
          // Pack tiny mid-file metadata blobs (catalog/dir/stats) into the low 256 KiB zone only
          // when significant free space (>= 512 KiB) exists to coalesce around them.
          const lowMetaZone = 256 * 1024;
          const packMidFile = holes.total >= 512 * 1024;
          const lowHoles = packMidFile ? this.#space.freeSpaceBelow?.(lowMetaZone) : undefined;
          let lowBudget = lowHoles?.total ?? 0;
          const lowLargest = lowHoles?.largest ?? 0;
          let oldMetaMaxEnd = 0;
          let rewriteCatalog = false;
          if (allowCatalogRelocate) {
            let catalogPastCutoff = false;
            let catalogMaxEnd = 0;
            let catalogBytes = 0;
            let maxCatalogExtent = 0;
            for await (const event of catalogStorageEvents(
              this.#root.catalog,
              this.#space,
              this.#metadataBudget,
              signal ?? this.#signal,
            )) {
              const ext = event.ref.extent;
              const end = ext.offset + ext.length;
              if (end > cutoff) catalogPastCutoff = true;
              if (end > catalogMaxEnd) catalogMaxEnd = end;
              catalogBytes += ext.length;
              if (ext.length > maxCatalogExtent) maxCatalogExtent = ext.length;
            }
            const catalogInMidFile =
              packMidFile &&
              catalogMaxEnd > lowMetaZone &&
              maxCatalogExtent <= lowLargest &&
              catalogBytes <= lowBudget;
            const catalogAvail = this.#space.freeSpaceBelow?.(catalogMaxEnd);
            const catalogFitsLower =
              catalogAvail === undefined ||
              (catalogAvail.largest >= maxCatalogExtent && catalogAvail.total >= catalogBytes);
            if (
              (catalogPastCutoff || catalogInMidFile) &&
              catalogFitsLower &&
              maxCatalogExtent <= largestHole &&
              catalogBytes <= holeBudget
            ) {
              rewriteCatalog = true;
              if (catalogMaxEnd > oldMetaMaxEnd) oldMetaMaxEnd = catalogMaxEnd;
              holeBudget -= catalogBytes;
              if (catalogInMidFile) lowBudget -= catalogBytes;
            }
          }

          const tableUpdates: Array<{
            readonly state: TableState;
            readonly before: GroupDirectory;
            readonly directory: TableRoot["groups"];
            readonly pages: readonly GroupPageEntry[];
            readonly statistics: BlobRef | null;
            readonly statisticsCharge: number;
          }> = [];

          for (const tableId of targetTableIds) {
            this.#check();
            signal?.throwIfAborted();
            const state = this.#tables.get(tableId);
            const def = this.#catalog.table(tableId);
            if (
              state === undefined ||
              def === undefined ||
              state.root === null ||
              state.pendingTruncate !== null ||
              state.stagings.size > 0
            )
              continue;

            const before = state.view.groups;
            before.retain();
            pinnedList.push(before);

            // Check whether directory index/pages or statistics blob sit past cutoff or mid-file.
            const dirRoot = state.root.groups;
            let dirPastCutoff =
              !isEmptyDirectory(dirRoot) && dirRoot.extent.offset + dirRoot.extent.length > cutoff;
            let dirMaxEnd = isEmptyDirectory(dirRoot)
              ? 0
              : dirRoot.extent.offset + dirRoot.extent.length;
            let dirBytes = isEmptyDirectory(dirRoot) ? 0 : dirRoot.extent.length;
            let maxDirExtent = dirBytes;
            for (const page of state.pages) {
              const ext = page.ref.extent;
              const end = ext.offset + ext.length;
              if (end > cutoff) dirPastCutoff = true;
              if (end > dirMaxEnd) dirMaxEnd = end;
              dirBytes += ext.length;
              if (ext.length > maxDirExtent) maxDirExtent = ext.length;
            }
            const dirInMidFile =
              packMidFile &&
              dirMaxEnd > lowMetaZone &&
              maxDirExtent <= lowLargest &&
              dirBytes <= lowBudget;
            if (dirInMidFile) dirPastCutoff = true;
            const dirAvail = dirPastCutoff ? this.#space.freeSpaceBelow?.(dirMaxEnd) : undefined;
            if (
              dirPastCutoff &&
              (maxDirExtent > largestHole ||
                dirBytes > holeBudget ||
                (dirAvail !== undefined &&
                  (dirAvail.largest < maxDirExtent || dirAvail.total < dirBytes)))
            ) {
              dirPastCutoff = false;
            }

            const statRef = state.root.statistics;
            const statEnd = statRef === null ? 0 : statRef.extent.offset + statRef.extent.length;
            let statPastCutoff = statRef !== null && statEnd > cutoff;
            const statInMidFile =
              packMidFile &&
              statRef !== null &&
              statEnd > lowMetaZone &&
              statRef.extent.length <= lowLargest &&
              statRef.extent.length <= lowBudget;
            if (statInMidFile) statPastCutoff = true;
            const statAvail = statPastCutoff ? this.#space.freeSpaceBelow?.(statEnd) : undefined;
            if (
              statPastCutoff &&
              statRef !== null &&
              (statRef.extent.length > largestHole ||
                statRef.extent.length > holeBudget ||
                (statAvail !== undefined &&
                  (statAvail.largest < statRef.extent.length ||
                    statAvail.total < statRef.extent.length)))
            ) {
              statPastCutoff = false;
            }

            if (!dirPastCutoff && !statPastCutoff) continue;

            let directory = state.root.groups;
            let pages = state.pages;
            if (dirPastCutoff) {
              if (dirMaxEnd > oldMetaMaxEnd) oldMetaMaxEnd = dirMaxEnd;
              const rewritten = await this.#writeDirectory(writer, state, before, 0, retired);
              directory = rewritten.directory;
              pages = rewritten.pages;
              holeBudget -= dirBytes;
              if (dirInMidFile) lowBudget -= dirBytes;
            }

            let statistics = statRef;
            let statisticsCharge = state.metadataBytes - pageIndexBytes(state.pages.length);
            if (statPastCutoff) {
              if (statEnd > oldMetaMaxEnd) oldMetaMaxEnd = statEnd;
              const oldStat = need(statRef);
              const raw = await readBlob(this.#space, oldStat, this.#metadataBudget);
              statisticsCharge = parseCharge(raw.length);
              statistics = need((await writer.write([raw])).blobs[0]);
              retireOnce(retired, [oldStat.extent]);
              holeBudget -= oldStat.extent.length;
              if (statInMidFile) lowBudget -= oldStat.extent.length;
            }

            tableUpdates.push({
              state,
              before,
              directory,
              pages,
              statistics,
              statisticsCharge,
            });
          }

          if (tableUpdates.length === 0 && !rewriteCatalog) {
            await writer.abort();
            return { metadata: false, tables: new Set() };
          }

          await lock();
          const changedRoots = new Map<number, TableRoot>();
          for (const item of tableUpdates) {
            if (
              this.#tables.get(item.state.tableId) !== item.state ||
              item.state.root === null ||
              item.state.view.groups !== item.before
            ) {
              await writer.abort();
              return { metadata: false, tables: new Set() };
            }
            const tableRoot: TableRoot = {
              ...item.state.root,
              groups: item.directory,
              groupCount: item.before.count,
              liveRowCount: item.before.liveRowCount,
              statistics: item.statistics,
            };
            changedRoots.set(item.state.tableId, this.#madeFrom(item.state, tableRoot));
          }

          const selected = await this.#nextRootIf(
            writer,
            retired,
            changedRoots,
            delta,
            null,
            null,
            rewriteCatalog,
            null,
          );
          if (typeof selected === "string") {
            await writer.abort();
            return { metadata: false, tables: new Set() };
          }
          // Enforce strict lower landing across every extent written by this metadata relocation.
          // Many tables write more extents than the writer keeps resident: read its inventory.
          let newMetaMaxEnd = 0;
          const written = await captureWriterExtents(writer, this.#metadataBudget);
          try {
            for await (const ext of capturedWriterReferences(written, this.#metadataBudget))
              newMetaMaxEnd = Math.max(newMetaMaxEnd, ext.offset + ext.length);
          } finally {
            await written.release();
          }
          if (newMetaMaxEnd >= oldMetaMaxEnd) {
            await writer.abort();
            return { metadata: false, tables: new Set() };
          }
          const growths = tableUpdates.map((item) => {
            const metadataBytes = pageIndexBytes(item.pages.length) + item.statisticsCharge;
            const growth = metadataBytes - item.state.metadataBytes;
            return { metadataBytes, growth, positiveGrowth: Math.max(0, growth) };
          });
          const totalPositiveGrowth = growths.reduce((sum, entry) => sum + entry.positiveGrowth, 0);
          const touched = new Set<number>();
          await commit({
            selected,
            positiveMetadataGrowth: totalPositiveGrowth,
            install: (_root, funding) => {
              for (let i = 0; i < tableUpdates.length; i++) {
                const item = need(tableUpdates[i]);
                const { metadataBytes, growth } = need(growths[i]);
                if (growth < 0) this.#chargeMetadata(growth);
                item.state.metadataBytes = metadataBytes;
                item.state.pages = item.pages;
                touched.add(item.state.tableId);
              }
              residentChanged();
              this.#publishState(funding.budget);
              if (rewriteCatalog) this.maintenance.tailRelocations += 1;
              this.maintenance.compactionBytes += writer.bytes;
            },
          });

          return {
            metadata: rewriteCatalog || tableUpdates.length > 0,
            tables: touched,
          };
        },
      });
    } finally {
      for (const p of pinnedList) p.release();
    }
  }

  /** Forgets the resident parts of runs no view can reach any more, returning their charge. */
  /** The resident bytes of `runs`' open readers (what `#dropRunReaders` returns). */
  #runReaderBytes(runs: readonly RunRef[]): number {
    let bytes = 0;
    for (const run of runs) {
      const reader = this.#runReaders.get(blobKey(run.entries));
      if (reader !== undefined && !(reader instanceof Promise)) bytes += reader.bytes;
    }
    return bytes;
  }

  /** What a dropped table's state returns once its older readers close (its release above). */
  #tableStateBytes(state: TableState): number {
    return (
      state.metadataBytes +
      this.#runReaderBytes([...state.view.runs.values()].flat()) +
      this.#memtableReleaseBytes(state.view.memtables) +
      state.view.memtables.reduce(
        (sum, { built }) => sum + (built !== null && this.#builds.has(built) ? built.heldBytes : 0),
        0,
      ) +
      state.view.groupDeletes.bytes +
      [...state.view.groupSources.values()].reduce(
        (sum, source) => sum + source.deletions.unclaimedBytes(),
        0,
      )
    );
  }

  /**
   * What releasing `memtables` (`Memtable.releaseAll`) returns: their bytes (`releaseBytes`: with
   * their marks unless those outlive them as a source) and each staging pin still held, which a
   * held release reports (`ReaderRegistry.holdUntilOlderClose`). Every held release that frees
   * memtables counts them here (#82 round 6 review, P1: a flush counted its memtables' bytes but
   * not their staging pins, 338 B each, and a restored phase waited on what only its own snapshot
   * kept).
   */
  #memtableReleaseBytes(memtables: Iterable<Memtable>): number {
    // (A memtable an earlier held release claimed is not passed here twice: `#claimRelease`.)
    let bytes = 0;
    for (const memtable of memtables) {
      bytes += memtable.releaseBytes;
      const pin = memtable.staged?.pin;
      if (pin !== undefined && !pin.released) bytes += pin.bytes ?? 0;
    }
    return bytes;
  }
  /**
   * Memtables a held release frees whose release no earlier held release has claimed, now claimed
   * by it. An earlier release waits for no more readers than a later one, so it frees them first:
   * the later one reports them nowhere (#82 round 6 review, P2: a rollback registered each staged
   * memtable's release twice, once from `undoFreeze` and once from `#discardStagedRows`, and an
   * older reader's exclusive bytes counted them twice, 894 B a memtable).
   */
  #claimRelease(memtables: Iterable<Memtable>): Memtable[] {
    const claimed: Memtable[] = [];
    for (const memtable of memtables)
      if (!this.#releaseClaimed.has(memtable)) {
        this.#releaseClaimed.add(memtable);
        claimed.push(memtable);
      }
    return claimed;
  }

  #dropRunReaders(runs: readonly RunRef[]): void {
    for (const run of runs) {
      const key = blobKey(run.entries);
      const reader = this.#runReaders.get(key);
      if (reader === undefined) continue;
      this.#runReaders.delete(key);
      this.#runReadersChanged();
      // One still opening returns its charge when it resolves (#runReader sees it gone).
      if (!(reader instanceof Promise)) this.#chargeMetadata(-reader.bytes);
    }
  }

  /** Collects every extent owned exclusively by `group` into `retired` (deduplicated). */
  async #collectGroupExtents(group: GroupRef, retired: ExtentRef[]): Promise<void> {
    const held = await this.#metadata.groupRoot(group.root, this.#metadataBudget);
    const extents: ExtentRef[] = [group.root.extent];
    try {
      const root = held.value;
      if (group.deletions !== null) extents.push(group.deletions.extent);
      if (root.rowIds.kind === "column") extents.push(root.rowIds.ref.extent);
      for (const column of root.columns) {
        extents.push(column.data.extent, column.directory.extent);
        if (column.distinctSketch !== null) extents.push(column.distinctSketch.extent);
        if (column.aggregateSummary !== null) extents.push(column.aggregateSummary.extent);
      }
    } finally {
      held.release();
    }
    retireOnce(retired, extents);
  }

  /** Recomputes table planning totals across all surviving groups in `groups`. */
  async #recomputeTableTotals(
    groups: GroupDirectory,
    knownRoots?: ReadonlyMap<number, GroupRoot>,
  ): Promise<Map<number, Totals>> {
    const totals = new Map<number, Totals>();
    for (let at = 0; at < groups.count; at++) {
      this.#check();
      if (taskClock.due()) await yieldTask();
      const groupId = groups.groupId(at);
      const known = knownRoots?.get(groupId);
      if (known !== undefined) {
        addGroup(totals, known);
        continue;
      }
      const held = await this.#metadata.groupRoot(groups.root(at), this.#metadataBudget);
      try {
        addGroup(totals, held.value);
      } finally {
        held.release();
      }
    }
    return totals;
  }

  async #writeGroup(writer: ExtentWriter, memtable: Memtable): Promise<GroupRoot> {
    const dimensions = nativeGroupOptions(memtable);
    let next = dimensions.next();
    while (!next.done) {
      this.#check();
      if (taskClock.due()) await yieldTask();
      next = dimensions.next();
    }
    const group = new GroupWriter({
      // A catalog-only ALTER never rewrites this immutable memtable's schema.
      ...next.value,
      writer,
      // Page working buffers are metadata work, not a reclaimable row estimate.
      // Their owner aborts the provisional writer before #metadataAsync can wait.
      charge: this.#metadataBudget,
    });
    const chunks = Math.ceil(memtable.rowCount / MEMORY_CHUNK_ROWS);
    let decodedBytes = 0;
    for (let chunk = 0; chunk < chunks; chunk++) {
      if (chunk > 0 && taskClock.due()) {
        await yieldTask();
        this.#check();
      }
      const length = Math.min(MEMORY_CHUNK_ROWS, memtable.rowCount - chunk * MEMORY_CHUNK_ROWS);
      const vectors = memtable.chunks.map((list) => {
        const stored = list[chunk];
        if (stored === undefined) throw new RangeError("A memtable chunk is missing");
        return stored.view(length);
      });
      decodedBytes += measureSliceBytes(vectors, length);
      await group.append(vectors, length, 0);
    }
    const written = await group.finish();
    return {
      rowCount: written.rowCount,
      ...(decodedBytes > 0 ? { decodedBytes } : {}),
      rowIds: { kind: "dense" },
      columns: written.columns,
    };
  }

  async #writeBitmap(
    writer: ExtentWriter,
    rows: number,
    base: Uint32Array | null,
    positions: readonly number[],
  ): Promise<BlobRef> {
    const bits = new Uint32Array(Math.ceil(rows / 32));
    if (base !== null) bits.set(base.subarray(0, bits.length));
    for (const position of positions)
      bits[position >>> 5] = (bits[position >>> 5] ?? 0) | (1 << (position & 31));
    return need((await writer.write([new Uint8Array(bits.buffer)])).blobs[0]);
  }

  /**
   * Writes a table's group directory for `groups`, of which those before `firstChanged` are the
   * durable ones unchanged (format/manifest-codec.ts "paged group directory"). Appends retain
   * the unchanged canonical prefix and rewrite only the remaining suffix. A growing tail is
   * not rewritten for every new group. Canonical power-of-two tail pages keep the index
   * bounded across variable batches and mixed mutations.
   * Extents of the old directory that the new one does not use
   * are added to `retired` (the pages one flush writes share an extent, which goes with its last
   * page).
   */
  async #writeDirectory(
    writer: ExtentWriter,
    state: TableState,
    groups: GroupDirectory,
    firstChanged: number,
    retired: ExtentRef[],
  ): Promise<{ directory: BlobRef; pages: readonly GroupPageEntry[] }> {
    // Retain the longest unchanged prefix that matches the canonical partition of the new
    // group count: full pages followed by power-of-two partial pages. Writing the remainder
    // in that same layout bounds the tail for arbitrary batches and mixed mutations too.
    // Legacy packed tails normalize on their next write; their byte format does not change.
    const keep: GroupPageEntry[] = [];
    let kept = 0;
    for (const page of state.pages) {
      if (
        kept + page.groupCount > firstChanged ||
        page.groupCount !== directoryPageGroups(groups.count - kept)
      )
        break;
      keep.push(page);
      kept += page.groupCount;
    }
    let directory = EMPTY_DIRECTORY;
    let pages: readonly GroupPageEntry[] = [];
    if (groups.count > 0) {
      // Decode only the rewritten suffix; retained pages do not decode their groups.
      const written = await writeGroupDirectory(writer, groups.slice(kept), keep, "binary");
      directory = written.ref;
      pages = written.pages;
    }
    const live = new Set<number>();
    if (!isEmptyDirectory(directory)) live.add(directory.extent.offset);
    for (const page of pages) live.add(page.ref.extent.offset);
    const old: ExtentRef[] = state.pages.map((page) => page.ref.extent);
    const index = state.root?.groups;
    if (index !== undefined && !isEmptyDirectory(index)) old.push(index.extent);
    for (const extent of old)
      if (!live.has(extent.offset) && !retired.some((known) => sameExtent(known, extent)))
        retired.push(extent);
    return { directory, pages };
  }

  /** The next root: global state as of the durable LSN, `changed` tables replaced. */
  /** Pending retirements each root took (they leave `#pendingRetire` once it is installed). */
  readonly #drainedBy = new WeakMap<ManifestRoot, readonly ExtentRef[]>();

  /** Quiet index builds each root made settles (counted once it is published). */
  readonly #settles = new WeakMap<ManifestRoot, number>();

  /**
   * The LSN the next root can claim, given the table roots it changes: the durable LSN, held below
   * each index build no table checkpoint covers yet (its catalog must not be in a root whose
   * table has no runs for it). A quiet table's build never holds it: that root settles it.
   */
  #rootLsn(
    changed: ReadonlyMap<number, { readonly flushedThroughLsn: number }>,
    durableLsn = this.durableLsn,
  ): number {
    let globalLsn = this.#rootCeiling(durableLsn);
    // A later build may lower the checkpoint into an earlier cancelled build's CREATE/DROP
    // interval. Revisit skipped drops until no newly exposed build holds it further back.
    let before: number;
    do {
      before = globalLsn;
      for (const pending of this.#pendingIndexes.values()) {
        if (pending.droppedAt !== null && globalLsn >= pending.droppedAt) continue;
        const state = this.#committedTable(pending.tableId);
        const covered =
          changed.get(pending.tableId)?.flushedThroughLsn ?? state?.flushedThroughLsn ?? 0;
        if (covered >= pending.lsn) continue;
        if (!changed.has(pending.tableId) && state !== undefined && quietTable(state)) continue;
        globalLsn = Math.min(globalLsn, pending.lsn - 1);
      }
    } while (globalLsn < before);
    return Math.max(globalLsn, this.#root.globalLsn);
  }

  /** The highest LSN a root can claim with the log durable through `durableLsn`, whatever builds. */
  #rootCeiling(durableLsn: number): number {
    const ceiling = Math.max(this.#root.globalLsn, durableLsn);
    // A committed TRUNCATE still pending (not yet the table's committed state: its finalize has
    // not run) is in no root this cut can carry, which holds the storage it replaced: the root
    // claims below it, so replay applies it. Whatever kept it pending (#88 r3 review P1: close()
    // suppressed its finalize, and a flush close() waited for claimed its LSN; the rows came back
    // after a clean reopen).
    const truncate = this.#pendingTruncateLsn();
    return truncate === null
      ? ceiling
      : Math.max(this.#root.globalLsn, Math.min(ceiling, truncate - 1));
  }

  /**
   * Whether a flush of `state` through `through` can publish now: the root it makes claims an LSN
   * held below other tables' index builds, and its catalog must have this table as it is now (the
   * flushed rows' schema and indexes). A table created, altered or indexed after that LSN waits
   * for the build to flush (found by the R25 delta test: the root left the table out, and the
   * flush's extents were allocated, reported added, and reachable from no root).
   */
  #flushable(
    state: TableState,
    through: number,
    globalLsn = this.#rootLsn(new Map([[state.tableId, { flushedThroughLsn: through }]])),
  ): boolean {
    const now = this.#catalog.table(state.tableId);
    if (now === undefined) return true; // dropped: the flush abandons itself
    const then = this.#catalogAt(globalLsn).table(state.tableId);
    if (then?.schemaVersion !== now.schemaVersion) return false;
    const unbuilt = (indexId: number) => {
      const pending = this.#pendingIndexes.get(indexId);
      return pending?.tableId === state.tableId && pending.lsn > through;
    };
    // Do not consume a cancelled build's deltas in a prefix that cannot yet name that index.
    for (const [indexId, pending] of this.#pendingIndexes)
      if (
        pending.tableId === state.tableId &&
        pending.droppedAt !== null &&
        globalLsn < pending.droppedAt &&
        pending.lsn <= through &&
        !then.indexes.some((index) => index.id === indexId)
      )
        return false;
    return (
      then.indexes.every((index) => {
        const pending = this.#pendingIndexes.get(index.id);
        return (
          now.indexes.some((other) => other.id === index.id) ||
          (pending?.tableId === state.tableId && pending.droppedAt !== null)
        );
      }) &&
      now.indexes.every(
        (index) => then.indexes.some((other) => other.id === index.id) || unbuilt(index.id),
      )
    );
  }

  /**
   * Whether a flush of `state` through `through`, encoded with `encoded`, can publish in a root
   * whose cut selects `selected`: the table's current schema is the one encoded, every index the
   * current or the selected catalog names was encoded, every encoded index is named by one of
   * them, and `#flushable` holds at that cut. Decided at the revalidation, and again at the root's
   * own cut when that selects another catalog (`#writeFlush`), each from one observation.
   */
  #flushAdmits(
    state: TableState,
    encoded: TableDef,
    through: number,
    selected: Catalog,
    globalLsn?: number,
  ): boolean {
    const currentDef = this.#catalog.table(state.tableId);
    const selectedDef = selected.table(state.tableId);
    return (
      currentDef?.schemaVersion === encoded.schemaVersion &&
      selectedDef !== undefined &&
      !currentDef.indexes.some((index) => !encoded.indexes.some((own) => own.id === index.id)) &&
      !selectedDef.indexes.some((index) => !encoded.indexes.some((own) => own.id === index.id)) &&
      !encoded.indexes.some(
        (index) =>
          !currentDef.indexes.some((current) => current.id === index.id) &&
          !selectedDef.indexes.some((selected) => selected.id === index.id),
      ) &&
      this.#flushable(state, through, globalLsn)
    );
  }

  /**
   * Freezes `state`'s live memtable, if it has one; its rows are committed. The freeze publishes a
   * state, whose pin is metadata: it is checked before the memtable changes, so a refusal
   * (MetadataPressure) leaves nothing half-done.
   */
  #freezeLive(state: TableState): void {
    const last = state.view.memtables[state.view.memtables.length - 1];
    if (last?.state !== "live") return;
    this.#metadataBudget.preflightAllocation(REPLAY_PIN_BYTES);
    last.state = "frozen";
    last.measure();
    this.#setView(state, { ...state.view });
  }

  /**
   * Freezes the committed live memtable of each table whose index build holds the root's LSN back,
   * so its flush (which settles the build) can run; true when it froze any. A refused freeze is
   * repeated by the caller's metadata retry.
   */
  #freezeBuilds(): boolean {
    let froze = false;
    for (const pending of this.#pendingIndexes.values()) {
      const state = this.#tables.get(pending.tableId);
      const last = state?.view.memtables[state.view.memtables.length - 1];
      if (
        state?.pendingTruncate !== null ||
        last?.state !== "live" ||
        state.flushedThroughLsn >= pending.lsn ||
        quietTable(state) ||
        last.visibleRows(MAX_LSN) < last.rowCount
      )
        continue;
      this.#freezeLive(state);
      froze = true;
    }
    return froze;
  }

  async #nextRoot(
    writer: ExtentWriter,
    retired: ExtentRef[],
    changed: ReadonlyMap<number, TableRoot>,
    publication: DeltaPublication,
    /** A new log incarnation (a recycle's switching root). */
    incarnation: ManifestRoot["log"] | null = null,
  ): Promise<ManifestRoot> {
    const next = await this.#nextRootIf(writer, retired, changed, publication, incarnation, null);
    if (typeof next === "string")
      throw new TypeError(`A root changing no table cannot be declined (${next})`);
    return next;
  }

  /**
   * Every table root in `changed` against the catalog a root claiming `globalLsn` selects (the
   * checks root assembly asserts, decided at the cut so a publication declines instead of
   * throwing): a table the current catalog still has is in the cut's catalog, and a table the
   * cut's catalog has carries every index that entry names (format/manifest.ts "Checkpoints and
   * replay"). A table neither catalog has (dropped) is left out of the root; `#nextRootIf`
   * declines that root after assembly.
   */
  #cutAdmits(changed: ReadonlyMap<number, TableRoot>, globalLsn: number): boolean {
    const catalog = this.#catalogAt(globalLsn);
    for (const [tableId, root] of changed) {
      // The product's storage generation is the table's committed one (a TRUNCATE committed
      // since it was made replaced it: the table id and schema version still match, #88 review).
      const source = this.#productOf.get(root);
      if (source === undefined)
        throw new TypeError("A changed table root must name the state it was made from");
      const committed = this.#committedTable(tableId);
      if (committed !== undefined && committed.generation !== source.generation) return false;
      const def = catalog.table(tableId);
      if (def === undefined) {
        if (this.#catalog.table(tableId) !== undefined) return false;
        continue;
      }
      const carried = new Set<number>();
      if (root.keyIndex !== null) carried.add(root.keyIndex.indexId);
      for (const index of root.secondaryIndexes) carried.add(index.indexId);
      if (def.indexes.some((index) => !carried.has(index.id))) return false;
      // An index the cut's catalog no longer has, dropped (the current catalog lacks it too):
      // assembly leaves it out of the root (`#dropped`), which retires the runs the previous root
      // had for it. Runs this publication made for it would be reachable from no root (#86 r2
      // review: a merge of a dropped index published them).
      const previous = this.#root.tables.find((table) => table.tableId === tableId);
      for (const index of [root.keyIndex, ...root.secondaryIndexes]) {
        if (index === null || !this.#droppedIndex(def, index.indexId)) continue;
        const before = [previous?.keyIndex, ...(previous?.secondaryIndexes ?? [])].find(
          (other) => other?.indexId === index.indexId,
        );
        const known = new Set((before?.runs ?? []).map((run) => runExtent(run).offset));
        if (index.runs.some((run) => !known.has(runExtent(run).offset))) return false;
      }
    }
    return true;
  }

  /** Maintenance products (changed table roots) by the state, and so generation, they came from. */
  readonly #productOf = new WeakMap<TableRoot, TableState>();

  #madeFrom(state: TableState, root: TableRoot): TableRoot {
    this.#productOf.set(root, state);
    return root;
  }

  /**
   * For each assembled root, until it is adopted: the state each table entry came from (its
   * adoption installs there) and each entry's generation (an entry kept from the previous root
   * for a dropped table keeps that root's generation and has no state).
   */
  readonly #carriersBy = new WeakMap<
    ManifestRoot,
    {
      readonly states: ReadonlyMap<number, TableState>;
      readonly generations: ReadonlyMap<number, number>;
    }
  >();

  /** The generation of each table entry of the installed root (`#root`). */
  readonly #rootGenerations = new Map<number, number>();

  #nextGeneration = 1;

  /** An index `def` (a cut's catalog entry) lacks and the current catalog has no longer either. */
  #droppedIndex(def: TableDef, indexId: number): boolean {
    return (
      !def.indexes.some((index) => index.id === indexId) &&
      this.#catalog.table(def.id)?.indexes.some((index) => index.id === indexId) !== true
    );
  }

  /**
   * `#nextRoot` for a publication that changes table roots, or why it declined: "cut" when the
   * cut it selected cannot carry them (`#cutAdmits`, or the caller's `admits`), "dropped" when
   * the root it assembled leaves out a table it changes (dropped meanwhile: its output would be
   * reachable from no root). The caller abandons its writer either way; nothing was installed.
   */
  async #nextRootIf(
    writer: ExtentWriter,
    retired: ExtentRef[],
    changed: ReadonlyMap<number, TableRoot>,
    publication: DeltaPublication,
    incarnation: ManifestRoot["log"] | null,
    /**
     * The caller's admission, decided again at the cut it would publish under (same synchronous
     * observation as the cut). False: no root, and null (the caller abandons and retries).
     */
    admits: ((globalLsn: number) => boolean) | null,
    /** Force rewriting the catalog storage blob into `writer` (used by tail relocation). */
    rewriteCatalog = false,
    /** Relocated replacement for `this.#root.fts.checkpoint` (used by tail relocation). */
    relocatedFtsCheckpoint: BlobRef | null = null,
  ): Promise<ManifestRoot | "cut" | "dropped"> {
    await this.#stagePendingRetirements(publication);
    if (this.#rootSelectionBoundary !== null)
      await operationsOf(this.#session).during(
        this.#rootSelectionBoundary("before", publication.kind),
      );
    // A TRUNCATE the cut's durable LSN covers is the table's committed state at this cut, though
    // its durability waiter may not have run yet (the appender publishes the LSN, then settles
    // waiters): else a root claiming its LSN carries the storage it replaced, and a power loss
    // brings the rows back (#88 r2 review P1). Before admission, so a product of that storage
    // declines.
    this.#finalizeDurableTruncates();
    const globalLsn = this.#rootLsn(changed);
    if (!this.#cutAdmits(changed, globalLsn) || (admits !== null && !admits(globalLsn))) {
      this.maintenance.rootCutsDeclined += 1;
      return "cut";
    }
    // Each table's generation is fixed in the cut's own observation: the root carries it, its
    // adoption installs into it, and a TRUNCATE finalized during the awaits below is carried
    // (and the generation it replaced retired) by the next root (#88 review).
    const carriers = new Map<number, TableState>();
    for (const state of this.#tables.values())
      carriers.set(state.tableId, this.#committedState(state));
    // Capture quiet-build coverage in the same synchronous observation as the catalog cut.
    // Later rows may arrive during the awaits below: their index deltas stay in memtables/WAL
    // after this cut, but cannot revoke its already-promised empty index/checkpoint. Rechecking
    // live quietness later admitted a catalog index without its root (seed703).
    const settled = new Map<number, number>();
    for (const pending of this.#pendingIndexes.values()) {
      const state = this.#committedTable(pending.tableId);
      if (
        state !== undefined &&
        (pending.droppedAt === null || pending.droppedAt > globalLsn) &&
        !changed.has(pending.tableId) &&
        state.flushedThroughLsn < pending.lsn &&
        pending.lsn <= globalLsn &&
        quietTable(state)
      )
        settled.set(pending.tableId, Math.max(settled.get(pending.tableId) ?? 0, pending.lsn));
    }
    if (this.#rootSelectionBoundary !== null)
      await operationsOf(this.#session).during(
        this.#rootSelectionBoundary("after", publication.kind),
      );
    let fts =
      relocatedFtsCheckpoint !== null
        ? { ...this.#root.fts, checkpoint: relocatedFtsCheckpoint }
        : this.#root.fts;
    let ftsThrough = this.#ftsCoveredLsn;
    const pending = this.#ftsPending;
    if (
      pending !== null &&
      pending.lsn > 0 &&
      pending.lsn <= this.durableLsn &&
      fts.staged !== null
    ) {
      const combined = await checkpointFtsMutations(
        this.#ftsMutations,
        ftsThrough,
        pending.lsn,
        pending.transaction,
        pending.ref,
        this.#metadataBudget,
        writer,
        this.#space,
        this.#commitAbort.signal,
        pending.invalidated,
      );
      const checkpoint = await writeFtsJournal(
        {
          kind: "checkpoint",
          transaction: pending.transaction,
          lsn: pending.lsn,
          previous: fts.checkpoint,
          staged: need(combined.ref),
        },
        this.#metadataBudget,
        writer,
        this.#commitAbort.signal,
      );
      fts = { checkpoint, staged: null };
      ftsThrough = pending.lsn;
    } else if (this.#ftsUnclaimed && fts.staged !== null) {
      publication.retireFts(fts.staged);
      fts = { ...fts, staged: null };
    }
    const inlineThrough = Math.min(this.#ftsMutations?.appliedLsn ?? 0, this.durableLsn);
    const inline = await checkpointFtsMutations(
      this.#ftsMutations,
      ftsThrough,
      inlineThrough,
      this.#root.sequence + 1,
      null,
      this.#metadataBudget,
      writer,
      this.#space,
      this.#commitAbort.signal,
    );
    if (inline.ref !== null) {
      const checkpoint = await writeFtsJournal(
        {
          kind: "checkpoint",
          transaction: this.#root.sequence + 1,
          lsn: inline.lsn,
          previous: fts.checkpoint,
          staged: inline.ref,
        },
        this.#metadataBudget,
        writer,
        this.#commitAbort.signal,
      );
      fts = { ...fts, checkpoint };
      ftsThrough = inline.lsn;
    }
    if (pending !== null && pending.lsn > 0 && globalLsn >= pending.lsn && fts.staged !== null)
      throw new Error("FTS coverage must be checkpointed before globalLsn");
    // Dropped staging the durable root still reaches (a rollback's), retired by this root.
    // Never twice: a dropped table's walk below also reaches staging its root still lists. They
    // leave the pending list only once this root is installed: a publication that fails after
    // this point keeps them for the next one (found by the staged-failure test: they leaked).
    if (this.#unclaimedWalks.length > 0) {
      const walks = [...this.#unclaimedWalks];
      const found: ExtentRef[] = [];
      for (const stub of walks)
        for (const extent of await this.#tableExtents(stub, publication)) found.push(extent);
      this.#unclaimedWalks = this.#unclaimedWalks.filter((stub) => !walks.includes(stub));
      for (const extent of found) this.#pendingRetire.push(extent);
    }
    const drained = [...this.#pendingRetire];
    if (drained.length > 0) retireOnce(retired, drained);
    const catalog = this.#catalogAt(globalLsn);
    for (const tableId of changed.keys())
      if (this.#catalog.table(tableId) !== undefined && catalog.table(tableId) === undefined)
        throw new TypeError("A root must carry every table root it publishes (see #flushable)");
    let catalogRef = this.#root.catalog;
    if (catalog.version !== this.#root.catalogVersion || rewriteCatalog) {
      catalogRef = await writeCatalogStorage(writer, catalog, this.#metadataBudget, this.#signal);
      const oldCatalog: ExtentRef[] = [];
      for await (const event of catalogStorageEvents(
        this.#root.catalog,
        this.#space,
        this.#metadataBudget,
        this.#signal,
      ))
        oldCatalog.push(event.ref.extent);
      retireOnce(retired, oldCatalog);
    }
    const tables: TableRoot[] = [];
    const entryStates = new Map<number, TableState>();
    const entryGenerations = new Map<number, number>();
    for (const def of catalog.tables) {
      // A pending TRUNCATE's table: its committed state (the root never carries a truncate that
      // is uncommitted or not yet durable), as of the cut.
      const state = carriers.get(def.id);
      if (state !== undefined) {
        entryStates.set(def.id, state);
        entryGenerations.set(def.id, state.generation);
      }
      const changedRoot = changed.get(def.id);
      if (changedRoot !== undefined) {
        // The product's own generation (`#cutAdmits` held it to the committed one; a table
        // dropped since has no state to adopt it).
        entryGenerations.set(def.id, need(this.#productOf.get(changedRoot)).generation);
        // Merge/staging roots may copy a previous replay version even though this
        // publication advances the catalog. Physical group IDs stay independent. A merge also
        // copies its other index roots from the previous root: one for an index dropped since
        // goes (its previous runs are retired below; `#cutAdmits` declined any new ones).
        const kept = (index: IndexRoot | null) =>
          index !== null && !this.#droppedIndex(def, index.indexId);
        const keyIndex = kept(changedRoot.keyIndex) ? changedRoot.keyIndex : null;
        const secondaryIndexes = changedRoot.secondaryIndexes.filter(kept);
        tables.push(
          changedRoot.schemaVersion === def.schemaVersion &&
            keyIndex === changedRoot.keyIndex &&
            secondaryIndexes.length === changedRoot.secondaryIndexes.length
            ? changedRoot
            : { ...changedRoot, schemaVersion: def.schemaVersion, keyIndex, secondaryIndexes },
        );
        continue;
      }
      const settles = settled.get(def.id);
      if (state?.root !== null && state?.root !== undefined) {
        // Reconciled with this root's catalog (review B3-p2b-3 C3): an index the catalog dropped
        // leaves the table root in this publication even when the table itself did not change;
        // the index-drop pass below retires its runs.
        const root = withCatalogIndexes(
          state.root,
          def,
          settles !== undefined || hasNoRows(state.root),
        );
        tables.push(
          settles === undefined
            ? root
            : { ...root, flushedThroughLsn: Math.max(root.flushedThroughLsn, settles) },
        );
        continue;
      }
      if (state === undefined) {
        // Dropped after this root's LSN (an index build holds it back): replay starts before the
        // drop and its frames name the table, so the root keeps the table as the previous root
        // had it, and its extents stay reachable until a root covers the drop. One no root has had
        // was made after the previous root, so all its rows are: its checkpoint is that root's
        // LSN, and replay gives it every row the frames before the drop delete.
        const kept = this.#root.tables.find((previous) => previous.tableId === def.id);
        entryGenerations.set(def.id, this.#rootGenerations.get(def.id) ?? 0);
        if (kept !== undefined) tables.push(withCatalogIndexes(kept, def, true));
        else tables.push(emptyTableRoot(def, 1, this.#root.globalLsn, 0));
        continue;
      }
      // First root to include the table: an empty group directory (nothing written).
      // It stays provisional here; #adoptTableRoots installs it after publication.
      const root: TableRoot = emptyTableRoot(
        def,
        state.nextRowId,
        Math.max(state.flushedThroughLsn, settles ?? 0),
        state.truncatedLsn ?? 0,
      );
      tables.push(root);
    }
    // Rollback/recovery retirement also applies to a dropped table retained by an older
    // catalog checkpoint. Its durable stub may still name staging already removed from the
    // live state. Never carry that staging into a root that retires its directory (R25).
    for (let at = 0; at < tables.length; at++) {
      const table = need(tables[at]);
      const removed = (staged: TableRoot["staged"][number]) =>
        drained.some((extent) => sameExtent(extent, staged.groups.extent));
      if (table.staged.some(removed))
        tables[at] = { ...table, staged: table.staged.filter((staged) => !removed(staged)) };
    }
    // The root agrees with its catalog (format/manifest.ts "Checkpoints and replay"): every table
    // root has every index its catalog entry has (review B3-p2b-4 D2).
    for (const table of tables) {
      const def = catalog.table(table.tableId);
      const has = new Set(
        [table.keyIndex, ...table.secondaryIndexes]
          .filter((index): index is IndexRoot => index !== null)
          .map((index) => index.indexId),
      );
      if (def?.indexes.some((index) => !has.has(index.id)) === true)
        throw new TypeError("A root's table must carry every index its catalog has");
    }
    // A table whose generation changed (a TRUNCATE this root is the first to carry): everything
    // the previous root's entry reached goes, derived from that exact installed entry (a flush,
    // merge or staging installed after the truncate was finalized is in it, #88 review).
    const replacedGenerations = new Set<number>();
    for (const table of tables) {
      const before = this.#root.tables.find((previous) => previous.tableId === table.tableId);
      if (before === undefined) continue;
      const was = this.#rootGenerations.get(table.tableId);
      if (was === undefined || was === entryGenerations.get(table.tableId)) continue;
      replacedGenerations.add(table.tableId);
      retireOnce(retired, await this.#tableExtents(before, publication));
    }
    // Indexes a table's previous root had and its new root lacks were dropped: their runs go.
    // (Found by the R25 delta test: they were left allocated and unreachable.)
    for (const table of tables) {
      const before = this.#root.tables.find((previous) => previous.tableId === table.tableId);
      if (before === undefined || before === table || replacedGenerations.has(table.tableId))
        continue;
      const kept = new Set(
        [table.keyIndex, ...table.secondaryIndexes]
          .filter((index): index is IndexRoot => index !== null)
          .map((index) => index.indexId),
      );
      for (const index of [before.keyIndex, ...before.secondaryIndexes])
        if (index !== null && !kept.has(index.indexId)) {
          // Once per extent: a merge of this index that cancelled every entry (no output) already
          // retires these inputs (#86 r3 review: retired twice, the extent sink refused it).
          retireOnce(retired, index.runs.map(runExtent));
          const runs = index.runs;
          this.#holdRelease(
            () => {
              this.#dropRunReaders(runs);
            },
            () => this.#runReaderBytes(runs),
            "resident",
          );
        }
    }
    // Tables the previous root had and this one lacks were dropped: retire everything they reach.
    for (const previous of this.#root.tables)
      if (!tables.some((table) => table.tableId === previous.tableId))
        retireOnce(retired, await this.#tableExtents(previous, publication));
    // What no retry can need stays out of the root (format/ledger.ts "Durability and bounds").
    this.ledger.prune(this.#now());
    const clients = this.ledger.checkpoint().flatMap((entry) => {
      const outcomes = entry.outcomes.filter((outcome) => outcome.lsn <= globalLsn);
      // Clients kept in memory only for transient end markers carry no durable state.
      if (entry.resolvedThrough === 0 && outcomes.length === 0) return [];
      return [{ ...entry, outcomes }];
    });
    const next: ManifestRoot = {
      formatVersion: MANIFEST_FORMAT_VERSION,
      databaseId: this.#root.databaseId,
      fts,
      sequence: this.#root.sequence + 1,
      epoch: this.#session.epoch,
      log: incarnation ?? this.#root.log,
      globalLsn,
      catalogVersion: catalog.version,
      catalog: catalogRef,
      nextTableId: catalog.counters.nextTableId,
      sequences: this.sequences
        .checkpoint(globalLsn)
        .filter((entry) => catalog.sequence(entry.sequenceId) !== undefined),
      tables,
      clients,
      // Replaced by the publication's prepared list (`#listed`) before it is encoded.
      extentList: this.#root.extentList,
    };
    // A table this root changes and leaves out was dropped while the root was prepared: the
    // publication's output would be reachable from no root (access/write-path.ts
    // `ExtentDeltaSink`: a new root reaches every extent it adds). Declined before anything
    // records this root.
    for (const tableId of changed.keys())
      if (!tables.some((table) => table.tableId === tableId)) {
        this.maintenance.rootOwnersDropped += 1;
        return "dropped";
      }
    if (ftsThrough > this.#ftsCoveredLsn) this.#ftsCoveredBy.set(next, ftsThrough);
    if (settled.size > 0) this.#settles.set(next, settled.size);
    if (drained.length > 0) this.#drainedBy.set(next, drained);
    this.#carriersBy.set(next, { states: entryStates, generations: entryGenerations });
    return next;
  }

  /**
   * `root` with the extent list its publication prepared (ruling R25): the list is prepared once
   * the root's contents are fixed, and the root is encoded with it. What `#settles` holds for the
   * root moves to the listed one.
   */
  async #listed(
    root: ManifestRoot,
    prepare: (sequence: number) => Promise<ExtentList>,
    publication: DeltaPublication,
  ): Promise<ManifestRoot> {
    await publication.prepareFtsRetirements(
      this.#space,
      root,
      manifestReader(this.#metadata, this.#metadataBudget),
      this.#metadataBudget,
      this.#commitAbort.signal,
    );
    return this.#carryRootTracking(root, {
      ...root,
      extentList: await prepare(root.sequence),
    });
  }

  /** Root overlays retain the provisional bookkeeping until the exact installed root adopts it. */
  #carryRootTracking(root: ManifestRoot, next: ManifestRoot): ManifestRoot {
    const ftsCovered = this.#ftsCoveredBy.get(root);
    if (ftsCovered !== undefined) this.#ftsCoveredBy.set(next, ftsCovered);
    const settles = this.#settles.get(root);
    if (settles !== undefined) this.#settles.set(next, settles);
    const drained = this.#drainedBy.get(root);
    if (drained !== undefined) this.#drainedBy.set(next, drained);
    const carried = this.#carriersBy.get(root);
    if (carried !== undefined) this.#carriersBy.set(next, carried);
    return next;
  }

  /** Metadata bytes charged now for retirement walks' inventories (`#tableExtents`). */
  retirementInventoryBytes = 0;

  /**
   * Every extent one table of the current root reaches (a dropped or truncated table's
   * retirement). The inventory grows with the table's extent count, so each entry is charged to
   * the metadata budget for the life of `publication` (#88 review: it was uncharged); a refusal is
   * the publication's metadata retry.
   */
  async #tableExtents(table: TableRoot, publication: DeltaPublication): Promise<ExtentRef[]> {
    const single: ManifestRoot = { ...this.#root, tables: [table] };
    const extents: ExtentRef[] = [];
    const seen = new Set<number>();
    let charged = 0;
    publication.holdUntilSettled(() => {
      this.#chargeMetadata(-charged);
      this.retirementInventoryBytes -= charged;
    });
    // Use the worker deadline across tables, publications and prior exec/write work.
    // A cached metadata promise is not a task boundary.
    // Through the metadata budget: a refused read is retried after growth (the publication runs
    // in the metadata retry), never a ReadDeniedError on an idle writer's retired forecasts.
    for await (const reached of walkReachable(
      single,
      manifestReader(this.#metadata, this.#metadataBudget),
      {
        skipCatalog: true,
      },
    )) {
      this.#check();
      this.#signal?.throwIfAborted();
      if (taskClock.due()) {
        await yieldTask();
        this.#check();
        this.#signal?.throwIfAborted();
      }
      // The table's own structures only: not the catalog, nor the root's extent list pages.
      if (reached.tableId === null) continue;
      const extent = "extent" in reached.ref ? reached.ref.extent : reached.ref;
      // Extents of one space never overlap: the offset names one.
      if (!seen.has(extent.offset)) {
        this.#chargeMetadata(RETIREMENT_ENTRY_BYTES);
        charged += RETIREMENT_ENTRY_BYTES;
        this.retirementInventoryBytes += RETIREMENT_ENTRY_BYTES;
        seen.add(extent.offset);
        extents.push(extent);
      }
    }
    return extents;
  }
}

/**
 * Whether `root` stores no committed rows as of its checkpoint, so every index is empty there: one
 * the root lacks can be added with no runs, and replay gives later rows their entries. No pending
 * record need settle it: a TRUNCATE's empty storage is in a root held below the truncate, by
 * another table's index build, before the indexes logged with it are, and its checkpoint, just
 * below the truncate, covers those logged earlier.
 */
function hasNoRows(root: TableRoot): boolean {
  return root.groupCount === 0;
}

/** `root` and an index root with no runs for each index of `def` it lacks. */
function withEmptyIndexes(root: TableRoot, def: TableDef): TableRoot {
  const keyIndex = root.keyIndex ?? indexRoot(def, def.primaryKey, new Map());
  const has = new Set([keyIndex, ...root.secondaryIndexes].map((index) => index?.indexId));
  const missing = def.indexes.filter(({ id }) => id !== def.primaryKey && !has.has(id));
  if (keyIndex === root.keyIndex && missing.length === 0) return root;
  const added = missing.map((index) => need(indexRoot(def, index.id, new Map())));
  return { ...root, keyIndex, secondaryIndexes: [...root.secondaryIndexes, ...added] };
}

/**
 * `root` with exactly the index roots `def` (the publishing root's catalog) has: dropped ones
 * leave. With `addBuilt`, an index the root lacks is added with no runs; only for a table quiet
 * at the selected cut. Later rows retain their index deltas above that build checkpoint.
 */
function withCatalogIndexes(root: TableRoot, def: TableDef, addBuilt = false): TableRoot {
  const ids = new Set(def.indexes.map((index) => index.id));
  const kept = {
    ...root,
    keyIndex: root.keyIndex !== null && !ids.has(root.keyIndex.indexId) ? null : root.keyIndex,
    secondaryIndexes: root.secondaryIndexes.filter((index) => ids.has(index.indexId)),
  };
  const { keyIndex, secondaryIndexes } = addBuilt ? withEmptyIndexes(kept, def) : kept;
  // Unchanged only if every index root is the same one (review B3-p2b-4 D2: a drop and a create
  // of the same count is a change).
  if (
    root.schemaVersion === def.schemaVersion &&
    keyIndex === root.keyIndex &&
    secondaryIndexes.length === root.secondaryIndexes.length &&
    secondaryIndexes.every((index, k) => index === root.secondaryIndexes[k])
  )
    return root;
  return { ...root, schemaVersion: def.schemaVersion, keyIndex, secondaryIndexes };
}

/**
 * No unpublished data: no rows, index entries or deletions outside published memtables and the
 * folded bitmaps. Every frame of the table so far is in its published state.
 */
/**
 * A table view and the views TRUNCATEs replaced, which a write state's readers may still reach
 * through `replaced` (state.ts `resolveTableView`): the state holds each one's directory.
 */
function* linkedViews(view: TableView): Generator<TableView> {
  for (
    let current: TableView | undefined = view;
    current !== undefined;
    current = current.replaced?.view
  )
    yield current;
}

interface FlushBatchEntry {
  readonly state: TableState;
  readonly set: readonly Memtable[];
  readonly through: number;
}

const FLUSH_BATCH_MAX_TABLES = 64;
const FLUSH_BATCH_MAX_BYTES = 16 * 1024 * 1024;

/**
 * The build of `indexId` whose runs are in the table's view but in no root yet, unless its memtable
 * is in `flushing`: a root another publication makes must leave those runs out.
 */
function unpublishedBuild(
  view: TableView,
  indexId: number,
  flushing: readonly Memtable[] = [],
): IndexBuild | null {
  for (const memtable of view.memtables)
    if (memtable.built?.indexId === indexId && !flushing.includes(memtable)) return memtable.built;
  return null;
}

/** `runs` with those of every unpublished build among `memtables`: what the table's readers use. */
function withBuiltRuns(
  runs: Map<number, readonly RunRef[]>,
  memtables: readonly Memtable[],
): Map<number, readonly RunRef[]> {
  for (const { built } of memtables)
    if (built !== null)
      runs.set(built.indexId, [...(runs.get(built.indexId) ?? []), ...built.runs]);
  return runs;
}

function memtableSetBytes(set: readonly Memtable[]): number {
  let bytes = 0;
  for (const memtable of set) bytes += memtable.bytes;
  return bytes;
}

function isFlushBatchFundingRefusal(error: unknown): boolean {
  return (
    isBudgetRefusal(error) ||
    error instanceof MetadataAllocationTooLargeError ||
    error instanceof MemoryAdmissionError ||
    error instanceof MemtableMemoryError
  );
}

function quietTable(state: TableState): boolean {
  return !(
    state.view.memtables.some(
      (memtable) =>
        memtable.state !== "published" &&
        (memtable.rowCount > 0 ||
          memtable.built !== null ||
          hasDeltaEntries(memtable) ||
          memtable.deletions.size > 0),
    ) ||
    [...state.view.groupDeletes.byGroup.values()].some((positions) =>
      [...positions.values()].some((seq) => seq > state.view.foldedThrough),
    ) ||
    [...state.view.groupSources.values()].some((source) =>
      [...source.deletions.values()].some((seq) => seq > state.view.foldedThrough),
    )
  );
}

/** `runs`, oldest first, newest first: each run's continuation pieces stay after its first. */
function newestFirst(runs: readonly RunRef[]): RunRef[] {
  const groups: RunRef[][] = [];
  for (const run of runs)
    if (run.continues === true && groups.length > 0) need(groups[groups.length - 1]).push(run);
    else groups.push([run]);
  return groups.reverse().flat();
}

/**
 * The extents a staged group directory occupies, each named once: its index's, then its pages'.
 * The pages one `writeGroupDirectory` call writes share one extent, so a directory of two or more
 * pages names that extent once per page. A staging's directory is released whole by the next
 * staging or by its fold, and a publication releases each extent once (ruling R25).
 */
function directoryExtents(index: BlobRef, pages: readonly GroupPageEntry[]): ExtentRef[] {
  const out: ExtentRef[] = [index.extent];
  const named = new Set<number>([index.extent.offset]);
  for (const page of pages)
    if (!named.has(page.ref.extent.offset)) {
      named.add(page.ref.extent.offset);
      out.push(page.ref.extent);
    }
  return out;
}

/** Adds `extents` to a publication's retirements, each at most once. */
function retireOnce(retired: ExtentRef[], extents: readonly ExtentRef[]): void {
  const known = new Set(retired.map((extent) => extent.offset));
  for (const extent of extents)
    if (!known.has(extent.offset)) {
      known.add(extent.offset);
      retired.push(extent);
    }
}

/**
 * A table's root with nothing written: an empty group directory and no runs, in the storage the
 * TRUNCATE at `truncatedThroughLsn` made (0: none).
 */
function emptyTableRoot(
  def: TableDef,
  nextRowId: number,
  flushedThroughLsn: number,
  truncatedThroughLsn: number,
): TableRoot {
  return {
    tableId: def.id,
    schemaVersion: def.schemaVersion,
    nextRowId,
    flushedThroughLsn,
    truncatedThroughLsn,
    liveRowCount: 0,
    groups: EMPTY_DIRECTORY,
    groupCount: 0,
    staged: [],
    keyIndex: indexRoot(def, def.primaryKey, new Map()),
    secondaryIndexes: def.indexes
      .filter((index) => index.id !== def.primaryKey)
      .map((index) => indexRoot(def, index.id, new Map()))
      .filter((index): index is IndexRoot => index !== null),
    statistics: null,
  };
}

function indexRoot(
  def: TableDef,
  indexId: number | null,
  runs: ReadonlyMap<number, readonly RunRef[]>,
): IndexRoot | null {
  if (indexId === null) return null;
  const index = def.indexes.find((candidate) => candidate.id === indexId);
  if (index === undefined) return null;
  return {
    indexId,
    columnIds: index.columnIds,
    unique: index.unique,
    runs: runs.get(indexId) ?? [],
  };
}

function fixedWidth(type: TableDef["columns"][number]["type"]): number | null {
  switch (layoutOf(type)) {
    case "bool":
      return 1;
    case "i32":
    case "f32":
      return 4;
    case "f64":
    case "int64":
    case "decimal":
      return 8;
    case "fixed16":
    case "interval":
      return 16;
    case "varlen":
      return null;
  }
}

function replayEffect(effect: BodyEffect): Effect {
  switch (effect.kind) {
    case "createTable":
      return { kind: "createTable", tableId: effect.tableId };
    case "alterTable":
      return { kind: "alterTable", tableId: effect.tableId, schemaVersion: effect.schemaVersion };
    case "dropTable":
      return { kind: "dropTable", tableId: effect.tableId };
    case "catalog":
      return { kind: "catalog" };
    case "ftsMutation":
      return effect;
    case "fts":
      return { kind: "fts" };
    case "sequence":
      return { kind: "sequence" };
    case "rows":
      return {
        kind: "rows",
        tableId: effect.tableId,
        schemaVersion: effect.schemaVersion,
        stableIds:
          (effect.inserts === null || effect.inserts.columnIds !== undefined) &&
          (effect.deletes === null || effect.deletes.indexIds !== undefined),
      };
    case "publishedRows":
      return effect;
  }
}

function concat(parts: readonly Uint8Array[]): Uint8Array {
  const out = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
  let at = 0;
  for (const part of parts) {
    out.set(part, at);
    at += part.length;
  }
  return out;
}

async function readBlob(
  space: Space,
  ref: BlobRef,
  budget: ByteBudget,
  site?: string,
): Promise<Uint8Array> {
  const lease = await space.read([ref], { budget, ...(site === undefined ? {} : { site }) });
  try {
    return (lease.bytes[0] ?? new Uint8Array(0)).slice();
  } finally {
    lease.release();
  }
}

/** What a publication is (tests and diagnostics). */
export type PublicationKind =
  "initial" | "flush" | "merge" | "recycle" | "idle" | "stage" | "fts" | "compact";

/**
 * A memtable whose flush is due once its rows are committed: frozen, or staged (its flush folds
 * the staged group in).
 */
function awaitsFlush(memtable: Memtable): boolean {
  return memtable.state === "frozen" || memtable.state === "staged";
}

/**
 * The R25 sink failed (its `prepare` threw, or asked for what this build cannot do): the write
 * path fails rather than publish around storage's reachability record (access/write-path.ts
 * `ExtentDeltaSink`). A merge does not retry it.
 */
/**
 * A write-path invariant that does not hold (a programming error, never a user's input): the
 * write path fails with it, typed, instead of with the bare TypeError or RangeError that found it.
 */
export class WritePathInvariantError extends MinnowError {
  readonly code = "MINNOW_WRITE_PATH_INVARIANT";
  override readonly sqlState = "XX000";
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "WritePathInvariantError";
  }
}

/**
 * What a failed publication leaves as the write path's failure, whichever path ran it (the flush
 * loop, a log recycle, an idle publish, a spill, a merge): an error that already carries its
 * class (a SQLSTATE or a Minnow code, or a platform DOMException named by its class) is kept as
 * it is; a typed RangeError such as MetadataAllocationTooLargeError (53200) is a refusal, not a
 * bug (#86 r2 review). Anything else is an internal failure: WritePathInvariantError (XX000), the
 * original as its cause (#86 r3 review: a plain Error, a ReferenceError or a string rejection
 * passed through unclassified).
 */
function typedFailure(error: unknown): Error {
  const typed = error as { sqlState?: unknown; code?: unknown } | null;
  if (typeof typed?.sqlState === "string" || typeof typed?.code === "string") return error as Error;
  if (typeof DOMException !== "undefined" && error instanceof DOMException) return error;
  return new WritePathInvariantError(error instanceof Error ? error.message : String(error), {
    cause: error,
  });
}

export class ExtentSinkError extends Error {
  readonly code = "MINNOW_EXTENT_SINK";
  constructor(cause: unknown) {
    super("The extent-list sink refused a publication", { cause });
    this.name = "ExtentSinkError";
  }
}

/**
 * One publication attempt's R25 conversation with the sink (access/write-path.ts
 * `ExtentDeltaSink`): `prepare`, then `publish`, then `settle` in the publication's `finally`,
 * after the publisher installed what it published: it commits an attempt whose root is durable
 * and aborts any other (admission, encoding, a refused or rejected publish, close). A durable
 * publication is a fact (review B3-p2b-4 D1): it is installed before the sink hears of it, and
 * a sink that throws from `commit` or `abort` fails the write path (`fail`, with
 * `ExtentSinkError`) without undoing the install, retrying, or skipping the publisher's cleanup.
 */
/**
 * Labels of the pins a publication both funds before its switch and makes after it: one spelling
 * each, since a pin's charge depends on its label (`pinBytes`) and a mismatch would leave a
 * post-switch pin over its funding.
 */
const STATE_PIN = "current state";
/** The state pin a replay step may publish (a new memtable), prepaid before the step. */
const REPLAY_PIN_BYTES = pinBytes(STATE_PIN);

/** Read sites named on `ReadOptions.site` / `PeekOptions.site` (diagnostics and tests). */
export const READ_SITES = {
  /** A merge opening its input runs. */
  mergeRun: "merge run",
  /** A flush reading an older group's deletion bitmap. */
  flushBitmap: "flush bitmap",
} as const;
const repointPin = (tableId: number): string => `re-point t${String(tableId)}`;

/** Pre-switch funding for a publication's post-switch pins (`WritePathImpl.#fundPins`). */
interface PinFunding {
  readonly budget: ByteBudget;
  release(): void;
}

class DeltaPublication {
  /** Whether a reopen would find this publication's root, however `publish` ended. */
  rootWritten: "no" | "yes" | "unknown" = "no";
  #stagedSources: StagedExtents[] = [];
  #stagedCommitted: (() => void) | undefined;
  #retirementSpace: Space | undefined;
  #filteredFromInventory: RetirementInventory | undefined;
  #residentStaged:
    { retired: ExtentRef[]; start: number; count: number; bytes: number } | undefined;
  async retireStagedSources(
    sources: readonly StagedExtents[],
    signal: AbortSignal,
    committed?: () => void,
  ): Promise<void> {
    for (let i = 0; i < sources.length; i++) {
      if ((i & 127) === 0) {
        signal.throwIfAborted();
        if (taskClock.due()) await yieldTask();
        signal.throwIfAborted();
      }
      const source = sources[i];
      if (source === undefined || source.empty) continue;
      source.retain();
      this.#stagedSources.push(source);
    }
    if (committed !== undefined) {
      if (this.#stagedCommitted !== undefined)
        throw new Error("Staged retirement prefix supplied twice");
      this.#stagedCommitted = committed;
    }
  }

  /** Writers of finished index builds this publication's root names beside its own writer's. */
  readonly #adopted: ExtentWriter[] = [];
  adopt(writer: ExtentWriter): void {
    this.#adopted.push(writer);
  }

  /** What `writer` and the adopted ones wrote: one array while each fits one, else an inventory. */
  async #additions(writer: ExtentWriter): Promise<CapturedWriterExtents> {
    const own = await captureWriterExtents(writer, this.budget);
    if (this.#adopted.length === 0) return own;
    const parts = [own];
    const releaseParts = async () => {
      for (const part of parts.splice(0)) await part.release();
    };
    try {
      for (const adopted of this.#adopted)
        parts.push(await captureWriterExtents(adopted, this.budget));
      if (parts.every((part) => part.addedInventory === undefined)) {
        const added = parts.flatMap((part) => part.added);
        return { added, release: releaseParts };
      }
      const budget = this.budget;
      const combined = await need(this.space).prepareRetirements(
        (async function* () {
          for (const part of parts) yield* capturedWriterReferences(part, budget);
        })(),
        { budget },
      );
      await releaseParts();
      return { added: [], addedInventory: combined, release: () => combined.release() };
    } catch (error) {
      await releaseParts();
      throw error;
    }
  }

  #keeperAdditions: CapturedWriterExtents | undefined;
  #sinkAdditions: CapturedWriterExtents | undefined;
  #retirementInventory: RetirementInventory | undefined;
  // At most the old unclaimed root and the root replaced by preparation in one publication.
  // Pages stream later, once the NEW root's complete retained references are fixed.
  #ftsRetireHeads: BlobRef[] | undefined;
  #ftsInventory: RetirementInventory | undefined;
  retireFts(ref: BlobRef): void {
    if ((this.#ftsRetireHeads?.length ?? 0) >= 2)
      throw new Error("Too many FTS heads in one publication");
    if (this.#ftsRetireHeads === undefined) {
      if (!this.budget.allocate(512)) throw new ParseBudgetError(512);
      this.#ftsRetireHeads = [];
    }
    this.#ftsRetireHeads.push({
      extent: { offset: ref.extent.offset, length: ref.extent.length },
      offset: ref.offset,
      length: ref.length,
      checksum: ref.checksum,
    });
  }

  async prepareFtsRetirements(
    space: Space,
    root: ManifestRoot,
    reader: ManifestReader,
    budget: ByteBudget,
    signal: AbortSignal,
  ): Promise<void> {
    if (this.#ftsRetireHeads === undefined && this.#stagedSources.length === 0) return;
    if (this.#ftsInventory !== undefined) throw new Error("FTS retirement prepared twice");
    this.#retirementSpace = space;
    const heads = this.#ftsRetireHeads ?? [],
      staged = this.#stagedSources;
    async function* candidates() {
      for (const head of heads)
        for await (const event of walkFtsJournal(head, false, budget, space, signal))
          yield event.ref;
      for (const part of staged) yield* part.references(budget, { signal });
    }
    async function* retained() {
      for await (const event of walkReachable(root, reader, { concurrency: 1 })) {
        signal.throwIfAborted();
        yield "checksum" in event.ref ? event.ref : event.ref.extent;
      }
    }
    this.#ftsInventory = await space.prepareRetirements(candidates(), {
      budget,
      retained: retained(),
      signal,
    });
  }

  #attempt: number | null = null;
  #sequence = 0;
  #durable = false;
  /** The keeper holds a prepared list for the attempt; the sink was asked to prepare. */
  #listPrepared = false;
  #preparedList: ExtentList | null = null;
  #sinkAsked = false;

  constructor(
    readonly kind: PublicationKind,
    readonly sink: ExtentDeltaSink | null,
    /** Ruling R25: the write path's own extent list, carried by every root it publishes. */
    readonly lists: ExtentListKeeper,
    readonly nextAttempt: () => number,
    readonly afterPrepared: ((kind: PublicationKind, sequence: number) => void) | null,
    readonly fail: (error: ExtentSinkError) => void,
    readonly budget: ByteBudget,
    /** Needed by a publication that adopts writers (`adopt`). */
    readonly space: Space | null = null,
  ) {}

  /**
   * Prepares the attempt's extent list (its pages written into `writer`, the pages it replaces
   * added to `retired`) and returns it for the root; then tells the sink, if any, the attempt's
   * whole delta (the list pages included, so `added`/`released` stay exact for a full walk).
   */
  async prepare(
    sequence: number,
    writer: ExtentWriter,
    retired: ExtentRef[],
    inventory?: RetirementInventory,
  ): Promise<ExtentList> {
    if (inventory !== undefined && this.#ftsInventory !== undefined)
      throw new Error("Publication supplied two retirement inventories");
    // Preserve the existing small-array observer contract with a charged bounded fast path.
    // Larger ownership is always streamed; no extent-sized materialization is permitted.
    if (
      inventory === undefined &&
      this.#ftsRetireHeads === undefined &&
      this.#ftsInventory !== undefined &&
      this.#ftsInventory.count <= 64
    ) {
      const bytes = 256 + 256 * this.#ftsInventory.count;
      if (!this.budget.allocate(bytes)) throw new ParseBudgetError(bytes);
      const resident = { retired, start: retired.length, count: 0, bytes };
      this.#residentStaged = resident;
      const cursor = this.#ftsInventory.cursor({ budget: this.budget });
      try {
        while (await cursor.next()) {
          const offset = cursor.offset,
            length = cursor.length;
          if (retired.some((extent) => extent.offset === offset && extent.length === length))
            continue;
          retired.push({ offset, length });
          resident.count++;
        }
      } finally {
        await cursor.close();
      }
    }
    if (
      inventory === undefined &&
      this.#residentStaged === undefined &&
      this.#ftsInventory !== undefined &&
      this.#stagedSources.length > 0 &&
      retired.length > 0 &&
      this.#retirementSpace !== undefined
    ) {
      const oldInventory = this.#ftsInventory,
        budget = this.budget;
      const source = async function* () {
        const cursor = oldInventory.cursor({ budget });
        try {
          while (await cursor.next()) yield { offset: cursor.offset, length: cursor.length };
        } finally {
          await cursor.close();
        }
      };
      const filtered = await this.#retirementSpace.prepareRetirements(source(), {
        budget,
        retained: retired,
      });
      this.#ftsInventory = filtered;
      this.#filteredFromInventory = oldInventory;
    }
    if (this.#residentStaged === undefined) inventory ??= this.#ftsInventory;
    this.#retirementInventory = inventory;
    const attempt = this.nextAttempt();
    this.#attempt = attempt;
    this.#sequence = sequence;
    let prepared: ExtentDeltaResult;
    const additions = await this.#additions(writer);
    this.#keeperAdditions = additions;
    try {
      prepared = await this.lists.prepare(attempt, {
        added: additions.added,
        ...(additions.addedInventory === undefined
          ? {}
          : { addedInventory: additions.addedInventory }),
        released: retired,
        ...(inventory === undefined ? {} : { releasedInventory: inventory }),
        writer,
      });
    } catch (error) {
      // Only our keeper's internal admission request may retry, outside the provisional
      // writer and publication lock. A real external sink failure remains fatal below.
      if (error instanceof MetadataPressure) throw error;
      throw new ExtentSinkError(error); // settle() aborts the attempt
    }
    this.#listPrepared = true;
    this.#preparedList = prepared.list;
    // Retired by this publication like `released`: held under R8 (both durable roots and every
    // pin) before the space reuses them.
    for (const extent of prepared.retire) retired.push(extent);
    if (this.sink !== null) {
      // This allocation still belongs to internal preparation. Retry its pressure only
      // after unwinding; the observer has not been entered and must not hear abort.
      const additions = await this.#additions(writer);
      this.#sinkAdditions = additions;
      this.#sinkAsked = true;
      let result: ExtentDeltaResult | null;
      try {
        result = await this.sink.prepare(attempt, {
          added: additions.added,
          ...(additions.addedInventory === undefined
            ? {}
            : { addedInventory: additions.addedInventory }),
          released: retired,
          ...(inventory === undefined ? {} : { releasedInventory: inventory }),
          writer,
        });
      } catch (error) {
        throw new ExtentSinkError(error); // settle() aborts the attempt
      }
      if (result !== null) {
        if (result.pages.length > 0 || result.list.length > 0)
          throw new ExtentSinkError(
            new RangeError("The root's extent list is the write path's own (ruling R25)"),
          );
        for (const extent of result.retire) retired.push(extent);
      }
    }
    this.afterPrepared?.(this.kind, sequence);
    return prepared.list;
  }

  /** Publishes; a refused or rejected publish propagates (`settle` aborts the attempt). */
  async publish(
    space: Space,
    root: Uint8Array,
    writer: ExtentWriter,
    retired: readonly ExtentRef[],
  ): Promise<void> {
    if (this.#preparedList === null) throw new TypeError("Publish has no prepared extent list");
    await space.publish(root, {
      durableWrite: {
        attempting: () => {
          this.rootWritten = "unknown";
        },
        refused: () => {
          this.rootWritten = "no";
        },
        durable: () => {
          this.rootWritten = "yes";
        },
      },
      writers: [writer, ...this.#adopted],
      retired,
      ...(this.#retirementInventory === undefined
        ? {}
        : { retiredInventory: this.#retirementInventory }),
      list: this.#preparedList,
      budget: this.budget,
    });
    this.#durable = true;
  }

  /** Commits (durable) or aborts the attempt, once. Never throws: a sink failure fails the path. */
  /** Charges held for the life of this publication (a retirement walk's inventory). */
  #held: Array<() => void> = [];

  holdUntilSettled(release: () => void): void {
    this.#held.push(release);
  }

  async settle(): Promise<void> {
    try {
      this.#settle();
    } finally {
      const held = this.#held;
      this.#held = [];
      for (const release of held) release();
      this.#retirementInventory = undefined;
      const resident = this.#residentStaged;
      this.#residentStaged = undefined;
      if (resident !== undefined) {
        resident.retired.splice(resident.start, resident.count);
        this.budget.free(resident.bytes);
      }
      const committed = this.#stagedCommitted;
      this.#stagedCommitted = undefined;
      try {
        if (this.#durable) committed?.();
      } catch (error) {
        this.fail(new ExtentSinkError(error));
      }
      while (this.#stagedSources.length > 0) this.#stagedSources.pop()?.release();
      this.#retirementSpace = undefined;
      const keeperAdditions = this.#keeperAdditions,
        sinkAdditions = this.#sinkAdditions;
      this.#keeperAdditions = this.#sinkAdditions = undefined;
      for (const additions of [keeperAdditions, sinkAdditions])
        try {
          await additions?.release();
        } catch (error) {
          this.fail(new ExtentSinkError(error));
        }
      const inventory = this.#ftsInventory,
        previous = this.#filteredFromInventory;
      this.#ftsInventory = this.#filteredFromInventory = undefined;
      try {
        try {
          await inventory?.release();
        } finally {
          await previous?.release();
        }
      } catch (error) {
        this.fail(new ExtentSinkError(error));
      } finally {
        const charged = this.#ftsRetireHeads !== undefined;
        if (this.#ftsRetireHeads) this.#ftsRetireHeads.length = 0;
        this.#ftsRetireHeads = undefined;
        if (charged) this.budget.free(512);
      }
    }
  }
  #settle(): void {
    const attempt = this.#attempt;
    this.#attempt = null;
    if (attempt === null) return;
    const listPrepared = this.#listPrepared;
    const preparedList = this.#preparedList;
    const sinkAsked = this.#sinkAsked;
    this.#listPrepared = false;
    this.#preparedList = null;
    this.#sinkAsked = false;
    try {
      if (listPrepared) {
        if (this.#durable) {
          this.lists.commit(attempt, this.#sequence);
          if (preparedList === null) throw new TypeError("Installed root has no prepared list");
          // Every native publisher funds its root before publish; that root owns this
          // same array. Reopen already borrows it. Keep one reservation after install.
          this.lists.borrowCommittedList(preparedList);
        } else this.lists.abort(attempt);
      }
    } catch (error) {
      this.fail(new ExtentSinkError(error));
    }
    if (!sinkAsked || this.sink === null) return;
    try {
      if (this.#durable) this.sink.commit(attempt, this.#sequence);
      else this.sink.abort(attempt);
    } catch (error) {
      this.fail(new ExtentSinkError(error));
    }
  }
}

/** `openWritePath` (access/write-path.ts `OpenWritePath`). */
export async function openWritePath(input: OpenWritePathInput): Promise<WritePath> {
  return WritePathImpl.open(input);
}

/** A WAL table effect and its MCHG definition must name the same operation and identity. */
function decodeCatalogEffect(effect: BodyEffect): LoggedChange | null {
  if (
    effect.kind !== "catalog" &&
    effect.kind !== "createTable" &&
    effect.kind !== "dropTable" &&
    effect.kind !== "alterTable"
  )
    return null;
  const change = decodeLogged(effect.definition);
  if (
    (effect.kind === "createTable" &&
      (change.op !== "createTable" || change.table.id !== effect.tableId)) ||
    (effect.kind === "dropTable" &&
      (change.op !== "dropTable" || change.tableId !== effect.tableId)) ||
    (effect.kind === "alterTable" &&
      (change.op !== "alterTable" ||
        change.table.id !== effect.tableId ||
        change.table.schemaVersion !== effect.schemaVersion)) ||
    (effect.kind === "catalog" &&
      (change.op === "createTable" || change.op === "dropTable" || change.op === "alterTable"))
  )
    throw new LogCorruptionError("A catalog effect disagrees with its logged definition");
  return change;
}

/** What `checkIntegrity` keeps for its report and its own bookkeeping. */
const CHECK_REPORT_BYTES = 16 * 1024;
/** The first buffer for the tables' stored bytes: enough for most roots and directories. */
const CHECK_DATA_BYTES = 4 * 1024;
/** What temporary data leaves free in the store: a flush, a merge or two, and their metadata. */
const DISK_HEADROOM_BYTES = 64 * 1024 * 1024;

/**
 * Whether `error` proves that stored bytes are not what was written, so that a check reports it.
 * Any other says that the check could not go on (memory, a failed read, a lost owner, a defect):
 * it fails with that error, and says nothing of what it read.
 */
function isDamage(error: unknown): boolean {
  return (
    error instanceof StoreCorruptionError ||
    error instanceof PageCorruptionError ||
    error instanceof ManifestCorruptionError ||
    error instanceof IndexCorruptionError
  );
}

const REINDEX_EMPTY_RULES: TableRules = {
  check: () => null,
  generate: () => undefined,
};
