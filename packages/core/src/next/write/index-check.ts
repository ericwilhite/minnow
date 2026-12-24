/**
 * Compares one index with the rows of its table (`checkIntegrity`), in work linear in their bytes.
 *
 * The rows say which entries the index must hold: one (key, row id) for each live row whose key
 * columns are all non-null. The index holds the entries its cursor yields. The two sets are equal
 * exactly when both, in (key, row id) order, are the same sequence, so the check is a sort-merge:
 *
 * - **Rows.** One pass in storage order, so each page of the key columns is read once. Each row's
 *   key is encoded again and fills the external sort an index build uses (write/index-build.ts):
 *   in memory up to its bound, then as sorted runs in extents that no root names.
 * - **Index.** One scan in key order. An entry that names no row, or is not above the one before
 *   it, is an orphan.
 * - **Merge.** Equal heads are one valid entry. An expected entry the index has passed is missing.
 *   An index entry the rows have passed (a deleted row, a null key, another key or row id) is an
 *   orphan. Keys are compared whole, byte by byte.
 *
 * While the rows come in the index's own order (serial keys), each full piece is compared with
 * what the index holds next and dropped: nothing is written. The first index entry below a piece
 * belongs to a later row, or to none, so from there on the pieces are kept until all rows are read.
 *
 * A sort starts only with memory that is free at once, and writes only while the store keeps room
 * for other writes beside it. One that is refused either never fails the check: the entries are
 * then compared with their rows a batch at a time in index order (`compareByRow`). That needs
 * neither, and is as exact, but it can read a page once for every batch that has a row in it.
 *
 * **Waiting.** The one request that queues in the governor is each comparison's first
 * (`openScan`): it funds the index's cursor, the row reads beside it and the sort together, and
 * names what the check keeps meanwhile. With that granted, nothing queues any more: whoever the
 * memory waits for may itself wait for what the check holds.
 *
 * **Giving way.** A comparison can run for as long as its index is large, and a commit that needs
 * the memory it holds would wait as long. Once a write has waited `WRITE_WAIT_MS`, a comparison
 * that sorts gives its sort up, and one that does not is refused, which ends the check.
 */
import type { IndexDef, TableDef } from "../access/catalog.js";
import type { IndexRangePlan, MaybePromise } from "../access/key-index.js";
import { MEMORY_CHUNK_ROWS, type DeletionVector, type Segment } from "../access/snapshot.js";
import type { ByteBudget } from "../access/space.js";
import { abortable } from "../exec/pipeline.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import { ReadStepBoundaryError, type Grant, type MemoryGovernor } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { StoreQuotaError } from "../storage-errors.js";
import type { StoreSession } from "../storage/contract.js";
import { ReadDeniedError } from "../storage/extents.js";
import { withDeadline } from "../storage/fence.js";
import { linkSignals, ownedController } from "../signals.js";
import { taskClock, yieldTask } from "../task.js";
import type { Vector } from "../vector/vector.js";
import { compareBytes } from "../vector/varlen.js";
import { MemtableMemoryError, need } from "./bytes.js";
import type { IndexBuild } from "./index-build.js";
import { IndexFill } from "./index-build.js";
import { MERGE_FIXED_BYTES, MERGE_INPUT_BYTES, runExtent, SortedRuns } from "./merge.js";
import { isBudgetRefusal } from "./memory-read.js";
import { StreamingRangeCursor, type KeyCapture } from "./range-cursor.js";
import { DeltaRangeInput, type RangeInput } from "./range-input.js";
import { readIndexedRows, readRowRoots } from "./rows.js";
import type { SnapshotImpl, TableSnapshotImpl } from "./view.js";

/** Rows a segment's locators address (access/snapshot.ts). */
const SEGMENT_ROWS = 65_536;
/** Index entries one cursor call captures. */
const SCAN_ENTRIES = 256;
/** What a scan captures of them, and the widest key it has room for without asking for more. */
const CAPTURE_BYTES = 256 * 1024;
const SCAN_KEY_BYTES = 2_048;
const SCAN_BYTES = SCAN_ENTRIES * 8 + (SCAN_ENTRIES + 1) * 4 + CAPTURE_BYTES + SCAN_KEY_BYTES;
/** What a key batch starts with: its bytes and its offsets. */
const KEY_BATCH_BYTES = 4_096;
const KEY_BATCH_CHARGE = KEY_BATCH_BYTES + 4 * 65;
/** What a chunk of rows may hold of its key columns, and the fewest rows it has whatever they do. */
const CHUNK_BYTES = 1024 * 1024;
const CHUNK_MIN_ROWS = 64;
/**
 * Pieces of one level merged into the next. More than an index's own runs: no query looks a key up
 * in each, the one pass over them holds a block of each, and entries are rewritten less.
 */
export const SORT_FAN_IN = 32;
/** The least a sort's piece holds, however small the index is. */
const MIN_PIECE_BYTES = 64 * 1024;
/** How often, and how many times, memory refused to a check under way is tried again (`tryRoom`). */
export const ROOM_RETRY_MS = 20;
const ROOM_TRIES = 50;
/** The same for a sort: the check can go on without it, sooner than after a long wait. */
export const SORT_ROOM_TRIES = 5;
/** How long a store may take to say what room it has. A browser's estimate may never come. */
export const ROOM_ANSWER_MS = 1_000;
/** How long a write may wait for memory before a comparison gives its own back (`besideWrites`). */
export const WRITE_WAIT_MS = 1_000;
/** What writing a piece needs beside it: an encoder's block index, fences and buffers. */
const WRITE_BYTES = 2 * 1024 * 1024;

export interface IndexCheckHost {
  readonly governor: Pick<MemoryGovernor, "admitGroup">;
  /** The most a sort's piece holds in memory (engine.ts `indexBuildBytes`). */
  readonly pieceBytes: number;
  /** Throws once the write path has closed or failed. */
  check(): void;
  /** Sorted runs of entries, charged to `grant`, in extents that no root names. */
  startSort(grant: Grant): IndexBuild;
  /** Gives a sort's memory and extents back. */
  endSort(sort: IndexBuild): Promise<void>;
  /** Whether the store has room for `bytes` of temporary data and for other writes beside them. */
  hasDiskRoom(bytes: number): Promise<boolean>;
  /** How long a write has waited for memory now; 0 when none waits. */
  writeWaitedMs(): number;
}

export interface IndexCheckInput {
  readonly snapshot: SnapshotImpl;
  readonly table: TableSnapshotImpl;
  readonly def: TableDef;
  readonly index: IndexDef;
  /**
   * All the memory the check holds while a comparison waits to begin. Not spillable: the governor
   * counts on a spillable grant to give its memory back, and would let others wait for it.
   */
  readonly kept: Grant;
  readonly signal: AbortSignal;
  /** What the sorts of one check share. */
  readonly sorts: SortState;
}

/** A comparison under way (`openScan`). */
interface Comparison extends IndexCheckInput {
  /**
   * Its working memory. It always has some allocated, so that the governor never lets a request of
   * it wait for memory another holder pins (`checkRoom`).
   */
  readonly grant: Grant;
  /** Makes room in `grant`: `checkRoom`, unless the check holds a sort meanwhile (`sortRoom`). */
  readonly room: Room;
}

export interface SortState {
  /** Whether a sort of this check was refused under way: no other is begun, or waited for. */
  refused: boolean;
  /** Whether the store is still asked for its room: not once it left the check waiting. */
  asksRoom: boolean;
}

/**
 * What the store says it can still hold: null when that is unknown (`StoreSession.estimateRoom`),
 * "late" when it has not said within `ROOM_ANSWER_MS`. Rejects once `signal` aborts.
 */
export async function roomOf(
  session: Pick<StoreSession, "estimateRoom">,
  signal: AbortSignal,
): Promise<number | null | "late"> {
  const asked = (async () => await session.estimateRoom?.())();
  const answer = await abortable(withDeadline(asked, ROOM_ANSWER_MS), signal);
  if (answer.kind === "deadline") return "late";
  const room = answer.kind === "opened" ? answer.fence : null;
  return typeof room === "number" && !Number.isNaN(room) ? room : null;
}

type Room = (bytes: number, signal: AbortSignal) => Promise<boolean>;

export interface IndexCheckResult {
  /** Entries the rows call for that the index does not hold. */
  readonly missing: number;
  /** Entries the index holds that the rows do not call for. */
  readonly orphans: number;
}

/** The sort could not have its memory or temporary space: compare without it. */
class SortRefusedError extends Error {
  constructor(cause: unknown) {
    super("An integrity check's sort was refused", { cause });
    this.name = "SortRefusedError";
  }
}

/** The sort failed in a way that says nothing about the index: the check fails with its cause. */
export class IndexSortError extends Error {
  constructor(cause: unknown) {
    super("An integrity check's sort failed", { cause });
    this.name = "IndexSortError";
  }
}

/** `error`, which ended a step of the sort's own, as what the check does about it. */
function sortError(error: unknown): Error {
  if (error instanceof SortRefusedError) return error;
  return isBudgetRefusal(error) ||
    error instanceof MemtableMemoryError ||
    error instanceof MemoryAdmissionError ||
    error instanceof StoreQuotaError
    ? new SortRefusedError(error)
    : new IndexSortError(error);
}

/** Tries for room in `grant` for a while, never in the governor's queue. */
async function tryRoom(
  grant: Grant,
  bytes: number,
  signal: AbortSignal,
  most = ROOM_TRIES,
): Promise<boolean> {
  if ((await grant.reclaimRoom?.(bytes, signal)) === true) return true;
  for (let tries = 0; tries < most; tries++) {
    await new Promise((resolve) => setTimeout(resolve, ROOM_RETRY_MS));
    signal.throwIfAborted();
    if (grant.tryGrow(Math.max(0, grant.allocated + bytes - grant.held))) return true;
  }
  return false;
}

/**
 * Room in `grant` for a check that sorts, or would. While a request waits in the governor's queue
 * no other grant may grow, so queueing for what only makes the check fast would fail or spill the
 * work beside it. The memory may be held for as long as a reader likes: then the sort is given up.
 */
const sortRoom =
  (grant: Grant): Room =>
  async (bytes, signal) => {
    if (await tryRoom(grant, bytes, signal, SORT_ROOM_TRIES)) return true;
    throw new SortRefusedError(null);
  };

/**
 * Room in `grant` for the check itself. The governor may ask others to spill for it, but refuses
 * it once only pinned memory is left, since `grant` holds something: the check then tries for a
 * while, and is refused. That is a refusal, not a fault of what it reads.
 */
const checkRoom =
  (grant: Grant): Room =>
  async (bytes, signal) => {
    if (grant.allocated === 0) throw new TypeError("A check's grant must hold what it waits with");
    try {
      return (await grant.makeRoom?.(bytes, signal)) ?? false;
    } catch (error) {
      if (!(error instanceof ReadStepBoundaryError)) throw error;
      return await tryRoom(grant, bytes, signal);
    }
  };

/**
 * The room to ask for once a step was refused `bytes`. When `grant` has that much free, the step
 * had used it by then and gave it back since: it needs both, and asking for `bytes` alone would
 * grant nothing new and refuse the step again, for ever.
 */
function roomAfter(grant: Grant, bytes: number): number {
  const free = grant.held - grant.allocated - grant.loaned;
  return bytes > free ? bytes : free + bytes;
}

async function makeRoom({ grant, signal, room }: Comparison, bytes: number): Promise<void> {
  if (!(await room(roomAfter(grant, bytes), signal))) throw new ReadDeniedError(bytes);
}

/** Runs `work`, again each time room is made for what `grant` refused it. */
export async function withRoom<T>(
  grant: Grant,
  work: (budget: ByteBudget) => MaybePromise<T>,
  signal: AbortSignal,
  room: Room = checkRoom(grant),
): Promise<T> {
  const guard = retryGuard("checkIntegrity room");
  for (;;) {
    signal.throwIfAborted();
    try {
      const result = work(grant);
      return result instanceof Promise ? await result : result;
    } catch (error) {
      if (!isBudgetRefusal(error)) throw error;
      guard.round(grant.held);
      if (!(await room(roomAfter(grant, error.bytes), signal))) throw error;
    }
  }
}

/** Compares `input.index` with its table's rows. A page that cannot be read throws its error. */
export async function checkIndex(
  host: IndexCheckHost,
  input: IndexCheckInput,
): Promise<IndexCheckResult> {
  if (!input.sorts.refused)
    try {
      const sorted = await compareSorted(host, input);
      if (sorted !== null) return sorted;
    } catch (error) {
      if (!(error instanceof SortRefusedError)) throw error;
      // What ended the sort may have ended the check, or the write path, with it.
      input.signal.throwIfAborted();
      host.check();
      input.sorts.refused = true;
    }
  return await compareByRow(host, input);
}

const result = (expected: number, valid: number, orphans: number): IndexCheckResult => ({
  missing: Math.max(0, expected - valid),
  orphans: orphans + Math.max(0, valid - expected),
});

async function breathe(signal: AbortSignal): Promise<void> {
  signal.throwIfAborted();
  if (!taskClock.due()) return;
  await yieldTask();
  signal.throwIfAborted();
}

/** Returns what `grant` holds and does not use. */
function releaseUnused(grant: Grant): void {
  grant.release(grant.held - grant.allocated - grant.loaned);
}

function dropRoot(segment: Segment | undefined): void {
  if (segment?.kind === "group" && "dropRoot" in segment)
    (segment as { dropRoot(): void }).dropRoot();
}

// ── The index's side ────────────────────────────────────────────────────────────────────────────

/** The index's entries in key order: each call captures up to `SCAN_ENTRIES` keys and locators. */
class IndexScan {
  readonly locators = new Float64Array(SCAN_ENTRIES);
  /** Entries that name no row of the table, or are not above the entry before them. */
  orphans = 0;
  readonly #previous: Uint8Array;
  #previousLength = -1;
  #previousRow = -1;

  private constructor(
    readonly table: TableSnapshotImpl,
    readonly cursor: StreamingRangeCursor,
    readonly capture: KeyCapture,
    readonly keyBytes: number,
    readonly close: () => void,
  ) {
    this.#previous = new Uint8Array(keyBytes);
  }

  /** Opens `plan` with `cursorGrant`, and what the scan captures with the comparison's memory. */
  static async open(
    { table, grant, signal, room }: Comparison,
    plan: IndexRangePlan,
    cursorGrant: Grant,
  ): Promise<IndexScan> {
    let cursor: StreamingRangeCursor | null = null,
      charged = 0;
    const close = () => {
      if (charged > 0) grant.free(charged);
      charged = 0;
      cursor?.close();
    };
    try {
      if (!grant.allocate(SCAN_BYTES)) throw new ReadDeniedError(SCAN_BYTES);
      charged = SCAN_BYTES;
      const opened = plan.open({
        budget: cursorGrant,
        signal,
      });
      if (!(opened instanceof StreamingRangeCursor)) {
        opened.close();
        throw new TypeError("checkIntegrity expected a StreamingRangeCursor");
      }
      cursor = opened;
      const keyBytes = Math.max(SCAN_KEY_BYTES, cursor.keyCapacity);
      const captureBytes = Math.max(CAPTURE_BYTES, keyBytes);
      const wider = captureBytes - CAPTURE_BYTES + keyBytes - SCAN_KEY_BYTES;
      if (wider > 0) {
        await withRoom(
          grant,
          (budget) => {
            if (!budget.allocate(wider)) throw new ReadDeniedError(wider);
          },
          signal,
          room,
        );
        charged += wider;
      }
      const capture: KeyCapture = {
        bytes: new Uint8Array(captureBytes),
        offsets: new Int32Array(SCAN_ENTRIES + 1),
        pos: 0,
        maxKeyBytes: keyBytes,
      };
      return new IndexScan(table, cursor, capture, keyBytes, close);
    } catch (error) {
      close();
      throw error;
    }
  }

  /** The next entries' count: 0 at the end. */
  next(): MaybePromise<number> {
    return this.cursor.nextWithKeys(this.locators, this.capture);
  }

  /** The row id of captured entry `k`, or null when it is an orphan, which it counts. */
  accept(k: number): number | null {
    const locator = this.locators[k] ?? 0;
    const segment = this.table.segments[Math.floor(locator / SEGMENT_ROWS)];
    const { bytes, offsets } = this.capture;
    const start = offsets[k] ?? 0,
      end = offsets[k + 1] ?? 0;
    if (segment !== undefined && locator >= 0 && locator % SEGMENT_ROWS < segment.rowCount) {
      const rowId = this.table.rowId(locator);
      const order =
        this.#previousLength < 0
          ? 1
          : compareBytes(bytes, start, end, this.#previous, 0, this.#previousLength) ||
            rowId - this.#previousRow;
      if (order > 0) {
        this.#previous.set(bytes.subarray(start, end));
        this.#previousLength = end - start;
        this.#previousRow = rowId;
        return rowId;
      }
    }
    this.orphans++;
    return null;
  }
}

/** Entries in (key, row id) order; `advance` moves to the first one too. */
type SortedEntries = Pick<RangeInput, "bytes" | "keyStart" | "keyEnd" | "rowId" | "advance">;

/** The merge: the index's entries against the expected ones, one stretch of these at a time. */
class EntryMerge {
  valid = 0;
  orphans = 0;
  #count = 0;
  /** The index entry the merge is at, and its row id (null before the first). */
  #at = -1;
  #rowId: number | null = null;
  #ended = false;

  constructor(
    readonly scan: IndexScan,
    readonly signal: AbortSignal,
  ) {}

  /** Moves to the index's next entry that names a row, in order. */
  async #advance(): Promise<void> {
    this.#rowId = null;
    for (;;) {
      while (++this.#at < this.#count)
        if ((this.#rowId = this.scan.accept(this.#at)) !== null) return;
      const next = this.scan.next();
      this.#count = next instanceof Promise ? await next : next;
      this.#at = -1;
      await breathe(this.signal);
      if (this.#count === 0) {
        this.#ended = true;
        return;
      }
    }
  }

  /** The same within the entries captured: false when they are used up. */
  #step(): boolean {
    while (++this.#at < this.#count)
      if ((this.#rowId = this.scan.accept(this.#at)) !== null) return true;
    this.#at--;
    this.#rowId = null;
    return false;
  }

  /**
   * Compares the index's next entries with `expected`. With `more` expected entries to come, which
   * may sort anywhere, it stops at an index entry below those left, and returns false.
   */
  async compare(expected: SortedEntries, more: boolean): Promise<boolean> {
    const { bytes, offsets } = this.scan.capture;
    let has = await expected.advance();
    for (let compared = 1; ; compared++) {
      if ((compared & 255) === 0) await breathe(this.signal);
      if (this.#rowId === null && !this.#ended && !this.#step()) await this.#advance();
      if (this.#ended || (!has && more)) return true;
      const order = !has
        ? 1
        : compareBytes(
            expected.bytes(),
            expected.keyStart(),
            expected.keyEnd(),
            bytes,
            offsets[this.#at] ?? 0,
            offsets[this.#at + 1] ?? 0,
          ) || expected.rowId - need(this.#rowId);
      if (order > 0) {
        if (more) return false;
        this.orphans++;
        this.#rowId = null;
        continue;
      }
      if (order === 0) {
        this.valid++;
        this.#rowId = null;
      }
      const next = expected.advance();
      has = next instanceof Promise ? await next : next;
    }
  }
}

// ── The rows' side ──────────────────────────────────────────────────────────────────────────────

/** The index's key columns, as positions in the table's. */
class KeyColumns {
  readonly ids: ReadonlySet<number>;
  readonly positions: readonly number[];
  /** Whether no row can have a null key. */
  readonly required: boolean;

  constructor(def: TableDef, index: IndexDef) {
    this.ids = new Set(index.columnIds);
    this.positions = index.columnIds.map((columnId) => {
      const at = def.columns.findIndex((column) => column.id === columnId);
      if (at < 0)
        throw new RangeError(`Index "${index.name}" references missing column ${String(columnId)}`);
      return at;
    });
    this.required = this.positions.every((position) => def.columns[position]?.nullable === false);
  }

  hasNull(vectors: readonly Vector[], row: number): boolean {
    return this.positions.some((position) => isNullAt(need(vectors[position]), row));
  }
}

type KeyRows = Awaited<ReturnType<typeof readIndexedRows>>;

/** The key columns of `ids`, charged until the caller frees `charged`. */
async function readKeys(
  input: Comparison,
  columns: KeyColumns,
  ids: readonly number[],
): Promise<KeyRows> {
  const { table, grant, signal, room } = input;
  await withRoom(grant, (budget) => readRowRoots(table, ids, budget), signal, room);
  return await withRoom(
    grant,
    (budget) => readIndexedRows(table, ids, budget, columns.ids),
    signal,
    room,
  );
}

/** Every live row's key columns in storage order: a chunk never crosses a segment. */
async function eachLiveChunk(
  input: Comparison,
  columns: KeyColumns,
  visit: (vectors: readonly Vector[], ids: readonly number[]) => Promise<void>,
): Promise<void> {
  const { table, grant, signal, room } = input;
  let rows = SCAN_ENTRIES;
  for (const segment of table.segments) {
    signal.throwIfAborted();
    try {
      const deletions = await withRoom(grant, (budget) => segment.deletions(budget), signal, room);
      for (let position = 0; position < segment.rowCount;) {
        const ids: number[] = [];
        for (; position < segment.rowCount && ids.length < rows; position++) {
          if ((position & 4095) === 4095) await breathe(signal);
          if (deletions?.isDeleted(position) === true) continue;
          ids.push(table.rowId(segment.index * SEGMENT_ROWS + position));
        }
        if (ids.length === 0) break;
        const read = await readKeys(input, columns, ids);
        // The next chunk's rows, by what this one's held.
        rows = Math.floor(CHUNK_BYTES / Math.max(1, read.charged / ids.length));
        rows = Math.min(MEMORY_CHUNK_ROWS, Math.max(CHUNK_MIN_ROWS, rows));
        try {
          await visit(read.vectors, ids);
        } finally {
          grant.free(read.charged);
        }
        await breathe(signal);
      }
    } finally {
      dropRoot(segment);
      releaseUnused(grant);
    }
  }
}

/**
 * The index keys of the rows whose key columns are all non-null, a batch at a time: `visit` gets
 * the batch, the row of its first key (its keys are of consecutive rows) and the keys' count.
 * Returns the rows with a null key.
 */
async function eachKeyBatch(
  input: Comparison,
  columns: KeyColumns,
  keys: KeyBatch,
  vectors: readonly Vector[],
  rows: number,
  visit: (from: number, count: number) => MaybePromise<void>,
): Promise<number> {
  const { signal } = input;
  const key: KeyColumn[] = columns.positions.map((position) => ({
    vector: need(vectors[position]),
    direction: "asc",
    nulls: "first",
  }));
  let nulls = 0,
    end = 0;
  for (let at = 0; at < rows;) {
    if (at >= end) {
      if (!columns.required && columns.hasNull(vectors, at)) {
        nulls++;
        at++;
        continue;
      }
      end = at + 1;
      while (end < rows && (columns.required || !columns.hasNull(vectors, end))) end++;
    }
    const encoded = encodeKeyBatch("equality", key, { length: end, selection: null }, keys, at);
    if (!encoded.done && encoded.reason === "denied" && encoded.encoded === 0) {
      await makeRoom(input, encoded.requiredBytes);
      continue;
    }
    if (encoded.encoded === 0)
      throw new RangeError("Index integrity key encoding made no progress");
    const visited = visit(at, encoded.encoded);
    if (visited instanceof Promise) await visited;
    at += encoded.encoded;
    await breathe(signal);
  }
  return nulls;
}

/** A key batch of the check's own memory, once its first buffers are granted. */
async function openKeys({ grant, signal, room }: Comparison): Promise<KeyBatch> {
  return await withRoom(
    grant,
    (budget) => {
      try {
        return new KeyBatch(budget, undefined, KEY_BATCH_BYTES);
      } catch (error) {
        if (error instanceof RangeError) throw new ReadDeniedError(KEY_BATCH_CHARGE);
        throw error;
      }
    },
    signal,
    room,
  );
}

// ── The two comparisons ─────────────────────────────────────────────────────────────────────────

/** What the index's entries take in memory, about: its sort's need, when it is sound. */
function indexBytes(table: TableSnapshotImpl, indexId: number): number {
  const { runs, memtables } = table.tableView;
  let bytes = 0;
  const lists = [runs.get(indexId)];
  for (const { deltas, published } of memtables) {
    bytes += deltas.get(indexId)?.bytes ?? 0;
    lists.push(published?.runs.get(indexId));
  }
  // An entry's arrays in a key delta, beside its key.
  for (const run of lists.flatMap((list) => list ?? []))
    bytes += runExtent(run).length + 80 * run.entryCount;
  return bytes;
}

/** What an index's sort may hold in memory, what it must have to begin, and what it may write. */
function sortBytes(host: IndexCheckHost, { table, index }: IndexCheckInput) {
  const bytes = indexBytes(table, index.id);
  // Arrays grow by doubling, so an index that fits its piece never leaves memory.
  const wanted = Math.max(MIN_PIECE_BYTES, 3 * bytes);
  const pieceBytes = Math.min(host.pieceBytes, wanted);
  // A piece with its order; past the bound, what writes it; past a merge's fan-in, what merges.
  const minimumBytes =
    Math.ceil(1.5 * pieceBytes) +
    (wanted <= pieceBytes ? 0 : WRITE_BYTES) +
    (wanted <= pieceBytes * SORT_FAN_IN ? 0 : MERGE_FIXED_BYTES + SORT_FAN_IN * MERGE_INPUT_BYTES);
  return {
    pieceBytes,
    minimumBytes,
    // What the rows read beside it need: without it, the sort would be refused as soon as it began.
    besideBytes: Math.min(CHUNK_BYTES, bytes),
    // Its pieces, and the merge of them beside them.
    diskBytes: 2 * bytes,
  };
}

/** What a comparison holds beside `IndexCheckInput.kept`, all granted at once. */
interface Opened {
  readonly scan: IndexScan;
  readonly keys: KeyBatch;
  readonly input: Comparison;
  /** Nothing yet: what a sort may grow. */
  readonly sortGrant: Grant;
  close(): void;
}

/**
 * Opens the index's scan and a key batch. This may wait as long as other work holds the memory:
 * it asks for all of it at once, holding no more than it says (`holdings`).
 */
async function openScan(host: IndexCheckHost, input: IndexCheckInput): Promise<Opened> {
  const { snapshot, table, index, kept, signal } = input;
  const reader = snapshot.index(table.tableId, index.id);
  const plan =
    index.kind === "ordered"
      ? reader.planRange({ lower: null, upper: null }, "asc")
      : reader.planProbe(new Uint8Array(0));
  const grants = await host.governor.admitGroup({
    label: "checkIntegrity index scan",
    grants: [
      {
        label: "checkIntegrity index scan",
        minimumBytes: plan.minimumBytes,
        spillable: false,
      },
      {
        label: "checkIntegrity rows",
        minimumBytes: SCAN_BYTES + KEY_BATCH_CHARGE,
        spillable: true,
      },
      { label: "checkIntegrity sort", minimumBytes: 0, spillable: true },
    ],
    holdings: () => ({ grants: [kept], pins: () => snapshot.pinSet() }),
    signal,
  });
  const [cursorGrant, rows, sortGrant] = grants.map(need) as [Grant, Grant, Grant];
  // A check ends by itself: no caller can keep it waiting, and a sort refused memory gives up.
  sortGrant.takesIdle = true;
  let scan: IndexScan | null = null,
    keys: KeyBatch | null = null;
  const close = () => {
    keys?.close();
    scan?.close();
    for (const each of grants) each.close();
  };
  try {
    const opened: Comparison = { ...input, grant: rows, room: checkRoom(rows) };
    scan = await IndexScan.open(opened, plan, cursorGrant);
    keys = await openKeys(opened);
    return { scan, keys, input: opened, sortGrant, close };
  } catch (error) {
    close();
    throw error;
  }
}

/**
 * Runs a comparison, with a signal that aborts with `refusal` once a write has waited too long for
 * memory (see "Giving way").
 */
async function besideWrites<T>(
  host: IndexCheckHost,
  { signal, ...input }: Comparison,
  refusal: () => Error,
  work: (input: Comparison) => Promise<T>,
): Promise<T> {
  const way = ownedController();
  const linked = linkSignals([signal, way.signal]);
  const timer = setInterval(() => {
    if (host.writeWaitedMs() >= WRITE_WAIT_MS) way.abort(refusal());
  }, WRITE_WAIT_MS / 4);
  try {
    return await work({ ...input, signal: linked.signal });
  } finally {
    clearInterval(timer);
    linked.release();
  }
}

/** Null when the sort's memory is not free now: a wait for it could take longer than it saves. */
async function compareSorted(
  host: IndexCheckHost,
  input: IndexCheckInput,
): Promise<IndexCheckResult | null> {
  const { pieceBytes, minimumBytes, besideBytes, diskBytes } = sortBytes(host, input);
  const opened = await openScan(host, input);
  const { scan, keys, sortGrant } = opened;
  try {
    if (!sortGrant.tryGrow(minimumBytes + besideBytes)) return null;
    sortGrant.release(besideBytes);
    const room = sortRoom(opened.input.grant);
    return await besideWrites(
      host,
      { ...opened.input, room },
      () => new SortRefusedError(null),
      (comparison) =>
        mergeSorted(host, comparison, { scan, keys, sortGrant, pieceBytes, diskBytes }),
    );
  } finally {
    opened.close();
  }
}

async function mergeSorted(
  host: IndexCheckHost,
  input: Comparison,
  held: {
    readonly scan: IndexScan;
    readonly keys: KeyBatch;
    readonly sortGrant: Grant;
    readonly pieceBytes: number;
    readonly diskBytes: number;
  },
): Promise<IndexCheckResult> {
  const { def, index, signal } = input;
  const { scan, keys, sortGrant, pieceBytes, diskBytes } = held;
  const columns = new KeyColumns(def, index);
  /** The sort's own steps: whatever refuses one, the check goes on without the sort. */
  const sorting = async <T>(work: () => MaybePromise<T>): Promise<T> => {
    try {
      return await work();
    } catch (error) {
      throw sortError(error);
    }
  };
  const fill = new IndexFill(
    sortGrant,
    pieceBytes,
    () => host.startSort(sortGrant),
    (sort) => host.endSort(sort),
  );
  let expected = 0;
  try {
    const merge = new EntryMerge(scan, signal);
    const stopped = () => {
      signal.throwIfAborted();
      host.check();
    };
    /** The piece in memory is full, or the last one: compares it, or keeps it for later. */
    const endPiece = async (more: boolean): Promise<void> => {
      const { delta } = fill;
      if (fill.build === null) {
        const order = delta === null ? null : new DeltaRangeInput(delta, Infinity, ALL, 1, signal);
        try {
          await sorting(() => delta?.buildBulkOrderInSlices(stopped));
          if (await merge.compare(order ?? NOTHING, more)) {
            fill.clear();
            return;
          }
        } finally {
          order?.close();
        }
      }
      // Before the first piece, room for all of them; then for the next.
      if (!(await host.hasDiskRoom(fill.build === null ? diskBytes : pieceBytes)))
        throw new SortRefusedError(null);
      await sorting(() => fill.spill());
    };
    await eachLiveChunk(input, columns, async (vectors, ids) => {
      const nulls = await eachKeyBatch(input, columns, keys, vectors, ids.length, (from, count) => {
        const add = () =>
          fill.open().addUnorderedBatch(keys.writer.bytes, keys.offsets, count, ids, from, 0);
        if (fill.takes(count, keys.offsets[count] ?? 0)) {
          // A refusal is the sort's, thrown as one.
          try {
            add();
          } catch (error) {
            throw sortError(error);
          }
          return;
        }
        return endPiece(true).then(() => sorting(add));
      });
      expected += ids.length - nulls;
    });
    // In memory while no piece was kept: the last one is compared where it is.
    await endPiece(false);
    const { build } = fill;
    if (build !== null) {
      const runs = new SortedRuns({
        space: build.host.space,
        budget: sortGrant,
        runs: build.lists,
        signal,
      });
      try {
        await merge.compare(
          {
            bytes: () => runs.head.bytes,
            keyStart: () => runs.head.keyStart,
            keyEnd: () => runs.head.keyEnd,
            get rowId() {
              return runs.head.rowId;
            },
            advance: () => {
              const next = runs.advance();
              return next instanceof Promise ? sorting(() => next) : next;
            },
          },
          false,
        );
      } finally {
        runs.close();
      }
    }
    return result(expected, merge.valid, merge.orphans + scan.orphans);
  } finally {
    await fill.close();
  }
}

const ALL = { lower: null, upper: null };
const NOTHING: SortedEntries = {
  bytes: () => new Uint8Array(0),
  keyStart: () => 0,
  keyEnd: () => 0,
  rowId: 0,
  advance: () => false,
};

/** Without a sort: the rows are counted, then each index entry is compared with its row's key. */
async function compareByRow(
  host: IndexCheckHost,
  input: IndexCheckInput,
): Promise<IndexCheckResult> {
  // First: a wait for memory begins here, with none of the rows' held yet.
  const opened = await openScan(host, input);
  try {
    return await besideWrites(
      host,
      opened.input,
      () => new ReadDeniedError(opened.input.grant.held),
      (comparison) => compareRows(comparison, opened),
    );
  } finally {
    opened.close();
  }
}

async function compareRows(
  input: Comparison,
  { scan, keys: batch }: Pick<Opened, "scan" | "keys">,
): Promise<IndexCheckResult> {
  const { table, def, index, signal, grant } = input;
  const columns = new KeyColumns(def, index);
  let expected = 0,
    valid = 0,
    orphans = 0;
  if (columns.required) for (const segment of table.segments) expected += segment.liveRowCount;
  else
    await eachLiveChunk(input, columns, (vectors, ids) => {
      for (let row = 0; row < ids.length; row++) if (!columns.hasNull(vectors, row)) expected++;
      return Promise.resolve();
    });
  const { bytes, offsets } = scan.capture;
  for (;;) {
    signal.throwIfAborted();
    const next = scan.next();
    const count = next instanceof Promise ? await next : next;
    if (count === 0) break;
    const deletions = new Map<number, DeletionVector | null>();
    const ids: number[] = [];
    const entries: number[] = [];
    try {
      for (let k = 0; k < count; k++) {
        const rowId = scan.accept(k);
        if (rowId === null) continue;
        const locator = scan.locators[k] ?? 0;
        const segment = Math.floor(locator / SEGMENT_ROWS);
        let deleted = deletions.get(segment);
        if (deleted === undefined) {
          deleted = await withRoom(
            grant,
            (budget) => need(table.segments[segment]).deletions(budget),
            signal,
          );
          deletions.set(segment, deleted);
        }
        if (deleted?.isDeleted(locator % SEGMENT_ROWS) === true) {
          orphans++;
          continue;
        }
        ids.push(rowId);
        entries.push(k);
      }
      if (ids.length > 0) {
        const read = await readKeys(input, columns, ids);
        try {
          const nulls = await eachKeyBatch(
            input,
            columns,
            batch,
            read.vectors,
            ids.length,
            (from, encoded) => {
              for (let k = 0; k < encoded; k++) {
                const entry = need(entries[from + k]);
                const same = compareBytes(
                  batch.writer.bytes,
                  batch.offsets[k] ?? 0,
                  batch.offsets[k + 1] ?? 0,
                  bytes,
                  offsets[entry] ?? 0,
                  offsets[entry + 1] ?? 0,
                );
                if (same === 0) valid++;
                else orphans++;
              }
            },
          );
          // An index holds no entry of a null key.
          orphans += nulls;
        } finally {
          grant.free(read.charged);
        }
      }
    } finally {
      for (const segment of deletions.keys()) dropRoot(table.segments[segment]);
      releaseUnused(grant);
    }
    await breathe(signal);
  }
  return result(expected, valid, orphans + scan.orphans);
}

function isNullAt(vector: Vector, row: number): boolean {
  if (vector.form === "constant") return !bit(vector.value.validity, 0);
  if (!bit(vector.validity, row)) return true;
  return vector.form === "dictionary" && !bit(vector.dictionary.validity, vector.codes[row] ?? 0);
}

function bit(validity: Uint32Array | null, at: number): boolean {
  return validity === null || (((validity[at >>> 5] ?? 0) >>> (at & 31)) & 1) === 1;
}
