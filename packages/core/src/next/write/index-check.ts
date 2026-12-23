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
 * A sort that is refused its temporary space, or its memory for about a second, never fails the
 * check: the entries are then compared with their rows a batch at a time in index order
 * (`compareByRow`). That needs neither, and is as exact, but it can read a page once for every
 * batch that has a row in it.
 */
import type { IndexDef, TableDef } from "../access/catalog.js";
import type { MaybePromise } from "../access/key-index.js";
import { MEMORY_CHUNK_ROWS, type DeletionVector, type Segment } from "../access/snapshot.js";
import type { ByteBudget } from "../access/space.js";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import { ReadStepBoundaryError, type Grant, type MemoryGovernor } from "../memory/governor.js";
import { retryGuard } from "../memory/retry-guard.js";
import { MemoryAdmissionError } from "../memory-values.js";
import { ownedController } from "../signals.js";
import { StoreQuotaError } from "../storage-errors.js";
import { ReadDeniedError } from "../storage/extents.js";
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
/** How often, and how many times, refused memory is tried again (`tryRoom`). */
const ROOM_RETRY_MS = 20;
const ROOM_TRIES = 50;
/** What writing a piece needs beside it: an encoder's block index, fences and buffers. */
const WRITE_BYTES = 2 * 1024 * 1024;

export interface IndexCheckHost {
  readonly governor: Pick<MemoryGovernor, "admit">;
  /** The most a sort's piece holds in memory (engine.ts `indexBuildBytes`). */
  readonly pieceBytes: number;
  /** Throws once the write path has closed or failed. */
  check(): void;
  /** Sorted runs of entries, charged to `grant`, in extents that no root names. */
  startSort(grant: Grant): IndexBuild;
  /** Gives a sort's memory and extents back. */
  endSort(sort: IndexBuild): Promise<void>;
}

export interface IndexCheckInput {
  readonly snapshot: SnapshotImpl;
  readonly table: TableSnapshotImpl;
  readonly def: TableDef;
  readonly index: IndexDef;
  /** The check's own working memory: it waits for room between steps, holding little. */
  readonly grant: Grant;
  readonly signal: AbortSignal | undefined;
  /** Makes room in `grant`: `checkRoom`, unless the check holds a sort meanwhile (`sortRoom`). */
  readonly room?: Room;
}

type Room = (bytes: number, signal?: AbortSignal) => Promise<boolean>;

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
  return isBudgetRefusal(error) ||
    error instanceof MemtableMemoryError ||
    error instanceof MemoryAdmissionError ||
    error instanceof StoreQuotaError
    ? new SortRefusedError(error)
    : new IndexSortError(error);
}

/** Tries for room in `grant` for about a second, never in the governor's queue. */
async function tryRoom(grant: Grant, bytes: number, signal?: AbortSignal): Promise<boolean> {
  if ((await grant.reclaimRoom?.(bytes, signal)) === true) return true;
  for (let tries = 0; tries < ROOM_TRIES; tries++) {
    await new Promise((resolve) => setTimeout(resolve, ROOM_RETRY_MS));
    signal?.throwIfAborted();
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
    if (await tryRoom(grant, bytes, signal)) return true;
    throw new SortRefusedError(null);
  };

/**
 * Room in `grant` for the check itself. It waits its turn while the grant holds nothing. The
 * governor lets no request wait that does hold something, once only pinned memory is left: the
 * check then tries for a while, and is refused. That is a refusal, not a fault of what it reads.
 */
const checkRoom =
  (grant: Grant): Room =>
  async (bytes, signal) => {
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

async function makeRoom(input: IndexCheckInput, bytes: number): Promise<void> {
  const { grant, signal, room = checkRoom(grant) } = input;
  if (!(await room(roomAfter(grant, bytes), signal))) throw new ReadDeniedError(bytes);
}

/** Runs `work`, again each time room is made for what `grant` refused it. */
export async function withRoom<T>(
  grant: Grant,
  work: (budget: ByteBudget) => MaybePromise<T>,
  signal?: AbortSignal,
  room: Room = checkRoom(grant),
): Promise<T> {
  const guard = retryGuard("checkIntegrity room");
  for (;;) {
    signal?.throwIfAborted();
    try {
      const result = work(grant);
      return result instanceof Promise ? await result : result;
    } catch (error) {
      if (!(error instanceof ReadDeniedError) && !(error instanceof ParseBudgetError)) throw error;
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
  try {
    return await compareSorted(host, input);
  } catch (error) {
    if (!(error instanceof SortRefusedError)) throw error;
    // What ended the sort may have ended the check, or the write path, with it.
    input.signal?.throwIfAborted();
    host.check();
  }
  return await compareByRow(host, input);
}

const result = (expected: number, valid: number, orphans: number): IndexCheckResult => ({
  missing: Math.max(0, expected - valid),
  orphans: orphans + Math.max(0, valid - expected),
});

async function breathe(signal: AbortSignal | undefined): Promise<void> {
  signal?.throwIfAborted();
  if (!taskClock.due()) return;
  await yieldTask();
  signal?.throwIfAborted();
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

  static async open(host: IndexCheckHost, input: IndexCheckInput): Promise<IndexScan> {
    const { snapshot, table, index, grant, signal } = input;
    const reader = snapshot.index(table.tableId, index.id);
    const plan =
      index.kind === "ordered"
        ? reader.planRange({ lower: null, upper: null }, "asc")
        : reader.planProbe(new Uint8Array(0));
    const cursorGrant = await host.governor.admit({
      label: "checkIntegrity index scan",
      minimumBytes: plan.minimumBytes,
      spillable: false,
      ...(signal === undefined ? {} : { signal }),
    });
    let cursor: StreamingRangeCursor | null = null,
      charged = 0;
    const close = () => {
      if (charged > 0) grant.free(charged);
      charged = 0;
      cursor?.close();
      cursorGrant.close();
    };
    try {
      const opened = plan.open({
        budget: cursorGrant,
        signal: signal ?? ownedController().signal,
      });
      if (!(opened instanceof StreamingRangeCursor)) {
        opened.close();
        throw new TypeError("checkIntegrity expected a StreamingRangeCursor");
      }
      cursor = opened;
      const keyBytes = Math.max(2048, cursor.keyCapacity);
      const captureBytes = Math.max(256 * 1024, keyBytes);
      const scratch = SCAN_ENTRIES * 8 + (SCAN_ENTRIES + 1) * 4 + captureBytes + keyBytes;
      await withRoom(
        grant,
        (budget) => {
          if (!budget.allocate(scratch)) throw new ReadDeniedError(scratch);
        },
        signal,
        input.room,
      );
      charged = scratch;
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
    readonly signal: AbortSignal | undefined,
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
  input: IndexCheckInput,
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
  input: IndexCheckInput,
  columns: KeyColumns,
  visit: (vectors: readonly Vector[], ids: readonly number[]) => Promise<void>,
): Promise<void> {
  const { table, grant, signal, room } = input;
  let rows = SCAN_ENTRIES;
  for (const segment of table.segments) {
    signal?.throwIfAborted();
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
  input: IndexCheckInput,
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
async function openKeys({ grant, signal, room }: IndexCheckInput): Promise<KeyBatch> {
  const initial = 4096;
  return await withRoom(
    grant,
    (budget) => {
      try {
        return new KeyBatch(budget, undefined, initial);
      } catch (error) {
        if (error instanceof RangeError) throw new ReadDeniedError(initial + 4 * 65);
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

/** What an index's sort may hold in memory, and what it must be granted to begin. */
function sortBytes(host: IndexCheckHost, { table, index }: IndexCheckInput) {
  // Arrays grow by doubling, so an index that fits its piece never leaves memory.
  const wanted = Math.max(MIN_PIECE_BYTES, 3 * indexBytes(table, index.id));
  const pieceBytes = Math.min(host.pieceBytes, wanted);
  // A piece with its order; past the bound, what writes it; past a merge's fan-in, what merges.
  const minimumBytes =
    Math.ceil(1.5 * pieceBytes) +
    (wanted <= pieceBytes ? 0 : WRITE_BYTES) +
    (wanted <= pieceBytes * SORT_FAN_IN ? 0 : MERGE_FIXED_BYTES + SORT_FAN_IN * MERGE_INPUT_BYTES);
  return { pieceBytes, minimumBytes };
}

async function compareSorted(
  host: IndexCheckHost,
  input: IndexCheckInput,
): Promise<IndexCheckResult> {
  const { grant, signal } = input;
  const { pieceBytes, minimumBytes } = sortBytes(host, input);
  let scan: IndexScan | null = null,
    keys: KeyBatch | null = null,
    sortGrant: Grant | null = null;
  try {
    // First what it waits for as long as it takes, then the sort's memory.
    scan = await IndexScan.open(host, input);
    keys = await openKeys(input);
    sortGrant = await host.governor.admit({
      label: "checkIntegrity sort",
      minimumBytes: 0,
      spillable: true,
      ...(signal === undefined ? {} : { signal }),
    });
    await sortRoom(sortGrant)(minimumBytes, signal);
    // Holding that, it waits for nothing longer than the sort is worth.
    const room = sortRoom(grant);
    return await mergeSorted(host, { ...input, room }, { scan, keys, sortGrant, pieceBytes });
  } finally {
    keys?.close();
    scan?.close();
    sortGrant?.close();
    releaseUnused(grant);
  }
}

async function mergeSorted(
  host: IndexCheckHost,
  input: IndexCheckInput,
  held: {
    readonly scan: IndexScan;
    readonly keys: KeyBatch;
    readonly sortGrant: Grant;
    readonly pieceBytes: number;
  },
): Promise<IndexCheckResult> {
  const { def, index, signal } = input;
  const { scan, keys, sortGrant, pieceBytes } = held;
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
      signal?.throwIfAborted();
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
        signal: signal ?? ownedController().signal,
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
  const { table, def, index, grant, signal } = input;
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
  let scan: IndexScan | null = null,
    keys: KeyBatch | null = null;
  try {
    scan = await IndexScan.open(host, input);
    keys = await openKeys(input);
    const { bytes, offsets } = scan.capture;
    const batch = keys;
    for (;;) {
      signal?.throwIfAborted();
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
  } finally {
    keys?.close();
    scan?.close();
    releaseUnused(grant);
  }
}

function isNullAt(vector: Vector, row: number): boolean {
  if (vector.form === "constant") return !bit(vector.value.validity, 0);
  if (!bit(vector.validity, row)) return true;
  return vector.form === "dictionary" && !bit(vector.dictionary.validity, vector.codes[row] ?? 0);
}

function bit(validity: Uint32Array | null, at: number): boolean {
  return validity === null || (((validity[at >>> 5] ?? 0) >>> (at & 31)) & 1) === 1;
}
