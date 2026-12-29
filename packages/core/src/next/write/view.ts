/**
 * Snapshots and their readers (access/snapshot.ts, access/key-index.ts) over a captured
 * `WriteState`: segments in locator order, deletion vectors, memory chunks (zero copy, or decoded
 * from the published group after a re-point), and index probes and ranges that resolve put and
 * tombstone entries across memtable deltas and durable runs under the view's bound.
 */
import { decodeDeletionBitmap } from "../format/deletion-bitmap.js";
import type { TaskWork } from "../task.js";
import { ParseBudgetError, decodeGroupRoot } from "../format/manifest-codec.js";
import { compareRunBound, runOutsideKeys, runOutsideRange } from "./run-bounds.js";
import { hashKey } from "./key-hashes.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { GroupRead } from "../page/group-read.js";
import { MarkTable } from "./mark-table.js";
import { markTablesPeak } from "./step-charge.js";
import { isBudgetRefusal, MemoryReads } from "./memory-read.js";
import { missingScalar, missingVector } from "./missing-value.js";
import { planIndexRange, prepareResidentIndexRange } from "./range-plan.js";
import { StreamingRangeCursor } from "./range-cursor.js";
import type { Held } from "../format/reachable.js";
import type { WaitingHoldings } from "../memory/governor.js";
import type { CatalogView, ColumnDef, IndexDef, TableDef } from "../access/catalog.js";
import {
  IndexUnavailableError,
  inKeyRange,
  prefixRange,
  type IndexCursor,
  type IndexReader,
  type IndexRangePlan,
  type ResidentIndexRangePlan,
  type KeyRange,
  type MaybePromise,
  type ProbeOutput,
  type ProbeResult,
  type ProbeResume,
} from "../access/key-index.js";
import {
  MAX_STATEMENTS,
  PENDING_BASE,
  PUBLISHED_RECIPE_BYTES,
  SnapshotReleasedError,
  UnknownTableError,
  wholeRecipeBytes,
  type ChunkOutput,
  type ChunkResult,
  type MemoryOutputNeed,
  type DeletionVector,
  type GroupSegment,
  type MemorySegment,
  type MemoryReadRequest,
  type MemoryReadContext,
  type MemoryReadHint,
  type MemoryReadSummary,
  type MemorySummaryRequest,
  type MemoryChunkStep,
  type PageSummary,
  type PortableChunk,
  type Segment,
  type Snapshot,
  type TableReadOptions,
  type TableSnapshot,
  type TableReadRecipe,
  type TableReadRecipeOptions,
} from "../access/snapshot.js";
import type { ByteBudget, SpacePin } from "../access/space.js";
import type {
  ColumnChunk as StoredChunk,
  GroupRef,
  GroupRoot,
  RunRef,
} from "../format/manifest.js";
import { isCompleteEqualityKey, type KeyBatch } from "../keys/key-encoding.js";
import { ChunkReader } from "../page/reader.js";
import type { ColumnStatistics } from "../types.js";
import { packLocator } from "../vector/locator.js";
import { allocateData } from "../vector/vector.js";
import type { FlatVector, Selection } from "../vector/vector.js";
import { compareBytes } from "../vector/varlen.js";
import { MEMORY_CHUNK_ROWS, type ColumnChunk as MemoryColumn } from "./columns.js";
import type { GroupDirectory } from "./groups.js";
import { groupRootOf, type Memtable } from "./memtable.js";
import type { KeyDelta } from "./key-hash.js";
import { MAX_KEY_BYTES, type RunEntry, type RunReader } from "./runs.js";
import {
  groupDeletedCount,
  groupDeletions,
  resolveTableView,
  type Shared,
  type TableView,
  type ViewPins,
  type WriteState,
} from "./state.js";
import { need, byteString } from "./bytes.js";

/**
 * What one segment wrapper (`GroupSegmentImpl`, `MemorySegmentImpl`) holds live, with its slot
 * in the view's segment array: about 220 bytes measured (512 wrappers, 18.3 MB
 * across 160 reads).
 */
export const SEGMENT_WRAPPER_BYTES = 256;

const settle = <T, R>(
  value: MaybePromise<T>,
  then: (value: T) => MaybePromise<R>,
): MaybePromise<R> => (value instanceof Promise ? value.then(then) : then(value));

// ── Deletion vectors ───────────────────────────────────────────────────────────────────────────

export class BitDeletions implements DeletionVector {
  readonly deletedCount: number;
  constructor(
    readonly bits: Uint32Array,
    count: number,
  ) {
    this.deletedCount = count;
  }

  isDeleted(position: number): boolean {
    return ((this.bits[position >>> 5] ?? 0) & (1 << (position & 31))) !== 0;
  }

  liveRows(from: number, length: number, input: Selection | null, out: Selection): void {
    const bits = this.bits;
    const outRows = out.rows;
    let count = 0;
    if (input !== null) {
      const inRows = input.rows;
      const total = input.count;
      for (let k = 0; k < total; k++) {
        const row = inRows[k] ?? 0;
        const pos = from + row;
        if (((bits[pos >>> 5] ?? 0) & (1 << (pos & 31))) === 0) outRows[count++] = row;
      }
      out.count = count;
      return;
    }
    let k = 0;
    const startBit = from & 31;
    if (startBit !== 0) {
      const prefix = Math.min(length, 32 - startBit);
      const word = bits[from >>> 5] ?? 0;
      if (word === 0) {
        for (; k < prefix; k++) outRows[count++] = k;
      } else if ((word | 0) !== -1) {
        for (; k < prefix; k++) if ((word & (1 << (startBit + k))) === 0) outRows[count++] = k;
      } else {
        k = prefix;
      }
    }
    while (k + 32 <= length) {
      const word = bits[(from + k) >>> 5] ?? 0;
      if (word === 0) {
        for (let b = 0; b < 32; b++) outRows[count++] = k + b;
      } else if ((word | 0) !== -1) {
        let live = ~word;
        while (live !== 0) {
          const lsb = live & -live;
          outRows[count++] = k + (31 - Math.clz32(lsb));
          live ^= lsb;
        }
      }
      k += 32;
    }
    if (k < length) {
      const word = bits[(from + k) >>> 5] ?? 0;
      const rem = length - k;
      if (word === 0) {
        for (let b = 0; b < rem; b++) outRows[count++] = k + b;
      } else if ((word | 0) !== -1) {
        for (let b = 0; b < rem; b++) if ((word & (1 << b)) === 0) outRows[count++] = k + b;
      }
    }
    out.count = count;
  }
}

function popcount32(x: number): number {
  let v = x - ((x >>> 1) & 0x55555555);
  v = (v & 0x33333333) + ((v >>> 2) & 0x33333333);
  return Math.imul((v + (v >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24;
}

function deletionVector(
  rows: number,
  base: Uint32Array | null,
  positions: readonly number[],
): BitDeletions | null {
  if (base === null && positions.length === 0) return null;
  const wordCount = Math.ceil(rows / 32);
  const bits = new Uint32Array(wordCount);
  if (base !== null) bits.set(base.subarray(0, wordCount));
  for (const position of positions) {
    if (position < rows)
      bits[position >>> 5] = (bits[position >>> 5] ?? 0) | (1 << (position & 31));
  }
  const rem = rows & 31;
  if (rem !== 0 && wordCount > 0)
    bits[wordCount - 1] = (bits[wordCount - 1] ?? 0) & ((1 << rem) - 1);
  let count = 0;
  for (let w = 0; w < wordCount; w++) {
    const word = bits[w] ?? 0;
    if (word !== 0) count += popcount32(word);
  }
  return count === 0 ? null : new BitDeletions(bits, count);
}

// ── Segments ───────────────────────────────────────────────────────────────────────────────────

function missingStatistics(column: ColumnDef | undefined, rows: number): ColumnStatistics {
  const missing = column?.missing;
  const valid =
    missing !== undefined &&
    missing !== null &&
    (missing.validity === null || ((missing.validity[0] ?? 0) & 1) !== 0);
  return { nullCount: valid ? 0 : rows, min: null, max: null, dictionarySize: null };
}

/**
 * One of these per stored group, so its own fields (private ones, and one for its private methods)
 * stay at 16 or fewer: V8 sizes a class's in-object room from its first few objects, and a
 * collection among those can leave none. Past 16 fields every later object is then a hash table,
 * 856 bytes where `SEGMENT_WRAPPER_BYTES` pays for 256 (view-segment-shape.test.ts).
 */
class GroupSegmentImpl implements GroupSegment {
  readonly rowCount: number;
  #group: GroupRef | null = null;
  #root: GroupRoot | null = null;
  #deleted: number | null = null;
  #closed = false;

  /**
   * Group `index` of `directory`, read from its columns (`group` decodes it on demand).
   * `portable`: the work of the portable export that reads it; null for an ordinary snapshot's.
   */
  constructor(
    readonly index: number,
    readonly directory: GroupDirectory,
    readonly view: TableSnapshotImpl,
    readonly portable: TaskWork | null = null,
  ) {
    this.rowCount = directory.rowCount(index);
  }

  /* eslint-disable @typescript-eslint/class-literal-property-style -- a field per object (above) */
  get kind(): "group" {
    return "group";
  }

  get staged(): false {
    return false;
  }
  /* eslint-enable @typescript-eslint/class-literal-property-style */

  get group(): GroupRef {
    return (this.#group ??= this.directory.get(this.index));
  }

  get liveRowCount(): number {
    this.view.snapshot.checkRead();
    if (this.#deleted === null) {
      const delta = groupDeletedCount(
        this.view.tableView,
        this.directory.groupId(this.index),
        this.view.snapshot.bound,
      );
      // The durable bitmap is in the group's live count; delta positions are not in it.
      this.#deleted = this.rowCount - this.directory.liveRows(this.index) + delta;
    }
    return this.rowCount - this.#deleted;
  }

  /** `budget` pays for a bitmap read (default: this view's budget). */
  deletions(budget: ByteBudget = this.view.budget): MaybePromise<DeletionVector | null> {
    this.view.snapshot.checkRead();
    const delta = groupDeletions(
      this.view.tableView,
      this.directory.groupId(this.index),
      this.view.snapshot.bound,
    );
    const ref = this.directory.deletions(this.index);
    if (ref === null) return deletionVector(this.rowCount, null, delta);
    if (this.portable !== null) return this.#portableDeletions(this.portable, ref, delta);
    // A scan passes its own budget, whose read bound includes the bitmap (read-bounds.ts).
    return settle(this.view.snapshot.shared.bitmap(ref, this.rowCount, budget), (bits) =>
      deletionVector(this.rowCount, bits, delta),
    );
  }

  async #portableDeletions(
    work: TaskWork,
    ref: import("../storage/extents.js").BlobRef,
    delta: number[],
  ): Promise<DeletionVector | null> {
    const lease = await this.view.snapshot.pages.read([ref], {
      budget: this.view.budget,
      retain: false,
      task: work,
      ...(work.signal === undefined ? {} : { signal: work.signal }),
    });
    try {
      this.view.snapshot.checkRead();
      return deletionVector(
        this.rowCount,
        decodeDeletionBitmap(need(lease.bytes[0]), this.rowCount),
        delta,
      );
    } finally {
      lease.release();
    }
  }

  /** The group root's read while it is in flight (concurrent first calls share it). */
  #pending: Promise<Held<GroupRoot>> | null = null;

  /**
   * The group root, through the write path's metadata reader (cached, synchronous on a hit). The
   * segment holds it, charged to `budget` (by default the table snapshot's), until its snapshot is
   * released.
   */
  root(budget: ByteBudget = this.view.budget): MaybePromise<GroupRoot> {
    this.view.snapshot.checkRead();
    if (this.#root !== null) return this.#root;
    const got =
      this.#pending ??
      (this.portable !== null
        ? this.#readPortableRoot(this.portable)
        : this.view.snapshot.shared.groupRoot(this.directory.root(this.index), budget));
    if (got instanceof Promise && this.#pending !== got) {
      this.#pending = got;
      // A failed read is not kept: concurrent callers share its rejection, and a later call
      // retries.
      got.catch(() => {
        if (this.#pending === got) this.#pending = null;
      });
    }
    return settle(got, (held) => {
      if (this.#closed || this.view.snapshot.released) {
        held.release();
        throw new SnapshotReleasedError();
      }
      if (this.#root === null) {
        this.#root = held.value;
        // Another segment's hold of the same root keeps it: this one holds nothing to drop.
        if (this.portable !== null || this.view.snapshot.hold(held, held.value))
          this.#heldRoot = held;
      }
      return this.#root;
    });
  }

  async #readPortableRoot(work: TaskWork): Promise<Held<GroupRoot>> {
    const lease = await this.view.snapshot.pages.read([this.directory.root(this.index)], {
      budget: this.view.budget,
      retain: false,
      task: work,
      ...(work.signal === undefined ? {} : { signal: work.signal }),
    });
    try {
      this.view.snapshot.checkRead();
      const parsed = decodeGroupRoot(need(lease.bytes[0]), this.view.budget);
      let released = false;
      return {
        value: parsed.value,
        release: () => {
          if (released) return;
          released = true;
          this.view.budget.free(parsed.charge);
        },
      };
    } finally {
      lease.release();
    }
  }

  /**
   * The root's charge: an ordinary one is held by the snapshot until it is released or `dropRoot`,
   * a portable one until `releaseRoot`.
   */
  #heldRoot: Held<GroupRoot> | null = null;

  /**
   * Gives up this segment's root and decoded group entry before the snapshot ends: a reader that
   * visits each segment once (replay's index build) keeps one group's, not every group's (about
   * 2.9 KB a group, 12.6 MB at 4,096 groups). A later `root()` reads again.
   */
  dropRoot(): void {
    if (this.portable !== null) {
      this.releaseRoot();
      return;
    }
    const held = this.#heldRoot;
    this.#heldRoot = null;
    this.#root = null;
    this.#pending = null;
    this.#group = null;
    if (held !== null) {
      this.view.snapshot.unhold(held, held.value);
      held.release();
    }
  }

  releaseRoot(): void {
    if (this.portable === null) return; // Ordinary callers retain their existing snapshot lifetime.
    this.#heldRoot?.release();
    this.#heldRoot = null;
    this.#root = null;
    this.#pending = null;
  }

  closePortable(): void {
    this.#closed = true;
    this.releaseRoot();
  }

  #requireRoot(): GroupRoot {
    this.view.snapshot.checkRead();
    if (this.#root === null) throw new TypeError("Call root() before reading a group's chunks");
    return this.#root;
  }

  chunk(columnId: number): StoredChunk | null {
    return this.#requireRoot().columns.find((chunk) => chunk.columnId === columnId) ?? null;
  }

  statistics(columnId: number): ColumnStatistics | null {
    const chunk = this.chunk(columnId);
    if (chunk === null) return missingStatistics(this.view.column(columnId), this.rowCount);
    return chunk.statistics;
  }

  pages(columnId: number): MaybePromise<readonly PageSummary[]> {
    return settle(this.root(), () => {
      const chunk = this.chunk(columnId);
      if (chunk === null)
        return [
          {
            firstRow: 0,
            rowCount: this.rowCount,
            ...missingStatistics(this.view.column(columnId), this.rowCount),
          },
        ];
      return settle(
        ChunkReader.open(this.view.snapshot.shared.space, chunk, { budget: this.view.budget }),
        (reader) => {
          const pages = reader.directory.pages.map((entry) => ({
            firstRow: entry.firstRow,
            rowCount: entry.rowCount,
            nullCount: entry.nullCount,
            min: entry.min,
            max: entry.max,
            dictionarySize: null,
          }));
          reader.close();
          return pages;
        },
      );
    });
  }
}

class MemorySegmentImpl implements MemorySegment {
  readonly kind = "memory" as const;
  readonly rowCount: number;
  /** The chunk index the reader currently borrows (−1: none). */
  borrowed = -1;
  #reads: MemoryReads | null = null;
  #retained: readonly MemoryColumn[] | null = null;
  #retainedChunk = -1;
  #retainedAll: ReadonlyArray<readonly MemoryColumn[]> | null = null;

  /** Borrows `chunk` (giving back the one it borrowed before) until the borrow ends or the
   * snapshot is released, which then ends it (`SnapshotImpl.noteBorrow`). */
  #borrow(chunk: number): void {
    this.memtable.borrow(chunk, this.borrowed);
    this.borrowed = chunk;
    this.view.snapshot.noteBorrow(this);
  }

  /** It holds a borrow or a retained chunk now. */
  get borrowing(): boolean {
    return this.borrowed >= 0 || this.#retained !== null || this.#retainedAll !== null;
  }

  /** Ends its retained chunk and its borrow (the snapshot is released). */
  endBorrow(): void {
    this.releaseResident();
    if (this.borrowed >= 0) {
      this.memtable.unborrow(this.borrowed);
      this.borrowed = -1;
    }
  }

  /** The rows this view sees in a chunk. */
  #rowsIn(chunk: number): number {
    return Math.min(MEMORY_CHUNK_ROWS, this.rowCount - chunk * MEMORY_CHUNK_ROWS);
  }

  #storedIndex(columnId: number): number {
    // The ordinary path keeps its O(1) lookup. Only a catalog-only ALTER needs remapping.
    return this.memtable.schemaVersion === this.view.schemaVersion
      ? this.view.columnIndex(columnId)
      : this.memtable.columns.findIndex((column) => column.id === columnId);
  }

  /** One or all existing owner-charged chunks. Never captures a flat view across append growth. */
  retainResident(chunk?: number): (() => void) | null {
    if (
      this.rowCount < 1 ||
      this.memtable.published !== null ||
      this.#retained !== null ||
      this.#retainedAll !== null
    )
      return null;
    if (chunk === undefined && this.rowCount > MEMORY_CHUNK_ROWS) {
      const chunkCount = Math.ceil(this.rowCount / MEMORY_CHUNK_ROWS);
      const all = new Array<readonly MemoryColumn[]>(chunkCount);
      for (let c = 0; c < chunkCount; c++) {
        all[c] = this.memtable.chunks.map((list) => need(list[c]));
      }
      for (let c = 0; c < chunkCount; c++) {
        this.memtable.borrow(c, -1);
      }
      this.view.snapshot.noteBorrow(this);
      this.#retainedAll = all;
      return () => this.releaseResident();
    }
    const index = chunk ?? 0;
    if (!Number.isSafeInteger(index) || index < 0 || index * MEMORY_CHUNK_ROWS >= this.rowCount)
      return null;
    const columns = this.memtable.chunks.map((list) => need(list[index]));
    this.#borrow(index);
    this.#retained = columns;
    this.#retainedChunk = index;
    return () => this.releaseResident();
  }
  releaseResident(): void {
    if (this.#retainedAll !== null) {
      const count = this.#retainedAll.length;
      this.#retainedAll = null;
      this.#reads?.invalidateHints();
      for (let c = 0; c < count; c++) this.memtable.unborrow(c);
      if (this.borrowed >= 0) {
        this.memtable.unborrow(this.borrowed);
        this.borrowed = -1;
      }
      this.view.snapshot.dropBorrow(this);
      return;
    }
    if (this.#retained === null) return;
    this.#retained = null;
    this.#retainedChunk = -1;
    this.#reads?.invalidateHints();
    if (this.borrowed >= 0) this.memtable.unborrow(this.borrowed);
    this.borrowed = -1;
    // Its borrow is over: the snapshot need not keep it (nor its table view) any longer.
    this.view.snapshot.dropBorrow(this);
  }

  #bounded(): MemoryReads {
    return (this.#reads ??= new MemoryReads({
      rowCount: this.rowCount,
      column: (id) => this.view.column(id),
      check: () => this.view.snapshot.checkRead(),
      publishedRoot: () => need(this.memtable.published).group.root,
      summary: (id, chunk) => {
        const stored = this.#storedIndex(id);
        if (stored < 0) return null;
        return (
          this.memtable.valueSummary(stored, chunk) ??
          this.memtable.measuredSummary(stored, chunk, this.#rowsIn(chunk))
        );
      },
      measured: (id, chunk, { max, sum }) => {
        const stored = this.#storedIndex(id);
        if (stored >= 0) this.memtable.keepMeasured(stored, chunk, this.#rowsIn(chunk), max, sum);
      },
      // Staged replay must remain lazy at open. The group's validated ID list, not
      // the current catalog used to construct its wrapper, owns physical membership.
      publishedMissing: (id) => missingScalar(need(this.view.column(id))),
      retained: (chunk) =>
        this.#retainedAll !== null
          ? chunk >= 0 && chunk < this.#retainedAll.length
          : chunk === this.#retainedChunk && this.#retained !== null,
      ...(this.memtable.schemaVersion === this.view.schemaVersion
        ? {}
        : {
            missing: (id: number) =>
              this.#storedIndex(id) >= 0 ? null : missingScalar(need(this.view.column(id))),
          }),
      resident: (columnId, chunk) => {
        const storedIndex = this.#storedIndex(columnId);
        const retained =
          this.#retainedAll !== null
            ? this.#retainedAll[chunk]?.[storedIndex]
            : chunk === this.#retainedChunk
              ? this.#retained?.[storedIndex]
              : undefined;
        if (retained)
          return retained.view(
            Math.min(MEMORY_CHUNK_ROWS, this.rowCount - chunk * MEMORY_CHUNK_ROWS),
          );
        if (this.memtable.published !== null) return null;
        const stored = this.memtable.chunks[storedIndex]?.[chunk];
        if (stored === undefined) throw new RangeError("A memtable chunk is missing");
        return stored.view(Math.min(MEMORY_CHUNK_ROWS, this.rowCount - chunk * MEMORY_CHUNK_ROWS));
      },
      watch: (close) => this.view.snapshot.watchCursor({ close }),
    }));
  }

  readHint(request: MemoryReadRequest, context: MemoryReadContext): MaybePromise<MemoryReadHint> {
    return this.#bounded().hint(request, context);
  }

  readSummary(
    request: MemorySummaryRequest,
    context: MemoryReadContext,
  ): MaybePromise<MemoryReadSummary | null> {
    return this.#bounded().summary(request, context);
  }

  sizingIdentity(): {
    readonly id: number;
    readonly epoch: number;
    readonly schema: number;
    readonly retained: boolean;
  } | null {
    if (this.memtable.published !== null) return null;
    const chunks = Math.ceil(this.rowCount / MEMORY_CHUNK_ROWS);
    let retained = false;
    if (this.#retainedAll !== null) {
      if (this.#retainedAll.length < chunks) return null;
      retained = true;
    } else if (this.#retained !== null) {
      if (chunks > 1 || this.#retainedChunk !== 0) return null;
      retained = true;
    }
    return {
      id: this.memtable.id,
      epoch: this.memtable.sizingEpoch,
      schema: tableDefId(this.view.def),
      retained,
    };
  }

  readRow(
    request: MemoryReadRequest,
    context: MemoryReadContext,
    prepare: (needs: readonly MemoryOutputNeed[]) => readonly ChunkOutput[],
  ): MaybePromise<readonly ChunkResult[] | null> {
    this.view.snapshot.checkRead();
    return this.#bounded().row(request, context, prepare);
  }

  constructor(
    readonly index: number,
    readonly memtable: Memtable,
    readonly view: TableSnapshotImpl,
  ) {
    this.rowCount = memtable.visibleRows(view.snapshot.bound);
  }

  get liveRowCount(): number {
    this.view.snapshot.checkRead();
    return (
      this.rowCount - this.memtable.deletions.countUnder(this.view.snapshot.bound, this.rowCount)
    );
  }

  deletions(): DeletionVector | null {
    this.view.snapshot.checkRead();
    const bound = this.view.snapshot.bound;
    if (this.memtable.deletions.countUnder(bound, this.rowCount) === 0) return null;
    const bits = new Uint32Array(Math.ceil(this.rowCount / 32));
    const count = this.memtable.deletions.fillBitsUnder(bits, this.rowCount, bound);
    return count === 0 ? null : new BitDeletions(bits, count);
  }

  statistics(): ColumnStatistics | null {
    this.view.snapshot.checkRead();
    return null;
  }

  pages(columnId: number): readonly PageSummary[] {
    this.view.snapshot.checkRead();
    const c = this.#storedIndex(columnId);
    if (c < 0)
      return [
        {
          firstRow: 0,
          rowCount: this.rowCount,
          ...missingStatistics(this.view.column(columnId), this.rowCount),
        },
      ];
    const out: PageSummary[] = [];
    for (let first = 0; first < this.rowCount; first += MEMORY_CHUNK_ROWS) {
      const rows = Math.min(MEMORY_CHUNK_ROWS, this.rowCount - first);
      const published = this.memtable.published;
      let nullCount = 0;
      if (published === null) {
        const chunk = this.memtable.chunks[c]?.[first / MEMORY_CHUNK_ROWS];
        const validity = chunk?.validity ?? null;
        if (validity !== null)
          for (let slot = 0; slot < rows; slot++)
            if (((validity[slot >>> 5] ?? 0) & (1 << (slot & 31))) === 0) nullCount += 1;
      } else nullCount = -1;
      out.push({
        firstRow: first,
        rowCount: rows,
        // After a re-point the per-chunk null count is unknown here: report the whole range as
        // possibly null (sound: it never prunes a chunk that has values).
        nullCount: nullCount < 0 ? 0 : nullCount,
        min: null,
        max: null,
        dictionarySize: null,
      });
    }
    return out;
  }

  portableChunk(columnId: number, chunk: number): MaybePromise<PortableChunk> {
    this.view.snapshot.checkRead();
    if (this.#retained !== null && chunk !== this.#retainedChunk)
      throw new RangeError("A point source recipe only retains its selected chunk");
    const first = chunk * MEMORY_CHUNK_ROWS;
    const length = Math.min(MEMORY_CHUNK_ROWS, this.rowCount - first);
    if (!(Number.isInteger(chunk) && chunk >= 0 && length > 0))
      throw new RangeError("Portable chunk outside segment");
    const columnIndex = this.#storedIndex(columnId);
    if (columnIndex < 0)
      return {
        kind: "resident",
        vector: missingVector(need(this.view.column(columnId)), length),
        firstRow: first,
      };
    const published = this.memtable.published;
    if (published === null) {
      this.#borrow(chunk);
      const stored = this.memtable.chunks[columnIndex]?.[chunk];
      if (stored === undefined) throw new RangeError("A memtable chunk is missing");
      return { kind: "resident", vector: stored.view(length), firstRow: first };
    }
    return settle(groupRootOf(published.groupRoot), (root) => {
      this.view.snapshot.checkRead();
      const stored = root.columns.find((candidate) => candidate.columnId === columnId);
      if (stored === undefined)
        return {
          kind: "resident",
          vector: missingVector(need(this.view.column(columnId)), length),
          firstRow: first,
        };
      return { kind: "stored", chunk: stored, firstRow: 0 };
    });
  }

  chunk(
    columnId: number,
    chunk: number,
    out: ChunkOutput,
    startRow = 0,
    step?: MemoryChunkStep,
  ): MaybePromise<ChunkResult> {
    this.view.snapshot.checkRead();
    if (step !== undefined) return this.#bounded().chunk(columnId, chunk, out, startRow, step);
    if (this.#retained !== null && chunk !== this.#retainedChunk)
      throw new RangeError("A point source recipe only retains its selected chunk");
    const first = chunk * MEMORY_CHUNK_ROWS;
    const length = Math.min(MEMORY_CHUNK_ROWS, this.rowCount - first);
    if (!(length > 0)) throw new RangeError(`Chunk ${String(chunk)} is outside the segment`);
    if (!(Number.isInteger(startRow) && startRow >= 0 && startRow < length))
      throw new RangeError("startRow is outside the chunk");
    const columnIndex = this.#storedIndex(columnId);
    if (columnIndex < 0)
      return {
        vector: missingVector(need(this.view.column(columnId)), length),
        firstRow: 0,
        rowCount: length,
        complete: true,
        reason: null,
      };
    const published = this.memtable.published;
    if (published === null) {
      // One borrowed chunk per segment, charged to the write path until the borrow ends.
      this.#borrow(chunk);
      const c = columnIndex;
      const stored = this.memtable.chunks[c]?.[chunk];
      if (stored === undefined) throw new RangeError("A memtable chunk is missing");
      return {
        vector: stored.view(length),
        firstRow: 0,
        rowCount: length,
        complete: true,
        reason: null,
      };
    }
    const root = groupRootOf(published.groupRoot);
    return root instanceof Promise
      ? root.then((resolved) =>
          this.#decodePublished(resolved, columnId, first, startRow, length, out),
        )
      : this.#decodePublished(root, columnId, first, startRow, length, out);
  }

  #decodePublished(
    root: GroupRoot,
    columnId: number,
    first: number,
    startRow: number,
    length: number,
    out: ChunkOutput,
  ): MaybePromise<ChunkResult> {
    this.view.snapshot.checkRead();
    const stored = root.columns.find((candidate) => candidate.columnId === columnId);
    if (stored === undefined)
      return {
        vector: missingVector(need(this.view.column(columnId)), length),
        firstRow: 0,
        rowCount: length,
        complete: true,
        reason: null,
      };
    const shared = this.view.snapshot.shared;
    const from = first + startRow;
    const to = first + length;
    return settle(
      ChunkReader.open(shared.space, stored, { budget: this.view.budget }),
      (reader) => {
        const [firstPage, endPage] = reader.pagesInRange(from, to);
        const pages = Array.from({ length: endPage - firstPage }, (_, k) => firstPage + k);
        // Out-of-line values (page/large-value.ts) decode only once loaded.
        return settle(reader.load(pages), () =>
          settle(reader.loadValues(from, to), () => {
            try {
              return decodeInto(reader, stored, from, to, startRow, out);
            } finally {
              reader.close();
            }
          }),
        );
      },
    );
  }
}

/** Decodes rows `[from, to)` of a published chunk into `out`, honouring varlen batch limits. */
function decodeInto(
  reader: ChunkReader,
  stored: StoredChunk,
  from: number,
  to: number,
  startRow: number,
  out: ChunkOutput,
): ChunkResult {
  const count = to - from;
  const varlenBytes =
    stored.type.kind === "text" ||
    stored.type.kind === "bytes" ||
    stored.type.kind === "json" ||
    stored.type.kind === "enum" ||
    stored.type.kind === "array"
      ? reader.varlenBytes(from, to)
      : 0;
  const output = out.flat.data;
  const integerRepresentation =
    output.layout === "int64"
      ? output.values.repr
      : output.layout === "interval"
        ? output.micros.repr
        : "safe";
  const temp: FlatVector = {
    form: "flat",
    type: stored.type,
    length: 0,
    validity: stored.statistics.nullCount === 0 ? null : new Uint32Array(Math.ceil(count / 32)),
    // Preserve the caller's admitted lane, including a full-width destination for safe
    // pages. copyFlat requires matching representations and never narrows integer words.
    data: allocateData(stored.type, count, varlenBytes, integerRepresentation),
  };
  reader.decodeRange(from, to, temp, 0);
  temp.length = count;
  const target = out.flat;
  if (temp.data.layout !== "varlen" || out.varlen === null) {
    copyFlat(temp, target, count);
    return { vector: target, firstRow: startRow, rowCount: count, complete: true, reason: null };
  }
  const builder = out.varlen;
  const data = temp.data;
  let filled = 0;
  let reason: "full" | "denied" | null = null;
  for (; filled < count; filled++) {
    const valid =
      temp.validity === null || ((temp.validity[filled >>> 5] ?? 0) & (1 << (filled & 31))) !== 0;
    const result = valid
      ? builder.appendBytes(data.bytes, data.offsets[filled] ?? 0, data.offsets[filled + 1] ?? 0)
      : builder.appendEmpty();
    if (result !== "ok") {
      reason = result;
      break;
    }
  }
  const validity =
    temp.validity === null ? null : temp.validity.slice(0, Math.ceil(filled / 32) + 1);
  const vector: FlatVector = {
    form: "flat",
    type: stored.type,
    length: filled,
    validity,
    data: builder.data(),
  };
  return { vector, firstRow: startRow, rowCount: filled, complete: reason === null, reason };
}

function copyFlat(source: FlatVector, target: FlatVector, count: number): void {
  const s = source.data;
  const t = target.data;
  if (s.layout !== t.layout) throw new TypeError("Output layout differs from the column's");
  switch (s.layout) {
    case "bool":
    case "i32":
    case "f64":
    case "f32":
      (t as typeof s).values.set(s.values.subarray(0, count));
      break;
    case "int64": {
      const tv = (t as typeof s).values;
      if (tv.repr === "safe" && s.values.repr === "safe")
        tv.values.set(s.values.values.subarray(0, count));
      else if (tv.repr === "int64" && s.values.repr === "int64")
        tv.values.set(s.values.values.subarray(0, count));
      else throw new TypeError("Output int64 representation differs");
      break;
    }
    default:
      // Decimal, fixed16, interval and varlen without a builder: hand back the decoded vector.
      Object.assign(target, { data: s, validity: source.validity, length: count });
      return;
  }
  target.validity = source.validity;
  target.length = count;
}

// ── Table snapshots ────────────────────────────────────────────────────────────────────────────

/** Column id → position, per table definition (definitions are immutable), computed once. */
const columnIndexOf = new WeakMap<TableDef, ReadonlyMap<number, number>>();
const tableDefIds = new WeakMap<TableDef, number>();
let nextTableDefId = 1;

function tableDefId(def: TableDef): number {
  let id = tableDefIds.get(def);
  if (id === undefined) {
    id = nextTableDefId++;
    tableDefIds.set(def, id);
  }
  return id;
}

function columnIndex(def: TableDef): ReadonlyMap<number, number> {
  let index = columnIndexOf.get(def);
  if (index === undefined) {
    index = new Map(def.columns.map((column, c) => [column.id, c]));
    columnIndexOf.set(def, index);
  }
  return index;
}

/** Segments a view builds one at a time (`segmentAt`) before it builds its list instead. */
export const SPARSE_SEGMENTS = 16;

/** The first row id past segment `segment` of `view` that `rowLocator` answers for another one. */
export function segmentEnd({ memtables, groups }: TableView, segment: number): number {
  const next = segment + 1;
  if (next < groups.count) return groups.firstRowId(next);
  for (let k = Math.max(0, next - groups.count); k < memtables.length; k++) {
    const memtable = need(memtables[k]);
    if (memtable.rowCount !== 0) return memtable.firstRowId;
  }
  return Infinity;
}

/** Locates a row in the groups then memtables without pinning or building segment wrappers. */
export function rowLocator({ memtables, groups }: TableView, rowId: number): number {
  for (let k = memtables.length - 1; k >= 0; k--) {
    const first = need(memtables[k]).firstRowId;
    if (first <= rowId) return packLocator(groups.count + k, rowId - first);
  }
  // Last group whose first row id ≤ rowId.
  let lo = 0;
  let hi = groups.count;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if (groups.firstRowId(mid) <= rowId) lo = mid + 1;
    else hi = mid;
  }
  const segment = lo - 1;
  if (segment < 0) throw new RangeError(`Row ${String(rowId)} is not in this view`);
  return packLocator(segment, rowId - groups.firstRowId(segment));
}

/**
 * Peak mark-table bytes (`markTablesPeak`) to mark `rowIds[from … to)` on `table` at `seq`.
 * Fast-paths single-row and single-segment spans without allocating a Map. When `allowMissing` is
 * true (log replay), unknown row ids are skipped (they fail when marked).
 */
export function quoteTableMarks(
  table: TableView,
  rowIds: ArrayLike<number>,
  from: number,
  to: number,
  seq?: number,
  allowMissing = false,
): number {
  const n = to - from;
  if (n <= 0) return 0;
  const locate = (
    rowId: number,
  ): { target: MarkTable | number; base: number; end: number } | null => {
    if (!allowMissing) {
      const locator = rowLocator(table, rowId);
      const segment = Math.floor(locator / 65_536);
      return {
        target:
          segment < table.groups.count
            ? table.groups.groupId(segment)
            : need(table.memtables[segment - table.groups.count]).deletions,
        base: rowId - (locator % 65_536),
        end: segmentEnd(table, segment),
      };
    }
    for (const memtable of table.memtables)
      if (rowId >= memtable.firstRowId && rowId < memtable.firstRowId + memtable.rowCount) {
        return {
          target: memtable.deletions,
          base: memtable.firstRowId,
          end: memtable.firstRowId + memtable.rowCount,
        };
      }
    const at = table.groups.indexOfRow(rowId);
    if (at < 0) return null;
    const base = table.groups.firstRowId(at);
    return {
      target: table.groups.groupId(at),
      base,
      end: base + table.groups.rowCount(at),
    };
  };
  const markOf = (target: MarkTable | number): MarkTable | undefined =>
    typeof target === "number" ? table.groupDeletes.byGroup.get(target) : target;

  if (n === 1) {
    const rowId = rowIds[from] ?? 0;
    const hit = locate(rowId);
    if (hit === null) return 0;
    const q = MarkTable.quote(markOf(hit.target), 1, seq, rowId - hit.base);
    return q.net + q.copied;
  }

  let k = from;
  let first: { target: MarkTable | number; base: number; end: number } | null = null;
  while (k < to && first === null) {
    first = locate(rowIds[k] ?? 0);
    if (first === null) k++;
  }
  if (first === null) return 0;
  let firstAdded = 0;
  let firstMaxPos = 0;
  while (k < to) {
    const r = rowIds[k] ?? 0;
    if (r < first.base || r >= first.end) break;
    const pos = r - first.base;
    if (pos > firstMaxPos) firstMaxPos = pos;
    firstAdded++;
    k++;
  }
  if (k === to) {
    const q = MarkTable.quote(markOf(first.target), firstAdded, seq, firstMaxPos);
    return q.net + q.copied;
  }
  const counts = new Map<MarkTable | number, { added: number; maxPos: number }>();
  counts.set(first.target, { added: firstAdded, maxPos: firstMaxPos });
  while (k < to) {
    const rowId = rowIds[k] ?? 0;
    const hit = locate(rowId);
    if (hit === null) {
      k++;
      continue;
    }
    let added = 0;
    let maxPos = 0;
    while (k < to) {
      const r = rowIds[k] ?? 0;
      if (r < hit.base || r >= hit.end) break;
      const pos = r - hit.base;
      if (pos > maxPos) maxPos = pos;
      added++;
      k++;
    }
    const entry = counts.get(hit.target);
    if (entry === undefined) counts.set(hit.target, { added, maxPos });
    else {
      entry.added += added;
      if (maxPos > entry.maxPos) entry.maxPos = maxPos;
    }
  }
  const quotes: Array<{ net: number; copied: number }> = [];
  for (const [target, { added, maxPos }] of counts)
    quotes.push(MarkTable.quote(markOf(target), added, seq, maxPos));
  return markTablesPeak(quotes);
}

export class TableSnapshotImpl implements TableSnapshot {
  readonly tableId: number;
  readonly schemaVersion: number;
  readonly columns: readonly ColumnDef[];
  #segments: readonly Segment[] | null = null;
  /**
   * Wrappers built one at a time (`segmentAt`), reused by the list when it is built. Made on first
   * use, as the column index is: a view that only quotes a recipe and declines (a stored key read's
   * `retainSourceRow`) builds neither (100k stored point reads, +3%).
   */
  #built: Map<number, Segment> | null = null;
  #columnIndex: ReadonlyMap<number, number> | null = null;

  constructor(
    readonly snapshot: SnapshotImpl,
    readonly def: TableDef,
    readonly tableView: TableView,
    readonly budget: ByteBudget,
  ) {
    this.tableId = def.id;
    this.schemaVersion = def.schemaVersion;
    this.columns = def.columns;
  }

  /**
   * `TableSnapshot.readRecipeBytes`: from the group directory and the memtable list, so a stored
   * point read builds no segment wrapper (a probe of a stored key built one per segment,
   * 512 in a 2,048-group table, uncharged and kept by the transaction's pin). A key in a memtable
   * already published to a stored group retains nothing either (an older
   * transaction's 40 reads built 20,520 wrappers and lent nothing). A point recipe builds one
   * wrapper, for its own memtable, never the table's list (2,049 wrappers,
   * 524,544 B, refused a read main served).
   */
  get segmentCount(): number {
    return this.tableView.groups.count + this.tableView.memtables.length;
  }

  get residentSegmentCount(): number {
    let resident = 0;
    for (const memtable of this.tableView.memtables)
      if (memtable.visibleRows(this.snapshot.bound) > 0) resident++;
    return resident;
  }

  /**
   * The segment at `index`, built alone on first use: a read builds the wrappers it uses, not the
   * table's whole list (otherwise a mixed-key read beside 64 stored groups funded 64
   * wrappers it never read, 16,640 B extra, and a short facade operation built all 129).
   * Like the list (`segments`), it is the view's and lives as long as the view.
   */
  segmentAt(index: number): Segment | undefined {
    this.snapshot.checkRead();
    const listed = this.#segments?.[index];
    if (listed !== undefined) return listed;
    const built = this.#built?.get(index);
    if (built !== undefined) return built;
    // A reader past a few segments is walking the table: it gets the list, which keeps those
    // already built, as main's did, and no second index of them (a full
    // scan over 2,048 groups grew a map of all 2,048 wrappers per view, 492-500 KB against
    // 465 KB for the list).
    if ((this.#built?.size ?? 0) >= SPARSE_SEGMENTS) return this.segments[index];
    const segment = this.#make(index);
    if (segment !== undefined) (this.#built ??= new Map()).set(index, segment);
    return segment;
  }

  #make(index: number): Segment | undefined {
    const groups = this.tableView.groups;
    if (!Number.isSafeInteger(index) || index < 0) return undefined;
    if (index < groups.count) return new GroupSegmentImpl(index, groups, this);
    const memtable = this.tableView.memtables[index - groups.count];
    return memtable === undefined ? undefined : new MemorySegmentImpl(index, memtable, this);
  }

  readRecipeBytes(locator: number): number | null {
    this.snapshot.checkRead();
    if (!Number.isSafeInteger(locator) || locator < 0) return null;
    const memtable =
      this.tableView.memtables[Math.floor(locator / 65536) - this.tableView.groups.count];
    // No memtable there (a stored group), or one already published to a stored group.
    if (memtable?.published !== null) return null;
    // The retention's control, as main charged it, by the memtable's physical columns (one chunk
    // reference each), which a catalog-only ALTER leaves as they were: by the
    // catalog's columns, a recipe would keep more than it charges after a DROP COLUMN. The wrapper
    // it reads through is the view's.
    return 8192 + 1024 + memtable.columns.length * 16;
  }

  /**
   * `TableSnapshot.wholeRecipeBytes`: a one-segment table's whole recipe, by what it keeps. A
   * resident memtable's retained chunk references are its physical columns (`Memtable.columns`,
   * which a catalog-only ALTER leaves as they were); a published one is read through a replacement
   * group instead.
   */
  wholeRecipeBytes(): number {
    this.snapshot.checkRead();
    const memtable =
      this.tableView.groups.count === 0 && this.tableView.memtables.length === 1
        ? this.tableView.memtables[0]
        : undefined;
    if (memtable === undefined) return wholeRecipeBytes(this.columns.length);
    if (memtable.published !== null) return PUBLISHED_RECIPE_BYTES;
    const rows = memtable.visibleRows(this.snapshot.bound);
    const chunks = Math.ceil(rows / MEMORY_CHUNK_ROWS);
    return (
      wholeRecipeBytes(memtable.columns.length) +
      (chunks > 1 ? chunks * (64 + memtable.columns.length * 16) : 0)
    );
  }

  residentRecipeBytes(): number {
    this.snapshot.checkRead();
    let memory = 0;
    for (const memtable of this.tableView.memtables) {
      const rows = memtable.visibleRows(this.snapshot.bound);
      if (rows <= 0) continue;
      const chunks = Math.ceil(rows / MEMORY_CHUNK_ROWS);
      const colCount = memtable.columns.length;
      memory += 1024 + colCount * 16 + (chunks > 1 ? chunks * (64 + colCount * 16) : 0);
    }
    return memory === 0 ? 0 : 8192 + memory;
  }

  /** The table's segment wrappers, reusing those built one at a time (`segmentAt`). */
  buildSegments(): Segment[] {
    const segments: Segment[] = [];
    const total = this.tableView.groups.count + this.tableView.memtables.length;
    // Those built one at a time are reused; the others are made for the list alone, with no
    // second index of them (a dense build filled and dropped a map the
    // size of the directory, 57 KB at 2,048 groups, uncharged).
    for (let index = 0; index < total; index++)
      segments.push(need(this.#built?.get(index) ?? this.#make(index)));
    this.#built = null;
    return segments;
  }

  /** Admission fallback: retain one existing chunk per native tail. No-options callers
   * keep the single-segment contract; multiple tails require prepaid metadata.
   * Query close and snapshot close both release retention. */
  prepareRead(options?: TableReadRecipeOptions): TableReadRecipe | null {
    const locator = options?.locator;
    // A stored (or published) key retains nothing: answered before any wrapper is built.
    if (locator !== undefined && this.readRecipeBytes(locator) === null) return null;
    const groups = this.tableView.groups.count;
    const selected = locator === undefined ? null : Math.floor(locator / 65536);
    // A recipe reads through the view's wrappers, built one at a time as they are used
    // (`segmentAt`): no list of its own, nothing built for segments the read never
    // reaches.
    const at = (index: number): Segment | undefined => this.segmentAt(index);
    const total = groups + this.tableView.memtables.length;
    const target = selected === null ? null : at(selected);
    const memories: MemorySegmentImpl[] = [];
    if (selected === null)
      for (let index = groups; index < total; index++) {
        const segment = at(index);
        if (segment instanceof MemorySegmentImpl) memories.push(segment);
      }
    if (
      locator !== undefined &&
      (!Number.isSafeInteger(locator) ||
        locator < 0 ||
        target === undefined ||
        target === null ||
        locator % 65536 >= target.rowCount)
    )
      throw new RangeError("Invalid source-recipe locator");
    // Each retained memtable's control and its column references. A point recipe's are the
    // memtable's physical columns, as `readRecipeBytes` quotes them; the over-cap retry's tails
    // keep the price it asked for (`QueryRuntime.retryResidentSources`, catalog columns).
    let memory = 0;
    if (target !== null && target !== undefined) {
      if (target instanceof MemorySegmentImpl) memory = 1024 + target.memtable.columns.length * 16;
    } else
      for (const segment of memories)
        if (segment.rowCount > 0) {
          const chunks = Math.ceil(segment.rowCount / MEMORY_CHUNK_ROWS);
          const colCount = segment.memtable.columns.length;
          memory += 1024 + colCount * 16 + (chunks > 1 ? chunks * (64 + colCount * 16) : 0);
        }
    if (memory === 0 || (total !== 1 && options === undefined)) return null;
    // A source may contain stored groups and several small native tails. Retain
    // only each tail's existing single chunk, all still charged to the write owner.
    // The query prepays every retained-column reference, replacement and close token.
    const bytes = options ? 8192 + memory : 0;
    if (bytes > 0 && !options?.budget.allocate(bytes)) return null;
    const chosen: readonly Segment[] =
      target !== null && target !== undefined ? [target] : memories;
    const closes: Array<() => void> = [];
    const replacements = new Map<number, GroupSegment>();
    let live = true;
    const close = () => {
      if (!live) return;
      live = false;
      for (const end of closes) end();
      closes.length = 0;
      replacements.clear();
      if (bytes > 0) options?.budget.free(bytes);
    };
    try {
      for (const segment of chosen) {
        if (!(segment instanceof MemorySegmentImpl) || segment.rowCount === 0) continue;
        const published = segment.memtable.published;
        if (published === null) {
          const end = segment.retainResident(
            locator === undefined ? undefined : Math.floor((locator % 65536) / MEMORY_CHUNK_ROWS),
          );
          if (end === null) {
            close();
            return null;
          }
          closes.push(end);
          continue;
        }
        const reader = new GroupRead(published.group.root, this.snapshot.pages, this.budget);
        replacements.set(segment.index, {
          kind: "group",
          index: segment.index,
          rowCount: segment.rowCount,
          staged: false,
          get liveRowCount() {
            return segment.liveRowCount;
          },
          group: published.group,
          deletions: () => segment.deletions(),
          root: () => reader.root(),
          releaseRoot: () => reader.release(),
          chunk: (id) => reader.chunk(id),
          statistics: (id) => reader.chunk(id)?.statistics ?? null,
          pages: (id) => reader.summaries(id),
        });
        closes.push(() => reader.release());
      }
      if (replacements.size === 0 && options === undefined) return { table: this, close };
      const liveRows = () => this.liveRowCount;
      // Each segment a reader asks for, built then and alone: a short array operation builds what
      // it reads (one iterator step built all 129 wrappers).
      const segmentAt = (index: number): Segment | undefined =>
        index < 0 || index >= total ? undefined : (replacements.get(index) ?? at(index));
      const facade = new Proxy<readonly Segment[]>([], {
        has: (_target, key) =>
          typeof key === "string" && /^\d+$/u.test(key)
            ? Number(key) < total
            : Reflect.has([], key),
        // Array methods and iteration are the generic `Array.prototype` ones, unbound: called on
        // this facade, or on a facade over it (exec/read-table.ts), they read each index through
        // the caller, lazily (a method bound to a dense copy built 129
        // wrappers uncharged, and an iterator over this facade bypassed the executor's
        // query-funded group reads).
        get: (_target, key): unknown => {
          if (key === "length") return total;
          if (typeof key === "string" && /^\d+$/u.test(key)) return segmentAt(Number(key));
          return Reflect.get(Array.prototype, key) as unknown;
        },
      });
      return {
        table: {
          tableId: this.tableId,
          schemaVersion: this.schemaVersion,
          columns: this.columns,
          get liveRowCount() {
            return liveRows();
          },
          segments: facade,
        },
        close,
      };
    } catch (error) {
      close();
      throw error;
    }
  }

  /** Built on first use (point reads and inserts never need them). */
  get segments(): readonly Segment[] {
    this.snapshot.checkRead();
    this.#segments ??= this.buildSegments();
    return this.#segments;
  }

  get storedRowCount(): number {
    this.snapshot.checkRead();
    const { groups, memtables } = this.tableView;
    let total = 0;
    for (let position = 0; position < groups.count; position++) total += groups.rowCount(position);
    for (const memtable of memtables) total += memtable.visibleRows(this.snapshot.bound);
    return total;
  }

  get liveRowCount(): number {
    this.snapshot.checkRead();
    let total = 0;
    const groups = this.tableView.groups;
    for (let position = 0; position < groups.count; position++)
      total +=
        groups.liveRows(position) -
        groupDeletedCount(this.tableView, groups.groupId(position), this.snapshot.bound);
    for (const memtable of this.tableView.memtables) {
      const rows = memtable.visibleRows(this.snapshot.bound);
      total += rows - memtable.deletions.countUnder(this.snapshot.bound, rows);
    }
    return total;
  }

  async *portableSegments(work: TaskWork = {}): AsyncGenerator<Segment> {
    this.snapshot.checkRead();
    // One segment, deletion positions (<=65,536), root hold/iterator wrappers; not O(groups).
    const credit = 1024 * 1024;
    if (!this.budget.allocate(credit)) throw new ParseBudgetError(credit);
    let active: GroupSegmentImpl | MemorySegmentImpl | null = null;
    const close = () => {
      if (active instanceof GroupSegmentImpl) active.closePortable();
      else if (active !== null && active.borrowed >= 0) {
        active.memtable.unborrow(active.borrowed);
        active.borrowed = -1;
        // Its borrow ended: the snapshot keeps it no longer (an export of
        // 24 resident tables kept all 24 finished segments to its footer, main one).
        this.snapshot.dropBorrow(active);
      }
      active = null;
    };
    const unwatch = this.snapshot.watchCursor({ close });
    try {
      const groups = this.tableView.groups;
      for (let position = 0; position < groups.count; position++) {
        this.snapshot.checkRead();
        active = new GroupSegmentImpl(position, groups, this, work);
        try {
          yield active;
        } finally {
          close();
        }
      }
      let index = groups.count;
      for (const memtable of this.tableView.memtables) {
        this.snapshot.checkRead();
        active = new MemorySegmentImpl(index++, memtable, this);
        try {
          yield active;
        } finally {
          close();
        }
      }
    } finally {
      close();
      unwatch();
      this.budget.free(credit);
    }
  }

  column(columnId: number): ColumnDef | undefined {
    const index = (this.#columnIndex ??= columnIndex(this.def)).get(columnId);
    return index === undefined ? undefined : this.columns[index];
  }

  columnIndex(columnId: number): number {
    const index = (this.#columnIndex ??= columnIndex(this.def)).get(columnId);
    if (index === undefined)
      throw new RangeError(`Table ${String(this.tableId)} has no column ${String(columnId)}`);
    return index;
  }

  /**
   * The locator of `rowId` in this view: segments are the groups (searched in the directory's
   * columns), then the memtables. Nothing per view is materialized.
   */
  locator(rowId: number): number {
    return rowLocator(this.tableView, rowId);
  }

  /** The row id a locator names. */
  rowId(locator: number): number {
    const segment = Math.floor(locator / 65_536);
    const groups = this.tableView.groups;
    const memtable = this.tableView.memtables[segment - groups.count];
    const first =
      segment < groups.count && segment >= 0 ? groups.firstRowId(segment) : memtable?.firstRowId;
    if (first === undefined) throw new RangeError("A locator names no segment of this view");
    return first + (locator % 65_536);
  }
}

// ── Snapshots ──────────────────────────────────────────────────────────────────────────────────

export interface SnapshotParts {
  readonly state: WriteState;
  readonly bound: number;
  readonly observedLsn: number;
  readonly catalog: CatalogView & { table(tableId: number): TableDef | undefined };
  readonly shared: Shared;
  readonly label: string;
  /** Statement views are released by their statement only. */
  readonly statementView: boolean;
  /**
   * A view bound to a statement (above every LSN: its view, `readOwn()`, `current()`): what that
   * statement keeps held while a wait made through the view (a write index range cursor's holder
   * growth) is pending (`NativeGrantGroupOptions.holdings`).
   */
  readonly holdings?: () => WaitingHoldings;
  /** Internal statement-owned prefix pins retire their owner's strong reference on release. */
  readonly onRelease?: () => void;
  /** Optional phase fence for current-write-prefix pins, never used for locator liveness. */
  readonly checkRead?: () => void;
}

export class SnapshotImpl implements Snapshot {
  readonly rootSequence: number;
  readonly bound: number;
  readonly observedLsn: number;
  readonly catalog: CatalogView;
  readonly shared: Shared;
  readonly state: WriteState;
  readonly pages: Shared["space"];
  readonly #pin: SpacePin;
  readonly #reader: number;
  readonly #statementView: boolean;
  /** `SnapshotParts.holdings`: null for every view but a statement's. */
  readonly holdings: (() => WaitingHoldings) | null;
  #released = false;
  #onRelease: (() => void) | undefined;
  #checkRead: (() => void) | undefined;
  // Made on first use: most write-path views read one table through one index, or nothing.
  #indexes: Map<string, ViewIndex> | null = null;
  #tables: Map<number, TableSnapshotImpl> | null = null;
  #first: TableSnapshotImpl | null = null;

  constructor(parts: SnapshotParts) {
    this.state = parts.state;
    this.rootSequence = parts.state.root.sequence;
    this.bound = parts.bound;
    this.observedLsn = parts.observedLsn;
    this.catalog = parts.catalog;
    this.shared = parts.shared;
    this.pages = parts.shared.space;
    this.#pin = parts.shared.pinState(parts.state, parts.label);
    this.#reader = parts.shared.readers.open();
    this.#statementView = parts.statementView;
    this.holdings = parts.holdings ?? null;
    this.#onRelease = parts.onRelease;
    this.#checkRead = parts.checkRead;
  }

  get released(): boolean {
    return this.#released;
  }

  check(): void {
    if (this.#released) throw new SnapshotReleasedError();
  }

  checkRead(): void {
    this.check();
    this.#checkRead?.();
  }

  #def(tableId: number): { def: TableDef; view: TableView } {
    this.check();
    const def = this.catalog.table(tableId);
    const latest = this.state.tables.get(tableId);
    if (def === undefined || latest === undefined) throw new UnknownTableError(tableId);
    return { def, view: resolveTableView(latest, this.bound) };
  }

  table(tableId: number, options: TableReadOptions): TableSnapshotImpl {
    this.checkRead();
    const { def, view } = this.#def(tableId);
    return new TableSnapshotImpl(this, def, view, options.budget);
  }

  /** The write path's own table view (constraint checks, index probes): one per table. */
  internalTable(tableId: number): TableSnapshotImpl {
    // One table needs no map (the usual case for write-path views).
    if (this.#first?.tableId === tableId) return this.#first;
    let table = this.#tables?.get(tableId);
    if (table === undefined) {
      const { def, view } = this.#def(tableId);
      table = new TableSnapshotImpl(this, def, view, this.shared.budget);
      if (this.#first === null) this.#first = table;
      else (this.#tables ??= new Map()).set(tableId, table);
    }
    return table;
  }

  index(tableId: number, indexId: number): ViewIndex {
    this.checkRead();
    const key = `${String(tableId)}:${String(indexId)}`;
    this.#indexes ??= new Map();
    let reader = this.#indexes.get(key);
    if (reader === undefined) {
      const table = this.internalTable(tableId);
      const def = table.def.indexes.find((index) => index.id === indexId);
      if (def === undefined)
        throw new RangeError(`Table ${String(tableId)} has no index ${String(indexId)}`);
      if (def.invalid === true) throw new IndexUnavailableError(def.id);
      reader = new ViewIndex(def, table);
      this.#indexes.set(key, reader);
    }
    return reader;
  }

  release(): void {
    if (this.#statementView) throw new TypeError("A statement view is released by its statement");
    this.releaseInternal();
  }

  /**
   * Memory segments that borrowed a chunk of this snapshot's memtables: their borrows end with
   * the snapshot, a recipe's own segments included. Segments, not the table views handed out:
   * a view that holds no borrow is not kept (every handed-out view stayed
   * until the transaction ended, three for each stored read, so a long read-only transaction
   * grew with the statements it ran, and a recipe's private segment escaped release).
   * Segments whose borrow has ended are dropped as the set grows.
   */
  #borrowing: Set<{ readonly borrowing: boolean; endBorrow(): void }> | null = null;
  #pruneAt = 64;

  /** `segment`'s borrow ended before the release. */
  dropBorrow(segment: { readonly borrowing: boolean; endBorrow(): void }): void {
    this.#borrowing?.delete(segment);
  }

  /** `segment` borrows a chunk until it ends the borrow or this snapshot is released. */
  noteBorrow(segment: { readonly borrowing: boolean; endBorrow(): void }): void {
    const borrowing = (this.#borrowing ??= new Set());
    borrowing.add(segment);
    if (borrowing.size < this.#pruneAt) return;
    for (const held of borrowing) if (!held.borrowing) borrowing.delete(held);
    this.#pruneAt = Math.max(64, 2 * borrowing.size);
  }

  /** Metadata the snapshot's segments hold (group roots), released with it. */
  #holds: Set<{ release(): void }> | null = null;

  /** Holds by what they hold (`hold`'s `key`): one per object. */
  #heldKeys: WeakSet<object> | null = null;

  /**
   * Keeps `held` until the snapshot is released (at once, if it already is). With a `key` (the
   * object held), a second hold of the same object is given back at once: the first keeps it until
   * the release (every stored read of a long read-only transaction added a
   * hold of the same group root). True when the snapshot keeps `held`.
   */
  hold(held: { release(): void }, key?: object): boolean {
    if (this.#released) {
      held.release();
      return false;
    }
    if (key !== undefined) {
      const keys = (this.#heldKeys ??= new WeakSet());
      if (keys.has(key)) {
        held.release();
        return false;
      }
      keys.add(key);
    }
    (this.#holds ??= new Set()).add(held);
    return true;
  }

  /**
   * Gives `held` back to its owner's care: the snapshot's release no longer releases it, and a
   * later hold of its `key` is kept again (a segment that dropped its root and reads it again).
   */
  unhold(held: { release(): void }, key?: object): void {
    if (this.#holds?.delete(held) === true && key !== undefined) this.#heldKeys?.delete(key);
  }

  // Allocated only for bounded reads or range cursors; ordinary snapshots keep their existing fast path.
  #cursors: Set<Pick<IndexCursor, "close">> | null = null;
  watchCursor(cursor: Pick<IndexCursor, "close">): () => void {
    this.check();
    const cursors = (this.#cursors ??= new Set());
    cursors.add(cursor);
    return () => {
      cursors.delete(cursor);
      if (this.#released && cursors.size === 0) this.#releasePin();
    };
  }
  #pinReleased = false;
  blockedBytes(): number {
    if (this.#pinReleased) return 0;
    // The holds this view's reader keeps from release, and what its state pin keeps, each once.
    return (
      this.shared.readers.blockedBytes([this.#reader]) +
      (this.shared.blockedStateBytes?.([this.state]) ?? 0)
    );
  }
  /** `Snapshot.pinSet`: its reader and its state, in its engine's pin space. */
  /** Its pin set, built once while its pin is held (a waiting statement's is read every drain). */
  #pinSetMemo: ViewPins | null = null;
  pinSet(): ViewPins {
    if (this.#pinReleased) return this.shared.pins.of([], []);
    return (this.#pinSetMemo ??= this.shared.pins.of([this.#reader], [this.state]));
  }
  /** Its pin is released: it keeps nothing from release any more. */
  get pinReleased(): boolean {
    return this.#pinReleased;
  }
  #releasePin(): void {
    if (this.#pinReleased) return;
    this.#pinReleased = true;
    this.#pin.release();
    this.shared.readers.close(this.#reader);
  }

  releaseInternal(): void {
    if (this.#released) return;
    this.#released = true;
    this.#checkRead = undefined; // A released caller pin must not retain its root statement.
    const notify = this.#onRelease;
    this.#onRelease = undefined;
    notify?.();
    if (this.#holds !== null) for (const held of this.#holds) held.release();
    this.#holds = null;
    if (this.#borrowing !== null) for (const segment of this.#borrowing) segment.endBorrow();
    this.#borrowing = null;
    if (this.#cursors !== null) for (const cursor of this.#cursors) cursor.close();
    if ((this.#cursors?.size ?? 0) === 0) this.#releasePin();
  }
}

// ── Index reading ──────────────────────────────────────────────────────────────────────────────

interface Resume extends ProbeResume {
  /** Matches of `key` already written. */
  readonly skip: number;
}

/** Resolution of one key across the view's layers. */
const NO_RUNS: readonly RunRef[] = [];

/** A fresh single key beyond every other layer needs no constraint-check snapshot. */
export function otherIndexLayersEndBefore(
  table: TableView,
  indexId: number,
  key: Uint8Array,
  own: KeyDelta,
): boolean {
  const before = (max: Uint8Array) => compareBytes(max, 0, max.length, key, 0, key.length) < 0;
  for (const run of table.runs.get(indexId) ?? NO_RUNS)
    if (compareRunBound(run, "max", key) >= 0) return false;
  for (const memtable of table.memtables) {
    for (const run of memtable.staged?.runs.get(indexId) ?? NO_RUNS)
      if (compareRunBound(run, "max", key) >= 0) return false;
    const published = memtable.published;
    if (published !== null && memtable.deltasDropped) {
      for (const run of published.runs.get(indexId) ?? NO_RUNS)
        if (compareRunBound(run, "max", key) >= 0) return false;
      continue;
    }
    const delta = memtable.deltas.get(indexId);
    if (delta === undefined || delta === own) continue;
    const range = delta.keyRange();
    if (range === null ? delta.keyCount > 0 : !before(range.max)) return false;
  }
  return true;
}

/** Runs `read` until it is not refused memory, waiting for room between; else throws 53200. */
export type ReadWithRoom = <T>(read: () => MaybePromise<T>) => MaybePromise<T>;

export class ViewIndex implements IndexReader {
  /** Row ids a newer layer tombstoned (made on the first tombstone). */
  #deadRows: Set<number> | null = null;
  readonly #layer: RunEntry[] = [];

  get #dead(): Set<number> {
    return (this.#deadRows ??= new Set());
  }

  /**
   * `withRoom`: reads again once the caller has room for a read that was refused memory
   * (`StatementImpl.readWithBudget`). Without it, the refusal is the caller's.
   */
  constructor(
    readonly def: IndexDef,
    readonly table: TableSnapshotImpl,
    readonly withRoom?: ReadWithRoom,
  ) {}

  /**
   * Live row ids of `key` under the view's bound, ascending (unique: at most one). Layers are
   * visited newest first: memtable deltas (or, once a memtable is published, its runs), then the
   * table's durable runs. Synchronous when every run block it needs is cached; otherwise the
   * Promise continues from the layer that had to read.
   */
  resolve(key: Uint8Array, out: number[]): MaybePromise<void> {
    return this.resolveRange(key, 0, key.length, out);
  }

  /** `resolve` of the key `bytes[start … end)` (a view is made only if a run is searched). */
  resolveRange(bytes: Uint8Array, start: number, end: number, out: number[]): MaybePromise<void> {
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    const done = this.#begin(bytes, start, end);
    return done === undefined ? this.#deliver(out) : done.then(() => this.#deliver(out));
  }

  /** How many live rows hold the key `bytes[start … end)` (`resolve` without the row ids). */
  countRange(
    bytes: Uint8Array,
    start: number,
    end: number,
    hash?: number,
    bloomHash?: number,
  ): MaybePromise<number> {
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    const done = this.#begin(bytes, start, end, hash, bloomHash);
    return done === undefined ? this.#hitCount : done.then(() => this.#hitCount);
  }

  /**
   * Row ids found by the current resolution, in `#hits[0 … #hitCount)`: written by index and never
   * truncated, so repeated resolutions reuse the array's storage.
   */
  readonly #hits: number[] = [];
  #hitCount = 0;

  #hit(rowId: number): void {
    if (this.#hitCount < this.#hits.length) this.#hits[this.#hitCount] = rowId;
    else this.#hits.push(rowId);
    this.#hitCount += 1;
  }

  readonly #hashes = { first: 0, second: 0 };
  #ctx: MutableResolveContext | null = null;

  /** Resolves the key `bytes[start … end)` into `#hits`, again with room where it was refused. */
  #begin(
    bytes: Uint8Array,
    start: number,
    end: number,
    hash?: number,
    bloomHash?: number,
  ): Promise<void> | undefined {
    const { withRoom } = this;
    if (withRoom === undefined) return this.#attempt(bytes, start, end, hash, bloomHash);
    let done: Promise<void> | undefined;
    try {
      done = this.#attempt(bytes, start, end, hash, bloomHash);
    } catch (error) {
      return this.#withRoomAfter(error, withRoom, bytes, start, end);
    }
    return done?.catch((error: unknown) => this.#withRoomAfter(error, withRoom, bytes, start, end));
  }

  async #withRoomAfter(
    refusal: unknown,
    withRoom: ReadWithRoom,
    bytes: Uint8Array,
    start: number,
    end: number,
  ): Promise<void> {
    if (!isBudgetRefusal(refusal)) throw refusal;
    await withRoom(() => this.#attempt(bytes, start, end));
  }

  #attempt(
    bytes: Uint8Array,
    start: number,
    end: number,
    hash?: number,
    bloomHash?: number,
  ): Promise<void> | undefined {
    this.table.snapshot.checkRead();
    if (hash === undefined || bloomHash === undefined) hashKey(bytes, start, end, this.#hashes);
    else {
      this.#hashes.first = hash;
      this.#hashes.second = bloomHash;
    }
    this.#hitCount = 0;
    this.#deadRows?.clear();
    let ctx = this.#ctx;
    if (ctx === null) {
      ctx = {
        bytes,
        start,
        end,
        hash1: this.#hashes.first,
        hash2: this.#hashes.second,
        unique: this.def.unique,
        layerEntries: this.#layer,
        bounded: null,
        addDead: (rowId) => {
          this.#dead.add(rowId);
        },
        isDead: (rowId) => this.#deadRows?.has(rowId) === true,
        addHit: (rowId) => this.#hit(rowId),
        hasHit: () => this.#hitCount > 0,
        skipRun: (run) => this.#skip?.has(run) === true,
      };
      this.#ctx = ctx;
    } else {
      ctx.bytes = bytes;
      ctx.start = start;
      ctx.end = end;
      ctx.hash1 = this.#hashes.first;
      ctx.hash2 = this.#hashes.second;
    }
    const done = this.#resolveLayers(ctx);
    return done instanceof Promise ? done : undefined;
  }

  #deliver(out: number[]): void {
    out.length = 0;
    for (let k = 0; k < this.#hitCount; k++) out.push(this.#hits[k] ?? 0);
    if (!this.def.unique && out.length > 1) out.sort((a, b) => a - b);
  }

  /**
   * Runs `resolve` may skip for keys within `[low, high]` (byte order): runs whose key range does
   * not overlap it. A batch of new keys checks every run's range once instead of once per key.
   */
  skipRunsOutside(low: Uint8Array | null, high: Uint8Array | null): void {
    this.#skip = null;
    if (low === null || high === null) return;
    let skip: Set<RunRef> | null = null;
    const outside = (run: RunRef) => runOutsideKeys(run, low, high);
    for (const run of this.table.tableView.runs.get(this.def.id) ?? NO_RUNS)
      if (outside(run)) (skip ??= new Set()).add(run);
    for (const memtable of this.table.tableView.memtables) {
      for (const run of memtable.published?.runs.get(this.def.id) ?? NO_RUNS)
        if (outside(run)) (skip ??= new Set()).add(run);
      for (const staged of memtable.staged?.runs.get(this.def.id) ?? NO_RUNS)
        if (outside(staged)) (skip ??= new Set()).add(staged);
    }
    this.#skip = skip;
  }

  #skip: Set<RunRef> | null = null;

  /**
   * Whether any layer (other than `own` when given) could hold a key in `[low, high]` (byte
   * order): durable runs, staged and published runs, and memtable deltas are compared by their
   * key ranges (perf step 3).
   */
  othersOverlap(low: Uint8Array, high: Uint8Array, own: KeyDelta | null): boolean {
    const outside = (min: Uint8Array, max: Uint8Array) =>
      compareBytes(max, 0, max.length, low, 0, low.length) < 0 ||
      compareBytes(min, 0, min.length, high, 0, high.length) > 0;
    for (const run of this.table.tableView.runs.get(this.def.id) ?? NO_RUNS)
      if (!runOutsideKeys(run, low, high)) return true;
    for (const memtable of this.table.tableView.memtables) {
      for (const run of memtable.staged?.runs.get(this.def.id) ?? NO_RUNS)
        if (!runOutsideKeys(run, low, high)) return true;
      const published = memtable.published;
      if (published !== null && memtable.deltasDropped) {
        for (const run of published.runs.get(this.def.id) ?? NO_RUNS)
          if (!runOutsideKeys(run, low, high)) return true;
        continue;
      }
      const delta = memtable.deltas.get(this.def.id);
      if (delta === undefined || delta === own) continue;
      // Arbiter conflict checks (`own === null`) run outside an admitted write step and must not
      // charge `KeyDelta.keyRange()`'s optional range cache to the row grant.
      if (own === null) {
        if (delta.overlapsRange(low, high)) return true;
      } else {
        const range = delta.keyRange();
        if (range === null ? delta.keyCount > 0 : !outside(range.min, range.max)) return true;
      }
    }
    return false;
  }

  /**
   * Resolves a complete unique equality key using bounded run lookups (`lookupBounded`) and
   * cancellation checks, sharing the exact MVCC layer resolution logic with `resolve()`.
   */
  resolveBoundedUnique(
    key: Uint8Array,
    budget: ByteBudget,
    signal: AbortSignal,
    isClosed: () => boolean,
  ): MaybePromise<number | null> {
    const hashes = { first: 0, second: 0 };
    hashKey(key, 0, key.length, hashes);
    let dead: Set<number> | null = null;
    let found: number | null = null;
    const done = this.#resolveLayers({
      bytes: key,
      start: 0,
      end: key.length,
      hash1: hashes.first | 0,
      hash2: hashes.second | 0,
      unique: true,
      layerEntries: [],
      bounded: { budget, signal, isClosed },
      addDead: (rowId) => {
        (dead ??= new Set()).add(rowId);
      },
      isDead: (rowId) => dead?.has(rowId) === true,
      addHit: (rowId) => {
        found = rowId;
      },
      hasHit: () => found !== null,
      skipRun: (run) => runOutsideKeys(run, key),
    });
    return done instanceof Promise ? done.then(() => (isClosed() ? null : found)) : found;
  }

  /**
   * Shared MVCC resolution across memtable deltas, published runs, staged runs, and durable runs.
   * A memtable is one layer: its first `head` sub-layers are its delta (one), or, once published
   * and its deltas dropped, its published run's pieces (`encodeDelta` splits a run of wide keys);
   * sub-layer `head + j` is its staged run j, whose entries count only for rows the view sees.
   */
  #resolveLayers(ctx: ResolveContext, from = 0, sub = 0): MaybePromise<void> {
    const bound = this.table.snapshot.bound;
    const unique = ctx.unique;
    const memtables = this.table.tableView.memtables;
    const runs = this.table.tableView.runs.get(this.def.id) ?? NO_RUNS;
    const layers = memtables.length + runs.length;
    let keyView: Uint8Array | null =
      ctx.start === 0 && ctx.end === ctx.bytes.length ? ctx.bytes : null;
    for (let layer = from; layer < layers; layer++, sub = 0) {
      if (ctx.bounded !== null) {
        if (ctx.bounded.isClosed()) return;
        ctx.bounded.signal.throwIfAborted();
      }
      if (layer < memtables.length) {
        const memtable = need(memtables[memtables.length - 1 - layer]);
        const published = memtable.published;
        // Retained deltas answer for readers older than the publication.
        const own =
          published === null || !memtable.deltasDropped
            ? null
            : (published.runs.get(this.def.id) ?? NO_RUNS);
        const head = own === null ? 1 : Math.max(1, own.length);
        if (own === null) {
          if (sub === 0 && this.#deltaLayer(memtable, ctx, bound) && unique) return;
        } else {
          for (let k = sub; k < own.length; k++) {
            const run = need(own[k]);
            if (ctx.skipRun(run)) continue;
            keyView ??= ctx.bytes.subarray(ctx.start, ctx.end);
            const pending = this.#runLayer(ctx, run, keyView, layer, k + 1, Infinity);
            if (pending !== null) return pending;
            if (unique && ctx.hasHit()) return;
          }
        }
        const staged = memtable.staged?.runs.get(this.def.id);
        if (staged === undefined) continue;
        const limit = memtable.visibleRowIdEnd(bound);
        if (limit <= memtable.firstRowId) continue;
        for (let k = Math.max(0, sub - head); k < staged.length; k++) {
          const run = need(staged[k]);
          if (ctx.skipRun(run)) continue;
          keyView ??= ctx.bytes.subarray(ctx.start, ctx.end);
          const pending = this.#runLayer(ctx, run, keyView, layer, head + k + 1, limit);
          if (pending !== null) return pending;
          if (unique && ctx.hasHit()) return;
        }
        continue;
      }
      const run = runs[layer - memtables.length];
      if (run === undefined || ctx.skipRun(run)) continue;
      keyView ??= ctx.bytes.subarray(ctx.start, ctx.end);
      const pending = this.#runLayer(ctx, run, keyView, layer, -1, Infinity);
      if (pending !== null) return pending;
      if (unique && ctx.hasHit()) return;
    }
  }

  /** One delta layer; true when it added a live row. */
  #deltaLayer(memtable: Memtable, ctx: ResolveContext, bound: number): boolean {
    const delta = memtable.deltas.get(this.def.id);
    if (delta === undefined) return false;
    const keySlot = delta.find(ctx.bytes, ctx.start, ctx.end, ctx.hash1);
    if (keySlot < 0) return false;
    // Entries on a key's chain are linked newest-first, and every tombstone follows its put, so a
    // single newest-first walk encounters each rowId's tombstone before its put.
    let added = false;
    for (let entry = delta.head(keySlot); entry >= 0; entry = delta.nextEntry(entry)) {
      if (delta.seq(entry) > bound) continue;
      const rowId = delta.rowId(entry);
      if (delta.isTombstone(entry)) {
        ctx.addDead(rowId);
        continue;
      }
      if (ctx.isDead(rowId)) continue;
      ctx.addHit(rowId);
      added = true;
      if (ctx.unique) return true;
    }
    return added;
  }

  /**
   * One run in `layer`; a Promise that finishes resolution when it had to read, else null.
   * It continues at (`layer`, `next`), or at the next layer when `next` is −1. Puts at or past
   * `limit` (a row id) are not visible.
   */
  #runLayer(
    ctx: ResolveContext,
    run: RunRef,
    key: Uint8Array,
    layer: number,
    next: number,
    limit: number,
  ): Promise<void> | null {
    const shared = this.table.snapshot.shared;
    const reader = shared.runReader(run);
    if (reader instanceof Promise)
      return reader.then(async (loaded) => {
        if (ctx.bounded !== null) {
          if (ctx.bounded.isClosed()) return;
          ctx.bounded.signal.throwIfAborted();
        }
        const pending = this.#readRunLayer(ctx, loaded, key, layer, next, limit);
        if (pending !== null) return await pending;
        if (ctx.unique && ctx.hasHit()) return;
        await this.#continueRun(ctx, layer, next);
      });
    return this.#readRunLayer(ctx, reader, key, layer, next, limit);
  }

  /** Consume the reader returned by an asynchronous open, even if it cannot stay cached. */
  #readRunLayer(
    ctx: ResolveContext,
    reader: RunReader,
    key: Uint8Array,
    layer: number,
    next: number,
    limit: number,
  ): Promise<void> | null {
    const shared = this.table.snapshot.shared;
    const entries = ctx.layerEntries;
    entries.length = 0;
    const read =
      ctx.bounded !== null
        ? reader.lookupBounded(
            shared.space,
            key,
            entries,
            ctx.bounded.budget,
            ctx.bounded.signal,
            ctx.hash1,
            ctx.hash2,
          )
        : reader.lookup(shared.space, key, entries, shared.budget, ctx.hash1, ctx.hash2);
    if (read instanceof Promise)
      return read.then(async () => {
        if (ctx.bounded !== null) {
          if (ctx.bounded.isClosed()) return;
          ctx.bounded.signal.throwIfAborted();
        }
        this.#applyLayer(ctx, entries, limit);
        if (ctx.unique && ctx.hasHit()) return;
        await this.#continueRun(ctx, layer, next);
      });
    this.#applyLayer(ctx, entries, limit);
    return null;
  }

  #continueRun(ctx: ResolveContext, layer: number, next: number): MaybePromise<void> {
    return next < 0
      ? this.#resolveLayers(ctx, layer + 1, 0)
      : this.#resolveLayers(ctx, layer, next);
  }

  #applyLayer(ctx: ResolveContext, layer: readonly RunEntry[], limit: number): void {
    for (const entry of layer) if (entry.tombstone) ctx.addDead(entry.rowId);
    for (const entry of layer) {
      if (entry.tombstone || entry.rowId >= limit || ctx.isDead(entry.rowId)) continue;
      ctx.addHit(entry.rowId);
      if (ctx.unique) return;
    }
  }

  probe(keys: KeyBatch, out: ProbeOutput, resume?: ProbeResume): MaybePromise<ProbeResult> {
    this.table.snapshot.checkRead();
    out.count = 0;
    const start = resume as Resume | undefined;
    return this.#probeFrom(keys, out, start?.key ?? 0, start?.skip ?? 0);
  }

  #probeFrom(
    keys: KeyBatch,
    out: ProbeOutput,
    from: number,
    skip: number,
  ): MaybePromise<ProbeResult> {
    const rows: number[] = [];
    for (let k = from; k < keys.count; k++) {
      const result = this.resolve(keys.key(k), rows);
      if (result instanceof Promise)
        return result.then(() => {
          // The completed call already produced these rows. Cache admission is optional.
          const resume = this.#copyProbeRows(out, k, k === from ? skip : 0, rows);
          return resume === null ? this.#probeFrom(keys, out, k + 1, 0) : { done: false, resume };
        });
      const resume = this.#copyProbeRows(out, k, k === from ? skip : 0, rows);
      if (resume !== null) return { done: false, resume };
    }
    return { done: true };
  }

  #copyProbeRows(
    out: ProbeOutput,
    key: number,
    first: number,
    rows: readonly number[],
  ): Resume | null {
    const capacity = Math.min(out.probes.length, out.locators.length);
    for (let m = first; m < rows.length; m++) {
      if (out.count >= capacity) return { key, skip: m };
      out.probes[out.count] = key;
      out.locators[out.count++] = this.table.locator(rows[m] ?? 0);
    }
    return null;
  }

  /**
   * Whether a live row holds `key`: exactly (all key columns), or, with `prefix`, as the leading
   * columns of this index's key (a foreign key's supporting index may cover more columns).
   */
  async exists(key: Uint8Array, prefix: boolean): Promise<boolean> {
    if (!prefix) return (await this.countRange(key, 0, key.length)) > 0;
    return (await this.collect(prefixRange(key))).length > 0;
  }

  /** Whether this view has any durable, published, or staged run for this index. */
  hasRuns(): boolean {
    const id = this.def.id;
    if ((this.table.tableView.runs.get(id)?.length ?? 0) > 0) return true;
    for (const memtable of this.table.tableView.memtables) {
      if ((memtable.published?.runs.get(id)?.length ?? 0) > 0) return true;
      if ((memtable.staged?.runs.get(id)?.length ?? 0) > 0) return true;
    }
    return false;
  }

  /** Live row ids holding `key`, exactly or (with `prefix`) as the key's leading columns. */
  holders(key: Uint8Array, prefix: boolean): MaybePromise<number[]> {
    if (prefix)
      return this.collect(prefixRange(key)).then((entries) => entries.map((entry) => entry.rowId));
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    const deliver = (): number[] => {
      if (this.#hitCount === 0) return EMPTY_ROWS;
      const rows = new Array<number>(this.#hitCount);
      for (let k = 0; k < this.#hitCount; k++) rows[k] = this.#hits[k] ?? 0;
      if (!this.def.unique && rows.length > 1) rows.sort((a, b) => a - b);
      return rows;
    };
    const done = this.#begin(key, 0, key.length);
    return done === undefined ? deliver() : done.then(deliver);
  }

  pointProbeMinimumBytes(): number | null {
    this.table.snapshot.check();
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    if (!this.def.unique || this.table.snapshot.bound >= PENDING_BASE + MAX_STATEMENTS) {
      return null;
    }
    // Fixed-width columns cannot exceed MAX_KEY_BYTES, so no concurrent flush on a pinned
    // snapshot can produce an encoding-2 overflow run for this index.
    const allFixed = this.def.columnIds.every((colId) => {
      const kind = this.table.column(colId)?.type.kind;
      return (
        kind === "bool" ||
        kind === "int32" ||
        kind === "int64" ||
        kind === "float32" ||
        kind === "float64" ||
        kind === "date" ||
        kind === "time" ||
        kind === "timestamp" ||
        kind === "uuid" ||
        kind === "interval"
      );
    });
    if (!allFixed || this.#hasOverflowRuns()) return null;
    // Always return POINT_PROBE_RUN_BYTES (never 0) so publication of a live memtable after
    // planning cannot increase the planned minimum.
    return POINT_PROBE_RUN_BYTES;
  }

  planProbe(key: Uint8Array): IndexRangePlan {
    this.table.snapshot.check();
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    if (
      this.def.unique &&
      this.table.snapshot.bound < PENDING_BASE + MAX_STATEMENTS &&
      key.length > 0 &&
      key.length <= MAX_KEY_BYTES &&
      this.#isCompleteIndexKey(key) &&
      !this.#hasOverflowRuns()
    ) {
      const hit = this.#probeUniqueResident(key);
      if (hit !== undefined) return this.#singleProbePlan(hit);
      return this.#pointProbePlan(key);
    }
    return planIndexRange(this, prefixRange(key), "asc");
  }

  #isCompleteIndexKey(key: Uint8Array): boolean {
    const types = [];
    for (const colId of this.def.columnIds) {
      const col = this.table.column(colId);
      if (col === undefined) return false;
      types.push(col.type);
    }
    return isCompleteEqualityKey(key, types);
  }

  /** Whether any durable, published, or visible staged run for this index uses encoding 2 (overflow). */
  #hasOverflowRuns(): boolean {
    const id = this.def.id;
    const bound = this.table.snapshot.bound;
    for (const run of this.table.tableView.runs.get(id) ?? NO_RUNS) {
      if ((run.encoding ?? 1) === 2) return true;
    }
    for (const memtable of this.table.tableView.memtables) {
      const published = memtable.published;
      if (published !== null && memtable.deltasDropped) {
        for (const run of published.runs.get(id) ?? NO_RUNS) {
          if ((run.encoding ?? 1) === 2) return true;
        }
      }
      if (memtable.staged !== null && memtable.visibleRowIdEnd(bound) > memtable.firstRowId) {
        for (const run of memtable.staged.runs.get(id) ?? NO_RUNS) {
          if ((run.encoding ?? 1) === 2) return true;
        }
      }
    }
    return false;
  }

  /** Whether this pinned view has any run layer (durable, published, or visible staged) to probe. */
  #hasProbeRuns(): boolean {
    const id = this.def.id;
    if ((this.table.tableView.runs.get(id)?.length ?? 0) > 0) return true;
    const bound = this.table.snapshot.bound;
    for (const memtable of this.table.tableView.memtables) {
      const published = memtable.published;
      if (published !== null && memtable.deltasDropped && (published.runs.get(id)?.length ?? 0) > 0)
        return true;
      if (
        memtable.staged !== null &&
        memtable.visibleRowIdEnd(bound) > memtable.firstRowId &&
        (memtable.staged.runs.get(id)?.length ?? 0) > 0
      )
        return true;
    }
    return false;
  }

  /**
   * Dedicated point-probe plan for complete exact equality keys across encoding-1 runs and
   * resident memtable deltas: uses O(1) `KeyDelta.find()` and `RunReader.lookupBounded()`
   * (resident fences + Bloom filters + 1-block leases, ~16 KiB minimumBytes instead of 2.125 MiB).
   */
  #pointProbePlan(key: Uint8Array): IndexRangePlan {
    const table = this.table;
    const minimumBytes = this.#hasProbeRuns() ? POINT_PROBE_RUN_BYTES : 0;
    let opened = false;
    return {
      minimumBytes,
      open: ({ budget, signal }): IndexCursor => {
        if (opened) throw new TypeError("Index range plan has already opened");
        opened = true;
        table.snapshot.check();
        signal.throwIfAborted();
        if (budget.held - budget.allocated < minimumBytes)
          throw new RangeError("Index range grant is smaller than the planned minimum");
        return new PointProbeCursor(this, key, budget, signal);
      },
    };
  }

  /**
   * O(1) resident hash probe for a complete unique key under a non-`readOwn` bound:
   * - `number`: live `rowId` found in a resident memtable delta (unique, so no older layer can add one)
   * - `null`: confirmed absent (all layers are resident memtables with no durable/staged runs)
   * - `undefined`: durable, published, or staged runs may hold the key; fall back to point probe.
   */
  #probeUniqueResident(key: Uint8Array): number | null | undefined {
    const bound = this.table.snapshot.bound;
    const memtables = this.table.tableView.memtables;
    const hash = xxHash32(key, 0, 0, key.length) | 0;
    let dead: Set<number> | null = null;
    for (let m = memtables.length - 1; m >= 0; m--) {
      const memtable = need(memtables[m]);
      if (memtable.published !== null && memtable.deltasDropped) return undefined;
      const delta = memtable.deltas.get(this.def.id);
      if (delta !== undefined) {
        const keySlot = delta.find(key, 0, key.length, hash);
        if (keySlot >= 0) {
          for (let entry = delta.head(keySlot); entry >= 0; entry = delta.nextEntry(entry)) {
            if (delta.seq(entry) > bound) continue;
            const rowId = delta.rowId(entry);
            if (delta.isTombstone(entry)) {
              (dead ??= new Set()).add(rowId);
              continue;
            }
            if (!dead?.has(rowId)) return rowId;
          }
        }
      }
      if (memtable.staged !== null && memtable.visibleRowIdEnd(bound) > memtable.firstRowId)
        return undefined;
    }
    const runs = this.table.tableView.runs.get(this.def.id);
    return runs === undefined || runs.length === 0 ? null : undefined;
  }

  #singleProbePlan(rowId: number | null): IndexRangePlan {
    const table = this.table;
    let opened = false;
    return {
      minimumBytes: 0,
      open: ({ signal }): IndexCursor => {
        if (opened) throw new TypeError("Index range plan has already opened");
        opened = true;
        table.snapshot.checkRead();
        if (signal.aborted) throw signal.reason ?? new DOMException("Aborted", "AbortError");
        let remaining = rowId !== null;
        let closed = false;
        return {
          next(out: Float64Array): number {
            if (closed) return 0;
            table.snapshot.checkRead();
            if (signal.aborted) throw signal.reason ?? new DOMException("Aborted", "AbortError");
            if (!remaining || rowId === null || out.length === 0) return 0;
            out[0] = table.locator(rowId);
            remaining = false;
            return 1;
          },
          skip(count: number): number {
            if (!Number.isSafeInteger(count) || count < 0)
              throw new RangeError("Index cursor skip count must be a non-negative safe integer");
            if (closed) return 0;
            table.snapshot.checkRead();
            if (signal.aborted) throw signal.reason ?? new DOMException("Aborted", "AbortError");
            if (!remaining || count === 0) return 0;
            remaining = false;
            return 1;
          },
          close(): void {
            closed = true;
            remaining = false;
          },
        };
      },
    };
  }

  planRange(range: KeyRange, direction: "asc" | "desc"): IndexRangePlan {
    this.table.snapshot.checkRead();
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    if (this.def.kind !== "ordered") throw new TypeError("An equality index serves lookups only");
    return planIndexRange(this, range, direction);
  }

  prepareResidentRange(range: KeyRange, direction: "asc" | "desc"): ResidentIndexRangePlan | null {
    this.table.snapshot.checkRead();
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    if (this.def.kind !== "ordered") throw new TypeError("An equality index serves lookups only");
    return prepareResidentIndexRange(this, range, direction);
  }

  range(range: KeyRange, direction: "asc" | "desc"): IndexCursor {
    this.table.snapshot.checkRead();
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    if (this.def.kind !== "ordered") throw new TypeError("An equality index serves lookups only");
    return new StreamingRangeCursor(this, range, direction);
  }

  /** The first live row ids of `range`, at most `count`; memory it takes is given back at the end. */
  async first(range: KeyRange, count: number): Promise<number[]> {
    if (this.withRoom !== undefined)
      return this.withRoom(() => new ViewIndex(this.def, this.table).first(range, count));
    const cursor = this.range(range, "asc");
    try {
      const out = new Float64Array(count);
      let found = 0;
      while (found < count) {
        const more = await cursor.next(out.subarray(found));
        if (more === 0) break;
        found += more;
      }
      return Array.from(out.subarray(0, found), (locator) => this.table.rowId(locator));
    } finally {
      cursor.close();
    }
  }

  /** Every live (key, rowId) in `range`, resolved, sorted by key then row id. */
  async collect(range: KeyRange): Promise<Array<{ key: Uint8Array; rowId: number }>> {
    if (this.withRoom !== undefined)
      return this.withRoom(() => new ViewIndex(this.def, this.table).collect(range));
    if (this.def.invalid === true) throw new IndexUnavailableError(this.def.id);
    const snapshot = this.table.snapshot;
    snapshot.checkRead();
    const shared = snapshot.shared;
    const bound = snapshot.bound;
    const accept = (key: Uint8Array): -1 | 0 | 1 => {
      if (range.lower !== null) {
        const order = compareBytes(key, 0, key.length, range.lower.key, 0, range.lower.key.length);
        if (order < 0) return -1;
      }
      if (inKeyRange(range, key)) return 0;
      if (range.upper !== null) {
        const order = compareBytes(key, 0, key.length, range.upper.key, 0, range.upper.key.length);
        if (order > 0 && !startsWith(key, range.upper.key)) return 1;
      }
      return -1;
    };
    // Candidate keys from every layer, then resolve each key once.
    const keys = new Map<string, Uint8Array>();
    const add = (key: Uint8Array) => {
      if (inKeyRange(range, key)) keys.set(byteString(key), key.slice());
    };
    const from = range.lower?.key ?? null;
    for (const memtable of this.table.tableView.memtables) {
      for (const run of memtable.staged?.runs.get(this.def.id) ?? []) {
        if (runOutsideRange(run, range)) continue;
        const reader = await shared.runReader(run);
        await reader.scan(shared.space, shared.budget, accept, (key) => add(key), from);
      }
      const published = memtable.published;
      if (published !== null && memtable.deltasDropped) {
        for (const run of published.runs.get(this.def.id) ?? NO_RUNS) {
          if (runOutsideRange(run, range)) continue;
          const reader = await shared.runReader(run);
          await reader.scan(shared.space, shared.budget, accept, (key) => add(key), from);
        }
        continue;
      }
      const delta = memtable.deltas.get(this.def.id);
      if (delta === undefined) continue;
      const ordered = delta.ordered();
      if (ordered !== null) {
        const lower = range.lower;
        let pos =
          lower === null
            ? ordered.first(1)
            : ordered.seek((entry) => {
                const key = delta.keyBytes(delta.keyOf(entry));
                const order = compareBytes(key, 0, key.length, lower.key, 0, lower.key.length);
                if (order < 0) return -1;
                if (lower.kind === "after" && startsWith(key, lower.key)) return -1;
                return 0;
              });
        let lastSlot = -1;
        while (pos !== -1) {
          const entry = ordered.at(pos);
          if (entry < 0) break;
          const slot = delta.keyOf(entry);
          if (slot !== lastSlot) {
            const key = delta.keyBytes(slot);
            if (range.upper !== null) {
              const order = compareBytes(
                key,
                0,
                key.length,
                range.upper.key,
                0,
                range.upper.key.length,
              );
              if (
                range.upper.kind === "before"
                  ? order >= 0
                  : order > 0 && !startsWith(key, range.upper.key)
              )
                break;
            }
            if (delta.seq(entry) <= bound) {
              add(key);
              lastSlot = slot;
            }
          }
          pos = ordered.step(pos, 1);
        }
      } else {
        for (let slot = 0; slot < delta.keyCount; slot++) {
          let visible = false;
          for (let entry = delta.head(slot); entry >= 0; entry = delta.nextEntry(entry))
            if (delta.seq(entry) <= bound) visible = true;
          if (visible) add(delta.keyBytes(slot));
        }
      }
    }
    for (const run of this.table.tableView.runs.get(this.def.id) ?? []) {
      if (runOutsideRange(run, range)) continue;
      const reader = await shared.runReader(run);
      await reader.scan(shared.space, shared.budget, accept, (key) => add(key), from);
    }
    const sorted = [...keys.values()].sort((a, b) => compareBytes(a, 0, a.length, b, 0, b.length));
    const out: Array<{ key: Uint8Array; rowId: number }> = [];
    const rows: number[] = [];
    for (const key of sorted) {
      const result = this.resolve(key, rows);
      if (result instanceof Promise) await result;
      for (const rowId of [...rows].sort((a, b) => a - b)) out.push({ key, rowId });
    }
    return out;
  }
}

const POINT_PROBE_RUN_BYTES = 16 * 1024;
const EMPTY_ROWS: number[] = [];

interface MutableResolveContext {
  bytes: Uint8Array;
  start: number;
  end: number;
  hash1: number;
  hash2: number;
  readonly unique: boolean;
  readonly layerEntries: RunEntry[];
  readonly bounded: {
    readonly budget: ByteBudget;
    readonly signal: AbortSignal;
    readonly isClosed: () => boolean;
  } | null;
  readonly addDead: (rowId: number) => void;
  readonly isDead: (rowId: number) => boolean;
  readonly addHit: (rowId: number) => void;
  readonly hasHit: () => boolean;
  readonly skipRun: (run: RunRef) => boolean;
}

type ResolveContext = Readonly<MutableResolveContext>;

/**
 * Fast point-probe cursor for complete exact unique equality keys over encoding-1 runs and
 * memtable deltas. Delegates MVCC layer resolution to `ViewIndex.resolveBoundedUnique` (minKey/maxKey
 * pruning + resident fences + Bloom filters + 1-block leases, stopping on the first live match).
 */
class PointProbeCursor implements IndexCursor {
  readonly #index: ViewIndex;
  readonly #key: Uint8Array;
  readonly #budget: ByteBudget;
  readonly #signal: AbortSignal;
  #resolved = false;
  #closed = false;
  #rowId: number | null = null;

  constructor(index: ViewIndex, key: Uint8Array, budget: ByteBudget, signal: AbortSignal) {
    this.#index = index;
    this.#key = key;
    this.#budget = budget;
    this.#signal = signal;
  }

  next(out: Float64Array): MaybePromise<number> {
    if (this.#closed) return 0;
    this.#index.table.snapshot.checkRead();
    this.#signal.throwIfAborted();
    if (out.length === 0) return 0;
    if (!this.#resolved) {
      const pending = this.#resolve();
      if (pending instanceof Promise) {
        return pending.then(() => {
          if (this.#closed) return 0;
          this.#index.table.snapshot.checkRead();
          this.#signal.throwIfAborted();
          return this.#emit(out);
        });
      }
    }
    return this.#emit(out);
  }

  skip(count: number): MaybePromise<number> {
    if (!Number.isSafeInteger(count) || count < 0)
      throw new RangeError("Index cursor skip count must be a non-negative safe integer");
    if (this.#closed) return 0;
    this.#index.table.snapshot.checkRead();
    this.#signal.throwIfAborted();
    if (count === 0) return 0;
    if (!this.#resolved) {
      const pending = this.#resolve();
      if (pending instanceof Promise) {
        return pending.then(() => {
          if (this.#closed) return 0;
          this.#index.table.snapshot.checkRead();
          this.#signal.throwIfAborted();
          return this.#consume();
        });
      }
    }
    return this.#consume();
  }

  close(): void {
    this.#closed = true;
    this.#rowId = null;
  }

  #resolve(): MaybePromise<void> {
    const result = this.#index.resolveBoundedUnique(
      this.#key,
      this.#budget,
      this.#signal,
      () => this.#closed,
    );
    if (result instanceof Promise) {
      return result.then((rowId) => {
        this.#resolved = true;
        this.#rowId = this.#closed ? null : rowId;
      });
    }
    this.#resolved = true;
    this.#rowId = this.#closed ? null : result;
  }

  #emit(out: Float64Array): number {
    const rowId = this.#rowId;
    if (rowId === null) return 0;
    this.#rowId = null;
    out[0] = this.#index.table.locator(rowId);
    return 1;
  }

  #consume(): number {
    if (this.#rowId === null) return 0;
    this.#rowId = null;
    return 1;
  }
}

function startsWith(key: Uint8Array, prefix: Uint8Array): boolean {
  if (key.length < prefix.length) return false;
  for (let k = 0; k < prefix.length; k++) if (key[k] !== prefix[k]) return false;
  return true;
}
