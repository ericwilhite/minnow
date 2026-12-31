/**
 * The scan source over a table's memory segments (access/snapshot.ts `MemorySegment`): one batch
 * per `MEMORY_CHUNK_ROWS` chunk (or per part of one, below), deletions applied as the batch's
 * selection, columns emitted as the vectors the write path lends (zero copy) or decodes into the
 * scan's buffers after a re-point. Group segments are read through chunk readers (exec/scan.ts),
 * not here.
 *
 * Production callers supply `bounded`: readHint sizes one common byte/row prefix,
 * MemoryOutputs prepares charged native buffers, and every chunk call supplies that step.
 * Sufficient buffers are reused; the enclosing source closes them only after a pending read
 * drains. The legacy borrow behavior below remains for direct operator fixtures.
 *
 * ## One borrowed chunk at a time
 * - A memory segment lends one chunk index at a time: the vectors `chunk()` returned for that
 *   index (every column) stay valid until `chunk()` is called on that segment with another index,
 *   or the snapshot's release (access/snapshot.ts "Borrow"). The scan reads every column of chunk
 *   k (one row range), builds the batch, and asks for chunk k + 1 only in its next `next()` call,
 *   which the driver makes after the batch's borrow ended (exec/pipeline.ts). So it never holds
 *   two chunks of a segment, and never reads a vector the write path has taken back.
 *
 * ## Synchronous when resident, async after a re-point
 * `deletions()` and `chunk()` return values while the memtable is resident, so the scan's
 * `next()` returns a value and the pipeline runs without awaiting. After the write path re-points
 * a slow reader to the published group, `chunk()` may return a Promise (it decodes into the
 * scan's `out` buffers through the page cache); `next()` then returns a Promise for that batch.
 *
 * ## Partial chunks resume
 * A re-pointed decode stops early when a column's varlen builder is `full` or `denied`
 * (`complete` false). The batch then covers chunk rows `start … end − 1`, where `end` is the
 * smallest `firstRow + rowCount` over the columns; the scan's next `next()` resets the builders
 * and reads every column again from `startRow = end` (the same chunk index, so the borrow rule
 * holds). Columns that decoded past `end` are decoded again from there: simple, and bounded by
 * one chunk. Every column of one batch must share one `firstRow`; slot k is chunk row
 * `firstRow + k`, and rows before `start` are left out of the selection.
 * A `denied` part with no row at all would need a progress loan, which this scan has no grant to
 * borrow; it fails with `UnsupportedPlanError` until the executor wires loans into it.
 */
import type {
  ChunkOutput,
  ChunkResult,
  DeletionVector,
  MemorySegment,
  MemoryReadContext,
  MemoryReadHint,
  PortableChunk,
} from "../access/snapshot.js";
import { MEMORY_CHUNK_ROWS, resumeRow } from "../access/snapshot.js";
import type { MaybePromise } from "../access/key-index.js";
import { allocateSelection } from "../vector/validity.js";
import type { Batch, Selection, Vector } from "../vector/vector.js";
import { UnsupportedPlanError } from "./errors.js";
import { expressionDataError } from "./expression-errors.js";
import { ExpressionMemoryError } from "./kernels/vectors.js";
import {
  afterYield,
  isPromise,
  taskClock,
  yieldTask,
  type BatchSource,
  type SourceItem,
} from "./pipeline.js";
import { ColumnStore } from "./column-store.js";
import { MemoryOutputs } from "./memory-output.js";

function endMemoryBorrow(segment: MemorySegment): void {
  (segment as MemorySegment & { endBorrow?: () => void }).endBorrow?.();
}

/** Exact byte footprint of a resident memtable vector of `length` rows. */
function residentVectorBytes(vector: Vector, length: number): number {
  if (vector.form === "constant") return 0;
  if (vector.form !== "flat") return Infinity;
  let bytes = vector.validity === null ? 0 : Math.ceil(length / 32) * 4;
  const d = vector.data;
  switch (d.layout) {
    case "bool":
      return bytes + length;
    case "i32":
    case "f32":
      return bytes + length * 4;
    case "f64":
    case "int64":
      return bytes + length * 8;
    case "fixed16":
    case "interval":
      return bytes + length * 16;
    case "decimal":
      bytes += length * (d.coefficients.repr === "int128" ? 16 : 8);
      if (d.scales !== null) bytes += length * 4;
      if (d.specials !== null) bytes += length;
      return bytes;
    case "varlen":
      return bytes + length * 4 + ((d.offsets[length] ?? 0) - (d.offsets[0] ?? 0));
  }
}

export class MemorySegmentScan implements BatchSource {
  #maxRows = MEMORY_CHUNK_ROWS;
  readonly #segments: readonly MemorySegment[];
  readonly #columnIds: readonly number[];
  #out: readonly ChunkOutput[] | null;
  #outFactory: (() => readonly ChunkOutput[]) | null;
  #owned: MemoryOutputs | null = null;
  #hint: MemoryReadHint | null = null;
  #justYielded = false;
  readonly #vectors: Vector[];
  readonly #results: Array<ChunkResult | undefined>;
  readonly #selection: Selection;
  #segment = 0;
  /** The chunk index the next read continues, or starts when `#start` is 0. */
  #chunk = 0;
  /** Chunk-relative row the next read of `#chunk` starts at; 0 at a chunk's start. */
  #start = 0;
  /** Chunk-relative end of `#chunk`'s live rows: no read decodes the dead rows after it. */
  #liveEnd = MEMORY_CHUNK_ROWS;
  /** The current segment's deletions; undefined until read. */
  #deletions: DeletionVector | null | undefined = undefined;
  #aborted = false;
  /** Where the last batch came from: its segment and the position of its slot 0. */
  #lastSegment = -1;
  #lastStart = 0;

  /** Chunk index already pre-filtered via zero-copy resident borrow, so we never run it twice. */
  #prefilteredChunk = -1;
  readonly #filterColumns: readonly number[] | undefined;
  readonly #probeVectors: Vector[] | null;
  readonly #compactSparse: boolean;
  readonly #sparseVectors: Vector[] | null;
  #sparseStore: ColumnStore | null = null;
  #preciseOut: Uint16Array | null = null;
  #singleRow: Uint16Array | null = null;
  /** Segment whose resident chunk vectors are currently lent to the caller's live batch. */
  #borrowedSegment: MemorySegment | null = null;

  #endBorrowed(): void {
    const seg = this.#borrowedSegment;
    if (seg !== null) {
      this.#borrowedSegment = null;
      endMemoryBorrow(seg);
    }
  }

  /**
   * `columnIds` are declared columns of the table snapshot; `out[c]` are the scan's own buffers
   * (from its grant) that a re-pointed chunk decodes into, one per column; `selection`, of at
   * least `MEMORY_CHUNK_ROWS` rows, is the scan's own too when given (else made here).
   */
  constructor(
    segments: readonly MemorySegment[],
    columnIds: readonly number[],
    out: readonly ChunkOutput[] | (() => readonly ChunkOutput[]),
    selection?: Selection,
    /** Select active rows in input order before bounding the returned interval. */
    readonly selectRows?: (batch: Batch) => Selection,
    readonly bounded?: { readonly context: MemoryReadContext; readonly targetBytes: number },
    /** Positions in `columnIds` referenced by `selectRows`, enabling zero-copy chunk pre-filtering. */
    filterColumns?: readonly number[],
    /** Compact-copy sparse resident selections when caller does not need slot-relative locators. */
    compactSparse = false,
  ) {
    if (typeof out !== "function" && out.length !== columnIds.length)
      throw new RangeError("One output per column");
    if (selection !== undefined && selection.rows.length < MEMORY_CHUNK_ROWS)
      throw new RangeError("A memory scan's selection holds a whole chunk");
    this.#selection = selection ?? allocateSelection(MEMORY_CHUNK_ROWS);
    this.#segments = segments;
    this.#columnIds = columnIds;
    this.#out = typeof out === "function" ? null : out;
    this.#outFactory = typeof out === "function" ? out : null;
    this.#vectors = new Array<Vector>(columnIds.length);
    this.#results = new Array<ChunkResult | undefined>(columnIds.length);
    this.#filterColumns =
      selectRows !== undefined &&
      filterColumns !== undefined &&
      filterColumns.length > 0 &&
      filterColumns.length <= columnIds.length
        ? filterColumns
        : undefined;
    this.#probeVectors =
      this.#filterColumns !== undefined ? new Array<Vector>(columnIds.length) : null;
    this.#compactSparse = compactSparse && bounded !== undefined;
    this.#sparseVectors = this.#compactSparse ? new Array<Vector>(columnIds.length) : null;
  }

  #ensureOut(): readonly ChunkOutput[] {
    if (this.#out === null) {
      const factory = this.#outFactory;
      if (factory === null) throw new RangeError("Missing output buffers");
      const out = factory();
      if (out.length !== this.#columnIds.length) throw new RangeError("One output per column");
      this.#out = out;
      this.#outFactory = null;
    }
    if (this.#owned === null && this.bounded !== undefined) {
      this.#owned = new MemoryOutputs(
        this.#out.map((o) => o.flat.type),
        this.bounded.context.budget,
      );
    }
    return this.#out;
  }

  /** Cap active rows after selection, keeping the unconsumed suffix of the borrowed chunk. */
  next(maxRows = MEMORY_CHUNK_ROWS): MaybePromise<SourceItem | null> {
    if (!Number.isSafeInteger(maxRows) || maxRows <= 0)
      throw new RangeError("positive memory-scan row bound required");
    // The previous batch's borrow has ended: release any resident chunk borrow first.
    this.#endBorrowed();
    this.#maxRows = maxRows;
    return this.#step(maxRows);
  }

  #step(maxRows: number): MaybePromise<SourceItem | null> {
    for (;;) {
      if (this.#aborted) return null;
      const segment = this.#segments[this.#segment];
      if (segment === undefined) return null;
      if (this.#chunk * MEMORY_CHUNK_ROWS >= segment.rowCount) {
        this.#segment += 1;
        this.#chunk = 0;
        this.#start = 0;
        this.#liveEnd = MEMORY_CHUNK_ROWS;
        this.#deletions = undefined;
        this.#prefilteredChunk = -1;
        continue;
      }
      if (this.#deletions === undefined) {
        if (segment.liveRowCount === 0) {
          this.#segment += 1;
          this.#chunk = 0;
          this.#start = 0;
          this.#liveEnd = MEMORY_CHUNK_ROWS;
          this.#prefilteredChunk = -1;
          continue;
        }
        const deletions = segment.deletions();
        if (isPromise(deletions))
          return deletions.then((value) => {
            this.#deletions = value;
            return this.#step(maxRows);
          });
        this.#deletions = deletions;
      }
      const length = Math.min(
        MEMORY_CHUNK_ROWS,
        segment.rowCount - this.#chunk * MEMORY_CHUNK_ROWS,
      );
      if (this.#start === 0 && this.#deletions !== null) {
        // Skip a chunk with no live row before reading any of it.
        this.#deletions.liveRows(this.#chunk * MEMORY_CHUNK_ROWS, length, null, this.#selection);
        if (this.#selection.count === 0) {
          this.#chunk += 1;
          continue;
        }
        // Read only the span of live rows: a selected row (an index fetch, a late fetch) is
        // decoded alone, not after every row before it in its chunk. Sizing counts the selected
        // rows' own widths (page/read-bounds.ts `ReadSource.locators`).
        this.#start = this.#selection.rows[0] ?? 0;
        this.#liveEnd = (this.#selection.rows[this.#selection.count - 1] ?? length - 1) + 1;
        // For sparse live selections (such as late-fetch `SelectedMemory` picking a few rows out
        // of a 2,048-row resident memtable chunk), copy only the live positions directly from the
        // resident vectors into a compact grant-charged store instead of copying the whole span.
        const liveCount = this.#selection.count;
        const span = this.#liveEnd - this.#start;
        if (
          this.#compactSparse &&
          this.bounded !== undefined &&
          this.selectRows === undefined &&
          this.#columnIds.length > 0 &&
          this.#sparseVectors !== null &&
          segment.portableChunk !== undefined &&
          liveCount > 0 &&
          liveCount <= maxRows &&
          liveCount * 4 < span
        ) {
          const chunkFirst = this.#chunk * MEMORY_CHUNK_ROWS;
          const alreadyBorrowing =
            (segment as MemorySegment & { readonly borrowing?: boolean }).borrowing === true;
          let borrowed = false;
          let allResident = true;
          try {
            for (let c = 0; c < this.#columnIds.length; c++) {
              const pChunk = segment.portableChunk(this.#columnIds[c] ?? -1, this.#chunk);
              if (isPromise(pChunk)) {
                pChunk.catch(() => undefined);
                allResident = false;
                break;
              }
              if (pChunk.kind !== "resident" || pChunk.firstRow !== chunkFirst) {
                allResident = false;
                break;
              }
              borrowed = true;
              this.#sparseVectors[c] = pChunk.vector;
            }
            if (allResident) {
              let chunkRows = 16;
              while (chunkRows < liveCount && chunkRows < MEMORY_CHUNK_ROWS) chunkRows <<= 1;
              let store = this.#sparseStore;
              if (store === null || store.chunkRows < liveCount) {
                store?.close();
                store = new ColumnStore(
                  this.#ensureOut().map((o) => o.flat.type),
                  this.bounded.context.budget,
                  { chunkRows, varlenBytes: 256 },
                );
                this.#sparseStore = store;
              } else {
                store.reset();
              }
              if (
                store.append(this.#sparseVectors, this.#selection.rows, 0, liveCount) ===
                  liveCount &&
                (liveCount === 1 || store.retainedBytes <= this.bounded.targetBytes)
              ) {
                this.#lastSegment = segment.index;
                this.#lastStart = chunkFirst;
                this.#chunk += 1;
                this.#start = 0;
                this.#liveEnd = MEMORY_CHUNK_ROWS;
                this.#prefilteredChunk = -1;
                return { batch: { length: liveCount, columns: store.vectors(), selection: null } };
              }
              store.close();
              this.#sparseStore = null;
            }
          } finally {
            if (borrowed && !alreadyBorrowing) endMemoryBorrow(segment);
          }
        }
      }
      // Zero-copy resident chunk fast path: when the whole undeleted chunk is resident and fits
      // inside `targetBytes`, lend the memtable's immutable chunk vectors directly (one chunk at
      // a time, released on the next `next()`, `abort()`, or `close()`), avoiding `readHint`,
      // `copyMemoryRun`, and double `selectRows` evaluation.
      if (
        this.#start === 0 &&
        this.#deletions === null &&
        maxRows >= length &&
        this.bounded !== undefined &&
        this.#columnIds.length > 0 &&
        segment.portableChunk !== undefined
      ) {
        this.bounded.context.signal.throwIfAborted();
        if (!this.#justYielded && taskClock.due()) {
          this.#justYielded = true;
          return yieldTask().then(() => {
            afterYield(taskClock);
            return this.#aborted ? null : this.#step(maxRows);
          });
        }
        this.#justYielded = false;
        const chunkFirst = this.#chunk * MEMORY_CHUNK_ROWS;
        const alreadyBorrowing =
          (segment as MemorySegment & { readonly borrowing?: boolean }).borrowing === true;
        let borrowed = false;
        let allResident = true;
        let totalBytes = 0;
        const limit = this.bounded.targetBytes;
        try {
          for (let c = 0; c < this.#columnIds.length; c++) {
            const pChunk = segment.portableChunk(this.#columnIds[c] ?? -1, this.#chunk);
            if (isPromise(pChunk)) {
              return this.#finishBorrowedAsync(
                segment,
                length,
                maxRows,
                chunkFirst,
                alreadyBorrowing,
                borrowed,
                c,
                totalBytes,
                pChunk,
              );
            }
            if (pChunk.kind !== "resident") {
              allResident = false;
              break;
            }
            borrowed = true;
            if (pChunk.firstRow !== chunkFirst || pChunk.vector.length !== length) {
              allResident = false;
              break;
            }
            totalBytes += residentVectorBytes(pChunk.vector, length);
            if (totalBytes > limit) {
              allResident = false;
              break;
            }
            this.#vectors[c] = pChunk.vector;
          }
          if (allResident) {
            const item = this.#emitBorrowed(
              segment,
              length,
              chunkFirst,
              borrowed,
              alreadyBorrowing,
            );
            if (item === null) continue;
            return item;
          }
        } catch (error) {
          if (borrowed && !alreadyBorrowing) endMemoryBorrow(segment);
          throw error;
        }
        if (borrowed && !alreadyBorrowing) endMemoryBorrow(segment);
      }
      // Zero-copy resident chunk pre-filter: evaluate `selectRows` on only the filter columns
      // while the memtable chunk is resident. Skips non-matching chunks with zero copies and
      // narrows bounded reads to `[firstMatch, lastMatch + 1)` on matching chunks.
      // Disabled whenever `maxRows` is bounded (< MEMORY_CHUNK_ROWS) so a predicate that can
      // throw (e.g. `WHERE 100 / x = 10 LIMIT 1`) is never evaluated past LIMIT.
      if (
        maxRows >= MEMORY_CHUNK_ROWS &&
        this.#prefilteredChunk !== this.#chunk &&
        this.bounded !== undefined &&
        this.selectRows !== undefined &&
        this.#filterColumns !== undefined &&
        this.#probeVectors !== null &&
        segment.portableChunk !== undefined
      ) {
        const chunkFirst = this.#chunk * MEMORY_CHUNK_ROWS;
        const alreadyBorrowing =
          (segment as MemorySegment & { readonly borrowing?: boolean }).borrowing === true;
        let borrowed = false;
        let allResident = true;
        try {
          for (const colPos of this.#filterColumns) {
            const pChunk = segment.portableChunk(this.#columnIds[colPos] ?? -1, this.#chunk);
            if (isPromise(pChunk)) {
              pChunk.catch(() => undefined);
              allResident = false;
              break;
            }
            if (pChunk.kind !== "resident") {
              allResident = false;
              break;
            }
            borrowed = true;
            if (pChunk.firstRow !== chunkFirst) {
              allResident = false;
              break;
            }
            this.#probeVectors[colPos] = pChunk.vector;
          }
          if (allResident) {
            this.#prefilteredChunk = this.#chunk;
            const liveSel = this.#select(
              this.#start,
              Math.min(length, this.#liveEnd) - this.#start,
              length,
            );
            let matched: Selection | null = null;
            try {
              matched = this.selectRows({
                length,
                columns: this.#probeVectors,
                selection: liveSel,
              });
            } catch (error) {
              if (!expressionDataError(error) && !(error instanceof ExpressionMemoryError))
                throw error;
            }
            if (matched !== null) {
              if (matched.count === 0) {
                this.#chunk += 1;
                this.#start = 0;
                this.#liveEnd = MEMORY_CHUNK_ROWS;
                continue;
              }
              this.#start = matched.rows[0] ?? this.#start;
              this.#liveEnd = (matched.rows[matched.count - 1] ?? length - 1) + 1;
            }
          } else {
            this.#prefilteredChunk = this.#chunk;
          }
        } finally {
          if (borrowed && !alreadyBorrowing) endMemoryBorrow(segment);
        }
      }
      return this.#readFromHintOrChunk(segment, length, maxRows);
    }
  }

  #emitBorrowed(
    segment: MemorySegment,
    length: number,
    chunkFirst: number,
    borrowed: boolean,
    alreadyBorrowing: boolean,
  ): SourceItem | null {
    let selection: Selection | null = null;
    let preciseEnd = -1;
    if (this.selectRows !== undefined) {
      try {
        selection = this.selectRows({ length, columns: this.#vectors, selection: null });
      } catch (error) {
        if (!expressionDataError(error)) throw error;
        const precise = this.#selectPrecise(length, null);
        selection = precise.selection;
        if (precise.stoppedAt >= 0) preciseEnd = precise.stoppedAt;
      }
      if (selection.count === 0) {
        if (borrowed && !alreadyBorrowing) endMemoryBorrow(segment);
        this.#chunk += 1;
        this.#start = 0;
        this.#liveEnd = MEMORY_CHUNK_ROWS;
        this.#prefilteredChunk = -1;
        return null;
      }
    }
    this.#lastSegment = segment.index;
    this.#lastStart = chunkFirst;
    if (preciseEnd >= 0 && preciseEnd < length) {
      this.#start = preciseEnd;
    } else {
      this.#chunk += 1;
      this.#start = 0;
      this.#liveEnd = MEMORY_CHUNK_ROWS;
      this.#prefilteredChunk = -1;
    }
    if (borrowed && !alreadyBorrowing) this.#borrowedSegment = segment;
    return {
      batch: {
        length: preciseEnd >= 0 ? preciseEnd : length,
        columns: this.#vectors,
        selection,
      },
    };
  }

  async #finishBorrowedAsync(
    segment: MemorySegment,
    length: number,
    maxRows: number,
    chunkFirst: number,
    alreadyBorrowing: boolean,
    borrowed: boolean,
    startCol: number,
    totalBytes: number,
    firstPromise: Promise<PortableChunk>,
  ): Promise<SourceItem | null> {
    const bounded = this.bounded;
    let isBorrowed = borrowed;
    let bytes = totalBytes;
    let allResident = true;
    const endIfBorrowed = () => {
      if (
        !alreadyBorrowing &&
        (isBorrowed ||
          (segment as MemorySegment & { readonly borrowing?: boolean }).borrowing === true)
      ) {
        endMemoryBorrow(segment);
      }
    };
    if (bounded === undefined) {
      endIfBorrowed();
      return this.#step(maxRows);
    }
    const limit = bounded.targetBytes;
    let emitted: SourceItem | null | undefined;
    try {
      for (let c = startCol; c < this.#columnIds.length; c++) {
        const pChunk =
          c === startCol
            ? await firstPromise
            : await segment.portableChunk?.(this.#columnIds[c] ?? -1, this.#chunk);
        if (this.#aborted) {
          endIfBorrowed();
          return null;
        }
        if (pChunk?.kind !== "resident") {
          allResident = false;
          break;
        }
        isBorrowed = true;
        if (pChunk.firstRow !== chunkFirst || pChunk.vector.length !== length) {
          allResident = false;
          break;
        }
        bytes += residentVectorBytes(pChunk.vector, length);
        if (bytes > limit) {
          allResident = false;
          break;
        }
        this.#vectors[c] = pChunk.vector;
      }
      if (allResident) {
        emitted = this.#emitBorrowed(segment, length, chunkFirst, isBorrowed, alreadyBorrowing);
      }
    } catch (error) {
      endIfBorrowed();
      throw error;
    }
    if (emitted !== undefined) return emitted ?? this.#step(maxRows);
    endIfBorrowed();
    if (this.#aborted) return null;
    return this.#readFromHintOrChunk(segment, length, maxRows);
  }

  #readFromHintOrChunk(
    segment: MemorySegment,
    length: number,
    maxRows: number,
  ): MaybePromise<SourceItem | null> {
    // The previous batch's borrow has ended: its varlen bytes may be reused.
    if (this.#out !== null) for (const out of this.#out) out.varlen?.reset();
    this.#sparseStore?.reset(true);
    if (this.bounded !== undefined && this.#columnIds.length > 0) {
      this.#ensureOut();
      this.#vectors.length = 0;
      this.#vectors.length = this.#columnIds.length;
      const hint = segment.readHint(
        {
          columns: this.#columnIds,
          chunk: this.#chunk,
          startRow: this.#start,
          // LIMIT bounds active rows, not positions before a sparse predicate/deletion
          // selection. Keep those reads vectorized inside the admitted byte prefix.
          maxRows: Math.min(
            MEMORY_CHUNK_ROWS,
            Math.min(length, this.#liveEnd) - this.#start,
            this.selectRows !== undefined || this.#deletions !== null ? MEMORY_CHUNK_ROWS : maxRows,
          ),
          targetBytes: this.bounded.targetBytes,
        },
        this.bounded.context,
      );
      const read = (value: MemoryReadHint): MaybePromise<SourceItem | null> => {
        if (this.#aborted) return null;
        this.#hint = value;
        this.#out = this.#owned?.prepare(value.outputs) ?? this.#out;
        return this.#read(segment, length, 0);
      };
      return isPromise(hint) ? hint.then(read) : read(hint);
    }
    this.#ensureOut();
    return this.#read(segment, length, 0);
  }

  #read(segment: MemorySegment, length: number, from: number): MaybePromise<SourceItem | null> {
    const outputs = this.#ensureOut();
    for (let c = from; c < this.#columnIds.length; c++) {
      const out = outputs[c];
      if (out === undefined) throw new RangeError("Missing output");
      const result = segment.chunk(
        this.#columnIds[c] ?? -1,
        this.#chunk,
        out,
        this.#start,
        this.#hint === null || this.bounded === undefined
          ? undefined
          : { hint: this.#hint, context: this.bounded.context },
      );
      if (isPromise(result))
        return result.then((value) => {
          // Aborted while the read was in flight: no later column is read, no batch built.
          if (this.#aborted) {
            this.#results.fill(undefined);
            return null;
          }
          this.#results[c] = value;
          return this.#read(segment, length, c + 1);
        });
      this.#results[c] = result;
    }
    return this.#emit(length);
  }

  /** Builds the batch of chunk rows `#start … end − 1` and advances to what follows it. */
  #emit(length: number): SourceItem {
    const start = this.#start;
    let firstRow = start;
    let end = length;
    let denied = false;
    for (let c = 0; c < this.#results.length; c++) {
      const result = this.#results[c];
      if (result === undefined) throw new RangeError("Missing chunk result");
      this.#results[c] = undefined;
      if (c === 0) firstRow = result.firstRow;
      if (result.firstRow !== firstRow || firstRow > start)
        throw new RangeError(
          `Memory chunk ${String(this.#chunk)}: the columns do not share a first row at or before row ${String(start)}`,
        );
      const reached = resumeRow(result) ?? length;
      if (reached < end) end = reached;
      if (result.reason === "denied" && reached <= start) denied = true;
      this.#vectors[c] = result.vector;
    }
    if (end <= start) {
      if (denied)
        throw new UnsupportedPlanError(
          "a re-pointed memory chunk denied before its first row (needs a progress loan)",
        );
      throw new RangeError(
        `Memory chunk ${String(this.#chunk)} made no progress at row ${String(start)}`,
      );
    }
    let selection = this.#select(start - firstRow, end - start, length);
    let preciseEnd = -1;
    if (this.selectRows !== undefined) {
      try {
        selection = this.selectRows({ length: end - firstRow, columns: this.#vectors, selection });
      } catch (error) {
        if (!expressionDataError(error) && !(error instanceof ExpressionMemoryError)) throw error;
        const precise = this.#selectPrecise(end - firstRow, selection);
        selection = precise.selection;
        if (precise.stoppedAt >= 0) preciseEnd = firstRow + precise.stoppedAt;
      }
    }
    if (preciseEnd >= 0) {
      end = preciseEnd;
    } else if ((selection?.count ?? end - firstRow) > this.#maxRows) {
      // Keep the unconsumed suffix in this same chunk, including after a sparse predicate.
      end = firstRow + (selection?.rows[this.#maxRows - 1] ?? this.#maxRows - 1) + 1;
      if (selection !== null) selection.count = this.#maxRows;
    }
    this.#lastSegment = this.#segments[this.#segment]?.index ?? -1;
    this.#lastStart = this.#chunk * MEMORY_CHUNK_ROWS + firstRow;
    if (end >= Math.min(length, this.#liveEnd)) {
      this.#chunk += 1;
      this.#start = 0;
      this.#liveEnd = MEMORY_CHUNK_ROWS;
    } else this.#start = end;
    return { batch: { length: end - firstRow, columns: this.#vectors, selection } };
  }

  /**
   * The live rows among chunk rows `#start … #start + count − 1`, as batch slots (`offset` is the
   * slot of `#start`), or null when every slot of the batch is live.
   */
  #select(offset: number, count: number, length: number): Selection | null {
    const deletions = this.#deletions ?? null;
    const selection = this.#selection;
    if (deletions === null) {
      if (offset === 0) return null;
      for (let k = 0; k < count; k++) selection.rows[k] = offset + k;
      selection.count = count;
      return selection;
    }
    // `next()` already computed the whole chunk's live rows when it starts at row 0.
    if (!(this.#start === 0 && count === length))
      deletions.liveRows(this.#chunk * MEMORY_CHUNK_ROWS + this.#start, count, null, selection);
    if (offset === 0 && selection.count === count) return null;
    if (offset !== 0)
      for (let k = 0; k < selection.count; k++)
        selection.rows[k] = (selection.rows[k] ?? 0) + offset;
    return selection;
  }

  /**
   * Row-by-row fallback when vectorized `selectRows` throws a deterministic SQL data error:
   * stops as soon as `#maxRows` matches are collected so errors after LIMIT are never raised,
   * and delivers any matching prefix before the failing row.
   */
  #selectPrecise(
    batchLength: number,
    input: Selection | null,
  ): { readonly selection: Selection; readonly stoppedAt: number } {
    const selectRows = this.selectRows;
    if (selectRows === undefined) {
      throw new RangeError("Missing predicate for precise selection");
    }
    const outRows = (this.#preciseOut ??= new Uint16Array(MEMORY_CHUNK_ROWS));
    const single = (this.#singleRow ??= new Uint16Array(1));
    const oneSel: Selection = { rows: single, count: 1 };
    const total = input !== null ? input.count : batchLength;
    let outCount = 0;
    for (let k = 0; k < total; k++) {
      const row = input !== null ? (input.rows[k] ?? 0) : k;
      single[0] = row;
      let matched: Selection;
      try {
        matched = selectRows({
          length: batchLength,
          columns: this.#vectors,
          selection: oneSel,
        });
      } catch (error) {
        if (expressionDataError(error) && outCount > 0) {
          return { selection: { rows: outRows, count: outCount }, stoppedAt: row };
        }
        throw error;
      }
      if (matched.count > 0) {
        outRows[outCount++] = row;
        if (outCount >= this.#maxRows) {
          return { selection: { rows: outRows, count: outCount }, stoppedAt: row + 1 };
        }
      }
    }
    return { selection: { rows: outRows, count: outCount }, stoppedAt: -1 };
  }

  /** The segment (`Segment.index`) the last batch came from (locators). */
  get lastSegment(): number {
    return this.#lastSegment;
  }

  /** The segment position of the last batch's slot 0: slot k is position `lastStart + k`. */
  get lastStart(): number {
    return this.#lastStart;
  }

  abort(): void {
    this.#aborted = true;
    // Ending an active resident borrow on abort prevents leaked memtable pins for callers that
    // only call `abort()` without `close()`; `#endBorrowed()` is idempotent for subsequent `close()`.
    this.#endBorrowed();
  }

  /** The enclosing source calls after its pending read drained and the borrow ended. */
  close(): void {
    this.#aborted = true;
    this.#endBorrowed();
    this.#out = null;
    this.#outFactory = null;
    this.#vectors.length = 0;
    this.#results.fill(undefined);
    this.#hint = null;
    this.#sparseStore?.close();
    this.#sparseStore = null;
    this.#owned?.close();
  }
}
