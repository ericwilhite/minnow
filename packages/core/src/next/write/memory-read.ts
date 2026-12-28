/** Publication-stable memory reads: size logical rows, then fill only caller-owned output. */
import type { ColumnDef } from "../access/catalog.js";
import { ioLink, ownedController, ownedSignal } from "../signals.js";

/**
 * The reason to end a read with when the snapshot or the memo ends it: the parent's, when it has
 * aborted already (a caller listener that releases the snapshot or closes the memo can run before
 * the read's own follower, so forwarding `parent.reason` preserves the caller's Error), else the
 * default.
 */
function endedReason(parent: AbortSignal): unknown {
  return parent.aborted ? parent.reason : undefined;
}
import type { MaybePromise } from "../access/key-index.js";
import {
  MEMORY_CHUNK_ROWS,
  type ChunkOutput,
  type ChunkResult,
  type MemoryChunkStep,
  type MemoryOutputLayout,
  type MemoryReadContext,
  type MemoryReadHint,
  type MemoryReadRequest,
  type MemoryReadSummary,
  type MemorySummaryRequest,
  type MemoryOutputNeed,
} from "../access/snapshot.js";
import { MemoDeclinedError, type ReaderMemo, type ReaderMemoEntry } from "../access/reader-memo.js";
import type { ByteBudget, ReadLease, SpaceReader } from "../access/space.js";
import { taskClock, yieldTask } from "../exec/pipeline.js";
import {
  MetadataReader,
  metadataCachesFor,
  type MetadataCaches,
} from "../format/metadata-reader.js";
import {
  isValidatedGroupRoot,
  optionalParseAllocation,
  ParseBudgetError,
  parseCharge,
  selectGroupRootColumns,
  type OptionalParseBudget,
} from "../format/manifest-codec.js";
import {
  PageEncoding,
  type BlobRef,
  type ColumnChunk,
  type GroupRoot,
} from "../format/manifest.js";
import type { Held } from "../format/reachable.js";
import {
  ChunkReader,
  PageBudgetError,
  MAX_BLOB_BYTES,
  MAX_READ_BYTES,
  PAGE_DESCRIPTOR_BYTES,
} from "../page/reader.js";
import type { CompiledPredicate } from "../page/predicate.js";
import { scratchBytes as predicateScratchBytes } from "../page/select.js";
import { ReadDeniedError } from "../storage/extents.js";
import { GZIP_MAX_PAGE_BYTES } from "../page/gzip.js";
import { allocateData, type FlatVector, type VectorData } from "../vector/vector.js";
import type { PhysicalType } from "../types.js";
import { layoutOf } from "../types.js";
import {
  acceptsMemoryRow,
  copyMemoryRow,
  copyMemoryRun,
  memoryNeed,
  memoryOutputBytes,
  memoryOutputLayout,
  memoryRowLayout,
  memoryValueBytes,
} from "./memory-output.js";

/**
 * One memory read's routed context, with the owner's metadata caches (parsed group roots and
 * chunk directories) resolved from the caller's pages before they were wrapped. A published memory
 * group's blobs are immutable and keyed by their full identity, so a point read whose caller passes
 * the owner's own pages (the ON CONFLICT fetch, write-side checks, read sizing) reuses an earlier
 * read's parse instead of parsing every column's directory again (and validating its sketch) per
 * row. Query execution passes pages wrapped by its read step (exec/run.ts `ReadStep`), which do not
 * resolve to the owner: those reads parse as before.
 */
interface RoutedRead extends MemoryReadContext {
  readonly caches: MetadataCaches | undefined;
}

const sameBlob = (a: BlobRef, b: BlobRef): boolean =>
  a === b ||
  (a.offset === b.offset &&
    a.length === b.length &&
    a.checksum === b.checksum &&
    a.extent.offset === b.extent.offset &&
    a.extent.length === b.extent.length);

/** The null predicate a reader's varlen decode uses, compiled once per reader: a memo keeps its
 * readers open across reads, and a reader charges each compiled predicate's codes until close. */
const nullPredicates = new WeakMap<ChunkReader, CompiledPredicate | null>();
function nullsOf(reader: ChunkReader): CompiledPredicate | null {
  let nulls = nullPredicates.get(reader);
  if (nulls === undefined) {
    nulls = reader.compilePredicate({ op: "isNull" });
    nullPredicates.set(reader, nulls);
  }
  return nulls;
}

type OpenedReader = ChunkReader | { missing: FlatVector };

/**
 * The one page a memo's reader keeps loaded (-1: none). A memo keeps its readers open across
 * reads, so a reader must not keep every page it ever loaded: each load of another page releases
 * the kept one first. Readers outside a memo are not listed: they release as before and close.
 */
const keptPages = new WeakMap<ChunkReader, { page: number }>();

/** Loads `page` on `reader`, keeping at most one page loaded on a memo's reader. */
function* loadPage(
  reader: ChunkReader,
  page: number,
  check: () => void,
): Generator<Promise<unknown>, void, unknown> {
  const kept = keptPages.get(reader);
  if (kept !== undefined) {
    if (kept.page === page) return;
    if (kept.page >= 0) reader.release([kept.page]);
    kept.page = -1;
  }
  yield* wait(reader.load([page]));
  check();
  if (kept !== undefined) kept.page = page;
}

/** Releases `page` unless `reader` is a memo's, which keeps it for the next read. */
function releasePage(reader: ChunkReader, page: number): void {
  if (!keptPages.has(reader)) reader.release([page]);
}

/** A refusal of memory the read needs (as opposed to a corruption, abort or release). */
export const isBudgetRefusal = (
  error: unknown,
): error is PageBudgetError | ReadDeniedError | ParseBudgetError =>
  error instanceof PageBudgetError ||
  error instanceof ReadDeniedError ||
  error instanceof ParseBudgetError;

/**
 * One memo entry (access/reader-memo.ts): the published group root of one memory segment and the
 * chunk readers opened on it, kept across that segment's reads while its root stays the same.
 * Everything it holds is charged to the memo's budget through `budget`, which records a refusal so
 * the read can decline the memo instead of failing. It reads through its own pages under the
 * memo's signal, and watches the snapshot: a release closes it.
 */
class PublishedReaders implements ReaderMemoEntry {
  readonly readers = new Map<number, OpenedReader>();
  readonly pages: SpaceReader;
  readonly signal: AbortSignal;
  readonly budget: ByteBudget;
  /** Bytes the memo's budget refused during the current read (0: none). */
  refused = 0;
  #root: Held<GroupRoot> | null = null;
  readonly #stop = ownedController();
  readonly #forward = (): void => {
    this.#stop.abort(this.memo.signal.reason);
  };
  #unwatch: (() => void) | null;
  #closed = false;
  /** Reads using the entry now. Its snapshot watch (which keeps the snapshot's pins) is given up
   * only once it is closed and they have all left: storage I/O may still be in flight. */
  #inFlight = 0;
  constructor(
    readonly owner: MemoryReads,
    readonly ref: BlobRef,
    readonly memo: ReaderMemo,
    base: SpaceReader,
    readonly caches: MetadataCaches | undefined,
  ) {
    const source = owner.source;
    const memoBudget = memo.budget as OptionalParseBudget;
    const budget: OptionalParseBudget = {
      allocate: (bytes) => {
        if (memo.budget.allocate(bytes)) return true;
        this.refused = Math.max(this.refused, bytes);
        return false;
      },
      // An optional probe (a cached root view) that does not fit is no refusal: the read falls
      // back to the ordinary decode (format/manifest-codec.ts `OptionalParseBudget`).
      optionalAllocate: (bytes) =>
        memoBudget.optionalAllocate?.(bytes) ?? memo.budget.allocate(bytes),
      free: (bytes) => {
        memo.budget.free(bytes);
      },
    };
    this.budget = budget;
    // Its own controller, ended by the memo's signal through one listener that close() removes
    // (no `AbortSignal.any` per entry: see `MemoryReads.#during`).
    this.signal = this.#stop.signal;
    if (memo.signal.aborted) this.#stop.abort(memo.signal.reason);
    // On the memo signal's owned signal, never the caller's own (next/signals.ts: a listener of the
    // caller's that stops the abort event's propagation would keep this one from running).
    else ownedSignal(memo.signal).addEventListener("abort", this.#forward, { once: true });
    const check = (): void => {
      // The memo's signal itself first (next/signals.ts: a listener can be kept from running),
      // and before the snapshot: a caller's cancellation keeps its reason when its listener also
      // released the snapshot.
      memo.signal.throwIfAborted();
      source.check();
      this.signal.throwIfAborted();
    };
    this.pages = {
      peek: (blob, options) => {
        check();
        return base.peek(blob, options);
      },
      read: async (refs, options) => {
        check();
        // The reader gets a target of its own, never the entry's owned signal: a reader that
        // stops that signal's event would leave a borrow through a scoped grant never woken, its
        // bytes still charged.
        const io = ioLink(this.signal);
        let lease: ReadLease;
        try {
          lease = await base.read(refs, { ...options, budget: this.budget, signal: io.signal });
        } catch (error) {
          // Cancelled meanwhile: the cancellation's reason, not the reader's failure after it.
          check();
          throw error;
        } finally {
          io.release();
        }
        try {
          check();
          return lease;
        } catch (error) {
          lease.release();
          throw error;
        }
      },
      // Parsed page descriptors ride on the cache entry (page/reader.ts `#parse`).
      ...(base.parsed === undefined
        ? {}
        : {
            parsed: (blob: BlobRef) => {
              check();
              return base.parsed?.(blob) ?? null;
            },
          }),
      ...(base.attach === undefined
        ? {}
        : {
            attach: (blob: BlobRef, parsed: object, bytes: number, of: Uint8Array) => {
              check();
              return base.attach?.(blob, parsed, bytes, of) ?? false;
            },
          }),
    };
    try {
      this.#unwatch = source.watch(() => {
        this.#stop.abort(endedReason(memo.signal));
        if (memo.entry(owner) === this) memo.invalidate();
        else this.close();
      });
    } catch (error) {
      // An entry that is never made leaves nothing on the memo's signal (32 listeners
      // left by 32 refused watches, past the memo's close).
      ownedSignal(memo.signal).removeEventListener("abort", this.#forward);
      throw error;
    }
  }

  /** A read begins using the entry: a new attempt, so no refusal yet. */
  enter(): void {
    this.#inFlight += 1;
    this.refused = 0;
  }

  /** A read has left the entry (settled): a closed entry now gives up its snapshot watch. */
  leave(): void {
    this.#inFlight -= 1;
    if (this.#closed) this.#unwatchDrained();
  }

  #unwatchDrained(): void {
    if (this.#inFlight > 0) return;
    const unwatch = this.#unwatch;
    this.#unwatch = null;
    unwatch?.();
  }

  /** The same published root, still open: the entry's readers are current. */
  current(ref: BlobRef): boolean {
    return !this.#closed && !this.#stop.signal.aborted && sameBlob(this.ref, ref);
  }

  *reader(columnId: number, check: () => void): Generator<Promise<unknown>, OpenedReader, unknown> {
    const opened = this.readers.get(columnId);
    if (opened !== undefined) return opened;
    if (this.#root === null) {
      const root = yield* wait(
        new MetadataReader(this.pages, this.caches).groupRoot(this.ref, this.budget),
      );
      if (this.#closed) {
        root.release();
        check();
        throw new TypeError("A closed reader memo entry cannot open readers");
      }
      this.#root = root;
    }
    check();
    // One column, never the owner-shared view's complete column list.
    const stored = selectGroupRootColumns(this.#root.value, [columnId])[0];
    let reader: OpenedReader;
    if (stored === undefined) {
      const missing = this.owner.source.publishedMissing?.(columnId);
      if (missing === undefined)
        throw new RangeError("The published memory group lacks this column");
      reader = { missing };
    } else {
      reader = yield* wait(
        ChunkReader.open(this.pages, stored, {
          budget: this.budget,
          signal: this.signal,
          ...(this.caches?.directories === undefined
            ? {}
            : { directories: this.caches.directories }),
        }),
      );
      if (this.#closed) {
        reader.close();
        check();
        throw new TypeError("A closed reader memo entry cannot open readers");
      }
      keptPages.set(reader, { page: -1 });
    }
    this.readers.set(columnId, reader);
    return reader;
  }

  /**
   * Gives back what the entry holds and cancels its I/O. A read still in flight sees the abort,
   * its loads reject once their I/O returns (the reader gives back what they read), and the
   * snapshot watch, which keeps the snapshot's pins, goes only when it has left.
   */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    ownedSignal(this.memo.signal).removeEventListener("abort", this.#forward);
    this.#stop.abort(endedReason(this.memo.signal));
    try {
      for (const reader of this.readers.values()) if (!("missing" in reader)) reader.close();
      this.readers.clear();
      this.#root?.release();
      this.#root = null;
    } finally {
      this.#unwatchDrained();
    }
  }
}

export interface MemoryReadSource {
  readonly rowCount: number;
  column(columnId: number): ColumnDef | undefined;
  /** Only used synchronously: never retain the view across a suspension or in a hint. */
  resident(columnId: number, chunk: number): FlatVector | null;
  /** Schema-only column: the same catalog-owned scalar in every old row, even after publication. */
  missing?(columnId: number): FlatVector | null;
  /** A recovered staged group's physical membership is known only after its root is read. */
  publishedMissing?(columnId: number): FlatVector;
  publishedRoot(): BlobRef;
  /** The memtable's sizing summary of a stored column in a chunk (write/memtable.ts
   * `valueSummary`), or null without one (including a column the memtable does not store). */
  summary?(columnId: number, chunk: number): { max: number; sum: number } | null;
  /** Keeps what a read measured of a whole chunk whose `summary` is missing. */
  measured?(columnId: number, chunk: number, summary: { max: number; sum: number }): void;
  /** Explicit source recipe, independently owned by the query, keeps this chunk resident. */
  retained?(chunk: number): boolean;
  check(): void;
  /** Snapshot release cancels work; unregister only after pending reads have drained. */
  watch(close: () => void): () => void;
}

// One root, one column directory, one page and dictionary, and one streamed value fragment.
// A directory blob's smallest entry is 26 bytes (page/reader.ts directoryChargeOf). The flush
// writer does not gzip memtables (engine.ts #writeGroup); a pinned publication never changes
// its codec. An already-published gzip group is sized with the larger format maximum below.
const METADATA =
  parseCharge(MAX_BLOB_BYTES) + 256 + (Math.floor(MAX_BLOB_BYTES / 26) + 1) * 192 + 128;
export const MEMORY_READ_RESIDENT_BYTES = METADATA + 3 * MAX_BLOB_BYTES + 2 * PAGE_DESCRIPTOR_BYTES;
// Conservative parse-alignment copies of a page AND dictionary, predicate scratch, scalar
// decode/object/BigInt temporaries. The alignment allowance is charged before reader.load.
const WORK = 2 * MAX_BLOB_BYTES + 512 * 1024;
/** Base sizing workspace before a bounded reader can obtain its publication-stable
 * row progress loan. Callers also prepay request/column descriptors and scan buffers. */
export const MEMORY_READ_HINT_BYTES = WORK;
// The reader charges these separately: one scaled-float page lane and its predicate scratch.
const DECODER_SCRATCH = 65536 * 8 + predicateScratchBytes(4096);

function run<T>(work: Generator<Promise<unknown>, T, unknown>): MaybePromise<T> {
  const advance = (value?: unknown): MaybePromise<T> => {
    const step = work.next(value);
    return step.done ? step.value : step.value.then(advance, fail);
  };
  const fail = (error: unknown): MaybePromise<T> => {
    const step = work.throw(error);
    return step.done ? step.value : step.value.then(advance, fail);
  };
  return advance();
}
function* wait<T>(value: MaybePromise<T>): Generator<Promise<unknown>, T, unknown> {
  return value instanceof Promise ? ((yield value) as T) : value;
}
/**
 * Resident rows a chunk read copies between checkpoints (`#chunk`), and the value bytes after which
 * a run ends early. A checkpoint validates the read (`check`: the caller's signal, the snapshot) and
 * asks the task clock whether to yield (`pause`). The engine's native buffers do not call back
 * into the owner: publication, release and cancellation cannot run during the synchronous copy.
 * A run starts with a fresh view. The thresholds bound work, not wall time: on the measured Node
 * host about 0.5 µs per int128 row and 0.5 ns per value byte, excluding any threshold-crossing
 * value. One value larger than the byte threshold is copied whole in its own run.
 */
const RESIDENT_RUN_ROWS = 256;
const RESIDENT_RUN_BYTES = 256 * 1024;

/** Shared frozen hint token (ownership is validated via `MemoryReads.#hints`). */
const HINT_TOKEN: Readonly<Record<string, never>> = Object.freeze({});

/** Precomputed frozen output layouts and per-row fixed byte widths by physical layout. */
const LAYOUT_SAMPLES: readonly PhysicalType[] = [
  { kind: "bool" },
  { kind: "int32", bits: 32 },
  { kind: "float32" },
  { kind: "float64" },
  { kind: "int64" },
  { kind: "uuid" },
  { kind: "interval" },
  { kind: "text" },
  { kind: "decimal", precision: 18, scale: 2 },
];
const FROZEN_LAYOUTS = new Map<string, MemoryOutputLayout>();
const FIXED_ROW_BYTES = new Map<string, number>();
for (const sample of LAYOUT_SAMPLES) {
  const layout = layoutOf(sample);
  const shape = Object.freeze(memoryOutputLayout(sample));
  FROZEN_LAYOUTS.set(layout, shape);
  FIXED_ROW_BYTES.set(layout, memoryOutputBytes(shape, 1, 0) - 4 - (layout === "varlen" ? 4 : 0));
}

function frozenLayoutOf(type: PhysicalType): MemoryOutputLayout {
  return FROZEN_LAYOUTS.get(layoutOf(type)) ?? Object.freeze(memoryOutputLayout(type));
}

function fixedRowBytesOf(type: PhysicalType): number {
  const layout = layoutOf(type);
  return (
    FIXED_ROW_BYTES.get(layout) ??
    memoryOutputBytes(memoryOutputLayout(type), 1, 0) - 4 - (layout === "varlen" ? 4 : 0)
  );
}

function buildRequiredNeed(
  columnId: number,
  flat: FlatVector,
  source: FlatVector,
  slot: number,
  start: number,
  written: number,
  nextBytes: number,
): MemoryOutputNeed {
  const shape = memoryRowLayout(source, slot);
  // Preserve lanes already used by the completed prefix as well as the next row.
  const target = flat.data;
  const preparedInteger =
    target.layout === "int64"
      ? target.values.repr
      : target.layout === "interval"
        ? target.micros.repr
        : target.layout === "decimal" && target.coefficients.repr !== "wide"
          ? target.coefficients.repr
          : null;
  const ranks = { safe: 0, int64: 1, int128: 2 };
  const integer =
    shape.integer !== null &&
    preparedInteger !== null &&
    ranks[preparedInteger] > ranks[shape.integer]
      ? preparedInteger
      : shape.integer;
  const merged = {
    ...shape,
    integer,
    validity: shape.validity || flat.validity !== null,
    scales: shape.scales || (target.layout === "decimal" && target.scales !== null),
    specials: shape.specials || (target.layout === "decimal" && target.specials !== null),
  };
  return memoryNeed(columnId, start + written, written + 1, merged, nextBytes);
}

function* pause(check: () => void): Generator<Promise<unknown>, void, unknown> {
  check();
  if (taskClock.due()) {
    yield yieldTask();
    check();
  }
}

interface ChunkHandoff {
  readonly kind: "handoff";
  readonly written: number;
  readonly bytes: number;
  readonly yieldFirst: boolean;
  readonly required: MemoryOutputNeed | undefined;
}

type ChunkSyncOutcome = { readonly kind: "done"; readonly result: ChunkResult } | ChunkHandoff;

/** Segment-owned token validation holds descriptors only, never producer payloads. */
export class MemoryReads {
  #hints = new WeakSet<MemoryReadHint>();
  #lastHint: MemoryReadHint | null = null;
  constructor(readonly source: MemoryReadSource) {}
  /** Ending the explicit lease invalidates its lower-cost hints. */
  invalidateHints(): void {
    this.#hints = new WeakSet();
    this.#lastHint = null;
  }

  #checkContext(context: MemoryReadContext): void {
    context.signal.throwIfAborted();
    const memo = context.readers;
    // The memo reads under its own signal (`MemoryReadContext.readers`), and keeps what it reads.
    if (memo !== undefined && context.signal !== memo.signal)
      throw new TypeError("A memo read must use its memo's signal");
    if (memo !== undefined && context.once === true)
      throw new TypeError("A one-pass read cannot keep readers in a memo");
  }

  hint(request: MemoryReadRequest, context: MemoryReadContext): MaybePromise<MemoryReadHint> {
    this.#validate(request);
    this.#checkContext(context);
    if (!context.budget.allocate(1024)) throw new PageBudgetError(1024);
    try {
      const fast = this.#hintSync(request, context);
      if (fast !== null) return fast;
    } finally {
      context.budget.free(1024);
    }
    return this.#during(context, (ctx, check) => this.#hint(request, ctx, check));
  }

  /**
   * Synchronous resident fast path for `hint`: avoids allocating a per-call `AbortController`,
   * snapshot watch, `SpaceReader` wrapper, generator, and `Object.freeze` transitions when every
   * requested column is currently resident (or schema-missing) and the task clock is not due.
   * Returns `null` when any column is published or `taskClock.due()`, delegating to `#during`.
   */
  #hintSync(input: MemoryReadRequest, context: MemoryReadContext): MemoryReadHint | null {
    if (taskClock.due()) return null;
    const rows = Math.min(
      input.maxRows,
      this.source.rowCount - input.chunk * MEMORY_CHUNK_ROWS - input.startRow,
      MEMORY_CHUNK_ROWS - input.startRow,
    );
    const retained = this.source.retained?.(input.chunk) === true;
    const colCount = input.columns.length;
    const charge = (retained ? 4096 : WORK) + rows * 8 + 256 + colCount * 256;
    if (!context.budget.allocate(charge)) throw new PageBudgetError(charge);
    try {
      const cols = input.columns.slice();
      const request: MemoryReadRequest = {
        columns: cols,
        chunk: input.chunk,
        startRow: input.startRow,
        maxRows: input.maxRows,
        targetBytes: input.targetBytes,
      };
      const colShapes = new Array<MemoryOutputLayout>(colCount);
      let colIsVarlen: Uint8Array | null = null;
      let colVarlenBytes: Float64Array | null = null;
      let colVectors: Array<FlatVector | null> | null = null;
      let colMissing: Array<FlatVector | null> | null = null;
      const seenSet: Set<number> | null = colCount > 8 ? new Set<number>() : null;
      let allFastVarlen = true;
      let totalFastVarlen = 0;
      let rowBytes = 0;
      let offsetBytes = 0;
      for (let c = 0; c < colCount; c++) {
        const id = cols[c];
        if (id === undefined) throw new RangeError("Invalid memory read columns");
        if (seenSet !== null) {
          if (seenSet.has(id)) throw new RangeError("Invalid memory read columns");
          seenSet.add(id);
        } else {
          for (let j = 0; j < c; j++) {
            if (cols[j] === id) throw new RangeError("Invalid memory read columns");
          }
        }
        const type = this.source.column(id)?.type;
        if (type === undefined) throw new RangeError("Invalid memory read columns");
        const layout = layoutOf(type);
        const isVarlen = layout === "varlen";
        colShapes[c] = frozenLayoutOf(type);
        rowBytes += fixedRowBytesOf(type);
        const missing = this.source.missing?.(id) ?? null;
        const vector = missing !== null ? null : this.source.resident(id, input.chunk);
        if (missing === null && vector === null) return null;
        if (isVarlen) {
          offsetBytes += 4;
          if (
            colIsVarlen === null ||
            colVarlenBytes === null ||
            colVectors === null ||
            colMissing === null
          ) {
            colIsVarlen = new Uint8Array(colCount);
            colVarlenBytes = new Float64Array(colCount);
            colVectors = new Array<FlatVector | null>(colCount).fill(null);
            colMissing = new Array<FlatVector | null>(colCount).fill(null);
          }
          colIsVarlen[c] = 1;
          colMissing[c] = missing;
          colVectors[c] = vector;
          if (missing !== null) {
            const bytes = memoryValueBytes(missing, 0) * rows;
            colVarlenBytes[c] = bytes;
            totalFastVarlen += bytes;
          } else if (
            vector !== null &&
            vector.validity === null &&
            vector.data.layout === "varlen"
          ) {
            const sOff = vector.data.offsets;
            const bytes = (sOff[input.startRow + rows] ?? 0) - (sOff[input.startRow] ?? 0);
            colVarlenBytes[c] = bytes;
            totalFastVarlen += bytes;
          } else {
            allFastVarlen = false;
          }
        }
      }
      let count = 0;
      let outputBytes = 0;
      let exactColumnTotals = false;
      const fullFastBytes = allFastVarlen
        ? totalFastVarlen + rows * rowBytes + offsetBytes + colCount * ((rows + 31) >>> 5) * 4
        : Infinity;
      if (
        allFastVarlen &&
        Number.isSafeInteger(fullFastBytes) &&
        (rows <= 1 || fullFastBytes <= input.targetBytes)
      ) {
        count = rows;
        outputBytes = fullFastBytes;
        exactColumnTotals = true;
      } else {
        const widths = colIsVarlen !== null ? new Float64Array(rows) : null;
        if (
          colIsVarlen !== null &&
          colVarlenBytes !== null &&
          colVectors !== null &&
          colMissing !== null &&
          widths !== null
        ) {
          for (let c = 0; c < colCount; c++) {
            if (colIsVarlen[c] === 0) continue;
            let colSum = 0;
            const missing = colMissing[c];
            if (missing !== null && missing !== undefined) {
              const bytes = memoryValueBytes(missing, 0);
              for (let r = 0; r < rows; r++) widths[r] = (widths[r] ?? 0) + bytes;
              colSum = bytes * rows;
            } else {
              const vector = colVectors[c];
              if (vector === null || vector === undefined) return null;
              for (let r = 0; r < rows; r++) {
                const b = memoryValueBytes(vector, input.startRow + r);
                widths[r] = (widths[r] ?? 0) + b;
                colSum += b;
              }
            }
            colVarlenBytes[c] = colSum;
          }
        }
        let payload = 0;
        for (let n = 1; n <= rows; n++) {
          if (widths !== null) payload += widths[n - 1] ?? 0;
          const bytes = payload + n * rowBytes + offsetBytes + colCount * ((n + 31) >>> 5) * 4;
          if (!Number.isSafeInteger(bytes))
            throw new RangeError("Memory read size exceeds safe accounting units");
          if (n > 1 && bytes > input.targetBytes) break;
          count = n;
          outputBytes = bytes;
          if (bytes > input.targetBytes) break;
        }
        exactColumnTotals = count === rows;
      }
      const outputs = new Array<MemoryOutputNeed>(colCount);
      for (let c = 0; c < colCount; c++) {
        const id = cols[c];
        const shape = colShapes[c];
        if (id === undefined || shape === undefined) throw new RangeError("Missing memory column");
        let bytes = 0;
        if (
          colIsVarlen !== null &&
          colVarlenBytes !== null &&
          colVectors !== null &&
          colMissing !== null &&
          colIsVarlen[c] === 1
        ) {
          if (exactColumnTotals) {
            bytes = colVarlenBytes[c] ?? 0;
          } else {
            const missing = colMissing[c];
            if (missing !== null && missing !== undefined) {
              bytes = memoryValueBytes(missing, 0) * count;
            } else {
              const vector = colVectors[c];
              if (vector === null || vector === undefined) return null;
              for (let r = 0; r < count; r++) bytes += memoryValueBytes(vector, input.startRow + r);
            }
          }
        }
        outputs[c] = memoryNeed(id, input.startRow, count, shape, bytes);
      }
      context.signal.throwIfAborted();
      this.source.check();
      const hint: MemoryReadHint = {
        request,
        rowCount: count,
        outputs,
        outputBytes,
        residentBytes: retained ? 0 : MEMORY_READ_RESIDENT_BYTES,
        scratchBytes:
          1024 + (retained ? 4096 : WORK + DECODER_SCRATCH) + rows * 8 + 256 + colCount * 256,
        ioBytes: retained ? 0 : MAX_READ_BYTES,
        oversized: outputBytes > input.targetBytes,
        token: HINT_TOKEN,
      };
      this.#hints.add(hint);
      this.#lastHint = hint;
      return hint;
    } finally {
      context.budget.free(charge);
    }
  }
  /** One-row sizing of a run of rows from the memtable's summaries (`MemorySegment.readSummary`). */
  summary(
    request: MemorySummaryRequest,
    context: MemoryReadContext,
  ): MaybePromise<MemoryReadSummary | null> {
    this.source.check();
    const available = this.source.rowCount - request.chunk * MEMORY_CHUNK_ROWS;
    if (
      !Number.isSafeInteger(request.chunk) ||
      request.chunk < 0 ||
      !(available > 0) ||
      !Number.isInteger(request.rows) ||
      request.rows < 1 ||
      request.rows > available
    )
      throw new RangeError("Invalid memory summary rows");
    if (this.source.summary === undefined) return null;
    this.#checkContext(context);
    if (!context.budget.allocate(1024)) throw new PageBudgetError(1024);
    try {
      const fast = this.#summarySync(request, context);
      if (fast !== null) return fast;
    } finally {
      context.budget.free(1024);
    }
    return this.#during(context, (ctx, check) => this.#summary(request, ctx, check));
  }

  /**
   * Synchronous resident fast path for `summary`: avoids allocating a per-call `AbortController`,
   * snapshot watch, `SpaceReader` wrapper, and generator when every requested column is currently
   * resident (or schema-missing) with summaries already present and the task clock is not due.
   */
  #summarySync(input: MemorySummaryRequest, context: MemoryReadContext): MemoryReadSummary | null {
    if (taskClock.due()) return null;
    const firstChunk = input.chunk;
    const endChunk = firstChunk + Math.ceil(input.rows / MEMORY_CHUNK_ROWS);
    let retained = true;
    for (let chunk = firstChunk; chunk < endChunk; chunk++) {
      if (this.source.retained?.(chunk) !== true) {
        retained = false;
        break;
      }
    }
    const colCount = input.columns.length;
    const charge = (retained ? 4096 : WORK) + 8 + 256 + colCount * 256;
    if (!context.budget.allocate(charge)) throw new PageBudgetError(charge);
    try {
      const cols = input.columns;
      const seenSet: Set<number> | null = colCount > 8 ? new Set<number>() : null;
      let fixedBytes = 0;
      let largest = 0;
      let values = 0;
      for (let c = 0; c < colCount; c++) {
        const id = cols[c];
        if (id === undefined) throw new RangeError("Invalid memory read columns");
        if (seenSet !== null) {
          if (seenSet.has(id)) throw new RangeError("Invalid memory read columns");
          seenSet.add(id);
        } else {
          for (let j = 0; j < c; j++) {
            if (cols[j] === id) throw new RangeError("Invalid memory read columns");
          }
        }
        const type = this.source.column(id)?.type;
        if (type === undefined) throw new RangeError("Invalid memory read columns");
        const layout = layoutOf(type);
        const isVarlen = layout === "varlen";
        fixedBytes += fixedRowBytesOf(type) + (isVarlen ? 4 : 0);
        const missing = this.source.missing?.(id);
        if (missing) {
          const bytes = memoryValueBytes(missing, 0);
          largest += bytes;
          values += bytes * input.rows;
          continue;
        }
        let max = 0;
        for (let chunk = firstChunk; chunk < endChunk; chunk++) {
          if (this.source.resident(id, chunk) === null) return null;
          if (isVarlen) {
            const summary = this.source.summary?.(id, chunk);
            if (summary === null || summary === undefined) return null;
            if (summary.max > max) max = summary.max;
            values += summary.sum;
          }
        }
        largest += max;
      }
      const perRow = fixedBytes + colCount * 4;
      const rowBytes = largest + perRow;
      const totalBytes = values + input.rows * perRow;
      if (!Number.isSafeInteger(rowBytes) || !Number.isSafeInteger(totalBytes))
        throw new RangeError("Memory read size exceeds safe accounting units");
      context.signal.throwIfAborted();
      this.source.check();
      return Object.freeze({
        rowBytes,
        totalBytes,
        residentBytes: retained ? 0 : MEMORY_READ_RESIDENT_BYTES,
        scratchBytes: 1024 + (retained ? 4096 : WORK + DECODER_SCRATCH) + 8 + 256 + colCount * 256,
        ioBytes: retained ? 0 : MAX_READ_BYTES,
      });
    } finally {
      context.budget.free(charge);
    }
  }
  /**
   * One row, sized and filled under one routed read (`MemorySegment.readRow`): `#hint`, the
   * caller's `prepare` of the outputs it sizes, then `#chunk` per column. The same steps as a
   * `hint` and one `chunk` per column, without routing, validating and charging each call: a point
   * read (ON CONFLICT DO UPDATE's) pays that per conflicting row.
   */
  row(
    request: MemoryReadRequest,
    context: MemoryReadContext,
    prepare: (needs: readonly MemoryOutputNeed[]) => readonly ChunkOutput[],
  ): MaybePromise<readonly ChunkResult[] | null> {
    if (request.maxRows !== 1) throw new RangeError("A row read reads one row");
    this.#validate(request);
    this.#checkContext(context);
    if (!context.budget.allocate(1024)) throw new PageBudgetError(1024);
    let fellBack = false;
    try {
      const hint = this.#hintSync(request, context);
      if (hint === null) {
        fellBack = true;
      } else if (hint.rowCount === 0) {
        return null;
      } else {
        const out = prepare(hint.outputs);
        const cols = hint.request.columns;
        const results = new Array<ChunkResult>(cols.length);
        for (let c = 0; c < cols.length; c++) {
          const columnId = cols[c];
          const target = out[c];
          if (columnId === undefined || target === undefined)
            throw new RangeError("Missing row output");
          const step = this.#chunkSync(columnId, target, hint, context);
          if (step.kind === "done") {
            results[c] = step.result;
          } else {
            // Rare: published or clock due mid-row — finish remaining columns through `#during`.
            fellBack = true;
            const startCol = c;
            const handoff = step;
            context.budget.free(1024);
            return this.#during(context, (ctx, check) =>
              this.#rowResume(hint, out, results, startCol, handoff, ctx, check),
            );
          }
        }
        return results;
      }
    } finally {
      if (!fellBack) context.budget.free(1024);
    }
    // `fellBack === true` only when `#hintSync` returned `null` (1024 was not freed yet).
    context.budget.free(1024);
    return this.#during(context, (ctx, check) => this.#row(request, ctx, check, prepare));
  }

  *#rowResume(
    hint: MemoryReadHint,
    out: readonly ChunkOutput[],
    results: ChunkResult[],
    startCol: number,
    firstHandoff: ChunkHandoff,
    context: RoutedRead,
    check: () => void,
  ): Generator<Promise<unknown>, readonly ChunkResult[] | null, unknown> {
    const cols = hint.request.columns;
    for (let c = startCol; c < cols.length; c++) {
      const columnId = cols[c];
      const target = out[c];
      if (columnId === undefined || target === undefined)
        throw new RangeError("Missing row output");
      results[c] =
        c === startCol
          ? yield* this.#chunk(
              columnId,
              target,
              hint,
              context,
              check,
              firstHandoff.written,
              firstHandoff.bytes,
              firstHandoff.yieldFirst,
              firstHandoff.required,
            )
          : yield* this.#chunk(columnId, target, hint, context, check);
    }
    return results;
  }

  *#row(
    request: MemoryReadRequest,
    context: RoutedRead,
    check: () => void,
    prepare: (needs: readonly MemoryOutputNeed[]) => readonly ChunkOutput[],
  ): Generator<Promise<unknown>, readonly ChunkResult[] | null, unknown> {
    const hint = yield* this.#hint(request, context, check);
    if (hint.rowCount === 0) return null;
    const out = prepare(hint.outputs);
    const results: ChunkResult[] = [];
    for (const [c, columnId] of hint.request.columns.entries()) {
      const target = out[c];
      if (target === undefined) throw new RangeError("Missing row output");
      results.push(yield* this.#chunk(columnId, target, hint, context, check));
    }
    return results;
  }

  chunk(
    columnId: number,
    chunk: number,
    out: ChunkOutput,
    start: number,
    step: MemoryChunkStep,
  ): MaybePromise<ChunkResult> {
    this.source.check();
    const hint = step.hint,
      request = hint.request;
    if (
      (hint !== this.#lastHint && !this.#hints.has(hint)) ||
      (hint.token !== HINT_TOKEN && !Object.isFrozen(hint.token)) ||
      request.chunk !== chunk ||
      request.startRow !== start ||
      !request.columns.includes(columnId)
    )
      throw new TypeError("Memory read hint does not name this segment, column and interval");
    const context = step.context;
    this.#checkContext(context);
    if (!context.budget.allocate(1024)) throw new PageBudgetError(1024);
    let outcome: ChunkSyncOutcome;
    try {
      outcome = this.#chunkSync(columnId, out, hint, context);
    } finally {
      context.budget.free(1024);
    }
    if (outcome.kind === "done") return outcome.result;
    return this.#during(context, (ctx, check) =>
      this.#chunk(
        columnId,
        out,
        hint,
        ctx,
        check,
        outcome.written,
        outcome.bytes,
        outcome.yieldFirst,
        outcome.required,
      ),
    );
  }

  /**
   * Synchronous resident fast path for `chunk`: copies resident runs directly without creating
   * an `AbortController`, snapshot watch, `SpaceReader` wrapper, or generator. Checks
   * `context.signal.throwIfAborted()`, `this.source.check()`, and `taskClock.due()` on every
   * `RESIDENT_RUN_ROWS` / `RESIDENT_RUN_BYTES` boundary; hands off cleanly to `#during` if the
   * segment publishes or the task clock becomes due.
   */
  #chunkSync(
    columnId: number,
    out: ChunkOutput,
    hint: MemoryReadHint,
    context: MemoryReadContext,
  ): ChunkSyncOutcome {
    const r = hint.request;
    const first = r.chunk * MEMORY_CHUNK_ROWS;
    const start = r.startRow;
    const length = Math.min(MEMORY_CHUNK_ROWS, this.source.rowCount - first);
    const type = this.source.column(columnId)?.type;
    if (type === undefined) throw new RangeError("Missing memory column");
    const retained = this.source.retained?.(r.chunk) === true;
    const work = retained ? 4096 : WORK;
    if (!context.budget.allocate(work)) throw new PageBudgetError(work);
    try {
      out.flat.length = 0;
      let written = 0;
      let bytes = 0;
      let required: MemoryOutputNeed | undefined;
      const rowCount = hint.rowCount;
      for (let full = false; written < rowCount && !full;) {
        context.signal.throwIfAborted();
        this.source.check();
        if (taskClock.due()) {
          return { kind: "handoff", written, bytes, yieldFirst: true, required: undefined };
        }
        const missing = this.source.missing?.(columnId) ?? null;
        const vector = missing ?? this.source.resident(columnId, r.chunk);
        if (vector === null) {
          return { kind: "handoff", written, bytes, yieldFirst: false, required: undefined };
        }
        const runStart = written;
        const end = Math.min(rowCount, written + RESIDENT_RUN_ROWS);
        const until = bytes + RESIDENT_RUN_BYTES;
        if (missing === null) {
          const copied = copyMemoryRun(
            vector,
            start + written,
            out.flat,
            out.codes,
            written,
            end - written,
            bytes,
            until,
          );
          if (copied >= 0) {
            bytes = copied;
            written = end;
            continue;
          }
        }
        for (; written < end && bytes < until; written++) {
          const slot = missing === null ? start + written : 0;
          const size = memoryValueBytes(vector, slot);
          if (written !== runStart && size > RESIDENT_RUN_BYTES) break;
          const nextBytes = bytes + size;
          if (
            out.codes.length <= written ||
            !acceptsMemoryRow(out.flat, vector, slot, written, nextBytes)
          ) {
            required = buildRequiredNeed(
              columnId,
              out.flat,
              vector,
              slot,
              start,
              written,
              nextBytes,
            );
            full = true;
            break;
          }
          bytes = nextBytes;
          copyMemoryRow(vector, slot, out.flat, written);
          out.codes[written] = written;
        }
      }
      context.signal.throwIfAborted();
      this.source.check();
      if (taskClock.due()) {
        return { kind: "handoff", written, bytes, yieldFirst: true, required };
      }
      out.flat.length = written;
      const complete = start + written === length;
      return {
        kind: "done",
        result: {
          vector: out.flat,
          firstRow: start,
          rowCount: written,
          complete,
          reason: required !== undefined ? "need" : complete ? null : "full",
          ...(required === undefined ? {} : { need: required }),
        },
      };
    } finally {
      context.budget.free(work);
    }
  }

  #validate(r: MemoryReadRequest): void {
    this.source.check();
    const end = Math.min(MEMORY_CHUNK_ROWS, this.source.rowCount - r.chunk * MEMORY_CHUNK_ROWS);
    if (
      !Number.isSafeInteger(r.chunk) ||
      r.chunk < 0 ||
      !(end > 0) ||
      !Number.isInteger(r.startRow) ||
      r.startRow < 0 ||
      r.startRow >= end ||
      !Number.isInteger(r.maxRows) ||
      r.maxRows < 1 ||
      r.maxRows > MEMORY_CHUNK_ROWS ||
      !Number.isSafeInteger(r.targetBytes) ||
      r.targetBytes <= 0
    )
      throw new RangeError("Invalid memory read interval or byte target");
  }

  #during<T>(
    context: MemoryReadContext,
    work: (ctx: RoutedRead, check: () => void) => Generator<Promise<unknown>, T, unknown>,
  ): MaybePromise<T> {
    context.signal.throwIfAborted();
    const memo = context.readers;
    // The memo reads under its own signal (`MemoryReadContext.readers`), and keeps what it reads.
    if (memo !== undefined && context.signal !== memo.signal)
      throw new TypeError("A memo read must use its memo's signal");
    if (memo !== undefined && context.once === true)
      throw new TypeError("A one-pass read cannot keep readers in a memo");
    if (!context.budget.allocate(1024)) throw new PageBudgetError(1024);
    if (memo !== undefined) {
      // A memo read reads its pages through the memo's entry, which watches the snapshot under
      // the memo's signal (covering this read's). No per-read composite signal or watch: a
      // composite per point read on one long-lived signal costs Node a cleanup pass over every
      // earlier one (quadratic in the statement's rows).
      const signal = context.signal;
      const check = (): void => {
        this.source.check();
        signal.throwIfAborted();
      };
      const direct: RoutedRead = {
        budget: context.budget,
        pages: context.pages,
        signal,
        readers: memo,
        caches: undefined,
      };
      const execute = function* (): Generator<Promise<unknown>, T, unknown> {
        try {
          check();
          return yield* work(direct, check);
        } finally {
          context.budget.free(1024);
        }
      };
      return run(execute());
    }
    // The read's signal ends with the caller's or at the snapshot's release. It is the read's own
    // controller with one listener on the caller's signal, removed when the read ends: not an
    // `AbortSignal.any` per read, whose dependants Node's cleanup walks on every collection, so a
    // statement of many reads on one long-lived signal became quadratic (seconds-long tasks under
    // a small cap: 401,034 reads of one GROUP BY).
    const stop = ownedController();
    const signal = stop.signal;
    const parent = context.signal;
    // Its listener goes on the caller signal's owned signal (next/signals.ts).
    const watched = ownedSignal(parent);
    const forward = (): void => {
      stop.abort(parent.reason);
    };
    watched.addEventListener("abort", forward, { once: true });
    const check = (): void => {
      // The caller's first, then the snapshot (see the memo entry's check).
      parent.throwIfAborted();
      this.source.check();
      signal.throwIfAborted();
    };
    let unwatch: () => void;
    try {
      unwatch = this.source.watch(() => stop.abort(endedReason(parent)));
    } catch (error) {
      watched.removeEventListener("abort", forward);
      context.budget.free(1024);
      throw error;
    }
    // Every new read is routed through the caller. Refuse late leases before decoder install.
    const pages: SpaceReader = {
      peek: (ref, options) => {
        check();
        return context.pages.peek(ref, options);
      },
      read: async (refs, options) => {
        check();
        // The reader's own target, never this read's owned signal (see the memo entry's).
        const io = ioLink(signal);
        let lease: ReadLease;
        try {
          lease = await context.pages.read(refs, {
            ...options,
            budget: context.budget,
            signal: io.signal,
          });
        } catch (error) {
          // Cancelled meanwhile: the cancellation's reason, not the reader's failure after it.
          check();
          throw error;
        } finally {
          io.release();
        }
        try {
          check();
          return lease;
        } catch (error) {
          lease.release();
          throw error;
        }
      },
    };
    const routed: RoutedRead = {
      budget: context.budget,
      pages,
      signal,
      ...(context.once === true ? { once: true } : {}),
      caches: metadataCachesFor(context.pages),
    };
    const execute = function* (): Generator<Promise<unknown>, T, unknown> {
      try {
        check();
        return yield* work(routed, check);
      } finally {
        unwatch();
        watched.removeEventListener("abort", forward);
        context.budget.free(1024);
      }
    };
    return run(execute());
  }

  *#withReader<T>(
    columnId: number,
    context: RoutedRead,
    check: () => void,
    use: (reader: OpenedReader) => Generator<Promise<unknown>, T, unknown>,
  ): Generator<Promise<unknown>, T, unknown> {
    const memo = context.readers;
    if (memo !== undefined) return yield* this.#withMemo(memo, columnId, context, check, use);
    // Do not call a cold LazyGroupRoot.get(): its callback uses the writer's pages and budget.
    const caches = context.caches;
    const root = yield* this.#storedColumn(columnId, context);
    try {
      check();
      const stored = root.value;
      if (stored === undefined) {
        const missing = this.source.publishedMissing?.(columnId);
        if (missing !== undefined) return yield* use({ missing });
        throw new RangeError("The published memory group lacks this column");
      }
      const reader = yield* wait(
        ChunkReader.open(context.pages, stored, {
          budget: context.budget,
          signal: context.signal,
          ...(caches?.directories === undefined ? {} : { directories: caches.directories }),
          ...(context.once === true ? { once: true } : {}),
        }),
      );
      try {
        check();
        return yield* use(reader);
      } finally {
        reader.close();
      }
    } finally {
      root.release();
    }
  }

  /**
   * `#withReader` through the memo's entry for this segment: reused while the segment's published
   * root is the one it was opened on, else replaced. The readers stay open after `use`. Any failure
   * closes the entry (a reader may hold a half-loaded page); a refusal by the memo's budget is
   * reported as `MemoDeclinedError`, so the caller can read again without the memo.
   */
  *#withMemo<T>(
    memo: ReaderMemo,
    columnId: number,
    context: RoutedRead,
    check: () => void,
    use: (reader: OpenedReader) => Generator<Promise<unknown>, T, unknown>,
  ): Generator<Promise<unknown>, T, unknown> {
    check();
    if (memo.closed) throw new TypeError("A closed reader memo cannot be read through");
    const ref = this.source.publishedRoot();
    let entry = memo.entry(this);
    if (entry instanceof PublishedReaders && entry.current(ref)) memo.reuses += 1;
    else {
      // Memo reads are not wrapped (`#during`): these are the caller's own pages.
      entry = new PublishedReaders(
        this,
        ref,
        memo,
        context.pages,
        metadataCachesFor(context.pages),
      );
      memo.install(entry);
    }
    if (!(entry instanceof PublishedReaders)) throw new TypeError("Foreign reader memo entry");
    entry.enter();
    try {
      const reader = yield* entry.reader(columnId, check);
      check();
      return yield* use(reader);
    } catch (error) {
      const refused = entry.refused;
      if (memo.entry(this) === entry) memo.invalidate();
      else entry.close();
      // Only the memo's own budget refusing memory declines it; any other failure is reported.
      if (refused > 0 && isBudgetRefusal(error)) throw new MemoDeclinedError(refused);
      throw error;
    } finally {
      entry.leave();
    }
  }

  /**
   * The stored chunk of `columnId` in the published group root (undefined: the group lacks the
   * column), held under the ordinary decode's charge, `parseCharge` of the root blob, for as long
   * as the caller reads it: what an uncached read holds for its decoded root, never more. The
   * owner's cached root (a validated view, whose charge is larger) is borrowed only while this one
   * column is copied out of it, on optional room, and given back before any reader opens, as
   * page/query-roots.ts `QueryRoots.read` does. Without the caches, on refused optional room, or
   * for a one-pass read: the ordinary decode.
   */
  *#storedColumn(
    columnId: number,
    context: RoutedRead,
  ): Generator<Promise<unknown>, Held<ColumnChunk | undefined>, unknown> {
    const ref = this.source.publishedRoot();
    const ordinary = function* (): Generator<
      Promise<unknown>,
      Held<ColumnChunk | undefined>,
      unknown
    > {
      // A one-pass read leaves the page cache alone too: its root blob is read, not admitted.
      const pages: SpaceReader =
        context.once === true
          ? {
              peek: (blob, options) => context.pages.peek(blob, { ...options, once: true }),
              read: (refs, options) => context.pages.read(refs, { ...options, once: true }),
            }
          : context.pages;
      const root = yield* wait(new MetadataReader(pages).groupRoot(ref, context.budget));
      return {
        value: root.value.columns.find((c) => c.columnId === columnId),
        release: () => root.release(),
      };
    };
    const caches = context.caches;
    if (caches?.groupRoots === undefined || context.once === true) return yield* ordinary();
    const full = yield* wait(
      new MetadataReader(context.pages, caches).groupRoot(ref, context.budget),
    );
    let kept = false;
    try {
      if (!isValidatedGroupRoot(full.value)) {
        // The optional view was refused: this is the ordinary decode, held as it would be.
        kept = true;
        return {
          value: full.value.columns.find((c) => c.columnId === columnId),
          release: () => full.release(),
        };
      }
      const size = parseCharge(ref.length);
      if (!optionalParseAllocation(context.budget, size)) {
        full.release();
        kept = true; // released above
        return yield* ordinary();
      }
      let stored: ColumnChunk | undefined;
      try {
        stored = selectGroupRootColumns(full.value, [columnId])[0];
      } catch (error) {
        context.budget.free(size);
        throw error;
      }
      let released = false;
      return {
        value: stored,
        release: () => {
          if (released) return;
          released = true;
          context.budget.free(size);
        },
      };
    } finally {
      if (!kept) full.release();
    }
  }

  *#lengths(
    columnId: number,
    request: MemoryReadRequest,
    rows: number,
    context: RoutedRead,
    check: () => void,
    /** False ends the scan: no later row is wanted, and no later page is read. */
    each: (row: number, bytes: number) => boolean,
  ): Generator<Promise<unknown>, number, unknown> {
    const resident = this.#residentLengths(columnId, request, rows, each);
    if (resident) return 0;
    const from = request.chunk * MEMORY_CHUNK_ROWS + request.startRow;
    return yield* this.#withReader(columnId, context, check, function* (reader) {
      if ("missing" in reader) {
        const bytes = memoryValueBytes(reader.missing, 0);
        for (let row = 0; row < rows; row++) {
          yield* pause(check);
          if (!each(row, bytes)) break;
        }
        return 0;
      }
      let gzip = 0;
      const dictionary = reader.directory.dictionary;
      if (dictionary !== null && (dictionary.encoding & PageEncoding.gzip) !== 0)
        gzip += GZIP_MAX_PAGE_BYTES - MAX_BLOB_BYTES;
      const [first, end] = reader.pagesInRange(from, from + rows);
      let wanted = true;
      for (let page = first; page < end && wanted; page++) {
        yield* pause(check);
        yield* loadPage(reader, page, check);
        const entry = reader.directory.pages[page];
        if (entry === undefined) throw new RangeError("Missing memory page");
        if ((entry.encoding & PageEncoding.gzip) !== 0)
          gzip = Math.max(
            gzip,
            GZIP_MAX_PAGE_BYTES -
              MAX_BLOB_BYTES +
              (dictionary !== null && (dictionary.encoding & PageEncoding.gzip) !== 0
                ? GZIP_MAX_PAGE_BYTES - MAX_BLOB_BYTES
                : 0),
          );
        for (
          let row = Math.max(from, entry.firstRow);
          wanted && row < Math.min(from + rows, entry.firstRow + entry.rowCount);
          row++
        )
          wanted = each(row - from, reader.varlenBytes(row, row + 1));
        releasePage(reader, page);
      }
      return gzip;
    });
  }
  #residentLengths(
    columnId: number,
    r: MemoryReadRequest,
    rows: number,
    each: (row: number, bytes: number) => boolean,
  ): boolean {
    const missing = this.source.missing?.(columnId);
    if (missing) {
      const bytes = memoryValueBytes(missing, 0);
      for (let row = 0; row < rows && each(row, bytes); row++);
      return true;
    }
    const vector = this.source.resident(columnId, r.chunk);
    if (vector === null) return false;
    for (let row = 0; row < rows && each(row, memoryValueBytes(vector, r.startRow + row)); row++);
    return true;
  }

  /**
   * The summary of a chunk that has none: a group recovered from the log. One pass over the
   * column's lengths, kept for the next sizing. The same rows hinted one by one opened their page
   * once each: a statement over 200,000 rows after a reopen spent 10 seconds on sizing.
   */
  *#measure(
    columnId: number,
    chunk: number,
    context: RoutedRead,
    check: () => void,
  ): Generator<Promise<unknown>, { max: number; sum: number }, unknown> {
    const rows = Math.min(MEMORY_CHUNK_ROWS, this.source.rowCount - chunk * MEMORY_CHUNK_ROWS);
    const summary = { max: 0, sum: 0 };
    const request = { columns: [columnId], chunk, startRow: 0, maxRows: rows, targetBytes: 1 };
    yield* this.#lengths(columnId, request, rows, context, check, (_, bytes) => {
      summary.max = Math.max(summary.max, bytes);
      summary.sum += bytes;
      return true;
    });
    this.source.measured?.(columnId, chunk, summary);
    return summary;
  }

  /**
   * What the one-row hints of a run of rows would report, from the summaries: a row's output is its
   * value bytes plus fixed per-column terms (as in `#hint` with one row), so the largest is at most
   * the sum of each column's largest value over the run's chunks, and the total is the summed values
   * plus the fixed terms per row. Reader terms are those of a one-row hint (a retained chunk's
   * smaller terms only when every chunk of the run is retained); a published run's format envelope
   * comes from its page directories over the whole run, which covers every row's pages. Cost: the
   * columns times the run's chunks (at most a memtable's 32), never its rows, but for the first
   * reads of a recovered group (`#measure`).
   */
  *#summary(
    input: MemorySummaryRequest,
    context: RoutedRead,
    check: () => void,
  ): Generator<Promise<unknown>, MemoryReadSummary | null, unknown> {
    const firstChunk = input.chunk,
      endChunk = firstChunk + Math.ceil(input.rows / MEMORY_CHUNK_ROWS);
    let retained = true;
    for (let chunk = firstChunk; chunk < endChunk; chunk++)
      if (this.source.retained?.(chunk) !== true) retained = false;
    // The same charge as one one-row hint.
    const charge = (retained ? 4096 : WORK) + 8 + 256 + input.columns.length * 256;
    if (!context.budget.allocate(charge)) throw new PageBudgetError(charge);
    try {
      const columns = [...input.columns];
      const seen = new Set<number>();
      let gzip = 0,
        fixedBytes = 0,
        largest = 0,
        values = 0;
      for (const id of columns) {
        yield* pause(check);
        const type = this.source.column(id)?.type;
        if (seen.has(id) || type === undefined) throw new RangeError("Invalid memory read columns");
        seen.add(id);
        fixedBytes += memoryOutputBytes(memoryOutputLayout(type), 1, 0) - 4;
        const missing = this.source.missing?.(id);
        if (missing) {
          const bytes = memoryValueBytes(missing, 0);
          largest += bytes;
          values += bytes * input.rows;
          continue;
        }
        let published = false;
        let max = 0;
        for (let chunk = firstChunk; chunk < endChunk; chunk++) {
          if (layoutOf(type) === "varlen") {
            const summary =
              this.source.summary?.(id, chunk) ?? (yield* this.#measure(id, chunk, context, check));
            max = Math.max(max, summary.max);
            values += summary.sum;
          }
          if (this.source.resident(id, chunk) === null) published = true;
        }
        largest += max;
        if (!published) continue;
        // Published: the format envelope of every page the run's rows occupy.
        const first = firstChunk * MEMORY_CHUNK_ROWS;
        const envelope = yield* this.#withReader(id, context, check, function* (reader) {
          yield* pause(check);
          if ("missing" in reader) return { gzip: 0, bytes: memoryValueBytes(reader.missing, 0) };
          const [a, b] = reader.pagesInRange(first, first + input.rows);
          const dictionary =
            reader.directory.dictionary !== null &&
            (reader.directory.dictionary.encoding & PageEncoding.gzip) !== 0
              ? GZIP_MAX_PAGE_BYTES - MAX_BLOB_BYTES
              : 0;
          for (let k = a; k < b; k++)
            if (((reader.directory.pages[k]?.encoding ?? 0) & PageEncoding.gzip) !== 0)
              return { gzip: dictionary + GZIP_MAX_PAGE_BYTES - MAX_BLOB_BYTES, bytes: 0 };
          return { gzip: dictionary, bytes: 0 };
        });
        gzip = Math.max(gzip, envelope.gzip);
        // A group that lacks the column reads the catalog scalar for every row.
        largest += envelope.bytes;
        values += envelope.bytes * input.rows;
      }
      // One row: value bytes, then per column its fixed lanes, offsets and one validity word.
      const perRow = fixedBytes + columns.length * 4;
      const rowBytes = largest + perRow,
        totalBytes = values + input.rows * perRow;
      if (!Number.isSafeInteger(rowBytes) || !Number.isSafeInteger(totalBytes))
        throw new RangeError("Memory read size exceeds safe accounting units");
      return Object.freeze({
        rowBytes,
        totalBytes,
        residentBytes: retained ? 0 : MEMORY_READ_RESIDENT_BYTES + gzip,
        scratchBytes:
          1024 + (retained ? 4096 : WORK + DECODER_SCRATCH) + 8 + 256 + columns.length * 256,
        ioBytes: retained ? 0 : MAX_READ_BYTES,
      });
    } finally {
      context.budget.free(charge);
    }
  }

  *#hint(
    input: MemoryReadRequest,
    context: RoutedRead,
    check: () => void,
  ): Generator<Promise<unknown>, MemoryReadHint, unknown> {
    const rows = Math.min(
      input.maxRows,
      this.source.rowCount - input.chunk * MEMORY_CHUNK_ROWS - input.startRow,
      MEMORY_CHUNK_ROWS - input.startRow,
    );
    const retained = this.source.retained?.(input.chunk) === true;
    const charge = (retained ? 4096 : WORK) + rows * 8 + 256 + input.columns.length * 256;
    if (!context.budget.allocate(charge)) throw new PageBudgetError(charge);
    try {
      // Copy before any suspension, after charging the request/Set/output descriptors.
      const request = Object.freeze({ ...input, columns: Object.freeze([...input.columns]) });
      const seen = new Set<number>();
      for (const id of request.columns) {
        if (seen.has(id) || this.source.column(id) === undefined)
          throw new RangeError("Invalid memory read columns");
        seen.add(id);
        yield* pause(check);
      }
      const colCount = request.columns.length;
      const colTypes: PhysicalType[] = [];
      const colIsVarlen = new Uint8Array(colCount);
      const colVarlenBytes = new Float64Array(colCount);
      let allFastVarlen = true;
      let totalFastVarlen = 0;
      let gzip = 0,
        rowBytes = 0,
        offsetBytes = 0;
      for (let c = 0; c < colCount; c++) {
        yield* pause(check);
        const id = request.columns[c];
        if (id === undefined) throw new RangeError("Missing memory column");
        const type = this.source.column(id)?.type;
        if (type === undefined) throw new RangeError("Missing memory column");
        colTypes.push(type);
        const isVarlen = layoutOf(type) === "varlen";
        colIsVarlen[c] = isVarlen ? 1 : 0;
        const extraOffset = isVarlen ? 4 : 0;
        rowBytes += memoryOutputBytes(memoryOutputLayout(type), 1, 0) - 4 - extraOffset;
        offsetBytes += extraOffset;
        if (isVarlen) {
          const missing = this.source.missing?.(id);
          if (missing) {
            const bytes = memoryValueBytes(missing, 0) * rows;
            colVarlenBytes[c] = bytes;
            totalFastVarlen += bytes;
          } else {
            const vector = this.source.resident(id, request.chunk);
            if (vector !== null && vector.validity === null && vector.data.layout === "varlen") {
              const sOff = vector.data.offsets;
              const bytes = (sOff[request.startRow + rows] ?? 0) - (sOff[request.startRow] ?? 0);
              colVarlenBytes[c] = bytes;
              totalFastVarlen += bytes;
            } else {
              allFastVarlen = false;
            }
          }
        }
        // Fixed columns still need their format envelope, including recovered gzip pages.
        else if (!this.source.missing?.(id) && this.source.resident(id, request.chunk) === null)
          gzip = Math.max(
            gzip,
            yield* this.#withReader(id, context, check, function* (reader) {
              yield* pause(check);
              if ("missing" in reader) return 0;
              const [a, b] = reader.pagesInRange(
                request.chunk * MEMORY_CHUNK_ROWS + request.startRow,
                request.chunk * MEMORY_CHUNK_ROWS + request.startRow + rows,
              );
              let extra =
                reader.directory.dictionary !== null &&
                (reader.directory.dictionary.encoding & PageEncoding.gzip) !== 0
                  ? GZIP_MAX_PAGE_BYTES - MAX_BLOB_BYTES
                  : 0;
              for (let k = a; k < b; k++)
                if (((reader.directory.pages[k]?.encoding ?? 0) & PageEncoding.gzip) !== 0) {
                  extra += GZIP_MAX_PAGE_BYTES - MAX_BLOB_BYTES;
                  break;
                }
              return extra;
            }),
          );
      }
      let count = 0,
        outputBytes = 0,
        exactColumnTotals = false;
      const fullFastBytes = allFastVarlen
        ? totalFastVarlen + rows * rowBytes + offsetBytes + colCount * Math.ceil(rows / 32) * 4
        : Infinity;
      if (
        allFastVarlen &&
        Number.isSafeInteger(fullFastBytes) &&
        (rows <= 1 || fullFastBytes <= request.targetBytes)
      ) {
        count = rows;
        outputBytes = fullFastBytes;
        exactColumnTotals = true;
      } else {
        const widths = new Float64Array(rows);
        // One column past the target already ends the prefix: neither it nor a later column needs
        // the rows beyond, whose pages a published chunk would read again at every step.
        let within = rows,
          measured = 0;
        for (let c = 0; c < colCount; c++) {
          if (colIsVarlen[c] === 0) continue;
          yield* pause(check);
          const id = request.columns[c];
          if (id === undefined) throw new RangeError("Missing memory column");
          let colSum = 0;
          gzip = Math.max(
            gzip,
            yield* this.#lengths(id, request, within, context, check, (row, bytes) => {
              widths[row] = (widths[row] ?? 0) + bytes;
              colSum += bytes;
              if (colSum <= request.targetBytes) return true;
              within = Math.max(1, row);
              return false;
            }),
          );
          colVarlenBytes[c] = colSum;
          measured++;
        }
        let payload = 0;
        for (let n = 1; n <= within; n++) {
          payload += widths[n - 1] ?? 0;
          const bytes = payload + n * rowBytes + offsetBytes + colCount * Math.ceil(n / 32) * 4;
          if (!Number.isSafeInteger(bytes))
            throw new RangeError("Memory read size exceeds safe accounting units");
          if (n > 1 && bytes > request.targetBytes) break;
          count = n;
          outputBytes = bytes;
          if (bytes > request.targetBytes) break;
        }
        exactColumnTotals = count === rows;
        if (measured === 1) {
          // The rows' widths are the one column's.
          let bytes = 0;
          for (let row = 0; row < count; row++) bytes += widths[row] ?? 0;
          for (let c = 0; c < colCount; c++) if (colIsVarlen[c] === 1) colVarlenBytes[c] = bytes;
          exactColumnTotals = true;
        }
      }
      const outputs: MemoryOutputNeed[] = [];
      for (let c = 0; c < colCount; c++) {
        yield* pause(check);
        const id = request.columns[c];
        const type = colTypes[c];
        if (id === undefined || type === undefined) throw new RangeError("Missing memory column");
        let bytes = 0;
        if (colIsVarlen[c] === 1) {
          if (exactColumnTotals) {
            bytes = colVarlenBytes[c] ?? 0;
          } else {
            yield* this.#lengths(id, request, count, context, check, (_, n) => {
              bytes += n;
              return true;
            });
          }
        }
        outputs.push(
          Object.freeze(
            memoryNeed(id, request.startRow, count, Object.freeze(memoryOutputLayout(type)), bytes),
          ),
        );
      }
      const hint = Object.freeze({
        request,
        rowCount: count,
        outputs: Object.freeze(outputs),
        outputBytes,
        residentBytes: retained ? 0 : MEMORY_READ_RESIDENT_BYTES + gzip,
        scratchBytes:
          1024 +
          (retained ? 4096 : WORK + DECODER_SCRATCH) +
          rows * 8 +
          256 +
          request.columns.length * 256,
        ioBytes: retained ? 0 : MAX_READ_BYTES,
        oversized: outputBytes > request.targetBytes,
        token: Object.freeze({}),
      });
      this.#hints.add(hint);
      this.#lastHint = hint;
      return hint;
    } finally {
      context.budget.free(charge);
    }
  }

  *#chunk(
    columnId: number,
    out: ChunkOutput,
    hint: MemoryReadHint,
    context: RoutedRead,
    check: () => void,
    initialWritten = 0,
    initialBytes = 0,
    yieldFirst = false,
    initialRequired?: MemoryOutputNeed,
  ): Generator<Promise<unknown>, ChunkResult, unknown> {
    const r = hint.request,
      first = r.chunk * MEMORY_CHUNK_ROWS,
      start = r.startRow;
    const length = Math.min(MEMORY_CHUNK_ROWS, this.source.rowCount - first);
    const type = this.source.column(columnId)?.type;
    if (type === undefined) throw new RangeError("Missing memory column");
    // Covers scalar decode, object/BigInt temporaries and possible parse alignment copies.
    const retained = this.source.retained?.(r.chunk) === true;
    const work = retained ? 4096 : WORK;
    if (!context.budget.allocate(work)) throw new PageBudgetError(work);
    try {
      if (initialWritten === 0) out.flat.length = 0;
      let written = initialWritten,
        bytes = initialBytes,
        required: MemoryOutputNeed | undefined = initialRequired;
      const accept = (
        source: FlatVector,
        row: number,
        size = memoryValueBytes(source, row),
      ): boolean => {
        const nextBytes = bytes + size;
        if (
          out.codes.length <= written ||
          !acceptsMemoryRow(out.flat, source, row, written, nextBytes)
        ) {
          required = buildRequiredNeed(columnId, out.flat, source, row, start, written, nextBytes);
          return false;
        }
        bytes = nextBytes;
        return true;
      };
      let published = false;
      let pendingYield = yieldFirst;
      let yieldedFinal = false;
      if (pendingYield && (required !== undefined || written >= hint.rowCount)) {
        pendingYield = false;
        yieldedFinal = true;
        yield yieldTask();
        check();
      } else {
        // Resident rows in runs between checkpoints (`RESIDENT_RUN_ROWS`): each run reads the
        // resident vector once, after its checkpoint, and copies its rows in one straight loop.
        // Capacity and layout are still accepted row by row.
        for (let full = false; written < hint.rowCount && !full;) {
          if (pendingYield) {
            pendingYield = false;
            yield yieldTask();
            check();
          } else {
            yield* pause(check);
          }
          const missing = this.source.missing?.(columnId) ?? null;
          const vector = missing ?? this.source.resident(columnId, r.chunk);
          if (vector === null) {
            published = true;
            break;
          }
          const runStart = written,
            end = Math.min(hint.rowCount, written + RESIDENT_RUN_ROWS),
            until = bytes + RESIDENT_RUN_BYTES;
          if (missing === null) {
            const copied = copyMemoryRun(
              vector,
              start + written,
              out.flat,
              out.codes,
              written,
              end - written,
              bytes,
              until,
            );
            if (copied >= 0) {
              bytes = copied;
              written = end;
              continue;
            }
          }
          for (; written < end && bytes < until; written++) {
            const slot = missing === null ? start + written : 0;
            const size = memoryValueBytes(vector, slot);
            if (written !== runStart && size > RESIDENT_RUN_BYTES) break;
            if (!accept(vector, slot, size)) {
              full = true;
              break;
            }
            copyMemoryRow(vector, slot, out.flat, written);
            out.codes[written] = written;
          }
        }
      }
      if (published) {
        if (retained) throw new Error("Retained source recipe lost its resident storage");
        yield* this.#withReader(columnId, context, check, function* (reader) {
          if ("missing" in reader) {
            for (; written < hint.rowCount; written++) {
              yield* pause(check);
              if (!accept(reader.missing, 0)) break;
              copyMemoryRow(reader.missing, 0, out.flat, written);
              out.codes[written] = written;
            }
            return;
          }
          const scalar = scalarOutput(type);
          const mask = new Uint8Array(1),
            selected = new Uint32Array(MEMORY_CHUNK_ROWS / 32);
          const nulls = nullsOf(reader);
          if (nulls === null)
            throw new TypeError("Null predicate is unavailable for a stored column");
          let page = -1;
          for (; written < hint.rowCount; written++) {
            yield* pause(check);
            const row = first + start + written;
            const [nextPage] = reader.pagesInRange(row, row + 1);
            if (page !== nextPage) {
              if (page >= 0) releasePage(reader, page);
              yield* loadPage(reader, nextPage, check);
              page = nextPage;
            }
            if (layoutOf(type) !== "varlen") {
              reader.decodeRange(row, row + 1, scalar, 0);
              scalar.length = 1;
              if (!accept(scalar, 0)) break;
              copyMemoryRow(scalar, 0, out.flat, written);
            } else {
              reader.selectMask(nulls, row, row + 1, mask);
              const valid = mask[0] !== 1;
              const size = valid ? reader.varlenBytes(row, row + 1) : 0;
              // Metadata-only row view: the output arena is not read until capacity is proved.
              scalar.validity = selected;
              selected[0] = valid ? 1 : 0;
              if (scalar.data.layout !== "varlen") throw new TypeError("Invalid scalar layout");
              scalar.data.offsets[0] = 0;
              scalar.data.offsets[1] = size;
              if (!accept(scalar, 0)) break;
              const target = out.flat.data;
              if (target.layout !== "varlen") throw new TypeError("Invalid output layout");
              const begin = bytes - size;
              if (written === 0) target.offsets[0] = 0;
              if (valid && reader.largeValueBytes(row, row + 1) > 0) {
                let cursor = begin;
                const parts = reader.valueParts(row);
                try {
                  for (;;) {
                    const part = (yield parts.next()) as IteratorResult<Uint8Array>;
                    check();
                    if (part.done) break;
                    target.bytes.set(part.value, cursor);
                    cursor += part.value.length;
                    yield* pause(check);
                  }
                } finally {
                  yield parts.return(undefined);
                }
                if (cursor !== begin + size)
                  throw new RangeError("Streamed memory value has the wrong length");
              } else if (valid) {
                // Decode only one admitted value. Use scratch validity: a page's invisible null
                // suffix must not force a replacement of an all-valid caller output.
                const decoded: FlatVector = { ...out.flat, validity: selected };
                reader.decodeRange(row, row + 1, decoded, written);
              }
              target.offsets[written + 1] = begin + size;
              if (out.flat.validity !== null) {
                const k = written >>> 5,
                  bit = 1 << (written & 31);
                out.flat.validity[k] = valid
                  ? (out.flat.validity[k] ?? 0) | bit
                  : (out.flat.validity[k] ?? 0) & ~bit;
              }
              out.flat.length = written + 1;
            }
            out.codes[written] = written;
          }
          check();
        });
      }
      if (published) check();
      else if (!yieldedFinal) yield* pause(check);
      out.flat.length = written;
      const complete = start + written === length;
      return {
        vector: out.flat,
        firstRow: start,
        rowCount: written,
        complete,
        reason: required !== undefined ? "need" : complete ? null : "full",
        ...(required === undefined ? {} : { need: required }),
      };
    } finally {
      context.budget.free(work);
    }
  }
}

/** One precharged scalar, never an output replacement or a logical-value-size temporary. */
function scalarOutput(type: PhysicalType): FlatVector {
  const layout = layoutOf(type);
  let data: VectorData;
  switch (layout) {
    case "int64":
      data = { layout, values: { repr: "int64", values: new BigInt64Array(1) } };
      break;
    case "interval":
      data = {
        layout,
        months: new Int32Array(1),
        days: new Int32Array(1),
        micros: { repr: "int64", values: new BigInt64Array(1) },
      };
      break;
    case "decimal":
      data = {
        layout,
        coefficients: { repr: "int128", limbs: new Uint32Array(4) },
        scale: null,
        scales: new Uint16Array(1),
        specials: new Uint8Array(1),
      };
      break;
    default:
      data = allocateData(type, 1);
      break;
  }
  return { form: "flat", type, length: 0, validity: new Uint32Array(1), data };
}
