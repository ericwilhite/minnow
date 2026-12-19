/**
 * Reading stored rows by row id, for the write path's own needs: the old row an UPDATE completes
 * and re-inserts, the index keys a DELETE tombstones, and index backfill. Rows come from a
 * memtable (copied from its chunk views) or from a durable group (decoded through the page
 * format's chunk reader, pages read once per call). Output: one stored-form vector per column, in
 * request order, built in `ColumnChunk`s (so at most `MEMORY_CHUNK_ROWS` rows per call).
 */
import type { MaybePromise } from "../access/key-index.js";
import type { PageEntry } from "../format/manifest.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { ChunkReader } from "../page/reader.js";
import type { ByteBudget } from "../storage/extents.js";
import type { FlatVector, Vector, VectorData } from "../vector/vector.js";
import { MemtableMemoryError, need, type Charge } from "./bytes.js";
import { missingVector } from "./missing-value.js";
import { allocateData, dataBytes } from "../vector/vector.js";
import { isValid } from "../vector/validity.js";
import { OBJECT_OVERHEAD_BYTES } from "../memory-values.js";
import { ReadDeniedError } from "../storage/extents.js";
import { ColumnChunk, MEMORY_CHUNK_ROWS } from "./columns.js";
import { groupRootOf, type Memtable } from "./memtable.js";
import type { TableSnapshotImpl } from "./view.js";

const ONE = new Uint16Array(1);

/** A row's share of a replay read's workspace: its segment entry (an object and a list slot), and
 * its source (a list slot and an index). */
const ROW_WORKSPACE_BYTES = OBJECT_OVERHEAD_BYTES + 32;

/** One memtable chunk's or durable group's share: its list of column vectors, and each wanted
 * column's view (a vector and its data descriptor). */
function groupWorkspaceBytes(columns: number, wanted: number): number {
  return 2 * OBJECT_OVERHEAD_BYTES + columns * 8 + wanted * 2 * OBJECT_OVERHEAD_BYTES;
}

/** The column vectors one memtable chunk or durable group supplies: a column the read does not
 * want has no entry (#70 round 9 review: a placeholder vector for every unused column of every
 * row, 9.9 MB for 512 rows of 32 columns). */
type SourceVectors = ReadonlyArray<Vector | undefined>;

/**
 * Rows `rowIds` (≤ MEMORY_CHUNK_ROWS) of `table`, every column in catalog order. Durable pages are
 * charged to `budget`, by default the table's. A replay read (`budget` capped at its admission)
 * passes `shareDirectories` false: each attempt parses its chunk directories on its own budget, so
 * a refused attempt leaves none in the owner's cache and its retry needs the same.
 */
export function readRows(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget = table.snapshot.shared.budget,
  shareDirectories = true,
  /** Records what the read learns it holds at once (`KnownReadBytes`). */
  known?: KnownReadBytes,
): MaybePromise<FlatVector[]> {
  return readColumns(table, rowIds, budget, shareDirectories, null, null, known) as MaybePromise<
    FlatVector[]
  >;
}

/**
 * What one row read (`readRows`) has learned it holds at once, a lower bound: the out-of-line
 * values (page/large-value.ts) of every stored page all of whose rows it requests, and the
 * variable-length bytes of every requested row of an unpublished memtable. Such a page's
 * `largeRegion` is exactly its large values' bytes (stored raw, in parts that tile it); a
 * memtable row's value is its bytes in the memtable's chunk; and the read copies every requested
 * value into its output (`ColumnChunk.append`), which it holds whole until it returns, wherever the
 * row lives (a memtable row flushed before a retry is read from its page instead, and copied the
 * same). Recorded per segment and column: a stored group's as its chunk's directory opens, before
 * its values load; a memtable's as its rows are located, before any wait. So a read refused
 * partway has recorded what it learned of every segment it reached; a retry records the same keys
 * again, never adding twice. Anything not learned counts 0 (a group whose directory was refused,
 * a stored page some of whose rows are not requested), so the total is never too large.
 *
 * A bulk UPDATE whose rows read at once exceed what the cap admits can never be served, whatever
 * else is released (Astra High P2: 60 rows of 5 MiB beside a live query were refused as transient,
 * the read judged one 1 MiB page at a time).
 */
export class KnownReadBytes {
  readonly #bytes = new Map<string, number>();
  readonly #byColumn = new Map<number, number>();
  readonly #durable = new Map<string, number>();
  #total = 0;

  /**
   * The smallest positive durable segment read recorded so far. Because `sources` keeps every
   * finished segment's gathered vector until all segments complete, whichever durable segment
   * finishes last holds its `ChunkReader` loaded bytes alongside all segments' gathered vectors
   * simultaneously (`total + minDurable`).
   */
  #minDurable(): number {
    let min = Number.POSITIVE_INFINITY;
    for (const bytes of this.#durable.values()) if (bytes > 0 && bytes < min) min = bytes;
    return min === Number.POSITIVE_INFINITY ? 0 : min;
  }

  /** The lower-bound peak bytes held simultaneously by the row read. */
  get total(): number {
    return this.#total + this.#minDurable();
  }

  /**
   * The lower-bound peak bytes for an UPDATE whose `doubledColumnIds` keep their old values in
   * the staged new rows: during `readRows` it holds `total` (`#total + minDurable`), and during
   * `#update` it holds both the read output vector and the staged new memtable copy simultaneously.
   */
  totalFor(doubledColumnIds: ReadonlySet<number>): number {
    let doubled = this.#total;
    for (const columnId of doubledColumnIds) doubled += this.#byColumn.get(columnId) ?? 0;
    return Math.max(this.total, doubled);
  }

  record(group: number, columnId: number, bytes: number, durable = false): void {
    const key = `${String(group)}:${String(columnId)}`;
    if (durable && bytes > (this.#durable.get(key) ?? 0)) this.#durable.set(key, bytes);
    const before = this.#bytes.get(key) ?? 0;
    if (bytes <= before) return;
    const delta = bytes - before;
    this.#bytes.set(key, bytes);
    this.#byColumn.set(columnId, (this.#byColumn.get(columnId) ?? 0) + delta);
    this.#total += delta;
  }
}

/**
 * The variable-length bytes of the requested rows of one unpublished memtable segment, per column
 * (`KnownReadBytes`): exactly what the read copies of them into its output. Other layouts count 0.
 */
function recordMemtableBytes(
  known: KnownReadBytes,
  segmentIndex: number,
  columns: ReadonlyArray<{ readonly id: number }>,
  rows: ReadonlyArray<{ readonly position: number }>,
  views: ReadonlyMap<number, SourceVectors>,
): void {
  const totals = new Float64Array(columns.length);
  for (const { position } of rows) {
    const vectors = views.get(Math.floor(position / MEMORY_CHUNK_ROWS));
    if (vectors === undefined) continue;
    const index = position % MEMORY_CHUNK_ROWS;
    for (let c = 0; c < columns.length; c++) {
      const vector = vectors[c];
      if (vector?.form !== "flat" || vector.data.layout !== "varlen") continue;
      if (!isValid(vector.validity, index)) continue;
      const { offsets } = vector.data;
      totals[c] = (totals[c] ?? 0) + Math.max(0, (offsets[index + 1] ?? 0) - (offsets[index] ?? 0));
    }
  }
  for (let c = 0; c < columns.length; c++) {
    const bytes = totals[c] ?? 0;
    const column = columns[c];
    if (bytes > 0 && column !== undefined) known.record(segmentIndex, column.id, bytes);
  }
}

/** The large values of the pages of `pages` all of whose rows `positions` (ascending) names. */
function wholePagesLargeBytes(pages: readonly PageEntry[], positions: Int32Array): number {
  let total = 0,
    k = 0;
  for (const page of pages) {
    const end = page.firstRow + page.rowCount;
    while (k < positions.length && (positions[k] ?? 0) < page.firstRow) k++;
    let requested = 0,
      last = -1;
    while (k < positions.length && (positions[k] ?? 0) < end) {
      const position = positions[k] ?? 0;
      if (position !== last) requested++;
      last = position;
      k++;
    }
    if (requested === page.rowCount && page.rowCount > 0) total += page.largeRegion?.length ?? 0;
    if (k >= positions.length) break;
  }
  return total;
}

/**
 * Rows `rowIds` of `table` as `readRows` reads them for replay, but only the columns in `read`
 * (an index build's key columns): every other column is its missing value, a constant, so no
 * page of it is read and nothing of it is copied (#70 round 8: an index build read every
 * column). Vectors stay in catalog order.
 */
export function readIndexedRows(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget,
  read: ReadonlySet<number>,
): MaybePromise<{ readonly vectors: Vector[]; readonly charged: number }> {
  // Replay charges what it gathers (#70 round 8: an index build's vectors were uncharged, 8 MiB
  // a chunk of 4 KiB keys): each group's gathered vectors while they are assembled, then the
  // assembled chunk, which stays charged to `budget` until the caller frees `charged`.
  const charges = { gathered: 0, assembled: 0 };
  const done = (vectors: Vector[]) => ({ vectors, charged: charges.assembled });
  const got = readColumns(table, rowIds, budget, false, read, charges);
  return got instanceof Promise ? got.then(done) : done(got);
}

function readColumns(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget,
  shareDirectories: boolean,
  read: ReadonlySet<number> | null,
  /** When set, the vectors gathered and assembled are charged to `budget` (replay). */
  charges: { gathered: number; assembled: number } | null = null,
  known?: KnownReadBytes,
): MaybePromise<Vector[]> {
  if (rowIds.length > MEMORY_CHUNK_ROWS) throw new RangeError("readRows reads one chunk of rows");
  const columns = table.columns;
  const wanted = (columnId: number) => read === null || read.has(columnId);
  // Replay charges the assembled chunks' real arrays to `budget` before each is allocated (their
  // full capacity and every arena growth: #70 round 8 review, a one-integer key held 8,192 bytes
  // against 260 charged). A refusal is the read's own (`ReadDeniedError`): its retry is admitted
  // more.
  const assembledCharge: Charge | undefined =
    charges === null
      ? undefined
      : {
          allocate: (bytes) => {
            if (!budget.allocate(bytes)) return false;
            charges.assembled += bytes;
            return true;
          },
          free: (bytes) => {
            budget.free(bytes);
            charges.assembled -= bytes;
          },
        };
  const chunks = (): Array<ColumnChunk | null> =>
    columns.map((column) =>
      wanted(column.id) ? new ColumnChunk(column.type, assembledCharge) : null,
    );
  // Replay funds the read's workspace before building it (#70 round 9 review: it grew 9.9 MB
  // before the read's first charge): first each row's share, then each chunk's or group's.
  let workspace = 0;
  const fund = (bytes: number): void => {
    if (charges === null) return;
    if (!budget.allocate(bytes)) {
      budget.free(workspace);
      workspace = 0;
      throw new ReadDeniedError(bytes);
    }
    workspace += bytes;
  };
  const unfund = (): void => {
    if (workspace === 0) return;
    budget.free(workspace);
    workspace = 0;
  };
  fund(rowIds.length * ROW_WORKSPACE_BYTES);
  // Group the rows by segment, keeping their output slots.
  const bySegment = new Map<number, Array<{ slot: number; position: number }>>();
  const groups = new Set<number>();
  // (A row id that names no row gives back the rows' share.)
  const located = (rowId: number): number => {
    try {
      return table.locator(rowId);
    } catch (error) {
      unfund();
      throw error;
    }
  };
  rowIds.forEach((rowId, slot) => {
    const locator = located(rowId);
    const segment = Math.floor(locator / 65_536);
    let list = bySegment.get(segment);
    if (list === undefined) {
      list = [];
      bySegment.set(segment, list);
    }
    const position = locator % 65_536;
    list.push({ slot, position });
    groups.add(segment * 64 + Math.floor(position / MEMORY_CHUNK_ROWS));
  });
  fund(
    groups.size *
      groupWorkspaceBytes(columns.length, columns.filter((column) => wanted(column.id)).length),
  );
  // Each output column is filled slot by slot in request order: stage per-slot sources first.
  const sources = new Array<SourceVectors | undefined>(rowIds.length);
  const sourceIndex = new Int32Array(rowIds.length);
  const pending: Array<Promise<void>> = [];
  const borrowed = new Map<Memtable, Set<number>>();
  const release = (): void => {
    for (const [memtable, chunks] of borrowed) for (const chunk of chunks) memtable.unborrow(chunk);
    borrowed.clear();
  };
  // A failed read gives back what it charged (its retry charges again).
  const unwind = (error: unknown): never => {
    if (charges !== null) {
      budget.free(charges.gathered + charges.assembled);
      charges.gathered = charges.assembled = 0;
    }
    unfund();
    throw error;
  };
  try {
    for (const [segmentIndex, rows] of bySegment) {
      const segment = table.segments[segmentIndex];
      if (segment === undefined) throw new RangeError("A row id names no segment");
      if (segment.kind === "memory") {
        const memtable = (segment as unknown as { memtable: import("./memtable.js").Memtable })
          .memtable;
        if (memtable.published === null) {
          // One list of views per chunk, shared by its rows: only the wanted columns' (an index
          // build's keys: #70 round 8 review, 96 unsolicited views over 32 rows of four
          // columns); the rest are never read and have no entry.
          const views = new Map<number, SourceVectors>();
          for (const { slot, position } of rows) {
            const chunk = Math.floor(position / MEMORY_CHUNK_ROWS);
            let vectors = views.get(chunk);
            if (vectors === undefined) {
              let chunks = borrowed.get(memtable);
              if (chunks === undefined) borrowed.set(memtable, (chunks = new Set()));
              if (!chunks.has(chunk)) {
                memtable.borrow(chunk, -1);
                chunks.add(chunk);
              }
              vectors = columns.map((column, position) => {
                if (!wanted(column.id)) return undefined;
                const c =
                  memtable.schemaVersion === table.schemaVersion
                    ? position
                    : memtable.columns.findIndex((stored) => stored.id === column.id);
                if (c < 0) return missingVector(column, MEMORY_CHUNK_ROWS);
                const stored = memtable.chunks[c]?.[chunk];
                if (stored === undefined) throw new RangeError("A memtable row is missing");
                return stored.view();
              });
              views.set(chunk, vectors);
            }
            sources[slot] = vectors;
            sourceIndex[slot] = position % MEMORY_CHUNK_ROWS;
          }
          if (known !== undefined) recordMemtableBytes(known, segmentIndex, columns, rows, views);
          continue;
        }
        const root = groupRootOf(memtable.published.groupRoot, budget);
        pending.push(
          root instanceof Promise
            ? root.then((resolved) =>
                readGroupRows(
                  table,
                  resolved,
                  rows,
                  sources,
                  sourceIndex,
                  budget,
                  shareDirectories,
                  wanted,
                  charges,
                  known,
                  segmentIndex,
                ),
              )
            : readGroupRows(
                table,
                root,
                rows,
                sources,
                sourceIndex,
                budget,
                shareDirectories,
                wanted,
                charges,
                known,
                segmentIndex,
              ),
        );
        continue;
      }
      const root = segment.root(budget);
      if (root instanceof Promise)
        pending.push(
          root.then((resolved) =>
            readGroupRows(
              table,
              resolved,
              rows,
              sources,
              sourceIndex,
              budget,
              shareDirectories,
              wanted,
              charges,
              known,
              segmentIndex,
            ),
          ),
        );
      else
        pending.push(
          readGroupRows(
            table,
            root,
            rows,
            sources,
            sourceIndex,
            budget,
            shareDirectories,
            wanted,
            charges,
            known,
            segmentIndex,
          ),
        );
    }
    const assemble = (): Vector[] => {
      let out: Array<ColumnChunk | null>;
      try {
        out = chunks();
        fill(out);
      } catch (error) {
        if (error instanceof MemtableMemoryError) throw new ReadDeniedError(error.bytes);
        throw error;
      }
      // An unused column's placeholder is one small object over its column's shared NULL scalar,
      // charged with the chunk until the caller frees the read (#70 round 10 review: uncharged,
      // 645,736 B for 1,024 columns).
      if (charges !== null) {
        let unused = 0;
        for (const chunk of out) if (chunk === null) unused++;
        const placeholders = unused * OBJECT_OVERHEAD_BYTES;
        if (placeholders > 0 && assembledCharge?.allocate(placeholders) !== true)
          throw new ReadDeniedError(placeholders);
      }
      const vectors = out.map((chunk, c) =>
        chunk === null ? missingVector(need(columns[c]), rowIds.length) : chunk.view(),
      );
      // The groups' gathered vectors, and the workspace, are garbage once assembled.
      if (charges !== null && charges.gathered > 0) {
        budget.free(charges.gathered);
        charges.gathered = 0;
      }
      unfund();
      return vectors;
    };
    const fill = (out: ReadonlyArray<ColumnChunk | null>): void => {
      for (let slot = 0; slot < rowIds.length; slot++) {
        const source = sources[slot];
        if (source === undefined) throw new RangeError("A row was not read");
        ONE[0] = sourceIndex[slot] ?? 0;
        out.forEach((chunk, c) => {
          if (chunk === null) return;
          const vector = source[c];
          if (vector === undefined) throw new RangeError("A row lacks a column");
          chunk.append(vector, ONE, 0, 1);
        });
      }
    };
    if (pending.length === 0) {
      let result: Vector[];
      try {
        result = assemble();
      } catch (error) {
        return unwind(error);
      }
      release();
      return result;
    }
    // Every segment's read settles before the first refusal is thrown: a denied read is
    // retried with its need admitted (engine.ts #replayRead), and the other segments' pages
    // must be back in the account by then, or the retry counts them twice (#70 round 6).
    return Promise.allSettled(pending)
      .then((settled) => {
        for (const result of settled) if (result.status === "rejected") throw result.reason;
        return assemble();
      })
      .catch(unwind)
      .finally(release);
  } catch (error) {
    // If an earlier segment already started an async read before a later segment threw
    // synchronously (e.g. a peeked root hit ParseBudgetError), settle every started read before
    // freeing charges and unborrowing memtables so retries start with zero leaked bytes.
    if (pending.length > 0) {
      return Promise.allSettled(pending)
        .then(() => unwind(error))
        .finally(release);
    }
    release();
    return unwind(error);
  }
}

/**
 * Reads (and keeps, as `readRows` does) the group roots of the durable segments `rowIds` are in,
 * charged to `budget`. Replay reads them in a step of their own before the rows, so that a denied
 * rows read is retried with the same need (a root read by a denied attempt stays held).
 */
export function readRowRoots(
  table: TableSnapshotImpl,
  rowIds: readonly number[],
  budget: ByteBudget,
): MaybePromise<void> {
  const pending: Array<Promise<unknown>> = [];
  const seen = new Set<number>();
  try {
    for (const rowId of rowIds) {
      const segmentIndex = Math.floor(table.locator(rowId) / 65_536);
      if (seen.has(segmentIndex)) continue;
      seen.add(segmentIndex);
      const segment = table.segments[segmentIndex];
      if (segment === undefined) throw new RangeError("A row id names no segment");
      if (segment.kind === "memory") {
        const memtable = (segment as unknown as { memtable: Memtable }).memtable;
        if (memtable.published === null) continue;
        const root = groupRootOf(memtable.published.groupRoot, budget);
        if (root instanceof Promise) pending.push(root);
        continue;
      }
      const root = segment.root(budget);
      if (root instanceof Promise) pending.push(root);
    }
  } catch (error) {
    if (pending.length > 0) {
      return Promise.allSettled(pending).then(() => {
        throw error;
      });
    }
    throw error;
  }
  if (pending.length === 0) return;
  // Settled before the first refusal is thrown, as readRows is.
  return Promise.allSettled(pending).then((settled) => {
    for (const result of settled) if (result.status === "rejected") throw result.reason;
  });
}

async function readGroupRows(
  table: TableSnapshotImpl,
  root: import("../format/manifest.js").GroupRoot,
  rows: ReadonlyArray<{ slot: number; position: number }>,
  sources: Array<SourceVectors | undefined>,
  sourceIndex: Int32Array,
  budget: ByteBudget,
  shareDirectories: boolean,
  wanted: (columnId: number) => boolean,
  charges: { gathered: number; assembled: number } | null,
  known: KnownReadBytes | undefined,
  segmentIndex: number,
): Promise<void> {
  const shared = table.snapshot.shared;
  const positions = Int32Array.from(
    [...rows].sort((a, b) => a.position - b.position),
    (row) => row.position,
  );
  const order = [...rows].sort((a, b) => a.position - b.position);
  const vectors: Array<Vector | undefined> = [];
  // The owner's parsed directories: an UPDATE that completes rows one at a time (ON CONFLICT DO
  // UPDATE) reads the same group's chunks again for every row.
  const directories = shareDirectories ? directoryCacheFor(shared.space) : undefined;
  for (const column of table.columns) {
    const stored = root.columns.find((chunk) => chunk.columnId === column.id);
    if (!wanted(column.id)) {
      vectors.push(undefined);
      continue;
    }
    if (stored === undefined) {
      vectors.push(missingVector(column, positions.length));
      continue;
    }
    const reader = await ChunkReader.open(shared.space, stored, {
      budget,
      ...(directories === undefined ? {} : { directories }),
    });
    try {
      // Learned from the directory alone, before any value loads (`KnownReadBytes`).
      known?.record(
        segmentIndex,
        column.id,
        wholePagesLargeBytes(reader.directory.pages, positions),
        true,
      );
      await reader.load(reader.pagesForRows(positions));
      // Out-of-line values decode only once loaded.
      await reader.loadValuesOf(positions);
      const bytes = reader.gatherBytes(positions);
      const decimalInt128 = column.type.kind === "decimal" && reader.needsInt128;
      const decimalSpecials = column.type.kind === "decimal" && reader.hasDecimalSpecials;
      if (charges !== null) {
        // Charged before it is allocated (freed once the chunk is assembled).
        const gathered =
          dataBytes(column.type, positions.length, bytes) +
          (decimalInt128 ? positions.length * 8 : 0) +
          (decimalSpecials ? positions.length : 0) +
          (stored.statistics.nullCount === 0 ? 0 : Math.ceil(positions.length / 32) * 4) +
          2 * OBJECT_OVERHEAD_BYTES;
        if (!budget.allocate(gathered)) throw new ReadDeniedError(gathered);
        charges.gathered += gathered;
      }
      const targetData: VectorData =
        column.type.kind === "decimal" && (decimalInt128 || decimalSpecials)
          ? {
              layout: "decimal",
              scale: column.type.scale === null ? null : Math.max(0, column.type.scale),
              scales: column.type.scale === null ? new Uint16Array(positions.length) : null,
              coefficients: decimalInt128
                ? { repr: "int128", limbs: new Uint32Array(positions.length * 4) }
                : { repr: "int64", values: new BigInt64Array(positions.length) },
              specials: decimalSpecials ? new Uint8Array(positions.length) : null,
            }
          : allocateData(column.type, positions.length, bytes, "int64");
      const target: FlatVector = {
        form: "flat",
        type: column.type,
        length: 0,
        validity:
          stored.statistics.nullCount === 0
            ? null
            : new Uint32Array(Math.ceil(positions.length / 32)),
        // A stored page may contain any signed int64 word, 128-bit decimal coefficient, or
        // decimal special. Match the chunk reader's exact target shape before gathering OLD
        // values for keys, RETURNING and row completion.
        data: targetData,
      };
      reader.gather(positions, target, 0);
      target.length = positions.length;
      vectors.push(target);
    } finally {
      reader.close();
    }
  }
  order.forEach((row, k) => {
    sources[row.slot] = vectors;
    sourceIndex[row.slot] = k;
  });
}

const BACKFILL_CHUNK_ROWS = 4096;

/**
 * Sequentially scans every live row of `table`, reading ONLY the columns in `wanted` (every other
 * column is a zero-copy constant placeholder). Opens durable `ChunkReader`s once per segment per
 * indexed column, borrows in-memory chunks directly without copying, and yields contiguous
 * `baseRowId` whenever a chunk has no deletions.
 */
export async function scanProjectedSegments(
  table: TableSnapshotImpl,
  wanted: ReadonlySet<number>,
  readWithBudget: <T>(read: () => MaybePromise<T>) => MaybePromise<T>,
  onChunk: (
    vectors: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    count: number,
  ) => MaybePromise<void>,
): Promise<void> {
  const columns = table.columns;
  const shared = table.snapshot.shared;
  const budget = shared.budget;
  const directories = directoryCacheFor(shared.space);
  const wantedIndices: number[] = [];
  for (let c = 0; c < columns.length; c++) {
    const col = columns[c];
    if (col !== undefined && wanted.has(col.id)) wantedIndices.push(c);
  }
  for (const segment of table.segments) {
    if (segment.liveRowCount === 0) continue;
    const deletions = await readWithBudget(() => segment.deletions());
    const segFirstRowId = table.rowId(segment.index * 65_536);
    if (segment.kind === "memory") {
      const memtable = (segment as unknown as { memtable: Memtable }).memtable;
      if (memtable.published === null) {
        const chunkCount = Math.ceil(segment.rowCount / MEMORY_CHUNK_ROWS);
        const colMap = wantedIndices.map((c) => {
          const column = need(columns[c]);
          return memtable.schemaVersion === table.schemaVersion
            ? c
            : memtable.columns.findIndex((stored) => stored.id === column.id);
        });
        for (let chunk = 0; chunk < chunkCount; chunk++) {
          const basePos = chunk * MEMORY_CHUNK_ROWS;
          const chunkLen = Math.min(MEMORY_CHUNK_ROWS, segment.rowCount - basePos);
          let deletedCount = 0;
          if (deletions !== null) {
            for (let p = 0; p < chunkLen; p++) {
              if (deletions.isDeleted(basePos + p)) deletedCount++;
            }
          }
          if (deletedCount === chunkLen) continue;
          memtable.borrow(chunk, -1);
          try {
            const vectors: Vector[] = columns.map((column) => missingVector(column, chunkLen));
            for (let wi = 0; wi < wantedIndices.length; wi++) {
              const c = wantedIndices[wi] ?? 0;
              const mc = colMap[wi] ?? -1;
              if (mc < 0) continue;
              const stored = memtable.chunks[mc]?.[chunk];
              if (stored === undefined) throw new RangeError("A memtable row is missing");
              vectors[c] = stored.view();
            }
            if (deletedCount === 0) {
              const out = onChunk(vectors, null, segFirstRowId + basePos, chunkLen);
              if (out instanceof Promise) await out;
            } else {
              const liveCount = chunkLen - deletedCount;
              const liveRows = new Uint16Array(liveCount);
              const liveIds = new Array<number>(liveCount);
              let outIdx = 0;
              for (let p = 0; p < chunkLen; p++) {
                if (deletions?.isDeleted(basePos + p) === true) continue;
                liveRows[outIdx] = p;
                liveIds[outIdx] = segFirstRowId + basePos + p;
                outIdx++;
              }
              const out = onChunk(vectors, liveRows, liveIds, liveCount);
              if (out instanceof Promise) await out;
            }
          } finally {
            memtable.unborrow(chunk);
          }
        }
        continue;
      }
      const root = await readWithBudget(() =>
        groupRootOf(need(memtable.published).groupRoot, budget),
      );
      await scanDurableGroup(
        table,
        root,
        segment.rowCount,
        segFirstRowId,
        deletions,
        wantedIndices,
        directories,
        readWithBudget,
        onChunk,
      );
      continue;
    }
    const root = await readWithBudget(() => segment.root(budget));
    await scanDurableGroup(
      table,
      root,
      segment.rowCount,
      segFirstRowId,
      deletions,
      wantedIndices,
      directories,
      readWithBudget,
      onChunk,
    );
  }
}

async function scanDurableGroup(
  table: TableSnapshotImpl,
  root: import("../format/manifest.js").GroupRoot,
  rowCount: number,
  segFirstRowId: number,
  deletions: import("../access/snapshot.js").DeletionVector | null,
  wantedIndices: readonly number[],
  directories: ReturnType<typeof directoryCacheFor>,
  readWithBudget: <T>(read: () => MaybePromise<T>) => MaybePromise<T>,
  onChunk: (
    vectors: readonly Vector[],
    rows: Uint16Array | null,
    rowIds: readonly number[] | number,
    count: number,
  ) => MaybePromise<void>,
): Promise<void> {
  const columns = table.columns;
  const shared = table.snapshot.shared;
  const budget = shared.budget;
  const readers: Array<{
    readonly colIdx: number;
    readonly column: (typeof columns)[number];
    readonly stored: NonNullable<(typeof root.columns)[number]>;
    readonly reader: ChunkReader;
  }> = [];
  try {
    for (const colIdx of wantedIndices) {
      const column = need(columns[colIdx]);
      const stored = root.columns.find((chunk) => chunk.columnId === column.id);
      if (stored === undefined) continue;
      const reader = await readWithBudget(() =>
        ChunkReader.open(shared.space, stored, {
          budget,
          ...(directories === undefined ? {} : { directories }),
        }),
      );
      readers.push({ colIdx, column, stored, reader });
    }
    for (let from = 0; from < rowCount; from += BACKFILL_CHUNK_ROWS) {
      const end = Math.min(rowCount, from + BACKFILL_CHUNK_ROWS);
      const span = end - from;
      let deletedCount = 0;
      if (deletions !== null) {
        for (let p = from; p < end; p++) if (deletions.isDeleted(p)) deletedCount++;
      }
      if (deletedCount === span) continue;
      const liveCount = span - deletedCount;
      const positions = new Int32Array(liveCount);
      let rowIds: number | number[];
      if (deletedCount === 0) {
        for (let k = 0; k < liveCount; k++) positions[k] = from + k;
        rowIds = segFirstRowId + from;
      } else {
        const ids = new Array<number>(liveCount);
        let k = 0;
        for (let p = from; p < end; p++) {
          if (deletions?.isDeleted(p) === true) continue;
          positions[k] = p;
          ids[k] = segFirstRowId + p;
          k++;
        }
        rowIds = ids;
      }
      const vectors: Vector[] = columns.map((column) => missingVector(column, liveCount));
      for (const entry of readers) {
        const { colIdx, column, stored, reader } = entry;
        await readWithBudget(() => reader.load(reader.pagesForRows(positions)));
        await readWithBudget(() => reader.loadValuesOf(positions));
        const bytes = reader.gatherBytes(positions);
        const decimalInt128 = column.type.kind === "decimal" && reader.needsInt128;
        const decimalSpecials = column.type.kind === "decimal" && reader.hasDecimalSpecials;
        const targetData: VectorData =
          column.type.kind === "decimal" && (decimalInt128 || decimalSpecials)
            ? {
                layout: "decimal",
                scale: column.type.scale === null ? null : Math.max(0, column.type.scale),
                scales: column.type.scale === null ? new Uint16Array(liveCount) : null,
                coefficients: decimalInt128
                  ? { repr: "int128", limbs: new Uint32Array(liveCount * 4) }
                  : { repr: "int64", values: new BigInt64Array(liveCount) },
                specials: decimalSpecials ? new Uint8Array(liveCount) : null,
              }
            : allocateData(column.type, liveCount, bytes, "int64");
        const target: FlatVector = {
          form: "flat",
          type: column.type,
          length: 0,
          validity:
            stored.statistics.nullCount === 0 ? null : new Uint32Array(Math.ceil(liveCount / 32)),
          data: targetData,
        };
        reader.gather(positions, target, 0);
        target.length = liveCount;
        vectors[colIdx] = target;
      }
      const out = onChunk(vectors, null, rowIds, liveCount);
      if (out instanceof Promise) await out;
    }
  } finally {
    for (const entry of readers) entry.reader.close();
  }
}
