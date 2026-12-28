/**
 * The write path's sizing: what a step of rows charges the row account when it is stored in
 * memtables (the chunks and memtables it opens, the arenas it grows and the key deltas it
 * extends), what deletion marks cost (`markQuote`, which `MarkTable` charges by), and what a
 * staged group's memtable is admitted for (`stagedGroupBytes`). An insert (write/transaction.ts
 * `TableWriterImpl`) and log replay (write/engine.ts `#replayRows`) admit a step before they
 * append, so a memtable append never meets a refused charge it could have waited for. A step is
 * at most `MEMORY_CHUNK_ROWS` rows. The sizes docs/engine/memory.mdx states are these
 * (step-charge-docs.test.ts).
 */
/* eslint-disable @typescript-eslint/prefer-for-of -- Replay charges every step of every commit
   here: a `for...of` iterator per loop was 4.8 MB of allocation per 25 opens of 2,048 wide rows
   in commits of 8, and its GC most of their replay's extra CPU (#70 round 13). */
import { orderedSlabBytes } from "./ordered-entries.js";
import type { TableDef } from "../access/catalog.js";
import { MAX_LSN } from "../access/snapshot.js";
import { layoutOf, type PhysicalType } from "../types.js";
import { LogCorruptionError } from "../format/log-frame.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import type { ByteCharge } from "../vector/varlen.js";
import { int128At } from "../vector/int128.js";
import { BATCH_TARGET_BYTES, type FlatVector, type Vector } from "../vector/vector.js";
import {
  initialBytes,
  isNullAt,
  MEMORY_CHUNK_ROWS,
  newChunkBytes,
  sourceSlot as sharedSourceSlot,
  type ColumnChunk,
} from "./columns.js";
import { indexMaximumKeyBytes } from "./index-limits.js";
import {
  type DeltaOverlap,
  freshDeltaAppendBytes,
  freshOrderBytes,
  KEY_DELTA_INITIAL_BYTES,
  KEY_DELTA_OBJECT_BYTES,
  type KeyDelta,
} from "./key-hash.js";

/** What a new memtable's key delta takes before its first entry: its first arrays, and in replay
 * its objects beside them (engine.ts `liveMemtable`, as a staged group's deltas charge them). */
function freshDeltaBytes(t: Pick<StepTable, "replay">): number {
  return KEY_DELTA_INITIAL_BYTES + (t.replay === true ? KEY_DELTA_OBJECT_BYTES : 0);
}
import { MEMTABLE_BYTES, type Memtable } from "./memtable.js";
import { MemtableMemoryError, need } from "./bytes.js";

// Module-local copies of imported bindings read inside per-row loops. A local binding is a
// plain constant load; an imported one is a live-binding read on every iteration, which V8 does
// not hoist out of the loop (and is a getter call under SSR-style module transforms).
const sourceSlot: typeof sharedSourceSlot = sharedSourceSlot;

/** Per-row undo an insert of a table with full-text columns keeps (write/transaction.ts). */
export const FTS_ROW_UNDO_BYTES = 32;

/** A bounded slice of physical rows or of a selected-row list. No per-row iterator/result. */
export interface RowPlan {
  readonly rows: Uint16Array | null;
  readonly from: number;
  readonly count: number;
}

/** The table a step is stored into, as the step sees it when it is sized. */
export interface StepTable {
  /** The stored columns (`input[c]` is column `c`) and the table's indexes. */
  readonly def: TableDef;
  /** Whether an index is invalid (its keys are not kept). */
  invalid(indexId: number): boolean;
  /** The table's newest memtable, if any (`liveMemtable` decides whether it takes the rows). */
  live(): Memtable | undefined;
  /** The memtable row limit a new memtable takes, when configured. */
  readonly memtableRows: number | undefined;
  /**
   * Log replay (write/engine.ts `#replayRows`, `#backfill`): charged what the step stores. A
   * replay step runs alone and holds its admitted rows and metadata until it has stored them
   * (`#replayStep`). A live insert keeps the wider bounds (2 × input for a fresh arena or a key,
   * growth against any live memtable, text arenas summed): their slack covers admitted rows
   * reclaimed before the step stores them and the rollback pin no step charges, which exact charges
   * expose. A live step's key batch is charged apart (`liveKeyBatchBytes`).
   */
  readonly replay?: boolean;
  /**
   * An index backfill (write/engine.ts `#backfill`): its entries go into `live()` whether it is
   * full or not, so their leaves split among that memtable's entries (#70 round 5).
   */
  readonly backfill?: boolean;
  /**
   * Replay's cheap upper bound of a step (#70 round 9): every entry a new key, and a varlen key's
   * bytes twice its input (as if every byte were 0x00), counted in O(1) a column. Admitted when the
   * row account can be grown by it at once (write/engine.ts `#replayStepBounded`); otherwise the
   * exact charge is computed and admitted, so a refusal names the exact need. Counting distinct
   * keys and escaped bytes per row was about a fifth of a replay's time.
   */
  readonly bound?: boolean;
  /** Replay's exact charge: what a step's keys are found in the live key delta with
   * (`deltaKeys`, `KeyLookup`). Write/engine.ts holds it admitted for the whole replay, as wide as
   * the longest key the table's indexes accept (`lookupWidth`), so pricing never depends on credit
   * the row account may give back (#124 review P2-1). Absent, or a key too long for it: the key
   * counts as new. */
  readonly lookup?: () => KeyLookup | undefined;
  /** The input vector of a key column. */
  key(input: readonly Vector[], columnId: number): Vector;
}

export function inputBytes(vector: Vector, plan: RowPlan): number {
  if (vector.form === "flat" && vector.data.layout === "varlen" && plan.rows === null)
    return (
      (vector.data.offsets[plan.from + plan.count] ?? 0) - (vector.data.offsets[plan.from] ?? 0)
    );
  if (
    vector.type.kind !== "text" &&
    vector.type.kind !== "bytes" &&
    vector.type.kind !== "enum" &&
    vector.type.kind !== "json" &&
    vector.type.kind !== "array"
  )
    return 0;
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  let bytes = 0;
  for (let i = plan.from; i < plan.from + plan.count; i++) {
    sourceSlot(vector, plan.rows === null ? i : (plan.rows[i] ?? 0), slot);
    if (slot.index < 0 || slot.flat.data.layout !== "varlen") continue;
    bytes +=
      (slot.flat.data.offsets[slot.index + 1] ?? 0) - (slot.flat.data.offsets[slot.index] ?? 0);
  }
  return bytes;
}

/**
 * Whether the newest memtable takes `rows` new rows of `schemaVersion`: the one rule
 * `liveMemtable` (write/engine.ts) decides by and every charge here sizes by. A live memtable of
 * the schema takes them when it holds no rows (even full by bytes: an index backfill fills an
 * empty one by its key deltas, #70 round 4), or when it is not full and either has room for the
 * step or still holds rows a reader cannot see. Otherwise every row goes to a new memtable, and
 * the live one's arenas, key deltas and leaves grow by nothing.
 */
export function memtableTakes(
  live: Memtable | undefined,
  schemaVersion: number,
  rows: number,
): boolean {
  if (live?.state !== "live" || live.schemaVersion !== schemaVersion) return false;
  if (rows === 0 || live.rowCount === 0) return true;
  if (live.full) return false;
  return (
    live.capacity >= Math.min(rows, MEMORY_CHUNK_ROWS) || live.visibleRows(MAX_LSN) < live.rowCount
  );
}

/** Whether the live memtable takes a step of `rows` rows (`memtableTakes`). */
export function takesRows(
  t: StepTable,
  live: Memtable | undefined,
  rows: number,
): live is Memtable {
  return live !== undefined && memtableTakes(live, t.def.schemaVersion, rows);
}

/**
 * The arena a fresh chunk grows to for one row of `data` bytes: one resize, from its first 256
 * bytes (counted in `newChunkBytes`) straight to the power of two the row needs
 * (`ColumnChunk.#putBytes`); the 256 bytes are given back once it is copied.
 */
export function oneRowArenaBytes(data: number): number {
  if (data <= 256) return 0;
  let size = 512;
  while (size < data) size *= 2;
  return size;
}

/**
 * Whether the step's rows of `vector` reach a chunk in one copy (`ColumnChunk.append`'s dense
 * path: no row selection, a flat varlen vector with no nulls, and a chunk with no nulls; the
 * memtable splits a step at chunk boundaries). The chunk's arena then resizes once, to the size
 * it needs, with no replaced half beside it (#70 round 11 review, P1: two 4 MiB text rows were
 * quoted 25.2 MB for a step that peaks at 16.8 MB, refusing caps up to 40 MiB).
 */
function denseAppend(vector: Vector, plan: RowPlan, chunkHasNulls: boolean): boolean {
  return (
    plan.rows === null &&
    !chunkHasNulls &&
    vector.form === "flat" &&
    vector.validity === null &&
    vector.data.layout === "varlen"
  );
}

/**
 * The most an arena of `initial` bytes, `filled` of them used, holds at once while the step's values
 * of `vector` arrive one at a time (`ColumnChunk.#copyBytes`: past its length it doubles until the
 * values fit, the replaced arena beside the new one during the copy).
 */
function arenaGrowthPeak(vector: Vector, plan: RowPlan, initial: number, filled = 0): number {
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  let capacity = initial,
    used = filled,
    peak = initial;
  for (let i = plan.from; i < plan.from + plan.count; i++) {
    sourceSlot(vector, plan.rows === null ? i : (plan.rows[i] ?? 0), slot);
    if (slot.index < 0 || slot.flat.data.layout !== "varlen") continue;
    const offsets = slot.flat.data.offsets;
    const length = (offsets[slot.index + 1] ?? 0) - (offsets[slot.index] ?? 0);
    if (length === 0) continue;
    if (used + length > capacity) {
      let size = capacity * 2;
      while (size < used + length) size *= 2;
      peak = Math.max(peak, capacity + size);
      capacity = size;
    }
    used += length;
  }
  return peak;
}

/**
 * Extras for a replayed int64, decimal coefficient or interval micros vector. Count
 * retained buffers per chunk and the replaced coefficient array once per step. A
 * decimal's first special need not arrive when its coefficients widen. Live inserts
 * and other layouts keep their general bounds.
 */
function numericLazy(
  t: StepTable,
  vector: Vector | undefined,
  chunk?: ColumnChunk,
): { readonly retained: number; readonly widens: boolean } | null {
  if (t.replay !== true || vector?.form !== "flat") return null;
  const data = vector.data;
  if (data.layout !== "int64" && data.layout !== "decimal" && data.layout !== "interval")
    return null;
  const n = MEMORY_CHUNK_ROWS;
  let retained = vector.validity !== null && chunk?.validity == null ? n / 8 : 0;
  const repr =
    data.layout === "decimal"
      ? data.coefficients.repr
      : data.layout === "interval"
        ? data.micros.repr
        : data.values.repr;
  if (data.layout === "decimal" && data.specials !== null && chunk?.specials == null) retained += n;
  const limbs = (repr === "int128" || repr === "wide") && chunk?.limbs == null;
  // Moving from 8-byte coefficients to 16-byte limbs keeps 8n more and temporarily
  // overlaps the old 8n. Only the overlap can be shared across columns.
  if (limbs) retained += n * 8;
  return {
    retained,
    widens: limbs || (repr === "int64" && chunk?.safe !== null),
  };
}

/** The widened int64 array a step may hold beside the safe one while one chunk widens. */
const WIDEN_BYTES = MEMORY_CHUNK_ROWS * 8;

/**
 * What the step's rows open before they are stored: each new chunk's fixed arrays for every
 * column (`newChunkBytes`), and for a new memtable its key deltas and summary arrays. A step
 * takes at most `MEMORY_CHUNK_ROWS` rows; the live memtable (when it can take rows, as
 * `liveMemtable` decides) opens the chunks its rows reach past its last, and a new memtable
 * takes what it cannot.
 */
export function opening(t: StepTable, input: readonly Vector[], plan: RowPlan): number {
  return openingParts(t, input, plan).bytes;
}

/**
 * `opening`, and the part of it that is replay's new chunks at their peaks (`chunks`: their
 * arrays and arenas), which a crossing step's charge prices after the old chunk's arenas finish
 * (`stepCharge`): `Memtable.append` makes a new chunk only once the old one is full. And for
 * replay, those chunks at their final sizes (`settled`), and the part that is a new memtable's
 * key deltas' growth (`deltas`: each delta's growth plus the largest replaced half of any of
 * them, as `deltaCharge`), which its charge prices after the append, beside the settled chunks:
 * `#putEntries` puts a step's keys once its rows are in.
 */
function openingParts(
  t: StepTable,
  input: readonly Vector[],
  plan: RowPlan,
): {
  readonly bytes: number;
  readonly chunks: number;
  readonly settled: number;
  readonly deltas: number;
} {
  const columns = t.def.columns;
  const live = t.live();
  // Replay: the rows the live memtable's partial last chunk takes reach no new chunk's arena
  // (`Memtable.append` splits a step at a chunk boundary); a new chunk's arena is sized from
  // the rows after them.
  let fresh = plan;
  if (
    t.replay === true &&
    takesRows(t, live, plan.count) &&
    live.rowCount % MEMORY_CHUNK_ROWS > 0
  ) {
    const skip = Math.min(
      plan.count,
      live.capacity,
      MEMORY_CHUNK_ROWS - (live.rowCount % MEMORY_CHUNK_ROWS),
    );
    fresh = { rows: plan.rows, from: plan.from + skip, count: plan.count - skip };
  }
  // A new chunk at its peak. A live insert sums its columns'. Replay follows `Memtable.append`,
  // which makes and fills a new chunk's columns in order: a column's arena peaks (a replaced half
  // beside each resize) beside the earlier columns at their final sizes, before any later
  // column's arrays exist (#70 round 18 gate: a text arena's replaced half was summed with the
  // arrays of the INT columns after it).
  let chunkSet = 0,
    settled = 0,
    varlen = 0,
    widen = 0;
  for (let c = 0; c < columns.length; c++) {
    const column = need(columns[c]);
    const lazy = numericLazy(t, input[c]);
    let fixed: number,
      arena = 0,
      kept = 0;
    if (lazy === null) fixed = newChunkBytes(column.type);
    else {
      fixed = initialBytes(layoutOf(column.type), column.type) + lazy.retained;
      if (lazy.widens) widen = WIDEN_BYTES;
    }
    if (layoutOf(column.type) === "varlen") varlen++;
    // The chunk's 256-byte arena may double several times within the step: its final size
    // and the replaced half beside it (as in `#growth`), beyond the `2 × input` the estimate
    // already counts for these bytes. One row resizes it once, to the size it needs
    // (`ColumnChunk.#putBytes`): no replaced half then. Replay charges exactly that peak here
    // for several rows (its `stepCharge` counts no `2 × input` for them; #70 round 4: a
    // 2,048-row step of 2 KiB values was charged 8 MiB for an arena that peaks at 6 MiB), and its
    // one-row resize in `stepCharge`.
    // A dense append (`denseAppend`; a fresh chunk has no nulls) resizes once: no half.
    const vector = input[c];
    const data = layoutOf(column.type) === "varlen" ? inputBytes(need(vector), fresh) : 0;
    if (data > 256 && vector !== undefined) {
      let size = 512;
      while (size < data) size *= 2;
      const half = fresh.count > 1 && !denseAppend(vector, fresh, false) ? size / 2 : 0;
      arena =
        t.replay === true
          ? plan.count > 1
            ? // Replay's exact charge follows the arena as its values arrive, one resize at a
              // time, the replaced arena beside the new one (#70 round 12 review, P1: a NULL
              // and one 8 MiB value were quoted a replaced 8 MiB half that never exists, and the
              // open was refused up to 40 MiB where main opened at 38). The bound too: it is a
              // quote other work waits behind.
              half === 0
              ? size - 256
              : arenaGrowthPeak(vector, fresh, 256) - 256
            : 0
          : Math.max(0, size + half - 256 - 2 * data);
      // Filled, the arena keeps its final size (its first 256 bytes, in `fixed`, go back).
      if (arena > 0) kept = size - 256;
    }
    if (t.replay === true) {
      chunkSet = Math.max(chunkSet, settled + fixed + arena);
      settled += fixed + kept;
    } else chunkSet += fixed + arena;
  }
  // Replay fills each delta while the preceding deltas are at their final sizes.
  let freshDeltas = 0,
    freshPeak = 0;
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (!t.invalid(index.id)) {
      const added = deltaKeys(t, input, plan, index.columnIds);
      freshDeltas += freshDeltaAppendBytes(added.keys, added.entries, added.keyBytes, OVERLAP);
      if (t.replay === true) {
        freshPeak = Math.max(freshPeak, freshDeltas);
        freshDeltas -= OVERLAP.overlap;
      }
    }
  }
  if (t.replay === true) freshDeltas = freshPeak;
  const memtable = (limit: number) =>
    t.def.indexes.length * freshDeltaBytes(t) +
    freshDeltas +
    columns.length * 4 +
    2 * 8 * varlen * Math.ceil(limit / MEMORY_CHUNK_ROWS);
  let bytes = 0,
    chunks = 0,
    filled = 0,
    deltas = 0,
    rest = plan.count;
  if (takesRows(t, live, plan.count) && rest > 0) {
    const take = Math.min(rest, live.capacity);
    const first = Math.floor(live.rowCount / MEMORY_CHUNK_ROWS),
      last = Math.floor((live.rowCount + take - 1) / MEMORY_CHUNK_ROWS),
      existing = live.chunks[0]?.length ?? 0;
    const opened = Math.max(0, last - Math.max(first, existing) + 1);
    bytes += chunkSet * opened;
    if (t.replay === true) {
      chunks += chunkSet * opened;
      filled += settled * opened;
    }
    // Rows that fill the live memtable's partial last chunk may allocate its lazy arrays there
    // (a first NULL's bitmap, a widening), as `stepCharge` prices a step that stays in it (#70
    // round 16 review, P2: 32 columns' first bitmaps were left out when the step crossed into a
    // new chunk).
    if (first < existing)
      for (let c = 0; c < columns.length; c++) {
        const chunk = live.chunks[c]?.[first];
        if (chunk === undefined) continue;
        const priced = numericLazy(t, input[c], chunk);
        if (priced === null) bytes += chunk.lazyBytes;
        else {
          bytes += priced.retained;
          if (priced.widens) widen = WIDEN_BYTES;
        }
      }
    // A memtable charges its summaries with its first rows.
    if (live.rowCount === 0)
      bytes += memtable(live.limit) - t.def.indexes.length * freshDeltaBytes(t) - freshDeltas;
    rest -= take;
  }
  if (rest > 0) {
    const opened = Math.ceil(rest / MEMORY_CHUNK_ROWS);
    bytes += memtable(t.memtableRows ?? live?.limit ?? MEMORY_CHUNK_ROWS) + chunkSet * opened;
    if (t.replay === true) {
      chunks += chunkSet * opened;
      filled += settled * opened;
      deltas = freshDeltas;
    }
  }
  // A new chunk may widen as its rows arrive: one widened array beside the step's chunks at most.
  return { bytes: bytes > 0 ? bytes + widen : bytes, chunks, settled: filled, deltas };
}

/**
 * What an insert step charges beyond its per-row metadata (`#rowMetadata`), recomputed after
 * relief: a freeze or stage while the step waits changes the memtable its rows reach.
 * - **Rows into chunks the live memtable already has** (`#intoLiveChunks`): exactly what they
 *   allocate there, the arenas' growth with the resize overlap (`#growth`) and each chunk's
 *   lazy arrays (`ColumnChunk.lazyBytes`).
 * - **Otherwise:** what the step opens (`#opening`), plus the larger of the fresh arenas and the
 *   live arenas' growth. A fresh arena takes `2 × input` (the next power of two at most doubles
 *   the value); a replayed one-row step, exactly its one resize (`oneRowArenaBytes`: a 14 MiB
 *   value takes 16 MiB, not 28). Before, both were charged (their sum), 2.0-3.0× what the step
 *   allocates.
 * Both add the key deltas' growth (`#deltaGrowth`). Native capacity growth is paid before the
 * append; a frozen or staged memtable's arenas count nothing here, so the next small batch
 * never waits for a stale multi-MiB growth.
 */
export function stepCharge(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  const live = t.live();
  if (live !== undefined && intoLiveChunks(t, live, plan)) {
    let lazy = 0;
    let widen = 0;
    for (let c = 0; c < live.chunks.length; c++) {
      const chunk = live.chunks[c]?.at(-1);
      if (chunk === undefined) continue;
      const priced = numericLazy(t, columns[c], chunk);
      if (priced === null) lazy += chunk.lazyBytes;
      else {
        lazy += priced.retained;
        if (priced.widens) widen = WIDEN_BYTES;
      }
    }
    lazy += widen;
    if (t.replay !== true)
      return (
        growth(t, columns, plan) +
        lazy +
        deltaGrowth(t, columns, plan) +
        liveKeyBatchBytes(t, columns, plan, WIDEST.bytes)
      );
    // Replay appends a step's rows, then puts their keys (`#putEntries`): the arenas' replaced
    // halves are gone before a key delta grows (`REPLAY_DUP_TEXT_INDEX_SLACK`: a text index's
    // 8 MiB key arena resize was summed with the text arena's).
    const grown = arenaGrowth(t, columns, plan);
    return lazy + Math.max(grown.peak, grown.final + deltaCharge(t, columns, plan, true));
  }
  const open = openingParts(t, columns, plan);
  const grown = arenaGrowth(t, columns, plan);
  if (t.replay === true && plan.count > 1)
    // Replay of several rows grows the live chunk's arenas, then makes any new chunk: a step that
    // fills the live memtable's last chunk and opens the next (`Memtable.append` splits it there)
    // peaks at the old arenas' peak (a replaced half beside each resize), or at their final sizes
    // beside the new chunk at its peak (its arrays and arenas), whichever is larger. Not their
    // sum (#70 round 17 gate, P2 residual; round 18 gate: the new chunk's arrays too): the old
    // arenas' replaced halves are gone before a new chunk exists. A step with no new chunk
    // (`open.chunks` 0) is charged the old arenas' peak, as before. Its keys are put after its
    // rows (`REPLAY_DUP_TEXT_INDEX_SLACK`), so the key deltas' growth (the live memtable's, and a
    // new one's, `open.deltas`) goes beside every chunk at its final size, not beside a replaced
    // half.
    return (
      open.bytes -
      open.chunks -
      open.deltas +
      Math.max(
        grown.peak,
        grown.final + open.chunks,
        grown.final + open.settled + open.deltas + deltaCharge(t, columns, plan, true),
      )
    );
  let fresh = 0;
  for (let c = 0; c < columns.length; c++) {
    const data = inputBytes(need(columns[c]), plan);
    // Replay: a one-row step's one resize; several rows' arenas are charged in `opening`.
    fresh += t.replay === true ? (plan.count === 1 ? oneRowArenaBytes(data) : 0) : 2 * data;
  }
  if (t.replay === true)
    return open.bytes + Math.max(fresh, grown.peak) + deltaCharge(t, columns, plan, true);
  return (
    open.bytes +
    Math.max(fresh, grown.peak) +
    deltaGrowth(t, columns, plan) +
    liveKeyBatchBytes(t, columns, plan, WIDEST.bytes)
  );
}

/**
 * What a live insert step's keys grow the live writer's key batch by (LIVE_KEY_BATCH_UNADMITTED_GROWTH:
 * write/engine.ts `WritePathImpl.keys`, one batch every statement encodes into, was in no step's
 * charge; a 23 KB step grew it from 4 KiB to 512 KiB, each replaced buffer beside the next, and was
 * refused part way beside a reader admitted after it). Write/transaction.ts `#insertRows` encodes
 * one index's keys at a time (`#putValidKeys`, each `encodeKeyBatch` resetting the writer first),
 * then an enforced foreign key's child keys (`#childChecks`), so the batch peaks at the widest of
 * them, `widest` the indexes' (`deltaCharge`'s, at the live bound `keyBytes`). Its writer grows from
 * the 4 KiB `#encode` leaves it at (`keyWriterBytes`). Keys past the batch target in all are
 * encoded a target at a time, and a key past the target alone is held alone, up to twice its size:
 * a foreign key's child key (no index limit) or a tuple with a NULL (encoded, then skipped; an
 * index limit counts no such tuple). So past the target the batch is sized from the step's largest
 * key, at its encoded length for a row past the target (`largestKeyBytes`), not from all its keys
 * as one. Its offsets grow to one more than the step's rows, a new array beside the old, past the
 * 65 they start with (`KeyBatch.reserveOffsets`).
 */
export function liveKeyBatchBytes(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  widest: number,
): number {
  for (const fk of t.def.foreignKeys)
    if (fk.enforced) widest = Math.max(widest, keyBytes(t, columns, plan, fk.columnIds));
  let largest = 0;
  if (widest > BATCH_TARGET_BYTES) {
    for (const index of t.def.indexes)
      if (!t.invalid(index.id))
        largest = Math.max(largest, largestKeyBytes(t, columns, plan, index.columnIds));
    for (const fk of t.def.foreignKeys)
      if (fk.enforced) largest = Math.max(largest, largestKeyBytes(t, columns, plan, fk.columnIds));
  }
  return keyWriterBytes(widest, largest) + (plan.count + 1 > 65 ? 4 * (plan.count + 1) : 0);
}

/**
 * The step's largest key over `columnIds`, exact enough to size a key past the batch target: 32
 * bytes a column (its header, a fixed-width value, a varlen value's two-byte terminator) and each
 * varlen value as `KeyWriter.escaped` writes it, its bytes and one more for each 0x00. A row is
 * first sized from its offsets at the live bound, twice its varlen bytes; only a row whose bound
 * passes the target is read for its 0x00 bytes. A row not read is within the target whatever its
 * bytes, where `keyWriterBytes` sizes the batch at the target anyway. Pricing a past-target key at
 * the live bound instead doubled a text key's charge: one 8 MiB text value at the end of a tuple
 * with a NULL was charged 33,550,400 B for 8,388,612 B held and refused at a 96 MiB cap.
 */
function largestKeyBytes(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  columnIds: readonly number[],
): number {
  const varlen: Vector[] = [];
  for (const id of columnIds) {
    const vector = t.key(columns, id);
    if (layoutOf(vector.type) === "varlen") varlen.push(vector);
  }
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  const fixed = 32 * columnIds.length;
  let largest = fixed;
  if (varlen.length > 0)
    for (let i = plan.from; i < plan.from + plan.count; i++) {
      const row = plan.rows === null ? i : (plan.rows[i] ?? 0);
      let bytes = 0;
      for (const vector of varlen) {
        sourceSlot(vector, row, slot);
        if (slot.index < 0 || slot.flat.data.layout !== "varlen") continue;
        const offsets = slot.flat.data.offsets;
        bytes += (offsets[slot.index + 1] ?? 0) - (offsets[slot.index] ?? 0);
      }
      if (fixed + 2 * bytes > BATCH_TARGET_BYTES)
        for (const vector of varlen) {
          sourceSlot(vector, row, slot);
          if (slot.index < 0 || slot.flat.data.layout !== "varlen") continue;
          const { bytes: data, offsets } = slot.flat.data;
          const value = data.subarray(offsets[slot.index] ?? 0, offsets[slot.index + 1] ?? 0);
          for (let at = value.indexOf(0); at >= 0; at = value.indexOf(0, at + 1)) bytes++;
        }
      else bytes *= 2;
      if (fixed + bytes > largest) largest = fixed + bytes;
    }
  return largest;
}

/** Keys a step encodes into the live key batch, one set at a time: `columnIds` of `columns`, and
 * for arbiter keys (`decimals`) each decimal's width past the live bound's 32 bytes. */
interface KeySet {
  readonly columns: readonly Vector[];
  readonly columnIds: readonly number[];
  readonly decimals?: true;
}

/**
 * The live key batch's growth for a step whose widest set of keys (`sets`, encoded one at a time,
 * the writer reset between them) is bounded by `widest` bytes: its writer from the 4 KiB `#encode`
 * leaves it at (`keyWriterBytes`), past the batch target sized from the largest key of any set
 * (`largestKeyBytes`, as `liveKeyBatchBytes`), and its offsets past 65.
 */
export function keyBatchGrowth(
  t: StepTable,
  plan: RowPlan,
  widest: number,
  sets: readonly KeySet[],
): number {
  let largest = 0;
  if (widest > BATCH_TARGET_BYTES)
    for (const set of sets)
      largest = Math.max(
        largest,
        largestKeyBytes(t, set.columns, plan, set.columnIds) +
          (set.decimals === true ? decimalExcess(t, set.columns, plan, set.columnIds) : 0),
      );
  return keyWriterBytes(widest, largest) + (plan.count + 1 > 65 ? 4 * (plan.count + 1) : 0);
}

/** The most any one row's decimal key columns among `columnIds` encode past 32 bytes each (an
 * arbiter's key, encoded before a decimal past 128 bits is refused). */
function decimalExcess(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  columnIds: readonly number[],
): number {
  let bytes = 0;
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  for (const columnId of columnIds) {
    const vector = t.key(columns, columnId);
    if (layoutOf(vector.type) !== "decimal") continue;
    let most = 0;
    for (let i = plan.from; i < plan.from + plan.count; i++) {
      sourceSlot(vector, plan.rows === null ? i : (plan.rows[i] ?? 0), slot);
      if (slot.index < 0 || slot.flat.data.layout !== "decimal") continue;
      most = Math.max(most, 1 + decimalKeyBytes(slot.flat.data, slot.index) - 32);
    }
    bytes += most;
  }
  return bytes;
}

/**
 * A live delete step (write/transaction.ts `#deleteStep`; LIVE_KEY_WRITER_UNSTEPPED): a DELETE's
 * or a cascade's chunk, or an UPDATE chunk's delete half and parent-key checks, which its insert
 * half's step carries. They allocated outside any admission, on the row account's on-demand growth,
 * and were refused 53200 part way beside a finite holder instead of waiting for it.
 */
export interface DeleteStep {
  /** The deleted rows' stored columns, in catalog order. */
  readonly old: readonly Vector[];
  /** An UPDATE's new versions, encoded here only for parent-key checks or a combined step. */
  readonly next?: readonly Vector[];
  /** The insert half runs under the same hold, so it may add keys to the tombstones' deltas. */
  readonly combined?: boolean;
  readonly plan: RowPlan;
  /** Indexes other tables' foreign keys reference: their keys are encoded and copied for parent
   * checks, even where the index is invalid. */
  readonly referenced: ReadonlySet<number>;
  /** An UPDATE's indexes whose keys its new versions keep (none of their columns assigned): each
   * key is in the delta once, its tombstone's and its new version's entries both under it
   * (`KeyDelta.add` finds the key before it inserts one). */
  readonly kept?: ReadonlySet<number>;
}

/**
 * What a delete step allocates on the row account (write/transaction.ts `#deleteRows`): a memtable
 * for its tombstones when the newest one does not take them (`liveMemtable(table, 0)`), each valid
 * index's tombstones in that memtable's key delta, every tombstone a new key at the live bound
 * (`tombstoneBytes`, no distinct-key pass, as live inserts), the deletion marks (`marks`,
 * `markTablesPeak`), and the key batch at the widest index it encodes (`keyBatchGrowth`; the
 * writer is reset after each index, so the widest, not their sum).
 *
 * An UPDATE's tombstones and new keys go into the same delta, one after the other: priced apart,
 * the second append can cross a doubling neither crosses alone, so each delta is priced for both
 * at once (twice the entries; old and new keys, or the old keys alone for an index whose keys the
 * UPDATE keeps, `kept`). Its insert half charges its own delta growth
 * again (`stepCharge`): an over-charge of that growth, never an under-charge.
 */
export function deleteGrowth(t: StepTable, d: DeleteStep, marks: number): number {
  const live = t.live();
  const usable = live !== undefined && memtableTakes(live, t.def.schemaVersion, 0);
  const entries = d.plan.count * (d.combined === true ? 2 : 1);
  let bytes = (usable ? 0 : emptyMemtableBytes(t)) + marks,
    widest = 0;
  const sets: KeySet[] = [];
  for (const index of t.def.indexes) {
    const valid = !t.invalid(index.id);
    const referenced = d.referenced.has(index.id);
    if (!valid && !referenced) continue;
    const old = keyBytes(t, d.old, d.plan, index.columnIds);
    const next =
      d.next === undefined || (d.combined !== true && !referenced)
        ? 0
        : keyBytes(t, d.next, d.plan, index.columnIds);
    widest = Math.max(widest, old, next);
    sets.push({ columns: d.old, columnIds: index.columnIds });
    if (d.next !== undefined && (d.combined === true || referenced))
      sets.push({ columns: d.next, columnIds: index.columnIds });
    // A kept key is one key with two entries; a changed one, two keys.
    const kept = d.kept?.has(index.id) === true;
    if (valid)
      bytes += tombstoneBytes(
        usable ? live.deltas.get(index.id) : undefined,
        entries,
        kept || d.combined !== true ? old : old + next,
        kept ? d.plan.count : entries,
      );
  }
  return bytes + keyBatchGrowth(t, d.plan, widest, sets);
}

/** A combined UPDATE chooses its insert memtable after it tombstones the old rows. When those
 * tombstones could fill the live receiver, fund the larger of both placements before mutating. */
export function updateInsertGrowth(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  deletion: DeleteStep,
  marks: number,
): number {
  const insert = stepCharge(t, columns, plan);
  const live = t.live();
  if (!takesRows(t, live, plan.count) || live.rowCount === 0) return insert;
  let afterDelete = live.bytes + marks;
  for (const index of t.def.indexes)
    if (!t.invalid(index.id))
      afterDelete += tombstoneBytes(
        live.deltas.get(index.id),
        deletion.plan.count,
        keyBytes(t, deletion.old, deletion.plan, index.columnIds),
      );
  return afterDelete < MEMTABLE_BYTES
    ? insert
    : Math.max(insert, stepCharge({ ...t, live: () => undefined }, columns, plan));
}

/**
 * The widest of a delete step's tombstone keys (`deleteGrowth`'s key term for one index: its old
 * keys, and an UPDATE's new keys unless the index keeps them), at the live bound. A chunk whose
 * widest passes the batch target is split into steps as an insert's wide steps are
 * (write/transaction.ts `#deleteSlices`), so no one step is charged all its rows' tombstones.
 */
export function deleteKeyBytes(t: StepTable, d: DeleteStep): number {
  let widest = 0;
  for (const index of t.def.indexes) {
    if (t.invalid(index.id) && !d.referenced.has(index.id)) continue;
    const kept = d.next === undefined || d.kept?.has(index.id) === true;
    widest = Math.max(
      widest,
      keyBytes(t, d.old, d.plan, index.columnIds) +
        (kept ? 0 : keyBytes(t, need(d.next), d.plan, index.columnIds)),
    );
  }
  return widest;
}

/**
 * A delete step's per-row metadata, as `rowMetadata` is an insert's: each row's undo entry, its
 * copy of every valid index's key, and the copies parent-key checks keep of referenced keys.
 */
export function deleteMetadata(t: StepTable, d: DeleteStep): number {
  let bytes = 96 * d.plan.count;
  for (const index of t.def.indexes) {
    const copies = (t.invalid(index.id) ? 0 : 1) + (d.referenced.has(index.id) ? 1 : 0);
    if (copies > 0)
      bytes += copies * (keyBytes(t, d.old, d.plan, index.columnIds) + 48 * d.plan.count);
  }
  return bytes;
}

/**
 * An ON CONFLICT arbiter step (write/transaction.ts `conflicts`): every arbiter's keys encoded,
 * one index at a time, and copied (`arbiterKeyBytes`). Its growth is the key batch at the widest.
 */
export function arbiterGrowth(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  indexes: ReadonlyArray<{ readonly columnIds: readonly number[] }>,
): number {
  let widest = 0;
  for (const index of indexes)
    widest = Math.max(widest, arbiterKeyBytes(t, columns, plan, index.columnIds));
  return keyBatchGrowth(
    t,
    plan,
    widest,
    indexes.map((index) => ({ columns, columnIds: index.columnIds, decimals: true })),
  );
}

/** The arbiter keys' copies (`arbiterGrowth`): each key and its array slot. */
export function arbiterMetadata(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  indexes: ReadonlyArray<{ readonly columnIds: readonly number[] }>,
): number {
  let bytes = 0;
  for (const index of indexes)
    bytes += arbiterKeyBytes(t, columns, plan, index.columnIds) + 48 * plan.count;
  return bytes;
}

/**
 * An arbiter's key bytes: the live bound (`keyBytes`), and for a decimal its value's own width past
 * that bound's 32 bytes. Arbiter keys are encoded before the rows are stored, so before a decimal
 * past 128 bits is refused ("numeric-past-128-bits"): a 1,000-digit one is a 507-byte key.
 */
function arbiterKeyBytes(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  columnIds: readonly number[],
): number {
  let bytes = keyBytes(t, columns, plan, columnIds);
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  for (const columnId of columnIds) {
    const vector = t.key(columns, columnId);
    if (layoutOf(vector.type) !== "decimal") continue;
    for (let i = plan.from; i < plan.from + plan.count; i++) {
      sourceSlot(vector, plan.rows === null ? i : (plan.rows[i] ?? 0), slot);
      if (slot.index < 0 || slot.flat.data.layout !== "decimal") continue;
      bytes += Math.max(0, 1 + decimalKeyBytes(slot.flat.data, slot.index) - 32);
    }
  }
  return bytes;
}

/** Whether `liveMemtable` keeps `live` for the step and every row lands in its last chunk,
 * so the step opens no chunk, memtable or summary. */
export function intoLiveChunks(t: StepTable, live: Memtable, plan: RowPlan): boolean {
  return (
    live.state === "live" &&
    live.schemaVersion === t.def.schemaVersion &&
    !live.full &&
    live.rowCount > 0 &&
    live.capacity >= plan.count &&
    Math.floor((live.rowCount + plan.count - 1) / MEMORY_CHUNK_ROWS) < (live.chunks[0]?.length ?? 0)
  );
}

/** Per-row metadata an insert step charges: row ids, index entries and FTS undo. */
export function rowMetadata(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  return plan.count * (16 * columns.length + 96 * t.def.indexes.length + FTS_ROW_UNDO_BYTES);
}

/**
 * A key column's varlen bytes as the key encoding writes them: each value, plus one byte for each
 * 0x00 it escapes (keys/key-encoding.ts `KeyWriter.escaped`, which counts them the same way).
 * A live insert charges twice the value, as if every byte were 0x00; for text keys that is about
 * twice their size, and the key deltas' doubling makes it up to three times what they take.
 */
export function keyInputBytes(vector: Vector, plan: RowPlan): number {
  const count = (bytes: Uint8Array, start: number, end: number) => {
    let zeros = 0;
    for (let at = start; at < end; at++) if (bytes[at] === 0) zeros++;
    return end - start + zeros;
  };
  if (vector.form === "flat" && vector.data.layout === "varlen" && plan.rows === null)
    return count(
      vector.data.bytes,
      vector.data.offsets[plan.from] ?? 0,
      vector.data.offsets[plan.from + plan.count] ?? 0,
    );
  if (layoutOf(vector.type) !== "varlen") return 0;
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  let bytes = 0;
  for (let i = plan.from; i < plan.from + plan.count; i++) {
    sourceSlot(vector, plan.rows === null ? i : (plan.rows[i] ?? 0), slot);
    if (slot.index < 0 || slot.flat.data.layout !== "varlen") continue;
    const data = slot.flat.data;
    bytes += count(data.bytes, data.offsets[slot.index] ?? 0, data.offsets[slot.index + 1] ?? 0);
  }
  return bytes;
}

/**
 * Each index's key bytes for the step's rows. A live insert: a fixed room of 32 bytes per key and
 * column plus twice its varlen bytes. Replay, as keys/key-encoding.ts `encodeKeyBatch` writes them
 * (#70 round 5: 32 bytes for a 5-byte int key made a composite all-int key's arenas look 6x their
 * size): per key and column its marker byte, then its value's width (`keyValueBytes`), and for a
 * varlen value its bytes as escaped (`keyInputBytes`). A NULL is the marker alone.
 *
 * Both bounds count a decimal key at a fixed width (32 bytes a live column, 33 replay's), which
 * holds because a stored decimal's coefficient is at most 128 bits, 39 digits: its key is at most
 * 1 + 26 bytes (`decimalKeyBytes`), and a wider value is refused before its row is stored, so
 * before its keys are encoded (write/columns.ts `pastInt128`, "numeric-past-128-bits";
 * write/step-hold.test.ts "refuses a NUMERIC key past 128 bits before encoding it"). A change that
 * lifts that refusal must widen both bounds in the same change: a 1,000-digit key is 507 bytes.
 */
export function keyBytes(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  columnIds: readonly number[],
): number {
  if (t.replay !== true) {
    let wanted = 32 * plan.count * columnIds.length;
    for (let i = 0; i < columnIds.length; i++)
      wanted += 2 * inputBytes(t.key(columns, need(columnIds[i])), plan);
    return wanted;
  }
  let wanted = 0;
  for (let i = 0; i < columnIds.length; i++) {
    const vector = t.key(columns, need(columnIds[i]));
    wanted +=
      plan.count * (1 + keyValueBytes(vector.type)) +
      (t.bound === true ? 2 * inputBytes(vector, plan) : keyInputBytes(vector, plan));
  }
  return wanted;
}

/**
 * The most an equality key spends on one non-NULL value of `type` past its marker byte
 * (keys/key-encoding.ts `writeSlot`): a varlen value's two-byte terminator (its bytes are counted
 * apart); a decimal's sign, exponent and digit pairs, at most 32 bytes here.
 */
export function keyValueBytes(type: PhysicalType): number {
  switch (layoutOf(type)) {
    case "bool":
      return 1;
    case "i32":
      return 4;
    case "f32":
    case "f64":
    case "int64":
      return 8;
    case "fixed16":
    case "interval":
      return 16;
    case "varlen":
      return 2;
    case "decimal":
      return 32;
  }
}

/** The live memtable's key deltas' growth for the step (`KeyDelta.appendBytes`), each delta at
 * its own peak; a new memtable's deltas are in `#opening`. */
export function deltaGrowth(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  return deltaCharge(t, columns, plan, false);
}

/** `appendBytes`' replaced half, for `deltaCharge` and `openingParts` (one at a time). */
const OVERLAP: DeltaOverlap = { overlap: 0 };
/** The largest of one index's key bytes `deltaCharge` last counted (`liveKeyBatchBytes`). */
const WIDEST = { bytes: 0 };

/**
 * `deltaGrowth`, or with `sequential`, replay's: `#putEntries` puts a step's keys one index after
 * another, so each delta reaches its peak beside the preceding deltas' final growth. No later
 * delta has grown at that point. Maximize over these prefixes, not over the replaced halves alone
 * (`REPLAY_DUP_TEXT_INDEX_SLACK`: two indexes over one text column of 8 KiB values were charged
 * two replaced 8 MiB halves).
 */
function deltaCharge(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  sequential: boolean,
): number {
  const live = t.live();
  const usable =
    live !== undefined &&
    (t.replay === true ? takesRows(t, live, plan.count) : live.state === "live");
  // Replay sizes its leaves with its other entry bytes (`replayEntryBytes`); a fresh memtable's
  // delta arrays are its opening's.
  if (!usable && t.replay === true) return 0;
  let bytes = 0,
    peak = 0;
  WIDEST.bytes = 0;
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (t.invalid(index.id)) continue;
    const delta = usable ? live.deltas.get(index.id) : undefined;
    // A bound (and a live insert) counts every row a new key: no distinct-key pass, no object.
    if (t.replay === true && t.bound === true) {
      if (delta !== undefined) {
        bytes += delta.appendBytes(
          plan.count,
          plan.count,
          keyBytes(t, columns, plan, index.columnIds),
          OVERLAP,
        );
        if (sequential) {
          peak = Math.max(peak, bytes);
          bytes -= OVERLAP.overlap;
        }
      }
      continue;
    }
    const added = deltaKeys(t, columns, plan, index.columnIds, delta);
    if (added.keyBytes > WIDEST.bytes) WIDEST.bytes = added.keyBytes;
    if (delta !== undefined) {
      bytes += delta.appendBytes(added.keys, added.entries, added.keyBytes, OVERLAP);
      if (sequential) {
        peak = Math.max(peak, bytes);
        bytes -= OVERLAP.overlap;
      }
    }
    // A live step's ordered-entry growth, as its order now stands, or from none for a memtable
    // the step opens (#70 round 10 review: a sparse index's slab was allocated outside any
    // admission, refused where main's smaller leaf still fitted).
    if (t.replay !== true)
      bytes +=
        delta === undefined ? freshOrderBytes(added.entries) : delta.orderBytes(added.entries);
  }
  return sequential ? peak : bytes;
}

/**
 * What a step adds to one index's key delta (`KeyDelta.appendBytes`'s keys, entries and key
 * bytes). A live insert: a key and an entry per row, `keyBytes`. Replay, as `#putEntries` adds
 * them (#70 round 5): a row with a NULL in a key column adds nothing, and rows with equal keys
 * share one key and its bytes (an index over one value for every row was charged 25 MiB of key
 * arena it never made). Equal is compared on the values: fixed-width and varlen columns; a
 * decimal, interval or uuid key counts as distinct (a bound).
 *
 * A key `stored`, the live delta, already holds adds an entry and no key, as `KeyDelta.add` finds
 * it (REPLAY_EXISTING_KEY_RECHARGE: one stored key repeated beside two full key arenas was charged
 * both arenas' doubling, 1.39 MB past the step law). Looked up only when the step's distinct keys,
 * all counted new, would grow the delta's key arrays or arena, and only until no find can change
 * the charge (`storedKeys`): one key at a time, encoded in the batch `t.lookup` holds (refused: the
 * key counts as new). The slots it finds are recorded there for the step's put (`KeyLookup`). A key's counted bytes are its
 * encoded length (a decimal's too, `decimalKeyBytes`: #124 review P2-2, 33 bytes for NUMERIC 0's
 * two doubled a key arena), so a key found takes back exactly what it counted.
 */
export function deltaKeys(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  columnIds: readonly number[],
  stored?: KeyDelta,
): { readonly keys: number; readonly entries: number; readonly keyBytes: number } {
  if (t.replay !== true || t.bound === true) {
    const bytes = keyBytes(t, columns, plan, columnIds);
    return { keys: plan.count, entries: plan.count, keyBytes: bytes };
  }
  const vectors = columnIds.map((id) => t.key(columns, id));
  const vector = vectors[0];
  if (
    vectors.length === 1 &&
    vector?.form === "flat" &&
    vector.validity === null &&
    plan.rows === null
  ) {
    const data = vector.data;
    if (data.layout === "i32" || data.layout === "f32" || data.layout === "f64")
      return numericKeys(t, vector, data.values, plan, stored);
  }
  const pass = distinctKeys(vectors, plan);
  const { keys, entries, buckets, repeats } = pass;
  let bytes = pass.bytes;
  // A decimal key's bytes are its value's (#124 review P2-2), not the bound the pass counted.
  if (vectors.some((vector) => layoutOf(vector.type) === "decimal")) {
    const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
    for (const distinct of buckets.values())
      for (const row of distinct)
        for (const vector of vectors) {
          sourceSlot(vector, row, slot);
          const data = need(slot.flat).data;
          if (data.layout === "decimal")
            bytes += decimalKeyBytes(data, slot.index) - keyValueBytes(vector.type);
        }
  }
  // Repeated stored keys change the charge only where new keys would resize.
  const found = stored === undefined || stored.keyCount === 0 ? undefined : t.lookup?.();
  if (
    found === undefined ||
    stored === undefined ||
    stored.appendBytes(keys, entries, bytes) === stored.appendBytes(0, entries, 0)
  )
    return { keys, entries, keyBytes: bytes };
  const taken = storedKeys(found, stored, vectors, plan, buckets, repeats, keys, entries, bytes);
  return { keys: keys - taken.keys, entries, keyBytes: bytes - taken.bytes };
}

/**
 * A single dense number column has constant-width keys. Map compares numbers exactly
 * as equality keys do (including signed zero and NaNs). Use one map from value to its
 * first row, replacing found rows with negative slot numbers for the put. No hash
 * buckets, per-key arrays or repeat list. Stop at the same charge boundary as storedKeys.
 */
function numericKeys(
  t: StepTable,
  vector: FlatVector,
  values: Int32Array | Float32Array | Float64Array,
  plan: RowPlan,
  stored: KeyDelta | undefined,
): { keys: number; entries: number; keyBytes: number } {
  const width = 1 + keyValueBytes(vector.type);
  const rows = new Map<number, number>();
  const { from, count: entries } = plan;
  for (let row = from; row < from + entries; row++) {
    const value = values[row] ?? 0;
    if (!rows.has(value)) rows.set(value, row);
  }
  let keys = rows.size;
  const found = stored === undefined || stored.keyCount === 0 ? undefined : t.lookup?.();
  if (stored !== undefined && found !== undefined) {
    let charge = stored.appendBytes(keys, entries, keys * width);
    if (charge !== stored.appendBytes(0, entries, 0)) {
      const batch = found.batch;
      const columns = [{ vector, direction: "asc" as const, nulls: "first" as const }];
      found.begin(stored, [vector], from, from + entries);
      let missed = 0;
      for (const row of rows.values()) {
        const result = encodeKeyBatch(
          "equality",
          columns,
          { length: row + 1, selection: null },
          batch,
          row,
        );
        if (result.encoded !== 1) break;
        const slot = stored.find(batch.writer.bytes, 0, width);
        if (slot < 0) missed++;
        else {
          rows.set(values[row] ?? 0, -1 - slot);
          keys--;
          charge = stored.appendBytes(keys, entries, keys * width);
        }
        if (stored.appendBytes(missed, entries, missed * width) === charge) break;
      }
      if (keys < rows.size)
        for (let row = from; row < from + entries; row++) {
          const hit = rows.get(values[row] ?? 0) ?? 0;
          if (hit < 0) found.hit(row, -1 - hit);
        }
    }
  }
  return { keys, entries, keyBytes: keys * width };
}

/**
 * `deltaKeys`'s pass over a step's rows: its entries (rows without a NULL key column), its
 * distinct keys and their bytes (a decimal's at `keyValueBytes`' bound), its distinct rows by
 * hash, and the rows that repeat an earlier one's key, each beside that row. Its own function and
 * no more than this: every replay step runs its byte loop, and in a larger function V8 compiled
 * that loop a third slower (#124 r3). Merged back into `deltaKeys` with no other change, replay
 * of the boundary and slack shapes was 3.0% and 9.0% slower over 36 opens each. Before changing
 * this function's shape, re-time the boundary, slack and narrow replay shapes against main.
 */
function distinctKeys(
  vectors: readonly Vector[],
  plan: RowPlan,
): {
  readonly keys: number;
  readonly entries: number;
  readonly bytes: number;
  readonly buckets: Map<number, number[]>;
  readonly repeats: readonly number[];
} {
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  const other: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  const buckets = new Map<number, number[]>();
  const repeats: number[] = [];
  let keys = 0,
    entries = 0,
    bytes = 0;
  rows: for (let i = plan.from; i < plan.from + plan.count; i++) {
    const row = plan.rows === null ? i : (plan.rows[i] ?? 0);
    let hash = 0x811c9dc5,
      size = 0;
    for (const vector of vectors) {
      sourceSlot(vector, row, slot);
      if (slot.index < 0) continue rows;
      size += 1 + keyValueBytes(vector.type);
      const data = slot.flat.data;
      if (data.layout === "varlen") {
        const start = data.offsets[slot.index] ?? 0,
          end = data.offsets[slot.index + 1] ?? 0;
        for (let at = start; at < end; at++) {
          const byte = data.bytes[at] ?? 0;
          size += byte === 0 ? 2 : 1;
          hash = Math.imul(hash ^ byte, 0x01000193);
        }
      } else hash = Math.imul(hash ^ (valueHash(data, slot.index) | 0), 0x01000193);
    }
    entries++;
    const bucket = buckets.get(hash);
    if (bucket !== undefined) {
      const seen = bucket.findIndex((first) => sameKey(vectors, first, row, slot, other));
      if (seen >= 0) {
        if (plan.rows === null) repeats.push(row, need(bucket[seen]));
        continue;
      }
      bucket.push(row);
    } else buckets.set(hash, [row]);
    keys++;
    bytes += size;
  }
  return { keys, entries, bytes, buckets, repeats };
}

/**
 * The keys of a step's distinct rows `buckets` that `stored` already holds (`deltaKeys`), found one
 * at a time in `found`'s batch while a find can still change the step's charge, and recorded in
 * `found` for the step's put; and the bytes the pass that counted them (`counted` keys,
 * `countedBytes`) took for them.
 */
function storedKeys(
  found: KeyLookup,
  stored: KeyDelta,
  vectors: readonly Vector[],
  plan: RowPlan,
  buckets: Map<number, number[]>,
  repeats: readonly number[],
  counted: number,
  entries: number,
  countedBytes: number,
): { readonly keys: number; readonly bytes: number } {
  const lookup = found.batch;
  let keys = 0,
    bytes = 0;
  // The keys not looked up yet, all counted new. `appendBytes` is monotone in keys and key bytes,
  // so once the charge with every one of them found equals the charge with none found, no lookup
  // can change it: the rest stay counted new and the charge is still exact (#124 r2 gate P2-1: an
  // ordinary narrow-key log looked up 53,248 keys on reopen and found none).
  let pendingKeys = counted,
    pendingBytes = countedBytes,
    charge = stored.appendBytes(counted, entries, countedBytes);
  const keyColumns = vectors.map((vector) => ({
    vector,
    direction: "asc" as const,
    nulls: "first" as const,
  }));
  // The keys it finds, for the step's put to add without encoding them again (#124 r2 ruling:
  // a key was encoded, hashed and compared twice, once to price it and once to store it).
  const held = plan.rows === null ? new Map<number, number>() : undefined;
  if (held !== undefined) found.begin(stored, vectors, plan.from, plan.from + plan.count);
  // One key a call: the batch's writer is as wide as any key its indexes accept, so it is never
  // regrown or shrunk between keys (#124 review P2-3).
  lookups: for (const distinct of buckets.values())
    for (let k = 0; k < distinct.length; k++) {
      if (
        stored.appendBytes(
          counted - keys - pendingKeys,
          entries,
          countedBytes - bytes - pendingBytes,
        ) === charge
      )
        break lookups;
      const encoded = encodeKeyBatch(
        "equality",
        keyColumns,
        { length: need(distinct[k]) + 1, selection: null },
        lookup,
        need(distinct[k]),
      );
      // Longer than the batch (no valid index holds such a key): counted new. Its counted bytes are
      // not known here, so the rest stay counted new too (an over-charge, never an under-charge).
      if (encoded.encoded !== 1) break lookups;
      const start = lookup.offsets[0] ?? 0,
        end = lookup.offsets[1] ?? 0;
      pendingKeys--;
      pendingBytes -= end - start;
      const key = stored.find(lookup.writer.bytes, start, end);
      if (key < 0) continue;
      held?.set(need(distinct[k]), key);
      // What the pass above counted for it: its encoded length.
      keys++;
      bytes += end - start;
      charge = stored.appendBytes(counted - keys, entries, countedBytes - bytes);
    }
  // Recorded by row, ascending, as the put adds them: a held key's row and each row repeating it
  // (`repeats` is ascending). Recording in the buckets' order made the put's sort quadratic when a
  // held key's repeats came before later held keys (#124 r3 gate: 1.9 ms a 2,048-row step).
  if (held !== undefined && held.size > 0)
    for (let row = plan.from, r = 0; row < plan.from + plan.count; row++) {
      let first = row;
      if (repeats[r] === row) {
        first = need(repeats[r + 1]);
        r += 2;
      }
      const key = held.get(first);
      if (key !== undefined) found.hit(row, key);
    }
  return { keys, bytes };
}

/**
 * Replay's entries for rows `from … to` of one index (write/engine.ts `#putEntries`): each row's
 * key encoded in `keys` and added to `delta` at `seq`, row `at` as row id `rowIds[at]`, or
 * `firstId + at` when `rowIds` is null. Returns how many it added.
 *
 * A row with a NULL in a key column has no entry, and its key is never encoded (#124 review P1-1:
 * such a tuple was encoded whole and then skipped, so a 2 MiB text beside a NULL grew the key batch
 * past the catalog key limit that prices it, `replayEntryBytes`). The writer stores that tuple at
 * any size, since it has no entry; only tuples without a NULL are held to the limit. Rows are
 * encoded one run of NULL-free rows at a time, so each keeps its position.
 */
export function putKeys(
  delta: KeyDelta,
  columns: readonly KeyColumn[],
  from: number,
  to: number,
  keys: KeyBatch,
  rowIds: readonly number[] | null,
  firstId: number,
  seq: number,
  lookup?: KeyLookup,
): number {
  // Rows pricing found held (`KeyLookup.take`): added to their key at once, not encoded again.
  const held = lookup?.take(delta, columns, from, to) ?? null;
  let h = held?.start ?? 0;
  const heldEnd = held?.end ?? 0;
  let added = 0,
    end = from;
  for (let at = from; at < to;) {
    if (held !== null && h < heldEnd && held.rows[h] === at) {
      delta.addHeld(held.keys[h] ?? -1, rowIds === null ? firstId + at : (rowIds[at] ?? 0), seq);
      h++;
      added++;
      at++;
      continue;
    }
    if (at >= end) {
      if (nullKey(columns, at)) {
        at++;
        continue;
      }
      // A run of rows to encode: up to the next NULL tuple or held row.
      const stop = held !== null && h < heldEnd ? Math.min(to, held.rows[h] ?? to) : to;
      end = at + 1;
      while (end < stop && !nullKey(columns, end)) end++;
    }
    const result = encodeKeyBatch("equality", columns, { length: end, selection: null }, keys, at);
    if (!result.done && result.reason === "denied")
      throw new MemtableMemoryError(result.requiredBytes);
    if (result.encoded === 0)
      throw new LogCorruptionError("A nonempty replay key batch made no progress");
    for (let k = 0; k < result.encoded; k++) {
      const row = at + k;
      delta.add(
        keys.writer.bytes,
        keys.offsets[k] ?? 0,
        keys.offsets[k + 1] ?? 0,
        rowIds === null ? firstId + row : (rowIds[row] ?? 0),
        seq,
        false,
      );
    }
    added += result.encoded;
    at += result.encoded;
  }
  return added;
}

/** Whether row `row` has a NULL in a key column (a loop, not `some`: no closure per row, #70
 * round 13). */
function nullKey(columns: readonly KeyColumn[], row: number): boolean {
  for (let c = 0; c < columns.length; c++) if (isNullAt(need(columns[c]).vector, row)) return true;
  return false;
}

/**
 * The bytes an equality key spends on a decimal value past its marker (keys/key-encoding.ts
 * `KeyWriter.decimal`): a special or zero one byte; otherwise its sign, a four-byte exponent, a
 * byte per pair of significant digits (trailing zeros dropped) and a terminator.
 */
export function decimalKeyBytes(
  data: Extract<FlatVector["data"], { layout: "decimal" }>,
  index: number,
): number {
  if ((data.specials?.[index] ?? 0) !== 0) return 1;
  const coefficients = data.coefficients;
  let significant: number;
  if (coefficients.repr === "safe") {
    let magnitude = Math.abs(coefficients.values[index] ?? 0);
    if (magnitude === 0) return 1;
    while (magnitude % 10 === 0) magnitude /= 10;
    significant = 0;
    while (magnitude > 0) {
      significant++;
      magnitude = Math.floor(magnitude / 10);
    }
  } else {
    const big =
      coefficients.repr === "int128"
        ? int128At(coefficients.limbs, index)
        : (coefficients.values[index] ?? 0n);
    if (big === 0n) return 1;
    const text = (big < 0n ? -big : big).toString();
    significant = text.length;
    while (significant > 1 && text.charCodeAt(significant - 1) === 48) significant--;
  }
  return 6 + Math.ceil(significant / 2);
}

/** The key batch `deltaKeys` looks keys up in for `def` (`StepTable.lookup`): as wide as the
 * longest key its indexes accept, and at least a key batch's usual 4 KiB; 0 without indexes. */
export function lookupWidth(def: TableDef): number {
  let width = 0;
  for (const index of def.indexes) width = Math.max(width, 4096, indexMaximumKeyBytes(index, def));
  return width;
}

/** The most held keys a `KeyLookup` records between a step's pricing and its put: a step's rows
 * (its at most 2,048), over all its indexes; past it the rest are encoded again. */
export const LOOKUP_HITS = MEMORY_CHUNK_ROWS;

/** What a `KeyLookup` of `width` holds: its key batch (`KeyBatch(charge, width, width)`: its
 * writer and first 65 offsets; one key a call never grows either) and its hit arrays. */
export const lookupBatchBytes = (width: number): number => width + 4 * 65 + 8 * LOOKUP_HITS;

/**
 * Replay's key lookup (`StepTable.lookup`): the key batch a step's keys are found in, and the held
 * keys its pricing found (`deltaKeys`), by row, which the step's put adds without encoding them
 * again (`putKeys`). Its arrays are allocated from `charge` before they exist.
 *
 * A pricing records one segment a delta for one row range of its key vectors; a later pricing of
 * the same delta starts a new pass. A put takes a segment only for the same delta, key vectors
 * and first row, rows within it, and the delta's key count unchanged since: anything else is
 * encoded and found again, as before.
 */
export class KeyLookup {
  readonly batch: KeyBatch;
  readonly #charge: ByteCharge;
  #rows: Int32Array;
  #keys: Int32Array;
  #count = 0;
  readonly #segments: Array<{
    readonly delta: KeyDelta;
    readonly vectors: readonly Vector[];
    readonly from: number;
    readonly to: number;
    readonly keyCount: number;
    readonly start: number;
    end: number;
  }> = [];

  constructor(charge: ByteCharge, width: number) {
    this.#charge = charge;
    if (!charge.allocate(8 * LOOKUP_HITS))
      throw new RangeError("A key lookup's arrays must be admitted before they are built");
    this.#rows = new Int32Array(LOOKUP_HITS);
    this.#keys = new Int32Array(LOOKUP_HITS);
    try {
      this.batch = new KeyBatch(charge, width, width);
    } catch (error) {
      charge.free(8 * LOOKUP_HITS);
      throw error;
    }
  }

  get width(): number {
    return this.batch.targetBytes;
  }

  /** Segments recorded and neither taken nor forgotten (tests: none outlives its step). */
  get pending(): number {
    return this.#segments.length;
  }

  /** Starts recording what pricing finds in `delta` for rows `from … to` of `vectors`. */
  begin(delta: KeyDelta, vectors: readonly Vector[], from: number, to: number): void {
    if (this.#segments.length === 0 || this.#segments.some((s) => s.delta === delta)) {
      this.#segments.length = 0;
      this.#count = 0;
    }
    this.#segments.push({
      delta,
      vectors,
      from,
      to,
      keyCount: delta.keyCount,
      start: this.#count,
      end: this.#count,
    });
  }

  /** Row `row`'s key is `delta` key slot `key` (the last `begin`'s delta). */
  hit(row: number, key: number): void {
    const segment = this.#segments.at(-1);
    if (segment === undefined || this.#count >= LOOKUP_HITS) return;
    this.#rows[this.#count] = row;
    this.#keys[this.#count] = key;
    segment.end = ++this.#count;
  }

  /** The held keys recorded for a put of rows `from … to` of `columns` into `delta`, ascending by
   * row, or null; a segment is taken once. */
  take(
    delta: KeyDelta,
    columns: readonly KeyColumn[],
    from: number,
    to: number,
  ): { readonly rows: Int32Array; readonly keys: Int32Array; start: number; end: number } | null {
    const at = this.#segments.findIndex((s) => s.delta === delta);
    if (at < 0) return null;
    const segment = need(this.#segments[at]);
    this.#segments.splice(at, 1);
    if (
      segment.from !== from ||
      to > segment.to ||
      segment.keyCount !== delta.keyCount ||
      segment.vectors.length !== columns.length ||
      segment.vectors.some((vector, c) => vector !== columns[c]?.vector)
    )
      return null;
    const rows = this.#rows,
      keys = this.#keys;
    // Ascending by row, as pricing records them (`storedKeys`). Rows past `to` (a put of fewer
    // rows than were priced) stay unused.
    let end = segment.start;
    while (end < segment.end && (rows[end] ?? 0) < to) end++;
    return { rows, keys, start: segment.start, end };
  }

  /** Drops what pricing recorded: a record lives one step, so one its put never took (a put into
   * another memtable's delta past a row-id gap, an index skipped over its key limit) keeps no
   * commit's key vectors and no count that stops later steps' records (#124 r3 gate P2-1). */
  forget(): void {
    this.#segments.length = 0;
    this.#count = 0;
  }

  close(): void {
    this.batch.close();
    this.#charge.free(8 * LOOKUP_HITS);
    this.#rows = new Int32Array(0);
    this.#keys = new Int32Array(0);
    this.#segments.length = 0;
    this.#count = 0;
  }
}

/**
 * The bytes write/engine.ts admits for its lookup batch (`StepTable.lookup`), lent to it as its
 * charge: it allocates only within `size`, so a key too long for the batch is refused (and counts
 * as new), never charged past what was admitted.
 */
export class LookupBytes implements ByteCharge {
  size = 0;
  used = 0;
  allocate(bytes: number): boolean {
    if (this.used + bytes > this.size) return false;
    this.used += bytes;
    return true;
  }
  free(bytes: number): void {
    this.used -= bytes;
  }
}

const HASHED = new Float64Array(1);
const HASHED_WORDS = new Uint32Array(HASHED.buffer);

/** Both 32-bit halves of a 64-bit value, mixed (every bit counts: #70 round 6, keys a power of
 * two apart, or floats past 2^53, shared one bucket when only the low bits or a product did). */
const halves = (low: number, high: number): number =>
  Math.imul(low ^ Math.imul(high, 0x9e3779b1), 0x85ebca6b) ^ high;

/** A fixed-width value's hash, or a unique number for a layout `sameKey` never calls equal.
 * Equal keys hash equal: -0 is 0 and every NaN one NaN, as their encodings are. */
export function valueHash(data: FlatVector["data"], index: number): number {
  switch (data.layout) {
    case "bool":
    case "i32":
      return data.values[index] ?? 0;
    case "f32":
    case "f64": {
      const value = data.values[index] ?? 0;
      HASHED[0] = value === 0 ? 0 : Number.isNaN(value) ? NaN : value;
      return halves(HASHED_WORDS[0] ?? 0, HASHED_WORDS[1] ?? 0);
    }
    case "int64": {
      const value = data.values.values[index] ?? 0;
      return typeof value === "bigint"
        ? halves(Number(value & 0xffffffffn), Number((value >> 32n) & 0xffffffffn))
        : halves(value >>> 0, Math.floor(value / 4294967296) | 0);
    }
    default:
      return index;
  }
}

/** Whether rows `a` and `b` have equal keys over `vectors` (as their encodings are equal). */
function sameKey(
  vectors: readonly Vector[],
  a: number,
  b: number,
  slotA: { flat: FlatVector | null; index: number },
  slotB: { flat: FlatVector | null; index: number },
): boolean {
  for (const vector of vectors) {
    sourceSlot(vector, a, slotA);
    sourceSlot(vector, b, slotB);
    const left = slotA.flat.data,
      right = slotB.flat.data,
      i = slotA.index,
      j = slotB.index;
    if (left.layout !== right.layout) return false;
    switch (left.layout) {
      case "bool":
      case "i32":
        if (left.values[i] !== (right as typeof left).values[j]) return false;
        break;
      case "f32":
      case "f64": {
        const x = left.values[i] ?? 0,
          y = (right as typeof left).values[j] ?? 0;
        if (!(x === y || (Number.isNaN(x) && Number.isNaN(y)))) return false;
        break;
      }
      case "int64": {
        const x = left.values.values[i],
          y = (right as typeof left).values.values[j];
        if (x === undefined || y === undefined || BigInt(x) !== BigInt(y)) return false;
        break;
      }
      case "varlen": {
        const r = right as typeof left;
        const start = left.offsets[i] ?? 0,
          length = (left.offsets[i + 1] ?? 0) - start,
          otherStart = r.offsets[j] ?? 0;
        if ((r.offsets[j + 1] ?? 0) - otherStart !== length) return false;
        for (let k = 0; k < length; k++)
          if (left.bytes[start + k] !== r.bytes[otherStart + k]) return false;
        break;
      }
      default:
        return false;
    }
  }
  return true;
}

/**
 * The live memtable's growth for this step: each varlen arena the input outgrows, at its next
 * power of two, with the resize overlap. A resize charges the new arena before it frees the
 * old one. An arena the step finds is already charged, so one resize adds the new size; a
 * batch that resizes the same arena again holds the previous new arena (charged in this step)
 * beside the next one, at most half of it: `max(0, size / 2 − current)` more. Plus each
 * index's key room. For replay, nothing when no row reaches the last chunk: the live memtable
 * does not take the rows (`takesRows`: a full one's arena may be exactly full, and a doubling of
 * it is never made), or its last chunk has no row left.
 */
export function growth(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  return arenaGrowth(t, columns, plan).peak;
}

const NO_GROWTH = { peak: 0, final: 0 } as const;

/**
 * `growth` (`peak`), and how much larger the live arenas are once the step's rows are in
 * (`final`): no replaced half then.
 */
function arenaGrowth(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
): { readonly peak: number; readonly final: number } {
  const live = t.live();
  if (t.replay === true) {
    if (!takesRows(t, live, plan.count)) return NO_GROWTH;
    if (live.rowCount >= (live.chunks[0]?.length ?? 0) * MEMORY_CHUNK_ROWS) return NO_GROWTH;
    // Only the rows that fit the last chunk reach its arena (`Memtable.append` splits a step at
    // a chunk boundary); the rest are the next chunk's, priced in `opening`.
    const room = MEMORY_CHUNK_ROWS - (live.rowCount % MEMORY_CHUNK_ROWS);
    if (room < plan.count) plan = { rows: plan.rows, from: plan.from, count: room };
  } else if (live?.state !== "live") return NO_GROWTH;
  let bytes = 0,
    final = 0;
  for (let c = 0; c < columns.length; c++) {
    const chunk = live.chunks[c]?.at(-1),
      arena = chunk?.arena;
    if (chunk === undefined || arena == null) continue;
    const vector = need(columns[c]);
    const wanted = (chunk.offsets?.[chunk.length] ?? 0) + inputBytes(vector, plan);
    if (wanted <= arena.length) continue;
    let size = arena.length * 2;
    while (size < wanted) size *= 2;
    // One row resizes an arena once (`ColumnChunk.#putBytes` jumps to the size it needs), and
    // so does a dense append of several (`denseAppend`).
    const once = plan.count === 1 || denseAppend(vector, plan, chunk.validity !== null);
    // Replay's exact charge follows the values as they arrive (`arenaGrowthPeak`): a replaced
    // half exists only where an earlier value resized the arena first.
    const peak =
      !once && t.replay === true
        ? arenaGrowthPeak(vector, plan, arena.length, chunk.offsets?.[chunk.length] ?? 0) -
          arena.length
        : size + (once ? 0 : Math.max(0, size / 2 - arena.length));
    // Replay fills the live chunk's columns one after another (`Memtable.append`): each arena
    // peaks beside the earlier ones at their final sizes, not beside their replaced halves. A
    // live insert keeps the sum.
    bytes = t.replay === true ? Math.max(bytes, final + peak) : bytes + peak;
    final += size - arena.length;
  }
  return { peak: bytes, final };
}

/** Only key-bearing input needs the new byte-sliced ingress. Large unindexed payloads keep
 * their existing admission/publication boundaries. Escaping may double raw key bytes; fixed
 * components and tuple headers fit within the per-column upper bound used here. */
export function wideKeys(t: StepTable, columns: readonly Vector[], plan: RowPlan): boolean {
  return keyBytesBound(t, columns, plan, BATCH_TARGET_BYTES) > BATCH_TARGET_BYTES;
}

/**
 * An upper bound of the step's key bytes over its valid indexes (fixed components and tuple
 * headers at 17 bytes a column, escaping at twice the raw bytes), from vector offsets: no pass
 * over the rows. Stops counting once past `limit`.
 */
export function keyBytesBound(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  limit = Infinity,
): number {
  let bytes = 0;
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (t.invalid(index.id)) continue;
    bytes += plan.count * 17 * index.columnIds.length;
    for (let k = 0; k < index.columnIds.length; k++)
      bytes += 2 * inputBytes(t.key(columns, need(index.columnIds[k])), plan);
    if (bytes > limit) return bytes;
  }
  return bytes;
}

/** The step's size for slicing wide key input (`BATCH_TARGET_BYTES`): what it opens, its
 * per-row metadata and twice its input (a contiguous varlen range uses its two end offsets).
 * What it is charged is `#rowMetadata` + `#stepCharge`. */
export function estimate(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  let bytes = opening(t, columns, plan) + rowMetadata(t, columns, plan);
  for (const vector of columns) bytes += 2 * inputBytes(vector, plan);
  return bytes;
}

/** What a `KeyBatch` takes when it is made (keys/key-encoding.ts): its 4 KiB writer, 65 offsets. */
export const KEY_BATCH_BYTES = 4096 + 4 * 65;

/**
 * Ordered-entry leaves (write/ordered-entries.ts) that `entries` new entries may open beside
 * `existing` ones. A leaf holds 64 entries and a full one splits in half, so a new entry may split
 * whichever leaf it lands in: at most one new leaf per new entry, and at most a split of every
 * existing leaf (each at least half full) plus a leaf per 32 new entries. New leaves take a new
 * slab of 16 at a time (`orderedSlabBytes`). The leaf list (4 bytes a leaf) doubles as it grows,
 * its new array beside the old, each with its headers.
 */
export function leafBytes(entries: number, existing = 0): number {
  if (entries === 0) return 0;
  const before = Math.ceil(existing / 32);
  const added = Math.min(entries, before + Math.ceil(entries / 32)) + 1;
  return orderedSlabBytes(added) + 512 + 16 * (before + added);
}

/**
 * What a replayed step allocates beside `stepCharge` (write/engine.ts `#replayRows`): the key
 * batch that encodes its index entries (made per step: its first buffers, then its key buffer as
 * it grows, `keyWriterBytes`, and its offsets),
 * each index's ordered-entry leaves, and a new memtable's copy of an older schema's column list.
 * The live writer reuses its own key batch and charges these in its per-row metadata, which
 * replay does not otherwise charge (it keeps no undo).
 */
export function replayEntryBytes(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  let batch = 0,
    leaves = 0;
  // The live memtable's entries count once per step, not per index (#70 round 13: the charge of a
  // small commit's step was about 4% of its replay).
  const live = t.live();
  const takes = t.backfill === true || takesRows(t, live, plan.count);
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (t.invalid(index.id)) continue;
    const bytes = keyBytes(t, columns, plan, index.columnIds);
    // The largest key matters only past the batch target (`keyWriterBytes`): a lookup of the
    // key's column type otherwise spent for nothing.
    batch = Math.max(
      batch,
      keyWriterBytes(
        bytes,
        bytes <= BATCH_TARGET_BYTES ? bytes : indexMaximumKeyBytes(index, t.def),
      ),
    );
    leaves += leafBytes(plan.count, takes ? (live?.deltas.get(index.id)?.entryCount ?? 0) : 0);
  }
  // The offsets: one array of `count + 1` beside the batch's first 65 (`reserveOffsets`).
  return KEY_BATCH_BYTES + batch + 4 * (plan.count + 1) + leaves + 64 + 8 * t.def.columns.length;
}

/**
 * A replayed step's cheap bound (`StepTable.bound`) when its rows land in the live memtable's last
 * chunk (`intoLiveChunks`): `stepCharge(t)` plus `replayEntryBytes(t)`, computed in one pass. Each
 * index's key bytes are summed once (both terms count them), and the live memtable is looked up
 * once. Null for any other step, which the two functions price. Test builds check it equals them
 * (write/engine.ts `#replayRows`).
 *
 * #70 round 15: pricing a small commit's step through the general functions was the whole of a
 * wide-row replay's regression against main (wide8: +5.1% with it, −3.8% with the bound stubbed).
 */
export function liveStepBound(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
): number | null {
  if (t.replay !== true || t.bound !== true) return null;
  const live = t.live();
  if (live === undefined || !intoLiveChunks(t, live, plan)) return null;
  // `stepCharge`'s lazy arrays.
  let lazy = 0;
  let widen = 0;
  for (let c = 0; c < live.chunks.length; c++) {
    const chunk = live.chunks[c]?.at(-1);
    if (chunk === undefined) continue;
    const priced = numericLazy(t, columns[c], chunk);
    if (priced === null) lazy += chunk.lazyBytes;
    else {
      lazy += priced.retained;
      if (priced.widens) widen = WIDEN_BYTES;
    }
  }
  // `intoLiveChunks` implies `takesRows` (the live memtable takes the step), so `growth`,
  // `deltaCharge` and `replayEntryBytes` all size by `live`.
  let bytes = lazy + widen;
  // `stepCharge`'s keys: each delta peaks beside the deltas filled before it.
  let deltas = 0,
    peak = 0;
  let batch = 0;
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (t.invalid(index.id)) continue;
    const keys = keyBytes(t, columns, plan, index.columnIds);
    const delta = live.deltas.get(index.id);
    // `deltaCharge`'s bound: every row a new key.
    if (delta !== undefined) {
      deltas += delta.appendBytes(plan.count, plan.count, keys, OVERLAP);
      peak = Math.max(peak, deltas);
      deltas -= OVERLAP.overlap;
    }
    // `replayEntryBytes`: the key batch and the ordered-entry leaves.
    batch = Math.max(
      batch,
      keyWriterBytes(keys, keys <= BATCH_TARGET_BYTES ? keys : indexMaximumKeyBytes(index, t.def)),
    );
    bytes += leafBytes(plan.count, delta?.entryCount ?? 0);
  }
  const grown = arenaGrowth(t, columns, plan);
  bytes += Math.max(grown.peak, grown.final + peak);
  return bytes + KEY_BATCH_BYTES + batch + 4 * (plan.count + 1) + 64 + 8 * t.def.columns.length;
}

/**
 * What `coarseLiveBound` reads of a replayed table, built once per table and catalog (write/engine.ts
 * `#replayStepTables`): its per-column and per-index sizes, so a step reads only its input's
 * offsets, the live chunks' arenas and the live deltas.
 */
export interface CoarseTable {
  /** The stored columns' schema version (`intoLiveChunks`). */
  readonly schemaVersion: number;
  /** The most every stored column's chunk may allocate outside its arena (`ColumnChunk.lazyBytes`
   * at its most). An int64 column's 8 bytes a row are also the one widening a step may hold
   * (`WIDEN_BYTES`), and its NULL bitmap the input's (`numericLazy`). */
  readonly lazy: number;
  /** The step's fixed bytes beside its rows: the key batch's first buffers and the column list
   * (`replayEntryBytes`). */
  readonly fixed: number;
  /** Stored column positions whose chunks have an arena (varlen layout). */
  readonly arenas: Int32Array;
  /** Each valid index's id, its key bytes per row beside varlen values (marker and width,
   * `keyValueBytes`), and its varlen key columns' positions in the indexed vectors
   * (`keyColumns[keyStart[i]]` … `keyColumns[keyStart[i + 1] - 1]`). */
  readonly indexIds: readonly number[];
  readonly keyRow: Float64Array;
  readonly keyStart: Int32Array;
  readonly keyColumns: Int32Array;
}

/** `CoarseTable` for a step table whose key vectors are `indexed[position(columnId)]` (the current
 * catalog's columns) and whose stored columns are `t.def.columns`. */
export function coarseTable(
  t: StepTable,
  keyColumn: (columnId: number) => { readonly position: number; readonly type: PhysicalType },
): CoarseTable {
  const n = MEMORY_CHUNK_ROWS;
  let lazy = 0;
  const arenas: number[] = [];
  for (let c = 0; c < t.def.columns.length; c++) {
    const layout = layoutOf(need(t.def.columns[c]).type);
    // A NULL bitmap (the chunk's, or an int64 input's), the safe array's widening and a decimal's.
    lazy += n / 8;
    if (layout === "int64" || layout === "decimal" || layout === "interval") lazy += n * 8;
    if (layout === "decimal") lazy += n * 16 + n;
    if (layout === "varlen") arenas.push(c);
  }
  const ids: number[] = [],
    rows: number[] = [],
    starts: number[] = [0],
    keys: number[] = [];
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (t.invalid(index.id)) continue;
    let row = 0;
    for (let k = 0; k < index.columnIds.length; k++) {
      const key = keyColumn(need(index.columnIds[k]));
      row += 1 + keyValueBytes(key.type);
      if (layoutOf(key.type) === "varlen") keys.push(key.position);
    }
    ids.push(index.id);
    rows.push(row);
    starts.push(keys.length);
  }
  return {
    schemaVersion: t.def.schemaVersion,
    lazy,
    fixed: KEY_BATCH_BYTES + 64 + 8 * t.def.columns.length,
    arenas: Int32Array.from(arenas),
    indexIds: ids,
    keyRow: Float64Array.from(rows),
    keyStart: Int32Array.from(starts),
    keyColumns: Int32Array.from(keys),
  };
}

/** A flat varlen vector's bytes for rows `from` … `from + count - 1`, from its offsets; -1 for any
 * other form, which `coarseLiveBound` does not price. */
function flatVarlenBytes(vector: Vector | undefined, from: number, count: number): number {
  if (vector?.form !== "flat" || vector.data.layout !== "varlen") return -1;
  const offsets = vector.data.offsets;
  return (offsets[from + count] ?? 0) - (offsets[from] ?? 0);
}

/**
 * A replayed step's coarse bound (#70 round 16): an upper bound of `liveStepBound` for a step of
 * the rows `from` … `from + count - 1` that lands in `live`'s last chunks (`intoLiveChunks`),
 * without reading its input rows (only text columns' end offsets) and with no allocation. Its
 * work grows with the table's columns and indexes, not with the step's rows or values. Infinity for any other step, or input it does
 * not price (a varlen column that is not a flat vector, a key batch past its target): those take
 * `liveStepBound` and the general charge. Write/engine.ts `#replayRows` runs a step at once when
 * this fits the row account's free credit, and computes the precise bound only when it does not;
 * test builds check it is at least `liveStepBound` on every step that takes it.
 *
 * Term by term against `liveStepBound` (each at least its counterpart):
 * - lazy arrays: every column's most (`CoarseTable.lazy`), not its chunk's state;
 * - arena growth: 3 × the bytes an arena wants once it must grow (`growth`: it doubles from its
 *   length to under twice what it wants, the replaced half beside it), not each value's arrival;
 * - key delta growth, leaves and the key batch's writer: as `liveStepBound` computes them, from the
 *   same key bytes (each index's per-row bytes and twice its varlen input);
 * - the key batch's first buffers, the offsets and the column list: as `replayEntryBytes`.
 */
export function coarseLiveBound(
  c: CoarseTable,
  live: Memtable,
  columns: readonly Vector[],
  indexed: readonly Vector[],
  from: number,
  count: number,
): number {
  if (
    live.state !== "live" ||
    live.schemaVersion !== c.schemaVersion ||
    live.full ||
    live.rowCount === 0 ||
    live.capacity < count ||
    Math.floor((live.rowCount + count - 1) / MEMORY_CHUNK_ROWS) >= (live.chunks[0]?.length ?? 0)
  )
    return Infinity;
  let bytes = c.lazy + c.fixed + 4 * (count + 1);
  const arenas = c.arenas;
  for (let a = 0; a < arenas.length; a++) {
    const position = arenas[a] ?? 0;
    const chunk = live.chunks[position]?.at(-1);
    const arena = chunk?.arena;
    if (chunk === undefined || arena == null) continue;
    const input = flatVarlenBytes(columns[position], from, count);
    if (input < 0) return Infinity;
    const wanted = (chunk.offsets?.[chunk.length] ?? 0) + input;
    if (wanted > arena.length) bytes += 3 * wanted;
  }
  let batch = 0;
  const ids = c.indexIds,
    starts = c.keyStart,
    keyColumns = c.keyColumns;
  for (let i = 0; i < ids.length; i++) {
    let keys = count * (c.keyRow[i] ?? 0);
    for (let k = starts[i] ?? 0; k < (starts[i + 1] ?? 0); k++) {
      const input = flatVarlenBytes(indexed[keyColumns[k] ?? 0], from, count);
      if (input < 0) return Infinity;
      keys += 2 * input;
    }
    if (keys > BATCH_TARGET_BYTES) return Infinity;
    if (keys > batch) batch = keys;
    const delta = live.deltas.get(ids[i] ?? 0);
    if (delta !== undefined) bytes += delta.appendBytes(count, count, keys);
    bytes += leafBytes(count, delta?.entryCount ?? 0);
  }
  return bytes + keyWriterBytes(batch, batch);
}

/**
 * The most a key batch's writer holds beyond its first 4 KiB (`KEY_BATCH_BYTES`) while it
 * encodes `keyBytes` of keys of at most `largestKey` bytes each (keys/key-encoding.ts
 * `KeyWriter.#ensure`). The buffer doubles from 4 KiB, a resize holding the replaced buffer beside
 * the new one (at most half of it), and stops at the batch target (`BATCH_TARGET_BYTES`): the batch
 * is emitted and the writer reset, so more key bytes than the target are encoded a target at a
 * time, except that one key larger than the target is held alone. Past the target the writer grows
 * to exactly what each of that key's columns needs, each new buffer beside the one it replaces,
 * which is nearly as large: up to twice the key (a bytea of zero bytes, escaped to twice its
 * length, then an INT: 2 MiB of key held 4 MiB).
 */
export function keyWriterBytes(keyBytes: number, largestKey: number): number {
  const held = keyBytes <= BATCH_TARGET_BYTES ? keyBytes : Math.max(BATCH_TARGET_BYTES, largestKey);
  if (held <= 4096) return 0;
  if (held > BATCH_TARGET_BYTES) return 2 * held - 4096;
  let size = 4096;
  while (size < held) size *= 2;
  return Math.min(size, Math.max(held, BATCH_TARGET_BYTES)) + size / 2 - 4096;
}

/** What a memtable opened for tombstones alone takes (`liveMemtable(table, 0)` with no live
 * memtable): its key deltas' first arrays and its per-column summaries. */
export function emptyMemtableBytes(t: Pick<StepTable, "def" | "memtableRows" | "replay">): number {
  let varlen = 0;
  for (const column of t.def.columns) if (layoutOf(column.type) === "varlen") varlen++;
  return (
    t.def.indexes.length * freshDeltaBytes(t) +
    t.def.columns.length * 4 +
    2 * 8 * varlen * Math.ceil((t.memtableRows ?? MEMORY_CHUNK_ROWS) / MEMORY_CHUNK_ROWS)
  );
}

/** Bytes per deletion-mark slot (write/mark-table.ts): a position and a seq, both float64. */
export const MARK_SLOT_BYTES = 16;
/** One mark slot array's fixed cost beside its slots: the typed array, its buffer and backing
 * store. */
export const MARK_ARRAY_BYTES = 256;
/** A mark table object while it holds marks, and its entry in a map of tables (`GroupDeletes`). */
export const MARK_TABLE_BYTES = 128;
/** The fewest slots a mark table has. */
export const MARK_MIN_SLOTS = 8;
/** What a table's first mark costs: the table, and an array of the fewest slots. */
export const MARK_FIRST_BYTES = MARK_TABLE_BYTES + markArrayBytes(MARK_MIN_SLOTS);

/** Slots a mark table of `size` live marks takes at its load limit (three quarters). */
export function markSlotsFor(size: number): number {
  let slots = MARK_MIN_SLOTS;
  while (size * 4 > slots * 3) slots *= 2;
  return slots;
}

/** What a mark slot array of `slots` slots allocates. */
export function markArrayBytes(slots: number): number {
  return MARK_ARRAY_BYTES + slots * MARK_SLOT_BYTES;
}

/** A mark table as its quote sees it: its slots (0 before its first mark), live and dead marks,
 * and the bytes it charges. */
export interface MarkTableState {
  readonly slots: number;
  readonly size: number;
  readonly gone: number;
  readonly bytes: number;
}

/**
 * At most what adding `added` positions a mark table does not hold yet charges at its peak, in two
 * parts: `net`, what the table holds more once the marks are in, and `copied`, the old array its
 * last resize frees after the new one is charged (`MarkTable.#resize`). `table` undefined: a table
 * not made yet. Tombstones an insert could reuse are counted as unusable, so this never quotes too
 * little; and an assumed shrink is never counted as headroom (#70 round 13 review, P2: 768 marks
 * pruned to one then 32 new ones were quoted −14,592 B and grew 384 B).
 */
export function markQuote(
  table: MarkTableState | undefined,
  added: number,
): { net: number; copied: number } {
  if (added <= 0) return { net: 0, copied: 0 };
  let slots = table?.slots ?? 0;
  let size = table?.size ?? 0;
  let used = size + (table?.gone ?? 0);
  // A tombstone can be reused before the first rehash. Don't count an assumed shrink as headroom
  // for another table, or lose the peak at the first resize.
  if (used > size) {
    if (used + added <= (slots * 3) / 4) return { net: 0, copied: 0 };
    const target = markSlotsFor(size + added);
    const net = Math.max(0, markArrayBytes(target) - markArrayBytes(slots));
    const copied = markArrayBytes(Math.min(target, Math.max(slots, target / 2)));
    return { net, copied };
  }
  const start = table?.bytes ?? 0;
  let bytes = start;
  let old = 0;
  while (added > 0) {
    const room = Math.floor((slots * 3) / 4) - used;
    if (slots > 0 && room >= added) break;
    if (slots > 0 && room > 0) {
      size += room;
      added -= room;
    }
    // The next insert resizes: the new array is charged before the old one goes.
    const next = markSlotsFor(size + 1);
    old = slots === 0 ? 0 : markArrayBytes(slots);
    bytes = bytes - old + markArrayBytes(next) + (slots === 0 && size === 0 ? MARK_TABLE_BYTES : 0);
    slots = next;
    used = size;
  }
  return { net: bytes - start, copied: old };
}

/** Several mark tables' quotes for one step: they resize one at a time, so their peak is Σ `net`
 * plus the largest `copied`. */
export function markTablesPeak(quotes: Iterable<{ net: number; copied: number }>): number {
  let net = 0,
    copied = 0;
  for (const quote of quotes) {
    net += quote.net;
    copied = Math.max(copied, quote.copied);
  }
  return net + copied;
}

/**
 * What a staged group's memtable is admitted for when replay makes it (write/engine.ts): its empty
 * memtable, its key deltas' objects included (`freshDeltaBytes`, once: #70 round 13 review, P2,
 * asked them twice), and the marks of its `deleted` rows in a table it makes.
 */
export function stagedGroupBytes(
  t: Pick<StepTable, "def" | "memtableRows" | "replay">,
  deleted: number,
): number {
  return emptyMemtableBytes(t) + markTablesPeak([markQuote(undefined, deleted)]);
}

/** Tombstones for `entries` rows whose keys total `keyBytes`, added to `delta` (or to a new
 * memtable's empty delta), with their leaves. */
export function tombstoneBytes(
  delta:
    | {
        readonly entryCount: number;
        appendBytes(keys: number, entries: number, keyBytes: number): number;
      }
    | undefined,
  entries: number,
  keyBytes: number,
  /** Keys the tombstones add: distinct, and not already in `delta` (it shares those: #70 round
   * 6, deletes of rows that share a key charged each tombstone a key of its own). */
  keys = entries,
): number {
  if (entries === 0) return 0;
  return (
    (delta?.appendBytes(keys, entries, keyBytes) ??
      freshDeltaAppendBytes(keys, entries, keyBytes)) + leafBytes(entries, delta?.entryCount ?? 0)
  );
}
