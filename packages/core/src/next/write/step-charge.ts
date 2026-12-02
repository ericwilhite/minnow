/**
 * What a step of rows charges the write path's row account when it is stored in memtables: the
 * chunks and memtables it opens, the arenas it grows and the key deltas it extends. An insert
 * (write/transaction.ts `TableWriterImpl`) and log replay (write/engine.ts `#replayRows`) admit
 * this before they append, so a memtable append never meets a refused charge it could have
 * waited for. A step is at most `MEMORY_CHUNK_ROWS` rows.
 */
/* eslint-disable @typescript-eslint/prefer-for-of -- Replay charges every step of every commit
   here: a `for...of` iterator per loop was 4.8 MB of allocation per 25 opens of 2,048 wide rows
   in commits of 8, and its GC most of their replay's extra CPU (#70 round 13). */
import { orderedSlabBytes } from "./ordered-entries.js";
import type { TableDef } from "../access/catalog.js";
import { MAX_LSN } from "../access/snapshot.js";
import { layoutOf, type PhysicalType } from "../types.js";
import { BATCH_TARGET_BYTES, type FlatVector, type Vector } from "../vector/vector.js";
import { MEMORY_CHUNK_ROWS, newChunkBytes, sourceSlot } from "./columns.js";
import { indexMaximumKeyBytes } from "./index-limits.js";
import {
  freshDeltaAppendBytes,
  freshOrderBytes,
  KEY_DELTA_INITIAL_BYTES,
  KEY_DELTA_OBJECT_BYTES,
} from "./key-hash.js";

/** What a new memtable's key delta takes before its first entry: its first arrays, and in replay
 * its objects beside them (engine.ts `liveMemtable`, as a staged group's deltas charge them). */
function freshDeltaBytes(t: Pick<StepTable, "replay">): number {
  return KEY_DELTA_INITIAL_BYTES + (t.replay === true ? KEY_DELTA_OBJECT_BYTES : 0);
}
import type { Memtable } from "./memtable.js";
import { need } from "./bytes.js";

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
   * growth against any live memtable): their slack also covers admitted rows reclaimed before
   * the step stores them and the rollback pin no step charges, which exact charges expose.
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
 * What the step's rows open before they are stored: each new chunk's fixed arrays for every
 * column (`newChunkBytes`), and for a new memtable its key deltas and summary arrays. A step
 * takes at most `MEMORY_CHUNK_ROWS` rows; the live memtable (when it can take rows, as
 * `liveMemtable` decides) opens the chunks its rows reach past its last, and a new memtable
 * takes what it cannot.
 */
export function opening(t: StepTable, input: readonly Vector[], plan: RowPlan): number {
  const columns = t.def.columns;
  let chunkSet = 0,
    varlen = 0;
  for (let c = 0; c < columns.length; c++) {
    const column = need(columns[c]);
    chunkSet += newChunkBytes(column.type);
    if (layoutOf(column.type) !== "varlen") continue;
    varlen++;
    // The chunk's 256-byte arena may double several times within the step: its final size
    // and the replaced half beside it (as in `#growth`), beyond the `2 × input` the estimate
    // already counts for these bytes. One row resizes it once, to the size it needs
    // (`ColumnChunk.#putBytes`): no replaced half then. Replay charges exactly that peak here
    // for several rows (its `stepCharge` counts no `2 × input` for them; #70 round 4: a
    // 2,048-row step of 2 KiB values was charged 8 MiB for an arena that peaks at 6 MiB), and its
    // one-row resize in `stepCharge`.
    // A dense append (`denseAppend`; a fresh chunk has no nulls) resizes once: no half.
    const vector = need(input[c]);
    const data = inputBytes(vector, plan);
    if (data > 256) {
      let size = 512;
      while (size < data) size *= 2;
      const half = plan.count > 1 && !denseAppend(vector, plan, false) ? size / 2 : 0;
      chunkSet +=
        t.replay === true
          ? plan.count > 1
            ? // Replay's exact charge follows the arena as its values arrive, one resize at a
              // time, the replaced arena beside the new one (#70 round 12 review, P1: a NULL
              // and one 8 MiB value were quoted a replaced 8 MiB half that never exists, and the
              // open was refused up to 40 MiB where main opened at 38). The bound too: it is a
              // quote other work waits behind.
              half === 0
              ? size - 256
              : arenaGrowthPeak(vector, plan, 256) - 256
            : 0
          : Math.max(0, size + half - 256 - 2 * data);
    }
  }
  // A new memtable's key deltas start empty: their growth for the rows it may take.
  let freshDeltas = 0;
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (!t.invalid(index.id)) {
      const added = deltaKeys(t, input, plan, index.columnIds);
      freshDeltas += freshDeltaAppendBytes(added.keys, added.entries, added.keyBytes);
    }
  }
  const memtable = (limit: number) =>
    t.def.indexes.length * freshDeltaBytes(t) +
    freshDeltas +
    columns.length * 4 +
    2 * 8 * varlen * Math.ceil(limit / MEMORY_CHUNK_ROWS);
  const live = t.live();
  let bytes = 0,
    rest = plan.count;
  if (takesRows(t, live, plan.count) && rest > 0) {
    const take = Math.min(rest, live.capacity);
    const first = Math.floor(live.rowCount / MEMORY_CHUNK_ROWS),
      last = Math.floor((live.rowCount + take - 1) / MEMORY_CHUNK_ROWS),
      existing = live.chunks[0]?.length ?? 0;
    bytes += chunkSet * Math.max(0, last - Math.max(first, existing) + 1);
    // A memtable charges its summaries with its first rows.
    if (live.rowCount === 0)
      bytes += memtable(live.limit) - t.def.indexes.length * freshDeltaBytes(t) - freshDeltas;
    rest -= take;
  }
  if (rest > 0)
    bytes +=
      memtable(t.memtableRows ?? live?.limit ?? MEMORY_CHUNK_ROWS) +
      chunkSet * Math.ceil(rest / MEMORY_CHUNK_ROWS);
  return bytes;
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
    for (let c = 0; c < live.chunks.length; c++) lazy += live.chunks[c]?.at(-1)?.lazyBytes ?? 0;
    return growth(t, columns, plan) + lazy + deltaGrowth(t, columns, plan);
  }
  let fresh = 0;
  for (let c = 0; c < columns.length; c++) {
    const data = inputBytes(need(columns[c]), plan);
    // Replay: a one-row step's one resize; several rows' arenas are charged in `opening`.
    fresh += t.replay === true ? (plan.count === 1 ? oneRowArenaBytes(data) : 0) : 2 * data;
  }
  return (
    opening(t, columns, plan) +
    Math.max(fresh, growth(t, columns, plan)) +
    deltaGrowth(t, columns, plan)
  );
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

/** The live memtable's key deltas' growth for the step (`KeyDelta.appendBytes`); a new
 * memtable's deltas are in `#opening`. */
export function deltaGrowth(t: StepTable, columns: readonly Vector[], plan: RowPlan): number {
  const live = t.live();
  const usable =
    live !== undefined &&
    (t.replay === true ? takesRows(t, live, plan.count) : live.state === "live");
  // Replay sizes its leaves with its other entry bytes (`replayEntryBytes`); a fresh memtable's
  // delta arrays are its opening's.
  if (!usable && t.replay === true) return 0;
  let bytes = 0;
  for (let i = 0; i < t.def.indexes.length; i++) {
    const index = need(t.def.indexes[i]);
    if (t.invalid(index.id)) continue;
    const delta = usable ? live.deltas.get(index.id) : undefined;
    // A bound (and a live insert) counts every row a new key: no distinct-key pass, no object.
    if (t.replay === true && t.bound === true) {
      if (delta !== undefined)
        bytes += delta.appendBytes(
          plan.count,
          plan.count,
          keyBytes(t, columns, plan, index.columnIds),
        );
      continue;
    }
    const added = deltaKeys(t, columns, plan, index.columnIds);
    if (delta !== undefined) bytes += delta.appendBytes(added.keys, added.entries, added.keyBytes);
    // A live step's ordered-entry growth, as its order now stands, or from none for a memtable
    // the step opens (#70 round 10 review: a sparse index's slab was allocated outside any
    // admission, refused where main's smaller leaf still fitted).
    if (t.replay !== true)
      bytes +=
        delta === undefined ? freshOrderBytes(added.entries) : delta.orderBytes(added.entries);
  }
  return bytes;
}

/**
 * What a step adds to one index's key delta (`KeyDelta.appendBytes`'s keys, entries and key
 * bytes). A live insert: a key and an entry per row, `keyBytes`. Replay, as `#putEntries` adds
 * them (#70 round 5): a row with a NULL in a key column adds nothing, and rows with equal keys
 * share one key and its bytes (an index over one value for every row was charged 25 MiB of key
 * arena it never made). Equal is compared on the values: fixed-width and varlen columns; a
 * decimal, interval or uuid key counts as distinct (a bound). A key a previous step stored is
 * counted again (at most one step's distinct keys).
 */
export function deltaKeys(
  t: StepTable,
  columns: readonly Vector[],
  plan: RowPlan,
  columnIds: readonly number[],
): { readonly keys: number; readonly entries: number; readonly keyBytes: number } {
  if (t.replay !== true || t.bound === true) {
    const bytes = keyBytes(t, columns, plan, columnIds);
    return { keys: plan.count, entries: plan.count, keyBytes: bytes };
  }
  const vectors = columnIds.map((id) => t.key(columns, id));
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  const other: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  const buckets = new Map<number, number[]>();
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
      if (bucket.some((seen) => sameKey(vectors, seen, row, slot, other))) continue;
      bucket.push(row);
    } else buckets.set(hash, [row]);
    keys++;
    bytes += size;
  }
  return { keys, entries, keyBytes: bytes };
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
  const live = t.live();
  if (t.replay === true) {
    if (!takesRows(t, live, plan.count)) return 0;
    if (live.rowCount >= (live.chunks[0]?.length ?? 0) * MEMORY_CHUNK_ROWS) return 0;
  } else if (live?.state !== "live") return 0;
  let bytes = 0;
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
    if (!once && t.replay === true) {
      const used = chunk.offsets?.[chunk.length] ?? 0;
      bytes += arenaGrowthPeak(vector, plan, arena.length, used) - arena.length;
      continue;
    }
    bytes += size + (once ? 0 : Math.max(0, size / 2 - arena.length));
  }
  return bytes;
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
 * The most a key batch's writer holds beyond its first 4 KiB (`KEY_BATCH_BYTES`) while it
 * encodes `keyBytes` of keys of at most `largestKey` bytes each (keys/key-encoding.ts
 * `KeyWriter.#ensure`). The buffer doubles from 4 KiB, a resize holding the replaced buffer beside
 * the new one (at most half of it), and stops at the batch target (`BATCH_TARGET_BYTES`): the batch
 * is emitted and the writer reset, so more key bytes than the target are encoded a target at a
 * time, except that one key larger than the target is held alone, at its own size.
 */
export function keyWriterBytes(keyBytes: number, largestKey: number): number {
  const held = keyBytes <= BATCH_TARGET_BYTES ? keyBytes : Math.max(BATCH_TARGET_BYTES, largestKey);
  if (held <= 4096) return 0;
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
