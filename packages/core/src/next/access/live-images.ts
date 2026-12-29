/**
 * Bounded per-table row images captured for live-query skip evaluation.
 *
 * Lives in `access/` so the write path, change feed, gate evaluator, and live runtime share one
 * representation without cross-layer coupling. When no live query watches a table, `WatchedColumns`
 * answers `null` in one check and the write path allocates nothing.
 */
import type { PhysicalType } from "../types.js";
import { int128At } from "../vector/int128.js";
import { int64At } from "../vector/int64.js";
import {
  coefficientAt,
  scaleAt,
  type DecimalData,
  type FlatVector,
  type Int64Values,
  type Vector,
} from "../vector/vector.js";

/** Maximum rows captured per table and commit before widening that table to `unknown`. */
export const LIVE_IMAGE_ROW_LIMIT = 2048;
/** Maximum bytes captured per table and commit before widening that table to `unknown`. */
export const LIVE_IMAGE_BYTE_LIMIT = 256 * 1024;

const BATCH_OVERHEAD_BYTES = 128;
const COLUMN_OVERHEAD_BYTES = 32;

/**
 * One captured batch of changed rows for a single table.
 *
 * - `columnIds` lists the exact catalog column IDs present in `old` / `next` (sorted ascending).
 *   A query registered after this write ran may need a column absent from `columnIds`; the caller
 *   must treat any missing column as changed and run.
 * - For UPDATE (`hasOld && hasNew`), columns known unchanged share the same `FlatVector` reference
 *   between `old` and `next`, and `changedColumns` lists only the captured column IDs whose stored
 *   bytes differed on at least one row.
 */
export interface LiveRowImageBatch {
  readonly count: number;
  readonly bytes: number;
  readonly hasOld: boolean;
  readonly hasNew: boolean;
  readonly columnIds: readonly number[];
  readonly old: readonly FlatVector[] | null;
  readonly next: readonly FlatVector[] | null;
  readonly changedColumns: readonly number[] | null;
}

/** Per-table row-image state carried on a `CommittedChange` event. */
export type TableRowImages =
  | {
      readonly kind: "rows";
      readonly batches: readonly LiveRowImageBatch[];
      readonly rowCount: number;
      readonly bytes: number;
    }
  | {
      readonly kind: "unknown";
    };

/**
 * Undo-log entry holding captured row images for one write step.
 * Savepoint or transaction rollback frees `bytes` through `feed.releaseImages` and drops `batch`.
 */
export interface StatementLiveImages {
  readonly tableId: number;
  batch: LiveRowImageBatch | null;
  bytes: number;
}

/**
 * Reference-counted registry of catalog columns currently watched by gated live queries.
 * Caches a sorted `readonly number[]` per watched table so write chunks pay one Map lookup and
 * zero allocations.
 */
export class WatchedColumns {
  readonly #tables = new Map<
    number,
    { subscriptions: number; readonly counts: Map<number, number>; cached: readonly number[] }
  >();

  get hasWatchedTables(): boolean {
    return this.#tables.size > 0;
  }

  /** Sorted catalog column IDs watched on `tableId`, or `null` when no gated query watches it. */
  columnsOf(tableId: number): readonly number[] | null {
    if (this.#tables.size === 0) return null;
    return this.#tables.get(tableId)?.cached ?? null;
  }

  /** Registers one gated subscription watching `columns` on `tableId`; returns its unregister fn. */
  watch(tableId: number, columns: readonly number[]): () => void {
    let entry = this.#tables.get(tableId);
    if (entry === undefined) {
      entry = { subscriptions: 0, counts: new Map(), cached: [] };
      this.#tables.set(tableId, entry);
    }
    entry.subscriptions += 1;
    let changed = false;
    for (const id of columns) {
      const prev = entry.counts.get(id) ?? 0;
      entry.counts.set(id, prev + 1);
      if (prev === 0) changed = true;
    }
    if (changed) entry.cached = [...entry.counts.keys()].sort((a, b) => a - b);

    let active = true;
    return () => {
      if (!active) return;
      active = false;
      const current = this.#tables.get(tableId);
      if (current === undefined) return;
      current.subscriptions -= 1;
      let removed = false;
      for (const id of columns) {
        const next = (current.counts.get(id) ?? 0) - 1;
        if (next <= 0) {
          if (current.counts.delete(id)) removed = true;
        } else {
          current.counts.set(id, next);
        }
      }
      if (current.subscriptions <= 0) {
        this.#tables.delete(tableId);
      } else if (removed) {
        current.cached = [...current.counts.keys()].sort((a, b) => a - b);
      }
    };
  }

  clear(): void {
    this.#tables.clear();
  }
}

function validAt(validity: Uint32Array | null, index: number): boolean {
  return validity === null || (((validity[index >>> 5] ?? 0) >>> (index & 31)) & 1) === 1;
}

function resolveSlot(
  vector: Vector,
  row: number,
): { readonly flat: FlatVector; readonly index: number; readonly valid: boolean } {
  switch (vector.form) {
    case "flat":
      return { flat: vector, index: row, valid: validAt(vector.validity, row) };
    case "constant":
      return { flat: vector.value, index: 0, valid: validAt(vector.value.validity, 0) };
    case "dictionary": {
      if (!validAt(vector.validity, row)) {
        return { flat: vector.dictionary, index: 0, valid: false };
      }
      const code = vector.codes[row] ?? 0;
      return {
        flat: vector.dictionary,
        index: code,
        valid: validAt(vector.dictionary.validity, code),
      };
    }
  }
}

function validityBytes(count: number): number {
  return ((count + 31) >>> 5) * 4;
}

function bigintBytes(value: bigint): number {
  const abs = value < 0n ? -value : value;
  return abs === 0n ? 8 : Math.max(8, Math.ceil(abs.toString(16).length / 2) + 8);
}

/** Exact byte cost of slicing `count` rows from `vector`. */
function measureVectorSlice(
  vector: Vector,
  rows: Uint16Array | null,
  from: number,
  count: number,
): number {
  const valBytes = validityBytes(count);
  const sampleFlat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;
  switch (sampleFlat.data.layout) {
    case "bool":
      return valBytes + count;
    case "i32":
    case "f32":
      return valBytes + count * 4;
    case "f64":
    case "int64":
      return valBytes + count * 8;
    case "fixed16":
    case "interval":
      return valBytes + count * 16;
    case "varlen": {
      let payload = 0;
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        if (!slot.valid || slot.flat.data.layout !== "varlen") continue;
        const start = slot.flat.data.offsets[slot.index] ?? 0;
        const end = slot.flat.data.offsets[slot.index + 1] ?? 0;
        payload += end - start;
      }
      return valBytes + (count + 1) * 4 + payload;
    }
    case "decimal": {
      let extra = 0;
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        if (!slot.valid || slot.flat.data.layout !== "decimal") continue;
        if (slot.flat.data.coefficients.repr === "wide") {
          extra += bigintBytes(slot.flat.data.coefficients.values[slot.index] ?? 0n);
        }
      }
      const coeff = sampleFlat.data.coefficients;
      const baseCoeff =
        coeff.repr === "int128"
          ? count * 16
          : coeff.repr === "wide"
            ? count * 8 + extra
            : count * 8;
      // Include per-slot scales (2B) + specials (1B) conservatively.
      return valBytes + count * 3 + baseCoeff;
    }
  }
}

/** Copies `count` rows into a compact standalone `FlatVector`. */
function copyVectorSlice(
  type: PhysicalType,
  vector: Vector,
  rows: Uint16Array | null,
  from: number,
  count: number,
): FlatVector {
  const words = (count + 31) >>> 5;
  const validity = new Uint32Array(words);
  let anyNull = false;
  const markValid = (k: number, valid: boolean): void => {
    if (valid) validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
    else anyNull = true;
  };
  const finalValidity = (): Uint32Array | null => (anyNull ? validity : null);
  const sampleFlat =
    vector.form === "flat" ? vector : vector.form === "constant" ? vector.value : vector.dictionary;

  switch (sampleFlat.data.layout) {
    case "bool": {
      const values = new Uint8Array(count);
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "bool")
          values[k] = slot.flat.data.values[slot.index] ?? 0;
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "bool", values },
      };
    }
    case "i32": {
      const values = new Int32Array(count);
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "i32")
          values[k] = slot.flat.data.values[slot.index] ?? 0;
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "i32", values },
      };
    }
    case "f32": {
      const values = new Float32Array(count);
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "f32")
          values[k] = slot.flat.data.values[slot.index] ?? 0;
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "f32", values },
      };
    }
    case "f64": {
      const values = new Float64Array(count);
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "f64")
          values[k] = slot.flat.data.values[slot.index] ?? 0;
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "f64", values },
      };
    }
    case "int64": {
      const isSafe = sampleFlat.data.values.repr === "safe";
      const values: Int64Values = isSafe
        ? { repr: "safe", values: new Float64Array(count) }
        : { repr: "int64", values: new BigInt64Array(count) };
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "int64") {
          if (values.repr === "safe" && slot.flat.data.values.repr === "safe") {
            values.values[k] = slot.flat.data.values.values[slot.index] ?? 0;
          } else if (values.repr === "int64") {
            values.values[k] = int64At(slot.flat.data.values, slot.index);
          } else {
            values.values[k] = Number(int64At(slot.flat.data.values, slot.index));
          }
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "int64", values },
      };
    }
    case "fixed16": {
      const bytes = new Uint8Array(count * 16);
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "fixed16") {
          const srcOff = slot.index * 16;
          bytes.set(slot.flat.data.bytes.subarray(srcOff, srcOff + 16), k * 16);
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "fixed16", bytes },
      };
    }
    case "interval": {
      const months = new Int32Array(count);
      const days = new Int32Array(count);
      const micros: Int64Values =
        sampleFlat.data.micros.repr === "safe"
          ? { repr: "safe", values: new Float64Array(count) }
          : { repr: "int64", values: new BigInt64Array(count) };
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "interval") {
          months[k] = slot.flat.data.months[slot.index] ?? 0;
          days[k] = slot.flat.data.days[slot.index] ?? 0;
          if (micros.repr === "safe" && slot.flat.data.micros.repr === "safe") {
            micros.values[k] = slot.flat.data.micros.values[slot.index] ?? 0;
          } else if (micros.repr === "int64") {
            micros.values[k] = int64At(slot.flat.data.micros, slot.index);
          } else {
            micros.values[k] = Number(int64At(slot.flat.data.micros, slot.index));
          }
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "interval", months, days, micros },
      };
    }
    case "varlen": {
      const offsets = new Int32Array(count + 1);
      let total = 0;
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (slot.valid && slot.flat.data.layout === "varlen") {
          const start = slot.flat.data.offsets[slot.index] ?? 0;
          const end = slot.flat.data.offsets[slot.index + 1] ?? 0;
          total += end - start;
        }
        offsets[k + 1] = total;
      }
      const bytes = new Uint8Array(total);
      for (let k = 0; k < count; k++) {
        const outStart = offsets[k] ?? 0;
        const outEnd = offsets[k + 1] ?? 0;
        if (outEnd === outStart) continue;
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        if (slot.valid && slot.flat.data.layout === "varlen") {
          const srcStart = slot.flat.data.offsets[slot.index] ?? 0;
          const srcEnd = slot.flat.data.offsets[slot.index + 1] ?? 0;
          bytes.set(slot.flat.data.bytes.subarray(srcStart, srcEnd), outStart);
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: { layout: "varlen", bytes, offsets },
      };
    }
    case "decimal": {
      const uniformScale = sampleFlat.data.scale;
      const scales = uniformScale === null ? new Uint16Array(count) : null;
      let specials: Uint8Array | null = null;
      const repr = sampleFlat.data.coefficients.repr;
      let coefficients: DecimalData["coefficients"];
      if (repr === "safe") {
        coefficients = { repr: "safe", values: new Float64Array(count) };
      } else if (repr === "int64") {
        coefficients = { repr: "int64", values: new BigInt64Array(count) };
      } else if (repr === "int128") {
        coefficients = { repr: "int128", limbs: new Uint32Array(count * 4) };
      } else {
        coefficients = { repr: "wide", values: new Array<bigint>(count).fill(0n) };
      }
      for (let k = 0; k < count; k++) {
        const row = rows === null ? from + k : (rows[from + k] ?? 0);
        const slot = resolveSlot(vector, row);
        markValid(k, slot.valid);
        if (!slot.valid || slot.flat.data.layout !== "decimal") continue;
        const src = slot.flat.data;
        if (scales !== null) scales[k] = scaleAt(src, slot.index);
        const sp = src.specials?.[slot.index] ?? 0;
        if (sp !== 0) {
          specials ??= new Uint8Array(count);
          specials[k] = sp;
          continue;
        }
        if (coefficients.repr === "safe" && src.coefficients.repr === "safe") {
          coefficients.values[k] = src.coefficients.values[slot.index] ?? 0;
        } else if (coefficients.repr === "int64" && src.coefficients.repr === "int64") {
          coefficients.values[k] = src.coefficients.values[slot.index] ?? 0n;
        } else if (coefficients.repr === "int128" && src.coefficients.repr === "int128") {
          const base = slot.index * 4;
          coefficients.limbs[k * 4] = src.coefficients.limbs[base] ?? 0;
          coefficients.limbs[k * 4 + 1] = src.coefficients.limbs[base + 1] ?? 0;
          coefficients.limbs[k * 4 + 2] = src.coefficients.limbs[base + 2] ?? 0;
          coefficients.limbs[k * 4 + 3] = src.coefficients.limbs[base + 3] ?? 0;
        } else if (coefficients.repr === "wide") {
          coefficients.values[k] = coefficientAt(src, slot.index);
        } else {
          // Fallback: preserve exact coefficient via wide representation if tier differed.
          const wide = new Array<bigint>(count).fill(0n);
          for (let j = 0; j < k; j++) {
            wide[j] =
              coefficients.repr === "safe"
                ? BigInt(coefficients.values[j] ?? 0)
                : coefficients.repr === "int64"
                  ? (coefficients.values[j] ?? 0n)
                  : int128At(coefficients.limbs, j);
          }
          wide[k] = coefficientAt(src, slot.index);
          coefficients = { repr: "wide", values: wide };
        }
      }
      return {
        form: "flat",
        type,
        length: count,
        validity: finalValidity(),
        data: {
          layout: "decimal",
          scale: uniformScale,
          scales,
          coefficients,
          specials,
        },
      };
    }
  }
}

/**
 * Exact stored-representation equality for one slot of two `FlatVector`s (never SQL equality):
 * distinguishes `+0.0` vs `-0.0`, `1.0` vs `1.00`, `'1 day'` vs `'24 hours'`, and distinct byte
 * sequences under any collation.
 */
export function sameStoredSlot(a: FlatVector, ai: number, b: FlatVector, bi: number): boolean {
  if (a === b && ai === bi) return true;
  const va = validAt(a.validity, ai);
  const vb = validAt(b.validity, bi);
  if (va !== vb) return false;
  if (!va) return true;
  const da = a.data;
  const db = b.data;
  if (da.layout !== db.layout) return false;
  switch (da.layout) {
    case "bool":
      return da.values[ai] === (db as typeof da).values[bi];
    case "i32":
      return da.values[ai] === (db as typeof da).values[bi];
    case "f32":
      return Object.is(da.values[ai], (db as typeof da).values[bi]);
    case "f64":
      return Object.is(da.values[ai], (db as typeof da).values[bi]);
    case "int64":
      return int64At(da.values, ai) === int64At((db as typeof da).values, bi);
    case "fixed16": {
      const ab = da.bytes;
      const bb = (db as typeof da).bytes;
      const ao = ai * 16;
      const bo = bi * 16;
      for (let i = 0; i < 16; i++) if (ab[ao + i] !== bb[bo + i]) return false;
      return true;
    }
    case "interval": {
      const other = db as typeof da;
      return (
        da.months[ai] === other.months[bi] &&
        da.days[ai] === other.days[bi] &&
        int64At(da.micros, ai) === int64At(other.micros, bi)
      );
    }
    case "varlen": {
      const other = db as typeof da;
      const a0 = da.offsets[ai] ?? 0;
      const a1 = da.offsets[ai + 1] ?? 0;
      const b0 = other.offsets[bi] ?? 0;
      const b1 = other.offsets[bi + 1] ?? 0;
      const len = a1 - a0;
      if (len !== b1 - b0) return false;
      for (let i = 0; i < len; i++) if (da.bytes[a0 + i] !== other.bytes[b0 + i]) return false;
      return true;
    }
    case "decimal": {
      const other = db as typeof da;
      const sa = da.specials?.[ai] ?? 0;
      const sb = other.specials?.[bi] ?? 0;
      if (sa !== sb) return false;
      if (sa !== 0) return true;
      return (
        scaleAt(da, ai) === scaleAt(other, bi) && coefficientAt(da, ai) === coefficientAt(other, bi)
      );
    }
  }
}

export interface CaptureSpec {
  readonly watchedColumnIds: readonly number[];
  /** Catalog column definitions in table-column order. */
  readonly tableColumns: ReadonlyArray<{ readonly id: number; readonly type: PhysicalType }>;
  /** Full-table-order old vectors (null on INSERT; sparse entries may be undefined if unread). */
  readonly old: ReadonlyArray<Vector | undefined> | null;
  /** Full-table-order new vectors (null on DELETE; sparse entries may be undefined if unread). */
  readonly next: ReadonlyArray<Vector | undefined> | null;
  readonly rows: Uint16Array | null;
  readonly from: number;
  readonly count: number;
  /**
   * For UPDATE: optional predicate naming columns that may have changed (assigned + generated).
   * Columns where this returns `false` share one copied `FlatVector` between `old` and `next`.
   * Pass `null` when triggers or other paths may have altered arbitrary columns.
   */
  readonly mayChange: ((columnId: number) => boolean) | null;
}

/**
 * Measures the byte cost of capturing `spec`, then reserves via `hold(bytes)` before allocating.
 * Returns `null` if the batch exceeds the remaining per-table byte budget or if `hold` declines.
 */
export function captureRowImageBatch(
  spec: CaptureSpec,
  maxBytes: number,
  hold: (bytes: number) => boolean,
): LiveRowImageBatch | null {
  const { watchedColumnIds, tableColumns, old, next, rows, from, count, mayChange } = spec;
  const hasOld = old !== null;
  const hasNew = next !== null;
  if (count <= 0 || (!hasOld && !hasNew)) return null;

  // Map watched catalog IDs to their positions in the table's column array.
  const positions: number[] = [];
  const types: PhysicalType[] = [];
  const columnIds: number[] = [];
  for (const id of watchedColumnIds) {
    const pos = tableColumns.findIndex((c) => c.id === id);
    if (pos === -1) continue;
    const def = tableColumns[pos];
    if (def === undefined) continue;
    positions.push(pos);
    types.push(def.type);
    columnIds.push(id);
  }

  let bytes = BATCH_OVERHEAD_BYTES + COLUMN_OVERHEAD_BYTES * columnIds.length;
  for (let i = 0; i < columnIds.length; i++) {
    const pos = positions[i] ?? -1;
    const id = columnIds[i] ?? -1;
    const oldVec = old?.[pos];
    const nextVec = next?.[pos];
    if (hasOld && oldVec === undefined) return null;
    if (hasNew && nextVec === undefined) return null;
    const shared =
      hasOld && hasNew && (oldVec === nextVec || (mayChange !== null && !mayChange(id)));
    if (hasOld && oldVec !== undefined) bytes += measureVectorSlice(oldVec, rows, from, count);
    if (hasNew && !shared && nextVec !== undefined)
      bytes += measureVectorSlice(nextVec, rows, from, count);
    if (bytes > maxBytes) return null;
  }

  if (bytes > maxBytes || !hold(bytes)) return null;

  const copiedOld: FlatVector[] | null = hasOld ? [] : null;
  const copiedNext: FlatVector[] | null = hasNew ? [] : null;
  const changedColumns: number[] | null = hasOld && hasNew ? [] : null;

  for (let i = 0; i < columnIds.length; i++) {
    const pos = positions[i] ?? -1;
    const id = columnIds[i] ?? -1;
    const type = types[i];
    if (type === undefined) continue;
    const oldVec = old?.[pos];
    const nextVec = next?.[pos];
    const shared =
      hasOld && hasNew && (oldVec === nextVec || (mayChange !== null && !mayChange(id)));
    if (shared && oldVec !== undefined) {
      const sliced = copyVectorSlice(type, oldVec, rows, from, count);
      copiedOld?.push(sliced);
      copiedNext?.push(sliced);
      continue;
    }
    const oldCopy =
      hasOld && oldVec !== undefined ? copyVectorSlice(type, oldVec, rows, from, count) : null;
    const nextCopy =
      hasNew && nextVec !== undefined ? copyVectorSlice(type, nextVec, rows, from, count) : null;
    if (oldCopy !== null) copiedOld?.push(oldCopy);
    if (nextCopy !== null) copiedNext?.push(nextCopy);
    if (changedColumns !== null && oldCopy !== null && nextCopy !== null) {
      let differs = false;
      for (let r = 0; r < count; r++) {
        if (!sameStoredSlot(oldCopy, r, nextCopy, r)) {
          differs = true;
          break;
        }
      }
      if (differs) changedColumns.push(id);
    }
  }

  return {
    count,
    bytes,
    hasOld,
    hasNew,
    columnIds,
    old: copiedOld,
    next: copiedNext,
    changedColumns,
  };
}

/**
 * Merges `from` (one newly committed event's table images) into `into` (a queued coalesced
 * dispatch's map), respecting `LIVE_IMAGE_ROW_LIMIT` and `LIVE_IMAGE_BYTE_LIMIT`.
 * Returns the byte count of images dropped by widening to `unknown` so the caller frees them.
 */
export function mergeTableRowImages(
  into: Map<number, TableRowImages>,
  from: ReadonlyMap<number, TableRowImages> | null,
  fromTables: readonly number[],
  fromTableCount: number,
): number {
  let freed = 0;
  for (let i = 0; i < fromTableCount; i++) {
    const tableId = fromTables[i];
    if (tableId === undefined) continue;
    const incoming = from?.get(tableId);
    const existing = into.get(tableId);
    if (incoming === undefined || incoming.kind === "unknown") {
      if (existing?.kind === "rows") freed += existing.bytes;
      into.set(tableId, { kind: "unknown" });
      continue;
    }
    if (existing === undefined) {
      into.set(tableId, incoming);
      continue;
    }
    if (existing.kind === "unknown") {
      freed += incoming.bytes;
      continue;
    }
    const rowCount = existing.rowCount + incoming.rowCount;
    const bytes = existing.bytes + incoming.bytes;
    if (rowCount > LIVE_IMAGE_ROW_LIMIT || bytes > LIVE_IMAGE_BYTE_LIMIT) {
      freed += existing.bytes + incoming.bytes;
      into.set(tableId, { kind: "unknown" });
    } else {
      into.set(tableId, {
        kind: "rows",
        batches: [...existing.batches, ...incoming.batches],
        rowCount,
        bytes,
      });
    }
  }
  // Free any incoming table entry not listed in `fromTables` (defensive against truncation).
  if (from !== null) {
    for (const [tableId, incoming] of from) {
      if (incoming.kind !== "rows") continue;
      let listed = false;
      for (let i = 0; i < fromTableCount; i++) {
        if (fromTables[i] === tableId) {
          listed = true;
          break;
        }
      }
      if (!listed) freed += incoming.bytes;
    }
  }
  return freed;
}

/** Frees every byte accounted in a table-image map and clears it. */
export function sumTableRowImageBytes(images: ReadonlyMap<number, TableRowImages> | null): number {
  if (images === null) return 0;
  let total = 0;
  for (const entry of images.values()) {
    if (entry.kind === "rows") total += entry.bytes;
  }
  return total;
}
