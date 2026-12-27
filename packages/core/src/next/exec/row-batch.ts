/**
 * Small finished rows kept together, for operators that finish one group at a time. A group handed
 * on alone costs a result frame of its own, and in a checkpoint (`JsonRecords`) a record per field
 * too: thousands of small groups would spend more on that than on their aggregates.
 */
import type { PhysicalType } from "../types.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import type { StreamedJsonField } from "./json-records.js";
import { isValidSlot, slotOf } from "./kernels/vectors.js";
import { nullParameter } from "./parameters.js";
import { ColumnStore, columnStoreFixedBytes } from "./column-store.js";
import type { Operator } from "./pipeline.js";
import type { Pool } from "./spill-pool.js";

/** The most a batch holds of its pool. */
export const ROW_BATCH_BYTES = 48 * 1024;
/** The longest row that waits for others, by its text, JSON and array bytes. */
export const BATCHED_ROW_BYTES = 2048;
/**
 * A batch's fixed buffers, and its varlen values: its page fits one record, and all but the widest
 * rows leave the page writer's first 16 KiB enough.
 */
const FIXED_BYTES = 5 * 1024;
const VARLEN_BYTES = 10 * 1024;
const MOST_ROWS = 256;
/** Fewer rows than this are not worth a page of their own. */
const LEAST_ROWS = 4;
const ARENA_BYTES = 64;

export class RowBatch {
  readonly store: ColumnStore;
  readonly #pool: Pool;
  /** The bytes of a row's streamed fields, one after the other. */
  readonly #text = new Uint8Array(BATCHED_ROW_BYTES);
  readonly #nulls: Array<FlatVector | undefined> = [];
  /** Text, JSON and array bytes of the rows held. */
  #bytes = 0;

  private constructor(types: readonly PhysicalType[], pool: Pool, rows: number) {
    this.#pool = pool;
    let held = 0;
    const most = ROW_BATCH_BYTES - BATCHED_ROW_BYTES;
    this.store = new ColumnStore(
      types,
      {
        allocate: (bytes) => {
          // Rows stay past the step that adds them, so they never use what a step borrowed.
          if (held + bytes > most || pool.lastingRoom < bytes || !pool.allocate(bytes))
            return false;
          held += bytes;
          return true;
        },
        free: (bytes) => {
          held -= bytes;
          pool.free(bytes);
        },
      },
      { chunkRows: rows, targetBytes: VARLEN_BYTES, varlenBytes: ARENA_BYTES },
    );
  }

  /** Null when the rows are too wide to share a page, or the pool has no room for a batch. */
  static create(types: readonly PhysicalType[], pool: Pool): RowBatch | null {
    let rows = MOST_ROWS;
    // Many text columns do not fit even with no rows.
    while (rows >= LEAST_ROWS && columnStoreFixedBytes(types, rows, ARENA_BYTES) > FIXED_BYTES)
      rows >>= 1;
    if (rows < LEAST_ROWS || types.length === 0) return null;
    if (pool.lastingRoom < BATCHED_ROW_BYTES || !pool.allocate(BATCHED_ROW_BYTES)) return null;
    return new RowBatch(types, pool, rows);
  }

  /**
   * Adds a row with `bytes` of varlen values: the first `keys` fields at `row`, the others at 0. It
   * returns false, with the row not added, when the batch has no room for it.
   */
  add(fields: ReadonlyArray<Vector | StreamedJsonField>, bytes: number, row: number, keys: number) {
    if (this.#bytes + bytes > VARLEN_BYTES) return false;
    let at = 0;
    const cells: Vector[] = [];
    for (const [column, field] of fields.entries()) {
      if (!("stream" in field)) {
        cells.push(field);
        continue;
      }
      if (field.length === null) {
        cells.push((this.#nulls[column] ??= nullParameter(field.type)));
        continue;
      }
      const start = at;
      for (const part of field.parts ?? []) {
        this.#text.set(part, at);
        at += part.length;
      }
      cells.push({
        form: "flat",
        type: field.type,
        length: 1,
        validity: null,
        data: { layout: "varlen", bytes: this.#text, offsets: Int32Array.of(start, at) },
      });
    }
    const added =
      keys === 0
        ? this.store.append(cells, null, 0, 1)
        : this.store.append(cells.slice(0, keys), null, row, 1, {
            vectors: cells.slice(keys),
            from: 0,
          });
    if (added === 0) return false;
    this.#bytes += bytes;
    return true;
  }

  /** The rows went out. */
  reset(): void {
    this.store.reset(this.#pool.owes);
    this.#bytes = 0;
  }

  close(): void {
    this.store.close();
    this.#pool.free(BATCHED_ROW_BYTES);
  }
}

/** The varlen bytes of a row, or null for one that must go alone: a long one, or a wide NUMERIC. */
function batchedBytes(columns: readonly Vector[], row: number): number | null {
  let bytes = 0;
  for (const column of columns) {
    if (!isValidSlot(column, row)) continue;
    const [{ data }, slot] = slotOf(column, row);
    if (data.layout === "varlen")
      bytes += (data.offsets[slot + 1] ?? 0) - (data.offsets[slot] ?? 0);
    else if (data.layout === "decimal" && data.coefficients.repr === "wide") return null;
  }
  return bytes > BATCHED_ROW_BYTES ? null : bytes;
}

/** Hands finished groups to `downstream` in batches, a large one alone; the order stays. */
export class RowOutput {
  readonly #batch: RowBatch | null;
  constructor(
    types: readonly PhysicalType[],
    pool: Pool,
    readonly downstream: Operator,
  ) {
    this.#batch = RowBatch.create(types, pool);
  }

  /** Row 0 of `columns`, which the caller may reuse once this settles. */
  async push(columns: readonly Vector[]): Promise<void> {
    const batch = this.#batch;
    if (batch !== null) {
      const bytes = batchedBytes(columns, 0);
      if (bytes !== null && batch.add(columns, bytes, 0, 0)) return;
      await this.flush();
      if (bytes !== null && batch.add(columns, bytes, 0, 0)) return;
    }
    await this.#send(columns, 1);
  }

  /** The rows still held go out: call it before the downstream finishes. */
  async flush(): Promise<void> {
    const batch = this.#batch;
    if (batch === null || batch.store.rows === 0) return;
    await this.#send(batch.store.vectors(), batch.store.rows);
    batch.reset();
  }

  async #send(columns: readonly Vector[], length: number): Promise<void> {
    if (this.downstream.push({ length, columns, selection: null }) === "blocked")
      await this.downstream.ready();
  }

  close(): void {
    this.#batch?.close();
  }
}
