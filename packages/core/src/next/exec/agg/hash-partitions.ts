/** Unadmitted groups spill whole rows in input order. Recursive passes reuse the shared
 * spill codec and rehash canonical SQL keys; no aggregate transition state is combined.
 *
 * Rows wait in one buffer and are split among the partitions together, so a partition's page
 * holds a sixteenth of the buffer, not of one input batch. Without it each batch wrote a page to
 * every partition, and pages shrank sixteenfold at every level: 128 rows, then 8, then 1, each
 * page costing three scratch writes and two reads. The buffer uses only spare room of the
 * operator's pool and is optional: a row that does not fit is split among the partitions alone.
 */
import { noRoom } from "../errors.js";
import { xxHash32 } from "../../hash/xxhash32.js";
import {
  KeyBatch,
  encodeKeyBatch,
  encodeOneKey,
  equalityKeyRoom,
} from "../../keys/key-encoding.js";
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import { BATCH_ROWS, type Batch } from "../../vector/vector.js";
import { ColumnStore, columnStoreFixedBytes } from "../column-store.js";
import { levelHash } from "../join-keys.js";
import { SharedSpillFile } from "../spill-pages.js";
import type { Pool, SpillIo } from "../spill-pool.js";
import { HashTape, type TapeDirectory } from "./hash-tape.js";

/** Most partitions of one pass. */
export const FANOUT = 16;
/** A partition's page target; the buffer holds one for each partition. */
const PAGE_BYTES = 32768;
const BUFFER_BYTES = FANOUT * PAGE_BYTES;
/** Pool room the buffer never takes: one step's keys, staging page, encoder and directory. */
const STEP_ROOM_BYTES = 1 << 20;
/** Most rows waiting at once: their partition order is kept in 16-bit chunk positions. */
const BUFFER_ROWS = 8 * BATCH_ROWS;

/** Charges the buffer to the pool while the pool keeps a step's room free. */
class BufferCharge implements ByteCharge {
  #used = 0;
  constructor(readonly pool: Pool) {}
  allocate(bytes: number): boolean {
    if (
      this.#used + bytes > BUFFER_BYTES + PAGE_BYTES ||
      this.pool.lastingRoom - bytes < STEP_ROOM_BYTES ||
      !this.pool.allocate(bytes)
    )
      return false;
    this.#used += bytes;
    return true;
  }
  free(bytes: number): void {
    this.#used -= bytes;
    this.pool.free(bytes);
  }
}

/** Rows per buffer chunk: a power of two whose fixed-width data stays near one page. */
function bufferChunkRows(types: readonly PhysicalType[]): number {
  let rows = BATCH_ROWS;
  while (rows > 16 && columnStoreFixedBytes(types, rows, 1024) > PAGE_BYTES) rows /= 2;
  return rows;
}

export class HashPartitions {
  readonly runs: HashTape[];
  /** The file of partitions this pass opened; null when it continues another phase's. */
  #file: SharedSpillFile | null = null;
  readonly #keys: KeyBatch;
  readonly #rows: Uint16Array;
  readonly #buckets: Uint8Array;
  readonly #starts: Int32Array;
  readonly #cursor: Int32Array;
  readonly #staging: ColumnStore;
  readonly #chunkRows: number;
  readonly #chunks: number;
  /** The shift that leaves a key hash's partition bits. */
  readonly #shift: number;
  #buffer: ColumnStore | null = null;
  /** The buffered rows' partition order and counts, charged with the buffer. */
  #order: {
    readonly rows: Uint16Array;
    readonly starts: Int32Array;
    readonly bytes: number;
  } | null = null;
  constructor(
    readonly types: readonly PhysicalType[],
    readonly keyColumns: readonly number[],
    readonly charge: Pool,
    readonly io: SpillIo,
    readonly level: number,
    directory: TapeDirectory,
    runs?: readonly HashTape[],
    /** A power of two: fewer when the rows still to come fit fewer passes. */
    fanout = FANOUT,
  ) {
    if (runs) this.runs = [...runs];
    else {
      const file = (this.#file = new SharedSpillFile());
      this.runs = Array.from({ length: fanout }, () => new HashTape(directory, file));
    }
    const bits = Math.log2(this.runs.length);
    if (!Number.isInteger(bits) || this.runs.length > FANOUT)
      throw new Error("Invalid hash partition count");
    this.#shift = 32 - bits;
    const bytes = 3 * BATCH_ROWS + 8 * (FANOUT + 1);
    if (!charge.allocate(bytes)) throw noRoom("aggregate", bytes, "the partitions of a pass");
    this.#rows = new Uint16Array(BATCH_ROWS);
    this.#buckets = new Uint8Array(BATCH_ROWS);
    this.#starts = new Int32Array(FANOUT + 1);
    this.#cursor = new Int32Array(FANOUT + 1);
    this.#keys = new KeyBatch(charge, 32768);
    this.#staging = new ColumnStore(types, charge, {
      chunkRows: 256,
      targetBytes: PAGE_BYTES,
      varlenBytes: 1024,
    });
    this.#chunkRows = bufferChunkRows(types);
    this.#chunks = BUFFER_ROWS / this.#chunkRows;
  }
  /** All rows in this selection belong to groups absent from the resident pass. */
  async write(batch: Batch): Promise<void> {
    const total = batch.selection?.count ?? batch.length,
      rows = batch.selection?.rows ?? null,
      columns = batch.columns.slice(0, this.types.length);
    for (let at = 0; at < total;) {
      const buffer = this.#open();
      if (buffer !== null) {
        const room = Math.min(total - at, BUFFER_ROWS - buffer.rows);
        const added = buffer.append(columns, rows, at, room);
        at += added;
        if (added === room && buffer.rows < BUFFER_ROWS) continue;
        if (buffer.rows > 0) {
          await this.drain();
          continue;
        }
      }
      // A row the empty buffer cannot hold (or no room for a buffer): write it alone.
      this.#closeBuffer();
      const count = buffer === null ? total - at : 1;
      await this.#direct(batch, at, count);
      at += count;
    }
  }
  /** The buffer, or null when the pool has no spare room for one. */
  #open(): ColumnStore | null {
    if (this.#buffer !== null) return this.#buffer;
    const bytes = 2 * BUFFER_ROWS + 4 * (FANOUT + 1) * this.#chunks,
      least = bytes + 2 * columnStoreFixedBytes(this.types, this.#chunkRows, 1024);
    if (this.charge.lastingRoom - least < STEP_ROOM_BYTES || !this.charge.allocate(bytes))
      return null;
    this.#order = {
      rows: new Uint16Array(BUFFER_ROWS),
      starts: new Int32Array((FANOUT + 1) * this.#chunks),
      bytes,
    };
    return (this.#buffer = new ColumnStore(this.types, new BufferCharge(this.charge), {
      chunkRows: this.#chunkRows,
      varlenBytes: 1024,
    }));
  }
  #closeBuffer(): void {
    this.#buffer?.close();
    this.#buffer = null;
    if (this.#order !== null) this.charge.free(this.#order.bytes);
    this.#order = null;
  }
  /**
   * Orders `count` rows of the batch from `from` by partition into `out`, with each partition's
   * extent in `starts`. Stable: a group keeps its source order across chunks and pages.
   */
  async #group(
    batch: Batch,
    from: number,
    count: number,
    out: Uint16Array,
    starts: Int32Array,
  ): Promise<void> {
    const keys = this.keyColumns.map((column) => {
      const vector = batch.columns[column];
      if (!vector) throw new Error("Missing partition key");
      return { vector, direction: "asc" as const, nulls: "last" as const };
    });
    starts.fill(0);
    for (let done = 0; done < count;) {
      const result = encodeKeyBatch("equality", keys, batch, this.#keys, from + done);
      let encoded = Math.min(result.encoded, count - done);
      if (!result.done && encoded === 0) {
        // Not one key fits: a step for this row's, however many parts it has.
        const vectors = keys.map((key) => key.vector);
        const active = from + done;
        const row = batch.selection === null ? active : (batch.selection.rows[active] ?? 0);
        await this.io.need(equalityKeyRoom(vectors, row));
        if (!encodeOneKey(vectors, row, this.#keys))
          throw noRoom("aggregate", equalityKeyRoom(vectors, row), "a row's key");
        encoded = 1;
      }
      for (let k = 0; k < encoded; k++) {
        // A shift by 32 keeps every bit in JavaScript, so one partition is its own case.
        const p =
          this.#shift === 32
            ? 0
            : levelHash(xxHash32(this.#keys.key(k)), this.level) >>> this.#shift;
        this.#buckets[done + k] = p;
        starts[p + 1] = (starts[p + 1] ?? 0) + 1;
      }
      done += encoded;
      this.#keys.writer.reset();
    }
    for (let p = 0; p < FANOUT; p++) starts[p + 1] = (starts[p + 1] ?? 0) + (starts[p] ?? 0);
    this.#cursor.set(starts);
    for (let k = 0; k < count; k++) {
      const p = this.#buckets[k] ?? 0,
        at = this.#cursor[p] ?? 0;
      out[at] = batch.selection?.rows[from + k] ?? from + k;
      this.#cursor[p] = at + 1;
    }
  }
  /** Writes the buffered rows, each partition's together. Before the pass or its phase ends. */
  async drain(): Promise<void> {
    const buffer = this.#buffer,
      order = this.#order;
    if (buffer === null || order === null || buffer.rows === 0) return;
    const chunks: Array<{ batch: Batch; rows: Uint16Array; starts: Int32Array }> = [];
    for (let k = 0; k < buffer.chunkCount && k * this.#chunkRows < buffer.rows; k++) {
      const columns = this.types.map((_, c) => buffer.chunk(c, k)),
        length = Math.min(this.#chunkRows, buffer.rows - k * this.#chunkRows),
        batch: Batch = { length, columns, selection: null },
        rows = order.rows.subarray(k * this.#chunkRows, (k + 1) * this.#chunkRows),
        starts = order.starts.subarray(k * (FANOUT + 1), (k + 1) * (FANOUT + 1));
      await this.#group(batch, 0, length, rows, starts);
      chunks.push({ batch, rows, starts });
    }
    for (let p = 0; p < FANOUT; p++) {
      const run = this.runs[p],
        header = { run: this.level, partition: p };
      if (run === undefined) continue;
      for (const { batch, rows, starts } of chunks) {
        const from = starts[p] ?? 0,
          count = (starts[p + 1] ?? 0) - from;
        if (count > 0)
          await this.io.stage(this.#staging, run, header, batch.columns, rows, from, count);
      }
      await this.io.flush(this.#staging, run, header);
    }
    buffer.reset();
    this.io.pool.settle();
  }
  /** Writes rows straight to their partitions, a page for each. */
  async #direct(batch: Batch, from: number, count: number): Promise<void> {
    for (let done = 0; done < count;) {
      const part = Math.min(BATCH_ROWS, count - done);
      await this.#group(batch, from + done, part, this.#rows, this.#starts);
      for (let p = 0; p < FANOUT; p++) {
        const start = this.#starts[p] ?? 0,
          rows = (this.#starts[p + 1] ?? 0) - start,
          run = this.runs[p],
          header = { run: this.level, partition: p };
        if (rows === 0 || !run) continue;
        await this.io.stage(this.#staging, run, header, batch.columns, this.#rows, start, rows);
        await this.io.flush(this.#staging, run, header);
      }
      done += part;
      this.io.pool.settle();
    }
  }
  /**
   * The input ended: writes the rows still buffered and gives back the file's write buffer.
   * Returns the partitions that have rows.
   */
  async finish(): Promise<HashTape[]> {
    await this.drain();
    if (this.#file !== null) await this.io.files.seal(this.#file);
    // They share a file, so an empty one left open would keep the others' space.
    for (const run of this.runs) if (run.rows === 0) await run.release();
    return this.runs.filter((run) => run.rows > 0);
  }
  close(): void {
    this.#closeBuffer();
    this.#staging.close();
    this.#keys.close();
    this.charge.free(
      this.#rows.byteLength +
        this.#buckets.byteLength +
        this.#starts.byteLength +
        this.#cursor.byteLength,
    );
  }
}
