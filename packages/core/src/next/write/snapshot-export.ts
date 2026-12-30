import { SnapshotScopeError } from "../snapshot-errors.js";
export { SnapshotScopeError };
/** Pinned logical export. No source writes, native addresses, whole-table or whole-value copy. */
import { KEY_FORWARDS_TABLE } from "../access/key-forwards.js";
import { hasForwards } from "./key-forwards.js";
import { SnapshotImpl } from "./view.js";
import { snapshotInput } from "./snapshot-iterator.js";
import { DURABLE_CODECS } from "../durable-format.js";
import type { ColumnDef } from "../access/catalog.js";
import { MAX_LSN, type Segment, type Snapshot } from "../access/snapshot.js";
import {
  SnapshotBudgetError,
  SnapshotFormatError,
  SnapshotKind,
  SnapshotStreamWriter,
  SNAPSHOT_PAYLOAD_BYTES,
  snapshotCrc32,
  snapshotNumbers,
  type SnapshotSink,
  type SnapshotWork,
} from "../format/snapshot.js";
import { ChunkReader } from "../page/reader.js";
import { PageCorruptionError } from "../page/format.js";
import { StructuredValueCorruptionError, validateStructuredParts } from "./structured-value.js";
import type { ByteBudget } from "../storage/extents.js";
import { layoutOf, type PhysicalType } from "../types.js";
import { pauseIfDue, sortInSlices } from "../task.js";
import { allocateData, type FlatVector, type Vector, type VectorData } from "../vector/vector.js";
import { sourceSlot, MEMORY_CHUNK_ROWS } from "./columns.js";
import {
  encodeSnapshotColumnHeader,
  SNAPSHOT_BLOCK_ROWS,
  snapshotFixedValue,
  snapshotValid,
  snapshotValueWidth,
} from "./snapshot-column.js";

function take(budget: ByteBudget, bytes: number): void {
  if (!budget.allocate(bytes)) throw new SnapshotBudgetError(bytes);
}
function pace(work: SnapshotWork): Promise<void> | undefined {
  return pauseIfDue(work);
}
/** Fixed128-byte scratch credit covers every strongest stored scalar layout and its wrappers. */
function scalar(type: PhysicalType): FlatVector {
  let data: VectorData;
  if (layoutOf(type) === "int64")
    data = { layout: "int64", values: { repr: "int64", values: new BigInt64Array(1) } };
  else if (type.kind === "interval")
    data = {
      layout: "interval",
      months: new Int32Array(1),
      days: new Int32Array(1),
      micros: { repr: "int64", values: new BigInt64Array(1) },
    };
  else if (type.kind === "decimal")
    data = {
      layout: "decimal",
      scale: type.scale === null ? null : Math.max(0, type.scale),
      scales: type.scale === null ? new Uint16Array(1) : null,
      specials: new Uint8Array(1),
      coefficients: { repr: "int128", limbs: new Uint32Array(4) },
    };
  else data = allocateData(type, 1);
  return { form: "flat", type, length: 1, validity: new Uint32Array(1), data };
}
class Source {
  #reader: ChunkReader | null = null;
  #vector: Vector | null = null;
  #base = 0;
  #page = -1;
  readonly #slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  private constructor(readonly scratch: FlatVector) {}
  static async open(
    snapshot: Snapshot,
    segment: Segment,
    def: ColumnDef,
    first: number,
    budget: ByteBudget,
    work: SnapshotWork,
  ): Promise<Source> {
    const source = new Source(scalar(def.type));
    try {
      let stored;
      if (segment.kind === "group") {
        await segment.root();
        stored = segment.chunk(def.id);
        if (stored === null)
          source.#vector = {
            form: "constant",
            type: def.type,
            length: segment.rowCount,
            value: def.missing ?? source.scratch,
          };
      } else {
        if (segment.portableChunk === undefined)
          throw new SnapshotScopeError(
            "This memory reader does not support portable large-value streaming",
          );
        const input = await segment.portableChunk(def.id, Math.floor(first / MEMORY_CHUNK_ROWS));
        source.#base = input.firstRow;
        if (input.kind === "resident") source.#vector = input.vector;
        else stored = input.chunk;
      }
      if (stored !== undefined && stored !== null)
        source.#reader = await ChunkReader.open(snapshot.pages, stored, {
          budget,
          once: true,
          task: work,
          ...(work.signal === undefined ? {} : { signal: work.signal }),
        });
      return source;
    } catch (error) {
      source.close();
      throw error;
    }
  }
  async #load(row: number): Promise<void> {
    const reader = this.#reader;
    if (reader === null) return;
    const [page] = reader.pagesInRange(row, row + 1);
    if (page !== this.#page) {
      reader.release();
      await reader.load([page]);
      this.#page = page;
    }
  }
  async fixed(position: number): Promise<{ flat: FlatVector; index: number }> {
    const row = position - this.#base,
      vector = this.#vector;
    if (vector !== null) {
      sourceSlot(vector, row, this.#slot);
      return { flat: this.#slot.flat, index: this.#slot.index };
    }
    const reader = this.#reader;
    if (reader === null) throw new SnapshotFormatError("No portable column source");
    await this.#load(row);
    reader.decodeRange(row, row + 1, this.scratch);
    return { flat: this.scratch, index: snapshotValid(this.scratch, 0) ? 0 : -1 };
  }
  async length(position: number): Promise<number | null> {
    const row = position - this.#base;
    if (this.#vector !== null) {
      sourceSlot(this.#vector, row, this.#slot);
      if (this.#slot.index < 0) return null;
      const data = this.#slot.flat.data;
      if (data.layout !== "varlen")
        throw new SnapshotFormatError("Portable varlen source has wrong layout");
      return (data.offsets[this.#slot.index + 1] ?? 0) - (data.offsets[this.#slot.index] ?? 0);
    }
    await this.#load(row);
    if (this.#reader === null) throw new SnapshotFormatError("No portable value source");
    return this.#reader.valueLength(row);
  }
  async *parts(position: number): AsyncGenerator<Uint8Array> {
    const row = position - this.#base;
    if (this.#vector !== null) {
      sourceSlot(this.#vector, row, this.#slot);
      const { flat, index } = this.#slot;
      if (index < 0 || flat.data.layout !== "varlen")
        throw new SnapshotFormatError("Portable dictionary definition is null/not bytes");
      yield flat.data.bytes.subarray(
        flat.data.offsets[index] ?? 0,
        flat.data.offsets[index + 1] ?? 0,
      );
    } else {
      await this.#load(row);
      if (this.#reader === null) throw new SnapshotFormatError("No portable value stream");
      yield* this.#reader.valueParts(row);
    }
  }
  close(): void {
    this.#reader?.close();
    this.#reader = null;
    this.#vector = null;
    this.#slot.flat = null;
  }
}

/** Ownership of snapshot transfers to this call, including errors/cancel before the first byte.
 * catalog yields the matching portable catalog1 bytes, borrowed until advance. exportSnapshot
 * captures catalog/sequence scope synchronously with its pin. Output backpressure is sink.write settlement.
 */
export async function exportPinnedSnapshot(
  snapshot: Snapshot,
  id: Uint8Array,
  catalog: AsyncIterable<Uint8Array>,
  sink: SnapshotSink,
  budget: ByteBudget,
  work: SnapshotWork = {},
): Promise<void> {
  // One payload window, row-position/length vectors, scalar+record scratch and bounded wrappers.
  const credit = SNAPSHOT_PAYLOAD_BYTES + 8192;
  // Statement views belong to their statement and cannot transfer pin ownership here.
  if (snapshot.bound > MAX_LSN)
    throw new SnapshotScopeError("Portable export requires an owned committed snapshot pin");
  let funded = false,
    writer: SnapshotStreamWriter | undefined;
  try {
    if (snapshot.released)
      throw new SnapshotScopeError("Portable export requires an owned committed snapshot pin");
    take(budget, credit);
    funded = true;
    const window = new Uint8Array(SNAPSHOT_PAYLOAD_BYTES),
      rows = new Uint16Array(SNAPSHOT_BLOCK_ROWS),
      lengths = new Uint32Array(SNAPSHOT_BLOCK_ROWS),
      record = new Uint8Array(64);
    writer = await SnapshotStreamWriter.open(
      { id, sourceLsn: snapshot.observedLsn },
      sink,
      budget,
      work,
    );
    await writer.frame(SnapshotKind.catalogBegin, 1, 0, record.subarray(0, 0));
    let catalogBytes = 0,
      catalogCrc = 0,
      part = 1;
    for await (const chunk of snapshotInput(catalog, work.signal)) {
      await pace(work);
      for (let from = 0; from < chunk.length; from += SNAPSHOT_PAYLOAD_BYTES) {
        const bytes = chunk.subarray(from, from + SNAPSHOT_PAYLOAD_BYTES);
        await writer.frame(SnapshotKind.catalogPart, 1, part++, bytes);
        catalogBytes += bytes.length;
        catalogCrc = snapshotCrc32(bytes, catalogCrc);
      }
    }
    snapshotNumbers([catalogBytes, 0], record.subarray(0, 16));
    new DataView(record.buffer).setUint32(8, catalogCrc, true);
    await writer.frame(SnapshotKind.catalogEnd, 1, part, record.subarray(0, 16));
    const output = writer;
    let object = 1;
    const tables =
      snapshot instanceof SnapshotImpl && hasForwards(snapshot)
        ? [...snapshot.catalog.tables, KEY_FORWARDS_TABLE]
        : snapshot.catalog.tables;
    for (const def of tables) {
      await pace(work);
      const columnCredit = def.columns.length * 16 + 256;
      take(budget, columnCredit);
      try {
        const columns = [...def.columns];
        await sortInSlices(columns, (a, b) => a.id - b.id, work);
        const table = await snapshot.table(def.id, { budget }),
          tableObject = ++object;
        snapshotNumbers([def.id, def.schemaVersion, columns.length], record.subarray(0, 24));
        await output.frame(SnapshotKind.tableBegin, tableObject, 0, record.subarray(0, 24));
        let emitted = 0;
        if (table.portableSegments === undefined)
          throw new SnapshotScopeError(
            "This table reader does not support bounded portable traversal",
          );
        for await (const segment of table.portableSegments(work)) {
          const deleted = await segment.deletions();
          for (let first = 0; first < segment.rowCount; first += SNAPSHOT_BLOCK_ROWS) {
            await pace(work);
            let count = 0;
            for (
              let row = first;
              row < Math.min(segment.rowCount, first + SNAPSHOT_BLOCK_ROWS);
              row++
            )
              if (deleted?.isDeleted(row) !== true) rows[count++] = row;
            if (count === 0) continue;
            for (const column of columns) {
              const source = await Source.open(snapshot, segment, column, first, budget, work);
              try {
                const width = snapshotValueWidth(column.type),
                  varlen = width === 0;
                let encodedBytes = 16;
                for (let i = 0; i < count; i++) {
                  const position = rows[i] ?? 0;
                  if (varlen) {
                    const length = await source.length(position);
                    if (
                      length !== null &&
                      (!Number.isInteger(length) || length < 0 || length > 64 * 1024 * 1024)
                    )
                      throw new SnapshotFormatError("Portable value exceeds stored value limit");
                    lengths[i] = length ?? 0xffffffff;
                    encodedBytes += length === null ? 1 : length + 10;
                  } else {
                    const slot = await source.fixed(position);
                    lengths[i] = slot.index < 0 ? 0 : 1;
                    encodedBytes += 1 + (slot.index < 0 ? 0 : width);
                  }
                }
                const columnObject = ++object;
                snapshotNumbers(
                  [def.id, column.id, def.schemaVersion, emitted, count, encodedBytes],
                  record.subarray(0, 48),
                );
                await output.frame(
                  SnapshotKind.columnBegin,
                  columnObject,
                  0,
                  record.subarray(0, 48),
                );
                let used = 0,
                  partIndex = 1;
                const flush = async () => {
                  if (used !== 0) {
                    await output.frame(
                      SnapshotKind.columnPart,
                      columnObject,
                      partIndex++,
                      window.subarray(0, used),
                    );
                    used = 0;
                  }
                };
                const append = (bytes: Uint8Array): Promise<void> | undefined => {
                  if (used + bytes.length < window.length) {
                    window.set(bytes, used);
                    used += bytes.length;
                    return undefined;
                  }
                  return (async () => {
                    for (let at = 0; at < bytes.length;) {
                      const take = Math.min(window.length - used, bytes.length - at);
                      window.set(bytes.subarray(at, at + take), used);
                      used += take;
                      at += take;
                      if (used === window.length) await flush();
                    }
                  })();
                };
                const appendAsync = async (bytes: Uint8Array): Promise<void> => {
                  const p = append(bytes);
                  if (p !== undefined) await p;
                };
                encodeSnapshotColumnHeader(column.type, count, record.subarray(0, 16));
                await appendAsync(record.subarray(0, 16));
                for (let i = 0; i < count; i++) {
                  if ((i & 63) === 0) {
                    const paused = pace(work);
                    if (paused !== undefined) await paused;
                  }
                  const position = rows[i] ?? 0,
                    length = lengths[i] ?? 0;
                  if (!varlen) {
                    if (length === 0) {
                      record[0] = 0;
                      await appendAsync(record.subarray(0, 1));
                    } else {
                      const slot = await source.fixed(position);
                      const size = snapshotFixedValue(slot.flat, slot.index, record);
                      await appendAsync(record.subarray(0, size));
                    }
                  } else if (length === 0xffffffff) {
                    record[0] = 0;
                    await appendAsync(record.subarray(0, 1));
                  } else {
                    record[0] = DURABLE_CODECS.snapshotValue.define;
                    new DataView(record.buffer).setUint32(1, length, true);
                    await appendAsync(record.subarray(0, 5));
                    if (column.type.kind === "bytes") {
                      let copied = 0;
                      for await (const bytes of source.parts(position)) {
                        const paused = pace(work);
                        if (paused !== undefined) await paused;
                        copied += bytes.length;
                        await appendAsync(bytes);
                      }
                      if (copied !== length)
                        throw new PageCorruptionError("Pinned value changed its byte length");
                    } else {
                      // Native page checks validate the byte layout, not structured varlen bodies.
                      // Validate while forwarding each borrowed part; an invalid value must never
                      // produce a complete portable snapshot, even with valid native checksums.
                      try {
                        await validateStructuredParts(
                          column.type,
                          () => source.parts(position),
                          length,
                          {
                            take: (bytes) => take(budget, bytes),
                            free: (bytes) => budget.free(bytes),
                            pace: async () => {
                              const paused = pace(work);
                              if (paused !== undefined) await paused;
                            },
                          },
                          appendAsync,
                        );
                      } catch (error) {
                        if (error instanceof StructuredValueCorruptionError)
                          throw new PageCorruptionError(error.message);
                        throw error;
                      }
                    }
                    record.fill(0, 0, 5);
                    record[0] = DURABLE_CODECS.snapshotValue.reference;
                    await appendAsync(record.subarray(0, 5));
                  }
                }
                await flush();
                snapshotNumbers([encodedBytes, count], record.subarray(0, 16));
                await output.frame(
                  SnapshotKind.columnEnd,
                  columnObject,
                  partIndex,
                  record.subarray(0, 16),
                );
              } finally {
                source.close();
              }
            }
            emitted += count;
          }
        }
        if (emitted !== table.liveRowCount)
          throw new SnapshotFormatError("Pinned table row count mismatch");
        snapshotNumbers([emitted], record.subarray(0, 8));
        await output.frame(SnapshotKind.tableEnd, tableObject, 1, record.subarray(0, 8));
      } finally {
        budget.free(columnCredit);
      }
    }
    await writer.finish();
  } finally {
    writer?.close();
    if (funded) budget.free(credit);
    snapshot.release();
  }
}
