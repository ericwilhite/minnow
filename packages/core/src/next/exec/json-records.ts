/** Native row checkpoints with bounded (64 KiB) payload fragments.
 * Large values are never materialized by the spill codec; the next complete admission
 * separately funds the one restored row. No input vectors/grants survive seal().
 * Small rows can go together (`batched`): a page of them is one record, and comes back whole. */
import type { PhysicalType } from "../types.js";
import { samePhysicalType, layoutOf } from "../types.js";
import type { Vector, FlatVector } from "../vector/vector.js";
import { isValidSlot, slotOf } from "./kernels/vectors.js";
import { bigintBytes } from "../memory/governor.js";
import { SpillCorruptionError } from "../spill/contract.js";
import { ColumnStore } from "./column-store.js";
import { RecordCheckpoint } from "./record-checkpoint.js";
import { decodePage } from "./spill-pages.js";
import type { ResultAllocator, ResultBuffers } from "./result-buffer.js";
import { resultRowOverheadBytes } from "./result-sink.js";
import type { Transfer } from "./pipeline.js";
import type { SpillIo } from "./spill-pool.js";
import type { SpillService } from "../spill/contract.js";
import { nullParameter } from "./parameters.js";
import { BATCHED_ROW_BYTES, RowBatch } from "./row-batch.js";
const I32: PhysicalType = { kind: "int32", bits: 32 };
const BYTES: PhysicalType = { kind: "bytes" };
const FRAGMENT = 65536;
const EMPTY = new Uint8Array(0);
const WRITER_BYTES = 2048;
/** The column of a record that holds a page of whole rows: `offset` says how many. */
const BATCH = -3;
const align = (n: number) => Math.ceil(n / 8) * 8;
interface Writer {
  readonly io: SpillIo;
  readonly headers: Int32Array;
  readonly vectors: readonly FlatVector[];
  readonly data: { layout: "varlen"; bytes: Uint8Array; offsets: Int32Array };
}
export interface StreamedJsonField {
  readonly stream: true;
  readonly type: PhysicalType;
  readonly length: number | null;
  /** The whole value, while it is in memory. */
  readonly parts?: readonly Uint8Array[];
  readonly read: (visit: (bytes: Uint8Array) => Promise<void>) => Promise<void>;
}
export class JsonRecords {
  readonly #records: RecordCheckpoint;
  #writer: Writer | null;
  #payload = 0;
  #rows = 0;
  #extra = 0;
  #deliveryPayload = 0;
  readonly #columnBytes: number[];
  readonly #writerBytes: number;
  #closing: Promise<void> | null = null;
  /** Small rows not written yet: they come before the next record. */
  #batch: RowBatch | null = null;
  #batches = false;
  constructor(
    parent: SpillIo,
    service: SpillService,
    readonly types: readonly PhysicalType[],
    readonly deliveryCopies?: readonly number[],
    /** Keep small rows together; `read` then visits several at once. */
    batched = false,
  ) {
    this.#writerBytes = WRITER_BYTES + 8 * types.length;
    if (!parent.pool.allocate(this.#writerBytes))
      throw new Error("JSON record metadata not admitted");
    try {
      this.#columnBytes = Array.from(types, () => 0);
      const headers = new Int32Array(3),
        data = { layout: "varlen" as const, bytes: EMPTY, offsets: new Int32Array(2) };
      const vectors: FlatVector[] = Array.from({ length: 3 }, (_, i) => ({
        form: "flat",
        type: I32,
        length: 1,
        validity: null,
        data: { layout: "i32", values: headers.subarray(i, i + 1) },
      }));
      vectors.push({ form: "flat", type: BYTES, length: 1, validity: null, data });
      this.#records = new RecordCheckpoint(parent, service, [I32, I32, I32, BYTES]);
      this.#writer = { io: parent, headers, vectors, data };
      if (batched) this.#batch = RowBatch.create(types, parent.pool);
    } catch (error) {
      parent.pool.free(this.#writerBytes);
      throw error;
    }
  }
  get rowCount(): number {
    return this.#rows;
  }
  get retainedBytes(): number {
    return this.#payload + this.#extra + 2048 + 2048 * this.types.length;
  }
  /** Coupled row peak: one restored owned row plus independent copies of its aliases.
   * Measure each actual row, never sum unrelated per-column high-water marks. */
  get deliveryBytes(): number {
    return (
      Math.max(this.retainedBytes, this.#deliveryPayload + 2048 + 2048 * this.types.length) +
      // A row of a batch is copied into a frame of its own when memory is short.
      (this.#batches ? resultRowOverheadBytes(this.types.length) + 64 * this.types.length : 0)
    );
  }
  /** Per-field high-water marks survive detach without retaining a row or grant. */
  columnBytes(column: number): number {
    return this.#columnBytes[column] ?? 0;
  }
  #bound(column: number, bytes: number): void {
    this.#columnBytes[column] = Math.max(this.#columnBytes[column] ?? 0, bytes);
  }
  get files() {
    return this.#records.files;
  }
  async #record(
    column: number,
    offset: number,
    length: number,
    bytes: Uint8Array = EMPTY,
  ): Promise<void> {
    const writer = this.#writer;
    if (!writer) throw new Error("JSON records detached");
    writer.headers[0] = column;
    writer.headers[1] = offset;
    writer.headers[2] = length;
    writer.data.bytes = bytes;
    writer.data.offsets[1] = bytes.length;
    try {
      await this.#records.write(writer.vectors, 0);
    } finally {
      writer.data.bytes = EMPTY;
      writer.data.offsets[1] = 0;
    }
  }
  async write(columns: readonly Vector[], row: number): Promise<void> {
    if (columns.length !== this.types.length) throw new Error("JSON row schema mismatch");
    const writer = this.#writer;
    if (!writer) throw new Error("JSON records detached");
    let payload = 0,
      extra = 0,
      varlen = 0,
      copies = 0;
    for (const [column, value] of columns.entries()) {
      const before = payload;
      if (isValidSlot(value, row)) {
        const [flat, slot] = slotOf(value, row),
          d = flat.data;
        payload = align(payload);
        if (d.layout === "varlen") {
          const length = (d.offsets[slot + 1] ?? 0) - (d.offsets[slot] ?? 0);
          payload += length;
          varlen += length;
          this.#bound(column, length);
        } else {
          const wide =
            d.layout === "decimal" && d.coefficients.repr === "wide"
              ? bigintBytes(d.coefficients.values[slot] ?? 0n)
              : 0;
          payload += 512 + wide;
          this.#bound(column, 512 + wide);
          extra += wide ? wide + 8 : 0;
        }
      }
      copies +=
        Math.max(0, (this.deliveryCopies?.[column] ?? 1) - 1) *
        (Math.max(64, payload - before) + 288);
    }
    this.#deliveryPayload = Math.max(this.#deliveryPayload, payload + extra + copies);
    if (payload > 0x7fffffff || extra > 0x7fffffff)
      throw new Error("JSON checkpoint row exceeds its native offset range");
    this.#payload = Math.max(this.#payload, payload);
    this.#extra = Math.max(this.#extra, extra);
    if (this.#batch !== null) {
      if (extra === 0 && (await this.#together(columns, varlen, row, columns.length))) return;
      await this.#flushBatch();
    }
    await this.#record(-1, payload, extra);
    for (let c = 0; c < columns.length; c++) await this.#field(c, columns[c], row);
    await this.#record(-2, 0, 0);
    this.#rows++;
  }
  /** Adds a small row to the batch; false when it must go alone. */
  async #together(
    fields: ReadonlyArray<Vector | StreamedJsonField>,
    varlen: number,
    row: number,
    keys: number,
  ): Promise<boolean> {
    const batch = this.#batch;
    if (batch === null || varlen > BATCHED_ROW_BYTES) return false;
    if (!batch.add(fields, varlen, row, keys)) {
      if (batch.store.rows === 0) return false;
      await this.#flushBatch();
      if (!batch.add(fields, varlen, row, keys)) return false;
    }
    this.#rows++;
    return true;
  }
  async #flushBatch(): Promise<void> {
    const batch = this.#batch,
      writer = this.#writer;
    if (batch === null || batch.store.rows === 0) return;
    if (!writer) throw new Error("JSON records detached");
    const { pages, context } = writer.io,
      rows = batch.store.rows,
      columns = batch.store.vectors(),
      header = { queryId: context.queryId, run: 0, partition: 0, sequence: 0 };
    let page = pages.encode(header, columns, rows);
    if (page === null) {
      await writer.io.need(pages.growthFor(columns, rows));
      page = pages.encode(header, columns, rows);
    }
    if (page === null || page.length > FRAGMENT)
      throw new Error("JSON row batch exceeds fragment proof");
    await this.#record(BATCH, rows, page.length, page);
    pages.shrinkIf(writer.io.pool.owes);
    this.#batches = true;
    batch.reset();
    writer.io.pool.settle();
  }
  /**
   * Same native row format, without assembling a complete growing JSON value in memory. The first
   * `keys` fields are read at `row`; the others hold one value each.
   */
  async writeStreamed(
    fields: ReadonlyArray<Vector | StreamedJsonField>,
    row = 0,
    keys = fields.length,
  ): Promise<void> {
    if (fields.length !== this.types.length) throw new Error("JSON streamed schema mismatch");
    let payload = 0,
      extra = 0,
      varlen = 0,
      copies = 0,
      resident = true;
    for (const [column, field] of fields.entries()) {
      const before = payload,
        at = column < keys ? row : 0;
      if ("stream" in field) {
        if (field.length !== null) {
          payload = align(payload) + field.length;
          varlen += field.length;
          resident &&= field.parts !== undefined;
          this.#bound(column, field.length);
        }
      } else if (isValidSlot(field, at)) {
        payload = align(payload);
        const [flat, slot] = slotOf(field, at),
          data = flat.data;
        if (data.layout === "varlen") {
          const length = (data.offsets[slot + 1] ?? 0) - (data.offsets[slot] ?? 0);
          payload += length;
          varlen += length;
          this.#bound(column, length);
        } else {
          const wide =
            data.layout === "decimal" && data.coefficients.repr === "wide"
              ? bigintBytes(data.coefficients.values[slot] ?? 0n)
              : 0;
          payload += 512 + wide;
          this.#bound(column, 512 + wide);
          extra += wide ? wide + 8 : 0;
        }
      }
      copies +=
        Math.max(0, (this.deliveryCopies?.[column] ?? 1) - 1) *
        (Math.max(64, payload - before) + 288);
    }
    this.#deliveryPayload = Math.max(this.#deliveryPayload, payload + extra + copies);
    if (payload > 0x7fffffff || extra > 0x7fffffff)
      throw new Error("JSON streamed row exceeds native offsets");
    this.#payload = Math.max(this.#payload, payload);
    this.#extra = Math.max(this.#extra, extra);
    if (this.#batch !== null) {
      if (resident && extra === 0 && (await this.#together(fields, varlen, row, keys))) return;
      await this.#flushBatch();
    }
    await this.#record(-1, payload, extra);
    for (let c = 0; c < fields.length; c++) {
      const field = fields[c];
      if (!field) throw new Error("Missing JSON streamed field");
      if (!("stream" in field)) {
        await this.#field(c, field, c < keys ? row : 0);
        continue;
      }
      if (field.length === null) {
        await this.#record(c, -1, 0);
        continue;
      }
      const length = field.length;
      let offset = 0;
      await field.read(async (bytes) => {
        for (let at = 0; at < bytes.length; at += FRAGMENT) {
          const part = bytes.subarray(at, at + FRAGMENT);
          if (offset + part.length > length)
            throw new SpillCorruptionError("JSON streamed field overflow");
          await this.#record(c, offset, length, part);
          offset += part.length;
        }
      });
      if (offset !== length) throw new SpillCorruptionError("JSON streamed field truncated");
      if (length === 0) await this.#record(c, 0, 0);
    }
    await this.#record(-2, 0, 0);
    this.#rows++;
  }
  async #field(c: number, value: Vector | undefined, row: number): Promise<void> {
    const writer = this.#writer;
    if (!writer) throw new Error("JSON records detached");
    if (!value) throw new Error("Missing JSON field");
    if (!isValidSlot(value, row)) {
      await this.#record(c, -1, 0);
      return;
    }
    const [flat, slot] = slotOf(value, row),
      d = flat.data;
    if (d.layout === "varlen") {
      const start = d.offsets[slot] ?? 0,
        length = (d.offsets[slot + 1] ?? start) - start;
      for (let at = 0; at < Math.max(1, length); at += FRAGMENT)
        await this.#record(
          c,
          at,
          length,
          d.bytes.subarray(start + at, start + Math.min(length, at + FRAGMENT)),
        );
    } else {
      const store = new ColumnStore([value.type], writer.io.pool, {
        chunkRows: 1,
        targetBytes: FRAGMENT,
        varlenBytes: 0,
      });
      try {
        if (store.append([value], null, row, 1) !== 1)
          throw new Error("JSON fixed cell not admitted");
        const encoded = writer.io.pages.encode(
          { queryId: writer.io.context.queryId, run: 0, partition: 0, sequence: 0 },
          store.vectors(),
          1,
        );
        if (!encoded || encoded.length > FRAGMENT)
          throw new Error("JSON fixed cell exceeds fragment proof");
        await this.#record(c, -2, encoded.length, encoded);
      } finally {
        store.close();
      }
    }
  }
  #detach(): void {
    const writer = this.#writer;
    this.#writer = null;
    this.#batch?.close();
    this.#batch = null;
    if (writer) writer.io.pool.free(this.#writerBytes);
  }
  async seal(): Promise<void> {
    await this.#flushBatch();
    await this.#records.seal();
    this.#detach();
  }
  async copyTo(target: JsonRecords, io: SpillIo): Promise<void> {
    if (
      this.types.length !== target.types.length ||
      this.types.some((type, i) => !target.types[i] || !samePhysicalType(type, target.types[i]))
    )
      throw new SpillCorruptionError("JSON checkpoint schema changed");
    await target.#flushBatch();
    await this.#records.read(io, async (columns, rows) => {
      for (let row = 0; row < rows; row++) await target.#records.write(columns, row);
    });
    target.#rows += this.#rows;
    target.#batches ||= this.#batches;
    target.#payload = Math.max(target.#payload, this.#payload);
    target.#extra = Math.max(target.#extra, this.#extra);
    target.#deliveryPayload = Math.max(target.#deliveryPayload, this.#deliveryPayload);
    for (const [column, bytes] of this.#columnBytes.entries()) target.#bound(column, bytes);
  }
  async read(
    io: SpillIo,
    prepaid: number,
    visit: (columns: readonly FlatVector[], rows: number, transfer?: Transfer) => Promise<void>,
    allocateResult?: ResultAllocator,
  ): Promise<void> {
    if (prepaid < this.retainedBytes) throw new Error("JSON restored row was not admitted");
    const buffer = allocateResult ? EMPTY : new Uint8Array(this.#payload),
      columns: FlatVector[] = [];
    let active = false,
      cursor = 0,
      nextColumn = 0,
      current = -1,
      at = 0,
      total = 0,
      start = 0,
      wide = 0,
      wideLimit = 0,
      payloadLimit = 0;
    let owned: ResultBuffers | null = null,
      currentBytes: Uint8Array = EMPTY;
    const closeOwned = () => {
      owned?.close();
      owned = null;
    };
    const charge = {
      allocate: (n: number) => {
        if (wide + n > wideLimit) return false;
        wide += n;
        return true;
      },
      free: (n: number) => {
        if (n > wide) throw new SpillCorruptionError("JSON wide refund");
        wide -= n;
      },
    };
    function bad(): never {
      throw new SpillCorruptionError("Invalid JSON checkpoint record");
    }
    try {
      await this.#records.read(io, async (records, rows) => {
        for (let row = 0; row < rows; row++) {
          io.checkAborted();
          const c = records[0],
            o = records[1],
            n = records[2],
            v = records[3];
          if (
            !c ||
            !o ||
            !n ||
            !v ||
            c.data.layout !== "i32" ||
            o.data.layout !== "i32" ||
            n.data.layout !== "i32" ||
            v.data.layout !== "varlen" ||
            [c, o, n, v].some((x) => !isValidSlot(x, row))
          )
            bad();
          const col = c.data.values[row] ?? 0,
            offset = o.data.values[row] ?? 0,
            length = n.data.values[row] ?? 0;
          const bytes = v.data.bytes.subarray(
            v.data.offsets[row] ?? 0,
            v.data.offsets[row + 1] ?? 0,
          );
          if (col === BATCH) {
            if (active || offset < 1 || length !== bytes.length) bad();
            let page = decodePage(bytes, this.types, io.pool);
            if ("needed" in page) {
              await io.need(page.needed);
              page = decodePage(bytes, this.types, io.pool);
            }
            if ("needed" in page) throw new RangeError("JSON row batch could not be decoded");
            try {
              if (page.rows !== offset) bad();
              await visit(page.columns, page.rows);
            } finally {
              io.pool.free(page.charged);
            }
            continue;
          }
          if (col === -1) {
            if (
              active ||
              length < 0 ||
              length > this.#extra ||
              offset < 0 ||
              offset > this.#payload ||
              bytes.length
            )
              bad();
            owned = allocateResult ? await allocateResult(this.retainedBytes) : null;
            active = true;
            cursor = 0;
            nextColumn = 0;
            current = -1;
            wide = 0;
            wideLimit = length;
            payloadLimit = offset;
            columns.length = 0;
            continue;
          }
          if (!active) bad();
          if (col === -2) {
            if (
              nextColumn !== this.types.length ||
              current !== -1 ||
              bytes.length ||
              offset ||
              length
            )
              bad();
            try {
              await visit(columns, 1, owned?.transfer);
            } finally {
              closeOwned();
            }
            columns.length = 0;
            active = false;
            continue;
          }
          if (col < 0 || col >= this.types.length || length < 0 || bytes.length > FRAGMENT) bad();
          const type = this.types[col];
          if (!type) bad();
          if (offset === -1) {
            if (col !== nextColumn || current !== -1 || length || bytes.length) bad();
            columns.push(nullParameter(type));
            nextColumn++;
            continue;
          }
          if (offset === -2) {
            if (layoutOf(type) === "varlen") bad();
            if (col !== nextColumn || current !== -1 || length !== bytes.length) bad();
            cursor = align(cursor);
            if (cursor + length > payloadLimit) bad();
            const cell = owned ? owned.bytes(length) : buffer.subarray(cursor, cursor + length);
            cell.set(bytes);
            const decoded = decodePage(cell, [type], charge);
            if ("needed" in decoded || decoded.rows !== 1 || !decoded.columns[0]) bad();
            columns.push(decoded.columns[0]);
            cursor += length;
            nextColumn++;
            continue;
          }
          if (layoutOf(type) !== "varlen" || length > this.columnBytes(col)) bad();
          if (current === -1) {
            if (col !== nextColumn || offset !== 0) bad();
            start = align(cursor);
            if (start + length > payloadLimit) bad();
            current = col;
            at = 0;
            total = length;
            cursor = start + length;
            currentBytes = owned ? owned.bytes(length) : buffer.subarray(start, cursor);
            const offsets = owned ? new Int32Array(owned.bytes(8).buffer) : new Int32Array(2);
            offsets[1] = length;
            columns.push({
              form: "flat",
              type,
              length: 1,
              validity: null,
              data: { layout: "varlen", bytes: currentBytes, offsets },
            });
          }
          if (col !== current || offset !== at || length !== total || at + bytes.length > total)
            bad();
          currentBytes.set(bytes, at);
          at += bytes.length;
          if (at === total) {
            current = -1;
            nextColumn++;
          }
        }
      });
      // eslint-disable-next-line @typescript-eslint/no-unnecessary-condition -- the awaited record visitor mutates this state
      if (active) bad();
    } finally {
      closeOwned();
    }
  }
  close(): Promise<void> {
    return (this.#closing ??= this.#records.close().finally(() => this.#detach()));
  }
}
