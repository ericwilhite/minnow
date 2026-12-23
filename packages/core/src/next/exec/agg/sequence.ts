import type { JsonGroupKeys } from "./json-group-keys.js";
/** PostgreSQL string_agg / array_agg, serialized into bounded charged fragments.
 * Growing output is never a resident accumulator: the common aggregate phase
 * measures its final row and transfers it through result-owned delivery. */
import type { AggregateCall } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import { arrayElementTag, MAX_ARRAY_DIMENSIONS } from "../../vector/array-value.js";
import { BATCH_ROWS, type Batch, type Vector } from "../../vector/vector.js";
import {
  ArrayElementBytes,
  arrayElementScratch,
  arrayFunctionBounds,
  arrayHeader,
  nativeArray,
  valueBytes,
  writeArrayElement,
  writeVarlen,
} from "../array-data.js";
import { ColumnStore } from "../column-store.js";
import { ExecutionError } from "../errors.js";
import type { Grant } from "../../memory/governor.js";
import type { StreamedJsonField } from "../json-records.js";
import type { Operator } from "../pipeline.js";
import type { SortColumn } from "../sort-keys.js";
import { SortOperator, sortMinimumBytes } from "../sort.js";
import { isValidSlot } from "../kernels/vectors.js";
import { JsonStream } from "./json-stream.js";
import {
  jsonArgument,
  jsonFilter,
  streamedField,
  takeRows,
  type JsonAggregateHost,
  type JsonTransition,
} from "./json-values.js";
export const isSequenceAggregate = (call: AggregateCall) =>
  call.fn === "string_agg" || call.fn === "array_agg";
export const sequenceSortTypes = (call: AggregateCall): readonly PhysicalType[] => [
  ...call.args.map((a) => a.type),
  ...call.orderBy.map((k) => k.expr.type),
  { kind: "int64" },
];
export class SequenceTransition implements JsonTransition {
  readonly #rows: Uint16Array;
  readonly #previous: ColumnStore;
  readonly #grant: Grant | null;
  readonly #types: readonly PhysicalType[];
  readonly #keys: readonly SortColumn[];
  readonly #distinct: readonly SortColumn[];
  readonly #equal: JsonGroupKeys | null;
  readonly #element: PhysicalType | null;
  readonly #out: JsonStream;
  readonly #bitmap: JsonStream;
  #sort: SortOperator | null = null;
  #pending: Promise<void> | null = null;
  #result: StreamedJsonField | Promise<StreamedJsonField> | null = null;
  #args: readonly Vector[] = [];
  #seen = 0;
  #count = 0;
  #nulls = false;
  #bit = 0;
  #bitCount = 0;
  #shape: readonly number[] = [];
  #lower: readonly number[] = [];
  #closed = false;
  constructor(
    readonly call: AggregateCall,
    readonly host: JsonAggregateHost,
    slot: number,
  ) {
    if (!host.pool.allocate(2 * BATCH_ROWS + 8192))
      throw new Error("Sequence metadata not admitted");
    this.#rows = new Uint16Array(BATCH_ROWS);
    this.#types = sequenceSortTypes(call);
    const n = call.args.length;
    this.#distinct = call.args.map((_, column) => ({
      column,
      direction: "asc",
      nulls: "last",
      collation: null,
    }));
    this.#equal = call.distinct
      ? host.groupKeys(
          call.args.map((a) => a.type),
          this.#distinct,
        )
      : null;
    const ordered = call.orderBy.map((k, i): SortColumn => ({
      column: call.distinct
        ? call.args.findIndex(
            (a) => a.op === "column" && k.expr.op === "column" && a.index === k.expr.index,
          )
        : n + i,
      direction: k.direction,
      nulls: k.nulls,
      collation: k.collation,
    }));
    if (ordered.some((k) => k.column < 0))
      throw new ExecutionError(
        "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
        "MINNOW_AGG_ORDER",
        "42P10",
      );
    this.#keys = [
      ...ordered,
      ...(call.distinct
        ? this.#distinct.filter((k) => !ordered.some((o) => o.column === k.column))
        : []),
      { column: this.#types.length - 1, direction: "asc", nulls: "last", collation: null },
    ];
    this.#previous = new ColumnStore(
      call.args.map((a) => a.type),
      host.pool,
      { chunkRows: 1, targetBytes: Infinity },
    );
    this.#grant =
      call.distinct || call.orderBy.length
        ? host.forkSort(sortMinimumBytes(this.#types), slot)
        : null;
    this.#element = call.type.kind === "array" ? call.type.element : null;
    if (this.#element) arrayElementTag(this.#element);
    this.#out = this.#stream();
    this.#bitmap = this.#stream(false);
    this.#makeSort();
  }
  #stream(check = true): JsonStream {
    return new JsonStream(
      this.host.io,
      this.host.shared.spill,
      this.host.slice,
      () => this.host.check(),
      check ? (n) => this.host.checkValueLength(n, 1) : undefined,
    );
  }
  #makeSort(): void {
    if (!this.#grant) return;
    const sink: Operator = {
      push: (batch) => {
        this.#pending = this.#consume(batch);
        return "blocked";
      },
      ready: () => this.#pending ?? Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    this.#sort = new SortOperator(
      { types: this.#types, keys: this.#keys, limit: null, offset: 0, withTies: false },
      this.host.sortContext(this.#grant),
      sink,
    );
  }
  add(
    batch: Batch,
    ids: Uint16Array,
    from: number,
    count: number,
    ordinal: Vector,
  ): Promise<void> | undefined {
    const args = this.call.args.map((_, i) => {
      const v = batch.columns[jsonArgument(this.call, i)];
      if (!v) throw new Error("Missing sequence argument");
      return v;
    });
    const first = args[0];
    if (!first) throw new Error("Missing sequence value");
    let n = 0;
    for (let k = from; k < from + count; k++) {
      const row = ids[k] ?? 0;
      if (
        !jsonFilter(this.call, batch, row) ||
        (this.call.fn === "string_agg" && !isValidSlot(first, row))
      )
        continue;
      this.#rows[n++] = row;
    }
    if (!n) return undefined;
    if (!this.#sort) return this.#appendRows(args, n);
    const columns = [
      ...args,
      ...this.call.orderBy.map((k) => {
        if (k.expr.op !== "column") throw new Error("Unprojected sequence order");
        const v = batch.columns[k.expr.index];
        if (!v) throw new Error("Missing sequence order");
        return v;
      }),
      ordinal,
    ];
    return this.#sort.push({
      length: batch.length,
      columns,
      selection: { rows: this.#rows, count: n },
    }) === "blocked"
      ? this.#sort.ready()
      : undefined;
  }
  /** Sorted rows: repeats are neighbours, so DISTINCT compares each with the one before. */
  async #consume(batch: Batch): Promise<void> {
    const args = batch.columns.slice(0, this.call.args.length),
      n = batch.selection?.count ?? batch.length;
    let selected = 0,
      before: readonly Vector[] = this.#previous.vectors(),
      beforeRow = this.#previous.rows ? 0 : -1;
    for (let k = 0; k < n; k++) {
      if (this.host.slice.tick()) await this.host.pace();
      const row = batch.selection?.rows[k] ?? k;
      if (!this.#equal || beforeRow < 0 || !(await this.#equal.equal(before, beforeRow, args, row)))
        this.#rows[selected++] = row;
      before = args;
      beforeRow = row;
    }
    if (this.#equal && beforeRow >= 0) await this.host.capture(this.#previous, args, beforeRow);
    await this.#appendRows(args, selected);
  }
  #appendRows(args: readonly Vector[], count: number): Promise<void> | undefined {
    this.#args = args;
    return takeRows(this.host, this.#out, count, this.#now, this.#later);
  }
  /** One value that fits the fragments, with nothing awaited or allocated. */
  readonly #now = (at: number): boolean => {
    const row = this.#rows[at] ?? 0,
      out = this.#out,
      [value, delimiter] = this.#args;
    if (value === undefined || out.pending || this.#bitmap.pending) return false;
    if (this.#element === null) {
      let end = out.filled;
      if (this.#seen && delimiter && isValidSlot(delimiter, row))
        end = writeVarlen(delimiter, row, out.fragment, end);
      if (end >= 0) end = writeVarlen(value, row, out.fragment, end);
      if (end < 0) return false;
      out.advance(end);
      this.#seen++;
      return true;
    }
    if (value.type.kind === "array") return false;
    if (isValidSlot(value, row)) {
      const end = writeArrayElement(value, row, out.fragment, out.filled);
      if (end < 0) return false;
      out.advance(end);
      this.#nullBit(false);
    } else this.#nullBit(true);
    this.#seen++;
    this.#checkLength();
    return true;
  };
  readonly #later = async (at: number): Promise<void> => {
    if (this.#bitmap.pending) await this.#bitmap.flush();
    if (this.#out.pending) await this.#out.flush();
    if (!this.#now(at)) await this.#append(this.#args, this.#rows[at] ?? 0);
  };
  #checkLength(): void {
    this.host.checkValueLength(
      this.#out.position +
        (this.#nulls ? Math.ceil(this.#count / 8) : 0) +
        4 +
        8 * (this.#shape.length + 1),
      1,
    );
  }
  /** One more element. The caller flushes the bitmap once it is pending. */
  #nullBit(nullValue: boolean): void {
    if (nullValue) {
      this.#nulls = true;
      this.#bit |= 1 << this.#bitCount;
    }
    this.#count++;
    this.#bitCount++;
    if (this.#bitCount === 8) {
      this.#bitmap.put(this.#bit);
      this.#bit = 0;
      this.#bitCount = 0;
    }
    if (this.#count > 0x7fffffff)
      throw new ExecutionError("array size exceeds maximum", "MINNOW_ARRAY_SIZE", "54000");
  }
  async #append(args: readonly Vector[], row: number): Promise<void> {
    const value = args[0];
    if (!value) throw new Error("Sequence value missing");
    this.host.check();
    if (this.call.fn === "string_agg") {
      if (!isValidSlot(value, row)) return;
      const delimiter = args[1];
      if (this.#seen && delimiter && isValidSlot(delimiter, row))
        await this.#out.run(this.#out.copy(valueBytes(delimiter, row)));
      await this.#out.run(this.#out.copy(valueBytes(value, row)));
      this.#seen++;
      return;
    }
    if (!this.#element) throw new Error("Missing array element type");
    this.#seen++;
    if (value.type.kind === "array") {
      if (!isValidSlot(value, row))
        throw new ExecutionError("cannot accumulate null arrays", "MINNOW_ARRAY_NULL", "22004");
      const array = nativeArray(this.#element, valueBytes(value, row));
      if (!array.count)
        throw new ExecutionError("cannot accumulate empty arrays", "MINNOW_ARRAY_EMPTY", "2202E");
      if (array.dimensions.length >= MAX_ARRAY_DIMENSIONS)
        throw new ExecutionError(
          "number of array dimensions exceeds the maximum allowed",
          "MINNOW_ARRAY_SIZE",
          "54000",
        );
      if (this.#seen === 1) {
        this.#shape = [...array.dimensions];
        this.#lower = [...array.lowerBounds];
      } else if (
        this.#shape.length !== array.dimensions.length ||
        this.#shape.some(
          (n, i) => n !== array.dimensions[i] || this.#lower[i] !== array.lowerBounds[i],
        )
      )
        throw new ExecutionError(
          "cannot accumulate arrays of different dimensionality",
          "MINNOW_ARRAY_DIMENSIONS",
          "2202E",
        );
      for (let i = 0; i < array.count; i++) {
        this.#nullBit(array.nulls !== null && ((array.nulls[i >>> 3] ?? 0) & (1 << (i & 7))) !== 0);
        if (this.#bitmap.pending) await this.#bitmap.flush();
        if ((i & 1023) === 0) await this.host.pace();
      }
      await this.#out.run(this.#out.copy(array.payload));
    } else {
      const valid = isValidSlot(value, row);
      this.#nullBit(!valid);
      if (valid) {
        // The scalar codec owns only one element's temporary representation.
        // Large text/byte fields remain borrowed views and stream in fragments.
        await this.#out.run(this.host.memory.take(arrayElementScratch(value, row)));
        const bytes = new ArrayElementBytes(value, row, this.host.pool, true);
        try {
          for (const part of bytes.parts) await this.#out.run(this.#out.copy(part));
        } finally {
          bytes.close();
        }
      }
    }
    this.#checkLength();
  }
  result(): StreamedJsonField | Promise<StreamedJsonField> {
    return (this.#result ??= this.#sort ? this.#sorted(this.#sort) : this.#finish());
  }
  async #sorted(sort: SortOperator): Promise<StreamedJsonField> {
    await sort.finish();
    await sort.closed;
    if (this.#grant) this.host.resetSort(this.#grant);
    return this.#finish();
  }
  #finish(): StreamedJsonField | Promise<StreamedJsonField> {
    const { type } = this.call;
    if (!this.#seen || !this.#element) return streamedField(type, this.#out, this.#seen > 0);
    if (this.#bitCount) this.#bitmap.put(this.#bit);
    const dimensions = [this.#seen, ...this.#shape],
      lower = [1, ...this.#lower];
    arrayFunctionBounds(dimensions, lower);
    const header = arrayHeader(this.#element, dimensions, lower, this.#nulls);
    const length = header.length + (this.#nulls ? this.#bitmap.position : 0) + this.#out.position;
    this.host.checkValueLength(length, 1);
    const field = (payload: StreamedJsonField, bitmap: StreamedJsonField | null) => ({
      stream: true as const,
      type,
      length,
      read: async (visit: (bytes: Uint8Array) => Promise<void>) => {
        await visit(header);
        if (bitmap) await bitmap.read(visit);
        await payload.read(visit);
      },
    });
    // The streams share one page writer, so one finishes before the other starts.
    const payload = streamedField(type, this.#out, true);
    if (!(payload instanceof Promise)) {
      const bitmap = this.#nulls ? streamedField(type, this.#bitmap, true) : null;
      if (!(bitmap instanceof Promise)) return field(payload, bitmap);
      return bitmap.then((bits) => field(payload, bits));
    }
    return payload.then(async (bytes) =>
      field(bytes, this.#nulls ? await streamedField(type, this.#bitmap, true) : null),
    );
  }
  restart(): Promise<void> | undefined {
    this.host.spilled(this.#sort?.profile.spilledBytes ?? 0);
    this.#sort = null;
    this.#previous.reset(true);
    this.#seen = 0;
    this.#count = 0;
    this.#nulls = false;
    this.#bit = 0;
    this.#bitCount = 0;
    this.#shape = [];
    this.#lower = [];
    this.#result = null;
    this.#pending = null;
    const out = this.#out.restart(),
      bitmap = this.#bitmap.restart();
    if (out === 0 && bitmap === 0) {
      this.#makeSort();
      return undefined;
    }
    return Promise.all([out, bitmap]).then((bytes) => {
      this.host.spilled(bytes[0] + bytes[1]);
      this.#makeSort();
    });
  }
  abort(reason: unknown): void {
    this.#sort?.abort(reason);
  }
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const settled = await Promise.allSettled([this.#pending, this.#sort?.closed]);
    this.host.spilled(
      (this.#sort?.profile.spilledBytes ?? 0) +
        (await this.#out.close()) +
        (await this.#bitmap.close()),
    );
    this.#previous.close();
    this.host.pool.free(2 * BATCH_ROWS + 8192);
    const failed = settled.find((s): s is PromiseRejectedResult => s.status === "rejected");
    if (failed) throw failed.reason;
  }
}
