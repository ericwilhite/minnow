import type { JsonGroupKeys } from "./json-group-keys.js";
/** JSON transitions consume typed values; only bounded fragments are resident. */
import type { AggregateCall } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { Grant } from "../../memory/governor.js";
import type { Batch, Vector } from "../../vector/vector.js";
import { BATCH_ROWS } from "../../vector/vector.js";
import type { JsonPhaseContext } from "../json-phase.js";
import type { StreamedJsonField } from "../json-records.js";
import type { Pool, SpillIo } from "../spill-pool.js";
import type { JsonMemory } from "../kernels/json.js";
import { jsonPart, NO_ROOM, type JsonPart } from "../kernels/json-parts.js";
import { jsonValue } from "../kernels/json-value.js";
import { jsonFloatText } from "../kernels/json-float.js";
import { jsonbNumber } from "../kernels/jsonb-number.js";
import { canonicalJsonb } from "../kernels/jsonb-canonical.js";
import { isValidSlot, slotOf } from "../kernels/vectors.js";
import { ColumnStore } from "../column-store.js";
import { SortOperator, sortMinimumBytes, type SortContext } from "../sort.js";
import { keysEqual, type SortColumn } from "../sort-keys.js";
import type { Slice } from "../slices.js";
import type { Operator } from "../pipeline.js";
import { JsonStream } from "./json-stream.js";

const INT8: PhysicalType = { kind: "int64" };
const utf8 = new TextEncoder();
export interface JsonAggregateHost {
  readonly pool: Pool;
  readonly io: SpillIo;
  readonly shared: JsonPhaseContext;
  readonly slice: Slice;
  readonly memory: JsonMemory;
  /** Grouped batches so far. A writer made from a batch's vectors is good for that batch only. */
  readonly batches: number;
  check(): void;
  pace(): Promise<void>;
  groupKeys(types: readonly PhysicalType[], keys: readonly SortColumn[]): JsonGroupKeys;
  capture(store: ColumnStore, vectors: readonly Vector[], row: number): Promise<void>;
  forkSort(minimum: number, slot: number): Grant;
  sortContext(grant: Grant): SortContext;
  resetSort(grant: Grant): void;
  checkValueLength(length: number, copies?: number): void;
  spilled(bytes: number): void;
}
export interface JsonTransition {
  /** Each returns a Promise only when it has something to wait for: most groups have nothing. */
  add(
    batch: Batch,
    ids: Uint16Array,
    from: number,
    count: number,
    ordinal: Vector,
  ): Promise<void> | undefined;
  result(): StreamedJsonField | Vector | Promise<StreamedJsonField | Vector>;
  restart(): Promise<void> | undefined;
  abort(reason: unknown): void;
  close(): Promise<void>;
}
export function jsonArgument(call: AggregateCall, index: number): number {
  const arg = call.args[index];
  if (arg?.op !== "column") throw new Error("JSON arguments must be projected");
  return arg.index;
}
export function jsonFilter(call: AggregateCall, batch: Batch, row: number): boolean {
  if (!call.filter) return true;
  if (call.filter.op !== "column") throw new Error("JSON FILTER must be projected");
  const v = batch.columns[call.filter.index];
  if (!v || !isValidSlot(v, row)) return false;
  const [flat, slot] = slotOf(v, row);
  if (flat.data.layout !== "bool") throw new Error("Invalid JSON FILTER");
  return flat.data.values[slot] !== 0;
}
/** Numeric JSONB uses numeric_in(float*out), not the precision-losing float::numeric cast. */
export async function streamJsonValue(
  host: JsonAggregateHost,
  out: JsonStream,
  value: Vector,
  row: number,
  binary: boolean,
): Promise<void> {
  if (isValidSlot(value, row) && value.type.kind === "json" && (binary || value.type.binary)) {
    const [flat, slot] = slotOf(value, row);
    if (flat.data.layout !== "varlen") throw new Error("Invalid JSON bytes");
    await out.run(
      canonicalJsonb(
        flat.data.bytes.subarray(flat.data.offsets[slot] ?? 0, flat.data.offsets[slot + 1] ?? 0),
        out,
        host.memory,
        out.slice,
      ),
    );
  } else if (
    binary &&
    isValidSlot(value, row) &&
    (value.type.kind === "float32" || value.type.kind === "float64")
  ) {
    const [flat, slot] = slotOf(value, row);
    if (flat.data.layout !== "f32" && flat.data.layout !== "f64")
      throw new Error("Invalid JSON float");
    const n = flat.data.values[slot] ?? 0;
    if (Number.isFinite(n)) {
      const bytes = utf8.encode(jsonFloatText(n, value.type.kind === "float32"));
      await out.run(jsonbNumber(bytes, 0, bytes.length, out, out.slice));
    } else await out.run(jsonValue(value, row, out, host.memory, out.slice));
  } else await out.run(jsonValue(value, row, out, host.memory, out.slice));
}
export function jsonArraySortTypes(call: AggregateCall): readonly PhysicalType[] {
  return [call.args[0]?.type ?? { kind: "bool" }, ...call.orderBy.map((k) => k.expr.type), INT8];
}
const NO_ROWS = new Uint16Array(0);
/** `jsonPart` for one column of the current batch, made once per batch however many groups it has. */
export class BatchPart {
  #vector: Vector | null = null;
  #batch = -1;
  #part: JsonPart | null = null;
  constructor(readonly binary: boolean) {}
  of(vector: Vector, batch: number): JsonPart | null {
    if (vector !== this.#vector || batch !== this.#batch) {
      this.#vector = vector;
      this.#batch = batch;
      this.#part = jsonPart(vector, this.binary, NO_ROWS, 0);
    }
    return this.#part;
  }
}
/**
 * Gives rows 0 … `count` to `now`, which writes one without waiting or refuses it, and a refused
 * row to `later`. The rows are one synchronous loop while the slice lasts: no Promise, and so
 * nothing to return, unless a row is refused or the event loop is due a turn.
 */
export function takeRows(
  host: JsonAggregateHost,
  out: JsonStream,
  count: number,
  now: (at: number) => boolean,
  later: (at: number) => Promise<void>,
): Promise<void> | undefined {
  const advance = (at: number): number => {
    while (at < count && !out.due() && now(at)) at++;
    return at;
  };
  const stopped = advance(0);
  if (stopped === count) return undefined;
  return (async () => {
    for (let at = stopped; at < count; at = advance(at + 1)) {
      await host.pace();
      if (!now(at)) await later(at);
    }
  })();
}
/** `write` after a refusal: again with an empty fragment, if room was all that it lacked. */
export async function writeLater(
  out: JsonStream,
  part: JsonPart | null,
  row: number,
): Promise<boolean> {
  if (part === null) return false;
  let end = out.write(part, row);
  if (end === NO_ROOM) {
    await out.flush();
    end = out.write(part, row);
  }
  return end >= 0;
}
/** The finished text of `stream` as a field; NULL when no row came. */
export function streamedField(
  type: PhysicalType,
  stream: JsonStream,
  seen: boolean,
): StreamedJsonField | Promise<StreamedJsonField> {
  const bytes = seen ? stream.resident : EMPTY;
  if (bytes !== null)
    return {
      stream: true,
      type,
      length: seen ? bytes.length : null,
      read: (visit) => visit(bytes),
    };
  return stream.finish().then((blob) => ({
    stream: true,
    type,
    length: blob.bytes,
    read: (visit) => stream.read(blob, visit),
  }));
}
const EMPTY = new Uint8Array(0);
export class JsonArrayTransition implements JsonTransition {
  readonly #rows: Uint16Array;
  readonly #previous: ColumnStore;
  readonly #grant: Grant | null;
  readonly #sortTypes: readonly PhysicalType[];
  readonly #keys: readonly SortColumn[];
  readonly #out: JsonStream;
  readonly #parts: BatchPart;
  /** A record starts a line of its own in `json_agg`. */
  readonly #lines: boolean;
  #sort: SortOperator | null = null;
  #value: Vector | null = null;
  #part: JsonPart | null = null;
  #seen = 0;
  #emitted = 0;
  #result: StreamedJsonField | Promise<StreamedJsonField> | null = null;
  #pending: Promise<void> | null = null;
  #closed = false;
  constructor(
    readonly call: AggregateCall,
    readonly host: JsonAggregateHost,
    slot: number,
  ) {
    if (!host.pool.allocate(2 * BATCH_ROWS + 4096))
      throw new Error("JSON array metadata not admitted");
    this.#rows = new Uint16Array(BATCH_ROWS);
    this.#previous = new ColumnStore([call.args[0]?.type ?? { kind: "bool" }], host.pool, {
      chunkRows: 1,
      targetBytes: Infinity,
    });
    this.#sortTypes = jsonArraySortTypes(call);
    this.#keys = call.distinct
      ? [
          {
            column: 0,
            direction: call.orderBy[0]?.direction ?? "asc",
            nulls: call.orderBy[0]?.nulls ?? "last",
            collation: call.orderBy[0]?.collation ?? null,
          },
        ]
      : call.orderBy.map((k, i) => ({
          column: i + 1,
          direction: k.direction,
          nulls: k.nulls,
          collation: k.collation,
        }));
    this.#keys = [
      ...this.#keys,
      { column: this.#sortTypes.length - 1, direction: "asc", nulls: "last", collation: null },
    ];
    this.#grant =
      call.distinct || call.orderBy.length
        ? host.forkSort(sortMinimumBytes(this.#sortTypes), slot)
        : null;
    this.#parts = new BatchPart(call.fn === "jsonb_agg");
    this.#lines = call.json?.record === true && call.fn === "json_agg";
    this.#out = new JsonStream(
      host.io,
      host.shared.spill,
      host.slice,
      () => host.check(),
      (n) => host.checkValueLength(n),
    );
    this.#begin();
  }
  #begin(): void {
    this.#out.put(91);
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
      { types: this.#sortTypes, keys: this.#keys, limit: null, offset: 0, withTies: false },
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
    const value = batch.columns[jsonArgument(this.call, 0)];
    if (!value) throw new Error("Missing JSON value");
    let selected = 0;
    for (let at = from; at < from + count; at++) {
      const row = ids[at] ?? 0;
      if (!jsonFilter(this.call, batch, row)) continue;
      this.#seen++;
      if (this.call.json?.skipNulls && !isValidSlot(value, row)) continue;
      this.#rows[selected++] = row;
    }
    if (!selected) return undefined;
    if (!this.#sort) {
      this.#part = this.#parts.of(value, this.host.batches);
      return this.#append(value, selected);
    }
    const columns = [
      value,
      ...this.call.orderBy.map((k) => {
        if (k.expr.op !== "column") throw new Error("JSON ORDER BY not projected");
        const v = batch.columns[k.expr.index];
        if (!v) throw new Error("Missing JSON order key");
        return v;
      }),
      ordinal,
    ];
    return this.#sort.push({
      length: batch.length,
      columns,
      selection: { rows: this.#rows, count: selected },
    }) === "blocked"
      ? this.#sort.ready()
      : undefined;
  }
  /** Sorted rows: repeats are neighbours, so DISTINCT compares each with the one before. */
  async #consume(batch: Batch): Promise<void> {
    const value = batch.columns[0];
    if (!value) throw new Error("Missing sorted JSON value");
    let selected = 0;
    if (!this.call.distinct)
      for (; selected < batch.length; selected++) this.#rows[selected] = selected;
    else {
      const key: SortColumn = { column: 0, direction: "asc", nulls: "last", collation: null };
      let before: readonly Vector[] = this.#previous.vectors(),
        at = this.#previous.rows ? 0 : -1;
      for (let row = 0; row < batch.length; row++) {
        if (this.host.slice.tick()) await this.host.pace();
        if (at < 0 || !keysEqual([value.type], [key], before, at, [value], row))
          this.#rows[selected++] = row;
        before = [value];
        at = row;
      }
      if (at >= 0) await this.host.capture(this.#previous, [value], at);
    }
    this.#part = jsonPart(value, this.call.fn === "jsonb_agg", NO_ROWS, 0);
    await this.#append(value, selected);
  }
  #append(value: Vector, count: number): Promise<void> | undefined {
    this.#value = value;
    return takeRows(this.host, this.#out, count, this.#now, this.#later);
  }
  #separate(row: number): void {
    if (this.#emitted === 0) return;
    this.#out.put(44);
    this.#out.put(32);
    if (this.#lines && this.#value !== null && isValidSlot(this.#value, row)) {
      this.#out.put(10);
      this.#out.put(32);
    }
  }
  readonly #now = (at: number): boolean => {
    const out = this.#out,
      row = this.#rows[at] ?? 0,
      mark = out.filled;
    if (this.#part === null || out.pending) return false;
    this.#separate(row);
    if (out.write(this.#part, row) < 0) {
      out.rewind(mark);
      return false;
    }
    this.#emitted++;
    return true;
  };
  readonly #later = async (at: number): Promise<void> => {
    const out = this.#out,
      row = this.#rows[at] ?? 0,
      value = this.#value;
    if (value === null) throw new Error("Missing JSON value");
    this.#separate(row);
    this.#emitted++;
    if (await writeLater(out, this.#part, row)) return;
    await streamJsonValue(this.host, out, value, row, this.call.fn === "jsonb_agg");
  };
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
    this.#out.put(93);
    return streamedField(this.call.type, this.#out, this.#seen > 0);
  }
  restart(): Promise<void> | undefined {
    this.host.spilled(this.#sort?.profile.spilledBytes ?? 0);
    this.#sort = null;
    this.#previous.reset(true);
    this.#seen = 0;
    this.#emitted = 0;
    this.#result = null;
    this.#pending = null;
    const spilled = this.#out.restart();
    if (typeof spilled === "number") {
      this.#begin();
      return undefined;
    }
    return spilled.then((bytes) => {
      this.host.spilled(bytes);
      this.#begin();
    });
  }
  abort(reason: unknown): void {
    this.#sort?.abort(reason);
  }
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const results = await Promise.allSettled([this.#pending, this.#sort?.closed]);
    this.host.spilled((this.#sort?.profile.spilledBytes ?? 0) + (await this.#out.close()));
    this.#previous.close();
    this.host.pool.free(2 * BATCH_ROWS + 4096);
    const failed = results.find((r): r is PromiseRejectedResult => r.status === "rejected");
    if (failed) throw failed.reason;
  }
}
