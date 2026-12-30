/** Ordered object fragments. JSONB's last-key-wins pass uses the shared external sort. */
import type { AggregateCall } from "../../ir/ir.js";
import type { PhysicalType } from "../../types.js";
import type { Grant } from "../../memory/governor.js";
import { BATCH_ROWS, type Batch, type Vector } from "../../vector/vector.js";
import { int64At } from "../../vector/int64.js";
import { isValidSlot, slotOf } from "../kernels/vectors.js";
import { jsonValue, quotedJson } from "../kernels/json-value.js";
import { JsonOutput } from "../kernels/json-output.js";
import {
  DECLINED,
  jsonPart,
  writeBytes,
  writeQuoted,
  type JsonPart,
} from "../kernels/json-parts.js";
import { runSliced } from "../slices.js";
import { ExecutionError, UnsupportedPlanError } from "../errors.js";
import type { StreamedJsonField } from "../json-records.js";
import { SortOperator, sortMinimumBytes } from "../sort.js";
import { keysEqual, type SortColumn } from "../sort-keys.js";
import { ColumnStore } from "../column-store.js";
import type { Operator } from "../pipeline.js";
import { valueBytes } from "../array-data.js";
import {
  BLOB,
  blobReference,
  INLINE,
  JsonMembers,
  MEMBER_ORDER,
  MEMBER_TYPES,
  MEMBERS_BYTES,
  SKIPPED,
  writeBlobReference,
} from "./json-members.js";
import { JSON_FRAGMENT, JsonStream } from "./json-stream.js";
import {
  BatchPart,
  jsonArgument,
  jsonFilter,
  streamedField,
  streamJsonValue,
  takeRows,
  type JsonAggregateHost,
  type JsonTransition,
} from "./json-values.js";
const INT8: PhysicalType = { kind: "int64" },
  TEXT: PhysicalType = { kind: "text" },
  BYTES: PhysicalType = { kind: "bytes" };
const EMPTY = new Uint8Array(0);
const NO_ROWS = new Uint16Array(0);
const EQUAL: SortColumn = { column: 0, direction: "asc", nulls: "last", collation: "C" };
const desiredTypes = (c: AggregateCall): readonly PhysicalType[] => [
  ...c.args.map((a) => a.type),
  ...c.orderBy.map((k) => k.expr.type),
  INT8,
];
const ordersKeys = (call: AggregateCall): boolean =>
  call.fn === "jsonb_object_agg" || call.json?.unique === true;
export function jsonObjectMinimum(call: AggregateCall): number {
  if (call.distinct)
    throw new UnsupportedPlanError("DISTINCT object aggregate", { construct: "aggregate" });
  return (
    (call.orderBy.length ? sortMinimumBytes(desiredTypes(call)) : 0) +
    (ordersKeys(call) ? sortMinimumBytes(MEMBER_TYPES) : 0)
  );
}
/** `row` of `vector`, or nothing yet (−1). */
interface Place {
  readonly vector: Vector | null;
  readonly row: number;
}
const NOWHERE: Place = { vector: null, row: -1 };
export class JsonObjectTransition implements JsonTransition {
  readonly #binary: boolean;
  readonly #desiredGrant: Grant | null;
  readonly #keyGrant: Grant | null;
  readonly #rows: Uint16Array;
  /** The object's text. */
  readonly #out: JsonStream;
  /** Members whose keys need an order (JSONB) or a check for repeats (WITH UNIQUE KEYS). */
  readonly #members: JsonMembers | null;
  /** The staged members' JSONB values. */
  readonly #values: JsonStream | null;
  /** The last key and its value, between two batches of the key sort. */
  readonly #lastKey: ColumnStore;
  readonly #lastValue: ColumnStore;
  readonly #keyParts = new BatchPart(false);
  readonly #valueParts: BatchPart;
  #key: Vector | null = null;
  #value: Vector | null = null;
  #keyPart: JsonPart | null = null;
  #valuePart: JsonPart | null = null;
  #sort: SortOperator | null = null;
  /** Made when a group outgrows `#members`. */
  #keySort: SortOperator | null = null;
  #seen = 0;
  #emitted = 0;
  #ordered = 0;
  #nullAt = Infinity;
  #duplicateAt = Infinity;
  #lastKind = SKIPPED;
  #pending: Promise<void> | null = null;
  #keyPending: Promise<void> | null = null;
  #result: StreamedJsonField | Promise<StreamedJsonField> | null = null;
  #closed = false;
  constructor(
    readonly call: AggregateCall,
    readonly host: JsonAggregateHost,
    slot: number,
    keySlot: number,
  ) {
    jsonObjectMinimum(call);
    if (!host.pool.allocate(2 * BATCH_ROWS + 4096))
      throw new Error("JSON object metadata not admitted");
    this.#binary = call.fn === "jsonb_object_agg";
    this.#rows = new Uint16Array(BATCH_ROWS);
    const store = (type: PhysicalType): ColumnStore =>
      new ColumnStore([type], host.pool, { chunkRows: 1, targetBytes: Infinity, varlenBytes: 256 });
    this.#lastKey = store(TEXT);
    this.#lastValue = store(BYTES);
    this.#desiredGrant = call.orderBy.length
      ? host.forkSort(sortMinimumBytes(desiredTypes(call)), slot)
      : null;
    this.#keyGrant = ordersKeys(call)
      ? host.forkSort(sortMinimumBytes(MEMBER_TYPES), keySlot)
      : null;
    if (this.#keyGrant && !host.pool.allocate(MEMBERS_BYTES))
      throw new Error("JSON object members not admitted");
    this.#members = this.#keyGrant ? new JsonMembers() : null;
    this.#valueParts = new BatchPart(this.#binary);
    this.#out = this.#stream(true);
    this.#values = this.#binary ? this.#stream(false) : null;
    this.#begin();
  }
  #stream(result: boolean): JsonStream {
    return new JsonStream(
      this.host.io,
      this.host.shared.spill,
      this.host.slice,
      () => this.host.check(),
      result ? (n) => this.host.checkValueLength(n) : undefined,
    );
  }
  #begin(): void {
    this.#out.put(123);
    if (!this.#binary) this.#out.put(32);
    if (!this.#desiredGrant) return;
    const types = desiredTypes(this.call);
    this.#sort = new SortOperator(
      {
        types,
        keys: [
          ...this.call.orderBy.map((k, i) => ({
            column: this.call.args.length + i,
            direction: k.direction,
            nulls: k.nulls,
            collation: k.collation,
          })),
          { column: types.length - 1, direction: "asc", nulls: "last", collation: null },
        ],
        limit: null,
        offset: 0,
        withTies: false,
      },
      this.host.sortContext(this.#desiredGrant),
      this.#sink(
        (batch) => (this.#pending = this.#consume(batch)),
        () => this.#pending,
      ),
    );
  }
  #sink(take: (batch: Batch) => Promise<void>, pending: () => Promise<void> | null): Operator {
    return {
      push: (batch) => {
        void take(batch);
        return "blocked";
      },
      ready: () => pending() ?? Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
  }
  add(
    batch: Batch,
    ids: Uint16Array,
    from: number,
    count: number,
    ordinal: Vector,
  ): Promise<void> | undefined {
    let n = 0;
    for (let i = from; i < from + count; i++) {
      const row = ids[i] ?? 0;
      if (jsonFilter(this.call, batch, row)) this.#rows[n++] = row;
    }
    if (!n) return undefined;
    const [key, value] = this.call.args.map((_, i) => batch.columns[jsonArgument(this.call, i)]);
    if (!key || !value) throw new Error("Missing object argument");
    if (!this.#sort) {
      const { batches } = this.host;
      this.#keyPart = this.#keyParts.of(key, batches);
      this.#valuePart = this.#valueParts.of(value, batches);
      return this.#append(key, value, n);
    }
    const columns = [
      key,
      value,
      ...this.call.orderBy.map((k) => {
        if (k.expr.op !== "column") throw new Error("Unprojected object order");
        const v = batch.columns[k.expr.index];
        if (!v) throw new Error("Missing object order");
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
  async #consume(batch: Batch): Promise<void> {
    const [key, value] = batch.columns;
    if (!key || !value) throw new Error("Missing object pair");
    const n = batch.selection?.count ?? batch.length;
    for (let i = 0; i < n; i++) this.#rows[i] = batch.selection?.rows[i] ?? i;
    this.#keyPart = jsonPart(key, false, NO_ROWS, 0);
    this.#valuePart = jsonPart(value, this.#binary, NO_ROWS, 0);
    await this.#append(key, value, n);
  }
  #append(key: Vector, value: Vector, count: number): Promise<void> | undefined {
    this.#key = key;
    this.#value = value;
    return takeRows(this.host, this.#values ?? this.#out, count, this.#now, this.#later);
  }
  /** A NULL key's error waits until the repeats are known; nothing after it is written. */
  #nullKey(row: number): boolean {
    if (this.#nullAt === Infinity) {
      if (this.#key !== null && isValidSlot(this.#key, row)) return false;
      this.#nullAt = this.#ordered;
    }
    this.#ordered++;
    this.#seen++;
    return true;
  }
  /** One pair that fits its buffers, with nothing awaited or allocated. */
  readonly #now = (at: number): boolean => {
    const row = this.#rows[at] ?? 0,
      out = this.#out,
      members = this.#members,
      values = this.#values;
    if (this.#nullKey(row)) return true;
    if (this.#key === null || this.#value === null || this.#valuePart === null) return false;
    const skip = this.call.json?.skipNulls === true && !isValidSlot(this.#value, row);
    let keyEnd = 0;
    if (members !== null) {
      if (members.full) return false;
      keyEnd = this.#stageKey(members, row);
      if (keyEnd < 0) return false;
    }
    const mark = out.filled;
    if (!skip)
      if (values !== null) {
        if (values.write(this.#valuePart, row) < 0) return false;
      } else if (!this.#writePair(row)) {
        out.rewind(mark);
        return false;
      }
    members?.add(keyEnd, values?.filled ?? 0, this.#ordered, skip ? SKIPPED : INLINE);
    this.#ordered++;
    this.#seen++;
    return true;
  };
  /** `key : value` of json_object_agg; false when the fragment has no room for all of it. */
  #writePair(row: number): boolean {
    const out = this.#out,
      { fragment } = out;
    if (this.#keyPart === null || this.#valuePart === null || out.pending) return false;
    if (this.#emitted) {
      out.put(44);
      out.put(32);
    }
    let at = out.filled;
    if (fragment.length - at < 8) return false;
    // Text and dates come quoted; a number or boolean does not.
    at = this.#keyPart.write(row, fragment, at + 1);
    if (at < 0 || fragment.length - at < 4) return false;
    const start = out.filled;
    if (fragment[start + 1] === 34) {
      fragment.copyWithin(start, start + 1, at);
      at--;
    } else {
      fragment[start] = 34;
      fragment[at++] = 34;
    }
    fragment[at++] = 32;
    fragment[at++] = 58;
    fragment[at++] = 32;
    out.advance(at);
    if (out.write(this.#valuePart, row) < 0) return false;
    this.#emitted++;
    return true;
  }
  /** The key's own bytes, unquoted, after the staged ones: their end, or a refusal. */
  #stageKey(members: JsonMembers, row: number): number {
    const key = this.#key,
      { keys, keyEnd } = members;
    if (key === null) return DECLINED;
    if (key.type.kind === "text" || key.type.kind === "enum") {
      const [flat, slot] = slotOf(key, row);
      return flat.data.layout === "varlen"
        ? writeBytes(
            flat.data.bytes,
            flat.data.offsets[slot] ?? 0,
            flat.data.offsets[slot + 1] ?? 0,
            keys,
            keyEnd,
          )
        : DECLINED;
    }
    if (this.#keyPart === null || key.type.kind === "json") return DECLINED;
    const end = this.#keyPart.write(row, keys, keyEnd);
    // What is quoted here (dates, special numbers) has no escapes.
    if (end < 0 || keys[keyEnd] !== 34) return end;
    keys.copyWithin(keyEnd, keyEnd + 1, end - 1);
    return end - 2;
  }
  readonly #later = async (at: number): Promise<void> => {
    const row = this.#rows[at] ?? 0,
      out = this.#out,
      values = this.#values;
    if (out.pending) await out.flush();
    if (this.#members?.count) {
      await this.#pushMembers(this.#members);
      if (this.#now(at)) return;
    } else if (!this.#members && 2 * out.filled > JSON_FRAGMENT) {
      // Room may be all that the pair lacked. A fragment with more than this left is not spilled
      // for it: a pair refused for another reason would write a page each time.
      await out.flush();
      if (this.#now(at)) return;
    }
    const key = this.#key,
      value = this.#value;
    if (!key || !value) throw new Error("Missing object pair");
    const place = this.#ordered++;
    this.#seen++;
    const raw = await this.#rawKey(key, row);
    try {
      const skip = this.call.json?.skipNulls === true && !isValidSlot(value, row);
      let kind = skip ? SKIPPED : INLINE;
      if (!skip && values) {
        await streamJsonValue(this.host, values, value, row, true);
        if (!values.resident) {
          const blob = await values.finish();
          values.advance(writeBlobReference(blob, values.fragment, 0));
          kind = BLOB;
        }
      } else if (!skip) {
        this.#separate();
        await out.run(quotedJson(raw.bytes, out));
        out.put(32);
        out.put(58);
        out.put(32);
        await streamJsonValue(this.host, out, value, row, false);
      }
      if (this.#members)
        await this.#pushBatch(
          this.#members.single(raw.bytes, values?.resident ?? EMPTY, place, kind),
        );
    } finally {
      values?.clear();
      this.host.pool.free(raw.charged);
    }
  };
  #separate(): void {
    if (this.#emitted++) {
      this.#out.put(44);
      this.#out.put(32);
    }
  }
  async #rawKey(
    value: Vector,
    row: number,
  ): Promise<{ readonly bytes: Uint8Array; readonly charged: number }> {
    if (value.type.kind === "text" || value.type.kind === "enum")
      return { bytes: valueBytes(value, row), charged: 0 };
    const count = new JsonOutput(null, this.host.slice);
    await runSliced(
      jsonValue(value, row, count, this.host.memory, this.host.slice, true, true),
      this.host.slice,
      () => this.host.check(),
    );
    await runSliced(this.host.memory.take(count.position), this.host.slice, () =>
      this.host.check(),
    );
    const bytes = new Uint8Array(count.position);
    try {
      await runSliced(
        jsonValue(
          value,
          row,
          new JsonOutput(bytes, this.host.slice),
          this.host.memory,
          this.host.slice,
          true,
          true,
        ),
        this.host.slice,
        () => this.host.check(),
      );
      return { bytes, charged: bytes.length };
    } catch (error) {
      this.host.pool.free(bytes.length);
      throw error;
    }
  }
  async #pushMembers(members: JsonMembers): Promise<void> {
    await this.#pushBatch(members.batch(this.#values?.fragment ?? EMPTY));
    members.clear();
    this.#values?.clear();
  }
  async #pushBatch(batch: Batch): Promise<void> {
    if (!this.#keyGrant) throw new Error("JSON object keys need no order");
    this.#keySort ??= new SortOperator(
      { types: MEMBER_TYPES, keys: MEMBER_ORDER, limit: null, offset: 0, withTies: false },
      this.host.sortContext(this.#keyGrant),
      this.#sink(
        (sorted) => (this.#keyPending = this.#sortedMembers(sorted)),
        () => this.#keyPending,
      ),
    );
    if (this.#keySort.push(batch) === "blocked") await this.#keySort.ready();
  }
  /** Members in key order from the external sort: the last value of each key is written. */
  async #sortedMembers(batch: Batch): Promise<void> {
    const [key, , places, kinds, values] = batch.columns;
    if (!key || !places || !kinds || !values) throw new Error("Missing sorted object member");
    let before: Place = this.#lastKey.rows
        ? { vector: this.#lastKey.vectors()[0] ?? null, row: 0 }
        : NOWHERE,
      chosen: Place = this.#lastValue.rows
        ? { vector: this.#lastValue.vectors()[0] ?? null, row: 0 }
        : NOWHERE;
    for (let row = 0; row < batch.length; row++) {
      if (this.#out.due()) await this.host.pace();
      if (before.vector && keysEqual([TEXT], [EQUAL], [before.vector], before.row, [key], row))
        this.#duplicateAt = Math.min(this.#duplicateAt, numberAt(places, row));
      else {
        await this.#writeMember(before, chosen);
        this.#lastKind = SKIPPED;
        chosen = NOWHERE;
      }
      const kind = numberAt(kinds, row);
      if (kind !== SKIPPED) {
        this.#lastKind = kind;
        chosen = { vector: values, row };
      }
      before = { vector: key, row };
    }
    if (chosen.vector === values) await this.host.capture(this.#lastValue, [values], chosen.row);
    else if (!chosen.vector) this.#lastValue.reset(true);
    if (before.vector === key) await this.host.capture(this.#lastKey, [key], before.row);
  }
  async #writeMember(key: Place, value: Place): Promise<void> {
    if (!this.#binary || !key.vector || !value.vector || this.#lastKind === SKIPPED) return;
    const name = valueBytes(key.vector, key.row),
      bytes = valueBytes(value.vector, value.row),
      kind = this.#lastKind;
    if (kind === INLINE && this.#writeMemberNow(name, 0, name.length, bytes, 0, bytes.length))
      return;
    await this.#writeMemberLater(name, bytes, kind);
  }
  async #writeMemberLater(name: Uint8Array, value: Uint8Array, kind: number): Promise<void> {
    const out = this.#out;
    this.#separate();
    await out.run(quotedJson(name, out));
    out.put(58);
    out.put(32);
    const copy = (part: Uint8Array): Promise<void> => out.run(out.copy(part));
    if (kind === BLOB) await this.#values?.read(blobReference(value), copy);
    else await copy(value);
  }
  /** `"key": value`, or false and nothing when the fragment has no room for all of it. */
  #writeMemberNow(
    keys: Uint8Array,
    keyStart: number,
    keyEnd: number,
    values: Uint8Array,
    valueStart: number,
    valueEnd: number,
  ): boolean {
    const out = this.#out,
      { fragment } = out;
    if (out.pending) return false;
    let at = out.filled;
    if (fragment.length - at < 4) return false;
    if (this.#emitted) {
      fragment[at++] = 44;
      fragment[at++] = 32;
    }
    at = writeQuoted(keys, keyStart, keyEnd, fragment, at);
    if (at < 0 || fragment.length - at < 2) return false;
    fragment[at++] = 58;
    fragment[at++] = 32;
    at = writeBytes(values, valueStart, valueEnd, fragment, at);
    if (at < 0) return false;
    out.advance(at);
    this.#emitted++;
    return true;
  }
  /**
   * The members with the key of `order[start]` end at the first of these; the second is the one
   * whose value stays, the last with a value, or −1.
   */
  #sameKey(members: JsonMembers, order: Int32Array, start: number): readonly [number, number] {
    const first = order[start] ?? 0;
    let chosen = -1,
      end = start;
    for (; end < order.length; end++) {
      const k = order[end] ?? 0;
      if (end > start) {
        if (members.compareKeys(first, k) !== 0) break;
        this.#duplicateAt = Math.min(this.#duplicateAt, members.place(k));
      }
      if (members.kind(k) === INLINE) chosen = k;
    }
    return [end, chosen];
  }
  /** Every member is staged: writes them in order. Returns the first there was no room for. */
  #orderMembers(members: JsonMembers, order: Int32Array, from: number): number {
    const values = this.#values;
    for (let start = from; start < order.length;) {
      const [end, chosen] = this.#sameKey(members, order, start);
      if (
        values !== null &&
        chosen >= 0 &&
        !this.#writeMemberNow(
          members.keys,
          members.keyAt[chosen] ?? 0,
          members.keyAt[chosen + 1] ?? 0,
          values.fragment,
          members.valueAt[chosen] ?? 0,
          members.valueAt[chosen + 1] ?? 0,
        )
      )
        return start;
      start = end;
    }
    return order.length;
  }
  result(): StreamedJsonField | Promise<StreamedJsonField> {
    if (this.#result) return this.#result;
    if (!this.#sort && !this.#keySort) {
      const members = this.#members;
      if (!members) return (this.#result = this.#finish());
      const order = members.ordered(),
        written = this.#orderMembers(members, order, 0);
      if (written === order.length) return (this.#result = this.#finish());
      return (this.#result = this.#finishMembers(members, order, written));
    }
    return (this.#result = this.#sorted());
  }
  async #finishMembers(
    members: JsonMembers,
    order: Int32Array,
    from: number,
  ): Promise<StreamedJsonField> {
    const values = this.#values;
    for (let at = from; values !== null && at < order.length;) {
      await this.#out.flush();
      await this.host.pace();
      const next = this.#orderMembers(members, order, at);
      if (next !== at) {
        at = next;
        continue;
      }
      // One member is longer than the fragment by itself, once its key is escaped.
      const [end, chosen] = this.#sameKey(members, order, at);
      await this.#writeMemberLater(
        members.keys.subarray(members.keyAt[chosen], members.keyAt[chosen + 1]),
        values.fragment.subarray(members.valueAt[chosen], members.valueAt[chosen + 1]),
        INLINE,
      );
      at = end;
    }
    return this.#finish();
  }
  async #sorted(): Promise<StreamedJsonField> {
    if (this.#sort) {
      await this.#sort.finish();
      await this.#sort.closed;
      if (this.#desiredGrant) this.host.resetSort(this.#desiredGrant);
    }
    const members = this.#members;
    if (members && !this.#keySort) {
      const order = members.ordered();
      return this.#finishMembers(members, order, this.#orderMembers(members, order, 0));
    }
    if (members && this.#keySort) {
      if (members.count) await this.#pushMembers(members);
      await this.#keySort.finish();
      await this.#keySort.closed;
      if (this.#keyGrant) this.host.resetSort(this.#keyGrant);
      const [key = null] = this.#lastKey.rows ? this.#lastKey.vectors() : [],
        [value = null] = this.#lastValue.rows ? this.#lastValue.vectors() : [];
      await this.#writeMember({ vector: key, row: 0 }, { vector: value, row: 0 });
    }
    return this.#finish();
  }
  #finish(): StreamedJsonField | Promise<StreamedJsonField> {
    // PostgreSQL looks for repeats as it reads the rows of a JSON object, and of a JSONB object only
    // once every row is read, after any NULL key.
    const repeatsBefore = this.#binary && this.#nullAt !== Infinity ? 0 : this.#nullAt;
    if (this.call.json?.unique && this.#duplicateAt < repeatsBefore)
      throw new ExecutionError(
        "duplicate JSON object key value",
        "MINNOW_JSON_DUPLICATE_KEY",
        "22030",
      );
    if (this.#nullAt !== Infinity)
      throw new ExecutionError(
        this.#binary ? "field name must not be null" : "null value not allowed for object key",
        "MINNOW_JSON_KEY_NULL",
        this.#binary ? "22023" : "22004",
      );
    if (!this.#binary) this.#out.put(32);
    this.#out.put(125);
    return streamedField(this.call.type, this.#out, this.#seen > 0);
  }
  restart(): Promise<void> | undefined {
    this.host.spilled(
      (this.#sort?.profile.spilledBytes ?? 0) + (this.#keySort?.profile.spilledBytes ?? 0),
    );
    this.#lastKey.reset(true);
    this.#lastValue.reset(true);
    this.#members?.clear();
    this.#sort = null;
    this.#keySort = null;
    this.#seen = 0;
    this.#emitted = 0;
    this.#ordered = 0;
    this.#nullAt = Infinity;
    this.#duplicateAt = Infinity;
    this.#lastKind = SKIPPED;
    this.#pending = null;
    this.#keyPending = null;
    this.#result = null;
    const out = this.#out.restart(),
      values = this.#values?.restart() ?? 0;
    if (out === 0 && values === 0) {
      this.#begin();
      return undefined;
    }
    return Promise.all([out, values]).then((bytes) => {
      this.host.spilled(bytes[0] + bytes[1]);
      this.#begin();
    });
  }
  abort(reason: unknown): void {
    this.#sort?.abort(reason);
    this.#keySort?.abort(reason);
  }
  async close(): Promise<void> {
    if (this.#closed) return;
    this.#closed = true;
    const results = await Promise.allSettled([
      this.#pending,
      this.#keyPending,
      this.#sort?.closed,
      this.#keySort?.closed,
    ]);
    this.host.spilled(
      (this.#sort?.profile.spilledBytes ?? 0) +
        (this.#keySort?.profile.spilledBytes ?? 0) +
        (await this.#out.close()) +
        ((await this.#values?.close()) ?? 0),
    );
    this.#lastKey.close();
    this.#lastValue.close();
    this.host.pool.free(2 * BATCH_ROWS + 4096 + (this.#members ? MEMBERS_BYTES : 0));
    const failed = results.find((r): r is PromiseRejectedResult => r.status === "rejected");
    if (failed) throw failed.reason;
  }
}
/** An int4, or an int8 that counts rows. */
function numberAt(vector: Vector, row: number): number {
  const [{ data }, slot] = slotOf(vector, row);
  return data.layout === "int64"
    ? Number(int64At(data.values, slot))
    : data.layout === "i32"
      ? (data.values[slot] ?? 0)
      : NaN;
}
