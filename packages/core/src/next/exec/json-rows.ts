/**
 * The set-returning JSON functions in FROM (`jsonb_array_elements`, `jsonb_each`,
 * `jsonb_object_keys`, …): for each input row, one output row per element or member of its
 * document, in document order, with the input row's own columns beside it.
 *
 * - **Streaming.** An output batch holds at most `BATCH_ROWS` rows and `BYTES` of values, and is
 *   delivered before the next one is filled, so a large document needs no more memory than its
 *   largest element. `rowsNeeded` (a LIMIT above) shortens the batches.
 * - **Carried columns** are copied per output row; a column no operator above reads
 *   (`jsonRowsDemand`) is not. So `SELECT x FROM p, jsonb_array_elements(p.doc) x` does not copy
 *   each document once per element.
 * - **Order of errors.** PostgreSQL reads a `json` document in full before it returns a row, so an
 *   escape that no text can hold fails first here too.
 */
import type { MaybePromise } from "../access/key-index.js";
import type { Rel } from "../ir/ir.js";
import { columnsRead } from "../ir/columns-read.js";
import type { Grant, Loan } from "../memory/governor.js";
import { MemoryAdmissionError } from "../memory-values.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector, Validity, Vector } from "../vector/vector.js";
import { VarlenBuilder } from "../vector/varlen.js";
import { ColumnStore, nullConstant } from "./column-store.js";
import { decodeJsonStringSync, validateJsonSync } from "./kernels/json-scan.js";
import {
  jsonError,
  JsonWalk,
  indexWithin,
  kindAt,
  OPEN_ARRAY,
  OPEN_OBJECT,
  QUOTE,
  spanOf,
  type JsonValueSpan,
} from "./kernels/jsonb-walk.js";
import { isValidSlot, setValidity, validAt, type OutputArena } from "./kernels/vectors.js";
import { YIELD_INTERVAL_MS, type Operator, type PushResult, type Transfer } from "./pipeline.js";
import { runSliced, Slice, type SlicedJob } from "./slices.js";

export type JsonRows = Extract<Rel, { op: "jsonRows" }>;

/** Value bytes of one output batch; one longer value fills a batch on its own. */
const BYTES = 256 << 10;
const STACK_BYTES = 64;
const NULL_BYTE = 110;
const BACKSLASH = 92;
/** The ordinality of a row that `keepEmpty` adds for a document with no members; it reads as NULL. */
const UNMATCHED = 0;

/** The columns of a JSON-rows node that some operator above reads; absent: every column. */
export function jsonRowsDemand(root: Rel): ReadonlyMap<number, ReadonlySet<number>> {
  const demand = new Map<number, ReadonlySet<number>>();
  const with_ = (used: ReadonlySet<number> | null, exprs: Parameters<typeof columnsRead>[0]) =>
    used === null ? null : columnsRead(exprs, new Set(used));
  const visit = (rel: Rel, used: ReadonlySet<number> | null): void => {
    switch (rel.op) {
      case "project":
        visit(
          rel.input,
          columnsRead(used === null ? rel.exprs : rel.exprs.filter((_, index) => used.has(index))),
        );
        return;
      case "filter":
        visit(rel.input, with_(used, [rel.predicate]));
        return;
      case "sort":
        visit(
          rel.input,
          with_(
            used,
            rel.keys.map((key) => key.expr),
          ),
        );
        return;
      case "limit":
        visit(rel.input, used);
        return;
      case "aggregate":
        visit(
          rel.input,
          columnsRead(
            rel.aggregates.flatMap((call) => [
              ...call.args,
              ...(call.filter === null ? [] : [call.filter]),
              ...call.orderBy.map((key) => key.expr),
            ]),
            new Set(rel.groupBy),
          ),
        );
        return;
      case "jsonRows": {
        if (used !== null) demand.set(rel.id, used);
        const width = rel.input.output.length - 1;
        visit(
          rel.input,
          used === null ? null : new Set([...[...used].filter((index) => index < width), width]),
        );
        return;
      }
      default:
        if ("input" in rel) visit(rel.input, null);
        if ("inputs" in rel) for (const input of rel.inputs) visit(input, null);
        if ("left" in rel) visit(rel.left, null);
        if ("right" in rel) visit(rel.right, null);
        if ("outer" in rel) visit(rel.outer, null);
        if ("inner" in rel) visit(rel.inner, null);
        if ("base" in rel) visit(rel.base, null);
        if ("step" in rel) visit(rel.step, null);
    }
  };
  visit(root, null);
  return demand;
}

export interface JsonRowsOptions {
  /** Lends the memory of a member that does not fit; absent only while a plan is measured. */
  readonly grant?: Grant;
  readonly signal?: AbortSignal;
  readonly stopped?: () => boolean;
  readonly rowsNeeded?: () => number;
  /** The output columns read above (`jsonRowsDemand`), or undefined for all of them. */
  readonly demand?: ReadonlySet<number> | undefined;
}

/** One produced column: its values so far and which are not NULL. */
class Produced {
  readonly #arena: OutputArena;
  readonly #validity: Validity;
  readonly #shifted: Validity;
  #values: VarlenBuilder;
  #nulls = false;
  constructor(
    readonly type: PhysicalType,
    arena: OutputArena,
  ) {
    this.#arena = arena;
    this.#validity = arena.validity();
    this.#shifted = arena.validity();
    this.#values = new VarlenBuilder(arena.capacity, arena.charge, BYTES);
  }
  /** Whether it took the value; if not, its batch is full or its memory was refused. */
  add(bytes: Uint8Array, start: number, end: number): boolean {
    const row = this.#values.rows;
    if (this.#values.appendBytes(bytes, start, end) !== "ok") return false;
    setValidity(this.#validity, row, true);
    return true;
  }
  addNull(): boolean {
    const row = this.#values.rows;
    if (this.#values.appendEmpty() !== "ok") return false;
    setValidity(this.#validity, row, false);
    this.#nulls = true;
    return true;
  }
  truncate(rows: number): void {
    this.#values.truncate(rows);
  }
  /** Rows `from … from + count` as a vector, valid until the next `reset`. */
  vector(from: number, count: number): FlatVector {
    const data = this.#values.data();
    let validity: Validity | null = null;
    if (this.#nulls) {
      validity = from === 0 ? this.#validity : this.#shifted;
      if (from > 0)
        for (let row = 0; row < count; row++)
          setValidity(validity, row, validAt(this.#validity, from + row));
    }
    return {
      form: "flat",
      type: this.type,
      length: count,
      validity,
      data: { ...data, offsets: data.offsets.subarray(from, from + count + 1) },
    };
  }
  /** Starts the next batch; with `shrink`, also gives back everything past the minimum. */
  reset(shrink = false): void {
    this.#nulls = false;
    if (!shrink) {
      this.#values.reset();
      return;
    }
    this.#values.close();
    this.#values = new VarlenBuilder(this.#arena.capacity, this.#arena.charge, BYTES);
  }
  close(): void {
    this.#values.close();
  }
}

/** The document kind the function takes, or its error (22023, as PostgreSQL words it). */
function check(rel: JsonRows, binary: boolean, kind: number): void {
  const wanted = rel.rows === "elements" ? OPEN_ARRAY : OPEN_OBJECT;
  if (kind === wanted) return;
  const found = kind === OPEN_ARRAY ? "an array" : kind === OPEN_OBJECT ? "an object" : "a scalar";
  throw jsonError(
    rel.rows === "elements"
      ? binary
        ? `cannot extract elements from ${found}`
        : kind === OPEN_OBJECT
          ? `cannot call json_array_elements${rel.text ? "_text" : ""} on a non-array`
          : `cannot call json_array_elements${rel.text ? "_text" : ""} on a scalar`
      : rel.rows === "keys"
        ? `cannot call ${binary ? "jsonb_object_keys" : "json_object_keys"} on ${found}`
        : binary
          ? `cannot call jsonb_each${rel.text ? "_text" : ""} on a non-object`
          : kind === OPEN_ARRAY
            ? "cannot deconstruct an array as an object"
            : "cannot deconstruct a scalar",
    "22023",
  );
}

export class JsonRowsOperator implements Operator {
  readonly #slice = new Slice(YIELD_INTERVAL_MS);
  readonly #walk = new JsonWalk();
  readonly #carried: ColumnStore;
  /** Input columns the store copies, in order; the others are read by nobody. */
  readonly #copied: readonly number[];
  readonly #width: number;
  readonly #produced: readonly Produced[];
  /** For each output row, the input row it came from. */
  readonly #sources: Int32Array;
  readonly #ordinality: BigInt64Array | null;
  /** Which rows of an outer join have a position. */
  readonly #matched: Validity | null;
  readonly #nulls: ReadonlyArray<Vector | null>;
  readonly #types: readonly PhysicalType[];
  readonly #binary: boolean;
  #rows = 0;
  /** Rows that end the current output batch. */
  #limit = 1;
  #stack: Uint8Array;
  #scratch: Uint8Array = new Uint8Array(0);
  #batch: Batch | null = null;
  #loan: Loan | null = null;
  #pending: Promise<void> | null = null;
  #aborted = false;
  #reason: unknown;

  constructor(
    readonly rel: JsonRows,
    readonly arena: OutputArena,
    readonly downstream: Operator,
    readonly options: JsonRowsOptions,
  ) {
    const { capacity } = arena;
    this.#types = rel.output.map((column) => column.type);
    this.#width = rel.input.output.length - 1;
    const document = rel.input.output[this.#width]?.type;
    if (document?.kind !== "json") throw new TypeError("Expected a JSON document");
    this.#binary = document.binary;
    const read = (index: number): boolean => options.demand?.has(index) ?? true;
    const carried = this.#types.slice(0, this.#width);
    this.#copied = carried.flatMap((_, index) => (read(index) ? [index] : []));
    this.#carried = new ColumnStore(
      this.#copied.map((index) => this.#type(index)),
      arena.charge,
      { chunkRows: capacity, targetBytes: BYTES, varlenBytes: 64 },
    );
    if (this.#copied.length > 0) this.#carried.vectors();
    const values = rel.rows === "members" ? 2 : 1;
    this.#produced = this.#types
      .slice(this.#width, this.#width + values)
      .map((type) => new Produced(type, arena));
    this.#nulls = this.#types.map((type, index) =>
      index < this.#width && !read(index) ? nullConstant(type, capacity, arena.charge) : null,
    );
    arena.take(4 * capacity + STACK_BYTES + (rel.ordinality ? 8 * capacity : 0) + 4096);
    this.#sources = new Int32Array(capacity);
    this.#ordinality = rel.ordinality ? new BigInt64Array(capacity) : null;
    this.#matched = rel.ordinality && rel.keepEmpty ? arena.validity() : null;
    this.#stack = new Uint8Array(STACK_BYTES);
  }

  #type(index: number): PhysicalType {
    const type = this.#types[index];
    if (type === undefined) throw new RangeError(`No column ${String(index)}`);
    return type;
  }

  #check(): void {
    this.options.signal?.throwIfAborted();
    if (this.#aborted) throw this.#reason;
  }

  push(batch: Batch, transfer?: Transfer): PushResult {
    this.#check();
    this.#pending = null;
    this.#batch = batch;
    const end = (): void => {
      this.#batch = null;
      transfer?.release();
    };
    let running: void | Promise<void>;
    try {
      running = runSliced(this.#run(batch), this.#slice, () => this.#check());
    } catch (error) {
      end();
      throw error;
    }
    if (running === undefined) {
      end();
      return "ready";
    }
    this.#pending = running.finally(end);
    return "blocked";
  }

  *#run(batch: Batch): SlicedJob<void> {
    const documents = batch.columns[this.#width];
    if (documents === undefined) throw new TypeError("Missing JSON document column");
    const count = batch.selection?.count ?? batch.length;
    this.#limit = this.#wanted();
    for (let k = 0; k < count; k++) {
      if (this.options.stopped?.()) return;
      const row = batch.selection?.rows[k] ?? k;
      const members = isValidSlot(documents, row)
        ? yield* this.#expand(spanOf(documents, row), row)
        : 0;
      if (members === 0 && this.rel.keepEmpty) {
        while (!this.#produced.every((column) => column.addNull())) yield* this.#room(0, row);
        yield* this.#added(row, UNMATCHED);
      }
      if ((k & 63) === 63 && this.#slice.due()) yield;
    }
    // The batch's buffers are borrowed only until this returns.
    yield* this.#flush();
  }

  /** Adds a row for each member of one document; returns how many. */
  *#expand(document: JsonValueSpan, row: number): SlicedJob<number> {
    const { rel } = this;
    // PostgreSQL decodes the strings of a json document as it reads it, if the result is text.
    if (!this.#binary && (rel.text || rel.rows !== "elements")) yield* this.#validate(document);
    check(rel, this.#binary, kindAt(document));
    const walk = this.#walk;
    walk.open(document);
    let members = 0;
    while (walk.next()) {
      members++;
      while (!this.#member()) yield* this.#room(walk.end - walk.keyStart, row);
      if (yield* this.#added(row, members)) break;
    }
    return members;
  }

  /** Adds the current member's values, or none of them when one does not fit. */
  #member(): boolean {
    const { rel } = this;
    const { bytes, keyStart, keyEnd, start, end } = this.#walk;
    const [first, second] = this.#produced;
    if (first === undefined) throw new TypeError("Missing produced column");
    if (rel.rows !== "elements" && !this.#text(first, bytes, keyStart, keyEnd)) return false;
    if (rel.rows === "keys") return true;
    const column = second ?? first;
    if (!rel.text) return column.add(bytes, start, end);
    if (bytes[start] === NULL_BYTE) return column.addNull();
    return bytes[start] === QUOTE
      ? this.#text(column, bytes, start, end)
      : column.add(bytes, start, end);
  }

  /** Adds the text of the JSON string `start..end`. */
  #text(column: Produced, bytes: Uint8Array, start: number, end: number): boolean {
    if (indexWithin(bytes, BACKSLASH, start, end) < 0) return column.add(bytes, start + 1, end - 1);
    if (this.#scratch.length < end - start) {
      const size = Math.max(end - start, 256);
      if (!this.arena.charge.allocate(size)) return false;
      this.arena.charge.free(this.#scratch.length);
      this.#scratch = new Uint8Array(size);
    }
    return column.add(this.#scratch, 0, decodeJsonStringSync(bytes, start, end, this.#scratch));
  }

  /** Records one finished output row; true once nothing above needs more. */
  *#added(row: number, ordinal: number): SlicedJob<boolean> {
    if (this.#ordinality !== null) this.#ordinality[this.#rows] = BigInt(ordinal);
    this.#sources[this.#rows++] = row;
    if (this.#rows < this.#limit && this.#loan === null) return false;
    yield* this.#flush();
    if (this.#slice.due()) yield;
    return this.options.stopped?.() ?? false;
  }

  #wanted(): number {
    const { capacity } = this.arena;
    return Math.max(1, Math.min(capacity, this.options.rowsNeeded?.() ?? capacity));
  }

  *#validate(value: JsonValueSpan): SlicedJob<void> {
    while (!validateJsonSync(value.bytes, value.start, value.end, true, this.#stack)) {
      const size = 4 * this.#stack.length;
      while (!this.arena.charge.allocate(size)) yield* this.#room(size, null);
      this.arena.charge.free(this.#stack.length);
      this.#stack = new Uint8Array(size);
    }
  }

  /**
   * A value did not fit: delivers the finished rows, or with none held waits until this row's
   * values (`bytes` of the document) and its carried columns can be allocated together.
   */
  *#room(bytes: number, row: number | null): SlicedJob<void> {
    for (const column of this.#produced) column.truncate(this.#rows);
    if (this.#rows > 0) yield* this.#flush();
    else {
      // The member in its columns, whose buffers may round up to twice its size, and as decoded.
      const copies = 3 * bytes + 1024;
      yield* this.#borrow(copies + (row === null ? 0 : this.#carryNeed(row)));
    }
  }

  #carryNeed(row: number): number {
    return this.#copied.length === 0 ? 0 : this.#carried.appendNeed(this.#carriedColumns(), row);
  }

  *#borrow(bytes: number): SlicedJob<void> {
    const { grant } = this.options;
    if (grant === undefined || (this.#loan !== null && this.#loan.bytes >= bytes))
      throw new MemoryAdmissionError("JSON rows", bytes, 0);
    this.#repay();
    yield grant.borrow(bytes, this.options.signal).then((loan) => {
      this.#loan = loan;
    });
  }

  /** Gives back every byte past the operator's minimum, then the loan that covered them. */
  #repay(): void {
    if (this.#loan === null) return;
    for (const column of this.#produced) column.reset(true);
    this.#carried.reset(true);
    this.arena.charge.free(this.#scratch.length + this.#stack.length - STACK_BYTES);
    this.#scratch = new Uint8Array(0);
    this.#stack = new Uint8Array(STACK_BYTES);
    this.#loan.repay();
    this.#loan = null;
  }

  #carriedColumns(): Vector[] {
    return this.#copied.map((index) => {
      const vector = this.#batch?.columns[index];
      if (vector === undefined) throw new TypeError("Missing carried column");
      return vector;
    });
  }

  /** Delivers the finished rows, in as many batches as their carried columns need. */
  *#flush(): SlicedJob<void> {
    const rows = this.#rows;
    if (rows === 0) return;
    const carried = this.#carriedColumns();
    for (let from = 0; from < rows;) {
      let count = rows - from;
      if (carried.length > 0) {
        this.#carried.reset();
        while ((count = this.#carried.append(carried, this.#sources, from, rows - from)) === 0) {
          // The rows' values are held here, so a loan can only add to them.
          if (this.#loan !== null) throw new MemoryAdmissionError("JSON rows", 0, 0);
          yield* this.#borrow(this.#carryNeed(this.#sources[from] ?? 0));
        }
      }
      if (this.downstream.push(this.#output(from, count)) === "blocked")
        yield this.downstream.ready();
      from += count;
      if (this.options.stopped?.()) break;
    }
    this.#rows = 0;
    for (const column of this.#produced) column.reset();
    this.#repay();
    this.#limit = this.#wanted();
  }

  #output(from: number, count: number): Batch {
    const columns: Vector[] = [];
    const copied = this.#copied.length === 0 ? [] : this.#carried.vectors();
    let next = 0;
    for (let index = 0; index < this.#width; index++) {
      const vector = this.#nulls[index] ?? copied[next++];
      if (vector === undefined) throw new TypeError("Missing carried column");
      vector.length = count;
      columns.push(vector);
    }
    for (const column of this.#produced) columns.push(column.vector(from, count));
    if (this.#ordinality !== null) {
      const values = this.#ordinality.subarray(from, from + count);
      const validity = this.#matched;
      if (validity !== null)
        for (let row = 0; row < count; row++)
          setValidity(validity, row, values[row] !== BigInt(UNMATCHED));
      columns.push({
        form: "flat",
        type: this.#type(columns.length),
        length: count,
        validity,
        data: { layout: "int64", values: { repr: "int64", values } },
      });
    }
    return { columns, length: count, selection: null };
  }

  ready(): Promise<void> {
    return this.#pending ?? Promise.resolve();
  }

  finish(): MaybePromise<void> {
    this.#check();
    this.close();
    return this.downstream.finish();
  }

  #closed = false;
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#repay();
    this.#carried.close();
    for (const column of this.#produced) column.close();
    this.arena.charge.free(this.#scratch.length + this.#stack.length - STACK_BYTES);
    this.#scratch = new Uint8Array(0);
  }

  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#reason = reason;
    this.downstream.abort(reason);
  }

  get closed(): Promise<void> {
    return (this.#pending?.catch(() => undefined) ?? Promise.resolve()).then(() => this.close());
  }
}
