/**
 * The `input` relation (ir.ts): the rows of a client batch write (`insert`, `upsert`), read from
 * `ExecuteRequest.input` instead of storage. Each column converts to its table column's type by
 * the parameter binder's rules (exec/parameters.ts), the same conversion a parameterized INSERT
 * applies to `$n` in that column, so a batch accepts and refuses exactly what INSERT does: the
 * types it binds, the values it reads, and the SQLSTATE of each refusal. Everything after the
 * conversion (defaults, generated columns, CHECK, NOT NULL, keys, triggers, foreign keys) is the
 * INSERT plan itself (lower/modify.ts `lowerBatchWrite`).
 *
 * Batches hold at most `BATCH_ROWS` rows and about `BATCH_TARGET_BYTES` (one larger row alone).
 * Every buffer is charged to the operator's grant before it exists and freed when the next batch
 * is requested; an allocation the grant refuses waits for a progress loan (governor rule 5).
 * A source restarts at row 0 whenever it is instantiated, so a re-run input reads the same rows.
 */
import type { Rel } from "../ir/ir.js";
import type { Grant, Loan } from "../memory/governor.js";
import type { ByteCharge } from "../vector/varlen.js";
import { utf8Length, encodeUtf8Into } from "../utf8.js";
import type { PhysicalType } from "../types.js";
import {
  BATCH_ROWS,
  BATCH_TARGET_BYTES,
  type Batch,
  type FlatVector,
  type Int64Values,
} from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import { ParameterBindError, UnsupportedPlanError } from "./errors.js";
import type { ParameterValue } from "./executor.js";
import { bindParameter, checkParameterType, integerParameter } from "./parameters.js";
import type { BatchSource, Operator } from "./pipeline.js";
import { drive } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import type { MaybePromise } from "../access/key-index.js";

/**
 * One client column, `rows` slots (owner/frame.ts `WireInputColumn`). Typed arrays carry a
 * validity bitmap (bit `i % 32` of word `i >>> 5`, set = valid) or null for no nulls.
 */
export type InputColumn =
  | { readonly kind: "bool"; readonly values: Uint8Array; readonly validity: Uint32Array | null }
  | { readonly kind: "i32"; readonly values: Int32Array; readonly validity: Uint32Array | null }
  | { readonly kind: "f64"; readonly values: Float64Array; readonly validity: Uint32Array | null }
  | { readonly kind: "i64"; readonly values: BigInt64Array; readonly validity: Uint32Array | null }
  | {
      readonly kind: "utf8";
      readonly bytes: Uint8Array;
      readonly offsets: Int32Array;
      readonly validity: Uint32Array | null;
    }
  | { readonly kind: "values"; readonly values: readonly ParameterValue[] };

/** The rows an `input` relation reads: `columns` parallel to the relation's output. */
export interface InputRows {
  readonly rows: number;
  readonly columns: readonly InputColumn[];
}

/** Throws `TypeError` unless every column has `rows` slots (a protocol error, not a SQL one). */
export function checkInputRows(input: InputRows, width: number): void {
  if (!Number.isSafeInteger(input.rows) || input.rows < 0)
    throw new TypeError("Batch row count must be a non-negative integer");
  if (input.columns.length !== width)
    throw new TypeError("Batch columns do not match the named columns");
  for (const column of input.columns) {
    const length =
      column.kind === "utf8"
        ? column.offsets.length - 1
        : column.kind === "values"
          ? column.values.length
          : column.values.length;
    if (length !== input.rows) throw new TypeError("Input columns have different lengths");
    if (
      column.kind !== "values" &&
      column.validity !== null &&
      column.validity.length < Math.ceil(input.rows / 32)
    )
      throw new TypeError("Input validity is too short");
  }
}

const decoder = new TextDecoder("utf-8", { fatal: true });

/** Row `r` of `column` as the value a parameter would carry. */
function valueAt(column: InputColumn, r: number): ParameterValue | undefined {
  if (column.kind === "values") return column.values[r];
  if (column.validity !== null && ((column.validity[r >>> 5] ?? 0) & (1 << (r & 31))) === 0)
    return null;
  switch (column.kind) {
    case "bool":
      return column.values[r] !== 0;
    case "i32":
    case "f64":
      return column.values[r];
    case "i64":
      return column.values[r];
    case "utf8":
      return decoder.decode(
        column.bytes.subarray(column.offsets[r] ?? 0, column.offsets[r + 1] ?? 0),
      );
  }
}

type Conversion = "bool" | "integer" | "float64" | "text" | "bound";

function conversionOf(type: PhysicalType): Conversion {
  switch (type.kind) {
    case "bool":
      return "bool";
    case "int32":
    case "int64":
      return "integer";
    case "float64":
      return "float64";
    case "text":
      return "text";
    default:
      // Every other bindable type converts value by value through the binder itself.
      return "bound";
  }
}

/** Bytes one row of `type` adds to a batch, beyond varlen payload. */
function slotBytes(type: PhysicalType): number {
  switch (conversionOf(type)) {
    case "bool":
      return 1;
    case "integer":
      return type.kind === "int32" ? 4 : 8;
    case "float64":
      return 8;
    case "text":
      return 4;
    case "bound":
      // A ColumnStore slot: decimal coefficients and scale, int64 lanes, varlen offsets.
      return 16;
  }
}

/** Payload bytes row `r` may add to a batch (exact for strings; an upper bound otherwise). */
function payloadBytes(value: ParameterValue | undefined): number {
  if (typeof value === "string") return utf8Length(value);
  if (value instanceof Uint8Array) return value.byteLength;
  if (typeof value === "bigint") return 16 + Math.ceil(value.toString(16).length / 2);
  return 0;
}

/** The binder's refusal, named by input column and row rather than `$n`. */
function refusal(
  error: ParameterBindError,
  name: string,
  column: number,
  row: number,
): ParameterBindError;
function refusal(error: unknown, name: string, column: number, row: number): unknown;
function refusal(error: unknown, name: string, column: number, row: number): unknown {
  if (!(error instanceof ParameterBindError)) return error;
  const detail = error.message.replace(/^\$\d+: /u, "");
  return new ParameterBindError(
    `column "${name}", row ${String(row + 1)}: ${detail}`,
    column,
    error.sqlState as "22023" | "22003" | "22P02" | "22021",
  );
}

/** PostgreSQL checks a parameter's encoding before its type reads it (22021). */
function encodingRefusal(name: string, c: number, r: number): ParameterBindError {
  return refusal(
    new ParameterBindError('invalid byte sequence for encoding "UTF8": 0x00', c, "22021"),
    name,
    c,
    r,
  );
}

/**
 * The first value of rows `[start, end)` a parameterized INSERT of them refuses, named by column
 * and row, or null. The binder checks every value's presence and encoding before it converts any
 * (exec/parameters.ts `prepareParameters`), then converts them in slot order. `charge` meters the
 * binder's transient bytes for one value at a time; null leaves them unmetered.
 */
export function inputRefusal(
  input: InputRows,
  types: readonly PhysicalType[],
  names: readonly string[],
  start = 0,
  end = input.rows,
  charge: ByteCharge | null = null,
): unknown {
  const width = types.length;
  const sized = inputSizingRefusal(input, names, start, end);
  if (sized !== null) return sized;
  for (let r = start; r < end; r++)
    for (let c = 0; c < width; c++) {
      const column = input.columns[c],
        type = types[c];
      if (column === undefined || type === undefined) continue;
      const scratchCharge = scratch(charge, true);
      try {
        bindParameter(type, valueAt(column, r) ?? null, c, scratchCharge);
      } catch (refused) {
        if (refused instanceof ParameterBindError) return refusal(refused, names[c] ?? "", c, r);
        throw refused;
      } finally {
        scratchCharge.release();
      }
    }
  return null;
}

/**
 * The first value of rows `[start, end)` that a parameterized INSERT refuses while it sizes its
 * parameters, before it converts any of them or runs (exec/parameters.ts `prepareParameters`): a
 * missing value (22023) or a zero byte in text (22021). Null when every value passes.
 */
export function inputSizingRefusal(
  input: InputRows,
  names: readonly string[],
  start = 0,
  end = input.rows,
): ParameterBindError | null {
  for (const column of input.columns)
    if (column.kind === "utf8" && column.bytes.includes(0))
      return scanSizing(input, names, start, end);
    else if (
      column.kind === "values" &&
      column.values.some(
        (value: ParameterValue | undefined) =>
          value === undefined || (typeof value === "string" && value.includes("\0")),
      )
    )
      return scanSizing(input, names, start, end);
  return null;
}

function scanSizing(
  input: InputRows,
  names: readonly string[],
  start: number,
  end: number,
): ParameterBindError | null {
  const width = input.columns.length;
  for (let r = start; r < end; r++)
    for (let c = 0; c < width; c++) {
      const column = input.columns[c];
      const value = column === undefined ? null : valueAt(column, r);
      if (value === undefined)
        return refusal(
          new ParameterBindError(`$${String(c + 1)}: undefined is not a value`, c),
          names[c] ?? "",
          c,
          r,
        );
      if (typeof value === "string" && value.includes("\0"))
        return encodingRefusal(names[c] ?? "", c, r);
    }
  return null;
}

/** Bytes the largest input row brings (`ExecuteRequest.input`), memoized per request input. */
const largestRows = new WeakMap<InputRows, number>();

/**
 * The largest row's bytes, for the execution's reservation: it funds a step of one such row as a
 * parameter of that size would (exec/run.ts `largestSlot`).
 */
export function largestInputRow(input: InputRows): number {
  const known = largestRows.get(input);
  if (known !== undefined) return known;
  let largest = 0;
  for (let r = 0; r < input.rows; r++) {
    let row = 0;
    for (const column of input.columns)
      row +=
        16 +
        (column.kind === "values"
          ? payloadBytes(column.values[r])
          : column.kind === "utf8"
            ? (column.offsets[r + 1] ?? 0) - (column.offsets[r] ?? 0)
            : 0);
    largest = Math.max(largest, row);
  }
  largestRows.set(input, largest);
  return largest;
}

const ROW_VALIDITY = 1 / 8;

/**
 * The `input` operator: its prepare-time admission and its runtime source. `fixed` registers the
 * admission; `instantiate` admits it and builds the source; `counted` records its rows.
 */
export function inputRecipe(
  rel: Extract<Rel, { op: "input" }>,
  fixed: (rel: Rel, minimum: number) => void,
  instantiate: <T>(
    runtime: QueryRuntime,
    rel: Rel,
    input: readonly PhysicalType[],
    minimum: number,
    capacity: number,
    setup: (context: unknown, grant: Grant) => T,
    use: (value: T) => MaybePromise<void>,
  ) => MaybePromise<void>,
  counted: (runtime: QueryRuntime, rel: Rel, sink: Operator) => Operator,
): (
  runtime: QueryRuntime,
  sink: Operator,
  stops: ReadonlyArray<() => boolean>,
) => MaybePromise<void> {
  const types = rel.output.map((column) => column.type);
  types.forEach((type, c) => {
    try {
      checkParameterType(type);
    } catch {
      throw new UnsupportedPlanError(
        `batch input into the ${type.kind} column "${rel.output[c]?.name ?? ""}" (INSERT refuses a ${type.kind} parameter too)`,
        { construct: "input" },
      );
    }
  });
  const varlen = types.some((type) => {
    const conversion = conversionOf(type);
    return conversion === "text" || conversion === "bound";
  });
  const rowBytes = types.reduce((sum, type) => sum + slotBytes(type) + ROW_VALIDITY, 0);
  const minimum = Math.ceil(
    varlen ? BATCH_TARGET_BYTES + BATCH_ROWS * 4 : BATCH_ROWS * Math.max(1, rowBytes),
  );
  fixed(rel, minimum);
  return (runtime, downstream, stops) =>
    instantiate(
      runtime,
      rel,
      [],
      minimum,
      BATCH_ROWS,
      (_context, grant) => grant,
      (grant) => {
        const input = runtime.request.input;
        if (input === undefined) throw new TypeError("An input relation needs the request's rows");
        checkInputRows(input, types.length);
        const source = new InputSource(
          input,
          types,
          rel.output.map((column) => column.name),
          grant,
          runtime.signal,
          () => stops.some((stop) => stop()),
        );
        runtime.onAbort(() => source.abort());
        runtime.dispose(() => source.close());
        runtime.pipeline();
        return drive(source, counted(runtime, rel, downstream), runtime.signal);
      },
    );
}

/** A batch allocation the grant refused: the batch is rebuilt under a progress loan. */
class Refused {
  readonly refused = true;
}
const REFUSED = new Refused();

class InputSource implements BatchSource {
  #at = 0;
  #charged = 0;
  #loan: Loan | null = null;
  #stores: ColumnStore[] = [];
  #closed = false;

  constructor(
    readonly input: InputRows,
    readonly types: readonly PhysicalType[],
    readonly names: readonly string[],
    readonly grant: Grant,
    readonly signal: AbortSignal,
    readonly stopped: () => boolean,
  ) {}

  next(): MaybePromise<{ batch: Batch } | null> {
    this.#release();
    if (this.#closed || this.#at >= this.input.rows || this.stopped()) return null;
    if (this.#at === 0) {
      // INSERT sizes every parameter before it converts one (exec/parameters.ts).
      const refused = inputSizingRefusal(this.input, this.names);
      if (refused !== null) throw refused;
    }
    const start = this.#at,
      { rows, bytes } = this.#batchFrom(start);
    const batch = this.#build(start, rows);
    if (!(batch instanceof Refused)) return batch;
    // The grant refused part of this batch: one progress loan for all of it (governor rule 5),
    // then the same rows again. A loan larger than the execution's progress lane is refused
    // with the governor's own error.
    this.#release();
    return this.grant.borrow(bytes + 64 * 1024, this.signal).then((loan) => {
      this.#loan = loan;
      const retried = this.#build(start, rows);
      if (retried instanceof Refused)
        throw new RangeError("A progress loan did not cover its batch");
      return retried;
    });
  }

  abort(): void {
    this.close();
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#release();
  }

  #build(start: number, rows: number): { batch: Batch } | Refused {
    const columns: FlatVector[] = [];
    try {
      for (let c = 0; c < this.types.length; c++) {
        const built = this.#column(c, start, rows);
        if (built instanceof Refused) return REFUSED;
        columns.push(built);
      }
    } catch (error) {
      throw this.#first(error, start, rows);
    }
    this.#at = start + rows;
    return { batch: { length: rows, columns, selection: null } };
  }

  /**
   * The refusal INSERT reports for these rows. Columns convert one after another; the binder
   * takes a parameterized INSERT's values in slot order (row by row), so when a batch fails its
   * values are checked again in that order (`inputRefusal`) and the batch names the same value.
   */
  #first(error: unknown, start: number, rows: number): unknown {
    if (!(error instanceof ParameterBindError)) return error;
    return (
      inputRefusal(this.input, this.types, this.names, start, start + rows, this.grant) ?? error
    );
  }

  #encoding(c: number, r: number): ParameterBindError {
    return encodingRefusal(this.names[c] ?? "", c, r);
  }

  /** Rows of the batch starting at `start` (up to `BATCH_ROWS` and the byte target), and its bytes. */
  #batchFrom(start: number): { rows: number; bytes: number } {
    const end = Math.min(this.input.rows, start + BATCH_ROWS);
    const fixed = this.types.reduce((sum, type) => sum + slotBytes(type) + ROW_VALIDITY, 0);
    const payload = this.input.columns.map((column, c) => {
      const conversion = conversionOf(this.types[c] ?? { kind: "text" });
      return conversion === "text" || conversion === "bound" ? column : null;
    });
    if (payload.every((column) => column === null))
      return { rows: end - start, bytes: Math.ceil((end - start) * fixed) };
    let bytes = 0;
    for (let r = start; r < end; r++) {
      let row = fixed;
      for (const column of payload) if (column !== null) row += payloadBytes(valueAt(column, r));
      if (r > start && bytes + row > BATCH_TARGET_BYTES) return { rows: r - start, bytes };
      bytes += row;
    }
    return { rows: end - start, bytes: Math.ceil(bytes) };
  }

  #charge(bytes: number): boolean {
    if (!this.grant.allocate(bytes)) return false;
    this.#charged += bytes;
    return true;
  }

  #release(): void {
    for (const store of this.#stores.splice(0)) store.close();
    if (this.#charged > 0) this.grant.free(this.#charged);
    this.#charged = 0;
    this.#loan?.repay();
    this.#loan = null;
  }

  #column(c: number, start: number, rows: number): FlatVector | Refused {
    const type = this.types[c],
      column = this.input.columns[c];
    if (type === undefined || column === undefined) throw new TypeError("Missing input column");
    const conversion = conversionOf(type);
    if (conversion === "bound") return this.#bound(c, type, column, start, rows);
    let bytes = 4 * ((rows + 31) >>> 5);
    let textBytes = 0;
    if (conversion === "text") {
      for (let r = start; r < start + rows; r++) {
        const value = valueAt(column, r);
        if (value === undefined) throw this.#undefined(c, r);
        if (value !== null) textBytes += utf8Length(this.#text(c, value, r));
      }
      bytes += textBytes + 4 * (rows + 1);
    } else bytes += rows * slotBytes(type);
    if (!this.#charge(bytes)) return REFUSED;
    return this.#fill(c, type, conversion, column, start, rows, textBytes);
  }

  /** What the binder answers for a missing value (22023), named by column and row. */
  #undefined(c: number, r: number): ParameterBindError {
    return refusal(
      new ParameterBindError(`$${String(c + 1)}: undefined is not a value`, c),
      this.names[c] ?? "",
      c,
      r,
    );
  }

  /** A text column's value: strings as they are, numbers, bigints and booleans as their text. */
  #text(c: number, value: Exclude<ParameterValue, null>, r: number): string {
    if (typeof value === "string") {
      if (value.includes("\0")) throw this.#encoding(c, r);
      return value;
    }
    if (typeof value === "number" || typeof value === "bigint" || typeof value === "boolean")
      return String(value);
    // The binder's refusal for anything else (22023).
    return this.#bindRefusal(c, value, r);
  }

  #bindRefusal(c: number, value: ParameterValue, r: number): never {
    const type = this.types[c] ?? { kind: "text" };
    let error: unknown = new TypeError("A value the binder accepted was refused here");
    try {
      const charge = scratch(this.grant, true);
      try {
        bindParameter(type, value, c, charge);
      } finally {
        charge.release();
      }
    } catch (refused) {
      error = refused;
    }
    throw refusal(error, this.names[c] ?? "", c, r);
  }

  #fill(
    c: number,
    type: PhysicalType,
    conversion: Exclude<Conversion, "bound">,
    column: InputColumn,
    start: number,
    rows: number,
    textBytes: number,
  ): FlatVector {
    const validity = new Uint32Array((rows + 31) >>> 5);
    let nulls = false;
    const valid = (
      k: number,
      value: ParameterValue | undefined,
    ): value is Exclude<ParameterValue, null> => {
      if (value === undefined) throw this.#undefined(c, start + k);
      if (value === null) {
        nulls = true;
        return false;
      }
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
      return true;
    };
    const vector = (data: FlatVector["data"]): FlatVector => ({
      form: "flat",
      type,
      length: rows,
      validity: nulls ? validity : null,
      data,
    });
    switch (conversion) {
      case "bool": {
        const values = new Uint8Array(rows);
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (!valid(k, value)) continue;
          if (typeof value === "boolean") values[k] = value ? 1 : 0;
          else this.#bindRefusal(c, value, start + k);
        }
        return vector({ layout: "bool", values });
      }
      case "float64": {
        if (column.kind === "f64" && column.validity === null)
          return vector({
            layout: "f64",
            values: column.values.slice(start, start + rows),
          });
        const values = new Float64Array(rows);
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (!valid(k, value)) continue;
          values[k] =
            typeof value === "number" ? value : this.#boundNumber(c, type, value, start + k);
        }
        return vector({ layout: "f64", values });
      }
      case "integer": {
        const integer = type as Extract<PhysicalType, { kind: "int32" | "int64" }>;
        const min =
          integer.kind === "int64"
            ? Number.MIN_SAFE_INTEGER
            : integer.bits === 16
              ? -32768
              : -2147483648;
        const max =
          integer.kind === "int64"
            ? Number.MAX_SAFE_INTEGER
            : integer.bits === 16
              ? 32767
              : 2147483647;
        if (integer.kind === "int32") {
          if (column.kind === "i32" && column.validity === null && integer.bits !== 16)
            return vector({ layout: "i32", values: column.values.slice(start, start + rows) });
          const values = new Int32Array(rows);
          for (let k = 0; k < rows; k++) {
            const value = valueAt(column, start + k);
            if (!valid(k, value)) continue;
            values[k] =
              typeof value === "number" && Number.isInteger(value) && value >= min && value <= max
                ? value
                : Number(this.#integer(c, integer, value, start + k));
          }
          return vector({ layout: "i32", values });
        }
        if (column.kind === "i64" && column.validity === null)
          return vector({
            layout: "int64",
            values: { repr: "int64", values: column.values.slice(start, start + rows) },
          });
        // Safe lanes until a value needs all 64 bits, then exact words for the whole batch.
        let lane: Int64Values = { repr: "safe", values: new Float64Array(rows) };
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (!valid(k, value)) continue;
          const exact =
            typeof value === "number" && Number.isSafeInteger(value)
              ? value
              : this.#integer(c, integer, value, start + k);
          if (lane.repr === "safe" && typeof exact === "bigint" && (exact < min || exact > max)) {
            const words = new BigInt64Array(rows);
            for (let j = 0; j < k; j++) words[j] = BigInt(lane.values[j] ?? 0);
            lane = { repr: "int64", values: words };
          }
          if (lane.repr === "safe") lane.values[k] = Number(exact);
          else lane.values[k] = BigInt(exact);
        }
        return vector({ layout: "int64", values: lane });
      }
      case "text": {
        const bytes = new Uint8Array(textBytes);
        const offsets = new Int32Array(rows + 1);
        let used = 0;
        for (let k = 0; k < rows; k++) {
          const value = valueAt(column, start + k);
          if (valid(k, value)) {
            const text = this.#text(c, value, start + k);
            used += encodeUtf8Into(text, bytes.subarray(used));
          }
          offsets[k + 1] = used;
        }
        return vector({ layout: "varlen", bytes, offsets });
      }
    }
  }

  #integer(
    c: number,
    type: Extract<PhysicalType, { kind: "int32" | "int64" }>,
    value: Exclude<ParameterValue, null>,
    r: number,
  ): bigint {
    try {
      if (typeof value === "string" && value.includes("\0")) throw this.#encoding(c, r);
      return integerParameter(type, value, c);
    } catch (error) {
      throw refusal(error, this.names[c] ?? "", c, r);
    }
  }

  /** A float64 slot's value from anything but a number: the binder's own conversion. */
  #boundNumber(c: number, type: PhysicalType, value: ParameterValue, r: number): number {
    // A float64 slot binds no buffer past its eight bytes: the charge never refuses for it.
    const charge = scratch(this.grant, true);
    try {
      const bound = bindParameter(type, value, c, charge);
      const data = bound.data;
      if (data.layout !== "f64") throw new TypeError("A float64 slot bound to another layout");
      return data.values[0] ?? 0;
    } catch (error) {
      throw refusal(error, this.names[c] ?? "", c, r);
    } finally {
      charge.release();
    }
  }

  /** Any other bindable type: the binder converts each value, a store collects them. */
  #bound(
    c: number,
    type: PhysicalType,
    column: InputColumn,
    start: number,
    rows: number,
  ): FlatVector | Refused {
    let chunkRows = 32;
    while (chunkRows < rows) chunkRows *= 2;
    const store = new ColumnStore([type], this.grant, { chunkRows });
    this.#stores.push(store);
    for (let k = 0; k < rows; k++) {
      const r = start + k,
        value = valueAt(column, r);
      if (value === undefined) throw this.#undefined(c, r);
      const charge = scratch(this.grant);
      try {
        const bound = bindParameter(type, value, c, charge);
        if (store.append([bound], null, 0, 1) === 0) return REFUSED;
      } catch (error) {
        if (charge.refused) return REFUSED;
        throw refusal(error, this.names[c] ?? "", c, r);
      } finally {
        charge.release();
      }
    }
    const vector = store.vectors()[0];
    if (vector === undefined) throw new TypeError("An input store has no column");
    return vector;
  }
}

/**
 * The binder's temporary bytes for one value, charged to the grant while the value is converted
 * and freed right after it is copied (`bindParameter`'s contract). `refused` records that the
 * grant refused them. A `lenient` charge (the refusal path only, `#first`) lets the binder finish
 * one batch's values past a refusal: transient bytes bounded by the batch, freed at once.
 */
function scratch(
  grant: ByteCharge | null,
  lenient = false,
): {
  refused: boolean;
  allocate(bytes: number): boolean;
  free(bytes: number): void;
  release(): void;
} {
  let held = 0,
    outside = 0;
  return {
    refused: false,
    allocate(bytes) {
      if (grant === null || grant.allocate(bytes)) {
        held += bytes;
        return true;
      }
      this.refused = true;
      if (!lenient) return false;
      outside += bytes;
      return true;
    },
    free(bytes) {
      const fromOutside = Math.min(bytes, outside);
      outside -= fromOutside;
      if (bytes > fromOutside) grant?.free(bytes - fromOutside);
      held -= bytes - fromOutside;
    },
    release() {
      if (held > 0) grant?.free(held);
      held = 0;
      outside = 0;
    },
  };
}
