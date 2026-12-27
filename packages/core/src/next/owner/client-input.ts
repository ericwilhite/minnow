/** Input shape conversion only. SQL types are bound and validated by the owner. */
import { ParameterBindError } from "../exec/errors.js";
import { encodeUtf8Into, utf8Length } from "../utf8.js";
import { decodeUtf8 } from "../vector/varlen.js";
import type { WriteInput, ColumnarInput, Param, ValidityBytes } from "./api.js";
import type { WireInputColumn } from "./frame.js";
import { refuseSharedView } from "./local-clone.js";

/** Row count at or above which plain row-object and plain columnar batches pack homogeneous columns into typed buffers. */
export const COLUMNAR_PACK_THRESHOLD = 64;

const INT32_MAX_BYTES = 0x7fffffff;

/** The rows or columns of a batch write do not have a shape the write can take (08P01). */
const inputError = (message: string) => new ParameterBindError(message, null);
const mismatchedColumns = () =>
  inputError(
    "Batch rows must name the same columns; omit a column in every row to use its default",
  );
const missingRow = () => inputError("A batch row must be an object of column values, not null");
const undefinedCell = () =>
  inputError("An input cell cannot be undefined; use null or omit its column");

export interface PreparedWriteColumns {
  readonly names: string[];
  readonly columns: WireInputColumn[];
  readonly rowCount: number;
  /**
   * Freshly allocated ArrayBuffers created by `writeColumns` that can be transferred zero-copy.
   * NEVER contains caller-supplied typed-array buffers.
   */
  readonly transfer: ArrayBuffer[];
}

type Row = Readonly<Record<string, Param>>;

/** Whether a page added an enumerable property to `Object.prototype`: `for…in` then lists it. */
function objectPrototypeEnumerates(): boolean {
  for (const _ in Object.prototype) return true;
  return false;
}

/** Refuses a row whose own enumerable properties are not exactly `names`, in any order. */
function checkRowShape(row: Row, names: readonly string[]): void {
  if (
    Object.keys(row).length !== names.length ||
    !names.every((name) => Object.prototype.propertyIsEnumerable.call(row, name))
  )
    throw mismatchedColumns();
}

/** `(value | 0) === value` is also true of -0, which an Int32Array would store as 0. */
const isInt32 = (value: number): boolean => (value | 0) === value && (value !== 0 || 1 / value > 0);
const isInt64 = (value: bigint): boolean => BigInt.asIntN(64, value) === value;
/** The time of a plain, valid Date; NaN for anything else. */
const plainTime = (value: Param): number =>
  value instanceof Date && Object.getPrototypeOf(value) === Date.prototype ? value.getTime() : NaN;

/** The buffer a column that starts with `cell` packs into; "values" when it packs into none. */
function kindOf(cell: Param): WireInputColumn["kind"] {
  switch (typeof cell) {
    case "number":
      return isInt32(cell) ? "i32" : "f64";
    case "string":
      return "utf8";
    case "boolean":
      return "bool";
    case "bigint":
      return isInt64(cell) ? "i64" : "values";
    default:
      return Number.isFinite(plainTime(cell)) ? "date_ms" : "values";
  }
}

/** Validity of `rowCount` cells of which those before `row` are set. */
function firstValid(rowCount: number, row: number): Uint32Array<ArrayBuffer> {
  const validity = new Uint32Array(Math.ceil(rowCount / 32));
  validity.fill(0xffffffff, 0, row >>> 5);
  if ((row & 31) !== 0) validity[row >>> 5] = (1 << (row & 31)) - 1;
  return validity;
}

/** Rows read, then packed, at a time: a tight loop per column over memory that stays cached. */
const BLOCK_ROWS = 1024;

/**
 * One column of cells, written in row order. While every cell that is not NULL has the type of the
 * first one, the cells go into one typed buffer; the first that differs turns the column back into
 * plain values. A column of NULLs alone stays plain, so every SQL type accepts it.
 */
class ColumnWriter {
  /** null until the first cell that is not NULL. */
  kind: WireInputColumn["kind"] | null = null;
  /** The cells of a "values" column, the offsets of a "utf8" one, else the typed cells. */
  #cells: Param[] | Int32Array | Float64Array | Uint8Array | BigInt64Array = [];
  /** Set bits are the cells that are not NULL; null while there is no NULL. */
  #validity: Uint32Array<ArrayBuffer> | null = null;
  #bytes = new Uint8Array(0);
  #end = 0;
  readonly #rowCount: number;

  constructor(rowCount: number) {
    this.#rowCount = rowCount;
  }

  /** Writes the rows `from … to`; `source` holds row `r` at `r - shift`. */
  write(source: readonly Param[], shift: number, from: number, to: number): void {
    if (this.kind !== "values") this.#mark(source, shift, from, to);
    for (let row = from; ;) {
      row = this.#fill(source, shift, row, to);
      if (row === to) return;
      this.#retype(row, source[row - shift] as Param);
    }
  }

  #mark(source: readonly Param[], shift: number, from: number, to: number): void {
    let row = from;
    if (this.#validity === null) {
      while (row < to && source[row - shift] !== null) row++;
      if (row === to) return;
      this.#validity = firstValid(this.#rowCount, row);
    }
    const validity = this.#validity;
    for (; row < to; row++)
      if (source[row - shift] !== null)
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
  }

  /** Writes rows while their cells have the column's kind; the first row it did not write. */
  #fill(source: readonly Param[], shift: number, from: number, to: number): number {
    let row = from;
    switch (this.kind) {
      case null:
        while (row < to && source[row - shift] === null) row++;
        return row;
      case "i32": {
        const cells = this.#cells as Int32Array;
        for (; row < to; row++) {
          const cell = source[row - shift];
          if (cell === null) continue;
          if (typeof cell !== "number" || !isInt32(cell)) return row;
          cells[row] = cell;
        }
        return row;
      }
      case "f64": {
        const cells = this.#cells as Float64Array;
        for (; row < to; row++) {
          const cell = source[row - shift];
          if (cell === null) continue;
          if (typeof cell !== "number") return row;
          cells[row] = cell;
        }
        return row;
      }
      case "bool": {
        const cells = this.#cells as Uint8Array;
        for (; row < to; row++) {
          const cell = source[row - shift];
          if (cell === null) continue;
          if (typeof cell !== "boolean") return row;
          cells[row] = cell ? 1 : 0;
        }
        return row;
      }
      case "i64": {
        const cells = this.#cells as BigInt64Array;
        for (; row < to; row++) {
          const cell = source[row - shift];
          if (cell === null) continue;
          if (typeof cell !== "bigint" || !isInt64(cell)) return row;
          cells[row] = cell;
        }
        return row;
      }
      case "date_ms": {
        const cells = this.#cells as Float64Array;
        for (; row < to; row++) {
          const cell = source[row - shift] as Param;
          if (cell === null) continue;
          const time = plainTime(cell);
          if (!Number.isFinite(time)) return row;
          cells[row] = time;
        }
        return row;
      }
      case "utf8": {
        const offsets = this.#cells as Int32Array;
        for (; row < to; row++) {
          const cell = source[row - shift];
          if (cell !== null && (typeof cell !== "string" || !this.#append(cell))) return row;
          offsets[row + 1] = this.#end;
        }
        return row;
      }
      case "values": {
        const cells = this.#cells as Param[];
        for (; row < to; row++) cells[row] = source[row - shift] as Param;
        return row;
      }
    }
  }

  /** Appends UTF-8, ASCII without a measuring pass; false when 32-bit offsets cannot reach it. */
  #append(text: string): boolean {
    const start = this.#end;
    const length = text.length;
    if (start + length > this.#bytes.length && !this.#grow(start + length)) return false;
    const bytes = this.#bytes;
    let at = 0;
    for (; at < length; at++) {
      const code = text.charCodeAt(at);
      if (code >= 0x80) break;
      bytes[start + at] = code;
    }
    if (at < length) {
      at = utf8Length(text);
      if (start + at > bytes.length && !this.#grow(start + at)) return false;
      at = encodeUtf8Into(text, this.#bytes.subarray(start), at);
    }
    this.#end = start + at;
    return true;
  }

  #grow(needed: number): boolean {
    if (needed > INT32_MAX_BYTES) return false;
    const old = this.#bytes;
    this.#bytes = new Uint8Array(Math.min(INT32_MAX_BYTES, Math.max(needed, old.length * 2)));
    this.#bytes.set(old);
    return true;
  }

  /** `cell` of `row` does not fit the column so far: gives the column a kind that takes it. */
  #retype(row: number, cell: Param): void {
    const rowCount = this.#rowCount;
    const from = this.kind;
    const kind =
      from === null ? kindOf(cell) : from === "i32" && typeof cell === "number" ? "f64" : "values";
    if (kind === "values") {
      const values = new Array<Param>(rowCount);
      for (let r = 0; r < row; r++) values[r] = this.#read(r);
      this.#cells = values;
    } else if (kind === "utf8") {
      this.#cells = new Int32Array(rowCount + 1);
      this.#bytes = new Uint8Array(Math.min(1 << 20, Math.max(256, rowCount * 16)));
    } else if (kind === "i32") this.#cells = new Int32Array(rowCount);
    else if (kind === "bool") this.#cells = new Uint8Array(rowCount);
    else if (kind === "i64") this.#cells = new BigInt64Array(rowCount);
    else {
      const wide = new Float64Array(rowCount);
      if (from !== null) wide.set((this.#cells as Int32Array).subarray(0, row));
      this.#cells = wide;
    }
    this.kind = kind;
  }

  /** A cell written before, as the value it was. */
  #read(row: number): Param {
    const kind = this.kind;
    const validity = this.#validity;
    if (
      kind === null ||
      (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0)
    )
      return null;
    if (kind === "utf8")
      return decodeUtf8(
        { layout: "varlen", bytes: this.#bytes, offsets: this.#cells as Int32Array },
        row,
      );
    const cell = this.#cells[row] ?? null;
    return kind === "bool" ? cell === 1 : kind === "date_ms" ? new Date(cell as number) : cell;
  }

  finish(transfer: ArrayBuffer[]): WireInputColumn {
    const kind = this.kind;
    if (kind === null)
      return { kind: "values", values: new Array<Param>(this.#rowCount).fill(null) };
    if (kind === "values") return { kind, values: this.#cells as Param[] };
    const validity = this.#validity;
    if (validity !== null) transfer.push(validity.buffer);
    const values = this.#cells as Float64Array<ArrayBuffer>;
    transfer.push(values.buffer);
    if (kind !== "utf8") return { kind, values, validity } as WireInputColumn;
    const bytes = this.#end === this.#bytes.length ? this.#bytes : this.#bytes.slice(0, this.#end);
    transfer.push(bytes.buffer);
    return { kind, bytes, offsets: this.#cells as Int32Array, validity };
  }
}

/**
 * Reads the rows `from … to` into one array per name, and whether a cell was undefined. Every cell
 * is read once: a getter cannot show one value to the checks and another to the encoder.
 */
function readRows(
  rows: readonly Row[],
  names: readonly string[],
  from: number,
  to: number,
  columns: readonly Param[][],
): boolean {
  const colCount = names.length;
  const plainPrototype = objectPrototypeEnumerates() ? null : Object.prototype;
  let missingCell = false;
  for (let r = from; r < to; r++) {
    const row = rows[r] as Row | null | undefined;
    if (row === null || row === undefined) throw missingRow();
    const prototype: unknown = Object.getPrototypeOf(row);
    let at = 0;
    let inOrder = prototype === null || prototype === plainPrototype;
    if (inOrder)
      for (const key in row) {
        if (key !== names[at]) {
          inOrder = false;
          break;
        }
        const cell = row[key];
        if (cell === undefined) missingCell = true;
        (columns[at++] as Array<Param | undefined>)[r - from] = cell;
      }
    if (inOrder && at === colCount) continue;
    checkRowShape(row, names);
    for (; at < colCount; at++) {
      const cell = row[names[at] ?? ""];
      if (cell === undefined) missingCell = true;
      (columns[at] as Array<Param | undefined>)[r - from] = cell;
    }
  }
  return missingCell;
}

/** Row objects as columns: packed from `COLUMNAR_PACK_THRESHOLD` rows on, else plain values. */
function writeRows(
  rows: readonly Row[],
  names: readonly string[],
  transfer: ArrayBuffer[],
): WireInputColumn[] {
  const rowCount = rows.length;
  const block = names.map(() => new Array<Param>(Math.min(rowCount, BLOCK_ROWS)));
  const writers =
    rowCount < COLUMNAR_PACK_THRESHOLD ? null : names.map(() => new ColumnWriter(rowCount));
  let missingCell = false;
  for (let from = 0; from < rowCount; from += BLOCK_ROWS) {
    const to = Math.min(rowCount, from + BLOCK_ROWS);
    if (readRows(rows, names, from, to, block)) missingCell = true;
    if (!missingCell)
      writers?.forEach((writer, at) => writer.write(block[at] as readonly Param[], from, from, to));
  }
  // A row of the wrong shape is refused before an undefined cell of any row.
  if (missingCell) throw undefinedCell();
  return writers === null
    ? block.map((values) => ({ kind: "values", values }))
    : writers.map((writer) => writer.finish(transfer));
}

/** A plain array of cells: packed from `COLUMNAR_PACK_THRESHOLD` rows on, else as it is. */
function writeArray(cells: readonly Param[], transfer: ArrayBuffer[]): WireInputColumn {
  const rowCount = cells.length;
  const plain: WireInputColumn = { kind: "values", values: cells };
  if (rowCount < COLUMNAR_PACK_THRESHOLD) return plain;
  const writer = new ColumnWriter(rowCount);
  for (let from = 0; from < rowCount; from += BLOCK_ROWS) {
    writer.write(cells, 0, from, Math.min(rowCount, from + BLOCK_ROWS));
    if (writer.kind === "values") return plain;
  }
  return writer.finish(transfer);
}

export function writeColumns(input: WriteInput): PreparedWriteColumns {
  const transfer: ArrayBuffer[] = [];
  if (Array.isArray(input)) {
    const rows = input as readonly Row[];
    const rowCount = rows.length;
    if (rowCount === 0) return { names: [], columns: [], rowCount: 0, transfer: [] };
    const first: unknown = rows[0];
    if (first === null || first === undefined) throw missingRow();
    const names = Object.keys(first);
    const columns = writeRows(rows, names, transfer);
    return { names, rowCount, columns, transfer };
  }

  // Every property of the caller's columnar input is read exactly once, here, and only the values
  // read are checked and encoded: a getter or an inherited property cannot pass one buffer to the
  // checks and another to the encoder. Shared memory is refused in what was read, as every capture
  // path refuses it (local-clone.ts): the validity mask is repacked below and never reaches
  // `localClone`, so its check must be here, on the very view the repack reads.
  const columns = (input as ColumnarInput).columns;
  const names = Object.keys(columns);
  type ReadColumn =
    | { readonly array: readonly Param[] }
    | {
        readonly array: null;
        readonly values: Float64Array | Int32Array | BigInt64Array;
        readonly mask: ValidityBytes | null;
      };
  const read: ReadColumn[] = [];
  let rowCount: number | null = null;
  for (const name of names) {
    const column: unknown = columns[name];
    if (column === undefined) throw inputError("Missing input column");
    refuseSharedView(column);
    if (Array.isArray(column)) {
      rowCount ??= column.length;
      if (rowCount !== column.length) throw inputError("Input columns have different lengths");
      read.push({ array: column as readonly Param[] });
      continue;
    }
    if (typeof column !== "object" || column === null) throw inputError("Unsupported column input");
    const nullable = !ArrayBuffer.isView(column) && "validity" in column;
    const values: unknown = nullable ? (column as { values?: unknown }).values : column;
    const mask: unknown = nullable ? (column as { validity?: unknown }).validity : null;
    refuseSharedView(values);
    refuseSharedView(mask);
    if (!(
      values instanceof Float64Array ||
      values instanceof Int32Array ||
      values instanceof BigInt64Array
    )) {
      throw inputError("Unsupported column input");
    }
    rowCount ??= values.length;
    if (rowCount !== values.length) throw inputError("Input columns have different lengths");
    const validity = mask as ValidityBytes | null;
    if (validity !== null && validity.length < Math.ceil(values.length / 8)) {
      throw inputError("Input validity is too short");
    }
    read.push({ array: null, values, mask: validity });
  }

  const resolvedRowCount = rowCount ?? 0;
  const encoded: WireInputColumn[] = [];
  for (const column of read) {
    if (column.array !== null) {
      encoded.push(writeArray(column.array, transfer));
      continue;
    }
    const { values, mask } = column;
    let validity: Uint32Array<ArrayBuffer> | null = null;
    if (mask !== null) {
      validity = new Uint32Array(Math.ceil(values.length / 32));
      for (let i = 0; i < values.length; i++) {
        if (((mask[i >>> 3] ?? 0) & (1 << (i & 7))) !== 0) {
          validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
        }
      }
      // Only the freshly converted Uint32Array validity buffer is transferable; NEVER the caller's values or mask.
      transfer.push(validity.buffer);
    }
    if (values instanceof Float64Array) encoded.push({ kind: "f64", values, validity });
    else if (values instanceof Int32Array) encoded.push({ kind: "i32", values, validity });
    else encoded.push({ kind: "i64", values, validity });
  }
  return { names, columns: encoded, rowCount: resolvedRowCount, transfer };
}
