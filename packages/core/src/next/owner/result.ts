/** Canonical client Result over transferred frames. Nothing decodes until requested. */
import { markMinnowError, type MinnowError } from "../../minnow-error.js";
import type { ColumnView, Result, ResultColumn, Row, Value } from "./api.js";
import { resultColumn } from "./api.js";
import { StreamDictionaries, type FramePayload, type WireVector, type WireFlat } from "./frame.js";
import {
  countsAffectedRows,
  ProtocolError,
  type WireColumnMeta,
  type StatementSummary,
} from "./protocol.js";
import { decodeFlat, missingField, scalarValue, required } from "./result-values.js";
import { columnView, concatFlatColumns, materialize, valid, type Slot } from "./result-columns.js";
/** Cached public `ResultColumn` projection per shared `WireColumnMeta[]` (e.g. client column cache). */
const cachedColumns = new WeakMap<readonly WireColumnMeta[], readonly ResultColumn[]>();
function publicColumns(meta: readonly WireColumnMeta[]): readonly ResultColumn[] {
  let columns = cachedColumns.get(meta);
  if (columns === undefined) {
    for (const column of meta)
      if (column.type.kind === "locator")
        throw new ProtocolError("A row locator is internal and never a result column");
    columns = meta.map(resultColumn);
    cachedColumns.set(meta, columns);
  }
  return columns;
}
export interface ResultInput {
  readonly columns: readonly WireColumnMeta[];
  readonly frames: readonly FramePayload[];
  readonly summary: StatementSummary;
  /** Already-applied stream dictionary state (cursor chunks may start after sequence zero). */
  readonly dictionaries?: StreamDictionaries;
}
export function decodeResult<TRow = Row>(input: ResultInput): Result<TRow> {
  return new NativeResult<TRow>(input);
}
/** Internal bounded positional decoder, for previews and adapters. No public Result/API
 * addition: only canonical Results carry the private frame/cache implementation. */
export function resultCell(result: Result, row: number, ordinal: number): Value {
  if (!(result instanceof NativeResult)) throw new TypeError("Expected a canonical Result");
  return result.cell(row, ordinal);
}
const NULL_SLOT: Slot = {
  flat: {
    form: "flat",
    length: 1,
    validity: Uint32Array.of(0),
    data: { layout: "bool", values: new Uint8Array(0) },
  },
  row: 0,
};
/** An own, enumerable data property, as an object literal would make it. Plain assignment is that
 * for every name but `__proto__`, whose assignment would set the prototype instead. */
export function setField(row: Record<string, Value>, name: string, value: Value): void {
  if (name === "__proto__")
    Object.defineProperty(row, name, {
      value,
      enumerable: true,
      writable: true,
      configurable: true,
    });
  else row[name] = value;
}
/** Rows wider than this start from a template (`rowTemplate`). */
const WIDE_ROW = 16;
/**
 * A row with every column present and null, to copy and fill. V8 turns an object that gets more
 * than about 16 computed names one by one into a hash table of 50 bytes a cell; a copy of the
 * template keeps them in slots of 8. The copy has the same own properties in the same order.
 */
function rowTemplate(names: readonly string[]): Record<string, Value> {
  return Object.fromEntries(names.map((name) => [name, null]));
}
/** Makes empty rows for `names`, to fill with `setField` in that order. */
export function rowMaker(names: readonly string[]): () => Record<string, Value> {
  if (names.length <= WIDE_ROW) return () => ({});
  const template = rowTemplate(names);
  return () => ({ ...template });
}
/** A duplicate label cannot select a unique positional column. Constructed locally, never owner-sent. */
export class AmbiguousResultColumnError extends TypeError implements MinnowError {
  static {
    markMinnowError(this);
  }
  readonly code = "MINNOW_AMBIGUOUS_RESULT_COLUMN";
  override readonly name = "AmbiguousResultColumnError";
  constructor(readonly columnName: string) {
    super(`Result column ${JSON.stringify(columnName)} is ambiguous; use a column ordinal`);
  }
}
class NativeResult<TRow> implements Result<TRow> {
  readonly columns;
  readonly command;
  readonly affectedRows;
  readonly replayed;
  readonly rowCount;
  readonly #frames;
  readonly #meta;
  #dictionaries: StreamDictionaries | null;
  readonly #ends: number[] = [];
  #names: Map<string, number> | null = null;
  #views: Map<number, ColumnView> | null = null;
  #chunks: Map<number, readonly ColumnView[]> | null = null;
  #values: Map<number, Value[]> | null = null;
  #completeValues: Set<number> | null = null;
  #entries: Map<number, WeakMap<WireFlat, Map<number, Value>>> | null = null;
  readonly #rows: TRow[] = [];
  #dictionaryViews: Map<number, WireFlat> | null = null;
  #tuples: Value[][] | null = null;
  #rowsComplete = false;
  #template: Record<string, Value> | null = null;
  constructor(input: ResultInput) {
    this.columns = publicColumns(input.columns);
    this.#frames = input.frames;
    this.#meta = input.columns;
    this.command = input.summary.command;
    this.replayed = input.summary.replayed;
    this.affectedRows =
      countsAffectedRows(this.command) ||
      (this.command === "SELECT" && input.columns.length === 0 && input.summary.rowCount !== null)
        ? input.summary.rowCount
        : null;
    this.#dictionaries = input.dictionaries ?? null;
    const expectedColumns = this.columns.length;
    let count = 0;
    for (let f = 0; f < this.#frames.length; f++) {
      const frame = required(this.#frames[f]);
      if (input.dictionaries === undefined) {
        if (this.#dictionaries !== null || frame.dictionaries.length > 0) {
          this.#dictionaries ??= new StreamDictionaries(f);
          this.#dictionaries.apply(frame);
        } else if (frame.sequence !== f) {
          throw new RangeError(`Frame ${String(frame.sequence)} arrived, expected ${String(f)}`);
        }
      }
      if (frame.columns.length !== expectedColumns)
        throw new ProtocolError("Result frame disagrees with its column metadata");
      for (let c = 0; c < expectedColumns; c++)
        if (frame.columns[c]?.length !== frame.rowCount)
          throw new ProtocolError("Result frame disagrees with its column metadata");
      count += frame.rowCount;
      this.#ends.push(count);
    }
    this.rowCount = count;
  }
  #dicts(): StreamDictionaries {
    return (this.#dictionaries ??= new StreamDictionaries());
  }
  #index(column: string | number): number {
    let index: number | undefined;
    if (typeof column === "string") {
      let names = this.#names;
      if (names === null) {
        names = new Map<string, number>();
        for (let i = 0; i < this.#meta.length; i++) {
          const name = required(this.#meta[i]).name;
          names.set(name, names.has(name) ? -1 : i);
        }
        this.#names = names;
      }
      index = names.get(column);
      if (index === -1) throw new AmbiguousResultColumnError(column);
    } else index = column;
    if (
      index === undefined ||
      !Number.isInteger(index) ||
      index < 0 ||
      index >= this.columns.length
    )
      throw new RangeError(`Unknown result column ${String(column)}`);
    return index;
  }
  #slot(column: WireVector, row: number): Slot {
    if (column.form === "constant") return { flat: column.value, row: 0 };
    if (column.form === "flat") return { flat: column, row };
    if (
      column.validity !== null &&
      ((required(column.validity[row >>> 5]) >>> (row & 31)) & 1) === 0
    )
      return NULL_SLOT;
    const { entries, index } = this.#dicts().locate(column.dictionary, required(column.codes[row]));
    return { flat: entries, row: index };
  }
  #locate(row: number): {
    frame: FramePayload;
    row: number;
  } {
    if (!Number.isInteger(row) || row < 0 || row >= this.rowCount)
      throw new RangeError(`Unknown result row ${String(row)}`);
    let low = 0,
      high = this.#ends.length;
    while (low < high) {
      const middle = (low + high) >>> 1;
      if (required(this.#ends[middle]) <= row) low = middle + 1;
      else high = middle;
    }
    return {
      frame: required(this.#frames[low]),
      row: row - (low === 0 ? 0 : required(this.#ends[low - 1])),
    };
  }
  columnChunks(column: string | number): readonly ColumnView[] {
    const index = this.#index(column),
      existing = this.#chunks?.get(index);
    if (existing) return existing;
    const type = required(this.#meta[index]).type;
    const chunks = this.#frames.map((frame) => {
      const vector = required(frame.columns[index]);
      if (
        vector.form === "dictionary" &&
        ["text", "json", "enum", "bytes", "array"].includes(type.kind)
      ) {
        const dictViews = (this.#dictionaryViews ??= new Map<number, WireFlat>());
        let dictionary = dictViews.get(vector.dictionary);
        if (!dictionary) {
          const dicts = this.#dicts();
          dictionary = materialize(type, dicts.size(vector.dictionary), (code) => {
            const entry = dicts.locate(vector.dictionary, code);
            return { flat: entry.entries, row: entry.index };
          });
          dictViews.set(vector.dictionary, dictionary);
        }
        if (dictionary.data.layout !== "varlen")
          throw new ProtocolError("Expected a variable-width dictionary");
        return {
          kind: type.kind as "text" | "json" | "enum" | "bytes" | "array",
          encoding: "dictionary" as const,
          codes: vector.codes,
          dictionary: dictionary.data,
          validity:
            vector.validity === null
              ? null
              : new Uint8Array(
                  vector.validity.buffer,
                  vector.validity.byteOffset,
                  vector.validity.byteLength,
                ),
        };
      }
      const flat =
        vector.form === "flat"
          ? vector
          : materialize(type, frame.rowCount, (row) => this.#slot(vector, row));
      return columnView(type, flat);
    });
    (this.#chunks ??= new Map<number, readonly ColumnView[]>()).set(index, chunks);
    return chunks;
  }
  column(column: string | number): ColumnView {
    const index = this.#index(column),
      existing = this.#views?.get(index);
    if (existing) return existing;
    const type = required(this.#meta[index]).type;
    let view: ColumnView;
    if (this.#frames.length === 1) {
      view = required(this.columnChunks(index)[0]);
    } else {
      let allFlat = this.#frames.length > 0;
      const flats: Array<{ readonly flat: WireFlat; readonly rows: number }> = [];
      for (const frame of this.#frames) {
        const vector = required(frame.columns[index]);
        if (vector.form !== "flat") {
          allFlat = false;
          break;
        }
        flats.push({ flat: vector, rows: frame.rowCount });
      }
      const fast = allFlat ? concatFlatColumns(type, this.rowCount, flats) : null;
      if (fast !== null) {
        view = columnView(type, fast);
      } else {
        let frameIndex = 0;
        let frameStart = 0;
        view = columnView(
          type,
          materialize(type, this.rowCount, (row) => {
            if (row < frameStart) {
              frameIndex = 0;
              frameStart = 0;
            }
            while (
              frameIndex < this.#frames.length &&
              row >= frameStart + required(this.#frames[frameIndex]).rowCount
            ) {
              frameStart += required(this.#frames[frameIndex]).rowCount;
              frameIndex++;
            }
            const frame = required(this.#frames[frameIndex]);
            return this.#slot(required(frame.columns[index]), row - frameStart);
          }),
        );
      }
    }
    (this.#views ??= new Map<number, ColumnView>()).set(index, view);
    return view;
  }
  #value(column: number, index: number, vector: WireVector, row: number): Value {
    const valueMap = (this.#values ??= new Map<number, Value[]>());
    let values = valueMap.get(column);
    if (values === undefined) {
      values = [];
      valueMap.set(column, values);
    }
    if (Object.hasOwn(values, index)) return values[index] ?? null;
    const slot = this.#slot(vector, row);
    let value: Value = null;
    if (valid(slot.flat, slot.row)) {
      if (vector.form === "flat")
        value = scalarValue(required(this.#meta[column]), slot.flat.data, slot.row);
      else {
        // Decode one entry once, including row(i)-before-values() access. All expansions
        // and row/tuple projections retain references to that same payload.
        const entryMap = (this.#entries ??= new Map<
          number,
          WeakMap<WireFlat, Map<number, Value>>
        >());
        let entries = entryMap.get(column);
        if (entries === undefined) {
          entries = new WeakMap<WireFlat, Map<number, Value>>();
          entryMap.set(column, entries);
        }
        let decoded = entries.get(slot.flat);
        if (decoded === undefined) {
          decoded = new Map<number, Value>();
          entries.set(slot.flat, decoded);
        }
        if (!decoded.has(slot.row))
          decoded.set(
            slot.row,
            scalarValue(required(this.#meta[column]), slot.flat.data, slot.row),
          );
        value = required(decoded.get(slot.row));
      }
    }
    values[index] = value;
    return value;
  }
  cell(row: number, ordinal: number): Value {
    const column = this.#index(ordinal),
      at = this.#locate(row);
    return this.#value(column, row, required(at.frame.columns[column]), at.row);
  }
  values(column: string | number): Value[] {
    const index = this.#index(column);
    const complete = (this.#completeValues ??= new Set<number>());
    const valueMap = (this.#values ??= new Map<number, Value[]>());
    if (!complete.has(index)) {
      const started = valueMap.get(index);
      if (started === undefined) {
        // Nothing of this column decoded yet: decode whole frames at a time.
        valueMap.set(index, this.#decodeColumn(index));
      } else {
        let offset = 0;
        for (const frame of this.#frames) {
          const vector = required(frame.columns[index]);
          for (let row = 0; row < frame.rowCount; row++)
            this.#value(index, offset + row, vector, row);
          offset += frame.rowCount;
        }
      }
      complete.add(index);
    }
    let values = valueMap.get(index);
    if (values === undefined) {
      values = [];
      valueMap.set(index, values);
    }
    return values;
  }
  /** One whole column, decoded frame by frame. Flat vectors take the bulk decoder; a constant is
   * decoded once and shared by every row; dictionary entries decode each used code once into a
   * dense cache (sharing the same object references as `#value`) and scatter by code. */
  #decodeColumn(index: number): Value[] {
    const meta = required(this.#meta[index]);
    const out: Value[] = new Array<Value>(this.rowCount);
    const pending: Value[] = [];
    // `#value` reads and writes the column's array in the map; give it this one.
    (this.#values ??= new Map<number, Value[]>()).set(index, pending);
    let offset = 0;
    for (const frame of this.#frames) {
      const vector = required(frame.columns[index]);
      const n = frame.rowCount;
      if (vector.form === "flat") decodeFlat(meta, vector.data, vector.validity, n, out, offset);
      else if (vector.form === "constant") {
        const shared = n === 0 ? null : this.#value(index, offset, vector, 0);
        for (let row = 0; row < n; row++) out[offset + row] = shared;
      } else if (n > 0) {
        const dicts = this.#dicts();
        const dictId = vector.dictionary;
        const dictSize = dicts.size(dictId);
        const codes = vector.codes;
        const validity = vector.validity;
        if (n > codes.length || (validity !== null && (n - 1) >>> 5 >= validity.length)) {
          throw missingField();
        }
        const entryMap = (this.#entries ??= new Map<
          number,
          WeakMap<WireFlat, Map<number, Value>>
        >());
        let entries = entryMap.get(index);
        if (entries === undefined) {
          entries = new WeakMap<WireFlat, Map<number, Value>>();
          entryMap.set(index, entries);
        }
        const byCode: Array<Value | undefined> = new Array<Value | undefined>(dictSize);
        const resolveCode = (code: number): Value => {
          const cached = byCode[code];
          if (cached !== undefined) return cached;
          const loc = dicts.locate(dictId, code);
          let val: Value = null;
          if (valid(loc.entries, loc.index)) {
            let decoded = entries.get(loc.entries);
            if (decoded === undefined) {
              decoded = new Map<number, Value>();
              entries.set(loc.entries, decoded);
            }
            if (!decoded.has(loc.index)) {
              decoded.set(loc.index, scalarValue(meta, loc.entries.data, loc.index));
            }
            val = required(decoded.get(loc.index));
          }
          byCode[code] = val;
          return val;
        };
        if (validity === null) {
          for (let row = 0; row < n; row++) {
            const code = codes[row] ?? 0;
            out[offset + row] = byCode[code] !== undefined ? byCode[code] : resolveCode(code);
          }
        } else {
          for (let row = 0; row < n; row++) {
            if ((((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) {
              out[offset + row] = null;
            } else {
              const code = codes[row] ?? 0;
              out[offset + row] = byCode[code] !== undefined ? byCode[code] : resolveCode(code);
            }
          }
        }
      }
      offset += n;
    }
    return out;
  }
  row(index: number): TRow {
    const at = this.#locate(index); // Validate even when no columns exist.
    if (Object.hasOwn(this.#rows, index)) return required(this.#rows[index]);
    const columns = this.columns;
    const row: Record<string, Value> =
      columns.length > WIDE_ROW
        ? { ...(this.#template ??= rowTemplate(columns.map((column) => column.name))) }
        : {};
    for (let k = 0; k < columns.length; k++)
      setField(
        row,
        required(columns[k]).name,
        this.#value(k, index, required(at.frame.columns[k]), at.row),
      );
    this.#rows[index] = row as TRow;
    return row as TRow;
  }
  rows(): TRow[] {
    if (this.#rowsComplete) return this.#rows;
    const width = this.columns.length;
    const names = new Array<string>(width);
    const columns = new Array<Value[]>(width);
    let hasProto = false;
    for (let k = 0; k < width; k++) {
      const name = required(this.columns[k]).name;
      names[k] = name;
      if (name === "__proto__") hasProto = true;
      columns[k] = this.values(k);
    }
    const rows = this.#rows;
    const rowCount = this.rowCount;
    if (rows.length === 0 && !hasProto) {
      rows.length = rowCount;
      /* eslint-disable @typescript-eslint/non-nullable-type-assertion-style */
      if (width === 1) {
        const n0 = names[0] as string;
        const c0 = columns[0] as Value[];
        for (let i = 0; i < rowCount; i++) {
          const row = {} as Record<string, Value>;
          row[n0] = c0[i] ?? null;
          rows[i] = row as TRow;
        }
      } else if (width === 2) {
        const n0 = names[0] as string;
        const n1 = names[1] as string;
        const c0 = columns[0] as Value[];
        const c1 = columns[1] as Value[];
        for (let i = 0; i < rowCount; i++) {
          const row = {} as Record<string, Value>;
          row[n0] = c0[i] ?? null;
          row[n1] = c1[i] ?? null;
          rows[i] = row as TRow;
        }
      } else if (width === 3) {
        const n0 = names[0] as string;
        const n1 = names[1] as string;
        const n2 = names[2] as string;
        const c0 = columns[0] as Value[];
        const c1 = columns[1] as Value[];
        const c2 = columns[2] as Value[];
        for (let i = 0; i < rowCount; i++) {
          const row = {} as Record<string, Value>;
          row[n0] = c0[i] ?? null;
          row[n1] = c1[i] ?? null;
          row[n2] = c2[i] ?? null;
          rows[i] = row as TRow;
        }
      } else if (width === 4) {
        const n0 = names[0] as string;
        const n1 = names[1] as string;
        const n2 = names[2] as string;
        const n3 = names[3] as string;
        const c0 = columns[0] as Value[];
        const c1 = columns[1] as Value[];
        const c2 = columns[2] as Value[];
        const c3 = columns[3] as Value[];
        for (let i = 0; i < rowCount; i++) {
          const row = {} as Record<string, Value>;
          row[n0] = c0[i] ?? null;
          row[n1] = c1[i] ?? null;
          row[n2] = c2[i] ?? null;
          row[n3] = c3[i] ?? null;
          rows[i] = row as TRow;
        }
      } else {
        const template = width > WIDE_ROW ? (this.#template ??= rowTemplate(names)) : null;
        for (let i = 0; i < rowCount; i++) {
          const row: Record<string, Value> = template === null ? {} : { ...template };
          for (let k = 0; k < width; k++)
            row[names[k] as string] = (columns[k] as Value[])[i] as Value;
          rows[i] = row as TRow;
        }
      }
      /* eslint-enable @typescript-eslint/non-nullable-type-assertion-style */
    } else {
      const newRow = rowMaker(names);
      for (let i = 0; i < rowCount; i++) {
        if (Object.hasOwn(rows, i)) continue;
        const row = newRow();
        for (let k = 0; k < width; k++) setField(row, names[k] ?? "", columns[k]?.[i] ?? null);
        rows[i] = row as TRow;
      }
    }
    this.#rowsComplete = true;
    return rows;
  }
  tuples(): Value[][] {
    if (this.#tuples !== null) return this.#tuples;
    const columns = this.columns.map((_, k) => this.values(k));
    const tuples = new Array<Value[]>(this.rowCount);
    for (let i = 0; i < this.rowCount; i++) {
      const tuple = new Array<Value>(columns.length);
      for (let k = 0; k < columns.length; k++) tuple[k] = required(columns[k])[i] ?? null;
      tuples[i] = tuple;
    }
    return (this.#tuples = tuples);
  }
  *[Symbol.iterator](): Iterator<TRow> {
    for (let row = 0; row < this.rowCount; row++) yield this.row(row);
  }
}
