/**
 * The rows of one live delivery for a store that shows the last one. Rows that stayed the same are
 * found in the encoded frames and kept; only the others are decoded, one by one, or the whole
 * result at once when they are many.
 */
import type { PhysicalType } from "../types.js";
import type { ClientResult } from "./client.js";
import { LiveRowComparer, sameLiveColumns } from "../live/equal.js";
import {
  liveValueBytes,
  sameLiveValue,
  type Charge,
  type DeliveredValues,
  type LiveRowSource,
} from "../live/rows.js";
import { liveCellBytes, type LiveResultBytes } from "./live-bytes.js";
import { decodeResult, resultCell, rowMaker, setField } from "./result.js";
import type { Result, Value } from "./api.js";

/** The last delivery a store installed, and the rows it made of it, in the same order. */
export interface InstalledRows<R> {
  readonly input: ClientResult;
  readonly rows: readonly R[];
}
interface Field {
  readonly name: string;
  /** Its last column: of two columns with one name the later one gives the value. */
  readonly at: number;
  readonly type: PhysicalType;
  readonly binary: boolean;
  /** Text that rows of this delivery share, counted once. Null when each row has its own value. */
  readonly counted: Set<string> | null;
}
/** Text of this many characters may point into a longer string (V8). */
const SLICED_TEXT = 13;
/** A place in a list of decoded cells or rows. */
const PLACE = 24;
/** Decode the whole result once this many rows, and this share of them, had to be decoded. */
const FEW_ROWS = 8;
const FEW_SHARE = 16;

/** A binary value with a buffer of its own, not a view into the frame it came in. */
function ownBinary(value: Value): Value {
  if (value instanceof Uint8Array) return value.slice();
  return Array.isArray(value) ? value.map(ownBinary) : value;
}

/** Whether a value may lie in storage that other rows use too. */
const isShared = (value: Value): boolean =>
  typeof value === "string"
    ? value.length >= SLICED_TEXT
    : typeof value === "object" && value !== null;

interface NewRow<R> {
  readonly fields: Record<string, Value>;
  readonly index: number;
  readonly last: R | undefined;
}

export class DeliveredRows<R extends object> implements LiveRowSource<R> {
  readonly length: number;
  readonly rowBytes: number;
  readonly #fields: readonly Field[];
  readonly #binary: readonly Field[];
  readonly #ordinals: readonly number[];
  readonly #key: Field | undefined;
  readonly #newRow: () => Record<string, Value>;
  readonly #compare: LiveRowComparer | null = null;
  /** Rows of a first result or a reset, which are kept whole. */
  readonly #fresh: readonly R[] | null = null;
  /** Decodes single cells: their text has storage of its own. */
  readonly #cells: Result;
  /** Every row, once many had to be decoded. Their text shares storage. */
  #whole: ReadonlyArray<Record<string, Value>> | null = null;
  /** New rows, while no older row is kept: they may still take the text of `#whole`. */
  #new: Array<NewRow<R>> = [];
  /** Whether two rows the encoded comparison calls different can still have the same values. */
  readonly #doubtful: boolean;
  /** The key of the row last asked for. */
  #keyValue: Value = null;
  /** An older row is kept, or a new one took over values from one. */
  #kept = false;
  #rowKept = false;
  #made = 0;
  #values = 0;
  constructor(
    readonly input: ClientResult,
    readonly count: LiveResultBytes,
    readonly last: InstalledRows<R> | null,
    key: PropertyKey | null,
    readonly charge: Charge,
  ) {
    this.#cells = decodeResult(input);
    this.length = this.#cells.rowCount;
    this.rowBytes = count.row;
    const fields = new Map<string, Field>();
    for (const [at, { name, type }] of input.columns.entries())
      fields.set(name, {
        name,
        at,
        type,
        binary: type.kind === "bytes" || type.kind === "array",
        counted: input.frames.some((frame) => frame.columns[at]?.form !== "flat")
          ? new Set()
          : null,
      });
    this.#fields = [...fields.values()];
    this.#binary = this.#fields.filter(({ binary }) => binary);
    this.#ordinals = this.#fields.map(({ at }) => at);
    this.#key = key === null ? undefined : fields.get(String(key));
    this.#newRow = rowMaker(this.#fields.map(({ name }) => name));
    this.#doubtful = this.#fields.some(
      ({ type }) => type.kind === "decimal" || type.kind === "array",
    );
    if (last === null) {
      this.#chargeWhole();
      this.#fresh = decodeResult<R>(input).rows();
    } else if (sameLiveColumns(last.input, input))
      this.#compare = new LiveRowComparer(last.input, input);
  }
  #chargeWhole(): void {
    const { work, values, text } = this.count;
    this.charge(work + values + text + this.length * (this.rowBytes + PLACE));
  }
  key(index: number): unknown {
    if (this.#key === undefined) return undefined;
    const { name, at, type } = this.#key;
    const row = this.#fresh?.[index] ?? this.#lastRowWithCell(at, index);
    if (row === undefined) {
      this.#keyValue = resultCell(this.#cells, index, at);
      this.charge(PLACE + liveCellBytes(type, this.#keyValue));
    } else this.#keyValue = (row as Record<string, Value>)[name] ?? null;
    return this.#keyValue;
  }
  /** The row that was at `index`, when its cell at `at` is the same. */
  #lastRowWithCell(at: number, index: number): R | undefined {
    const row = this.last?.rows[index];
    return row !== undefined && this.#compare?.sameCell(at, index, index) === true
      ? row
      : undefined;
  }
  row(index: number, last: R | undefined, lastIndex: number): R {
    if (this.#fresh !== null) return this.#freshRow(this.#fresh, index);
    if (
      last !== undefined &&
      this.#compare !== null &&
      this.#compare.sameRow(this.#ordinals, lastIndex, index)
    )
      return this.#keepRow(last);
    const fields = this.#decodeMany()?.[index] ?? this.#decodeOne(index, last);
    if (
      last !== undefined &&
      (this.#compare === null || this.#doubtful) &&
      sameLiveValue(last, fields)
    )
      return this.#keepRow(last);
    if (this.#key !== undefined) {
      // The store's index holds the key, so it must not lie in storage that is given up later.
      const key = isShared(this.#keyValue)
        ? resultCell(this.#cells, index, this.#key.at)
        : this.#keyValue;
      setField(fields, this.#key.name, key);
      this.#add(this.#key, key);
    }
    const made = { fields, index, last };
    if (this.#whole !== null)
      if (this.#kept) this.#detach(made);
      else
        for (const { name } of this.#binary)
          setField(fields, name, ownBinary(fields[name] ?? null));
    if (!this.#rowKept) this.#new.push(made);
    return fields as unknown as R;
  }
  /** A row decoded cell by cell. */
  #decodeOne(index: number, last: R | undefined): Record<string, Value> {
    this.charge(this.rowBytes + PLACE * this.#fields.length);
    const before = last as Readonly<Record<string, Value>> | undefined;
    // With the same columns, a copy of the old row has every value that stayed the same.
    const copied = before !== undefined && this.#compare !== null;
    const fields = copied ? { ...before } : this.#newRow();
    for (const field of this.#fields) {
      if (field === this.#key) {
        // Before the row is compared with the old one, which may have had another key.
        setField(fields, field.name, this.#keyValue);
        continue;
      }
      const { name, at } = field;
      const value = resultCell(this.#cells, index, at);
      const old = before?.[name];
      if (old !== undefined && sameLiveValue(old, value)) {
        this.#kept = true;
        this.#addCopied(field, old);
        if (!copied) setField(fields, name, old);
      } else setField(fields, name, this.#own(field, value));
    }
    return fields;
  }
  #freshRow(rows: readonly R[], index: number): R {
    const row = rows[index];
    if (row === undefined) throw new TypeError("Sparse live result");
    const fields = row as unknown as Record<string, Value>;
    for (const { name } of this.#binary) setField(fields, name, ownBinary(fields[name] ?? null));
    return row;
  }
  /** All rows, or null while few had to be decoded. */
  #decodeMany(): ReadonlyArray<Record<string, Value>> | null {
    if (this.#whole !== null) return this.#whole;
    if (this.#made < FEW_ROWS || this.#made * FEW_SHARE < this.length) {
      this.#made++;
      return null;
    }
    this.#chargeWhole();
    const whole = decodeResult<Record<string, Value>>(this.input).rows();
    for (const { counted } of this.#fields) counted?.clear();
    if (!this.#rowKept) {
      // Every row changed so far. If that goes on, nothing older has to stay: not its text either.
      this.#kept = false;
      this.#values = 0;
      for (const { fields, index } of this.#new)
        for (const field of this.#fields) {
          const value = fields[field.name] ?? null;
          if (field === this.#key) this.#add(field, value);
          else if (isShared(value) && !field.binary)
            setField(fields, field.name, whole[index]?.[field.name] ?? null);
        }
    }
    return (this.#whole = whole);
  }
  #add(field: Field, value: Value): void {
    if (typeof value === "string" && field.counted !== null) {
      if (field.counted.has(value)) return;
      field.counted.add(value);
    }
    const bytes = liveCellBytes(field.type, value);
    if (bytes === 0) return;
    this.charge(bytes);
    this.#values += bytes;
  }
  /** A value of the old row: the new one has the same string or object, but its own number. */
  #addCopied(field: Field, value: Value): void {
    if (typeof value === "number") this.#add(field, value);
  }
  /** A value for one row alone. */
  #own(field: Field, value: Value): Value {
    const own = field.binary ? ownBinary(value) : value;
    this.#add(field, own);
    return own;
  }
  /**
   * Takes a row out of the storage that the text of its column shares, which would pile up beside
   * what older rows keep: each value from the old row, or decoded alone.
   */
  #detach({ fields, index, last }: NewRow<R>): void {
    const before = last as Readonly<Record<string, Value>> | undefined;
    for (const field of this.#fields) {
      if (field === this.#key) continue;
      const { name, at } = field;
      const value = fields[name] ?? null;
      const old = before?.[name];
      if (old !== undefined && sameLiveValue(old, value)) {
        this.#addCopied(field, old);
        setField(fields, name, old);
      } else
        setField(
          fields,
          name,
          this.#own(field, isShared(value) ? resultCell(this.#cells, index, at) : value),
        );
    }
  }
  #keepRow(row: R): R {
    if (this.#rowKept) return row;
    this.#rowKept = true;
    if (this.#whole !== null && !this.#kept) for (const made of this.#new) this.#detach(made);
    this.#kept = true;
    this.#new = [];
    return row;
  }
  measure(row: R): number {
    // A row from before a change of the columns may have others.
    if (this.#fresh === null && this.#compare === null) return liveValueBytes(row, true);
    let bytes = 0;
    for (const { name, type } of this.#fields)
      bytes += liveCellBytes(type, (row as Record<string, unknown>)[name]);
    return bytes;
  }
  finish(): DeliveredValues {
    const whole = this.#fresh !== null || (this.#whole !== null && !this.#kept);
    return {
      replaces: !this.#kept,
      sharedText: whole ? this.count.text : 0,
      values: this.#values + (whole ? this.count.values : 0),
    };
  }
}
