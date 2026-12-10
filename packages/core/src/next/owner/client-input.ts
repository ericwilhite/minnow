/** Input shape conversion only. SQL types are bound and validated by the owner. */
import type { WriteInput, ColumnarInput, Param } from "./api.js";
import type { WireInputColumn } from "./frame.js";
import { encodeUtf8Into, utf8Length } from "../utf8.js";

/**
 * A batch write's columns as they cross to the owner: a cloned `values` column whose values are
 * all numbers, all booleans or all strings (or null) becomes an `f64`, `bool` or `utf8` column,
 * with validity for nulls, which the owner reads back slot by slot as the value it was
 * (exec/input-relation.ts `valueAt`). It runs on the request's structured clone (client-call.ts),
 * so the caller's arrays are read exactly as before, once, by the clone. Anything else stays
 * `values`: an undefined cell or a hole (which the owner refuses as INSERT does), mixed types,
 * other values, and a string with a lone surrogate, which UTF-8 would replace.
 */
export function packColumns(columns: readonly WireInputColumn[]): WireInputColumn[] {
  return columns.map((column) => (column.kind === "values" ? packValues(column.values) : column));
}

const LONE_SURROGATE = /\p{Cs}/u;

function packValues(values: readonly Param[]): WireInputColumn {
  const rows = values.length;
  let type: "number" | "boolean" | "string" | null = null;
  let nulls = false;
  let textBytes = 0;
  for (let i = 0; i < rows; i++) {
    if (!(i in values)) return { kind: "values", values };
    const value = values[i];
    if (value === null) {
      nulls = true;
      continue;
    }
    const kind = typeof value;
    if (kind !== "number" && kind !== "boolean" && kind !== "string")
      return { kind: "values", values };
    if (type === null) type = kind;
    else if (type !== kind) return { kind: "values", values };
    if (kind === "string") {
      const length = utf8Length(value as string);
      // Only a string with a character beyond ASCII can hold a lone surrogate.
      if (length !== (value as string).length && LONE_SURROGATE.test(value as string))
        return { kind: "values", values };
      textBytes += length;
    }
  }
  if (type === null || textBytes > 0x7fffffff) return { kind: "values", values };
  let validity: Uint32Array | null = null;
  if (nulls) {
    validity = new Uint32Array(Math.ceil(rows / 32));
    for (let i = 0; i < rows; i++)
      if (values[i] !== null) validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
  }
  if (type === "number") {
    const out = new Float64Array(rows);
    for (let i = 0; i < rows; i++) {
      const value = (values[i] as number | null) ?? 0;
      // NaN as the canonical NaN a number parameter binds to, whatever bits it arrived with.
      out[i] = value === value ? value : NaN;
    }
    return { kind: "f64", values: out, validity };
  }
  if (type === "boolean") {
    const out = new Uint8Array(rows);
    for (let i = 0; i < rows; i++) out[i] = values[i] === true ? 1 : 0;
    return { kind: "bool", values: out, validity };
  }
  const bytes = new Uint8Array(textBytes);
  const offsets = new Int32Array(rows + 1);
  let used = 0;
  for (let i = 0; i < rows; i++) {
    const value = values[i];
    if (typeof value === "string") used += encodeUtf8Into(value, bytes.subarray(used));
    offsets[i + 1] = used;
  }
  return { kind: "utf8", bytes, offsets, validity };
}

export function writeColumns(input: WriteInput): {
  readonly names: string[];
  readonly columns: WireInputColumn[];
  readonly rowCount: number;
} {
  if (Array.isArray(input)) {
    const rows = input as ReadonlyArray<Readonly<Record<string, Param>>>;
    const names = Object.keys(rows[0] ?? {});
    for (const row of rows) {
      const own = Object.keys(row);
      if (own.length !== names.length || names.some((name) => !Object.hasOwn(row, name)))
        throw new TypeError(
          "Batch rows must name the same columns; omit a column in every row to use its default",
        );
    }
    return {
      names,
      rowCount: rows.length,
      // An undefined cell reaches the owner, which refuses it as INSERT refuses an undefined
      // parameter (22023), aborting an open transaction.
      columns: names.map((name) => ({
        kind: "values",
        values: rows.map((row) => row[name] as Param),
      })),
    };
  }
  const columns = (input as ColumnarInput).columns;
  const names = Object.keys(columns);
  let rowCount: number | null = null;
  const encoded: WireInputColumn[] = [];
  for (const name of names) {
    const column = columns[name];
    if (column === undefined) throw new TypeError("Missing input column");
    if (Array.isArray(column)) {
      rowCount ??= column.length;
      if (rowCount !== column.length) throw new TypeError("Input columns have different lengths");
      encoded.push({ kind: "values", values: column });
      continue;
    }
    const typed = column as Exclude<typeof column, readonly Param[]>;
    const values = "validity" in typed ? typed.values : typed;
    if (!(
      values instanceof Float64Array ||
      values instanceof Int32Array ||
      values instanceof BigInt64Array
    ))
      throw new TypeError("Unsupported column input");
    rowCount ??= values.length;
    if (rowCount !== values.length) throw new TypeError("Input columns have different lengths");
    const mask = "validity" in typed ? typed.validity : null;
    let validity: Uint32Array | null = null;
    if (mask !== null) {
      if (mask.length < Math.ceil(values.length / 8))
        throw new TypeError("Input validity is too short");
      validity = new Uint32Array(Math.ceil(values.length / 32));
      for (let i = 0; i < values.length; i++)
        if (((mask[i >>> 3] ?? 0) & (1 << (i & 7))) !== 0)
          validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
    }
    if (values instanceof Float64Array) encoded.push({ kind: "f64", values, validity });
    else if (values instanceof Int32Array) encoded.push({ kind: "i32", values, validity });
    else encoded.push({ kind: "i64", values, validity });
  }
  return { names, columns: encoded, rowCount: rowCount ?? 0 };
}
