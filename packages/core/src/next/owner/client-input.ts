/** Input shape conversion only. SQL types are bound and validated by the owner. */
import { encodeUtf8Into, utf8Length } from "../utf8.js";
import type { WriteInput, ColumnarInput, Param } from "./api.js";
import type { WireInputColumn } from "./frame.js";

/** Row count at or above which plain row-object batches pack homogeneous columns into typed buffers. */
export const COLUMNAR_PACK_THRESHOLD = 64;

const INT64_MIN = -9223372036854775808n;
const INT64_MAX = 9223372036854775807n;
const INT32_MAX_BYTES = 0x7fffffff;
const MISMATCHED_COLUMNS_MSG =
  "Batch rows must name the same columns; omit a column in every row to use its default";
const UNDEFINED_CELL_MSG = "An input cell cannot be undefined; use null or omit its column";

const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

function isInt32NoNegZero(value: number): boolean {
  return (value | 0) === value && (value !== 0 || 1 / value > 0);
}

function allocateValidityPrefix(rowCount: number, validPrefixCount: number) {
  const validity = new Uint32Array(Math.ceil(rowCount / 32));
  const fullWords = validPrefixCount >>> 5;
  for (let w = 0; w < fullWords; w++) validity[w] = 0xffffffff;
  const rem = validPrefixCount & 31;
  if (rem !== 0) validity[fullWords] = 0xffffffff >>> (32 - rem);
  return validity;
}

function isBitValid(validity: Uint32Array | null, index: number): boolean {
  if (validity === null) return true;
  return (((validity[index >>> 5] ?? 0) >>> (index & 31)) & 1) !== 0;
}

function readRowCell(row: Readonly<Record<string, Param>> | undefined, name: string): Param {
  const value = row?.[name];
  if (value === undefined) throw new TypeError(UNDEFINED_CELL_MSG);
  return value;
}

function validateRowShapes(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  names: readonly string[],
): void {
  const colCount = names.length;
  for (const rawRow of rows as readonly unknown[]) {
    if (rawRow === null || rawRow === undefined) {
      throw new TypeError("Cannot convert undefined or null to object");
    }
    const row = rawRow as Readonly<Record<string, Param>>;
    const proto: unknown = Object.getPrototypeOf(row);
    if (proto === Object.prototype || proto === null) {
      let idx = 0;
      let inOrder = true;
      for (const key in row) {
        if (proto !== null && !Object.hasOwn(row, key)) continue;
        if (inOrder && (idx >= colCount || key !== names[idx])) inOrder = false;
        idx++;
      }
      if (idx !== colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
      if (!inOrder) {
        for (const name of names) {
          if (!Object.prototype.propertyIsEnumerable.call(row, name))
            throw new TypeError(MISMATCHED_COLUMNS_MSG);
        }
      }
    } else {
      const own = Object.keys(row);
      if (own.length !== colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
      for (const name of names) {
        if (!Object.hasOwn(row, name)) throw new TypeError(MISMATCHED_COLUMNS_MSG);
      }
    }
  }
}

function finishValuesColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  values: Param[],
  startIndex: number,
): WireInputColumn {
  for (let r = startIndex; r < rows.length; r++) {
    values[r] = readRowCell(rows[r], name);
  }
  return { kind: "values", values };
}

function packNumericColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: number,
): WireInputColumn {
  const rowCount = rows.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;

  if (isInt32NoNegZero(firstValue)) {
    const i32 = new Int32Array(rowCount);
    i32[firstIndex] = firstValue;
    if (validity !== null) {
      validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
    }
    let f64: Float64Array | null = null;

    for (let r = firstIndex + 1; r < rowCount; r++) {
      const val = readRowCell(rows[r], name);
      if (val === null) {
        validity ??= allocateValidityPrefix(rowCount, r);
        continue;
      }
      if (typeof val === "number") {
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        if (f64 === null) {
          if (isInt32NoNegZero(val)) {
            i32[r] = val;
          } else {
            f64 = new Float64Array(rowCount);
            f64.set(i32.subarray(0, r));
            f64[r] = val;
          }
        } else {
          f64[r] = val;
        }
        continue;
      }
      // Heterogeneous column: demote rows [0, r) to plain values array and finish.
      const values = new Array<Param>(rowCount);
      if (f64 === null) {
        for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (i32[i] ?? 0) : null;
      } else {
        for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (f64[i] ?? 0) : null;
      }
      values[r] = val;
      return finishValuesColumn(rows, name, values, r + 1);
    }

    return f64 === null
      ? { kind: "i32", values: i32, validity }
      : { kind: "f64", values: f64, validity };
  }

  const f64 = new Float64Array(rowCount);
  f64[firstIndex] = firstValue;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = readRowCell(rows[r], name);
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (typeof val === "number") {
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      f64[r] = val;
      continue;
    }
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (f64[i] ?? 0) : null;
    values[r] = val;
    return finishValuesColumn(rows, name, values, r + 1);
  }
  return { kind: "f64", values: f64, validity };
}

function packBoolColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: boolean,
): WireInputColumn {
  const rowCount = rows.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const u8 = new Uint8Array(rowCount);
  u8[firstIndex] = firstValue ? 1 : 0;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = readRowCell(rows[r], name);
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (typeof val === "boolean") {
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      u8[r] = val ? 1 : 0;
      continue;
    }
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? u8[i] !== 0 : null;
    values[r] = val;
    return finishValuesColumn(rows, name, values, r + 1);
  }
  return { kind: "bool", values: u8, validity };
}

function packBigIntColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: bigint,
): WireInputColumn {
  const rowCount = rows.length;
  if (firstValue < INT64_MIN || firstValue > INT64_MAX) {
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < firstIndex; i++) values[i] = null;
    values[firstIndex] = firstValue;
    return finishValuesColumn(rows, name, values, firstIndex + 1);
  }
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const i64 = new BigInt64Array(rowCount);
  i64[firstIndex] = firstValue;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = readRowCell(rows[r], name);
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (typeof val === "bigint" && val >= INT64_MIN && val <= INT64_MAX) {
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      i64[r] = val;
      continue;
    }
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (i64[i] ?? 0n) : null;
    values[r] = val;
    return finishValuesColumn(rows, name, values, r + 1);
  }
  return { kind: "i64", values: i64, validity };
}

function packStringColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: string,
): WireInputColumn {
  const rowCount = rows.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const offsets = new Int32Array(rowCount + 1);
  const initialCap = Math.min(
    INT32_MAX_BYTES,
    Math.max(256, rowCount * Math.max(16, Math.min(256, firstValue.length * 2))),
  );
  let bytes = new Uint8Array(initialCap);
  let pos = 0;

  const ensureCapacity = (extra: number): boolean => {
    const needed = pos + extra;
    if (needed > INT32_MAX_BYTES) return false;
    if (needed <= bytes.length) return true;
    let nextCap = bytes.length;
    while (nextCap < needed) {
      nextCap = nextCap > INT32_MAX_BYTES >>> 1 ? INT32_MAX_BYTES : nextCap * 2;
    }
    const grown = new Uint8Array(nextCap);
    grown.set(bytes.subarray(0, pos));
    bytes = grown;
    return true;
  };

  const appendString = (str: string): boolean => {
    const len = str.length;
    if (len === 0) return true;
    if (!ensureCapacity(len)) return false;
    const startPos = pos;
    for (let j = 0; j < len; j++) {
      const code = str.charCodeAt(j);
      if (code >= 0x80) {
        pos = startPos;
        const measured = utf8Length(str);
        if (!ensureCapacity(measured)) return false;
        pos += encodeUtf8Into(str, bytes.subarray(pos), measured);
        return true;
      }
      bytes[pos++] = code;
    }
    return true;
  };

  const demote = (upto: number, currentVal: Param): WireInputColumn => {
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < upto; i++) {
      values[i] = isBitValid(validity, i)
        ? utf8Decoder.decode(bytes.subarray(offsets[i], offsets[i + 1]))
        : null;
    }
    values[upto] = currentVal;
    return finishValuesColumn(rows, name, values, upto + 1);
  };

  // Offsets [0..firstIndex] are already 0 (empty slices for leading NULLs).
  if (!appendString(firstValue)) {
    return demote(firstIndex, firstValue);
  }
  offsets[firstIndex + 1] = pos;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }

  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = readRowCell(rows[r], name);
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      offsets[r + 1] = pos;
      continue;
    }
    if (typeof val === "string") {
      if (!appendString(val)) return demote(r, val);
      offsets[r + 1] = pos;
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      continue;
    }
    return demote(r, val);
  }

  return {
    kind: "utf8",
    bytes: pos === bytes.length ? bytes : bytes.slice(0, pos),
    offsets,
    validity,
  };
}

function packRowColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
): WireInputColumn {
  const rowCount = rows.length;
  for (let r = 0; r < rowCount; r++) {
    const val = readRowCell(rows[r], name);
    if (val === null) continue;
    if (typeof val === "number") return packNumericColumn(rows, name, r, val);
    if (typeof val === "string") return packStringColumn(rows, name, r, val);
    if (typeof val === "boolean") return packBoolColumn(rows, name, r, val);
    if (typeof val === "bigint") return packBigIntColumn(rows, name, r, val);
    // Complex value (Date, Uint8Array, Array, etc.): keep plain values array.
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < r; i++) values[i] = null;
    values[r] = val;
    return finishValuesColumn(rows, name, values, r + 1);
  }
  // All cells are null: stay in `values` form so BYTEA / ARRAY / BOOL targets accept NULLs.
  return { kind: "values", values: new Array<Param>(rowCount).fill(null) };
}

export function writeColumns(input: WriteInput): {
  readonly names: string[];
  readonly columns: WireInputColumn[];
  readonly rowCount: number;
} {
  if (Array.isArray(input)) {
    const rows = input as ReadonlyArray<Readonly<Record<string, Param>>>;
    const rowCount = rows.length;
    if (rowCount === 0) return { names: [], columns: [], rowCount: 0 };
    const first: unknown = rows[0];
    if (first === null || first === undefined) {
      throw new TypeError("Cannot convert undefined or null to object");
    }
    const names = Object.keys(first);
    validateRowShapes(rows, names);

    if (rowCount >= COLUMNAR_PACK_THRESHOLD) {
      const columns = names.map((name) => packRowColumn(rows, name));
      return { names, rowCount, columns };
    }

    const columns = names.map<WireInputColumn>((name) => {
      const values = new Array<Param>(rowCount);
      for (let r = 0; r < rowCount; r++) {
        values[r] = readRowCell(rows[r], name);
      }
      return { kind: "values", values };
    });
    return { names, rowCount, columns };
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
