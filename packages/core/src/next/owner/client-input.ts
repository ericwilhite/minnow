/** Input shape conversion only. SQL types are bound and validated by the owner. */
import { encodeUtf8Into, utf8Length } from "../utf8.js";
import type { WriteInput, ColumnarInput, Param, ValidityBytes } from "./api.js";
import type { WireInputColumn } from "./frame.js";
import { refuseSharedView } from "./local-clone.js";

/** Row count at or above which plain row-object and plain columnar batches pack homogeneous columns into typed buffers. */
export const COLUMNAR_PACK_THRESHOLD = 64;

const INT64_MIN = -9223372036854775808n;
const INT64_MAX = 9223372036854775807n;
const INT32_MAX_BYTES = 0x7fffffff;
const MISMATCHED_COLUMNS_MSG =
  "Batch rows must name the same columns; omit a column in every row to use its default";
const UNDEFINED_CELL_MSG = "An input cell cannot be undefined; use null or omit its column";

const utf8Decoder = new TextDecoder("utf-8", { fatal: false, ignoreBOM: true });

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

function addTransfer(transfer: Set<ArrayBuffer>, buffer: ArrayBufferLike): void {
  if (buffer instanceof ArrayBuffer) transfer.add(buffer);
}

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

function growUtf8Buffer(
  bytes: Uint8Array<ArrayBuffer>,
  pos: number,
  needed: number,
): Uint8Array<ArrayBuffer> | null {
  if (needed > INT32_MAX_BYTES) return null;
  let nextCap = bytes.length;
  while (nextCap < needed) {
    nextCap = nextCap > INT32_MAX_BYTES >>> 1 ? INT32_MAX_BYTES : nextCap * 2;
  }
  const grown = new Uint8Array(nextCap);
  grown.set(bytes.subarray(0, pos));
  return grown;
}

function hasEnumerableObjectProtoProps(): boolean {
  for (const _ in Object.prototype) return true;
  return false;
}

function validateRowShape(
  rawRow: unknown,
  names: readonly string[],
  colCount: number,
  objProtoHasEnum: boolean,
): Readonly<Record<string, Param>> {
  if (rawRow === null || rawRow === undefined) {
    throw new TypeError("Cannot convert undefined or null to object");
  }
  const row = rawRow as Readonly<Record<string, Param>>;
  const proto: unknown = Object.getPrototypeOf(row);
  if (proto === Object.prototype) {
    let idx = 0;
    let inOrder = true;
    if (!objProtoHasEnum) {
      for (const key in row) {
        if (idx >= colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
        if (inOrder && key !== names[idx]) inOrder = false;
        idx++;
      }
    } else {
      for (const key in row) {
        if (!Object.hasOwn(row, key)) continue;
        if (inOrder && (idx >= colCount || key !== names[idx])) inOrder = false;
        idx++;
      }
    }
    if (idx !== colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
    if (!inOrder) {
      for (let i = 0; i < colCount; i++) {
        if (!Object.prototype.propertyIsEnumerable.call(row, names[i] ?? "")) {
          throw new TypeError(MISMATCHED_COLUMNS_MSG);
        }
      }
    }
    return row;
  }
  if (proto === null) {
    let idx = 0;
    let inOrder = true;
    for (const key in row) {
      if (idx >= colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
      if (inOrder && key !== names[idx]) inOrder = false;
      idx++;
    }
    if (idx !== colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
    if (!inOrder) {
      for (let i = 0; i < colCount; i++) {
        if (!Object.prototype.propertyIsEnumerable.call(row, names[i] ?? "")) {
          throw new TypeError(MISMATCHED_COLUMNS_MSG);
        }
      }
    }
    return row;
  }
  const own = Object.keys(row);
  if (own.length !== colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
  for (let i = 0; i < colCount; i++) {
    if (!Object.hasOwn(row, names[i] ?? "")) throw new TypeError(MISMATCHED_COLUMNS_MSG);
  }
  return row;
}

function validateRowShapesFrom(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  startIndex: number,
  names: readonly string[],
  objProtoHasEnum: boolean,
): void {
  const colCount = names.length;
  for (let r = startIndex; r < rows.length; r++) {
    validateRowShape((rows as readonly unknown[])[r], names, colCount, objProtoHasEnum);
  }
}

function readRowCell(row: Readonly<Record<string, Param>> | undefined, name: string): Param {
  const value = row?.[name];
  if (value === undefined) throw new TypeError(UNDEFINED_CELL_MSG);
  return value;
}

function readValidatedRowCell(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  r: number,
  name: string,
  names: readonly string[],
  colCount: number,
  objProtoHasEnum: boolean,
): Param {
  const rawRow = (rows as readonly unknown[])[r];
  const row =
    r > 0
      ? validateRowShape(rawRow, names, colCount, objProtoHasEnum)
      : (rawRow as Readonly<Record<string, Param>> | undefined);
  const value = row?.[name];
  if (value === undefined) {
    validateRowShapesFrom(rows, r + 1, names, objProtoHasEnum);
    throw new TypeError(UNDEFINED_CELL_MSG);
  }
  return value;
}

function finishRowValuesColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  values: Param[],
  startIndex: number,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
): WireInputColumn {
  if (validateNames === null) {
    for (let r = startIndex; r < rows.length; r++) {
      values[r] = readRowCell(rows[r], name);
    }
  } else {
    for (let r = startIndex; r < rows.length; r++) {
      values[r] = readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
    }
  }
  return { kind: "values", values };
}

function packRowNumericColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: number,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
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

    if (validateNames === null) {
      for (let r = firstIndex + 1; r < rowCount; r++) {
        const val = rows[r]?.[name];
        if (val === undefined) throw new TypeError(UNDEFINED_CELL_MSG);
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
        const values = new Array<Param>(rowCount);
        if (f64 === null) {
          for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (i32[i] ?? 0) : null;
        } else {
          for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (f64[i] ?? 0) : null;
        }
        values[r] = val;
        return finishRowValuesColumn(rows, name, values, r + 1, null, colCount, objProtoHasEnum);
      }
    } else {
      for (let r = firstIndex + 1; r < rowCount; r++) {
        const val = readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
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
        const values = new Array<Param>(rowCount);
        if (f64 === null) {
          for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (i32[i] ?? 0) : null;
        } else {
          for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (f64[i] ?? 0) : null;
        }
        values[r] = val;
        return finishRowValuesColumn(
          rows,
          name,
          values,
          r + 1,
          validateNames,
          colCount,
          objProtoHasEnum,
        );
      }
    }

    if (validity !== null) addTransfer(transfer, validity.buffer);
    if (f64 === null) {
      addTransfer(transfer, i32.buffer);
      return { kind: "i32", values: i32, validity };
    }
    addTransfer(transfer, f64.buffer);
    return { kind: "f64", values: f64, validity };
  }

  const f64 = new Float64Array(rowCount);
  f64[firstIndex] = firstValue;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  if (validateNames === null) {
    for (let r = firstIndex + 1; r < rowCount; r++) {
      const val = rows[r]?.[name];
      if (val === undefined) throw new TypeError(UNDEFINED_CELL_MSG);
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
      return finishRowValuesColumn(rows, name, values, r + 1, null, colCount, objProtoHasEnum);
    }
  } else {
    for (let r = firstIndex + 1; r < rowCount; r++) {
      const val = readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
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
      return finishRowValuesColumn(
        rows,
        name,
        values,
        r + 1,
        validateNames,
        colCount,
        objProtoHasEnum,
      );
    }
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, f64.buffer);
  return { kind: "f64", values: f64, validity };
}

function packRowBoolColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: boolean,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = rows.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const u8 = new Uint8Array(rowCount);
  u8[firstIndex] = firstValue ? 1 : 0;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val =
      validateNames === null
        ? readRowCell(rows[r], name)
        : readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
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
    return finishRowValuesColumn(
      rows,
      name,
      values,
      r + 1,
      validateNames,
      colCount,
      objProtoHasEnum,
    );
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, u8.buffer);
  return { kind: "bool", values: u8, validity };
}

function packRowDateColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: Date,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = rows.length;
  const firstMs = firstValue.getTime();
  if (!Number.isFinite(firstMs)) {
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < firstIndex; i++) values[i] = null;
    values[firstIndex] = firstValue;
    return finishRowValuesColumn(
      rows,
      name,
      values,
      firstIndex + 1,
      validateNames,
      colCount,
      objProtoHasEnum,
    );
  }
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const f64 = new Float64Array(rowCount);
  f64[firstIndex] = firstMs;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val =
      validateNames === null
        ? readRowCell(rows[r], name)
        : readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (val instanceof Date && Object.getPrototypeOf(val) === Date.prototype) {
      const ms = val.getTime();
      if (Number.isFinite(ms)) {
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        f64[r] = ms;
        continue;
      }
    }
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? new Date(f64[i] ?? 0) : null;
    values[r] = val;
    return finishRowValuesColumn(
      rows,
      name,
      values,
      r + 1,
      validateNames,
      colCount,
      objProtoHasEnum,
    );
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, f64.buffer);
  return { kind: "date_ms", values: f64, validity };
}

function packRowBigIntColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: bigint,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = rows.length;
  if (firstValue < INT64_MIN || firstValue > INT64_MAX) {
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < firstIndex; i++) values[i] = null;
    values[firstIndex] = firstValue;
    return finishRowValuesColumn(
      rows,
      name,
      values,
      firstIndex + 1,
      validateNames,
      colCount,
      objProtoHasEnum,
    );
  }
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const i64 = new BigInt64Array(rowCount);
  i64[firstIndex] = firstValue;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val =
      validateNames === null
        ? readRowCell(rows[r], name)
        : readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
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
    return finishRowValuesColumn(
      rows,
      name,
      values,
      r + 1,
      validateNames,
      colCount,
      objProtoHasEnum,
    );
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, i64.buffer);
  return { kind: "i64", values: i64, validity };
}

function demoteRowStrings(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  bytes: Uint8Array,
  offsets: Int32Array,
  validity: Uint32Array | null,
  upto: number,
  currentVal: Param,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
): WireInputColumn {
  const rowCount = rows.length;
  const values = new Array<Param>(rowCount);
  for (let i = 0; i < upto; i++) {
    values[i] = isBitValid(validity, i)
      ? utf8Decoder.decode(bytes.subarray(offsets[i], offsets[i + 1]))
      : null;
  }
  values[upto] = currentVal;
  return finishRowValuesColumn(
    rows,
    name,
    values,
    upto + 1,
    validateNames,
    colCount,
    objProtoHasEnum,
  );
}

function packRowStringColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  firstIndex: number,
  firstValue: string,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = rows.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const offsets = new Int32Array(rowCount + 1);
  const initialCap = Math.min(1 << 20, Math.max(256, rowCount * 16));
  let bytes = new Uint8Array(initialCap);
  let pos = 0;

  // Offsets [0..firstIndex] are already 0 (empty slices for leading NULLs).
  let str = firstValue;
  let r = firstIndex;
  for (;;) {
    const len = str.length;
    if (len > 0) {
      if (pos + len > bytes.length) {
        const grown = growUtf8Buffer(bytes, pos, pos + len);
        if (grown === null) {
          return demoteRowStrings(
            rows,
            name,
            bytes,
            offsets,
            validity,
            r,
            str,
            validateNames,
            colCount,
            objProtoHasEnum,
          );
        }
        bytes = grown;
      }
      const startPos = pos;
      let nonAscii = false;
      for (let j = 0; j < len; j++) {
        const code = str.charCodeAt(j);
        if (code >= 0x80) {
          nonAscii = true;
          break;
        }
        bytes[pos++] = code;
      }
      if (nonAscii) {
        pos = startPos;
        const measured = utf8Length(str);
        if (pos + measured > bytes.length) {
          const grown = growUtf8Buffer(bytes, pos, pos + measured);
          if (grown === null) {
            return demoteRowStrings(
              rows,
              name,
              bytes,
              offsets,
              validity,
              r,
              str,
              validateNames,
              colCount,
              objProtoHasEnum,
            );
          }
          bytes = grown;
        }
        pos += encodeUtf8Into(str, bytes.subarray(pos), measured);
      }
    }
    offsets[r + 1] = pos;
    if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));

    // Advance to next string cell, skipping NULLs inline.
    for (;;) {
      r++;
      if (r >= rowCount) {
        const outBytes = pos === bytes.length ? bytes : bytes.slice(0, pos);
        if (validity !== null) addTransfer(transfer, validity.buffer);
        addTransfer(transfer, outBytes.buffer);
        addTransfer(transfer, offsets.buffer);
        return { kind: "utf8", bytes: outBytes, offsets, validity };
      }
      const val =
        validateNames === null
          ? readRowCell(rows[r], name)
          : readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
      if (typeof val === "string") {
        str = val;
        break;
      }
      if (val === null) {
        validity ??= allocateValidityPrefix(rowCount, r);
        offsets[r + 1] = pos;
        continue;
      }
      return demoteRowStrings(
        rows,
        name,
        bytes,
        offsets,
        validity,
        r,
        val,
        validateNames,
        colCount,
        objProtoHasEnum,
      );
    }
  }
}

function packRowColumn(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  name: string,
  validateNames: readonly string[] | null,
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = rows.length;
  for (let r = 0; r < rowCount; r++) {
    const val =
      validateNames === null
        ? readRowCell(rows[r], name)
        : readValidatedRowCell(rows, r, name, validateNames, colCount, objProtoHasEnum);
    if (val === null) continue;
    if (typeof val === "number") {
      return packRowNumericColumn(
        rows,
        name,
        r,
        val,
        validateNames,
        colCount,
        objProtoHasEnum,
        transfer,
      );
    }
    if (typeof val === "string") {
      return packRowStringColumn(
        rows,
        name,
        r,
        val,
        validateNames,
        colCount,
        objProtoHasEnum,
        transfer,
      );
    }
    if (typeof val === "boolean") {
      return packRowBoolColumn(
        rows,
        name,
        r,
        val,
        validateNames,
        colCount,
        objProtoHasEnum,
        transfer,
      );
    }
    if (typeof val === "bigint") {
      return packRowBigIntColumn(
        rows,
        name,
        r,
        val,
        validateNames,
        colCount,
        objProtoHasEnum,
        transfer,
      );
    }
    if (val instanceof Date && Object.getPrototypeOf(val) === Date.prototype) {
      return packRowDateColumn(
        rows,
        name,
        r,
        val,
        validateNames,
        colCount,
        objProtoHasEnum,
        transfer,
      );
    }
    // Complex value (Uint8Array, Array, etc.): keep plain values array.
    const values = new Array<Param>(rowCount);
    for (let i = 0; i < r; i++) values[i] = null;
    values[r] = val;
    return finishRowValuesColumn(
      rows,
      name,
      values,
      r + 1,
      validateNames,
      colCount,
      objProtoHasEnum,
    );
  }
  // All cells are null: stay in `values` form so BYTEA / ARRAY / BOOL targets accept NULLs.
  return { kind: "values", values: new Array<Param>(rowCount).fill(null) };
}

const SINGLE_PASS_MAX_COLUMNS = 32;

const COL_NULL = 0;
const COL_I32 = 1;
const COL_F64 = 2;
const COL_BOOL = 3;
const COL_I64 = 4;
const COL_DATE = 5;
const COL_UTF8 = 6;
const COL_VALUES = 7;

interface RowColWriter {
  kind: number;
  validity: Uint32Array | null;
  i32: Int32Array | null;
  f64: Float64Array | null;
  u8: Uint8Array | null;
  i64: BigInt64Array | null;
  bytes: Uint8Array<ArrayBuffer> | null;
  offsets: Int32Array | null;
  pos: number;
  values: Param[] | null;
}

function createRowColWriter(): RowColWriter {
  return {
    kind: COL_NULL,
    validity: null,
    i32: null,
    f64: null,
    u8: null,
    i64: null,
    bytes: null,
    offsets: null,
    pos: 0,
    values: null,
  };
}

function demoteRowColToValues(col: RowColWriter, r: number, val: Param, rowCount: number): void {
  const values = new Array<Param>(rowCount);
  const validity = col.validity;
  const k = col.kind;
  if (k === COL_I32) {
    const src = col.i32;
    if (src !== null) {
      for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (src[i] ?? 0) : null;
    }
    col.i32 = null;
  } else if (k === COL_F64) {
    const src = col.f64;
    if (src !== null) {
      for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (src[i] ?? 0) : null;
    }
    col.f64 = null;
  } else if (k === COL_BOOL) {
    const src = col.u8;
    if (src !== null) {
      for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? src[i] !== 0 : null;
    }
    col.u8 = null;
  } else if (k === COL_I64) {
    const src = col.i64;
    if (src !== null) {
      for (let i = 0; i < r; i++) values[i] = isBitValid(validity, i) ? (src[i] ?? 0n) : null;
    }
    col.i64 = null;
  } else if (k === COL_DATE) {
    const src = col.f64;
    if (src !== null) {
      for (let i = 0; i < r; i++)
        values[i] = isBitValid(validity, i) ? new Date(src[i] ?? 0) : null;
    }
    col.f64 = null;
  } else if (k === COL_UTF8) {
    const srcBytes = col.bytes;
    const srcOffsets = col.offsets;
    if (srcBytes !== null && srcOffsets !== null) {
      for (let i = 0; i < r; i++) {
        values[i] = isBitValid(validity, i)
          ? utf8Decoder.decode(srcBytes.subarray(srcOffsets[i], srcOffsets[i + 1]))
          : null;
      }
    }
    col.bytes = null;
    col.offsets = null;
    col.pos = 0;
  } else {
    for (let i = 0; i < r; i++) values[i] = null;
  }
  values[r] = val;
  col.validity = null;
  col.values = values;
  col.kind = COL_VALUES;
}

function appendUtf8Cell(col: RowColWriter, r: number, str: string, rowCount: number): void {
  let bytes = col.bytes;
  const offsets = col.offsets;
  if (bytes === null || offsets === null) return;
  let pos = col.pos;
  const len = str.length;
  if (len > 0) {
    if (pos + len > bytes.length) {
      const grown = growUtf8Buffer(bytes, pos, pos + len);
      if (grown === null) {
        demoteRowColToValues(col, r, str, rowCount);
        return;
      }
      bytes = grown;
      col.bytes = bytes;
    }
    const startPos = pos;
    let nonAscii = false;
    for (let j = 0; j < len; j++) {
      const code = str.charCodeAt(j);
      if (code >= 0x80) {
        nonAscii = true;
        break;
      }
      bytes[pos++] = code;
    }
    if (nonAscii) {
      pos = startPos;
      const measured = utf8Length(str);
      if (pos + measured > bytes.length) {
        const grown = growUtf8Buffer(bytes, pos, pos + measured);
        if (grown === null) {
          demoteRowColToValues(col, r, str, rowCount);
          return;
        }
        bytes = grown;
        col.bytes = bytes;
      }
      pos += encodeUtf8Into(str, bytes.subarray(pos), measured);
    }
  }
  col.pos = pos;
  offsets[r + 1] = pos;
  const validity = col.validity;
  if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
}

function initRowColFromFirstValue(
  col: RowColWriter,
  r: number,
  val: Param,
  rowCount: number,
): void {
  if (typeof val === "number") {
    const validity = r > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
    if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
    col.validity = validity;
    if (isInt32NoNegZero(val)) {
      const i32 = new Int32Array(rowCount);
      i32[r] = val;
      col.i32 = i32;
      col.kind = COL_I32;
    } else {
      const f64 = new Float64Array(rowCount);
      f64[r] = val;
      col.f64 = f64;
      col.kind = COL_F64;
    }
    return;
  }
  if (typeof val === "string") {
    const validity = r > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
    const offsets = new Int32Array(rowCount + 1);
    const initialCap = Math.min(1 << 20, Math.max(256, rowCount * 16));
    col.validity = validity;
    col.offsets = offsets;
    col.bytes = new Uint8Array(initialCap);
    col.pos = 0;
    col.kind = COL_UTF8;
    appendUtf8Cell(col, r, val, rowCount);
    return;
  }
  if (typeof val === "boolean") {
    const validity = r > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
    if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
    const u8 = new Uint8Array(rowCount);
    u8[r] = val ? 1 : 0;
    col.validity = validity;
    col.u8 = u8;
    col.kind = COL_BOOL;
    return;
  }
  if (typeof val === "bigint") {
    if (val >= INT64_MIN && val <= INT64_MAX) {
      const validity = r > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      const i64 = new BigInt64Array(rowCount);
      i64[r] = val;
      col.validity = validity;
      col.i64 = i64;
      col.kind = COL_I64;
      return;
    }
    demoteRowColToValues(col, r, val, rowCount);
    return;
  }
  if (val instanceof Date && Object.getPrototypeOf(val) === Date.prototype) {
    const ms = val.getTime();
    if (Number.isFinite(ms)) {
      const validity = r > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      const f64 = new Float64Array(rowCount);
      f64[r] = ms;
      col.validity = validity;
      col.f64 = f64;
      col.kind = COL_DATE;
      return;
    }
  }
  demoteRowColToValues(col, r, val, rowCount);
}

function writeRowColNull(col: RowColWriter, r: number, rowCount: number): void {
  const k = col.kind;
  if (k === COL_NULL) return;
  if (k === COL_VALUES) {
    if (col.values !== null) col.values[r] = null;
    return;
  }
  col.validity ??= allocateValidityPrefix(rowCount, r);
  if (k === COL_UTF8 && col.offsets !== null) {
    col.offsets[r + 1] = col.pos;
  }
}

function promoteOrDemoteI32Col(col: RowColWriter, r: number, val: Param, rowCount: number): void {
  if (typeof val === "number") {
    const i32 = col.i32;
    if (i32 !== null) {
      const f64 = new Float64Array(rowCount);
      f64.set(i32.subarray(0, r));
      f64[r] = val;
      col.i32 = null;
      col.f64 = f64;
      col.kind = COL_F64;
      const validity = col.validity;
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      return;
    }
  }
  demoteRowColToValues(col, r, val, rowCount);
}

function writeRowColCell(col: RowColWriter, r: number, val: Param, rowCount: number): void {
  if (val === null) {
    writeRowColNull(col, r, rowCount);
    return;
  }
  switch (col.kind) {
    case COL_I32: {
      if (typeof val === "number" && (val | 0) === val && (val !== 0 || 1 / val > 0)) {
        if (col.i32 !== null) col.i32[r] = val;
        const validity = col.validity;
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        return;
      }
      promoteOrDemoteI32Col(col, r, val, rowCount);
      return;
    }
    case COL_F64: {
      if (typeof val === "number") {
        if (col.f64 !== null) col.f64[r] = val;
        const validity = col.validity;
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        return;
      }
      demoteRowColToValues(col, r, val, rowCount);
      return;
    }
    case COL_UTF8: {
      if (typeof val === "string") {
        appendUtf8Cell(col, r, val, rowCount);
        return;
      }
      demoteRowColToValues(col, r, val, rowCount);
      return;
    }
    case COL_DATE: {
      if (
        val instanceof Date &&
        Object.getPrototypeOf(val) === Date.prototype &&
        col.f64 !== null
      ) {
        const ms = val.getTime();
        if (Number.isFinite(ms)) {
          col.f64[r] = ms;
          const validity = col.validity;
          if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
          return;
        }
      }
      demoteRowColToValues(col, r, val, rowCount);
      return;
    }
    case COL_BOOL: {
      if (typeof val === "boolean" && col.u8 !== null) {
        col.u8[r] = val ? 1 : 0;
        const validity = col.validity;
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        return;
      }
      demoteRowColToValues(col, r, val, rowCount);
      return;
    }
    case COL_I64: {
      if (typeof val === "bigint" && val >= INT64_MIN && val <= INT64_MAX && col.i64 !== null) {
        col.i64[r] = val;
        const validity = col.validity;
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        return;
      }
      demoteRowColToValues(col, r, val, rowCount);
      return;
    }
    case COL_VALUES: {
      if (col.values !== null) col.values[r] = val;
      return;
    }
    default: {
      initRowColFromFirstValue(col, r, val, rowCount);
      return;
    }
  }
}

function finalizeRowCol(
  col: RowColWriter,
  rowCount: number,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const k = col.kind;
  const validity = col.validity;
  if (k === COL_I32 && col.i32 !== null) {
    if (validity !== null) addTransfer(transfer, validity.buffer);
    addTransfer(transfer, col.i32.buffer);
    return { kind: "i32", values: col.i32, validity };
  }
  if (k === COL_F64 && col.f64 !== null) {
    if (validity !== null) addTransfer(transfer, validity.buffer);
    addTransfer(transfer, col.f64.buffer);
    return { kind: "f64", values: col.f64, validity };
  }
  if (k === COL_UTF8 && col.bytes !== null && col.offsets !== null) {
    const outBytes = col.pos === col.bytes.length ? col.bytes : col.bytes.slice(0, col.pos);
    if (validity !== null) addTransfer(transfer, validity.buffer);
    addTransfer(transfer, outBytes.buffer);
    addTransfer(transfer, col.offsets.buffer);
    return { kind: "utf8", bytes: outBytes, offsets: col.offsets, validity };
  }
  if (k === COL_BOOL && col.u8 !== null) {
    if (validity !== null) addTransfer(transfer, validity.buffer);
    addTransfer(transfer, col.u8.buffer);
    return { kind: "bool", values: col.u8, validity };
  }
  if (k === COL_I64 && col.i64 !== null) {
    if (validity !== null) addTransfer(transfer, validity.buffer);
    addTransfer(transfer, col.i64.buffer);
    return { kind: "i64", values: col.i64, validity };
  }
  if (k === COL_DATE && col.f64 !== null) {
    if (validity !== null) addTransfer(transfer, validity.buffer);
    addTransfer(transfer, col.f64.buffer);
    return { kind: "date_ms", values: col.f64, validity };
  }
  if (k === COL_VALUES && col.values !== null) {
    return { kind: "values", values: col.values };
  }
  return { kind: "values", values: new Array<Param>(rowCount).fill(null) };
}

function packRowsSinglePass(
  rows: ReadonlyArray<Readonly<Record<string, Param>>>,
  first: Readonly<Record<string, Param>>,
  names: string[],
  colCount: number,
  objProtoHasEnum: boolean,
  transfer: Set<ArrayBuffer>,
): PreparedWriteColumns {
  const rowCount = rows.length;
  const cols = new Array<RowColWriter>(colCount);
  for (let c = 0; c < colCount; c++) {
    const col = createRowColWriter();
    cols[c] = col;
    const val = first[names[c] ?? ""];
    if (val === undefined) {
      validateRowShapesFrom(rows, 1, names, objProtoHasEnum);
      throw new TypeError(UNDEFINED_CELL_MSG);
    }
    if (val !== null) {
      initRowColFromFirstValue(col, 0, val, rowCount);
    }
  }

  for (let r = 1; r < rowCount; r++) {
    const rawRow = (rows as readonly unknown[])[r];
    if (rawRow === null || rawRow === undefined) {
      throw new TypeError("Cannot convert undefined or null to object");
    }
    const row = rawRow as Readonly<Record<string, Param>>;
    const proto: unknown = Object.getPrototypeOf(row);
    if (!objProtoHasEnum && (proto === Object.prototype || proto === null)) {
      let idx = 0;
      let inOrder = true;
      let hasUndefined = false;
      for (const key in row) {
        if (idx >= colCount) throw new TypeError(MISMATCHED_COLUMNS_MSG);
        if (key !== names[idx]) {
          inOrder = false;
          break;
        }
        const val = row[key];
        if (val === undefined) {
          hasUndefined = true;
        } else {
          const col = cols[idx];
          if (col !== undefined) writeRowColCell(col, r, val, rowCount);
        }
        idx++;
      }
      if (!inOrder) {
        validateRowShape(rawRow, names, colCount, objProtoHasEnum);
        for (let c = idx; c < colCount; c++) {
          const val = row[names[c] ?? ""];
          if (val === undefined) {
            hasUndefined = true;
          } else {
            const col = cols[c];
            if (col !== undefined) writeRowColCell(col, r, val, rowCount);
          }
        }
      } else if (idx !== colCount) {
        throw new TypeError(MISMATCHED_COLUMNS_MSG);
      }
      if (hasUndefined) {
        validateRowShapesFrom(rows, r + 1, names, objProtoHasEnum);
        throw new TypeError(UNDEFINED_CELL_MSG);
      }
      continue;
    }

    validateRowShape(rawRow, names, colCount, objProtoHasEnum);
    let hasUndefined = false;
    for (let c = 0; c < colCount; c++) {
      const val = row[names[c] ?? ""];
      if (val === undefined) {
        hasUndefined = true;
      } else {
        const col = cols[c];
        if (col !== undefined) writeRowColCell(col, r, val, rowCount);
      }
    }
    if (hasUndefined) {
      validateRowShapesFrom(rows, r + 1, names, objProtoHasEnum);
      throw new TypeError(UNDEFINED_CELL_MSG);
    }
  }

  const columns = new Array<WireInputColumn>(colCount);
  for (let c = 0; c < colCount; c++) {
    columns[c] = finalizeRowCol(cols[c] ?? createRowColWriter(), rowCount, transfer);
  }
  return { names, rowCount, columns, transfer: [...transfer] };
}

function packArrayNumericColumn(
  column: readonly Param[],
  firstIndex: number,
  firstValue: number,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = column.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;

  if (isInt32NoNegZero(firstValue)) {
    const i32 = new Int32Array(rowCount);
    i32[firstIndex] = firstValue;
    if (validity !== null) {
      validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
    }
    let f64: Float64Array | null = null;

    for (let r = firstIndex + 1; r < rowCount; r++) {
      const val = column[r];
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
      // Heterogeneous, undefined, or sparse slot: demote immediately to the original array.
      return { kind: "values", values: column };
    }

    if (validity !== null) addTransfer(transfer, validity.buffer);
    if (f64 === null) {
      addTransfer(transfer, i32.buffer);
      return { kind: "i32", values: i32, validity };
    }
    addTransfer(transfer, f64.buffer);
    return { kind: "f64", values: f64, validity };
  }

  const f64 = new Float64Array(rowCount);
  f64[firstIndex] = firstValue;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = column[r];
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (typeof val === "number") {
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      f64[r] = val;
      continue;
    }
    return { kind: "values", values: column };
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, f64.buffer);
  return { kind: "f64", values: f64, validity };
}

function packArrayBoolColumn(
  column: readonly Param[],
  firstIndex: number,
  firstValue: boolean,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = column.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const u8 = new Uint8Array(rowCount);
  u8[firstIndex] = firstValue ? 1 : 0;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = column[r];
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (typeof val === "boolean") {
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      u8[r] = val ? 1 : 0;
      continue;
    }
    return { kind: "values", values: column };
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, u8.buffer);
  return { kind: "bool", values: u8, validity };
}

function packArrayBigIntColumn(
  column: readonly Param[],
  firstIndex: number,
  firstValue: bigint,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = column.length;
  if (firstValue < INT64_MIN || firstValue > INT64_MAX) {
    return { kind: "values", values: column };
  }
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const i64 = new BigInt64Array(rowCount);
  i64[firstIndex] = firstValue;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = column[r];
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (typeof val === "bigint" && val >= INT64_MIN && val <= INT64_MAX) {
      if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
      i64[r] = val;
      continue;
    }
    return { kind: "values", values: column };
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, i64.buffer);
  return { kind: "i64", values: i64, validity };
}

function packArrayStringColumn(
  column: readonly Param[],
  firstIndex: number,
  firstValue: string,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const rowCount = column.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const offsets = new Int32Array(rowCount + 1);
  const initialCap = Math.min(1 << 20, Math.max(256, rowCount * 16));
  let bytes = new Uint8Array(initialCap);
  let pos = 0;

  let str = firstValue;
  let r = firstIndex;
  for (;;) {
    const len = str.length;
    if (len > 0) {
      if (pos + len > bytes.length) {
        const grown = growUtf8Buffer(bytes, pos, pos + len);
        if (grown === null) return { kind: "values", values: column };
        bytes = grown;
      }
      const startPos = pos;
      let nonAscii = false;
      for (let j = 0; j < len; j++) {
        const code = str.charCodeAt(j);
        if (code >= 0x80) {
          nonAscii = true;
          break;
        }
        bytes[pos++] = code;
      }
      if (nonAscii) {
        pos = startPos;
        const measured = utf8Length(str);
        if (pos + measured > bytes.length) {
          const grown = growUtf8Buffer(bytes, pos, pos + measured);
          if (grown === null) return { kind: "values", values: column };
          bytes = grown;
        }
        pos += encodeUtf8Into(str, bytes.subarray(pos), measured);
      }
    }
    offsets[r + 1] = pos;
    if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));

    for (;;) {
      r++;
      if (r >= rowCount) {
        const outBytes = pos === bytes.length ? bytes : bytes.slice(0, pos);
        if (validity !== null) addTransfer(transfer, validity.buffer);
        addTransfer(transfer, outBytes.buffer);
        addTransfer(transfer, offsets.buffer);
        return { kind: "utf8", bytes: outBytes, offsets, validity };
      }
      const val = column[r];
      if (typeof val === "string") {
        str = val;
        break;
      }
      if (val === null) {
        validity ??= allocateValidityPrefix(rowCount, r);
        offsets[r + 1] = pos;
        continue;
      }
      return { kind: "values", values: column };
    }
  }
}

function packArrayDateColumn(
  column: readonly Param[],
  firstIndex: number,
  firstValue: Date,
  transfer: Set<ArrayBuffer>,
): WireInputColumn {
  const firstMs = firstValue.getTime();
  if (!Number.isFinite(firstMs)) return { kind: "values", values: column };
  const rowCount = column.length;
  let validity = firstIndex > 0 ? new Uint32Array(Math.ceil(rowCount / 32)) : null;
  const f64 = new Float64Array(rowCount);
  f64[firstIndex] = firstMs;
  if (validity !== null) {
    validity[firstIndex >>> 5] = (validity[firstIndex >>> 5] ?? 0) | (1 << (firstIndex & 31));
  }
  for (let r = firstIndex + 1; r < rowCount; r++) {
    const val = column[r];
    if (val === null) {
      validity ??= allocateValidityPrefix(rowCount, r);
      continue;
    }
    if (val instanceof Date && Object.getPrototypeOf(val) === Date.prototype) {
      const ms = val.getTime();
      if (Number.isFinite(ms)) {
        if (validity !== null) validity[r >>> 5] = (validity[r >>> 5] ?? 0) | (1 << (r & 31));
        f64[r] = ms;
        continue;
      }
    }
    return { kind: "values", values: column };
  }
  if (validity !== null) addTransfer(transfer, validity.buffer);
  addTransfer(transfer, f64.buffer);
  return { kind: "date_ms", values: f64, validity };
}

function packArrayColumn(column: readonly Param[], transfer: Set<ArrayBuffer>): WireInputColumn {
  const rowCount = column.length;
  for (let r = 0; r < rowCount; r++) {
    const val = column[r];
    if (val === null) continue;
    if (typeof val === "number") return packArrayNumericColumn(column, r, val, transfer);
    if (typeof val === "string") return packArrayStringColumn(column, r, val, transfer);
    if (typeof val === "boolean") return packArrayBoolColumn(column, r, val, transfer);
    if (typeof val === "bigint") return packArrayBigIntColumn(column, r, val, transfer);
    if (val instanceof Date && Object.getPrototypeOf(val) === Date.prototype) {
      return packArrayDateColumn(column, r, val, transfer);
    }
    // Complex value (Uint8Array, Array, undefined, etc.): keep plain values array.
    return { kind: "values", values: column };
  }
  // All cells are null: stay in `values` form so BYTEA / ARRAY / BOOL targets accept NULLs.
  return { kind: "values", values: column };
}

export function writeColumns(input: WriteInput): PreparedWriteColumns {
  const transferSet = new Set<ArrayBuffer>();
  if (Array.isArray(input)) {
    const rows = input as ReadonlyArray<Readonly<Record<string, Param>>>;
    const rowCount = rows.length;
    if (rowCount === 0) return { names: [], columns: [], rowCount: 0, transfer: [] };
    const first: unknown = rows[0];
    if (first === null || first === undefined) {
      throw new TypeError("Cannot convert undefined or null to object");
    }
    const names = Object.keys(first);
    const colCount = names.length;
    const objProtoHasEnum = hasEnumerableObjectProtoProps();

    if (colCount === 0) {
      validateRowShapesFrom(rows, 1, names, objProtoHasEnum);
      return { names, columns: [], rowCount, transfer: [] };
    }

    if (rowCount >= COLUMNAR_PACK_THRESHOLD) {
      if (colCount >= 2 && colCount <= SINGLE_PASS_MAX_COLUMNS) {
        return packRowsSinglePass(
          rows,
          first as Readonly<Record<string, Param>>,
          names,
          colCount,
          objProtoHasEnum,
          transferSet,
        );
      }
      const columns = new Array<WireInputColumn>(colCount);
      for (let c = 0; c < colCount; c++) {
        columns[c] = packRowColumn(
          rows,
          names[c] ?? "",
          c === 0 ? names : null,
          colCount,
          objProtoHasEnum,
          transferSet,
        );
      }
      return { names, rowCount, columns, transfer: [...transferSet] };
    }

    validateRowShapesFrom(rows, 1, names, objProtoHasEnum);
    const columns = names.map<WireInputColumn>((name) => {
      const values = new Array<Param>(rowCount);
      for (let r = 0; r < rowCount; r++) {
        values[r] = readRowCell(rows[r], name);
      }
      return { kind: "values", values };
    });
    return { names, rowCount, columns, transfer: [] };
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
    if (column === undefined) throw new TypeError("Missing input column");
    refuseSharedView(column);
    if (Array.isArray(column)) {
      rowCount ??= column.length;
      if (rowCount !== column.length) throw new TypeError("Input columns have different lengths");
      read.push({ array: column as readonly Param[] });
      continue;
    }
    if (typeof column !== "object" || column === null)
      throw new TypeError("Unsupported column input");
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
      throw new TypeError("Unsupported column input");
    }
    rowCount ??= values.length;
    if (rowCount !== values.length) throw new TypeError("Input columns have different lengths");
    const validity = mask as ValidityBytes | null;
    if (validity !== null && validity.length < Math.ceil(values.length / 8)) {
      throw new TypeError("Input validity is too short");
    }
    read.push({ array: null, values, mask: validity });
  }

  const resolvedRowCount = rowCount ?? 0;
  const encoded: WireInputColumn[] = [];
  for (const column of read) {
    if (column.array !== null) {
      encoded.push(
        resolvedRowCount >= COLUMNAR_PACK_THRESHOLD
          ? packArrayColumn(column.array, transferSet)
          : { kind: "values", values: column.array },
      );
      continue;
    }
    const { values, mask } = column;
    let validity: Uint32Array | null = null;
    if (mask !== null) {
      validity = new Uint32Array(Math.ceil(values.length / 32));
      for (let i = 0; i < values.length; i++) {
        if (((mask[i >>> 3] ?? 0) & (1 << (i & 7))) !== 0) {
          validity[i >>> 5] = (validity[i >>> 5] ?? 0) | (1 << (i & 31));
        }
      }
      // Only the freshly converted Uint32Array validity buffer is transferable; NEVER the caller's values or mask.
      addTransfer(transferSet, validity.buffer);
    }
    if (values instanceof Float64Array) encoded.push({ kind: "f64", values, validity });
    else if (values instanceof Int32Array) encoded.push({ kind: "i32", values, validity });
    else encoded.push({ kind: "i64", values, validity });
  }
  return { names, columns: encoded, rowCount: resolvedRowCount, transfer: [...transferSet] };
}
