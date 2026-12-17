/** Input shape conversion only. SQL types are bound and validated by the owner. */
import { encodeUtf8Into, utf8Length } from "../utf8.js";
import type { WriteInput, ColumnarInput, Param } from "./api.js";
import type { WireInputColumn } from "./frame.js";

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

  const columns = (input as ColumnarInput).columns;
  const names = Object.keys(columns);
  let rowCount: number | null = null;
  for (const name of names) {
    const column = columns[name];
    if (column === undefined) throw new TypeError("Missing input column");
    if (Array.isArray(column)) {
      rowCount ??= column.length;
      if (rowCount !== column.length) throw new TypeError("Input columns have different lengths");
      continue;
    }
    const typed = column as Exclude<typeof column, readonly Param[]>;
    const values = "validity" in typed ? typed.values : typed;
    if (!(
      values instanceof Float64Array ||
      values instanceof Int32Array ||
      values instanceof BigInt64Array
    )) {
      throw new TypeError("Unsupported column input");
    }
    rowCount ??= values.length;
    if (rowCount !== values.length) throw new TypeError("Input columns have different lengths");
    const mask = "validity" in typed ? typed.validity : null;
    if (mask !== null && mask.length < Math.ceil(values.length / 8)) {
      throw new TypeError("Input validity is too short");
    }
  }

  const resolvedRowCount = rowCount ?? 0;
  const encoded: WireInputColumn[] = [];
  for (const name of names) {
    const column = columns[name];
    if (column === undefined) throw new TypeError("Missing input column");
    if (Array.isArray(column)) {
      encoded.push(
        resolvedRowCount >= COLUMNAR_PACK_THRESHOLD
          ? packArrayColumn(column, transferSet)
          : { kind: "values", values: column },
      );
      continue;
    }
    const typed = column as Exclude<typeof column, readonly Param[]>;
    const values = "validity" in typed ? typed.values : typed;
    const mask = "validity" in typed ? typed.validity : null;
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
