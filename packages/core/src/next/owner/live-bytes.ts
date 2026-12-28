/**
 * What a page keeps for one live result, counted from its encoded frames before anything is
 * decoded. An upper bound of the heap in V8 with 8-byte pointers (Node), which keeps more for the
 * same objects than Chromium does (4-byte pointers). `testing/live-memory.test.ts` measures the
 * heap beside this count for the worst shapes; Firefox and Safari cannot be measured that way, so
 * the figures below are rounded up from the measured ones.
 */
import type { RekeyEffect } from "../access/changes.js";
import type { FramePayload, WireFlat, WireVector } from "./frame.js";
import type { WireColumnMeta } from "./protocol.js";
import type { PhysicalType } from "../types.js";
import type { Validity, VectorData } from "../vector/vector.js";
import { smallCoefficient, scaleAt } from "../vector/vector.js";

/** Bytes for one live result: whole numbers, or the page refuses it for good. */
export interface LiveResultBytes {
  /** The frames with their metadata: kept for the snapshot's `result`. */
  readonly frames: number;
  /** The values in the rows, each once and without the characters of text. */
  readonly values: number;
  /** The characters of that text, whose storage rows of one decode share. */
  readonly text: number;
  /** One row object, without its values. */
  readonly row: number;
  /** Column arrays that only the decode itself needs. */
  readonly work: number;
}

const FRAME = 512;
const VECTOR = 256;
/** A typed array, its buffer object and the allocator's own header. */
const TYPED_ARRAY = 320;
const COLUMN = 768;
/** A row object with its place in the row array. Fields: `ROW_FIELD` each, at least four. */
const ROW = 88;
const ROW_FIELD = 8;
/** An entry of the hash table V8 keeps for fields named by an integer, when it is not an array. */
const INDEXED_FIELD = 96;

/** The header of a string of its own, or of one that points into a longer string. */
const STRING = 40;
const NUMBER = 24;
const BIGINT = 40;
const BINARY = 384;
/** Text joined from pieces, which an engine may keep as a tree of them. */
const JOINED_TEXT = 176;
const LONG_DECIMAL = 256;
/** The record of one key change, with the names and types in it. */
const KEY_CHANGE = 1024;
/** Text of fewer characters is stored whole by every engine. */
const SHORT_TEXT = 13;

const popcount = (word: number): number => {
  let n = word - ((word >>> 1) & 0x55555555);
  n = (n & 0x33333333) + ((n >>> 2) & 0x33333333);
  return Math.imul((n + (n >>> 4)) & 0x0f0f0f0f, 0x01010101) >>> 24;
};
function validSlots(validity: Validity | null, length: number): number {
  if (validity === null) return length;
  let valid = 0;
  const words = length >>> 5;
  for (let at = 0; at < words; at++) valid += popcount(validity[at] ?? 0);
  const rest = length & 31;
  if (rest > 0) valid += popcount((validity[words] ?? 0) & ((1 << rest) - 1));
  return valid;
}
const isValid = (validity: Validity | null, row: number): boolean =>
  validity === null || (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;

function isAscii(bytes: Uint8Array, start: number, end: number): boolean {
  let at = start;
  while (at < end && ((bytes.byteOffset + at) & 3) !== 0)
    if ((bytes[at++] ?? 0) > 0x7f) return false;
  const words = (end - at) >>> 2;
  if (words > 0) {
    const view = new Uint32Array(bytes.buffer, bytes.byteOffset + at, words);
    for (let word = 0; word < words; word++)
      if (((view[word] ?? 0) & 0x80808080) !== 0) return false;
    at += words * 4;
  }
  while (at < end) if ((bytes[at++] ?? 0) > 0x7f) return false;
  return true;
}

/** One array element, without the characters or bytes the encoded value holds. */
function elementBytes(type: PhysicalType): number {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "float32":
    case "float64":
      return NUMBER;
    case "int64":
      return BIGINT;
    case "text":
    case "enum":
    case "date":
      return STRING + 2 * SHORT_TEXT;
    case "bytes":
      return BINARY;
    default:
      return LONG_DECIMAL;
  }
}
function arrayBytes(element: PhysicalType, bytes: Uint8Array): number {
  const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
  const dimensions = bytes[2] ?? 0;
  let elements = dimensions === 0 ? 0 : 1;
  for (let at = 0; at < dimensions; at++) elements *= view.getInt32(4 + 8 * at, true);
  // Every dimension but the last holds arrays: at most one for each element.
  const nested = dimensions > 1 ? 128 * (dimensions - 1) : 0;
  return 128 + elements * (16 + nested + elementBytes(element)) + 4 * bytes.length;
}

/** Adds what decoding every valid slot of `data` keeps, each once. */
function addValues(
  meta: WireColumnMeta,
  data: VectorData,
  validity: Validity | null,
  length: number,
  into: { rows: number; text: number },
): void {
  const type = meta.type;
  const valid = validSlots(validity, length);
  switch (data.layout) {
    case "bool":
      return;
    case "i32":
      into.rows += valid * (type.kind === "date" ? STRING + 2 * SHORT_TEXT : 8);
      return;
    case "f64":
    case "f32":
      into.rows += valid * NUMBER;
      return;
    case "int64":
      into.rows +=
        valid *
        (type.kind === "timestamp"
          ? STRING + 32
          : type.kind === "time"
            ? JOINED_TEXT
            : meta.render === "number"
              ? NUMBER
              : BIGINT);
      return;
    case "fixed16":
      into.rows += valid * (STRING + 36);
      return;
    case "interval":
      into.rows += valid * (JOINED_TEXT + 80);
      return;
    case "decimal":
      for (let row = 0; row < length; row++) {
        if (!isValid(validity, row)) continue;
        const scale = scaleAt(data, row);
        const small = Math.abs(smallCoefficient(data, row));
        // Sign, point, and a leading zero beside the digits.
        if (scale < SHORT_TEXT - 3 && small < 1e9) into.rows += STRING;
        else {
          const wide = data.coefficients.repr === "wide" ? data.coefficients.values[row] : null;
          // At most five decimal digits for four hexadecimal ones, four bytes for each.
          const digits = wide === null || wide === undefined ? 160 : 5 * wide.toString(16).length;
          into.rows += LONG_DECIMAL + 4 * scale + digits;
        }
      }
      return;
    case "varlen": {
      const { bytes, offsets } = data;
      if (type.kind === "bytes" || type.kind === "array") {
        for (let row = 0; row < length; row++) {
          if (!isValid(validity, row)) continue;
          const start = offsets[row] ?? 0,
            end = offsets[row + 1] ?? 0;
          into.rows +=
            type.kind === "bytes"
              ? BINARY + end - start
              : arrayBytes(type.element, bytes.subarray(start, end));
        }
        return;
      }
      const start = offsets[0] ?? 0,
        end = offsets[length] ?? 0;
      into.rows += valid * STRING;
      into.text += (end - start) * (isAscii(bytes, start, end) ? 1 : 2);
    }
  }
}

/** Counts each typed array of a frame once, as the frame keeps it. */
function frameBytes(frame: FramePayload): number {
  let bytes = FRAME + 8 * frame.columns.length;
  const add = (view: ArrayBufferView | null | undefined): void => {
    if (view != null) bytes += TYPED_ARRAY + view.buffer.byteLength;
  };
  const flat = (vector: WireFlat): void => {
    bytes += VECTOR;
    add(vector.validity);
    const data = vector.data;
    switch (data.layout) {
      case "varlen":
        add(data.bytes);
        add(data.offsets);
        return;
      case "fixed16":
        add(data.bytes);
        return;
      case "int64":
        add(data.values.values);
        return;
      case "interval":
        add(data.months);
        add(data.days);
        add(data.micros.values);
        return;
      case "decimal":
        add(data.scales);
        add(data.specials);
        if (data.coefficients.repr === "int128") add(data.coefficients.limbs);
        else if (data.coefficients.repr === "wide")
          for (const value of data.coefficients.values)
            bytes += BIGINT + Math.ceil(value.toString(16).length / 2);
        else add(data.coefficients.values);
        return;
      default:
        add(data.values);
    }
  };
  const vector = (column: WireVector): void => {
    if (column.form === "flat") flat(column);
    else if (column.form === "constant") {
      bytes += VECTOR;
      flat(column.value);
    } else {
      bytes += VECTOR;
      add(column.codes);
      add(column.validity);
    }
  };
  for (const column of frame.columns) vector(column);
  for (const delta of frame.dictionaries) flat(delta.values);
  return bytes;
}

/**
 * A row object with these fields. V8 keeps those named by an integer ("2020") apart, in an array
 * up to the largest, which it grows by half each time, or in a hash table when there is a wide gap.
 */
function rowObjectBytes(columns: readonly WireColumnMeta[]): number {
  let bytes = ROW + ROW_FIELD * Math.max(4, columns.length);
  let slots = 0,
    indexed = 0;
  for (const { name } of columns) {
    if (!/^(?:0|[1-9]\d{0,9})$/u.test(name)) continue;
    indexed++;
    const index = Number(name);
    if (index >= slots && index - slots < 1024) slots = Math.ceil((index + 1) * 1.5) + 16;
  }
  if (indexed > 0) bytes += ROW_FIELD * slots + INDEXED_FIELD * (indexed + 2);
  return bytes;
}

/** One value of a row, decoded for that row alone, with the characters or bytes in it. */
export function liveCellBytes(type: PhysicalType, value: unknown): number {
  switch (typeof value) {
    case "number":
      // Small integers are kept in the field itself.
      return value === (value | 0) ? 0 : NUMBER;
    case "bigint":
      return BIGINT;
    case "string":
      return stringOverhead(type, value.length) + 2 * value.length;
    case "object":
      if (value instanceof Uint8Array) return BINARY + value.byteLength;
      if (Array.isArray(value) && type.kind === "array") {
        let bytes = 128;
        // An array of more dimensions holds arrays of the same element type.
        for (const item of value as readonly unknown[])
          bytes += 16 + liveCellBytes(Array.isArray(item) ? type : type.element, item);
        return bytes;
      }
      return 0;
    default:
      return 0;
  }
}
function stringOverhead(type: PhysicalType, length: number): number {
  switch (type.kind) {
    case "decimal":
      return length < SHORT_TEXT ? STRING : LONG_DECIMAL;
    case "time":
    case "interval":
      return LONG_DECIMAL;
    default:
      return STRING;
  }
}

/** What a delivery's key changes hold while it is installed, and what a keyed snapshot keeps. */
export function keyChangeBytes(changes: readonly RekeyEffect[], table: string | undefined) {
  let work = 0,
    kept = 0;
  for (const change of changes) {
    work += KEY_CHANGE;
    for (const image of [...change.from, ...change.to]) {
      work += TYPED_ARRAY + image.buffer.byteLength;
      if (change.table === table) kept += STRING + 2 * image.length;
    }
    if (change.table === table) kept += KEY_CHANGE;
  }
  return { work, kept };
}

export function liveMetadataBytes(columns: readonly WireColumnMeta[]): number {
  let bytes = 256;
  // The name and type text once as sent and once as the public column.
  for (const column of columns) bytes += COLUMN + 4 * (column.name.length + column.sqlType.length);
  return bytes;
}

/** The owner counts and sends this with the result, so the page does not carry the code for it. */
export function liveResultBytes(
  columns: readonly WireColumnMeta[],
  frames: readonly FramePayload[],
): LiveResultBytes {
  const values = { rows: 0, text: 0 };
  const width = columns.length;
  const dictionaryColumns = new Map<number, WireColumnMeta>();
  const entrySizes = new Map<number, readonly number[]>();
  let kept = 0,
    rowCount = 0;
  for (const frame of frames) {
    kept += frameBytes(frame);
    rowCount += frame.rowCount;
    for (let at = 0; at < width; at++) {
      const column = frame.columns[at],
        meta = columns[at];
      if (column === undefined || meta === undefined) continue;
      if (column.form === "flat")
        addValues(meta, column.data, column.validity, column.length, values);
      else if (column.form === "constant") {
        const one = { rows: 0, text: 0 };
        addValues(meta, column.value.data, column.value.validity, 1, one);
        // Rows share a scalar; a row's binary or array value is its own.
        const copies = sharedValue(meta.type) ? 1 : frame.rowCount;
        values.rows += one.rows * copies;
        values.text += one.text;
      } else {
        dictionaryColumns.set(column.dictionary, meta);
        if (!sharedValue(meta.type)) {
          let sizes = entrySizes.get(column.dictionary);
          if (sizes === undefined) {
            sizes = dictionaryEntrySizes(meta, frames, column.dictionary);
            entrySizes.set(column.dictionary, sizes);
          }
          for (let row = 0; row < frame.rowCount; row++)
            if (isValid(column.validity, row)) values.rows += sizes[column.codes[row] ?? -1] ?? 0;
        }
      }
    }
  }
  for (const frame of frames)
    for (const delta of frame.dictionaries) {
      const meta = dictionaryColumns.get(delta.id);
      if (meta !== undefined)
        addValues(meta, delta.values.data, delta.values.validity, delta.values.length, values);
    }
  return {
    frames: kept,
    values: values.rows,
    text: values.text,
    row: rowObjectBytes(columns),
    work: 512 + 16 * rowCount * (width + 1),
  };
}
const sharedValue = (type: PhysicalType): boolean => type.kind !== "bytes" && type.kind !== "array";
/** What each entry of a dictionary of binary or array values keeps, by code. */
function dictionaryEntrySizes(
  meta: WireColumnMeta,
  frames: readonly FramePayload[],
  dictionary: number,
): readonly number[] {
  const sizes: number[] = [];
  for (const frame of frames)
    for (const { id, values } of frame.dictionaries) {
      if (id !== dictionary) continue;
      const { data, validity } = values;
      for (let at = 0; at < values.length; at++) {
        const one = { rows: 0, text: 0 };
        if (data.layout === "varlen")
          addValues(
            meta,
            { ...data, offsets: data.offsets.subarray(at, at + 2) },
            isValid(validity, at) ? null : NO_VALUE,
            1,
            one,
          );
        sizes.push(one.rows);
      }
    }
  return sizes;
}
const NO_VALUE = new Uint32Array(1);
