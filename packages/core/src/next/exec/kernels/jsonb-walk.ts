/**
 * Synchronous readers of one JSON document's bytes, shared by the JSONB batch kernels
 * (json-inspect.ts, json-edit.ts). The bytes are always valid JSON: a stored or cast value.
 *
 * JSONB values are canonical (kernels/jsonb-canonical.ts): `", "` and `": "` separators, no other
 * space, keys unique and in (UTF-8 length, bytes) order, one spelling for each string, numbers
 * without an exponent. So equal strings have equal bytes, and members of two objects can be walked
 * side by side. JSON values keep the text as written: spaces, duplicate keys and escapes.
 */
import { ExecutionError } from "../errors.js";
import { decodeArrayValue } from "../../vector/array-value.js";
import type { Vector } from "../../vector/vector.js";
import { matchStringKeySync, skipSpaceSync, skipStringSync, skipValueSync } from "./json-scan.js";
import { flatOf, slotIndex } from "./vectors.js";

export const QUOTE = 34;
export const OPEN_ARRAY = 91;
export const CLOSE_ARRAY = 93;
export const OPEN_OBJECT = 123;
export const CLOSE_OBJECT = 125;
const BACKSLASH = 92;
const EMPTY = new Uint8Array(0);
const COMMA = 44;

/** One document (or value) in a varlen buffer: `bytes[start..end)`. */
export interface JsonValueSpan {
  readonly bytes: Uint8Array;
  readonly start: number;
  readonly end: number;
}

/**
 * The place of `byte` in `start..end`, or -1. `Uint8Array.indexOf` has no end: on a miss it
 * searches every later value of the batch, which makes a batch quadratic.
 */
export function indexWithin(bytes: Uint8Array, byte: number, start: number, end: number): number {
  for (let at = start; at < end; at++) if (bytes[at] === byte) return at;
  return -1;
}

/** Row `row` of a TEXT, JSON, JSONB or array vector. */
export function spanOf(vector: Vector, row: number): JsonValueSpan {
  const data = flatOf(vector).data;
  if (data.layout !== "varlen") throw new TypeError("Expected variable-width values");
  const slot = slotIndex(vector, row);
  return { bytes: data.bytes, start: data.offsets[slot] ?? 0, end: data.offsets[slot + 1] ?? 0 };
}

/** The first byte of the value: it alone tells its type. */
export function kindAt(value: JsonValueSpan): number {
  return value.bytes[skipSpaceSync(value.bytes, value.start, value.end)] ?? 0;
}

export function isContainer(kind: number): boolean {
  return kind === OPEN_OBJECT || kind === OPEN_ARRAY;
}

/**
 * Walks an object's members or an array's elements. After `next()` returns true, the member's key
 * (quotes included; objects only) is `keyStart..keyEnd` and its value `start..end`.
 */
export class JsonWalk {
  keyStart = 0;
  keyEnd = 0;
  start = 0;
  end = 0;
  #at = 0;
  #limit = 0;
  #object = false;
  bytes: Uint8Array = EMPTY;

  /** Starts at a container; `kind` is its first byte. */
  open(value: JsonValueSpan): void {
    this.bytes = value.bytes;
    const at = skipSpaceSync(value.bytes, value.start, value.end);
    this.#object = value.bytes[at] === OPEN_OBJECT;
    this.#at = at + 1;
    this.#limit = value.end;
  }

  next(): boolean {
    const { bytes } = this;
    const limit = this.#limit;
    let at = skipSpaceSync(bytes, this.#at, limit);
    const first = bytes[at] ?? CLOSE_OBJECT;
    if (first === CLOSE_ARRAY || first === CLOSE_OBJECT) return false;
    if (this.#object) {
      this.keyStart = at;
      at = this.keyEnd = skipStringSync(bytes, at, limit);
      at = skipSpaceSync(bytes, skipSpaceSync(bytes, at, limit) + 1, limit);
    }
    this.start = at;
    at = this.end = skipValueSync(bytes, at, limit);
    if (at < 0) throw new TypeError("Malformed stored JSON");
    at = skipSpaceSync(bytes, at, limit);
    this.#at = bytes[at] === COMMA ? at + 1 : at;
    return true;
  }

  /** Whether the member's key is the text `key`. */
  keyIs(key: Uint8Array): boolean {
    return matchStringKeySync(this.bytes, this.keyStart, this.keyEnd, key, 0, key.length);
  }

  /** Whether the value is a string equal to the text `text`. */
  stringIs(text: Uint8Array): boolean {
    return (
      this.bytes[this.start] === QUOTE &&
      matchStringKeySync(this.bytes, this.start, this.end, text, 0, text.length)
    );
  }
}

/** How many members or elements a container has. */
export function countMembers(value: JsonValueSpan, walk: JsonWalk): number {
  walk.open(value);
  let count = 0;
  while (walk.next()) count++;
  return count;
}

/** A canonical string's length once decoded: each of its escapes stands for one byte. */
function decodedLength(bytes: Uint8Array, start: number, end: number): number {
  let length = 0;
  for (let at = start + 1; at < end - 1; at++, length++)
    if (bytes[at] === BACKSLASH) at += bytes[at + 1] === 117 ? 5 : 1;
  return length;
}

const SHORT_ESCAPES: Readonly<Record<number, number>> = {
  98: 8,
  102: 12,
  110: 10,
  114: 13,
  116: 9,
};
const hexDigit = (byte: number): number => (byte <= 57 ? byte - 48 : byte - 87);

/** Compares two canonical strings (quotes included) as JSONB orders keys: by length, then bytes. */
export function compareKeys(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): number {
  const difference = decodedLength(a, aStart, aEnd) - decodedLength(b, bStart, bEnd);
  return difference !== 0 ? difference : compareStrings(a, aStart, aEnd, b, bStart, bEnd);
}

/** Compares the text of two canonical strings (quotes included) by its bytes. */
export function compareStrings(
  a: Uint8Array,
  aStart: number,
  aEnd: number,
  b: Uint8Array,
  bStart: number,
  bEnd: number,
): number {
  let i = aStart + 1;
  let j = bStart + 1;
  while (i < aEnd - 1 && j < bEnd - 1) {
    let x = a[i++] ?? 0;
    let y = b[j++] ?? 0;
    if (x === BACKSLASH) {
      x = a[i++] ?? 0;
      if (x === 117) {
        x = hexDigit(a[i + 2] ?? 0) * 16 + hexDigit(a[i + 3] ?? 0);
        i += 4;
      } else x = SHORT_ESCAPES[x] ?? x;
    }
    if (y === BACKSLASH) {
      y = b[j++] ?? 0;
      if (y === 117) {
        y = hexDigit(b[j + 2] ?? 0) * 16 + hexDigit(b[j + 3] ?? 0);
        j += 4;
      } else y = SHORT_ESCAPES[y] ?? y;
    }
    if (x !== y) return x - y;
  }
  return Number(i < aEnd - 1) - Number(j < bEnd - 1);
}

/** A `text[]` argument's elements, read once per batch when every row has the same one. */
export interface TextList {
  readonly dimensions: number;
  readonly items: ReadonlyArray<Uint8Array | null>;
  /** The items as PostgreSQL's array positions (`strtoint`); null where one is not an integer. */
  readonly positions: ReadonlyArray<number | null>;
}

const ASCII = new TextDecoder("latin1", { ignoreBOM: true });

/** C's `strtol` over a whole string, in the int4 range: leading space and a sign are allowed. */
function position(item: Uint8Array | null): number | null {
  if (item === null || item.length === 0 || item.length > 64) return null;
  const text = ASCII.decode(item);
  if (!/^[ \t\n\v\f\r]*[+-]?\d+$/u.test(text)) return null;
  const value = Number(text);
  return value < -0x80000000 || value > 0x7fffffff ? null : value;
}

export class TextLists {
  #constant: TextList | null = null;
  /** Forgets the constant list: argument buffers live for one batch only. */
  begin(): void {
    this.#constant = null;
  }
  read(vector: Vector, row: number): TextList {
    if (vector.form === "constant" && this.#constant !== null) return this.#constant;
    const type = vector.type;
    if (type.kind !== "array") throw new TypeError("Expected a text array");
    const { bytes, start, end } = spanOf(vector, row);
    const value = decodeArrayValue(type.element, bytes.subarray(start, end));
    const items = value.elements as ReadonlyArray<Uint8Array | null>;
    const list = {
      dimensions: value.dimensions.length,
      items,
      positions: items.map(position),
    };
    if (vector.form === "constant") this.#constant = list;
    return list;
  }
}

export function jsonError(message: string, sqlState: string): ExecutionError {
  return new ExecutionError(message, "MINNOW_JSON_VALUE", sqlState);
}
