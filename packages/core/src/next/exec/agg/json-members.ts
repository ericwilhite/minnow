/**
 * The members of one object whose keys must be put in order or checked for repeats, staged in
 * fixed buffers. A group that fits is ordered here, in memory. A larger one goes to the shared
 * external sort in the same rows, `MEMBER_TYPES` in `MEMBER_ORDER`: a batch each time a buffer fills.
 */
import type { PhysicalType } from "../../types.js";
import type { Batch, FlatVector, Vector } from "../../vector/vector.js";
import { EMPTY_BLOB, type JsonBlob } from "./json-blobs.js";
import type { SortColumn } from "../sort-keys.js";

const TEXT: PhysicalType = { kind: "text" },
  INT4: PhysicalType = { kind: "int32", bits: 32 },
  INT8: PhysicalType = { kind: "int64" },
  BYTES: PhysicalType = { kind: "bytes" };
/** Raw key, its length, its place in the input, what the value bytes are, the value bytes. */
export const MEMBER_TYPES: readonly PhysicalType[] = [TEXT, INT4, INT8, INT4, BYTES];
/** JSONB's key order: shorter first, then bytes. Equal keys keep their input order. */
export const MEMBER_ORDER: readonly SortColumn[] = [
  { column: 1, direction: "asc", nulls: "last", collation: null },
  { column: 0, direction: "asc", nulls: "last", collation: "C" },
  { column: 2, direction: "asc", nulls: "last", collation: null },
];
/** The value bytes are the value's text; there is no value (a skipped NULL); or they are a blob's reference. */
export const INLINE = 0,
  SKIPPED = 1,
  BLOB = 2;
const ROWS = 1024;
const KEY_BYTES = 24576;
export const MEMBERS_BYTES = KEY_BYTES + 32 * ROWS + 2048;
/** Six float64 numbers. */
export const BLOB_REFERENCE_BYTES = 48;

export function writeBlobReference(blob: JsonBlob, out: Uint8Array, at: number): number {
  const view = new DataView(out.buffer, out.byteOffset + at, BLOB_REFERENCE_BYTES);
  for (const [k, value] of [
    blob.head?.offset ?? 0,
    blob.head?.length ?? 0,
    blob.head?.checksum ?? 0,
    blob.pages,
    blob.maximum,
    blob.bytes,
  ].entries())
    view.setFloat64(8 * k, value, true);
  return at + BLOB_REFERENCE_BYTES;
}
export function blobReference(bytes: Uint8Array): JsonBlob {
  const view = new DataView(bytes.buffer, bytes.byteOffset, BLOB_REFERENCE_BYTES),
    at = (k: number): number => view.getFloat64(8 * k, true);
  return at(3) === 0
    ? EMPTY_BLOB
    : {
        head: { offset: at(0), length: at(1), checksum: at(2) },
        pages: at(3),
        maximum: at(4),
        bytes: at(5),
      };
}

export class JsonMembers {
  count = 0;
  readonly keys = new Uint8Array(KEY_BYTES);
  /** Member `k` has key bytes `keyAt[k] … keyAt[k + 1]`, and value bytes likewise. */
  readonly keyAt = new Int32Array(ROWS + 1);
  readonly valueAt = new Int32Array(ROWS + 1);
  readonly #lengths = new Int32Array(ROWS);
  readonly #kinds = new Int32Array(ROWS);
  readonly #places = new Float64Array(ROWS);
  readonly #order = new Int32Array(ROWS);
  get full(): boolean {
    return this.count === ROWS;
  }
  /** Where the next key goes. */
  get keyEnd(): number {
    return this.keyAt[this.count] ?? 0;
  }
  /** Commits a member: its key ends at `keyEnd`, its value at `valueEnd` in the values' buffer. */
  add(keyEnd: number, valueEnd: number, place: number, kind: number): void {
    const k = this.count++;
    this.#lengths[k] = keyEnd - (this.keyAt[k] ?? 0);
    this.#kinds[k] = kind;
    this.#places[k] = place;
    this.keyAt[k + 1] = keyEnd;
    this.valueAt[k + 1] = valueEnd;
  }
  clear(): void {
    this.count = 0;
  }
  kind(k: number): number {
    return this.#kinds[k] ?? 0;
  }
  place(k: number): number {
    return this.#places[k] ?? 0;
  }
  compareKeys(a: number, b: number): number {
    const { keys, keyAt } = this,
      length = this.#lengths[a] ?? 0,
      shorter = length - (this.#lengths[b] ?? 0);
    if (shorter !== 0) return shorter;
    const left = keyAt[a] ?? 0,
      right = keyAt[b] ?? 0;
    for (let i = 0; i < length; i++) {
      const difference = (keys[left + i] ?? 0) - (keys[right + i] ?? 0);
      if (difference !== 0) return difference;
    }
    return 0;
  }
  /** The staged members in `MEMBER_ORDER`. They came in input order, so members order equal keys. */
  ordered(): Int32Array {
    const order = this.#order.subarray(0, this.count);
    let sorted = true;
    for (let k = 0; k < order.length; k++) {
      order[k] = k;
      if (sorted && k > 0 && this.compareKeys(k - 1, k) > 0) sorted = false;
    }
    return sorted ? order : order.sort((a, b) => this.compareKeys(a, b) || a - b);
  }
  /** The staged members for the external sort, borrowed until the next `clear`. */
  batch(values: Uint8Array): Batch {
    return this.#rows(this.count, this.keys, this.keyAt, values, this.valueAt);
  }
  /** One member whose key is too long to stage. Nothing else is staged. */
  single(key: Uint8Array, value: Uint8Array, place: number, kind: number): Batch {
    this.#lengths[0] = key.length;
    this.#kinds[0] = kind;
    this.#places[0] = place;
    return this.#rows(1, key, Int32Array.of(0, key.length), value, Int32Array.of(0, value.length));
  }
  #rows(
    length: number,
    keys: Uint8Array,
    keyAt: Int32Array,
    values: Uint8Array,
    valueAt: Int32Array,
  ): Batch {
    const flat = (type: PhysicalType, data: FlatVector["data"]): Vector => ({
      form: "flat",
      type,
      length,
      validity: null,
      data,
    });
    return {
      length,
      selection: null,
      columns: [
        flat(TEXT, { layout: "varlen", bytes: keys, offsets: keyAt }),
        flat(INT4, { layout: "i32", values: this.#lengths }),
        flat(INT8, { layout: "int64", values: { repr: "safe", values: this.#places } }),
        flat(INT4, { layout: "i32", values: this.#kinds }),
        flat(BYTES, { layout: "varlen", bytes: values, offsets: valueAt }),
      ],
    };
  }
}
