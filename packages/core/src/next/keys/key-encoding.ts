/**
 * The memcomparable key encoding (DECISIONS.md C7), frozen with the format.
 *
 * - **Equality keys** are persisted: key-index runs, run fences and Bloom filters. Equal bytes ⇔
 *   SQL-equal values, so hashing them (xxHash32) agrees with equality.
 * - **Sort keys** are query-time only (sorts, merges, range bounds): unsigned byte order = SQL
 *   order.
 * - **What may be a key** (`indexKeyKind`, checked at DDL): scalar types only. Arrays and
 *   JSON/JSONB cannot be indexed at 1.0 (`UnindexableTypeError`). A query groups and joins JSONB and
 *   arrays by an equality key of its own (structural-key.ts), which `encodeKeyBatch` writes and no
 *   index stores; it sorts them by comparing the stored values (kernels/structural-order.ts). An
 *   enum index is equality-only: its persisted key is the label (labels can be inserted before
 *   others, which changes ranks), so range predicates on an enum never use the index; ORDER BY enum
 *   uses the declaration rank at query time (the sort key below).
 *
 * ## Component layout
 * A key is the concatenation of its components; every component is prefix-free.
 * - Sort-key component: one header byte, then the payload, with the payload's bytes inverted
 *   (`~b`) for DESC. Header (never inverted): NULLS FIRST: null `0x00`, value `0x01`;
 *   NULLS LAST: value `0x01`, null `0x02`. A null has no payload.
 * - Equality-key component: header null `0x00` (null-safe keys only), value `0x01`, payload.
 *
 * ## Payloads (big-endian throughout)
 * | type | payload |
 * | --- | --- |
 * | bool | `0x00` false, `0x01` true |
 * | int32, date | 4 bytes: value XOR 0x8000_0000 (date ±infinity are INT32 min/max: the ends) |
 * | int64, time, timestamp | 8 bytes: value + 2^63 (timestamp ±infinity are INT64 min/max) |
 * | float64, float32 | 8 bytes of the f64 (float32 widened): −0 → +0; every NaN → 0x7FF8…0; then if the sign bit is set invert all bits, else set the sign bit. NaN sorts above +Infinity and equals NaN (PostgreSQL). |
 * | decimal | class byte, then for finite non-zero values the normalized magnitude (below) |
 * | text, bytes | bytes with `0x00` → `0x00 0xFF`, then terminator `0x00 0x01` |
 * | uuid | the 16 bytes |
 * | enum | sort key: rank as u16 (declaration order); equality key: the label as text |
 * | interval | 16 bytes: (months × 30 + days) × 86,400,000,000 + µs, as int128 + 2^127 (PostgreSQL compares the normalized span, so `1 mon` = `30 days`) |
 *
 * Decimal class byte: −Infinity `0x01`, negative `0x02`, zero `0x03`, positive `0x04`,
 * +Infinity `0x05`, NaN `0x06` (PostgreSQL: NaN above +Infinity, NaN = NaN). A finite non-zero
 * value is 0.d₁d₂… × 10^E with d₁ ≠ 0 and no trailing zero digit (so 1.0 = 1.00): E as 4 bytes
 * (E XOR 0x8000_0000), digit pairs as bytes 10a + b + 1 (an odd last digit pairs with 0), then
 * `0x00`. A negative value's exponent, pair and terminator bytes are inverted.
 *
 * Collation: these are C-collation keys; ICU collations are never encoded (DECISIONS.md C8).
 *
 * ## Interfaces
 * - `KeyWriter`: a caller-owned, reusable buffer with one method per payload. Nothing is
 *   allocated per key once it has grown (int64 values outside the safe range and the 128-bit and
 *   wide decimal tiers read BigInts from their vectors).
 * - `encodeKeyBatch`: every active row of a batch into one `KeyBatch` (bytes + offsets), straight
 *   from vectors. This is what operators and run writers use.
 * - `encodeSortKey` / `encodeEqualityKey`: one tuple from `KeyValue`s, returning a copy: for tests,
 *   constants and parameters.
 */
import { xxHash32 } from "../hash/xxhash32.js";
import { writeArrayKey, writeJsonbKey } from "./structural-key.js";
import type { EnumType, PhysicalType } from "../types.js";
import { int128At } from "../vector/int128.js";
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_TARGET_BYTES,
  type Batch,
  type FlatVector,
  type Selection,
  type Vector,
} from "../vector/vector.js";

export class UnindexableTypeError extends Error {
  readonly code = "MINNOW_UNINDEXABLE_TYPE";
  constructor(type: PhysicalType) {
    super(`Columns of type ${type.kind} cannot be indexed`);
    this.name = "UnindexableTypeError";
  }
}

/**
 * How a persisted index over `type` can be used: `ordered` (equality and ranges), `equality`
 * (enum: lookups only). Throws `UnindexableTypeError` for arrays, JSON and locators (DDL refuses).
 */
export function indexKeyKind(type: PhysicalType): "ordered" | "equality" {
  switch (type.kind) {
    case "array":
    case "json":
    case "locator":
      throw new UnindexableTypeError(type);
    case "enum":
      return "equality";
    default:
      return "ordered";
  }
}

export interface DecimalKey {
  readonly coefficient: bigint;
  /** Value = coefficient × 10^−scale. Any integer scale, including negative. */
  readonly scale: number;
  readonly special?: "NaN" | "Infinity" | "-Infinity";
}

export interface IntervalKey {
  readonly months: number;
  readonly days: number;
  readonly micros: bigint;
}

/**
 * One value in key form: boolean (bool); number (int32, date, float64, float32); bigint (int64,
 * time, timestamp); Uint8Array (text, bytes; uuid as 16 bytes; enum as the label's UTF-8);
 * DecimalKey; IntervalKey.
 */
export type KeyValue = boolean | number | bigint | Uint8Array | DecimalKey | IntervalKey;

export interface SortKeyPart {
  readonly type: PhysicalType;
  readonly value: KeyValue | null;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
}

export interface EqualityKeyPart {
  readonly type: PhysicalType;
  readonly value: KeyValue | null;
}

const TWO_32 = 2 ** 32;
const floatBytes = new Uint8Array(8);
const floatScratch = new DataView(floatBytes.buffer);
const TWO_63 = 2n ** 63n;
const TWO_127 = 2n ** 127n;
const MICROS_PER_DAY = 86_400_000_000;

/** Label → rank, built once per enum type: hashed bytes, no decoder per value. */
const enumTables = new WeakMap<EnumType, Map<number, Array<[Uint8Array, number]>>>();

function enumTable(type: EnumType): Map<number, Array<[Uint8Array, number]>> {
  let table = enumTables.get(type);
  if (table === undefined) {
    table = new Map();
    const encoder = new TextEncoder();
    for (const [rank, label] of type.labels.entries()) {
      const bytes = encoder.encode(label);
      const hash = xxHash32(bytes);
      const bucket = table.get(hash) ?? [];
      bucket.push([bytes, rank]);
      table.set(hash, bucket);
    }
    enumTables.set(type, table);
  }
  return table;
}

/** The declaration rank of the label in `bytes[start … end)`. */
export function enumRank(type: EnumType, bytes: Uint8Array, start: number, end: number): number {
  const rank = enumRankOrNone(type, bytes, start, end);
  if (rank < 0) throw new RangeError(`A value is not a label of enum ${type.name}`);
  return rank;
}

/**
 * `enumRank`, or −1 for text that is no label. A dictionary of text cast to an enum may hold such
 * an entry: it is an error only for a row that is read.
 */
export function enumRankOrNone(
  type: EnumType,
  bytes: Uint8Array,
  start: number,
  end: number,
): number {
  for (const [label, rank] of enumTable(type).get(xxHash32(bytes, 0, start, end)) ?? []) {
    if (label.length !== end - start) continue;
    let same = true;
    for (let k = 0; k < label.length && same; k++) same = label[k] === bytes[start + k];
    if (same) return rank;
  }
  return -1;
}

/** A safe integer's decimal digits while `KeyWriter.decimal` encodes it (at most 16; the call is
 * synchronous, so writers share it, as `floatScratch`). */
const SAFE_DIGITS = new Uint8Array(16);

/** Digit `index` of a decimal: of `text`, or of `SAFE_DIGITS` when it is null. */
function digitAt(text: string | null, index: number): number {
  return text === null ? (SAFE_DIGITS[index] ?? 0) : text.charCodeAt(index) - 48;
}

/** Thrown inside a writer when a key would pass its limit or its grant refuses the bytes. */
export class KeyWriterStop extends Error {
  constructor(
    readonly reason: "full" | "denied",
    readonly requiredBytes: number,
  ) {
    super(reason);
  }
}

/**
 * Maximum buffer size `KeyWriter.reset()` retains warm between batches (buffers grown past this
 * shrink back to `initialBytes` and release their excess bytes to the charge).
 */
export const KEY_WRITER_WARM_BYTES = 64 * 1024;

/**
 * A reusable key buffer. With a `charge` (a grant's suballocator, memory/governor.ts rule 4), every
 * byte of capacity is allocated before it exists, a resize allocates the new buffer before freeing
 * the old (growth overlap), and `reset` keeps buffers up to `warmBytes` warm while shrinking
 * oversized buffers back to `initialBytes`. Without one (tuple helpers for constants and tests)
 * it is uncharged.
 */
export class KeyWriter {
  bytes: Uint8Array;
  length = 0;
  /** Capacity growth past this throws `full` (set by `KeyBatch` once it holds a key). */
  limit = Infinity;
  /** Growth never passes this, except to fit exactly one key larger than it. */
  target = Infinity;
  readonly #charge: ByteCharge | null;
  readonly #initialBytes: number;
  readonly #warmBytes: number;

  constructor(
    initialBytes = 256,
    charge: ByteCharge | null = null,
    warmBytes = Math.max(initialBytes, KEY_WRITER_WARM_BYTES),
  ) {
    this.#charge = charge;
    this.#initialBytes = initialBytes;
    this.#warmBytes = Math.max(initialBytes, warmBytes);
    if (charge !== null && !charge.allocate(initialBytes))
      throw new RangeError("A key writer's minimum must be admitted before it is built");
    this.bytes = new Uint8Array(initialBytes);
  }

  /** The size `reset` shrinks oversized buffers back to. */
  get initialBytes(): number {
    return this.#initialBytes;
  }

  /** The largest buffer size `reset` keeps warm without shrinking. */
  get warmBytes(): number {
    return this.#warmBytes;
  }

  /** Bytes this writer keeps across `reset()`. */
  get residentBytes(): number {
    return this.bytes.length <= this.#warmBytes ? this.bytes.length : this.#initialBytes;
  }

  reset(): void {
    this.length = 0;
    if (this.bytes.length > this.#warmBytes) this.shrink();
  }

  /** Empties the buffer and frees all that it grew by, a warm buffer's bytes too. */
  shrink(): void {
    this.length = 0;
    if (this.bytes.length <= this.#initialBytes) return;
    this.#charge?.free(this.bytes.length - this.#initialBytes);
    this.bytes = new Uint8Array(this.#initialBytes);
  }

  /** Returns every byte to the charge. The writer is unusable afterwards. */
  close(): void {
    this.#charge?.free(this.bytes.length);
    this.bytes = new Uint8Array(0);
    this.length = 0;
  }

  /** The bytes written since the last reset (aliases the buffer). */
  view(): Uint8Array {
    return this.bytes.subarray(0, this.length);
  }

  #ensure(extra: number): void {
    const needed = this.length + extra;
    if (needed <= this.bytes.length) return;
    if (needed > this.limit) throw new KeyWriterStop("full", needed);
    let size = Math.max(16, this.bytes.length * 2);
    while (size < needed) size *= 2;
    // Never grow past the target except to fit exactly one oversized key.
    if (this.target !== Infinity) size = Math.min(size, Math.max(needed, this.target));
    if (this.#charge !== null && !this.#charge.allocate(size))
      throw new KeyWriterStop("denied", size);
    const grown = new Uint8Array(size);
    grown.set(this.bytes.subarray(0, this.length));
    this.#charge?.free(this.bytes.length);
    this.bytes = grown;
  }

  byte(value: number): void {
    this.#ensure(1);
    this.bytes[this.length++] = value;
  }

  /** Inverts the bytes written since `start` (a DESC component). */
  invertFrom(start: number): void {
    const bytes = this.bytes;
    const end = this.length;
    for (let index = start; index < end; index++) bytes[index] = ~(bytes[index] ?? 0) & 0xff;
  }

  #u32(value: number): void {
    this.#ensure(4);
    const b = this.bytes;
    b[this.length++] = value >>> 24;
    b[this.length++] = (value >>> 16) & 0xff;
    b[this.length++] = (value >>> 8) & 0xff;
    b[this.length++] = value & 0xff;
  }

  int32(value: number): void {
    this.#u32((value ^ 0x8000_0000) >>> 0);
  }

  /** An int64-family value known to be a safe integer, without a BigInt. */
  safeInt64(value: number): void {
    const high = Math.floor(value / TWO_32);
    this.#u32(((high >>> 0) ^ 0x8000_0000) >>> 0);
    this.#u32(value - high * TWO_32);
  }

  int64(value: bigint): void {
    const biased = value + TWO_63;
    this.#u32(Number(biased >> 32n));
    this.#u32(Number(biased & 0xffff_ffffn));
  }

  float(value: number): void {
    this.#ensure(8);
    floatScratch.setFloat64(0, Number.isNaN(value) ? Number.NaN : value === 0 ? 0 : value);
    const negative = floatBytes[0] !== undefined && floatBytes[0] >= 0x80;
    for (let index = 0; index < 8; index++) {
      const byte = floatBytes[index] ?? 0;
      this.bytes[this.length++] = negative ? ~byte & 0xff : index === 0 ? byte | 0x80 : byte;
    }
  }

  escaped(source: Uint8Array, start = 0, end = source.length): void {
    const len = end - start;
    if (len >= 24) {
      const slice = source.subarray(start, end);
      if (!slice.includes(0)) {
        this.#ensure(len + 2);
        const dst = this.bytes;
        const out = this.length;
        dst.set(slice, out);
        dst[out + len] = 0x00;
        dst[out + len + 1] = 0x01;
        this.length = out + len + 2;
        return;
      }
    } else if (this.length + len + 2 <= this.bytes.length) {
      const dst = this.bytes;
      let out = this.length;
      let hitZero = false;
      for (let index = start; index < end; index++) {
        const byte = source[index] ?? 0;
        if (byte === 0) {
          hitZero = true;
          break;
        }
        dst[out++] = byte;
      }
      if (!hitZero) {
        dst[out++] = 0x00;
        dst[out++] = 0x01;
        this.length = out;
        return;
      }
    }
    // Reserve exactly: each 0x00 expands to two bytes, plus the two-byte terminator.
    let zeros = 0;
    for (let index = start; index < end; index++) if (source[index] === 0) zeros += 1;
    this.#ensure(len + zeros + 2);
    const dst = this.bytes;
    let out = this.length;
    for (let index = start; index < end; index++) {
      const byte = source[index] ?? 0;
      dst[out++] = byte;
      if (byte === 0) dst[out++] = 0xff;
    }
    dst[out++] = 0x00;
    dst[out++] = 0x01;
    this.length = out;
  }

  fixed(source: Uint8Array, start: number, length: number): void {
    this.#ensure(length);
    this.bytes.set(source.subarray(start, start + length), this.length);
    this.length += length;
  }

  enumRank(rank: number): void {
    this.byte(rank >>> 8);
    this.byte(rank & 0xff);
  }

  decimalSpecial(special: "NaN" | "Infinity" | "-Infinity"): void {
    this.byte(special === "-Infinity" ? 0x01 : special === "Infinity" ? 0x05 : 0x06);
  }

  /** A finite decimal: `coefficient` (safe number or bigint) × 10^−scale. */
  decimal(coefficient: number | bigint, scale: number): void {
    // |coefficient|'s digits, most significant first: a safe integer's (at most 16) in the shared
    // digit buffer, a bigint's read from its decimal text, avoiding uncharged per-writer buffers.
    let count = 0;
    let text: string | null = null;
    if (typeof coefficient === "number" && Number.isSafeInteger(coefficient)) {
      if (coefficient === 0) return this.byte(0x03);
      let magnitude = Math.abs(coefficient);
      while (magnitude > 0) {
        SAFE_DIGITS[count++] = magnitude % 10;
        magnitude = Math.floor(magnitude / 10);
      }
      for (let left = 0, right = count - 1; left < right; left++, right--) {
        const swap = SAFE_DIGITS[left] ?? 0;
        SAFE_DIGITS[left] = SAFE_DIGITS[right] ?? 0;
        SAFE_DIGITS[right] = swap;
      }
    } else {
      const big = BigInt(coefficient);
      if (big === 0n) return this.byte(0x03);
      text = (big < 0n ? -big : big).toString();
      count = text.length;
    }
    const negative = typeof coefficient === "number" ? coefficient < 0 : coefficient < 0n;
    let significant = count;
    while (significant > 1 && digitAt(text, significant - 1) === 0) significant -= 1;
    const exponent = count - scale;
    if (Math.abs(exponent) > 0x3fff_ffff) throw new RangeError("NUMERIC exponent out of range");
    this.byte(negative ? 0x02 : 0x04);
    const start = this.length;
    this.#u32((exponent ^ 0x8000_0000) >>> 0);
    for (let index = 0; index < significant; index += 2) {
      const high = digitAt(text, index);
      const low = index + 1 < significant ? digitAt(text, index + 1) : 0;
      this.byte(high * 10 + low + 1);
    }
    this.byte(0x00);
    if (negative) this.invertFrom(start);
  }

  /** An interval's normalized span as int128 + 2^127. */
  interval(months: number, days: number, micros: number | bigint): void {
    const dayMicros = (months * 30 + days) * MICROS_PER_DAY;
    if (
      typeof micros === "number" &&
      Number.isSafeInteger(dayMicros) &&
      Number.isSafeInteger(dayMicros + micros)
    ) {
      const span = dayMicros + micros;
      this.#u32(span < 0 ? 0x7fff_ffff : 0x8000_0000);
      this.#u32(span < 0 ? 0xffff_ffff : 0);
      const high = Math.floor(span / TWO_32);
      this.#u32(high >>> 0);
      this.#u32(span - high * TWO_32);
      return;
    }
    const span = (BigInt(months) * 30n + BigInt(days)) * BigInt(MICROS_PER_DAY) + BigInt(micros);
    const biased = span + TWO_127;
    for (let shift = 96n; shift >= 0n; shift -= 32n)
      this.#u32(Number((biased >> shift) & 0xffff_ffffn));
  }
}

function writeValue(writer: KeyWriter, type: PhysicalType, value: KeyValue, sort: boolean): void {
  switch (type.kind) {
    case "bool":
      return writer.byte(value === true ? 1 : 0);
    case "int32":
    case "date":
      return writer.int32(value as number);
    case "int64":
    case "time":
    case "timestamp":
      return writer.int64(value as bigint);
    case "float64":
    case "float32":
      return writer.float(value as number);
    case "decimal": {
      const decimal = value as DecimalKey;
      if (decimal.special !== undefined) return writer.decimalSpecial(decimal.special);
      return writer.decimal(decimal.coefficient, decimal.scale);
    }
    case "text":
    case "bytes":
      return writer.escaped(value as Uint8Array);
    case "uuid":
      return writer.fixed(value as Uint8Array, 0, 16);
    case "enum": {
      const label = value as Uint8Array;
      return sort ? writer.enumRank(enumRank(type, label, 0, label.length)) : writer.escaped(label);
    }
    case "interval": {
      const { months, days, micros } = value as IntervalKey;
      return writer.interval(months, days, micros);
    }
    case "array":
    case "json":
    case "locator":
      throw new UnindexableTypeError(type);
  }
}

const tupleWriter = new KeyWriter();

/** The sort key of one tuple (a copy). */
export function encodeSortKey(parts: readonly SortKeyPart[]): Uint8Array {
  tupleWriter.reset();
  for (const part of parts) {
    if (part.value === null) {
      tupleWriter.byte(part.nulls === "first" ? 0x00 : 0x02);
      continue;
    }
    tupleWriter.byte(0x01);
    const start = tupleWriter.length;
    writeValue(tupleWriter, part.type, part.value, true);
    if (part.direction === "desc") tupleWriter.invertFrom(start);
  }
  return tupleWriter.view().slice();
}

/** The equality key of one tuple (a copy): equal bytes ⇔ SQL-equal (null-safe). */
export function encodeEqualityKey(parts: readonly EqualityKeyPart[]): Uint8Array {
  tupleWriter.reset();
  for (const part of parts) {
    if (part.value === null) {
      tupleWriter.byte(0x00);
      continue;
    }
    tupleWriter.byte(0x01);
    writeValue(tupleWriter, part.type, part.value, false);
  }
  return tupleWriter.view().slice();
}

/**
 * Exact structural check that `key` contains all `types.length` complete, non-null equality-key
 * components (never a partial composite prefix, empty probe, or truncated key).
 */
export function isCompleteEqualityKey(key: Uint8Array, types: readonly PhysicalType[]): boolean {
  return key.length > 0 && types.length > 0 && equalityKeyEnd(key, types) === key.length;
}

/** Where the non-null components of `types` end that start `key`, or −1 when they do not. */
export function equalityKeyEnd(key: Uint8Array, types: readonly PhysicalType[]): number {
  let at = 0;
  for (const type of types) {
    if (at >= key.length) return -1;
    const header = key[at++];
    if (header !== 0x01) return -1;
    switch (type.kind) {
      case "bool":
        at += 1;
        break;
      case "int32":
      case "date":
        at += 4;
        break;
      case "int64":
      case "time":
      case "timestamp":
      case "float64":
      case "float32":
        at += 8;
        break;
      case "uuid":
      case "interval":
        at += 16;
        break;
      case "text":
      case "bytes":
      case "enum": {
        let terminated = false;
        while (at < key.length) {
          if (key[at] === 0x00) {
            const next = key[at + 1];
            if (next === 0xff) {
              at += 2;
              continue;
            }
            if (next === 0x01) {
              at += 2;
              terminated = true;
              break;
            }
            return -1;
          }
          at += 1;
        }
        if (!terminated) return -1;
        break;
      }
      case "decimal": {
        if (at >= key.length) return -1;
        const cls = key[at++];
        if (cls === 0x01 || cls === 0x03 || cls === 0x05 || cls === 0x06) break;
        if (cls === 0x04 || cls === 0x02) {
          at += 4; // 4-byte exponent
          const term = cls === 0x04 ? 0x00 : 0xff;
          let terminated = false;
          while (at < key.length) {
            if (key[at++] === term) {
              terminated = true;
              break;
            }
          }
          if (!terminated) return -1;
          break;
        }
        return -1;
      }
      default:
        return -1;
    }
    if (at > key.length) return -1;
  }
  return at;
}

/**
 * The value of an equality key's first component, of a column of `type`; null for a type whose
 * values do not read back from their keys as stored (floats, decimals, intervals).
 */
export function firstKeyValue(
  key: Uint8Array,
  type: PhysicalType,
): boolean | bigint | Uint8Array | null {
  const end = equalityKeyEnd(key, [type]);
  if (end < 0) return null;
  const view = new DataView(key.buffer, key.byteOffset, key.byteLength);
  switch (type.kind) {
    case "bool":
      return key[1] === 1;
    case "int32":
    case "date":
      return BigInt(view.getUint32(1)) - 0x8000_0000n;
    case "int64":
    case "time":
    case "timestamp":
      return view.getBigUint64(1) - (1n << 63n);
    case "uuid":
      return key.slice(1, end);
    case "text":
    case "bytes":
    case "enum": {
      const out = new Uint8Array(end - 3);
      let length = 0;
      // A zero byte is stored as `0x00 0xFF`.
      for (let at = 1; at < end - 2; at += key[at] === 0 ? 2 : 1) out[length++] = key[at] ?? 0;
      return out.subarray(0, length);
    }
    default:
      return null;
  }
}

/** Offsets a `KeyBatch` starts with. */
const FIRST_OFFSETS = 65;

export interface KeyColumn {
  readonly vector: Vector;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
}

/**
 * Keys of a batch's active rows: key k is `writer.bytes[offsets[k] … offsets[k + 1])`. Its bytes
 * (key buffer and offsets) are allocated from `charge`; the key buffer stops at `targetBytes`,
 * except that one key larger than the target is held alone.
 */
export class KeyBatch {
  readonly writer: KeyWriter;
  readonly targetBytes: number;
  readonly #charge: ByteCharge;
  offsets: Int32Array;
  count = 0;

  constructor(charge: ByteCharge, targetBytes = BATCH_TARGET_BYTES, initialBytes = 4096) {
    this.#charge = charge;
    this.targetBytes = targetBytes;
    this.writer = new KeyWriter(initialBytes, charge);
    this.writer.target = targetBytes;
    let admitted = false;
    try {
      admitted = charge.allocate(4 * FIRST_OFFSETS);
    } finally {
      // Roll back the writer's buffer: a failed constructor must hold nothing (the write path's
      // budget refuses by throwing).
      if (!admitted) this.writer.close();
    }
    if (!admitted) throw new RangeError("A key batch's minimum must be admitted");
    this.offsets = new Int32Array(FIRST_OFFSETS);
  }

  /** Grows the offsets to `entries`, charged; false if the grant refuses. */
  reserveOffsets(entries: number): boolean {
    if (this.offsets.length >= entries) return true;
    if (!this.#charge.allocate(4 * entries)) return false;
    const grown = new Int32Array(entries);
    grown.set(this.offsets);
    this.#charge.free(4 * this.offsets.length);
    this.offsets = grown;
    return true;
  }

  /**
   * Empties the batch and holds `entries` offsets and `bytes` of keys, charged in one step before
   * what they replace is freed; false (nothing changed but the reset) when that was refused.
   */
  reserve(entries: number, bytes: number): boolean {
    const writer = this.writer;
    writer.reset();
    writer.limit = Infinity;
    this.count = 0;
    const offsets = this.offsets.length < entries ? 4 * entries : 0;
    const buffer = writer.bytes.length < bytes ? bytes : 0;
    if (!this.#charge.allocate(offsets + buffer)) return false;
    let freed = 0;
    if (offsets > 0) {
      freed += this.offsets.byteLength;
      this.offsets = new Int32Array(entries);
    }
    if (buffer > 0) {
      freed += writer.bytes.length;
      writer.bytes = new Uint8Array(buffer);
    }
    this.offsets[0] = 0;
    this.#charge.free(freed);
    return true;
  }

  /** Back to the size it was made with: a step that borrowed its growth can give all of it back. */
  shrink(): void {
    this.writer.shrink();
    this.count = 0;
    if (this.offsets.length <= FIRST_OFFSETS) return;
    this.#charge.free(this.offsets.byteLength - 4 * FIRST_OFFSETS);
    this.offsets = new Int32Array(FIRST_OFFSETS);
  }

  /** Bytes kept between batches: the key writer stays warm up to `warmBytes` (shrinking oversized
   * buffers back to `initialBytes` on reset); the offsets never shrink. */
  get residentBytes(): number {
    return this.writer.residentBytes + this.offsets.byteLength;
  }

  /** Bytes allocated from the charge. */
  get retainedBytes(): number {
    return this.writer.bytes.byteLength + this.offsets.byteLength;
  }

  key(k: number): Uint8Array {
    return this.writer.bytes.subarray(this.offsets[k] ?? 0, this.offsets[k + 1] ?? 0);
  }

  close(): void {
    this.writer.close();
    this.#charge.free(this.offsets.byteLength);
    this.offsets = new Int32Array(0);
  }
}

/**
 * - `done`: keys for every active row from `from` on are in the batch (`encoded` of them).
 * - not done: keys for `encoded` rows from `from` are complete; the next row's key did not fit.
 *   `full`: the batch reached its byte target (emit, then call again from `from + encoded`).
 *   `denied`: the grant refused `requiredBytes` (spill or borrow a loan, then call again).
 */
export type KeyBatchResult =
  | { readonly done: true; readonly encoded: number }
  | {
      readonly done: false;
      readonly encoded: number;
      readonly reason: "full" | "denied";
      readonly requiredBytes: number;
    };

function isValidAt(validity: Uint32Array | null, row: number): boolean {
  return validity === null || ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) !== 0;
}

/** Writes the payload of slot `index` of a flat vector. Returns false for a null slot. */
function writeSlot(writer: KeyWriter, flat: FlatVector, index: number, sort: boolean): boolean {
  if (!isValidAt(flat.validity, index)) return false;
  const data = flat.data;
  const type = flat.type;
  switch (data.layout) {
    case "bool":
      writer.byte(data.values[index] === 1 ? 1 : 0);
      break;
    case "i32":
      writer.int32(data.values[index] ?? 0);
      break;
    case "f64":
    case "f32":
      if (type.kind === "locator") throw new UnindexableTypeError(type);
      writer.float(data.values[index] ?? 0);
      break;
    case "int64":
      if (data.values.repr === "safe") writer.safeInt64(data.values.values[index] ?? 0);
      else writer.int64(data.values.values[index] ?? 0n);
      break;
    case "decimal": {
      const special = data.specials?.[index] ?? 0;
      if (special !== 0) {
        writer.decimalSpecial(special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity");
        break;
      }
      const scale = data.scale ?? data.scales?.[index] ?? 0;
      const coefficients = data.coefficients;
      if (coefficients.repr === "safe") writer.decimal(coefficients.values[index] ?? 0, scale);
      else if (coefficients.repr === "int64")
        writer.decimal(coefficients.values[index] ?? 0n, scale);
      else if (coefficients.repr === "int128")
        writer.decimal(int128At(coefficients.limbs, index), scale);
      else writer.decimal(coefficients.values[index] ?? 0n, scale);
      break;
    }
    case "varlen": {
      const start = data.offsets[index] ?? 0;
      const end = data.offsets[index + 1] ?? 0;
      if (type.kind === "enum" && sort) writer.enumRank(enumRank(type, data.bytes, start, end));
      else if (type.kind === "text" || type.kind === "bytes" || type.kind === "enum")
        writer.escaped(data.bytes, start, end);
      else if (type.kind === "json" && type.binary && !sort)
        writeJsonbKey(writer, data.bytes, start, end);
      else if (type.kind === "array" && !sort)
        writeArrayKey(writer, type.element, data.bytes, start, end);
      else throw new UnindexableTypeError(type);
      break;
    }
    case "fixed16":
      writer.fixed(data.bytes, index * 16, 16);
      break;
    case "interval": {
      const micros = data.micros;
      writer.interval(
        data.months[index] ?? 0,
        data.days[index] ?? 0,
        micros.repr === "safe" ? (micros.values[index] ?? 0) : (micros.values[index] ?? 0n),
      );
      break;
    }
  }
  return true;
}

/** Slot `row` of a vector: the flat vector that holds it and its index there (-1 when null). */
function slotAt(vector: Vector, row: number): { flat: FlatVector; index: number } {
  if (vector.form === "flat") return { flat: vector, index: row };
  if (vector.form === "constant") return { flat: vector.value, index: 0 };
  const index = isValidAt(vector.validity, row) ? (vector.codes[row] ?? 0) : -1;
  return { flat: vector.dictionary, index };
}

/** Appends one column of an equality key, as `encodeKeyBatch` writes it. */
export function writeEqualityPart(writer: KeyWriter, vector: Vector, row: number): void {
  const { flat, index } = slotAt(vector, row);
  const header = writer.length;
  writer.byte(0x01);
  if (index >= 0 && writeSlot(writer, flat, index, false)) return;
  writer.length = header;
  writer.byte(0x00);
}

/**
 * The most bytes `writeEqualityPart` appends, from the stored length alone: a buffer of that size
 * never grows, so a caller short of memory can ask for one step that is certain to suffice.
 */
export function equalityPartBound(vector: Vector, row: number): number {
  const { flat, index } = slotAt(vector, row);
  if (index < 0 || !isValidAt(flat.validity, index)) return 1;
  const { data, type } = flat;
  switch (data.layout) {
    case "bool":
      return 2;
    case "i32":
      return 5;
    case "f64":
    case "f32":
    case "int64":
      return 9;
    case "fixed16":
    case "interval":
      return 17;
    case "decimal": {
      const { coefficients } = data;
      // Class, exponent and end, then a byte for each two digits: at most 16, 19 or 39 digits.
      if (coefficients.repr === "safe" || coefficients.repr === "int64") return 7 + 10;
      if (coefficients.repr === "int128") return 7 + 20;
      // 0.1506 bytes a bit: half a decimal digit for each 3.32 bits.
      return 7 + 2 + Math.ceil(bigintBits(coefficients.values[index] ?? 0n) * 0.151);
    }
    case "varlen": {
      const length = (data.offsets[index + 1] ?? 0) - (data.offsets[index] ?? 0);
      if (type.kind === "json") return 2 + length;
      // A FLOAT4 element takes twice its bytes. A NUMERIC one takes 7 and n stored, and at most 7
      // and 1.21 n here (2.41 decimal digits a byte, two digits to a byte). Others keep theirs.
      if (type.kind === "array")
        return 2 + length * (type.element.kind === "float32" ? 2 : 1) + (length >>> 2);
      // Each 0x00 takes two bytes, and two end the value.
      return 3 + 2 * length;
    }
  }
}

/** Room that is certain to hold row `row`'s equality key in a `KeyBatch` (`encodeOneKey`). */
export function equalityKeyRoom(columns: readonly Vector[], row: number): number {
  return columns.reduce((sum, vector) => sum + equalityPartBound(vector, row), 8);
}

/**
 * The equality key of row `row` alone, for a caller whose memory was refused: `out` takes one
 * buffer of the key's largest size and never grows it. False when `equalityKeyRoom` was refused.
 */
export function encodeOneKey(columns: readonly Vector[], row: number, out: KeyBatch): boolean {
  let bytes = 0;
  for (const vector of columns) bytes += equalityPartBound(vector, row);
  if (!out.reserve(2, bytes)) return false;
  for (const vector of columns) writeEqualityPart(out.writer, vector, row);
  out.offsets[1] = out.writer.length;
  out.count = 1;
  return true;
}

/** No fewer than the bits of `value`'s magnitude. */
function bigintBits(value: bigint): number {
  return 4 * value.toString(16).length;
}

/**
 * Encodes the key of every active row of `batch`, from active index `from` on, into `out`
 * (sort or equality mode), reusing its buffers. Columns are read straight from flat, constant and
 * dictionary vectors. Bounded and charged: see `KeyBatchResult`.
 */
export function encodeKeyBatch(
  mode: "sort" | "equality",
  columns: readonly KeyColumn[],
  batch: Pick<Batch, "length" | "selection">,
  out: KeyBatch,
  from = 0,
): KeyBatchResult {
  const selection: Selection | null = batch.selection;
  const count = (selection === null ? batch.length : selection.count) - from;
  const writer = out.writer;
  writer.reset();
  writer.limit = Infinity;
  out.count = 0;
  if (!out.reserveOffsets(count + 1))
    return { done: false, encoded: 0, reason: "denied", requiredBytes: 4 * (count + 1) };
  out.offsets[0] = 0;
  for (let k = 0; k < count; k++) {
    const keyStart = writer.length;
    const row = selection === null ? from + k : (selection.rows[from + k] ?? 0);
    try {
      for (const column of columns) {
        const vector = column.vector;
        let flat: FlatVector;
        let index: number;
        if (vector.form === "flat") {
          flat = vector;
          index = row;
        } else if (vector.form === "constant") {
          flat = vector.value;
          index = 0;
        } else {
          flat = vector.dictionary;
          index = vector.codes[row] ?? 0;
          if (!isValidAt(vector.validity, row)) index = -1;
        }
        const header = writer.length;
        writer.byte(0x01);
        const ok = index >= 0 && writeSlot(writer, flat, index, mode === "sort");
        if (!ok) {
          writer.length = header;
          writer.byte(mode === "equality" ? 0x00 : column.nulls === "first" ? 0x00 : 0x02);
        } else if (mode === "sort" && column.direction === "desc") writer.invertFrom(header + 1);
      }
    } catch (error) {
      if (!(error instanceof KeyWriterStop)) throw error;
      writer.length = keyStart;
      writer.limit = Infinity;
      return { done: false, encoded: k, reason: error.reason, requiredBytes: error.requiredBytes };
    }
    out.offsets[k + 1] = writer.length;
    out.count = k + 1;
    // Once a key is in, the buffer may not grow past the target for the next one.
    writer.limit = Math.max(out.targetBytes, writer.length);
  }
  writer.limit = Infinity;
  return { done: true, encoded: count };
}
