/** Count-only byte membership: no value ids, key outputs or second seen-marker array. */
import { xxHash32View } from "../../hash/xxhash32.js";
import { OBJECT_OVERHEAD_BYTES } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import type { Selection, Vector, FlatVector } from "../../vector/vector.js";
import { IDENTITY } from "../kernels/vectors.js";
import { Charged, grownCapacity } from "./groups.js";
import { arrayGrowth, payloadBytes } from "./growth.js";
import { DecimalSuffixBitmap } from "./decimal-suffix-bitmap.js";

const EMPTY_BYTES = new Uint8Array(0);
const EMPTY_SLOTS = new Uint32Array(0);
const MAX_ARENA = 0xffff_fffc;
const LITTLE_ENDIAN = new Uint8Array(Uint32Array.of(1).buffer)[0] === 1;

const PRIME1 = 0x9e3779b1;
const PRIME2 = 0x85ebca77;
const PRIME3 = 0xc2b2ae3d;
const PRIME4 = 0x27d4eb2f;
const PRIME5 = 0x165667b1;

/** Exact XXH32 (seed 0) using caller's DataView for 32-bit words and Uint8Array for tail bytes. */
function hashBytes(bytes: Uint8Array, view: DataView, start: number, end: number): number {
  const length = end - start;
  let index = start;
  let hash: number;
  if (length >= 16) {
    let v1 = (PRIME1 + PRIME2) | 0;
    let v2 = PRIME2 | 0;
    let v3 = 0;
    let v4 = -PRIME1 | 0;
    const limit = end - 16;
    while (index <= limit) {
      v1 = (v1 + Math.imul(view.getInt32(index, true), PRIME2)) | 0;
      v1 = Math.imul((v1 << 13) | (v1 >>> 19), PRIME1);
      v2 = (v2 + Math.imul(view.getInt32(index + 4, true), PRIME2)) | 0;
      v2 = Math.imul((v2 << 13) | (v2 >>> 19), PRIME1);
      v3 = (v3 + Math.imul(view.getInt32(index + 8, true), PRIME2)) | 0;
      v3 = Math.imul((v3 << 13) | (v3 >>> 19), PRIME1);
      v4 = (v4 + Math.imul(view.getInt32(index + 12, true), PRIME2)) | 0;
      v4 = Math.imul((v4 << 13) | (v4 >>> 19), PRIME1);
      index += 16;
    }
    hash =
      (((v1 << 1) | (v1 >>> 31)) +
        ((v2 << 7) | (v2 >>> 25)) +
        ((v3 << 12) | (v3 >>> 20)) +
        ((v4 << 18) | (v4 >>> 14))) |
      0;
  } else hash = PRIME5 | 0;
  hash = (hash + length) | 0;
  while (index + 4 <= end) {
    hash = (hash + Math.imul(view.getInt32(index, true), PRIME3)) | 0;
    hash = Math.imul((hash << 17) | (hash >>> 15), PRIME4);
    index += 4;
  }
  while (index < end) {
    hash = (hash + Math.imul(bytes[index] ?? 0, PRIME5)) | 0;
    hash = Math.imul((hash << 11) | (hash >>> 21), PRIME1);
    index++;
  }
  hash ^= hash >>> 15;
  hash = Math.imul(hash, PRIME2);
  hash ^= hash >>> 13;
  hash = Math.imul(hash, PRIME3);
  hash ^= hash >>> 16;
  return hash >>> 0;
}

export function supportsScalarByteDistinct(type: PhysicalType): boolean {
  return (
    type.kind === "text" || type.kind === "bytes" || type.kind === "uuid" || type.kind === "enum"
  );
}

export class ScalarByteDistinct {
  growthBytes(vector: Vector, rows: number): number {
    const migrate = this.#bitmap.active ? Math.min(8, this.#bitmap.count) : 0;
    return (
      4096 +
      this.#bitmap.growthBytes(rows) +
      arrayGrowth(this.#slots.length, 2 * (this.#count + rows + migrate) + 1, 5, true) +
      arrayGrowth(
        this.#arena.length,
        this.#used + payloadBytes(vector) + 12 * (rows + migrate) + migrate * 32,
        1,
      ) +
      (vector.form === "dictionary"
        ? arrayGrowth(this.#translation.length, vector.dictionary.length, 1, true)
        : 0)
    );
  }

  readonly #memory: Charged;
  readonly #bitmap: DecimalSuffixBitmap;
  /** Record offset + 1; a compact byte tag rejects most probes without reading this array. */
  #slots: Uint32Array;
  #tags: Uint8Array;
  #mask = 1023;
  /** 4-byte aligned packed records: uint32 hash, uint32 byte length, bytes, 0..3 pad bytes. */
  #arena: Uint8Array;
  #arena32: Uint32Array;
  #used = 0;
  #count = 0;
  #dictionary = -1;
  #translation: Uint8Array;
  #closed = false;
  constructor(type: PhysicalType, charge: ByteCharge) {
    if (!supportsScalarByteDistinct(type))
      throw new TypeError("A scalar byte distinct argument is required");
    const memory = (this.#memory = new Charged(charge));
    try {
      // Raw byte state metadata plus the optional bitmap helper object.
      memory.take(12 * OBJECT_OVERHEAD_BYTES);
      this.#bitmap = new DecimalSuffixBitmap(memory, type.kind !== "uuid");
      this.#slots = memory.make(Uint32Array, 1024);
      this.#tags = memory.make(Uint8Array, 1024);
      this.#arena = memory.make(Uint8Array, 4096);
      this.#arena32 = new Uint32Array(this.#arena.buffer);
      this.#translation = memory.make(Uint8Array, 0);
    } catch (error) {
      memory.close();
      throw error;
    }
  }
  get count(): number {
    return this.#count + this.#bitmap.count;
  }

  /** Count-only diagnostics; no dictionary code is treated as a value ID. */
  get bitmapCount(): number {
    return this.#bitmap.count;
  }
  get bitmapPages(): number {
    return this.#bitmap.pages;
  }

  #grow(): void {
    const old = this.#slots,
      oldTags = this.#tags,
      memory = this.#memory;
    memory.take(4 * OBJECT_OVERHEAD_BYTES);
    let next: Uint32Array | undefined, tags: Uint8Array | undefined;
    try {
      next = memory.make(Uint32Array, old.length * 2);
      tags = memory.make(Uint8Array, next.length);
      const mask = next.length - 1,
        arena32 = this.#arena32,
        used = this.#used;
      // Read stored hashes in append order, instead of scanning a sparse old table or
      // chasing its record pointers. Growth never hashes input bytes again.
      for (let record = 0; record < used;) {
        const w = record >>> 2;
        const hash = arena32[w] ?? 0;
        const len = arena32[w + 1] ?? 0;
        const tag = hash >>> 24 || 1;
        let at = hash & mask;
        while (tags[at] !== 0) at = (at + 1) & mask;
        next[at] = record + 1;
        tags[at] = tag;
        record = (record + 8 + len + 3) & ~3;
      }
      this.#slots = next;
      this.#tags = tags;
      this.#mask = mask;
      memory.give(old.byteLength + oldTags.byteLength + 4 * OBJECT_OVERHEAD_BYTES);
    } catch (error) {
      if (next !== undefined) memory.give(next.byteLength);
      if (tags !== undefined) memory.give(tags.byteLength);
      memory.give(4 * OBJECT_OVERHEAD_BYTES);
      throw error;
    }
  }
  #reserve(needed: number): void {
    if (needed <= this.#arena.length) return;
    if (needed > MAX_ARENA)
      throw new RangeError("Scalar distinct byte arena exceeds its offset range");
    const old = this.#arena,
      memory = this.#memory;
    memory.take(3 * OBJECT_OVERHEAD_BYTES);
    let next: Uint8Array | undefined;
    try {
      const target = Math.min(MAX_ARENA, (grownCapacity(old.length, needed) + 3) & ~3);
      next = memory.make(Uint8Array, target);
      next.set(old);
      const arena32 = new Uint32Array(next.buffer);
      this.#arena = next;
      this.#arena32 = arena32;
      memory.give(old.byteLength + 3 * OBJECT_OVERHEAD_BYTES);
    } catch (error) {
      if (next !== undefined) memory.give(next.byteLength);
      memory.give(3 * OBJECT_OVERHEAD_BYTES);
      throw error;
    }
  }
  #insertHashed(bytes: Uint8Array, source: DataView, from: number, to: number): boolean {
    const hash = xxHash32View(source, 0, from, to),
      length = to - from,
      tag = hash >>> 24 || 1;
    let slots = this.#slots,
      tags = this.#tags,
      mask = this.#mask,
      arena = this.#arena,
      arena32 = this.#arena32,
      at = hash & mask;
    for (;;) {
      const before = tags[at] ?? 0;
      if (before === 0) break;
      if (before === tag) {
        const record = (slots[at] ?? 0) - 1;
        const w = record >>> 2;
        if (arena32[w] === hash && arena32[w + 1] === length) {
          let b = 0;
          if (LITTLE_ENDIAN) {
            const pWord = w + 2;
            for (; b + 4 <= length; b += 4)
              if (arena32[pWord + (b >>> 2)] !== source.getUint32(from + b, true)) break;
          }
          if (!LITTLE_ENDIAN || b + 4 > length) {
            const payload = record + 8;
            while (b < length && arena[payload + b] === bytes[from + b]) b++;
            if (b === length) return false;
          }
        }
      }
      at = (at + 1) & mask;
    }
    if (2 * (this.#count + 1) > mask + 1) {
      this.#grow();
      slots = this.#slots;
      tags = this.#tags;
      mask = this.#mask;
      at = hash & mask;
      while (tags[at] !== 0) at = (at + 1) & mask;
    }
    const record = this.#used,
      end = (record + 8 + length + 3) & ~3;
    if (end > arena.length) {
      this.#reserve(end);
      arena = this.#arena;
      arena32 = this.#arena32;
    }
    const w = record >>> 2;
    arena32[w] = hash;
    arena32[w + 1] = length;
    const payload = record + 8;
    if (length > 64) {
      this.#memory.take(OBJECT_OVERHEAD_BYTES);
      try {
        arena.set(bytes.subarray(from, to), payload);
      } finally {
        this.#memory.give(OBJECT_OVERHEAD_BYTES);
      }
    } else {
      let b = 0;
      if (LITTLE_ENDIAN) {
        const pWord = w + 2;
        for (; b + 4 <= length; b += 4)
          arena32[pWord + (b >>> 2)] = source.getUint32(from + b, true);
      }
      for (; b < length; b++) arena[payload + b] = bytes[from + b] ?? 0;
    }
    this.#used = end;
    slots[at] = record + 1;
    tags[at] = tag;
    this.#count++;
    return true;
  }

  #copyLong(bytes: Uint8Array, from: number, to: number, payload: number): void {
    this.#memory.take(OBJECT_OVERHEAD_BYTES);
    try {
      this.#arena.set(bytes.subarray(from, to), payload);
    } finally {
      this.#memory.give(OBJECT_OVERHEAD_BYTES);
    }
  }

  /** Migrates the <= 8 bitmap entries into the hash table and disables the bitmap. */
  #maybeDisableBitmap(): boolean {
    if (!this.#bitmap.shouldDisable) return false;
    const needed = this.#bitmap.count;
    // Only disable when hash table + arena can absorb the <= 8 entries without growing.
    const limit = (this.#mask + 1) >>> 1;
    if (this.#count + needed > limit || this.#used + needed * 32 > this.#arena.length) return false;
    const entries = this.#bitmap.drainAndDisable();
    for (const buf of entries) {
      const view = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
      this.#insertHashed(buf, view, 0, buf.length);
    }
    return true;
  }

  /** Hoisted flat-varlen open-addressed insertion for rows `startK .. count` (no try/finally in hot loop). */
  #filterFlatHashed(
    bytes: Uint8Array,
    source: DataView,
    offsets: Int32Array,
    validity: Uint32Array | null,
    rows: Uint16Array | null,
    startK: number,
    count: number,
    out: Selection | null,
  ): number {
    let slots = this.#slots,
      tags = this.#tags,
      mask = this.#mask,
      slotLimit = (mask + 1) >>> 1,
      arena = this.#arena,
      arena32 = this.#arena32,
      used = this.#used,
      ownCount = this.#count;
    const outRows = out === null ? null : out.rows;
    let outCount = out === null ? 0 : out.count;
    let added = 0;
    const dense = rows === null && validity === null;
    for (let k = startK; k < count; k++) {
      const row = dense ? k : rows === null ? k : (rows[k] ?? 0);
      if (!dense && validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0)
        continue;
      const from = offsets[row] ?? 0,
        to = offsets[row + 1] ?? 0,
        length = to - from;
      const hash = hashBytes(bytes, source, from, to);
      const tag = hash >>> 24 || 1;
      let at = hash & mask;
      let duplicate = false;
      for (;;) {
        const before = tags[at] ?? 0;
        if (before === 0) break;
        if (before === tag) {
          const record = (slots[at] ?? 0) - 1;
          const w = record >>> 2;
          if (arena32[w] === hash && arena32[w + 1] === length) {
            let b = 0;
            if (LITTLE_ENDIAN) {
              const pWord = w + 2;
              for (; b + 4 <= length; b += 4)
                if (arena32[pWord + (b >>> 2)] !== source.getUint32(from + b, true)) break;
            }
            if (!LITTLE_ENDIAN || b + 4 > length) {
              const payload = record + 8;
              while (b < length && arena[payload + b] === bytes[from + b]) b++;
              if (b === length) {
                duplicate = true;
                break;
              }
            }
          }
        }
        at = (at + 1) & mask;
      }
      if (duplicate) continue;
      if (ownCount + 1 > slotLimit) {
        this.#used = used;
        this.#count = ownCount;
        if (out !== null) out.count = outCount;
        this.#grow();
        slots = this.#slots;
        tags = this.#tags;
        mask = this.#mask;
        slotLimit = (mask + 1) >>> 1;
        at = hash & mask;
        while (tags[at] !== 0) at = (at + 1) & mask;
      }
      const record = used,
        end = (record + 8 + length + 3) & ~3;
      if (end > arena.length) {
        this.#used = used;
        this.#count = ownCount;
        if (out !== null) out.count = outCount;
        this.#reserve(end);
        arena = this.#arena;
        arena32 = this.#arena32;
      }
      const w = record >>> 2;
      arena32[w] = hash;
      arena32[w + 1] = length;
      const payload = record + 8;
      if (length > 64) {
        this.#used = used;
        this.#count = ownCount;
        if (out !== null) out.count = outCount;
        this.#copyLong(bytes, from, to, payload);
      } else {
        let b = 0;
        if (LITTLE_ENDIAN) {
          const pWord = w + 2;
          for (; b + 4 <= length; b += 4)
            arena32[pWord + (b >>> 2)] = source.getUint32(from + b, true);
        }
        for (; b < length; b++) arena[payload + b] = bytes[from + b] ?? 0;
      }
      used = end;
      slots[at] = record + 1;
      tags[at] = tag;
      ownCount++;
      added++;
      if (outRows !== null) outRows[outCount++] = row;
    }
    this.#used = used;
    this.#count = ownCount;
    if (out !== null) out.count = outCount;
    return added;
  }

  /** Handles remaining rows `[startK .. count)` when a flat varlen batch mixes suffix and ordinary keys. */
  #filterFlatMixed(
    bytes: Uint8Array,
    source: DataView,
    offsets: Int32Array,
    validity: Uint32Array | null,
    rows: Uint16Array | null,
    startK: number,
    count: number,
    out: Selection | null,
  ): number {
    const bitmap = this.#bitmap;
    const outRows = out === null ? null : out.rows;
    let outCount = out === null ? 0 : out.count;
    let added = 0;
    for (let k = startK; k < count; k++) {
      const row = rows === null ? k : (rows[k] ?? 0);
      if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
      const from = offsets[row] ?? 0,
        to = offsets[row + 1] ?? 0;
      if (bitmap.mayMatch(bytes, from, to)) {
        const membership = bitmap.insertBytes(bytes, from, to);
        if (membership !== null) {
          if (membership) {
            added++;
            if (outRows !== null) outRows[outCount++] = row;
          }
          continue;
        }
      }
      bitmap.recordMiss();
      if (this.#insertHashed(bytes, source, from, to)) {
        added++;
        if (outRows !== null) outRows[outCount++] = row;
      }
      if (this.#maybeDisableBitmap()) {
        if (out !== null) out.count = outCount;
        added += this.#filterFlatHashed(bytes, source, offsets, validity, rows, k + 1, count, out);
        return added;
      }
    }
    if (out !== null) out.count = outCount;
    return added;
  }

  *members(): Generator<{ group: number; id: number } | undefined, void, void> {
    let count = 0;
    for (let at = 0; at < this.#used;) {
      const len = this.#arena32[(at >>> 2) + 1] ?? 0;
      yield { group: 0, id: at };
      if ((++count & 511) === 0) yield;
      at = (at + 8 + len + 3) & ~3;
    }
    yield* this.#bitmap.members();
  }
  memberBytes(id: number): number {
    if (id < 0) return this.#bitmap.memberBytes(id);
    return 8 + (this.#arena32[(id >>> 2) + 1] ?? 0);
  }
  memberValue(id: number, type: PhysicalType): FlatVector {
    if (id < 0) return this.#bitmap.memberValue(id, type);
    const length = this.#arena32[(id >>> 2) + 1] ?? 0;
    if (type.kind === "uuid")
      return {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "fixed16", bytes: this.#arena.subarray(id + 8, id + 8 + length) },
      };
    return {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: {
        layout: "varlen",
        offsets: Int32Array.of(0, length),
        bytes: this.#arena.subarray(id + 8, id + 8 + length),
      },
    };
  }

  /** Count-only fast path for scalar COUNT(DISTINCT): avoids writing `out.rows`. */
  countNew(vector: Vector, length: number, rows: Selection | null): number {
    return this.#run(vector, length, rows, null);
  }

  /** Same first-new-row selection contract as DistinctSet, restricted to scalar byte COUNT.
   * When `countOnly` is true, records only `out.count` without writing `out.rows`. */
  filter(
    vector: Vector,
    _gids: Int32Array,
    length: number,
    rows: Selection | null,
    scalar: boolean,
    out: Selection,
    countOnly = false,
  ): Selection {
    if (!scalar) throw new TypeError("Scalar distinct cannot serve grouped aggregates");
    if (countOnly) {
      out.count = this.#run(vector, length, rows, null);
    } else {
      out.count = 0;
      this.#run(vector, length, rows, out);
    }
    return out;
  }

  #run(vector: Vector, length: number, rows: Selection | null, out: Selection | null): number {
    if (this.#closed) throw new TypeError("Scalar distinct set is closed");
    const count = rows === null ? length : rows.count;
    if (count === 0) return 0;
    const active = rows === null ? IDENTITY : rows.rows,
      constant = vector.form === "constant";
    const flat =
      vector.form === "dictionary" ? vector.dictionary : constant ? vector.value : vector;
    const data = flat.data;
    if (data.layout !== "varlen" && data.layout !== "fixed16")
      throw new TypeError("Byte distinct vector required");
    const validity = constant ? vector.value.validity : vector.validity;
    if (constant && validity !== null && ((validity[0] ?? 0) & 1) === 0) return 0;
    // Fast flat varlen path: try suffix bitmap BEFORE allocating DataView or try/finally.
    if (vector.form === "flat" && data.layout === "varlen") {
      const bytes = data.bytes;
      const rowSlice = rows === null ? null : rows.rows;
      let startK = 0;
      let bitmapAdded = 0;
      let mixed = false;
      if (this.#bitmap.active) {
        const before = this.#bitmap.count;
        const done = this.#bitmap.filterFlatPrefix(
          bytes,
          data.offsets,
          validity,
          rowSlice,
          count,
          out,
        );
        bitmapAdded = this.#bitmap.count - before;
        if (done >= count) return bitmapAdded;
        if (done >= 0) {
          startK = done;
          mixed = true;
        }
      }
      this.#memory.take(OBJECT_OVERHEAD_BYTES);
      try {
        const source = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
        const added = mixed
          ? this.#filterFlatMixed(
              bytes,
              source,
              data.offsets,
              validity,
              rowSlice,
              startK,
              count,
              out,
            )
          : this.#filterFlatHashed(
              bytes,
              source,
              data.offsets,
              validity,
              rowSlice,
              startK,
              count,
              out,
            );
        return bitmapAdded + added;
      } finally {
        this.#memory.give(OBJECT_OVERHEAD_BYTES);
      }
    }
    if (vector.form === "dictionary") {
      if (this.#translation.length < vector.dictionary.length) {
        const old = this.#translation;
        this.#memory.take(2 * OBJECT_OVERHEAD_BYTES);
        let next: Uint8Array | undefined;
        try {
          next = this.#memory.make(Uint8Array, Math.max(vector.dictionary.length, old.length * 2));
          next.set(old);
          this.#translation = next;
          this.#memory.give(old.byteLength);
        } catch (error) {
          if (next !== undefined) this.#memory.give(next.byteLength);
          throw error;
        } finally {
          this.#memory.give(2 * OBJECT_OVERHEAD_BYTES);
        }
      }
      if (this.#dictionary !== vector.dictionaryId) {
        this.#translation.fill(0);
        this.#dictionary = vector.dictionaryId;
      }
    }
    this.#memory.take(OBJECT_OVERHEAD_BYTES);
    try {
      const bytes = data.bytes;
      const source = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
      if (constant) {
        const from = data.layout === "varlen" ? (data.offsets[0] ?? 0) : 0;
        const end = data.layout === "varlen" ? (data.offsets[1] ?? 0) : 16;
        const membership = this.#bitmap.active ? this.#bitmap.insertBytes(bytes, from, end) : null;
        if (membership ?? this.#insertHashed(bytes, source, from, end)) {
          if (out !== null) {
            out.rows[0] = active[0] ?? 0;
            out.count = 1;
          }
          return 1;
        }
        return 0;
      }
      const bitmap = this.#bitmap.active;
      let added = 0;
      for (let k = 0; k < count; k++) {
        const row = active[k] ?? 0;
        if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
        const slot = vector.form === "dictionary" ? (vector.codes[row] ?? 0) : row;
        if (vector.form === "dictionary" && this.#translation[slot] === 1) continue;
        const from = data.layout === "varlen" ? (data.offsets[slot] ?? 0) : slot * 16;
        const end = data.layout === "varlen" ? (data.offsets[slot + 1] ?? 0) : from + 16;
        const membership = bitmap ? this.#bitmap.insertBytes(bytes, from, end) : null;
        if (membership ?? this.#insertHashed(bytes, source, from, end)) {
          added++;
          if (out !== null) out.rows[out.count++] = row;
        }
        if (vector.form === "dictionary") this.#translation[slot] = 1;
      }
      return added;
    } finally {
      this.#memory.give(OBJECT_OVERHEAD_BYTES);
    }
  }
  close(): void {
    this.#closed = true;
    this.#slots = EMPTY_SLOTS;
    this.#tags = EMPTY_BYTES;
    this.#arena = EMPTY_BYTES;
    this.#arena32 = EMPTY_SLOTS;
    this.#translation = EMPTY_BYTES;
    this.#bitmap.close();
    this.#memory.close();
  }
}
