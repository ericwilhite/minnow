/** Owned byte-exact union of genuinely encoded text dictionaries, never per-row strings. */
import type { PhysicalType } from "../types.js";
import {
  newDictionaryId,
  type DictionaryVector,
  type FlatVector,
  type Selection,
} from "../vector/vector.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { Slice, SlicedJob } from "./slices.js";

const MAX_LIMIT = 32768;
const INIT_LIMIT = 128;
const INIT_SLOTS = INIT_LIMIT * 2;
const INIT_BYTES = 1024;
const INIT_BASE = 256 + INIT_SLOTS * 4 + (INIT_LIMIT + 1) * 4 + INIT_LIMIT * 4 + INIT_BYTES;
export class SortDictionary {
  readonly #id = newDictionaryId();
  #slots = new Int32Array(0);
  #offsets = new Int32Array(0);
  #hashes = new Uint32Array(0);
  #bytes = new Uint8Array(0);
  #cache = new WeakMap<FlatVector, Int32Array>();
  #vector: FlatVector | null = null;
  #charged = 0;
  #limit = 0;
  #size = 0;
  #used = 0;
  constructor(
    readonly type: PhysicalType,
    readonly charge: ByteCharge,
  ) {}
  init(): boolean {
    if (!this.charge.allocate(INIT_BASE)) return false;
    this.#charged = INIT_BASE;
    try {
      this.#slots = new Int32Array(INIT_SLOTS).fill(-1);
      this.#offsets = new Int32Array(INIT_LIMIT + 1);
      this.#hashes = new Uint32Array(INIT_LIMIT);
      this.#bytes = new Uint8Array(INIT_BYTES);
      this.#limit = INIT_LIMIT;
      return true;
    } catch (error) {
      this.close();
      throw error;
    }
  }
  #growTable(): boolean {
    if (this.#limit >= MAX_LIMIT) return false;
    const nextLimit = Math.min(MAX_LIMIT, this.#limit * 2);
    const nextSlotsLen = nextLimit * 2;
    const needed = nextSlotsLen * 4 + (nextLimit + 1) * 4 + nextLimit * 4;
    if (!this.charge.allocate(needed)) return false;
    this.#charged += needed;
    const oldBytes = this.#slots.byteLength + this.#offsets.byteLength + this.#hashes.byteLength;
    const nextSlots = new Int32Array(nextSlotsLen).fill(-1);
    const nextOffsets = new Int32Array(nextLimit + 1);
    const nextHashes = new Uint32Array(nextLimit);
    nextOffsets.set(this.#offsets.subarray(0, this.#size + 1));
    nextHashes.set(this.#hashes.subarray(0, this.#size));
    const mask = nextSlotsLen - 1;
    for (let c = 0; c < this.#size; c++) {
      let s = (nextHashes[c] ?? 0) & mask;
      while (nextSlots[s] !== -1) s = (s + 1) & mask;
      nextSlots[s] = c;
    }
    this.#slots = nextSlots;
    this.#offsets = nextOffsets;
    this.#hashes = nextHashes;
    this.#limit = nextLimit;
    this.#vector = null;
    this.charge.free(oldBytes);
    this.#charged -= oldBytes;
    return true;
  }
  *translate(source: FlatVector, slice: Slice): SlicedJob<Int32Array | null> {
    const data = source.data;
    // Nullable entries or another representation keep the general sort's existing recipe.
    if (data.layout !== "varlen" || source.validity !== null) return null;
    const old = this.#cache.get(source);
    if (old && old.length >= source.length) return old;
    const bytes = source.length * 4 + 128;
    if (!this.charge.allocate(bytes)) return null;
    this.#charged += bytes;
    const codes = new Int32Array(source.length);
    if (!(yield* this.#intern(source, null, codes, slice))) return null;
    this.#cache.set(source, codes);
    // Old translation native arrays may still be collected later; keep their conservative
    // charge until close instead of pretending WeakMap collection is a memory free event.
    return codes;
  }
  /**
   * A plain stretch of a dictionary column (a writer that went plain partway through a chunk):
   * each selected valid row is interned into `codes`, which the caller owns and charged. NULL
   * and unselected rows are left as they are; the row validity still marks them. Not cached: a
   * flat batch is never seen again. False at the dictionary's bound, as for `translate`.
   */
  *encode(
    source: FlatVector,
    selection: Selection | null,
    codes: Int32Array,
    slice: Slice,
  ): SlicedJob<boolean> {
    if (source.data.layout !== "varlen") return false;
    return yield* this.#intern(source, selection, codes, slice);
  }
  *#intern(
    source: FlatVector,
    selection: Selection | null,
    codes: Int32Array,
    slice: Slice,
  ): SlicedJob<boolean> {
    const data = source.data,
      validity = source.validity;
    if (data.layout !== "varlen") return false;
    const count = selection === null ? source.length : selection.count;
    for (let i = 0; i < count; i++) {
      const entry = selection === null ? i : (selection.rows[i] ?? 0);
      if (validity !== null && ((validity[entry >>> 5] ?? 0) & (1 << (entry & 31))) === 0) continue;
      const from = data.offsets[entry] ?? 0,
        to = data.offsets[entry + 1] ?? 0;
      let hash = 2166136261;
      for (let at = from; at < to; at++) {
        hash = Math.imul(hash ^ (data.bytes[at] ?? 0), 16777619);
        if ((at & 1023) === 1023 && slice.due()) yield;
      }
      let mask = this.#slots.length - 1;
      let slot = hash & mask,
        code: number;
      for (;;) {
        code = this.#slots[slot] ?? -1;
        if (code < 0) {
          if (this.#size === this.#limit) {
            if (!this.#growTable()) return false;
            mask = this.#slots.length - 1;
            slot = hash & mask;
            while (this.#slots[slot] !== -1) slot = (slot + 1) & mask;
          }
          const needed = this.#used + (to - from);
          if (needed > this.#bytes.length) {
            const capacity = Math.max(needed, this.#bytes.length * 2);
            if (!this.charge.allocate(capacity)) return false;
            this.#charged += capacity;
            const next = new Uint8Array(capacity);
            next.set(this.#bytes);
            const previous = this.#bytes.length;
            this.#bytes = next;
            this.#vector = null;
            this.charge.free(previous);
            this.#charged -= previous;
          }
          code = this.#size++;
          this.#slots[slot] = code;
          this.#hashes[code] = hash >>> 0;
          this.#bytes.set(data.bytes.subarray(from, to), this.#used);
          this.#used = needed;
          this.#offsets[this.#size] = needed;
          break;
        }
        const start = this.#offsets[code] ?? 0,
          end = this.#offsets[code + 1] ?? 0;
        let equal = end - start === to - from;
        for (let k = 0; equal && k < to - from; k++) {
          equal = this.#bytes[start + k] === data.bytes[from + k];
          if ((k & 1023) === 1023 && slice.due()) yield;
        }
        if (equal) break;
        slot = (slot + 1) & mask;
        if (slice.tick()) yield;
      }
      codes[entry] = code;
      if ((i & 127) === 127 && slice.due()) yield;
    }
    return true;
  }
  vector(): FlatVector {
    this.#vector ??= {
      form: "flat",
      type: this.type,
      length: this.#size,
      validity: null,
      data: { layout: "varlen", offsets: this.#offsets, bytes: this.#bytes },
    };
    return this.#vector;
  }
  wrap(codes: FlatVector): DictionaryVector {
    if (codes.data.layout !== "i32") throw new TypeError("Missing dictionary codes");
    return {
      form: "dictionary",
      dictionaryId: this.#id,
      type: this.type,
      length: codes.length,
      validity: codes.validity,
      codes: codes.data.values,
      dictionary: this.vector(),
    };
  }
  close(): void {
    this.#slots = new Int32Array(0);
    this.#offsets = new Int32Array(0);
    this.#hashes = new Uint32Array(0);
    this.#bytes = new Uint8Array(0);
    this.#cache = new WeakMap();
    this.#vector = null;
    this.#limit = 0;
    this.#size = 0;
    this.#used = 0;
    if (this.#charged) this.charge.free(this.#charged);
    this.#charged = 0;
  }
}
