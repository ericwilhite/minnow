/** Equality-class IDs owned by one admitted, non-replaying star pipeline.
 * The caller funds every codebook resize/translation and its complete output dictionary
 * before construction. Source predicates run before encode; no borrowed text is retained.
 * The unchanged native joins keep their original traversal and transition order.
 */
import type { ByteCharge } from "../vector/varlen.js";
import {
  BATCH_ROWS,
  newDictionaryId,
  type Batch,
  type FlatVector,
  type Vector,
} from "../vector/vector.js";
import type { StarDictionaryShape } from "./star-shape.js";
import { Charged } from "./agg/groups.js";
import { IDENTITY, isValidSlot } from "./kernels/vectors.js";

const INITIAL_SLOTS = 256;
const INITIAL_ENTRIES = 128;
const INITIAL_BYTES = 1024;
const EMPTY_I32 = new Int32Array(0);
const EMPTY_U32 = new Uint32Array(0);
const EMPTY_U8 = new Uint8Array(0);
const TEXT_TYPE = { kind: "text" } as const;

function fnv1a(bytes: Uint8Array, start: number, end: number): number {
  let h = 2166136261;
  for (let i = start; i < end; i++) {
    h = Math.imul(h ^ (bytes[i] ?? 0), 16777619);
  }
  return h >>> 0;
}

function bytesEqualAt(
  a: Uint8Array,
  aStart: number,
  b: Uint8Array,
  bStart: number,
  len: number,
): boolean {
  for (let i = 0; i < len; i++) {
    if (a[aStart + i] !== b[bStart + i]) return false;
  }
  return true;
}

/**
 * Single-column UTF-8 text interner funded strictly through `Charged`:
 * maps distinct non-null strings to dense `int32` IDs (`0 .. size - 1`) without per-batch
 * `GroupTable` tuple/DataView overhead, caching dictionary translations per `dictionaryId`.
 */
class StarTextBook {
  readonly #memory: Charged;
  #slots: Int32Array;
  #hashes: Uint32Array;
  #offsets: Int32Array;
  #bytes: Uint8Array;
  #translation: Int32Array = EMPTY_I32;
  #dictionaryId = -1;
  #dictionaryLength = 0;
  #size = 0;
  #used = 0;
  #closed = false;

  constructor(charge: ByteCharge) {
    this.#memory = new Charged(charge);
    try {
      this.#slots = this.#memory.make(Int32Array, INITIAL_SLOTS).fill(-1);
      this.#hashes = this.#memory.make(Uint32Array, INITIAL_ENTRIES);
      this.#offsets = this.#memory.make(Int32Array, INITIAL_ENTRIES + 1);
      this.#bytes = this.#memory.make(Uint8Array, INITIAL_BYTES);
    } catch (error) {
      this.close();
      throw error;
    }
  }

  #growSlots(): void {
    const nextCap = this.#slots.length * 2;
    const next = this.#memory.make(Int32Array, nextCap).fill(-1);
    const mask = nextCap - 1;
    const hashes = this.#hashes;
    for (let id = 0; id < this.#size; id++) {
      let s = (hashes[id] ?? 0) & mask;
      while ((next[s] ?? -1) >= 0) s = (s + 1) & mask;
      next[s] = id;
    }
    this.#memory.give(this.#slots.byteLength);
    this.#slots = next;
  }

  #intern(src: Uint8Array, from: number, to: number): number {
    const len = to - from;
    const hash = fnv1a(src, from, to);
    let slots = this.#slots;
    let mask = slots.length - 1;
    let s = hash & mask;
    let bytes = this.#bytes;
    let offsets = this.#offsets;
    for (;;) {
      const cand = slots[s] ?? -1;
      if (cand < 0) {
        if ((this.#size + 1) * 2 > slots.length) {
          this.#growSlots();
          slots = this.#slots;
          mask = slots.length - 1;
          s = hash & mask;
          while ((slots[s] ?? -1) >= 0) s = (s + 1) & mask;
        }
        const id = this.#size;
        if (id >= this.#hashes.length) {
          const nextEntries = this.#hashes.length * 2;
          const nextHashes = this.#memory.make(Uint32Array, nextEntries);
          nextHashes.set(this.#hashes);
          this.#memory.give(this.#hashes.byteLength);
          this.#hashes = nextHashes;
          const nextOffsets = this.#memory.make(Int32Array, nextEntries + 1);
          nextOffsets.set(offsets);
          this.#memory.give(offsets.byteLength);
          this.#offsets = nextOffsets;
          offsets = nextOffsets;
        }
        const needed = this.#used + len;
        if (needed > bytes.length) {
          let nextCap = bytes.length * 2;
          while (nextCap < needed) nextCap *= 2;
          const nextBytes = this.#memory.make(Uint8Array, nextCap);
          nextBytes.set(bytes.subarray(0, this.#used));
          this.#memory.give(bytes.byteLength);
          this.#bytes = nextBytes;
          bytes = nextBytes;
        }
        slots[s] = id;
        this.#hashes[id] = hash;
        for (let i = 0; i < len; i++) bytes[this.#used + i] = src[from + i] ?? 0;
        this.#used = needed;
        this.#size = id + 1;
        offsets[this.#size] = needed;
        return id;
      }
      const cStart = offsets[cand] ?? 0;
      const cEnd = offsets[cand + 1] ?? 0;
      if (
        (this.#hashes[cand] ?? 0) === hash &&
        cEnd - cStart === len &&
        bytesEqualAt(bytes, cStart, src, from, len)
      ) {
        return cand;
      }
      s = (s + 1) & mask;
    }
  }

  assign(vector: Vector, length: number, selection: Batch["selection"], outIds: Int32Array): void {
    const count = selection === null ? length : selection.count;
    if (count === 0) return;
    if (vector.form === "dictionary") {
      const dict = vector.dictionary;
      if (dict.data.layout !== "varlen") throw new TypeError("Star book expects text varlen");
      const dictLen = dict.length;
      if (this.#dictionaryId !== vector.dictionaryId) {
        this.#dictionaryId = vector.dictionaryId;
        this.#dictionaryLength = 0;
      }
      if (this.#translation.length < dictLen) {
        const nextLen = Math.max(dictLen, this.#translation.length * 2, 64);
        const next = this.#memory.make(Int32Array, nextLen);
        if (this.#dictionaryLength > 0)
          next.set(this.#translation.subarray(0, this.#dictionaryLength));
        if (this.#translation.byteLength > 0) this.#memory.give(this.#translation.byteLength);
        this.#translation = next;
      }
      if (dictLen > this.#dictionaryLength) {
        this.#translation.fill(-1, this.#dictionaryLength, dictLen);
        this.#dictionaryLength = dictLen;
      }
      const trans = this.#translation;
      const codes = vector.codes;
      const validity = vector.validity;
      const dBytes = dict.data.bytes;
      const dOffsets = dict.data.offsets;
      if (selection === null) {
        if (validity === null) {
          for (let i = 0; i < count; i++) {
            const code = codes[i] ?? 0;
            let id = trans[code] ?? -1;
            if (id < 0) {
              id = this.#intern(dBytes, dOffsets[code] ?? 0, dOffsets[code + 1] ?? 0);
              trans[code] = id;
            }
            outIds[i] = id;
          }
        } else {
          for (let i = 0; i < count; i++) {
            if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
              outIds[i] = 0;
              continue;
            }
            const code = codes[i] ?? 0;
            let id = trans[code] ?? -1;
            if (id < 0) {
              id = this.#intern(dBytes, dOffsets[code] ?? 0, dOffsets[code + 1] ?? 0);
              trans[code] = id;
            }
            outIds[i] = id;
          }
        }
      } else {
        const rows = selection.rows;
        if (validity === null) {
          for (let k = 0; k < count; k++) {
            const i = rows[k] ?? 0;
            const code = codes[i] ?? 0;
            let id = trans[code] ?? -1;
            if (id < 0) {
              id = this.#intern(dBytes, dOffsets[code] ?? 0, dOffsets[code + 1] ?? 0);
              trans[code] = id;
            }
            outIds[i] = id;
          }
        } else {
          for (let k = 0; k < count; k++) {
            const i = rows[k] ?? 0;
            if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
              outIds[i] = 0;
              continue;
            }
            const code = codes[i] ?? 0;
            let id = trans[code] ?? -1;
            if (id < 0) {
              id = this.#intern(dBytes, dOffsets[code] ?? 0, dOffsets[code + 1] ?? 0);
              trans[code] = id;
            }
            outIds[i] = id;
          }
        }
      }
      return;
    }

    if (vector.form === "constant") {
      const value = vector.value;
      if (value.data.layout !== "varlen") throw new TypeError("Star book expects text varlen");
      const valid = value.validity === null || ((value.validity[0] ?? 0) & 1) !== 0;
      const id = valid
        ? this.#intern(value.data.bytes, value.data.offsets[0] ?? 0, value.data.offsets[1] ?? 0)
        : 0;
      if (selection === null) {
        outIds.fill(id, 0, count);
      } else {
        const rows = selection.rows;
        for (let k = 0; k < count; k++) outIds[rows[k] ?? 0] = id;
      }
      return;
    }

    if (vector.data.layout !== "varlen") throw new TypeError("Star book expects text varlen");
    const srcBytes = vector.data.bytes;
    const srcOffsets = vector.data.offsets;
    const validity = vector.validity;
    if (selection === null) {
      if (validity === null) {
        for (let i = 0; i < count; i++) {
          outIds[i] = this.#intern(srcBytes, srcOffsets[i] ?? 0, srcOffsets[i + 1] ?? 0);
        }
      } else {
        for (let i = 0; i < count; i++) {
          if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
            outIds[i] = 0;
            continue;
          }
          outIds[i] = this.#intern(srcBytes, srcOffsets[i] ?? 0, srcOffsets[i + 1] ?? 0);
        }
      }
    } else {
      const rows = selection.rows;
      if (validity === null) {
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          outIds[i] = this.#intern(srcBytes, srcOffsets[i] ?? 0, srcOffsets[i + 1] ?? 0);
        }
      } else {
        for (let k = 0; k < count; k++) {
          const i = rows[k] ?? 0;
          if (((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0) {
            outIds[i] = 0;
            continue;
          }
          outIds[i] = this.#intern(srcBytes, srcOffsets[i] ?? 0, srcOffsets[i + 1] ?? 0);
        }
      }
    }
  }

  emitDictionary(): FlatVector {
    const offsets = this.#memory.make(Int32Array, this.#size + 1);
    offsets.set(this.#offsets.subarray(0, this.#size + 1));
    const bytes = this.#memory.make(Uint8Array, this.#used);
    bytes.set(this.#bytes.subarray(0, this.#used));
    return {
      form: "flat",
      type: TEXT_TYPE,
      length: this.#size,
      validity: null,
      data: { layout: "varlen", bytes, offsets },
    };
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#slots = EMPTY_I32;
    this.#hashes = EMPTY_U32;
    this.#offsets = EMPTY_I32;
    this.#bytes = EMPTY_U8;
    this.#translation = EMPTY_I32;
    this.#memory.close();
  }
}

interface EncodedColumn {
  readonly book: number;
  readonly column: number;
  readonly ids: Int32Array;
  readonly validity: Uint32Array;
}
export class StarDictionaryBooks {
  readonly #memory: Charged;
  readonly #books: StarTextBook[] = [];
  readonly #sources = new Map<number, readonly EncodedColumn[]>();
  readonly #dictionaries: Array<FlatVector | undefined> = [];
  readonly #dictionaryIds: number[] = [];
  #closed = false;
  constructor(
    readonly shape: StarDictionaryShape,
    charge: ByteCharge,
  ) {
    this.#memory = new Charged(charge);
    try {
      for (const book of shape.books) {
        if (book.sources.length === 0) throw new Error("Star book has no source");
        this.#books.push(new StarTextBook(charge));
      }
      for (const scan of shape.scans) {
        const columns: EncodedColumn[] = [];
        for (const [column, book] of (shape.columns.get(scan.id) ?? []).entries()) {
          if (book < 0) continue;
          columns.push({
            book,
            column,
            ids: this.#memory.make(Int32Array, BATCH_ROWS),
            validity: this.#memory.make(Uint32Array, BATCH_ROWS / 32),
          });
        }
        this.#sources.set(scan.id, columns);
      }
    } catch (error) {
      this.close();
      throw error;
    }
  }
  encode(scan: number, batch: Batch): Batch {
    if (this.#closed) throw new Error("Star dictionaries closed");
    if (batch.length > BATCH_ROWS) throw new RangeError("Star input exceeds its bounded step");
    const fields = this.#sources.get(scan);
    if (!fields) throw new Error("Missing star source recipe");
    const columns = [...batch.columns];
    for (const field of fields) {
      const vector = columns[field.column],
        book = this.#books[field.book];
      if (!vector || !book) throw new Error("Missing star source book");
      if (this.#dictionaries[field.book]) throw new Error("Star input resumed after delivery");
      book.assign(vector, batch.length, batch.selection, field.ids);
      let nullable = false;
      if (vector.form === "constant" ? !isValidSlot(vector, 0) : vector.validity !== null) {
        const active = batch.selection?.rows ?? IDENTITY,
          count = batch.selection?.count ?? batch.length;
        field.validity.fill(0);
        for (let k = 0; k < count; k++) {
          const row = active[k] ?? 0;
          if (isValidSlot(vector, row))
            field.validity[row >>> 5] = (field.validity[row >>> 5] ?? 0) | (1 << (row & 31));
          else nullable = true;
        }
      }
      columns[field.column] = {
        form: "flat",
        type: { kind: "int32", bits: 32 },
        length: batch.length,
        validity: nullable ? field.validity : null,
        data: { layout: "i32", values: field.ids },
      };
    }
    return { ...batch, columns };
  }
  /** Only after every input finished. Output buffers remain owned through downstream ready. */
  decode(batch: Batch): Batch {
    if (this.#closed) throw new Error("Star dictionaries closed");
    if (batch.length > BATCH_ROWS) throw new RangeError("Star output exceeds its bounded step");
    const columns: Vector[] = [...batch.columns];
    for (const [column, book] of this.shape.groupBooks.entries()) {
      const table = this.#books[book],
        vector = columns[column];
      if (!table || !vector) throw new Error("Missing star delivery book");
      // AggregateOperator emits group keys as owned flat vectors. Borrow their exact ID
      // buffer/validity through downstream readiness, just as its ordinary output does.
      if (vector.form !== "flat" || vector.data.layout !== "i32")
        throw new Error("Star group is not a flat class ID");
      let dictionary = this.#dictionaries[book];
      if (!dictionary) {
        dictionary = table.emitDictionary();
        this.#dictionaries[book] = dictionary;
        this.#dictionaryIds[book] = newDictionaryId();
      }
      columns[column] = {
        form: "dictionary",
        type: { kind: "text" },
        length: batch.length,
        validity: vector.validity,
        codes: vector.data.values,
        dictionary,
        dictionaryId: this.#dictionaryIds[book] ?? 0,
      };
    }
    return { ...batch, columns };
  }
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    for (const book of this.#books) book.close();
    this.#books.length = 0;
    this.#sources.clear();
    this.#dictionaries.length = 0;
    this.#memory.close();
  }
}
