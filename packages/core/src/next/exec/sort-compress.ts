/** Exact numeric key compression: prove ordered suffixes, rank bounded tuples, pack bits. */
import type { ByteCharge } from "../vector/varlen.js";
import { mergeSortJob } from "./sort-keys.js";
import type { Slice, SlicedJob } from "./slices.js";
const LIMIT = 32768,
  SLOTS = 65536;
// For a short direct radix over one remaining key, don't finish building a large rank
// table. This is a bound on distinct tuples proved by the existing table, not an NDV estimate.
const DIRECT_RANK_LIMIT = 8192;
const DIRECT_MAX_DIGITS = 4;
interface Field {
  readonly values: Uint32Array;
  readonly shift: number;
  readonly bits: number;
  readonly min: number;
  readonly digits: number;
}
export interface CompressionStats {
  bits: number;
  orderedSuffixKeys: number;
  rankedKeys: number;
  words: number;
  rankRefusals: number;
  directDigits?: number;
}
export class SortKeyCompression {
  readonly stats: CompressionStats = {
    bits: 0,
    orderedSuffixKeys: 0,
    rankedKeys: 0,
    words: 0,
    rankRefusals: 0,
  };
  #arrays: Array<Int32Array | Uint32Array> = [];
  #charged = 0;
  constructor(readonly charge: ByteCharge) {}
  #array(n: number, signed = false): Int32Array | Uint32Array | null {
    const bytes = n * 4 + 128;
    if (!this.charge.allocate(bytes)) return null;
    this.#charged += bytes;
    const value = signed ? new Int32Array(n) : new Uint32Array(n);
    this.#arrays.push(value);
    return value;
  }
  #rollback(count: number, charged: number): void {
    this.#arrays.length = count;
    this.charge.free(this.#charged - charged);
    this.#charged = charged;
  }
  *#ordered(
    words: readonly Uint32Array[],
    from: number,
    count: number,
    n: number,
    slice: Slice,
  ): SlicedJob<boolean> {
    const step = 4096;
    for (let at = 1; at < n; at += step) {
      if (!orderedChunk(words, from, count, at, Math.min(n, at + step))) return false;
      if (slice.due()) yield;
    }
    return true;
  }
  *#rank(
    words: readonly Uint32Array[],
    n: number,
    slice: Slice,
    directDigits: number,
    rankLimit = LIMIT,
    slotCount = SLOTS,
  ): SlicedJob<Uint32Array | null> {
    const count = this.#arrays.length,
      charged = this.#charged;
    const limit = directDigits === 0 ? rankLimit : DIRECT_RANK_LIMIT;
    const slotsSize = directDigits === 0 ? slotCount : 16384;
    const slotMask = slotsSize - 1;
    let keep = false;
    try {
      const slots = this.#array(slotsSize),
        representatives = this.#array(limit),
        codes = this.#array(n);
      if (
        !(slots instanceof Uint32Array) ||
        !(representatives instanceof Uint32Array) ||
        !(codes instanceof Uint32Array)
      )
        return null;
      let size = 0;
      for (let row = 0; row < n; row++) {
        let hash = 2166136261;
        for (const column of words) hash = Math.imul(hash ^ (column[row] ?? 0), 16777619);
        // Mix high word bits into the table index; numeric mantissas often have constant low
        // bits. Complete hash collisions still require tuple equality, never hash equality.
        hash = Math.imul(hash ^ (hash >>> 16), 0x7feb352d);
        hash = Math.imul(hash ^ (hash >>> 15), 0x846ca68b);
        hash ^= hash >>> 16;
        let slot = hash & slotMask,
          probes = 0,
          code: number;
        for (;;) {
          const found = slots[slot] ?? 0;
          if (found === 0) {
            if (size === limit) {
              if (directDigits !== 0) this.stats.directDigits = directDigits;
              return null;
            }
            code = size++;
            representatives[code] = row;
            slots[slot] = code + 1;
            break;
          }
          code = found - 1;
          const previous = representatives[code] ?? 0;
          let equal = true;
          for (const column of words)
            if (column[row] !== column[previous]) {
              equal = false;
              break;
            }
          if (equal) break;
          // Adversarial collisions decline this optimization; the original words remain exact.
          if (++probes === 128) return null;
          slot = (slot + 1) & slotMask;
          if (slice.tick()) yield;
        }
        codes[row] = code;
        if ((row & 1023) === 1023 && slice.due()) yield;
      }
      const order = this.#array(size, true),
        temporary = this.#array(size, true),
        ranks = this.#array(size);
      if (
        !(order instanceof Int32Array) ||
        !(temporary instanceof Int32Array) ||
        !(ranks instanceof Uint32Array)
      )
        return null;
      for (let i = 0; i < size; i++) {
        order[i] = i;
        if ((i & 1023) === 1023 && slice.due()) yield;
      }
      yield* mergeSortJob(
        order,
        temporary,
        (a, b) => {
          const x = representatives[a] ?? 0,
            y = representatives[b] ?? 0;
          for (const column of words) {
            const av = column[x] ?? 0,
              bv = column[y] ?? 0;
            if (av !== bv) return av < bv ? -1 : 1;
          }
          return 0;
        },
        slice,
      );
      for (let rank = 0; rank < size; rank++) {
        ranks[order[rank] ?? 0] = rank;
        if ((rank & 1023) === 1023 && slice.due()) yield;
      }
      for (let row = 0; row < n; row++) {
        codes[row] = ranks[codes[row] ?? 0] ?? 0;
        if ((row & 1023) === 1023 && slice.due()) yield;
      }
      keep = true;
      this.stats.rankedKeys++;
      return codes;
    } finally {
      if (!keep) {
        this.stats.rankRefusals++;
        this.#rollback(count, charged);
      }
    }
  }
  *#field(values: Uint32Array, n: number, slice: Slice): SlicedJob<Field | null> {
    const first = values[0] ?? 0;
    const stats = [0, first, first];
    const step = 4096;
    for (let at = 1; at < n; at += step) {
      fieldChunk(values, first, at, Math.min(n, at + step), stats);
      if (slice.due()) yield;
    }
    const mask = stats[0] ?? 0,
      min = stats[1] ?? 0,
      max = stats[2] ?? 0;
    if (mask === 0) return null;
    const shift = 31 - Math.clz32(mask & -mask),
      bits = 32 - Math.clz32((max - min) / 2 ** shift);
    return {
      values,
      shift,
      bits,
      min,
      digits: Number((mask & 65535) !== 0) + Number(mask >>> 16 !== 0),
    };
  }
  *pack(
    words: readonly Uint32Array[],
    groups: readonly number[],
    n: number,
    slice: Slice,
  ): SlicedJob<Uint32Array[] | null> {
    if (!this.charge.allocate(4096)) return null;
    this.#charged += 4096;
    let active = groups.length,
      total = words.length;
    while (active > 0) {
      const length = groups[active - 1] ?? 0;
      if (!(yield* this.#ordered(words, total - length, length, n, slice))) break;
      active--;
      total -= length;
      this.stats.orderedSuffixKeys++;
    }
    const fields: Field[] = [];
    let from = 0,
      originalDigits = 0;
    for (let key = 0; key < active; key++) {
      const length = groups[key] ?? 0,
        original: Field[] = [];
      for (let c = from; c < from + length; c++) {
        const column = words[c];
        if (!column) throw Error("Missing key word");
        const field = yield* this.#field(column, n, slice);
        if (field) original.push(field);
      }
      originalDigits += original.reduce((sum, field) => sum + field.digits, 0);
      const width = original.reduce((sum, field) => sum + field.bits, 0);
      const directDigits =
        active === 1 && this.stats.orderedSuffixKeys > 0 && originalDigits <= DIRECT_MAX_DIGITS
          ? originalDigits
          : 0;
      let rankLimit = LIMIT;
      let slotCount = SLOTS;
      if (
        directDigits === 0 &&
        active === 1 &&
        this.stats.orderedSuffixKeys === 0 &&
        originalDigits <= DIRECT_MAX_DIGITS
      ) {
        // Ranking a single <=4-digit key only beats direct radix when distinct values are a
        // small fraction of n; hashing and merge-sorting near-unique keys costs more than the
        // radix passes it saves.
        rankLimit = Math.min(DIRECT_RANK_LIMIT, Math.max(256, n >>> 4));
        slotCount = 512;
        while (slotCount < rankLimit * 2 && slotCount < 16384) slotCount <<= 1;
      }
      const ranked =
        width > 16
          ? yield* this.#rank(
              words.slice(from, from + length),
              n,
              slice,
              directDigits,
              rankLimit,
              slotCount,
            )
          : null;
      // Stable radix preserves input order among prefix peers, which already puts the proved
      // suffix in order. Use the existing key words; don't pack or move any rows.
      if (this.stats.directDigits !== undefined) return words.slice(0, total);
      if (ranked) {
        const field = yield* this.#field(ranked, n, slice);
        if (field) fields.push(field);
      } else for (const field of original) fields.push(field);
      from += length;
    }
    const bits = fields.reduce((sum, field) => sum + field.bits, 0),
      output: Uint32Array[] = [];
    // Do not add another native packing pass when no rank, suffix or word/digit reduction
    // is available. A declined compression preserves the original normalized columns.
    if (
      this.stats.rankedKeys === 0 &&
      this.stats.orderedSuffixKeys === 0 &&
      Math.ceil(bits / 32) >= words.length &&
      Math.ceil(bits / 16) >= originalDigits
    )
      return null;
    for (let w = 0; w < Math.ceil(bits / 32); w++) {
      const values = this.#array(n);
      if (!(values instanceof Uint32Array)) return null;
      output.push(values);
    }
    this.stats.bits = bits;
    this.stats.words = output.length;
    for (let row = 0; row < n; row++) {
      let at = 0,
        used = 0;
      for (const field of fields) {
        const value = ((field.values[row] ?? 0) - field.min) / 2 ** field.shift;
        let left = field.bits;
        while (left > 0) {
          const take = Math.min(left, 32 - used),
            part = (value >>> (left - take)) & (2 ** take - 1),
            column = output[at];
          if (!column) throw Error("Missing packed word");
          column[row] = take === 32 ? part >>> 0 : (((column[row] ?? 0) << take) | part) >>> 0;
          left -= take;
          used += take;
          if (used === 32) {
            at++;
            used = 0;
          }
        }
      }
      if (used) {
        const column = output[at];
        if (column) column[row] = ((column[row] ?? 0) << (32 - used)) >>> 0;
      }
      if ((row & 1023) === 1023 && slice.due()) yield;
    }
    return output;
  }
  close(): void {
    this.#arrays.length = 0;
    if (this.#charged) this.charge.free(this.#charged);
    this.#charged = 0;
  }
}

function orderedChunk(
  words: readonly Uint32Array[],
  from: number,
  count: number,
  start: number,
  end: number,
): boolean {
  if (count === 1) {
    const col = words[from];
    if (col === undefined) return true;
    for (let row = start; row < end; row++) if ((col[row - 1] ?? 0) > (col[row] ?? 0)) return false;
    return true;
  }
  if (count === 2) {
    const c0 = words[from],
      c1 = words[from + 1];
    if (c0 === undefined || c1 === undefined) return true;
    for (let row = start; row < end; row++) {
      const a0 = c0[row - 1] ?? 0,
        b0 = c0[row] ?? 0;
      if (a0 > b0) return false;
      if (a0 === b0 && (c1[row - 1] ?? 0) > (c1[row] ?? 0)) return false;
    }
    return true;
  }
  for (let row = start; row < end; row++) {
    for (let c = from; c < from + count; c++) {
      const col = words[c];
      if (col === undefined) continue;
      const a = col[row - 1] ?? 0,
        b = col[row] ?? 0;
      if (a > b) return false;
      if (a < b) break;
    }
  }
  return true;
}

function fieldChunk(
  values: Uint32Array,
  first: number,
  start: number,
  end: number,
  stats: number[],
): void {
  let mask = stats[0] ?? 0,
    min = stats[1] ?? 0,
    max = stats[2] ?? 0;
  for (let row = start; row < end; row++) {
    const value = values[row] ?? 0;
    mask |= value ^ first;
    if (value < min) min = value;
    if (value > max) max = value;
  }
  stats[0] = mask;
  stats[1] = min;
  stats[2] = max;
}
