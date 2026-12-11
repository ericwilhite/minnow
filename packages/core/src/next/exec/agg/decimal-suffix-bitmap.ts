/** Lossless byte classes for one short prefix plus a canonical unsigned decimal
 * suffix. Choose on the first demanded non-NULL key, never on a statistics hint.
 * Sparse suffixes allocate only their 4096-bit pages, not the intervening range.
 * Every other byte string stays in the disjoint ordinary exact byte set.
 */
import { OBJECT_OVERHEAD_BYTES } from "../../memory/governor.js";
import type { FlatVector, Selection } from "../../vector/vector.js";
import type { PhysicalType } from "../../types.js";
import { Charged } from "./groups.js";

const LIMIT = 1 << 20,
  DIRECTORY = LIMIT / 4096,
  PAGE_WORDS = 128,
  PREFIX_LIMIT = 16;
const EMPTY_PAGES: Array<Uint32Array | undefined> = [];
const EMPTY_GROUPS: Array<Array<Uint32Array | undefined> | undefined> = [];

/** Detect `<short prefix><canonical unsigned decimal < LIMIT>` in raw bytes; returns prefix length or -1. */
function candidatePrefixLength(bytes: Uint8Array, from: number, to: number): number {
  let start = to,
    value = 0,
    multiple = 1;
  while (start > from && to - start < 7) {
    const b = bytes[start - 1] ?? 0;
    if (b < 48 || b > 57) break;
    start--;
    value += (b - 48) * multiple;
    multiple *= 10;
  }
  if (
    start === to ||
    start - from > PREFIX_LIMIT ||
    value >= LIMIT ||
    (to - start > 1 && bytes[start] === 48)
  )
    return -1;
  if (start > from) {
    const b = bytes[start - 1] ?? 0;
    if (b >= 48 && b <= 57) return -1;
  }
  return start - from;
}

/** Parse `<prefix><canonical unsigned decimal < LIMIT>` directly on Uint8Array; returns key or -1. */
function parseDecimalKey(bytes: Uint8Array, from: number, to: number, prefix: Uint8Array): number {
  const pLen = prefix.length;
  const digits = to - from - pLen;
  if (digits < 1 || digits > 7) return -1;
  for (let i = 0; i < pLen; i++) if (bytes[from + i] !== prefix[i]) return -1;
  let pos = from + pLen;
  const first = (bytes[pos] ?? 0) - 48;
  if (first < 0 || first > 9 || (digits > 1 && first === 0)) return -1;
  let value = first;
  for (pos++; pos < to; pos++) {
    const d = (bytes[pos] ?? 0) - 48;
    if (d < 0 || d > 9) return -1;
    value = 10 * value + d;
  }
  return value < LIMIT ? value : -1;
}

function suffixMemberBytes(prefixLength: number, id: number): number {
  let digits = 1;
  for (let value = -id - 1; value >= 10; value = Math.floor(value / 10)) digits++;
  return 8 + prefixLength + digits;
}

function suffixMemberValue(prefix: Uint8Array | null, id: number, type: PhysicalType): FlatVector {
  if (prefix === null) throw new Error("Missing DISTINCT prefix");
  const bytes = new Uint8Array(suffixMemberBytes(prefix.length, id) - 8);
  bytes.set(prefix);
  let value = -id - 1,
    at = bytes.length;
  do {
    const next = Math.floor(value / 10);
    bytes[--at] = 48 + value - 10 * next;
    value = next;
  } while (value !== 0);
  return {
    form: "flat",
    type,
    length: 1,
    validity: null,
    data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
  };
}

export class DecimalSuffixBitmap {
  #mode: "unknown" | "bytes" | "bitmap";
  #prefix: Uint8Array | null = null;
  #pLen = 0;
  #p0 = 0;
  #p1 = 0;
  #p2 = 0;
  #p3 = 0;
  #p4 = 0;
  #pages: Array<Uint32Array | undefined> = EMPTY_PAGES;
  #misses = 0;
  count = 0;
  pages = 0;
  constructor(
    readonly memory: Charged,
    enabled: boolean,
  ) {
    // The caller prepaid this helper object before construction.
    this.#mode = enabled ? "unknown" : "bytes";
  }
  get active(): boolean {
    return this.#mode !== "bytes";
  }
  get shouldDisable(): boolean {
    return this.#mode === "bitmap" && this.#misses >= 64 && this.count <= 8;
  }
  recordMiss(): void {
    this.#misses++;
  }
  /** Extracts all currently stored entries as raw byte arrays and disables + frees bitmap memory. */
  drainAndDisable(): Uint8Array[] {
    const out: Uint8Array[] = [];
    const prefix = this.#prefix;
    if (prefix === null || this.#mode !== "bitmap") return out;
    const pLen = prefix.length;
    for (let p = 0; p < this.#pages.length; p++) {
      const page = this.#pages[p];
      if (page === undefined) continue;
      for (let w = 0; w < page.length; w++) {
        let bits = (page[w] ?? 0) >>> 0;
        while (bits !== 0) {
          const bit = 31 - Math.clz32(bits & -bits);
          let value = p * 4096 + w * 32 + bit;
          let digits = 1;
          for (let v = value; v >= 10; v = Math.floor(v / 10)) digits++;
          const buf = new Uint8Array(pLen + digits);
          buf.set(prefix);
          let at = buf.length;
          do {
            const next = Math.floor(value / 10);
            buf[--at] = 48 + value - 10 * next;
            value = next;
          } while (value !== 0);
          out.push(buf);
          bits = (bits & (bits - 1)) >>> 0;
        }
      }
    }
    const released =
      this.pages * (4 * PAGE_WORDS + 2 * OBJECT_OVERHEAD_BYTES) +
      4 * OBJECT_OVERHEAD_BYTES +
      8 * DIRECTORY +
      pLen;
    this.#pages = EMPTY_PAGES;
    this.#prefix = null;
    this.#pLen = 0;
    this.pages = 0;
    this.count = 0;
    this.#misses = 0;
    this.#mode = "bytes";
    this.memory.give(released);
    return out;
  }
  /** One demanded row can create at most one page. The complete directory has
   * only 256 pages (128KiB of bits), so this constant-work bound needs no second
   * pass over input bytes. Unknown/generic keys may consume none of the credit.
   */
  growthBytes(rows: number): number {
    if (this.#mode === "bytes" || rows === 0) return 0;
    return (
      Math.min(rows, DIRECTORY - this.pages) * (4 * PAGE_WORDS + 2 * OBJECT_OVERHEAD_BYTES) +
      (this.#mode === "unknown" ? 4 * OBJECT_OVERHEAD_BYTES + 8 * DIRECTORY + PREFIX_LIMIT : 0)
    );
  }
  #initFromBytes(bytes: Uint8Array, from: number, to: number): boolean {
    const pLen = candidatePrefixLength(bytes, from, to);
    if (pLen < 0) {
      this.#mode = "bytes";
      return false;
    }
    const chargeBytes = 4 * OBJECT_OVERHEAD_BYTES + 8 * DIRECTORY + pLen;
    this.memory.take(chargeBytes);
    try {
      const prefix = new Uint8Array(pLen);
      for (let i = 0; i < pLen; i++) prefix[i] = bytes[from + i] ?? 0;
      const pages = new Array<Uint32Array | undefined>(DIRECTORY).fill(undefined);
      this.#prefix = prefix;
      this.#pLen = pLen;
      this.#p0 = prefix[0] ?? 0;
      this.#p1 = prefix[1] ?? 0;
      this.#p2 = prefix[2] ?? 0;
      this.#p3 = prefix[3] ?? 0;
      this.#p4 = prefix[4] ?? 0;
      this.#pages = pages;
      this.#mode = "bitmap";
      return true;
    } catch (error) {
      this.memory.give(chargeBytes);
      throw error;
    }
  }
  #allocPage(at: number): Uint32Array {
    this.memory.take(2 * OBJECT_OVERHEAD_BYTES);
    let page: Uint32Array;
    try {
      page = this.memory.make(Uint32Array, PAGE_WORDS);
    } catch (error) {
      this.memory.give(2 * OBJECT_OVERHEAD_BYTES);
      throw error;
    }
    this.#pages[at] = page;
    this.pages++;
    return page;
  }
  /** Null means this key belongs to the ordinary byte set. */
  insertBytes(bytes: Uint8Array, from: number, to: number): boolean | null {
    if (this.#mode === "bytes") return null;
    if (this.#mode === "unknown" && !this.#initFromBytes(bytes, from, to)) return null;
    const prefix = this.#prefix;
    if (prefix === null) return null;
    const key = parseDecimalKey(bytes, from, to, prefix);
    if (key < 0) return null;
    const at = key >>> 12,
      word = (key & 4095) >>> 5,
      bit = 1 << (key & 31);
    const page = this.#pages[at] ?? this.#allocPage(at);
    const prev = page[word] ?? 0;
    if ((prev & bit) !== 0) return false;
    page[word] = prev | bit;
    this.count++;
    return true;
  }
  /**
   * Closure-free hot prefix loop over flat varlen input. Processes consecutive rows matching
   * `<prefix><canonical decimal < LIMIT>`. Returns `count` when all rows matched, `-1` if `#mode`
   * switched to `"bytes"` on the first valid row, or `k` (`0 <= k < count`) at the first miss.
   * When `out` is null, operates in count-only mode and returns `count` (or `-(k + 2)` on miss,
   * wait: caller reads `this.count - before` for new rows when `out === null`).
   */
  filterFlatPrefix(
    bytes: Uint8Array,
    offsets: Int32Array,
    validity: Uint32Array | null,
    rows: Uint16Array | null,
    count: number,
    out: Selection | null,
  ): number {
    if (this.#mode === "bytes") return -1;
    let k = 0;
    if (this.#mode === "unknown") {
      for (; k < count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
        const from = offsets[row] ?? 0,
          to = offsets[row + 1] ?? 0;
        if (!this.#initFromBytes(bytes, from, to)) return -1;
        break;
      }
      if (k >= count) return count;
    }
    const prefix = this.#prefix;
    if (prefix === null) return -1;
    const pLen = this.#pLen;
    const p0 = this.#p0;
    const p1 = this.#p1;
    const p2 = this.#p2;
    const p3 = this.#p3;
    const p4 = this.#p4;
    const pages = this.#pages;
    const outRows = out === null ? null : out.rows;
    let outCount = out === null ? 0 : out.count;
    let added = 0;
    if (rows === null && validity === null) {
      for (; k < count; k++) {
        const from = offsets[k] ?? 0,
          to = offsets[k + 1] ?? 0;
        const digits = to - from - pLen;
        if ((digits - 1) >>> 0 >= 7) break;
        if (pLen > 0) {
          if (bytes[from] !== p0) break;
          if (pLen > 1) {
            if (bytes[from + 1] !== p1) break;
            if (pLen > 2) {
              if (bytes[from + 2] !== p2) break;
              if (pLen > 3) {
                if (bytes[from + 3] !== p3) break;
                if (pLen > 4) {
                  if (bytes[from + 4] !== p4) break;
                  if (pLen > 5) {
                    let match = true;
                    for (let p = 5; p < pLen; p++) {
                      if (bytes[from + p] !== prefix[p]) {
                        match = false;
                        break;
                      }
                    }
                    if (!match) break;
                  }
                }
              }
            }
          }
        }
        let pos = from + pLen;
        const first = (bytes[pos] ?? 0) - 48;
        if (first >>> 0 > 9 || (digits > 1 && first === 0)) break;
        let value = first;
        let ok = true;
        for (pos++; pos < to; pos++) {
          const d = (bytes[pos] ?? 0) - 48;
          if (d >>> 0 > 9) {
            ok = false;
            break;
          }
          value = 10 * value + d;
        }
        if (!ok || value >= LIMIT) break;
        const at = value >>> 12;
        const page = pages[at] ?? this.#allocPage(at);
        const word = (value & 4095) >>> 5;
        const bit = 1 << (value & 31);
        const prev = page[word] ?? 0;
        if ((prev & bit) === 0) {
          page[word] = prev | bit;
          added++;
          if (outRows !== null) outRows[outCount++] = k;
        }
      }
    } else {
      for (; k < count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
        const from = offsets[row] ?? 0,
          to = offsets[row + 1] ?? 0;
        const key = parseDecimalKey(bytes, from, to, prefix);
        if (key < 0) break;
        const at = key >>> 12;
        const page = pages[at] ?? this.#allocPage(at);
        const word = (key & 4095) >>> 5;
        const bit = 1 << (key & 31);
        const prev = page[word] ?? 0;
        if ((prev & bit) === 0) {
          page[word] = prev | bit;
          added++;
          if (outRows !== null) outRows[outCount++] = row;
        }
      }
    }
    if (out !== null) out.count = outCount;
    this.count += added;
    return k;
  }
  /** Fast O(1) pre-filter check before full decimal key parsing in mixed batches. */
  mayMatch(bytes: Uint8Array, from: number, to: number): boolean {
    const digits = to - from - this.#pLen;
    if ((digits - 1) >>> 0 >= 7) return false;
    return this.#pLen === 0 || bytes[from] === this.#p0;
  }
  /**
   * Batch fast path over a flat varlen vector. Returns the index `k` where the caller should
   * resume in the ordinary byte hash path (`count` when all rows were handled; `< count` if
   * `#mode` switched to `"bytes"` on the first valid row). Any individual non-matching row once
   * `#mode === "bitmap"` invokes `onFallback` in exact row order.
   */
  filterFlatVarlen(
    bytes: Uint8Array,
    offsets: Int32Array,
    validity: Uint32Array | null,
    rows: Uint16Array | null,
    count: number,
    out: Selection,
    onFallback: (row: number, from: number, to: number) => void,
  ): number {
    if (this.#mode === "bytes") return 0;
    let k = 0;
    if (this.#mode === "unknown") {
      for (; k < count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
        const from = offsets[row] ?? 0,
          to = offsets[row + 1] ?? 0;
        if (!this.#initFromBytes(bytes, from, to)) return k;
        break;
      }
      if (k >= count) return count;
    }
    const prefix = this.#prefix;
    if (prefix === null) return k;
    const pLen = prefix.length;
    const pages = this.#pages;
    const outRows = out.rows;
    let outCount = out.count;
    let added = 0;
    if (rows === null && validity === null) {
      for (; k < count; k++) {
        const from = offsets[k] ?? 0,
          to = offsets[k + 1] ?? 0;
        const digits = to - from - pLen;
        if (digits >= 1 && digits <= 7) {
          let match = true;
          for (let p = 0; p < pLen; p++) {
            if (bytes[from + p] !== prefix[p]) {
              match = false;
              break;
            }
          }
          if (match) {
            let pos = from + pLen;
            const first = (bytes[pos] ?? 0) - 48;
            if (first >= 0 && first <= 9 && (digits === 1 || first !== 0)) {
              let value = first;
              let ok = true;
              for (pos++; pos < to; pos++) {
                const d = (bytes[pos] ?? 0) - 48;
                if (d < 0 || d > 9) {
                  ok = false;
                  break;
                }
                value = 10 * value + d;
              }
              if (ok && value < LIMIT) {
                const at = value >>> 12;
                const page = pages[at] ?? this.#allocPage(at);
                const word = (value & 4095) >>> 5;
                const bit = 1 << (value & 31);
                const prev = page[word] ?? 0;
                if ((prev & bit) === 0) {
                  page[word] = prev | bit;
                  added++;
                  outRows[outCount++] = k;
                }
                continue;
              }
            }
          }
        }
        out.count = outCount;
        this.count += added;
        added = 0;
        onFallback(k, from, to);
        outCount = out.count;
      }
    } else {
      for (; k < count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
        const from = offsets[row] ?? 0,
          to = offsets[row + 1] ?? 0;
        const key = parseDecimalKey(bytes, from, to, prefix);
        if (key >= 0) {
          const at = key >>> 12;
          const page = pages[at] ?? this.#allocPage(at);
          const word = (key & 4095) >>> 5;
          const bit = 1 << (key & 31);
          const prev = page[word] ?? 0;
          if ((prev & bit) === 0) {
            page[word] = prev | bit;
            added++;
            outRows[outCount++] = row;
          }
          continue;
        }
        out.count = outCount;
        this.count += added;
        added = 0;
        onFallback(row, from, to);
        outCount = out.count;
      }
    }
    out.count = outCount;
    this.count += added;
    return count;
  }
  *members(): Generator<{ group: number; id: number } | undefined, void, void> {
    let count = 0;
    for (let p = 0; p < this.#pages.length; p++) {
      const page = this.#pages[p];
      if (page === undefined) continue;
      for (let w = 0; w < page.length; w++) {
        let bits = (page[w] ?? 0) >>> 0;
        while (bits !== 0) {
          const bit = 31 - Math.clz32(bits & -bits),
            value = p * 4096 + w * 32 + bit;
          yield { group: 0, id: -value - 1 };
          if ((++count & 511) === 0) yield;
          bits = (bits & (bits - 1)) >>> 0;
        }
      }
    }
  }
  memberBytes(id: number): number {
    return suffixMemberBytes(this.#prefix?.length ?? 0, id);
  }
  /** The caller funds this exact one-key value through StateRow before construction. */
  memberValue(id: number, type: PhysicalType): FlatVector {
    return suffixMemberValue(this.#prefix, id, type);
  }
  close(): void {
    this.#prefix = null;
    this.#pages = EMPTY_PAGES;
  }
}

/**
 * Per-group paged bitmap over `<short prefix><canonical unsigned decimal < LIMIT>` for grouped
 * `COUNT(DISTINCT text/bytes/enum)` with `< maxGroups` groups. Completely disjoint from the
 * ordinary `GroupTable` path (non-matching keys and groups `>= maxGroups` stay in `GroupTable`).
 */
export class GroupedDecimalSuffixBitmap {
  #mode: "unknown" | "bytes" | "bitmap";
  #prefix: Uint8Array | null = null;
  #pLen = 0;
  #p0 = 0;
  #p1 = 0;
  #p2 = 0;
  #p3 = 0;
  #p4 = 0;
  #groups: Array<Array<Uint32Array | undefined> | undefined> = EMPTY_GROUPS;
  #activeGroups = 0;
  #misses = 0;
  count = 0;
  pages = 0;

  constructor(
    readonly memory: Charged,
    readonly maxGroups: number,
    enabled: boolean,
  ) {
    this.#mode = enabled ? "unknown" : "bytes";
  }

  get active(): boolean {
    return this.#mode !== "bytes";
  }

  get shouldDisable(): boolean {
    return this.#mode === "bitmap" && this.#misses >= 64 && this.count <= 8;
  }

  recordMiss(): void {
    this.#misses++;
  }

  /** Fast O(1) pre-filter check before full decimal key parsing in mixed batches. */
  mayMatch(group: number, bytes: Uint8Array, from: number, to: number): boolean {
    if (group < 0 || group >= this.maxGroups) return false;
    const digits = to - from - this.#pLen;
    if ((digits - 1) >>> 0 >= 7) return false;
    return this.#pLen === 0 || bytes[from] === this.#p0;
  }

  /** Extracts all currently stored (group, bytes) entries and disables + frees bitmap memory. */
  drainAndDisable(): Array<{ readonly group: number; readonly bytes: Uint8Array }> {
    const out: Array<{ readonly group: number; readonly bytes: Uint8Array }> = [];
    const prefix = this.#prefix;
    if (prefix === null || this.#mode !== "bitmap") return out;
    const pLen = prefix.length;
    for (let group = 0; group < this.#groups.length; group++) {
      const dir = this.#groups[group];
      if (dir === undefined) continue;
      for (let p = 0; p < dir.length; p++) {
        const page = dir[p];
        if (page === undefined) continue;
        for (let w = 0; w < page.length; w++) {
          let bits = (page[w] ?? 0) >>> 0;
          while (bits !== 0) {
            const bit = 31 - Math.clz32(bits & -bits);
            let value = p * 4096 + w * 32 + bit;
            let digits = 1;
            for (let v = value; v >= 10; v = Math.floor(v / 10)) digits++;
            const buf = new Uint8Array(pLen + digits);
            buf.set(prefix);
            let at = buf.length;
            do {
              const next = Math.floor(value / 10);
              buf[--at] = 48 + value - 10 * next;
              value = next;
            } while (value !== 0);
            out.push({ group, bytes: buf });
            bits = (bits & (bits - 1)) >>> 0;
          }
        }
      }
    }
    const released =
      this.#activeGroups * (8 * DIRECTORY + 2 * OBJECT_OVERHEAD_BYTES) +
      this.pages * (4 * PAGE_WORDS + 2 * OBJECT_OVERHEAD_BYTES) +
      4 * OBJECT_OVERHEAD_BYTES +
      8 * this.maxGroups +
      pLen;
    this.#groups = EMPTY_GROUPS;
    this.#prefix = null;
    this.#pLen = 0;
    this.#activeGroups = 0;
    this.pages = 0;
    this.count = 0;
    this.#misses = 0;
    this.#mode = "bytes";
    this.memory.give(released);
    return out;
  }

  growthBytes(rows: number): number {
    if (this.#mode === "bytes" || rows === 0) return 0;
    const newDirs = Math.min(rows, this.maxGroups - this.#activeGroups);
    const newPages = Math.min(rows, this.maxGroups * DIRECTORY - this.pages);
    return (
      newDirs * (8 * DIRECTORY + 2 * OBJECT_OVERHEAD_BYTES) +
      newPages * (4 * PAGE_WORDS + 2 * OBJECT_OVERHEAD_BYTES) +
      (this.#mode === "unknown" ? 4 * OBJECT_OVERHEAD_BYTES + 8 * this.maxGroups + PREFIX_LIMIT : 0)
    );
  }

  #initFromBytes(bytes: Uint8Array, from: number, to: number): boolean {
    const pLen = candidatePrefixLength(bytes, from, to);
    if (pLen < 0) {
      this.#mode = "bytes";
      return false;
    }
    const chargeBytes = 4 * OBJECT_OVERHEAD_BYTES + 8 * this.maxGroups + pLen;
    this.memory.take(chargeBytes);
    try {
      const prefix = new Uint8Array(pLen);
      for (let i = 0; i < pLen; i++) prefix[i] = bytes[from + i] ?? 0;
      const groups = new Array<Array<Uint32Array | undefined> | undefined>(this.maxGroups).fill(
        undefined,
      );
      this.#prefix = prefix;
      this.#pLen = pLen;
      this.#p0 = prefix[0] ?? 0;
      this.#p1 = prefix[1] ?? 0;
      this.#p2 = prefix[2] ?? 0;
      this.#p3 = prefix[3] ?? 0;
      this.#p4 = prefix[4] ?? 0;
      this.#groups = groups;
      this.#mode = "bitmap";
      return true;
    } catch (error) {
      this.memory.give(chargeBytes);
      throw error;
    }
  }

  #allocGroup(group: number): Array<Uint32Array | undefined> {
    const chargeBytes = 8 * DIRECTORY + 2 * OBJECT_OVERHEAD_BYTES;
    this.memory.take(chargeBytes);
    try {
      const dir = new Array<Uint32Array | undefined>(DIRECTORY).fill(undefined);
      this.#groups[group] = dir;
      this.#activeGroups++;
      return dir;
    } catch (error) {
      this.memory.give(chargeBytes);
      throw error;
    }
  }

  #allocPage(dir: Array<Uint32Array | undefined>, at: number): Uint32Array {
    this.memory.take(2 * OBJECT_OVERHEAD_BYTES);
    let page: Uint32Array;
    try {
      page = this.memory.make(Uint32Array, PAGE_WORDS);
    } catch (error) {
      this.memory.give(2 * OBJECT_OVERHEAD_BYTES);
      throw error;
    }
    dir[at] = page;
    this.pages++;
    return page;
  }

  /** Returns `true` if newly inserted, `false` if duplicate, `null` if key belongs to GroupTable. */
  insertBytes(group: number, bytes: Uint8Array, from: number, to: number): boolean | null {
    if (this.#mode === "bytes" || group < 0 || group >= this.maxGroups) return null;
    if (this.#mode === "unknown" && !this.#initFromBytes(bytes, from, to)) return null;
    const prefix = this.#prefix;
    if (prefix === null) return null;
    const key = parseDecimalKey(bytes, from, to, prefix);
    if (key < 0) return null;
    const dir = this.#groups[group] ?? this.#allocGroup(group);
    const at = key >>> 12;
    const page = dir[at] ?? this.#allocPage(dir, at);
    const word = (key & 4095) >>> 5;
    const bit = 1 << (key & 31);
    const prev = page[word] ?? 0;
    if ((prev & bit) !== 0) return false;
    page[word] = prev | bit;
    this.count++;
    return true;
  }

  /**
   * Fast batch path over flat varlen input. Processes consecutive rows matching the suffix class
   * for groups `< maxGroups`. Returns `count` when handled completely, `-1` if `#mode` switched
   * to `"bytes"` on the first valid row, or `k` (`0 <= k < count`) for mixed-batch fallback.
   */
  filterFlatPrefix(
    bytes: Uint8Array,
    offsets: Int32Array,
    validity: Uint32Array | null,
    gids: Int32Array,
    rows: Uint16Array | null,
    count: number,
    scalar: boolean,
    out: Selection,
  ): number {
    if (this.#mode === "bytes") return -1;
    const maxGroups = this.maxGroups;
    let k = 0;
    if (this.#mode === "unknown") {
      for (; k < count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
        const group = scalar ? 0 : (gids[row] ?? 0);
        if (group < 0 || group >= maxGroups) return k;
        const from = offsets[row] ?? 0,
          to = offsets[row + 1] ?? 0;
        if (!this.#initFromBytes(bytes, from, to)) return -1;
        break;
      }
      if (k >= count) return count;
    }
    const prefix = this.#prefix;
    if (prefix === null) return -1;
    const pLen = this.#pLen;
    const p0 = this.#p0;
    const p1 = this.#p1;
    const p2 = this.#p2;
    const p3 = this.#p3;
    const p4 = this.#p4;
    const groups = this.#groups;
    const outRows = out.rows;
    let outCount = out.count;
    let added = 0;
    if (rows === null && validity === null && !scalar) {
      for (; k < count; k++) {
        const group = gids[k] ?? 0;
        if (group < 0 || group >= maxGroups) break;
        const from = offsets[k] ?? 0,
          to = offsets[k + 1] ?? 0;
        const digits = to - from - pLen;
        if ((digits - 1) >>> 0 >= 7) break;
        if (pLen > 0) {
          if (bytes[from] !== p0) break;
          if (pLen > 1) {
            if (bytes[from + 1] !== p1) break;
            if (pLen > 2) {
              if (bytes[from + 2] !== p2) break;
              if (pLen > 3) {
                if (bytes[from + 3] !== p3) break;
                if (pLen > 4) {
                  if (bytes[from + 4] !== p4) break;
                  if (pLen > 5) {
                    let match = true;
                    for (let p = 5; p < pLen; p++) {
                      if (bytes[from + p] !== prefix[p]) {
                        match = false;
                        break;
                      }
                    }
                    if (!match) break;
                  }
                }
              }
            }
          }
        }
        let pos = from + pLen;
        const first = (bytes[pos] ?? 0) - 48;
        if (first >>> 0 > 9 || (digits > 1 && first === 0)) break;
        let value = first;
        let ok = true;
        for (pos++; pos < to; pos++) {
          const d = (bytes[pos] ?? 0) - 48;
          if (d >>> 0 > 9) {
            ok = false;
            break;
          }
          value = 10 * value + d;
        }
        if (!ok || value >= LIMIT) break;
        const dir = groups[group] ?? this.#allocGroup(group);
        const at = value >>> 12;
        const page = dir[at] ?? this.#allocPage(dir, at);
        const word = (value & 4095) >>> 5;
        const bit = 1 << (value & 31);
        const prev = page[word] ?? 0;
        if ((prev & bit) === 0) {
          page[word] = prev | bit;
          added++;
          outRows[outCount++] = k;
        }
      }
    } else {
      for (; k < count; k++) {
        const row = rows === null ? k : (rows[k] ?? 0);
        if (validity !== null && (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0) continue;
        const group = scalar ? 0 : (gids[row] ?? 0);
        if (group < 0 || group >= maxGroups) break;
        const from = offsets[row] ?? 0,
          to = offsets[row + 1] ?? 0;
        const key = parseDecimalKey(bytes, from, to, prefix);
        if (key < 0) break;
        const dir = groups[group] ?? this.#allocGroup(group);
        const at = key >>> 12;
        const page = dir[at] ?? this.#allocPage(dir, at);
        const word = (key & 4095) >>> 5;
        const bit = 1 << (key & 31);
        const prev = page[word] ?? 0;
        if ((prev & bit) === 0) {
          page[word] = prev | bit;
          added++;
          outRows[outCount++] = row;
        }
      }
    }
    out.count = outCount;
    this.count += added;
    return k;
  }

  *members(): Generator<{ group: number; id: number } | undefined, void, void> {
    let yielded = 0;
    for (let group = 0; group < this.#groups.length; group++) {
      const dir = this.#groups[group];
      if (dir === undefined) continue;
      for (let p = 0; p < dir.length; p++) {
        const page = dir[p];
        if (page === undefined) continue;
        for (let w = 0; w < page.length; w++) {
          let bits = (page[w] ?? 0) >>> 0;
          while (bits !== 0) {
            const bit = 31 - Math.clz32(bits & -bits),
              value = p * 4096 + w * 32 + bit;
            yield { group, id: -value - 1 };
            if ((++yielded & 511) === 0) yield;
            bits = (bits & (bits - 1)) >>> 0;
          }
        }
      }
    }
  }

  memberBytes(id: number): number {
    return suffixMemberBytes(this.#prefix?.length ?? 0, id);
  }

  memberValue(id: number, type: PhysicalType): FlatVector {
    return suffixMemberValue(this.#prefix, id, type);
  }

  close(): void {
    this.#prefix = null;
    this.#groups = EMPTY_GROUPS;
    this.#activeGroups = 0;
  }
}
