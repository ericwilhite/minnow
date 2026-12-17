/**
 * Exact DISTINCT for aggregates (COUNT(DISTINCT x), SUM(DISTINCT x)…): keeps, per batch, only
 * the rows whose (group, value) pair has not been seen.
 *
 * Values are first mapped to dense value ids by a `GroupTable` over the argument (so SQL equality
 * holds: NUMERIC by value, −0 = 0, one NaN; dictionary columns translated once per entry), then
 * (group id, value id) pairs live in an open-addressing set of two Int32Arrays. NULL values are
 * dropped (every aggregate ignores them). Grouped COUNT can opt into per-group membership
 * bitmaps over those same global value ids: no second pair hash, no copied per-group values.
 * Large-group-first inputs retain pairs; later group growth uses disjoint bitmap/pair routes.
 * Scalar byte COUNT uses a count-only membership table in AggregateOperator; other scalar
 * arguments retain this generic value-id/seen-marker path.
 * This synchronous set requires a complete admitted workspace. The query factory
 * uses the bounded external DISTINCT recipe when no whole-set bound is certified;
 * it never retries filter() after a partially applied allocation failure.
 */
import { OBJECT_OVERHEAD_BYTES } from "../../memory/governor.js";
import type { PhysicalType } from "../../types.js";
import type { ByteCharge } from "../../vector/varlen.js";
import type { Selection, Vector } from "../../vector/vector.js";
import { IDENTITY } from "../kernels/vectors.js";
import { GroupedDecimalSuffixBitmap } from "./decimal-suffix-bitmap.js";
import { Charged, GroupTable, grownCapacity } from "./groups.js";
import { arrayGrowth } from "./growth.js";

function mix(a: number, b: number): number {
  let h = Math.imul(a ^ Math.imul(b, 0x9e3779b1), 0x85ebca6b);
  h ^= h >>> 13;
  h = Math.imul(h, 0xc2b2ae35);
  return h ^ (h >>> 16);
}

const BITMAP_GROUPS = 64;

function supportsSuffixType(type: PhysicalType): boolean {
  return type.kind === "text" || type.kind === "bytes" || type.kind === "enum";
}

export class DistinctSet {
  growthBytes(
    vector: Vector,
    rows: number,
    groupCount = BITMAP_GROUPS + 1,
    scalar = false,
  ): number {
    const migrate =
      this.#suffix !== null && this.#suffix.active ? Math.min(8, this.#suffix.count) : 0;
    const values = this.#values.groupCount + rows + migrate,
      pairs = this.#size + rows + migrate;
    const usesBitmaps = this.#bitmaps !== null && this.#bitmapMode !== false;
    const usesPairs = !scalar && (!usesBitmaps || groupCount > BITMAP_GROUPS);
    const usesSeen = scalar && !usesBitmaps;
    let bytes =
      4096 +
      this.#values.growthBytes([vector], rows + migrate) +
      migrate * 64 +
      (usesPairs
        ? arrayGrowth(this.#slots.length, 2 * pairs, 4, true) +
          arrayGrowth(this.#groups.length, pairs, 8, true)
        : 0) +
      (usesSeen ? arrayGrowth(this.#seen.length, values, 1) : 0);
    if (usesBitmaps && this.#bitmaps !== null) {
      const words = Math.ceil(values / 32);
      const limit = Math.min(scalar ? 1 : Math.max(1, groupCount), BITMAP_GROUPS);
      for (let group = 0; group < limit; group++)
        bytes +=
          arrayGrowth(this.#bitmaps[group]?.length ?? 0, words, 4, true) +
          2 * OBJECT_OVERHEAD_BYTES;
    }
    if (this.#suffix !== null && this.#bitmapMode !== false) {
      bytes += this.#suffix.growthBytes(rows);
    }
    return bytes;
  }

  readonly #type: PhysicalType;
  readonly #values: GroupTable;
  readonly #memory: Charged;
  readonly #vids: Int32Array;
  #slots: Int32Array;
  #mask = 1023;
  #groups: Int32Array;
  #ids: Int32Array;
  #size = 0;
  /** Scalar DISTINCT: value ids already counted. */
  #seen: Uint8Array;
  readonly #one: Vector[] = [];
  readonly #singleRow = new Uint16Array(1);
  readonly #singleSel: Selection = { rows: this.#singleRow, count: 1 };
  #bitmaps: Array<Uint32Array | undefined> | null = null;
  #bitmapMode: boolean | null = false;
  #suffix: GroupedDecimalSuffixBitmap | null = null;

  /** Throws (having released everything it took) when the grant refuses its first buffers. */
  constructor(type: PhysicalType, charge: ByteCharge, capacity: number, bitmap = false) {
    this.#type = type;
    this.#values = new GroupTable([type], charge);
    const memory = (this.#memory = new Charged(charge));
    try {
      if (bitmap) {
        memory.take(BITMAP_GROUPS * 8 + OBJECT_OVERHEAD_BYTES);
        this.#bitmaps = new Array<Uint32Array | undefined>(BITMAP_GROUPS);
        this.#bitmapMode = null;
        if (supportsSuffixType(type)) {
          this.#suffix = new GroupedDecimalSuffixBitmap(memory, BITMAP_GROUPS, true);
        }
      }
      this.#vids = memory.make(Int32Array, capacity);
      this.#slots = memory.make(Int32Array, 1024);
      this.#groups = memory.make(Int32Array, 1024);
      this.#ids = memory.make(Int32Array, 1024);
      this.#seen = memory.make(Uint8Array, 0);
    } catch (error) {
      this.close();
      throw error;
    }
  }

  /** Diagnostics: entries tracked in the lossless grouped decimal-suffix bitmap. */
  get suffixCount(): number {
    return this.#suffix?.count ?? 0;
  }

  /** The rows of `rows` (or every row) with a non-null value whose pair is new, into `out`. */
  filter(
    vector: Vector,
    gids: Int32Array,
    length: number,
    rows: Selection | null,
    scalar: boolean,
    out: Selection,
  ): Selection {
    const active = rows === null ? IDENTITY : rows.rows;
    const count = rows === null ? length : rows.count;
    out.count = 0;
    const constant = vector.form === "constant";
    const validity = constant ? vector.value.validity : vector.validity;
    if (constant && validity !== null && ((validity[0] ?? 0) & 1) === 0) return out;
    if (this.#bitmapMode === null && count > 0) {
      let maxGroup = 0;
      if (!scalar)
        for (let k = 0; k < count; k++) maxGroup = Math.max(maxGroup, gids[active[k] ?? 0] ?? 0);
      // Do not add bitmap state to queries that already start with many groups.
      this.#bitmapMode = scalar || maxGroup < BITMAP_GROUPS;
    }
    this.#one[0] = vector;
    const vids = this.#vids;
    if (this.#bitmapMode === true && this.#suffix !== null && this.#suffix.active) {
      const flat =
        vector.form === "dictionary" ? vector.dictionary : constant ? vector.value : vector;
      const data = flat.data;
      if (data.layout === "varlen") {
        const bytes = data.bytes;
        const offsets = data.offsets;
        const suffix = this.#suffix;
        if (vector.form === "flat") {
          const done = suffix.filterFlatPrefix(
            bytes,
            offsets,
            validity,
            gids,
            rows === null ? null : rows.rows,
            count,
            scalar,
            out,
          );
          if (done >= count) return out;
          if (done >= 0) {
            this.#filterMixed(
              suffix,
              vector,
              bytes,
              offsets,
              validity,
              gids,
              length,
              active,
              done,
              count,
              scalar,
              out,
            );
            return out;
          }
          // #suffix turned off on the first valid row (rows 0..done were NULLs); fall through
          // to ordinary GroupTable path below.
        } else {
          const codes = vector.form === "dictionary" ? vector.codes : null;
          let k = 0;
          for (; k < count; k++) {
            const row = active[k] ?? 0;
            if (
              !constant &&
              validity !== null &&
              ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0
            )
              continue;
            const group = scalar ? 0 : (gids[row] ?? 0);
            const slot = constant ? 0 : codes !== null ? (codes[row] ?? 0) : row;
            const from = offsets[slot] ?? 0;
            const to = offsets[slot + 1] ?? 0;
            const membership = suffix.insertBytes(group, bytes, from, to);
            if (membership !== null) {
              if (membership) out.rows[out.count++] = row;
              continue;
            }
            if (!suffix.active && out.count === 0) break;
            suffix.recordMiss();
            this.#singleRow[0] = row;
            this.#values.assign(this.#one, length, this.#singleSel, vids);
            const id = vids[row] ?? 0;
            if (group < BITMAP_GROUPS ? this.#mark(group, id) : this.#insert(group, id))
              out.rows[out.count++] = row;
          }
          if (k >= count) {
            if (suffix.shouldDisable) this.#disableSuffix(suffix);
            return out;
          }
          // Suffix turned off on first valid row; fall through to ordinary GroupTable path.
        }
      }
    }
    this.#values.assign(this.#one, length, rows, vids);
    if (this.#bitmapMode === true && this.#bitmaps !== null) {
      const maps = this.#bitmaps;
      const outRows = out.rows;
      let outCount = out.count;
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        if (!constant && validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0)
          continue;
        const group = scalar ? 0 : (gids[i] ?? 0),
          id = vids[i] ?? 0;
        // A later increase in group cardinality needs no migration or duplicate membership:
        // groups below the cutoff always use bits, the others always use the original set.
        if (group < BITMAP_GROUPS) {
          const bits = maps[group];
          const word = id >>> 5;
          if (bits !== undefined && word < bits.length) {
            const mask = 1 << (id & 31);
            const before = bits[word] ?? 0;
            if ((before & mask) === 0) {
              bits[word] = before | mask;
              outRows[outCount++] = i;
            }
          } else if (this.#mark(group, id)) {
            outRows[outCount++] = i;
          }
        } else if (this.#insert(group, id)) {
          outRows[outCount++] = i;
        }
      }
      out.count = outCount;
      return out;
    }
    if (scalar) {
      // One group: a value is new iff its id was never seen (no pair set needed).
      if (this.#seen.length < this.#values.groupCount)
        this.#seen = this.#memory.uint8(
          this.#seen,
          grownCapacity(this.#seen.length, this.#values.groupCount),
        );
      const seen = this.#seen;
      for (let k = 0; k < count; k++) {
        const i = active[k] ?? 0;
        if (!constant && validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0)
          continue;
        const id = vids[i] ?? 0;
        if (seen[id] === 1) continue;
        seen[id] = 1;
        out.rows[out.count++] = i;
      }
      return out;
    }
    for (let k = 0; k < count; k++) {
      const i = active[k] ?? 0;
      if (!constant && validity !== null && ((validity[i >>> 5] ?? 0) & (1 << (i & 31))) === 0)
        continue;
      if (this.#insert(gids[i] ?? 0, vids[i] ?? 0)) out.rows[out.count++] = i;
    }
    return out;
  }

  /**
   * Handles remaining rows `[startK .. count)` when a flat varlen batch mixes suffix and ordinary
   * keys: batches all non-matching rows into a single `GroupTable.assign` call (preserving exact
   * ascending `out.rows` order with zero extra buffer allocation) and disables/migrates the suffix
   * bitmap when hit rate is poor so worst-case mixed inputs stop parsing and missing.
   */
  #filterMixed(
    suffix: GroupedDecimalSuffixBitmap,
    _vector: Vector,
    bytes: Uint8Array,
    offsets: Int32Array,
    validity: Uint32Array | null,
    gids: Int32Array,
    length: number,
    active: Uint16Array,
    startK: number,
    count: number,
    scalar: boolean,
    out: Selection,
  ): void {
    const vids = this.#vids;
    const baseOut = out.count;
    let missed = 0;
    for (let k = startK; k < count; k++) {
      const row = active[k] ?? 0;
      vids[row] = -1;
      if (validity !== null && ((validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0) continue;
      const group = scalar ? 0 : (gids[row] ?? 0);
      const from = offsets[row] ?? 0;
      const to = offsets[row + 1] ?? 0;
      if (suffix.mayMatch(group, bytes, from, to)) {
        const membership = suffix.insertBytes(group, bytes, from, to);
        if (membership !== null) {
          if (membership) vids[row] = -2;
          continue;
        }
      }
      suffix.recordMiss();
      out.rows[baseOut + missed++] = row;
    }
    if (missed > 0) {
      const batchSel: Selection = {
        rows: out.rows.subarray(baseOut, baseOut + missed),
        count: missed,
      };
      this.#values.assign(this.#one, length, batchSel, vids);
    }
    for (let k = startK; k < count; k++) {
      const row = active[k] ?? 0;
      const id = vids[row] ?? -1;
      if (id === -1) continue;
      if (id === -2) {
        out.rows[out.count++] = row;
        continue;
      }
      const group = scalar ? 0 : (gids[row] ?? 0);
      if (group < BITMAP_GROUPS ? this.#mark(group, id) : this.#insert(group, id))
        out.rows[out.count++] = row;
    }
    if (suffix.shouldDisable) this.#disableSuffix(suffix);
  }

  /** Migrates the <= 8 suffix entries into GroupTable/bitmaps and frees + disables the suffix bitmap. */
  #disableSuffix(suffix: GroupedDecimalSuffixBitmap): void {
    const entries = suffix.drainAndDisable();
    if (entries.length === 0) return;
    let totalBytes = 0;
    for (const entry of entries) totalBytes += entry.bytes.length;
    const flatBytes = new Uint8Array(totalBytes);
    const offsets = new Int32Array(entries.length + 1);
    let at = 0;
    for (let i = 0; i < entries.length; i++) {
      const entry = entries[i];
      if (!entry) continue;
      flatBytes.set(entry.bytes, at);
      at += entry.bytes.length;
      offsets[i + 1] = at;
    }
    const vec: Vector = {
      form: "flat",
      type: this.#type,
      length: entries.length,
      validity: null,
      data: { layout: "varlen", bytes: flatBytes, offsets },
    };
    const prev = this.#one[0];
    this.#one[0] = vec;
    try {
      this.#values.assign(this.#one, entries.length, null, this.#vids);
      for (let i = 0; i < entries.length; i++) {
        const entry = entries[i];
        if (!entry) continue;
        const id = this.#vids[i] ?? 0;
        if (entry.group < BITMAP_GROUPS) this.#mark(entry.group, id);
        else this.#insert(entry.group, id);
      }
    } finally {
      if (prev !== undefined) this.#one[0] = prev;
      else this.#one.length = 0;
    }
  }

  /** Snapshot logical membership, not hash-slot identities. Undefined is a bounded
   * scan checkpoint for sparse bitmap words / long pair arrays. */
  *members(scalar: boolean): Generator<{ group: number; id: number } | undefined, void, void> {
    if (this.#bitmapMode === true && this.#suffix !== null && this.#suffix.count > 0) {
      yield* this.#suffix.members();
    }
    if (scalar) {
      if (this.#bitmapMode === true && this.#bitmaps !== null) {
        const bits = this.#bitmaps[0];
        if (bits) {
          for (let word = 0; word < bits.length; word++) {
            const mask = bits[word] ?? 0;
            if (mask !== 0)
              for (let b = 0; b < 32; b++)
                if ((mask & (1 << b)) !== 0) yield { group: 0, id: 32 * word + b };
            if ((word & 511) === 511) yield;
          }
        }
        return;
      }
      for (let id = 0; id < this.#values.groupCount; id++) {
        if (this.#seen[id] === 1) yield { group: 0, id };
        if ((id & 511) === 511) yield;
      }
      return;
    }
    if (this.#bitmapMode === true && this.#bitmaps !== null) {
      for (let group = 0; group < BITMAP_GROUPS; group++) {
        const bits = this.#bitmaps[group];
        if (!bits) continue;
        for (let word = 0; word < bits.length; word++) {
          const mask = bits[word] ?? 0;
          if (mask !== 0)
            for (let b = 0; b < 32; b++)
              if ((mask & (1 << b)) !== 0) yield { group, id: 32 * word + b };
          if ((word & 511) === 511) yield;
        }
      }
    }
    for (let i = 0; i < this.#size; i++) {
      yield { group: this.#groups[i] ?? 0, id: this.#ids[i] ?? 0 };
      if ((i & 511) === 511) yield;
    }
  }
  /** Restore the original strategy and global value-ID order before memberships. Replaying
   * memberships group-by-group must not select a different bitmap layout or reorder arenas. */
  get checkpointMode(): number {
    return this.#bitmapMode === null ? -1 : this.#bitmapMode ? 1 : 0;
  }
  restoreMode(mode: number): void {
    if (mode !== -1 && mode !== 0 && mode !== 1) throw new Error("Invalid DISTINCT mode");
    if (this.#bitmaps === null && mode !== 0) throw new Error("Missing DISTINCT bitmap slots");
    this.#bitmapMode = mode < 0 ? null : mode === 1;
  }
  get valueCount(): number {
    return this.#values.groupCount;
  }
  restoreValue(vector: Vector, row: number): void {
    this.#one[0] = vector;
    this.#values.assign(
      this.#one,
      vector.length,
      { rows: IDENTITY.subarray(row, row + 1), count: 1 },
      this.#vids,
    );
  }

  memberBytes(id: number): number {
    if (id < 0) {
      if (this.#suffix === null) throw new Error("Missing DISTINCT suffix bitmap");
      return this.#suffix.memberBytes(id);
    }
    return this.#values.keyBytes(0, id, 1);
  }
  memberValue(id: number): ReturnType<GroupTable["emitKey"]> {
    if (id < 0) {
      if (this.#suffix === null) throw new Error("Missing DISTINCT suffix bitmap");
      return this.#suffix.memberValue(id, this.#type);
    }
    return this.#values.emitKey(0, id, 1);
  }

  /** One bit per observed (group,value-id), with no second tuple hash or pair arrays. */
  #mark(group: number, id: number): boolean {
    const maps = this.#bitmaps;
    if (maps === null) throw new Error("Missing distinct bitmaps");
    const word = id >>> 5;
    let bits = maps[group];
    if (bits === undefined) {
      let size = 1;
      while (size <= word) size *= 2;
      this.#memory.take(2 * OBJECT_OVERHEAD_BYTES);
      try {
        bits = this.#memory.make(Uint32Array, size);
      } catch (error) {
        this.#memory.give(2 * OBJECT_OVERHEAD_BYTES);
        throw error;
      }
      maps[group] = bits;
    } else if (word >= bits.length) {
      let size = bits.length * 2;
      while (size <= word) size *= 2;
      // Count old/new view and buffer headers during resize, as well as their payloads.
      this.#memory.take(2 * OBJECT_OVERHEAD_BYTES);
      try {
        bits = this.#memory.uint32(bits, size);
        maps[group] = bits;
      } finally {
        this.#memory.give(2 * OBJECT_OVERHEAD_BYTES);
      }
    }
    const mask = 1 << (id & 31),
      before = bits[word] ?? 0;
    if (before & mask) return false;
    bits[word] = before | mask;
    return true;
  }

  #insert(group: number, id: number): boolean {
    const h = mix(group, id);
    let s = h & this.#mask;
    for (;;) {
      const entry = this.#slots[s] ?? 0;
      if (entry === 0) break;
      const e = entry - 1;
      if (this.#groups[e] === group && this.#ids[e] === id) return false;
      s = (s + 1) & this.#mask;
    }
    const e = this.#size++;
    if (e >= this.#groups.length) {
      this.#groups = this.#memory.int32(this.#groups, 2 * this.#groups.length);
      this.#ids = this.#memory.int32(this.#ids, 2 * this.#ids.length);
    }
    this.#groups[e] = group;
    this.#ids[e] = id;
    if (2 * this.#size > this.#slots.length) this.#rehash(2 * this.#slots.length);
    else this.#slots[s] = e + 1;
    return true;
  }

  #rehash(size: number): void {
    const slots = this.#memory.make(Int32Array, size);
    this.#memory.give(this.#slots.byteLength);
    this.#slots = slots;
    this.#mask = size - 1;
    for (let e = 0; e < this.#size; e++) {
      let s = mix(this.#groups[e] ?? 0, this.#ids[e] ?? 0) & this.#mask;
      while (slots[s] !== 0) s = (s + 1) & this.#mask;
      slots[s] = e + 1;
    }
  }

  close(): void {
    this.#one.length = 0;
    this.#bitmaps?.fill(undefined);
    this.#bitmaps = null;
    this.#suffix?.close();
    this.#suffix = null;
    this.#values.close();
    this.#memory.close();
  }
}
