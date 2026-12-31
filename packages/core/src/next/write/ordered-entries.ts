/** Write-maintained order: bounded leaf moves, no read-time cardinality-sized permutation. */
import { MemtableMemoryError, need, type Charge } from "./bytes.js";

const LEAF = 64;
/** A leaf's slots in its slab: its entry count, then its 64 entries. */
const STRIDE = LEAF + 1;
/** The most leaves a slab holds (its mask, its first slot, has a bit per leaf). */
const SLAB_LEAVES = 16;
/** What a slab of `leaves` leaves allocates: its slots and mask in one Int32Array, the array's
 * view and buffer headers (256, as write/key-hash.ts counts an array) and its places in the slab
 * lists. */
function slabBytes(leaves: number): number {
  return (1 + leaves * STRIDE) * 4 + 256 + 16;
}
/**
 * A full slab: 16 leaves' slots and its mask in one Int32Array. A leaf of its own (its array,
 * its headers and an object: 606 bytes measured) is gone: a slab's leaves
 * share one array (an UPDATE of 8,192 indexed rows held 2,360 leaves,
 * 1.36 MB at 576 bytes each, and was refused at 32 MiB where main committed). An order's slabs
 * grow from one leaf, doubling to 16 (a full slab for an index's first leaf
 * charged 4,436 B to a two-row table, and 256 such tables in one transaction were refused at
 * 32 MiB where main committed them at 24).
 */
export const ORDERED_SLAB_BYTES = slabBytes(SLAB_LEAVES);
/** A leaf's share of a full slab. */
export const ORDERED_LEAF_BYTES = Math.ceil(ORDERED_SLAB_BYTES / SLAB_LEAVES);
/**
 * What opening `leaves` new leaves may allocate in slabs, whatever slab size the order has grown
 * to (the free leaves of slabs already made are used first): the most of the slabs made from
 * each starting size until they hold `leaves`.
 */
export function orderedSlabBytes(leaves: number): number {
  if (leaves <= 0) return 0;
  // A first leaf alone is a slab of one held without a directory (`SOLO_BYTES`, less than a
  // slab of one); a second leaf makes the directory.
  if (leaves > 1) return slabsBytes(leaves) + DIRECTORY_BYTES;
  return slabsBytes(leaves);
}
/** `slabsBytes` by leaf count, kept as computed (0: not yet): a pure function of a small count,
 * asked for by every replayed step's charge (`leafBytes`). */
const SLABS_BYTES = new Float64Array(1024);
function slabsBytes(leaves: number): number {
  const known = leaves < SLABS_BYTES.length ? (SLABS_BYTES[leaves] ?? 0) : 0;
  if (known > 0) return known;
  let most = 0;
  for (let start = 1; start <= SLAB_LEAVES; start *= 2) {
    let bytes = 0,
      held = 0;
    let size = start;
    for (; held < leaves && size < SLAB_LEAVES; size = Math.min(SLAB_LEAVES, size * 2)) {
      bytes += slabBytes(size);
      held += size;
    }
    // Full slabs from there: counted, not looped.
    if (held < leaves) bytes += Math.ceil((leaves - held) / SLAB_LEAVES) * slabBytes(SLAB_LEAVES);
    most = Math.max(most, bytes);
  }
  if (leaves < SLABS_BYTES.length) SLABS_BYTES[leaves] = most;
  return most;
}
/** The leaf list's array (its 4-byte leaf ids) and its headers. */
const ORDER_HEADER_BYTES = 256;
const NO_ORDER = new Int32Array(0);
/** A leaf's entries while a merge rewrites it: one leaf, used and done within one call. */
const OLD_LEAF = new Int32Array(LEAF);
/** The leaf list of an order whose one leaf is its solo slab: shared, never written. */
const SOLO_ORDER = Int32Array.of(0);
/**
 * An order's first leaf: a slab of one held alone, with no directory and no leaf list of its own
 * (the shared `SOLO_ORDER`): its slots and the array's headers. the
 * first slab, its leaf list and the directory cost about 1 KB an out-of-order index (536 + 272 B
 * charged, the directory not), and a transaction of 256 tables of four indexes was refused at
 * 24,064 KiB where main committed it.
 */
export const ORDERED_SOLO_BYTES = (1 + STRIDE) * 4 + 256;
/**
 * A slab directory (`Slabs`): its object and three arrays, made with an order's second leaf
 * (it was not charged; about 245 B an order measured with one slab, 361 B
 * with two, over 8,192 orders).
 */
const DIRECTORY_BYTES = 384;

/** An order's slab directory: made with its first slab, dropped with its last. */
interface Slabs {
  /** The slabs (a freed one leaves a hole, reused first). */
  readonly slabs: Array<Int32Array | undefined>;
  /** Slabs with a free leaf (possibly stale: checked when taken). */
  readonly partial: number[];
  /** Freed slab indexes. */
  readonly holes: number[];
  /** Live slabs. */
  live: number;
  /** Free leaves across the live slabs. */
  free: number;
  /** The leaves the next new slab holds. */
  next: number;
}

/** A slab's mask with every leaf in use. */
function fullMask(slab: Int32Array): number {
  return (1 << ((slab.length - 1) / STRIDE)) - 1;
}

/** What an order charges its memory to and compares its entries with: its key delta. */
export interface OrderHost {
  /** Charges `bytes` before they are allocated; false (or a throw) refuses them. */
  orderAllocate(bytes: number): boolean;
  orderFree(bytes: number): void;
  /** Negative, zero or positive as entry `a` sorts before, with, or after entry `b`. */
  orderCompare(a: number, b: number): number;
}

/** What an order allocates: a slab of leaves, its first leaf alone, its directory, or its list. */
export type OrderSite = "slab" | "solo" | "directory" | "list";

export class OrderedEntries {
  /** The site of the latest charge an order asked for, set just before it asks: for tests that
   * refuse one kind of allocation (a refusal was credited as a slab's
   * whatever it refused). */
  static site: OrderSite = "slab";
  #dir: Slabs | null = null;
  /** The first leaf's slab while it is the only leaf (no directory yet). */
  #solo: Int32Array | null = null;
  /** The leaves in order: each leaf's id (its slab × 16 + its place in the slab). */
  #order = NO_ORDER;
  #capacity = 0;
  #count = 0;
  #linear = 0;
  version = 0;
  /** Charges and comparisons go to the order's owner itself (`KeyDelta`): no charge object or
   * closures per order. */
  constructor(readonly host: OrderHost) {}

  /** For tests and standalone use: an order over `charge` and `compare`. */
  static over(charge: Charge, compare: (a: number, b: number) => number): OrderedEntries {
    return new OrderedEntries({
      orderAllocate: (bytes) => charge.allocate(bytes),
      orderFree: (bytes) => {
        charge.free(bytes);
      },
      orderCompare: compare,
    });
  }

  /**
   * The most `leaves` new leaves may allocate from here: the free leaves of its slabs first, then
   * new slabs from the size the next one takes, doubling to 16; and the leaf list's growth, the
   * new array beside the old. A live insert's step admits it (the slab was
   * allocated outside any admission, and refused where main's smaller leaf still fitted).
   */
  growthBytes(leaves: number): number {
    if (leaves <= 0) return 0;
    let bytes = 0;
    let missing = leaves - (this.#dir?.free ?? 0);
    let next = this.#dir?.next ?? 1;
    if (this.#dir === null) {
      if (this.#solo === null) {
        // The first leaf, alone.
        bytes += ORDERED_SOLO_BYTES;
        missing--;
      }
      // The directory, which adopts the solo slab (its places in the lists), for the second.
      if (missing > 0) bytes += DIRECTORY_BYTES + 16;
      next = 2;
    }
    for (let size = next; missing > 0; size = Math.min(SLAB_LEAVES, size * 2)) {
      bytes += slabBytes(size);
      missing -= size;
    }
    const needed = this.#count + leaves;
    if (needed > this.#capacity) {
      let capacity = Math.max(4, this.#capacity * 2);
      while (capacity < needed) capacity *= 2;
      // The last growth's array beside the one before it.
      bytes += ORDER_HEADER_BYTES + capacity * 4 + ORDER_HEADER_BYTES + (capacity / 2) * 4;
    }
    return bytes;
  }

  /** The leaves in order. */
  get leafCount(): number {
    return this.#count;
  }

  /** Slab directory size, for tests: slots made (live or holes) and live slabs. */
  get slabSlots(): { readonly slots: number; readonly live: number } {
    // A solo leaf is one slab, held without a directory.
    if (this.#solo !== null) return { slots: 1, live: 1 };
    return { slots: this.#dir?.slabs.length ?? 0, live: this.#dir?.live ?? 0 };
  }

  #slab(id: number): Int32Array {
    return this.#solo ?? need(this.#dir?.slabs[id >>> 4]);
  }
  /** A leaf id's count slot in its slab (its entries follow). */
  #base(id: number): number {
    return 1 + (id & (SLAB_LEAVES - 1)) * STRIDE;
  }
  #id(i: number): number {
    return this.#order[i] ?? 0;
  }
  /** A new, empty leaf: a free one of a slab already made, or the first of a new slab. Nothing
   * changes when its slab is refused. */
  #leaf(): number {
    if (this.#dir === null && this.#solo === null && this.#count === 0) return this.#soloLeaf();
    const adopted = this.#dir === null;
    if (adopted) this.#adopt();
    const dir = need(this.#dir);
    let s = -1;
    while (dir.partial.length > 0) {
      const at = dir.partial[dir.partial.length - 1] ?? 0;
      const slab = dir.slabs[at];
      if (slab !== undefined && (slab[0] ?? 0) !== fullMask(slab)) {
        s = at;
        break;
      }
      dir.partial.pop();
    }
    if (s < 0) {
      const size = dir.next,
        bytes = slabBytes(size);
      let slab: Int32Array;
      try {
        this.#allocate(bytes, "slab");
        try {
          slab = new Int32Array(1 + size * STRIDE);
        } catch (error) {
          this.host.orderFree(bytes);
          throw error;
        }
      } catch (error) {
        // A refused slab keeps nothing: not the directory this add made either.
        if (adopted) this.#unadopt();
        throw error;
      }
      s = dir.holes.pop() ?? dir.slabs.length;
      dir.slabs[s] = slab;
      dir.partial.push(s);
      dir.live++;
      dir.free += size;
      dir.next = Math.min(SLAB_LEAVES, size * 2);
    }
    dir.free--;
    const slab = need(dir.slabs[s]);
    const mask = slab[0] ?? 0;
    const free = ~mask & (mask + 1);
    slab[0] = mask | free;
    if ((mask | free) === fullMask(slab)) dir.partial.pop();
    const id = (s << 4) | (31 - Math.clz32(free));
    slab[this.#base(id)] = 0;
    return id;
  }
  /** Charges `bytes`, or throws: a refusal (false) as `MemtableMemoryError`, a host's own throw as
   * it is. Nothing is changed before it succeeds. */
  #allocate(bytes: number, site: OrderSite): void {
    OrderedEntries.site = site;
    if (!this.host.orderAllocate(bytes)) throw new MemtableMemoryError(bytes);
  }
  /** The first leaf: a slab of one, alone (`ORDERED_SOLO_BYTES`), its leaf id 0. */
  #soloLeaf(): number {
    this.#allocate(ORDERED_SOLO_BYTES, "solo");
    let slab: Int32Array;
    try {
      slab = new Int32Array(1 + STRIDE);
    } catch (error) {
      this.host.orderFree(ORDERED_SOLO_BYTES);
      throw error;
    }
    slab[0] = 1;
    this.#solo = slab;
    return 0;
  }
  /** A second leaf is coming: a directory adopts the solo slab as its slab 0 (leaf id 0 stays). */
  #adopt(): void {
    const solo = this.#solo;
    const bytes = DIRECTORY_BYTES + (solo === null ? 0 : slabBytes(1) - ORDERED_SOLO_BYTES);
    this.#allocate(bytes, "directory");
    this.#dir =
      solo === null
        ? { slabs: [], partial: [], holes: [], live: 0, free: 0, next: 1 }
        : { slabs: [solo], partial: [], holes: [], live: 1, free: 0, next: 2 };
    this.#solo = null;
  }
  /** Back to the solo slab: the directory this add made goes with a refusal after it. */
  #unadopt(): void {
    const dir = need(this.#dir);
    this.#solo = need(dir.slabs[0]);
    this.#dir = null;
    this.host.orderFree(DIRECTORY_BYTES + slabBytes(1) - ORDERED_SOLO_BYTES);
  }
  /** Gives back an empty leaf; a slab with no leaf left is freed, and the directory with the
   * last one (with the leaf list, then empty). */
  #freeLeaf(id: number): void {
    if (this.#solo !== null) {
      // The solo leaf: the order is empty again.
      this.#solo = null;
      this.host.orderFree(ORDERED_SOLO_BYTES);
      this.#order = NO_ORDER;
      return;
    }
    const dir = need(this.#dir);
    const s = id >>> 4,
      slab = need(dir.slabs[s]);
    const mask = slab[0] ?? 0,
      left = mask & ~(1 << (id & (SLAB_LEAVES - 1)));
    slab[0] = left;
    dir.free++;
    if (left === 0) {
      dir.free -= (slab.length - 1) / STRIDE;
      dir.slabs[s] = undefined;
      dir.holes.push(s);
      dir.live--;
      this.host.orderFree(slabBytes((slab.length - 1) / STRIDE));
      if (dir.live === 0) {
        this.#dir = null;
        this.host.orderFree(DIRECTORY_BYTES);
        if (this.#count === 0 && this.#capacity > 0) {
          this.host.orderFree(ORDER_HEADER_BYTES + this.#capacity * 4);
          this.#order = NO_ORDER;
          this.#capacity = 0;
        }
      }
    } else if (mask === fullMask(slab)) dir.partial.push(s);
  }
  /** Room in the leaf list for `leaf`, just made; a refusal gives the leaf back. */
  #place(leaf: number): void {
    try {
      this.#grow();
    } catch (error) {
      this.#freeLeaf(leaf);
      // Still on the shared list with one leaf: the directory was made by this add.
      if (this.#dir?.live === 1 && this.#count === 1 && this.#capacity === 0) this.#unadopt();
      throw error;
    }
  }
  #grow(): void {
    if (this.#count >= this.#capacity) this.#growList();
  }
  #growList(): void {
    const capacity = Math.max(4, this.#capacity * 2),
      bytes = ORDER_HEADER_BYTES + capacity * 4;
    this.#allocate(bytes, "list");
    try {
      const grown = new Int32Array(capacity);
      grown.set(this.#order);
      this.#order = grown;
    } catch (error) {
      this.host.orderFree(bytes);
      throw error;
    }
    if (this.#capacity) this.host.orderFree(ORDER_HEADER_BYTES + this.#capacity * 4);
    this.#capacity = capacity;
  }
  #lastLeaf = -1;

  /** Binary search within one leaf `leafIdx` for first entry >= `entry`. */
  #leafSeekEntry(leafIdx: number, entry: number): number {
    const id = this.#id(leafIdx),
      slab = this.#slab(id),
      base = this.#base(id),
      host = this.host;
    let a = 0,
      b = slab[base] ?? 0;
    while (a < b) {
      const m = (a + b) >>> 1;
      if (host.orderCompare(slab[base + 1 + m] ?? 0, entry) < 0) a = m + 1;
      else b = m;
    }
    return leafIdx * LEAF + a;
  }

  /** First entry in `#tail` >= `entry`, using `#lastLeaf` locality hint without closure allocation. */
  #tailSeekEntry(entry: number): number {
    const count = this.#count;
    if (count === 0) return 0;
    const host = this.host;
    const hint = this.#lastLeaf;
    if (hint >= 0 && hint < count) {
      const id = this.#id(hint),
        slab = this.#slab(id),
        base = this.#base(id),
        last = slab[base + (slab[base] ?? 0)] ?? 0;
      if (host.orderCompare(last, entry) >= 0) {
        if (hint === 0) return this.#leafSeekEntry(0, entry);
        const prevId = this.#id(hint - 1),
          prevSlab = this.#slab(prevId),
          prevBase = this.#base(prevId),
          prevLast = prevSlab[prevBase + (prevSlab[prevBase] ?? 0)] ?? 0;
        if (host.orderCompare(prevLast, entry) < 0) return this.#leafSeekEntry(hint, entry);
      } else if (hint + 1 < count) {
        const nextId = this.#id(hint + 1),
          nextSlab = this.#slab(nextId),
          nextBase = this.#base(nextId),
          nextLast = nextSlab[nextBase + (nextSlab[nextBase] ?? 0)] ?? 0;
        if (host.orderCompare(nextLast, entry) >= 0) return this.#leafSeekEntry(hint + 1, entry);
      }
    }
    let lo = 0,
      hi = count;
    while (lo < hi) {
      const m = (lo + hi) >>> 1,
        id = this.#id(m),
        slab = this.#slab(id),
        base = this.#base(id);
      if (host.orderCompare(slab[base + (slab[base] ?? 0)] ?? 0, entry) < 0) lo = m + 1;
      else hi = m;
    }
    if (lo === count) return lo * LEAF;
    return this.#leafSeekEntry(lo, entry);
  }

  /** First entry for which cmp(entry) >= 0; sentinel after the last leaf at EOF. */
  #tailSeek(cmp: (entry: number) => number): number {
    let lo = 0,
      hi = this.#count;
    while (lo < hi) {
      const m = (lo + hi) >>> 1,
        id = this.#id(m),
        slab = this.#slab(id),
        base = this.#base(id);
      if (cmp(slab[base + (slab[base] ?? 0)] ?? 0) < 0) lo = m + 1;
      else hi = m;
    }
    if (lo === this.#count) return lo * LEAF;
    const id = this.#id(lo),
      slab = this.#slab(id),
      base = this.#base(id);
    let a = 0,
      b = slab[base] ?? 0;
    while (a < b) {
      const m = (a + b) >>> 1;
      if (cmp(slab[base + 1 + m] ?? 0) < 0) a = m + 1;
      else b = m;
    }
    return lo * LEAF + a;
  }
  /** The entry count of the leaf at `i` in order. */
  #countAt(i: number): number {
    const id = this.#id(i);
    return this.#slab(id)[this.#base(id)] ?? 0;
  }
  #tailAt(position: number): number {
    if (position < 0) return -1;
    const i = Math.floor(position / LEAF),
      at = position % LEAF;
    if (i >= this.#count) return -1;
    const id = this.#id(i),
      slab = this.#slab(id),
      base = this.#base(id);
    return at >= (slab[base] ?? 0) ? -1 : (slab[base + 1 + at] ?? -1);
  }
  #tailStep(position: number, direction: number): number {
    const i = Math.floor(position / LEAF),
      at = position % LEAF;
    if (direction < 0) {
      if (at > 0) return position - 1;
      return i > 0 ? (i - 1) * LEAF + this.#countAt(i - 1) - 1 : -1;
    }
    return at + 1 < (i < this.#count ? this.#countAt(i) : 0) ? position + 1 : (i + 1) * LEAF;
  }
  #tailFirst(direction: number): number {
    return direction > 0
      ? 0
      : this.#count === 0
        ? -1
        : (this.#count - 1) * LEAF + this.#countAt(this.#count - 1) - 1;
  }
  /** Negative positions −(entry+2) name the implicit prefix; nonnegative positions name leaves. */
  /** An already ordered append prefix is implicit entry ids, requiring no per-entry storage. */
  at(position: number): number {
    if (position < -1) {
      const e = -position - 2;
      return e < this.#linear ? e : -1;
    }
    return this.#tailAt(position);
  }
  #prefixSeek(cmp: (entry: number) => number): number {
    let lo = 0,
      hi = this.#linear;
    while (lo < hi) {
      const m = (lo + hi) >>> 1;
      if (cmp(m) < 0) lo = m + 1;
      else hi = m;
    }
    return lo < this.#linear ? -lo - 2 : -1;
  }
  #choose(a: number, b: number, direction: number): number {
    const x = this.at(a),
      y = this.at(b);
    if (x < 0) return y < 0 ? -1 : b;
    if (y < 0) return a;
    return this.host.orderCompare(x, y) * direction < 0 ? a : b;
  }
  seek(cmp: (entry: number) => number): number {
    return this.#choose(this.#prefixSeek(cmp), this.#tailSeek(cmp), 1);
  }
  first(direction: number): number {
    return this.#choose(
      this.#linear === 0 ? -1 : direction > 0 ? -2 : -this.#linear - 1,
      this.#tailFirst(direction),
      direction,
    );
  }
  step(position: number, direction: number): number {
    if (position === -1) return direction < 0 ? this.first(-1) : -1;
    const entry = this.at(position);
    if (entry < 0) return direction < 0 ? this.first(-1) : -1;
    const cmp = (e: number) => {
      const c = this.host.orderCompare(e, entry);
      return direction > 0 && c === 0 ? -1 : c;
    };
    let a: number, b: number;
    if (position < -1) {
      const e = entry + direction;
      a = e >= 0 && e < this.#linear ? -e - 2 : -1;
      if (this.#count === 0) return a;
      b = this.#tailSeek(cmp);
      if (direction < 0) b = this.#tailStep(b, -1);
    } else {
      b = this.#tailStep(position, direction);
      if (this.#linear === 0) return this.#tailAt(b) < 0 ? -1 : b;
      a = this.#prefixSeek(cmp);
      if (direction < 0) {
        const e = a === -1 ? this.#linear - 1 : -a - 3;
        a = e >= 0 ? -e - 2 : -1;
      }
    }
    return this.#choose(a, b, direction);
  }
  /** Entries this order holds in its implicit prefix (their ids are 0 … `linearCount` − 1). */
  get linearCount(): number {
    return this.#linear;
  }
  /** The entries of the leaf at `i` in order: `slab[from … to − 1]`. Borrowed until a change. */
  leafEntries(i: number): {
    readonly slab: Int32Array;
    readonly from: number;
    readonly to: number;
  } {
    const id = this.#id(i),
      slab = this.#slab(id),
      base = this.#base(id);
    return { slab, from: base + 1, to: base + 1 + (slab[base] ?? 0) };
  }
  /** Whether `addLinearBatch(startEntry, ...)` can append without allocating leaves. */
  canAddLinear(startEntry: number): boolean {
    return this.#count === 0 && startEntry === this.#linear;
  }

  /** afterLast is a caller's proof that this entry is greater than every retained entry. */
  /** Fast bulk linear append for a batch of strictly ascending entries `[startEntry, startEntry + count)`. */
  addLinearBatch(startEntry: number, count: number): boolean {
    if (this.#count !== 0 || startEntry !== this.#linear) return false;
    this.#linear += count;
    this.version += count;
    return true;
  }

  /**
   * Bulk-appends `entries[0 .. count)` that are already strictly sorted after every existing entry
   * in `orderCompare` order, packing leaves 64/64 without binary searches or leaf shifts.
   */
  appendSortedBatch(entries: Int32Array, count: number): void {
    if (count <= 0) return;
    let pos = 0;
    while (pos < count) {
      let i = this.#count - 1;
      let slab: Int32Array;
      let base: number;
      let filled: number;
      if (i >= 0) {
        const id = this.#id(i);
        slab = this.#slab(id);
        base = this.#base(id);
        filled = slab[base] ?? 0;
      } else {
        filled = LEAF;
        slab = NO_ORDER;
        base = 0;
      }
      if (filled === LEAF) {
        const leaf = this.#leaf();
        if (this.#solo !== null) {
          this.#order = SOLO_ORDER;
          this.#count = 1;
        } else {
          this.#place(leaf);
          this.#order[this.#count++] = leaf;
        }
        i = this.#count - 1;
        slab = this.#slab(leaf);
        base = this.#base(leaf);
        filled = 0;
      }
      const take = Math.min(LEAF - filled, count - pos);
      const dst = base + 1 + filled;
      for (let k = 0; k < take; k++) slab[dst + k] = entries[pos + k] ?? 0;
      slab[base] = filled + take;
      this.#lastLeaf = i;
      pos += take;
    }
    this.version += count;
  }

  /**
   * Adds `entries[0 … count − 1]`, already in order among themselves, one leaf at a time: each
   * leaf takes every entry that belongs in it with one merge, so a batch searches for its leaves
   * and not for its entries. The leaves a merge needs are allocated before it moves anything: a
   * refusal leaves the entries of earlier leaves in place and none of this one's
   * (`KeyDelta.addBatch` takes the whole batch out again).
   */
  mergeSortedBatch(entries: Int32Array, count: number): void {
    const host = this.host;
    let k = 0;
    let i = 0;
    while (k < count) {
      const entry = entries[k] ?? 0;
      i = this.#leafFrom(i, entry);
      if (i === this.#count) {
        this.appendSortedBatch(entries.subarray(k, count), count - k);
        return;
      }
      // Its share: up to the leaf's last entry, or the next leaf's first when there is one (an
      // entry between the two leaves belongs to either; this one is open).
      const last = i + 1 === this.#count ? this.#lastEntry(i) : this.#firstEntry(i + 1);
      let to = k + 1;
      while (to < count && host.orderCompare(entries[to] ?? 0, last) < 0) to++;
      this.#mergeLeaf(i, entries, k, to);
      this.version += to - k;
      k = to;
    }
  }

  #lastEntry(i: number): number {
    const id = this.#id(i),
      slab = this.#slab(id),
      base = this.#base(id);
    return slab[base + (slab[base] ?? 0)] ?? 0;
  }
  #firstEntry(i: number): number {
    const id = this.#id(i);
    return this.#slab(id)[this.#base(id) + 1] ?? 0;
  }
  /** The first leaf at or after `from` whose last entry sorts after `entry`, or the leaf count. */
  #leafFrom(from: number, entry: number): number {
    const count = this.#count,
      host = this.host;
    // The next leaf or a near one holds the next entry of a dense batch: gallop, then search.
    let lo = from,
      step = 1,
      hi = from;
    while (hi < count && host.orderCompare(this.#lastEntry(hi), entry) < 0) {
      lo = hi + 1;
      hi += step;
      step *= 2;
    }
    if (hi > count) hi = count;
    while (lo < hi) {
      const m = (lo + hi) >>> 1;
      if (host.orderCompare(this.#lastEntry(m), entry) < 0) lo = m + 1;
      else hi = m;
    }
    return lo;
  }

  /** Merges `entries[from … to − 1]` into the leaf at `i`, over as many leaves as they need. */
  #mergeLeaf(i: number, entries: Int32Array, from: number, to: number): void {
    const added = to - from;
    const id = this.#id(i);
    const held = this.#countAt(i);
    const total = held + added;
    const host = this.host;
    if (total <= LEAF) {
      // In place, from the back: entries move once. Dense batches use a linear backwards
      // two-pointer merge; sparse batches binary-search to skip untouched prefixes.
      const slab = this.#slab(id),
        base = this.#base(id) + 1;
      if (added * 4 >= held) {
        let ai = held - 1;
        let bi = to - 1;
        let dst = total - 1;
        while (bi >= from) {
          const bEntry = entries[bi] ?? 0;
          while (ai >= 0 && host.orderCompare(slab[base + ai] ?? 0, bEntry) > 0) {
            slab[base + dst--] = slab[base + ai--] ?? 0;
          }
          slab[base + dst--] = bEntry;
          bi--;
        }
      } else {
        let end = held;
        for (let k = to - 1; k >= from; k--) {
          const entry = entries[k] ?? 0;
          let a = 0,
            b = end;
          while (a < b) {
            const m = (a + b) >>> 1;
            if (host.orderCompare(slab[base + m] ?? 0, entry) < 0) a = m + 1;
            else b = m;
          }
          const moved = k - from + 1;
          for (let at = end - 1; at >= a; at--) slab[base + at + moved] = slab[base + at] ?? 0;
          slab[base + a + moved - 1] = entry;
          end = a;
        }
      }
      slab[base - 1] = total;
      this.#lastLeaf = i;
      return;
    }
    // At least half full each, as a split leaves them, with room left for the next batch.
    const pieces = Math.ceil(total / 48);
    this.#openLeaves(i, pieces - 1);
    const slab = this.#slab(id),
      base = this.#base(id) + 1;
    OLD_LEAF.set(slab.subarray(base, base + held));
    let a = 0,
      k = from,
      taken = 0;
    for (let piece = 0; piece < pieces; piece++) {
      const target = this.#id(i + piece),
        out = this.#slab(target),
        start = this.#base(target);
      const until = Math.floor((total * (piece + 1)) / pieces);
      let at = start + 1;
      for (; taken < until; taken++) {
        const old = OLD_LEAF[a] ?? 0;
        const next = entries[k] ?? 0;
        if (k === to || (a < held && host.orderCompare(old, next) < 0)) {
          out[at++] = old;
          a++;
        } else {
          out[at++] = next;
          k++;
        }
      }
      out[start] = at - start - 1;
    }
    this.#lastLeaf = i + pieces - 1;
  }

  /** Opens `leaves` empty leaves after the one at `i`: all of them, or none when refused. */
  #openLeaves(i: number, leaves: number): void {
    const opened: number[] = [];
    try {
      for (let k = 0; k < leaves; k++) opened.push(this.#leaf());
      while (this.#count + leaves > this.#capacity) this.#growList();
    } catch (error) {
      for (let k = opened.length - 1; k >= 0; k--) this.#freeLeaf(opened[k] ?? 0);
      // Still on the shared list with one leaf: the directory was made by this batch.
      if (this.#dir?.live === 1 && this.#count === 1 && this.#capacity === 0) this.#unadopt();
      throw error;
    }
    this.#order.copyWithin(i + 1 + leaves, i + 1, this.#count);
    for (let k = 0; k < leaves; k++) this.#order[i + 1 + k] = opened[k] ?? 0;
    this.#count += leaves;
  }

  add(entry: number, afterLast = false): void {
    if (
      this.#count === 0 &&
      entry === this.#linear &&
      (entry === 0 || afterLast || this.host.orderCompare(entry - 1, entry) < 0)
    ) {
      this.#linear++;
      this.version++;
      return;
    }
    let position: number;
    if (this.#count > 0) {
      const id = this.#id(this.#count - 1),
        slab = this.#slab(id),
        base = this.#base(id),
        count = slab[base] ?? 0;
      position =
        afterLast || this.host.orderCompare(slab[base + count] ?? 0, entry) < 0
          ? (this.#count - 1) * LEAF + count
          : this.#tailSeekEntry(entry);
    } else position = 0;
    let i = Math.floor(position / LEAF),
      at = position % LEAF;
    if (i === this.#count) {
      const count = i > 0 ? this.#countAt(i - 1) : LEAF;
      if (count < LEAF) {
        i--;
        at = count;
      } else {
        // The leaf, then its place in the list; a refused list gives the leaf back, so a refusal
        // keeps nothing and leaves the count as it was (the count rose
        // before the slab was refused; a list grown before a refused slab
        // stayed charged).
        const leaf = this.#leaf();
        if (this.#solo !== null) {
          // The first leaf, alone: its list is the shared one, never written.
          this.#order = SOLO_ORDER;
          this.#count = 1;
        } else {
          this.#place(leaf);
          this.#order[this.#count++] = leaf;
        }
      }
    }
    const id = this.#id(i);
    let slab = this.#slab(id),
      base = this.#base(id);
    if ((slab[base] ?? 0) === LEAF) {
      const right = this.#leaf();
      this.#place(right);
      // The directory may have adopted the solo slab: the left leaf's slab is the same array.
      slab = this.#slab(id);
      const rightSlab = this.#slab(right),
        rightBase = this.#base(right);
      for (let k = 0; k < LEAF / 2; k++)
        rightSlab[rightBase + 1 + k] = slab[base + 1 + LEAF / 2 + k] ?? 0;
      rightSlab[rightBase] = LEAF / 2;
      this.#order.copyWithin(i + 2, i + 1, this.#count);
      this.#order[i + 1] = right;
      this.#count++;
      slab[base] = LEAF / 2;
      if (at >= LEAF / 2) {
        slab = rightSlab;
        base = rightBase;
        at -= LEAF / 2;
        i++;
      }
    }
    const count = slab[base] ?? 0;
    slab.copyWithin(base + 2 + at, base + 1 + at, base + 1 + count);
    slab[base + 1 + at] = entry;
    slab[base] = count + 1;
    this.#lastLeaf = i;
    this.version++;
  }
  /** Whether `entry` is in the order. */
  has(entry: number): boolean {
    return entry < this.#linear || this.#tailAt(this.#tailSeekEntry(entry)) === entry;
  }
  remove(entry: number): void {
    if (entry < this.#linear) {
      if (entry !== this.#linear - 1)
        throw new TypeError("An implicit prefix is popped newest first");
      this.#linear--;
      this.version++;
      return;
    }
    const position = this.#tailSeekEntry(entry);
    if (this.#tailAt(position) !== entry) throw new TypeError("Ordered delta entry is missing");
    const i = Math.floor(position / LEAF),
      at = position % LEAF,
      id = this.#id(i),
      slab = this.#slab(id),
      base = this.#base(id),
      count = slab[base] ?? 0;
    slab.copyWithin(base + 1 + at, base + 2 + at, base + 1 + count);
    slab[base] = count - 1;
    if (count === 1) {
      this.#order.copyWithin(i, i + 1, this.#count);
      this.#count--;
      this.#freeLeaf(id);
      this.#lastLeaf = -1;
    } else {
      this.#lastLeaf = i;
    }
    this.version++;
  }
  /** Frees every slab, directory, and order list held by this order (used when abandoning a failed bulk build). */
  release(): void {
    if (this.#solo !== null) {
      this.#solo = null;
      this.host.orderFree(ORDERED_SOLO_BYTES);
    } else if (this.#dir !== null) {
      for (const slab of this.#dir.slabs)
        if (slab !== undefined) this.host.orderFree(slabBytes((slab.length - 1) / STRIDE));
      this.#dir = null;
      this.host.orderFree(DIRECTORY_BYTES);
    }
    if (this.#capacity > 0) {
      this.host.orderFree(ORDER_HEADER_BYTES + this.#capacity * 4);
      this.#capacity = 0;
    }
    this.#order = NO_ORDER;
    this.#count = 0;
    this.#linear = 0;
    this.#lastLeaf = -1;
    this.version++;
  }
}
