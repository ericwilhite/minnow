/**
 * A cache of values decoded from verified blobs, keyed by the blob (`(address, length,
 * checksum)`): parsed chunk directories, inflated gzip pages, and any
 * other decoded metadata a holder wants to keep across readers (group roots, directory pages).
 *
 * Accounting follows the space's lease rule:
 * - An entry a holder uses is **pinned**: its size is charged to that holder's budget (the holder
 *   charges it, before it decodes on a miss, or when a pin succeeds on a hit), not to the cache,
 *   and it cannot be evicted.
 * - When the last holder lets go, the cache charges the entry through its governor handle
 *   (`CacheMemory.charge`); if the governor has no room, the entry is dropped.
 * - Unpinned entries are evictable (`EvictableCacheLike`), least recently released first; the
 *   governor evicts them before any grant grows or any operator spills, across every registered
 *   cache by `oldestUnusedAt` (memory/governor.ts rule 6).
 * One holder may pin an entry several times; each `pin` or `admit` is undone by one `unpin`.
 *
 * A one-pass scan's pin (`{ once: true }`, storage/extents.ts `ReadOptions.once`) is not a use:
 * while every pin of an entry is one, the entry keeps its place in the
 * eviction order and its `usedAt` (it is skipped while pinned), and the last such unpin charges it
 * again where it is. An ordinary pin meanwhile counts as usual. Unpin with the same option.
 */
import {
  blobAddress,
  type BlobRef,
  type CacheMemory,
  type EvictableCacheLike,
} from "../storage/extents.js";

interface Entry<T> {
  readonly key: string;
  readonly address: number;
  readonly extentOffset: number;
  readonly extentLength: number;
  readonly offset: number;
  readonly length: number;
  readonly checksum: number;
  readonly value: T;
  readonly size: number;
  readonly pinned: Pinned<T>;
  pins: number;
  /** Pins held by one-pass scans; while all pins are, the entry stays in the eviction order. */
  oncePins: number;
  /** Charged to the cache (only while unpinned). */
  charged: boolean;
  /** Present in the eviction order, between `older` and `newer`. */
  listed: boolean;
  older: Entry<T> | null;
  newer: Entry<T> | null;
  /** When its last holder let go (`performance.now()`). */
  usedAt: number;
}

/** Options of `pin` and `unpin`: a one-pass scan's pin is not a use. */
export interface PinOptions {
  readonly once?: boolean;
}

/** A pinned cache entry: its value and the bytes its holder must have charged. */
export interface Pinned<T> {
  readonly value: T;
  readonly size: number;
}

export const blobKey = (ref: BlobRef): string =>
  `${String(blobAddress(ref))}:${String(ref.length)}:${String(ref.checksum)}`;

/** Validation authority requires the full containing extent, not only the flattened address. */
export const fullBlobKey = (ref: BlobRef): string =>
  `${String(ref.extent.offset)}:${String(ref.extent.length)}:${String(ref.offset)}:${String(ref.length)}:${String(ref.checksum)}`;

export class BlobCache<T> implements EvictableCacheLike {
  readonly #memory: CacheMemory;
  readonly #entries = new Map<string, Entry<T>>();
  /** Fast integer-keyed index by `blobAddress(ref)` for the standard `blobKey` / `fullBlobKey`. */
  readonly #byAddress = new Map<number, Entry<T>>();
  readonly #keyMode: 0 | 1 | 2;
  /**
   * The ends of the eviction order: the evictable entries in release order, plus those pinned only
   * by one-pass scans, which keep their place here (skipped by eviction while pinned). It is linked
   * through the entries: the governor evicts one entry at a time, and the first entry of a Set is
   * found only past all those deleted before it.
   */
  #oldest: Entry<T> | null = null;
  #newest: Entry<T> | null = null;
  #evictable = 0;
  #resident = 0;
  #closed = false;
  hits = 0;
  misses = 0;

  /** `register` is the governor's `registerCache` (memory/governor.ts). */
  constructor(
    register: (cache: EvictableCacheLike) => CacheMemory,
    readonly key: (ref: BlobRef) => string = blobKey,
    /** Names the cache in a governor stall report. */
    readonly label = "blob cache",
  ) {
    this.#memory = register(this);
    this.#keyMode = key === fullBlobKey ? 2 : key === blobKey ? 1 : 0;
  }

  #lookup(ref: BlobRef): Entry<T> | undefined {
    const mode = this.#keyMode;
    if (mode !== 0) {
      const address = ref.extent.offset + ref.offset;
      const fast = this.#byAddress.get(address);
      if (fast !== undefined) {
        if (
          mode === 2
            ? fast.extentOffset === ref.extent.offset &&
              fast.extentLength === ref.extent.length &&
              fast.offset === ref.offset &&
              fast.length === ref.length &&
              fast.checksum === ref.checksum
            : fast.length === ref.length && fast.checksum === ref.checksum
        )
          return fast;
      }
      if (this.#entries.size === this.#byAddress.size) return undefined;
    }
    return this.#entries.get(this.key(ref));
  }

  /** Adds `entry` to the end of the eviction order, released now. */
  #list(entry: Entry<T>): void {
    entry.usedAt = performance.now();
    entry.listed = true;
    entry.older = this.#newest;
    if (this.#newest === null) this.#oldest = entry;
    else this.#newest.newer = entry;
    this.#newest = entry;
  }

  #unlist(entry: Entry<T>): void {
    if (!entry.listed) return;
    entry.listed = false;
    if (entry.older === null) this.#oldest = entry.newer;
    else entry.older.newer = entry.newer;
    if (entry.newer === null) this.#newest = entry.older;
    else entry.newer.older = entry.older;
    entry.older = null;
    entry.newer = null;
  }

  /** The entry to evict next, or null. */
  #victim(): Entry<T> | null {
    let entry = this.#oldest;
    while (entry !== null && entry.pins > 0) entry = entry.newer;
    return entry;
  }

  #remove(entry: Entry<T>): void {
    this.#unlist(entry);
    this.#entries.delete(entry.key);
    if (this.#keyMode !== 0 && this.#byAddress.get(entry.address) === entry)
      this.#byAddress.delete(entry.address);
    this.#resident -= entry.size;
  }

  get evictableBytes(): number {
    return this.#evictable;
  }

  /** Bytes resident, pinned or not. */
  get residentBytes(): number {
    return this.#resident;
  }

  get entryCount(): number {
    return this.#entries.size;
  }

  /** When the entry `evict` takes next was released (the governor's cross-cache order). */
  get oldestUnusedAt(): number | undefined {
    return this.#victim()?.usedAt;
  }

  evict(bytes: number): number {
    let freed = 0;
    while (freed < bytes) {
      const entry = this.#victim();
      if (entry === null) break;
      this.#remove(entry);
      this.#evictable -= entry.size;
      freed += entry.size;
      // Unpinned entries are always charged (unpin drops the ones the governor refused). Released
      // last: the governor may call back into `evict`, which then sees a consistent cache.
      this.#memory.release(entry.size);
    }
    return freed;
  }

  /** The cached value, or null: not pinned, not a use, and valid only until the caller yields. */
  peek(ref: BlobRef): T | null {
    return this.#lookup(ref)?.value ?? null;
  }

  /** The entry for `ref`, pinned for the caller, or null. */
  pin(ref: BlobRef, options: PinOptions = {}): Pinned<T> | null {
    const entry = this.#lookup(ref);
    if (entry === undefined) {
      this.misses++;
      return null;
    }
    this.hits++;
    this.#take(entry, options.once === true);
    return entry.pinned;
  }

  /**
   * One more pin; the first takes the entry out of the cache's charge and, unless it is a
   * one-pass pin, off the eviction order. An ordinary pin takes it off the order in any case.
   */
  #take(entry: Entry<T>, once: boolean): void {
    if (entry.pins === 0 && entry.charged) {
      entry.charged = false;
      this.#evictable -= entry.size;
      this.#memory.release(entry.size);
    }
    if (!once) this.#unlist(entry);
    entry.pins++;
    if (once) entry.oncePins++;
  }

  /**
   * Adds a value the caller just decoded (its `size` already charged to the caller), pinned for
   * it, and returns the cached value: an earlier entry for the same blob if another holder won
   * the race (the caller's value is then garbage; its charge, of the same size, stands).
   */
  admit(ref: BlobRef, value: T, size: number): T {
    const key = this.key(ref);
    const existing = this.#entries.get(key);
    if (existing !== undefined) {
      this.#take(existing, false);
      return existing.value;
    }
    const address = ref.extent.offset + ref.offset;
    const entry: Entry<T> = {
      key,
      address,
      extentOffset: ref.extent.offset,
      extentLength: ref.extent.length,
      offset: ref.offset,
      length: ref.length,
      checksum: ref.checksum,
      value,
      size,
      pinned: { value, size },
      pins: 1,
      oncePins: 0,
      charged: false,
      listed: false,
      older: null,
      newer: null,
      usedAt: 0,
    };
    this.#entries.set(key, entry);
    if (this.#keyMode !== 0 && !this.#byAddress.has(address)) this.#byAddress.set(address, entry);
    this.#resident += size;
    return value;
  }

  /**
   * The caller lets go (it frees its own charge): the entry is charged here, or dropped. `once`
   * as it was pinned.
   */
  unpin(ref: BlobRef, options: PinOptions = {}): void {
    const entry = this.#lookup(ref);
    if (entry === undefined || entry.pins === 0) throw new RangeError("unpin of an unpinned entry");
    const once = options.once === true;
    if (once && entry.oncePins === 0) throw new RangeError("once unpin of an ordinary pin");
    entry.pins--;
    if (once) entry.oncePins--;
    if (entry.pins > 0) {
      // The last ordinary pin went while one-pass pins remain: placed in the order now, as this
      // release would place it; charged when the last pin goes.
      if (!once && !entry.listed && entry.pins === entry.oncePins) this.#list(entry);
      return;
    }
    if (!this.#closed && this.#memory.charge(entry.size)) {
      entry.charged = true;
      if (!entry.listed) this.#list(entry);
      this.#evictable += entry.size;
    } else {
      this.#remove(entry);
    }
  }

  /** Drops every unpinned entry and returns its memory. */
  clear(): void {
    this.evict(Number.POSITIVE_INFINITY);
  }

  /** End an owner's cache lifetime. Pinned values still belong to their holders;
   * their last unpin drops them instead of retaining bytes in a closed owner.
   * A late read may finish its already funded parse, but cannot leave idle credit.
   */
  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.clear();
    this.#memory.unregister?.();
  }
}
