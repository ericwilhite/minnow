/**
 * Governed writeback cache for IndexedDB scratch payload (`IdbScratch`).
 *
 * Scratch space is owner-private and never recovered across leases (`storage/contract.ts`).
 * Caching small/medium spill workloads in memory under the governor's `EvictableCacheLike`
 * contract avoids hundreds of per-chunk IndexedDB transactions during bulk writes and queries
 * while still spilling to IndexedDB whenever the cache cap is exceeded or memory pressure
 * asks to evict.
 *
 * Every byte stored in the cache is charged to `CacheMemory` before copying (exact buffer
 * bytes plus conservative per-entry and control overhead). Dirty evictions retain their charge
 * until the native IndexedDB transaction settles, then wake the governor.
 *
 * An eviction the browser refuses space for loses nothing: the bytes belong to whichever statement
 * spilled them, a cursor opened long before included, so they stay here, readable and not
 * evictable, until a write is accepted again or their owner releases them.
 */
import { quotaRefusal } from "../storage-errors.js";
import { ownedSignal } from "../signals.js";
import { StoreClosedError, StoreCorruptionError, type DataRange } from "./contract.js";
import type { CacheMemory, EvictableCacheLike } from "./extents.js";

export const IDB_SCRATCH_CACHE_BYTES = 4 * 1024 * 1024;
export const IDB_SCRATCH_CACHE_MIN_BYTES = IDB_SCRATCH_CACHE_BYTES;
export const IDB_SCRATCH_CACHE_MAX_BYTES = 16 * 1024 * 1024;
export const IDB_SCRATCH_CACHE_ENTRIES = 256;
export const IDB_SCRATCH_ENTRY_BYTES = 256;
export const IDB_SCRATCH_CONTROL_BYTES = 2048;

/** Scales the IndexedDB scratch writeback cache ceiling with the governor cap: 4 MiB floor up to
 * 16 MiB at 256 MiB (`clamp(floor(cap / 16), 4 MiB, 16 MiB)`). */
export function idbScratchCacheBytesFor(capBytes?: number): number {
  if (capBytes === undefined || !Number.isFinite(capBytes) || capBytes <= 0) {
    return IDB_SCRATCH_CACHE_MIN_BYTES;
  }
  return Math.min(
    IDB_SCRATCH_CACHE_MAX_BYTES,
    Math.max(IDB_SCRATCH_CACHE_MIN_BYTES, Math.floor(capBytes / 16)),
  );
}

export interface IdbScratchCacheOptions {
  /** Explicit byte ceiling override (takes precedence over governor cap scaling). */
  readonly maxBytes?: number;
  /** Governor cap in bytes used to scale the cache ceiling when `maxBytes` is omitted. */
  readonly capBytes?: number;
  /** Explicit entry-count ceiling override. */
  readonly maxEntries?: number;
}

export interface ScratchCacheBacking {
  /** Writes one or more `(offset, bytes)` buffers in a single IDB transaction. */
  writeBatch(
    items: ReadonlyArray<{ readonly offset: number; readonly bytes: Uint8Array }>,
    nativeSettled: () => void,
  ): Promise<void>;
  /** Reads `target.length` bytes at `offset` directly from IDB `spill`. */
  readInto(offset: number, target: Uint8Array): Promise<void>;
  /** Current durable end of IDB `spill` (opens lazily if needed). */
  idbEnd(): Promise<number>;
  /** Clears `ranges` from IDB `spill`. */
  release(ranges: readonly DataRange[]): Promise<void>;
  /** Truncates IDB `spill` at `size`. */
  truncate(size: number): Promise<void>;
  /** Drops lazy ByteStore boundary state in IDB. */
  disposeBacking(): Promise<void>;
}

interface Entry {
  readonly offset: number;
  bytes: Uint8Array;
  dirty: boolean;
  inIdb: boolean;
  touched: number;
  pins: number;
  retired: boolean;
}

export class IdbScratchCache implements EvictableCacheLike {
  readonly #memory: CacheMemory;
  readonly #maxBytes: number;
  readonly #maxEntries: number;
  #entries: Map<number, Entry> | null = null;
  #lastRead: Entry | null = null;
  #bytes = 0;
  #detached = 0;
  #logicalEnd = 0;
  /** Starts true so startup `sweep()` (`truncate(0)`) clears leftover records from a prior owner. */
  #hasIdbData = true;
  #idbEndKnown = false;
  #idbEnd = 0;
  #maxCachedEnd = 0;
  #retiring = false;
  #unregistered = false;
  #queue: Promise<unknown> = Promise.resolve();
  #failure: Error | null = null;
  #evicting = false;
  /** The last write of dirty bytes was refused for space: only clean entries can go. */
  #refused = false;
  #closed = false;
  readonly #onLost: () => void;

  constructor(
    readonly backing: ScratchCacheBacking,
    register: (cache: EvictableCacheLike) => CacheMemory,
    readonly guard: () => void,
    readonly signal: AbortSignal,
    options?: IdbScratchCacheOptions,
  ) {
    this.#memory = register(this);
    const memoryCap = (this.#memory as CacheMemory & { readonly capBytes?: unknown }).capBytes;
    const resolvedCap =
      options?.capBytes ??
      (typeof memoryCap === "number" && Number.isFinite(memoryCap) && memoryCap > 0
        ? memoryCap
        : undefined);
    if (options?.maxBytes !== undefined) {
      if (!Number.isSafeInteger(options.maxBytes) || options.maxBytes <= 0) {
        throw new RangeError("Scratch cache maxBytes must be a positive safe integer");
      }
      this.#maxBytes = options.maxBytes;
    } else {
      this.#maxBytes = idbScratchCacheBytesFor(resolvedCap);
    }
    if (options?.maxEntries !== undefined) {
      if (!Number.isSafeInteger(options.maxEntries) || options.maxEntries <= 0) {
        throw new RangeError("Scratch cache maxEntries must be a positive safe integer");
      }
      this.#maxEntries = options.maxEntries;
    } else {
      this.#maxEntries = Math.max(
        IDB_SCRATCH_CACHE_ENTRIES,
        Math.round((this.#maxBytes / IDB_SCRATCH_CACHE_BYTES) * IDB_SCRATCH_CACHE_ENTRIES),
      );
    }
    this.#onLost = () => {
      this.#closeSync();
    };
    if (signal.aborted) this.#onLost();
    else ownedSignal(signal).addEventListener("abort", this.#onLost, { once: true });
  }

  get maxBytes(): number {
    return this.#maxBytes;
  }

  get maxEntries(): number {
    return this.#maxEntries;
  }

  get residentBytes(): number {
    return this.#bytes;
  }

  get residentEntries(): number {
    return (this.#entries?.size ?? 0) + this.#detached;
  }

  get evictableBytes(): number {
    if (this.#closed || this.#evicting) return 0;
    if (!this.#refused) return this.#bytes;
    let clean = 0;
    for (const entry of this.#entries?.values() ?? [])
      if (!entry.dirty) clean += entry.bytes.byteLength + IDB_SCRATCH_ENTRY_BYTES;
    return clean;
  }

  get oldestUnusedAt(): number | undefined {
    return this.#entries?.values().next().value?.touched;
  }

  #live(): void {
    this.guard();
    if (this.#closed) throw new StoreClosedError("Scratch cache closed");
  }

  #serial<T>(work: () => Promise<T>, retry = false, sticky = false): Promise<T> {
    const run = this.#queue.then(async () => {
      this.#live();
      if (!retry && this.#failure !== null) throw this.#failure;
      try {
        return await work();
      } catch (error) {
        if (sticky && !this.#closed) {
          this.#failure = error instanceof Error ? error : new Error(String(error));
        }
        throw error;
      }
    });
    this.#queue = run.catch(() => undefined);
    return run;
  }

  #oldest(): Entry | undefined {
    if (!this.#refused) return this.#entries?.values().next().value;
    for (const entry of this.#entries?.values() ?? []) if (!entry.dirty) return entry;
    return undefined;
  }

  #touch(entry: Entry): void {
    this.#entries?.delete(entry.offset);
    this.#entries?.set(entry.offset, entry);
    entry.touched = performance.now();
  }

  #finishMemory(): void {
    if (this.#retiring && this.#bytes === 0 && !this.#unregistered) {
      this.#unregistered = true;
      this.#memory.unregister?.();
    }
  }

  #releaseEntry(entry: Entry): void {
    let released = entry.bytes.byteLength + IDB_SCRATCH_ENTRY_BYTES;
    this.#bytes -= released;
    if (this.#bytes === IDB_SCRATCH_CONTROL_BYTES) {
      released += IDB_SCRATCH_CONTROL_BYTES;
      this.#bytes = 0;
    }
    this.#memory.release(released);
    this.#finishMemory();
  }

  #retire(entry: Entry): void {
    if (entry.retired) return;
    entry.retired = true;
    if (this.#lastRead === entry) this.#lastRead = null;
    if (entry.pins === 0) this.#releaseEntry(entry);
    else this.#detached++;
  }

  #remove(entry: Entry): void {
    const entries = this.#entries;
    if (entries?.get(entry.offset) !== entry) return;
    entries.delete(entry.offset);
    if (entries.size === 0) {
      this.#entries = null;
      this.#maxCachedEnd = 0;
    }
    this.#retire(entry);
  }

  #discard(): void {
    const entries = this.#entries;
    this.#entries = null;
    this.#lastRead = null;
    this.#maxCachedEnd = 0;
    if (entries !== null) for (const entry of entries.values()) this.#retire(entry);
  }

  #closeSync(): void {
    if (this.#closed) return;
    this.#closed = true;
    ownedSignal(this.signal).removeEventListener("abort", this.#onLost);
    this.#retiring = true;
    this.#discard();
    this.#finishMemory();
  }

  async #flushEntries(entries: readonly Entry[]): Promise<void> {
    const dirty: Entry[] = [];
    for (const entry of entries) if (entry.dirty) dirty.push(entry);
    if (dirty.length === 0) return;
    const items: Array<{ readonly offset: number; readonly bytes: Uint8Array }> = [];
    let maxEnd = this.#idbEnd;
    for (const entry of dirty) {
      entry.pins++;
      items.push({ offset: entry.offset, bytes: entry.bytes });
      const end = entry.offset + entry.bytes.byteLength;
      if (end > maxEnd) maxEnd = end;
    }
    let held = true;
    const settled = () => {
      if (!held) return;
      held = false;
      for (const entry of dirty) {
        entry.pins--;
        if (entry.retired && entry.pins === 0) {
          this.#detached--;
          this.#releaseEntry(entry);
        }
      }
    };
    try {
      await this.backing.writeBatch(items, settled);
    } catch (error) {
      if (quotaRefusal(error) !== null) this.#refused = true;
      throw error;
    }
    this.#refused = false;
    this.#live();
    this.#hasIdbData = true;
    this.#idbEnd = maxEnd;
    for (const entry of dirty) {
      entry.dirty = false;
      entry.inIdb = true;
    }
  }

  /** Returns synchronously freed bytes. Dirty victims flush asynchronously in one batch. */
  evict(bytes: number): number {
    if (this.#closed || this.#evicting || this.#failure !== null || bytes <= 0) return 0;
    const entry = this.#oldest();
    if (entry === undefined) return 0;
    if (!entry.dirty) {
      let freed = 0;
      while (freed < bytes) {
        const next = this.#oldest();
        if (next === undefined || next.dirty) break;
        const before = this.#bytes;
        this.#remove(next);
        freed += before - this.#bytes;
      }
      return freed;
    }
    this.#evicting = true;
    void this.#serial(
      async () => {
        const victims: Entry[] = [];
        let planned = 0;
        if (this.#entries !== null) {
          for (const candidate of this.#entries.values()) {
            victims.push(candidate);
            planned += candidate.bytes.byteLength + IDB_SCRATCH_ENTRY_BYTES;
            if (planned >= bytes) break;
          }
        }
        if (victims.length > 0) {
          try {
            await this.#flushEntries(victims);
          } catch (error) {
            if (quotaRefusal(error) === null) throw error;
            return;
          }
          for (const victim of victims) this.#remove(victim);
        }
      },
      false,
      true,
    ).then(
      () => {
        this.#evicting = false;
        this.#memory.release(0);
      },
      () => {
        this.#evicting = false;
        this.#discard();
        this.#memory.release(0);
      },
    );
    return 0;
  }

  #recomputeEnds(): void {
    let maxEnd = 0;
    if (this.#entries !== null) {
      for (const entry of this.#entries.values()) {
        const end = entry.offset + entry.bytes.byteLength;
        if (end > maxEnd) maxEnd = end;
      }
    }
    this.#maxCachedEnd = maxEnd;
    this.#logicalEnd = Math.max(maxEnd, this.#hasIdbData ? this.#idbEnd : 0);
  }

  async #ensureIdbEnd(): Promise<number> {
    if (!this.#hasIdbData) return 0;
    if (!this.#idbEndKnown) {
      const idbEnd = await this.backing.idbEnd();
      this.#live();
      this.#idbEnd = idbEnd;
      this.#idbEndKnown = true;
      if (this.#idbEnd === 0) this.#hasIdbData = false;
      if (this.#idbEnd > this.#logicalEnd) this.#logicalEnd = this.#idbEnd;
    }
    return this.#idbEnd;
  }

  async write(offset: number, bytes: Uint8Array): Promise<void> {
    if (offset % 4096 !== 0 || offset < 0) throw new RangeError("Unaligned scratch extent");
    this.#live();
    if (bytes.length === 0) return;
    // Copy caller bytes immediately if we might queue behind async work; or wait on serial first?
    // Caller owns `bytes` until `write()` settles (contract.ts), so reading inside `#serial` is safe.
    await this.#serial(async () => {
      const end = offset + bytes.length;

      // Fast path: exact overwrite of an existing cached extent with identical length.
      const exact = this.#entries?.get(offset);
      if (exact?.bytes.byteLength === bytes.length && exact.pins === 0) {
        exact.bytes.set(bytes);
        exact.dirty = true;
        this.#touch(exact);
        if (end > this.#logicalEnd) this.#logicalEnd = end;
        return;
      }

      // Collect overlapping cached entries. Only straddling entries flush before insertion;
      // covered entries stay intact until the replacement succeeds (either in cache or IDB).
      const covered: Entry[] = [];
      if (this.#entries !== null && offset < this.#maxCachedEnd) {
        const straddling: Entry[] = [];
        for (const entry of this.#entries.values()) {
          const eStart = entry.offset;
          const eEnd = eStart + entry.bytes.byteLength;
          if (eEnd <= offset || eStart >= end) continue;
          if (eStart >= offset && eEnd <= end) covered.push(entry);
          else straddling.push(entry);
        }
        if (straddling.length > 0) {
          await this.#flushEntries(straddling);
          for (const entry of straddling) this.#remove(entry);
        }
      }

      const cost = bytes.length + IDB_SCRATCH_ENTRY_BYTES;
      const canFitCap = cost + IDB_SCRATCH_CONTROL_BYTES <= this.#maxBytes;
      if (canFitCap) {
        const coveredSet = covered.length > 0 ? new Set(covered) : null;
        let coveredReleasableCount = 0;
        let coveredReleasableBytes = 0;
        for (const entry of covered) {
          if (!entry.retired && entry.pins === 0) {
            coveredReleasableCount++;
            coveredReleasableBytes += entry.bytes.byteLength + IDB_SCRATCH_ENTRY_BYTES;
          }
        }
        // Evict oldest non-covered entries in one batch until the new entry fits the cache cap.
        const toFlush: Entry[] = [];
        const toRemove: Entry[] = [];
        let projectedEntries = this.residentEntries - coveredReleasableCount;
        let projectedBytes = this.#bytes - coveredReleasableBytes;
        if (projectedBytes === IDB_SCRATCH_CONTROL_BYTES) projectedBytes = 0;
        if (this.#entries !== null) {
          for (const victim of this.#entries.values()) {
            if (coveredSet?.has(victim)) continue;
            const needControl = projectedBytes === 0 ? IDB_SCRATCH_CONTROL_BYTES : 0;
            if (
              projectedEntries < this.#maxEntries &&
              projectedBytes + cost + needControl <= this.#maxBytes
            )
              break;
            toRemove.push(victim);
            if (victim.dirty) toFlush.push(victim);
            projectedEntries--;
            projectedBytes -= victim.bytes.byteLength + IDB_SCRATCH_ENTRY_BYTES;
            if (projectedBytes === IDB_SCRATCH_CONTROL_BYTES) projectedBytes = 0;
          }
        }
        if (toFlush.length > 0) await this.#flushEntries(toFlush);
        for (const victim of toRemove) this.#remove(victim);

        // Recompute net memory delta accounting for covered entries being replaced atomically.
        let releasableCount = 0;
        let releasableBytes = 0;
        const activeCovered: Entry[] = [];
        for (const entry of covered) {
          if (this.#entries?.get(entry.offset) !== entry) continue;
          activeCovered.push(entry);
          if (entry.pins === 0) {
            releasableCount++;
            releasableBytes += entry.bytes.byteLength + IDB_SCRATCH_ENTRY_BYTES;
          }
        }
        const entriesAfter = this.residentEntries - releasableCount;
        const hadControl = this.#bytes > 0;
        const bytesAfter =
          (hadControl ? this.#bytes - releasableBytes : IDB_SCRATCH_CONTROL_BYTES) + cost;
        const delta = bytesAfter - this.#bytes;
        if (
          entriesAfter < this.#maxEntries &&
          bytesAfter <= this.#maxBytes &&
          (delta <= 0 || this.#memory.charge(delta))
        ) {
          let owned: Uint8Array;
          try {
            owned = new Uint8Array(bytes.length);
          } catch (error) {
            if (delta > 0) this.#memory.release(delta);
            throw error;
          }
          owned.set(bytes);
          for (const entry of activeCovered) {
            this.#entries?.delete(entry.offset);
            if (this.#lastRead === entry) this.#lastRead = null;
            entry.retired = true;
            if (entry.pins > 0) this.#detached++;
          }
          this.#entries ??= new Map();
          const created: Entry = {
            offset,
            bytes: owned,
            dirty: true,
            inIdb: false,
            touched: performance.now(),
            pins: 0,
            retired: false,
          };
          this.#entries.set(offset, created);
          this.#bytes = bytesAfter;
          if (delta < 0) this.#memory.release(-delta);
          if (end > this.#maxCachedEnd) this.#maxCachedEnd = end;
          if (end > this.#logicalEnd) this.#logicalEnd = end;
          return;
        }
      }

      // Direct write-through to IDB (too large for cache or governor refused charge).
      await this.backing.writeBatch([{ offset, bytes }], () => undefined);
      this.#live();
      for (const entry of covered) this.#remove(entry);
      this.#hasIdbData = true;
      if (end > this.#idbEnd) this.#idbEnd = end;
      if (end > this.#logicalEnd) this.#logicalEnd = end;
    });
  }

  async readInto(offset: number, target: Uint8Array): Promise<void> {
    this.#live();
    await this.#serial(async () => {
      const length = target.length;
      const end = offset + length;
      const idbEnd = this.#hasIdbData ? await this.#ensureIdbEnd() : 0;
      const logicalEnd = Math.max(this.#logicalEnd, idbEnd);
      if (offset < 0 || end > logicalEnd)
        throw new StoreCorruptionError("Read outside the scratch space");
      if (length === 0) return;

      // Fast path 1: last-read entry covers `[offset, end)` (sequential chunk reads).
      const last = this.#lastRead;
      if (
        last !== null &&
        !last.retired &&
        last.offset <= offset &&
        last.offset + last.bytes.byteLength >= end
      ) {
        target.set(last.bytes.subarray(offset - last.offset, end - last.offset));
        this.#touch(last);
        return;
      }

      // Fast path 2: exact offset match in cache.
      const exact = this.#entries?.get(offset);
      if (exact !== undefined && exact.bytes.byteLength >= length) {
        target.set(exact.bytes.subarray(0, length));
        this.#touch(exact);
        this.#lastRead = exact;
        return;
      }

      // Fast path 3: any single cached entry covers `[offset, end)`.
      if (this.#entries !== null && offset < this.#maxCachedEnd) {
        for (const entry of this.#entries.values()) {
          if (entry.offset <= offset && entry.offset + entry.bytes.byteLength >= end) {
            target.set(entry.bytes.subarray(offset - entry.offset, end - entry.offset));
            this.#touch(entry);
            this.#lastRead = entry;
            return;
          }
        }
      }

      // General path: fill from IDB if any IDB data exists below `end`, then overlay cached entries.
      if (this.#hasIdbData && offset < idbEnd) {
        const readEnd = Math.min(end, idbEnd);
        const readLen = readEnd - offset;
        if (readLen === length) {
          await this.backing.readInto(offset, target);
        } else {
          target.fill(0, readLen);
          await this.backing.readInto(offset, target.subarray(0, readLen));
        }
        this.#live();
      } else {
        target.fill(0);
      }

      if (this.#entries !== null && offset < this.#maxCachedEnd) {
        const touched: Entry[] = [];
        for (const entry of this.#entries.values()) {
          const eStart = entry.offset;
          const eEnd = eStart + entry.bytes.byteLength;
          if (eEnd <= offset || eStart >= end) continue;
          const lo = Math.max(offset, eStart);
          const hi = Math.min(end, eEnd);
          target.set(entry.bytes.subarray(lo - eStart, hi - eStart), lo - offset);
          touched.push(entry);
        }
        for (const entry of touched) this.#touch(entry);
      }
    });
  }

  async release(ranges: readonly DataRange[]): Promise<void> {
    this.#live();
    if (ranges.length === 0) return;
    await this.#serial(async () => {
      const idbRanges: DataRange[] = [];
      const idbEnd = this.#hasIdbData ? await this.#ensureIdbEnd() : 0;
      const toRemove = new Set<Entry>();
      const straddling = new Set<Entry>();
      if (this.#entries !== null) {
        for (const range of ranges) {
          const rStart = range.offset;
          const rEnd = rStart + range.length;
          if (rEnd <= rStart || rStart >= this.#maxCachedEnd) continue;
          for (const entry of this.#entries.values()) {
            const eStart = entry.offset;
            const eEnd = eStart + entry.bytes.byteLength;
            if (eEnd <= rStart || eStart >= rEnd) continue;
            if (eStart >= rStart && eEnd <= rEnd) toRemove.add(entry);
            else straddling.add(entry);
          }
        }
        for (const entry of toRemove) straddling.delete(entry);
        if (straddling.size > 0) {
          const flushList = [...straddling];
          await this.#flushEntries(flushList);
          for (const entry of flushList) this.#remove(entry);
        }
      }
      for (const range of ranges) {
        const rStart = range.offset;
        const rEnd = rStart + range.length;
        if (rEnd <= rStart) continue;
        if (this.#hasIdbData && rStart < Math.max(idbEnd, this.#idbEnd)) {
          idbRanges.push(range);
        }
      }
      if (idbRanges.length > 0) {
        await this.backing.release(idbRanges);
        this.#live();
        const nextEnd = await this.backing.idbEnd();
        this.#live();
        this.#idbEnd = nextEnd;
        this.#idbEndKnown = true;
        if (this.#idbEnd === 0) this.#hasIdbData = false;
      }
      for (const entry of toRemove) this.#remove(entry);
      this.#refused = false; // Space came back: a write may be asked again.
      this.#recomputeEnds();
    });
  }

  async truncate(size: number): Promise<void> {
    this.#live();
    await this.#serial(
      async () => {
        if (size <= 0) {
          this.#discard();
          if (this.#hasIdbData || this.#failure !== null) {
            await this.backing.truncate(0);
            this.#live();
            this.#idbEnd = 0;
            this.#idbEndKnown = true;
            this.#hasIdbData = false;
          }
          this.#recomputeEnds();
          this.#failure = null;
          this.#refused = false;
          return;
        }
        const toRemove: Entry[] = [];
        if (this.#entries !== null && size < this.#maxCachedEnd) {
          const straddling: Entry[] = [];
          for (const entry of this.#entries.values()) {
            const eStart = entry.offset;
            const eEnd = eStart + entry.bytes.byteLength;
            if (eStart >= size) toRemove.push(entry);
            else if (eEnd > size) straddling.push(entry);
          }
          if (straddling.length > 0) {
            await this.#flushEntries(straddling);
            for (const entry of straddling) this.#remove(entry);
          }
        }
        if (this.#hasIdbData) {
          await this.backing.truncate(size);
          this.#live();
          const nextEnd = await this.backing.idbEnd();
          this.#live();
          this.#idbEnd = nextEnd;
          this.#idbEndKnown = true;
          if (this.#idbEnd === 0) this.#hasIdbData = false;
        }
        for (const entry of toRemove) this.#remove(entry);
        this.#recomputeEnds();
      },
      size <= 0,
      size <= 0,
    );
  }

  async dispose(): Promise<void> {
    const run = this.#queue.then(async () => {
      this.#discard();
      await this.backing.disposeBacking();
      if (this.#hasIdbData) this.#idbEndKnown = false;
    });
    this.#queue = run.catch(() => undefined);
    await run;
  }
}
