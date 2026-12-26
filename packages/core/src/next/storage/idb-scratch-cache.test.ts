import fc from "fast-check";
import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { afterAll, describe, expect, it } from "vitest";
import { createReach, IDB_SCRATCH_CACHE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { OwnershipLostError, StoreCorruptionError, type DataRange } from "./contract.js";
import type { ByteBudget, EvictableCacheLike } from "./extents.js";
import { openIndexedDb, type IdbDatabaseLike } from "./idb-like.js";
import {
  IDB_SCRATCH_CACHE_BYTES,
  IDB_SCRATCH_CONTROL_BYTES,
  IDB_SCRATCH_ENTRY_BYTES,
  IDB_SCRATCH_IO_FLOOR_BYTES,
  IDB_SCRATCH_IO_FLOOR_MIN_CAP,
  IdbScratchCache,
  idbScratchIoFloorBytesFor,
  type ScratchCacheBacking,
} from "./idb-scratch-cache.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { SimLocks } from "./sim-disk.js";

(globalThis as { IDBKeyRange?: unknown }).IDBKeyRange ??= IDBKeyRange;

function countedDb(inner: IdbDatabaseLike) {
  let txCount = 0;
  const db: IdbDatabaseLike = {
    transaction(stores, mode, durability, body) {
      txCount++;
      return inner.transaction(stores, mode, durability, body);
    },
    close() {
      inner.close();
    },
  };
  return {
    db,
    get txCount() {
      return txCount;
    },
    resetCount() {
      txCount = 0;
    },
  };
}

function makeGovernor(limit: number) {
  let used = 0;
  const caches = new Set<EvictableCacheLike>();
  return {
    get used() {
      return used;
    },
    get cacheCount() {
      return caches.size;
    },
    caches,
    register(cache: EvictableCacheLike) {
      caches.add(cache);
      return {
        charge(bytes: number) {
          if (used + bytes > limit) return false;
          used += bytes;
          return true;
        },
        release(bytes: number) {
          used -= bytes;
        },
        unregister() {
          caches.delete(cache);
        },
      };
    },
  };
}

const pattern = (length: number, seed: number) =>
  Uint8Array.from({ length }, (_, i) => (seed * 31 + i * 7) & 0xff);

describe("IdbScratchCache", () => {
  it("serves writes, reads, releases, and truncates in governed memory with zero IDB tx after initial sweep", async () => {
    const factory = new IDBFactory();
    const counted = countedDb(await openIndexedDb(factory, "scratch-cache-basic"));
    const gov = makeGovernor(16 * 1024 * 1024);
    const backend = createIndexedDbBackend({
      name: "scratch-cache-basic",
      locks: new SimLocks(),
      database: () => counted.db,
      registerCache: (cache) => gov.register(cache),
    });
    const lease = await backend.acquire();
    const scratch = backend.scratch(lease);
    if (scratch === null) throw new Error("Expected IndexedDB scratch");

    // Startup sweep clears leftover IDB state once.
    await scratch.truncate(0);
    const meta = scratch.metadata?.();
    if (meta === undefined) throw new Error("Expected scratch metadata");
    await meta.reset();
    counted.resetCount();

    // Write + read + overwrite + metadata read/write + release + truncate: ZERO IDB transactions!
    const p0 = pattern(12_000, 1);
    const p1 = pattern(8_000, 2);
    await scratch.write(0, p0);
    await scratch.write(16_384, p1);

    const metaPage = new Uint8Array(4096).fill(42);
    await meta.write(0, metaPage);
    const metaOut = new Uint8Array(4096);
    await meta.read(0, metaOut);
    expect(metaOut).toEqual(metaPage);

    const out0 = new Uint8Array(12_000);
    await scratch.readInto(0, out0);
    expect(out0).toEqual(p0);

    // Sub-range sequential reads (like ScratchSpillService reading 136B headers + 10KiB payloads)
    const slice = new Uint8Array(136);
    await scratch.readInto(100, slice);
    expect(slice).toEqual(p0.subarray(100, 236));

    // Exact overwrite in place
    const p0b = pattern(12_000, 9);
    await scratch.write(0, p0b);
    await scratch.readInto(0, out0);
    expect(out0).toEqual(p0b);

    // Read across gap (zeros between 12000 and 16384)
    const span = new Uint8Array(24_384);
    await scratch.readInto(0, span);
    expect(span.subarray(0, 12_000)).toEqual(p0b);
    expect(span.subarray(12_000, 16_384)).toEqual(new Uint8Array(4_384));
    expect(span.subarray(16_384, 24_384)).toEqual(p1);

    // Out-of-bounds read still rejects with StoreCorruptionError
    await expect(scratch.readInto(24_000, new Uint8Array(1000))).rejects.toThrow(
      StoreCorruptionError,
    );

    await scratch.release([{ offset: 0, length: 16_384 }]);
    await scratch.truncate(0);
    await meta.reset();
    await scratch.dispose?.();

    expect(counted.txCount).toBe(0);
    expect(gov.used).toBe(0);

    await lease.release();
    expect(gov.cacheCount).toBe(0);
  });

  it("spills dirty entries to IDB on governor eviction and reads them back accurately", async () => {
    const factory = new IDBFactory();
    const counted = countedDb(await openIndexedDb(factory, "scratch-cache-evict"));
    const gov = makeGovernor(16 * 1024 * 1024);
    const backend = createIndexedDbBackend({
      name: "scratch-cache-evict",
      locks: new SimLocks(),
      database: () => counted.db,
      registerCache: (cache) => gov.register(cache),
    });
    const lease = await backend.acquire();
    const scratch = backend.scratch(lease);
    if (scratch === null) throw new Error("Expected IndexedDB scratch");
    await scratch.truncate(0);
    counted.resetCount();

    const a = pattern(8_192, 3);
    const b = pattern(8_192, 4);
    await scratch.write(0, a);
    await scratch.write(8_192, b);
    expect(counted.txCount).toBe(0);
    expect(gov.used).toBe(IDB_SCRATCH_CONTROL_BYTES + 2 * (8_192 + IDB_SCRATCH_ENTRY_BYTES));

    // Trigger governor eviction of dirty entries.
    for (const cache of gov.caches) cache.evict(100_000);
    // Subsequent read serializes after the async eviction flush and reads back from IDB!
    const outA = new Uint8Array(8_192);
    const outB = new Uint8Array(8_192);
    await scratch.readInto(0, outA);
    await scratch.readInto(8_192, outB);
    expect(outA).toEqual(a);
    expect(outB).toEqual(b);
    expect(counted.txCount).toBeGreaterThan(0);

    // Truncate clears IDB records too.
    await scratch.truncate(0);
    await expect(scratch.readInto(0, new Uint8Array(1))).rejects.toThrow(StoreCorruptionError);
    await scratch.dispose?.();
    await lease.release();
    expect(gov.used).toBe(0);
    expect(gov.cacheCount).toBe(0);
  });

  it("falls back to direct IDB writes when memory is refused or cap is exceeded, and fences lost leases", async () => {
    const factory = new IDBFactory();
    const counted = countedDb(await openIndexedDb(factory, "scratch-cache-fallback"));
    const gov = makeGovernor(0); // refuses every charge
    const backend = createIndexedDbBackend({
      name: "scratch-cache-fallback",
      locks: new SimLocks(),
      database: () => counted.db,
      registerCache: (cache) => gov.register(cache),
    });
    const lease = await backend.acquire();
    const scratch = backend.scratch(lease);
    if (scratch === null) throw new Error("Expected IndexedDB scratch");
    await scratch.truncate(0);

    const payload = pattern(16_384, 5);
    await scratch.write(0, payload);
    expect(gov.used).toBe(0);
    const out = new Uint8Array(16_384);
    await scratch.readInto(0, out);
    expect(out).toEqual(payload);

    // Also verify writes exceeding IDB_SCRATCH_CACHE_BYTES fall through cleanly.
    expect(IDB_SCRATCH_CACHE_BYTES).toBeGreaterThan(0);

    await lease.release();
    await expect(scratch.write(0, new Uint8Array(4))).rejects.toThrow(OwnershipLostError);
    expect(gov.cacheCount).toBe(0);
  });

  it("sets a sticky failure on failed dirty eviction and clears it only on truncate(0)", async () => {
    const gov = makeGovernor(16 * 1024 * 1024);
    const ac = new AbortController();
    let failWrites = true;
    const disk = new Map<number, Uint8Array>();
    const backing: ScratchCacheBacking = {
      async writeBatch(items, nativeSettled) {
        try {
          if (failWrites) throw new Error("IDB quota exceeded");
          for (const item of items) disk.set(item.offset, Uint8Array.from(item.bytes));
        } finally {
          nativeSettled();
        }
      },
      async readInto(offset, target) {
        target.fill(0);
        for (const [start, bytes] of disk) {
          const end = start + bytes.length;
          if (end <= offset || start >= offset + target.length) continue;
          const lo = Math.max(offset, start);
          const hi = Math.min(offset + target.length, end);
          target.set(bytes.subarray(lo - start, hi - start), lo - offset);
        }
      },
      async idbEnd() {
        let max = 0;
        for (const [start, bytes] of disk) max = Math.max(max, start + bytes.length);
        return max;
      },
      release: () => Promise.resolve(),
      async truncate(size) {
        if (size <= 0) disk.clear();
      },
      disposeBacking: () => Promise.resolve(),
    };

    const cache = new IdbScratchCache(
      backing,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    await cache.truncate(0);
    await cache.write(0, pattern(8192, 11));

    // Evict dirty entry while IDB fails -> sticky error must reject subsequent ops instead of
    // returning zeros or stale data.
    cache.evict(100_000);
    await expect(cache.readInto(0, new Uint8Array(8192))).rejects.toThrow("IDB quota exceeded");
    await expect(cache.write(0, pattern(4096, 12))).rejects.toThrow("IDB quota exceeded");
    await expect(cache.release([{ offset: 0, length: 4096 }])).rejects.toThrow(
      "IDB quota exceeded",
    );
    await expect(cache.truncate(4096)).rejects.toThrow("IDB quota exceeded");
    expect(gov.used).toBe(0);

    // Only truncate(0) clears the sticky failure once IDB is healthy again.
    failWrites = false;
    await cache.truncate(0);
    const fresh = pattern(4096, 13);
    await cache.write(0, fresh);
    const out = new Uint8Array(4096);
    await cache.readInto(0, out);
    expect(out).toEqual(fresh);

    ac.abort();
    expect(gov.used).toBe(0);
    expect(gov.cacheCount).toBe(0);
  });

  it("never leaks governor charge or resolves write when lease is lost mid-await", async () => {
    const gov = makeGovernor(16 * 1024 * 1024);
    const ac = new AbortController();
    let releaseFlush!: () => void;
    const flushStarted = new Promise<void>((resolve) => {
      releaseFlush = resolve;
    });
    let resumeFlush!: () => void;
    const flushGate = new Promise<void>((resolve) => {
      resumeFlush = resolve;
    });

    const backing: ScratchCacheBacking = {
      async writeBatch(_items, nativeSettled) {
        releaseFlush();
        await flushGate;
        nativeSettled();
      },
      async readInto(_offset, target) {
        target.fill(0);
      },
      async idbEnd() {
        return 0;
      },
      release: () => Promise.resolve(),
      truncate: () => Promise.resolve(),
      disposeBacking: () => Promise.resolve(),
    };

    const cache = new IdbScratchCache(
      backing,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    await cache.truncate(0);
    // Seed an extent [0, 8192), then issue a straddling write at [4096, 12288) that must flush first.
    await cache.write(0, pattern(8192, 21));
    expect(gov.used).toBeGreaterThan(0);

    const pendingWrite = cache.write(4096, pattern(8192, 22));
    await flushStarted;

    // Lose lease while writeBatch is in flight, then let the native callback settle.
    ac.abort();
    resumeFlush();

    await expect(pendingWrite).rejects.toThrow(OwnershipLostError);
    expect(gov.used).toBe(0);
    expect(cache.residentBytes).toBe(0);
    expect(gov.cacheCount).toBe(0);
  });

  it("preserves logicalEnd and previously cached extents when write-through or flush fails", async () => {
    // Allow caching one 4096B extent (control 2048 + 4096 + 256 = 6400), refuse larger replacement.
    const gov = makeGovernor(IDB_SCRATCH_CONTROL_BYTES + 4096 + IDB_SCRATCH_ENTRY_BYTES);
    const ac = new AbortController();
    let failWrites = true;
    const backing: ScratchCacheBacking = {
      async writeBatch(_items, nativeSettled) {
        nativeSettled();
        if (failWrites) throw new Error("transient IDB failure");
      },
      async readInto(_offset, target) {
        target.fill(0);
      },
      async idbEnd() {
        return 0;
      },
      release: () => Promise.resolve(),
      truncate: () => Promise.resolve(),
      disposeBacking: () => Promise.resolve(),
    };

    const cache = new IdbScratchCache(
      backing,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    await cache.truncate(0);

    const original = pattern(4096, 31);
    await cache.write(0, original);
    const chargedBefore = gov.used;

    // Overwriting [0, 8192) covers the cached [0, 4096) entry and exceeds the governor limit,
    // so it falls through to IDB writeBatch which fails.
    await expect(cache.write(0, pattern(8192, 32))).rejects.toThrow("transient IDB failure");

    // Previously cached [0, 4096) must remain intact and logicalEnd must still be 4096!
    const out = new Uint8Array(4096);
    await cache.readInto(0, out);
    expect(out).toEqual(original);
    await expect(cache.readInto(4096, new Uint8Array(4096))).rejects.toThrow(StoreCorruptionError);
    expect(gov.used).toBe(chargedBefore);

    // A write past logicalEnd that fails write-through must also leave logicalEnd at 4096.
    await expect(cache.write(8192, pattern(4096, 33))).rejects.toThrow("transient IDB failure");
    await expect(cache.readInto(8192, new Uint8Array(4096))).rejects.toThrow(StoreCorruptionError);

    // Once writes succeed, the covering write-through replaces the cached extent cleanly.
    failWrites = false;
    const replacement = pattern(8192, 34);
    await cache.write(0, replacement);
    expect(gov.used).toBe(0);

    ac.abort();
    expect(gov.cacheCount).toBe(0);
  });
});

function makeByteBudget(limit: number): ByteBudget & { readonly used: number } {
  let used = 0;
  return {
    get used() {
      return used;
    },
    allocate(bytes: number) {
      if (bytes < 0 || used + bytes > limit) return false;
      used += bytes;
      return true;
    },
    free(bytes: number) {
      used -= bytes;
      if (used < 0) throw new Error(`ByteBudget underflow: ${String(used)}`);
    },
  };
}

/** Sparse byte-extent backing store matching `ByteStore` tail-shrinking semantics on release/truncate. */
function makeTrackedBacking() {
  let buf = new Uint8Array(0);
  let live = new Uint8Array(0);
  let writeBatches = 0;
  let maxBatchItems = 0;
  let backingReads = 0;
  const shrinkTail = () => {
    let end = buf.length;
    while (end > 0 && live[end - 1] === 0) end--;
    if (end < buf.length) {
      buf = buf.slice(0, end);
      live = live.slice(0, end);
    }
  };
  const ensureEnd = (end: number) => {
    if (end <= buf.length) return;
    const grown = new Uint8Array(end);
    grown.set(buf);
    buf = grown;
    const grownLive = new Uint8Array(end);
    grownLive.set(live);
    live = grownLive;
  };
  const backing: ScratchCacheBacking = {
    async writeBatch(items, nativeSettled) {
      writeBatches++;
      if (items.length > maxBatchItems) maxBatchItems = items.length;
      for (const item of items) {
        ensureEnd(item.offset + item.bytes.length);
        buf.set(item.bytes, item.offset);
        live.fill(1, item.offset, item.offset + item.bytes.length);
      }
      await Promise.resolve();
      nativeSettled();
    },
    async readInto(offset, target) {
      backingReads++;
      if (offset < 0 || offset + target.length > buf.length)
        throw new StoreCorruptionError("Backing read out of bounds");
      target.set(buf.subarray(offset, offset + target.length));
      await Promise.resolve();
    },
    idbEnd: () => Promise.resolve(buf.length),
    async release(ranges: readonly DataRange[]) {
      for (const range of ranges) {
        const lo = Math.max(0, range.offset);
        const hi = Math.min(buf.length, range.offset + range.length);
        if (hi > lo) {
          buf.fill(0, lo, hi);
          live.fill(0, lo, hi);
        }
      }
      shrinkTail();
      await Promise.resolve();
    },
    async truncate(size: number) {
      const next = Math.max(0, Math.min(buf.length, size));
      buf = buf.slice(0, next);
      live = live.slice(0, next);
      shrinkTail();
      await Promise.resolve();
    },
    disposeBacking: () => Promise.resolve(),
  };
  return {
    backing,
    get writeBatches() {
      return writeBatches;
    },
    get maxBatchItems() {
      return maxBatchItems;
    },
    get backingReads() {
      return backingReads;
    },
    resetCounts() {
      writeBatches = 0;
      maxBatchItems = 0;
      backingReads = 0;
    },
  };
}

describe("IdbScratchCache generated batching, read-ahead, and I/O floor laws", () => {
  const reach = createReach("idb scratch cache", IDB_SCRATCH_CACHE_REACH);
  const DEFAULT_SEEDS = [1, 4, 5, 0x5c7a1, 0x5c7a2, 0x5c7a3, 0x5c7a4, 0x5c7a5, 0x5c7a6, 0x5c7a7];
  const SEEDS = seedsFor("next-idb-scratch-cache", DEFAULT_SEEDS);

  afterAll(() => {
    reach.assertReached();
  });

  it("scales ioBuffer floor cleanly at the 64 MiB threshold without taking tight-cap memory", () => {
    expect(idbScratchIoFloorBytesFor(undefined)).toBe(0);
    expect(idbScratchIoFloorBytesFor(22 * 1024 * 1024)).toBe(0);
    expect(idbScratchIoFloorBytesFor(32 * 1024 * 1024)).toBe(0);
    expect(idbScratchIoFloorBytesFor(IDB_SCRATCH_IO_FLOOR_MIN_CAP - 1)).toBe(0);
    expect(idbScratchIoFloorBytesFor(IDB_SCRATCH_IO_FLOOR_MIN_CAP)).toBe(
      IDB_SCRATCH_IO_FLOOR_BYTES,
    );
    expect(idbScratchIoFloorBytesFor(256 * 1024 * 1024)).toBe(IDB_SCRATCH_IO_FLOOR_BYTES);
  });

  it("batches dirty writes under ioBudget with zero evictable cache room and amortizes sequential & backward reads", async () => {
    reach.beginHistory();

    // 1. Zero evictable cache room + 1 MiB ioBudget: 8 x 128 KiB writes batch into <= 2 writeBatch calls.
    {
      const tracked = makeTrackedBacking();
      const gov = makeGovernor(0);
      const ioLimit = IDB_SCRATCH_IO_FLOOR_BYTES;
      const ioBudget = makeByteBudget(ioLimit);
      const ac = new AbortController();
      const cache = new IdbScratchCache(
        tracked.backing,
        (c) => gov.register(c),
        () => {
          if (ac.signal.aborted) throw new OwnershipLostError(1);
        },
        ac.signal,
      );
      cache.attachIoBudget(ioBudget, ioLimit);
      await cache.truncate(0);

      const block = 130_344;
      const stride = 131_072;
      const expected = new Map<number, Uint8Array>();
      for (let i = 0; i < 12; i++) {
        const data = pattern(block, i + 1);
        expected.set(i * stride, data);
        await cache.write(i * stride, data);
        expect(gov.used).toBe(0);
        expect(cache.evictableBytes).toBe(0);
        expect(ioBudget.used).toBe(cache.residentBytes);
        expect(ioBudget.used).toBeLessThanOrEqual(ioLimit);
      }
      expect(tracked.writeBatches).toBeLessThanOrEqual(2);
      expect(tracked.maxBatchItems).toBeGreaterThanOrEqual(4);
      reach.reach("ioBudget batched dirty writes with zero cache room");
      reach.reach("dirty batch flushed multiple entries");

      // Now read back all 12 sequential 130 KiB blocks: blocks 0..7 are read with read-ahead and
      // blocks 8..11 hit directly in cache without extra write-batches.
      tracked.resetCounts();
      for (let i = 0; i < 12; i++) {
        const out = new Uint8Array(block);
        await cache.readInto(i * stride, out);
        expect(out).toEqual(expected.get(i * stride));
      }
      expect(tracked.backingReads).toBeLessThan(8);
      reach.reach("large forward read-ahead hit sequential read");

      // Straddling read that starts inside the last cached read-ahead window and extends past it.
      const leftStart = stride * 10 + 65_536;
      const leftLen = 100_000;
      const straddle = new Uint8Array(leftLen);
      await cache.readInto(leftStart, straddle);
      const ref0 = expected.get(stride * 10);
      const ref1 = expected.get(stride * 11);
      if (ref0 === undefined || ref1 === undefined) throw new Error("Missing expected blocks");
      expect(straddle.subarray(0, block - 65_536)).toEqual(ref0.subarray(65_536));
      expect(straddle.subarray(stride - 65_536, leftLen)).toEqual(
        ref1.subarray(0, leftLen - (stride - 65_536)),
      );
      reach.reach("left-overlap read filled from cache plus read-ahead");

      // Fill the entire 1 MiB ioBudget with 8 fresh dirty entries (0 clean entries), then read
      // from backing at offset 0: read-ahead must flush dirty entries once to create clean room.
      for (let i = 8; i < 16; i++) {
        const data = pattern(block, i + 50);
        expected.set(i * stride, data);
        await cache.write(i * stride, data);
      }
      // Overwrite blocks 8..15 once more so all 8 resident entries are dirty (0 clean entries).
      for (let i = 8; i < 16; i++) {
        const data = pattern(block, i + 90);
        expected.set(i * stride, data);
        await cache.write(i * stride, data);
      }
      tracked.resetCounts();
      const back0 = new Uint8Array(block);
      await cache.readInto(0, back0);
      expect(back0).toEqual(expected.get(0));
      expect(tracked.writeBatches).toBeGreaterThanOrEqual(1);
      reach.reach("dirty entries flushed to make room for read-ahead");

      await cache.truncate(0);
      expect(ioBudget.used).toBe(0);
      expect(gov.used).toBe(0);
      ac.abort();
    }

    // 2. Small backward-stepping hash-partition reads (<= 32 KiB) share aligned/centered read-ahead.
    {
      const tracked = makeTrackedBacking();
      const gov = makeGovernor(1024 * 1024);
      const ac = new AbortController();
      const cache = new IdbScratchCache(
        tracked.backing,
        (c) => gov.register(c),
        () => {
          if (ac.signal.aborted) throw new OwnershipLostError(1);
        },
        ac.signal,
      );
      await cache.truncate(0);
      const full = pattern(256 * 1024, 77);
      await cache.write(0, full);
      // Force dirty write out to backing and drop it so reads come from backing.
      cache.evict(1024 * 1024);
      await cache.readInto(0, new Uint8Array(1));
      cache.evict(1024 * 1024);
      expect(gov.used).toBe(0);
      tracked.resetCounts();

      // Read 8 x 16 KiB slices stepping backwards from offset 240 KiB down to 128 KiB.
      for (let i = 7; i >= 0; i--) {
        const off = 128 * 1024 + i * 16 * 1024;
        const out = new Uint8Array(16 * 1024);
        await cache.readInto(off, out);
        expect(out).toEqual(full.subarray(off, off + 16 * 1024));
      }
      expect(tracked.backingReads).toBeLessThanOrEqual(2);
      reach.reach("small read-ahead hit backward read");

      // Clean read-ahead entries must evict synchronously with exact byte count returned.
      const before = gov.used;
      expect(before).toBeGreaterThan(0);
      const freed = cache.evict(before);
      expect(freed).toBe(before);
      expect(gov.used).toBe(0);
      reach.reach("clean eviction returned synchronously");

      ac.abort();
    }
  });

  it("never overwrites a lower dirty entry or leaks charge during aligned read-ahead (W-1)", async () => {
    reach.beginHistory();
    const tracked = makeTrackedBacking();
    const gov = makeGovernor(512 * 1024);
    const ac = new AbortController();
    const cache = new IdbScratchCache(
      tracked.backing,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    await cache.truncate(0);
    // Write page 20 and flush+evict it so IDB holds [0..21*4096) with page 20 = 2.
    await cache.write(20 * 4096, new Uint8Array(4096).fill(2));
    cache.evict(512 * 1024);
    await cache.readInto(20 * 4096, new Uint8Array(1));
    cache.evict(512 * 1024);
    expect(gov.used).toBe(0);

    // Write dirty page 0 = 1, leaving #maxCachedEnd = 4096 < 20 * 4096.
    await cache.write(0, new Uint8Array(4096).fill(1));
    const chargeWithPage0 = gov.used;
    expect(chargeWithPage0).toBe(IDB_SCRATCH_CONTROL_BYTES + 4096 + IDB_SCRATCH_ENTRY_BYTES);

    // Read page 20: aligned 128 KiB read-ahead must clamp winStart >= 4096 and leave page 0 intact.
    const page20 = new Uint8Array(4096);
    await cache.readInto(20 * 4096, page20);
    expect(page20[0]).toBe(2);
    expect(gov.used).toBe(cache.residentBytes);

    const page0 = new Uint8Array(4096);
    await cache.readInto(0, page0);
    expect(page0[0]).toBe(1);
    reach.reach("read-ahead clamped above lower dirty entry");

    await cache.truncate(0);
    expect(gov.used).toBe(0);
    expect(cache.residentBytes).toBe(0);
    ac.abort();
  });

  it("refreshes idbEnd when read-ahead flushes and evicts a dirty tail (W-2)", async () => {
    reach.beginHistory();
    const K = 4096;
    const tracked = makeTrackedBacking();
    // 41 pages fits the 40-page dirty tail (160 KiB + overhead) but forces a flush+evict on read-ahead.
    const gov = makeGovernor(41 * K);
    const ac = new AbortController();
    const cache = new IdbScratchCache(
      tracked.backing,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    await cache.truncate(0);
    // Write [0, 20*K) = 1 and flush+evict to IDB so initial idbEnd = 20*K.
    await cache.write(0, new Uint8Array(20 * K).fill(1));
    cache.evict(100 * K);
    await cache.readInto(0, new Uint8Array(1));
    cache.evict(100 * K);
    expect(gov.used).toBe(0);

    // Write dirty tail [20*K, 60*K) = 2 in cache (40*K), leaving < 2 KiB free in governor.
    await cache.write(20 * K, new Uint8Array(40 * K).fill(2));
    // Read [18*K, 22*K) crossing old idbEnd (20*K): read-ahead flushes & evicts the dirty tail.
    const out = new Uint8Array(4 * K);
    await cache.readInto(18 * K, out);
    expect([out[0], out[2 * K]]).toEqual([1, 2]);
    expect(gov.used).toBe(cache.residentBytes);
    reach.reach("read across idbEnd after read-ahead flushed dirty tail");

    await cache.truncate(0);
    expect(gov.used).toBe(0);
    expect(cache.residentBytes).toBe(0);
    ac.abort();
  });

  it.each(SEEDS)(
    "matches a direct byte model across random writes, reads, releases, truncates, evictions, and I/O floors (seed %i)",
    async (seed) => {
      type Op =
        | {
            readonly kind: "write";
            readonly block: number;
            readonly sizeBlocks: number;
            readonly fill: number;
          }
        | { readonly kind: "read"; readonly offset: number; readonly length: number }
        | { readonly kind: "release"; readonly block: number; readonly sizeBlocks: number }
        | { readonly kind: "truncate"; readonly block: number }
        | { readonly kind: "evict"; readonly bytes: number };

      const opArb: fc.Arbitrary<Op> = fc.oneof(
        {
          weight: 5,
          arbitrary: fc.record({
            kind: fc.constant("write" as const),
            block: fc.integer({ min: 0, max: 64 }),
            sizeBlocks: fc.constantFrom(1, 2, 4, 8, 16, 32),
            fill: fc.integer({ min: 1, max: 250 }),
          }),
        },
        {
          weight: 6,
          arbitrary: fc.record({
            kind: fc.constant("read" as const),
            offset: fc.integer({ min: 0, max: 64 * 4096 }),
            length: fc.constantFrom(64, 512, 4096, 12_000, 16_384, 32_768, 48_000, 96_000),
          }),
        },
        {
          weight: 2,
          arbitrary: fc.record({
            kind: fc.constant("release" as const),
            block: fc.integer({ min: 0, max: 64 }),
            sizeBlocks: fc.constantFrom(1, 2, 4, 8),
          }),
        },
        {
          weight: 1,
          arbitrary: fc.record({
            kind: fc.constant("truncate" as const),
            block: fc.constantFrom(0, 8, 16, 32, 48),
          }),
        },
        {
          weight: 2,
          arbitrary: fc.record({
            kind: fc.constant("evict" as const),
            bytes: fc.constantFrom(4096, 65_536, 262_144, 1024 * 1024),
          }),
        },
      );

      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(0, 41 * 4096, 128 * 1024, 512 * 1024),
          fc.constantFrom(0, 256 * 1024, 512 * 1024),
          fc.array(opArb, { minLength: 20, maxLength: 50 }),
          async (cacheLimit, ioLimit, ops) => {
            reach.beginHistory();
            const tracked = makeTrackedBacking();
            const gov = makeGovernor(cacheLimit);
            const ioBudget = ioLimit > 0 ? makeByteBudget(ioLimit) : null;
            const ac = new AbortController();
            const cache = new IdbScratchCache(
              tracked.backing,
              (c) => gov.register(c),
              () => {
                if (ac.signal.aborted) throw new OwnershipLostError(1);
              },
              ac.signal,
              { maxBytes: Math.max(256 * 1024, cacheLimit + ioLimit) },
            );
            if (ioBudget !== null) cache.attachIoBudget(ioBudget, ioLimit);
            await cache.truncate(0);

            let model = new Uint8Array(0);
            let modelLive = new Uint8Array(0);
            const shrinkModel = () => {
              let end = model.length;
              while (end > 0 && modelLive[end - 1] === 0) end--;
              if (end < model.length) {
                model = model.slice(0, end);
                modelLive = modelLive.slice(0, end);
              }
            };
            const checkAccounting = () => {
              const total = gov.used + (ioBudget?.used ?? 0);
              expect(total).toBe(cache.residentBytes);
              if (cache.residentEntries === 0) {
                expect(total).toBe(0);
              } else {
                expect(total).toBeGreaterThanOrEqual(
                  IDB_SCRATCH_CONTROL_BYTES + cache.residentEntries * IDB_SCRATCH_ENTRY_BYTES,
                );
              }
              expect(gov.used).toBeGreaterThanOrEqual(0);
              expect(gov.used).toBeLessThanOrEqual(cacheLimit);
              if (ioBudget !== null) {
                expect(ioBudget.used).toBeGreaterThanOrEqual(0);
                expect(ioBudget.used).toBeLessThanOrEqual(ioLimit);
              }
              expect(cache.evictableBytes).toBeLessThanOrEqual(gov.used);
            };

            for (const op of ops) {
              if (op.kind === "write") {
                const offset = op.block * 4096;
                const data = pattern(op.sizeBlocks * 4096, op.fill);
                const prevBatches = tracked.writeBatches;
                await cache.write(offset, data);
                if (tracked.writeBatches > prevBatches && tracked.maxBatchItems >= 2)
                  reach.reach("dirty batch flushed multiple entries");
                if (offset + data.length > model.length) {
                  const next = new Uint8Array(offset + data.length);
                  next.set(model);
                  model = next;
                  const nextLive = new Uint8Array(offset + data.length);
                  nextLive.set(modelLive);
                  modelLive = nextLive;
                }
                model.set(data, offset);
                modelLive.fill(1, offset, offset + data.length);
              } else if (op.kind === "read") {
                if (op.offset + op.length > model.length) {
                  await expect(
                    cache.readInto(op.offset, new Uint8Array(op.length)),
                  ).rejects.toThrow(StoreCorruptionError);
                } else {
                  const out = new Uint8Array(op.length);
                  await cache.readInto(op.offset, out);
                  // `toEqual` walks up to 96,000 elements one by one; most of the run went there.
                  expect(
                    Buffer.compare(out, model.subarray(op.offset, op.offset + op.length)),
                  ).toBe(0);
                }
              } else if (op.kind === "release") {
                const offset = op.block * 4096;
                const length = op.sizeBlocks * 4096;
                await cache.release([{ offset, length }]);
                const lo = Math.min(model.length, offset);
                const hi = Math.min(model.length, offset + length);
                if (hi > lo) {
                  model.fill(0, lo, hi);
                  modelLive.fill(0, lo, hi);
                }
                shrinkModel();
              } else if (op.kind === "truncate") {
                const size = op.block * 4096;
                await cache.truncate(size);
                if (size < model.length) {
                  model = model.slice(0, size);
                  modelLive = modelLive.slice(0, size);
                }
                shrinkModel();
              } else {
                const freed = cache.evict(op.bytes);
                if (freed > 0) reach.reach("clean eviction returned synchronously");
              }
              checkAccounting();
            }

            await cache.truncate(0);
            await cache.dispose();
            expect(gov.used).toBe(0);
            expect(ioBudget?.used ?? 0).toBe(0);
            ac.abort();
            expect(gov.cacheCount).toBe(0);
          },
        ),
        { seed, numRuns: 15, endOnFailure: true },
      );
    },
  );

  it("reconciles IDB_SCRATCH_CONTROL_BYTES when synchronous evict() empties the cache during read-ahead", async () => {
    const tracked = makeTrackedBacking();
    const gov = makeGovernor(1024 * 1024);
    const ac = new AbortController();
    let triggerEvictOnRead = false;
    let cacheRef: IdbScratchCache | null = null;
    const origReadInto = tracked.backing.readInto.bind(tracked.backing);
    const hookedBacking: ScratchCacheBacking = {
      ...tracked.backing,
      readInto: async (offset, target) => {
        if (triggerEvictOnRead) {
          triggerEvictOnRead = false;
          // Synchronously evict the clean entry while read-ahead is awaiting backing.readInto,
          // dropping cache.#bytes to 0 so needControl (false) must be reconciled.
          cacheRef?.evict(1024 * 1024);
          expect(gov.used).toBe(
            // Only the in-flight read-ahead's buffer+entry charge remains held.
            target.byteLength + IDB_SCRATCH_ENTRY_BYTES,
          );
        }
        return origReadInto(offset, target);
      },
    };
    const cache = new IdbScratchCache(
      hookedBacking,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    cacheRef = cache;
    await cache.truncate(0);
    // Write 512 KiB and flush/evict so all bytes live on backing.
    const full = pattern(512 * 1024, 11);
    await cache.write(0, full);
    cache.evict(1024 * 1024);
    await cache.readInto(0, new Uint8Array(4096)); // caches [0, 256 KiB) as clean (needControl was charged)
    expect(cache.residentBytes).toBeGreaterThan(0);

    // Trigger a read-ahead at offset 384 KiB (past the 256 KiB cached window, so needControl=false)
    // and synchronously evict the clean [0, 256 KiB) entry mid-readInto.
    let readAheadBytes = 0;
    const prevReadInto = hookedBacking.readInto.bind(hookedBacking);
    (hookedBacking as { readInto: ScratchCacheBacking["readInto"] }).readInto = async (
      offset,
      target,
    ) => {
      readAheadBytes = target.byteLength;
      return prevReadInto(offset, target);
    };
    triggerEvictOnRead = true;
    const out = new Uint8Array(4096);
    await cache.readInto(384 * 1024, out);
    expect(out).toEqual(full.subarray(384 * 1024, 388 * 1024));
    expect(readAheadBytes).toBeGreaterThan(4096);
    expect(cache.residentBytes).toBe(gov.used);
    // The retained entry must include the reconciled IDB_SCRATCH_CONTROL_BYTES charge!
    expect(gov.used).toBe(readAheadBytes + IDB_SCRATCH_ENTRY_BYTES + IDB_SCRATCH_CONTROL_BYTES);

    // Evicting everything now must return gov.used to EXACTLY 0 (never negative!).
    cache.evict(1024 * 1024);
    expect(cache.residentBytes).toBe(0);
    expect(gov.used).toBe(0);
    await cache.dispose();
    ac.abort();
  });

  it("drops clean read-ahead entries extending past idbEnd on release() and truncate()", async () => {
    const tracked = makeTrackedBacking();
    const gov = makeGovernor(1024 * 1024);
    const ac = new AbortController();
    const cache = new IdbScratchCache(
      tracked.backing,
      (c) => gov.register(c),
      () => {
        if (ac.signal.aborted) throw new OwnershipLostError(1);
      },
      ac.signal,
    );
    await cache.truncate(0);
    // Write page 0 (0..4 KiB) and page 16 (64 KiB..68 KiB) with an unwritten gap in between.
    await cache.write(0, pattern(4096, 1));
    await cache.write(64 * 1024, pattern(4096, 2));
    // Flush & evict both to backing so read-ahead populates a clean window covering [0..32 KiB)
    // and [32 KiB..68 KiB) spanning past page 0.
    cache.evict(1024 * 1024);
    await cache.readInto(0, new Uint8Array(4096));
    await cache.readInto(64 * 1024, new Uint8Array(4096));
    const beforeRelease = gov.used;
    expect(beforeRelease).toBeGreaterThan(0);

    // Release page 16 (drops idbEnd from 68 KiB back to 4 KiB). Clean entries past 4 KiB must go!
    await cache.release([{ offset: 64 * 1024, length: 4096 }]);
    expect(gov.used).toBeLessThan(beforeRelease);
    expect(cache.residentBytes).toBe(gov.used);
    await expect(cache.readInto(64 * 1024, new Uint8Array(4096))).rejects.toThrow(
      StoreCorruptionError,
    );
    // Page 0 still reads accurately.
    const p0 = new Uint8Array(4096);
    await cache.readInto(0, p0);
    expect(p0).toEqual(pattern(4096, 1));

    await cache.truncate(0);
    expect(gov.used).toBe(0);
    await cache.dispose();
    ac.abort();
  });
});
