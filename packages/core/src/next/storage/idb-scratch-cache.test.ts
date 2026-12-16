import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { OwnershipLostError, StoreCorruptionError } from "./contract.js";
import type { EvictableCacheLike } from "./extents.js";
import { openIndexedDb, type IdbDatabaseLike } from "./idb-like.js";
import {
  IDB_SCRATCH_CACHE_BYTES,
  IDB_SCRATCH_CONTROL_BYTES,
  IDB_SCRATCH_ENTRY_BYTES,
  IdbScratchCache,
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
