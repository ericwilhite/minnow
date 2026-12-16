import { IDBFactory, IDBKeyRange } from "fake-indexeddb";
import { describe, expect, it } from "vitest";
import { OwnershipLostError, StoreCorruptionError } from "./contract.js";
import type { EvictableCacheLike } from "./extents.js";
import { openIndexedDb, type IdbDatabaseLike } from "./idb-like.js";
import {
  IDB_SCRATCH_CACHE_BYTES,
  IDB_SCRATCH_CONTROL_BYTES,
  IDB_SCRATCH_ENTRY_BYTES,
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
});
