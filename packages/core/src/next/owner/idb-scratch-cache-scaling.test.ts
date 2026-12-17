/**
 * Verifies proportional scaling of `IdbScratchCache` with `memoryLimitBytes` / governor cap
 * (4 MiB floor up to 16 MiB at 256 MiB, respecting explicit overrides and owner wiring).
 */
import { describe, expect, it } from "vitest";
import {
  IDB_SCRATCH_CACHE_BYTES,
  IDB_SCRATCH_CACHE_ENTRIES,
  IDB_SCRATCH_CACHE_MAX_BYTES,
  IDB_SCRATCH_CACHE_MIN_BYTES,
  IdbScratchCache,
  idbScratchCacheBytesFor,
  type ScratchCacheBacking,
} from "../storage/idb-scratch-cache.js";

const MiB = 1024 * 1024;

function memoryBacking(): {
  readonly backing: ScratchCacheBacking;
  readonly writeBatches: () => number;
} {
  const disk = new Map<number, Uint8Array>();
  let batches = 0;
  const backing: ScratchCacheBacking = {
    async writeBatch(items, nativeSettled) {
      batches++;
      try {
        for (const item of items) disk.set(item.offset, Uint8Array.from(item.bytes));
      } finally {
        nativeSettled();
      }
      await Promise.resolve();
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
      await Promise.resolve();
    },
    idbEnd() {
      let max = 0;
      for (const [start, bytes] of disk) max = Math.max(max, start + bytes.length);
      return Promise.resolve(max);
    },
    release: () => Promise.resolve(),
    truncate(size) {
      if (size <= 0) disk.clear();
      return Promise.resolve();
    },
    disposeBacking: () => Promise.resolve(),
  };
  return { backing, writeBatches: () => batches };
}

function makeRegister(limit: number, capBytes?: number) {
  let used = 0;
  return {
    get used() {
      return used;
    },
    register() {
      const handle = {
        charge(bytes: number) {
          if (used + bytes > limit) return false;
          used += bytes;
          return true;
        },
        release(bytes: number) {
          used -= bytes;
        },
        unregister() {
          // noop
        },
      };
      return capBytes === undefined ? handle : Object.assign(handle, { capBytes });
    },
  };
}

describe("IdbScratchCache cap scaling", () => {
  it("computes clamped floor(cap / 16) in [4 MiB, 16 MiB]", () => {
    expect(idbScratchCacheBytesFor(undefined)).toBe(IDB_SCRATCH_CACHE_MIN_BYTES);
    expect(idbScratchCacheBytesFor(16 * MiB)).toBe(4 * MiB);
    expect(idbScratchCacheBytesFor(64 * MiB)).toBe(4 * MiB);
    expect(idbScratchCacheBytesFor(128 * MiB)).toBe(8 * MiB);
    expect(idbScratchCacheBytesFor(256 * MiB)).toBe(16 * MiB);
    expect(idbScratchCacheBytesFor(512 * MiB)).toBe(IDB_SCRATCH_CACHE_MAX_BYTES);
  });

  it("scales cache ceiling from registerCache handle capBytes and keeps >4 MiB dirty writes in RAM without IDB spills", async () => {
    const ac = new AbortController();
    const { backing, writeBatches } = memoryBacking();
    const mem = makeRegister(64 * MiB, 256 * MiB);
    const cache = new IdbScratchCache(
      backing,
      () => mem.register(),
      () => undefined,
      ac.signal,
    );

    expect(cache.maxBytes).toBe(16 * MiB);
    expect(cache.maxEntries).toBe(IDB_SCRATCH_CACHE_ENTRIES * 4);

    // Write 10 MiB (10 x 1 MiB chunks) — previously exceeded the hardcoded 4 MiB ceiling and
    // spilled to IDB; now stays completely resident in governed memory with zero IDB writes!
    const chunk = new Uint8Array(1 * MiB).fill(7);
    for (let i = 0; i < 10; i++) {
      await cache.write(i * 1 * MiB, chunk);
    }
    expect(writeBatches()).toBe(0);
    expect(cache.residentBytes).toBeGreaterThan(10 * MiB);

    // Verify reads come straight from cache with exact contents.
    const out = new Uint8Array(1 * MiB);
    await cache.readInto(9 * 1 * MiB, out);
    expect(out[0]).toBe(7);

    ac.abort();
    expect(mem.used).toBe(0);
  });

  it("respects explicit maxBytes overrides over governor cap scaling", () => {
    const ac = new AbortController();
    const { backing } = memoryBacking();
    const mem = makeRegister(64 * MiB, 256 * MiB);
    const cache = new IdbScratchCache(
      backing,
      () => mem.register(),
      () => undefined,
      ac.signal,
      { maxBytes: 2 * MiB },
    );

    expect(cache.maxBytes).toBe(2 * MiB);
    expect(cache.maxEntries).toBe(IDB_SCRATCH_CACHE_ENTRIES);
    ac.abort();
  });

  it("defaults to 4 MiB when no capBytes is attached", () => {
    const ac = new AbortController();
    const { backing } = memoryBacking();
    const mem = makeRegister(64 * MiB);
    const cache = new IdbScratchCache(
      backing,
      () => mem.register(),
      () => undefined,
      ac.signal,
    );

    expect(cache.maxBytes).toBe(IDB_SCRATCH_CACHE_BYTES);
    ac.abort();
  });
});
