/**
 * The owner's private caches when the browser refuses their writes space.
 *
 * Law (idb-metadata-cache.ts, idb-scratch-cache.ts, metadata-overflow.ts headers): a page storage
 * refused is still somebody's: it stays readable, charged to memory, and is not offered as memory
 * that can be freed; only clean pages go, and storage is not asked again and again.
 */
import { expect, it } from "vitest";
import { StoreQuotaError } from "./contract.js";
import { IDB_METADATA_ENTRY_BYTES, IdbMetadataCache } from "./idb-metadata-cache.js";
import { IDB_SCRATCH_ENTRY_BYTES, IdbScratchCache } from "./idb-scratch-cache.js";
import { MetadataOverflow } from "./metadata-overflow.js";
import { countingMemory } from "./space-test-support.js";

const PAGE = 4096;
const filled = (fill: number) => new Uint8Array(PAGE).fill(fill);
const signal = () => new AbortController().signal;
/** Lets an eviction started in the background run to its end. */
const settle = () => new Promise((resolve) => setTimeout(resolve, 0));

/** A page store whose writes the browser refuses while `full`. */
function pageStore() {
  const pages = new Map<number, Uint8Array>([[9, filled(9)]]);
  const store = {
    full: false,
    writes: 0,
    validate: () => undefined,
    load: async (page: number, target: Uint8Array) => {
      target.set(pages.get(page) ?? new Uint8Array(PAGE));
      return PAGE;
    },
    read: async (page: number, target: Uint8Array) => {
      target.set(pages.get(page) ?? new Uint8Array(PAGE));
    },
    write: async (page: number, bytes: Uint8Array) => {
      store.writes++;
      if (store.full) throw new StoreQuotaError("no room");
      pages.set(page, bytes.slice());
    },
    writeRetained: async (page: number, bytes: Uint8Array, settled: () => void) => {
      try {
        await store.write(page, bytes);
      } finally {
        settled();
      }
    },
    reset: async () => {
      pages.clear();
    },
  };
  return store;
}

it("metadata pages: a refused one stays, and only clean ones are freed", async () => {
  const store = pageStore();
  const memory = countingMemory(1 << 20);
  const cache = new IdbMetadataCache(
    store,
    () => memory,
    () => undefined,
    signal(),
  );
  await cache.write(1, filled(1));
  await cache.write(2, filled(2));
  const target = new Uint8Array(PAGE);
  await cache.read(9, target); // Clean, and the newest.
  store.full = true;
  cache.evict(1);
  await settle();
  expect(store.writes).toBe(1);
  expect(cache.evictableBytes).toBe(PAGE + IDB_METADATA_ENTRY_BYTES);
  expect(cache.evict(1), "the clean page goes, though it is not the oldest").toBeGreaterThan(0);
  expect(cache.evictableBytes).toBe(0);
  expect(cache.evict(1)).toBe(0);
  await settle();
  expect(store.writes, "storage is not asked again for the same page").toBe(1);
  for (const page of [1, 2]) {
    await cache.read(page, target);
    expect(target[0]).toBe(page);
  }
  await cache.close();
  expect(memory.used).toBe(0);
});

it("spilled bytes: a refused eviction keeps them, readable, and only clean ones are freed", async () => {
  const store = { full: false, writes: 0, stored: new Map<number, Uint8Array>() };
  const memory = countingMemory(1 << 20);
  const cache = new IdbScratchCache(
    {
      writeBatch: async (items, settled) => {
        store.writes++;
        settled();
        if (store.full) throw new StoreQuotaError("no room");
        for (const { offset, bytes } of items) store.stored.set(offset, bytes.slice());
      },
      readInto: async (offset, target) => {
        target.set(store.stored.get(offset) ?? new Uint8Array(PAGE));
      },
      idbEnd: async () => 0,
      release: async () => undefined,
      truncate: async () => undefined,
      disposeBacking: async () => undefined,
    },
    () => memory,
    () => undefined,
    signal(),
  );
  const read = async (offset: number) => {
    const target = new Uint8Array(PAGE);
    await cache.readInto(offset, target);
    return target[0];
  };
  await cache.truncate(0);
  await cache.write(0, filled(1));
  await cache.write(PAGE, filled(2));
  store.full = true;
  cache.evict(1);
  await settle();
  const asked = store.writes;
  expect(asked).toBeGreaterThan(0);
  expect(cache.evictableBytes, "nothing here can be freed now").toBe(0);
  expect(cache.evict(1)).toBe(0);
  await settle();
  expect(store.writes, "storage is not asked again for the same bytes").toBe(asked);
  expect([await read(0), await read(PAGE)]).toEqual([1, 2]);
  // Its owner gives something back: a write may be asked again, and is accepted now.
  store.full = false;
  await cache.release([{ offset: PAGE, length: PAGE }]);
  expect(cache.evictableBytes).toBeGreaterThanOrEqual(PAGE + IDB_SCRATCH_ENTRY_BYTES);
  cache.evict(1 << 20);
  await settle();
  expect(store.stored.get(0)?.[0]).toBe(1);
  expect(await read(0)).toBe(1);
  await cache.dispose();
  expect(memory.used).toBe(0);
});

// Read-ahead makes room for itself by writing dirty bytes out. It is optional, the read is not.
it("spilled bytes: a read goes on when storage refuses the write its read-ahead asked for", async () => {
  const stored = new Uint8Array(64 * PAGE);
  for (let page = 0; page < 64; page++) stored.fill(page + 1, page * PAGE, (page + 1) * PAGE);
  let writes = 0;
  // Room for the dirty extent, not for a read-ahead window beside it.
  const memory = countingMemory(24 * PAGE);
  const cache = new IdbScratchCache(
    {
      writeBatch: async (_items, settled) => {
        writes++;
        settled();
        throw new StoreQuotaError("no room");
      },
      readInto: async (offset, target) => {
        target.set(stored.subarray(offset, offset + target.length));
      },
      idbEnd: async () => stored.length,
      release: async () => undefined,
      truncate: async () => undefined,
      disposeBacking: async () => undefined,
    },
    () => memory,
    () => undefined,
    signal(),
  );
  await cache.write(stored.length, new Uint8Array(20 * PAGE).fill(99));
  const target = new Uint8Array(PAGE);
  for (const page of [3, 40]) {
    await cache.readInto(page * PAGE, target);
    expect(target.every((byte) => byte === page + 1)).toBe(true);
  }
  expect(writes, "asked once, then not again").toBe(1);
  expect(cache.evictableBytes).toBe(0);
  await cache.readInto(stored.length, target);
  expect(target[0], "the dirty bytes are still here").toBe(99);
  await cache.dispose();
  expect(memory.used).toBe(0);
});

it("pages kept in memory at an open are charged, and given back", async () => {
  const store = pageStore();
  const memory = countingMemory(3 * PAGE);
  const pages = new MetadataOverflow(store, () => memory);
  store.full = true;
  await pages.write(1, filled(1));
  await pages.write(1, filled(3));
  expect(memory.used, "one page, once").toBe(pages.bytes);
  expect(memory.used).toBeGreaterThan(PAGE);
  await pages.write(2, filled(2));
  expect(memory.used).toBeGreaterThan(2 * PAGE);
  await expect(pages.write(3, filled(3)), "no memory for it").rejects.toBeInstanceOf(
    StoreQuotaError,
  );
  const target = new Uint8Array(PAGE);
  await pages.read(1, target);
  expect(target[0]).toBe(3);
  store.full = false;
  await pages.write(1, filled(4)); // Stored now, so no longer kept.
  await pages.read(1, target);
  expect(target[0]).toBe(4);
  expect(memory.used).toBeLessThan(2 * PAGE);
  pages.close();
  expect(memory.used).toBe(0);
});
