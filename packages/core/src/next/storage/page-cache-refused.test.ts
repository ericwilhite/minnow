/**
 * Reads around bytes a full disk refused, over IndexedDB, where a write settles after its call.
 *
 * Law (storage/contract.ts "Refused space"; docs, storage, "When storage is full"): what is stored
 * stays readable. The page cache reads neighbouring blobs together with the gap between them, so
 * a gap that a refused write should have filled must not refuse the blobs beside it.
 */
import { expect, it } from "vitest";
import { xxHash32 } from "../hash/xxhash32.js";
import { StoreQuotaError } from "./contract.js";
import { createIndexedDbBackend } from "./indexeddb.js";
import { PageCache } from "./page-cache.js";
import { QuotaDisk } from "./quota-disk.test-support.js";
import { SimLocks } from "./sim-disk.js";
import { simIndexedDb } from "./sim-idb.js";
import { countingBudget } from "./space-test-support.js";

const BLOCK = 4096;

it.each([
  ["kept in the cache", {}],
  ["not kept", { retain: false }],
  ["one pass", { once: true }],
] as const)("reads the stored blobs beside a refused write (%s)", async (_name, options) => {
  const disk = new QuotaDisk({ refusal: () => new StoreQuotaError("no room") });
  const backend = createIndexedDbBackend({
    name: "db",
    locks: new SimLocks(),
    database: () => simIndexedDb(disk),
  });
  const lease = await backend.acquire();
  const session = await backend.open(lease);
  const block = (fill: number) => new Uint8Array(BLOCK).fill(fill);
  const ref = (at: number, bytes: Uint8Array, offset = 0) => ({
    extent: { offset: at * BLOCK, length: BLOCK },
    offset,
    length: bytes.length,
    checksum: xxHash32(bytes),
  });
  await session.writeData(0, block(1));
  // Two blobs in one extent: each is found at its own place in it.
  const second = new Uint8Array(BLOCK / 2).fill(4);
  const shared = block(3);
  shared.set(second, BLOCK / 2);
  await session.writeData(2 * BLOCK, shared);
  await session.flushLog();

  disk.fill();
  const refused = session.writeData(BLOCK, block(2)).then(() => session.flushLog());
  await expect(refused).rejects.toBeInstanceOf(StoreQuotaError);

  const pages = new PageCache(session);
  pages.attach({ charge: () => true, release: () => undefined });
  const budget = countingBudget(1 << 20);
  const read = await pages.read(
    [ref(0, block(1)), ref(2, block(3).subarray(0, BLOCK / 2)), ref(2, second, BLOCK / 2)],
    { budget, ...options },
  );
  expect(read.bytes.map((bytes) => [bytes.length, bytes[0], bytes.at(-1)])).toEqual([
    [BLOCK, 1, 1],
    [BLOCK / 2, 3, 3],
    [BLOCK / 2, 4, 4],
  ]);
  read.release();
  // The refused bytes themselves: the refusal, never what the gap happens to hold.
  await expect(pages.read([ref(1, block(2))], { budget, ...options })).rejects.toBeInstanceOf(
    StoreQuotaError,
  );
  expect(budget.used).toBe(0);
  pages.close();
  await session.close();
  await lease.release();
});
