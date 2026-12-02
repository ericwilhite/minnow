/**
 * What the page cache's entries hold live, against what it charges for them (#70 round 8
 * review: an entry was charged 64 bytes beside its data and held about 500, so an index build
 * over 4,096 one-row groups held 5.1 MB more than the governor saw, growing with the entries).
 *
 * Law (memory/governor.ts rule 2): every buffer is charged before it exists, its headers with it.
 * Live memory is measured as the replay heap oracle measures it (testing/replay-heap.ts: full
 * collections, `heapUsed + arrayBuffers`), around 10,000 small cached extents.
 */
import { expect, it } from "vitest";
import { xxHash32 } from "../hash/xxhash32.js";
import type { StoreSession } from "../storage/contract.js";
import { PageCache } from "../storage/page-cache.js";
import { countingBudget } from "../storage/space-test-support.js";
import { need } from "../write/bytes.js";
import { liveBytes } from "./replay-heap.js";

const EXTENTS = 10_000;
const EXTENT = 64;
const BLOB = 32;

it("cached entries charge what they hold live", async () => {
  const data = new Uint8Array(EXTENTS * EXTENT).map((_, index) => (index * 7) % 251);
  const refs = Array.from({ length: EXTENTS }, (_, index) => ({
    extent: { offset: index * EXTENT, length: EXTENT },
    offset: 0,
    length: BLOB,
    checksum: xxHash32(data.subarray(index * EXTENT, index * EXTENT + BLOB)),
  }));
  const session = {
    readDataInto(at: number, out: Uint8Array): Promise<void> {
      out.set(data.subarray(at, at + out.length));
      return Promise.resolve();
    },
  } as unknown as StoreSession;
  let charged = 0;
  const pages = new PageCache(session);
  pages.attach({
    charge: (bytes) => {
      charged += bytes;
      return true;
    },
    release: (bytes) => {
      charged -= bytes;
    },
  });
  const budget = countingBudget(Number.POSITIVE_INFINITY);
  // Warm the read path (its slabs and first buffers), then measure from there.
  (await pages.read([need(refs[0])], { budget })).release();
  const before = liveBytes();
  const chargedBefore = charged;
  for (const ref of refs.slice(1)) (await pages.read([ref], { budget })).release();
  const grown = liveBytes() - before;
  const added = charged - chargedBefore;
  expect(
    pages.peek(need(refs[EXTENTS - 1]), { once: true }),
    "the entries stay cached",
  ).not.toBeNull();
  // Within 10% and 64 KiB of collector noise: the charge covers each entry's objects.
  expect(grown, `live ${String(grown)} against ${String(added)} charged`).toBeLessThanOrEqual(
    added * 1.1 + 64 * 1024,
  );
});
