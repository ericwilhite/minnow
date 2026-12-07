/**
 * A cached entry's header (`ENTRY_OVERHEAD`: the entry object and its two map memberships) stays
 * charged to the cache for as long as the entry lives, through every pin (#70 round 9 review: a
 * warm read of a 32-byte page took the cache's and the reader's accounting from 800 B to 32 B
 * while the entry and its memberships survived, and back to 800 B on release). Law: the charging
 * contract in storage/page-cache.ts, and memory/governor.ts rule 2.
 */
import { expect, it } from "vitest";
import { xxHash32 } from "../hash/xxhash32.js";
import type { StoreSession } from "./contract.js";
import { ENTRY_OVERHEAD, PageCache } from "./page-cache.js";
import { countingBudget } from "./space-test-support.js";

function setup() {
  const data = new Uint8Array(32).fill(7);
  const ref = {
    extent: { offset: 0, length: 64 },
    offset: 0,
    length: 32,
    checksum: xxHash32(data),
  };
  const pages = new PageCache({
    readDataInto(_at: number, out: Uint8Array) {
      out.set(data.subarray(0, out.length));
      return Promise.resolve();
    },
  } as unknown as StoreSession);
  const memory = { cached: 0, deny: false };
  pages.attach({
    charge(bytes) {
      if (memory.deny) return false;
      memory.cached += bytes;
      return true;
    },
    release(bytes) {
      memory.cached -= bytes;
    },
  });
  const budget = countingBudget(1 << 20);
  const baseline = memory.cached;
  const total = () => memory.cached - baseline + budget.used;
  return { pages, ref, memory, budget, total };
}

it("keeps an entry's header charged through cold and warm pins, held and released", async () => {
  const { pages, ref, memory, budget, total } = setup();
  const live = 32 + ENTRY_OVERHEAD;
  // Cold: the miss enters the cache pinned; its header is the cache's, its bytes the lease's.
  const cold = await pages.read([ref], { budget });
  expect(total(), "cold, held").toBe(live);
  cold.release();
  expect(total(), "cold, released").toBe(live);
  // Warm: one lease, then two on the same entry.
  const warm = await pages.read([ref], { budget });
  expect(pages.peek(ref), "the entry lives").not.toBeNull();
  expect(total() - (budget.used - 32), "warm, held").toBe(live);
  const again = await pages.read([ref], { budget });
  expect(total() - (budget.used - 32), "two leases on one entry").toBe(live);
  again.release();
  warm.release();
  expect(total(), "warm, released").toBe(live);
  // One-pass pins leave the entry listed: the same.
  const once = await pages.read([ref], { budget, once: true });
  expect(total(), "one-pass, held").toBe(live);
  once.release();
  expect(total(), "one-pass, released").toBe(live);
  pages.close();
  expect(memory.cached, "closed: the fixed slabs and the entry given back").toBe(0);
  expect(budget.used).toBe(0);
});

it("gives the header back with an entry that cannot be kept, or that was dropped while pinned", async () => {
  const kept = setup();
  const lease = await kept.pages.read([kept.ref], { budget: kept.budget });
  kept.memory.deny = true; // its bytes cannot come back into the cache
  lease.release();
  expect(kept.pages.peek(kept.ref), "dropped at release").toBeNull();
  expect(kept.total(), "nothing held").toBe(0);

  const dropped = setup();
  const held = await dropped.pages.read([dropped.ref], { budget: dropped.budget });
  dropped.pages.dropExtent(dropped.ref.extent.offset);
  expect(dropped.total(), "dropped, still pinned: the header stays with it").toBe(
    32 + ENTRY_OVERHEAD,
  );
  held.release();
  expect(dropped.total(), "released").toBe(0);

  // A miss the cache cannot charge a header for stays private to its lease, never cached.
  const refused = setup();
  refused.memory.deny = true;
  const private_ = await refused.pages.read([refused.ref], { budget: refused.budget });
  expect(refused.total(), "private: the lease's bytes alone").toBe(32);
  private_.release();
  refused.memory.deny = false;
  expect(refused.pages.peek(refused.ref), "never cached").toBeNull();
  expect(refused.total()).toBe(0);
});
