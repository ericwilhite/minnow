/**
 * An ordered order's memory is charged what it keeps, and a refused add keeps nothing it made,
 * measured on the heap over 8,192 orders (#70 round 11 review: one-leaf orders kept 2.6 MB more
 * than their charge, the directory and its arrays; a leaf list granted before a refused slab
 * stayed charged, 2.2 MB, and a thrown refusal also left the directory, 3.3 MB). Law: memtable
 * rule 2 (every buffer is charged before it exists, and given back with it) and the contract on
 * write/ordered-entries.ts `OrderedEntries` (a refused add changes nothing).
 */
import { expect, it } from "vitest";
import { MemtableMemoryError } from "../write/bytes.js";
import { ORDERED_SOLO_BYTES, OrderedEntries, type OrderSite } from "../write/ordered-entries.js";
import { liveBytes } from "./replay-heap.js";

/** An account that may refuse one site, by returning false or by throwing. */
function account(refuse: { site: OrderSite | null; mode: "return" | "throw" }) {
  const state = { paid: 0, refused: 0 };
  const host = {
    orderAllocate(bytes: number): boolean {
      if (refuse.site !== null && OrderedEntries.site === refuse.site) {
        state.refused++;
        if (refuse.mode === "throw") throw new MemtableMemoryError(bytes);
        return false;
      }
      state.paid += bytes;
      return true;
    },
    orderFree(bytes: number): void {
      state.paid -= bytes;
    },
    orderCompare: (a: number, b: number) => b - a,
  };
  return { state, host };
}

const ORDERS = 8192;
/** Collector noise across 8,192 orders: what a few uncharged bytes an order would pass. */
const NOISE = 128 * 1024;

it("an order's first and second leaves are charged what they keep", () => {
  // #70 round 11 review, P2: 8,192 one-leaf orders kept 2.6 MB more than their charge (the
  // directory and its arrays), and the first slab, its leaf list and the directory cost about
  // 1 KB an order.
  const { state, host } = account({ site: null, mode: "return" });
  const orders = Array.from({ length: ORDERS }, () => new OrderedEntries(host));
  let before = liveBytes();
  for (const order of orders) order.add(1); // Out of order (descending compare): a solo leaf.
  for (const order of orders) order.add(0);
  const solo = { paid: state.paid, live: liveBytes() - before };
  expect(solo.paid, "a first leaf alone").toBe(ORDERS * ORDERED_SOLO_BYTES);
  expect(solo.live - solo.paid, "kept beyond the charge, first leaves").toBeLessThan(NOISE);
  // A second leaf in each: the directory, the second slab and the leaf list.
  before = liveBytes();
  const paid = state.paid;
  for (const order of orders) for (let entry = 2; entry < 2 + 64; entry++) order.add(entry);
  const second = { paid: state.paid - paid, live: liveBytes() - before };
  expect(second.live - second.paid, "kept beyond the charge, second leaves").toBeLessThan(NOISE);
  for (const order of orders) {
    for (let entry = 2 + 64 - 1; entry >= 0; entry--) order.remove(entry);
    expect(order.leafCount).toBe(0);
  }
  expect(state.paid, "everything given back").toBe(0);
});

it.each([
  ["solo", "return"],
  ["solo", "throw"],
  ["directory", "return"],
  ["directory", "throw"],
  ["slab", "return"],
  ["slab", "throw"],
  ["list", "return"],
  ["list", "throw"],
] as const)("a refused %s (%s) keeps nothing the add made", (site, mode) => {
  // #70 round 11 review, P3: a leaf list granted before a refused slab stayed charged (2.2 MB
  // over 8,192 orders), and a thrown refusal also left the directory (3.3 MB).
  const refuse: { site: OrderSite | null; mode: "return" | "throw" } = { site: null, mode };
  const { state, host } = account(refuse);
  const orders = Array.from({ length: ORDERS }, () => new OrderedEntries(host));
  // Each order is one add short of the allocation refused: none for the solo leaf, a full solo
  // leaf for the rest (its second leaf makes the directory, then a slab, then the leaf list, in
  // that order: the list refused after the slab was granted is the review's case).
  const ready = site === "solo" ? 0 : 64;
  for (const order of orders) for (let entry = 0; entry < ready; entry++) order.add(entry);
  refuse.site = site;
  const paid = state.paid;
  const before = liveBytes();
  let refusals = 0;
  for (const order of orders) {
    const added = order.leafCount;
    try {
      // Entries past every other (descending compare: first): the add needs a new leaf.
      for (let k = 0; order.leafCount === added && k < 64; k++) order.add(1_000_000 + k);
    } catch (error) {
      expect(error).toBeInstanceOf(MemtableMemoryError);
      refusals++;
    }
  }
  const kept = { paid: state.paid - paid, live: liveBytes() - before };
  expect(refusals, `every order refused at its ${site}`).toBe(ORDERS);
  expect(kept.paid, "charged after the refusals").toBe(0);
  expect(kept.live, "kept after the refusals").toBeLessThan(NOISE);
});
