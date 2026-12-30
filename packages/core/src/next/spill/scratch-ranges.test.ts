import fc from "fast-check";
import { describe, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import type { ScratchMetadata } from "../storage/contract.js";
import { ScratchRanges, SCRATCH_META_PAGE_BYTES } from "./scratch-ranges.js";

const BLOCK = 4096;

function ranges(): ScratchRanges {
  const pages = new Map<number, Uint8Array>();
  const store: ScratchMetadata = {
    read: (page: number, target: Uint8Array) => {
      target.set(pages.get(page) ?? new Uint8Array(SCRATCH_META_PAGE_BYTES));
      return Promise.resolve();
    },
    write: (page: number, bytes: Uint8Array) => {
      pages.set(page, bytes.slice());
      return Promise.resolve();
    },
    reset: () => Promise.resolve(),
  };
  return new ScratchRanges(() => store, { allocate: () => true, free: () => undefined });
}

/** The free list in chain order, as [first block, blocks]. */
async function listed(target: ScratchRanges): Promise<Array<[number, number]>> {
  const found: Array<[number, number]> = [];
  for (let id = target.free.head; id !== 0; id = target.next) {
    await target.load(id, 0);
    for (let i = 0; i < target.count; i++)
      found.push([target.offset(i) / BLOCK, target.length(i) / BLOCK]);
  }
  return found;
}

function coalesced(blocks: Iterable<number>): Array<[number, number]> {
  const runs: Array<[number, number]> = [];
  for (const block of [...blocks].sort((a, b) => a - b)) {
    const last = runs.at(-1);
    if (last !== undefined && last[0] + last[1] === block) last[1]++;
    else runs.push([block, 1]);
  }
  return runs;
}

describe("the scratch free list", () => {
  it("stays sorted and coalesced whatever order runs are released in", async () => {
    // Law: `add`'s contract, "canonical sorted/coalesced free ranges".
    for (const seed of seedsFor("scratch-ranges", [71_301, 71_302]))
      await fc.assert(
        fc.asyncProperty(
          // Up to 1,400 blocks: past 254 runs a page, so lists of several pages, split and emptied.
          fc.integer({ min: 1, max: 1_400 }).chain((blocks) =>
            fc.record({
              order: fc.shuffledSubarray(Array.from({ length: blocks }, (_, i) => i)),
              evenFirst: fc.boolean(),
            }),
          ),
          async ({ order, evenFirst }) => {
            const target = ranges();
            const released = evenFirst
              ? [...order.filter((b) => b % 2 === 0), ...order.filter((b) => b % 2 === 1)]
              : order;
            for (const block of released) await target.add(block * BLOCK, BLOCK);
            expect(await listed(target)).toEqual(coalesced(released));
            const twice = released[0];
            if (twice !== undefined)
              await expect(target.add(twice * BLOCK, BLOCK)).rejects.toThrow("released twice");
          },
        ),
        { seed, numRuns: 15 },
      );
  });

  it("releases into a fragmented list in one step per page, not one per run", async () => {
    const target = ranges();
    const runs = 2_000;
    for (let i = 0; i < runs; i++) await target.add(i * 4 * BLOCK, BLOCK);
    const pages = Math.ceil(runs / ((SCRATCH_META_PAGE_BYTES - 32) / 16));
    const load = vi.spyOn(target, "load");
    await target.add((runs - 2) * 4 * BLOCK + 2 * BLOCK, BLOCK);
    expect(load.mock.calls.length).toBeLessThanOrEqual(2 * pages + 8);
  });
});
