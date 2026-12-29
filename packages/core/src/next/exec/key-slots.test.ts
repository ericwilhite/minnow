import { describe, expect, it } from "vitest";
import type { PhysicalType } from "../types.js";
import { fillKeySlots, KeySet, keySlotBytes } from "./key-slots.js";
import type { QueryRuntime } from "./run.js";

const MIB = 1024 * 1024;
const INT: PhysicalType = { kind: "int32", bits: 32 };

/** Fills one slot for each of `sizes` keys; `room` says whether the governor gives memory. */
function fill(capBytes: number, sizes: readonly number[], room: boolean) {
  const filled: boolean[] = [];
  const asked: number[] = [];
  const runtime = {
    request: { queryId: 1 },
    governor: {
      capBytes,
      tryAdmit: ({ minimumBytes }: { readonly minimumBytes: number }) => {
        asked.push(minimumBytes);
        return room ? {} : null;
      },
    },
    initPlanValue: () => undefined,
    setInitPlanValue: (
      slot: number,
      { vector }: { readonly vector: { readonly validity: unknown } },
    ) => {
      filled[slot] = vector.validity === null;
    },
  } as unknown as QueryRuntime;
  const sets = sizes.map((size) => {
    const set = new KeySet(keySlotBytes(capBytes));
    for (let key = 0; key < size; key += 1) set.add(key);
    return set;
  });
  fillKeySlots(
    runtime,
    sizes.map((_, slot) => ({ slot, column: 0, type: INT })),
    sets,
  );
  return { filled, asked, sets };
}

describe("the key lists of a statement", () => {
  it("need no memory of their own for the pages of a list", () => {
    for (const cap of [32, 64, 128, 512]) {
      const { filled, asked } = fill(cap * MIB, Array<number>(12).fill(50), false);
      expect(filled, String(cap)).toEqual(Array(12).fill(true));
      expect(asked).toEqual([]);
    }
  });

  it("hold no more than one reader leaves unused, all together", () => {
    for (const cap of [16, 32, 64, 256]) {
      const lists = fill(cap * MIB, Array<number>(100).fill(200), false);
      // Each has 200 keys of 8 bytes and a header of 32.
      const held = lists.filled.filter(Boolean).length * 1_632;
      expect(held).toBeGreaterThan(0);
      expect(held, String(cap)).toBeLessThanOrEqual(
        Math.min(32 * 1024, 4 * keySlotBytes(cap * MIB)),
      );
      expect(lists.asked).toHaveLength(lists.filled.filter((is) => !is).length);
    }
  });

  it("ask for memory past that, and let go of the keys once the slot is filled", () => {
    const { filled, asked, sets } = fill(64 * MIB, Array<number>(40).fill(200), true);
    expect(filled).toEqual(Array(40).fill(true));
    // At least the keys as they are collected and encoded.
    expect(Math.min(...asked)).toBeGreaterThan(2 * 1_632);
    expect(sets.map((set) => set.heldBytes)).toEqual(Array(40).fill(0));
  });

  it("leave a slot of too many keys NULL without asking", () => {
    const { filled, asked } = fill(64 * MIB, [5_000, 10], false);
    expect(filled).toEqual([false, true]);
    expect(asked).toEqual([]);
  });
});
