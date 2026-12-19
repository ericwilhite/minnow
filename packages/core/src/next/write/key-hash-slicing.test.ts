/**
 * A sorted key-delta traversal (`KeyDelta.forEachSorted`) checks its cancellation and the task
 * clock at a bounded interval of entries, whatever the keys' fan-out.
 *
 * Law: ruling R23.2/R23.5 (exec/slices.ts, task.ts) — long loops check the deadline per chunk of
 * work; `check` (the traversal's cancellation) runs at every checkpoint. The traversal walked 128
 * keys between its outer checkpoints and counted entries per key, so keys of up to 127 entries
 * never reached the per-key interval: 128 keys × 127 entries (16,256 visits) ran between two
 * checks (Astra 1.0 review, P3). The count now carries across keys.
 *
 * Generated: deltas of many keys with a fan-out from 3 to 127 entries (in row order, reverse or
 * shuffled); every entry is visited once in (key, row) order, and at most 256 visits fall
 * between two checks. A check that throws (a cancellation) stops the traversal within that bound.
 *
 * Limits: work is counted in visits, not time; the two-entry fast path and single-entry runs keep
 * their per-128-key outer checkpoint, which bounds them already.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { KeyDelta } from "./key-hash.js";

const BOUND = 256;

function build(keys: number, fanOut: number, order: "forward" | "reverse" | "shuffled"): KeyDelta {
  const delta = new KeyDelta();
  const key = new Uint8Array(4);
  for (let e = 0; e < fanOut; e++)
    for (let k = 0; k < keys; k++) {
      new DataView(key.buffer).setUint32(0, k);
      const row =
        order === "forward" ? e : order === "reverse" ? fanOut - e : (e * 7919 + k * 31) % 100_003;
      delta.add(key, 0, 4, k * 1_000_000 + row + 1, 1, false);
    }
  return delta;
}

it.each(seedsFor("key-hash-slicing", [0x4b01, 0x4b02]))(
  "visits every entry in order with at most 256 visits between checks (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 130, max: 400 }),
        fc.integer({ min: 3, max: 127 }),
        fc.constantFrom("forward" as const, "reverse" as const, "shuffled" as const),
        async (keys, fanOut, order) => {
          const delta = build(keys, fanOut, order);
          const rows: number[] = [];
          let since = 0,
            widest = 0;
          await delta.forEachSorted(
            Infinity,
            (_arena, _start, _end, rowId) => {
              rows.push(rowId);
              since++;
            },
            null,
            () => {
              widest = Math.max(widest, since);
              since = 0;
            },
          );
          widest = Math.max(widest, since);
          expect(rows).toHaveLength(keys * fanOut);
          // Key k's rows are k × 1e6 + …: sorted keys and rows within a key make the whole list
          // ascending.
          expect(rows).toEqual([...rows].sort((a, b) => a - b));
          expect(widest, `${String(keys)} keys of ${String(fanOut)}`).toBeLessThanOrEqual(BOUND);
          delta.releaseCharge();
        },
      ),
      { seed, numRuns: 25 },
    );
  },
);

it("a throwing check stops a traversal of 128-key slices of 127 entries within the bound", async () => {
  // In row order: no chain is sorted (`sortIndices` checks on its own), only walked.
  const delta = build(256, 127, "forward");
  const reason = new Error("cancelled");
  let visits = 0,
    checks = 0;
  const run = async () =>
    delta.forEachSorted(
      Infinity,
      () => {
        visits++;
      },
      null,
      () => {
        if (++checks === 4) throw reason;
      },
    );
  await expect(run()).rejects.toBe(reason);
  expect(visits).toBeLessThanOrEqual(3 * BOUND);
  delta.releaseCharge();
});
