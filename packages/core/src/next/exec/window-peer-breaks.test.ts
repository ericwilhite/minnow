/**
 * The peer-break pass of a grouped window sort (window-sort.ts `peerBreaksJob`) is sliced work.
 *
 * Law: ruling R23.2 (exec/slices.ts) — long loops check the task deadline per chunk of rows
 * (`SLICE_ROWS`) and comparator-bound work per `TICKS` comparisons (`Slice.tick`), so a job yields
 * and its cancellation (`runSliced`'s `between`) runs within a bounded amount of work. A partition
 * equal on its first window key is one run: before this fix its scan skipped the deadline check on
 * every equal row and its peer comparisons had none, so a 200,000-row partition ran 400,000 key
 * reads and then 200,000 comparisons between two checks (Astra 1.0 review, P3).
 *
 * Generated: partitions ordered on a first key of few or many distinct values, with a second key
 * of few or many distinct values in any order; slicing at every check (`Slice(0)`) gives the same
 * order and peer breaks as no slicing and as a stable reference sort. Then, over one 200,000-row
 * partition equal on its first key: the work between two yields stays within one row slice plus
 * one comparison tick, and a cancellation stops the pass well before its end.
 *
 * Limits: the first key's own MSD radix and merge passes have their own slicing (msdWords,
 * sort-keys.ts `mergeSortJob`); work is counted here in first-key reads and comparisons, not time.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { TaskClock } from "../task.js";
import { runSliced, Slice, SLICE_ROWS, TICKS, type SlicedJob } from "./slices.js";
import { peerBreaksJob } from "./window-sort.js";

function runToCompletion(job: SlicedJob<void>): number {
  let yields = 0;
  for (let step = job.next(); step.done !== true; step = job.next()) yields++;
  return yields;
}

function inputs(first: readonly number[]) {
  const n = first.length;
  // Ids ordered by the first key (stable), as the radix pass leaves them.
  const ids = Int32Array.from(
    Array.from({ length: n }, (_, id) => id).sort((a, b) => (first[a] ?? 0) - (first[b] ?? 0)),
  );
  const la = Uint32Array.from(ids, (id) => first[id] ?? 0);
  return { ids, la, ha: new Uint32Array(n), breaks: new Uint8Array(n), scratch: new Int32Array(n) };
}

it.each(seedsFor("window-peer-breaks", [0x9b01, 0x9b02]))(
  "orders ties and marks peers the same at every slicing (seed %i)",
  (seed) => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 3000 }),
        fc.constantFrom(1, 3, 1000),
        fc.constantFrom(1, 7, 5000),
        fc.integer(),
        (n, firstValues, secondValues, salt) => {
          const first = Array.from(
            { length: n },
            (_, i) => ((i * 7919 + salt) >>> 0) % firstValues,
          );
          const second = Array.from(
            { length: n },
            (_, i) => ((i * 104729 + salt * 31) >>> 0) % secondValues,
          );
          const compare = (a: number, b: number) => (second[a] ?? 0) - (second[b] ?? 0);
          const run = (slice: Slice) => {
            const input = inputs(first);
            input.breaks[0] = 1;
            runToCompletion(
              peerBreaksJob(
                input.ids,
                input.breaks,
                input.la,
                input.ha,
                null,
                input.scratch,
                0,
                n,
                compare,
                slice,
              ),
            );
            return { ids: [...input.ids], breaks: [...input.breaks] };
          };
          const sliced = run(new Slice(0));
          expect(sliced).toEqual(run(new Slice(Infinity)));
          // Reference: stable by (first, second); a peer break wherever either changes.
          const order = Array.from({ length: n }, (_, id) => id).sort(
            (a, b) => (first[a] ?? 0) - (first[b] ?? 0) || compare(a, b),
          );
          expect(sliced.ids).toEqual(order);
          expect(sliced.breaks).toEqual(
            order.map((id, k) => {
              const before = order[k - 1];
              return k === 0 ||
                first[id] !== first[before ?? 0] ||
                second[id] !== second[before ?? 0]
                ? 1
                : 0;
            }),
          );
        },
      ),
      { seed, numRuns: 60 },
    );
  },
);

/** One partition of `n` rows equal on its first key, its second key already in order. */
function equalPartition(n: number) {
  let work = 0;
  const input = inputs(new Array<number>(n).fill(5));
  // Each read of a first-key word is one unit of work, as is each comparison.
  const la = new Proxy(input.la, {
    get(target, property) {
      if (typeof property === "string" && /^\d+$/u.test(property)) work++;
      return Reflect.get(target, property, target) as unknown;
    },
  });
  const compare = (a: number, b: number) => {
    work++;
    return a - b;
  };
  const clock = new TaskClock(() => work);
  return {
    clock,
    work: () => work,
    job: (slice: Slice) =>
      peerBreaksJob(
        input.ids,
        input.breaks,
        la,
        input.ha,
        null,
        input.scratch,
        0,
        n,
        compare,
        slice,
      ),
  };
}

it("yields within one row slice and one comparison tick inside an equal-key partition", () => {
  const n = 200_000;
  const partition = equalPartition(n);
  // Due after one unit of work since its task began: every check yields.
  const slice = new Slice(1, partition.clock);
  partition.clock.begin();
  const job = partition.job(slice);
  let last = 0,
    widest = 0,
    yields = 0;
  for (let step = job.next(); step.done !== true; step = job.next()) {
    yields++;
    widest = Math.max(widest, partition.work() - last);
    last = partition.work();
    partition.clock.begin();
  }
  widest = Math.max(widest, partition.work() - last);
  // Two first-key reads per row between row checks; a merge pass over presorted ids and the
  // peer comparisons check every TICKS comparisons.
  expect(widest).toBeLessThanOrEqual(2 * SLICE_ROWS + 2 * TICKS);
  expect(yields).toBeGreaterThan(n / TICKS);
});

it("a cancellation stops an equal-key partition's pass within a slice", async () => {
  const n = 200_000;
  const partition = equalPartition(n);
  const slice = new Slice(1, partition.clock);
  partition.clock.begin();
  const reason = new Error("cancelled");
  let resumptions = 0;
  let atCancel = 0;
  await expect(
    runSliced(partition.job(slice), slice, () => {
      if (++resumptions === 3) {
        atCancel = partition.work();
        throw reason;
      }
    }),
  ).rejects.toBe(reason);
  // Before the fix the first yield came only after the whole scan (2 reads per row).
  expect(atCancel).toBeLessThanOrEqual(3 * (2 * SLICE_ROWS + 2 * TICKS));
  expect(atCancel).toBeLessThan(2 * n);
});
