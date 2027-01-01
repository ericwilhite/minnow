/** Native retention witness while an early-stopped cursor remains live across cache eviction. */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { seedsFor } from "../packages/core/src/testing/seeds.js";
import {
  createReach,
  WRITE_RANGE_NAVIGATION_LIFETIME_STATES,
} from "../packages/core/src/testing/reach.js";
import { startLifetimeWorker, type LifetimeWorker } from "./lifetime-worker.js";
import type { NavigationLifetimeCase } from "./write-navigation-lifetime-probe.mts";

type ProbeResult = Array<NavigationLifetimeCase & { witnesses: number; retainedBytes: number }>;
let worker: LifetimeWorker<NavigationLifetimeCase[], ProbeResult>;
beforeAll(() => {
  worker = startLifetimeWorker(["--expose-gc", "scripts/write-navigation-lifetime-probe.mts"]);
});
afterAll(() => worker.close());

const reach = createReach(
  "evicted navigation native lifetime",
  WRITE_RANGE_NAVIGATION_LIFETIME_STATES,
);
for (const seed of seedsFor("next-write-navigation-lifetime", [0xb3d2]))
  it(`does not root evicted payload from a live cursor (seed ${String(seed)})`, async () => {
    const all = [1024, 16384, 131072].flatMap((rows) =>
      (["desc", "bounded asc", "bounded desc"] as const).map((mode) => ({ rows, mode })),
    );
    await fc.assert(
      fc.asyncProperty(
        fc.shuffledSubarray(all, { minLength: all.length, maxLength: all.length }),
        async (plan) => {
          const data = await worker.run(plan);
          expect(data).toHaveLength(9);
          for (const s of data) {
            expect(s.retainedBytes).toBe(0);
            expect(s.witnesses).toBeGreaterThanOrEqual(2);
            reach.beginHistory();
            reach.reach(s.mode);
            reach.reach(
              s.rows === 1024 ? "1024 keys" : s.rows === 16384 ? "16384 keys" : "131072 keys",
            );
          }
        },
      ),
      { seed, numRuns: 6, endOnFailure: true },
    );
    reach.assertReached();
  }, 120000);
