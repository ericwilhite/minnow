/** Aggregate growth must retire its graph before a cancellable complete admission. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { seededExamples, seedsFor } from "../../testing/seeds.js";
import { createReach, JSON_AGGREGATE_PRESSURE_REACH } from "../../testing/reach.js";
import { runJsonPressureHistory } from "./json-pressure.test-support.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
});

const seeds = seedsFor("next-json-aggregation-pressure", [0xb708, 0xb709]);
const reach = createReach<string>("JSON aggregate pressure", JSON_AGGREGATE_PRESSURE_REACH);
afterAll(() => {
  reach.assertReached();
});

it.each(seeds)(
  "spills/waits or cancels growth without a memory refusal (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 4096, max: 4608 }),
        fc.boolean(),
        fc.boolean(),
        async (length, cancel, except) => {
          // 64 MiB funds the existing retaining-parent recipe (34+ MiB here).
          const value = '\u0001汉"\\'.repeat(length),
            base = `SELECT json_agg($1::text) j FROM generate_series(1,96)`,
            // Keep the retaining-parent seam in this suite without masking the separately
            // recorded pre-existing EXCEPT compound-loan defect for multi-MiB TEXT keys.
            sql = except
              ? `(SELECT j->>0 AS j FROM (${base})a) EXCEPT SELECT NULL::text j`
              : `SELECT j::text j FROM (${base})a`;
          await runJsonPressureHistory({
            pg,
            capBytes: 64 << 20,
            sql,
            value,
            cancel,
            except,
            blockerMode: "progress",
            checkCapacity: (maxCapacity) => {
              if (except) expect(maxCapacity).toBeGreaterThan(4096);
              else expect(maxCapacity).toBe(0);
            },
            reach,
          });
        },
      ),
      {
        seed,
        ...seededExamples(seed, seeds, 4, [
          [4096, false, false],
          [4096, true, false],
          [4096, false, true],
          [4096, true, true],
        ]),
      },
    );
  },
  120000,
);
