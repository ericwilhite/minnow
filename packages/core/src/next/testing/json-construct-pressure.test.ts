/** Constructor growth must retire its graph before a cancellable complete admission. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { seededExamples, seedsFor } from "../../testing/seeds.js";
import { createReach, JSON_CONSTRUCT_PRESSURE_REACH } from "../../testing/reach.js";
import { runJsonPressureHistory } from "./json-pressure.test-support.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
});

const seeds = seedsFor("next-json-construction-pressure", [0xb6d2, 0xb6d3]);
const reach = createReach<string>("JSON constructor pressure", JSON_CONSTRUCT_PRESSURE_REACH);
afterAll(() => {
  reach.assertReached();
});

it.each(seeds)(
  "spills/waits or cancels growth without a memory refusal (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.integer({ min: 60000, max: 80000 }),
        fc.boolean(),
        fc.boolean(),
        async (length, cancel, except) => {
          const value = '\u0001汉"\\'.repeat(length),
            base = `SELECT json_build_object('a',$1::text,'b',json_build_array(NULL,3))::text j`,
            sql = except ? `(${base}) EXCEPT SELECT NULL::text j` : base;
          await runJsonPressureHistory({
            pg,
            capBytes: 32 << 20,
            sql,
            value,
            cancel,
            except,
            blockerMode: "spillable",
            checkCapacity: (maxCapacity) => {
              expect(maxCapacity).toBeGreaterThan(4096);
            },
            reach,
          });
        },
      ),
      {
        seed,
        ...seededExamples(seed, seeds, 4, [
          [60000, false, false],
          [60000, true, false],
          [60000, false, true],
          [60000, true, true],
        ]),
      },
    );
  },
  120000,
);
