/** Each external helper must fit its actual step and its constructed slot, under pressure. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { seededExamples, seedsFor } from "../../testing/seeds.js";
import { createReach, AGG_CALL_PROGRESS_REACH } from "../../testing/reach.js";
import { oracleRows } from "./differential-adapter.js";
import { withPinnedProgressCompetitor } from "./progress-pressure.test-support.js";
import { StorageCore } from "./storage-core.js";

const shapes = [
  ["max(a) v", "max"],
  ["min(a) v", "min"],
  ["min(DISTINCT 'k'::text) k,max(a) v", "omitted extrema DISTINCT"],
  ["min(DISTINCT a) k,max(a) v", "wide extrema DISTINCT"],
  ["count(DISTINCT i) n,max(a) v", "preceding DISTINCT"],
  ["max(a) v,count(DISTINCT i) n", "following DISTINCT"],
  ["count(DISTINCT a) n,max(a) v", "wide DISTINCT"],
] as const;

afterEach(() => vi.restoreAllMocks());
const seeds = seedsFor("next-agg-call-progress", [0xb7a3, 0xb7a4]);
const reach = createReach("external call progress", AGG_CALL_PROGRESS_REACH);
afterAll(() => {
  reach.assertReached();
});

it.each(seeds)(
  "funds constructed variable-transition and DISTINCT helper steps seed%i",
  async (seed) => {
    const core = await new StorageCore().open(),
      pg = new PGlite();
    try {
      await pg.waitReady;
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 0, max: shapes.length - 1 }),
          fc.integer({ min: 580000, max: 810000 }),
          fc.boolean(),
          fc.boolean(),
          async (shape, width, unicode, cancel) => {
            reach.beginHistory();
            await withPinnedProgressCompetitor(
              core,
              { cancel, cancelOn: "borrow" },
              async (observed) => {
                const selected = shapes[shape];
                if (!selected) throw new Error("missing aggregate shape");
                const [calls, name] = selected;
                const sql = `SELECT ${calls} FROM (SELECT $1::text a,i FROM generate_series(1,4)g(i))q`;
                const args = [unicode ? "汉".repeat(Math.floor(width / 3)) : "x".repeat(width)];
                if (cancel) {
                  await expect(core.execute(sql, args)).rejects.toMatchObject({
                    sqlState: "57014",
                  });
                  expect(observed.cancelled).toBe(true);
                  reach.reach("cancelled");
                } else {
                  const result = await core.execute(sql, args);
                  if (result.kind !== "rows" || !("batches" in result))
                    throw new Error("missing aggregate rows");
                  expect(oracleRows(result)).toEqual((await pg.query(sql, args)).rows);
                  reach.reach(name);
                  reach.reach("PG exact");
                }
                expect(observed.pinned).toBe(true);
                expect(observed.loans).toBeGreaterThan(0);
                reach.reach("pinned competitor");
                if (observed.callLoans > 0) reach.reach("transition loan");
                reach.reach(unicode ? "UTF8" : "ASCII");
              },
            );
          },
        ),
        {
          seed,
          ...seededExamples(seed, seeds, 3, [
            [0, 800000, false, false],
            [1, 800000, true, false],
            [2, 600000, false, false],
            [3, 800000, false, false],
            [4, 800000, true, false],
            [5, 800000, false, false],
            [6, 800000, false, false],
            [0, 800000, false, true],
            [2, 600000, true, true],
          ]),
          endOnFailure: true,
        },
      );
    } finally {
      vi.restoreAllMocks();
      await core.close();
      await pg.close();
    }
  },
  180000,
);
