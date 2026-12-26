/** The saved set can exceed a restore cap even though every individual group fits. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { CollectSink } from "../join-fixtures.js";
import { withRestoredAggregate } from "./restored-fixture.test-support.js";

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60000);
afterAll(async () => {
  await pg.close();
});

it.each(seedsFor("aggregate-restored-set-over-cap", [0xb4dd, 0xb4de]))(
  "restores individually fitting groups when the saved set exceeds the new cap (seed %i)",
  async (seed) => {
    const reach = createReach("restore set over cap", [
      "prefix above cap",
      "one group fits",
      "bounded sort spill",
      "uninterrupted exact",
      "PG exact",
      "zero",
    ]);
    await fc.assert(
      fc.asyncProperty(fc.integer({ min: 520, max: 560 }), async (groups) => {
        reach.beginHistory();
        const size = 16384;
        const result = new CollectSink();
        await withRestoredAggregate({
          groups,
          size,
          sink: result,
          onSaved: ({ residentBytes, capBytes }) => {
            expect(residentBytes).toBeGreaterThan(capBytes);
            reach.reach("prefix above cap");
            expect(4 * size + (128 << 10)).toBeLessThan(capBytes);
            reach.reach("one group fits");
          },
          run: async ({ operator, control, initialWritten }) => {
            await operator.finish();
            expect(operator.profile.spilledBytes).toBeGreaterThan(initialWritten);
            reach.reach("bounded sort spill");
            const exact = (rows: ReadonlyArray<readonly unknown[]>) =>
              new Map(rows.map((row) => [row[0], row[1]]));
            expect(exact(result.rows)).toEqual(exact(control.rows));
            reach.reach("uninterrupted exact");
            const expected = await pg.query<{ g: number; v: string }>(
              `SELECT g,min(v) v FROM (SELECT g,repeat('z',${String(size)}) v FROM generate_series(0,${String(groups - 1)}) g UNION ALL SELECT g,repeat(CASE WHEN g%2=0 THEN 'a' ELSE 'z' END,${String(size)}) FROM generate_series(0,${String(groups - 1)}) g) t GROUP BY g`,
            );
            expect(exact(result.rows)).toEqual(new Map(expected.rows.map((row) => [row.g, row.v])));
            reach.reach("PG exact");
          },
        });
        reach.reach("zero");
      }),
      { seed, numRuns: 2 },
    );
    reach.assertReached();
  },
  120000,
);
