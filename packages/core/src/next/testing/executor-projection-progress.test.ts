/** Reachable projection outputs must progress under ordinary competing pressure. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, expect, it, vi } from "vitest";
import { seededExamples, seedsFor } from "../../testing/seeds.js";
import { createReach, PROJECTION_PROGRESS_REACH } from "../../testing/reach.js";
import { oracleRows } from "./differential-adapter.js";
import { withPinnedProgressCompetitor } from "./progress-pressure.test-support.js";
import { StorageCore } from "./storage-core.js";

const shapes = [
  ["CASE WHEN i=1 THEN $1::text ELSE 'k'::text END", "CASE"],
  ["coalesce(NULL::text, nullif($1::text,'absent'::text), 'k'::text)", "nested COALESCE NULLIF"],
  ["CASE WHEN i=1 THEN a ELSE 'k'::text END", "column CASE"],
  ["coalesce('k'::text, $1::text)", "short reachable branch"],
] as const;

afterEach(() => vi.restoreAllMocks());
const projectionSeeds = seedsFor("next-projection-progress", [0xb7b1, 0xb7b2]);
const projectionReach = createReach("projection progress", PROJECTION_PROGRESS_REACH);
afterAll(() => {
  projectionReach.assertReached();
});

it.each(projectionSeeds)(
  "projects reachable wide branches under competing pressure seed%i",
  async (seed) => {
    const core = await new StorageCore().open(),
      pg = new PGlite();
    const reach = projectionReach;
    try {
      await pg.waitReady;
      await core.execute("CREATE TABLE projection_values(a TEXT,i INTEGER,h INTEGER)");
      await pg.exec("CREATE TABLE projection_values(a TEXT,i INTEGER,h INTEGER)");
      let history = 0;
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 0, max: shapes.length - 1 }),
          fc.integer({ min: 580000, max: 810000 }),
          fc.boolean(),
          fc.boolean(),
          fc.integer({ min: 0, max: 2 }),
          fc.boolean(),
          async (shape, width, unicode, cancel, input, direct) => {
            reach.beginHistory();
            history++;
            const value =
              input === 1
                ? null
                : input === 2
                  ? "absent"
                  : unicode
                    ? "汉".repeat(Math.floor(width / 3))
                    : "x".repeat(width);
            if (shape === 2) {
              await core.writeBatch(
                "insertBatch",
                "projection_values",
                [1, 2].map((i) => ({ a: value, i, h: history })),
              );
              for (const i of [1, 2])
                await pg.query("INSERT INTO projection_values VALUES($1,$2,$3)", [
                  value,
                  i,
                  history,
                ]);
            }
            await withPinnedProgressCompetitor(
              core,
              { cancel, cancelOn: "reserve" },
              async (observed) => {
                const selected = shapes[shape];
                if (!selected) throw new Error("missing aggregate shape");
                const [expression, name] = selected;
                const source =
                  shape === 2
                    ? `(SELECT a,i FROM projection_values WHERE h=${String(history)})src`
                    : "(SELECT $1::text a,i FROM generate_series(1,2)g(i))src";
                const sql = direct
                  ? `SELECT ${expression} k FROM ${source}`
                  : `SELECT count(*) n FROM (SELECT ${expression} k FROM ${source})q GROUP BY k`;
                const args = shape === 2 ? [] : [value];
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
                  const canonical = (rows: readonly unknown[]) =>
                    rows.map((row) => JSON.stringify(row)).sort();
                  expect(canonical(oracleRows(result))).toEqual(
                    canonical((await pg.query(sql, args)).rows),
                  );
                  reach.reach(name);
                  reach.reach("PG exact");
                  if (direct && input === 0) reach.reach("wide result delivery");
                  if (input === 1) reach.reach("NULL input");
                  if (shape === 1 && input === 2) reach.reach("NULLIF equal");
                }
                expect(observed.pinned).toBe(true);
                reach.reach("pinned competitor");
                reach.reach(unicode ? "UTF8" : "ASCII");
              },
            );
          },
        ),
        {
          ...seededExamples(seed, projectionSeeds, 8, [
            [0, 800000, false, false, 0, false],
            [1, 800000, true, false, 0, false],
            [2, 800000, false, false, 0, false],
            [3, 800000, false, false, 0, false],
            [0, 800000, false, true, 0, false],
            [0, 800000, false, false, 1, false],
            [1, 800000, false, false, 2, false],
            [0, 800000, false, false, 0, true],
            [2, 800000, true, false, 0, true],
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
