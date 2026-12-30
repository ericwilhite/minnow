/** SQL REAL defaults of an added column, which only the executor's cast rounds as PostgreSQL does:
 * existing rows read its exact value, and overflow and underflow refuse with 22003 before the
 * catalog changes. A Float64 shortcut would approximate them.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { CATALOG_REAL_BACKFILL_REACH, createReach } from "../../testing/reach.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

for (const seed of seedsFor("next-catalog-real-backfill-refusal", [0xb7ee, 0xb7ef]))
  it(`fills REAL as the executor casts it, or refuses before catalog mutation seed ${String(seed)}`, async () => {
    const pg = new PGlite(),
      reach = createReach("REAL backfill boundary", CATALOG_REAL_BACKFILL_REACH);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom("ordinary", "overflow", "underflow"),
          fc.integer({ min: -1000, max: 1000 }),
          async (kind, n) => {
            reach.beginHistory();
            const value =
              kind === "ordinary"
                ? n + 0.125
                : (n < 0 ? -1 : 1) *
                  (Math.abs(n) + 2) *
                  (kind === "overflow" ? 2 ** 128 : Number.MIN_VALUE);
            const source = String(value),
              core = await new StorageCore().open();
            try {
              let pgState = "rows",
                expected: unknown[] = [];
              try {
                expected = (await pg.query(`SELECT CAST(${source} AS REAL) x`)).rows;
              } catch (error) {
                if (!error || typeof error !== "object" || !("code" in error)) throw error;
                pgState = String(error.code);
              }
              expect(pgState).toBe(kind === "ordinary" ? "rows" : "22003");
              await core.execute("CREATE TABLE f(id INTEGER PRIMARY KEY)");
              await core.execute("INSERT INTO f VALUES (1)");
              const before = core.harness.path.catalog.encode();
              const alter = core.execute(`ALTER TABLE f ADD COLUMN x REAL DEFAULT ${source}`);
              if (kind === "ordinary") {
                await alter;
                const result = await core.execute("SELECT x FROM f");
                if (!("batches" in result)) throw new Error("Expected rows");
                expect(oracleRows(result)).toEqual(expected);
              } else {
                await expect(alter).rejects.toMatchObject({ sqlState: "22003" });
                expect(core.harness.path.catalog.encode()).toEqual(before);
                reach.reach("catalog unchanged");
              }
              reach.reach(kind);
            } finally {
              await core.close();
            }
            expect(core.harness.governor.usedBytes).toBe(0);
            reach.reach("zero resources");
          },
        ),
        {
          seed,
          numRuns: 12,
          examples: [
            ["ordinary", 0],
            ["overflow", 1],
            ["underflow", 1],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  }, 120_000);
