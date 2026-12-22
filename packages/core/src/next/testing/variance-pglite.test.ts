/**
 * VAR_* and STDDEV_* against PostgreSQL (PGlite), the authority: one value (the sample form is
 * NULL), integer products past int4 and int8, and float spreads that cancel below zero.
 */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const FUNCTIONS = [
  "variance",
  "var_samp",
  "var_pop",
  "stddev",
  "stddev_samp",
  "stddev_pop",
] as const;
/** The same value: PostgreSQL rounds a deviation to its variance's scale, SQRT to a finer one. */
function same(actual: unknown, expected: unknown): boolean {
  if (actual === null || expected === null) return actual === expected;
  return Math.abs(Number(actual) - Number(expected)) <= 1e-9 * Math.abs(Number(expected));
}

it("variance and standard deviation match PostgreSQL per group", async () => {
  const pg = new PGlite();
  await pg.waitReady;
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      "CREATE TABLE v(id INT PRIMARY KEY, g INT, i INT, b BIGINT, n NUMERIC, f DOUBLE PRECISION)",
      `INSERT INTO v VALUES
        (1, 1, 10, 10, 1.5, 1.5), (2, 1, 20, 20, 2.5, 2.5),
        (3, 2, 5, 5, 5, 5),
        (4, 3, NULL, NULL, NULL, NULL),
        (5, 4, 50000, 5000000000, 0.1, 0.1), (6, 4, 60000, 5000000001, 0.1, 0.1),
        (7, 4, 70000, 5000000002, 0.1, 0.1)`,
    ]) {
      await pg.query(sql);
      await db.execute(sql);
    }
    for (const fn of FUNCTIONS)
      for (const column of ["i", "b", "n", "f"])
        for (const sql of [
          `SELECT g, ${fn}(${column}) AS x FROM v GROUP BY g ORDER BY g`,
          `SELECT 0 AS g, ${fn}(${column}) AS x FROM v`,
          `SELECT 0 AS g, ${fn}(${column}) AS x FROM v WHERE false`,
        ]) {
          const expected = (await pg.query<{ g: number; x: unknown }>(sql)).rows;
          const actual = (await db.execute(sql)).rows() as Array<{ g: number; x: unknown }>;
          expect(
            actual.map((row) => row.g),
            sql,
          ).toEqual(expected.map((row) => row.g));
          for (const [index, row] of expected.entries())
            expect(
              same(actual[index]?.x, row.x),
              `${sql}: ${String(actual[index]?.x)} against ${String(row.x)}`,
            ).toBe(true);
        }
  } finally {
    await owner.close();
    await pg.close();
  }
}, 60_000);
