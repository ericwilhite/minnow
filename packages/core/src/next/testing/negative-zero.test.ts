/**
 * PostgreSQL has `%`, `MOD`, and `DIV` only for integers and NUMERIC, neither of which has a
 * negative zero, so `-4 % 4` is 0; float8 `SIGN(-0)` is 0 too. INTEGER columns never store `-0`,
 * while DOUBLE PRECISION preserves `-0` as IEEE 754 float8 does.
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const negativeZeros = (rows: ReadonlyArray<Record<string, unknown>>): string[] =>
  rows.flatMap((row, index) =>
    Object.entries(row)
      .filter(([, value]) => Object.is(value, -0))
      .map(([name]) => `row ${String(index)} ${name}`),
  );

async function open(): Promise<MinnowDatabase> {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await database.execute(
    "CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, n NUMERIC, d DOUBLE PRECISION, g TEXT)",
  );
  await database.execute(
    "INSERT INTO t VALUES (-4, -4, -4, -0.4, 'a'), (0, 0, 0, 0, 'a'), (4, 4, 4, 0.4, 'b')",
  );
  return database;
}

describe("negative zero", () => {
  it.each([
    ["a projection", "SELECT id % 4 AS r, MOD(i, 4) AS m FROM t"],
    ["a filtered projection", "SELECT i % 2 AS r FROM t WHERE i < 0"],
    ["a constant", "SELECT -4 % 4 AS r, MOD(-4, 2) AS m, DIV(-1, 4) AS d, SIGN(-0.0) AS s"],
    ["a parameter", "SELECT i % $1 AS r, MOD(i, $2) AS m FROM t", [4, 2]],
    ["a correlated subquery", "SELECT (SELECT u.i % 4 FROM t u WHERE u.id = t.id) AS r FROM t"],
    ["a group key", "SELECT g, id % 4 AS r, COUNT(*) AS n FROM t GROUP BY g, id % 4 ORDER BY g, r"],
    ["an aggregate argument", "SELECT MIN(i % 4) AS lo, MAX(i % 4) AS hi FROM t"],
    ["DIV and SIGN", "SELECT DIV(i, 8) AS q, SIGN(d * 0) AS s, n % 2 AS r FROM t"],
  ] as const)("is never a remainder, quotient, or sign in %s", async (_shape, sql, params?) => {
    const database = await open();
    try {
      const result = await database.query(sql, params === undefined ? undefined : [...params]);
      const rows = result.rows();
      expect(rows.length).toBeGreaterThan(0);
      expect(negativeZeros(rows)).toEqual([]);
    } finally {
      await database.close();
    }
  });

  it("is never stored in an integer column", async () => {
    const database = await open();
    try {
      await database.execute("INSERT INTO t VALUES (10, -0, 1, 1, 'c')");
      await database.execute("INSERT INTO t VALUES (11, $1, 1, 1, 'c')", [-0]);
      await database.execute("UPDATE t SET i = $1 WHERE id = 4", [-0]);
      await database.insert("t", [{ id: 12, i: -0, n: "1", d: 1, g: "c" }]);
      const result = (await database.query("SELECT id, i FROM t WHERE i = 0 ORDER BY id")).rows();
      expect(result.map((row) => row.id)).toEqual([0, 4, 10, 11, 12]);
      expect(negativeZeros(result)).toEqual([]);
    } finally {
      await database.close();
    }
  });

  it("is kept by double precision, as PostgreSQL's float8 keeps it", async () => {
    const database = await open();
    try {
      await database.execute(
        "INSERT INTO t VALUES (13, 1, 1, CAST('-0' AS DOUBLE PRECISION), 'c')",
      );
      const stored = (await database.query("SELECT d FROM t WHERE id = 13")).rows();
      expect(Object.is(stored[0]?.d, -0)).toBe(true);
      const negated = (await database.query("SELECT -d AS m FROM t WHERE id = 0")).rows();
      expect(Object.is(negated[0]?.m, -0)).toBe(true);
    } finally {
      await database.close();
    }
  });
});
