/** Spellings PostgreSQL has beside the standard's: TRIM's, the clock's precision, bare labels. */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let pg: PGlite, db: MinnowDatabase;
beforeAll(async () => {
  pg = new PGlite();
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const setup = "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER)";
  await pg.exec(setup);
  await db.execute(setup);
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

/** Names and rows, or the SQLSTATE. */
async function postgres(sql: string): Promise<unknown> {
  try {
    const { fields, rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
    return [fields.map((field) => field.name), rows];
  } catch (error) {
    return (error as { code: string }).code;
  }
}
async function minnow(sql: string): Promise<unknown> {
  try {
    const result = await db.execute(sql);
    return [result.columns.map((column) => column.name), result.tuples()];
  } catch (error) {
    return (error as { sqlState?: string }).sqlState ?? String(error);
  }
}
const same = async (sql: string): Promise<unknown> => {
  const expected = await postgres(sql);
  expect(await minnow(sql), sql).toEqual(expected);
  return expected;
};

it("trims either end by each spelling of TRIM", async () => {
  const texts = ["' ab '", "'xabx'", "'xyxaxy'", "'x'", "''", "NULL", "'xa' || 'bx'"];
  let trimmed = 0;
  for (const side of ["", "LEADING ", "TRAILING ", "BOTH "])
    for (const text of texts) {
      const forms = [text, `FROM ${text}`];
      for (const characters of ["'x'", "'xy'", "' '", "''", "NULL"])
        forms.push(`${characters} FROM ${text}`, `${text}, ${characters}`);
      for (const form of forms)
        if (Array.isArray(await same(`SELECT TRIM(${side}${form}) AS v`))) trimmed++;
    }
  expect(trimmed).toBe(4 * texts.length * 12);
  for (const form of ["", "LEADING", "FROM", "LEADING FROM", "BOTH 'x' FROM", "TRAILING ,"])
    await same(`SELECT TRIM(${form})`);
  // The words are names when they are quoted.
  await same(`SELECT TRIM("leading") AS v FROM (SELECT ' z' AS "leading") q`);
});

it("takes the precision of the clock that it has, and refuses a coarser one", async () => {
  for (const clock of ["CURRENT_TIMESTAMP", "LOCALTIMESTAMP", "CURRENT_TIME", "LOCALTIME"]) {
    for (const digits of ["3", "4", "6", "9", "'3'", "3.5", "-1", "a", "3, 4"])
      await same(`SELECT ${clock}(${digits}) = ${clock}(${digits}) AS v`);
    for (const digits of ["0", "2"]) {
      const sql = `SELECT ${clock}(${digits}) IS NOT NULL AS v`;
      expect(await postgres(sql)).toEqual([["v"], [[true]]]);
      expect(await minnow(sql), sql).toBe("0A000");
    }
  }
  expect(await minnow("SELECT CURRENT_TIMESTAMP(3) = CURRENT_TIMESTAMP AS v")).toEqual([
    ["v"],
    [[true]],
  ]);
  await same("SELECT CURRENT_DATE(3)");
  await same("SELECT NOW(3)");
});

it("takes a RETURNING label without AS", async () => {
  for (const sql of [
    "INSERT INTO t VALUES (1, 10), (2, 20) RETURNING id k, a + 1 z, a",
    'UPDATE t SET a = a + 1 WHERE id = 1 RETURNING t.a "New", id AS id2, a b',
    "UPDATE t SET a = 1 RETURNING a b c",
    "UPDATE t SET a = 1 RETURNING * b",
    "UPDATE t SET a = 1 RETURNING a FROM",
    "DELETE FROM t WHERE id = 2 RETURNING id gone",
  ])
    await same(sql);
});
