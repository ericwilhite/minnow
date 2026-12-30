/**
 * Words as names. PostgreSQL reserves few words: every other one, also the name of a function or a
 * type, may name a column, a table or an output. The words are PostgreSQL's own: its keywords that
 * it lets name a column (`pg_get_keywords`), and the names of all its functions (`pg_proc`).
 *
 * Words it refuses are not asked: this engine takes some of them, which no test forbids.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

/** What a word names, in the places where the parser meets a name. */
const FORMS: Readonly<Record<string, (word: string) => readonly string[]>> = {
  column: (w) => [
    `CREATE TABLE n (id INT PRIMARY KEY, ${w} INT)`,
    `INSERT INTO n (id, ${w}) VALUES (1, 10), (2, 20)`,
    `SELECT ${w} FROM n ORDER BY ${w} DESC`,
    `SELECT ${w}, id FROM n WHERE ${w} = 20 AND ${w} > 1`,
    `SELECT n.${w} + ${w} AS x FROM n ORDER BY id`,
    `SELECT sum(${w}) AS s, max(${w} + 1) AS m FROM n GROUP BY ${w} ORDER BY ${w}`,
    `UPDATE n SET ${w} = ${w} + 1 WHERE id = 1`,
    `SELECT CASE WHEN ${w} IN (11) THEN ${w} END AS c FROM n ORDER BY id`,
    "DROP TABLE n",
  ],
  table: (w) => [
    `CREATE TABLE ${w} (id INT PRIMARY KEY)`,
    `INSERT INTO ${w} VALUES (1)`,
    `SELECT id, ${w}.id AS again FROM ${w}`,
    `DROP TABLE ${w}`,
  ],
  "output after AS": (w) => [
    `SELECT 1 AS ${w}`,
    `SELECT ${w} FROM (SELECT 1 AS ${w}) q ORDER BY ${w}`,
  ],
};

let pg: PGlite;
let core: StorageCore;
let keywords: string[];
let functions: string[];
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  const words = async (sql: string) =>
    (await pg.query<{ word: string }>(sql)).rows.map(({ word }) => word);
  // U: not reserved. C: not reserved, but not the name of a function or a type.
  keywords = await words("SELECT word FROM pg_get_keywords() WHERE catcode IN ('U', 'C')");
  functions = await words(`SELECT DISTINCT proname AS word FROM pg_proc
    WHERE proname ~ '^[a-z_][a-z0-9_]*$' AND proname NOT IN
      (SELECT word FROM pg_get_keywords() WHERE catcode NOT IN ('U', 'C')) ORDER BY 1`);
}, 60_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

async function ours(sql: string): Promise<unknown> {
  try {
    const result = await core.execute(sql);
    return "batches" in result
      ? oracleRows(result).map((row) => Object.values(row).map((v) => v ?? null))
      : [];
  } catch (error) {
    return String(error);
  }
}
async function theirs(sql: string): Promise<unknown> {
  return (await pg.query<Record<string, unknown>>(sql)).rows.map((row) =>
    Object.values(row).map((v) => (v === null ? null : Number(v))),
  );
}
const plain = (rows: unknown): string =>
  JSON.stringify(rows, (_, value: unknown) => (typeof value === "bigint" ? Number(value) : value));

it.each(Object.keys(FORMS))(
  "takes every word PostgreSQL does not reserve as a %s",
  async (form) => {
    const statements = FORMS[form];
    if (statements === undefined) throw new RangeError("No such form");
    expect(keywords.length).toBeGreaterThan(350);
    const different: string[] = [];
    for (const word of keywords) {
      for (const sql of statements(word)) {
        const [mine, wanted] = [plain(await ours(sql)), plain(await theirs(sql))];
        if (mine !== wanted) different.push(`${sql}: ${mine}, PostgreSQL ${wanted}`);
      }
      await ours("DROP TABLE IF EXISTS n");
    }
    expect(different).toEqual([]);
  },
  120_000,
);

it("reads the name of a function without parentheses as a column", async () => {
  expect(functions).toEqual(expect.arrayContaining(["now", "clock_timestamp", "lower", "count"]));
  const different: string[] = [];
  // Many columns a table: a table for each of some 2,500 names takes a minute.
  for (let at = 0; at < functions.length; at += 100) {
    const names = functions.slice(at, at + 100);
    const values = names.map((_, index) => index);
    await core.execute(`CREATE TABLE f (${names.map((name) => `${name} INT`).join(", ")})`);
    await core.execute(`INSERT INTO f (${names.join(", ")}) VALUES (${values.join(", ")})`);
    for (const [index, name] of names.entries()) {
      const mine = plain(await ours(`SELECT ${name} FROM f WHERE ${name} = ${String(index)}`));
      if (mine !== plain([[index]])) different.push(`${name}: ${mine}`);
    }
    await core.execute("DROP TABLE f");
  }
  expect(different).toEqual([]);
}, 120_000);
