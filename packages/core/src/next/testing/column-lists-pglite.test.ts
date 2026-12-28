/**
 * A column list after a source's name may name only its first columns: the others keep their own
 * names, whatever kind of source it is, and more names than columns are refused (42P10).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const SETUP = [
  "CREATE TABLE t (id INTEGER PRIMARY KEY, a INTEGER, b TEXT)",
  "INSERT INTO t VALUES (1, 10, 'x'), (2, 20, 'y')",
  "CREATE VIEW v AS SELECT id, a, b FROM t",
];
const BODIES = [
  "SELECT id, a, b FROM t",
  "SELECT * FROM t",
  "SELECT * FROM v",
  "SELECT t.*, a + 1 AS c FROM t",
  "SELECT * FROM t UNION SELECT * FROM v",
  "SELECT id, a, b FROM t UNION ALL SELECT id, a, b FROM t",
  "VALUES (1, 10, 'x'), (2, 20, 'y')",
  "VALUES (1, 10, 'x')",
  "SELECT * FROM t ORDER BY a DESC LIMIT 1",
  "SELECT id, max(a) AS a, max(b) AS b FROM t GROUP BY id",
  "SELECT * FROM t JOIN (SELECT * FROM t) u(id, h) USING (id)",
];
const LISTS = [
  "(x)",
  "(x, y)",
  "(x, y, z)",
  "(a)",
  "(b)",
  "(b, a)",
  "(x, x)",
  "(x, y, z, w, v, u, s)",
];
const once = (body: string): string => `SELECT *, random() >= 0 AS r FROM (${body}) s`;
const RECURSIVE = "SELECT * FROM t UNION ALL SELECT id + 10, a, b FROM r WHERE id < 10";
/** Each source with a place for a list: what comes before the SELECT, and its FROM. */
const SOURCES: Array<(list: string) => readonly [string, string]> = [
  (list) => ["", `t q${list}`],
  (list) => ["", `v q${list}`],
  (list) => ["", `t, LATERAL (SELECT t.a, 5 AS k) q${list}`],
  (list) => [`WITH RECURSIVE r AS (${RECURSIVE}) `, `r q${list}`],
  (list) => [`WITH RECURSIVE r AS (${RECURSIVE}), q${list} AS (SELECT * FROM r) `, "q"],
  ...BODIES.flatMap((body) => [
    (list: string) => ["", `(${body}) q${list}`] as const,
    (list: string) => [`WITH q${list} AS (${body}) `, "q"] as const,
    (list: string) => [`WITH q${list} AS MATERIALIZED (${body}) `, "q"] as const,
    // The list of the CTE and one of the reference to it.
    (list: string) => [`WITH p${list} AS (${body}) `, "p q(m)"] as const,
    // A volatile function: the CTE is computed once, and each reference reads its rows.
    (list: string) => [`WITH q${list} AS (${once(body)}) `, "q"] as const,
    (list: string) => [`WITH p AS (${once(body)}) `, `p q${list}`] as const,
  ]),
];
const SELECTS = [
  "*",
  "x",
  "q.a",
  "b",
  "to_jsonb(q) AS j",
  "row_to_json(q)::text AS j",
  "jsonb_agg(q) IS NULL AS n",
];

let pg: PGlite, db: MinnowDatabase;
beforeAll(async () => {
  pg = new PGlite();
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) {
    await pg.exec(sql);
    await db.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

/** The names and the sorted rows of a result, or its SQLSTATE. */
async function postgres(sql: string): Promise<unknown> {
  try {
    const { fields, rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
    return [fields.map((field) => field.name), rows.map((row) => JSON.stringify(row)).sort()];
  } catch (error) {
    return (error as { code: string }).code;
  }
}
async function minnow(sql: string): Promise<unknown> {
  try {
    const result = await db.execute(sql);
    const json = result.columns.map((column) => column.sqlType.startsWith("json"));
    const rows = result
      .tuples()
      .map((row) =>
        JSON.stringify(
          row.map((value, at) =>
            json[at] === true && typeof value === "string" ? (JSON.parse(value) as unknown) : value,
          ),
        ),
      );
    return [result.columns.map((column) => column.name), rows.sort()];
  } catch (error) {
    return (error as { sqlState?: string }).sqlState ?? String(error);
  }
}

it("names the first columns of every kind of source and leaves the others", async () => {
  const seen = { rows: 0, "42P10": 0, "42702": 0, "42703": 0 };
  const wrong: string[] = [];
  for (const source of SOURCES)
    for (const list of LISTS)
      for (const select of SELECTS) {
        const [before, from] = source(list);
        const sql = `${before}SELECT ${select} FROM ${from}`;
        const expected = await postgres(sql);
        const actual = await minnow(sql);
        if (JSON.stringify(actual) !== JSON.stringify(expected))
          wrong.push(
            `${sql}\n  PostgreSQL ${JSON.stringify(expected)}\n  Minnow ${JSON.stringify(actual)}`,
          );
        seen[typeof expected === "string" ? (expected as keyof typeof seen) : "rows"]++;
      }
  expect(wrong.length, wrong.slice(0, 20).join("\n")).toBe(0);
  for (const [outcome, count] of Object.entries(seen)) expect(count, outcome).toBeGreaterThan(50);
}, 120_000);

it("names the columns of the sources of UPDATE and DELETE", async () => {
  for (const sql of [
    "UPDATE t SET a = q.a + q.x FROM (SELECT * FROM t) q(x) WHERE q.x = t.id RETURNING *",
    "DELETE FROM t USING (SELECT * FROM t) q(x) WHERE q.x = t.id AND q.a > 15 RETURNING *",
  ])
    expect(await minnow(sql), sql).toEqual(await postgres(sql));
});

it("follows a column that is added after the statement is prepared", async () => {
  const sql = "SELECT * FROM (SELECT * FROM grows) q(x)";
  for (const step of [
    "CREATE TABLE grows (id INTEGER PRIMARY KEY, a INTEGER)",
    "INSERT INTO grows VALUES (1, 2)",
  ]) {
    await pg.exec(step);
    await db.execute(step);
  }
  const prepared = await db.prepare(sql);
  try {
    expect((await prepared.execute()).columns.map((column) => column.name)).toEqual(["x", "a"]);
    await db.execute("ALTER TABLE grows ADD COLUMN c INTEGER");
    await pg.exec("ALTER TABLE grows ADD COLUMN c INTEGER");
    const [names] = (await postgres(sql)) as [string[]];
    expect((await prepared.execute()).columns.map((column) => column.name)).toEqual(names);
  } finally {
    prepared.close();
  }
});
