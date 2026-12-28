/**
 * Plans of many operators under the default and the phone caps, against PostgreSQL (PGlite).
 *
 * Law: next/memory/README.md, "The minimum of a plan". An operator reserves room for the rows that
 * reach it, and a part that a statement repeats is one part, so these plans run in a few MiB over
 * small tables.
 */
import { PGlite, types } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1 << 20;
const each = <T>(count: number, make: (at: number) => T): T[] =>
  Array.from({ length: count }, (_, at) => make(at));

interface Shape {
  readonly name: string;
  readonly schema: readonly string[];
  readonly rows: readonly string[];
  readonly sql: string;
  readonly capMiB: number;
  /** Rows of the answer over the filled tables. */
  readonly answers: number;
}

const object = (table: string, columns: string): string =>
  `JSON_OBJECT(${["id", ...columns.split("")].map((column) => `'${column}' VALUE ${table}.${column}`).join(", ")})`;

const JOINS = 16;
const WIDE: Shape = {
  name: "a wide row beside sixteen joined JSON objects",
  schema: [
    `CREATE TABLE f (id INTEGER PRIMARY KEY, ${each(JOINS, (i) => `k${String(i)} INTEGER`).join(", ")}, ${each(40, (i) => `t${String(i)} TEXT`).join(", ")})`,
    ...each(
      JOINS,
      (i) => `CREATE TABLE d${String(i)} (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c BOOLEAN)`,
    ),
  ],
  rows: [
    ...each(
      JOINS,
      (i) =>
        `INSERT INTO d${String(i)} VALUES (1, 'a', NULL, TRUE), (2, 'é', '${"b".repeat(i * 9)}', FALSE)`,
    ),
    `INSERT INTO f SELECT n, ${each(JOINS, (i) => `(n + ${String(i)}) % 3`).join(", ")}, ${each(40, (i) => (i % 5 === 0 ? "NULL" : `'t' || n`)).join(", ")} FROM generate_series(1, 40) AS s(n)`,
  ],
  sql: `SELECT f.*, ${each(JOINS, (i) => `${object(`d${String(i)}`, "abc")} AS j${String(i)}`).join(", ")}
    FROM f ${each(JOINS, (i) => `LEFT JOIN d${String(i)} ON d${String(i)}.id = f.k${String(i)}`).join(" ")}
    ORDER BY f.id`,
  capMiB: 64,
  answers: 40,
};

const LEVELS = 5;
const TERMS = 12;
/** Whether row `key` of level `level` may be seen: its own word and grant, and the level above. */
function seen(level: number, key: string): string {
  const p = `p${String(level)}`;
  const above = level === 0 ? "" : ` AND ${seen(level - 1, `${p}.up`)}`;
  return `EXISTS (SELECT ${p}.id FROM ${p} WHERE ${p}.id = ${key} AND ${p}.s IN ('a', 'c') AND (${p}.ok OR EXISTS (SELECT g.id FROM g WHERE g.p = ${p}.id AND g.who IN (1)))${above})`;
}
const NESTED: Shape = {
  name: "twelve conditions of subqueries up to six deep",
  schema: [
    `CREATE TABLE e (id INTEGER PRIMARY KEY, ${each(LEVELS, (i) => `k${String(i)} INTEGER`).join(", ")}, w INTEGER)`,
    ...each(
      LEVELS,
      (i) => `CREATE TABLE p${String(i)} (id INTEGER PRIMARY KEY, up INTEGER, ok BOOLEAN, s TEXT)`,
    ),
    "CREATE TABLE g (id INTEGER PRIMARY KEY, p INTEGER, who INTEGER)",
  ],
  rows: [
    ...each(
      LEVELS,
      (i) =>
        `INSERT INTO p${String(i)} SELECT n, 1 + n % 7, n % 6 > 0, CASE n WHEN 11 THEN 'b' WHEN 2 THEN 'c' ELSE 'a' END FROM generate_series(1, 12) AS s(n)`,
    ),
    "INSERT INTO g SELECT n, n % 12, 1 + n % 2 FROM generate_series(1, 20) AS s(n)",
    `INSERT INTO e SELECT n, ${each(LEVELS, (i) => `CASE WHEN n % ${String(i + 2)} > 0 THEN 1 + (n * ${String(i + 1)}) % 12 END`).join(", ")}, n % 9 FROM generate_series(1, 60) AS s(n)`,
  ],
  sql: `SELECT e.id FROM e WHERE ${each(TERMS, (term) => {
    const key = `e.k${String(term % LEVELS)}`;
    const other = term < LEVELS ? "" : `e.w = ${String(term)} OR `;
    return `(${key} IS NULL OR ${other}${seen(term % LEVELS, key)})`;
  }).join(" AND ")} ORDER BY e.id`,
  capMiB: 64,
  answers: 40,
};

const GROUPED: Shape = {
  name: "five joined tables grouped by their keys, with sorted distinct text and nested JSON",
  schema: [
    "CREATE TABLE i (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c TEXT, d TEXT, e TEXT)",
    "CREATE TABLE s (id INTEGER PRIMARY KEY, a TEXT, b TEXT)",
    "CREATE TABLE r (id INTEGER PRIMARY KEY, sid INTEGER, a TEXT, b TEXT)",
    "CREATE TABLE x (id INTEGER PRIMARY KEY, a TEXT, b TEXT)",
    "CREATE TABLE h (id INTEGER PRIMARY KEY, iid INTEGER, rid INTEGER, xid INTEGER, f NUMERIC(9,4))",
    "CREATE TABLE c (id INTEGER PRIMARY KEY, hid INTEGER, d TEXT)",
    "CREATE TABLE w (id INTEGER PRIMARY KEY, iid INTEGER, rid INTEGER)",
  ],
  rows: [
    "INSERT INTO i VALUES (1, 'a', 'é', NULL, '', '9')",
    "INSERT INTO s VALUES (1, 'n', NULL), (2, 'm', 'o')",
    "INSERT INTO r VALUES (1, 1, 'q', NULL), (2, 1, 'p', ''), (3, 2, NULL, 'z')",
    "INSERT INTO x VALUES (1, 't', NULL)",
    "INSERT INTO h VALUES (1, 1, 1, NULL, 1.5), (2, 1, 2, 1, NULL), (3, 1, 3, 1, 0.1250)",
    "INSERT INTO c VALUES (1, 1, 'y'), (2, 1, 'x'), (3, 1, 'y'), (4, 2, ''), (5, 3, NULL), (6, 3, 'z')",
    "INSERT INTO w VALUES (1, 1, NULL)",
  ],
  sql: `SELECT h.id, i.a, i.b, r.a AS ra, string_agg(DISTINCT nullif(c.d, ''), ',' ORDER BY nullif(c.d, '')) AS l,
      JSON_OBJECT('i' VALUE ${object("i", "abcde")}, 'f' VALUE h.f, 'x' VALUE ${object("x", "ab")}, 'r' VALUE JSON_OBJECT('id' VALUE r.id, 'a' VALUE r.a, 'b' VALUE r.b, 's' VALUE ${object("s", "ab")})) AS o
    FROM c JOIN h ON h.id = c.hid JOIN i ON i.id = h.iid LEFT JOIN x ON x.id = h.xid JOIN r ON r.id = h.rid JOIN s ON s.id = r.sid
    WHERE EXISTS (SELECT 1 FROM w WHERE w.id = 1 AND w.iid = i.id AND (w.rid IS NULL OR w.rid = h.rid))
    GROUP BY h.id, i.id, x.id, r.id, s.id ORDER BY i.a, i.b, r.a, h.id`,
  capMiB: 64,
  answers: 3,
};

const ARMS = 14;
const UNITED: Shape = {
  name: "fourteen queries of sorted distinct text under UNION ALL",
  schema: ["CREATE TABLE u (id INTEGER PRIMARY KEY, k INTEGER, s TEXT)"],
  rows: ["INSERT INTO u SELECT n, n % 4, 's' || n % 7 FROM generate_series(1, 40) AS s(n)"],
  sql: `${each(
    ARMS,
    (i) =>
      `SELECT ${String(i)} AS arm, k, string_agg(DISTINCT s, ',' ORDER BY s) AS l FROM u WHERE id <> ${String(i)} GROUP BY k`,
  ).join(" UNION ALL ")} ORDER BY arm, k`,
  capMiB: 32,
  answers: 4 * ARMS,
};

it.each([WIDE, NESTED, GROUPED, UNITED])("$name: runs at $capMiB MiB", async (shape) => {
  const pg = new PGlite();
  const core = new StorageCore();
  const run = async (statements: readonly string[]) => {
    for (const sql of statements) {
      await pg.exec(sql);
      await core.execute(sql);
    }
  };
  const same = async (rows: number) => {
    const parsers = { [types.JSON]: (text: string) => text };
    const expected = (await pg.query<Record<string, unknown>>(shape.sql, [], { parsers })).rows;
    expect(expected).toHaveLength(rows);
    const governor = new Governor(shape.capMiB * MiB);
    const result = await core.execute(shape.sql, [], undefined, governor);
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(oracleRows(result)).toEqual(expected);
    expect(governor.usedBytes).toBe(0);
  };
  try {
    await pg.waitReady;
    await core.open();
    await run(shape.schema);
    await same(0);
    await run(shape.rows);
    await same(shape.answers);
  } finally {
    await core.close();
    await pg.close();
  }
});
