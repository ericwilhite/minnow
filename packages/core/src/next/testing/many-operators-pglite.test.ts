/**
 * Plans of many operators under the default and the phone caps, against PostgreSQL (PGlite).
 *
 * Law: next/memory/README.md, "The minimum of a plan". An operator reserves room for the rows that
 * reach it, so a plan of many joins over small tables runs in a few MiB.
 */
import { PGlite, types } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1 << 20;
const each = <T>(count: number, make: (at: number) => T): T[] =>
  Array.from({ length: count }, (_, at) => make(at));

const JOINS = 16;
const SCHEMA = [
  `CREATE TABLE f (id INTEGER PRIMARY KEY, ${each(JOINS, (i) => `k${String(i)} INTEGER`).join(", ")}, ${each(40, (i) => `t${String(i)} TEXT`).join(", ")})`,
  ...each(
    JOINS,
    (i) => `CREATE TABLE d${String(i)} (id INTEGER PRIMARY KEY, a TEXT, b TEXT, c BOOLEAN)`,
  ),
];
const ROWS = [
  ...each(
    JOINS,
    (i) =>
      `INSERT INTO d${String(i)} VALUES (1, 'a', NULL, TRUE), (2, 'é', '${"b".repeat(i * 9)}', FALSE)`,
  ),
  `INSERT INTO f SELECT n, ${each(JOINS, (i) => `(n + ${String(i)}) % 3`).join(", ")}, ${each(40, (i) => (i % 5 === 0 ? "NULL" : `'t' || n`)).join(", ")} FROM generate_series(1, 40) AS s(n)`,
];
const QUERY = `SELECT f.*, ${each(
  JOINS,
  (i) =>
    `JSON_OBJECT('id' VALUE d${String(i)}.id, 'a' VALUE d${String(i)}.a, 'b' VALUE d${String(i)}.b, 'c' VALUE d${String(i)}.c) AS j${String(i)}`,
).join(", ")}
  FROM f ${each(JOINS, (i) => `LEFT JOIN d${String(i)} ON d${String(i)}.id = f.k${String(i)}`).join(" ")}
  ORDER BY f.id`;

it("a wide row beside sixteen joined JSON objects runs at 64 MiB", async () => {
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
    const expected = (await pg.query<Record<string, unknown>>(QUERY, [], { parsers })).rows;
    expect(expected).toHaveLength(rows);
    const governor = new Governor(64 * MiB);
    const result = await core.execute(QUERY, [], undefined, governor);
    if (!("batches" in result)) throw new Error("Expected rows");
    expect(oracleRows(result)).toEqual(expected);
    expect(governor.usedBytes).toBe(0);
  };
  try {
    await pg.waitReady;
    await core.open();
    await run(SCHEMA);
    await same(0);
    await run(ROWS);
    await same(40);
  } finally {
    await core.close();
    await pg.close();
  }
});
