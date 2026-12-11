/**
 * `NEXT_PARITY_GAPS` is now empty (zero parity gaps). This test pins both that the list
 * remains empty and that every previously refused statement executes and matches PostgreSQL.
 */
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { oracleRows } from "./differential-adapter.js";
import { listedGap, NEXT_PARITY_GAPS } from "./next-parity-gaps.js";
import { StorageCore } from "./storage-core.js";

const PREVIOUSLY_REFUSED: readonly string[] = [
  "INSERT INTO t VALUES (1, 'a' || 'b')",
  "INSERT INTO t VALUES (1, 'q') ON CONFLICT (id) DO UPDATE SET v = t.v || '!'",
  "INSERT INTO t SELECT 2, 'q' RETURNING v || '!'",
  "INSERT INTO c VALUES (1, 'q')",
  "INSERT INTO g (id, v) VALUES (1, 'q')",
];

const valuesOf = (rows: ReadonlyArray<Record<string, unknown>>) =>
  rows.map((row) => Object.values(row));

it("has zero parity gaps and executes every previously refused statement matching PostgreSQL", async () => {
  expect(NEXT_PARITY_GAPS).toEqual([]);
  expect(
    listedGap({
      sqlState: "0A000",
      message:
        "The executor does not support variable expression outside a resumable projection/filter",
    }),
  ).toBeNull();
  const core = await new StorageCore(32).open();
  const pg = new PGlite();
  try {
    const setup = [
      "CREATE TABLE t(id INT PRIMARY KEY, v TEXT)",
      "CREATE TABLE c(id INT PRIMARY KEY, v TEXT CHECK (v || 'x' <> 'zx'))",
      "CREATE TABLE g(id INT PRIMARY KEY, v TEXT, w TEXT GENERATED ALWAYS AS (v || '!') STORED)",
      "CREATE TABLE j(id INT PRIMARY KEY, d JSONB)",
    ];
    for (const ddl of setup) {
      await core.execute(ddl);
      await pg.query(ddl);
    }
    for (const sql of PREVIOUSLY_REFUSED) {
      const nextResult = await core.execute(sql);
      const pgResult = await pg.query(sql);
      const nextRows =
        "batches" in nextResult
          ? valuesOf(oracleRows(nextResult))
          : "returning" in nextResult
            ? valuesOf(oracleRows(nextResult.returning))
            : [];
      const pgRows = valuesOf(pgResult.rows as Array<Record<string, unknown>>);
      expect(nextRows, sql).toEqual(pgRows);
    }
    for (const query of [
      "SELECT id, v FROM t ORDER BY id",
      "SELECT id, v FROM c ORDER BY id",
      "SELECT id, v, w FROM g ORDER BY id",
    ]) {
      const nextResult = await core.execute(query);
      const pgResult = await pg.query(query);
      expect("batches" in nextResult).toBe(true);
      if ("batches" in nextResult) {
        expect(valuesOf(oracleRows(nextResult)), query).toEqual(
          valuesOf(pgResult.rows as Array<Record<string, unknown>>),
        );
      }
    }
  } finally {
    await pg.close();
    await core.close();
  }
  expect(core.harness.governor.usedBytes).toBe(0);
});
