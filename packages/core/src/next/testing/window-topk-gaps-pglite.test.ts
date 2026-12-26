/**
 * Ranks under a bound, against PostgreSQL, for rows the other top-k suites do not have: ties with
 * NULLs in every arrival order, and payloads so wide that a copied batch ends before its rows do.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const pg = new PGlite();
beforeAll(async () => {
  await pg.waitReady;
}, 60_000);
afterAll(() => pg.close());

/** Minnow and PostgreSQL with the same table `t`. */
async function tables(create: string, insert: string): Promise<StorageCore> {
  const core = await new StorageCore().open();
  core.useStoredStatistics();
  await pg.exec("DROP TABLE IF EXISTS t");
  for (const sql of [create, insert]) {
    await pg.exec(sql);
    await core.execute(sql);
  }
  return core;
}

async function expectSame(core: StorageCore, sql: string): Promise<void> {
  const text = (rows: readonly object[]): string[] =>
    rows.map((row) => Object.values(row).map(String).join("|")).sort();
  const want = text((await pg.query<object>(sql)).rows);
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("no rows");
  const got = text(oracleRows(result));
  // One boolean first: a diff of thousands of wide rows takes minutes to print.
  expect(
    got.length === want.length && got.every((row, i) => row === want[i]),
    `${sql}: ${String(got.length)} rows for ${String(want.length)}`,
  ).toBe(true);
}

const N = 6000;
const ARRIVALS = {
  "ties in blocks, best last": `CASE WHEN i % 13 = 0 THEN NULL ELSE (${String(N)} - i) / 40 END`,
  "ties in blocks, worst last": "CASE WHEN i % 13 = 0 THEN NULL ELSE i / 40 END",
  "few keys, best last": `CASE WHEN i % 100 = 0 THEN NULL WHEN i < ${String(N - 1500)} THEN 9 + i % 3 ELSE i % 12 END`,
  shuffled: "CASE WHEN i % 3 = 0 THEN NULL ELSE (i * 7919) % 1009 END",
};

for (const [name, key] of Object.entries(ARRIVALS))
  it(`ranks ties and NULLs under a bound: ${name}`, async () => {
    const core = await tables(
      "CREATE TABLE t(id int PRIMARY KEY, p int, k int)",
      `INSERT INTO t SELECT i, i % 2, ${key} FROM generate_series(1, ${String(N)}) s(i)`,
    );
    try {
      for (const fn of ["rank", "dense_rank"])
        for (const order of ["k", "k NULLS FIRST", "k DESC", "k DESC NULLS LAST"])
          for (const bound of [1, 8, 18, 33, 257])
            await expectSame(
              core,
              `SELECT id, r FROM (SELECT id, ${fn}() OVER (PARTITION BY p ORDER BY ${order}) r FROM t) s WHERE r <= ${String(bound)}`,
            );
    } finally {
      await core.close();
    }
  }, 120_000);

it("keeps every row and its partition when wide rows leave the bounded path", async () => {
  // About 350 bytes a row: a batch of 2,048 rows does not fit the copy's byte target.
  const core = await tables(
    "CREATE TABLE t(id int PRIMARY KEY, p text, k int, w text)",
    "INSERT INTO t SELECT i, 'grp-' || (i % 40), 100000 - i, repeat(chr(97 + i % 26), 200 + i % 300) || i FROM generate_series(1, 24000) s(i)",
  );
  try {
    for (const [fn, bound] of [
      ["dense_rank", 200],
      ["rank", 300],
      ["row_number", 100],
      ["row_number", 2],
    ] as const)
      await expectSame(
        core,
        `SELECT id, p, w, r FROM (SELECT id, p, w, ${fn}() OVER (PARTITION BY p ORDER BY k) r FROM t) s WHERE r <= ${String(bound)}`,
      );
  } finally {
    await core.close();
  }
}, 120_000);
