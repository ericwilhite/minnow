/**
 * DISTINCT ordered aggregates over wide values under the memory cap return PostgreSQL's result,
 * or are refused with SQLSTATE 53200 only when the memory cannot be found. At 25 MiB, six 500 KiB
 * values failed all three with a bare "second progress loan" `RangeError` (the adversarial review
 * of #177), while 128 MiB returned the exact values.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows, type NextRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const KiB = 1024;
const MiB = 1 << 20;

/** Row `i`'s value: `r<i>:` and 500 KiB of one letter, so values sort by `i`. */
const value = (i: number) => `r${String(i)}:` + String.fromCharCode(65 + i).repeat(500 * KiB);
const odd = [1, 3, 5].map(value);
const even = [2, 4, 6].map(value);

async function query(sql: string): Promise<Array<Record<string, unknown>>> {
  const core = new StorageCore();
  const governor = new Governor(25 * MiB);
  Object.defineProperty(core.harness, "governor", { value: governor });
  await core.open();
  try {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, k INT, v TEXT)");
    for (let i = 1; i <= 6; i++)
      await core.execute("INSERT INTO s VALUES ($1, $2, $3)", [i, i % 2, value(i)]);
    const rows = oracleRows((await core.execute(sql)) as NextRows);
    // A grown loan is repaid whole: nothing stays lent once the statement ends.
    expect(governor.loanedBytes).toBe(0);
    return rows;
  } finally {
    await core.close();
  }
}

it("STRING_AGG(DISTINCT v) over 500 KiB values at 25 MiB joins each group's values", async () => {
  const rows = await query(
    "SELECT k, STRING_AGG(DISTINCT v, ',') AS a FROM s GROUP BY k ORDER BY k",
  );
  expect(rows).toEqual([
    { k: 0, a: even.join(",") },
    { k: 1, a: odd.join(",") },
  ]);
}, 60_000);

it("ARRAY_AGG(DISTINCT v) over 500 KiB values at 25 MiB returns each group's values", async () => {
  const rows = await query("SELECT k, ARRAY_AGG(DISTINCT v) AS a FROM s GROUP BY k ORDER BY k");
  expect(rows).toEqual([
    { k: 0, a: even },
    { k: 1, a: odd },
  ]);
}, 60_000);

it("JSON_AGG(DISTINCT v) over 500 KiB values at 25 MiB returns every value", async () => {
  const rows = await query("SELECT JSON_AGG(DISTINCT v) AS a FROM s");
  expect(rows.length).toBe(1);
  expect(JSON.parse(String(rows[0]?.a))).toEqual([1, 2, 3, 4, 5, 6].map(value));
}, 60_000);
