/**
 * Parameter values and the arithmetic they meet, against PostgreSQL 18.3's own answers
 * (`parameter-codes-postgres.json`, recorded from a live server through the extended protocol).
 *
 * - PostgreSQL receives every parameter as text and gives it to its type's input function, so a
 *   value that does not fit a numeric slot is that function's refusal: 22P02 "invalid input syntax
 *   for type integer: …" or 22003 "value … is out of range for type integer", as for a constant.
 *   Here such a value was refused 22023, and text such as "5" bound to an integer slot was refused
 *   although PostgreSQL takes it.
 * - The input functions take PostgreSQL 16+'s grammar (numutils.c pg_strtoint16/32/64, numeric.c
 *   numeric_in, float.c float8in): 0x, 0o and 0b integers, underscores between digits, `inf` for
 *   numeric, hexadecimal floats; an integer's digits that overflow while it scans them are 22003
 *   before any later syntax error. A constant's text (`'0x1F'::int`) takes the same functions.
 * - A number or boolean bound to a text slot is its text (`$1::text` with -2 is '-2'); it was
 *   refused 22023.
 * - `real + integer` resolves as PostgreSQL resolves it: the integer takes float8, its category's
 *   preferred type, so float48pl wins and the result is double precision (it was real).
 * - A placeholder below the highest a statement names that it never names has no type: 42P18
 *   "could not determine data type of parameter $n" (it was bound as text, and a value for it was
 *   refused 22023). Named means named in the text: one in an unused CTE or in a subquery's column
 *   nothing reads is typed text, as PostgreSQL types it, though next/ never lowers it.
 *
 * Law: PostgreSQL 18.3 for every case: the SQLSTATE and message of a refusal; the result columns'
 * types and values of an answer.
 */
import { expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import recorded from "./parameter-codes-postgres.json" with { type: "json" };

interface Recorded {
  readonly sql: string;
  readonly params: readonly unknown[];
  readonly rows?: ReadonlyArray<readonly string[]>;
  readonly types?: readonly string[];
  readonly code?: string;
  readonly message?: string;
}

/** A recorded parameter: `{ bigint: "5" }` and `{ number: "NaN" }` stand for a JS bigint and a
 * non-finite number, which JSON cannot hold (node-postgres sent their `String`). */
function parameter(value: unknown): unknown {
  if (value === null || typeof value !== "object") return value;
  const { bigint, number } = value as { bigint?: string; number?: string };
  return bigint === undefined ? Number(number) : BigInt(bigint);
}

/** A value next/ returns, as PostgreSQL's text output reads for the column's type. */
function same(type: string, value: unknown, text: string): boolean {
  if (type === "real") return Object.is(Math.fround(Number(text)), value);
  if (type === "double precision") return Object.is(Number(text), value);
  if (type === "boolean") return (value === true ? "t" : "f") === text;
  return String(value) === text;
}

it("answers every recorded parameter case as PostgreSQL 18.3 does", async () => {
  const owner = await publicOwner({ planCacheBytes: 0 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const wrong: unknown[] = [];
  for (const c of recorded.cases as readonly Recorded[]) {
    try {
      const result = await db.query(c.sql, c.params.map(parameter) as never);
      // PostgreSQL names a result column's type without its modifier (numeric(5,2) is numeric).
      const types = result.columns.map((column) => column.sqlType.replace(/\(.*\)$/u, ""));
      const rows = result.tuples();
      const agrees =
        c.rows !== undefined &&
        JSON.stringify(types) === JSON.stringify(c.types) &&
        rows.length === c.rows.length &&
        rows.every((row, i) =>
          row.every((value, k) => same(types[k] ?? "", value, c.rows?.[i]?.[k] ?? "")),
        );
      if (!agrees)
        wrong.push({ case: c, next: { types, rows: rows.map((row) => row.map(String)) } });
    } catch (error) {
      const { sqlState, message } = error as { sqlState?: string; message?: string };
      if (sqlState !== c.code || message !== c.message)
        wrong.push({ case: c, next: { code: sqlState, message } });
    }
  }
  expect(wrong).toEqual([]);
}, 60_000);

// The declared exception (exec/executor.ts `ParameterValue`): a JS number past 2^53 has already
// been rounded, so a bigint slot refuses it (22023) rather than read its text as PostgreSQL would.
it("refuses an unsafe integer number for a bigint slot", async () => {
  const owner = await publicOwner({ planCacheBytes: 0 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  await expect(db.query("SELECT $1::bigint AS x", [2 ** 60] as never)).rejects.toMatchObject({
    sqlState: "22023",
  });
  const exact = await db.query("SELECT $1::bigint AS x", [2n ** 60n] as never);
  expect(exact.tuples()).toEqual([[2n ** 60n]]);
});

// numeric_in reads a 0x, 0o or 0b integer up to NUMERIC_WEIGHT_MAX (131,072 decimal digits before
// the point), the limit of its decimal text too (#94 r2 review P3-1). Recorded on PostgreSQL 18.3
// as the cases above, kept here because the texts are 109 KB each: the hex of 10^131072 is 22003
// "value overflows numeric format", as a parameter and as a cast; the hex of 10^131072 - 1 is
// 131,072 nines.
it("reads a hexadecimal numeric up to numeric_in's weight limit, as PostgreSQL 18.3 does", async () => {
  const owner = await publicOwner({ planCacheBytes: 0 });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  for (const [hex, answer] of [
    [`0x${(10n ** 131072n).toString(16)}`, "22003"],
    [`0x${(10n ** 131072n - 1n).toString(16)}`, "9".repeat(131072)],
  ] as const)
    for (const [sql, params] of [
      ["SELECT $1::numeric AS x", [hex]],
      [`SELECT '${hex}'::numeric AS x`, []],
    ] as const) {
      const outcome = await db.query(sql, params as never).then(
        (result) => String(result.tuples()[0]?.[0]),
        (error: unknown) => {
          const { sqlState, message } = error as { sqlState?: string; message?: string };
          expect(message, sql.slice(0, 40)).toBe("value overflows numeric format");
          return sqlState;
        },
      );
      expect(
        outcome === answer,
        `${sql.slice(0, 40)}… with ${String(params.length)} parameter`,
      ).toBe(true);
    }
}, 60_000);
