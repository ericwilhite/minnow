/**
 * NUMERIC's range in arithmetic, and NUMERIC values past 128 bits in a table, against live PostgreSQL 18.3 (numeric-range-postgres.json: each
 * case's digest and PostgreSQL's answer; a text over 256 characters as its SHA-256 and length).
 *
 * Law (PostgreSQL 18 numeric.c):
 * - A result with more than 131,072 digits before the point (NUMERIC_WEIGHT_MAX) is 22003 "value
 *   overflows numeric format" (make_result), for `+`, `-`, `*`, `/` and `%` as for `sum`.
 * - Any NUMERIC within that range is stored. next/ does not store one whose digits, without the
 *   point, pass 2^127 − 1 (39 digits) yet: it refuses the statement with 0A000, and the rows
 *   before it stay as they were (the second test).
 */
import { describe, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import recorded from "./numeric-range-postgres.json" with { type: "json" };
import { publicOwner } from "./public-owner.test.fixture.js";

interface Case {
  readonly id: string;
  readonly sql: string;
  readonly params: readonly string[];
  readonly setup?: readonly string[];
}
type Recorded =
  | { readonly case: string; readonly code: string; readonly message: string }
  | {
      readonly case: string;
      readonly types: readonly string[];
      readonly rows: ReadonlyArray<ReadonlyArray<string | null>>;
    };

const cases: Case[] = [];
const add = (id: string, sql: string, params: readonly string[] = [], setup?: readonly string[]) =>
  cases.push({ id, sql, params, ...(setup ? { setup } : {}) });
const nines = "9".repeat(131072);
const sixes = "6".repeat(131072);
add("arith/param-nines-plus-1", "SELECT $1::numeric + 1 AS x", [nines]);
add("arith/quoted-nines-plus-1", `SELECT '${nines}'::numeric + 1 AS x`);
add("arith/param-nines-plus-0", "SELECT $1::numeric + 0 AS x", [nines]);
add("arith/param-neg-nines-minus-1", "SELECT 0 - $1::numeric - 1 AS x", [nines]);
add("arith/param-nines-minus-neg1", "SELECT $1::numeric - (-1) AS x", [nines]);
add("arith/param-1e131071-times-10", "SELECT $1::numeric * 10 AS x", ["1e131071"]);
add("arith/param-1e131071-times-9", "SELECT $1::numeric * 9 AS x", ["1e131071"]);
add("arith/param-1e65536-squared", "SELECT $1::numeric * $1::numeric AS x", ["1e65536"]);
add("arith/param-1e65535-times-1e65536", "SELECT $1::numeric * $2::numeric AS x", [
  "1e65535",
  "1e65536",
]);
add("arith/param-1e131071-div-0.1", "SELECT $1::numeric / 0.1 AS x", ["1e131071"]);
add("arith/param-1e131071-div-0.5", "SELECT $1::numeric / 0.5 AS x", ["1e131071"]);
add("arith/param-1e-16383-div-3", "SELECT $1::numeric / 3 AS x", ["1e-16383"]);
add("arith/param-small-times-small", "SELECT $1::numeric * $1::numeric AS x", ["1e-10000"]);
add("arith/param-dscale-16383-times-0.1", "SELECT $1::numeric * 0.1 AS x", ["1e-16383"]);
add("arith/param-nines-mod", "SELECT $1::numeric % 7 AS x", [nines]);
add("arith/sum-two-nines", "SELECT sum(x) AS s FROM (VALUES ($1::numeric), ($1::numeric)) v(x)", [
  nines,
]);
add("arith/sum-nines-and-1", "SELECT sum(x) AS s FROM (VALUES ($1::numeric), (1::numeric)) v(x)", [
  nines,
]);
add("arith/avg-two-nines", "SELECT avg(x) AS s FROM (VALUES ($1::numeric), ($1::numeric)) v(x)", [
  nines,
]);
add("arith/round-nines", "SELECT round($1::numeric + 0.5, 0) AS x", [nines]);
add("arith/nines-plus-1-minus-1", "SELECT ($1::numeric + 1) - 1 AS x", [nines]);
add("arith/nines-times-1.0", "SELECT $1::numeric * 1.0 AS x", [nines]);
add("arith/nines-div-1", "SELECT $1::numeric / 1 AS x", [nines]);
// Exactly 131,072 digits before the point, and a nonzero scale: in range, and long enough that the
// range check counts their digits (#98 review P2-1: its ±10^131072 bound), so a limit off by one
// refuses them.
add("arith/nines-plus-0.5", "SELECT $1::numeric + 0.5 AS x", [nines]);
add("arith/nines-minus-0.25", "SELECT $1::numeric - 0.25 AS x", [nines]);
add("arith/nines-times-1.00", "SELECT $1::numeric * 1.00 AS x", [nines]);
add("arith/nines-div-1.0", "SELECT $1::numeric / 1.0 AS x", [nines]);
add("arith/sixes-times-1.5", "SELECT $1::numeric * 1.5 AS x", [sixes]);
add(
  "arith/sum-nines-and-0.5",
  "SELECT sum(x) AS s FROM (VALUES ($1::numeric), (0.5::numeric)) v(x)",
  [nines],
);
add(
  "arith/column-plus",
  "SELECT n + $1::numeric AS x FROM nt",
  [nines],
  ["CREATE TABLE nt (id int PRIMARY KEY, n numeric)", "INSERT INTO nt VALUES (1, 0), (2, 1)"],
);
add("arith/where-nines-plus-1", "SELECT 1 AS x WHERE $1::numeric + 1 > 0", [nines]);
const nt = ["CREATE TABLE nt (id int PRIMARY KEY, n numeric)"];
for (const v of [
  "1e38",
  "1e39",
  "170141183460469231731687303715884105727",
  "170141183460469231731687303715884105728",
  "-170141183460469231731687303715884105728",
  "-170141183460469231731687303715884105729",
  "340282366920938463463374607431768211456",
  "0.1e-60",
  "1.000000000000000000000000000000000000001",
])
  add(`store/param ${v}`, "INSERT INTO nt VALUES (1, $1) RETURNING n", [v], nt);
add("store/constant 1e39", "INSERT INTO nt VALUES (1, 1e39) RETURNING n", [], nt);
add("store/insert-select", "INSERT INTO nt SELECT 1, 1e39 RETURNING n", [], nt);
add(
  "store/update",
  "UPDATE nt SET n = n * 1e30 WHERE id = 1 RETURNING n",
  [],
  [...nt, "INSERT INTO nt VALUES (1, 1e10)"],
);
add(
  "store/typed 50",
  "INSERT INTO nt2 VALUES (1, $1) RETURNING n",
  ["1e45"],
  ["CREATE TABLE nt2 (id int PRIMARY KEY, n numeric(50, 0))"],
);
add(
  "store/typed 60,30",
  "INSERT INTO nt2 VALUES (1, $1) RETURNING n",
  ["123456789012345678901234567890.123456789012345678901234567890"],
  ["CREATE TABLE nt2 (id int PRIMARY KEY, n numeric(60, 30))"],
);

async function sha(text: string): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(text));
  return [...new Uint8Array(digest)].map((byte) => byte.toString(16).padStart(2, "0")).join("");
}
const short = async (text: string) =>
  text.length <= 256 ? text : `sha256:${await sha(text)}:${String(text.length)}`;
/** PostgreSQL's text of a value as next/ returns it. */
async function text(type: string, value: unknown): Promise<string | null> {
  if (value === null) return null;
  if (type === "boolean") return value === true ? "t" : "f";
  if (typeof value === "number" || typeof value === "bigint") return short(String(value));
  return short(typeof value === "string" ? value : JSON.stringify(value));
}

/** next/ refuses these (0A000); PostgreSQL stores the value. */
const PAST_128_BITS = new Set([
  "store/param 1e39",
  "store/param 170141183460469231731687303715884105728",
  "store/param -170141183460469231731687303715884105729",
  "store/param 340282366920938463463374607431768211456",
  "store/param 1.000000000000000000000000000000000000001",
  "store/constant 1e39",
  "store/insert-select",
  "store/update",
  "store/typed 50",
  "store/typed 60,30",
]);

async function answer(c: Case): Promise<Recorded> {
  const owner = await publicOwner();
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const statement of c.setup ?? []) await db.execute(statement);
    const result = await db.execute(c.sql, [...c.params]);
    const types = result.columns.map((column) =>
      column.sqlType.replace(/^numeric\(.*\)$/u, "numeric"),
    );
    return {
      case: "",
      types,
      rows: await Promise.all(
        result
          .tuples()
          .map((row) => Promise.all([...row].map((value, k) => text(types[k] ?? "", value)))),
      ),
    };
  } catch (error) {
    const { sqlState, message } = error as { sqlState?: string; message?: string };
    return { case: "", code: String(sqlState), message: String(message) };
  } finally {
    await owner.close();
  }
}

const results = recorded.results as Record<string, Recorded>;

describe("NUMERIC range and storage against PostgreSQL 18.3", () => {
  it("records every case, as the test spells it", async () => {
    expect(Object.keys(results).sort()).toEqual(cases.map((c) => c.id).sort());
    for (const c of cases)
      expect(results[c.id]?.case, c.id).toBe(
        await sha(JSON.stringify([c.sql, c.params, c.setup ?? []])),
      );
  });

  it.each(cases.map((c) => [c.id, c] as const))("%s", async (id, c) => {
    const pg = results[id];
    if (pg === undefined) throw new Error(`no recording for ${id}`);
    const next = await answer(c);
    if (PAST_128_BITS.has(id)) {
      expect("types" in pg, "PostgreSQL stores it").toBe(true);
      expect("code" in next && next.code, next.case).toBe("0A000");
      expect("code" in next && next.message).toContain("2^127 − 1");
      return;
    }
    expect({ ...next, case: pg.case }).toEqual(pg);
  });

  it("keeps the rows before a refused NUMERIC whole, also in a transaction", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const rows = async (sql: string) => (await db.execute(sql)).tuples().map((row) => [...row]);
    const refused = (sql: string) =>
      db.execute(sql).then(
        () => "ok",
        (error: unknown) => (error as { sqlState?: string }).sqlState,
      );
    try {
      await db.execute("CREATE TABLE nt (id int PRIMARY KEY, n numeric, t text)");
      // 10^30 takes the column's 128-bit tier, so the refusals below meet that tier, not the
      // smaller ones.
      await db.execute("INSERT INTO nt VALUES (1, 1e30, 'a')");
      // The refused value is the second of three columns, in the second row of the statement.
      expect(await refused("INSERT INTO nt VALUES (2, 2, 'b'), (3, 1e39, 'c')")).toBe("0A000");
      await db.execute("INSERT INTO nt VALUES (4, 4, 'd')");
      await db.execute("BEGIN");
      await db.execute("INSERT INTO nt VALUES (5, 5, 'e')");
      expect(await refused("INSERT INTO nt VALUES (6, 1e39, 'f')")).toBe("0A000");
      await db.execute("ROLLBACK");
      await db.execute("INSERT INTO nt VALUES (7, 7, 'g')");
      expect(await rows("SELECT * FROM nt ORDER BY id")).toEqual([
        [1, "1000000000000000000000000000000", "a"],
        [4, "4", "d"],
        [7, "7", "g"],
      ]);
      expect(await rows("SELECT * FROM nt WHERE id = 4")).toEqual([[4, "4", "d"]]);
    } finally {
      await owner.close();
    }
  });

  // #98 review P1-2: ADD COLUMN with such a default was taken, and every row then read it: reads
  // failed untyped (a RangeError) and the table refused every later row with 0A000. PostgreSQL
  // stores it; next/ refuses the ALTER (lower/ddl.ts missingValue), and the table is unchanged.
  it("refuses ADD COLUMN with a default past 128 bits, and the table stays usable", async () => {
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    const rows = async (sql: string) => (await db.execute(sql)).tuples().map((row) => [...row]);
    const refused = (sql: string) =>
      db.execute(sql).then(
        () => "ok",
        (error: unknown) => {
          const { sqlState, message } = error as { sqlState?: string; message?: string };
          return `${String(sqlState)} ${String(message)}`;
        },
      );
    try {
      await db.execute("CREATE TABLE nt (id int PRIMARY KEY, n numeric, t text)");
      await db.execute("INSERT INTO nt VALUES (1, 1, 'a')");
      const answer = await refused("ALTER TABLE nt ADD COLUMN m numeric DEFAULT 1e39");
      expect(answer).toMatch(/^0A000 /u);
      expect(answer).toContain("2^127 − 1");
      expect(await refused("ALTER TABLE nt ADD COLUMN m numeric DEFAULT -1e39")).toMatch(
        /^0A000 /u,
      );
      // 10^38 has 39 digits and is within 128 bits: stored, and read back.
      expect(await refused("ALTER TABLE nt ADD COLUMN m numeric DEFAULT 1e38")).toBe("ok");
      await db.execute("UPDATE nt SET t = 'b' WHERE id = 1");
      await db.execute("INSERT INTO nt (id, n, t) VALUES (2, 2, 'c')");
      expect(await rows("SELECT id, n, t, m FROM nt ORDER BY id")).toEqual([
        [1, "1", "b", "100000000000000000000000000000000000000"],
        [2, "2", "c", "100000000000000000000000000000000000000"],
      ]);
    } finally {
      await owner.close();
    }
  });
});
