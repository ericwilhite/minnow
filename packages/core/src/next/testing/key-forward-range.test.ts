/**
 * Old keys at the ends of the range that the retired keys of a table span, in statements of many
 * rows: those compare their keys with the range first (write/key-forwards.ts).
 */
import { afterEach, beforeEach, expect, it } from "vitest";
import { UniqueViolationError } from "../access/modify.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

let db: MinnowDatabase;
beforeEach(async () => {
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
});
afterEach(async () => {
  expect(await db.checkIntegrity()).toMatchObject({ ok: true, brokenKeyForwards: [] });
  await db.close();
});
const run = async (...statements: readonly string[]): Promise<void> => {
  for (const sql of statements) await db.execute(sql);
};
const rows = async (sql: string): Promise<unknown[][]> => (await db.query(sql)).tuples();

interface Keys {
  /** The lowest and the highest retired key. */
  readonly retired: readonly [string, string];
  /** Keys that never retire, inside the range or beside it. */
  readonly other: (n: number) => string;
}
const above = (n: number): string => String(n * 100 + 1000);
const KEYS: ReadonlyArray<readonly [type: string, name: string, keys: Keys]> = [
  ["INTEGER", "of both signs", { retired: ["-5", "7"], other: above }],
  ["INTEGER", "below zero", { retired: ["-5", "-3"], other: (n) => String(n * 100 - 1_000_000) }],
  ["BIGINT", "of both signs", { retired: ["-5000000001", "5000000001"], other: above }],
  ["BIGINT", "below zero", { retired: ["-5000000001", "-3"], other: above }],
  ["TEXT", "", { retired: ["'b'", "'y'"], other: (n) => `'m${String(n)}'` }],
  ["NUMERIC(10,2)", "", { retired: ["-1.5", "2.00"], other: (n) => String(n + 1000) }],
  ["DOUBLE PRECISION", "", { retired: ["-1.5", "2.5"], other: (n) => String(n + 1000) }],
];

it.each(KEYS)("the lowest and the highest retired key are found: %s %s", async (type, _, keys) => {
  const { retired, other } = keys;
  await run(
    `CREATE TABLE p (id ${type} PRIMARY KEY)`,
    `CREATE TABLE c (n INT PRIMARY KEY, id ${type} REFERENCES p (id))`,
    `INSERT INTO p VALUES (${retired.join("), (")})`,
    ...retired.map((key, n) => `UPDATE p SET id = ${other(500 + n)} WHERE id = ${key}`),
  );
  const others = Array.from({ length: 99 }, (_row, n) => other(n));
  for (const key of retired)
    await expect(run(`INSERT INTO p VALUES (${[...others, key].join("), (")})`)).rejects.toThrow(
      UniqueViolationError,
    );
  // The first rows have no reference, so the place of a row among those looked up is not its own.
  const references = Array.from(
    { length: 100 },
    (_row, n) => `(${String(n)}, ${n < 20 ? "NULL" : String(retired[n % 2])})`,
  );
  await run(`INSERT INTO c VALUES ${references.join(", ")}`);
  expect(await rows("SELECT count(*)::INT FROM c JOIN p ON c.id = p.id")).toEqual([[80]]);
});

it("a retired enum value is found", async () => {
  await run(
    "CREATE TYPE state AS ENUM ('old', 'new')",
    "CREATE TABLE p (id state PRIMARY KEY)",
    "CREATE TABLE c (n INT PRIMARY KEY, id state REFERENCES p (id))",
    "INSERT INTO p VALUES ('old')",
    "UPDATE p SET id = 'new'",
    "INSERT INTO c SELECT g, CAST('old' AS state) FROM generate_series(1, 100) AS g",
  );
  expect(await rows("SELECT count(*)::INT FROM c JOIN p ON c.id = p.id")).toEqual([[100]]);
});

it("a retired key is found among the keys that an UPDATE changes, between rows that keep theirs", async () => {
  await run(
    "CREATE TABLE p (id INT PRIMARY KEY, n INT)",
    "INSERT INTO p VALUES (-5, -1)",
    "UPDATE p SET id = 9999",
    "INSERT INTO p SELECT g, g FROM generate_series(1, 200) AS g",
  );
  await expect(
    run(
      `UPDATE p SET id = CASE WHEN n = 180 THEN -5 WHEN n > 100 THEN id + 1000 ELSE id END
       WHERE n > 0`,
    ),
  ).rejects.toThrow(UniqueViolationError);
});
