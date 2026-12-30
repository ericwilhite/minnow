/**
 * Row triggers beside subqueries, in their bodies or in the statement that fires them, and beside
 * CHECKs and generated columns, against PostgreSQL.
 *
 * Law (PostgreSQL documentation, 4.2.11, 7.2.1.5 and 39.1): a scalar subquery may stand wherever a
 * value may, a LATERAL item reads the items to its left, in a trigger body as anywhere, and NEW and
 * OLD are the row the trigger fired for. A body's subquery sees what the statement has written so
 * far; the statement's own sees the rows from before it. Every row a trigger or the statement
 * writes meets its table's CHECKs and has its generated columns (5.4 and 5.5.1).
 *
 * Every write runs twice: with the triggers batched where they can be, and row by row.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { triggerBatchTuning } from "../owner/trigger-batches.js";
import { publicOwner } from "./public-owner.test.fixture.js";

const SETUP = [
  "CREATE TABLE p (id INT PRIMARY KEY, a INT, k INT)",
  "INSERT INTO p VALUES (1,10,1),(2,20,2),(3,30,3),(4,40,4),(5,50,1),(6,60,NULL)",
  'CREATE TABLE e (id INT PRIMARY KEY, k INT, v INT, "V" INT)',
  "INSERT INTO e VALUES (1,1,5,50),(2,1,15,10),(3,2,25,1),(4,0,99,2),(5,NULL,35,3),(6,3,NULL,4)",
  "CREATE TABLE src (id INT PRIMARY KEY, k INT)",
  "INSERT INTO src VALUES (1, 1), (2, 2), (3, 9)",
  "CREATE TABLE log (id INT PRIMARY KEY, x INT, y INT)",
  "CREATE TABLE words (id INT PRIMARY KEY, body TEXT)",
  "INSERT INTO words VALUES (1, 'a red fox'), (2, 'a dog'), (3, 'fox')",
  "INSERT INTO log VALUES (1, -1, 0), (2, -1, 0), (3, -1, 1), (4, -1, 0), (5, -1, 0)",
];

/** One value for the row `r`, NEW or OLD: from a query alone, and from one that also reads the row
 * it is stored in. */
const one = (r: string, query: string): string =>
  `UPDATE log SET y = (${query}) WHERE id = ${r}.id; ${ofRow(r, query)}`;
const ofRow = (r: string, query: string): string =>
  `UPDATE log SET x = (${query} AND log.y >= 0) WHERE id = ${r}.id`;
/** Statements over the row `r`. */
const BODIES: Readonly<Record<string, (r: string) => string>> = {
  "reads the entry to its left": (r) =>
    one(
      r,
      `SELECT max(x.v) FROM p, LATERAL (SELECT v FROM e WHERE e.k = p.k) x WHERE p.k = ${r}.k`,
    ),
  "reads the row of the trigger": (r) =>
    one(
      r,
      `SELECT sum(x.v) FROM p, LATERAL (SELECT v FROM e WHERE e.k = ${r}.k AND e.id <= p.id) x WHERE true`,
    ),
  "LEFT JOIN LATERAL": (r) =>
    one(
      r,
      `SELECT count(*) FROM p LEFT JOIN LATERAL (SELECT v, "V" FROM e WHERE e.k = p.k) x ON true WHERE p.id >= ${r}.id AND x."V" IS NULL`,
    ),
  "a limit and a column list": (r) =>
    one(
      r,
      `SELECT sum(x.n * 100 + x.m) FROM p, LATERAL (SELECT "V", v FROM e WHERE e.k = p.k ORDER BY "V" LIMIT 1) x(n, m) WHERE p.id > ${r}.id`,
    ),
  "an aggregate": (r) =>
    one(
      r,
      `SELECT sum(x.n) FROM p, LATERAL (SELECT count(*) AS n FROM e WHERE e.k = p.k) x WHERE p.id <> ${r}.k`,
    ),
  "reads the row it is stored in": (r) => ofRow(r, `SELECT max(v) FROM e WHERE e.k = ${r}.k`),
  "in VALUES of an INSERT": (r) =>
    `INSERT INTO log VALUES (${r}.id + 100, (SELECT max(v) FROM e), (SELECT count(*) FROM src))`,
  "in WHERE of an UPDATE": (r) =>
    `UPDATE p SET a = ${r}.id WHERE id = (SELECT max(id) FROM p WHERE a > 10)`,
  "in WHERE of a DELETE": (r) => `DELETE FROM p WHERE id = ${r}.id AND a < (SELECT avg(a) FROM p)`,
  "in SET of an UPDATE": (r) =>
    `UPDATE p SET a = (SELECT max(x.v) FROM src s, LATERAL (SELECT v FROM e WHERE e.k = s.k) x WHERE s.k = p.k) WHERE id >= ${r}.id`,
  "in EXISTS of an UPDATE": (r) =>
    `UPDATE p SET a = ${r}.id WHERE EXISTS (SELECT 1 FROM src s, LATERAL (SELECT v FROM e WHERE e.k = s.k) x WHERE x.v > 10 AND s.k = p.k)`,
  "in NOT EXISTS of a DELETE": (r) =>
    `DELETE FROM p WHERE id > ${r}.id AND NOT EXISTS (SELECT 1 FROM e, LATERAL (SELECT e.v AS w) x WHERE x.w > 10 AND e.k = p.k)`,
};

const WRITES = [
  ["INSERT", "NEW", "INSERT INTO src VALUES (4, 1), (5, 3)"],
  ["UPDATE", "NEW", "UPDATE src SET k = k + 1"],
  ["DELETE", "OLD", "DELETE FROM src WHERE id < 3"],
] as const;
/** Statements with a subquery of their own, or MATCH (LIKE, for PostgreSQL). */
const FIRING: ReadonlyArray<readonly [string, "NEW" | "OLD", string, string?]> = [
  ["INSERT", "NEW", "INSERT INTO src VALUES (4, (SELECT max(k) FROM src)), (5, 3)"],
  ["INSERT", "NEW", "INSERT INTO src SELECT id, k FROM p WHERE a > (SELECT max(a) - 25 FROM p)"],
  ["UPDATE", "NEW", "UPDATE src SET k = (SELECT count(*) FROM src WHERE k < 5)"],
  ["UPDATE", "NEW", "UPDATE src SET k = k + 1 WHERE id = (SELECT min(id) FROM src)"],
  ["DELETE", "OLD", "DELETE FROM src WHERE id > (SELECT min(id) FROM src)"],
  [
    "DELETE",
    "OLD",
    "DELETE FROM src USING words WHERE src.id = words.id AND MATCH(words.body) AGAINST 'fox'",
    "DELETE FROM src USING words WHERE src.id = words.id AND words.body LIKE '%fox%'",
  ],
];
/** Rules over the column `c`: the first keeps its size, the values of the others take new memory. */
const RULES: Readonly<Record<string, (c: string) => string>> = {
  "a CHECK": (c) => `CHECK (${c} <> 10)`,
  "a generated TEXT column": (c) => `g TEXT GENERATED ALWAYS AS ('#' || ${c}) STORED`,
  "a generated NUMERIC column": (c) => `g NUMERIC GENERATED ALWAYS AS (${c} * 1.5) STORED`,
  "a CHECK with LIKE": (c) => `CHECK (${c}::text NOT LIKE '%10')`,
  "a CHECK over NUMERIC": (c) => `CHECK (${c} * 1.5 <> 15.0)`,
};
/** The same, with a rule on a table. The UPDATE of `RULED` sets k = 10, which a CHECK refuses. */
const withRule = (table: string, rule: string): string[] =>
  SETUP.map((sql) =>
    sql.startsWith(`CREATE TABLE ${table} `) ? `${sql.slice(0, -1)}, ${rule})` : sql,
  );
const MERGE = "MERGE INTO src USING (VALUES (1, 6), (7, 3)) AS v(i, w) ON src.id = v.i";
const RULED: ReadonlyArray<readonly [string, "NEW" | "OLD", string]> = [
  ...WRITES,
  ["INSERT", "NEW", "INSERT INTO src VALUES (4, 1), (5, 3) RETURNING id"],
  ["INSERT", "NEW", "INSERT INTO src VALUES (1, 1), (5, 3) ON CONFLICT DO NOTHING"],
  ["INSERT", "NEW", `${MERGE} WHEN NOT MATCHED THEN INSERT VALUES (i, w)`],
  ["UPDATE", "NEW", "UPDATE src SET k = k + 1 WHERE id < 3 RETURNING id"],
  [
    "UPDATE",
    "NEW",
    "INSERT INTO src VALUES (1, 6), (5, 3) ON CONFLICT (id) DO UPDATE SET k = excluded.k",
  ],
  ["UPDATE", "NEW", `${MERGE} WHEN MATCHED THEN UPDATE SET k = w`],
  ["DELETE", "OLD", "DELETE FROM src WHERE id < 3 RETURNING id"],
];
const RECORD = (r: string): string =>
  `INSERT INTO log (id, x, y) VALUES (${r}.id + 100, ${r}.k, 0)`;
const READS = [
  "SELECT * FROM log ORDER BY id NULLS FIRST, x NULLS FIRST, y NULLS FIRST",
  "SELECT id, a, k FROM p ORDER BY id",
  "SELECT * FROM src ORDER BY id",
];

let pg: PGlite;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
}, 60_000);
afterAll(() => pg.close());

afterEach(() => {
  triggerBatchTuning.enabled = true;
});

/** The SQLSTATE `run` failed with, or null. */
const failure = async (run: Promise<unknown>): Promise<unknown> =>
  run.then(
    () => null,
    (error: unknown) =>
      (error as { sqlState?: string; code?: string }).sqlState ??
      (error as { code?: string }).code ??
      error,
  );

/** The rows after `write` fired `text` for each of its rows, or its error, as in PostgreSQL. */
async function fires(
  timing: string,
  event: string,
  row: string,
  text: string,
  write: string | ((db: MinnowDatabaseClient) => Promise<unknown>),
  pgWrite = String(write),
  { setup = SETUP, reads = READS }: { setup?: readonly string[]; reads?: readonly string[] } = {},
): Promise<void> {
  await pg.exec("DROP TABLE IF EXISTS p, e, src, log, words, child CASCADE");
  for (const sql of setup) await pg.exec(sql);
  await pg.exec(
    `CREATE OR REPLACE FUNCTION f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${text}; RETURN ${row}; END $$;
     CREATE TRIGGER t ${timing} ${event} ON src FOR EACH ROW EXECUTE FUNCTION f()`,
  );
  const refused = await failure(pg.exec(pgWrite));
  for (const batched of [true, false]) {
    triggerBatchTuning.enabled = batched;
    const owner = await publicOwner();
    const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
    try {
      for (const sql of setup) await db.execute(sql);
      await db.execute(`CREATE TRIGGER t ${timing} ${event} ON src BEGIN ${text}; END`);
      const label = `${timing} ${pgWrite}: ${text}`;
      expect(await failure(typeof write === "string" ? db.execute(write) : write(db)), label).toBe(
        refused,
      );
      for (const read of reads)
        expect((await db.execute(read)).rows(), label).toEqual((await pg.query(read)).rows);
    } finally {
      await db.close();
      await owner.close();
    }
  }
}

describe("in a trigger body", () => {
  it.each(Object.entries(BODIES))("%s", async (_, body) => {
    for (const timing of ["BEFORE", "AFTER"])
      for (const [event, row, write] of WRITES) await fires(timing, event, row, body(row), write);
  });
  it("for the rows of a batch write", async () => {
    const values = BODIES["in VALUES of an INSERT"]?.("OLD") ?? "";
    for (const timing of ["BEFORE", "AFTER"]) {
      await fires(
        timing,
        "UPDATE",
        "NEW",
        values,
        (db) =>
          db.update("src", [
            { id: 1, k: 7 },
            { id: 3, k: 8 },
          ]),
        "UPDATE src SET k = CASE id WHEN 1 THEN 7 ELSE 8 END WHERE id <> 2",
      );
      await fires(
        timing,
        "DELETE",
        "OLD",
        values,
        (db) => db.delete("src", [{ id: 1 }, { id: 3 }]),
        "DELETE FROM src WHERE id <> 2",
      );
    }
  });
});
describe("in the statement that fires", () => {
  for (const [event, row, write, pgWrite] of FIRING)
    it(write, async () => {
      for (const timing of ["BEFORE", "AFTER"])
        for (const text of [RECORD(row), BODIES["in VALUES of an INSERT"]?.(row) ?? ""])
          await fires(timing, event, row, text, write, pgWrite);
    });
});
describe("beside a rule of the table written or of the body's", () => {
  for (const [name, rule] of Object.entries(RULES))
    for (const [table, column] of [
      ["src", "k"],
      ["log", "x"],
    ] as const)
      it(`${name} on ${table}`, async () => {
        const setup = withRule(table, rule(column));
        for (const timing of ["BEFORE", "AFTER"])
          for (const [event, row, write] of RULED)
            for (const body of [
              RECORD(row),
              `UPDATE log SET x = ${row}.k WHERE id = ${row}.id`,
              // No index finds these rows, so the bodies run row by row.
              `UPDATE log SET x = x + ${row}.k WHERE y = 0; DELETE FROM p WHERE k = ${row}.k`,
            ])
              await fires(timing, event, row, body, write, write, { setup });
      });
  it("a generated TEXT column a foreign-key action computes anew", async () => {
    const setup = [
      ...SETUP,
      "CREATE TABLE child (id INT PRIMARY KEY, r INT REFERENCES src ON DELETE SET NULL, g TEXT GENERATED ALWAYS AS (COALESCE('#' || r, 'none')) STORED)",
      "INSERT INTO child VALUES (1, 1), (2, 3)",
    ];
    const reads = [...READS, "SELECT * FROM child ORDER BY id"];
    for (const timing of ["BEFORE", "AFTER"])
      for (const write of ["DELETE FROM src WHERE id < 3", "DELETE FROM src RETURNING id"])
        for (const body of [RECORD("OLD"), "UPDATE log SET x = x + OLD.id WHERE y = 0"])
          await fires(timing, "DELETE", "OLD", body, write, write, { setup, reads });
  });
});
