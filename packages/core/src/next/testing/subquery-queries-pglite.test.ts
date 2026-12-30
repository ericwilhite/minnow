/**
 * Law: PostgreSQL's rows, columns and SQLSTATEs for queries in the places the generated suite
 * (subquery-forms-pglite.test.ts) does not reach: MERGE, trigger bodies, `SET (a, b) = (query)`,
 * and names and constants a query repeats. A statement with thousands of terms or arms runs, or is
 * 54001: never a stack overflow, however small the stack.
 */
import { PGlite } from "@electric-sql/pglite";
// eslint-disable-next-line no-restricted-imports -- Test-only: a process with a small stack.
import { spawnSync } from "node:child_process";
// eslint-disable-next-line no-restricted-imports -- Test-only: a process with a small stack.
import { fileURLToPath } from "node:url";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { CHAINS } from "./long-chains.js";

const SETUP = [
  "CREATE TABLE t (id INT PRIMARY KEY, a INT, k INT)",
  "CREATE TABLE u (id INT PRIMARY KEY, a INT, k INT)",
  "INSERT INTO t VALUES (1, 1, 1), (2, 2, NULL), (3, NULL, 2), (4, 4, 3), (9, 9, 9)",
  "INSERT INTO u VALUES (1, 1, 1), (2, 2, 1), (3, NULL, 2), (4, 4, 3)",
];
const CONTENTS = ["SELECT * FROM t ORDER BY id", "SELECT * FROM u ORDER BY id"];

let pg: PGlite;
let db: MinnowDatabase;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
});
beforeEach(async () => {
  await pg.exec("DROP TABLE IF EXISTS t, u; BEGIN; COMMIT");
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) {
    await pg.exec(sql);
    await db.execute(sql);
  }
});
afterEach(() => db.close());
afterAll(() => pg.close());

const state = (error: unknown): unknown =>
  (error as { sqlState?: unknown }).sqlState ?? (error as { code?: unknown }).code;
const named = (name: string) => (name === "expression" ? "?column?" : name.replace(/\0.*$/u, ""));
const plain = (value: unknown) => (typeof value === "bigint" ? Number(value) : value);

/** A statement's column names and rows, or its SQLSTATE. */
async function inPostgres(sql: string) {
  try {
    const { fields, rows } = await pg.query<unknown[]>(sql, [], { rowMode: "array" });
    return { names: fields.map(({ name }) => name), rows: rows.map((row) => row.map(plain)) };
  } catch (error) {
    return { state: state(error) };
  }
}
async function inMinnow(sql: string) {
  try {
    const result = await db.query(sql);
    return {
      names: result.columns.map(({ name }) => named(name)),
      rows: result.tuples().map((row) => row.map(plain)),
    };
  } catch (error) {
    if (state(error) === undefined) throw error;
    return { state: state(error) };
  }
}
/** The SQLSTATE of a write, or null, and what the tables then hold. */
async function written(run: (sql: string) => Promise<unknown>, read: typeof inMinnow, sql: string) {
  const failed = await run(sql).then(() => null, state);
  return { failed, tables: [await read(CONTENTS[0] ?? ""), await read(CONTENTS[1] ?? "")] };
}
async function sameWrite(sql: string, translated = sql): Promise<void> {
  const expected = await written((text) => pg.exec(text), inPostgres, translated);
  expect(await written((text) => db.execute(text), inMinnow, sql), sql).toEqual(expected);
}

describe("in a write", () => {
  it.each([
    "MERGE INTO t USING (SELECT id, a FROM u UNION SELECT 7, 7) s ON t.id = s.id WHEN MATCHED THEN DELETE WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, s.a)",
    "MERGE INTO t USING (VALUES (1, 5), (11, 5)) s(id, a) ON t.id = s.id WHEN MATCHED THEN UPDATE SET a = (SELECT 3 UNION SELECT 3) WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, s.a)",
    "MERGE INTO t USING (WITH q AS (SELECT 12 AS id) SELECT id FROM q) s ON t.id = s.id WHEN NOT MATCHED THEN INSERT (id, a) VALUES (s.id, (VALUES (8)))",
    "MERGE INTO t USING u s ON t.id = s.id AND s.id IN (SELECT 3 UNION SELECT 4) WHEN MATCHED THEN UPDATE SET a = 77",
    "UPDATE t SET (a, k) = (SELECT u.k, u.a FROM u WHERE u.id = t.id)",
    "UPDATE t SET (a, k) = (SELECT 1, 2 UNION SELECT 1, 2), id = id + 20 WHERE id IN (VALUES (1), (3))",
    "UPDATE t SET (a, k) = (VALUES (t.k, t.a))",
    "UPDATE t SET (a, k) = (SELECT a, k FROM u)",
    "UPDATE t SET (a, k) = (SELECT a FROM u WHERE u.id = 1)",
    "UPDATE t SET (a, k) = ROW(1, 2), (id) = (SELECT t.id + 50)",
    "UPDATE t SET a = 5 WHERE id IN (SELECT id FROM u WHERE random() < 2 UNION SELECT 1 WHERE random() < 0)",
    "INSERT INTO t (WITH q AS (SELECT 30 AS id) SELECT id, id, id FROM q UNION VALUES (31, 1, 1))",
    "INSERT INTO t VALUES (30, 1, 1) UNION SELECT 31, 2, 2 ORDER BY 1 LIMIT 1",
    "INSERT INTO t ((SELECT 30, 1, 1) EXCEPT SELECT id, a, k FROM u)",
    "INSERT INTO t VALUES (30, (VALUES (5)), (SELECT 6 UNION SELECT 6))",
    "INSERT INTO t VALUES (30, (VALUES (5), (6)), 1)",
  ])("%s", (sql) => sameWrite(sql));

  it.each([
    "UPDATE u SET a = 50 WHERE u.id IN (SELECT NEW.id UNION SELECT NEW.k)",
    "UPDATE u SET a = 50 WHERE u.id IN (VALUES (NEW.id), (2))",
    "DELETE FROM u WHERE EXISTS (SELECT 1 FROM t WHERE t.k = u.k INTERSECT SELECT 1 WHERE NEW.id = 5)",
    "DELETE FROM u WHERE u.id = ANY (WITH q AS (SELECT NEW.a AS a) SELECT a FROM q)",
  ])("in a trigger body: %s", async (body) => {
    await pg.exec(
      `CREATE OR REPLACE FUNCTION body() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN ${body}; RETURN NULL; END $$;
       CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW EXECUTE FUNCTION body()`,
    );
    await db.execute(`CREATE TRIGGER tr AFTER INSERT ON t FOR EACH ROW BEGIN ${body}; END`);
    await sameWrite("INSERT INTO t VALUES (5, 3, 1), (6, NULL, 4), (7, 1, NULL)");
  });

  it("refuses a random row assigned to several columns, which would be drawn once per column", async () => {
    await expect(
      db.execute("UPDATE t SET (a, k) = (SELECT 1, floor(random())::int)"),
    ).rejects.toMatchObject({ sqlState: "0A000" });
  });
});

describe("in a query", () => {
  // Two correlated subqueries in one condition: each keeps its own link to the outer row.
  const two = [
    "SELECT id FROM t WHERE a NOT IN (SELECT u.k FROM u WHERE u.a < t.a) AND EXISTS (SELECT 4 WHERE t.a = 2) ORDER BY id",
    "SELECT id FROM t WHERE NOT EXISTS (SELECT 1 FROM u WHERE u.k = t.a) AND NOT EXISTS (SELECT 1 WHERE t.a = 9) ORDER BY id",
    "SELECT id FROM t WHERE a NOT IN (SELECT u.a FROM u WHERE u.id = t.id) AND (EXISTS (SELECT 1 FROM u w WHERE w.a <> t.id OR w.k = t.k) OR id = 9) ORDER BY id",
  ];
  it.each([
    ...two,
    "SELECT (VALUES (7)), (SELECT 1 UNION SELECT 1), (WITH w AS (SELECT 3 AS three) SELECT three FROM w)",
    "SELECT (VALUES (7), (8))",
    "SELECT (VALUES (7, 8))",
    "SELECT (SELECT 1 UNION SELECT 2)",
    "SELECT (SELECT 1, 2 UNION SELECT 1, 2)",
    "SELECT ARRAY(SELECT 1, 2)",
    "SELECT 1 WHERE 1 IN (SELECT 1, 2 UNION SELECT 1, 2)",
    "SELECT 1 WHERE (1, 2) IN (VALUES (1))",
    "SELECT 1 WHERE 1 IN (SELECT 1 UNION SELECT 1, 2)",
    "SELECT 1 WHERE 1 IN (VALUES (1), (2, 3))",
    "SELECT 1 WHERE EXISTS (VALUES (1, 2), (3, 4))",
    "SELECT EXISTS (SELECT id, a FROM t UNION SELECT 1, 2) AS e, ARRAY(VALUES (2), (NULL), (1)) AS v",
    "SELECT count(*) FROM t GROUP BY 'x'",
    "SELECT count(*) FROM t GROUP BY 1.5",
    "SELECT count(*) FROM t GROUP BY NULL",
    "SELECT 'a' COLLATE nowhere",
    "SELECT id FROM t ORDER BY id::text COLLATE nowhere",
    "SELECT DISTINCT a, a::text FROM t ORDER BY a, a::text",
    "SELECT DISTINCT a, a::text FROM t ORDER BY k",
    "SELECT id, ARRAY(SELECT DISTINCT x FROM (VALUES (a), (id), (3)) v(x) ORDER BY 1 DESC) FROM t ORDER BY id",
    "SELECT id, (SELECT string_agg(x::text, ',') FROM (SELECT x FROM (VALUES (a), (id), (3)) v(x) GROUP BY x ORDER BY count(*), x DESC) q) FROM t ORDER BY id",
    "SELECT * FROM (SELECT id, id FROM t WHERE id < 3) x ORDER BY 1",
    "SELECT id FROM (SELECT id, id FROM t) x",
    "SELECT x.id FROM (SELECT id, a AS id FROM t) x",
    "WITH x AS (SELECT id, a AS id, k FROM t WHERE id < 3) SELECT * FROM x ORDER BY k",
  ])("%s", async (sql) => {
    expect(await inMinnow(sql)).toEqual(await inPostgres(sql));
  });

  // A short VALUES of integers, or of casts to one type, is read as a list. The rest are rows.
  it.each([
    "SELECT id, a IN (VALUES (1), (-2), (4)) AS v, k NOT IN (VALUES (1::int), (NULL)) AS n FROM t ORDER BY id",
    "SELECT id, a IN (VALUES (1::int), (NULL::int)) AS v, a NOT IN (VALUES (1::int), (NULL::int)) AS n FROM t ORDER BY id",
    "SELECT id FROM t WHERE id IN (VALUES (1.0), (4)) OR id IN (VALUES (9.5::int)) ORDER BY id",
    "SELECT id FROM t WHERE id IN (VALUES (1), (2), (4) ORDER BY 1 DESC LIMIT 2) ORDER BY id",
    "SELECT id FROM t WHERE id IN (VALUES (a), (4)) ORDER BY id",
    "SELECT id FROM t WHERE id IN (VALUES ('1'))",
    "SELECT id FROM t WHERE id::text IN (VALUES (1), (2))",
    "SELECT '1' IN (VALUES (1), (2)) AS v, '1' IN (VALUES ('1'), ('2')) AS w",
    // A typed constant is no position in the select list, and neither is one past the integers.
    "SELECT count(*) AS c FROM t GROUP BY TIMESTAMP '2020-01-01 10:00:00'",
    "SELECT id FROM t ORDER BY DATE '2020-01-01', id",
    "SELECT id FROM t GROUP BY 9999999999",
    // An aggregate takes the rows of an ordered query in its order.
    ...["string_agg(q.a::text, ',')", "array_agg(q.a)"].map(
      (values) =>
        `SELECT id, (SELECT ${values} FROM (SELECT a FROM u ORDER BY id DESC LIMIT 4) q WHERE q.a >= t.k) AS x FROM t ORDER BY id`,
    ),
    // An ON condition may read the outer row, also below another query or an outer join.
    ...["JOIN", "LEFT JOIN"].flatMap((join) =>
      [
        `EXISTS (SELECT 1 FROM u ${join} t z ON z.id = u.k AND z.a <> o.id WHERE u.k = o.k)`,
        `id IN (SELECT u.id FROM u ${join} t z ON z.id = u.k AND z.a <> o.id UNION SELECT 9)`,
        `(SELECT count(z.id) FROM u ${join} t z ON z.id = u.k AND z.a <> o.id) > 2`,
        `(SELECT sum(q.id) FROM (SELECT z.id FROM u ${join} t z ON z.id = u.k WHERE u.k = o.k) q) > 0`,
        `EXISTS (SELECT 1 FROM u WHERE u.k = o.k AND u.a IN (SELECT y.k FROM u y ${join} t z ON z.id = y.k AND z.a <> o.a))`,
        // The ON condition reads the outer `o`, WHERE its own.
        `EXISTS (SELECT 1 FROM t z ${join} u y ON y.k = o.k AND y.id = z.id, u o WHERE o.id = 1 AND y.id > 1)`,
      ].map((condition) => `SELECT id FROM t o WHERE ${condition} ORDER BY id`),
    ),
    // A name without its table may be a column of the outer query, one or more queries out.
    ...[
      "EXISTS (SELECT 1 FROM u WHERE u.k = o.k AND u.id <> b)",
      "EXISTS (SELECT 1 FROM u WHERE u.k = o.k AND u.id IN (SELECT y.k FROM u y WHERE y.id <> b))",
      "(SELECT max(u.id) FROM u WHERE u.k = o.k AND u.id <> b) > 1",
      "id IN (SELECT u.id FROM u WHERE u.k = o.k UNION SELECT b)",
      "EXISTS (SELECT 1 FROM u JOIN u y ON y.id = u.id AND y.a = b WHERE u.k = o.k)",
    ].map(
      (condition) =>
        `WITH o AS (SELECT id, k, a AS b FROM t) SELECT id FROM o WHERE ${condition} ORDER BY id`,
    ),
    // As floats, two BIGINTs are one value: a row they both equal is one row, with one group.
    ...[
      "x IN (SELECT y FROM w)",
      "x IN (SELECT y FROM w UNION SELECT 3)",
      "x IN (SELECT y FROM w WHERE w.k = v.k)",
      "EXISTS (SELECT 1 FROM w WHERE y = x)",
      "k IN (SELECT w.k FROM w WHERE y = x)",
      "(SELECT count(*) FROM w WHERE y = x) = 2",
    ].map(
      (condition) =>
        `WITH v(x, k) AS (VALUES (9007199254740992::float8, 1), (3, 1), (4, 1)), w(y, k) AS (VALUES (9007199254740992, 1), (9007199254740993, 1), (3, 1)) SELECT x::int8 FROM v WHERE ${condition} ORDER BY 1`,
    ),
    // A UNION ALL can repeat a value, and so can one column of several.
    "SELECT id FROM t WHERE id IN (SELECT a FROM u UNION ALL SELECT k FROM u) ORDER BY id",
    "SELECT id FROM t WHERE id IN (SELECT x FROM (SELECT a, id FROM u UNION SELECT a, 7 FROM u) q(x, y)) ORDER BY id",
    // Equal NUMERICs that print differently: each group shows one of its own rows.
    "SELECT DISTINCT x::text, k FROM (VALUES (1.0, 1), (1.00, 2)) v(x, k) ORDER BY k",
    "SELECT x::text, k FROM (VALUES (1.0, 1), (1.00, 2)) v(x, k) GROUP BY x, k ORDER BY k",
    "SELECT x::text, k FROM (SELECT 1.0 AS x, 1 AS k UNION SELECT 1.00, 2) q ORDER BY k",
    "SELECT t FROM (SELECT DISTINCT x, x::text AS t FROM (VALUES (1.0), (1.00), (2)) v(x)) q ORDER BY t",
  ])("%s", async (sql) => {
    expect(await inMinnow(sql)).toEqual(await inPostgres(sql));
  });

  // Not differentials: these refusals are the ones left (docs/sql/select.mdx).
  it.each([
    "SELECT t.id FROM t LEFT JOIN u ON t.id = u.id AND EXISTS (SELECT 1 FROM t x WHERE x.a = t.a AND x.k = u.k UNION SELECT 1 WHERE t.a > u.a)",
  ])("refuses %s", async (sql) => {
    await expect(db.query(sql)).rejects.toMatchObject({ sqlState: "0A000" });
  });
});

describe("long statements", () => {
  it.each(Object.keys(CHAINS))("runs or refuses: %s", async (name) => {
    const chain = CHAINS[name];
    if (chain === undefined) throw new Error(name);
    const result = await inMinnow(chain.sql(chain.terms));
    expect("state" in result ? result.state : result.rows).toEqual(chain.expected(chain.terms));
  });

  it("does the same on a stack a third the usual size", () => {
    const run = spawnSync(
      process.execPath,
      [
        "--stack-size=350",
        fileURLToPath(import.meta.resolve("vite-node/cli")),
        fileURLToPath(new URL("long-chains.child.ts", import.meta.url)),
      ],
      { encoding: "utf8", timeout: 110_000 },
    );
    expect(run.stderr).toBe("");
    expect(run.stdout.trim().split("\n")).toEqual(
      Object.keys(CHAINS).map((name) => `${name}: as expected`),
    );
  }, 120_000);
});
