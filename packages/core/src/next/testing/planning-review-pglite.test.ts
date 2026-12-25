/**
 * Regressions found while reviewing shared LATERAL prefixes and equality decorrelation
 * (engine/lateral-probes.ts, engine/optimizer.ts), against PostgreSQL. PostgreSQL's rows and
 * sequence values are the authority. Runs on the public database with its default memory limit, so
 * a chain that stops sharing its prefix fails with 53200 as it does for a user.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";

let pg: PGlite;
let db: MinnowDatabase;

const SETUP = [
  "CREATE TABLE t (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT, a INT, s TEXT)",
  "INSERT INTO t SELECT g, g % 4, (g * 7) % 10, 'x' || (g % 5) FROM generate_series(1, 12) g",
  "INSERT INTO q SELECT g, g % 5, (g * 3) % 11, 'x' || (g % 6) FROM generate_series(1, 40) g",
  "INSERT INTO t VALUES (13, NULL, NULL, NULL)",
  "INSERT INTO q VALUES (41, NULL, NULL, NULL)",
  "CREATE TABLE p (id INT PRIMARY KEY, z INT, k INT, s TEXT)",
  "INSERT INTO p VALUES (1, 0, 1, 'x'), (2, 2, 1, '5'), (3, 3, 2, '7'), (4, NULL, 2, 'q')",
];

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  for (const sql of SETUP) await both(sql);
}, 60_000);
afterAll(async () => {
  await db.close();
  await pg.close();
});

async function both(sql: string): Promise<void> {
  await pg.exec(sql);
  await db.execute(sql);
}

const text = (value: unknown): string =>
  typeof value === "string"
    ? value
    : JSON.stringify(value ?? null, (_, inner: unknown) =>
        typeof inner === "bigint" ? Number(inner) : inner,
      );

async function matches(sql: string): Promise<void> {
  const result = await db.execute(sql);
  const actual: string[] = [];
  for (let row = 0; row < result.rowCount; row += 1)
    actual.push(result.columns.map((_, column) => text(resultCell(result, row, column))).join("|"));
  const expected = (await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows.map((row) =>
    row.map(text).join("|"),
  );
  expect(actual.sort(), sql).toEqual(expected.sort());
}

const top = (alias: string, of: string) =>
  `LEFT JOIN LATERAL (SELECT q.id, q.a FROM q WHERE q.a < ${of}.a ORDER BY q.a DESC, q.id LIMIT 1) ${alias} ON true`;

describe("a correlated subquery whose key is an expression over the outer row", () => {
  it("keeps its rows when another condition reads the outer row too", async () => {
    await matches(
      "SELECT t.id, (SELECT count(*) FROM q e WHERE e.id = t.k + 1 AND e.a < t.k + 5) FROM t",
    );
    await matches(
      "SELECT t.id, (SELECT max(e.a) FROM q e WHERE e.k = coalesce(t.k, 0) AND e.a < t.a) FROM t",
    );
  });

  it("keeps its rows when the key is the count of a LATERAL", async () => {
    await matches(
      `SELECT t.id, (SELECT count(*) FROM q e WHERE e.id = x.c AND e.a < x.c + 5) FROM t
       LEFT JOIN LATERAL (SELECT count(*)::int AS c FROM q u WHERE u.k = t.k) x ON true`,
    );
  });

  it("deletes and updates only the rows PostgreSQL does", async () => {
    await both("CREATE TABLE d AS SELECT id, k, a FROM t");
    const count = "(SELECT count(*) FROM q e WHERE e.k = d.k + 1 AND e.a < d.a + 9)";
    await both(`UPDATE d SET a = ${count} + 1 WHERE d.id < 5`);
    await matches("SELECT id, a FROM d");
    await both(`DELETE FROM d WHERE ${count} = 0`);
    await matches("SELECT id, a FROM d");
  });

  const outer = fc.constantFrom("t.k", "t.a", "t.id");
  const key = fc.oneof(
    outer,
    outer.map((column) => `${column} + 1`),
    outer.map((column) => `coalesce(${column}, 0)`),
    outer.map((column) => `abs(${column} - 3)`),
    outer.map((column) => `CASE WHEN t.a > 2 THEN ${column} ELSE 1 END`),
  );
  const condition = fc
    .tuple(
      fc.constantFrom("e.k", "e.a", "e.id"),
      fc.constantFrom("=", "=", "<", "<=", "<>", "IS NOT DISTINCT FROM"),
      key,
    )
    .map((parts) => parts.join(" "));
  const where = fc
    .array(condition, { minLength: 1, maxLength: 3 })
    .map((conditions) => conditions.join(" AND "));
  const subquery = fc.tuple(
    fc.constantFrom<(conditions: string) => string>(
      (w) => `(SELECT count(*) FROM q e WHERE ${w})`,
      (w) => `(SELECT max(e.a) FROM q e WHERE ${w})`,
      (w) => `(SELECT e.id FROM q e WHERE ${w} ORDER BY e.id LIMIT 1)`,
      (w) => `EXISTS (SELECT 1 FROM q e WHERE ${w})`,
      (w) => `t.a IN (SELECT e.a FROM q e WHERE ${w})`,
    ),
    where,
  );
  for (const seed of seedsFor("next-expression-key-subqueries", [0x51c7]))
    it(`matches PostgreSQL for generated keys and conditions, seed ${String(seed)}`, async () => {
      await fc.assert(
        fc.asyncProperty(subquery, async ([build, w]) => {
          await matches(`SELECT t.id, ${build(w)} AS z FROM t`);
        }),
        { seed, numRuns: 60 },
      );
    }, 60_000);
});

describe("a name read past a FROM entry that has the alias of the entry it reads", () => {
  it("reads the outer column", async () => {
    // A quoted name with a dot is one column, and no field of the inner entry.
    for (const from of ["(SELECT 2 AS id) o", "q o"])
      for (const value of [2, 7])
        await matches(
          `SELECT EXISTS (SELECT 1 FROM ${from} WHERE "o.id" = ${String(value)})
           FROM (SELECT 7 AS id, 2 AS "o.id") o`,
        );
    await matches(
      "SELECT n.id FROM p AS n WHERE z >= (SELECT max(n.id) - 38 FROM q AS n WHERE z < n.id)",
    );
    await matches(
      `SELECT n.id FROM t n, p o WHERE EXISTS
         (SELECT 1 FROM t AS n JOIN (SELECT n.a AS i FROM p AS z) u ON o.id = 2 AND u.i > 5)`,
    );
  });
});

describe("a shared LATERAL prefix", () => {
  it("calls nextval once per row its guard keeps, before the joins", async () => {
    const chain = `FROM t
      JOIN LATERAL (SELECT q.id, q.a FROM q WHERE q.k = t.k) x ON true
      JOIN LATERAL (SELECT q.id, q.a FROM q WHERE q.k = x.a) y ON true
      CROSS JOIN LATERAL (SELECT count(*) AS c FROM q WHERE q.a < y.a) z`;
    for (const [index, guard] of [
      "10 / t.id > 1",
      "lower(t.s) <> 'x1'",
      "t.s LIKE 'x%'",
    ].entries()) {
      const sequence = `guarded_${String(index)}`;
      await both(`CREATE SEQUENCE ${sequence}`);
      await matches(
        `SELECT count(*), sum(z.c) ${chain} WHERE ${guard} AND nextval('${sequence}') + t.id > 5`,
      );
      await matches(`SELECT currval('${sequence}')`);
    }
  });

  it("stays shared below a recursive body that reads its own column by a bare name", async () => {
    await matches(`SELECT t.id, z.a FROM t ${top("x", "t")} ${top("y", "x")}
      LEFT JOIN LATERAL (
        WITH RECURSIVE rr(i) AS (
          SELECT 1 UNION ALL SELECT i + 1 FROM rr WHERE i < y.a AND i < 4
        ) SELECT max(i) AS a FROM rr
      ) r ON true ${top("z", "r")}`);
  });

  it("stays shared in a derived table filtered with EXISTS", async () => {
    for (const exists of ["EXISTS", "NOT EXISTS"])
      await matches(`SELECT c0.u, l.a FROM (
          SELECT t.id AS u, y.a AS v FROM t ${top("x", "t")} ${top("y", "x")} ${top("z", "y")}
          WHERE ${exists} (SELECT 1 FROM q e WHERE e.id = x.a)
        ) c0 LEFT JOIN LATERAL (SELECT max(q.a) AS a FROM q WHERE q.k <= c0.v) l ON true`);
  });

  it("gives NULL for the whole row of a LATERAL that matched nothing", async () => {
    await matches(`SELECT t.id, row_to_json(y)::text IS NULL
      FROM t ${top("x", "t")} ${top("y", "x")} ${top("z", "y")}`);
  });

  it("reads the count of an earlier LATERAL in a join condition inside a later one", async () => {
    await matches(`SELECT count(*), count(h.v), sum(h.a) FROM t
      JOIN LATERAL (SELECT count(*)::int AS c FROM q u WHERE u.id = t.k) g ON true
      LEFT JOIN LATERAL (SELECT e.k AS v, f.a FROM q e JOIN t f ON f.a <> g.c) h ON true
      LEFT JOIN LATERAL (SELECT count(*) AS c FROM q e WHERE e.k < h.v) r ON true`);
  });

  it("filters with a WHERE guard before a join condition that can fail", async () => {
    for (const guard of ["coalesce(p.z, 1) <> 0", "p.s ~ '^[0-9]+$'"])
      await matches(`SELECT p.id FROM p JOIN q f ON f.k = 6 / p.z
        JOIN LATERAL (SELECT e.a FROM q e WHERE e.a < p.k + 3) x ON true
        JOIN LATERAL (SELECT e.a FROM q e WHERE e.a < x.a) y ON true
        JOIN LATERAL (SELECT count(*) AS c FROM q e WHERE e.a > y.a) w ON true
        WHERE ${guard}`);
  });
});
