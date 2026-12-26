/**
 * SQL alias shadowing, join scoping, collation conflict, subquery grouping, view column lists,
 * timestamp rounding, and trigger-table qualification. The authority is PostgreSQL's rows, and the
 * tables after a write. A test marked `it.fails` is a known limit, described beside it.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { oracleRows } from "./differential-adapter.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

const TABLES = [
  "CREATE TABLE p (id INT PRIMARY KEY, a INT, k INT)",
  "CREATE TABLE e (id INT PRIMARY KEY, k INT, v INT)",
  "CREATE TABLE q (id INT PRIMARY KEY, k INT)",
  'CREATE TABLE "x.y" (id INT PRIMARY KEY, "x.y" INT, k INT)',
  "CREATE TABLE d (id INT PRIMARY KEY, n NUMERIC(5, 2), j JSONB)",
];
const ROWS = [
  "DELETE FROM p",
  "DELETE FROM e",
  "DELETE FROM q",
  'DELETE FROM "x.y"',
  "INSERT INTO p VALUES (1,1,1),(2,2,2),(3,3,3),(4,2,4),(5,5,1),(6,0,NULL),(7,NULL,5)",
  "INSERT INTO e VALUES (1,1,5),(2,1,1),(3,2,2),(4,0,4),(5,NULL,3),(6,3,NULL),(7,2,2)",
  "INSERT INTO q VALUES (1,1),(2,2),(3,2),(4,NULL)",
  'INSERT INTO "x.y" VALUES (1,2,3),(2,2,1),(3,NULL,2),(4,1,1)',
];

let pg: PGlite;
let core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  core = await new StorageCore().open();
  Object.defineProperty(core.harness, "governor", { value: new Governor(2 ** 32) });
  for (const sql of [...TABLES, ...ROWS]) {
    await pg.exec(sql);
    await core.execute(sql);
  }
}, 60_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});

const sorted = (rows: ReadonlyArray<readonly unknown[]>): string[] =>
  rows
    .map((row) =>
      JSON.stringify(row.map((value) => (value === null ? null : String(value as number)))),
    )
    .sort();
const inPostgres = async (sql: string): Promise<string[]> =>
  sorted((await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows);
const inMinnow = async (sql: string): Promise<string[]> => {
  const result = await core.execute(sql);
  const rows = "batches" in result ? result : result.returning;
  return rows ? sorted(oracleRows(rows).map((row) => Object.values(row))) : [];
};

/** The statement's rows, and those of `written` after it. PostgreSQL must accept it. */
async function compare(sql: string): Promise<void> {
  const written = /^(?:UPDATE|DELETE FROM) (\w+)/u.exec(sql)?.[1];
  try {
    const expected = await inPostgres(sql);
    expect(await inMinnow(sql)).toEqual(expected);
    if (written !== undefined) {
      const after = `SELECT * FROM ${written}`;
      expect(await inMinnow(after)).toEqual(await inPostgres(after));
    }
  } finally {
    if (written !== undefined)
      for (const undo of ROWS) {
        await pg.exec(undo);
        await core.execute(undo);
      }
  }
}

describe("an ON reads the outer entry when a later entry repeats its alias", () => {
  // Refused with 42P01 while `separateAliases` read every ON as if it saw the whole FROM.
  it.each([
    "SELECT e.id FROM e WHERE EXISTS (SELECT 1 FROM q JOIN (SELECT e.id AS o) n ON e.k = 2 JOIN p e ON e.a = 5)",
    "SELECT e.id FROM e WHERE EXISTS (SELECT 1 FROM q JOIN (SELECT e.id AS o) n ON e.k = 2, p e WHERE e.a = 5)",
    "SELECT n FROM (VALUES (1),(2)) AS e(n) WHERE NOT EXISTS (SELECT 1 FROM e, p JOIN q ON q.k = p.id AND q.id = n WHERE n IS NULL)",
    "DELETE FROM e WHERE EXISTS (SELECT 1 FROM q JOIN (SELECT e.id AS o) n ON e.k = 2 JOIN p e ON e.a = 5) RETURNING id",
    "UPDATE e SET v = 0 WHERE EXISTS (SELECT 1 FROM q LEFT JOIN (SELECT e.id AS o) n ON e.k = 2 JOIN p e ON n.o = e.a) RETURNING id",
  ])("%s", compare, 60_000);
});

it("a LATERAL reads the outer entry when a later entry repeats its alias", async () => {
  // A planted defect that no other test caught: the LATERAL sees the entries after it.
  await compare("SELECT e.id, (SELECT max(x.c) FROM q, LATERAL (SELECT e.k AS c) x, p e) FROM e");
});

describe("self-joins, correlated subqueries, and alias scoping", () => {
  it.each([
    // It was 42000: only the select list of the EXISTS reads the outer row.
    "SELECT y.k FROM (SELECT 1) y(k) LEFT JOIN e ON EXISTS (SELECT y.k FROM p n (a, b, c))",
    // The same in a WHERE, which has a check of its own (`decorrelatePredicate`).
    "SELECT id FROM p WHERE EXISTS (SELECT p.a FROM generate_series(1, 2) g(x))",
    // It was 0A000: the outer column "x.y" comes before the whole row of the source "x.y".
    'SELECT count(*) FROM "x.y" e WHERE k IN (SELECT "x.y" FROM p "x.y")',
  ])("%s", compare, 60_000);
});

describe("join scoping and expression edge cases", () => {
  it.each([
    // The series' own step read its column without a qualifier, and found the outer one.
    "SELECT id FROM e WHERE k IN (SELECT k FROM generate_series(1, 2) AS n(k))",
    "SELECT id, (SELECT count(*) FROM generate_series(1, 3) id) FROM p",
    "DELETE FROM p WHERE id IN (SELECT id FROM generate_series(1, 4) g(id)) RETURNING id",
    "UPDATE p SET a = (SELECT count(*) FROM generate_series(1, 3) g(k)) RETURNING id, a",
    // An inner join on a constant false below a FULL JOIN.
    "SELECT count(*) FROM p x JOIN q ON false FULL JOIN e ON e.k = x.k",
    // The column names of a source of a DELETE were not used: z.id read q.id, not q.k.
    "DELETE FROM p USING q z (a, id) WHERE p.k < z.id RETURNING p.id",
  ])("%s", compare, 60_000);
});

/** The SQLSTATE each engine refuses a statement with, or null. */
async function states(sql: string): Promise<{ postgres: string | null; minnow: string | null }> {
  const stateOf = (error: unknown): string => {
    const { code, sqlState } = error as { code?: string; sqlState?: string };
    return sqlState ?? code ?? String(error);
  };
  const postgres = await inPostgres(sql).then(() => null, stateOf);
  return { postgres, minnow: await inMinnow(sql).then(() => null, stateOf) };
}

// These deleted wrong rows. Each row of p would need a FULL JOIN of its own: a known limit.
it.each([
  "DELETE FROM p WHERE id NOT IN (SELECT o FROM (SELECT a AS o FROM q) z FULL JOIN e ON e.v = o) RETURNING id",
  'DELETE FROM p WHERE id >= ALL (SELECT p.o / 2 FROM (SELECT a AS o FROM "x.y") p FULL JOIN e q ON q.v = p.o) RETURNING id',
  "SELECT id, (SELECT count(o) FROM e FULL JOIN (SELECT p.id AS o FROM q WHERE q.id = p.id) z ON e.id = o) FROM p",
])("a FULL JOIN whose side reads the outer row is refused: %s", async (sql) => {
  expect((await states(sql)).minnow).toBe("0A000");
  expect(await inMinnow("SELECT count(*) FROM p")).toEqual(['["7"]']);
});

// PostgreSQL accepts these, so they run in Minnow only.
it.each([
  // It was XX000, "column … is not in this relation".
  "SELECT sum(z.id) FROM q LEFT JOIN q z ON q.id = v, e x WHERE x.id < z.k",
  // It read z.v, which the ON cannot see: wrong values.
  "SELECT count(*) FROM e z, q JOIN q y ON q.id = v",
  // Its first ON read the p of the second join: wrong values.
  "SELECT count(*) FROM q JOIN e n ON p.k = 2 JOIN e p ON p.id = q.id",
])("a join in a MERGE action whose ON reads an outer row is refused: %s", async (query) => {
  const sql = `MERGE INTO p USING e AS s ON p.id = s.id WHEN MATCHED THEN UPDATE SET a = (${query})`;
  await expect(inMinnow(sql)).rejects.toMatchObject({ sqlState: "0A000" });
});

describe("constants that no row reaches", () => {
  const long = `[${'{"a": 1}, '.repeat(600)}`;
  // Two planted defects that no other test caught: a long malformed jsonb constant that waits for a
  // row, and a number that is too large for the column and does.
  it.each([
    ["22P02", `INSERT INTO d (id, j) SELECT 1, '${long}' WHERE false`],
    ["22P02", `SELECT 1 FROM d WHERE id = 99 AND j = '${long}'`],
    ["22003", "UPDATE d SET n = 99999.5 WHERE false"],
    ["22003", "UPDATE d SET id = 99999999999 WHERE false"],
  ])("fail with %s", async (state, sql) => {
    expect(await states(sql)).toEqual({ postgres: state, minnow: state });
  });

  // Known limits: a constant in a condition that is folded away first, and a NUMERIC that a SELECT
  // without a row gives a column.
  it.fails.each([
    ["22007", "SELECT id FROM p WHERE false AND date 'bad' IS NULL"],
    ["22007", "SELECT CASE WHEN false THEN date 'bad' END"],
    ["22003", "INSERT INTO d (id, n) SELECT 1, 123456.7 WHERE false"],
  ])("fail with %s: %s", async (state, sql) => {
    expect(await states(sql)).toEqual({ postgres: state, minnow: state });
  });
});

describe("a column whose collations conflict, beside an ordinary text", () => {
  const source =
    "(SELECT a || b AS s FROM (SELECT 'a' COLLATE \"C\" AS a, 'B' COLLATE \"POSIX\" AS b) z)";
  // It counts for nothing there, so the text's own collation is used.
  it.each([
    `SELECT s = 'aB' FROM ${source} t`,
    `SELECT s > c FROM ${source} t, (SELECT 'x'::text AS c) u`,
  ])("%s", compare);
  // A known limit. The filter moves into the subquery, where the column is `a || b` again: 42P22.
  it.fails.each([`SELECT s FROM ${source} t WHERE s = 'aB'`])("%s", compare);
});

describe("a subquery that groups by a bare name of the outer row", () => {
  // `a` is a column of `p` alone. A subquery's DISTINCT groups by its select list, so both name `a`.
  it.each([
    "SELECT id FROM p WHERE id IN (SELECT DISTINCT p.a FROM q)",
    "SELECT id FROM p WHERE id IN (SELECT DISTINCT a + 0 FROM q)",
    "SELECT id FROM p WHERE id IN (SELECT DISTINCT a AS b FROM q)",
    "SELECT id FROM p WHERE EXISTS (SELECT DISTINCT a FROM q WHERE q.id = p.k)",
    // An output of that name that is another expression keeps its own meaning.
    "SELECT id FROM p WHERE id IN (SELECT DISTINCT q.k AS a FROM q)",
    "SELECT id, (SELECT count(*) FROM (SELECT q.k AS a FROM q GROUP BY q.k) x) FROM p",
  ])("%s", compare);
  // The group is the outer row's as the select list is (`namesOutput` in engine/optimizer.ts).
  it.each([
    "SELECT id FROM p WHERE id IN (SELECT DISTINCT a FROM q)",
    "SELECT id FROM p WHERE id NOT IN (SELECT DISTINCT a FROM q WHERE a IS NOT NULL)",
    "SELECT id, (SELECT DISTINCT a FROM q) FROM p",
    "SELECT id, (SELECT a FROM q GROUP BY a) FROM p",
    "SELECT id, (SELECT count(*) FROM (SELECT DISTINCT a, k FROM q) x) FROM p",
    "UPDATE p SET k = 9 WHERE id IN (SELECT DISTINCT a FROM q)",
    "DELETE FROM p WHERE id = ANY (SELECT DISTINCT a FROM q)",
  ])("%s", compare);
});

describe("a column list that names the first columns only", () => {
  it.each([
    "UPDATE q SET k = 7 FROM e AS x (o) WHERE q.id = x.v",
    "UPDATE q SET k = o FROM e AS x (o) WHERE q.id = v",
    "DELETE FROM q USING e AS x (o, k) WHERE q.id = x.v AND x.k = 1 RETURNING q.id, o",
    "SELECT o, x.v FROM e x (o) JOIN q AS y (id, r) ON y.r = x.k",
    'SELECT "O", "x.y", k FROM "x.y" AS z ("O")',
    "SELECT id FROM p WHERE EXISTS (SELECT 1 FROM e x (o) WHERE o = p.id AND v = p.k)",
    "SELECT * FROM e x (o) ORDER BY v LIMIT 3",
  ])("%s", compare);
});

describe("a grouping read three times or more, one of whose keys is there twice", () => {
  it.each([
    "SELECT t.n FROM (SELECT id AS n, id AS v, k AS c FROM p) AS t WHERE EXISTS (SELECT t.n FROM q AS z WHERE z.id NOT IN (SELECT t.v FROM e b WHERE b.id = t.c))",
    "WITH g AS (SELECT DISTINCT a, b, k FROM (SELECT id AS a, id AS b, k FROM p) x) SELECT a, k FROM g UNION ALL SELECT b, k FROM g UNION ALL SELECT k, a FROM g",
    "WITH g AS (SELECT a, b, k, count(*) AS c FROM (SELECT id % 3 AS a, id % 3 AS b, k FROM p) x GROUP BY a, b, k) SELECT x.a, y.b, z.k, x.c, y.k FROM g x JOIN g y ON x.a = y.b AND x.k = y.k JOIN g z ON z.a = y.a AND z.k = x.k",
  ])("%s", compare);
});

it("a shorter column list in a view, once its table has other columns", async () => {
  const both = async (sql: string): Promise<void> => {
    await pg.exec(sql);
    await core.execute(sql);
  };
  const views = [
    "CREATE VIEW w1 AS SELECT o, x.c, x.d FROM wide x (o)",
    "CREATE VIEW w2 AS SELECT * FROM w1 y (r)",
    "CREATE VIEW w3 AS SELECT o FROM w1 z (o) WHERE EXISTS (SELECT 1 FROM w2 i (j) WHERE j = o AND d > 3)",
  ];
  await both("CREATE TABLE wide (a INT, b INT, c INT, d INT)");
  await both("INSERT INTO wide VALUES (1, 2, 3, 4), (5, 6, 7, 8)");
  for (const view of views) await both(view);
  for (const change of ["UPDATE wide SET a = 9 WHERE a = 5", "ALTER TABLE wide ADD COLUMN n INT"]) {
    await both(change);
    for (const name of ["w1", "w2", "w3"]) await compare(`SELECT * FROM ${name}`);
    await compare("SELECT o FROM wide x (o)");
  }
  for (const name of ["w3", "w2", "w1"]) await both(`DROP VIEW ${name}`);
  await both("DROP TABLE wide");
});

it("a 60th second is the first of the next minute", async () => {
  await compare(
    `SELECT (TIMESTAMP '2020-01-01 10:20:60')::text, (TIMESTAMP '2020-12-31 23:59:60')::text,
       (TIMESTAMP '2020-01-01 10:20:60.5')::text, (TIME '10:20:60')::text, (TIME '23:59:60')::text,
       (DATE '2020-12-31 23:59:60')::text, CAST(CAST(id AS TEXT) || ':00:60' AS TIME)::text FROM p`,
  );
});

/** The SQLSTATE of `statement` after `setup`, and what `after` then finds, in a database of its own. */
async function history(setup: readonly string[], statement: string, after: string) {
  const owner = await publicOwner({});
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  const own = new PGlite();
  const run = async (execute: (sql: string) => Promise<readonly object[]>) => {
    for (const sql of setup) await execute(sql);
    const state = await execute(statement).then(
      () => null,
      (error: unknown) => {
        const { code, sqlState, message } = error as Error & { code?: string; sqlState?: string };
        return sqlState ?? code ?? message;
      },
    );
    return {
      state,
      after: sorted((await execute(after)).map((row) => Object.values(row) as unknown[])),
    };
  };
  try {
    return {
      postgres: await run(async (sql) => (await own.query<object>(sql)).rows),
      minnow: await run(async (sql) => (await db.execute(sql, [])).rows()),
    };
  } finally {
    await db.close();
    await owner.close();
    await own.close();
  }
}

describe("a DELETE that breaks two rules", () => {
  const parent = [
    "CREATE TABLE a (id INT PRIMARY KEY, u INT UNIQUE)",
    "INSERT INTO a VALUES (1,101),(2,102)",
  ];
  const child = (columns: string, row: string, name = "c"): string[] => [
    `CREATE TABLE ${name} (id INT PRIMARY KEY, ${columns})`,
    `INSERT INTO ${name} VALUES ${row}`,
  ];
  it.each<[string, string[]]>([
    // The second refusal was looked for in a statement that had failed: no SQLSTATE.
    [
      "two SET NULL keys of different parent indexes on NOT NULL columns",
      child(
        "x INT NOT NULL REFERENCES a(id) ON DELETE SET NULL, y INT NOT NULL REFERENCES a(u) ON DELETE SET NULL",
        "(1,2,101)",
      ),
    ],
    // 23502, where PostgreSQL says 23514.
    [
      "a CHECK that a SET NULL breaks at the first row, and a NOT NULL at the second",
      [
        ...child("x INT REFERENCES a(id) ON DELETE SET NULL, CHECK (x IS NOT NULL)", "(1,1)"),
        ...child("y INT NOT NULL REFERENCES a(id) ON DELETE SET NULL", "(1,2)", "d"),
      ],
    ],
    // The actions ran by parent index, not in the order the keys were made: PostgreSQL deletes the
    // child first (it was 23502), and refuses the second one (23001; the child was deleted).
    [
      "a CASCADE that comes before a SET NULL of another parent index",
      child(
        "x INT REFERENCES a(u) ON DELETE CASCADE, y INT NOT NULL REFERENCES a(id) ON DELETE SET NULL",
        "(1,101,1)",
      ),
    ],
    [
      "a RESTRICT that comes before a CASCADE of another parent index",
      child(
        "x INT REFERENCES a(u) ON DELETE RESTRICT, y INT REFERENCES a(id) ON DELETE CASCADE",
        "(1,101,1)",
      ),
    ],
  ])(
    "%s",
    async (_, children) => {
      const { postgres, minnow } = await history(
        [...parent, ...children],
        "DELETE FROM a",
        "SELECT * FROM c",
      );
      expect(minnow).toEqual(postgres);
    },
    60_000,
  );
});

it("a trigger body names its table with a dot", async () => {
  // A planted defect that no other test caught: the body's own qualifier was not found (42703).
  const owner = await publicOwner({});
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      TABLES[3] ?? "",
      ROWS[7] ?? "",
      "CREATE TABLE f (id INT PRIMARY KEY)",
      `CREATE TRIGGER g AFTER INSERT ON f FOR EACH ROW BEGIN
        UPDATE "x.y" SET k = "x.y".k + 10 WHERE "x.y".id = NEW.id;
        DELETE FROM "x.y" WHERE "x.y".id = NEW.id + 1;
      END`,
      "INSERT INTO f VALUES (1)",
    ])
      await db.execute(sql, []);
    const rows = (await db.execute('SELECT id, k FROM "x.y" WHERE id < 3', [])).rows();
    expect(rows).toEqual([{ id: 1, k: 13 }]);
  } finally {
    await db.close();
    await owner.close();
  }
}, 60_000);

it("a stored view and trigger whose ON a later alias repeats still work after a reopen", async () => {
  // Every use of them failed with 42P01 in a database that an earlier build had written.
  const exists =
    "EXISTS (SELECT 1 FROM q JOIN (SELECT e.id AS o) n ON e.k = 2 JOIN p e ON e.a = 5)";
  const read = "SELECT * FROM w ORDER BY id";
  const first = await publicOwner({});
  let db = new MinnowDatabaseClient(first.client, { ready: Promise.resolve() });
  try {
    for (const sql of [
      ...TABLES,
      ...ROWS,
      `CREATE VIEW w AS SELECT e.id FROM e WHERE ${exists}`,
      "CREATE TABLE f (id INT PRIMARY KEY)",
      `CREATE TRIGGER g AFTER INSERT ON f FOR EACH ROW BEGIN
        UPDATE e SET v = 40 + NEW.id WHERE ${exists};
      END`,
    ])
      await db.execute(sql, []);
  } finally {
    await db.close();
    await first.close();
  }
  const again = await publicOwner({ core: first.core });
  db = new MinnowDatabaseClient(again.client, { ready: Promise.resolve() });
  try {
    await pg.exec(`CREATE VIEW w AS SELECT e.id FROM e WHERE ${exists}`);
    const expected = (await pg.query<object>(read)).rows;
    expect(expected).toEqual([{ id: 3 }, { id: 7 }]);
    expect((await db.execute(read, [])).rows()).toEqual(expected);
    await db.execute("INSERT INTO f VALUES (2)", []);
    expect((await db.execute("SELECT id FROM e WHERE v = 42 ORDER BY id", [])).rows()).toEqual(
      expected,
    );
  } finally {
    await pg.exec("DROP VIEW w");
    await db.close();
    await again.close();
  }
}, 60_000);
