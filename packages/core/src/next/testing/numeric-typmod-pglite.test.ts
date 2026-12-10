import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, expect, it } from "vitest";
import { column, schema, table } from "../../engine/schema.js";
import { migrateCatalog } from "../owner/catalog-migration.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = await PGlite.create();
  owner = await publicOwner();
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
}, 60_000);
afterAll(async () => {
  await pg.close();
  await owner.close();
});

async function outcome(run: () => Promise<ReadonlyArray<readonly unknown[]>>) {
  try {
    return { rows: await run() };
  } catch (error) {
    const { sqlState, code, message } = error as {
      sqlState?: string;
      code?: string;
      message: string;
    };
    return { code: sqlState ?? code, message };
  }
}

async function compare(sql: string, params: Array<string | null> = []) {
  const expected = await outcome(
    async () => (await pg.query<unknown[]>(sql, params, { rowMode: "array" })).rows,
  );
  const actual = await outcome(async () => (await db.execute(sql, params)).tuples());
  expect.soft(actual, `${sql} ${JSON.stringify(params)}`).toEqual(expected);
}

// numerictypmodin checks both int4 modifiers before it checks precision/scale, before the cast
// reads its value. Cross the modifier boundaries with every route that used to skip this check.
it.each(["0", "1", "1000", "1001", "-1", "2,-1001", "2,-1000", "2,1000", "2,1001"])(
  "checks NUMERIC(%s) before reading its operand",
  async (mod) => {
    await compare(`SELECT NULL::numeric(${mod})`);
    await compare(`SELECT CAST('oops' AS decimal(${mod}))`);
    await compare(`SELECT $1::numeric(${mod})`, [null]);
    await compare(`SELECT $1::numeric(${mod})`, ["oops"]);
  },
);

it.each([
  "2147483647",
  "2147483648",
  "-2147483648",
  "-2147483649",
  "0,2147483648",
  "3,-2147483649",
  "0002147483648",
  "0x80000000",
  "0x20000000000000",
])("applies int4 input rules to NUMERIC(%s)", async (mod) => {
  await compare(`SELECT NULL::numeric(${mod})`);
  await compare(`  SELECT CAST('oops' AS decimal(${mod}))`);
  await compare(`SELECT 1::numeric(${mod})`);
  await compare(`SELECT $1::numeric(${mod})`, ["oops"]);
});

it("accepts int4 spellings and does not confuse scale greater than precision with overflow", async () => {
  await compare("SELECT '1.5'::numeric(1_000), '149'::decimal(0x3,-0b10), '0.009'::numeric(1,3)");
  await compare("SELECT '150'::numeric(0x_3,(-2)), '-150'::numeric('2','-2')");
  for (const mod of [
    "1,2,3",
    "2147483648,1+1",
    "5,+2",
    "5,2.0",
    "5,abc",
    "1e100001",
    "unknown_fn()",
    "CURRENT_DATE",
    "1e1_0",
    "DEFAULT",
  ])
    await compare(`SELECT NULL::numeric(${mod})`);
  await compare("SELECT TRUE::numeric(1001)");
});

it("resolves the outer cast and skips type resolution for no-op DDL", async () => {
  await compare("SELECT CAST(CAST(NULL AS numeric(2147483648)) AS numeric(0))");
  await compare("CREATE TABLE noop_numeric (id int PRIMARY KEY)");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(0))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(1e100001))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(unknown_fn(1)))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(DATE 'not a date'))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(LAG(1) OVER ()))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(count(t.*)))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(FROM))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(*))");
  for (const keyword of ["ARRAY", "CAST", "JOIN", "LEFT"]) {
    await compare(`CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(${keyword}))`);
    await compare(`SELECT NULL::numeric(${keyword})`);
  }
  await compare(
    "CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(CAST(2 AS int), LEFT('hi',1)))",
  );
  for (const expression of [
    "ARRAY(1)",
    "ARRAY(SELECT 1)",
    "ARRAY(SELECT * FROM noop_numeric)",
    "ARRAY.x",
    "CAST.x",
    "JOIN.x",
    "TRUE.x",
    "COALESCE()",
    "GREATEST()",
    "LEAST()",
    "NULLIF(1)",
    "NULLIF(1,2,3)",
    "OVERLAY()",
    "OVERLAY('abc' PLACING 'q' FROM 2)",
    "UNIQUE",
    "UNIQUE(1)",
    "UNIQUE(SELECT 1)",
  ])
    await compare(`CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(${expression}))`);
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(3 4))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(3 +))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(DEFAULT(3)))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(CURRENT_DATE()))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(CURRENT_TIME(1)))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(CURRENT_TIME(1+2)))");
  await compare("CREATE TABLE IF NOT EXISTS noop_numeric (id numeric(unknown_fn(1 2)))");
  await compare("ALTER TABLE noop_numeric ADD COLUMN IF NOT EXISTS id numeric(2147483648)");
  await compare("ALTER TABLE noop_numeric ADD COLUMN IF NOT EXISTS id numeric(3 +)");
  await compare("SELECT 'oops'::numeric(3 +)");
  await compare("SELECT NULL::numeric(FROM)");
  await compare("WITH u AS (SELECT NULL::numeric(1001)) SELECT 1");
});

it("resolves CTE modifiers in declaration order, even when a CTE is unused", async () => {
  await compare(
    "WITH a AS (SELECT NULL::numeric(2147483648) n), b AS (SELECT NULL::numeric(0)) SELECT n FROM a",
  );
  await compare(
    "WITH a AS (SELECT NULL::numeric(2147483648) n), b AS (SELECT NULL::numeric(0) n) SELECT n FROM b",
  );
  await compare(
    "WITH a AS (SELECT NULL::numeric(2147483648) n), b AS (WITH u AS (SELECT NULL::numeric(0)) SELECT 1) SELECT n FROM a",
  );
  await compare("SELECT * FROM (WITH u AS (SELECT NULL::numeric(0)) SELECT 1 AS n) a");
  await compare("CREATE TABLE cte_wildcard (id int PRIMARY KEY)");
  await compare("WITH u AS (SELECT NULL::numeric(0)) SELECT * FROM cte_wildcard");
});

it("binds CTE relations, joins, and earlier expressions before later NUMERIC targets", async () => {
  await compare("WITH u AS (SELECT NULL::numeric(1001) AS n FROM absent) SELECT * FROM u");
  await compare("WITH u AS (SELECT 'oops'::int AS i, NULL::numeric(1001) AS n) SELECT * FROM u");
  await compare(
    "WITH a AS (SELECT 'oops'::int AS i), b AS (SELECT NULL::numeric(0)) SELECT i FROM a",
  );
  await compare("CREATE TABLE numeric_join (id int PRIMARY KEY)");
  await compare(
    "WITH u AS (SELECT NULL::numeric(0) AS n FROM numeric_join a JOIN numeric_join b ON NULL::numeric(2147483648) = 1) SELECT * FROM u",
  );
});

it("rejects invalid casts in unused CTEs of writes before changing any rows or tables", async () => {
  await compare("CREATE TABLE cte_writes (id int PRIMARY KEY)");
  const unused = "WITH u AS (SELECT NULL::numeric(2147483648)) SELECT 7 AS n";
  await compare(`INSERT INTO cte_writes ${unused} RETURNING id`);
  await compare("INSERT INTO cte_writes VALUES (1)");
  await compare(`UPDATE cte_writes SET id = s.n FROM (${unused}) s WHERE id = 1 RETURNING id`);
  await compare(`DELETE FROM cte_writes USING (${unused}) s WHERE id = 1 RETURNING id`);
  await compare(`CREATE TABLE cte_created AS ${unused} WITH NO DATA`);
  await compare(`CREATE TABLE IF NOT EXISTS cte_writes AS ${unused} WITH NO DATA`);
  await compare("CREATE TABLE IF NOT EXISTS cte_writes AS SELECT NULL::numeric(0) AS n");
  await compare("CREATE TABLE cte_writes AS SELECT NULL::numeric(0) AS n");
  await compare("CREATE TABLE IF NOT EXISTS cte_writes AS SELECT 7 AS n");
  await compare("SELECT id FROM cte_writes ORDER BY id");
  await compare("SELECT * FROM cte_created");
});

it("binds unused derived columns before pruning, even in an INSERT source", async () => {
  const source = "SELECT x FROM (SELECT 1 AS x, NULL::numeric(2147483648) AS y) s";
  await compare(source);
  await compare("CREATE TABLE derived_writes (id int PRIMARY KEY)");
  await compare(`INSERT INTO derived_writes ${source}`);
  await compare("SELECT id FROM derived_writes ORDER BY id");
  await compare("SELECT x FROM (SELECT 1 AS x, 'oops'::int AS y, NULL::numeric(0) AS z) s");
  await compare("SELECT x FROM (SELECT 1 AS x, NULL::numeric(0) AS y FROM absent) s");
  await compare("SELECT q.* FROM (SELECT x FROM (SELECT 1 AS x, $1::numeric(0) AS y) s) q", [
    "oops",
  ]);
  await compare(
    "WITH a AS (SELECT x FROM (SELECT 1 AS x, 'oops'::int AS y) s), b AS (SELECT NULL::numeric(0)) SELECT * FROM a",
  );
  await compare(
    "SELECT a.id FROM derived_writes a WHERE EXISTS (SELECT NULL::numeric(0) FROM derived_writes b WHERE b.id = a.id)",
  );
});

it("reports competing errors in SQL analysis order, before query rewrites", async () => {
  await compare("SELECT NULL::numeric(2147483648) WHERE NULL::numeric(0)=0");
  await compare("SELECT NULL::numeric(0) WHERE NULL::numeric(2147483648)=0");
  await compare("CREATE TABLE analysis_source (id int PRIMARY KEY)");
  for (const limit of ["", " LIMIT 1"])
    await compare(
      `SELECT a.id FROM (SELECT id FROM analysis_source${limit}) a CROSS JOIN (SELECT NULL::numeric(0)) b WHERE a.id=NULL::numeric(2147483648)`,
    );
  await compare("WITH u AS (SELECT NULL::numeric(0)) SELECT * FROM absent");
  await compare("SELECT z.* FROM (SELECT NULL::numeric(2147483648) AS n) s");
});

it("analyzes group keys after the target list, WHERE, and HAVING", async () => {
  await compare("SELECT count(*) WHERE 'bad'::int=1 GROUP BY NULL::numeric(0)");
  await compare("SELECT count(*) WHERE 'bad'::int=1 GROUP BY NULL::numeric(2)");
  await compare("SELECT count(*) WHERE NULL::numeric(2147483648)=1 GROUP BY NULL::numeric(0)");
  await compare("SELECT count(*) WHERE NULL::numeric(0)=1 GROUP BY NULL::numeric(2147483648)");
  await compare("SELECT sum(NULL::numeric(2147483648)) GROUP BY NULL::numeric(0)");
  await compare("SELECT count(*) GROUP BY NULL::numeric(0) HAVING NULL::numeric(2147483648)=1");
});

it("keeps unused nested CTE dependencies when cloning a referenced CTE", async () => {
  await compare("CREATE TABLE numeric_view_source (id int PRIMARY KEY, x int)");
  await compare(
    "CREATE VIEW numeric_view AS WITH used AS (WITH unused AS (SELECT x FROM numeric_view_source) SELECT 1 AS n) SELECT n FROM used",
  );
  for (const sql of [
    "ALTER TABLE numeric_view_source DROP COLUMN x",
    "DROP TABLE numeric_view_source",
  ]) {
    const actual = await outcome(async () => (await db.execute(sql)).tuples());
    const expected = await outcome(async () => (await pg.query(sql)).rows.map(() => []));
    expect.soft(actual).toMatchObject({ code: "2BP01" });
    expect.soft(expected).toMatchObject({ code: "2BP01" });
  }
});

it("rounds casts and column values with negative scale", async () => {
  await compare("SELECT '149'::numeric(3,-2), '150'::decimal(3, - 2), '-150'::numeric(3,-2)");
  await compare("SELECT $1::numeric(3,-2)", ["250"]);
  await compare("CREATE TABLE coarse (id int PRIMARY KEY, n numeric(3,-2))");
  await compare("ALTER TABLE coarse ADD COLUMN m decimal(2,-1)");
  await compare("INSERT INTO coarse VALUES (1, $1, $2) RETURNING n, m", ["-150", "995"]);
  await compare("INSERT INTO coarse VALUES (2, $1, $2) RETURNING n, m", ["-150", "994"]);
  await compare("SELECT n, m FROM coarse ORDER BY id");
  await compare("ALTER TABLE coarse ADD COLUMN d numeric(3,-2) DEFAULT 150");
  await compare("ALTER TABLE coarse ADD COLUMN e numeric(3,-2) DEFAULT -150::numeric NOT NULL");
  await compare("ALTER TABLE coarse ADD COLUMN f numeric(3,-2) DEFAULT 149.99999999999999999999");
  await compare("ALTER TABLE coarse ADD COLUMN g numeric(5,2) DEFAULT 'NaN'");
  await compare("ALTER TABLE coarse ADD COLUMN h numeric(18,-1) DEFAULT 1234565::real");
  await compare("ALTER TABLE coarse ADD COLUMN i numeric(7,6) DEFAULT 1.015625::real");
  await compare("ALTER TABLE coarse ADD COLUMN bad numeric(2,-1) DEFAULT 995");
  await compare("INSERT INTO coarse (id) VALUES (3) RETURNING d, e, f, g, h, i");
  await compare("SELECT d, e, f, h, i FROM coarse ORDER BY id");
  await compare("SELECT id, g FROM coarse ORDER BY id");
  await compare("ALTER TABLE coarse ADD COLUMN bad numeric(2,-1001)");
  await compare("CREATE TABLE bad (n numeric(2147483648))");
});

it("uses scale zero for a precision-only schema descriptor", async () => {
  const { path, governor } = owner.core.harness;
  await migrateCatalog(
    path,
    owner.core.lowerer,
    governor,
    schema([
      table(
        "whole",
        { id: column.integer(), n: column.numeric({ precision: 2 }) },
        { primaryKey: ["id"] },
      ),
    ]),
  );
  await pg.exec("CREATE TABLE whole (id int PRIMARY KEY, n numeric(2))");
  await compare("INSERT INTO whole VALUES (1, $1) RETURNING n", ["12.3"]);
  await compare("INSERT INTO whole VALUES (2, $1) RETURNING n", ["-1.5"]);
  await compare("INSERT INTO whole VALUES (3, $1) RETURNING n", ["99.5"]);
  const migrate = (backfill = "1.5") =>
    outcome(async () => {
      const { path, governor } = owner.core.harness;
      const definition = schema([
        table(
          "whole",
          {
            id: column.integer(),
            n: column.numeric({ precision: 2 }),
            backfilled: column.numeric({ precision: 2 }).backfill(backfill),
          },
          { primaryKey: ["id"] },
        ),
      ]);
      const { steps } = await migrateCatalog(path, owner.core.lowerer, governor, definition);
      return [[steps.length]];
    });
  const migrated = await migrate();
  expect.soft(migrated).toEqual({ rows: [[1]] });
  expect.soft(await migrate()).toEqual({ rows: [[0]] });
  await pg.exec("ALTER TABLE whole ADD COLUMN backfilled numeric(2) DEFAULT '1.5'");
  await compare("SELECT backfilled FROM whole ORDER BY id");

  await owner.close();
  owner = await publicOwner({ core: owner.core });
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  await compare("SELECT n, backfilled FROM whole ORDER BY id");
  expect.soft(await migrate()).toEqual({ rows: [[0]] });
  expect
    .soft(await migrate("2.5"))
    .toMatchObject({ message: "Backfills cannot change: whole.backfilled" });
});

// float4_numeric and float8_numeric use printf's nearest-even rounding at FLT_DIG and DBL_DIG.
it("rounds binary float ties to even, without changing the results on either side", async () => {
  for (const [type, values] of [
    [
      "real",
      ["1234564.875", "1234565", "1234565.125", "1234575", "-1234565", "1.015625", "0.1234565"],
    ],
    [
      "float8",
      [
        "1234567890123444.75",
        "1234567890123445",
        "1234567890123445.25",
        "1234567890123455",
        "-1234567890123445",
        "0.5000152587890625",
        "1.234567890123505", // The shortest spelling looks like a tie; the float is above it.
      ],
    ],
  ] as const) {
    for (const value of values) {
      await compare(`SELECT (${value})::${type}::numeric`);
      await compare(`SELECT $1::${type}::numeric`, [value]);
    }
  }
});
