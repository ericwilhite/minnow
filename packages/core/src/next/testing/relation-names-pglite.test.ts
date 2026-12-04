/**
 * Law (PostgreSQL 18, sql-syntax-lexical "Identifiers and Key Words"): a quoted identifier may
 * hold any character but the zero byte, so a relation or column may be named like anything the
 * parser makes for itself. next/ tells what it made by structure, never by a name: the one-row
 * source of a block with no FROM (`TableSource.noFrom`), a VALUES list (`TableSource.union.values`,
 * which PostgreSQL's messages name VALUES), and `generate_series`, recursive references, derived
 * tables, MERGE sources and bound views by their `union`, `recursive` or `derived` parts.
 * DUAL_SENTINEL_TABLE_NAME: a table named "(dual)" was read as that one-row source, so
 * `SELECT count(*) FROM "(dual)"` was 1 and its columns did not exist.
 *
 * Each history creates one table under a drawn name, with a drawn column name, fills it, and runs
 * two statements beside it (reads, grouped reads qualified by the table's name, writes, a view
 * over it, statements with no FROM, VALUES lists and set operations whose types differ), each
 * compared with PGlite: the rows, or the SQLSTATE (and the message where it names VALUES or the
 * set operation).
 *
 * Left out, refused by next/ whatever the names (filed): a scalar subquery planned as an init plan
 * (0A000), `CREATE TABLE … AS` of a block with no FROM, HAVING without GROUP BY, `GROUP BY ()`, and
 * a grouped column qualified by a relation name holding a dot (QUOTED_DOT_GROUPED_REFERENCE: 42803).
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { mint, type MintKind } from "../../engine/minted-names.js";
import { compileWithDeclaredTypes } from "../../engine/query.js";
import { column, schema, table, type AnyTable, type TableOptions } from "../../engine/schema.js";
import {
  createReach,
  NEXT_RELATION_NAMES_REACH,
  NEXT_NAME_ROLE_REACH,
  NEXT_NUL_LITERAL_REACH,
  NEXT_SCHEMA_NAME_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

/** Names the parser or the lowering gives what it makes, then other odd quoted names. */
const PARSER_NAMES = [
  "(dual)",
  "(values)",
  "(union 1)",
  "(recursive r)",
  "(generate_series)",
  "(subquery)",
  "(merge source)",
  "(bound view)",
  "(ordered)",
  "__view_source",
] as const;
const NAMES = [...PARSER_NAMES, "Dual", "a b", "a,b", 'q"t', "r.s"] as const;
const COLUMNS = ["x", "column1", "(order 1)", "(locator)", "(dual)", "a,b", "Mixed Case"] as const;

const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;

type Shape = (q: string, c: string) => string[];
/** What a history runs beside its table `q` (column `c`); `t (x integer)` is there too. */
const SHAPES: Record<string, Shape> = {
  read: (q, c) => [`SELECT ${c} FROM ${q} ORDER BY 1`],
  star: (q) => [`SELECT * FROM ${q} ORDER BY 1`],
  count: (q) => [`SELECT count(*) AS n FROM ${q}`],
  "grouped by the table's name": (q, c) => [`SELECT ${q}.${c} FROM ${q} GROUP BY ${c} ORDER BY 1`],
  "grouping the table's name": (q, c) => [`SELECT ${c} FROM ${q} GROUP BY ${q}.${c} ORDER BY 1`],
  "grouped by alias": (q, c) => [
    `SELECT d.${c}, count(*) AS n FROM ${q} d GROUP BY ${c} ORDER BY 1`,
  ],
  "qualified by the table's name": (q, c) => [`SELECT ${q}.${c} FROM ${q} ORDER BY 1`],
  cte: (q, c) => [`WITH w AS (SELECT ${c} FROM ${q}) SELECT ${c} FROM w ORDER BY 1`],
  derived: (q, c) => [`SELECT s.${c} FROM (SELECT ${c} FROM ${q}) s ORDER BY 1`],
  union: (q, c) => [`SELECT ${c} FROM ${q} UNION ALL SELECT 1 ORDER BY 1`],
  exists: (q, c) => [`SELECT 1 AS one WHERE EXISTS (SELECT 1 FROM ${q} WHERE ${c} = 2)`],
  "self join": (q, c) => [`SELECT a.${c} FROM ${q} a JOIN ${q} b ON a.${c} = b.${c} ORDER BY 1`],
  "missing column": (q) => [`SELECT nope FROM ${q}`],
  "grouped by an unknown qualifier": (q, c) => [`SELECT ${c} FROM ${q} GROUP BY zz.${c}`],
  "unknown qualifier": (q, c) => [
    `SELECT zz.${c} FROM ${q}`,
    `SELECT ${c} FROM ${q} WHERE zz.${c} = 1`,
  ],
  "insert select": (q, c) => [`INSERT INTO t SELECT ${c} FROM ${q}`, "SELECT x FROM t ORDER BY 1"],
  update: (q, c) => [
    `UPDATE ${q} SET ${c} = ${c} + 10 WHERE ${c} = 1`,
    `SELECT ${c} FROM ${q} ORDER BY 1`,
  ],
  delete: (q, c) => [`DELETE FROM ${q} WHERE ${c} = 2`, `SELECT ${c} FROM ${q} ORDER BY 1`],
  "update from": (q, c) => [
    "INSERT INTO t VALUES (1), (2)",
    `UPDATE t SET x = x + 100 FROM ${q} d WHERE t.x = d.${c}`,
    "SELECT x FROM t ORDER BY 1",
  ],
  view: (q, c) => [
    `CREATE VIEW v AS SELECT ${c} FROM ${q}`,
    `SELECT ${c} FROM v ORDER BY 1`,
    `DROP TABLE ${q}`,
  ],
  "no FROM": () => ["SELECT 1 AS one", "SELECT count(*) AS n", "SELECT 1 AS one GROUP BY 1"],
  "no FROM, a column": (_q, c) => [`SELECT ${c}`],
  "no FROM, locked": () => ["SELECT 1 AS one FOR UPDATE"],
  "no FROM, inserted": () => ["INSERT INTO t SELECT 7", "SELECT x FROM t"],
  "VALUES list": () => ["VALUES (1), (2)", "SELECT a FROM (VALUES (2), (1)) v (a) ORDER BY 1"],
  "VALUES types": () => ["VALUES (1), (true)", "SELECT * FROM (VALUES (1), (true)) v"],
  "VALUES with a tail": () => [
    "VALUES (1), (true) ORDER BY 1",
    "VALUES (1), (true) LIMIT 1",
    "VALUES (1), (true) OFFSET 1",
    "VALUES (1) UNION ALL VALUES (true) ORDER BY 1",
  ],
  // A UNION of VALUES lists is a UNION to PostgreSQL's messages, not a VALUES list.
  "VALUES lists in a set operation": () => [
    "VALUES (1) UNION ALL VALUES (true)",
    "VALUES (1), (2) UNION ALL VALUES (true)",
  ],
  "set operation types": () => ["SELECT 1 AS a UNION ALL SELECT true"],
  recursive: () => [
    "WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r ORDER BY 1",
  ],
  generate_series: () => ["SELECT n FROM generate_series(1, 3) AS g (n) ORDER BY 1"],
};
const NO_FROM = new Set([
  "no FROM",
  "no FROM, a column",
  "no FROM, locked",
  "no FROM, inserted",
  "VALUES list",
  "recursive",
  "generate_series",
]);
const READS = new Set([
  "read",
  "star",
  "count",
  "qualified by the table's name",
  "cte",
  "derived",
  "union",
  "exists",
  "self join",
  "insert select",
]);
const QUALIFIED_GROUPED = new Set(["grouped by the table's name", "grouping the table's name"]);
const GROUPED = new Set([
  "grouped by the table's name",
  "grouping the table's name",
  "grouped by alias",
]);

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;
beforeAll(async () => {
  pg = new PGlite();
  owner = await publicOwner();
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
});
afterAll(async () => {
  await owner.close();
  await pg.close();
});

/** The rows, or the SQLSTATE; a type mismatch's message too, which names VALUES or UNION. */
const failure = (code: string, message: string) => (code === "42804" ? `${code} ${message}` : code);
const rows = (values: ReadonlyArray<readonly unknown[]>) =>
  `ok ${JSON.stringify(values, (_key, value: unknown) => (typeof value === "bigint" ? Number(value) : value))}`;

async function postgres(sql: string): Promise<string> {
  try {
    return rows((await pg.query<unknown[]>(sql, [], { rowMode: "array" })).rows);
  } catch (error) {
    const { code, message } = error as { code?: string; message?: string };
    return failure(String(code), String(message));
  }
}
async function next(sql: string): Promise<string> {
  try {
    return rows((await db.execute(sql)).tuples());
  } catch (error) {
    const { sqlState, message } = error as { sqlState?: string; message?: string };
    return failure(String(sqlState), String(message));
  }
}

const history = fc
  .record({
    // "(dual)" a third of the time: the one name next/ once told a source by.
    name: fc.oneof(
      { weight: 1, arbitrary: fc.constant("(dual)") },
      { weight: 2, arbitrary: fc.constantFrom(...NAMES) },
    ),
    // x two fifths of the time: a plain name, also written bare.
    column: fc.oneof(
      { weight: 2, arbitrary: fc.constant("x") },
      { weight: 3, arbitrary: fc.constantFrom(...COLUMNS) },
    ),
    // A plain column name written bare or quoted: next/ binds the two by different passes.
    bare: fc.boolean(),
    values: fc.array(fc.constantFrom(1, 2, 3), { maxLength: 3 }),
    shapes: fc.array(fc.constantFrom(...Object.keys(SHAPES)), { minLength: 1, maxLength: 2 }),
  })
  // QUOTED_DOT_GROUPED_REFERENCE (filed, pre-existing): a grouped column qualified by a relation
  // name holding a dot is 42803 in next/, whatever else the name is.
  .filter(
    ({ name, shapes }) =>
      !(name.includes(".") && shapes.some((shape) => QUALIFIED_GROUPED.has(shape))),
  );

for (const seed of seedsFor("next-relation-names", [0xd0a1, 0xd0a2]))
  it(`reads a relation named like what the parser makes as PostgreSQL (seed ${String(seed)})`, async () => {
    const reach = createReach("next relation names", NEXT_RELATION_NAMES_REACH, { minimum: 3 });
    await fc.assert(
      fc.asyncProperty(history, async ({ name, column, bare, values, shapes }) => {
        reach.beginHistory();
        const q = quote(name);
        const plain = /^[a-z_][a-z0-9_]*$/u.test(column);
        const c = bare && plain ? column : quote(column);
        const statements = [
          `CREATE TABLE ${q} (${c} integer)`,
          "CREATE TABLE t (x integer)",
          ...values.map((value) => `INSERT INTO ${q} VALUES (${String(value)})`),
          ...shapes.flatMap((shape) => SHAPES[shape]?.(q, c) ?? []),
        ];
        const cleanup = [
          "DROP VIEW IF EXISTS v",
          `DROP TABLE IF EXISTS ${q}`,
          "DROP TABLE IF EXISTS t",
        ];
        try {
          for (const sql of statements) {
            const expected = await postgres(sql);
            const actual = await next(sql);
            expect({ name, column, sql, answer: actual }).toEqual({
              name,
              column,
              sql,
              answer: expected,
            });
          }
        } finally {
          for (const sql of cleanup) {
            await postgres(sql);
            await next(sql);
          }
        }
        const parserName = (PARSER_NAMES as readonly string[]).includes(name);
        for (const shape of shapes) {
          if (name === "(dual)" && READS.has(shape))
            reach.reach("a relation named like the no-FROM source, read");
          if (name === "(dual)" && (shape === "update" || shape === "delete"))
            reach.reach("a relation named like the no-FROM source, written");
          if (name === "(dual)" && NO_FROM.has(shape))
            reach.reach("a statement with no FROM beside a relation named like its source");
          if (parserName && GROUPED.has(shape))
            reach.reach("a grouped read of a relation named like a parser source");
          if (parserName && shape === "view")
            reach.reach("a view over a relation named like a parser source");
          if (shape === "VALUES types") reach.reach("a VALUES list whose types differ");
          if (shape === "VALUES with a tail") reach.reach("a VALUES list with a query tail");
          if (shape === "VALUES lists in a set operation")
            reach.reach("VALUES lists in a set operation whose types differ");
          if (
            name === "(dual)" &&
            (shape === "missing column" || shape.includes("unknown qualifier"))
          )
            reach.reach("a name that resolves to nothing, beside a relation named (dual)");
          if (shape === "set operation types")
            reach.reach("a set operation of blocks with no FROM whose types differ");
          if (column !== "x" && (READS.has(shape) || GROUPED.has(shape)))
            reach.reach("an odd column name, read");
          if (name === "(dual)" && bare && plain && GROUPED.has(shape))
            reach.reach(
              "a grouped read of a relation named (dual), its column unqualified and plainly spelled",
            );
        }
      }),
      { seed, numRuns: 500 },
    );
    reach.assertReached();
  }, 600_000);

// The names the engine makes (#109 r2): each history draws one spelling and puts it in one role ×
// clause where the engine builds a name of its own, beside a table `t (z, y)`. The spellings are
// the engine's old ones (the 0.x spellings, which next/ made too), near misses of them, ordinary
// names (controls), and spellings that would hold NUL, raw or through U&"\0000": PostgreSQL has no
// identifier holding NUL (08P01 for a raw one, 42601 for the escape), and next/ refuses either with
// 0A000 (it reads no U& identifier at all), so no SQL text spells what `mint` makes.
const ENGINE_SPELLINGS = [
  "(dual)",
  "(window 1)",
  "(window 0)",
  "(window column 0)",
  "(window visible 1)",
  "(order 1)",
  "(order visible 1)",
  "(recursive r)",
  "(recursive 1) r",
  "(derived 1) d",
  "(union 1)",
  "union",
  "window",
  "(ordered)",
  "(distinct)",
  "(distinct on)",
  "(series stop)",
  "(series step)",
  "(generate_series)",
  "(recursive generate_series 1)",
  "(recursive 1) generate_series",
  "(full row)",
  "(full column 0)",
  "(locator)",
  "(subquery)",
  "(group 1)",
  "(sort 1)",
  "(merge source)",
  "(bound view)",
  "__view_source",
  "__catalog_cte",
  "(subquery catalog)",
  "corr_1",
  "corr_2",
  "c_2",
  "c_3",
] as const;
const NEAR_MISSES = ["(Dual)", "( dual)", "(window  1)", "(order 01)", "(window column 0) "];
const NUL_SPELLINGS = [
  "\u0000window column 0\u0000",
  "\u0000dual\u0000",
  "\u0000correlation_value",
  "\u0000correlation value\u0000",
  "a\u0000b",
];
const UESCAPE_SPELLINGS = [
  'U&"\\0000"',
  'U&"\\+000000"',
  'U&"\\0000window column 0\\0000"',
  'U&"\\0000dual\\0000"',
];

type Spelling =
  | { readonly kind: "engine" | "near miss" | "ordinary"; readonly name: string }
  | { readonly kind: "nul"; readonly name: string }
  | { readonly kind: "uescape"; readonly sql: string };
/**
 * A role's history meets the names the engine makes there; most draws take one of those (`targets`),
 * so each role meets its own collisions, not only other roles' spellings.
 */
const spellingFor = (targets: readonly string[]): fc.Arbitrary<Spelling> =>
  fc.oneof(
    {
      weight: 10,
      arbitrary: fc.constantFrom(...targets).map((name) => ({ kind: "engine" as const, name })),
    },
    {
      weight: 4,
      arbitrary: fc
        .constantFrom(...ENGINE_SPELLINGS)
        .map((name) => ({ kind: "engine" as const, name })),
    },
    {
      weight: 3,
      arbitrary: fc
        .constantFrom(...NEAR_MISSES)
        .map((name) => ({ kind: "near miss" as const, name })),
    },
    { weight: 3, arbitrary: fc.constant({ kind: "ordinary" as const, name: "ordinary" }) },
    {
      weight: 2,
      arbitrary: fc.constantFrom(...NUL_SPELLINGS).map((name) => ({ kind: "nul" as const, name })),
    },
    {
      weight: 2,
      arbitrary: fc
        .constantFrom(...UESCAPE_SPELLINGS)
        .map((sql) => ({ kind: "uescape" as const, sql })),
    },
  );

/** Role × clause: what a history runs with the drawn identifier `n` (as SQL) and a value `x`. */
const ROLES: Record<(typeof NEXT_NAME_ROLE_REACH)[number], (n: string, x: number) => string[]> = {
  "table, FROM and no FROM beside it": (n) => [
    `CREATE TABLE ${n} (k integer)`,
    `INSERT INTO ${n} VALUES (5), (6)`,
    `SELECT count(*) AS c FROM ${n}`,
    "SELECT 7 AS n",
    "SELECT count(*) AS c",
    "VALUES (1), (2)",
  ],
  "table, correlated scalar": (n) => [
    `CREATE TABLE ${n} (k integer)`,
    `SELECT (SELECT o.z FROM ${n} LIMIT 1) FROM t o ORDER BY 1`,
    `INSERT INTO ${n} VALUES (5), (6)`,
    `SELECT (SELECT o.z FROM ${n}) FROM t o`,
    `SELECT (SELECT o.z FROM ${n} LIMIT 1) FROM t o ORDER BY 1`,
  ],
  "table, FOR UPDATE under READ ONLY": (n) => [
    `CREATE TABLE ${n} (k integer)`,
    `INSERT INTO ${n} VALUES (5)`,
    "BEGIN READ ONLY",
    `SELECT k FROM ${n} FOR UPDATE`,
    "ROLLBACK",
  ],
  "table, recursive step, DROP with a dependent view": (n) => [
    `CREATE TABLE ${n} (v integer)`,
    `INSERT INTO ${n} VALUES (6)`,
    `CREATE VIEW rv AS WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT r.n + p.v FROM r JOIN ${n} p ON r.n = 1) SELECT n FROM r`,
    `DROP TABLE ${n}`,
    `SELECT v FROM ${n}`,
    "DROP VIEW rv",
  ],
  "view, a recursive CTE beside it": (n) => [
    `CREATE VIEW ${n} AS SELECT 9 AS n`,
    "WITH RECURSIVE r (n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 3) SELECT n FROM r ORDER BY 1",
    "SELECT n FROM generate_series(1, 3) AS g (n) ORDER BY 1",
  ],
  "CTE, recursive step": (n) => [
    `WITH RECURSIVE ${n} (v) AS (SELECT 1 UNION ALL SELECT v + 1 FROM ${n} WHERE v < 3) SELECT v FROM ${n} ORDER BY 1`,
    `WITH ${n} AS (SELECT z FROM t) SELECT count(*) AS c FROM ${n}`,
  ],
  "view, no FROM beside it, DROP with a dependent view": (n) => [
    `CREATE VIEW ${n} AS SELECT z FROM t`,
    "SELECT 7 AS n",
    "SELECT count(*) AS c",
    "VALUES (1), (2)",
    "SELECT z",
    `CREATE VIEW dv AS SELECT z FROM ${n}`,
    `DROP VIEW ${n}`,
    "DROP VIEW dv",
    "CREATE VIEW cv AS SELECT 1 AS one",
    `DROP VIEW ${n}`,
    "DROP VIEW cv",
  ],
  "view, window and ORDER BY beside it": (n, x) => [
    `CREATE VIEW ${n} AS SELECT ${String(x)} AS w`,
    "SELECT row_number() OVER (ORDER BY z) AS w FROM t ORDER BY 1",
    "SELECT z FROM t ORDER BY y",
    "SELECT DISTINCT z FROM t ORDER BY z",
  ],
  "derived alias, FROM and GROUP BY": (n) => [
    `SELECT ${n}.z FROM (SELECT z FROM t) AS ${n} ORDER BY 1`,
    `SELECT ${n}.y, count(*) AS c FROM (SELECT y FROM t) AS ${n} GROUP BY ${n}.y ORDER BY 1`,
  ],
  "table alias, window": (n) => [
    `SELECT ${n}.z, row_number() OVER (ORDER BY ${n}.y) AS rn FROM t AS ${n} ORDER BY 1`,
  ],
  "column, GROUP BY and window": (n) => [
    `CREATE TABLE g (${n} integer, y integer)`,
    "INSERT INTO g VALUES (1, 5), (1, 6), (2, 7)",
    `SELECT ${n}, count(*) AS c FROM g GROUP BY ${n} ORDER BY 1`,
    `SELECT ${n}, sum(y) OVER (ORDER BY ${n}, y) AS s FROM g ORDER BY 2`,
    "DROP TABLE g",
  ],
  "output alias, ORDER BY": (n) => [
    `SELECT z AS ${n} FROM t ORDER BY y`,
    `SELECT z AS ${n}, y FROM t ORDER BY y + 0`,
  ],
  "output alias, window": (n) => [
    `SELECT z AS ${n}, 10 + row_number() OVER (ORDER BY z) AS rn FROM t ORDER BY 1`,
    `SELECT y AS ${n}, row_number() OVER (ORDER BY z) AS rn FROM t ORDER BY 1`,
  ],
  "window name, window": (n) => [
    `SELECT z, row_number() OVER ${n} AS rn FROM t WINDOW ${n} AS (ORDER BY y) ORDER BY 1`,
  ],
  // The optimizer joins a correlated subquery back as a derived source of its own; neither its
  // alias nor its columns may answer a name the query writes.
  "qualifier and column, correlated subquery": (n) => [
    `CREATE TABLE c (k integer, ${n} integer)`,
    "INSERT INTO c VALUES (1, 10), (2, 20)",
    `SELECT k, ${n} FROM c WHERE ${n} > (SELECT min(y) FROM t WHERE t.y = c.k) ORDER BY 1`,
    `SELECT count(${n}.*) AS n FROM c WHERE EXISTS (SELECT 1 FROM t WHERE t.y = c.k)`,
    `SELECT k FROM c WHERE c.k > (SELECT max(y) FROM t WHERE t.y = c.k) - 5 ORDER BY ${n}.k`,
    "DROP TABLE c",
  ],
  // Repeated output names (`z AS c, y AS c`) are numbered so a row keeps both; the numbered name
  // must not answer a name the query writes, nor reach the catalog (PostgreSQL: 42701 there).
  "column, a derived table with a repeated output name": (n) => [
    `SELECT ${n} FROM (SELECT z AS c, y AS c, y + 1 AS c, z + 100 AS ${n} FROM t) q ORDER BY 1`,
    `SELECT q.${n} FROM (SELECT DISTINCT ON (z) z AS c, y AS c, z + 100 AS ${n} FROM t ORDER BY z) q ORDER BY 1`,
    "SELECT to_json(q)::text AS j FROM (SELECT DISTINCT ON (z) z AS c, y AS c FROM t ORDER BY z) q ORDER BY 1",
    `DELETE FROM t USING (SELECT z AS k, z AS c, y AS c, z + 100 AS ${n} FROM t) q WHERE q.${n} = 2 AND t.z = q.k`,
    "SELECT z, y FROM t ORDER BY 1",
    "CREATE VIEW rv AS SELECT * FROM (SELECT z AS c, y AS c FROM t) q",
    `SELECT ${n} FROM rv`,
    "CREATE TABLE ct AS SELECT z AS c, y AS c FROM t WITH NO DATA",
    `SELECT ${n} FROM ct`,
    // `*` over USING labels each column with its source's own name, not the numbered key.
    `SELECT to_json(r)::text AS j FROM (SELECT * FROM (SELECT z, z AS c, y AS c, z + 100 AS ${n} FROM t) q JOIN t u USING (z)) r ORDER BY 1`,
  ],
  // A column two sources of a wildcard both contribute (`SELECT * FROM t x, t y`) is keyed by
  // the engine; outside that block no qualified reference may reach the key (PostgreSQL: 42P01).
  // Only an unquoted qualifier reached it, so a plain name that is not a reserved word is bare.
  "qualifier and column, a derived table over a join's wildcard": (n) => {
    const q = /^"(?!union"|window")[a-z_][a-z0-9_]*"$/u.test(n) ? n.slice(1, -1) : n;
    return [
      `SELECT count(*) AS c FROM (SELECT * FROM t AS ${n}, t y) s WHERE ${q}.z > 0`,
      `SELECT count(*) AS c FROM (SELECT DISTINCT * FROM t AS ${n}, t y) s JOIN t u ON ${q}.z = u.z`,
      `WITH s AS (SELECT ${n}.*, y.* FROM t AS ${n}, t y) SELECT count(*) AS c FROM s WHERE ${q}.z > 0`,
      `SELECT count(*) AS c FROM (SELECT ${n}.*, y.* FROM t AS ${n} JOIN t y USING (y)) s WHERE ${q}.z > 0`,
      `SELECT * FROM (SELECT * FROM t AS ${n}, t y) s ORDER BY 1, 3`,
      `CREATE VIEW kv AS SELECT count(*) AS c FROM (SELECT * FROM t AS ${n}, t y) s WHERE ${q}.z > 0`,
      "SELECT c FROM kv",
      // Read through USING or NATURAL, from either side, the key is not a label, a JSON key or a
      // view column either.
      `SELECT to_json(q)::text AS j FROM (SELECT * FROM (SELECT *, 7 AS k FROM t AS ${n}, t y) s JOIN (SELECT 7 AS k) u USING (k)) q ORDER BY 1`,
      `CREATE VIEW kw AS SELECT * FROM (SELECT 7 AS k) u NATURAL JOIN (SELECT *, 7 AS k FROM t AS ${n}, t y) s`,
    ];
  },
  "view, DROP with a dependent view": (n) => [
    `CREATE VIEW ${n} AS SELECT 1 AS v`,
    `CREATE VIEW dv AS SELECT v FROM ${n}`,
    `DROP VIEW ${n}`,
    `SELECT v FROM ${n}`,
    "DROP VIEW dv",
  ],
};
const TARGETS: Record<keyof typeof ROLES, readonly string[]> = {
  "table, FROM and no FROM beside it": ["(dual)", "(union 1)", "(union 2)"],
  "table, correlated scalar": ["(dual)", "(subquery)"],
  "table, FOR UPDATE under READ ONLY": ["(dual)"],
  "table, recursive step, DROP with a dependent view": [
    "(recursive r)",
    "(recursive 1) r",
    "(dual)",
  ],
  "view, a recursive CTE beside it": [
    "(recursive r)",
    "(recursive generate_series 1)",
    "(recursive 1) generate_series",
    "(generate_series)",
    "(series stop)",
    "(series step)",
    "(dual)",
  ],
  "CTE, recursive step": ["(recursive r)", "(dual)", "(union 1)"],
  "view, no FROM beside it, DROP with a dependent view": ["(dual)", "(union 1)", "(union 2)"],
  "view, window and ORDER BY beside it": [
    "(window 1)",
    "(window 2)",
    "(window 0)",
    "(ordered)",
    "(distinct)",
    "window",
  ],
  "derived alias, FROM and GROUP BY": ["(derived 1) d", "union", "window", "(dual)"],
  "table alias, window": ["window", "(window 1)", "(window column 0)", "(window 0)"],
  "column, GROUP BY and window": [
    "(window 1)",
    "(window column 0)",
    "(group 1)",
    "(order 1)",
    "(window 0)",
  ],
  "output alias, ORDER BY": ["(order 1)", "(order visible 1)", "(ordered)"],
  "output alias, window": ["(window column 0)", "(window 1)", "(window 2)", "(window visible 1)"],
  "window name, window": ["(window 1)", "(window column 0)", "window"],
  "view, DROP with a dependent view": ["(dual)"],
  "qualifier and column, correlated subquery": ["corr_1", "corr_2", "correlation_value"],
  "column, a derived table with a repeated output name": ["c_2", "c_3"],
  "qualifier and column, a derived table over a join's wildcard": ["x", "q", "(dual)"],
};
const ROLE_NAMES = Object.keys(ROLES) as Array<keyof typeof ROLES>;
const quoteName = (name: string) => `"${name.replaceAll('"', '""')}"`;
const CLEANUP = (n: string) => [
  "ROLLBACK",
  "DROP VIEW IF EXISTS dv",
  "DROP VIEW IF EXISTS rv",
  "DROP VIEW IF EXISTS cv",
  "DROP VIEW IF EXISTS kv",
  "DROP VIEW IF EXISTS kw",
  `DROP VIEW IF EXISTS ${n}`,
  `DROP TABLE IF EXISTS ${n}`,
  "DROP TABLE IF EXISTS g",
  "DROP TABLE IF EXISTS c",
  "DROP TABLE IF EXISTS ct",
  "DROP TABLE IF EXISTS t",
];

for (const seed of seedsFor("next-relation-names", [0xd0a1, 0xd0a2]))
  it(`keeps SQL names apart from the names the engine makes (seed ${String(seed)})`, async () => {
    // A fresh PGlite: after a thousand histories of DDL one PGlite answers 54001 (#69 r18).
    await pg.close();
    pg = new PGlite();
    const reach = createReach("engine-made names", NEXT_NAME_ROLE_REACH, { minimum: 3 });
    const refused = { nul: 0, uescape: 0 };
    await fc.assert(
      fc.asyncProperty(
        fc
          .constantFrom(...ROLE_NAMES)
          .chain((role) => fc.tuple(fc.constant(role), spellingFor(TARGETS[role]))),
        fc.integer({ min: 3, max: 80 }),
        async ([role, drawn], x) => {
          if (drawn.kind === "nul" || drawn.kind === "uescape") {
            // No such identifier exists in PostgreSQL; next/ refuses each statement that writes it.
            const n = drawn.kind === "nul" ? quoteName(drawn.name) : drawn.sql;
            await next("CREATE TABLE t (z integer, y integer)");
            try {
              for (const sql of ROLES[role](n, x).filter((s) => s.includes(n))) {
                expect(await next(sql), sql).toMatch(/^0A000/u);
                if (drawn.kind === "uescape") expect(await postgres(sql), sql).toMatch(/^42601/u);
              }
            } finally {
              for (const s of CLEANUP(n)) await next(s);
            }
            refused[drawn.kind]++;
            return;
          }
          const n = quoteName(drawn.name);
          const sql = [
            "CREATE TABLE t (z integer, y integer)",
            `INSERT INTO t VALUES (${String(x)}, 2), (${String(x + 1)}, 1)`,
            ...ROLES[role](n, x),
          ];
          reach.beginHistory();
          try {
            for (const s of sql) expect(await next(s), s).toBe(await postgres(s));
            if (drawn.kind === "engine") reach.reach(role);
          } finally {
            for (const s of CLEANUP(n)) {
              await postgres(s);
              await next(s);
            }
          }
        },
      ),
      { seed, numRuns: 400 },
    );
    reach.assertReached();
    expect(refused.nul, "histories with a NUL spelling").toBeGreaterThanOrEqual(3);
    expect(refused.uescape, "histories with a U& spelling").toBeGreaterThanOrEqual(3);
  }, 900_000);

// The schema DSL names tables and columns without SQL text, so the tokenizer's refusal of NUL does
// not reach it: next/ refuses such a name itself. Each history draws a kind the engine mints and
// gives its next/ spelling to a DSL table or column, or names a DSL table like the binding of a
// stored view's source (computed from the catalog's ids), and checks the refusal and the view.
// A SQL table spelled like that binding without its NULs is an ordinary table: neither the view
// nor a read of the table may confuse the two.
const SCHEMA_KINDS: ReadonlyArray<readonly [MintKind, ...Array<string | number>]> = [
  ["dual"],
  ["window", 1],
  ["window column", 0],
  ["order", 1],
  ["cte work table", "r"],
  ["union", 1],
  ["correlation value"],
  ["correlation alias", 1],
  ["sort", 1],
  ["bound view"],
];
for (const seed of seedsFor("next-relation-names", [0xd0a1, 0xd0a2]))
  it(`gives no schema-DSL name a spelling the engine mints (seed ${String(seed)})`, async () => {
    const reach = createReach("schema-DSL names", NEXT_SCHEMA_NAME_REACH, { minimum: 3 });
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...SCHEMA_KINDS),
        fc.constantFrom(...NEXT_SCHEMA_NAME_REACH),
        async ([kind, ...parts], role) => {
          reach.beginHistory();
          let stripped: string | undefined;
          const statements = [
            "CREATE TABLE src (v integer)",
            "INSERT INTO src VALUES (1), (2)",
            "CREATE VIEW sv AS SELECT v FROM src",
          ];
          try {
            for (const s of statements) expect(await next(s), s).toBe(await postgres(s));
            const catalog = owner.core.harness.path.catalog;
            const view = catalog.views.find((v) => v.name === "sv");
            const source = catalog.tableByName("src");
            const name = compileWithDeclaredTypes(() =>
              role !== "a stored view's source binding" &&
              role !== "a SQL table spelled like that binding without NUL"
                ? mint(kind, ...parts)
                : mint("view binding", view?.id ?? -1, "table", source?.id ?? -1),
            );
            if (role === "a SQL table spelled like that binding without NUL") {
              stripped = quoteName(name.replaceAll("\u0000", ""));
              const q = stripped;
              for (const s of [
                `CREATE TABLE ${q} (v integer)`,
                `INSERT INTO ${q} VALUES (70)`,
                "SELECT v FROM sv ORDER BY 1",
                `SELECT v FROM ${q} ORDER BY 1`,
                `DROP TABLE ${q}`,
              ])
                expect(await next(s), s).toBe(await postgres(s));
              reach.reach(role);
              return;
            }
            // Each schema but the last migrates; the last is refused for the name alone.
            const dsl = (
              extra: Record<string, AnyTable["columns"][string]> = {},
              options: Omit<TableOptions, "primaryKey"> = {},
            ) => {
              const columns: AnyTable["columns"] = { k: column.integer().unique(), ...extra };
              return table("dsl", columns, options);
            };
            const parent = table("p", { id: column.integer().unique() });
            const named = { [name]: column.integer().nullable() };
            const schemas =
              role === "column name"
                ? [schema([dsl(named)])]
                : role === "a constraint name"
                  ? [schema([dsl({}, { checks: [{ name, sql: "k > 0" }] })])]
                  : role === "a column a migration adds"
                    ? [schema([dsl()]), schema([dsl(named)])]
                    : role === "a foreign key a migration adds"
                      ? [
                          schema([dsl(), parent]),
                          schema([
                            dsl(
                              {},
                              {
                                foreignKeys: [
                                  {
                                    name,
                                    columns: ["k"],
                                    references: { table: "p", columns: ["id"] },
                                    enforced: false,
                                  },
                                ],
                              },
                            ),
                            parent,
                          ]),
                        ]
                      : [schema([table(name, { v: column.integer().nullable() })])];
            for (const earlier of schemas.slice(0, -1)) await owner.engine.migrate(earlier);
            const refusal = await owner.engine.migrate(schemas.at(-1) ?? schema([])).then(
              () => "ok",
              (error: unknown) =>
                `${String((error as { sqlState?: string }).sqlState)} ${(error as Error).message}`,
            );
            expect(refusal, JSON.stringify(name)).toBe(
              "0A000 Unsupported character in a name: U+0000",
            );
            const read = "SELECT v FROM sv ORDER BY 1";
            expect(await next(read), read).toBe(await postgres(read));
            reach.reach(role);
          } finally {
            for (const s of [
              "DROP VIEW IF EXISTS sv",
              "DROP TABLE IF EXISTS src",
              "DROP TABLE IF EXISTS dsl",
              "DROP TABLE IF EXISTS p",
              ...(stripped === undefined ? [] : [`DROP TABLE IF EXISTS ${stripped}`]),
            ]) {
              await postgres(s);
              await next(s);
            }
          }
        },
      ),
      { seed, numRuns: 120 },
    );
    reach.assertReached();
  }, 300_000);

// RULINGS #109 r2 NUL: next/ refuses a statement holding NUL anywhere with 0A000. Literal
// auto-parameterization reads the text before the tokenizer does, so once a statement of the same
// shape was cached, a string literal holding NUL went to the binder instead (22023). Each history
// draws a statement shape, a literal and where NUL goes in it, and whether a NUL-free statement of
// the same shape ran first (the plan cache outlives a history, so either may meet a cached plan).
const LITERAL_SHAPES: ReadonlyArray<(s: string) => string> = [
  (s) => `SELECT x FROM t WHERE g = '${s}'`,
  (s) => `SELECT x FROM t WHERE x > 0 AND g = '${s}' ORDER BY 1`,
  (s) => `WITH d AS (SELECT 1) SELECT x FROM t WHERE g = '${s}'`,
  (s) => `DELETE FROM t WHERE g = '${s}'`,
  (s) => `UPDATE t SET x = x WHERE g = '${s}'`,
  (s) => `INSERT INTO t (x, g) VALUES (9, '${s}')`,
];
for (const seed of seedsFor("next-relation-names", [0xd0a1, 0xd0a2]))
  it(`refuses NUL in a literal whatever the plan cache holds (seed ${String(seed)})`, async () => {
    const reach = createReach("NUL in a literal", NEXT_NUL_LITERAL_REACH, { minimum: 3 });
    for (const s of [
      "CREATE TABLE t (x integer, g text)",
      "INSERT INTO t VALUES (1, 'a'), (2, 'b')",
    ])
      expect(await next(s), s).toMatch(/^ok/u);
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom(...LITERAL_SHAPES),
          fc.string({ unit: fc.constantFrom("a", "b", "z"), maxLength: 3 }),
          fc.nat(3),
          fc.constantFrom(...NEXT_NUL_LITERAL_REACH),
          async (shape, text, at, cache) => {
            reach.beginHistory();
            if (cache === "after a statement of the same shape")
              expect(await next(shape(text)), shape(text)).toMatch(/^ok/u);
            const sql = shape(`${text.slice(0, at)}\u0000${text.slice(at)}`);
            expect(await next(sql), JSON.stringify(sql)).toBe("0A000");
            reach.reach(cache);
          },
        ),
        { seed, numRuns: 120 },
      );
    } finally {
      await next("DROP TABLE IF EXISTS t");
    }
    reach.assertReached();
  }, 300_000);
