/**
 * Errors of rows that a later operator drops, against PostgreSQL.
 *
 * Law: a statement raises the errors of the rows that PostgreSQL computes. It computes the
 * expressions of a subquery in FROM for the rows that the join above keeps, and runs a correlated
 * subquery for each outer row, so a row without a partner raises nothing. It computes a subquery
 * with GROUP BY whole, so there such a row does raise. PostgreSQL's rows and SQLSTATEs are the
 * authority for both.
 *
 * Every history has rows without a partner that hold values at the end of their types: there each
 * expression here divides by zero, overflows, or cannot be cast. In some histories one partner has
 * such rows too, and the statement has to raise. All these rows hold the same values, because
 * which of several errors a statement raises is open in PostgreSQL.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { createReach, DROPPED_ROW_ERRORS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

/** Expressions over a row of `f`, by what they raise there. */
const EXPRESSIONS = {
  "integer division": "10 / f.i",
  "integer remainder": "mod(10, f.i)",
  "numeric division": "1 / f.n",
  "float division": "1 / f.z",
  "integer overflow": "(f.i - 1) * 2147483647 - 2",
  "bigint overflow": "f.b * 2",
  "float overflow": "f.v * 10",
  "text to integer": "f.t::int",
  "text to date": "f.t2::date",
  "float to integer": "f.v::int",
  "date range": "DATE '2020-01-01' + (1 - f.i) * 2147483647",
  "square root": "sqrt(9 - f.v)",
  "text position": "substr(f.t, 1, f.i - 1)",
  "guarded division": "CASE WHEN f.id > 0 THEN 10 / f.i END",
  "coalesced division": "COALESCE(NULLIF(f.i, f.i), 10 / f.i)",
  "division beside COALESCE": "COALESCE(f.id, 0) + 10 / f.i",
  "division by a subquery's value": "10 / (f.i + (SELECT MIN(low.w) FROM d low))",
  "field that a date does not have":
    "date_part(CASE f.i WHEN 0 THEN 'x' ELSE 'day' END, DATE '2024-01-01')",
} as const;

/** Aggregates over the rows of `f`: a total that overflows, or an argument that raises. */
const AGGREGATES = {
  "float sum": "SUM(f.v)",
  "float average": "AVG(f.v)",
  "real sum": "SUM(f.r)",
  "distinct float sum": "SUM(DISTINCT f.v * f.id)",
  // Rounded: the last digit follows the order of the rows.
  "float deviation": "ROUND(STDDEV(f.v)::numeric, 6)",
  "float variance": "ROUND(VAR_POP(f.v)::numeric, 6)",
  "filtered float sum": "SUM(f.v) FILTER (WHERE f.id > 1)",
  "ordered float sum": "SUM(f.v ORDER BY f.id)",
  "sum of a computed float": "SUM(f.v + 1)",
  "sum of a division": "SUM(10 / f.i)",
  "minimum of a cast": "MIN(f.t::int)",
  "text of a division": "STRING_AGG((10 / f.i)::text, ',' ORDER BY f.id)",
  // Without a NULL key, which is an error of its own.
  "JSON object with a computed key":
    "JSON_OBJECT_AGG(COALESCE(f.id + 10 / f.i, 0), f.id ORDER BY f.id)",
  "JSON of a division": "JSON_AGG(10 / f.i ORDER BY f.id)",
} as const;

/** Statements over an expression `q`. */
const EXPRESSION_FORMS: Readonly<Record<string, (q: string) => string>> = {
  "derived table": (q) =>
    `SELECT d.k, s.q FROM (SELECT p, ${q} AS q FROM f) s JOIN d ON d.k = s.p ORDER BY 1, 2`,
  "derived table, build side": (q) =>
    `SELECT d.k, s.q FROM d JOIN (SELECT p, ${q} AS q FROM f) s ON d.k = s.p ORDER BY 1, 2`,
  "derived table on the nullable side": (q) =>
    `SELECT d.k, s.q FROM d LEFT JOIN (SELECT p, ${q} AS q FROM f) s ON d.k = s.p ORDER BY 1, 2`,
  "derived table below two joins": (q) =>
    `SELECT a.k, s.q FROM (SELECT f.p, ${q} AS q FROM f JOIN d ON d.k = f.p) s
     JOIN d a ON a.k = s.p WHERE a.w > 0 ORDER BY 1, 2`,
  "derived table with a filter above": (q) =>
    `SELECT s.q FROM (SELECT p, ${q} AS q FROM f) s WHERE s.p IN (SELECT k FROM d) ORDER BY 1`,
  "derived table, aggregated above": (q) =>
    `SELECT d.k, COUNT(s.q), MAX(s.q) FROM (SELECT p, ${q} AS q FROM f) s
     JOIN d ON d.k = s.p GROUP BY d.k ORDER BY 1`,
  "derived table, grouped by it": (q) =>
    `SELECT s.q, COUNT(*) FROM (SELECT p, ${q} AS q FROM f) s
     JOIN d ON d.k = s.p GROUP BY s.q ORDER BY 1`,
  // PostgreSQL tests a condition on one table where it reads the rows, below the join.
  "condition on the nullable side": (q) =>
    `SELECT d.k, s.q FROM d LEFT JOIN (SELECT p, (${q})::text AS q FROM f) s ON d.k = s.p
     WHERE s.q <> 'q' ORDER BY 1, 2`,
  "boolean on the nullable side": (q) =>
    `SELECT d.k FROM d LEFT JOIN (SELECT p, (${q})::text <> 'q' AS q FROM f) s ON d.k = s.p
     WHERE s.q ORDER BY 1`,
  "condition on the rows of LATERAL": (q) =>
    `SELECT d.k, l.z FROM d LEFT JOIN LATERAL (SELECT s.q, s.q || d.t AS z
     FROM (SELECT p, (${q})::text AS q FROM f) s WHERE s.p = d.k) l ON TRUE WHERE l.q <> 'q' ORDER BY 1, 2`,
  "condition on both sides": (q) =>
    `SELECT d.k, s.q FROM d JOIN (SELECT p, (${q})::text AS q FROM f) s ON d.k = s.p
     WHERE s.q <> d.t || 'q' ORDER BY 1, 2`,
  "condition of EXISTS": (q) =>
    `SELECT d.k FROM d WHERE EXISTS (SELECT 1 FROM f WHERE f.p = d.k AND (${q})::text <> 'q')
     ORDER BY 1`,
  // It computes these whole.
  "derived table with a volatile column": (q) =>
    `SELECT d.k, s.q FROM (SELECT p, ${q} AS q, random() AS r FROM f) s JOIN d ON d.k = s.p
     ORDER BY 1, 2`,
  "materialized CTE": (q) =>
    `WITH s AS MATERIALIZED (SELECT p, ${q} AS q FROM f)
     SELECT d.k, s.q FROM s JOIN d ON d.k = s.p ORDER BY 1, 2`,
  "CTE read twice": (q) =>
    `WITH s AS (SELECT p, ${q} AS q FROM f), t AS (SELECT s.p, s.q FROM s JOIN d ON d.k = s.p)
     SELECT t.p, t.q FROM t JOIN s ON s.p = t.p ORDER BY 1, 2`,
  "CTE read once": (q) =>
    `WITH s AS (SELECT p, ${q} AS q FROM f) SELECT d.k, s.q FROM s JOIN d ON d.k = s.p ORDER BY 1, 2`,
  // PostgreSQL leaves out the columns of a subquery that nothing reads,
  "unread column on the nullable side": (q) =>
    `SELECT d.k FROM d LEFT JOIN (SELECT p, ${q} AS q FROM f) s ON d.k = s.p ORDER BY 1`,
  "unread column below two joins": (q) =>
    `SELECT s.k FROM (SELECT d.k, f.q FROM d LEFT JOIN (SELECT p, ${q} AS q FROM f) f ON f.p = d.k) s
     JOIN d ON d.k = s.k ORDER BY 1`,
  "unread column beside a window": (q) =>
    `SELECT s.p, s.n FROM (SELECT p, ${q} AS q, ROW_NUMBER() OVER (ORDER BY id) AS n FROM f
     ORDER BY id LIMIT 99) s ORDER BY 2`,
  "unread column of UNION ALL": (q) =>
    `SELECT s.p FROM (SELECT p, (${q})::text AS q FROM f UNION ALL SELECT k, t FROM d) s ORDER BY 1`,
  "unread window functions": (q) =>
    `SELECT s.id FROM (SELECT id, SUM(v) OVER (PARTITION BY p) AS a,
     COUNT(${q}) OVER (PARTITION BY p) AS b FROM f) s ORDER BY 1`,
  // but not where the rows depend on them, or a volatile function.
  "unread column of DISTINCT": (q) =>
    `SELECT s.p FROM (SELECT DISTINCT p, ${q} AS q FROM f) s ORDER BY 1`,
  "unread column of UNION": (q) =>
    `SELECT s.p FROM (SELECT p, (${q})::text AS q FROM f UNION SELECT k, t FROM d) s ORDER BY 1`,
  "unread column of a materialized CTE": (q) =>
    `WITH s AS MATERIALIZED (SELECT p, ${q} AS q FROM f)
     SELECT s.p FROM s JOIN d ON d.k = s.p ORDER BY 1`,
  "unread column with a volatile function": (q) =>
    `SELECT s.p FROM (SELECT p, (${q})::text || random() AS q FROM f) s ORDER BY 1`,
  // EXISTS drops a plain select list, but keeps one below an OFFSET.
  "select list of EXISTS": (q) =>
    `SELECT d.k FROM d WHERE EXISTS (SELECT ${q} FROM f WHERE f.p = d.k) ORDER BY 1`,
  "select list of EXISTS with OFFSET": (q) =>
    `SELECT d.k FROM d WHERE EXISTS
     (SELECT ${q} FROM f WHERE f.p = d.k ORDER BY f.id DESC OFFSET 1) ORDER BY 1`,
  "select list of an uncorrelated EXISTS with OFFSET": (q) =>
    `SELECT d.k FROM d WHERE EXISTS (SELECT ${q} FROM f ORDER BY f.id DESC OFFSET 0) ORDER BY 1`,
  // Every row needs its key: PostgreSQL raises for a row without a partner.
  "join key": (q) =>
    `SELECT d.k, s.q FROM (SELECT p, (${q})::text AS q FROM f) s JOIN d ON d.t = s.q ORDER BY 1, 2`,
  "join condition": (q) =>
    `SELECT d.k, f.id FROM d JOIN f ON f.p = d.k AND ((${q}) IS NULL OR d.w >= 0) ORDER BY 1, 2`,
  "select list": (q) => `SELECT d.k, ${q} AS q FROM f JOIN d ON d.k = f.p ORDER BY 1, 2`,
  "group key": (q) =>
    `SELECT d.k, ${q} AS q, COUNT(*) FROM f JOIN d ON d.k = f.p GROUP BY 1, 2 ORDER BY 1, 2`,
  "order key": (q) => `SELECT f.id FROM f JOIN d ON d.k = f.p ORDER BY ${q}, 1`,
  "DISTINCT above the join": (q) =>
    `SELECT DISTINCT ${q} AS q FROM f JOIN d ON d.k = f.p ORDER BY 1`,
  "scalar subquery": (q) =>
    `SELECT d.k, (SELECT MAX(${q}) FROM f WHERE f.p = d.k) FROM d ORDER BY 1`,
  "scalar subquery of one row": (q) =>
    `SELECT d.k, (SELECT ${q} FROM f WHERE f.p = d.k ORDER BY f.id LIMIT 1) FROM d ORDER BY 1`,
  "scalar subquery with COALESCE": (q) =>
    `SELECT d.k, (SELECT COALESCE(MAX((${q})::text), '-') FROM f WHERE f.p = d.k) FROM d ORDER BY 1`,
  "condition of a scalar subquery": (q) =>
    `SELECT d.k, (SELECT COUNT(*) FROM f WHERE f.p = d.k AND (${q})::text <> 'q') FROM d ORDER BY 1`,
  "FILTER of a scalar subquery": (q) =>
    `SELECT d.k, (SELECT COUNT(*) FILTER (WHERE (${q})::text <> 'q') FROM f WHERE f.p = d.k)
     FROM d ORDER BY 1`,
  // A subquery reads `q` of the rows that the WHERE around it keeps.
  "outer column of a subquery of one row": (q) =>
    `SELECT s.id, (SELECT e.k FROM d e WHERE e.t = s.q ORDER BY e.k LIMIT 1)
     FROM (SELECT id, p, (${q})::text AS q FROM f) s
     WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.p) ORDER BY 1`,
  "outer column of a count": (q) =>
    `SELECT s.id, (SELECT COUNT(*) FROM d e WHERE e.t < s.q)
     FROM (SELECT id, p, (${q})::text AS q FROM f) s
     WHERE s.p IN (SELECT d.k FROM d) ORDER BY 1`,
  "outer column of EXISTS": (q) =>
    `SELECT s.id, EXISTS (SELECT 1 FROM d e WHERE e.t < s.q AND e.k <> s.p)
     FROM (SELECT id, p, (${q})::text AS q FROM f) s
     WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.p) ORDER BY 1`,
  "outer column in the result of a subquery": (q) =>
    `SELECT s.id, (SELECT s.q FROM d e WHERE e.k = s.p)
     FROM (SELECT id, p, (${q})::text AS q FROM f) s
     WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.p) ORDER BY 1`,
  "outer column of a CTE": (q) =>
    `WITH c AS (SELECT id, p, (${q})::text AS q FROM f), s (i, o, r) AS (SELECT * FROM c)
     SELECT s.i, (SELECT COUNT(*) FROM d e WHERE e.t < s.r) FROM s
     WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.o) ORDER BY 1`,
  "outer column of a join side": (q) =>
    `SELECT s.id, (SELECT COUNT(*) FROM d e WHERE e.t < s.q)
     FROM (SELECT a.id, a.p, b.q FROM f a JOIN (SELECT id, (${q})::text AS q FROM f) b ON b.id = a.id) s
     WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.p) ORDER BY 1`,
  // It computes both sides of a set operation whole.
  "outer column of UNION ALL": (q) =>
    `SELECT s.id, (SELECT COUNT(*) FROM d e WHERE e.t < s.q)
     FROM (SELECT id, p, t AS q FROM f UNION ALL SELECT -id, p, (${q})::text FROM f) s
     WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.p) ORDER BY 1`,
  // The sort reads all rows of the outer row, where EXISTS alone stops at one that passes.
  "EXISTS in a scalar subquery": (q) =>
    `SELECT d.k, (SELECT COUNT(*) FROM d e WHERE e.w <= d.w AND EXISTS (SELECT 1 FROM (SELECT f.id FROM f
     WHERE f.p = d.k AND (${q})::text <> 'q' ORDER BY f.id DESC OFFSET 0) s)) FROM d ORDER BY 1`,
  "EXISTS that reads two outer rows": (q) =>
    `SELECT d.k, (SELECT COUNT(*) FROM d e WHERE e.k = d.k AND EXISTS (SELECT 1 FROM (SELECT f.id FROM f
     WHERE f.p = d.k AND f.id >= e.w AND (${q})::text <> 'q' ORDER BY f.id DESC OFFSET 0) s)) FROM d ORDER BY 1`,
  LATERAL: (q) =>
    `SELECT d.k, l.q FROM d CROSS JOIN LATERAL (SELECT ${q} AS q FROM f WHERE f.p = d.k) l
     ORDER BY 1, 2`,
  "LEFT JOIN LATERAL": (q) =>
    `SELECT d.k, l.q FROM d LEFT JOIN LATERAL (SELECT ${q} AS q FROM f WHERE f.p = d.k) l ON TRUE
     ORDER BY 1, 2`,
  "LATERAL with GROUP BY": (q) =>
    `SELECT d.k, l.q, l.n FROM d CROSS JOIN LATERAL
     (SELECT ${q} AS q, COUNT(*) AS n FROM f WHERE f.p = d.k GROUP BY 1) l ORDER BY 1, 2`,
  "LATERAL with HAVING": (q) =>
    `SELECT d.k, l.q FROM d CROSS JOIN LATERAL (SELECT f.id AS q FROM f WHERE f.p = d.k
     GROUP BY f.id HAVING MAX((${q})::text) <> 'q') l ORDER BY 1, 2`,
  "LATERAL with DISTINCT": (q) =>
    `SELECT d.k, l.q FROM d CROSS JOIN LATERAL (SELECT DISTINCT ${q} AS q FROM f WHERE f.p = d.k) l
     ORDER BY 1, 2`,
  // Nothing reads the rows of these: a row that raises must not count as one.
  "condition of an unread LATERAL": (q) =>
    `SELECT d.k FROM d CROSS JOIN LATERAL (SELECT f.id FROM f WHERE f.p = d.k
     AND (${q})::text <> 'q' OFFSET 0) l ORDER BY 1`,
  "HAVING of an unread LATERAL": (q) =>
    `SELECT d.k FROM d LEFT JOIN LATERAL (SELECT 1 AS z FROM f WHERE f.p = d.k
     GROUP BY f.id HAVING MAX((${q})::text) <> 'q') l ON d.w > 0 ORDER BY 1`,
  "LATERAL ordered by it, with LIMIT": (q) =>
    `SELECT d.k, l.q FROM d CROSS JOIN LATERAL
     (SELECT f.id AS q FROM f WHERE f.p = d.k ORDER BY ${q}, f.id LIMIT 1) l ORDER BY 1, 2`,
  "LATERAL ordered by it twice, with LIMIT": (q) =>
    `SELECT d.k, l.q, l.r FROM d CROSS JOIN LATERAL (SELECT f.id AS q, (${q})::text AS r FROM f
     WHERE f.p = d.k ORDER BY (${q}) IS NULL, f.v DESC, (${q})::text COLLATE "C", f.id LIMIT 2) l ORDER BY 1, 2`,
};

/** Statements over an aggregate `a`. */
const AGGREGATE_FORMS: Readonly<Record<string, (a: string) => string>> = {
  "grouped by the partner": (a) =>
    `SELECT d.k, ${a} FROM f JOIN d ON d.k = f.p GROUP BY d.k ORDER BY 1`,
  "grouped by both sides": (a) =>
    `SELECT f.p, d.t, ${a} FROM f JOIN d ON d.k = f.p GROUP BY f.p, d.t ORDER BY 1`,
  "grouped by an attribute": (a) =>
    `SELECT d.w, ${a} FROM f JOIN d ON d.k = f.p GROUP BY d.w ORDER BY 1`,
  "with HAVING": (a) =>
    `SELECT d.k, ${a} FROM f JOIN d ON d.k = f.p GROUP BY d.k HAVING COUNT(*) > 0 ORDER BY 1`,
  "with a semi join": (a) =>
    `SELECT f.p, ${a} FROM f WHERE f.p IN (SELECT k FROM d) GROUP BY f.p ORDER BY 1`,
  "with an outer join": (a) =>
    `SELECT d.k, ${a} FROM d LEFT JOIN f ON d.k = f.p GROUP BY d.k ORDER BY 1`,
  "in a scalar subquery": (a) =>
    `SELECT d.k, (SELECT ${a} FROM f WHERE f.p = d.k) FROM d ORDER BY 1`,
  "in a condition": (a) =>
    `SELECT d.k FROM d WHERE (SELECT (${a})::text FROM f WHERE f.p = d.k) IS NOT NULL ORDER BY 1`,
  "in a strict condition": (a) =>
    `SELECT d.k FROM d WHERE (SELECT ${a} FROM f WHERE f.p = d.k)::text <> 'q' ORDER BY 1`,
  "in LATERAL": (a) =>
    `SELECT d.k, l.a FROM d CROSS JOIN LATERAL (SELECT ${a} AS a FROM f WHERE f.p = d.k) l
     ORDER BY 1`,
  "in the HAVING of LATERAL": (a) =>
    `SELECT d.k, l.i FROM d CROSS JOIN LATERAL (SELECT f.id AS i FROM f WHERE f.p = d.k
     GROUP BY f.id HAVING (${a})::text <> 'q') l ORDER BY 1, 2`,
  "in the select list of EXISTS": (a) =>
    `SELECT d.k FROM d WHERE EXISTS (SELECT ${a} FROM f WHERE f.p = d.k) ORDER BY 1`,
  "in the select list of an uncorrelated EXISTS": (a) =>
    `SELECT d.k FROM d WHERE EXISTS (SELECT ${a} FROM f) ORDER BY 1`,
  "unread, in a derived table with GROUP BY": (a) =>
    `SELECT d.k FROM (SELECT f.p, ${a} AS a FROM f GROUP BY f.p) s JOIN d ON d.k = s.p ORDER BY 1`,
  // Computed whole in PostgreSQL: a group without a partner raises.
  "in a derived table with GROUP BY": (a) =>
    `SELECT d.k, s.a FROM (SELECT f.p, ${a} AS a FROM f GROUP BY f.p) s JOIN d ON d.k = s.p
     ORDER BY 1`,
};

type State = (typeof DROPPED_ROW_ERRORS_REACH)[number];
interface Statement {
  readonly what: string;
  readonly form: string;
  readonly sql: string;
}
/** Every form over one of `whats`, drawn for each. */
const drawn = (
  whats: Readonly<Record<string, string>>,
  forms: Readonly<Record<string, (what: string) => string>>,
  state: (form: string) => string,
): fc.Arbitrary<Statement[]> =>
  fc.tuple(
    ...Object.entries(forms).map(([form, sql]) =>
      fc
        .constantFrom(...Object.entries(whats))
        .map(([what, text]) => ({ what, form: state(form), sql: sql(text) })),
    ),
  );

const PARTNERS = [
  "CREATE TABLE d (k INT PRIMARY KEY, w INT NOT NULL, t TEXT)",
  "INSERT INTO d VALUES (1, 1, '1'), (2, 0, '2'), (3, 1, '3'), (4, 2, '10')",
];
/** Where no value of a group can be NULL, a total that is NULL has overflowed. */
const table = (not: "" | "NOT NULL") =>
  `CREATE TABLE f (id INT PRIMARY KEY, p INT ${not}, v DOUBLE PRECISION ${not}, r REAL ${not},
   i INT ${not}, b BIGINT, n NUMERIC, z DOUBLE PRECISION, t TEXT, t2 TEXT)`;
/** The values of a row after its id: of the partner `p`, from v to t2. */
const plain = (p: number, n: number) => {
  const x = String(n);
  return `${String(p)}, ${x}, ${x}, 1, ${x}, ${x}, ${x}, '${x}', '2024-01-0${x}'`;
};
const extreme = (p: number | null) =>
  `${p === null ? "NULL" : String(p)}, 1e308, 3e38, 0, 9223372036854775807, 0, 0, 'x', '2024-02-31'`;
const insert = (rows: readonly string[]) =>
  `INSERT INTO f VALUES ${rows.map((row, id) => `(${String(id + 1)}, ${row})`).join(", ")}`;

const history = fc.record({
  /** Rows with a partner, which some histories leave without any. */
  partners: fc.array(
    fc.record({ p: fc.integer({ min: 1, max: 4 }), n: fc.integer({ min: 1, max: 5 }) }),
    { minLength: 2, maxLength: 9 },
  ),
  /** More rows without one, beside the two of key 9 that every history has. */
  dropped: fc.array(fc.constantFrom(9, null), { maxLength: 2 }),
  /** The partner whose rows raise too. */
  raises: fc.oneof(
    { weight: 2, arbitrary: fc.constant(null) },
    { weight: 1, arbitrary: fc.integer({ min: 1, max: 4 }) },
  ),
  stored: fc.boolean(),
  expressions: drawn(EXPRESSIONS, EXPRESSION_FORMS, (form) => form),
  aggregates: drawn(AGGREGATES, AGGREGATE_FORMS, (form) => `aggregate ${form}`),
});

describe("errors of rows without a partner", () => {
  it("draws only expressions and aggregates that such rows make raise", async () => {
    const pair = await PostgresPair.open();
    try {
      for (const sql of PARTNERS) await pair.run(sql);
      await pair.run(table(""));
      await pair.run(insert([plain(1, 1), extreme(9), extreme(9)]));
      for (const what of [...Object.values(EXPRESSIONS), ...Object.values(AGGREGATES)])
        expect(await pair.compare(`SELECT ${what} FROM f WHERE f.p = 9`), what).toMatch(/^22/u);
    } finally {
      await pair.close();
    }
  }, 60_000);

  // Parsing a statement does not show that a name in it is a view.
  it("raises nothing for a column of a view that a subquery reads for other rows", async () => {
    const pair = await PostgresPair.open();
    try {
      for (const sql of PARTNERS) await pair.run(sql);
      await pair.run(table(""));
      await pair.run(insert([plain(1, 1), plain(3, 2), extreme(9), extreme(null)]));
      const { "integer division": division, "text to integer": cast } = EXPRESSIONS;
      await pair.run(`CREATE VIEW v AS SELECT id, p, ${division} AS q, ${cast} AS c FROM f`);
      await pair.run('CREATE VIEW "V 2" AS SELECT * FROM v');
      for (const from of ["v", "V", '"V 2"'])
        for (const column of ["s.q", "s.c"])
          for (const subquery of [
            `(SELECT COUNT(*) FROM d e WHERE e.w < ${column})`,
            `(SELECT e.k FROM d e WHERE e.k = ${column} ORDER BY e.w LIMIT 1)`,
            `(SELECT ${column} FROM d e WHERE e.k = s.p)`,
            `EXISTS (SELECT 1 FROM d e WHERE e.w < ${column} AND e.k <> s.p)`,
          ]) {
            const sql = `SELECT s.id, ${subquery} FROM ${from} s WHERE EXISTS (SELECT 1 FROM d WHERE d.k = s.p) ORDER BY 1`;
            expect(await pair.compare(sql), sql).toBeNull();
          }
    } finally {
      await pair.close();
    }
  }, 60_000);

  for (const seed of seedsFor("next-dropped-row-errors", [71_301, 71_302]))
    it(`raises what PostgreSQL raises, for seed ${String(seed)}`, async () => {
      const reach = createReach("errors of dropped rows", DROPPED_ROW_ERRORS_REACH);
      const pair = await PostgresPair.open(8);
      const run = async (drawn: typeof history extends fc.Arbitrary<infer T> ? T : never) => {
        const { partners, dropped, raises, stored } = drawn;
        reach.beginHistory();
        await pair.run("DROP TABLE IF EXISTS f");
        const filled = dropped.every((p) => p !== null);
        await pair.run(table(filled ? "NOT NULL" : ""));
        reach.reach(filled ? "columns without NULL" : "columns that take NULL");
        await pair.run(
          insert([
            ...partners.map(({ p, n }) => plain(p, n)),
            ...[9, 9, ...dropped].map(extreme),
            ...(raises === null ? [] : [raises, raises]).map(extreme),
          ]),
        );
        if (stored) await pair.store();
        reach.reach(stored ? "stored rows" : "buffered rows");
        for (const { what, form, sql } of [...drawn.expressions, ...drawn.aggregates]) {
          if ((await pair.compare(sql)) !== null)
            reach.reach(raises === null ? "raised for a dropped row" : "raised for a kept row");
          else {
            reach.reach(what as State);
            reach.reach(form as State);
          }
        }
      };
      try {
        for (const sql of PARTNERS) await pair.run(sql);
        await fc.assert(fc.asyncProperty(history, run), { seed, numRuns: 12, endOnFailure: true });
      } finally {
        await pair.close();
      }
      reach.assertReached();
    }, 120_000);
});
