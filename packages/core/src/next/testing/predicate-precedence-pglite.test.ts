/**
 * Predicates written without parentheses, against PGlite: IS binds looser than the comparisons,
 * they bind looser than BETWEEN, IN and LIKE, and a form that ends in an operand takes no second
 * operator of its level (42601). Every operand is a boolean, so each grouping has a type and a
 * wrong one gives other values, not only another error.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, PREDICATE_PRECEDENCE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { PostgresPair } from "./postgres-pair.test-support.js";

interface Piece {
  readonly sql: string;
  readonly form?: string;
}
const column = fc.constantFrom("a", "b", "c", "true", "NULL::boolean");
const oneOf = (form: string, ...sql: string[]): fc.Arbitrary<Piece> =>
  fc.constantFrom(...sql).map((text) => ({ sql: text, form }));
const operand: fc.Arbitrary<Piece> = fc.oneof(
  { weight: 6, arbitrary: column.map((sql) => ({ sql })) },
  {
    weight: 1,
    arbitrary: oneOf("like", "t LIKE 'a%'", "t NOT LIKE '%b'", "t ILIKE 'A%'", "t ~~ 'a%'"),
  },
  { weight: 1, arbitrary: oneOf("arithmetic", "n + 1 > 2", "n * 2 - 1 = 3", "-n < n") },
  { weight: 1, arbitrary: oneOf("in", "n IN (1, 2)", "n NOT IN (1, NULL)") },
  // Not a record: no operator here takes a boolean and a record.
);
/** A row constructor heads the whole predicate. */
const head: fc.Arbitrary<Piece> = fc.oneof(
  { weight: 9, arbitrary: operand },
  {
    weight: 1,
    arbitrary: oneOf(
      "row",
      "(n, a) = (1, b) IS NULL",
      "(n, a) < (1, b) IS NOT TRUE",
      "(a, b) IS NULL",
      "(n, a) IN ((1, true))",
    ),
  },
);
/** What may follow a predicate: complete words, or an operator and its operand. */
const suffix: fc.Arbitrary<Piece> = fc.oneof(
  {
    weight: 4,
    arbitrary: oneOf("is", " IS NULL", " IS NOT NULL", " IS TRUE", " IS NOT FALSE", " IS UNKNOWN"),
  },
  { weight: 1, arbitrary: oneOf("postfix", " ISNULL", " NOTNULL") },
  {
    weight: 2,
    arbitrary: fc
      .tuple(fc.constantFrom(" IN ", " NOT IN "), column, column)
      .map(([op, x, y]) => ({ sql: `${op}(${x}, ${y})`, form: "in" })),
  },
  {
    weight: 1,
    arbitrary: fc
      .tuple(fc.constantFrom("= ANY", "<> ALL", "= SOME"), column)
      .map(([op, x]) => ({ sql: ` ${op} (ARRAY[${x}, false])`, form: "any" })),
  },
  { weight: 1, arbitrary: oneOf("concat", " || 'x' = t", " || t IS NULL") },
  ...(
    [
      [4, "compare", [" = ", " <> ", " < ", " >= "]],
      [2, "distinct", [" IS DISTINCT FROM ", " IS NOT DISTINCT FROM "]],
      [2, "and", [" AND "]],
      [2, "or", [" OR "]],
    ] as const
  ).map(([weight, form, operators]) => ({
    weight,
    arbitrary: fc
      .tuple(fc.constantFrom<string>(...operators), operand)
      .map(([op, right]) => ({ sql: `${op}${right.sql}`, form })),
  })),
  {
    weight: 2,
    arbitrary: fc
      .tuple(fc.constantFrom(" BETWEEN ", " NOT BETWEEN ", " BETWEEN SYMMETRIC "), column, operand)
      .map(([op, low, high]) => ({ sql: `${op}${low} AND ${high.sql}`, form: "between" })),
  },
);
const predicate = fc
  .tuple(fc.boolean(), head, fc.array(suffix, { minLength: 1, maxLength: 4 }))
  .map(([negated, first, rest]) => ({
    sql: `${negated ? "NOT " : ""}${first.sql}${rest.map((piece) => piece.sql).join("")}`,
    forms: [
      ...(negated ? ["not"] : []),
      ...[first, ...rest].flatMap((piece) => (piece.form === undefined ? [] : [piece.form])),
    ],
  }));

async function open(): Promise<PostgresPair> {
  const pair = await PostgresPair.open();
  await pair.run(
    "CREATE TABLE p(id INT PRIMARY KEY, a BOOLEAN, b BOOLEAN, c BOOLEAN, n INT, t TEXT)",
  );
  const truth = ["true", "false", "NULL"];
  const rows = truth.flatMap((a) => truth.flatMap((b) => truth.map((c) => [a, b, c])));
  await pair.run(
    `INSERT INTO p VALUES ${rows
      .map(
        (row, id) =>
          `(${String(id)}, ${row.join(", ")}, ${["0", "1", "2", "NULL"][id % 4] ?? ""}, ${["'ab'", "'b'", "'truex'", "NULL", "'Ac'"][id % 5] ?? ""})`,
      )
      .join(", ")}`,
  );
  return pair;
}
let pair: PostgresPair;
beforeAll(async () => {
  pair = await open();
}, 60_000);
afterAll(() => pair.close());

it.each(seedsFor("next-predicate-precedence", [0x8001, 0x8002, 0x8003]))(
  "groups predicates as PostgreSQL does (seed %i)",
  async (seed) => {
    // PGlite reports 54001 after some hundreds of refused statements: one instance for each seed.
    const pair = await open();
    const reach = createReach<string>("predicate precedence", PREDICATE_PRECEDENCE_REACH);
    await fc.assert(
      fc.asyncProperty(
        predicate,
        fc.constantFrom("select", "select", "select", "where", "case", "join"),
        async ({ sql, forms }, shape) => {
          reach.beginHistory();
          const code = await pair.compare(
            shape === "select"
              ? `SELECT id, ${sql} AS v FROM p ORDER BY id`
              : shape === "where"
                ? `SELECT id FROM p WHERE ${sql} ORDER BY id`
                : shape === "case"
                  ? `SELECT id, CASE WHEN ${sql} THEN 1 ELSE 0 END AS v FROM p ORDER BY id`
                  : `SELECT count(*) AS v FROM p JOIN (VALUES (1), (2)) AS o(k) ON ${sql}`,
          );
          reach.reach(shape);
          for (const form of forms)
            if (code === null) reach.reach(`${form} accepted`);
            else if (code === "42601" && ["compare", "distinct", "between", "like"].includes(form))
              reach.reach(`${form} refused`);
        },
      ),
      { seed, numRuns: 700 },
    );
    await pair.close();
    reach.assertReached();
  },
  180_000,
);

it.each([
  ["SELECT id, n > 1 IS NULL AS v FROM p ORDER BY id", null],
  ["SELECT id, t LIKE 'a%' IS NOT TRUE AS v FROM p ORDER BY id", null],
  ["SELECT id, n IN (1, 2) IS NULL AS v FROM p ORDER BY id", null],
  ["SELECT id FROM p WHERE n = 1 OR t IS NULL ORDER BY id", null],
  ["SELECT id, a IS NULL::text AS v FROM p ORDER BY id", null],
  ["SELECT id, n = (SELECT 1) IS TRUE AS v FROM p ORDER BY id", null],
  ["SELECT id, n IN (SELECT 1) IS NOT TRUE AS v FROM p ORDER BY id", null],
  ["SELECT id, n = ANY (SELECT 1) IS NOT TRUE AS v FROM p ORDER BY id", null],
  ["SELECT id, EXISTS (SELECT 1) IS TRUE AS v FROM p ORDER BY id", null],
  ["SELECT id FROM p WHERE NOT n > 1 IS NOT TRUE ORDER BY id", null],
  [
    "SELECT id FROM p WHERE n > 1 IS NULL AND t LIKE 'a%' ESCAPE '!' IS NOT FALSE ORDER BY id",
    null,
  ],
  ["SELECT n = 1 = 2 AS v FROM p", "42601"],
  ["SELECT n IS NOT DISTINCT FROM 1 IS NULL AS v FROM p", "42601"],
  ["SELECT t LIKE 'a' IN ('b') AS v FROM p", "42601"],
  ["SELECT n > 1 IS 3 AS v FROM p", "42601"],
])("%s", async (sql, code) => {
  expect(await pair.compare(sql)).toBe(code);
});

it("keeps NOT NULL after a column's DEFAULT", async () => {
  await pair.run(
    "CREATE TABLE q(id INT PRIMARY KEY, a BOOLEAN DEFAULT 1 > 0 NOT NULL, b INT CHECK (b > 0 IS NOT FALSE))",
  );
  await pair.run("INSERT INTO q(id, b) VALUES (1, NULL), (2, 5)");
  expect(await pair.compare("INSERT INTO q(id, b) VALUES (3, -1)")).toBe("23514");
  await pair.compare("SELECT * FROM q ORDER BY id");
});
