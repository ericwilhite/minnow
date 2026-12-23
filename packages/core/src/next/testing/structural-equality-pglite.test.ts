/**
 * Equality and order of JSONB values and SQL arrays, and every statement that groups, joins or
 * removes duplicates by them, over generated values of every element type, against PGlite: values,
 * NULLs, types, SQLSTATEs. The pools hold unequal spellings of equal values (`1.0` and `1.00`,
 * `-0`, `30 days` and `1 mon`), which byte equality would tell apart.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, STRUCTURAL_EQUALITY_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

/** Each array column's element type and a few constants. */
const ARRAYS = {
  i: ["INT", ["0", "1", "-7", "2147483647"]],
  g: ["BIGINT", ["1", "-1", "9007199254740993", "9007199254740992", "4294967296"]],
  t: ["TEXT", ["''", "'a'", "'A'", "'é'", "'ab'", "'a '", "'1.0'"]],
  m: ["NUMERIC", ["1.5", "1.50", "0", "0.00", "-3", "'NaN'", "'Infinity'", "1234567890123456.5"]],
  f: ["DOUBLE PRECISION", ["0", "'-0'", "1.5", "'NaN'", "'-Infinity'"]],
  r: ["REAL", ["0", "'-0'", "0.1", "'NaN'"]],
  v: ["INTERVAL", ["'1 mon'", "'30 days'", "'720:00'", "'-1 day'", "'00:00:01'"]],
  z: ["TIMESTAMPTZ", ["'2024-01-01 00:00+00'", "'2024-01-01 01:00+01'", "'1999-12-31 00:00+00'"]],
  u: ["UUID", ["'00000000-0000-0000-0000-000000000001'", "'ffffffff-0000-0000-0000-000000000001'"]],
  b: ["BOOLEAN", ["true", "false"]],
} as const;
type ArrayColumn = keyof typeof ARRAYS;
const ARRAY_NAMES = Object.keys(ARRAYS) as ArrayColumn[];
type Column = ArrayColumn | "doc";
const typeOf = (column: Column): string => (column === "doc" ? "JSONB" : `${ARRAYS[column][0]}[]`);

const NUMBERS = ["0", "-0", "0.0", "1", "1.0", "1.00", "1e2", "100", "100.0", "10", "1.05", "-1.5"];
const STRINGS = [
  '""',
  '"a"',
  '"A"',
  '"é"',
  '"1.0"',
  '"1.00"',
  '"a\\"1.0"',
  '"\\\\"',
  '"\\n"',
  '"ab"',
];
const scalar = fc.oneof(
  { weight: 5, arbitrary: fc.constantFrom(...NUMBERS) },
  { weight: 3, arbitrary: fc.constantFrom(...STRINGS) },
  { weight: 2, arbitrary: fc.constantFrom("null", "true", "false") },
);
const members = (value: fc.Arbitrary<string>): fc.Arbitrary<string> =>
  fc.oneof(
    fc.array(value, { maxLength: 3 }).map((items) => `[${items.join(", ")}]`),
    fc
      .array(fc.tuple(fc.constantFrom('"a"', '"b"', '"aa"', '"é"', '"1.0"'), value), {
        maxLength: 3,
      })
      .map((pairs) => `{${pairs.map(([key, of]) => `${key}: ${of}`).join(", ")}}`),
  );
/** The text of a document: a few small ones often, so that equal values meet. */
const documentText = fc.oneof(
  { weight: 3, arbitrary: scalar },
  { weight: 4, arbitrary: members(scalar) },
  { weight: 2, arbitrary: members(fc.oneof(scalar, members(scalar))) },
  {
    weight: 4,
    arbitrary: fc.constantFrom('{"a": 1.0}', '{"a": 1}', '{"a": 1.00, "a": 1.0}', "[1.0]", "[1]"),
  },
);
const arrayText = (column: ArrayColumn): fc.Arbitrary<string> => {
  const [, items] = ARRAYS[column];
  const item = fc.oneof(
    { weight: 6, arbitrary: fc.constantFrom<string>(...items) },
    { weight: 1, arbitrary: fc.constant("NULL") },
  );
  const list = (minLength: number, maxLength: number) =>
    fc
      .array(item, { minLength, maxLength })
      .map((values) => `ARRAY[${values.join(", ")}]::${typeOf(column)}`);
  return fc.oneof(
    { weight: 8, arbitrary: list(0, 2) },
    { weight: 1, arbitrary: list(3, 5) },
    { weight: 1, arbitrary: fc.tuple(list(1, 1), list(1, 1)).map(([a, b]) => `ARRAY[${a}, ${b}]`) },
  );
};
/** A constant of the column's type, never NULL. */
const constantOf = (column: Column): fc.Arbitrary<string> =>
  column === "doc" ? documentText.map((text) => `'${text}'::jsonb`) : arrayText(column);
/** An IN list of constants, or of strings that take the column's type. */
const listOf = (column: Column): fc.Arbitrary<readonly string[]> => {
  const typed = fc.array(fc.oneof(constantOf(column), fc.constant("NULL")), {
    minLength: 1,
    maxLength: 4,
  });
  return column === "doc"
    ? fc.oneof(
        typed,
        fc.array(
          documentText.map((text) => `'${text}'`),
          { minLength: 1, maxLength: 20 },
        ),
      )
    : typed;
};
const valueOf = (column: Column): fc.Arbitrary<string> =>
  fc.oneof(
    { weight: 7, arbitrary: constantOf(column) },
    { weight: 1, arbitrary: fc.constant("NULL") },
  );
const COLUMNS: readonly Column[] = ["doc", ...ARRAY_NAMES];
const rowOf = fc.tuple(
  ...COLUMNS.flatMap((column) => [valueOf(column), valueOf(column)]),
  documentText,
);

let pair: PostgresPair;
beforeAll(async () => {
  pair = await PostgresPair.open(16);
  const columns = COLUMNS.map((name) => `${name} ${typeOf(name)}, ${name}2 ${typeOf(name)}`);
  await pair.run(`CREATE TABLE d(id INT PRIMARY KEY, ${columns.join(", ")}, j JSON)`);
  await pair.run("CREATE TABLE big(id INT PRIMARY KEY, doc JSONB, i INT[], m NUMERIC[], t TEXT[])");
}, 60_000);
afterAll(() => pair.close());

interface Form {
  readonly sql: string;
  readonly points: readonly string[];
}
const OPERATORS = ["=", "<>", "<", "<=", ">", ">="];
const DISTINCT = ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"];
/** Forms whose reach is counted for each element type. */
const PER_ELEMENT = new Set(["=", "in list", "join", "group"]);
/** Statements over one column; each result has one defined order and names no spelling. */
function formOf(column: Column, id: number): fc.Arbitrary<Form> {
  const form = (point: string, sql: string): Form => ({
    sql,
    points:
      column === "doc"
        ? [`${point} jsonb`]
        : [`${point} array`, ...(PER_ELEMENT.has(point) ? [`${point} ${column}`] : [])],
  });
  const where = (point: string, condition: string): fc.Arbitrary<Form> =>
    fc.constantFrom(
      form(point, `SELECT id, ${condition} AS v FROM d ORDER BY id`),
      form(point, `SELECT id FROM d WHERE ${condition} ORDER BY id`),
      form(point, `SELECT ${condition} AS v FROM d WHERE id = ${String(id)}`),
    );
  const x = column,
    y = `${column}2`;
  const other = fc.oneof(
    fc.constant(y),
    constantOf(column),
    fc.constant(`NULL::${typeOf(column)}`),
  );
  return fc.oneof(
    {
      weight: 6,
      arbitrary: fc
        .tuple(fc.constantFrom("=", "=", "=", ...OPERATORS, ...DISTINCT), other)
        .chain(([op, right]) => where(op, `(${x} ${op} ${right})`)),
    },
    {
      weight: 4,
      arbitrary: fc
        .tuple(listOf(column), fc.constantFrom("IN", "NOT IN"))
        .chain(([items, op]) => where("in list", `(${x} ${op} (${items.join(", ")}))`)),
    },
    {
      weight: 3,
      arbitrary: fc.constantFrom(
        form("in subquery", `SELECT id FROM d WHERE ${x} IN (SELECT ${y} FROM d) ORDER BY id`),
        form(
          "in subquery",
          `SELECT id FROM d WHERE ${x} NOT IN (SELECT ${y} FROM d WHERE id < 9) ORDER BY id`,
        ),
        form(
          "exists",
          `SELECT id FROM d WHERE EXISTS (SELECT 1 FROM d e WHERE e.${y} = d.${x}) ORDER BY id`,
        ),
        form(
          "exists",
          `SELECT id FROM d WHERE NOT EXISTS (SELECT 1 FROM d e WHERE e.${y} = d.${x}) ORDER BY id`,
        ),
      ),
    },
    {
      weight: 3,
      arbitrary: fc
        .tuple(
          fc.constantFrom("=", "=", "IS NOT DISTINCT FROM", "<"),
          fc.constantFrom("JOIN", "LEFT JOIN", "FULL JOIN"),
        )
        .map(([op, join]) =>
          form(
            "join",
            `SELECT a.id AS a, e.id AS e FROM d a ${op === "=" ? join : "JOIN"} d e
             ON a.${x} ${op} e.${y} ORDER BY a.id, e.id`,
          ),
        ),
    },
    {
      weight: 4,
      arbitrary: fc.constantFrom(
        form("group", `SELECT min(id) AS a, count(*) AS n FROM d GROUP BY ${x} ORDER BY min(id)`),
        form(
          "group",
          `SELECT min(id) AS a, count(${y}) AS n FROM d GROUP BY id % 2, ${x} ORDER BY min(id)`,
        ),
        form(
          "group",
          `SELECT max(id) AS a, count(*) AS n FROM d GROUP BY ${x}, ${y} ORDER BY max(id)`,
        ),
        form("distinct", `SELECT count(*) AS n FROM (SELECT DISTINCT ${x} FROM d) s`),
        form("distinct", `SELECT count(*) AS n FROM (SELECT DISTINCT ${x}, id % 3 FROM d) s`),
        form("distinct on", `SELECT DISTINCT ON (${x}) id FROM d ORDER BY ${x}, id`),
      ),
    },
    {
      weight: 2,
      arbitrary: fc.constantFrom(
        form("count distinct", `SELECT count(DISTINCT ${x}) AS n FROM d`),
        form(
          "count distinct",
          `SELECT id % 4 AS g, count(DISTINCT ${x}) AS n FROM d GROUP BY id % 4 ORDER BY g`,
        ),
      ),
    },
    {
      weight: 2,
      arbitrary: fc
        .constantFrom("UNION", "INTERSECT", "EXCEPT", "INTERSECT ALL", "EXCEPT ALL")
        .map((op) =>
          form(
            "set operation",
            `SELECT count(*) AS n FROM (SELECT ${x} FROM d ${op} SELECT ${y} FROM d) s`,
          ),
        ),
    },
    {
      weight: 3,
      arbitrary: fc.oneof(
        constantOf(column).chain((item) => where("nullif", `(NULLIF(${x}, ${item}) IS NULL)`)),
        constantOf(column).chain((item) =>
          where("case", `(CASE ${x} WHEN ${y} THEN 1 WHEN ${item} THEN 2 ELSE 3 END = 2)`),
        ),
        constantOf(column).chain((item) =>
          where("extremum", `(GREATEST(${x}, ${y}, ${item}) = LEAST(${x}, ${y}, ${item}))`),
        ),
        fc
          .constantFrom("=", "<>", "<")
          .chain((op) => where("row", `((${x}, id) ${op} (${y}, 20))`)),
      ),
    },
    {
      weight: 2,
      arbitrary: fc.constantFrom(
        form("order", `SELECT id FROM d ORDER BY ${x}, id`),
        form("order", `SELECT id FROM d ORDER BY ${x} DESC NULLS LAST, id LIMIT 7`),
        form("window", `SELECT id, count(*) OVER (PARTITION BY ${x}) AS n FROM d ORDER BY id`),
        form("window", `SELECT id, rank() OVER (ORDER BY ${x}) AS n FROM d ORDER BY id`),
        form(
          "window",
          `SELECT id, dense_rank() OVER (PARTITION BY id % 2 ORDER BY ${x}) AS n FROM d ORDER BY id`,
        ),
      ),
    },
  );
}
/** PostgreSQL has no equality of JSON, nor of arrays of two element types. */
const refusal: fc.Arbitrary<Form> = fc
  .constantFrom(
    "SELECT j = j FROM d",
    "SELECT j <> '1'::json FROM d",
    "SELECT j IS DISTINCT FROM j FROM d",
    "SELECT id FROM d WHERE j IN ('1'::json, '2'::json)",
    "SELECT id FROM d WHERE j IN (SELECT j FROM d)",
    "SELECT count(*) FROM d GROUP BY j",
    "SELECT DISTINCT j FROM d",
    "SELECT count(DISTINCT j) FROM d",
    "SELECT j FROM d UNION SELECT j FROM d",
    "SELECT NULLIF(j, j) FROM d",
    "SELECT id FROM d ORDER BY j",
    "SELECT count(*) OVER (PARTITION BY j) FROM d",
    "SELECT j = doc FROM d",
    "SELECT doc = i FROM d",
    "SELECT i = g FROM d",
    "SELECT m = f FROM d",
    "SELECT i = t FROM d",
  )
  .map((sql) => ({ sql, points: [] }));

const ROWS = 40;
const seeds = seedsFor("next-structural-equality", [0x9e01, 0x9e02, 0x9e03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated documents and arrays (seed %i)",
  async (seed) => {
    const reach = createReach<string>("structural equality", STRUCTURAL_EQUALITY_REACH);
    await pair.run("DELETE FROM d");
    const rows = fc.sample(rowOf, { seed, numRuns: ROWS });
    await pair.run(
      `INSERT INTO d VALUES ${rows
        .map(
          (values, id) =>
            `(${[String(id), ...values.slice(0, -1)].join(", ")}, '${values.at(-1) ?? ""}')`,
        )
        .join(", ")}`,
    );
    if (seed % 2 === 1) await pair.store();
    const forms = fc.oneof(
      {
        weight: 14,
        arbitrary: fc
          .tuple(
            fc.oneof(fc.constant<Column>("doc"), fc.constantFrom<Column>(...ARRAY_NAMES)),
            fc.nat(ROWS - 1),
          )
          .chain(([column, id]) => formOf(column, id)),
      },
      { weight: 1, arbitrary: refusal },
    );
    await fc.assert(
      fc.asyncProperty(forms, async ({ sql, points }) => {
        reach.beginHistory();
        const code = await pair.compare(sql);
        if (points.length === 0) expect(code, sql).toBe("42883");
        else expect(code, sql).toBeNull();
        if (code !== null) reach.reach(`refused ${code}`);
        for (const point of points) reach.reach(point);
      }),
      { seed, numRuns: 2000 },
    );
    reach.assertReached();
  },
  240_000,
);

it.each(["last_null", "last_value"])(
  "over a full batch and then one row (%s)",
  async (last) => {
    const at = String(FULL_THEN_ONE - 1);
    await pair.run("DELETE FROM big");
    await pair.run(`INSERT INTO big SELECT g,
        ('{"a": ' || g % 7 || CASE WHEN g % 2 = 0 THEN '.0' ELSE '' END || ', "b": "x"}')::jsonb,
        ARRAY[g % 5, NULL], ARRAY[1.50, g % 3], ARRAY['a' || g % 3]
      FROM generate_series(0, ${at}) AS s(g)`);
    if (last === "last_null")
      await pair.run(`UPDATE big SET doc = NULL, i = NULL, m = NULL, t = NULL WHERE id = ${at}`);
    await pair.store();
    const constants = {
      doc: `'{"a": 1, "b": "x"}'::jsonb`,
      i: "ARRAY[1, NULL]",
      m: "ARRAY[1.5, 1]::numeric[]",
      t: "ARRAY['a1']",
    };
    for (const [name, constant] of Object.entries(constants)) {
      for (const sql of [
        `${name} = ${constant}`,
        `${name} < ${constant}`,
        `${name} IS DISTINCT FROM ${constant}`,
        `${name} IN (${constant}, NULL)`,
        `GREATEST(${name}, ${constant}) = ${constant}`,
      ])
        await pair.compare(`SELECT id, ${sql} AS v FROM big ORDER BY id`);
      await pair.compare(
        `SELECT min(id) AS a, count(*) AS n FROM big GROUP BY ${name} ORDER BY min(id)`,
      );
      await pair.compare(`SELECT count(DISTINCT ${name}) AS n FROM big`);
    }
  },
  60_000,
);

it("compares with parameters and with constants of an unknown type", async () => {
  await pair.run("DELETE FROM d");
  await pair.run(`INSERT INTO d (id, doc, i, t) VALUES
    (1, '{"a": 1.0}', ARRAY[1, 2], ARRAY['a']), (2, '"x"', '{}', ARRAY['b', NULL]), (3, NULL, NULL, NULL)`);
  for (const [sql, params] of [
    [`SELECT id, doc = '{"a": 1}' AS v, i = '{1,2}' AS w, t = '{a}' AS x FROM d ORDER BY id`, []],
    ["SELECT id FROM d WHERE doc = $1 ORDER BY id", ['{"a": 1.00}']],
    [
      "SELECT id FROM d WHERE doc = $1::jsonb OR doc IS NOT DISTINCT FROM $2 ORDER BY id",
      ['"x"', null],
    ],
    ["SELECT id FROM d WHERE doc IN ($1, $2) ORDER BY id", ['"x"', '{"a":1}']],
    ["SELECT id FROM d WHERE doc = $1", ["{"]],
    ["SELECT id FROM d WHERE doc = '{'", []],
  ] as const)
    await pair.compare(sql, params);
});

it("tells documents apart at any depth and length", async () => {
  const long = "é".repeat(70_000);
  const deep = (inner: string) => `${"[".repeat(400)}${inner}${"]".repeat(400)}`;
  await pair.run("DELETE FROM d");
  await pair.run(`INSERT INTO d (id, doc, doc2) VALUES
    (1, '{"k": "${long}", "n": 1.0}', '{"n": 1, "k": "${long}"}'),
    (2, '{"k": "${long}a"}', '{"k": "${long}b"}'),
    (3, '${deep("1.0")}', '${deep("1")}'), (4, '${deep("1")}', '${deep("10")}')`);
  for (const sql of [
    "SELECT id, doc = doc2 AS e, doc < doc2 AS l FROM d ORDER BY id",
    "SELECT min(id) AS a, count(*) AS n FROM d GROUP BY doc ORDER BY min(id)",
    "SELECT a.id AS a, b.id AS b FROM d a JOIN d b ON a.doc = b.doc2 ORDER BY 1, 2",
  ])
    await pair.compare(sql);
});
