/**
 * The set-returning JSON functions in FROM over generated documents, against PGlite: rows and
 * their order, NULLs, column names, types and SQLSTATEs, beside constants, parameters and the
 * columns of the sources to the left.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { createReach, JSON_ROWS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";
import { resultCell } from "../owner/result.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";

const KEYS = ["a", "b", "bb", "", "é", 'q"\\', "😀", "line\n"];
const SCALARS = ["0", "1", "1.50", "-1", "1e2", "true", "false", "null", "null"];
const quote = (text: string): string => `'${text.replaceAll("'", "''")}'`;
const spelled = fc
  .constantFrom(...KEYS)
  .map((key) => (key === "é" ? '"\\u00e9"' : JSON.stringify(key)));
const space = fc.constantFrom("", "", " ", "\n ");
const value: fc.Arbitrary<string> = fc.letrec<{ value: string }>((tie) => ({
  value: fc.oneof(
    { maxDepth: 2, withCrossShrink: true },
    fc.oneof(fc.constantFrom(...SCALARS), spelled),
    fc.array(tie("value"), { maxLength: 3 }).map((items) => `[${items.join(", ")}]`),
    fc
      .array(fc.tuple(spelled, tie("value")), { maxLength: 3 })
      .map((items) => `{${items.map(([key, item]) => `${key}:${item}`).join(",")}}`),
  ),
})).value;
const array = fc
  .tuple(space, fc.array(value, { maxLength: 5 }))
  .map(([gap, items]) => `${gap}[${items.join(`${gap},`)}${gap}]`);
const object = fc
  .tuple(space, fc.array(fc.tuple(spelled, value), { maxLength: 5 }))
  .map(([gap, items]) => `{${gap}${items.map(([key, item]) => `${key}${gap}:${item}`).join(",")}}`);
const nullable = (text: fc.Arbitrary<string>): fc.Arbitrary<string> =>
  fc.oneof({ weight: 6, arbitrary: text }, { weight: 1, arbitrary: fc.constant("NULL") });
/** `list` and `items` hold arrays, `map` and `fields` objects, `mixed` anything. */
const row = fc.tuple(
  nullable(array.map(quote)),
  nullable(array.map(quote)),
  nullable(object.map(quote)),
  nullable(object.map(quote)),
  nullable(value.map(quote)),
  nullable(fc.constantFrom(...KEYS).map(quote)),
);

const NAMES = ["array_elements", "array_elements_text", "each", "each_text", "object_keys"];
const SHAPES = [
  "constant",
  "parameter",
  "lateral",
  "left",
  "on",
  "chain",
  "group",
  "limit",
  "count",
  "derived",
  "subquery",
  "after a join",
] as const;
const query = fc.record({
  type: fc.constantFrom("json", "jsonb"),
  name: fc.constantFrom(...NAMES),
  shape: fc.constantFrom(...SHAPES, "lateral", "lateral", "subquery", "subquery"),
  ordinality: fc.boolean(),
  renamed: fc.boolean(),
  wrong: fc.integer({ min: 0, max: 7 }).map((n) => n === 0),
  list: array,
  map: object,
  id: fc.nat(29),
  lateral: fc.boolean(),
});

const ROWS = 30;
let pair: PostgresPair;
beforeAll(async () => {
  pair = await PostgresPair.open(16);
  for (const table of ["d", "big"])
    await pair.run(
      `CREATE TABLE ${table}(id INT PRIMARY KEY, list JSONB, items JSON, map JSONB, fields JSON, mixed JSONB, t TEXT)`,
    );
}, 60_000);
afterAll(() => pair.close());

const seeds = seedsFor("next-json-rows", [0x7e01, 0x7e02, 0x7e03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated documents (seed %i)",
  async (seed) => {
    const reach = createReach<string>("json rows", JSON_ROWS_REACH);
    await pair.run("DELETE FROM d");
    const rows = fc.sample(row, { seed, numRuns: ROWS });
    await pair.run(
      `INSERT INTO d VALUES ${rows.map((values, id) => `(${String(id)}, ${values.join(", ")})`).join(", ")}`,
    );
    if (seed % 2 === 1) await pair.store();
    await fc.assert(
      fc.asyncProperty(query, async (q) => {
        reach.beginHistory();
        const { shape } = q;
        const elements = q.name.startsWith("array");
        const names = q.name.startsWith("each") ? ["key", "value"] : elements ? ["value"] : ["x"];
        const columns = q.renamed ? names.map((_, index) => `c${String(index)}`) : names;
        if (q.ordinality) columns.push(q.renamed ? "o" : "ordinality");
        // Without its own ORDER BY a statement reads one document, so the rows keep its order.
        const own = columns.map((column) => `x.${column}`).join(", ");
        const order = ["d.id", ...columns.map((column) => `x.${column}::text COLLATE "C"`)].join(
          ", ",
        );
        const constant = elements === !q.wrong ? q.list : q.map;
        const stored =
          q.type === "jsonb" ? (elements ? "list" : "map") : elements ? "items" : "fields";
        const column = `d.${q.wrong && q.type === "jsonb" ? "mixed" : q.wrong ? (elements ? "fields" : "items") : stored}`;
        const call = (document: string): string =>
          `${q.type}_${q.name}(${document})${q.ordinality ? " WITH ORDINALITY" : ""} AS x${q.renamed ? `(${columns.join(", ")})` : ""}`;
        const beside = `${q.lateral ? "LATERAL " : ""}${call(column)}`;
        const one = `d.id = ${String(q.id)}`;
        const last = columns.at(-1) ?? "";
        const statement = {
          constant: `SELECT * FROM ${call(quote(constant))}`,
          parameter: `SELECT * FROM ${call("$1")}`,
          lateral: `SELECT d.id, d.t, d.map, ${own} FROM d, ${beside} WHERE ${one}`,
          left: `SELECT d.id, d.t, x.* FROM d LEFT JOIN ${beside} ON TRUE ORDER BY ${order}`,
          on: `SELECT d.id, ${own} FROM d JOIN ${beside} ON x.${columns[0] ?? ""}::text > 'a' COLLATE "C" ORDER BY ${order}`,
          chain: `SELECT d.id, ${own}, y.value FROM d CROSS JOIN ${beside}, jsonb_array_elements(CASE WHEN x.${last} IS NOT NULL THEN d.list END) AS y WHERE ${one}`,
          group: `SELECT x.${last}::text AS v, count(*), min(d.id) FROM d, ${beside} GROUP BY x.${last}::text ORDER BY x.${last}::text COLLATE "C"`,
          limit: `SELECT ${own} FROM d CROSS JOIN ${beside} WHERE ${one} LIMIT 2 OFFSET 1`,
          count: `SELECT count(*) FROM d, ${beside}`,
          derived: `SELECT q.id, upper(q.v) AS v FROM (SELECT d.id, x.${last}::text AS v FROM d, ${beside}) AS q WHERE q.v IS NOT NULL ORDER BY q.id, q.v COLLATE "C"`,
          subquery: `SELECT * FROM ${call(`(SELECT ${column} FROM d WHERE ${one})`)}`,
          "after a join": `SELECT d.id, e.id AS e, ${own} FROM d LEFT JOIN d AS e ON e.id = d.id + 1 LEFT JOIN ${call(column.replace("d.", "e."))} ON TRUE ORDER BY ${order}`,
        }[shape];
        const code = await pair.compare(statement, shape === "parameter" ? [constant] : []);
        reach.reach(shape);
        if (q.ordinality) reach.reach("ordinality");
        if (q.renamed) reach.reach("column names");
        const fn = `${q.type}_${q.name}`;
        if (code !== null) reach.reach(`${fn} ${code}`);
        else if (shape === "left") {
          const { rows: found } = await pair.postgres(statement);
          if ((found as unknown[][]).some((cells) => cells.slice(2).every((cell) => cell === null)))
            reach.reach("left without a match");
        } else if (shape === "lateral" || shape === "subquery") {
          const { rows: found } = await pair.postgres(statement);
          reach.reach(`${fn} ${(found as unknown[]).length === 0 ? "no rows" : "rows"}`);
        }
      }),
      { seed, numRuns: 900 },
    );
    reach.assertReached();
  },
  180_000,
);

/** The last row is a batch of its own after a full one: its NULLs must stay NULL. */
it.each(["last_null", "last_value"])(
  "over a full batch and then one row (%s)",
  async (last) => {
    const at = String(FULL_THEN_ONE - 1);
    await pair.run("DELETE FROM big");
    await pair.run(`INSERT INTO big SELECT g, jsonb_build_array(g, 'k' || g % 5, NULL), json_build_array(g % 3, 'x"'),
      jsonb_build_object('a', g, 'b', NULL), json_build_object('a', g, 'q"', 'é'), '1'::jsonb, CASE WHEN g % 3 > 0 THEN 't' || g END
      FROM generate_series(0, ${at}) AS s(g)`);
    if (last === "last_null")
      await pair.run(
        `UPDATE big SET list = NULL, items = NULL, map = NULL, fields = NULL, t = NULL WHERE id = ${at}`,
      );
    await pair.store();
    for (const [name, column] of [
      ["jsonb_array_elements", "list"],
      ["jsonb_array_elements_text", "list"],
      ["json_array_elements_text", "items"],
      ["jsonb_each_text", "map"],
      ["json_each", "fields"],
      ["json_object_keys", "fields"],
    ])
      await pair.compare(
        `SELECT p.id, p.t, x.* FROM big AS p LEFT JOIN ${name ?? ""}(p.${column ?? ""}) WITH ORDINALITY AS x ON TRUE ORDER BY p.id, x.ordinality`,
      );
  },
  60_000,
);

/** What the generator does not write: names, refusals, and where the function may stand. */
it.each([
  ["SELECT x FROM jsonb_array_elements_text('[1]') AS x", null],
  ["SELECT upper(x) AS u FROM jsonb_array_elements_text('[\"a\"]') AS x WHERE x = 'a'", null],
  ["SELECT jsonb_array_elements_text FROM jsonb_array_elements_text('[1]')", null],
  ["SELECT value FROM json_array_elements_text('[1]')", null],
  ["SELECT list FROM jsonb_array_elements_text('[1]') AS x, d WHERE d.id = 1", null],
  ["SELECT d.id, x FROM d JOIN jsonb_object_keys(map) AS x ON x = 'a' ORDER BY d.id", null],
  [
    `SELECT v FROM jsonb_array_elements_text('["1", "a"]') AS v WHERE EXISTS (SELECT 1 FROM d WHERE d.id::text = v)`,
    null,
  ],
  // A column of the outer query comes before the row of a source of the same name.
  [
    "SELECT d.id FROM d WHERE d.id < 3 AND EXISTS (SELECT 1 FROM jsonb_array_elements_text('[1]') AS id WHERE id = 1) ORDER BY 1",
    null,
  ],
  ["SELECT * FROM jsonb_array_elements(NULL) AS x", null],
  ["SELECT * FROM jsonb_array_elements('[1') AS x", "22P02"],
  ["SELECT * FROM jsonb_array_elements(1) AS x", "42883"],
  ["SELECT * FROM jsonb_array_elements('[1]', '[2]') AS x", "42883"],
  ["SELECT * FROM jsonb_array_elements() AS x", "42883"],
  ["SELECT * FROM d, jsonb_array_elements(d.items) AS x", "42883"],
  ["SELECT * FROM d, json_array_elements(d.list) AS x", "42883"],
  ["SELECT * FROM jsonb_array_elements(d.list) AS x, d", "42P01"],
  ["SELECT * FROM jsonb_array_elements(list) AS x, d", "42703"],
  ["SELECT x.y FROM jsonb_array_elements('[1]') AS x", "42703"],
  ["SELECT * FROM jsonb_array_elements('[1]') AS x(a, b)", "42P10"],
  ["SELECT 1 AS v FROM d RIGHT JOIN jsonb_array_elements(d.list) AS x ON TRUE", "42P10"],
  ["SELECT 1 AS v FROM d FULL JOIN jsonb_array_elements(d.list) AS x ON TRUE", "42P10"],
  ["SELECT 1 AS v FROM d, jsonb_array_elements(d.list) AS x JOIN d AS e ON e.id = d.id", "42P01"],
  ["SELECT 1 AS v FROM jsonb_array_elements(to_jsonb(count(*))) AS x", "42803"],
  ["SELECT 1 AS v FROM jsonb_array_elements(to_jsonb(row_number() OVER ())) AS x", "42P20"],
  ["SELECT value FROM json_array_elements_text('[\"\\u0000\"]')", "22P05"],
])("%s", async (sql, code) => {
  expect(await pair.compare(sql)).toBe(code);
});

it.each([
  "SELECT id FROM d WHERE EXISTS (SELECT 1 FROM jsonb_array_elements_text(d.list) AS x WHERE x = 'a')",
  "SELECT id, (SELECT count(*) FROM jsonb_object_keys(map)) AS n FROM d",
  "SELECT id FROM d WHERE EXISTS (SELECT 1 FROM d AS e, jsonb_array_elements(d.list) AS x WHERE e.id = d.id)",
  "SELECT d.id, q.n FROM d, LATERAL (SELECT count(*) AS n FROM jsonb_array_elements(d.list)) AS q",
  "SELECT d.id, x FROM d LEFT JOIN jsonb_array_elements_text(d.list) AS x ON x = 'a'",
])("refuses by name what it does not support: %s", async (sql) => {
  expect((await pair.engine(sql)).error).toBe("0A000");
});

it("streams large documents under the memory cap", async () => {
  const backend = new MemoryBackend();
  const loader = await MinnowDatabase.open({ backend });
  await loader.execute("CREATE TABLE l(id INT PRIMARY KEY, t TEXT, doc JSONB)");
  // Many small members beside a text of 1 KB, 200 MB in all; then members of a megabyte, one of them escaped, beside a long column.
  const many = Array.from({ length: 200_000 }, (_, index) => `"member ${String(index)}"`);
  const long = [`"${"x".repeat(1 << 20)}"`, "1", `"${"y\\n".repeat(400_000)}"`];
  await loader.execute("INSERT INTO l VALUES (1, $1, $2)", [
    "t".repeat(1000),
    `[${many.join(",")}]`,
  ]);
  await loader.execute("INSERT INTO l VALUES (2, $1, $2)", [
    "t".repeat(300_000),
    `[${long.join(",")}]`,
  ]);
  await loader.close();
  const db = await MinnowDatabase.open({ backend, memoryLimitBytes: 64 << 20 });
  const cells = async (sql: string): Promise<unknown[][]> => {
    const result = await db.query(sql);
    return Array.from({ length: result.rowCount }, (_, at) =>
      result.columns.map((_column, index) => resultCell(result, at, index)),
    );
  };
  try {
    expect(
      await cells(
        "SELECT l.id, count(*), sum(length(x)), max(length(l.t)) FROM l, jsonb_array_elements_text(l.doc) AS x GROUP BY l.id ORDER BY l.id",
      ),
    ).toEqual([
      [1, 200_000, many.join("").length - 2 * many.length, 1000],
      [2, 3, (1 << 20) + 1 + 800_000, 300_000],
    ]);
    expect(
      await cells(
        "SELECT x.o, length(x.v), length(l.t) FROM l, jsonb_array_elements_text(l.doc) WITH ORDINALITY AS x(v, o) WHERE l.id = 2",
      ),
    ).toEqual([
      [1n, 1 << 20, 300_000],
      [2n, 1, 300_000],
      [3n, 800_000, 300_000],
    ]);
    expect(
      await cells("SELECT x FROM l, jsonb_array_elements_text(l.doc) AS x WHERE l.id = 1 LIMIT 2"),
    ).toEqual([["member 0"], ["member 1"]]);
  } finally {
    await db.close();
  }
}, 60_000);
