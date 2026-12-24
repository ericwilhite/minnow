/**
 * The JSON operators `@> <@ ? ?| ?& #> #>> || -` and jsonb_set, json[b]_typeof and
 * json[b]_array_length over generated documents, against PGlite: values, NULLs, types, SQLSTATEs.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { createReach, JSONB_FUNCTIONS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { FilterOperator, ProjectOperator } from "../exec/filter.js";
import { observeJsonbArrayHashForTest } from "../exec/kernels/json-inspect.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { ensureRowExpressionHost } from "../exec/row-expr-host.js";
import { Slice } from "../exec/slices.js";
import { Governor } from "../memory/governor.js";
import { taskClock } from "../task.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import { FULL_THEN_ONE, PostgresPair } from "./postgres-pair.test-support.js";
import { StorageCore } from "./storage-core.js";

const KEYS = ["a", "b", "bb", "", "0", "-1", "é", "\u0001", 'q"\\', "😀", "zz"];
const NUMBERS = ["0", "1", "1.0", "1.50", "-1", "1e2", "0.000", "12345678901234567890.10"];
const WORDS = ["true", "false", "null"];
const quote = (text: string): string => `'${text.replaceAll("'", "''")}'`;
/** A key as JSON writes it, sometimes escaped where it need not be. */
const spelled = fc
  .tuple(fc.constantFrom(...KEYS), fc.boolean())
  .map(([key, escaped]) =>
    escaped && key === "a"
      ? '"\\u0061"'
      : escaped && key === "é"
        ? '"\\u00e9"'
        : JSON.stringify(key),
  );
const space = fc.constantFrom("", "", " ", "\n ");

/** JSON text, with spaces, duplicate keys and unequal spellings of equal values. */
const { document } = fc.letrec<{ document: string; scalar: string }>((tie) => ({
  scalar: fc.oneof(fc.constantFrom(...NUMBERS, ...WORDS), spelled),
  document: fc.oneof(
    { maxDepth: 3, withCrossShrink: true },
    tie("scalar"),
    fc
      .tuple(space, fc.array(tie("document"), { maxLength: 4 }))
      .map(([gap, items]) => `${gap}[${items.join(`${gap},`)}${gap}]`),
    fc
      .tuple(space, fc.array(fc.tuple(spelled, tie("document")), { maxLength: 4 }))
      .map(([gap, items]) => `{${gap}${items.map(([k, v]) => `${k}${gap}:${v}`).join(`,${gap}`)}}`),
  ),
}));
/** Mostly containers: PostgreSQL refuses a scalar in half of these functions. */
const anyDocument = fc.oneof(
  { weight: 5, arbitrary: document.filter((text) => /^\s*[[{]/u.test(text)) },
  { weight: 1, arbitrary: document },
);
const element = fc.oneof(
  { weight: 9, arbitrary: fc.constantFrom(...KEYS, "1", " 1", "+0", "-2", "1x", "99999999999") },
  { weight: 1, arbitrary: fc.constant(null) },
);
const list = fc
  .array(element, { maxLength: 3 })
  .map((items) =>
    items.length === 0
      ? "'{}'::text[]"
      : `ARRAY[${items.map((item) => (item === null ? "NULL" : quote(item))).join(", ")}]::text[]`,
  );
const nullable = (value: fc.Arbitrary<string>): fc.Arbitrary<string> =>
  fc.oneof({ weight: 9, arbitrary: value }, { weight: 1, arbitrary: fc.constant("NULL") });
const row = fc.tuple(
  nullable(anyDocument.map((text) => quote(text))),
  nullable(anyDocument.map((text) => quote(text))),
  nullable(anyDocument.map((text) => quote(text))),
  nullable(fc.constantFrom(...KEYS).map(quote)),
  nullable(list),
  nullable(fc.integer({ min: -4, max: 4 }).map(String)),
);

/** `$d` is a constant document, `$l` a constant list, `$k` a constant key. */
const FORMS = {
  "@>": ["a @> b", "a @> $d::jsonb", "$d::jsonb @> a", "a @> (a -> k)", "a @> $d"],
  "<@": ["a <@ b", "b <@ $d"],
  "?": ["a ? k", "a ? $k", "a -> 'a' ? k"],
  "?|": ["a ?| p", "a ?| $l"],
  "?&": ["a ?& p", "a ?& $l"],
  "#>": ["a #> p", "a #> $l", "r #> p", "r #> $l"],
  "#>>": ["a #>> p", "a #>> $l", "r #>> p", "r #>> $l"],
  "||": ["a || b", "a || $d", "$d || a", "a || b || a", "a || NULL"],
  "- key": ["a - k", "a - $k", "(a || b) - k"],
  "- position": ["a - n", "a - 0", "a - (-1)"],
  "- keys": ["a - p", "a - $l"],
  jsonb_set: [
    "jsonb_set(a, p, b)",
    "jsonb_set(a, p, b, false)",
    "jsonb_set(a, $l, $d)",
    "jsonb_set(a, $l, $d, n > 0)",
    "jsonb_set(a, ARRAY[k], b, true)",
  ],
  "jsonb_set at an end": [
    "jsonb_set(a, '{-9}', b)",
    "jsonb_set(a, '{9}', b)",
    "jsonb_set(a, ARRAY[coalesce(n, 1)::text], b)",
  ],
  typeof: ["jsonb_typeof(a)", "json_typeof(r)", "jsonb_typeof(a -> k)", "jsonb_typeof(a #> p)"],
  array_length: ["jsonb_array_length(a)", "json_array_length(r)", "jsonb_array_length(a || b)"],
} as const;
type Form = keyof typeof FORMS;
const form = fc
  .constantFrom(...(Object.keys(FORMS) as Form[]))
  .chain((name) => fc.constantFrom<string>(...FORMS[name]).map((sql) => ({ name, sql })));

const ROWS = 40;
let pair: PostgresPair;
beforeAll(async () => {
  pair = await PostgresPair.open(16);
  await pair.run(
    "CREATE TABLE d(id INT PRIMARY KEY, a JSONB, b JSONB, r JSON, k TEXT, p TEXT[], n INT)",
  );
  await pair.run(
    "CREATE TABLE big(id INT PRIMARY KEY, a JSONB, b JSONB, r JSON, k TEXT, p TEXT[], n INT)",
  );
}, 60_000);
afterAll(() => pair.close());

const seeds = seedsFor("next-jsonb-functions", [0x7d01, 0x7d02, 0x7d03]);
it.each(seeds)(
  "agrees with PostgreSQL over generated documents (seed %i)",
  async (seed) => {
    const reach = createReach<string>("jsonb functions", JSONB_FUNCTIONS_REACH);
    await pair.run("DELETE FROM d");
    const rows = fc.sample(row, { seed, numRuns: ROWS });
    await pair.run(
      `INSERT INTO d VALUES ${rows.map((values, id) => `(${String(id)}, ${values.join(", ")})`).join(", ")}`,
    );
    if (seed % 2 === 1) await pair.store();
    await fc.assert(
      fc.asyncProperty(
        form,
        anyDocument,
        list,
        fc.constantFrom(...KEYS),
        fc.constantFrom("row", "row", "row", "row", "row", "table", "filter", "text", "case"),
        fc.nat(ROWS - 1),
        async ({ name, sql }, constant, items, key, shape, id) => {
          reach.beginHistory();
          const value = sql
            .replaceAll("$d", () => quote(constant))
            .replaceAll("$l", () => items)
            .replaceAll("$k", () => quote(key));
          const statement =
            shape === "row"
              ? `SELECT ${value} AS v FROM d WHERE id = ${String(id)}`
              : shape === "table"
                ? `SELECT id, ${value} AS v FROM d ORDER BY id`
                : shape === "filter"
                  ? `SELECT id FROM d WHERE (${value})::text <> 'false' ORDER BY id`
                  : shape === "text"
                    ? `SELECT id, (${value})::text || '!' AS v FROM d WHERE id % 7 = ${String(id % 7)} ORDER BY id`
                    : `SELECT id, CASE WHEN n > 0 THEN (${value})::text ELSE k END AS v FROM d WHERE id <= ${String(id)} ORDER BY id`;
          const code = await pair.compare(statement);
          reach.reach(shape);
          if (code !== null) reach.reach(`${name} ${code}`);
          else if (shape === "row") {
            const [cells] = (await pair.postgres(statement)).rows as unknown[][];
            reach.reach(`${name} ${cells?.[0] === null ? "null" : "value"}`);
          }
        },
      ),
      { seed, numRuns: 700 },
    );
    reach.assertReached();
  },
  180_000,
);

/** Each form's result over a full batch and then one row of its own: NULL there, or a value. */
it.each(["last_null", "last_value"])(
  "over a full batch and then one row (%s)",
  async (last) => {
    const at = String(FULL_THEN_ONE - 1);
    await pair.run("DELETE FROM big");
    await pair.run(`INSERT INTO big SELECT g, jsonb_build_object('a', g, 'k' || g % 5, '[1, "a"]'::jsonb),
      jsonb_build_object('b', g % 3), json_build_object('a', json_build_array(g, 'x"')), 'k' || g % 7,
      ARRAY['a', '0'], g % 4 FROM generate_series(0, ${at}) AS s(g)`);
    if (last === "last_null")
      await pair.run(
        `UPDATE big SET a = NULL, b = NULL, r = NULL, k = NULL, p = NULL, n = NULL WHERE id = ${at}`,
      );
    await pair.store();
    for (const sql of [
      "a @> b",
      "a <@ b",
      "a ? k",
      "a ?| p",
      "a ?& p",
      "a #> p",
      "r #> p",
      "r #>> p",
      "a #>> ARRAY[k, '1']",
      "a || b",
      "a - k",
      "(a -> 'k1') - n",
      "a - p",
      "jsonb_set(a, ARRAY[k], b)",
      "jsonb_typeof(a)",
      "json_typeof(r)",
      "jsonb_array_length(a -> 'k1')",
      "json_array_length(r -> 'a')",
    ])
      await pair.compare(`SELECT id, ${sql} AS v FROM big ORDER BY id`);
  },
  60_000,
);

/** Fixed texts the generator does not write. */
it.each([
  [`SELECT '{"a": "\\u0000"}'::json #> '{b}' AS v`, "22P05"],
  [`SELECT json_typeof('{"a": "\\u0000"}'::json) AS v`, null],
  [
    `SELECT '  "a\\n"  '::json #> '{}' AS v, ' [1] '::json #>> '{}' AS w, ' null'::json #>> '{}' AS x`,
    null,
  ],
  [`SELECT '{"a":{"b":1},"a":{"c":2}}'::json #> '{a,b}' AS v`, null],
  [`SELECT jsonb_set('{"a":1}', '{{a},{b}}', '2') AS v`, "2202E"],
  [`SELECT '{"a":1}'::jsonb - '{{a},{b}}'::text[] AS v`, "2202E"],
  [`SELECT '{"a":1}'::jsonb #> '{{a},{b}}'::text[] AS v`, null],
  [`SELECT jsonb_set('[]', '{0}', '1', false) AS v, jsonb_set('[]', '{x}', '1', false) AS w`, null],
  [`SELECT jsonb_set('[1]', '{x}', '1', false) AS v`, "22P02"],
  [`SELECT '{"a":1}' ? 'a' AS v`, null],
  [`SELECT '{"a":1}' @> '{}' AS v`, "42725"],
  [`SELECT '{"a":1}' #> '{a}' AS v`, "42725"],
  [`SELECT r @> r AS v FROM d`, "42883"],
  [`SELECT r ? 'a' AS v FROM d`, "42883"],
  [`SELECT a #> k AS v FROM d`, "42883"],
  [`SELECT a - 1.5 AS v FROM d`, "42883"],
  [`SELECT jsonb_set(a, '{a}') AS v FROM d`, "42883"],
  [`SELECT jsonb_typeof(k) AS v FROM d`, "42883"],
  [`SELECT json_typeof(a) AS v FROM d`, "42883"],
  [`SELECT ('{"a":1,"b":2}'::jsonb || '{"a":3}') - 'b' AS v, 1 + 1 || '{}'::text AS w`, null],
  [`SELECT '{"a":1}'::jsonb || '{"a":3}' - 'b' AS v`, "42725"],
  [`SELECT NOT '{"a":1}'::jsonb ? 'b' AS v, '{"a":1}'::jsonb ->> 'a' = '1' AS w`, null],
  // Escaped JSONB keys sort by decoded UTF-8 length and bytes, not raw escaped byte length.
  [`SELECT '{"\\u0001": 1, "ab": 2}'::jsonb @> '{"ab": 2}'::jsonb AS v`, null],
  [`SELECT '{"z\\"": 1, "aaa": 2}'::jsonb @> '{"aaa": 2}'::jsonb AS v`, null],
  [`SELECT '{"\\u0001": 1, "ab": 2}'::jsonb @> '{"\\u0001": 1}'::jsonb AS v`, null],
  [`SELECT '{"ab": 2}'::jsonb @> '{"\\u0001": 1}'::jsonb AS v`, null],
])("%s", async (sql, code) => {
  expect(await pair.compare(sql)).toBe(code);
});

it("compares escaped JSONB keys by decoded order in both constant and dynamic @>", async () => {
  await pair.run("DROP TABLE IF EXISTS esc_j");
  await pair.run("CREATE TABLE esc_j (id INT PRIMARY KEY, a JSONB, b JSONB)");
  await pair.run(`INSERT INTO esc_j VALUES
    (1, '{"\\u0001": 1, "ab": 2}', '{"ab": 2}'),
    (2, '{"z\\"": 1, "aaa": 2}', '{"aaa": 2}'),
    (3, '{"\\u0001": 1, "ab": 2}', '{"\\u0001": 1}'),
    (4, '{"ab": 2}', '{"\\u0001": 1}'),
    (5, '{"a\\nb": 1, "aaaa": 2}', '{"aaaa": 2}')`);
  try {
    await pair.compare(
      `SELECT id, a @> '{"ab": 2}'::jsonb AS c1, a @> '{"aaa": 2}'::jsonb AS c2, a @> '{"\\u0001": 1}'::jsonb AS c3, a @> b AS dyn FROM esc_j ORDER BY id`,
    );
  } finally {
    await pair.run("DROP TABLE IF EXISTS esc_j");
  }
});

it("tells the key operator from a placeholder", async () => {
  const doc = `'{"a": 1, "b": 2}'::jsonb`;
  // The driver of the oracle writes `$1`; the engine reads both spellings.
  for (const [spelling, numbered] of [
    [`${doc} ? ?`, `${doc} ? $1`],
    [`? || 'x' = 'ax' AND ${doc} ? 'b'`, `$1 || 'x' = 'ax' AND ${doc} ? 'b'`],
    [`?||'x' = 'ax'`, `$1||'x' = 'ax'`],
    [`(${doc} ? 'a') AND ? = 'a'`, `(${doc} ? 'a') AND $1 = 'a'`],
  ]) {
    const expected = await pair.postgres(`SELECT ${numbered ?? ""} AS v`, ["a"]);
    expect(expected.rows).toEqual([["t"]]);
    expect(await pair.engine(`SELECT ${spelling ?? ""} AS v`, ["a"])).toEqual(expected);
  }
});

it("refuses containment of arrays by name", async () => {
  expect((await pair.engine("SELECT ARRAY[1, 2] @> ARRAY[1] AS v")).error).toBe("0A000");
});

it("matches PostgreSQL on constant-pattern @> with key order, escapes, numbers, arrays, and deep nesting", async () => {
  await pair.run("DROP TABLE IF EXISTS cdocs");
  await pair.run("CREATE TABLE cdocs (id INT PRIMARY KEY, a JSONB)");
  const deep = (depth: number, leaf: string) =>
    `${'{"x":'.repeat(depth)}${leaf}${"}".repeat(depth)}`;
  const rows = [
    `(1, '{"a":1,"k":"k3","m":"mid","z":9,"extra":"v"}'::jsonb)`,
    `(2, '{"a":1,"b":"no","m":"mid"}'::jsonb)`,
    `(3, '{"\\u0001":1,"aa":2,"q\\"\\\\":3,"😀":4}'::jsonb)`,
    `(4, '{"n":1.50,"nested":{"p":true,"q":[1,2,3]}}'::jsonb)`,
    `(5, '[1, 1.50, "k3", {"k":"k3"}, null, false]'::jsonb)`,
    `(6, '{}'::jsonb)`,
    `(7, NULL)`,
    `(8, '${deep(70, "1")}'::jsonb)`,
  ];
  await pair.run(`INSERT INTO cdocs VALUES ${rows.join(", ")}`);
  for (const rhs of [
    `'{"k":"k3"}'`,
    `'{"a":1,"k":"k3"}'`,
    `'{"b":"no"}'`,
    `'{"aa":2}'`,
    `'{"\\u0001":1,"aa":2}'`,
    `'{"q\\"\\\\":3}'`,
    `'{"😀":4}'`,
    `'{"n":1.5}'`,
    `'{"nested":{"p":true,"q":[2]}}'`,
    `'1.5'`,
    `'"k3"'`,
    `'{}'`,
    `'${deep(70, "1")}'`,
    `'${deep(70, "2")}'`,
  ]) {
    expect(
      await pair.compare(`SELECT id, a @> ${rhs}::jsonb AS v FROM cdocs ORDER BY id`),
      rhs,
    ).toBeNull();
    expect(
      await pair.compare(`SELECT id FROM cdocs WHERE a @> ${rhs}::jsonb ORDER BY id`),
      rhs,
    ).toBeNull();
  }
});

it("matches PostgreSQL on large array @> (duplicates, numeric equality, nesting, top-level scalar) in linear time", async () => {
  await pair.run("DROP TABLE IF EXISTS arr_j");
  await pair.run("CREATE TABLE arr_j (id INT PRIMARY KEY, a JSONB, b JSONB)");
  const elems = Array.from({ length: 120 }, (_, i) =>
    i % 10 === 0 ? `${String(i)}.00` : i % 10 === 1 ? `"s${String(i)}"` : String(i),
  );
  const full = `[${elems.join(",")}, {"nested":{"k":1}}, [10, 20.0], true, false, null, -0.0]`;
  const subMatch = `[${Array.from({ length: 40 }, (_, i) => (i % 2 === 0 ? String(i * 3) : `${String(i * 3)}.0`)).join(",")}, 0, 0.0, "s1", "s1", {"nested":{"k":1.0}}, [10.0]]`;
  const subMiss = `[${Array.from({ length: 40 }, (_, i) => String(i * 2)).join(",")}, 9999]`;
  const subNestedMiss = `[1, 2, 3, 4, 5, 6, 7, 8, {"nested":{"k":2}}]`;
  await pair.run(`INSERT INTO arr_j VALUES
    (1, '${full}'::jsonb, '${subMatch}'::jsonb),
    (2, '${full}'::jsonb, '${subMiss}'::jsonb),
    (3, '${full}'::jsonb, '${subNestedMiss}'::jsonb),
    (4, '${full}'::jsonb, '10.0'::jsonb),
    (5, '${full}'::jsonb, '9999'::jsonb),
    (6, '${full}'::jsonb, '${full}'::jsonb),
    (7, '[1, 1.0, 1.00, 2, 2, 3, 4, 5, 6, 7, 8, 9]'::jsonb, '[1, 1, 1.0, 2, 2, 3, 4, 5, 6, 7, 8, 9]'::jsonb),
    (8, '[1, 1.0, 1.00, 1, 1, 1, 1, 1, 1, 1]'::jsonb, '[1, 1, 2, 3, 4, 5, 6, 7, 8, 9]'::jsonb),
    (9, NULL, '${subMatch}'::jsonb),
    (10, '${full}'::jsonb, NULL)`);
  try {
    expect(await pair.compare("SELECT id, a @> b AS v FROM arr_j ORDER BY id")).toBeNull();
    expect(
      await pair.compare(`SELECT id, a @> '${subMatch}'::jsonb AS v FROM arr_j ORDER BY id`),
    ).toBeNull();
    expect(
      await pair.compare(`SELECT id, a @> '${subMiss}'::jsonb AS v FROM arr_j ORDER BY id`),
    ).toBeNull();
    expect(
      await pair.compare(`SELECT id, a @> '10.000'::jsonb AS v FROM arr_j ORDER BY id`),
    ).toBeNull();
    expect(await pair.compare(`SELECT id FROM arr_j WHERE a @> b ORDER BY id`)).toBeNull();
    // Same-length 32-bit FNV-1a hash collision ("b61wn1" and "1ameb1" both hash to -1116344978):
    // array scalar hashing must verify exact bytes, not hash+length alone (kills q6-hash-without-compare).
    const colA = `["b61wn1",1,2,3,4,5,6,7,8,9,10]`;
    const colB = `["1ameb1",1,2,3,4,5,6,7,8,9,10]`;
    await pair.run(`INSERT INTO arr_j VALUES (99, '${colA}'::jsonb, '${colB}'::jsonb)`);
    expect(await pair.compare(`SELECT id, a @> b AS v FROM arr_j WHERE id = 99`)).toBeNull();
    expect(
      await pair.compare(`SELECT id, a @> '${colB}'::jsonb AS v FROM arr_j WHERE id = 99`),
    ).toBeNull();
    // Deeply nested self-containment past MAX_COMPARE_DEPTH still raises 54001.
    const tooDeep = `${"[".repeat(2005)}1${"]".repeat(2005)}`;
    expect(
      (await pair.engine(`SELECT '${tooDeep}'::jsonb @> '${tooDeep}'::jsonb AS v`)).error,
    ).toBe("54001");
  } finally {
    await pair.run("DROP TABLE IF EXISTS arr_j");
  }
});

it("yields cooperatively on wide JSON and array @>, hashes linear arrays, and honors mid-flight cancellation", async () => {
  const local = await new StorageCore().open();
  try {
    await local.execute("CREATE TABLE wide_j (id INT PRIMARY KEY, raw TEXT, j JSONB, j2 JSONB)");
    const fields = Array.from(
      { length: 300 },
      (_, i) =>
        `"k${String(i).padStart(3, "0")}":"${"v".repeat(195)}${String(i).padStart(3, "0")}"`,
    ).join(",");
    const doc = `{${fields}}`;
    const doc2 = `{${fields.replace('"k299":"', '"k299":"x')}}`;
    expect(doc.length).toBeGreaterThan(61_000);
    await local.execute(
      `INSERT INTO wide_j SELECT g, '${doc}', '${doc}'::jsonb, '${doc2}'::jsonb FROM generate_series(1, 20) AS s(g)`,
    );

    // Deterministic yield counts under a mocked-due slice (no wall-clock / timer flake; S9).
    const countYields = async (sql: string) => {
      const spy = vi.spyOn(Slice.prototype, "due").mockReturnValue(true);
      const startEpoch = taskClock.epoch;
      try {
        const res = await local.execute(sql);
        expect("batches" in res, sql).toBe(true);
        return taskClock.epoch - startEpoch;
      } finally {
        spy.mockRestore();
      }
    };

    for (const [sql, minYields] of [
      ["SELECT count(raw::json) FROM wide_j", 4],
      ["SELECT count(j->>'k299') FROM wide_j", 4],
      ["SELECT count(*) FROM wide_j WHERE j @> j", 1],
      ["SELECT count(*) FROM wide_j WHERE j @> j2", 4],
    ] as const) {
      expect(await countYields(sql), sql).toBeGreaterThanOrEqual(minYields);
    }

    // Constant-object row-loop yielding on small documents (kills q6-constant-rows-no-yield).
    await local.execute("CREATE TABLE small_j (id INT PRIMARY KEY, j JSONB NOT NULL)");
    await local.execute(
      `INSERT INTO small_j SELECT g, ('{"a":' || (g % 100) || ',"b":"x' || (g % 7) || '"}')::jsonb FROM generate_series(1, 256) AS s(g)`,
    );
    expect(
      await countYields(`SELECT count(*) FROM small_j WHERE j @> '{"b":"x3"}'`),
      "constant-object row loop must yield across rows",
    ).toBeGreaterThanOrEqual(3);

    // Deterministic array-hash work count (catches quadratic array regression without timing; S9)
    // and single-row constant-array yielding (kills q6-constant-array-no-yield; S4).
    await local.execute("CREATE TABLE big_arr (id INT PRIMARY KEY, a JSONB, b JSONB)");
    const arrA = `[${Array.from({ length: 1000 }, (_, i) => `"elem_${String(i).padStart(4, "0")}"`).join(",")}]`;
    const arrB = `[${Array.from({ length: 1000 }, (_, i) => `"elem_${String(999 - i).padStart(4, "0")}"`).join(",")}]`;
    await local.execute(
      `INSERT INTO big_arr SELECT g, '${arrA}'::jsonb, '${arrB}'::jsonb FROM generate_series(1, 10) AS s(g)`,
    );

    let hashBuilds = 0;
    observeJsonbArrayHashForTest(() => {
      hashBuilds++;
    });
    try {
      const dynRes = await local.execute("SELECT count(*) FROM big_arr WHERE a @> b");
      expect("batches" in dynRes).toBe(true);
      expect(hashBuilds, "dynamic array @> must build scalar hash index").toBeGreaterThanOrEqual(
        10,
      );

      hashBuilds = 0;
      const constRes = await local.execute(
        `SELECT count(*) FROM big_arr WHERE a @> '${arrB}'::jsonb`,
      );
      expect("batches" in constRes).toBe(true);
      expect(hashBuilds, "constant array @> must compile scalar hash index").toBeGreaterThanOrEqual(
        1,
      );
    } finally {
      observeJsonbArrayHashForTest(null);
    }

    // Single-row constant array and container-array @> must yield inside the single row (S4, S5).
    expect(
      await countYields(`SELECT id FROM big_arr WHERE id = 1 AND a @> '${arrB}'::jsonb`),
      "single-row constant scalar array @> must yield mid-array",
    ).toBeGreaterThanOrEqual(2);

    await local.execute("CREATE TABLE nested_arr (id INT PRIMARY KEY, a JSONB, b JSONB)");
    const objArr = (n: number, rev = false) =>
      `[${Array.from({ length: n }, (_, i) => `{"a":${String(rev ? n - i : i + 1)}}`).join(",")}]`;
    await local.execute(
      `INSERT INTO nested_arr VALUES (1, '${objArr(400)}'::jsonb, '${objArr(400, true)}'::jsonb), (2, '{"x":${objArr(400)}}'::jsonb, '{"x":${objArr(400, true)}}'::jsonb)`,
    );
    const const100 = objArr(100, true);
    for (const sql of [
      "SELECT a @> b FROM nested_arr WHERE id = 1",
      "SELECT a @> b FROM nested_arr WHERE id = 2",
      "SELECT id FROM nested_arr WHERE a @> b",
      `SELECT id FROM nested_arr WHERE id = 1 AND a @> '${const100}'::jsonb`,
      `SELECT id FROM nested_arr WHERE id = 2 AND a @> '{"x":${const100}}'::jsonb`,
    ]) {
      expect(await countYields(sql), sql).toBeGreaterThanOrEqual(4);
    }

    // S8: real mid-flight cancellation while @> is running (not pre-aborted before start).
    {
      const governor = new Governor(64 * 1024 * 1024);
      const ac = new AbortController();
      let dueCalls = 0;
      const spy = vi.spyOn(Slice.prototype, "due").mockImplementation(() => {
        dueCalls++;
        if (dueCalls === 3) ac.abort(new Error("mid-flight cancel"));
        return true;
      });
      try {
        await expect(
          local.execute("SELECT count(*) FROM big_arr WHERE a @> b", [], ac.signal, governor),
        ).rejects.toThrow();
      } finally {
        spy.mockRestore();
      }
      expect(
        dueCalls,
        "@> must have started and yielded before mid-flight cancel",
      ).toBeGreaterThanOrEqual(3);
      expect(governor.usedBytes, "mid-flight cancel must release all governor bytes").toBe(0);
    }

    // Direct single-batch suspension check: a 64-row x 61 KB batch in ProjectOperator (text::json,
    // json ->>) and FilterOperator (j @> j2) must return "blocked" and yield cooperatively mid-batch.
    const enc = new TextEncoder();
    const docBytes = enc.encode(doc);
    const doc2Bytes = enc.encode(doc2);
    const nRows = 64;
    const makeVarlenCol = (src: Uint8Array, type: PhysicalType) => {
      const buf = new Uint8Array(src.length * nRows);
      const offsets = new Int32Array(nRows + 1);
      for (let i = 0; i < nRows; i++) {
        buf.set(src, i * src.length);
        offsets[i + 1] = (i + 1) * src.length;
      }
      return {
        form: "flat" as const,
        type,
        length: nRows,
        validity: null,
        data: { layout: "varlen" as const, bytes: buf, offsets },
      };
    };
    const TEXT: PhysicalType = { kind: "text" };
    const JSON_T: PhysicalType = { kind: "json", binary: false };
    const JSONB_T: PhysicalType = { kind: "json", binary: true };
    const BOOL: PhysicalType = { kind: "bool" };
    const keyBytes = enc.encode("k299");
    const batch: Batch = {
      length: nRows,
      selection: null,
      columns: [
        makeVarlenCol(docBytes, TEXT),
        makeVarlenCol(docBytes, JSONB_T),
        makeVarlenCol(doc2Bytes, JSONB_T),
        makeVarlenCol(keyBytes, TEXT),
      ],
    };
    const sink = {
      push: () => "ready" as const,
      ready: () => Promise.resolve(),
      finish: () => undefined,
      abort: () => undefined,
    };
    const freeCharge = { allocate: () => true, free: () => undefined };
    for (const [label, runOp] of [
      [
        "text::json",
        async () => {
          const arena = new OutputArena(freeCharge, nRows);
          ensureRowExpressionHost(arena);
          const op = new ProjectOperator(
            [{ op: "cast", input: { op: "column", index: 0, type: TEXT }, type: JSON_T }],
            { arena, input: [TEXT, JSONB_T, JSONB_T, TEXT], params: { slots: [] } },
            sink,
          );
          const before = taskClock.epoch;
          const res = op.push(batch);
          if (res === "blocked") await op.ready();
          arena.close();
          return { res, yields: taskClock.epoch - before };
        },
      ],
      [
        "json ->>",
        async () => {
          const arena = new OutputArena(freeCharge, nRows);
          ensureRowExpressionHost(arena);
          const op = new ProjectOperator(
            [
              {
                op: "call",
                fn: "json_get_text",
                args: [
                  { op: "column", index: 1, type: JSONB_T },
                  { op: "column", index: 3, type: TEXT },
                ],
                type: TEXT,
              },
            ],
            { arena, input: [TEXT, JSONB_T, JSONB_T, TEXT], params: { slots: [] } },
            sink,
          );
          const before = taskClock.epoch;
          const res = op.push(batch);
          if (res === "blocked") await op.ready();
          arena.close();
          return { res, yields: taskClock.epoch - before };
        },
      ],
      [
        "j @> j2",
        async () => {
          const arena = new OutputArena(freeCharge, nRows);
          ensureRowExpressionHost(arena);
          const op = new FilterOperator(
            {
              op: "call",
              fn: "jsonb_contains",
              args: [
                { op: "column", index: 1, type: JSONB_T },
                { op: "column", index: 2, type: JSONB_T },
              ],
              type: BOOL,
            },
            { arena, input: [TEXT, JSONB_T, JSONB_T, TEXT], params: { slots: [] } },
            sink,
          );
          const before = taskClock.epoch;
          const res = op.push(batch);
          if (res === "blocked") await op.ready();
          arena.close();
          return { res, yields: taskClock.epoch - before };
        },
      ],
      [
        "constant scalar array @> mid-array yield + hash (kills q6-constant-array-no-yield & q6-array-hash-quadratic-again)",
        async () => {
          const bigScalarArr = enc.encode(
            `[${Array.from({ length: 1500 }, (_, i) => `"item_${"x".repeat(36)}_${String(i).padStart(4, "0")}"`).join(",")}]`,
          );
          const rhsScalarArr = enc.encode(
            `[${Array.from({ length: 1500 }, (_, i) => `"item_${"x".repeat(36)}_${String(1499 - i).padStart(4, "0")}"`).join(",")}]`,
          );
          const oneBatch: Batch = {
            length: 1,
            selection: null,
            columns: [
              {
                form: "flat",
                type: JSONB_T,
                length: 1,
                validity: null,
                data: {
                  layout: "varlen",
                  bytes: bigScalarArr,
                  offsets: new Int32Array([0, bigScalarArr.length]),
                },
              },
            ],
          };
          const rhsLit = {
            form: "flat" as const,
            type: JSONB_T,
            length: 1,
            validity: null,
            data: {
              layout: "varlen" as const,
              bytes: rhsScalarArr,
              offsets: new Int32Array([0, rhsScalarArr.length]),
            },
          };
          const arena = new OutputArena(freeCharge, 4);
          ensureRowExpressionHost(arena);
          const op = new FilterOperator(
            {
              op: "call",
              fn: "jsonb_contains",
              args: [
                { op: "column", index: 0, type: JSONB_T },
                { op: "literal", value: rhsLit, type: JSONB_T },
              ],
              type: BOOL,
            },
            { arena, input: [JSONB_T], params: { slots: [] } },
            sink,
          );
          let compiledHashes = 0;
          observeJsonbArrayHashForTest(() => {
            compiledHashes++;
          });
          const dueSpy = vi.spyOn(Slice.prototype, "due").mockReturnValue(true);
          const before = taskClock.epoch;
          try {
            const res = op.push(oneBatch);
            if (res === "blocked") await op.ready();
            expect(compiledHashes, "constant array must compile scalar hash index").toBe(1);
            return { res, yields: taskClock.epoch - before };
          } finally {
            dueSpy.mockRestore();
            observeJsonbArrayHashForTest(null);
            arena.close();
          }
        },
      ],
      [
        "constant object row-loop yield (kills q6-constant-rows-no-yield)",
        async () => {
          const smallObj = enc.encode('{"a": 1, "b": "x3"}');
          const rows256 = 256;
          const buf = new Uint8Array(smallObj.length * rows256);
          const offs = new Int32Array(rows256 + 1);
          for (let i = 0; i < rows256; i++) {
            buf.set(smallObj, i * smallObj.length);
            offs[i + 1] = (i + 1) * smallObj.length;
          }
          const smallBatch: Batch = {
            length: rows256,
            selection: null,
            columns: [
              {
                form: "flat",
                type: JSONB_T,
                length: rows256,
                validity: null,
                data: { layout: "varlen", bytes: buf, offsets: offs },
              },
            ],
          };
          const rhsObj = enc.encode('{"b": "x3"}');
          const rhsLit = {
            form: "flat" as const,
            type: JSONB_T,
            length: 1,
            validity: null,
            data: {
              layout: "varlen" as const,
              bytes: rhsObj,
              offsets: new Int32Array([0, rhsObj.length]),
            },
          };
          const arena = new OutputArena(freeCharge, rows256);
          ensureRowExpressionHost(arena);
          const op = new FilterOperator(
            {
              op: "call",
              fn: "jsonb_contains",
              args: [
                { op: "column", index: 0, type: JSONB_T },
                { op: "literal", value: rhsLit, type: JSONB_T },
              ],
              type: BOOL,
            },
            { arena, input: [JSONB_T], params: { slots: [] } },
            sink,
          );
          const dueSpy = vi.spyOn(Slice.prototype, "due").mockReturnValue(true);
          const before = taskClock.epoch;
          try {
            const res = op.push(smallBatch);
            if (res === "blocked") await op.ready();
            return { res, yields: taskClock.epoch - before };
          } finally {
            dueSpy.mockRestore();
            arena.close();
          }
        },
      ],
    ] as const) {
      const { res, yields } = await runOp();
      expect(res, label).toBe("blocked");
      expect(yields, label).toBeGreaterThanOrEqual(2);
    }
  } finally {
    await local.close();
  }
}, 60_000);

it("enforces PostgreSQL @> top-level vs nested array-scalar containment rules across small, wide, constant, and dynamic inputs (R5)", async () => {
  await pair.run("DROP TABLE IF EXISTS j_nested_scalar");
  await pair.run(
    "CREATE TABLE j_nested_scalar (id INT PRIMARY KEY, a JSONB NOT NULL, b JSONB NOT NULL)",
  );
  await pair.run(`
    INSERT INTO j_nested_scalar VALUES
      (1, '[1, 2]'::jsonb, '1'::jsonb),
      (2, '[1, 2]'::jsonb, '1.0'::jsonb),
      (3, '{"x":[1, 2]}'::jsonb, '{"x":1}'::jsonb),
      (4, '{"x":[1, 2]}'::jsonb, '{"x":[1]}'::jsonb),
      (5, '[[1, 2]]'::jsonb, '1'::jsonb),
      (6, '[[1, 2]]'::jsonb, '[1]'::jsonb),
      (7, '[[1, 2]]'::jsonb, '[[1]]'::jsonb),
      (8, '{"a":{"b":["k","m"]}}'::jsonb, '{"a":{"b":"k"}}'::jsonb),
      (9, ('{"p":"' || repeat('x', 20000) || '","x":[1, 2]}')::jsonb, '{"x":1}'::jsonb),
      (10, ('{"p":"' || repeat('x', 20000) || '","x":[1, 2]}')::jsonb, '{"x":[1]}'::jsonb),
      (11, ('[[1, "' || repeat('x', 20000) || '"]]')::jsonb, '[1]'::jsonb)
  `);
  // Dynamic RHS (exercises both small sync containsRangeSync and wide yielding containsRangeJob).
  await pair.compare("SELECT id, a @> b AS c FROM j_nested_scalar ORDER BY id");
  await pair.compare("SELECT id FROM j_nested_scalar WHERE a @> b ORDER BY id");
  // Constant RHS (exercises both small sync containsCompiledValue and wide yielding containsCompiledJob).
  for (const rhs of [
    "'1'::jsonb",
    "'1.0'::jsonb",
    "'{\"x\":1}'::jsonb",
    "'{\"x\":[1]}'::jsonb",
    "'[1]'::jsonb",
    "'[[1]]'::jsonb",
    '\'{"a":{"b":"k"}}\'::jsonb',
  ]) {
    await pair.compare(`SELECT id, a @> ${rhs} AS c FROM j_nested_scalar ORDER BY id`);
    await pair.compare(`SELECT id FROM j_nested_scalar WHERE a @> ${rhs} ORDER BY id`);
  }
  await pair.run("DROP TABLE j_nested_scalar");
}, 60_000);

it("preserves full last validity word on 32-aligned non-null @> batches and matches PostgreSQL on single-scalar array containment (P2-2 #4, P3a)", async () => {
  // Open with default `memtableRows` (not `16`, which caps every row-group batch at 16 rows and
  // never hits `count % 32 === 0`). Both memtable and stored scans emit 2,048-row and 64-row
  // `flat`, `validity === null` batches that exercise `rem === 0` at `json-inspect.ts:1782` & `:1870`.
  const widePair = await PostgresPair.open();
  try {
    await widePair.run(
      "CREATE TABLE j_word_align (id INT PRIMARY KEY, a JSONB NOT NULL, b JSONB NOT NULL)",
    );
    await widePair.run(`
      INSERT INTO j_word_align
      SELECT g,
        ('{"k":' || (g % 4) || ',"v":' || g || '}')::jsonb,
        ('{"k":' || (g % 4) || ',"v":' || g || '}')::jsonb
      FROM generate_series(1, 2048) AS s(g)
    `);
    await widePair.run(
      "CREATE TABLE j_word_64 (id INT PRIMARY KEY, a JSONB NOT NULL, b JSONB NOT NULL)",
    );
    await widePair.run(`
      INSERT INTO j_word_64
      SELECT g, ('{"k":1,"i":' || g || '}')::jsonb, ('{"k":1,"i":' || g || '}')::jsonb
      FROM generate_series(1, 64) AS s(g)
    `);
    for (const stored of [false, true]) {
      if (stored) await widePair.store();
      // Dynamic flat non-null `a @> b` (`selection === null`, hits `:1870`)
      expect(
        await widePair.compare("SELECT count(*)::int AS c FROM j_word_align WHERE a @> b"),
      ).toBeNull();
      expect(
        await widePair.compare(
          "SELECT count(a @> b)::int AS non_null, sum(CASE WHEN a @> b THEN 1 ELSE 0 END)::int AS trues FROM j_word_align",
        ),
      ).toBeNull();
      // Constant object flat non-null `a @> '{"k":1}'` (`selection === null`, hits `:1782`)
      expect(
        await widePair.compare(
          `SELECT count(a @> '{"k":1}'::jsonb)::int AS non_null, sum(CASE WHEN a @> '{"k":1}'::jsonb THEN 1 ELSE 0 END)::int AS trues FROM j_word_align`,
        ),
      ).toBeNull();
      // Filtered flat non-null `a ? 'k' AND a @> b` (`selection !== null` fast path)
      expect(
        await widePair.compare(
          "SELECT count(*)::int AS c FROM j_word_align WHERE a ? 'k' AND a @> b",
        ),
      ).toBeNull();
      // Exact 64-row table (two full 32-bit validity words)
      expect(
        await widePair.compare("SELECT count(*)::int AS c FROM j_word_64 WHERE a @> b"),
      ).toBeNull();
      expect(
        await widePair.compare(
          `SELECT count(*)::int AS c FROM j_word_64 WHERE a @> '{"k":1}'::jsonb`,
        ),
      ).toBeNull();
    }
  } finally {
    await widePair.close();
  }

  // Single-scalar array containment (`arrayContainsScalarSync` + last-key shortcut in `containsCompiledValue`)
  await pair.run("DROP TABLE IF EXISTS j_scalar_arr");
  await pair.run("CREATE TABLE j_scalar_arr (id INT PRIMARY KEY, doc JSONB NOT NULL)");
  const arr500 = `[${Array.from({ length: 500 }, (_, i) => String(1000 + i)).join(",")}]`;
  await pair.run(`
    INSERT INTO j_scalar_arr VALUES
      (1, ('{"a":1,"k":${arr500},"z":9}')::jsonb),
      (2, '{"k":[1, 1.50, -0.0, -42, "hi", "a\\"b", true, false, null, [1499], {"x":1499}],"z":9}'::jsonb),
      (3, '{"k":1499,"z":9}'::jsonb),
      (4, '{"k":[]}'::jsonb),
      (5, ('${arr500}')::jsonb),
      (6, '[1.00, -0, "a\\"b", false, null, [99]]'::jsonb)
  `);
  for (const rhs of [
    `'{"k":[1000]}'::jsonb`,
    `'{"k":[1499]}'::jsonb`,
    `'{"k":[1499.00]}'::jsonb`,
    `'{"k":[7]}'::jsonb`,
    `'{"k":[1.5]}'::jsonb`,
    `'{"k":[0]}'::jsonb`,
    `'{"k":[-0.0]}'::jsonb`,
    `'{"k":[-42]}'::jsonb`,
    `'{"k":["hi"]}'::jsonb`,
    `'{"k":["a\\"b"]}'::jsonb`,
    `'{"k":[true]}'::jsonb`,
    `'{"k":[false]}'::jsonb`,
    `'{"k":[null]}'::jsonb`,
    `'{"k":[99]}'::jsonb`,
    `'{"k":[1499],"z":9}'::jsonb`,
    `'{"k":[1499],"z":8}'::jsonb`,
    `'[1499]'::jsonb`,
    `'1499'::jsonb`,
    `'1'::jsonb`,
    `'[1]'::jsonb`,
    `'0'::jsonb`,
    `'[-0]'::jsonb`,
    `'"a\\"b"'::jsonb`,
    `'["a\\"b"]'::jsonb`,
    `'false'::jsonb`,
    `'null'::jsonb`,
    `'99'::jsonb`,
    `'[99]'::jsonb`,
  ]) {
    expect(
      await pair.compare(`SELECT id, doc @> ${rhs} AS hit FROM j_scalar_arr ORDER BY id`),
      rhs,
    ).toBeNull();
  }
  await pair.run("DROP TABLE IF EXISTS j_scalar_arr");
}, 60_000);
