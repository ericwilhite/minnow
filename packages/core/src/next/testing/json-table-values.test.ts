/** A constant JSON_TABLE's UNION ALL desugar is a bag of literal rows, not a set executor. */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import {
  createReach,
  JSON_TABLE_VALUES_REACH,
  JSON_TABLE_NULL_REACH,
  JSON_TABLE_PATHS_REACH,
} from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { StorageCore } from "./storage-core.js";
import { oracleRows } from "./differential-adapter.js";
let pg: PGlite, core: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.exec("SET TIME ZONE 'UTC'");
  core = await new StorageCore().open();
}, 60_000);
afterAll(async () => {
  await core.close();
  await pg.close();
});
it.each(seedsFor("next-json-table-values", [0xb615, 0xb616]))(
  "executes constant JSON_TABLE bags like PG (seed %i)",
  async (seed) => {
    const reach = createReach<string>("constant JSON_TABLE", JSON_TABLE_VALUES_REACH);
    const item = fc.record({
      sku: fc.option(fc.string({ maxLength: 24 }), { nil: null }),
      qty: fc.option(fc.integer({ min: -999, max: 999 }), { nil: null }),
    });
    const examples: Array<[Array<{ sku: string | null; qty: number | null }>]> = [
      [[]],
      [[{ sku: "a", qty: 1 }]],
      [
        [
          { sku: "same", qty: null },
          { sku: "same", qty: null },
        ],
      ],
      [
        [
          { sku: null, qty: -1 },
          { sku: "'é\\", qty: 99 },
        ],
      ],
    ];
    await fc.assert(
      fc.asyncProperty(fc.array(item, { maxLength: 36 }), async (rows) => {
        reach.beginHistory();
        const json = JSON.stringify(rows).replaceAll("'", "''");
        const sql = `SELECT t.sku,t.qty FROM JSON_TABLE('${json}','$[*]' COLUMNS(sku TEXT PATH '$.sku',qty INTEGER PATH '$.qty')) AS t`;
        const authority = await pg.query<Record<string, unknown>>(sql);
        const expected = authority.rows;
        expect(authority.fields.map((f) => f.dataTypeID)).toEqual([25, 23]);
        const lowered = core.lowerer.lower(sql, core.context());
        if (lowered.kind !== "query") throw new Error("Expected JSON_TABLE query");
        expect(lowered.columns.map((c) => c.sqlType)).toEqual(["text", "integer"]);
        const result = await core.execute(sql);
        if (!("batches" in result)) throw new Error("Expected JSON_TABLE rows");
        expect(oracleRows(result), sql).toEqual(expected);
        reach.reach(rows.length === 0 ? "empty" : rows.length === 1 ? "one row" : "multiple rows");
        if (rows.some((r) => r.sku === null)) reach.reach("NULL text");
        if (rows.some((r) => r.qty === null)) reach.reach("NULL integer");
        if (new Set(rows.map((r) => JSON.stringify(r))).size < rows.length)
          reach.reach("duplicates");
        if (rows.some((r) => r.sku?.includes("'"))) reach.reach("escaped text");
        if (rows.some((r) => (r.qty ?? 0) < 0)) reach.reach("negative integer");
      }),
      { seed, numRuns: 80 + examples.length, examples },
    );
    // This rewrite never evaluates arbitrary scalar calls or changes set multiplicities: a
    // distinct UNION keeps PostgreSQL's one copy, and a random() arm is never constant-folded
    // into a literal values bag.
    const unionSQL = "SELECT 1 AS n UNION SELECT 1";
    const unionResult = await core.execute(unionSQL);
    if (!("batches" in unionResult)) throw new Error("Expected UNION rows");
    expect(oracleRows(unionResult)).toEqual((await pg.query(unionSQL)).rows);
    const randomUnionLowered = core.lowerer.lower(
      "SELECT random() AS n UNION ALL SELECT random()",
      core.context(),
    );
    expect(randomUnionLowered.kind).toBe("query");
    if (randomUnionLowered.kind === "query")
      expect(randomUnionLowered.plan.root.op).not.toBe("values");
    const randomUnionResult = await core.execute("SELECT random() AS n UNION ALL SELECT random()");
    if (!("batches" in randomUnionResult)) throw new Error("Expected UNION ALL rows");
    expect(oracleRows(randomUnionResult)).toHaveLength(2);
    const exceptSQL = "SELECT 1 AS n EXCEPT SELECT 2";
    const exceptResult = await core.execute(exceptSQL);
    if (!("batches" in exceptResult)) throw new Error("Expected EXCEPT rows");
    expect(oracleRows(exceptResult)).toEqual((await pg.query(exceptSQL)).rows);
    reach.assertReached();
  },
  120_000,
);

const DECLARATIONS = [
  "smallint",
  "integer",
  "bigint",
  "real",
  "double precision",
  "boolean",
  "text",
  "numeric",
  "date",
  "timestamp without time zone",
  "timestamp with time zone",
] as const;
it.each(seedsFor("next-json-table-null-declarations", [0xb617, 0xb618]))(
  "keeps declared JSON_TABLE types on NULL-only and empty sources (seed %i)",
  async (seed) => {
    const reach = createReach<string>("JSON_TABLE NULL declarations", JSON_TABLE_NULL_REACH);
    const examples: Array<[(typeof DECLARATIONS)[number], number]> = DECLARATIONS.flatMap(
      (type) =>
        [
          [type, 0],
          [type, 1],
          [type, 3],
        ] as Array<[(typeof DECLARATIONS)[number], number]>,
    );
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...DECLARATIONS),
        fc.integer({ min: 0, max: 12 }),
        async (type, count) => {
          reach.beginHistory();
          const source = (json: string) =>
            `JSON_TABLE('${json}','$[*]' COLUMNS(v ${type} PATH '$.v')) AS j`;
          const expected = (
            await pg.query<{ typ: string }>(
              `SELECT pg_typeof(v)::text AS typ FROM ${source('[{"v":null}]')}`,
            )
          ).rows[0]?.typ;
          const json = JSON.stringify(Array.from({ length: count }, () => ({ v: null })));
          const lowered = core.lowerer.lower(`SELECT v FROM ${source(json)}`, core.context());
          if (lowered.kind !== "query") throw new Error("Expected JSON_TABLE query");
          expect(lowered.columns[0]?.sqlType, `${type}/${json}`).toBe(expected);
          reach.reach(type);
          reach.reach(count === 0 ? "empty" : count === 1 ? "single NULL" : "NULL-only prefix");
        },
      ),
      { seed, numRuns: 80 + examples.length, examples },
    );
    reach.assertReached();
  },
  120_000,
);

it("keeps every digit of a number, as PG", async () => {
  const whole = ["9007199254740993", "-9223372036854775808", "5"];
  const numbers = [...whole, "1.0000000000000001", "9007199254740993.0001", "0.1", "1e2", '"7"'];
  for (const [type, values] of [
    ["NUMERIC", numbers],
    ["NUMERIC(35,16)", numbers],
    ["TEXT", numbers],
    ["DOUBLE PRECISION", numbers],
    ["BIGINT", whole],
  ] as const) {
    const json = `[${values.map((value) => `{"v":${value}}`).join()}]`;
    const sql = `SELECT v::text AS v FROM JSON_TABLE('${json}', '$[*]' COLUMNS (v ${type} PATH '$.v')) AS j`;
    const result = await core.execute(sql);
    if (!("batches" in result)) throw new Error("Expected JSON_TABLE query");
    expect(oracleRows(result), type).toEqual((await pg.query(sql)).rows);
  }
});

/** Every kind of JSON value, and texts that each type below reads or refuses. */
const CELLS = [
  ...["null", "true", "false", "0", "1", "2.5", "1.50", "-0.0", "1e2", "12345.678", "3000000000"],
  ...["1e400", "{}", "[]", "[3]", '{"b": [1.0, {"a": null}], "a": 1}', '"x"', '"t"', '" 7 "', '""'],
  ...['"1.50"', '"ab "', '"ab  "', '"NaN"', '"infinity"', '"24:00"', '"1 day"', '"\\u00e9"'],
  ...['"2024-01-02"', '"2024-13-02"', '"2024-01-02T03:04:05Z"', '"2024-01-02 03:04:05.25+02"'],
  ...['"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"', '"[1,2]"', '"99999999999999999999"'],
];
const CELL_TYPES = [
  ...["TEXT", "VARCHAR(2)", "SMALLINT", "INT", "BIGINT", "NUMERIC", "NUMERIC(6,2)", "REAL"],
  ...["DOUBLE PRECISION", "BOOLEAN", "DATE", "TIMESTAMP", "TIMESTAMPTZ", "INTERVAL", "UUID"],
  ...["JSON", "JSONB"],
];
/** TIME's input here takes a time alone, where PostgreSQL's drops a date and an offset. */
const TIME_CELLS = CELLS.filter((cell) => !cell.includes("03:04:05"));

const cellRows = async (cells: readonly string[], type: string, path = "$") => {
  const document = `[${cells.join()}]`;
  const sql = `SELECT v::text AS v, v IS NULL AS n FROM JSON_TABLE('${document}', '$[*]' COLUMNS (v ${type} PATH '${path}')) AS j`;
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("Expected JSON_TABLE rows");
  return { sql, rows: oracleRows(result), expected: (await pg.query(sql)).rows };
};

it("reads every JSON value into every type as PG, with NULL where the type refuses it", async () => {
  for (const [type, cells] of [
    ...CELL_TYPES.map((type) => [type, CELLS] as const),
    ["TIME", TIME_CELLS] as const,
  ]) {
    const { sql, rows, expected } = await cellRows(cells, type);
    // One list of rows, however many the document has: not a query for each.
    const lowered = core.lowerer.lower(sql, core.context());
    const ops = JSON.stringify(lowered, (_, item: unknown) =>
      typeof item === "bigint" ? String(item) : item,
    );
    expect(ops, type).not.toContain('"setOp"');
    const named = (all: readonly unknown[]) => all.map((row, i) => [cells[i], row]);
    expect(named(rows), type).toEqual(named(expected));
  }
});

it.each(seedsFor("next-json-table-paths", [0xb619, 0xb61a]))(
  "finds what a lax path finds in nested JSON, as PG (seed %i)",
  async (seed) => {
    const reach = createReach("JSON_TABLE paths", JSON_TABLE_PATHS_REACH);
    const { value } = fc.letrec<{ value: string }>((tie) => ({
      value: fc.oneof(
        { depthSize: "small", withCrossShrink: true },
        fc.constantFrom(...CELLS),
        fc.array(tie("value"), { maxLength: 3 }).map((items) => `[${items.join()}]`),
        fc
          .array(fc.tuple(fc.constantFrom("a", "b", "text"), tie("value")), { maxLength: 3 })
          .map((entries) => `{${entries.map(([key, item]) => `"${key}": ${item}`).join()}}`),
      ),
    }));
    const path = fc
      .array(fc.constantFrom(".a", ".b", ".text", "[0]", "[1]"), { maxLength: 3 })
      .map((steps) => `$${steps.join("")}`);
    await fc.assert(
      fc.asyncProperty(
        fc.array(value, { minLength: 1, maxLength: 6 }),
        path,
        fc.constantFrom(...CELL_TYPES),
        async (cells, at, type) => {
          reach.beginHistory();
          const { sql, rows, expected } = await cellRows(cells, type, at);
          expect(rows, sql).toEqual(expected);
          for (const row of expected as Array<{ n: boolean }>)
            reach.reach(row.n ? "missing" : "found");
          if (at !== "$" && cells.some((cell) => cell.startsWith("[")))
            reach.reach("into an array");
        },
      ),
      { seed, numRuns: 250 },
    );
    reach.assertReached();
  },
  120_000,
);

it.each([
  ["[1,", "22P02"],
  ['["\\ud800"]', "22P02"],
  ['["a\\u0000b"]', "22P05"],
])("refuses the document %s as PG does", async (document, code) => {
  const sql = `SELECT v FROM JSON_TABLE('${document}', '$[*]' COLUMNS (v TEXT PATH '$')) AS j`;
  await expect(pg.query(sql)).rejects.toMatchObject({ code });
  await expect(core.execute(sql)).rejects.toMatchObject({ sqlState: code });
});

it.each([
  "SELECT * FROM JSON_TABLE('[1, 2]', '$[*]' COLUMNS (v INT PATH '$'))",
  "SELECT json_table.v FROM JSON_TABLE('[1, 2]', '$[*]' COLUMNS (v INT PATH '$')) WHERE v > 1",
])("names a JSON_TABLE without an alias json_table, as PG: %s", async (sql) => {
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("Expected JSON_TABLE rows");
  expect(oracleRows(result)).toEqual((await pg.query(sql)).rows);
});

it("reads a document that is no array as one row of $[*]", async () => {
  const sql = `SELECT v FROM JSON_TABLE('{"v": 7}', '$[*]' COLUMNS (v INT PATH '$.v')) AS j`;
  const result = await core.execute(sql);
  if (!("batches" in result)) throw new Error("Expected JSON_TABLE rows");
  expect(oracleRows(result)).toEqual((await pg.query(sql)).rows);
});
