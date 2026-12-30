/**
 * JSON constructors, casts and reads over whole batches, and the aggregates that build one value
 * per group, against PostgreSQL: exact text, key order, spacing, numbers, escapes, NULLs,
 * repeated keys, and the SQLSTATE of the errors. The rows, not only the statement, are generated:
 * a batch is written in one pass until a value refuses it, and a group stays in one buffer until
 * it outgrows it, so both sides of each limit are reached and declared.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, expect, it, vi } from "vitest";
import { createReach, JSON_BATCH_REACH, JSON_GROUP_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { RowExpressionHost } from "../exec/row-expr-host.js";
import { Slice } from "../exec/slices.js";
import { oracleRows } from "./differential-adapter.js";
import { spooledCore, StorageCore } from "./storage-core.js";

/** The plan small values choose, and the one that spools every row. */
let pg: PGlite, direct: StorageCore, spooled: StorageCore;
beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  await pg.query("SET timezone='UTC'");
  direct = await new StorageCore().open();
  spooled = await spooledCore().open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(async () => {
  await direct.close();
  await spooled.close();
  await pg.close();
});
type Outcome = { readonly rows: unknown } | { readonly state: string };
async function outcome(run: () => Promise<unknown>): Promise<Outcome> {
  try {
    return { rows: await run() };
  } catch (error) {
    const { sqlState, code } = error as { sqlState?: string; code?: string };
    return { state: sqlState ?? code ?? String(error) };
  }
}
interface Run {
  readonly spool: boolean;
  /** Every deadline check yields, so work stops and resumes wherever it can. */
  readonly hurried: boolean;
  /** Which of the growths the writers only try for is refused (`refuseGrowth`), from 1. */
  readonly refused?: number | undefined;
}
const run: fc.Arbitrary<Run> = fc.record({
  spool: fc.integer({ min: 0, max: 3 }).map((x) => x === 0),
  hurried: fc.integer({ min: 0, max: 3 }).map((x) => x === 0),
  refused: fc.option(fc.integer({ min: 1, max: 12 }), { nil: undefined }),
});
/** Growths refused since the last comparison began. */
let refusals = 0;
const PLAIN: Run = { spool: false, hurried: false };
/**
 * Refuses the `at`-th growth a writer only tries for: it then falls back to a pass that measures
 * first. Memory a step needs is still granted. Returns what ends it.
 */
function refuseGrowth(at: number): () => void {
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with their receiver below
  const { takeBytes, tryTakeBytes } = RowExpressionHost.prototype;
  let needed = false,
    tries = 0;
  const needs = vi.spyOn(RowExpressionHost.prototype, "takeBytes");
  needs.mockImplementation(function (this: RowExpressionHost, bytes) {
    needed = true;
    try {
      return takeBytes.call(this, bytes);
    } finally {
      needed = false;
    }
  });
  const wishes = vi.spyOn(RowExpressionHost.prototype, "tryTakeBytes");
  wishes.mockImplementation(function (this: RowExpressionHost, bytes) {
    if (needed || ++tries !== at) return tryTakeBytes.call(this, bytes);
    refusals++;
    return false;
  });
  return () => {
    needs.mockRestore();
    wishes.mockRestore();
  };
}
/** Compares rows, or the SQLSTATE both refuse with. */
async function compare(sql: string, { spool, hurried, refused }: Run): Promise<Outcome> {
  const expected = await outcome(async () => (await pg.query(sql)).rows);
  const due = hurried ? vi.spyOn(Slice.prototype, "due").mockReturnValue(true) : undefined;
  refusals = 0;
  const allowGrowth = refused === undefined ? undefined : refuseGrowth(refused);
  try {
    const actual = await outcome(async () => {
      const result = await (spool ? spooled : direct).execute(sql);
      if (!("batches" in result)) throw new Error("Expected a query");
      return oracleRows(result);
    });
    expect(actual, sql).toEqual(expected);
  } finally {
    allowGrowth?.();
    due?.mockRestore();
  }
  return expected;
}
const both = async (sql: string): Promise<void> => {
  await pg.query(sql);
  await direct.execute(sql);
  await spooled.execute(sql);
};
const quote = (text: string): string => `'${text.replaceAll("'", "''")}'`;
const pick = <T>(random: () => number, items: readonly T[]): T => {
  const item = items[Math.floor(random() * items.length)];
  if (item === undefined) throw new Error("Empty choice");
  return item;
};

const COLUMNS = {
  i: "INTEGER",
  b: "BIGINT",
  f: "DOUBLE PRECISION",
  r: "REAL",
  n: "NUMERIC",
  m: "NUMERIC(20,4)",
  s: "TEXT",
  o: "BOOLEAN",
  d: "DATE",
  t: "TIMESTAMP",
  z: "TIMESTAMPTZ",
  j: "JSON",
  jb: "JSONB",
} as const;
type Column = keyof typeof COLUMNS;
const DOCUMENTS = [
  '{"b":1,"a":{"zz":[1, 2.50],"y":null}, "b":2}',
  '[1e2,-0.0,"\\u00e9\\n", {"k":"汉"}]',
  '"plain"',
  "null",
  " 12.340 ",
  '{"":7,"a":1}',
  '{"b":true,"a":false,"name":true}',
  '{"id":5,"name":"x\\"y","deep":{"id":[true,false]}}',
  `{"name":"${"long ".repeat(60)}\\u6c49\\ud83d\\ude00","a":[${"7,".repeat(90)}8]}`,
  `{"b":"${"past one step ".repeat(400)}\\t","name":null}`,
];
function cell(column: Column, random: () => number, escapes: boolean): string {
  if (random() < 0.15) return "NULL";
  const integer = Math.floor(random() * 2_000_000) - 1_000_000;
  switch (column) {
    case "i":
      return String(integer);
    case "b":
      return pick(random, [String(integer), "9007199254740993", "-9223372036854775808"]);
    case "f":
      return `'${String(pick(random, [integer / 100, random() * 10 ** (60 * random() - 30), -0, 1e15, 123456.789, NaN, Infinity]))}'::float8`;
    case "r":
      return `'${String(pick(random, [integer / 8, random(), 1e20, 3.4e-5]))}'::real`;
    case "n":
      return pick(random, [
        `${String(integer)}.50`,
        "0.000000000000000000012",
        "-1.10",
        "'NaN'",
        String(integer),
      ]);
    case "m":
      return pick(random, [`${String(integer)}.1234`, "1234567890123456.7891", "0", "-0.0001"]);
    case "s":
      return quote(
        escapes
          ? '\\"\u0001'.repeat(1 + Math.floor(random() * 40))
          : pick(random, ["", "x", "it's", 'say "hi"\\', "tab\tline\n", "汉😃é", "q".repeat(100)]),
      );
    case "o":
      return pick(random, ["true", "false"]);
    case "d":
      return pick(random, ["'2024-02-29'", "'0001-01-01'", "'0044-03-15 BC'"]);
    case "t":
      return pick(random, ["'2024-02-29 01:02:03.450000'", "'1999-12-31 23:59:59'"]);
    case "z":
      return pick(random, ["'2024-02-29 01:02:03.45+00'", "'1970-01-01 00:00:00+00'"]);
    case "j":
    case "jb":
      return quote(pick(random, DOCUMENTS));
  }
}
/** 32 hexadecimal digits that `x` decides, in no order `x` has. */
function hex32(x: number): string {
  const random = mulberry32(x);
  return Array.from({ length: 4 }, () =>
    Math.floor(random() * 2 ** 32)
      .toString(16)
      .padStart(8, "0"),
  ).join("");
}
let tables = 0;
/** A table of `rows` rows with every column, under a name no other history has. */
async function table(rows: number, random: () => number, escapes: boolean): Promise<string> {
  const name = `batch_${String(tables++)}`,
    columns = Object.entries(COLUMNS);
  await both(
    `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,${columns.map(([key, type]) => `${key} ${type}`).join(",")})`,
  );
  const values = Array.from(
    { length: rows },
    (_, id) =>
      `(${String(id)},${columns.map(([key]) => cell(key as Column, random, escapes)).join(",")})`,
  );
  await both(`INSERT INTO ${name} VALUES ${values.join(",")}`);
  return name;
}

const VALUES = [...(Object.keys(COLUMNS) as Column[]), "'k\"x'", "17", "1.50", "NULL"];
const KEYS = ["i", "b", "s", "o", "d", "t", "m", "n"];
interface Built {
  readonly sql: string;
  readonly state: string;
}
const value = fc.constantFrom(...VALUES);
const constantKey = fc.constantFrom("'b'", "'aa'", "'a'", "'é\"'", "7", "'aa'");
const pairs = (key: fc.Arbitrary<string>) =>
  fc.array(fc.tuple(key, value), { minLength: 1, maxLength: 5 });
const binary = fc.constantFrom("json", "jsonb");
const expression: fc.Arbitrary<Built> = fc.oneof(
  fc.tuple(binary, pairs(constantKey)).map(([kind, members]) => ({
    sql: `${kind}_build_object(${members.flat().join(",")})`,
    state:
      new Set(members.map(([key]) => key)).size < members.length
        ? "duplicate constant keys"
        : "constant keys",
  })),
  fc
    .tuple(binary, pairs(constantKey), fc.constantFrom(...KEYS), value)
    .map(([kind, members, key, last]) => ({
      sql: `${kind}_build_object(${members.flat().join(",")},coalesce(${key}::text,'none'),${last})`,
      state: "column keys",
    })),
  fc.tuple(binary, fc.constantFrom(...KEYS), value).map(([kind, key, last]) => ({
    sql: `${kind}_build_object(${key},${last})`,
    state: "column keys",
  })),
  fc.tuple(binary, fc.array(value, { minLength: 1, maxLength: 6 })).map(([kind, items]) => ({
    sql: `${kind}_build_array(${items.join(",")})`,
    state: "array",
  })),
  fc
    .array(fc.constantFrom(...(Object.keys(COLUMNS) as Column[])), { minLength: 1, maxLength: 4 })
    .map((items) => ({ sql: `json_array(${items.join(",")})`, state: "array without NULLs" })),
  fc.tuple(binary, fc.constantFrom(...Object.keys(COLUMNS))).map(([kind, column]) => ({
    sql: `to_${kind}(${column})`,
    state: "array",
  })),
  fc
    .tuple(
      fc.constantFrom("j", "jb"),
      fc.array(
        fc.constantFrom(
          "'b'",
          "'a'",
          "'id'",
          "'name'",
          "'deep'",
          "'none'",
          "s",
          "0",
          "-1",
          "nullif(id%3,1)",
        ),
        { minLength: 1, maxLength: 2 },
      ),
      fc.constantFrom("->", "->>"),
    )
    .map(([document, path, last]) => ({
      sql: path.reduce<string>(
        (sql, key, k) => `(${sql}${k === path.length - 1 ? last : "->"}(${key}))`,
        document,
      ),
      state: path.some((key) => key === "s" || key.startsWith("nullif"))
        ? "column selector"
        : "JSON read",
    })),
  fc.constantFrom(
    { sql: "row_to_json(q)", state: "record" },
    { sql: "row_to_json(q,true)", state: "record" },
    { sql: "to_jsonb(q)", state: "record" },
    { sql: "j::text::jsonb", state: "document cast" },
    { sql: "jb::text::json", state: "document cast" },
    { sql: "s::json", state: "row error" },
    { sql: "j->'b'", state: "JSON read" },
    { sql: "j->>'name'", state: "JSON read" },
    { sql: "j->'deep'->>'id'", state: "JSON read" },
    { sql: "jb->>'name'", state: "JSON read" },
    { sql: "jb->-1", state: "JSON read" },
  ),
);
it.each(seedsFor("next-json-batch", [0xb724, 0xb725]))(
  "writes a batch as PostgreSQL writes its rows (seed %i)",
  async (seed) => {
    const reach = createReach<string>("batched JSON text", JSON_BATCH_REACH);
    const random = mulberry32(seed);
    const small = await table(90, random, false),
      escaped = await table(70, random, true);
    await fc.assert(
      fc.asyncProperty(
        fc.array(expression, { minLength: 1, maxLength: 3 }),
        fc.boolean(),
        fc.constantFrom("", " WHERE id%3<>1", " WHERE i>0 AND id<60"),
        run,
        async (built, escapes, filter, how) => {
          reach.beginHistory();
          const from = escapes ? escaped : small;
          const result = await compare(
            `SELECT id,${built.map(({ sql }, k) => `(${sql})::text c${String(k)}`).join(",")} FROM ${from} q${filter} ORDER BY id`,
            how,
          );
          if (how.hurried) reach.reach("every slice due");
          if (how.spool) reach.reach("spooled plan");
          if (refusals > 0) reach.reach("a refused growth");
          for (const { sql, state } of built) {
            if (state !== "row error" && "rows" in result) reach.reach(state);
            if ("rows" in result && /\b[mb]\b/u.test(sql)) reach.reach("wide coefficient");
          }
          if ("state" in result) reach.reach("row error");
          else {
            if (escapes && built.some(({ sql }) => /\bs\b/u.test(sql)))
              reach.reach("escapes past the batch's bound");
            if (filter !== "") reach.reach("selected rows");
          }
        },
      ),
      {
        seed,
        numRuns: 220,
        examples: [
          [[{ sql: "json_build_object('s',s,'s2',s)", state: "constant keys" }], true, "", PLAIN],
          [
            [{ sql: "json_build_object(s,m)", state: "column keys" }],
            false,
            " WHERE id%3<>1",
            PLAIN,
          ],
          [[{ sql: "s::json", state: "row error" }], false, "", PLAIN],
        ],
      },
    );
    reach.assertReached();
  },
  120000,
);

it("falls back to the measured pass wherever a growth is refused", async () => {
  // Every third row is one the batch writer leaves to the resumable kernel, and the escapes of
  // the others outgrow its first buffer: a refusal comes before, between and after such rows.
  await both("CREATE TABLE refused_growth(id INTEGER PRIMARY KEY,s TEXT,n NUMERIC,d TEXT)");
  await both(
    `INSERT INTO refused_growth SELECT g,repeat(chr(1),50),CASE WHEN g%3=1 THEN 0.000000000000000000012 ELSE g END,CASE WHEN g%3=1 THEN '{"k":"'||repeat('w',5000)||'"}' ELSE '{"k":"'||repeat('v',90)||'"}' END FROM generate_series(1,60) x(g)`,
  );
  let reached = 0;
  for (const value of [
    "json_build_object('n',n,'s',s)",
    "jsonb_build_object('n',n,'s',s)",
    "json_build_array(n,s)",
    "to_jsonb(q)",
    "d::json->>'k'",
    "d::json->'k'",
  ])
    for (let refused = 1; refused <= 12; refused++)
      // In one batch, and in two: the second starts from the buffers the first grew.
      for (const source of ["refused_growth", "halves"]) {
        const result = await compare(
          `WITH halves AS (SELECT * FROM refused_growth WHERE id<=30 UNION ALL SELECT * FROM refused_growth WHERE id>30) SELECT id,(${value})::text v FROM ${source} q ORDER BY id`,
          { ...PLAIN, refused },
        );
        expect(result).toHaveProperty("rows");
        reached += refusals;
      }
  expect(reached).toBeGreaterThan(30);
  // Reading a JSON column validates each document, in the fallback too. One batch: a document that
  // nests too deep for its writer, plain ones whose growth is refused, and one with an escape no
  // text can hold.
  await both("CREATE TABLE refused_read(id INTEGER PRIMARY KEY,j JSON)");
  const plain = `{"k":"${"v".repeat(900)}"}`,
    deep = `{"k":"v","d":${"[".repeat(600)}${"]".repeat(600)}}`,
    invalid = String.raw`{"k":"v","z":"\u0000"}`;
  await both(
    `INSERT INTO refused_read VALUES (1,'${deep}'),(2,'${plain}'),(3,'${plain}'),(4,'${invalid}')`,
  );
  for (let refused = 1; refused <= 12; refused++)
    for (const read of ["j->>'k'", "j->'k'"])
      expect(
        await compare(`SELECT id,(${read})::text v FROM refused_read ORDER BY id`, {
          ...PLAIN,
          refused,
        }),
      ).toEqual({ state: "22P05" });
});

it("reads no field of a JSON document with an escape it cannot hold, as PostgreSQL", async () => {
  await both("CREATE TABLE escapes_nul(id INTEGER PRIMARY KEY,j JSON)");
  await both(
    String.raw`INSERT INTO escapes_nul VALUES (1,'{"a":1}'),(2,'{"a":2,"z":"\u0000"}'),(3,'{"a":3}')`,
  );
  for (const read of ["j->'a'", "j->>'a'"])
    for (const [where, state] of [
      ["", "22P05"],
      [" WHERE id<>2", undefined],
    ] as const) {
      const result = await compare(`SELECT id,(${read})::text v FROM escapes_nul${where}`, PLAIN);
      expect("state" in result ? result.state : undefined).toBe(state);
    }
});

const AGGREGATES = [
  "json_agg(V)",
  "jsonb_agg(V)",
  "json_agg_strict(V)",
  "jsonb_agg_strict(V)",
  "json_object_agg(K,V)",
  "jsonb_object_agg(K,V)",
  "json_object_agg_strict(K,V)",
  "jsonb_object_agg_strict(K,V)",
  "json_object_agg_unique(K,V)",
  "json_object_agg(N,V)",
  "jsonb_object_agg(N,V)",
  "string_agg(V::text,'; ')",
  "array_agg(V)",
  "array_agg(ARRAY[id,N])",
  "json_agg(q)",
] as const;
const VALUE_COLUMNS = ["id", "s", "f", "m", "js", "o", "d", "t"];
interface Groups {
  readonly count: number;
  readonly each: number;
  readonly width: number;
}
const groups: fc.Arbitrary<Groups> = fc.constantFrom(
  { count: 120, each: 1, width: 3 },
  { count: 40, each: 5, width: 20 },
  { count: 3, each: 1500, width: 60 },
  { count: 2, each: 4, width: 40_000 },
  { count: 2, each: 2, width: 90_000 },
);
it.each(seedsFor("next-json-groups", [0xb726, 0xb727]))(
  "builds one value a group whatever its length (seed %i)",
  async (seed) => {
    const reach = createReach<string>("grouped JSON, array and text values", JSON_GROUP_REACH);
    const made = new Map<Groups, string>();
    /** `n` repeats every third row of a group. `count` groups of `each` rows; a value of `width` bytes with an escape a row. */
    const grouped = async (shape: Groups): Promise<string> => {
      const known = made.get(shape);
      if (known !== undefined) return known;
      const name = `groups_${String(tables++)}`,
        { count, each, width } = shape;
      await both(
        `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,g INTEGER,k TEXT,n INTEGER,s TEXT,f DOUBLE PRECISION,m NUMERIC(20,4),js JSONB,o BOOLEAN,d DATE,t TIMESTAMP)`,
      );
      const rows = Array.from({ length: count * each }, (_, x) => {
        const hash = hex32(x),
          text = hash.repeat(Math.max(1, Math.floor(width / 32))) + '"',
          day = `DATE '2020-01-01'+${String(x % 99)}`;
        return `(${String(x)},${String(x % count)},'${x % 7 === 3 ? "same" : hash}',${String(Math.floor(x / count) % 3)},${x % 5 === 2 ? "NULL" : `'${text}'`},${String(x / 8)},${String(x / 4)},'{"b":${String(x)},"a":[1, 2]}',${String(x % 2 === 0)},${day},TIMESTAMP '2020-01-01 00:00:00.5')`;
      });
      for (let from = 0; from < rows.length; from += 500)
        await both(`INSERT INTO ${name} VALUES ${rows.slice(from, from + 500).join(",")}`);
      made.set(shape, name);
      return name;
    };
    await fc.assert(
      fc.asyncProperty(
        groups,
        fc.array(fc.tuple(fc.constantFrom(...AGGREGATES), fc.constantFrom(...VALUE_COLUMNS)), {
          minLength: 1,
          maxLength: 2,
        }),
        fc.constantFrom("", " ORDER BY id DESC", " ORDER BY s DESC,id"),
        fc.constantFrom("", " FILTER(WHERE id%3=0)"),
        fc.integer({ min: 0, max: 9 }),
        fc.constantFrom("", "", "json_build_object('v',V,'g',g)", "jsonb_build_array(g,V)"),
        run,
        async (shape, calls, order, filter, nullKey, nest, how) => {
          reach.beginHistory();
          const from = await grouped(shape);
          // A yield at every check of many rows or bytes says no more than at those of a few.
          const hurried = how.hurried && shape.each * shape.width < 1000;
          const key = nullKey === 0 ? "CASE WHEN id=1 THEN NULL ELSE k END" : "k";
          const list = calls.map(([call, named], i) => {
            // The engine has no arrays of JSONB (0A000).
            const column = call.startsWith("array_agg") && named === "js" ? "m" : named;
            const sql = call
              .replace(/\bK\b/u, key)
              .replace(/\bN\b/u, "n")
              .replace(/\bV\b/u, column);
            // The order of input is part of the value: state it unless rows come in key order.
            const aggregate = `${sql.slice(0, -1)}${order === "" ? " ORDER BY id" : order})${filter}`;
            // Nor a JSON constructor over an array (0A000).
            const nested = nest !== "" && !call.startsWith("array_agg");
            const ordered = nested ? nest.replace("V", () => aggregate) : aggregate;
            return `md5(v${String(i)}::text) h${String(i)},length(v${String(i)}::text) l${String(i)},left(v${String(i)}::text,300) t${String(i)}`.replaceAll(
              `v${String(i)}`,
              ordered,
            );
          });
          const result = await compare(
            `SELECT g,${list.join(",")} FROM ${from} q GROUP BY g ORDER BY g`,
            { ...how, hurried },
          );
          const names = calls.map(([call]) => call);
          const some = (part: string): boolean => names.some((name) => name.includes(part));
          if ("state" in result) {
            if (nullKey === 0) reach.reach("NULL key error");
            if (some("unique") && shape.each > 7) reach.reach("repeated key error");
            return;
          }
          if (hurried) reach.reach("every slice due");
          if (how.spool) reach.reach("spooled plan");
          if (nest !== "" && names.some((name) => !name.startsWith("array_agg")))
            reach.reach("constructor over an aggregate");
          if (shape.each === 1) reach.reach("one row a group");
          if (shape.count > 30) reach.reach("several groups a batch");
          if (shape.each > 1000) {
            reach.reach("group across batches");
            if (some("jsonb_object_agg(K")) reach.reach("externally sorted members");
          }
          const wide = calls.some(([, column]) => column === "s");
          if (wide && shape.each * shape.width > 65536) reach.reach("group longer than a fragment");
          if (wide && shape.width > 65536) reach.reach("value longer than a fragment");
          if (some("jsonb_object_agg") && shape.each < 1000)
            reach.reach("ordered members in memory");
          if (some("jsonb_object_agg(N") && filter === "") {
            if (shape.each > 1000) reach.reach("repeated member keys");
            else if (shape.each > 3) reach.reach("repeated member keys in memory");
          }
          if (some("strict")) reach.reach("omitted NULL members");
          if (order !== "") reach.reach("ordered input");
          if (some("array_agg(V)")) {
            reach.reach("array");
            if (wide) reach.reach("NULL elements");
          }
          if (some("ARRAY[")) reach.reach("array of arrays");
          if (some("string_agg")) reach.reach("string");
          if (filter !== "" && shape.each < 3) reach.reach("empty group");
        },
      ),
      {
        seed,
        numRuns: 110,
        examples: [
          [
            { count: 3, each: 1500, width: 60 },
            [["jsonb_object_agg(K,V)", "s"]],
            "",
            "",
            5,
            "",
            PLAIN,
          ],
          [
            { count: 3, each: 1500, width: 60 },
            [["json_object_agg_unique(K,V)", "id"]],
            "",
            "",
            5,
            "",
            PLAIN,
          ],
          [
            { count: 40, each: 5, width: 20 },
            [["jsonb_object_agg(K,V)", "m"]],
            "",
            "",
            0,
            "",
            PLAIN,
          ],
        ],
      },
    );
    reach.assertReached();
  },
  240000,
);

it("reads 5 KiB, 64 KiB, and >64 KiB JSON and JSONB documents identically to PostgreSQL", async () => {
  await both("CREATE TABLE wide_docs(id INTEGER PRIMARY KEY, j JSON, jb JSONB)");
  const doc300 = `{${Array.from({ length: 300 }, (_, i) => `"f${String(i)}":"v${String(i)}"`).join(",")}}`;
  const pad64k = "a".repeat(65536 - '{"pad":"","k":"z"}'.length);
  const doc64k = `{"pad":"${pad64k}","k":"z"}`;
  const doc70k = `{"pad":"${"b".repeat(70000)}","k":"big"}`;
  const docWideField = `{"k":"${"w".repeat(6000)}","s":"ok"}`;
  for (const [id, d] of [
    [1, doc300],
    [2, doc64k],
    [3, doc70k],
    [4, docWideField],
    [5, null],
  ] as const) {
    const lit = d === null ? "NULL" : quote(d);
    await both(`INSERT INTO wide_docs VALUES (${String(id)}, ${lit}, ${lit})`);
  }
  for (const how of [PLAIN, { spool: false, hurried: true }, { spool: true, hurried: false }]) {
    await compare(
      "SELECT id, j->>'f299' a, jb->>'f299' b, j->>'k' c, jb->>'k' d, (jb->'k')::text e, jb->>'missing' m FROM wide_docs ORDER BY id",
      how,
    );
  }
  await both("CREATE TABLE wide_bad(id INTEGER PRIMARY KEY, j JSON)");
  await both(
    `INSERT INTO wide_bad VALUES (1, ${quote(doc300)}), (2, ${quote(`{"pad":"${"x".repeat(5000)}","z":"\\u0000"}`)})`,
  );
  await compare("SELECT id, j->>'pad' FROM wide_bad ORDER BY id", PLAIN);
}, 60_000);
