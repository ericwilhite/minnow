/**
 * Prefix minus and a numeric constant's trailing point, as PostgreSQL reads them (PGlite 18.3).
 *
 * Law (PostgreSQL 18, sql-syntax-lexical "Operator Precedence" and gram.y; numeric_in):
 * - `::` binds tighter than prefix `-`: `-'1.5'::numeric` is -('1.5'::numeric), `-1.5::int` is
 *   -(1.5::int) = -2, `-2::text` is - applied to text (42883), and `-9223372036854775808::int8`
 *   casts 9223372036854775808 first (22003). Before, the shared front end read `(-x)::t`, so the
 *   minus met an untyped literal or parameter as an integer (22P02 "type integer: 1.5").
 * - Prefix `-` keeps its operand's type (`-` is a unary operator per type): `-c` of a smallint is
 *   a smallint, and 22003 for -32768; of a real, a real. An operand of unknown type (`-'1'`,
 *   `-$1`, `-NULL`) has no single operator: 42725.
 * - A constant with a point and no digits after it adds no fraction digit: `5.` is the numeric 5,
 *   `5.e1` is 50, `1_000.` is 1000.
 * The 0.x engine keeps its own reading (it shares the parser; the change runs only under
 * `compileWithDeclaredTypes`, which only next/ uses).
 *
 * Each case runs on PGlite and on next/: the same SQLSTATE, or the same result type and text.
 *
 * The pinned grids below cover operand × cast × form in a plain select list. The property at the
 * end adds the statement context as a generator dimension (#99 r1 review): the front end rewrites
 * a select list beside a window function (`desugarWindows` computes each window-free subtree as a
 * hidden column) and tokenizes a statement with a placeholder a second time
 * (`namedPlaceholders`), and either can lose the minus's reading.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, NEXT_MINUS_POINT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import { publicOwner } from "./public-owner.test.fixture.js";

let pg: PGlite;
let owner: Awaited<ReturnType<typeof publicOwner>>;
let db: MinnowDatabaseClient;

const SETUP = [
  "CREATE TABLE m (id integer PRIMARY KEY, si smallint, i integer, g bigint, n numeric, n31 numeric(3, 1), r real, f double precision)",
  "INSERT INTO m VALUES (1, 7, 7, 7, 2.50, 2.5, 2.5, 2.5), (2, -32768, -2147483648, -9223372036854775808, 0, -0.5, -0.5, -0.5)",
  // One row each, for the property: next/ evaluates a window's argument and a decorrelated
  // subquery's select list on rows PostgreSQL never evaluates (WINDOW_AND_DECORRELATED_ARGS_
  // EVALUATED_EAGERLY, on main too), so each of its statements reads a one-row table.
  "CREATE TABLE m1 (id integer PRIMARY KEY, si smallint, i integer, g bigint, n numeric, n31 numeric(3, 1), r real, f double precision)",
  "INSERT INTO m1 SELECT * FROM m WHERE id = 1",
  "CREATE TABLE m2 (id integer PRIMARY KEY, si smallint, i integer, g bigint, n numeric, n31 numeric(3, 1), r real, f double precision)",
  "INSERT INTO m2 SELECT * FROM m WHERE id = 2",
];

beforeAll(async () => {
  pg = new PGlite();
  await pg.waitReady;
  owner = await publicOwner();
  db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  for (const statement of SETUP) {
    await pg.exec(statement);
    await db.execute(statement);
  }
}, 60_000);

afterAll(async () => {
  await pg.close();
  await owner.close();
});

type Outcome = string;
type Case = readonly [expression: string, params: readonly string[], row?: number];

/**
 * A float as the value it names: PostgreSQL writes a real's shortest float4 text (`-9.223372e+18`),
 * next/ returns the number (-9223372036854775808).
 */
const outcome = (type: string, text: string): Outcome =>
  `${type} ${
    text === "null"
      ? text
      : type === "real"
        ? String(Math.fround(Number(text)))
        : type === "double precision"
          ? String(Number(text))
          : text
  }`;

/** PostgreSQL's answer: its SQLSTATE, or each column's type and text. */
async function postgres(expression: string, params: readonly string[], row: number) {
  try {
    const result = await pg.query<Array<string | null>>(
      `SELECT pg_typeof(${expression})::text, (${expression})::text FROM m WHERE id = ${String(row)}`,
      [...params],
      { rowMode: "array" },
    );
    const [type, text] = result.rows[0] ?? [];
    return outcome(String(type), text === null ? "null" : String(text));
  } catch (error) {
    return String((error as { code?: string }).code);
  }
}

async function next(expression: string, params: readonly string[], row: number) {
  try {
    const result = await db.execute(`SELECT ${expression} FROM m WHERE id = ${String(row)}`, [
      ...params,
    ]);
    const type = (result.columns[0]?.sqlType ?? "").replace(/^numeric\(.*\)$/u, "numeric");
    const value = result.tuples()[0]?.[0];
    return outcome(
      type,
      value === null ? "null" : typeof value === "object" ? JSON.stringify(value) : String(value),
    );
  } catch (error) {
    return String((error as { sqlState?: string }).sqlState);
  }
}

async function compare(cases: readonly Case[]) {
  const mismatches: string[] = [];
  for (const [expression, params, row = 1] of cases) {
    const expected = await postgres(expression, params, row);
    const actual = await next(expression, params, row);
    if (actual !== expected)
      mismatches.push(
        `${expression} ${JSON.stringify(params)}: PostgreSQL ${expected}, next/ ${actual}`,
      );
  }
  expect(mismatches).toEqual([]);
  return cases.length;
}

// Operands of each kind a cast follows: an untyped literal, an untyped parameter, an integer
// and a numeric constant, and the bounds whose negation overflows.
const OPERANDS: readonly Case[] = [
  ["'7'", []],
  ["'2.5'", []],
  ["$1", ["7"]],
  ["$1", ["-2.5"]],
  ["7", []],
  ["2.5", []],
  ["'-32768'", []],
  ["'-2147483648'", []],
  ["'-9223372036854775808'", []],
  ["9223372036854775808", []],
];
// A text operand cast to real or double precision is outside next/ (0A000 "casts from text",
// with or without a minus); those operands meet the float types as constants only.
const TEXT_OPERAND = /^'|^\$1$/u;
const TARGETS = [
  "smallint",
  "integer",
  "bigint",
  "numeric",
  "numeric(3,1)",
  "real",
  "double precision",
  "text",
];
const FORMS: ReadonlyArray<(x: string) => string> = [
  (x) => `-${x}`,
  (x) => `- ${x}`,
  (x) => `- -${x}`,
  (x) => `1 - -${x}`,
  (x) => `-${x} * 2`,
  (x) => `-${x}::text`,
];

describe("prefix minus and casts", () => {
  it("binds a cast before the minus, for every operand, target and form", async () => {
    const cases: Case[] = [];
    for (const [operand, params] of OPERANDS)
      for (const target of TARGETS) {
        if (TEXT_OPERAND.test(operand) && (target === "real" || target === "double precision"))
          continue;
        for (const form of FORMS) cases.push([form(`${operand}::${target}`), params]);
      }
    expect(await compare(cases)).toBe(396);
  }, 120_000);

  it("keeps the operand's type, and refuses an operand of unknown type", async () => {
    const columns = ["si", "i", "g", "n", "n31", "r", "f"];
    const cases: Case[] = [
      ...columns.map((c): Case => [`-${c}`, []]),
      ...columns.map((c): Case => [`-(${c} + ${c})`, []]),
      // Row 2 holds each integer type's minimum, whose negation is 22003.
      ...columns.map((c): Case => [`-${c}`, [], 2]),
      ["-'1'", []],
      ["-NULL", []],
      ["-$1", ["7"]],
      ["-$1 + 1", ["7"]],
      ["-2147483648", []],
      ["-(2147483648)", []],
      ["-(-2147483648)", []],
      ["- -9223372036854775808", []],
      // COLLATE binds below prefix minus: (-'1') COLLATE "C" meets the unknown operand first.
      [`-'1' COLLATE "C"`, []],
      [`-$1 COLLATE "C"`, ["7"]],
      [`-NULL COLLATE "C"`, []],
    ];
    await compare(cases);
  }, 60_000);

  it("keeps the operand's type beside a window function", async () => {
    // The front end computes a window's select item over hidden columns of an inner block; the
    // minus stays outside them (#99 r1 review: these served integer or double precision).
    const cases: Case[] = [
      ["-min(si) OVER ()::smallint", [], 2],
      ["-sum(i) OVER ()::smallint", []],
      ["-sum(i) OVER ()::real", []],
      ["-max(r) OVER ()::real", []],
      ["-min(i) OVER ()::integer", [], 2],
      ["-lag(si) OVER (ORDER BY id)::smallint", []],
      ["-count(*) OVER ()::smallint", []],
      ["-row_number() OVER ()::integer", []],
      ["-max(si) OVER ()::text", []],
      ["-min(si) OVER ()", [], 2],
      ["-max(r) OVER ()", []],
      ["-lag(si) OVER (ORDER BY id)", []],
    ];
    await compare(cases);
  }, 60_000);

  it("refuses a minus over a placeholder a DEFAULT has none of, as PostgreSQL does (42P02)", async () => {
    for (const statement of [
      "CREATE TABLE e2 (id integer, a numeric DEFAULT -$1)",
      "ALTER TABLE m ADD COLUMN z integer DEFAULT -$1",
    ]) {
      const expected = await pg.exec(statement).then(
        () => "ok",
        (error: unknown) => String((error as { code?: string }).code),
      );
      const actual = await db.execute(statement).then(
        () => "ok",
        (error: unknown) => String((error as { sqlState?: string }).sqlState),
      );
      expect([statement, expected, actual]).toEqual([statement, "42P02", expected]);
    }
  });
});

describe("a numeric constant with a trailing point", () => {
  it("adds no fraction digit and stays numeric", async () => {
    const spellings = [
      "5.",
      "-5.",
      "0.",
      "12.",
      "5.e1",
      "5.E-1",
      "1.e0",
      "1_000.",
      "1_000.e2",
      "12345678901234567890.",
      "5. + 1",
      "5. * 2.0",
      "5./2",
      "5.::text",
      "-5.::integer",
      ".5",
      "5.0",
      // A statement naming a placeholder is tokenized again for its names, as next/ reads it.
      "$1::integer + 1_000.",
      "$1::integer + 1_000.e1",
    ];
    await compare(spellings.map((s): Case => [s, s.includes("$1") ? ["1"] : []]));
  }, 60_000);
});

describe("prefix minus in every statement context", () => {
  type Kind = "column" | "window" | "untyped" | "constant";
  interface Operand {
    readonly text: string;
    readonly kind: Kind;
    readonly params: readonly string[];
    readonly point?: true;
  }
  const operands: readonly Operand[] = [
    // Qualified: next/ does not resolve an unqualified outer column inside a FROM-less subquery
    // (42703, on main too), which the subquery context would otherwise meet.
    ...["si", "i", "g", "n", "r", "f"].map((c): Operand => ({
      text: `m.${c}`,
      kind: "column",
      params: [],
    })),
    // next/ refuses first_value without ORDER BY (42601) and max or sum over numeric (0A000),
    // with or without a minus, so the window operands avoid them.
    { text: "min(si) OVER ()", kind: "window", params: [] },
    { text: "first_value(r) OVER (ORDER BY id)", kind: "window", params: [] },
    { text: "max(r) OVER ()", kind: "window", params: [] },
    { text: "lag(n, 0) OVER (ORDER BY id)", kind: "window", params: [] },
    { text: "sum(i) OVER ()", kind: "window", params: [] },
    { text: "'7'", kind: "untyped", params: [] },
    { text: "'2.5'", kind: "untyped", params: [] },
    { text: "'-32768'", kind: "untyped", params: [] },
    { text: "$1", kind: "untyped", params: ["7"] },
    { text: "$1", kind: "untyped", params: ["-2.5"] },
    { text: "NULL", kind: "untyped", params: [] },
    { text: "7", kind: "constant", params: [] },
    { text: "32768", kind: "constant", params: [] },
    { text: "2.5", kind: "constant", params: [] },
    { text: "5.", kind: "constant", params: [], point: true },
    { text: "1_000.", kind: "constant", params: [], point: true },
    { text: "5.e1", kind: "constant", params: [], point: true },
    { text: "12.e-1", kind: "constant", params: [], point: true },
  ];
  const casts = [
    "",
    "smallint",
    "integer",
    "bigint",
    "numeric",
    "real",
    "double precision",
    "text",
  ];
  const forms: ReadonlyArray<(x: string) => string> = [
    (x) => `-${x}`,
    (x) => `- -${x}`,
    (x) => `-(${x})`,
    (x) => `1 - -${x}`,
    (x) => `-${x} * 2`,
  ];
  const contexts = ["select", "beside a window", "subquery", "cte", "parameter"] as const;
  type Context = (typeof contexts)[number];

  /** The statement for each side, over the one-row table `row` as m: PostgreSQL reads pg_typeof
   * beside the value. */
  function statements(expression: string, context: Context, row: number, params: string[]) {
    const from = `FROM m${String(row)} AS m`;
    switch (context) {
      case "select":
        return {
          pg: `SELECT pg_typeof(${expression})::text, (${expression})::text ${from}`,
          next: `SELECT ${expression} ${from}`,
          params,
        };
      case "beside a window":
        return {
          pg: `SELECT pg_typeof(${expression})::text, (${expression})::text, row_number() OVER () ${from}`,
          next: `SELECT ${expression}, row_number() OVER () ${from}`,
          params,
        };
      case "subquery": {
        // Correlated (m.id), so next/ plans it as an apply, not an init plan (0A000 there).
        const sub = `(SELECT ${expression} WHERE m.id > 0)`;
        return {
          pg: `SELECT pg_typeof(${sub})::text, (${sub})::text ${from}`,
          next: `SELECT ${sub} ${from}`,
          params,
        };
      }
      case "cte":
        return {
          pg: `WITH c AS (SELECT ${expression} AS v ${from}) SELECT pg_typeof(v)::text, v::text FROM c`,
          next: `WITH c AS (SELECT ${expression} AS v ${from}) SELECT v FROM c`,
          params,
        };
      case "parameter": {
        // The row id is a placeholder too, so the statement's text names a `$n`.
        const slot = `$${String(params.length + 1)}::integer`;
        return {
          pg: `SELECT pg_typeof(${expression})::text, (${expression})::text ${from} WHERE m.id = ${slot}`,
          next: `SELECT ${expression} ${from} WHERE m.id = ${slot}`,
          params: [...params, String(row)],
        };
      }
    }
  }

  async function postgresAnswer(sql: string, params: readonly string[]) {
    try {
      const result = await pg.query<Array<string | null>>(sql, [...params], { rowMode: "array" });
      const [type, text] = result.rows[0] ?? [];
      return outcome(String(type), text ?? "null");
    } catch (error) {
      return String((error as { code?: string }).code);
    }
  }

  async function nextAnswer(sql: string, params: readonly string[]) {
    try {
      const result = await db.execute(sql, [...params]);
      const type = (result.columns[0]?.sqlType ?? "").replace(/^numeric\(.*\)$/u, "numeric");
      const value = result.tuples()[0]?.[0];
      return outcome(
        type,
        value === null || value === undefined
          ? "null"
          : typeof value === "object"
            ? JSON.stringify(value)
            : String(value),
      );
    } catch (error) {
      return String((error as { sqlState?: string }).sqlState);
    }
  }

  const draw = fc
    .record({
      operand: fc.constantFrom(...operands),
      cast: fc.constantFrom(...casts),
      form: fc.nat({ max: forms.length - 1 }),
      context: fc.constantFrom(...contexts),
      row: fc.constantFrom(1, 2),
    })
    .filter(
      ({ operand, cast, context }) =>
        // next/ has no casts from text to a float (0A000), with or without a minus.
        !(operand.kind === "untyped" && (cast === "real" || cast === "double precision")) &&
        // A window function inside a scalar subquery would aggregate the outer row.
        !(operand.kind === "window" && context === "subquery"),
    );

  for (const seed of seedsFor("next-minus-point", [0x9901, 0x9902]))
    it(`answers as PostgreSQL in every context (seed ${String(seed)})`, async () => {
      const reach = createReach("next minus and point", NEXT_MINUS_POINT_REACH);
      await fc.assert(
        fc.asyncProperty(draw, async ({ operand, cast, form, context, row }) => {
          reach.beginHistory();
          const shape = forms[form];
          if (shape === undefined) throw new Error(`no form ${String(form)}`);
          const expression = shape(cast === "" ? operand.text : `${operand.text}::${cast}`);
          const sql = statements(expression, context, row, [...operand.params]);
          const expected = await postgresAnswer(sql.pg, sql.params);
          const actual = await nextAnswer(sql.next, sql.params);
          expect(actual, `${sql.next} ${JSON.stringify(sql.params)}`).toBe(expected);
          reach.reach(`${operand.kind} operand`);
          if (operand.point === true) reach.reach("trailing point");
          if (cast !== "") reach.reach("cast before minus");
          reach.reach(
            context === "select" || context === "beside a window"
              ? context === "select"
                ? "select context"
                : "beside a window"
              : `${context} context`,
          );
          if (expected === "42725") reach.reach("refused 42725");
          if (expected === "22003") reach.reach("overflow 22003");
          if (expected.startsWith("smallint ")) reach.reach("smallint kept");
          if (expected.startsWith("real ")) reach.reach("real kept");
          if (expected.startsWith("numeric ")) reach.reach("numeric result");
        }),
        { seed, numRuns: 400 },
      );
      reach.assertReached();
    }, 600_000);
});
