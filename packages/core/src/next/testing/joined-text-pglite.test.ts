/**
 * Values joined into text against PostgreSQL: `a || b || c`, casts to TEXT, `concat`, `concat_ws`
 * and `format`, in SELECT lists, WHERE, GROUP BY and ORDER BY. The rows are generated too: a
 * column writer prints a batch in one pass and leaves what it does not know (a coefficient past a
 * double, a wide scale) to the general kernel, so both are reached and declared.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, it, vi } from "vitest";
import { createReach, JOINED_TEXT_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, pick, PLAIN, quote, run } from "./expression-oracle.test.fixture.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

const COLUMNS = {
  i: "INTEGER",
  b: "BIGINT",
  f: "DOUBLE PRECISION",
  r: "REAL",
  n: "NUMERIC",
  m: "NUMERIC(20,4)",
  w: "NUMERIC(18,2)",
  s: "TEXT",
  c: "TEXT",
  v: "VARCHAR(12)",
  o: "BOOLEAN",
  d: "DATE",
  t: "TIMESTAMP",
  z: "TIMESTAMPTZ",
  h: "TIME",
  p: "INTERVAL",
  u: "UUID",
} as const;
type Column = keyof typeof COLUMNS;
const TEXTS = ["", "x", "it's", "tab\t\n", "汉😃é", "%s", "q".repeat(47), "é".repeat(60)];
function cell(column: Column, random: () => number): string {
  if (random() < 0.15) return "NULL";
  const integer = Math.floor(random() * 2_000_000) - 1_000_000;
  switch (column) {
    case "i":
      return pick(random, [String(integer), "0", "-2147483648", "2147483647"]);
    case "b":
      return pick(random, [String(integer), "9007199254740993", "-9223372036854775808"]);
    case "f":
      return `'${String(pick(random, [integer / 100, random() * 10 ** (60 * random() - 30), 1e15, NaN, -Infinity]))}'::float8`;
    case "r":
      return `'${pick(random, [String(integer / 8), "-0", "1e20", "3.4e-5", "NaN"])}'::real`;
    case "n":
      return pick(random, [
        `${String(integer)}.50`,
        "0.000000000000000000012",
        "-1.10",
        "-0.5",
        "'NaN'",
        "'-Infinity'",
        "9007199254740993.1",
        "12345678901234567890123456789012345678",
      ]);
    case "m":
      return pick(random, [`${String(integer)}.1234`, "1234567890123456.7891", "0", "-0.0001"]);
    case "w":
      return pick(random, [`${String(integer)}.05`, "90071992547409.93", "-9007199254740.99"]);
    case "s":
      return quote(pick(random, TEXTS));
    case "c":
      return quote(pick(random, ["new", "paid", "é"]));
    case "v":
      return quote(pick(random, ["", "twelve bytes", "é é"]));
    case "o":
      return pick(random, ["true", "false"]);
    case "d":
      return pick(random, [
        `DATE '2000-01-01'+${String(integer % 9000)}`,
        "'0001-01-01'",
        "'9999-12-31'",
        "'10000-01-01'",
        "'0044-03-15 BC'",
        "'infinity'",
      ]);
    case "t":
    case "z":
      return pick(random, [
        `'${new Date(integer * 1_000_003).toISOString().slice(0, 23)}'`,
        "'1999-12-31 23:59:59.999999'",
        "'2000-02-29 00:00:00.000001'",
        "'0001-01-01 00:00:00'",
        "'0044-03-15 01:02:03 BC'",
        "'-infinity'",
      ]);
    case "h":
      return pick(random, ["'00:00:00'", "'23:59:59.5'", "'24:00:00'"]);
    case "p":
      return pick(random, ["'1 year -2 days 03:00:00.5'", "'0'"]);
    case "u":
      return "'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'";
  }
}
const columns = Object.entries(COLUMNS) as Array<[Column, string]>;
async function table(name: string, rows: number, random: () => number): Promise<string> {
  await oracle.both(
    `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,${columns.map(([key, type]) => `${key} ${type}`).join(",")})`,
  );
  const values = Array.from(
    { length: rows },
    (_, id) => `(${String(id)},${columns.map(([key]) => cell(key, random)).join(",")})`,
  );
  await oracle.both(`INSERT INTO ${name} VALUES ${values.join(",")}`);
  return name;
}

interface Built {
  readonly sql: string;
  readonly states: readonly string[];
}
const column = fc.constantFrom(...columns.map(([key]) => key));
const CONSTANTS = ["'-'", "''", "'é 汉'", "'%'"];
/** An operand of `||`. */
const operand: fc.Arbitrary<Built> = fc.oneof(
  fc.constantFrom("s", "c", "v").map((sql) => ({ sql, states: [] })),
  column.map((x) => ({ sql: `${x}::text`, states: ["cast operand"] })),
  fc.constantFrom("i", "m", "o", "s").map((x) => ({
    sql: `coalesce(${x}::text,'none')`,
    states: ["computed operand"],
  })),
  // Computed coefficients come as doubles, 128-bit parts or bigints, by their width.
  fc.constantFrom("(b::numeric)", "(n*n)", "(w*w)", "(w+0.01)", "(b*b::numeric)").map((x) => ({
    sql: `${x}::text`,
    states: ["computed operand"],
  })),
  fc.constantFrom(...CONSTANTS).map((sql) => ({ sql, states: ["constant operand"] })),
);
const nullOperand: Built = { sql: "NULL::text", states: ["NULL constant"] };
const joined = (parts: readonly Built[], right: boolean): Built => ({
  sql: right
    ? parts.map(({ sql }) => sql).join("||(") + ")".repeat(parts.length - 1)
    : parts.map(({ sql }) => sql).join("||"),
  states: [
    ...parts.flatMap(({ states }) => states),
    ...(parts.length > 2 ? ["several operators"] : []),
    ...(right && parts.length > 2 ? ["nested on the right"] : []),
  ],
});
const argument = fc.oneof(
  { weight: 5, arbitrary: column },
  { weight: 1, arbitrary: fc.constantFrom(...CONSTANTS, "NULL", "17", "2.50", "true") },
);
const args = fc.array(argument, { minLength: 1, maxLength: 5 });
const expression: fc.Arbitrary<Built> = fc.oneof(
  {
    weight: 4,
    arbitrary: fc
      .tuple(
        fc.array(operand, { minLength: 1, maxLength: 4 }),
        fc.boolean(),
        fc.integer({ min: 0, max: 9 }),
      )
      // A text column first: two constants alone are folded before they run.
      .map(([parts, right, x]) =>
        joined([{ sql: "s", states: [] }, ...parts, ...(x === 0 ? [nullOperand] : [])], right),
      ),
  },
  fc
    .oneof(column, fc.constantFrom("(b::numeric)", "(w*w)", "(n*n)"))
    .map((x) => ({ sql: `${x}::text`, states: ["cast"] })),
  args.map((list) => ({ sql: `concat(${list.join(",")})`, states: ["concat"] })),
  fc.tuple(fc.constantFrom("', '", "''", "'é'", "NULL", "c"), args).map(([separator, list]) => ({
    sql: `concat_ws(${separator},${list.join(",")})`,
    states: ["concat_ws", ...(separator === "c" ? ["separator from a column"] : [])],
  })),
  fc.tuple(fc.constantFrom("[%s]", "%s", "%%%s é ", "%5s", "%L"), args).map(([piece, list]) => ({
    sql: `format(${quote(piece.repeat(list.length))},${list.join(",")})`,
    states: [piece === "%5s" || piece === "%L" ? "format with other fields" : "format"],
  })),
  fc.constantFrom("format('%s %s',i)", "format('%x',i)").map((sql) => ({ sql, states: [] })),
  fc.constantFrom("length(s||c)", "octet_length(s||v)").map((sql) => ({ sql, states: ["length"] })),
);
it.each(seedsFor("next-joined-text", [0x7e41, 0x7e42]))(
  "joins values as PostgreSQL prints them (seed %i)",
  async (seed) => {
    const reach = createReach<string>("values joined into text", JOINED_TEXT_REACH);
    const random = mulberry32(seed),
      name = `t${String(seed)}`;
    const stored = await table(`${name}s`, 130, random);
    await oracle.flush();
    const recent = await table(`${name}r`, 90, random);
    await fc.assert(
      fc.asyncProperty(
        fc.array(expression, { minLength: 1, maxLength: 3 }),
        fc.boolean(),
        fc.constantFrom("list", "list", "selected", "filter", "group", "order"),
        run,
        async (built, segment, place, how) => {
          reach.beginHistory();
          const from = segment ? stored : recent,
            [first] = built,
            list = built.map(({ sql }, k) => `${sql} c${String(k)}`).join(",");
          if (first === undefined) return;
          const where = `(${first.sql})::text<>'x'`;
          const result = await oracle.compare(
            place === "group"
              ? `SELECT ${first.sql} k,count(*)::int c,min(id) m FROM ${from} GROUP BY ${first.sql} ORDER BY m`
              : `SELECT id,${list} FROM ${from}${
                  place === "selected"
                    ? " WHERE id%3<>1"
                    : place === "filter"
                      ? ` WHERE ${where}`
                      : ""
                } ORDER BY ${place === "order" ? `${first.sql} DESC,` : ""}id`,
            how,
          );
          if ("state" in result) {
            reach.reach("row error");
            return;
          }
          for (const { sql, states } of place === "group" ? [first] : built) {
            for (const state of states) reach.reach(state);
            if (/\b[nmwb]\b/u.test(sql)) reach.reach("coefficient past a double");
            if (/\b[dtz]\b/u.test(sql)) reach.reach("year outside 1 to 9999");
          }
          if (place !== "list") reach.reach(place);
          reach.reach(segment ? "stored rows" : "recent rows");
          if (how.hurried) reach.reach("every slice due");
          if (how.spool) reach.reach("spooled plan");
        },
      ),
      {
        seed,
        numRuns: 260,
        examples: [
          [[{ sql: "s||'-'||i::text||'-'||m::text", states: [] }], true, "list", PLAIN],
          [[{ sql: "concat_ws('-',s,NULL,i,m,o)", states: [] }], true, "group", PLAIN],
          [[{ sql: "format('%s %s',i)", states: [] }], false, "list", PLAIN],
        ],
      },
    );
    reach.assertReached();
  },
  120000,
);
