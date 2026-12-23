/**
 * Regular expressions against PostgreSQL over generated patterns: `~` and its kin, SUBSTRING and
 * REGEXP_REPLACE, whose first few values the NFA answers and whose others the byte automata do.
 * `regex-bytes.test.ts` compares the two directly, with stranger patterns.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import { createReach, REGEX_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, pick, quote, run } from "./expression-oracle.test.fixture.js";

vi.setConfig({ testTimeout: heavyTestTimeout(60_000) });

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

const PIECES = ["a", "ab", "b", "c", "Ab", "12", "7", " ", "-", "_", "é", "É", "汉", "😀", "\n"];
const COLUMN_PATTERNS = ["a+", "(b|c)", "[0-9]", "^a.*", "\\w$", "é"];
function row(id: number, random: () => number): string {
  const value = (length: number): string =>
    Array.from({ length: Math.floor(random() * length) }, () => pick(random, PIECES)).join("");
  const or = (text: string): string => (random() < 0.1 ? "NULL" : quote(text));
  return `(${[
    String(id),
    or(value(9)),
    or(pick(random, ["new", "paid 12", "a-b-c", "", "É 汉 7"])),
    or(value(60)),
    or(pick(random, COLUMN_PATTERNS)),
    or(pick(random, ["<\\1>", "", "x"])),
  ].join(",")})`;
}

const atom = fc.oneof(
  {
    weight: 8,
    arbitrary: fc.constantFrom(
      ..."a b c 7 - . [ab] [^a] [a-c1-7] [0-9] \\d \\w \\s \\W [[:alpha:]] [[:upper:]] é 汉 [^é]".split(
        " ",
      ),
      "ab",
      " ",
    ),
  },
  { weight: 1, arbitrary: fc.constantFrom("\\m", "\\M", "\\y") },
);
const times = fc.constantFrom("", "", "", "*", "+", "+", "?", "{2}", "{1,3}", "{2,}");
const part = fc.tuple(atom, times).map(([a, t]) => (/^\\[ymM]$/u.test(a) ? a : a + t));
const sequence = (item: fc.Arbitrary<string>, maxLength: number): fc.Arbitrary<string> =>
  fc.array(item, { minLength: 1, maxLength }).map((parts) => parts.join(""));
const simple = sequence(part, 3);
const group = fc
  .tuple(fc.constantFrom("(", "(", "(?:"), simple, fc.option(simple, { nil: null }), times)
  .map(([open, one, other, t]) => `${open}${other === null ? one : `${one}|${other}`})${t}`);
const pattern = fc
  .tuple(
    fc.constantFrom("", "", "", "^"),
    sequence(fc.oneof({ weight: 3, arbitrary: part }, { weight: 2, arbitrary: group }), 4),
    fc.constantFrom("", "", "", "$"),
  )
  .map((parts) => parts.join(""));

interface Call {
  readonly sql: string;
  readonly states: readonly string[];
}
const column = fc.constantFrom("u", "u", "d", "w");
const patternOf = (built: string, use: number): { sql: string; states: string[] } =>
  use === 0
    ? { sql: "p", states: ["pattern from a column"] }
    : {
        sql: `E${quote(built).replaceAll("\\", "\\\\")}`,
        states: [
          ...(/\((?!\?)/u.test(built) ? ["groups"] : []),
          ...(built.startsWith("^") ? ["anchored"] : []),
          ...(/\\[ymM]/u.test(built) ? ["word boundary"] : []),
          ...(/[é汉]/u.test(built) ? ["pattern past ASCII"] : []),
        ],
      };
const matching: fc.Arbitrary<Call> = fc
  .tuple(column, fc.constantFrom("~", "~*", "!~", "!~*"), pattern, fc.nat({ max: 9 }))
  .map(([c, operator, built, use]) => {
    const { sql, states } = patternOf(built, use);
    return { sql: `${c} ${operator} ${sql}`, states: [...states, "match"] };
  });
const substring: fc.Arbitrary<Call> = fc.tuple(column, pattern).map(([c, built]) => {
  // A pattern from a column is refused here (42883).
  const { sql, states } = patternOf(built, 1);
  return { sql: `substring(${c} from ${sql})`, states: [...states, "substring"] };
});
const replacing: fc.Arbitrary<Call> = fc
  .tuple(
    column,
    pattern,
    fc.nat({ max: 9 }),
    fc.oneof(
      {
        weight: 9,
        arbitrary: fc
          .array(fc.constantFrom("x", "\\1", "\\2", "\\&", "\\\\", "é", "-", "\\0"), {
            maxLength: 4,
          })
          .map((parts) => quote(parts.join(""))),
      },
      { weight: 1, arbitrary: fc.constantFrom("r", "NULL::text") },
    ),
    fc.constantFrom(null, "g", "g", "gi", "gn", "i"),
  )
  .map(([c, built, use, replacement, flags]) => {
    const { sql, states } = patternOf(built, use);
    return {
      sql: `regexp_replace(${c},${sql},${replacement}${flags === null ? "" : `,'${flags}'`})`,
      states: [
        ...states,
        "replace",
        ...(flags?.includes("g") === true ? ["every match replaced"] : []),
        ...(/\\[1-2]/u.test(replacement) ? ["group in the replacement"] : []),
      ],
    };
  });

it.each(seedsFor("next-regex", [0x4e01, 0x4e02]))(
  "matches as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("regular expressions", REGEX_REACH);
    const random = mulberry32(seed),
      name = `r${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,u TEXT,d TEXT,w TEXT,p TEXT,r TEXT)`,
    );
    for (const from of [0, 60]) {
      const rows = Array.from({ length: 60 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      // The first half is read from a segment, the second from recent rows.
      if (from === 0) await oracle.flush();
    }
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.oneof(matching, substring, replacing), { minLength: 1, maxLength: 3 }),
        fc.integer({ min: 0, max: 4 }),
        run,
        async (calls, shape, how) => {
          reach.beginHistory();
          const [first] = calls;
          const result = await oracle.compare(
            shape === 0
              ? `SELECT ${first?.sql ?? ""} k,count(*)::int c FROM ${name} GROUP BY 1 ORDER BY min(id)`
              : `SELECT id,${calls.map(({ sql }, k) => `${sql} c${String(k)}`).join(",")} FROM ${name}${shape === 1 ? " WHERE id%3<>1" : ""} ORDER BY id`,
            how,
          );
          if ("state" in result) return;
          for (const { states } of shape === 0 ? calls.slice(0, 1) : calls)
            for (const state of states) reach.reach(state);
          if (shape === 0) reach.reach("grouping key");
          if (how.spool) reach.reach("spooled plan");
        },
      ),
      { seed, numRuns: 500 },
    );
    reach.assertReached();
  },
  120000,
);
