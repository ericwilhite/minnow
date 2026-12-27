/**
 * Regular expressions against PostgreSQL over generated patterns: `~` and its kin, SUBSTRING and
 * REGEXP_REPLACE, whose first few values the NFA answers and whose others the byte automata do.
 * `regex-bytes.test.ts` compares the two directly, with stranger patterns.
 *
 * Law for what each group holds (PostgreSQL documentation, 9.7.3.5 "Regular Expression Matching
 * Rules", and `parsebranch` and `cdissect` in src/backend/regex): the match is the longest at its
 * first place; inside it, earlier parts take as much as they can before later ones, and
 * neighbouring parts that hold no group are one part, which takes its share as a whole.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, it, vi } from "vitest";
import { heavyTestTimeout } from "./heavy-test-timeout.js";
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
/** Short values of few letters, which a pattern can divide in several ways. */
const DIVIDED = ["a", "a", "b", "b", "ab", "c"];
const COLUMN_PATTERNS = ["a+", "(b|c)", "[0-9]", "^a.*", "\\w$", "é"];
function row(id: number, random: () => number): string {
  const value = (length: number, pieces = PIECES): string =>
    Array.from({ length: Math.floor(random() * length) }, () => pick(random, pieces)).join("");
  const or = (text: string): string => (random() < 0.1 ? "NULL" : quote(text));
  return `(${[
    String(id),
    or(value(9)),
    or(pick(random, ["new", "paid 12", "a-b-c", "", "É 汉 7"])),
    or(value(60)),
    or(pick(random, COLUMN_PATTERNS)),
    or(pick(random, ["<\\1>", "", "x"])),
    or(value(7, DIVIDED)),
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

/** A part of a pattern over few letters: whether it holds a group, and whether its width varies. */
interface Part {
  readonly text: string;
  readonly grouped: boolean;
  readonly varies: boolean;
}
const dividedTimes = fc.constantFrom("", "", "*", "+", "?", "?", "{0}", "{0,1}", "{1,2}", "{2}");
const repeated = (inside: fc.Arbitrary<Part>, open: string, close: string): fc.Arbitrary<Part> =>
  fc.tuple(inside, dividedTimes).map(([{ text, grouped, varies }, t]) => ({
    text: `${open}${text}${close}${t}`,
    grouped: grouped || open === "(",
    varies: varies || !["", "{0}", "{2}"].includes(t),
  }));
const letters = fc
  .constantFrom("a", "b", ".", "[ab]", "[^c]")
  .map((text): Part => ({ text, grouped: false, varies: false }));
const words = fc
  .constantFrom("ab", "a|ab", "ab|b", "a*b", "a?", "ab?|b", "|a")
  .map((text): Part => ({ text, grouped: false, varies: !["ab", "a*b"].includes(text) }));
const together = (item: fc.Arbitrary<Part>): fc.Arbitrary<Part> =>
  fc.array(item, { minLength: 2, maxLength: 3 }).map((parts) => ({
    text: parts.map(({ text }) => text).join(""),
    grouped: parts.some(({ grouped }) => grouped),
    varies: parts.some(({ varies }) => varies),
  }));
const plainPart = fc.oneof(repeated(letters, "", ""), repeated(words, "(?:", ")"));
const groupPart = repeated(fc.oneof(letters, words, together(plainPart)), "(", ")");
const nestedPart = fc
  .tuple(together(fc.oneof(plainPart, groupPart)), fc.constantFrom("(", "(?:"))
  .chain(([inside, open]) => repeated(fc.constant(inside), open, ")"));
const anyPart = fc.oneof(
  { weight: 4, arbitrary: plainPart },
  { weight: 3, arbitrary: groupPart },
  { weight: 1, arbitrary: nestedPart },
);
/** Parts side by side before one with a group, sometimes around a group that is repeated no times. */
const beside = fc
  .tuple(
    plainPart,
    fc.constantFrom("", "", "(b){0}", "(?:(a)|b){0}"),
    plainPart,
    fc.oneof(groupPart, nestedPart),
    fc.array(anyPart, { maxLength: 2 }),
  )
  .map(([first, between, second, group, rest]) => ({
    parts: [first, second, group, ...rest],
    text: [first.text, between, second.text, group.text, ...rest.map(({ text }) => text)].join(""),
    between: between !== "",
  }));
/** A pattern whose groups depend on how the match is divided between its parts. */
const divided = fc
  .oneof(
    beside,
    fc.array(anyPart, { minLength: 2, maxLength: 5 }).map((parts) => ({
      parts,
      text: parts.map(({ text }) => text).join(""),
      between: false,
    })),
  )
  .map(({ parts, text, between }) => {
    const plain = ({ grouped, varies }: Part): boolean => varies && !grouped;
    const neighbours =
      parts.some(({ grouped }) => grouped) &&
      parts.some((item, at) => at > 0 && plain(item) && plain(parts[at - 1] ?? item));
    return {
      text,
      states: [
        ...(neighbours ? ["parts without a group side by side"] : []),
        ...(neighbours && between ? ["a group repeated no times between them"] : []),
        ...(/\((?!\?)[^)]*\((?!\?)/u.test(text) ? ["a group in a group"] : []),
        ...(/\([^()]*\)[*+{]/u.test(text) ? ["a group repeated"] : []),
      ],
    };
  });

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
const division: fc.Arbitrary<Call> = fc
  .tuple(divided, fc.constantFrom("substring", "first", "every", "match"))
  .map(([{ text, states }, use]) => {
    const groups = "<\\1|\\2|\\3|\\&>";
    return {
      sql: {
        substring: `substring(s from '${text}')`,
        first: `regexp_replace(s,'${text}','${groups}')`,
        every: `regexp_replace(s,'${text}','${groups}','g')`,
        match: `s ~ '^(${text})$'`,
      }[use],
      states,
    };
  });

it.each(seedsFor("next-regex", [0x4e01, 0x4e02]))(
  "matches as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("regular expressions", REGEX_REACH);
    const random = mulberry32(seed),
      name = `r${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,u TEXT,d TEXT,w TEXT,p TEXT,r TEXT,s TEXT)`,
    );
    for (const from of [0, 60]) {
      const rows = Array.from({ length: 60 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      // The first half is read from a segment, the second from recent rows.
      if (from === 0) await oracle.flush();
    }
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.oneof(matching, substring, replacing, division, division), {
          minLength: 1,
          maxLength: 3,
        }),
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
      { seed, numRuns: 850 },
    );
    reach.assertReached();
  },
  120000,
);
