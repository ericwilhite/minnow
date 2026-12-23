/**
 * Text functions against PostgreSQL over generated calls. A call whose other arguments are
 * constants is written from bytes a batch at a time; every other call, and a non-ASCII letter's
 * case, is computed a row at a time. Both must agree with PostgreSQL, and so with each other.
 */
import fc from "fast-check";
import { afterAll, afterEach, beforeAll, it, vi } from "vitest";
import { createReach, TEXT_FUNCTION_REACH } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import { ExpressionOracle, pick, quote, run } from "./expression-oracle.test.fixture.js";

const oracle = new ExpressionOracle();
beforeAll(async () => {
  await oracle.open();
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => oracle.close());

/** Pieces that repeat, overlap and cross the characters of a separator. */
const PIECES = ["a", "ab", "aba", "B", "Zz", " ", "  ", ",", ",,", "-", "9", "é", "É", "汉", "😀"];
const text = (random: () => number, pieces: readonly string[]): string =>
  Array.from({ length: Math.floor(random() * 9) }, () => pick(random, pieces)).join("");
function row(id: number, random: () => number): string {
  const or = (value: string): string => (random() < 0.1 ? "NULL" : quote(value));
  return `(${[
    String(id),
    or(text(random, PIECES)),
    or(text(random, PIECES.slice(0, 11))),
    quote(pick(random, ["", "one two", "ÀB cd", "a,b,c", " x "])),
    // Lengths on both sides of a digest's 64-byte blocks, values longer than a short copy, and a
    // letter whose other case takes more bytes.
    or(pick(random, ["x", "ab ", "é", "Ⱥ"]).repeat(Math.floor(random() * 130))),
    or(pick(random, PIECES)),
    random() < 0.1 ? "NULL" : String(Math.floor(random() * 9) - 3),
  ].join(",")})`;
}

interface Call {
  readonly sql: string;
  readonly states: readonly string[];
}
const constantText = fc.constantFrom(
  "a",
  "ab",
  "aba",
  ",",
  " ",
  "",
  " a",
  "é",
  "汉a",
  "Bz9",
  "aab",
);
const constantInteger = fc.integer({ min: -4, max: 12 });
/** An argument: mostly a constant, sometimes a column, rarely NULL. */
const argument = (constant: fc.Arbitrary<string>, column: string, type: string) =>
  fc.oneof(
    { weight: 8, arbitrary: constant },
    { weight: 2, arbitrary: fc.constant(column) },
    { weight: 1, arbitrary: fc.constant(`NULL::${type}`) },
  );
const textArgument = argument(constantText.map(quote), "p", "text");
const integerArgument = argument(constantInteger.map(String), "k", "integer");
const source = fc.constantFrom("u", "a", "d", "w", "a", "u||a");
const call: fc.Arbitrary<Call> = fc
  .tuple(
    fc.oneof(
      ...[
        ...["lower", "upper", "initcap", "reverse", "md5", "btrim", "ltrim", "rtrim", "length"].map(
          (fn) => source.map((s) => [fn, s]),
        ),
        ...["btrim", "ltrim", "rtrim", "strpos"].map((fn) =>
          fc.tuple(source, textArgument).map(([s, x]) => [fn, s, x]),
        ),
        ...["replace", "translate"].map((fn) =>
          fc.tuple(source, textArgument, textArgument).map(([s, x, y]) => [fn, s, x, y]),
        ),
        ...["split_part"].map((fn) =>
          fc.tuple(source, textArgument, integerArgument).map(([s, x, n]) => [fn, s, x, n]),
        ),
        ...["lpad", "rpad"].map((fn) =>
          fc.tuple(source, integerArgument, textArgument).map(([s, n, x]) => [fn, s, n, x]),
        ),
        ...["lpad", "rpad", "repeat", "left", "right", "substr"].map((fn) =>
          fc.tuple(source, integerArgument).map(([s, n]) => [fn, s, n]),
        ),
      ],
    ),
  )
  .map(([[fn = "", first = "", ...rest]]) => ({
    sql: `${fn}(${[first, ...rest].join(",")})`,
    states: [
      ...(["lower", "upper", "initcap"].includes(fn) && first !== "a" ? ["case past ASCII"] : []),
      ...(rest.some((x) => x === "p" || x === "k") ? ["argument from a column"] : []),
      ...(rest.some((x) => x.startsWith("NULL")) ? ["NULL argument"] : []),
      ...(rest.includes("''") ? ["empty argument"] : []),
      ...(rest.some((x) => x.startsWith("-")) ? ["negative argument"] : []),
      ...(/[é汉]/u.test(rest.join("")) ? ["argument past ASCII"] : []),
      ...(first === "d" ? ["few distinct values"] : []),
      ...(first === "w" ? ["long values"] : []),
      ...(fn === "split_part" && (rest[1] ?? "").startsWith("-") ? ["field from the end"] : []),
      ...(fn === "md5" ? ["digest"] : []),
    ],
  }));

it.each(seedsFor("next-text-functions", [0x7ef1, 0x7ef2]))(
  "computes text functions as PostgreSQL does (seed %i)",
  async (seed) => {
    const reach = createReach<string>("text functions", TEXT_FUNCTION_REACH);
    const random = mulberry32(seed),
      name = `f${String(seed)}`;
    await oracle.both(
      `CREATE TABLE ${name}(id INTEGER PRIMARY KEY,u TEXT,a TEXT,d TEXT,w TEXT,p TEXT,k INTEGER)`,
    );
    for (const from of [0, 120]) {
      const rows = Array.from({ length: 120 }, (_, k) => row(from + k, random));
      await oracle.both(`INSERT INTO ${name} VALUES ${rows.join(",")}`);
      // The first half is read from a segment, the second from recent rows.
      if (from === 0) await oracle.flush();
    }
    await fc.assert(
      fc.asyncProperty(
        fc.array(call, { minLength: 1, maxLength: 4 }),
        fc.integer({ min: 0, max: 5 }),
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
          if ("state" in result) {
            reach.reach("call refused");
            return;
          }
          for (const { states } of shape === 0 ? calls.slice(0, 1) : calls)
            for (const state of states) reach.reach(state);
          if (shape === 0) reach.reach("grouping key");
          if (shape === 1) reach.reach("some rows of a batch");
          if (how.spool) reach.reach("spooled plan");
        },
      ),
      { seed, numRuns: 400 },
    );
    reach.assertReached();
  },
  120000,
);
