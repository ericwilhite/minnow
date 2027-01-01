/**
 * The byte automata against the NFA that defines a pattern's matches: every answer they give is
 * the NFA's, for the test, for each match in turn, and for each group. The NFA is compared with
 * PostgreSQL by next/testing/regex-pglite.test.ts, which runs both.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, REGEX_BYTES_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { GAVE_UP, type RegexBytes, type TableMemory } from "./regex-dfa.js";
import { PosixRegex } from "./regex.js";

const UNLIMITED: TableMemory = { take: () => true, give: () => undefined };
/** The automata of a pattern, which it gets after a few values. */
function automata(regex: PosixRegex, memory = UNLIMITED): RegexBytes {
  const bytes = automataIfAny(regex, memory);
  if (bytes === null) throw new Error("No automata");
  return bytes;
}
function automataIfAny(regex: PosixRegex, memory = UNLIMITED): RegexBytes | null {
  let bytes: RegexBytes | null = null;
  for (let k = 0; k < 100 && bytes === null; k++) bytes = regex.bytes(memory);
  return bytes;
}
const utf8 = new TextEncoder(),
  text = new TextDecoder();

const atom = fc.constantFrom(
  ..."a b c . [ab] [^a] [a-c] \\d \\w \\s \\W é 汉 [é-ê] [[:alpha:]] 😀 (?:) ^ $ \\y \\m \\M \\A \\Z".split(
    " ",
  ),
  " ",
  "\\n",
);
const times = fc.constantFrom(
  "",
  "",
  "",
  "",
  "*",
  "+",
  "?",
  "{2}",
  "{0,2}",
  "{1,3}",
  "{2,}",
  "{0}",
);
/** A pattern, and how many instructions its program has before the last one, which matches. */
interface Sized {
  readonly source: string;
  readonly size: number;
}
/** The most instructions a program may have and get automata (regex-dfa.ts). */
const MOST_INSTRUCTIONS = 1024;
/** The fewest and the most times of each quantifier. */
const TIMES: Readonly<Record<string, readonly [number, number]>> = {
  "": [1, 1],
  "*": [0, Infinity],
  "+": [1, Infinity],
  "?": [0, 1],
  "{2}": [2, 2],
  "{0,2}": [0, 2],
  "{1,3}": [1, 3],
  "{2,}": [2, Infinity],
  "{0}": [0, 0],
};
/** `source` repeated: a copy for each time it must match, then a choice with each further copy. */
function repeated(source: string, size: number, quantifier: string): Sized {
  const [least, most] = TIMES[quantifier] ?? [1, 1];
  const further = most === Infinity ? 1 : most - least;
  return { source: source + quantifier, size: least * size + further * (size + 1) };
}
const joined = (parts: readonly Sized[], between: string, choices: number): Sized => ({
  source: parts.map(({ source }) => source).join(between),
  size: parts.reduce((sum, { size }) => sum + size, choices),
});
const { pattern } = fc.letrec<{ pattern: Sized; branch: Sized; piece: Sized }>((tie) => ({
  piece: fc.oneof(
    { maxDepth: 3, withCrossShrink: true },
    fc
      .tuple(atom, times)
      .map(([a, t]) => repeated(a, a === "(?:)" ? 0 : 1, /^([$^]|\\[ymMAZ])$/u.test(a) ? "" : t)),
    fc.tuple(tie("pattern"), times).map(([p, t]) => repeated(`(${p.source})`, p.size, t)),
    fc.tuple(tie("pattern"), times).map(([p, t]) => repeated(`(?:${p.source})`, p.size, t)),
  ),
  branch: fc
    .array(tie("piece"), { minLength: 1, maxLength: 4 })
    .map((parts) => joined(parts, "", 0)),
  pattern: fc
    .array(tie("branch"), { minLength: 1, maxLength: 2 })
    .map((parts) => joined(parts, "|", parts.length - 1)),
}));
/** `é` and `ǩ` end in the same byte of a code point. */
const value = fc
  .array(
    fc.constantFrom("a", "a", "b", "b", "c", " ", "1", "_", "-", "\n", "é", "ê", "ǩ", "汉", "😀"),
    {
      maxLength: 14,
    },
  )
  .map((parts) => parts.join(""));

it.each(seedsFor("next-regex-bytes", [0x2e61, 0x2e62]))(
  "finds what the NFA finds (seed %i)",
  (seed) => {
    const reach = createReach<string>("regular expressions over bytes", REGEX_BYTES_REACH);
    let answers = 0,
      refusals = 0;
    fc.assert(
      fc.property(
        pattern,
        fc.constantFrom("", "", "i", "n", "w"),
        fc.array(value, { minLength: 1, maxLength: 6 }),
        ({ source, size }, flags, values) => {
          reach.beginHistory();
          const regex = new PosixRegex(source, flags),
            matcher = automataIfAny(regex);
          // Only a program beyond the limit has no automata.
          expect(matcher === null, source).toBe(size + 1 > MOST_INSTRUCTIONS);
          if (matcher === null) {
            reach.reach("program too long");
            return;
          }
          for (const input of values) {
            // The value is not alone in its column's bytes.
            const bytes = utf8.encode(`a${input}a`),
              start = 1,
              end = bytes.length - 1;
            matcher.read(bytes, start, end);
            const found = matcher.test();
            answers++;
            if (found === GAVE_UP) refusals++;
            else expect(found === 1, `${source} on ${input}`).toBe(regex.test(input));
            let from = start,
              position = 0;
            for (;;) {
              const expected = regex.exec(input, position),
                answer = matcher.find(from);
              if (answer === GAVE_UP || (answer === 1 && !matcher.groups())) {
                refusals++;
                break;
              }
              const groups =
                answer === 0
                  ? null
                  : Array.from({ length: regex.groupCount + 1 }, (_, k) => {
                      const at = matcher.at[2 * k] ?? 0;
                      return at < 0
                        ? undefined
                        : text.decode(bytes.subarray(at, matcher.at[2 * k + 1]));
                    });
              expect(
                groups,
                `${source} on ${JSON.stringify(input)} from ${String(position)}`,
              ).toEqual(expected?.groups ?? null);
              if (expected === null) {
                reach.reach("no match");
                break;
              }
              const at = matcher.at[0] ?? 0,
                stop = matcher.at[1] ?? 0;
              expect(text.decode(bytes.subarray(start, at)).length).toBe(expected.index);
              if (position > 0) reach.reach("later match");
              if (stop === at) reach.reach("empty match");
              if (expected.groups.length > 1) reach.reach("groups");
              if (expected.groups.includes(undefined)) reach.reach("group not matched");
              if (/\\[ymM]/u.test(source)) reach.reach("word boundary");
              if (flags === "n" || flags === "w") reach.reach("newline-sensitive");
              if (/[^\n -~]/u.test(expected.groups[0] ?? "")) reach.reach("match past ASCII");
              const matched = expected.groups[0]?.length ?? 0;
              position = expected.index + matched;
              from = stop;
              if (matched === 0) {
                if (position === input.length) break;
                position += (input.codePointAt(position) ?? 0) > 0xffff ? 2 : 1;
                do from++;
                while (((bytes[from] ?? 0) & 0xc0) === 0x80);
              }
            }
          }
        },
      ),
      { seed, numRuns: 3000 },
    );
    reach.assertReached();
    // A comparison that is not made proves nothing. On arbitrary single soak seeds, allow up to 2%
    // refusals for rare backtracking draws while committed seeds keep the tighter 1% bound.
    const replaying = (process.env.MINNOW_SEED ?? "").trim() !== "";
    expect(refusals).toBeLessThan(answers / (replaying ? 50 : 100));
  },
  60000,
);

it("gives up, and says so, when its tables may not grow", () => {
  let held = 0;
  const memory: TableMemory = {
    take(bytes) {
      if (held + bytes > 2000) return false;
      held += bytes;
      return true;
    },
    give(bytes) {
      held -= bytes;
    },
  };
  const regex = new PosixRegex("(a|b)*a(a|b)(a|b)(a|b)(a|b)c", ""),
    matcher = automata(regex, memory);
  const bytes = utf8.encode("abbabaabbbabababbbaabababbac");
  matcher.read(bytes, 0, bytes.length);
  expect(matcher.find(0)).toBe(GAVE_UP);
  expect(regex.bytes(memory)).toBeNull();
  regex.release();
  expect(held).toBe(0);
});

it("bounds its tables and its steps for one value", () => {
  let held = 0;
  const memory: TableMemory = {
    take(bytes) {
      held += bytes;
      return true;
    },
    give(bytes) {
      held -= bytes;
    },
  };
  // 2^14 sets of places, and a value that meets most of them.
  const wide = new PosixRegex(`(?:a|b)*a(?:a|b){14}c`, ""),
    tables = automata(wide, memory);
  let bits = 1;
  const noise = utf8.encode(
    Array.from({ length: 60_000 }, () => {
      bits = (bits * 1103515245 + 12345) & 0x7fffffff;
      return (bits & 0x10000) === 0 ? "a" : "b";
    }).join(""),
  );
  tables.read(noise, 0, noise.length);
  expect(tables.find(0)).toBe(GAVE_UP);
  expect(held).toBeLessThanOrEqual(256 * 1024);
  // Every start fails at the end: one pass answers instead of a pass for each.
  const late = automata(new PosixRegex("[ab]+c", ""), memory);
  late.read(noise, 0, noise.length);
  const began = process.cpuUsage().user;
  expect(late.find(0)).toBe(0);
  expect(process.cpuUsage().user - began).toBeLessThan(500_000);
});
