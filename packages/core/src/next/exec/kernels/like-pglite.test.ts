import { OutputArena } from "./vectors.js";
import { compileExpr } from "./compile.js";
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { it, expect } from "vitest";
import { seedsFor } from "../../../testing/seeds.js";
import { createReach, LIKE_REACH, LIKE_SAFE_REACH } from "../../../testing/reach.js";
import { evaluate, texts, dictionary, valueAt, TEXT, BOOL, I32 } from "./test-support.js";
import { UnsupportedPlanError } from "../errors.js";
import type { ScalarExpr } from "../../ir/ir.js";
import type { Batch, FlatVector, Vector } from "../../vector/vector.js";

/**
 * The alphabet, with case pairs in every UTF-8 width. ILIKE folds by C.UTF-8 simple case mapping
 * by default (C and POSIX fold ASCII only, so Ａ ILIKE ａ is false there): İ lowers
 * to i, the Kelvin sign to k, the Ohm sign to ω, Ａ to ａ and 𐐀 to 𐐨; ſ stays itself. Widths are
 * measured, never hand-grouped, so a same-width substitution keeps the byte width. अ, आ and ࠀ
 * start with lead byte 0xE0, the lowest 3-byte lead. ߘ (U+07D8) is what a decoder reading 😀 or
 * 😁 from their second byte sees, so a search that resumes inside a character can match it.
 */
// Code points, one per character: every character here is a single scalar.
const CHARS: readonly string[] = Array.from(
  "aAbSik\n%_\\!" + "ÄäΣσςſİߘ" + "汉\u212a\u2126ẞＡａअआࠀ" + "😀😁𐐀𐐨𝔸",
);
const utf8 = new TextEncoder();
const widthOf = (c: string) => utf8.encode(c).length;
/** ESCAPE arguments: valid, empty (no escape), wildcards, and invalid (two characters). */
const ESCAPES = [null, "", "\\", "!", "汉", "😀", "\uffff", "%", "_", "xx"] as const;
/** ESCAPEs that make a literal escape character (null is the default backslash). */
const LITERAL_ESCAPES = [null, "\\", "!", "汉", "😀", "\uffff"] as const;
/** Characters that are never a wildcard nor any generated escape: always matched literally. */
const LITERALS = CHARS.filter((c) => !["%", "_", "\\", "!", "汉", "😀"].includes(c));
const SUPPLEMENTARY = LITERALS.filter((c) => widthOf(c) === 4);
const GARBAGE_HEAD = Array.from("bä\u0905𐐀");
const GARBAGE_TAIL = Array.from("aΣआ😁");
const E0_LEAD = LITERALS.filter((c) => utf8.encode(c)[0] === 0xe0);
type Edit = "keep" | "any" | "run" | "escape" | "substitute" | "drop";
type LikeCase = readonly [
  input: string,
  pattern: string,
  escape: string | null,
  shapes: readonly string[],
];
const word = (from: readonly string[], minLength: number, maxLength: number) =>
  fc.array(fc.constantFrom(...from), { minLength, maxLength }).map((a) => a.join(""));

/** Text and pattern drawn independently: mostly mismatches and early wildcard paths. */
const independent = fc
  .tuple(word(CHARS, 0, 12), word(CHARS, 0, 9), fc.constantFrom(...ESCAPES))
  .map(([input, pattern, escape]): LikeCase => [input, pattern, escape, []]);

/**
 * A pattern derived from its text, so the matcher runs past a matched prefix: each character kept,
 * wildcarded, escaped, replaced by another of its UTF-8 width or dropped, the last 0–3 cut, and a
 * tail appended (`%` and 1–3 `_`, or the escape).
 */
const derived = fc
  .tuple(
    fc.array(fc.constantFrom(...CHARS), { maxLength: 12 }),
    fc.constantFrom(...ESCAPES),
    fc.array(
      fc.tuple(
        fc.constantFrom<Edit>("keep", "keep", "keep", "any", "run", "escape", "substitute", "drop"),
        fc.nat(),
      ),
      { maxLength: 12 },
    ),
    fc.nat(3),
    fc.oneof(
      { arbitrary: fc.constantFrom("", "%", "_", "__"), weight: 2 },
      { arbitrary: fc.constant("escape"), weight: 1 },
      { arbitrary: fc.integer({ min: 1, max: 3 }).map((n) => `%${"_".repeat(n)}`), weight: 1 },
    ),
  )
  .map(([text, escape, edits, cut, tail]): LikeCase => {
    // The escape character the pattern is written in: none for "" and for an invalid ESCAPE.
    const esc =
      escape === null
        ? "\\"
        : escape.length === ((escape.codePointAt(0) ?? 0) > 0xffff ? 2 : 1)
          ? escape
          : "";
    let pattern = "";
    text.slice(0, Math.max(0, text.length - cut)).forEach((c, i) => {
      const [edit, n] = edits[i] ?? ["keep", 0];
      if (edit === "keep") pattern += c;
      else if (edit === "any") pattern += "_";
      else if (edit === "run") pattern += "%";
      else if (edit === "escape") pattern += esc + c;
      else if (edit === "substitute") {
        const others = CHARS.filter((o) => o !== c && widthOf(o) === widthOf(c));
        pattern += others[n % others.length] ?? c;
      }
    });
    pattern += tail === "escape" ? esc : tail;
    return [text.join(""), pattern, escape, ["derived pattern"]];
  });

/** Short (often empty) text against a literal prefix and `%`: PG answers false unless it matches. */
const prefixPercent = fc
  .tuple(
    fc.constantFrom("empty", "exhausted", "other"),
    word(CHARS, 1, 3),
    word(LITERALS, 0, 3),
    fc.constantFrom("%", "%%"),
    fc.constantFrom(...LITERAL_ESCAPES),
  )
  .map(([text, other, prefix, tail, escape]): LikeCase => {
    // Empty text against a nonempty prefix is false; text that is exactly the prefix is true:
    // the match ends with only `%` left in the pattern ('' LIKE '%', 'ab' LIKE 'ab%').
    if (text === "exhausted")
      return [prefix, prefix + tail, escape, ["exhausted text before trailing percent"]];
    const input = text === "empty" ? "" : other;
    return [
      input,
      (prefix || "a") + tail,
      escape,
      input === "" ? ["empty text before percent"] : [],
    ];
  });

/**
 * Witnesses built to reach one matcher path each, with a literal prefix (no wildcard, no escape
 * character) the text shares, so the path is reached after that prefix is consumed.
 */
const witnesses = fc.oneof(
  // A literal escape ends the pattern after a nonempty matched prefix, with text left to reach
  // it: PG raises 22025 ('aa' LIKE 'a\'). With no text left the match ends first: 'a' gives false.
  fc
    .tuple(word(LITERALS, 1, 4), word(CHARS, 1, 4), fc.constantFrom(...LITERAL_ESCAPES))
    .map(([prefix, rest, escape]): LikeCase => [
      prefix + rest,
      prefix + (escape ?? "\\"),
      escape,
      ["trailing escape after prefix"],
    ]),
  // `%` then more `_` than the text has left: the `_` scan meets the end of the text.
  fc
    .tuple(
      word(LITERALS, 0, 3),
      // At least one character after the prefix, so the scan starts inside the text.
      fc.array(fc.constantFrom(...CHARS), { minLength: 1, maxLength: 3 }),
      fc.integer({ min: 1, max: 3 }),
      fc.constantFrom(...LITERAL_ESCAPES),
    )
    .map(([prefix, rest, extra, escape]): LikeCase => [
      prefix + rest.join(""),
      `${prefix}%${"_".repeat(rest.length + extra)}`,
      escape,
      ["underscores past text end"],
    ]),
  // Two distinct characters of one UTF-8 width at the same place after the prefix. Three
  // widths share this arm, so it weighs three.
  {
    weight: 3,
    arbitrary: fc
      .tuple(
        word(LITERALS, 0, 3),
        fc.constantFrom(SUPPLEMENTARY, E0_LEAD, LITERALS),
        fc.nat(),
        fc.nat(),
        fc.constantFrom(...LITERAL_ESCAPES),
      )
      .map(([prefix, group, m, n, escape]): LikeCase => {
        const x = group[m % group.length] ?? "a";
        const others = group.filter((c) => c !== x && widthOf(c) === widthOf(x));
        const y = others[n % others.length] ?? x;
        const shape = SUPPLEMENTARY.includes(x)
          ? "supplementary substitution"
          : E0_LEAD.includes(x) && E0_LEAD.includes(y)
            ? "E0 lead substitution"
            : "same-width substitution";
        return [prefix + x, prefix + y, escape, x === y ? [] : [shape]];
      }),
  },
  // The escape ends the pattern after `%` and k `_` (and maybe one more `%`), with exactly k
  // characters left: the `_` scan ends the text on the escape, and PG raises 22025
  // ('a' LIKE '%_汉' ESCAPE '汉', 'a' LIKE '%_%\\').
  // Two fates share this arm, so it weighs two.
  {
    weight: 2,
    arbitrary: fc
      .tuple(
        word(LITERALS, 0, 2),
        fc.array(fc.constantFrom(...CHARS), { minLength: 1, maxLength: 3 }),
        fc.constantFrom("", "%"),
        fc.constantFrom(...LITERAL_ESCAPES),
      )
      .map(([prefix, rest, percent, escape]): LikeCase => [
        prefix + rest.join(""),
        `${prefix}%${"_".repeat(rest.length)}${percent}${escape ?? "\\"}`,
        escape,
        percent === ""
          ? ["escape ends percent run"]
          : ["escape ends percent run", "percent after underscores"],
      ]),
  },
  // `%w` over text that holds w before its end: the first try reaches the pattern's end with text
  // left and must retry, never read past the pattern ('aa' LIKE '%a' ESCAPE '').
  fc
    .tuple(
      word(LITERALS, 1, 2),
      word(CHARS, 0, 2),
      // No escape half the time: then the cursor past the pattern's end must not be read.
      fc.oneof(fc.constant(""), fc.constantFrom(...LITERAL_ESCAPES)),
    )
    .map(([w, mid, escape]): LikeCase => [w + mid + w, `%${w}`, escape, ["retry at pattern end"]]),
  // A literal pattern whose text misses its first character, after a NULL row whose bytes are
  // NUL and that character: a retry must never reach back into the NULL row ('b' LIKE 'ab').
  // The head never equals any tail character, even case-folded, so the first comparison fails
  // and the no-suffix guard decides.
  fc
    .tuple(
      fc.constantFrom(...GARBAGE_HEAD),
      word(GARBAGE_TAIL, 1, 3),
      fc.constantFrom(...LITERAL_ESCAPES),
    )
    .map(([head, tail, escape]): LikeCase => [tail, head + tail, escape, ["garbage before text"]]),
  // `%ߘ%` over text with 😀 or 😁: a mismatch must resume at the next character, never inside one.
  fc
    .tuple(
      word(
        LITERALS.filter((c) => c !== "ߘ"),
        0,
        2,
      ),
      fc.constantFrom("😀", "😁"),
      word(
        LITERALS.filter((c) => c !== "ߘ"),
        0,
        2,
      ),
      fc.constantFrom(...LITERAL_ESCAPES),
    )
    .map(([before, emoji, after, escape]): LikeCase => [
      before + emoji + after,
      "%ߘ%",
      escape,
      ["percent retry over 4-byte text"],
    ]),
);

/**
 * Segments between `%` that the matcher searches for (not its anchored head), over a small
 * alphabet where partial matches and overlaps are common: `a` and `b` mostly, with a case pair
 * and 2- and 4-byte characters. Each segment holds literals, `_` and escaped characters (`%`, `_`,
 * the escape itself, a letter). The text holds an instance of each segment in order, each after
 * noise that may begin a partial match of it, so a search must resume past a failed start. The
 * pattern ends with `%`, with the last segment (which must end the text: the text may also hold
 * it earlier), or with a dangling escape after the last segment (22025 exactly when that
 * segment occurs with text after it).
 */
type Token = { kind: "literal" | "escaped"; c: string } | { kind: "any" };
const SEARCHED = Array.from("aaabbAä😀");
const token = fc.oneof(
  {
    weight: 6,
    arbitrary: fc.constantFrom(...SEARCHED).map((c): Token => ({ kind: "literal", c })),
  },
  { weight: 2, arbitrary: fc.constant<Token>({ kind: "any" }) },
  {
    weight: 1,
    arbitrary: fc.constantFrom("%", "_", "escape", "a").map((c): Token => ({ kind: "escaped", c })),
  },
);
const searched = fc
  .tuple(
    fc.array(fc.array(token, { minLength: 1, maxLength: 4 }), { minLength: 1, maxLength: 3 }),
    fc.constantFrom(null, "!", "汉"),
    fc.array(fc.tuple(word(SEARCHED, 0, 2), fc.nat(4), fc.constantFrom(...SEARCHED)), {
      minLength: 3,
      maxLength: 3,
    }),
    fc.constantFrom("%", "last", "last", "dangling", "dangling"),
    fc.boolean(),
    word(SEARCHED, 0, 2),
    fc.array(fc.constantFrom(...SEARCHED), { minLength: 4, maxLength: 4 }),
  )
  .map(([segments, escape, noise, tail, earlier, after, fill]): LikeCase => {
    const esc = escape ?? "\\";
    // A character the escaped token stands for, and what `_` takes in the text.
    const char = (t: Token, k: number) =>
      t.kind === "any" ? (fill[k % fill.length] ?? "a") : t.c === "escape" ? esc : t.c;
    const render = (seg: readonly Token[]) =>
      seg
        .map((t) => (t.kind === "any" ? "_" : t.kind === "escaped" ? esc + char(t, 0) : t.c))
        .join("");
    const instance = (seg: readonly Token[]) => seg.map((t, k) => char(t, k)).join("");
    const shapes: string[] = [];
    let text = "";
    segments.forEach((seg, k) => {
      const [pre, cut, other] = noise[k] ?? ["", 0, "b"];
      // Noise, then a prefix of the instance broken by another character, then the instance.
      const chars = seg.map((t, i) => char(t, i));
      const broken = Math.min(cut, chars.length - 1);
      text += pre + (broken === 0 ? "" : chars.slice(0, broken).join("") + other) + chars.join("");
      // The start at the broken prefix fails (even case-folded) where a literal meets `other`.
      const at = seg[broken];
      if (broken > 0 && at?.kind !== "any" && other.toLowerCase() !== chars[broken]?.toLowerCase())
        shapes.push(
          seg.some((t) => t.kind === "any")
            ? "underscore segment after failed start"
            : "segment after partial match",
        );
      if (seg.some((t) => t.kind === "escaped")) shapes.push("escaped character in segment");
    });
    const last = segments[segments.length - 1] ?? [];
    let pattern = `%${segments.map(render).join("%")}`;
    if (tail === "%") pattern += "%";
    if (tail === "last" && earlier) {
      // The last segment also occurs before the end: the match must take the one at the end.
      text = instance(last) + after + text;
      shapes.push("last segment also earlier");
    }
    if (tail === "dangling") {
      pattern += esc;
      text += after;
      shapes.push(after === "" ? "dangling escape at text end" : "dangling escape after segment");
    }
    return [text, pattern, escape, ["searched segments", ...shapes]];
  });

/**
 * `%w%` where w is the text's last characters, then its first: w would occur only if a search
 * read on past the row's end into the next row's bytes, which in a flat vector are this text
 * again. PG answers false.
 */
const pastRowEnd = fc
  .tuple(fc.array(fc.constantFrom(...SEARCHED), { minLength: 2, maxLength: 5 }), fc.nat())
  .map(([chars, k]): LikeCase => {
    const tail = chars.slice(chars.length - 1 - (k % (chars.length - 1)));
    return [chars.join(""), `%${tail.join("")}${chars[0] ?? ""}%`, null, ["segment past row end"]];
  });

const likeCase = fc.oneof(
  { arbitrary: independent, weight: 3 },
  { arbitrary: derived, weight: 2 },
  { arbitrary: prefixPercent, weight: 1 },
  { arbitrary: witnesses, weight: 3 },
);

/** The matcher's cases: `likeCase` (the safe-pattern property's too) and the searched arms. Runs
 * rose from 320 to 500 with them, so `likeCase` keeps its share of runs per seed. */
const matcherCase = fc.oneof(
  { arbitrary: likeCase, weight: 9 },
  { arbitrary: searched, weight: 3 },
  { arbitrary: pastRowEnd, weight: 2 },
);

it.each(seedsFor("next-like", [0xb781, 0xb782]))(
  "PG LIKE/ILIKE wildcards, escape, Unicode and strict NULLs seed%i",
  async (seed) => {
    const pg = new PGlite();
    const reach = createReach("LIKE PG", LIKE_REACH);
    try {
      await pg.waitReady;
      await fc.assert(
        fc.asyncProperty(
          matcherCase,
          fc.constantFrom("like", "ilike"),
          fc.boolean(),
          fc.constantFrom(
            "flat",
            "constant",
            "dictionary",
            "selected",
            "null-arg",
            "null-pattern",
            "C",
            "POSIX",
          ),
          async ([input, pattern, escape, shapes], mode, negated, form) => {
            reach.beginHistory();
            // The garbage shape replaces the form: row 0 is NULL over bytes NUL and the
            // pattern's first character, the pattern is constant and only row 1 is selected.
            const garbage = shapes.includes("garbage before text");
            const value = form === "null-arg" && !garbage ? null : input,
              pat = form === "null-pattern" && !garbage ? null : pattern;
            const column = (index: number): ScalarExpr => ({ op: "column", index, type: TEXT });
            const expr: ScalarExpr = {
              op: "like",
              mode,
              negated,
              arg: column(0),
              pattern: column(1),
              escape,
              collation: !garbage && (form === "C" || form === "POSIX") ? form : null,
              type: BOOL,
            };
            const vector = (s: string | null): Vector =>
              form === "constant"
                ? { form: "constant", type: TEXT, length: 2, value: texts([s]) }
                : form === "dictionary"
                  ? dictionary(texts([s]), [0, 0])
                  : texts([s, s]);
            const garbageText = (): Vector => ({
              ...texts([`\u0000${Array.from(pattern)[0] ?? ""}`, input]),
              validity: texts([null, input]).validity,
            });
            const batch: Batch = garbage
              ? {
                  length: 2,
                  columns: [
                    garbageText(),
                    { form: "constant", type: TEXT, length: 2, value: texts([pattern]) },
                  ],
                  selection: { rows: Uint16Array.of(1), count: 1 },
                }
              : {
                  length: 2,
                  columns: [vector(value), vector(pat)],
                  selection: form === "selected" ? { rows: Uint16Array.of(1), count: 1 } : null,
                };
            let actual: unknown, error: unknown;
            try {
              actual = evaluate(expr, batch);
            } catch (e) {
              error = e;
            }
            const coll = expr.collation ? ` COLLATE "${expr.collation}"` : "";
            const sql = `SELECT $1::text${coll} ${negated ? "NOT " : ""}${mode.toUpperCase()} $2::text${escape === null ? "" : " ESCAPE $3::text"} AS x`;
            try {
              const q = await pg.query<{ x: boolean | null }>(
                sql,
                escape === null ? [value, pat] : [value, pat, escape],
              );
              expect(error).toBeUndefined();
              expect(actual).toEqual(
                Array(form === "selected" || garbage ? 1 : 2).fill(q.rows[0]?.x),
              );
              reach.reach("values");
              // A witness counts only where PostgreSQL gave the answer its path owes: no match
              // (under ILIKE, folded case pairs match and are not counted), or 22025.
              const answer = q.rows[0]?.x;
              // A NULL pattern skips escape validation, so only a Boolean answer exercised it.
              if (escape === "\uffff" && typeof answer === "boolean") reach.reach("U+FFFF escape");
              // Only a flat vector's first row has another row's bytes after it.
              if (
                shapes.includes("segment past row end") &&
                answer === negated &&
                (form === "flat" || form === "C" || form === "POSIX")
              )
                reach.reach("segment past row end");
              if (shapes.includes("derived pattern") && answer === !negated)
                reach.reach("derived match");
              for (const shape of [
                "underscores past text end",
                "supplementary substitution",
                "E0 lead substitution",
                "same-width substitution",
                "percent retry over 4-byte text",
                "empty text before percent",
                "garbage before text",
                "dangling escape at text end",
              ] as const)
                if (answer === negated && shapes.includes(shape)) reach.reach(shape);
              for (const shape of [
                "exhausted text before trailing percent",
                "retry at pattern end",
                "segment after partial match",
                "underscore segment after failed start",
                "escaped character in segment",
                "last segment also earlier",
              ] as const)
                if (answer === !negated && shapes.includes(shape)) reach.reach(shape);
            } catch (e) {
              if (!(e && typeof e === "object" && "code" in e)) throw e;
              expect(error).toMatchObject({ sqlState: (e as { code: string }).code });
              reach.reach("escape error");
              if (
                (e as { code: string }).code === "22025" &&
                shapes.includes("trailing escape after prefix")
              )
                reach.reach("trailing escape after prefix");
              if (
                (e as { code: string }).code === "22025" &&
                shapes.includes("escape ends percent run")
              )
                reach.reach("escape ends percent run");
              if (
                (e as { code: string }).code === "22025" &&
                shapes.includes("percent after underscores")
              )
                reach.reach("percent after underscores");
              if (
                (e as { code: string }).code === "22025" &&
                shapes.includes("dangling escape after segment")
              )
                reach.reach("dangling escape after segment");
            }
            if (shapes.includes("derived pattern")) reach.reach("derived pattern");
            reach.reach(mode);
            if (!garbage) reach.reach(form);
            if (negated) reach.reach("negated");
            if (input.includes("😀")) reach.reach("unicode scalar");
            if (escape === "") reach.reach("no escape");
            if (escape === "汉") reach.reach("unicode escape");
          },
        ),
        {
          seed,
          numRuns: 500,
          examples: [
            [["Ä", "ä", null, []], "ilike", false, "flat"],
            [["Ä", "ä", null, []], "ilike", false, "C"],
            [["Ä", "ä", null, []], "ilike", false, "POSIX"],
            [["😀", "_", null, []], "like", false, "dictionary"],
            [["abc", "a%", null, []], "like", true, "constant"],
            [["a_", "a!_", "!", []], "like", false, "selected"],
            [["x", "x", "xx", []], "like", false, "flat"],
            [["x", "x", null, []], "like", false, "null-arg"],
            [["x", "x", "xx", []], "like", false, "null-pattern"],
            [["a%", "a汉%", "汉", []], "like", false, "flat"],
            [["a\\", "a\\", "", []], "like", false, "flat"],
            [["a", "%_\\", null, []], "like", false, "flat"],
            [["", "a%", null, []], "like", false, "flat"],
            [["aa", "%a", "", []], "like", false, "flat"],
          ],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  },
  60000,
);

/**
 * Text that walks `pattern` to its end: `%` takes nothing, `_` one character, an escaped
 * character itself, a literal itself, then one more character. So the matcher reaches an escape
 * that ends the pattern whenever one exists ('aa' LIKE 'a\' raises 22025; 'a' does not).
 */
/** Whether an escape is left unpaired at the pattern's end (read from its first character). */
function danglingEscape(pattern: string, escape: string): boolean {
  const points = Array.from(pattern);
  for (let i = 0; i < points.length; i++)
    if (escape !== "" && points[i] === escape && ++i === points.length) return true;
  return false;
}

/** The character escaped immediately before a dangling escape, if the pattern ends that way. */
function escapedBeforeDangling(pattern: string, escape: string): string | undefined {
  const points = Array.from(pattern);
  let last: string | undefined;
  for (let i = 0; i < points.length; i++) {
    if (escape === "" || points[i] !== escape) {
      last = undefined;
      continue;
    }
    if (++i === points.length) return last;
    last = points[i];
  }
  return undefined;
}

function walkingText(pattern: string, escape: string): string {
  const points = Array.from(pattern);
  let text = "";
  for (let i = 0; i < points.length; i++) {
    const c = points[i] ?? "";
    if (escape !== "" && c === escape) {
      i += 1;
      text += points[i] ?? "";
    } else if (c === "_") text += "a";
    else if (c !== "%") text += c;
  }
  return `${text}x`;
}

/**
 * The pattern side of star-proof eligibility. For a LIKE or ILIKE under a supported collation
 * (lowering always gives it text operands), safeLikePattern holds exactly for a literal pattern,
 * NULL included, that PostgreSQL raises no error for under any text. starPredicate judges the
 * argument separately. Each case credits only the first guard that decides it. Where PG answers
 * a non-NULL literal, the kernel's answer for the same text is compared too; NULL literals and
 * PG errors check eligibility only.
 */
it.each(seedsFor("next-like-safe", [0xb783, 0xb784]))(
  "a star-proof LIKE pattern is a supported literal that PG never raises for seed%i",
  async (seed) => {
    const { safeLikePattern } = await import("./like.js");
    const pg = new PGlite();
    const reach = createReach("LIKE safe pattern", LIKE_SAFE_REACH);
    try {
      await pg.waitReady;
      await fc.assert(
        fc.asyncProperty(
          // Escape runs at the pattern's start: a scan from the wrong offset pairs them wrongly
          // with an escape in the bytes before it ('\\' alone raises; '\\\\' is safe).
          // Escaped multibyte characters before a dangling escape ('\\ä\\' raises); the tail
          // puts an escaped 2- or 4-byte scalar immediately before it.
          // And escape-only runs, whose pairing a pad escape flips ('\\' raises; '\\\\' is safe).
          fc.oneof(
            { arbitrary: likeCase, weight: 2 },
            {
              arbitrary: fc
                .integer({ min: 1, max: 3 })
                .map((n): LikeCase => ["\\".repeat(n), "\\".repeat(n), null, []]),
              weight: 2,
            },
            fc
              .tuple(
                fc.array(fc.constantFrom("\\", "\\ä", "\\汉", "\\😀", "a"), {
                  minLength: 1,
                  maxLength: 4,
                }),
                fc.boolean(),
                fc.constantFrom("", "\\ä", "\\😀"),
              )
              .map(([parts, dangling, tail]): LikeCase => {
                const p = parts.join("") + (dangling ? `${tail}\\` : "");
                return [p, p, null, []];
              }),
          ),
          fc.constantFrom("like", "ilike", "similar"),
          fc.constantFrom(null, "C", "POSIX", "default", "en_US"),
          fc.constantFrom("literal", "null literal", "column"),
          // Bytes before the literal's own: a scan must start at its first offset.
          fc.constantFrom("", "\\", "\\", "\\\\", "汉"),
          async ([, pattern, escape, shapes], mode, collation, source, pad) => {
            reach.beginHistory();
            const own = texts([source === "null literal" ? null : pattern]);
            const padBytes = utf8.encode(pad);
            const ownBytes = (own.data as { bytes: Uint8Array }).bytes;
            const bytes = new Uint8Array(padBytes.length + ownBytes.length);
            bytes.set(padBytes);
            bytes.set(ownBytes, padBytes.length);
            const value: FlatVector = {
              ...own,
              data: {
                layout: "varlen",
                bytes,
                offsets: Int32Array.of(padBytes.length, bytes.length),
              },
            };
            const expr = {
              op: "like",
              mode,
              negated: false,
              arg: { op: "column", index: 0, type: TEXT },
              pattern:
                source === "column"
                  ? { op: "column", index: 1, type: TEXT }
                  : { op: "literal", value, type: TEXT },
              escape,
              collation,
              type: BOOL,
            } as Extract<ScalarExpr, { op: "like" }>;
            let owed: boolean;
            if (mode === "similar") {
              owed = false;
              reach.reach("similar");
            } else if (collation === "en_US") {
              owed = false;
              reach.reach("unsupported collation");
            } else {
              reach.reach(source);
              owed = source !== "column";
              if (source === "literal") {
                // PG raises for the walking text exactly when some text makes it raise.
                const esc = escape ?? "\\";
                const text = walkingText(pattern, Array.from(esc).length === 1 ? esc : "");
                const coll = collation === null ? "" : ` COLLATE "${collation}"`;
                try {
                  const q = await pg.query<{ x: boolean }>(
                    `SELECT $1::text${coll} ${mode.toUpperCase()} $2::text ESCAPE $3::text AS x`,
                    [text, pattern, esc],
                  );
                  // Safe means it compiles and answers as PostgreSQL does.
                  expect(
                    evaluate(expr, { length: 1, columns: [texts([text])], selection: null }),
                  ).toEqual([q.rows[0]?.x]);
                  if (escape === "\uffff") reach.reach("U+FFFF escape accepted");
                } catch (e) {
                  if (!(e && typeof e === "object" && "code" in e)) throw e;
                  expect((e as { code: string }).code).toBe("22025");
                  owed = false;
                  reach.reach("raises in PG");
                  const before = escapedBeforeDangling(
                    pattern,
                    Array.from(esc).length === 1 ? esc : "",
                  );
                  const width = before === undefined ? 0 : utf8.encode(before).length;
                  if (width === 2 || width === 4)
                    reach.reach("escaped multibyte before dangling escape");
                }
                const escChar = Array.from(esc).length === 1 ? esc : "";
                if (
                  !shapes.includes("pinned") &&
                  pad !== "" &&
                  danglingEscape(pad + pattern, escChar) !== danglingEscape(pattern, escChar)
                )
                  reach.reach("pad changes escape pairing");
              }
              reach.reach(owed ? "safe" : "unsafe");
            }
            expect(safeLikePattern(expr), `${pattern} ESCAPE ${String(escape)}`).toBe(owed);
            // A plan the kernel cannot answer as PostgreSQL does is refused, never answered.
            if (mode === "similar" || collation === "en_US")
              expect(() =>
                evaluate(expr, {
                  length: 1,
                  columns: [texts(["a"]), texts([pattern])],
                  selection: null,
                }),
              ).toThrow(UnsupportedPlanError);
          },
        ),
        {
          seed,
          numRuns: 200,
          // A lone escape after an escape byte that belongs to another value: raises in PG.
          examples: [[["\\", "\\", null, ["pinned"]], "like", null, "literal", "\\"]],
        },
      );
      reach.assertReached();
    } finally {
      await pg.close();
    }
  },
  60000,
);

it("pins every C.UTF-8 simple case mapping independently of host Unicode", async () => {
  const pg = new PGlite();
  try {
    await pg.waitReady;
    const { likeLower } = await import("./like-case.js");
    const q = await pg.query<{ g: number; l: string }>(
      "SELECT g,lower(chr(g)) l FROM generate_series(1,1114111) g WHERE (g<55296 OR g>57343) AND lower(chr(g))<>chr(g)",
    );
    const map = new Map(q.rows.map((r) => [r.g, r.l.codePointAt(0)]));
    for (let c = 1; c <= 1114111; c++) {
      if (c >= 55296 && c <= 57343) continue;
      if (likeLower(c, true) !== (map.get(c) ?? c))
        throw new Error(`PG simple lowercase mismatch at ${String(c)}`);
      if (likeLower(c, false) !== (c >= 65 && c <= 90 ? c + 32 : c))
        throw new Error(`C lowercase mismatch at ${String(c)}`);
    }
  } finally {
    await pg.close();
  }
}, 30000);

it("reuses charged bool output and never evaluates unselected or NULL pattern errors", () => {
  const expr: ScalarExpr = {
    op: "like",
    mode: "like",
    negated: false,
    arg: { op: "column", index: 0, type: TEXT },
    pattern: { op: "column", index: 1, type: TEXT },
    escape: null,
    type: BOOL,
  };
  const selected: Batch = {
    columns: [texts(["ab", "a"]), texts(["a\\", "a"])],
    length: 2,
    selection: { rows: Uint16Array.of(1), count: 1 },
  };
  let charged = 0;
  const arena = new OutputArena(
    {
      allocate(n) {
        charged += n;
        return true;
      },
      free(n) {
        charged -= n;
      },
    },
    2,
  );
  const compiled = compileExpr(expr, { arena, input: [TEXT, TEXT], params: { slots: [] } });
  expect(compiled.type).toEqual(BOOL);
  for (const input of [
    [I32, TEXT],
    [TEXT, I32],
  ])
    expect(() =>
      compileExpr(
        {
          ...expr,
          arg: { op: "column", index: 0, type: input[0] ?? TEXT },
          pattern: { op: "column", index: 1, type: input[1] ?? TEXT },
        },
        { arena, input, params: { slots: [] } },
      ),
    ).toThrow(UnsupportedPlanError);
  const before = charged;
  expect(before).toBeGreaterThan(0);
  const first = compiled.evaluate(selected, selected.selection);
  const long = {
    ...selected,
    columns: [texts(["x".repeat(50000), "a".repeat(50000)]), texts(["%", "%"])],
    selection: null,
  };
  expect(compiled.evaluate(long, null)).toBe(first);
  // The output is reused, so a NULL row after a valid batch must clear its stale validity.
  const nulls = compiled.evaluate(
    { columns: [texts([null, "x"]), texts(["%", null])], length: 2, selection: null },
    null,
  );
  expect([valueAt(nulls, 0), valueAt(nulls, 1)]).toEqual([null, null]);
  expect(charged).toBe(before);
  arena.close();
  expect(charged).toBe(0);
  expect(evaluate(expr, selected)).toEqual([true]);
  expect(
    evaluate(expr, {
      ...selected,
      columns: [texts([null, "a"]), texts(["a\\", null])],
      selection: null,
    }),
  ).toEqual([null, null]);
});

it("charges a searched segment's tables to the arena once, and searches directly when refused", () => {
  // An 81-character middle segment: its folded characters and failure function, 4 bytes each.
  const segment = `${"ab".repeat(40)}c`;
  const expr: ScalarExpr = {
    op: "like",
    mode: "like",
    negated: false,
    arg: { op: "column", index: 0, type: TEXT },
    pattern: { op: "column", index: 1, type: TEXT },
    escape: null,
    type: BOOL,
  };
  const batch: Batch = {
    columns: [texts([`x${"ab".repeat(60)}c y`, "abab"]), texts([`%${segment}%`, `%${segment}%`])],
    length: 2,
    selection: null,
  };
  for (const refused of [false, true]) {
    let charged = 0,
      limit = Infinity;
    const arena = new OutputArena(
      {
        allocate(n) {
          if (charged + n > limit) return false;
          charged += n;
          return true;
        },
        free(n) {
          charged -= n;
        },
      },
      2,
    );
    const compiled = compileExpr(expr, { arena, input: [TEXT, TEXT], params: { slots: [] } });
    const before = charged;
    if (refused) limit = before;
    const out = compiled.evaluate(batch, null);
    expect([valueAt(out, 0), valueAt(out, 1)]).toEqual([true, false]);
    // Both rows' segments fit the tables the first one charged.
    expect(charged - before).toBe(refused ? 0 : 8 * 81);
    arena.close();
    expect(charged).toBe(0);
  }
});
