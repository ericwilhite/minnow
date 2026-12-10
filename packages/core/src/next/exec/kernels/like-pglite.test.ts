import { OutputArena } from "./vectors.js";
import { compileExpr } from "./compile.js";
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { it, expect } from "vitest";
import { seedsFor } from "../../../testing/seeds.js";
import { createReach, LIKE_REACH } from "../../../testing/reach.js";
import { evaluate, texts, dictionary, TEXT, BOOL } from "./test-support.js";
import type { ScalarExpr } from "../../ir/ir.js";
import type { Batch, Vector } from "../../vector/vector.js";

/**
 * Characters grouped by UTF-8 width, each group with case pairs under C.UTF-8 simple mapping
 * (ſ, İ, K and Ω lower to other letters), so a substitution can keep the byte width and still
 * change the code point: a decoder that drops bits of one width sees two different characters as
 * equal only when the generator ever compares two distinct characters of that width.
 */
const WIDTHS = [
  ["a", "A", "b", "S", "i", "k", "\n", "%", "_", "\\", "!"],
  ["Ä", "ä", "Σ", "σ", "ς", "ſ", "İ"],
  ["汉", "K", "Ω", "ẞ"],
  ["😀", "😁", "𐐀", "𐐨", "𝔸"],
] as const;
const CHARS: readonly string[] = WIDTHS.flat();
type Edit = "keep" | "any" | "run" | "escape" | "substitute" | "drop";

/**
 * One LIKE case: text, pattern, ESCAPE argument and the shapes it was built to enter. Drawn
 * independently, a pattern almost never matches its text's prefix, so the matcher's paths after
 * a matched prefix (an escape ending the pattern, `%` followed by more `_` than text remains,
 * distinct characters of one width) went unjudged. Three in four patterns are therefore derived
 * from the text: each character kept, wildcarded, escaped, replaced by another of its width or
 * dropped, the last 0–3 characters cut, and a tail appended (`%` and 1–3 `_`, or the escape).
 */
const likeCase = fc
  .tuple(
    fc.array(fc.constantFrom(...CHARS), { maxLength: 12 }),
    fc.constantFrom(null, "", "\\", "!", "汉", "😀", "%", "_", "xx"),
    fc.option(
      fc.array(
        fc.tuple(
          fc.constantFrom<Edit>(
            "keep",
            "keep",
            "keep",
            "any",
            "run",
            "escape",
            "substitute",
            "drop",
          ),
          fc.nat(),
        ),
        { maxLength: 12 },
      ),
      { freq: 4, nil: null },
    ),
    fc.array(fc.constantFrom(...CHARS), { maxLength: 9 }),
    fc.nat(3),
    fc.oneof(
      { arbitrary: fc.constantFrom("", "%", "_", "__"), weight: 2 },
      { arbitrary: fc.constant("escape"), weight: 1 },
      { arbitrary: fc.integer({ min: 1, max: 3 }).map((n) => `%${"_".repeat(n)}`), weight: 1 },
    ),
  )
  .map(([text, escape, edits, independent, cut, tail]) => {
    const input = text.join("");
    if (edits === null) return [input, independent.join(""), escape, []] as const;
    // The escape character the pattern is written in: none for "" and for an invalid ESCAPE.
    const esc =
      escape === null
        ? "\\"
        : escape.length === ((escape.codePointAt(0) ?? 0) > 0xffff ? 2 : 1)
          ? escape
          : null;
    const shapes = new Set(["derived pattern"]);
    const kept = text.slice(0, Math.max(0, text.length - cut));
    let pattern = "";
    kept.forEach((c, i) => {
      const [edit, n] = edits[i] ?? ["keep", 0];
      if (edit === "keep") pattern += c;
      else if (edit === "any") pattern += "_";
      else if (edit === "run") pattern += "%";
      else if (edit === "escape") pattern += (esc ?? "") + c;
      else if (edit === "substitute") {
        const others = (WIDTHS.find((group) => group.some((o) => o === c)) ?? []).filter(
          (o) => o !== c,
        );
        pattern += others[n % others.length] ?? c;
        if ((c.codePointAt(0) ?? 0) > 0xffff) shapes.add("supplementary substitution");
      }
    });
    const remaining = text.length - kept.length;
    if (tail === "escape") {
      pattern += esc ?? "";
      if (esc !== null && remaining > 0) shapes.add("trailing escape after prefix");
    } else pattern += tail;
    const underscores = /^%(_+)$/u.exec(tail)?.[1]?.length ?? 0;
    if (remaining > 0 && remaining < underscores) shapes.add("underscores past text end");
    return [input, pattern, escape, [...shapes]] as const;
  });

it.each(seedsFor("next-like", [0xb781, 0xb782]))(
  "PG LIKE/ILIKE wildcards, escape, Unicode and strict NULLs seed%i",
  async (seed) => {
    const pg = new PGlite();
    const reach = createReach("LIKE PG", LIKE_REACH);
    try {
      await pg.waitReady;
      await fc.assert(
        fc.asyncProperty(
          likeCase,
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
            const value = form === "null-arg" ? null : input,
              pat = form === "null-pattern" ? null : pattern;
            const column = (index: number): ScalarExpr => ({ op: "column", index, type: TEXT });
            const expr: ScalarExpr = {
              op: "like",
              mode,
              negated,
              arg: column(0),
              pattern: column(1),
              escape,
              collation: form === "C" || form === "POSIX" ? form : null,
              type: BOOL,
            };
            const vector = (s: string | null): Vector =>
              form === "constant"
                ? { form: "constant", type: TEXT, length: 2, value: texts([s]) }
                : form === "dictionary"
                  ? dictionary(texts([s]), [0, 0])
                  : texts([s, s]);
            const batch: Batch = {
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
              expect(actual).toEqual(Array(form === "selected" ? 1 : 2).fill(q.rows[0]?.x));
              reach.reach("values");
              // A shape counts only where the matcher judged it: a value for the wildcard and
              // substitution shapes, 22025 for the escape that ends the pattern.
              if (shapes.includes("derived pattern") && q.rows[0]?.x === !negated)
                reach.reach("derived match");
              if (shapes.includes("underscores past text end"))
                reach.reach("underscores past text end");
              if (shapes.includes("supplementary substitution"))
                reach.reach("supplementary substitution");
            } catch (e) {
              if (!(e && typeof e === "object" && "code" in e)) throw e;
              expect(error).toMatchObject({ sqlState: (e as { code: string }).code });
              reach.reach("escape error");
              if (shapes.includes("trailing escape after prefix") && escape !== "xx")
                reach.reach("trailing escape after prefix");
            }
            if (shapes.includes("derived pattern")) reach.reach("derived pattern");
            reach.reach(mode);
            reach.reach(form);
            if (negated) reach.reach("negated");
            if (input.includes("😀")) reach.reach("unicode scalar");
            if (escape === "") reach.reach("no escape");
            if (escape === "汉") reach.reach("unicode escape");
          },
        ),
        {
          seed,
          numRuns: 160,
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
  const before = charged;
  expect(before).toBeGreaterThan(0);
  const first = compiled.evaluate(selected, selected.selection);
  const long = {
    ...selected,
    columns: [texts(["x".repeat(50000), "a".repeat(50000)]), texts(["%", "%"])],
    selection: null,
  };
  expect(compiled.evaluate(long, null)).toBe(first);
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
