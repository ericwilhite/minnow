/**
 * Regression test for P1-1: LIKE dictionary fast path must honor `dictionary.validity !== null`
 * (NULL dictionary slots must evaluate to NULL, never false/true) across dense, selected,
 * negated, prefix/contains, ILIKE, and SIMILAR TO modes.
 */
import { describe, expect, it } from "vitest";
import type { ScalarExpr } from "../../ir/ir.js";
import type { Batch, DictionaryVector, Selection } from "../../vector/vector.js";
import { compileExpr } from "./compile.js";
import { BOOL, TEXT, UNCHARGED, col, lit, texts, valueAt } from "./test-support.js";
import { OutputArena } from "./vectors.js";

function makeDictWithNullEntry(): DictionaryVector {
  // Dictionary slot 1 is NULL (`dict.validity` has bit 1 cleared).
  const dict = texts(["alpha", null, "xx_needle_yy", "needle_prefix"]);
  expect(dict.validity).not.toBeNull();
  return {
    form: "dictionary",
    type: TEXT,
    length: 5,
    validity: null,
    dictionary: dict,
    dictionaryId: 42,
    codes: new Int32Array([0, 1, 2, 3, 1]),
  };
}

function evalLike(
  mode: "like" | "ilike" | "similar",
  negated: boolean,
  pattern: string,
  vec: DictionaryVector,
  selection: Selection | null,
): Array<boolean | null> {
  const expr: ScalarExpr = {
    op: "like",
    mode,
    negated,
    arg: col(0, TEXT),
    pattern: lit(texts([pattern])),
    escape: null,
    type: BOOL,
  };
  const arena = new OutputArena(UNCHARGED, vec.length);
  const compiled = compileExpr(expr, { arena, input: [TEXT], params: { slots: [] } });
  const batch: Batch = { length: vec.length, columns: [vec], selection };
  const out = compiled.evaluate(batch, selection);
  const indices =
    selection === null
      ? Array.from({ length: vec.length }, (_, i) => i)
      : Array.from({ length: selection.count }, (_, k) => selection.rows[k] ?? 0);
  return indices.map((i) => valueAt(out, i) as boolean | null);
}

describe("LIKE dictionary validity handling (P1-1)", () => {
  it("propagates NULL for NULL dictionary entries in LIKE / NOT LIKE (dense and selected)", () => {
    const vec = makeDictWithNullEntry();
    // Dense (rows === null)
    expect(evalLike("like", false, "%needle%", vec, null)).toEqual([false, null, true, true, null]);
    expect(evalLike("like", true, "%needle%", vec, null)).toEqual([true, null, false, false, null]);
    expect(evalLike("like", false, "needle%", vec, null)).toEqual([false, null, false, true, null]);
    expect(evalLike("like", false, "%", vec, null)).toEqual([true, null, true, true, null]);

    // Selected (rows !== null)
    const sel: Selection = { rows: new Uint16Array([1, 2, 4]), count: 3 };
    expect(evalLike("like", false, "%needle%", vec, sel)).toEqual([null, true, null]);
    expect(evalLike("like", true, "%needle%", vec, sel)).toEqual([null, false, null]);
  });

  it("propagates NULL for NULL dictionary entries in ILIKE and SIMILAR TO", () => {
    const vec = makeDictWithNullEntry();
    expect(evalLike("ilike", false, "%NEEDLE%", vec, null)).toEqual([
      false,
      null,
      true,
      true,
      null,
    ]);
    expect(evalLike("similar", false, "%needle%", vec, null)).toEqual([
      false,
      null,
      true,
      true,
      null,
    ]);
  });
});
