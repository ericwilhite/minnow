/** The constants lowering has evaluated, and how much of a long jsonb one that may read. */
import { expect, it } from "vitest";
import type { ScalarExpr } from "../ir/ir.js";
import { CHECKED_JSON_LENGTH } from "../lower/active-const-eval.js";
import { evalConstScalar } from "./const-eval.js";

const jsonb = (text: string): ScalarExpr => {
  const bytes = new TextEncoder().encode(text);
  const type = { kind: "text" } as const;
  return {
    op: "cast",
    type: { kind: "json", binary: true },
    input: {
      op: "literal",
      type,
      value: {
        form: "flat",
        type,
        length: 1,
        validity: null,
        data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
      },
    },
  };
};
const array = (length: number): string => `[${"1".padEnd(length - 2, " ")}]`;

it("reads a jsonb constant up to its limit, and a longer one only to check it", () => {
  expect(evalConstScalar(jsonb(array(CHECKED_JSON_LENGTH))).ok).toBe(true);
  // The row that takes it reads it, in slices: here it would be read a second time.
  const long = array(CHECKED_JSON_LENGTH + 1);
  expect(evalConstScalar(jsonb(long)).ok).toBe(false);
  // Past the longest cache key too.
  for (const text of [array(40_000), array(200_000)]) {
    expect(evalConstScalar(jsonb(text)).ok).toBe(false);
    expect(evalConstScalar(jsonb(text), true).ok).toBe(true);
  }
});

it("reports a malformed jsonb constant of any length when its input is checked", () => {
  for (const length of [10, 40_000])
    expect(evalConstScalar(jsonb(`${array(length)}x`), true)).toMatchObject({
      ok: false,
      error: { sqlState: "22P02" },
    });
});

it("leaves a jsonb constant to its row when its numbers are far longer than its text", () => {
  const numbers = (count: number): string => `[${Array(count).fill("1e131000").join(",")}]`;
  expect(evalConstScalar(jsonb(numbers(3))).ok).toBe(true);
  expect(evalConstScalar(jsonb(numbers(50))).ok).toBe(false);
  // Digits like these in a string say nothing.
  expect(evalConstScalar(jsonb(`["${"3e123".padEnd(400)}"]`)).ok).toBe(true);
});
