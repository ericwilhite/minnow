import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import {
  compareStored,
  jsonb as j,
  keyOf,
  sqlArray,
  type StoredValue,
} from "./structural.test-support.js";

const SEEDS = seedsFor("next-semantic-compare", [0x5e3a]);
const sameBytes = (a: Uint8Array, b: Uint8Array) =>
  a.length === b.length && a.every((value, index) => value === b[index]);

describe("JSONB semantic order and equality (review A1-2 finding 3)", () => {
  it("compares numbers numerically and exactly (review probe: 2 vs 10, 1 vs 1.0)", () => {
    expect(compareStored(j("2"), j("10"))).toBe(-1);
    expect(compareStored(j("1"), j("1.0"))).toBe(0);
    expect(sameBytes(keyOf(j("1")), keyOf(j("1.0")))).toBe(true);
    expect(sameBytes(keyOf(j("1")), keyOf(j("1e0")))).toBe(true);
    expect(compareStored(j("0.1"), j("1e-1"))).toBe(0);
  });

  it("writes a key that is no prefix of another one, as every key component", () => {
    const keys = ["1", "12", "1.5", "1.55", "[1]", '"1"', "0"].map((text) => keyOf(j(text)));
    for (const a of keys)
      for (const b of keys) if (a !== b) expect(sameBytes(a, b.subarray(0, a.length))).toBe(false);
  });

  it("follows PostgreSQL's type ranks, sizes and key order", () => {
    const ascending = [
      "[]",
      "null",
      '""',
      '"b"',
      "-1",
      "3",
      "false",
      "true",
      "[1]",
      "[1,2]",
      "{}",
      '{"a":1}',
      '{"b":0,"aa":0}',
    ];
    for (let index = 1; index < ascending.length; index++)
      expect(
        compareStored(j(ascending[index - 1] ?? ""), j(ascending[index] ?? "")),
        `${ascending[index - 1] ?? ""} < ${ascending[index] ?? ""}`,
      ).toBe(-1);
    // Nested empty arrays are ordinary arrays (only a top-level empty array sorts below null).
    expect(compareStored(j("[[]]"), j("[null]"))).toBe(1);
    expect(compareStored(j('{"b":1,"a":2,"b":3}'), j('{"a":2,"b":3}'))).toBe(0);
  });

  const leaf = fc.oneof(
    fc.constant("null"),
    fc.boolean().map(String),
    fc.constantFrom('"a"', '"b"', '"é"', '""'),
    fc.integer({ min: -3, max: 12 }).map(String),
    fc.constantFrom("1.0", "1e1", "0.50", "-0", "2.5e-1", "10.00"),
  );
  const tree: fc.Arbitrary<string> = fc.letrec((tie) => ({
    node: fc.oneof(
      { depthSize: "small" },
      leaf,
      fc.array(tie("node"), { maxLength: 3 }).map((items) => `[${(items as string[]).join(",")}]`),
      fc
        .array(fc.tuple(fc.constantFrom("a", "b", "aa"), tie("node")), { maxLength: 3 })
        .map(
          (pairs) =>
            `{${(pairs as Array<[string, string]>).map(([k, v]) => `"${k}":${v}`).join(",")}}`,
        ),
    ),
  })).node;

  it.each(SEEDS)("is a total order whose zero is equality-key equality (seed %i)", (seed) => {
    fc.assert(
      fc.property(tree, tree, tree, (x, y, z) => {
        const [a, b, c] = [j(x), j(y), j(z)];
        expect(compareStored(a, b)).toBe(-compareStored(b, a) || 0);
        expect(compareStored(a, b) === 0).toBe(sameBytes(keyOf(a), keyOf(b)));
        if (compareStored(a, b) <= 0 && compareStored(b, c) <= 0)
          expect(compareStored(a, c)).toBeLessThanOrEqual(0);
      }),
      { seed, numRuns: 3000 },
    );
  });
});

describe("SQL array semantic order and equality", () => {
  const int = { kind: "int32", bits: 32 } as const;
  const arr = (
    elements: Array<number | null>,
    dimensions = [elements.length],
    lowerBounds = [1],
  ): StoredValue => sqlArray(int, { dimensions, lowerBounds, elements });

  it("compares elements before metadata, as array_cmp does (review probe)", () => {
    expect(compareStored(arr([2]), arr([1, 9, 9]))).toBe(1);
    expect(compareStored(arr([1, 2]), arr([1, 2, 3]))).toBe(-1);
    expect(compareStored(arr([1, null]), arr([1, 5]))).toBe(1);
    expect(compareStored(arr([1, 2, 3, 4]), arr([1, 2, 3, 4], [2, 2], [1, 1]))).toBe(-1);
    expect(compareStored(arr([1]), arr([1], [1], [0]))).toBe(1);
  });

  const arrays = fc
    .tuple(
      fc.array(fc.option(fc.integer({ min: -2, max: 2 }), { freq: 4 }), { maxLength: 4 }),
      fc.boolean(),
      fc.integer({ min: 0, max: 1 }),
    )
    .map(([elements, square, bound]) =>
      square && elements.length === 4
        ? arr(elements, [2, 2], [bound, 1])
        : elements.length === 0
          ? arr([], [], [])
          : arr(elements, [elements.length], [bound]),
    );

  it.each(SEEDS)("is a total order whose zero is equality-key equality (seed %i)", (seed) => {
    fc.assert(
      fc.property(arrays, arrays, arrays, (a, b, c) => {
        expect(compareStored(a, b)).toBe(-compareStored(b, a) || 0);
        expect(compareStored(a, b) === 0).toBe(sameBytes(keyOf(a), keyOf(b)));
        if (compareStored(a, b) <= 0 && compareStored(b, c) <= 0)
          expect(compareStored(a, c)).toBeLessThanOrEqual(0);
      }),
      { seed, numRuns: 3000 },
    );
  });
});

describe("equal arrays stored in different bytes (review A1-3 finding 1)", () => {
  const decimal: PhysicalType = { kind: "decimal", precision: null, scale: null };
  const one = (element: PhysicalType, value: unknown): StoredValue =>
    sqlArray(element, {
      dimensions: [1],
      lowerBounds: [1],
      elements: [value],
    } as Parameters<typeof sqlArray>[1]);

  it.each<[string, PhysicalType, unknown, unknown]>([
    [
      "{1 mon} and {30 days}",
      { kind: "interval" },
      { months: 1, days: 0, micros: 0n },
      { months: 0, days: 30, micros: 0n },
    ],
    ["{1.5} and {1.50}", decimal, { coefficient: 15n, scale: 1 }, { coefficient: 150n, scale: 2 }],
    ["{0} and {0.00}", decimal, { coefficient: 0n, scale: 0 }, { coefficient: 0n, scale: 2 }],
    ["{0} and {-0}", { kind: "float64" }, 0, -0],
  ])("%s", (_name, element, x, y) => {
    const a = one(element, x),
      b = one(element, y);
    expect(sameBytes(a.bytes, b.bytes)).toBe(false);
    expect(compareStored(a, b)).toBe(0);
    expect(sameBytes(keyOf(a), keyOf(b))).toBe(true);
  });

  it("orders NUMERIC elements by value where their nearest doubles are the same", () => {
    const wide = 90_071_992_547_409n;
    const values = [wide, wide + 1n].flatMap((coefficient) => [
      { coefficient, scale: 14 },
      { coefficient: coefficient * 100n, scale: 16 },
    ]);
    values.forEach((x, i) => {
      values.forEach((y, k) => {
        const expected = Math.sign(Math.floor(i / 2) - Math.floor(k / 2));
        expect(compareStored(one(decimal, x), one(decimal, y))).toBe(expected);
      });
    });
  });

  it("orders NUMERIC's special values as PostgreSQL does, keys included", () => {
    const groups = [
      [{ coefficient: 0n, scale: 0, special: "-Infinity" }],
      [{ coefficient: -(10n ** 40n), scale: 0 }],
      [{ coefficient: 0n, scale: 0 }],
      [{ coefficient: 0n, scale: 0, special: "Infinity" }],
      [{ coefficient: 0n, scale: 0, special: "NaN" }],
    ].flat();
    groups.forEach((x, i) => {
      groups.forEach((y, k) => {
        const a = one(decimal, x),
          b = one(decimal, y);
        expect(compareStored(a, b)).toBe(Math.sign(i - k));
        expect(sameBytes(keyOf(a), keyOf(b))).toBe(i === k);
      });
    });
  });
});
