/**
 * Law: live/fingerprint.ts. A result has the fingerprint of the one before it only when columns and
 * frames are the same: a collision would hide a change from a subscriber for good.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { LiveFingerprinter, sameFingerprint } from "./fingerprint.js";

const digest = (value: unknown) => {
  const hasher = new LiveFingerprinter([]);
  hasher.add(value as never);
  return hasher.digest();
};
const same = (left: unknown, right: unknown) => sameFingerprint(digest(left), digest(right));

const LEAF = fc.oneof(
  fc.double(),
  fc.integer(),
  fc.bigInt(),
  fc.string({ unit: "binary" }),
  fc.boolean(),
  fc.constantFrom(null, undefined, 0, -0, NaN, "", 0n),
  fc.uint8Array({ maxLength: 40 }),
  fc.int32Array({ maxLength: 10 }),
  fc.float64Array({ maxLength: 5 }),
);
const FRAME = fc.dictionary(
  fc.constantFrom("a", "b", "values", "form"),
  fc.oneof(LEAF, fc.array(LEAF, { maxLength: 6 }), fc.record({ data: LEAF, length: fc.nat(3) })),
  { noNullPrototype: true },
);

describe("live result fingerprints", () => {
  for (const seed of seedsFor("next-live-fingerprint", [0x51f1, 0x51f2]))
    it(`are equal exactly for equal frames (seed ${String(seed)})`, () => {
      fc.assert(
        fc.property(FRAME, FRAME, (left, right) => {
          expect(same(left, structuredClone(left))).toBe(true);
          expect(same(left, right)).toBe(
            JSON.stringify(text(left)) === JSON.stringify(text(right)),
          );
        }),
        { seed, numRuns: 2_000 },
      );
    });

  it.each([
    [
      ["ab", "c"],
      ["a", "bc"],
    ],
    [0, -0],
    [1, 1n],
    [1, "1"],
    ["", null],
    [null, undefined],
    [[], {}],
    [[[1], 2], [[1, 2]]],
    [Uint8Array.of(1, 0), Uint8Array.of(1)],
    [Uint8Array.of(1, 0, 0, 0), Int32Array.of(1)],
    [new Uint8Array(17), new Uint8Array(18)],
  ])("tell %o from %o", (left, right) => {
    expect(same(left, right)).toBe(false);
  });

  it("read a view of a larger buffer at any offset", () => {
    const bytes = Uint8Array.from({ length: 64 }, (_, at) => at);
    for (let from = 0; from < 8; from++)
      expect(same(bytes.subarray(from, from + 37), bytes.slice(from, from + 37))).toBe(true);
  });
});

/** Every part of a value with its kind, in an order that does not depend on the fingerprint. */
function text(value: unknown): unknown {
  if (value === undefined) return ["undefined"];
  if (typeof value === "number") return ["number", Object.is(value, -0) ? "-0" : String(value)];
  if (typeof value === "bigint") return ["bigint", String(value)];
  if (ArrayBuffer.isView(value))
    return [value.constructor.name, [...new Uint8Array(value.buffer.slice(0))]];
  if (Array.isArray(value)) return ["array", value.map(text)];
  if (value !== null && typeof value === "object")
    return ["object", Object.entries(value).map(([key, item]) => [key, text(item)])];
  return value;
}
