/** `retainedBytes` walks without temporary arrays and still counts what `Object.values` saw. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { OBJECT_OVERHEAD_BYTES, bigintBytes, stringBytes } from "../memory/governor.js";
import { retainedBytes } from "./rule-cache.js";

/** The definition: the walk this module had, over `Object.values` and the iterator protocol. */
function reference(value: unknown, seen = new Set<object>()): number {
  switch (typeof value) {
    case "number":
      return 8;
    case "bigint":
      return bigintBytes(value);
    case "string":
      return stringBytes(value);
    case "object": {
      if (value === null) return 0;
      if (ArrayBuffer.isView(value)) {
        if (seen.has(value)) return 0;
        seen.add(value);
        if (seen.has(value.buffer)) return OBJECT_OVERHEAD_BYTES;
        seen.add(value.buffer);
        return OBJECT_OVERHEAD_BYTES + value.buffer.byteLength;
      }
      if (seen.has(value)) return 0;
      seen.add(value);
      let bytes = OBJECT_OVERHEAD_BYTES;
      const items: Iterable<unknown> = Array.isArray(value)
        ? (value as unknown[])
        : Object.values(value as Record<string, unknown>);
      for (const item of items) bytes += reference(item, seen);
      return bytes;
    }
    default:
      return 0;
  }
}

const node: fc.Arbitrary<unknown> = fc.letrec((tie) => ({
  value: fc.oneof(
    { depthSize: "small" },
    fc.integer(),
    fc.double(),
    fc.bigInt(),
    fc.string(),
    fc.boolean(),
    fc.constant(null),
    fc.constant(undefined),
    fc.uint8Array({ maxLength: 16 }),
    fc.array(tie("value"), { maxLength: 4 }),
    fc.dictionary(
      fc.oneof(fc.string(), fc.constant("__proto__"), fc.nat().map(String)),
      tie("value"),
      {
        maxKeys: 4,
      },
    ),
  ),
})).value;

for (const seed of seedsFor("next-rule-cache-bytes", [0x5b17e]))
  it(`counts as the Object.values walk did, sharing and inherited keys included (${String(seed)})`, () => {
    fc.assert(
      fc.property(node, fc.boolean(), (value, share) => {
        const input = share ? { a: value, b: [value, value] } : value;
        expect(retainedBytes(input)).toBe(reference(input));
      }),
      { seed, numRuns: 300 },
    );
  });

it("skips inherited enumerable keys and non-enumerable own keys", () => {
  const parent = { inherited: "x".repeat(100) };
  const child = Object.create(parent) as Record<string, unknown>;
  child.own = 1;
  Object.defineProperty(child, "hidden", { value: "y".repeat(100), enumerable: false });
  expect(retainedBytes(child)).toBe(OBJECT_OVERHEAD_BYTES + 8);
  expect(retainedBytes(child)).toBe(reference(child));
});
