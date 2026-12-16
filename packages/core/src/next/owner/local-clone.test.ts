import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { localClone } from "./local-clone.js";

/** `ArrayBuffer.prototype.detached` (ES2024; the project's lib is older). */
function detached(buffer: ArrayBufferLike): boolean {
  return (buffer as { detached?: boolean }).detached === true;
}

/** `localClone` must give what `structuredClone` gives: authority is the HTML structured clone. */

const TYPED = [
  Int8Array,
  Uint8Array,
  Uint8ClampedArray,
  Int16Array,
  Uint16Array,
  Int32Array,
  Uint32Array,
  Float32Array,
  Float64Array,
] as const;

/** Values of the protocol's shapes: primitives, dates, typed arrays, dense arrays, plain objects. */
const wireValue: fc.Arbitrary<unknown> = fc.letrec((tie) => ({
  value: fc.oneof(
    { depthSize: "small" },
    fc.constant(null),
    fc.constant(undefined),
    fc.boolean(),
    fc.double(),
    fc.integer(),
    fc.bigInt(),
    fc.string(),
    fc.date({ noInvalidDate: false }),
    fc
      .tuple(
        fc.constantFrom(...TYPED),
        fc.array(fc.integer({ min: -100, max: 100 }), { maxLength: 9 }),
      )
      .map(([ctor, values]) => ctor.from(values)),
    fc
      .array(fc.bigInt({ min: -(2n ** 63n), max: 2n ** 63n - 1n }), { maxLength: 4 })
      .map((values) => BigInt64Array.from(values)),
    // A view into part of a larger buffer: structuredClone copies the whole buffer.
    fc
      .tuple(fc.integer({ min: 0, max: 3 }), fc.integer({ min: 0, max: 4 }))
      .map(([offset, length]) => new Uint16Array(new ArrayBuffer(16), offset * 2, length)),
    fc.array(tie("value"), { maxLength: 5 }),
    fc.dictionary(fc.string({ maxLength: 6 }), tie("value"), { maxKeys: 5 }),
  ),
})).value;

function sameShape(actual: unknown, expected: unknown, path = "$"): void {
  if (typeof expected !== "object" || expected === null) {
    expect(Object.is(actual, expected), path).toBe(true);
    return;
  }
  expect(Object.getPrototypeOf(actual), `${path} prototype`).toBe(Object.getPrototypeOf(expected));
  if (ArrayBuffer.isView(expected)) {
    const view = actual as ArrayBufferView;
    expect(view.byteOffset, path).toBe(expected.byteOffset);
    expect(view.byteLength, path).toBe(expected.byteLength);
    expect(view.buffer.byteLength, `${path} buffer`).toBe(expected.buffer.byteLength);
    expect(new Uint8Array(view.buffer)).toEqual(new Uint8Array(expected.buffer));
    return;
  }
  if (expected instanceof Date) {
    expect(Object.is((actual as Date).getTime(), expected.getTime()), path).toBe(true);
    return;
  }
  expect(Object.keys(actual as object), path).toEqual(Object.keys(expected));
  for (const key of Object.keys(expected))
    sameShape(
      (actual as Record<string, unknown>)[key],
      (expected as Record<string, unknown>)[key],
      `${path}.${key}`,
    );
}

/** Every object and buffer reached in `value`, in walk order, for identity comparisons. */
function objectsOf(value: unknown, into: object[] = []): object[] {
  if (typeof value !== "object" || value === null) return into;
  into.push(value);
  if (ArrayBuffer.isView(value)) into.push(value.buffer);
  else if (!(value instanceof Date)) for (const item of Object.values(value)) objectsOf(item, into);
  return into;
}

/** The identity pattern: for each reached object, the index of its first appearance. */
function sharing(value: unknown): number[] {
  const objects = objectsOf(value);
  return objects.map((object) => objects.indexOf(object));
}

for (const seed of seedsFor("next-local-clone", [0x10c1, 0x10c2]))
  it(`copies protocol values as structuredClone does (${String(seed)})`, () => {
    fc.assert(
      fc.property(wireValue, fc.boolean(), (value, share) => {
        // Shared references (one object or one buffer reached twice) are kept, as structuredClone
        // keeps them.
        const input = share ? { a: value, b: value, c: [value] } : value;
        const copy = localClone(input);
        const expected = structuredClone(input);
        sameShape(copy, expected);
        expect(sharing(copy)).toEqual(sharing(expected));
        // A copy: no object or buffer of the input is reachable from it.
        const inputs = new Set(objectsOf(input));
        for (const object of objectsOf(copy)) expect(inputs.has(object)).toBe(false);
      }),
      { seed, numRuns: 300 },
    );
  });

describe("localClone", () => {
  it("returns intrinsic typed arrays, as structuredClone does for a Node Buffer", () => {
    const buffer = Buffer.from([1, 2, 3]);
    const copy = localClone({ bytes: buffer });
    expect(Object.getPrototypeOf(copy.bytes)).toBe(Uint8Array.prototype);
    expect(Object.getPrototypeOf(structuredClone({ bytes: buffer }).bytes)).toBe(
      Uint8Array.prototype,
    );
    expect([...copy.bytes]).toEqual([1, 2, 3]);
  });

  it("moves transferred buffers: the copy owns the memory and the original is detached", () => {
    const values = new Int32Array([1, 2, 3]);
    const other = new Float64Array([1.5]);
    const unreferenced = new ArrayBuffer(8);
    const message = { frames: [{ values, again: values, other }], raw: other.buffer };
    const copy = localClone(message, [values.buffer, other.buffer, unreferenced]);
    expect(detached(values.buffer)).toBe(true);
    expect(detached(other.buffer)).toBe(true);
    // Listed and not referenced: still detached, as postMessage detaches every listed buffer.
    expect(detached(unreferenced)).toBe(true);
    const frame = copy.frames[0];
    expect([...(frame?.values ?? [])]).toEqual([1, 2, 3]);
    expect(frame?.again).toBe(frame?.values);
    expect(copy.raw).toBe(frame?.other.buffer);
    expect(frame?.other[0]).toBe(1.5);
  });

  it("falls back to structuredClone, untouched, for values it does not walk", () => {
    class Point {
      constructor(readonly x: number) {}
    }
    for (const value of [
      new Map([[1, 2]]),
      new Set([1]),
      new Error("boom"),
      new Point(1),
      // eslint-disable-next-line no-sparse-arrays -- a hole is one of the cases.
      [1, , 3],
      new DataView(new ArrayBuffer(4)),
      /x/g,
    ]) {
      const moving = new Uint8Array([9]);
      // The walk passes `moving` before it meets `value`: it must not have detached it.
      const copy = localClone({ moving, value }, [moving.buffer]);
      expect(detached(moving.buffer)).toBe(true);
      expect(copy.moving[0]).toBe(9);
      expect(copy.value).toEqual(structuredClone(value));
      expect(Object.getPrototypeOf(copy.value)).toBe(Object.getPrototypeOf(structuredClone(value)));
    }
    // eslint-disable-next-line no-sparse-arrays -- a hole is kept.
    expect(1 in localClone([1, , 3])).toBe(false);
  });

  it("refuses what structuredClone refuses, with its error", () => {
    expect(() => localClone({ f: () => 1 })).toThrow(
      expect.objectContaining({ name: "DataCloneError" }),
    );
    const buffer = new ArrayBuffer(4);
    expect(() => localClone({ buffer }, [buffer, buffer])).toThrow(
      expect.objectContaining({ name: "DataCloneError" }),
    );
    expect(detached(buffer)).toBe(false);
  });

  it("ignores symbol keys and non-enumerable properties, and runs getters", () => {
    let reads = 0;
    const source = {
      [Symbol("hidden")]: 1,
      get value() {
        reads++;
        return 2;
      },
    };
    Object.defineProperty(source, "secret", { value: 3, enumerable: false });
    const copy = localClone(source) as Record<string | symbol, unknown>;
    expect(Object.getOwnPropertySymbols(copy)).toEqual([]);
    expect(copy).toEqual({ value: 2 });
    expect(Object.getOwnPropertyDescriptor(copy, "value")).toMatchObject({
      value: 2,
      writable: true,
    });
    expect(reads).toBe(1);
  });

  it("keeps cycles", () => {
    const node: { self?: unknown; list: unknown[] } = { list: [] };
    node.self = node;
    node.list.push(node);
    const copy = localClone(node);
    expect(copy.self).toBe(copy);
    expect(copy.list[0]).toBe(copy);
    expect(copy).not.toBe(node);
  });
});
