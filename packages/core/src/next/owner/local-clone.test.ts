import fc from "fast-check";
import { afterAll, describe, expect, it } from "vitest";
import { createReach, LOCAL_CLONE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { localClone, refuseSharedView } from "./local-clone.js";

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
    // An own "__proto__" key: a data property, never the prototype (fast-check defines it).
    fc.dictionary(fc.oneof(fc.string({ maxLength: 6 }), fc.constant("__proto__")), tie("value"), {
      maxKeys: 5,
    }),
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

const reach = createReach("local clone", LOCAL_CLONE_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Marks the own "__proto__" keys `value` holds. */
function reachProtoKeys(value: unknown, seen = new Set<object>()): void {
  if (typeof value !== "object" || value === null || seen.has(value)) return;
  seen.add(value);
  if (ArrayBuffer.isView(value) || value instanceof Date) return;
  if (Object.hasOwn(value, "__proto__")) {
    const held: unknown = Object.getOwnPropertyDescriptor(value, "__proto__")?.value;
    reach.reach(
      typeof held === "object" && held !== null
        ? "own __proto__ key holding an object"
        : "own __proto__ key holding a primitive",
    );
  }
  for (const item of Object.values(value)) reachProtoKeys(item, seen);
}

for (const seed of seedsFor("next-local-clone", [0x10c1, 0x10c2]))
  it(`copies protocol values as structuredClone does (${String(seed)})`, () => {
    fc.assert(
      fc.property(wireValue, fc.boolean(), (value, share) => {
        // Shared references (one object or one buffer reached twice) are kept, as structuredClone
        // keeps them.
        const input = share ? { a: value, b: value, c: [value] } : value;
        reach.beginHistory();
        reachProtoKeys(input);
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

  it("keeps an own __proto__ key an own property, never the copy's prototype", () => {
    /** An object whose own "__proto__" data property holds `value` (as JSON.parse makes one). */
    const ownProto = (value: unknown): Record<string, unknown> => {
      const object: Record<string, unknown> = { id: 1 };
      Object.defineProperty(object, "__proto__", {
        value,
        writable: true,
        enumerable: true,
        configurable: true,
      });
      return object;
    };
    const check = (copy: unknown, expected: unknown): void => {
      expect(Object.getPrototypeOf(copy)).toBe(Object.prototype);
      expect(Object.getPrototypeOf(expected)).toBe(Object.prototype);
      expect(Object.keys(copy as object)).toEqual(Object.keys(expected as object));
      expect(Object.getOwnPropertyDescriptor(copy, "__proto__")).toMatchObject({
        writable: true,
        enumerable: true,
        configurable: true,
      });
      expect((copy as { polluted?: unknown }).polluted).toBeUndefined();
    };
    const parsed = JSON.parse('{"__proto__": {"polluted": true}, "id": 1}') as unknown;
    check(localClone(parsed), structuredClone(parsed));
    const plain = ownProto({ polluted: true });
    check(localClone(plain), structuredClone(plain));
    // A moving buffer is put in its places after the walk: the same rule holds there.
    const moving = new Uint8Array([7]);
    const expected = structuredClone(ownProto(new Uint8Array([7])));
    const copy = localClone(ownProto(moving), [moving.buffer]);
    check(copy, expected);
    expect(detached(moving.buffer)).toBe(true);
    const moved = Object.getOwnPropertyDescriptor(copy, "__proto__")?.value as Uint8Array;
    expect(Object.getPrototypeOf(moved)).toBe(Uint8Array.prototype);
    expect([...moved]).toEqual([7]);
    expect(({} as { polluted?: unknown }).polluted).toBeUndefined();
  });

  it("refuses a detached buffer or a view of one with DataCloneError, as structuredClone does", () => {
    const buffer = new ArrayBuffer(8);
    const view = new Uint8Array(buffer);
    const part = new Int16Array(buffer, 2, 2);
    structuredClone(buffer, { transfer: [buffer] });
    expect(detached(buffer)).toBe(true);
    for (const value of [buffer, view, part, { nested: [view] }, { buffer }]) {
      expect(() => structuredClone(value)).toThrow(
        expect.objectContaining({ name: "DataCloneError" }),
      );
      expect(() => localClone(value)).toThrow(expect.objectContaining({ name: "DataCloneError" }));
    }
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

  // The one deliberate difference from structuredClone (local-clone.ts module comment): shared
  // memory would stay shared through the copy, so the protocol refuses it on every path.
  // The internal slots must decide rather than `view.buffer` or `Symbol.toStringTag`, both of
  // which a caller can override on the instance.
  it("refuses shared memory whatever a view's own buffer, the buffer's tag or its prototype claim", () => {
    const refusal = /does not accept SharedArrayBuffer/u;
    const shadowBuffer = <T extends ArrayBufferView>(view: T): T =>
      Object.defineProperty(view, "buffer", { get: () => new ArrayBuffer(8) });
    const variants: ReadonlyArray<readonly [string, () => unknown]> = [
      ["a Uint8Array with an own buffer getter", () => shadowBuffer(new Uint8Array(sab(), 2, 4))],
      [
        "a whole-buffer Int32Array with own buffer, byteOffset and length",
        () =>
          Object.defineProperties(new Int32Array(sab()), {
            buffer: { get: () => new ArrayBuffer(16) },
            byteOffset: { value: 0 },
            length: { value: 4 },
          }),
      ],
      ["a DataView with an own buffer getter", () => shadowBuffer(new DataView(sab()))],
      [
        "a SharedArrayBuffer tagged ArrayBuffer",
        () => Object.defineProperty(sab(), Symbol.toStringTag, { value: "ArrayBuffer" }),
      ],
      [
        "a SharedArrayBuffer with ArrayBuffer.prototype",
        () => Object.setPrototypeOf(sab(), ArrayBuffer.prototype) as unknown,
      ],
      [
        "a SharedArrayBuffer with ArrayBuffer.prototype and its tag",
        () =>
          Object.defineProperty(
            Object.setPrototypeOf(sab(), ArrayBuffer.prototype) as object,
            Symbol.toStringTag,
            { value: "ArrayBuffer" },
          ),
      ],
      [
        "a SharedArrayBuffer with Object.prototype",
        () => Object.setPrototypeOf(sab(), Object.prototype) as unknown,
      ],
      [
        "a SharedArrayBuffer with no prototype",
        () => Object.setPrototypeOf(sab(), null) as unknown,
      ],
      [
        "a view of one with Object.prototype",
        () => Object.setPrototypeOf(new Uint8Array(sab()), Object.prototype) as unknown,
      ],
    ];
    for (const [label, make] of variants) {
      expect(() => refuseSharedView(make()), label).toThrow(refusal);
      for (const wrap of [
        (value: unknown) => value,
        (value: unknown) => ({ nested: [{ deep: value }] }),
        // Left to structuredClone by the walk: checked on the clone.
        (value: unknown) => new Map([["k", value]]),
      ]) {
        let failure: unknown = null;
        try {
          localClone(wrap(make()));
        } catch (error) {
          failure = error;
        }
        expect(failure, label).toBeInstanceOf(TypeError);
        expect((failure as Error).message, label).toMatch(refusal);
      }
    }
    // The other way round: private memory that claims a shared buffer is private, and is copied
    // from the memory it really views.
    const real = Uint8Array.of(1, 2, 3, 4);
    const claiming = Object.defineProperty(real.subarray(1, 3), "buffer", {
      get: () => new SharedArrayBuffer(8),
    });
    expect(() => {
      refuseSharedView(claiming);
    }).not.toThrow();
    const copied = localClone({ claiming }).claiming;
    expect(copied).toEqual(Uint8Array.of(2, 3));
    expect(copied.buffer).toBeInstanceOf(ArrayBuffer);
  });

  // Every buffer is identified by its internal slots, whatever its own keys or prototype: a
  // SharedArrayBuffer given `null` or `Object.prototype` and an own key must not copy as
  // `{ a: 1 }`, and one given `Date.prototype` must not throw "not a Date object".
  it("refuses a SharedArrayBuffer given a plain or Date prototype, own keys or not", () => {
    const refusal = /does not accept SharedArrayBuffer/u;
    const disguise = (proto: object | null, keys: Record<string, unknown>) =>
      Object.assign(Object.setPrototypeOf(sab(), proto) as object, keys);
    const variants: ReadonlyArray<readonly [string, () => unknown]> = [
      ["null prototype and { a: 1 }", () => disguise(null, { a: 1 })],
      ["Object.prototype and { a: 1 }", () => disguise(Object.prototype, { a: 1 })],
      ["Date.prototype", () => disguise(Date.prototype, {})],
      ["Date.prototype and { a: 1 }", () => disguise(Date.prototype, { a: 1 })],
      // `length` and an iterator take the throwing brand checks instead of the probe.
      ["null prototype and { length: 4 }", () => disguise(null, { length: 4 })],
      [
        "Object.prototype and { length: 2 ** 40 }",
        () => disguise(Object.prototype, { length: 2 ** 40 }),
      ],
      [
        "null prototype and an own Symbol.iterator",
        () =>
          Object.defineProperty(disguise(null, { a: 1 }), Symbol.iterator, {
            value: () => [][Symbol.iterator](),
          }),
      ],
    ];
    for (const [label, make] of variants) {
      for (const wrap of [
        (value: unknown) => value,
        (value: unknown) => ({ nested: [{ deep: value }] }),
        (value: unknown) => [1, value],
      ]) {
        const moving = new Uint8Array([7]);
        let failure: unknown = null;
        try {
          localClone({ moving, value: wrap(make()) }, [moving.buffer]);
        } catch (error) {
          failure = error;
        }
        expect(failure, label).toBeInstanceOf(TypeError);
        expect((failure as Error).message, label).toMatch(refusal);
        expect(detached(moving.buffer), label).toBe(false);
      }
    }
  });

  it("copies a private ArrayBuffer given a plain or Date prototype as structuredClone does", () => {
    const disguised = (proto: object | null) =>
      Object.assign(Object.setPrototypeOf(Uint8Array.of(1, 2, 3).buffer, proto) as object, {
        a: 1,
      });
    for (const proto of [null, Object.prototype, Date.prototype]) {
      const copy = localClone({ value: disguised(proto) }).value;
      // structuredClone reads the slots: an ArrayBuffer with ArrayBuffer.prototype and its bytes.
      expect(copy).toBeInstanceOf(ArrayBuffer);
      expect([...new Uint8Array(copy as unknown as ArrayBuffer)]).toEqual([1, 2, 3]);
      expect(copy).toEqual(structuredClone(disguised(proto)));
    }
    // A detached one is refused as structuredClone refuses it.
    const gone = new ArrayBuffer(4);
    structuredClone(gone, { transfer: [gone] });
    expect(() => localClone({ value: Object.setPrototypeOf(gone, null) as unknown })).toThrow(
      expect.objectContaining({ name: "DataCloneError" }),
    );
    // Plain objects with `length` or an iterator, and objects given Date.prototype, still copy.
    expect(localClone({ length: 3, a: [1] })).toEqual({ length: 3, a: [1] });
    // The buffer probe runs no caller code: a `length` getter runs once (the copy's read) and a
    // symbol-keyed iterator getter never (symbol keys are not copied).
    const reads = { length: 0, iterator: 0 };
    const watched = Object.defineProperty(
      {
        get length() {
          reads.length++;
          return 2;
        },
      },
      Symbol.iterator,
      {
        get() {
          reads.iterator++;
          return undefined;
        },
      },
    );
    expect(localClone({ watched })).toEqual({ watched: { length: 2 } });
    const iterable = Object.defineProperty(Object.create(null) as object, Symbol.iterator, {
      get() {
        reads.iterator++;
        return undefined;
      },
    });
    expect(Object.keys(localClone({ iterable }).iterable)).toEqual([]);
    expect(reads).toEqual({ length: 1, iterator: 0 });
    const notADate = Object.assign(Object.create(Date.prototype) as object, { a: 1 });
    expect(localClone({ notADate })).toEqual(structuredClone({ notADate }));
    expect(localClone(new Date(5))).toEqual(new Date(5));
  });

  it("refuses a SharedArrayBuffer or a view of one anywhere, before anything moves", () => {
    const shared = new SharedArrayBuffer(16);
    const refusal = /does not accept SharedArrayBuffer/u;
    for (const value of [
      shared,
      new Uint8Array(shared),
      new Int32Array(shared, 4, 2),
      new DataView(shared),
      { nested: [{ deep: new Float64Array(shared) }] },
      [1, "a", new BigInt64Array(shared)],
      // Values the walk leaves to structuredClone: checked on the clone.
      new Map([["k", new Uint8Array(shared)]]),
      new Set([shared]),
    ]) {
      // structuredClone keeps the memory shared, which is what the protocol cannot allow.
      expect(() => localClone(value)).toThrow(TypeError);
      expect(() => localClone(value)).toThrow(refusal);
    }
    // An Error's own extra fields are not cloned (structuredClone keeps name, message, stack and
    // cause), so nothing shared survives into its copy.
    expect(
      (
        localClone(Object.assign(new Error("boom"), { payload: new Uint8Array(shared) })) as {
          payload?: unknown;
        }
      ).payload,
    ).toBeUndefined();
    // A refused walk detaches nothing it was asked to move.
    const moving = new Uint8Array([1, 2, 3]);
    expect(() => localClone({ moving, shared: new Uint8Array(shared) }, [moving.buffer])).toThrow(
      refusal,
    );
    expect(detached(moving.buffer)).toBe(false);
    // The caller's memory stays as it was and private buffers still copy.
    expect(new Uint8Array(shared)[0]).toBe(0);
    const copy = localClone({ plain: Uint8Array.of(4) });
    expect(copy.plain).toEqual(Uint8Array.of(4));
  });

  it("defines own properties even when Object.prototype has a setter or read-only property", () => {
    Object.defineProperty(Object.prototype, "cloneSetterTest", {
      set() {
        throw new Error("prototype setter invoked");
      },
      configurable: true,
    });
    try {
      const cloned = localClone({
        cloneSetterTest: 1,
        nested: { cloneSetterTest: "x", obj: { cloneSetterTest: true } },
      });
      expect(cloned).toEqual({
        cloneSetterTest: 1,
        nested: { cloneSetterTest: "x", obj: { cloneSetterTest: true } },
      });
    } finally {
      delete (Object.prototype as Record<string, unknown>).cloneSetterTest;
    }

    Object.defineProperty(Object.prototype, "cloneReadOnlyTest", {
      value: 1,
      writable: false,
      configurable: true,
    });
    try {
      const cloned = localClone({
        cloneReadOnlyTest: 5,
        nested: { cloneReadOnlyTest: { cloneReadOnlyTest: 6 } },
      });
      expect(cloned).toEqual({
        cloneReadOnlyTest: 5,
        nested: { cloneReadOnlyTest: { cloneReadOnlyTest: 6 } },
      });
    } finally {
      delete (Object.prototype as Record<string, unknown>).cloneReadOnlyTest;
    }
  });
});

/** A fresh SharedArrayBuffer with recognizable bytes. */
function sab(): SharedArrayBuffer {
  const buffer = new SharedArrayBuffer(16);
  new Uint8Array(buffer).set([9, 8, 7, 6, 5, 4, 3, 2, 1]);
  return buffer;
}
