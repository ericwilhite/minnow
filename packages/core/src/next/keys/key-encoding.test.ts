import fc from "fast-check";
import { describe, expect, it, vi } from "vitest";
import { Governor } from "../memory/governor.js";
import { seedsFor } from "../../testing/seeds.js";
import { xxHash32 } from "../hash/xxhash32.js";
import { TIMESTAMP_NEG_INFINITY, TIMESTAMP_POS_INFINITY } from "../temporal.js";
import { INT32_MAX, INT32_MIN, INT64_MAX, INT64_MIN, type PhysicalType } from "../types.js";
import { setValid, allocateValidity } from "../vector/validity.js";
import { setInt128 } from "../vector/int128.js";
import { VarlenBuilder } from "../vector/varlen.js";
import { encodeArrayValue, type ArrayElement } from "../vector/array-value.js";
import { newDictionaryId, type FlatVector, type Vector } from "../vector/vector.js";
import { ArrayWalk } from "./array-walk.js";
import {
  KeyBatch,
  KeyWriter,
  UnindexableTypeError,
  encodeEqualityKey,
  encodeKeyBatch,
  encodeOneKey,
  encodeSortKey,
  equalityKeyRoom,
  indexKeyKind,
  type DecimalKey,
  type IntervalKey,
  type KeyValue,
  type SortKeyPart,
} from "./key-encoding.js";

const SEEDS = seedsFor("next-key-encoding", [0x6b65, 0x79]);
const hex = (bytes: Uint8Array) => Buffer.from(bytes).toString("hex");
const utf8 = (text: string) => new TextEncoder().encode(text);
const MOOD: PhysicalType = { kind: "enum", name: "mood", labels: ["sad", "ok", "happy"] };
const asc = (type: PhysicalType, value: KeyValue | null): SortKeyPart => ({
  type,
  value,
  direction: "asc",
  nulls: "last",
});

/** Frozen bytes: changing any of these is a stored-format change. */
describe("key encoding golden vectors", () => {
  it.each<[string, SortKeyPart[], string]>([
    ["int32 5", [asc({ kind: "int32", bits: 32 }, 5)], "0180000005"],
    [
      "int32 −1 DESC NULLS FIRST",
      [{ type: { kind: "int32", bits: 32 }, value: -1, direction: "desc", nulls: "first" }],
      "0180000000",
    ],
    ["null ASC NULLS LAST", [asc({ kind: "int32", bits: 32 }, null)], "02"],
    [
      "null DESC NULLS FIRST",
      [{ type: { kind: "text" }, value: null, direction: "desc", nulls: "first" }],
      "00",
    ],
    ["date −infinity", [asc({ kind: "date" }, INT32_MIN)], "0100000000"],
    ["text a\\0b", [asc({ kind: "text" }, new Uint8Array([0x61, 0, 0x62]))], "016100ff620001"],
    [
      "decimal 1.5",
      [asc({ kind: "decimal", precision: null, scale: null }, { coefficient: 15n, scale: 1 })],
      "0104800000011000",
    ],
    [
      "decimal −1.5",
      [asc({ kind: "decimal", precision: null, scale: null }, { coefficient: -15n, scale: 1 })],
      "01027ffffffeefff",
    ],
    [
      "decimal 0",
      [asc({ kind: "decimal", precision: null, scale: null }, { coefficient: 0n, scale: 4 })],
      "0103",
    ],
    [
      "decimal NaN",
      [
        asc(
          { kind: "decimal", precision: null, scale: null },
          { coefficient: 0n, scale: 0, special: "NaN" },
        ),
      ],
      "0106",
    ],
    ["float 1.0", [asc({ kind: "float64" }, 1)], "01bff0000000000000"],
    ["float −1.0", [asc({ kind: "float64" }, -1)], "01400fffffffffffff"],
    ["float −0", [asc({ kind: "float64" }, -0)], "018000000000000000"],
    ["float NaN", [asc({ kind: "float64" }, Number.NaN)], "01fff8000000000000"],
    [
      "timestamp +infinity",
      [asc({ kind: "timestamp", zoned: true }, TIMESTAMP_POS_INFINITY)],
      "01ffffffffffffffff",
    ],
    [
      "timestamp −infinity",
      [asc({ kind: "timestamp", zoned: false }, TIMESTAMP_NEG_INFINITY)],
      "010000000000000000",
    ],
    [
      "interval 1 mon",
      [asc({ kind: "interval" }, { months: 1, days: 0, micros: 0n })],
      "0180000000000000000000025b7f3d4000",
    ],
    ["enum ok (sort: rank)", [asc(MOOD, utf8("ok"))], "010001"],
    [
      "(1 ASC, 'x' DESC)",
      [
        asc({ kind: "int32", bits: 32 }, 1),
        { type: { kind: "text" }, value: utf8("x"), direction: "desc", nulls: "last" },
      ],
      "01800000010187fffe",
    ],
  ])("%s", (_name, parts, expected) => {
    expect(hex(encodeSortKey(parts))).toBe(expected);
  });

  it("equality keys: scale-free NUMERIC, normalized INTERVAL, label-text ENUM, null-safe nulls", () => {
    const decimal: PhysicalType = { kind: "decimal", precision: null, scale: null };
    const eq = (type: PhysicalType, value: KeyValue | null) =>
      hex(encodeEqualityKey([{ type, value }]));
    expect(eq(decimal, { coefficient: 15n, scale: 1 })).toBe(
      eq(decimal, { coefficient: 1500n, scale: 3 }),
    );
    expect(eq(decimal, { coefficient: 15n, scale: 1 })).toBe("0104800000011000");
    expect(eq({ kind: "interval" }, { months: 1, days: 0, micros: 0n })).toBe(
      eq({ kind: "interval" }, { months: 0, days: 30, micros: 0n }),
    );
    expect(eq(MOOD, utf8("ok"))).toBe("016f6b0001");
    expect(eq({ kind: "int32", bits: 32 }, null)).toBe("00");
    expect(() => encodeSortKey([asc(MOOD, utf8("angry"))])).toThrow(RangeError);
    expect(() => encodeSortKey([asc({ kind: "locator", tableId: 1 }, 1)])).toThrow(
      UnindexableTypeError,
    );
  });
});

// ---- Generated consistency: order, equality and hash against reference semantics ----

type Kind =
  | "bool"
  | "int16"
  | "time"
  | "bytes"
  | "int32"
  | "date"
  | "int64"
  | "timestamp"
  | "float64"
  | "float32"
  | "decimal"
  | "text"
  | "uuid"
  | "enum"
  | "interval";

const TYPES: Record<Kind, PhysicalType> = {
  bool: { kind: "bool" },
  int16: { kind: "int32", bits: 16 },
  time: { kind: "time" },
  bytes: { kind: "bytes" },
  int32: { kind: "int32", bits: 32 },
  date: { kind: "date" },
  int64: { kind: "int64" },
  timestamp: { kind: "timestamp", zoned: true },
  float64: { kind: "float64" },
  float32: { kind: "float32" },
  decimal: { kind: "decimal", precision: null, scale: null },
  text: { kind: "text" },
  uuid: { kind: "uuid" },
  enum: MOOD,
  interval: { kind: "interval" },
};

const smallBytes = fc
  .uint8Array({ maxLength: 4 })
  .map((bytes) => bytes.map((b) => [0, 1, 0x61, 0xff][b % 4] ?? 0));

const values: Record<Kind, fc.Arbitrary<KeyValue>> = {
  bool: fc.boolean(),
  int16: fc.integer({ min: -32_768, max: 32_767 }),
  time: fc.oneof(fc.bigInt({ min: 0n, max: 3n }), fc.bigInt({ min: 0n, max: 86_400_000_000n })),
  bytes: fc.uint8Array({ maxLength: 4 }),
  int32: fc.oneof(
    fc.integer({ min: -3, max: 3 }),
    fc.integer(),
    fc.constantFrom(INT32_MIN, INT32_MAX),
  ),
  date: fc.oneof(fc.integer({ min: -3, max: 3 }), fc.constantFrom(INT32_MIN, INT32_MAX)),
  int64: fc.oneof(fc.bigInt({ min: -3n, max: 3n }), fc.bigInt({ min: INT64_MIN, max: INT64_MAX })),
  timestamp: fc.oneof(
    fc.bigInt({ min: -3n, max: 3n }),
    fc.constantFrom(TIMESTAMP_NEG_INFINITY, TIMESTAMP_POS_INFINITY),
  ),
  float64: fc.oneof(
    fc.double(),
    fc.constantFrom(Number.NaN, -0, 0, Infinity, -Infinity, 1, -1, 1.5),
  ),
  float32: fc.float().map((value) => Math.fround(value)),
  decimal: fc.oneof(
    fc.record({
      coefficient: fc.bigInt({ min: -1200n, max: 1200n }),
      scale: fc.integer({ min: -3, max: 5 }),
    }),
    fc.record({
      coefficient: fc.bigInt({ min: -(10n ** 30n), max: 10n ** 30n }),
      scale: fc.integer({ min: -40, max: 40 }),
    }),
    fc.constantFrom<DecimalKey>(
      { coefficient: 0n, scale: 0, special: "NaN" },
      { coefficient: 0n, scale: 0, special: "Infinity" },
      { coefficient: 0n, scale: 0, special: "-Infinity" },
    ),
  ),
  text: smallBytes,
  uuid: fc.uint8Array({ minLength: 16, maxLength: 16 }).map((bytes) => bytes.map((b) => b % 3)),
  enum: fc.constantFrom("sad", "ok", "happy").map(utf8),
  interval: fc.record({
    months: fc.integer({ min: -2, max: 2 }),
    days: fc.integer({ min: -60, max: 60 }),
    micros: fc.constantFrom(0n, 1n, -1n, 86_400_000_000n),
  }),
};

function compareBytes(left: Uint8Array, right: Uint8Array): number {
  const length = Math.min(left.length, right.length);
  for (let index = 0; index < length; index++) {
    const difference = (left[index] ?? 0) - (right[index] ?? 0);
    if (difference !== 0) return Math.sign(difference);
  }
  return Math.sign(left.length - right.length);
}

function decimalRank(value: DecimalKey): number {
  if (value.special === "-Infinity") return 0;
  if (value.special === "Infinity") return 2;
  if (value.special === "NaN") return 3;
  return 1;
}

const bigSign = (value: bigint) => (value > 0n ? 1 : value < 0n ? -1 : 0);

/** SQL comparison by PostgreSQL's rules, independent of the encoder. */
function reference(kind: Kind, a: KeyValue, b: KeyValue): number {
  switch (kind) {
    case "bool":
      return Math.sign(Number(a) - Number(b));
    case "int16":
    case "int32":
    case "date":
      return Math.sign((a as number) - (b as number));
    case "int64":
    case "time":
    case "timestamp":
      return bigSign((a as bigint) - (b as bigint));
    case "float64":
    case "float32": {
      const x = a as number;
      const y = b as number;
      if (Number.isNaN(x) || Number.isNaN(y))
        return Number(Number.isNaN(x)) - Number(Number.isNaN(y));
      return x === y ? 0 : x < y ? -1 : 1;
    }
    case "decimal": {
      const x = a as DecimalKey;
      const y = b as DecimalKey;
      const rank = decimalRank(x) - decimalRank(y);
      if (rank !== 0 || decimalRank(x) !== 1) return Math.sign(rank);
      const scale = Math.max(x.scale, y.scale);
      const align = (v: DecimalKey) => v.coefficient * 10n ** BigInt(scale - v.scale);
      return bigSign(align(x) - align(y));
    }
    case "text":
    case "bytes":
    case "uuid":
      return compareBytes(a as Uint8Array, b as Uint8Array);
    case "enum": {
      const labels = (MOOD as { labels: readonly string[] }).labels;
      const decode = (v: KeyValue) => labels.indexOf(new TextDecoder().decode(v as Uint8Array));
      return Math.sign(decode(a) - decode(b));
    }
    case "interval": {
      const span = (v: IntervalKey) =>
        (BigInt(v.months) * 30n + BigInt(v.days)) * 86_400_000_000n + v.micros;
      return bigSign(span(a as IntervalKey) - span(b as IntervalKey));
    }
  }
}

interface Column {
  readonly kind: Kind;
  readonly direction: "asc" | "desc";
  readonly nulls: "first" | "last";
}

const columnArb: fc.Arbitrary<Column> = fc.record({
  kind: fc.constantFrom(...(Object.keys(TYPES) as Kind[])),
  direction: fc.constantFrom("asc" as const, "desc" as const),
  nulls: fc.constantFrom("first" as const, "last" as const),
});

const tupleArb = (columns: readonly Column[]) =>
  fc.tuple(...columns.map((column) => fc.option(values[column.kind], { freq: 5 })));

const caseArb = fc
  .array(columnArb, { minLength: 1, maxLength: 3 })
  .chain((columns) => fc.tuple(fc.constant(columns), tupleArb(columns), tupleArb(columns)));

function referenceTuple(
  columns: readonly Column[],
  a: Array<KeyValue | null>,
  b: Array<KeyValue | null>,
): number {
  for (const [index, column] of columns.entries()) {
    const x = a[index] ?? null;
    const y = b[index] ?? null;
    let order: number;
    if (x === null || y === null) {
      if (x === y) continue;
      const nullFirst = column.nulls === "first";
      order = x === null ? (nullFirst ? -1 : 1) : nullFirst ? 1 : -1;
      return order;
    }
    order = reference(column.kind, x, y) * (column.direction === "desc" ? -1 : 1);
    if (order !== 0) return order;
  }
  return 0;
}

const sortKey = (columns: readonly Column[], tuple: Array<KeyValue | null>) =>
  encodeSortKey(
    columns.map((column, index) => ({
      type: TYPES[column.kind],
      value: tuple[index] ?? null,
      direction: column.direction,
      nulls: column.nulls,
    })),
  );

const equalityKey = (columns: readonly Column[], tuple: Array<KeyValue | null>) =>
  encodeEqualityKey(
    columns.map((column, index) => ({ type: TYPES[column.kind], value: tuple[index] ?? null })),
  );

describe("key encoding consistency (generated)", () => {
  it.each(SEEDS)("byte order, equality and hashing agree with SQL semantics (seed %i)", (seed) => {
    fc.assert(
      fc.property(caseArb, ([columns, a, b]) => {
        const expected = referenceTuple(columns, a, b);
        expect(compareBytes(sortKey(columns, a), sortKey(columns, b))).toBe(expected);
        const equalA = equalityKey(columns, a);
        const equalB = equalityKey(columns, b);
        expect(compareBytes(equalA, equalB) === 0).toBe(expected === 0);
        if (expected === 0) expect(xxHash32(equalA)).toBe(xxHash32(equalB));
      }),
      { seed, numRuns: 4000 },
    );
  });
});

describe("what may be a persisted key (lead ruling, review A1-2 finding 3)", () => {
  it("refuses arrays and JSON at DDL and makes enum indexes equality-only", () => {
    expect(() => indexKeyKind({ kind: "array", element: { kind: "int32", bits: 32 } })).toThrow(
      UnindexableTypeError,
    );
    expect(() => indexKeyKind({ kind: "json", binary: true })).toThrow(UnindexableTypeError);
    expect(indexKeyKind(MOOD)).toBe("equality");
    for (const kind of Object.keys(TYPES) as Kind[])
      if (kind !== "enum") expect(indexKeyKind(TYPES[kind]), kind).toBe("ordered");
    expect(indexKeyKind({ kind: "interval" })).toBe("ordered");
  });

  it("never encodes JSON bytes as a key (review probe: '2' vs '10', '1' vs '1.0')", () => {
    const json: PhysicalType = { kind: "json", binary: true };
    for (const text of ["2", "10", "1", "1.0"])
      expect(() => encodeEqualityKey([{ type: json, value: utf8(text) }])).toThrow(
        UnindexableTypeError,
      );
  });
});

// ---- The batched vector encoder must equal the scalar reference ----

const unlimited = { allocate: () => true, free: () => undefined };

/** A flat vector holding `items` (null = null slot), in a representation chosen by `repr`. */
function vectorOf(kind: Kind, items: ReadonlyArray<KeyValue | null>, wide: boolean): FlatVector {
  const type = TYPES[kind];
  const length = items.length;
  const validity = allocateValidity(length);
  items.forEach((item, row) => {
    setValid(validity, row, item !== null);
  });
  const flat = (data: FlatVector["data"]): FlatVector => ({
    form: "flat",
    type,
    length,
    validity,
    data,
  });
  switch (kind) {
    case "bool":
      return flat({ layout: "bool", values: Uint8Array.from(items, (v) => (v === true ? 1 : 0)) });
    case "int16":
    case "int32":
    case "date":
      return flat({
        layout: "i32",
        values: Int32Array.from(items, (v) => (v as number | null) ?? 0),
      });
    case "float64":
      return flat({
        layout: "f64",
        values: Float64Array.from(items, (v) => (v as number | null) ?? 0),
      });
    case "float32":
      return flat({
        layout: "f32",
        values: Float32Array.from(items, (v) => (v as number | null) ?? 0),
      });
    case "int64":
    case "time":
    case "timestamp": {
      const big = items.map((v) => (v as bigint | null) ?? 0n);
      const safe = !wide && big.every((v) => v >= -(2n ** 53n) + 1n && v <= 2n ** 53n - 1n);
      return flat({
        layout: "int64",
        values: safe
          ? { repr: "safe", values: Float64Array.from(big, Number) }
          : { repr: "int64", values: BigInt64Array.from(big) },
      });
    }
    case "decimal": {
      const specials = Uint8Array.from(items, (v) => {
        const special = (v as DecimalKey | null)?.special;
        return special === "NaN" ? 1 : special === "Infinity" ? 2 : special === "-Infinity" ? 3 : 0;
      });
      const scales = new Uint16Array(length);
      // Stored scales are ≥ 0: a negative key scale becomes a coefficient with zeros at scale 0.
      const coefficients = items.map((v, row) => {
        const decimal = v as DecimalKey | null;
        const scale = Math.max(0, decimal?.scale ?? 0);
        scales[row] = scale;
        return (decimal?.coefficient ?? 0n) * 10n ** BigInt(scale - (decimal?.scale ?? 0));
      });
      const fits = coefficients.every((c) => c >= -(2n ** 127n) && c < 2n ** 127n);
      const limbs = new Uint32Array(length * 4);
      if (fits) coefficients.forEach((c, row) => setInt128(limbs, row, c));
      return flat({
        layout: "decimal",
        scale: null,
        scales,
        coefficients: fits ? { repr: "int128", limbs } : { repr: "wide", values: coefficients },
        specials,
      });
    }
    case "text":
    case "bytes":
    case "enum": {
      const builder = new VarlenBuilder(length, unlimited);
      for (const v of items) builder.appendBytes((v as Uint8Array | null) ?? new Uint8Array(0));
      return flat(builder.data());
    }
    case "uuid": {
      const bytes = new Uint8Array(length * 16);
      items.forEach((v, row) => {
        if (v !== null) bytes.set(v as Uint8Array, row * 16);
      });
      return flat({ layout: "fixed16", bytes });
    }
    case "interval": {
      const intervals = items.map(
        (v) => (v as IntervalKey | null) ?? { months: 0, days: 0, micros: 0n },
      );
      return flat({
        layout: "interval",
        months: Int32Array.from(intervals, (v) => v.months),
        days: Int32Array.from(intervals, (v) => v.days),
        micros: wide
          ? { repr: "int64", values: BigInt64Array.from(intervals, (v) => v.micros) }
          : { repr: "safe", values: Float64Array.from(intervals, (v) => Number(v.micros)) },
      });
    }
  }
}

const batchCase = fc.array(columnArb, { minLength: 1, maxLength: 3 }).chain((columns) =>
  fc.tuple(
    fc.constant(columns),
    fc.array(tupleArb(columns), { minLength: 1, maxLength: 12 }),
    fc.boolean(),
    fc.array(fc.constantFrom("flat" as const, "dictionary" as const, "constant" as const), {
      minLength: columns.length,
      maxLength: columns.length,
    }),
    fc.boolean(),
  ),
);

/** Row `row`'s key made alone, in one buffer of the size asked for up front, is `key`. */
function expectOneKey(vectors: readonly Vector[], row: number, key: Uint8Array): void {
  let held = 0;
  const charge = {
    allocate: (bytes: number) => {
      held += bytes;
      return true;
    },
    free: (bytes: number) => {
      held -= bytes;
    },
  };
  const out = new KeyBatch(charge, 64, 1);
  const before = held;
  let taken = false;
  charge.allocate = (bytes) => {
    // The buffer is taken once: any growth after it would be a second step.
    if (taken || bytes > equalityKeyRoom(vectors, row)) return false;
    taken = true;
    held += bytes;
    return true;
  };
  expect(encodeOneKey(vectors, row, out)).toBe(true);
  expect(hex(out.key(0))).toBe(hex(key));
  expect(key.length).toBeLessThanOrEqual(equalityKeyRoom(vectors, row));
  out.shrink();
  expect(held).toBe(before);
  out.close();
  expect(held).toBe(0);
}

describe("batched key encoding", () => {
  it.each(SEEDS)("one array's key fits the room asked for it (seed %i)", (seed) => {
    const out = new KeyBatch(unlimited);
    const elements: Record<"int32" | "float32" | "decimal" | "text", fc.Arbitrary<ArrayElement>> = {
      int32: fc.integer(),
      float32: fc.float({ noNaN: true }).map((value) => Math.fround(value)),
      decimal: fc.record({
        coefficient: fc.oneof(
          fc.bigInt({ min: -99n, max: 99n }),
          fc.bigInt({ min: -(10n ** 90n), max: 10n ** 90n }),
        ),
        scale: fc.integer({ min: 0, max: 40 }),
      }),
      text: smallBytes,
    };
    const arrays = fc
      .constantFrom("int32" as const, "float32" as const, "decimal" as const, "text" as const)
      .chain((kind) =>
        fc.tuple(
          fc.constant(kind),
          fc.array(fc.array(fc.option(elements[kind], { freq: 6 }), { maxLength: 40 }), {
            minLength: 1,
            maxLength: 4,
          }),
        ),
      );
    fc.assert(
      fc.property(arrays, ([kind, rows]) => {
        const element = TYPES[kind];
        const builder = new VarlenBuilder(rows.length, unlimited);
        for (const values of rows)
          builder.appendBytes(
            encodeArrayValue(element, {
              dimensions: values.length === 0 ? [] : [values.length],
              lowerBounds: values.length === 0 ? [] : [1],
              elements: values,
            }),
          );
        const vector: FlatVector = {
          form: "flat",
          type: { kind: "array", element },
          length: rows.length,
          validity: null,
          data: builder.data(),
        };
        const columns = [{ vector, direction: "asc" as const, nulls: "last" as const }];
        encodeKeyBatch("equality", columns, { length: rows.length, selection: null }, out);
        rows.forEach((_, row) => {
          expectOneKey([vector], row, out.key(row));
        });
      }),
      { seed, numRuns: 500 },
    );
  });

  it.each(SEEDS)("encodes vectors exactly as the scalar reference (seed %i)", (seed) => {
    const out = new KeyBatch(unlimited);
    fc.assert(
      fc.property(batchCase, ([columns, rows, wide, forms, select]) => {
        const length = rows.length;
        const vectors: Vector[] = columns.map((column, c) => {
          const items = rows.map((row) => row[c] ?? null);
          const form = forms[c] ?? "flat";
          if (form === "constant") {
            const value = vectorOf(column.kind, [items[0] ?? null], wide);
            return { form: "constant", type: value.type, length, value };
          }
          const flat = vectorOf(column.kind, items, wide);
          if (form === "flat") return flat;
          // Dictionary: entries in reverse order, codes point back; nulls in the codes' validity.
          const dictionary = vectorOf(column.kind, [...items].reverse(), wide);
          return {
            form: "dictionary",
            type: flat.type,
            length,
            codes: Int32Array.from(items, (_, row) => length - 1 - row),
            validity: flat.validity,
            dictionary,
            dictionaryId: newDictionaryId(),
          };
        });
        const selected = select ? rows.map((_, row) => row).filter((row) => row % 2 === 0) : null;
        const selection =
          selected === null ? null : { rows: Uint16Array.from(selected), count: selected.length };
        const keyColumns = vectors.map((vector, c) => ({
          vector,
          direction: columns[c]?.direction ?? "asc",
          nulls: columns[c]?.nulls ?? "last",
        }));
        const active = selected ?? rows.map((_, row) => row);
        const effective = (row: number) =>
          rows[row]?.map((value, c) =>
            (forms[c] ?? "flat") === "constant" ? (rows[0]?.[c] ?? null) : value,
          ) ?? [];
        encodeKeyBatch("sort", keyColumns, { length, selection }, out);
        active.forEach((row, k) => {
          expect(hex(out.key(k))).toBe(hex(sortKey(columns, effective(row))));
        });
        encodeKeyBatch("equality", keyColumns, { length, selection }, out);
        active.forEach((row, k) => {
          expect(hex(out.key(k))).toBe(hex(equalityKey(columns, effective(row))));
        });
        active.forEach((row, k) => {
          expectOneKey(vectors, row, out.key(k));
        });
      }),
      { seed, numRuns: 1500 },
    );
  });

  it("reuses its buffers: no allocation per key once grown", () => {
    const out = new KeyBatch(unlimited);
    const vector = vectorOf(
      "int64",
      Array.from({ length: 64 }, (_, i) => BigInt(i)),
      false,
    );
    const columns = [{ vector, direction: "asc" as const, nulls: "last" as const }];
    encodeKeyBatch("sort", columns, { length: 64, selection: null }, out);
    const buffer = out.writer.bytes;
    const offsets = out.offsets;
    for (let round = 0; round < 10; round++)
      encodeKeyBatch("sort", columns, { length: 64, selection: null }, out);
    expect(out.writer.bytes).toBe(buffer);
    expect(out.offsets).toBe(offsets);
  });
});

describe("batched key memory (review A1-3 finding 4)", () => {
  const MiB = 1 << 20;
  const textVector = (values: Uint8Array[]): FlatVector => {
    const builder = new VarlenBuilder(values.length, unlimited);
    for (const value of values) builder.appendBytes(value);
    return {
      form: "flat",
      type: { kind: "text" },
      length: values.length,
      validity: null,
      data: builder.data(),
    };
  };
  const column = (vector: FlatVector) => [
    { vector, direction: "asc" as const, nulls: "last" as const },
  ];

  it("holds one oversized key alone at its exact size, charged, and shrinks on reset (review probe)", async () => {
    const governor = new Governor(64 * MiB);
    const grant = await governor.admit({ label: "keys", minimumBytes: 64 * 1024, spillable: true });
    const out = new KeyBatch(grant);
    const vector = textVector([new Uint8Array(2 * MiB)]);
    expect(encodeKeyBatch("equality", column(vector), { length: 1, selection: null }, out)).toEqual(
      {
        done: true,
        encoded: 1,
      },
    );
    // 1 header byte + 2 MiB zeros escaped to 4 MiB + 2-byte terminator; not doubled to 8 MiB.
    expect(out.key(0).length).toBe(1 + 4 * MiB + 2);
    expect(out.writer.bytes.byteLength).toBe(1 + 4 * MiB + 2);
    expect(grant.allocated).toBe(out.retainedBytes);
    out.writer.reset();
    expect(out.writer.bytes.byteLength).toBe(4096);
    expect(grant.allocated).toBe(out.retainedBytes);
    out.close();
    expect(grant.allocated).toBe(0);
    grant.close();
    expect(governor.usedBytes).toBe(0);
  });

  it("reports a refused key with its required size, and changes nothing", async () => {
    const governor = new Governor(16 * MiB);
    const grant = await governor.admit({
      label: "keys",
      minimumBytes: 64 * 1024,
      spillable: false,
    });
    const out = new KeyBatch(grant);
    const result = encodeKeyBatch(
      "sort",
      column(textVector([new Uint8Array(MiB).fill(1)])),
      { length: 1, selection: null },
      out,
    );
    expect(result).toMatchObject({ done: false, encoded: 0, reason: "denied" });
    expect(result.done || result.requiredBytes).toBeGreaterThan(MiB);
    expect(grant.allocated).toBe(out.retainedBytes);
    // After a loan, the retry fits.
    const loan = await grant.borrow(2 * MiB);
    expect(
      encodeKeyBatch(
        "sort",
        column(textVector([new Uint8Array(MiB).fill(1)])),
        { length: 1, selection: null },
        out,
      ).done,
    ).toBe(true);
    out.writer.reset();
    loan.repay();
    out.close();
    grant.close();
    expect(governor.usedBytes).toBe(0);
  });

  it("stops at the byte target and resumes to the same keys", async () => {
    const values = Array.from({ length: 50 }, (_, i) =>
      new Uint8Array(300 + i).fill((i % 250) + 1),
    );
    const vector = textVector(values);
    const whole = new KeyBatch(unlimited, Infinity);
    encodeKeyBatch("sort", column(vector), { length: 50, selection: null }, whole);
    const expected = Array.from({ length: 50 }, (_, k) => hex(whole.key(k)));
    const governor = new Governor(16 * MiB);
    const grant = await governor.admit({
      label: "keys",
      minimumBytes: 64 * 1024,
      spillable: false,
    });
    const out = new KeyBatch(grant, 4096);
    const seen: string[] = [];
    let from = 0;
    let rounds = 0;
    while (from < 50) {
      const result = encodeKeyBatch(
        "sort",
        column(vector),
        { length: 50, selection: null },
        out,
        from,
      );
      for (let k = 0; k < result.encoded; k++) seen.push(hex(out.key(k)));
      expect(out.writer.bytes.byteLength).toBeLessThanOrEqual(4096);
      if (!result.done) expect(result.reason).toBe("full");
      from += result.encoded;
      rounds += 1;
    }
    expect(rounds).toBeGreaterThan(3);
    expect(seen).toEqual(expected);
    expect(grant.allocated).toBe(out.retainedBytes);
    out.close();
    grant.close();
  });
});

describe("key batch construction (review A1-4 follow-up)", () => {
  it("holds nothing when its minimum cannot be admitted (review probe)", async () => {
    const governor = new Governor(16 << 20);
    const grant = await governor.admit({ label: "keys", minimumBytes: 4096, spillable: false });
    expect(() => new KeyBatch(grant)).toThrow(RangeError);
    expect(grant.allocated).toBe(0);
    grant.close();
    expect(governor.usedBytes).toBe(0);
  });
});

/**
 * A charged key writer builds no buffer before its charge has admitted it (#124 review P3-1: each
 * writer built a 32-byte digit buffer first, so a refused one still made it). Decimal digits now
 * use one shared buffer, or a bigint's own text.
 */
it("builds no buffer before its charge refuses it", () => {
  const events: string[] = [];
  const original = globalThis.Uint8Array;
  try {
    globalThis.Uint8Array = new Proxy(original, {
      construct(target, args, newTarget) {
        events.push(`new ${String(args[0])}`);
        return Reflect.construct(target, args, newTarget) as object;
      },
    });
    expect(
      () =>
        new KeyBatch(
          {
            allocate: (bytes) => {
              events.push(`denied ${String(bytes)}`);
              return false;
            },
            free: () => undefined,
          },
          1 << 20,
          256,
        ),
    ).toThrow(RangeError);
  } finally {
    globalThis.Uint8Array = original;
  }
  expect(events).toEqual(["denied 256"]);
});

it("KeyWriter.escaped matches byte-for-byte across short, long, zero-containing and growing inputs", () => {
  const reference = (src: Uint8Array): Uint8Array => {
    const out: number[] = [];
    for (const b of src) {
      out.push(b);
      if (b === 0) out.push(0xff);
    }
    out.push(0x00, 0x01);
    return Uint8Array.from(out);
  };
  const samples = [
    new Uint8Array(0),
    new Uint8Array([0]),
    new Uint8Array([1, 2, 3]),
    new Uint8Array([0, 1, 2, 0, 3, 0]),
    Uint8Array.from({ length: 23 }, (_, i) => (i % 250) + 1),
    Uint8Array.from({ length: 24 }, (_, i) => (i % 250) + 1),
    Uint8Array.from({ length: 64 }, (_, i) =>
      i === 0 || i === 31 || i === 63 ? 0 : (i % 200) + 1,
    ),
    Uint8Array.from({ length: 128 }, (_, i) => (i % 250) + 1),
  ];
  // Exercise initial buffer growth (starting at 0 bytes) and reuse in one writer.
  const writer = new KeyWriter(4, unlimited);
  for (const sample of samples) {
    writer.reset();
    writer.escaped(sample, 0, sample.length);
    expect(hex(writer.view())).toBe(hex(reference(sample)));
  }
  // Sub-slice with zero outside [start, end) must take the zero-free fast path cleanly,
  // and must bound its zero scan to [start, end) rather than scanning the rest of a shared arena.
  const padded = new Uint8Array(65_536);
  padded.fill(0x41, 4, 65_536);
  padded[0] = 0;
  let maxScanned = 0;
  const typedArrayProto = Object.getPrototypeOf(Uint8Array.prototype) as Uint8Array;
  const originalIncludes = Object.getOwnPropertyDescriptor(typedArrayProto, "includes")?.value as (
    this: Uint8Array,
    search: number,
    from?: number,
  ) => boolean;
  const originalIndexOf = Object.getOwnPropertyDescriptor(typedArrayProto, "indexOf")?.value as (
    this: Uint8Array,
    search: number,
    from?: number,
  ) => number;
  const spyIncludes = vi.spyOn(Uint8Array.prototype, "includes").mockImplementation(function (
    this: Uint8Array,
    search: number,
    from?: number,
  ) {
    maxScanned = Math.max(maxScanned, this.length);
    return originalIncludes.call(this, search, from);
  });
  const spyIndexOf = vi.spyOn(Uint8Array.prototype, "indexOf").mockImplementation(function (
    this: Uint8Array,
    search: number,
    from?: number,
  ) {
    maxScanned = Math.max(maxScanned, this.length);
    return originalIndexOf.call(this, search, from);
  });
  try {
    writer.reset();
    writer.escaped(padded, 4, 36);
  } finally {
    spyIncludes.mockRestore();
    spyIndexOf.mockRestore();
  }
  expect(maxScanned).toBeGreaterThan(0);
  expect(maxScanned).toBeLessThanOrEqual(32);
  expect(hex(writer.view())).toBe(hex(reference(padded.subarray(4, 36))));
  writer.close();
});

it("writeArrayKey releases the cached ArrayWalk buffer when KeyWriterStop aborts encoding mid-array", () => {
  const element: PhysicalType = { kind: "float64" };
  const encoded = encodeArrayValue(element, {
    dimensions: [32],
    lowerBounds: [1],
    elements: Array.from({ length: 32 }, (_, i) => i + 0.5),
  });
  const vector: FlatVector = {
    form: "flat",
    type: { kind: "array", element },
    length: 2,
    validity: null,
    data: {
      layout: "varlen",
      bytes: new Uint8Array([...encoded, ...encoded]),
      offsets: new Int32Array([0, encoded.length, encoded.length * 2]),
    },
  };
  const columns = [{ vector, direction: "asc" as const, nulls: "last" as const }];
  const opened: ArrayWalk[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method
  const origOpen = ArrayWalk.prototype.open;
  const spyOpen = vi.spyOn(ArrayWalk.prototype, "open").mockImplementation(function (
    this: ArrayWalk,
    bytes: Uint8Array,
    start: number,
  ) {
    opened.push(this);
    return origOpen.call(this, bytes, start);
  });
  try {
    // 1. KeyWriterStop("denied"): charge denies growth mid-array.
    let allow = true;
    const deniedCharge = {
      allocate: () => allow,
      free: () => undefined,
    };
    const deniedBatch = new KeyBatch(deniedCharge, 64, 2);
    allow = false;
    const deniedResult = encodeKeyBatch(
      "equality",
      columns,
      { length: 2, selection: null },
      deniedBatch,
    );
    expect(deniedResult.done).toBe(false);
    expect(!deniedResult.done && deniedResult.reason).toBe("denied");
    expect(opened.length).toBeGreaterThan(0);
    for (const walk of opened) expect(walk.bytes.length).toBe(0);
    deniedBatch.close();

    // 2. KeyWriterStop("full"): targetBytes fills mid-second-row.
    opened.length = 0;
    const fullBatch = new KeyBatch(unlimited, encoded.length + 16, 64);
    const fullResult = encodeKeyBatch(
      "equality",
      columns,
      { length: 2, selection: null },
      fullBatch,
    );
    expect(fullResult.done).toBe(false);
    expect(!fullResult.done && fullResult.reason).toBe("full");
    expect(opened.length).toBeGreaterThan(0);
    for (const walk of opened) expect(walk.bytes.length).toBe(0);
    fullBatch.close();
  } finally {
    spyOpen.mockRestore();
  }
});
