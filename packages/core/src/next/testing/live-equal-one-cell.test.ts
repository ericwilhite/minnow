/**
 * Law: contract comment of live/equal.ts: two results are the same when their columns are and
 * their rows hold the same values. Here both have the same frames except for one cell, as after a
 * commit that changed one value. The comparer does not read the cells of frames it finds equal, so
 * it has to see every kind of change in them. The oracle is the decoded rows, cell by cell.
 */
import { afterAll, describe, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { mulberry32, seedsFor } from "../../testing/seeds.js";
import {
  materializePackedFrame,
  planPackedFrame,
  resolvePackColumns,
} from "../exec/result-pack.js";
import { LiveRowComparer, sameLiveResult, type EncodedLiveResult } from "../live/equal.js";
import { sameLiveValue } from "../live/rows.js";
import type { FramePayload, WireVector } from "../owner/frame.js";
import { decodeResult } from "../owner/result.js";
import type { PhysicalType } from "../types.js";
import type { FlatVector, Int64Values, VectorData } from "../vector/vector.js";
import { SUMMARY } from "./live-encoded-rows.test.fixture.js";

const TYPES = {
  bool: { kind: "bool" },
  int32: { kind: "int32", bits: 32 },
  date: { kind: "date" },
  float32: { kind: "float32" },
  float64: { kind: "float64" },
  int64: { kind: "int64" },
  timestamp: { kind: "timestamp", zoned: true },
  interval: { kind: "interval" },
  "numeric(12, 2)": { kind: "decimal", precision: 12, scale: 2 },
  numeric: { kind: "decimal", precision: null, scale: null },
  uuid: { kind: "uuid" },
  text: { kind: "text" },
  bytes: { kind: "bytes" },
} as const satisfies Record<string, PhysicalType>;
type TypeName = keyof typeof TYPES;
const NAMES = Object.keys(TYPES) as TypeName[];

/** Each kind of change, with the types it can happen to. */
const CHANGES = {
  "another value": NAMES,
  "NULL or not": NAMES,
  "another scale": ["numeric"],
  "a number or NaN": ["numeric(12, 2)", "numeric"],
  "another offset": ["text", "bytes"],
  "the last bytes of an array": ["bool", "text", "bytes"],
  "0 or -0": ["float32", "float64"],
  "another code of a dictionary": ["text"],
  "bytes under a NULL": NAMES,
} as const satisfies Record<string, readonly TypeName[]>;
type Change = keyof typeof CHANGES;
const changes = Object.keys(CHANGES) as Change[];
const state = (change: Change) => `same frames except one cell: ${change}` as const;

const reach = createReach("live result equality, one cell changed", [
  ...changes.map(state),
  ...NAMES.map((name) => `another value: ${name}` as const),
  "the same frames, rows with other numbers",
]);
afterAll(() => reach.assertReached());

type Int = (n: number) => number;
const from = <T>(length: number, make: () => T): T[] => Array.from({ length }, make);

function int64(rows: number, int: Int): Int64Values {
  const values = from(rows, () => int(2_000_000) - 1_000_000);
  return int(2) === 0
    ? { repr: "safe", values: Float64Array.from(values) }
    : { repr: "int64", values: BigInt64Array.from(values, BigInt) };
}
function dataOf(name: TypeName, rows: number, int: Int): VectorData {
  switch (name) {
    case "bool":
      return { layout: "bool", values: Uint8Array.from(from(rows, () => int(2))) };
    case "int32":
    case "date":
      return { layout: "i32", values: Int32Array.from(from(rows, () => int(40_000) - 20_000)) };
    case "float32":
      return { layout: "f32", values: Float32Array.from(from(rows, () => int(4) / 2)) };
    case "float64":
      return { layout: "f64", values: Float64Array.from(from(rows, () => int(4) / 2)) };
    case "int64":
    case "timestamp":
      return { layout: "int64", values: int64(rows, int) };
    case "interval":
      return {
        layout: "interval",
        months: Int32Array.from(from(rows, () => int(9))),
        days: Int32Array.from(from(rows, () => int(9))),
        micros: int64(rows, int),
      };
    case "numeric(12, 2)":
    case "numeric":
      return {
        layout: "decimal",
        scale: name === "numeric" ? null : 2,
        scales: name === "numeric" ? Uint16Array.from(from(rows, () => int(6))) : null,
        coefficients:
          int(3) === 0
            ? // Four limbs a value, the highest one small: 128 bits, far from overflow.
              {
                repr: "int128",
                limbs: Uint32Array.from({ length: rows * 4 }, (_, at) =>
                  at % 4 === 3 ? int(9) : int(2 ** 32),
                ),
              }
            : int64(rows, int),
        specials: int(2) === 0 ? Uint8Array.from(from(rows, () => (int(9) === 0 ? 1 : 0))) : null,
      };
    case "uuid":
      return { layout: "fixed16", bytes: Uint8Array.from(from(rows * 16, () => int(256))) };
    case "text":
    case "bytes": {
      const offsets = new Int32Array(rows + 1);
      for (let row = 0; row < rows; row++) offsets[row + 1] = (offsets[row] ?? 0) + int(9);
      const bytes = Uint8Array.from(from(offsets[rows] ?? 0, () => 97 + int(26)));
      return { layout: "varlen", offsets, bytes };
    }
  }
}

/** Frames as the result sink packs them. */
function framesOf(names: readonly TypeName[], rows: number, int: Int): FramePayload[] {
  const nulls = int(3) / 4;
  const vectors = names.map((name): FlatVector => {
    const validity = new Uint32Array(Math.ceil(rows / 32));
    for (let row = 0; row < rows; row++)
      if (int(100) >= nulls * 100)
        validity[row >>> 5] = (validity[row >>> 5] ?? 0) | (1 << (row & 31));
    return {
      form: "flat",
      type: TYPES[name],
      length: rows,
      validity: nulls === 0 ? null : validity,
      data: dataOf(name, rows, int),
    };
  });
  const columns = resolvePackColumns(vectors);
  if (columns === null) throw new Error("These columns can be packed");
  const frames: FramePayload[] = [];
  for (let at = 0; at < rows;) {
    const plan = planPackedFrame(columns, null, at, Math.min(rows - at, 1 + int(60)), 1 << 20);
    frames.push({
      sequence: frames.length,
      rowCount: plan.rows,
      dictionaries: [],
      columns: materializePackedFrame(plan, null, at),
    });
    at += plan.rows;
  }
  return frames;
}
/** The same rows with the texts of one column in a dictionary of the stream. */
function withDictionary(frames: readonly FramePayload[], column: number): FramePayload[] {
  const [first] = frames;
  if (first === undefined) return [];
  const words = ["amber", "blue", "coral"];
  const bytes = new TextEncoder().encode(words.join(""));
  return frames.map((frame) => ({
    ...frame,
    dictionaries:
      frame === first
        ? [
            {
              id: 7,
              from: 0,
              values: {
                form: "flat",
                length: words.length,
                validity: null,
                data: { layout: "varlen", bytes, offsets: Int32Array.of(0, 5, 9, 14) },
              },
            },
          ]
        : [],
    columns: frame.columns.map((vector, at): WireVector => {
      if (at !== column || vector.form !== "flat") return vector;
      const { length, validity } = vector;
      const codes = Int32Array.from({ length }, (_, row) => row % words.length);
      return { form: "dictionary", dictionary: 7, length, validity, codes };
    }),
  }));
}

const isValid = ({ validity }: { validity: Uint32Array | null }, row: number): boolean =>
  validity === null || (((validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) !== 0;
/** A typed array whose elements any of these tests may change in place. */
type Numbers = Record<number, number>;
const big = ({ values }: Int64Values, row: number): void => {
  if (values instanceof BigInt64Array) values[row] = (values[row] ?? 0n) + 1n;
  else values[row] = (values[row] ?? 0) + 1;
};

/** Changes the bytes of one value; false when it has none. */
function changeValue(data: VectorData, row: number): boolean {
  switch (data.layout) {
    case "bool":
      data.values[row] = 1 - (data.values[row] ?? 0);
      return true;
    case "i32":
    case "f32":
    case "f64":
      (data.values as Numbers)[row] = (data.values[row] ?? 0) + 1;
      return true;
    case "int64":
      big(data.values, row);
      return true;
    case "interval":
      if (row % 3 === 0) data.months[row] = (data.months[row] ?? 0) + 1;
      else if (row % 3 === 1) data.days[row] = (data.days[row] ?? 0) + 1;
      else big(data.micros, row);
      return true;
    case "fixed16":
      data.bytes[row * 16 + (row % 16)] = (data.bytes[row * 16 + (row % 16)] ?? 0) ^ 1;
      return true;
    case "decimal": {
      const { coefficients, specials } = data;
      // The number behind a NaN is not read.
      if (coefficients.repr === "wide" || (specials?.[row] ?? 0) !== 0) return false;
      if (coefficients.repr === "int128") {
        const limb = row * 4 + (row % 4);
        coefficients.limbs[limb] = (coefficients.limbs[limb] ?? 0) ^ 1;
      } else big(coefficients, row);
      return true;
    }
    case "varlen": {
      const at = data.offsets[row] ?? 0;
      if (at === data.offsets[row + 1]) return false;
      data.bytes[at] = (data.bytes[at] ?? 0) ^ 1;
      return true;
    }
  }
}
/** Changes one cell in place; false when this cell cannot change that way. */
function changeCell(change: Change, vector: WireVector, row: number, rowCount: number): boolean {
  if (vector.form === "constant") return false;
  const valid = isValid(vector, row);
  if (change === "NULL or not") {
    if (vector.validity === null) return false;
    vector.validity[row >>> 5] = (vector.validity[row >>> 5] ?? 0) ^ (1 << (row & 31));
    return true;
  }
  if (valid === (change === "bytes under a NULL")) return false;
  if (vector.form === "dictionary") {
    if (change !== "another code of a dictionary") return false;
    vector.codes[row] = ((vector.codes[row] ?? 0) + 1) % 3;
    return true;
  }
  const { data } = vector;
  switch (change) {
    case "another value":
    case "bytes under a NULL":
      return changeValue(data, row);
    case "another scale":
      if (data.layout !== "decimal" || data.scales === null) return false;
      if ((data.specials?.[row] ?? 0) !== 0) return false;
      data.scales[row] = (data.scales[row] ?? 0) + 1;
      return true;
    case "a number or NaN":
      if (data.layout !== "decimal" || data.specials === null) return false;
      data.specials[row] = 1 - (data.specials[row] ?? 0);
      return true;
    case "another offset":
      // The last text ends sooner: no byte changes, and no other text.
      if (data.layout !== "varlen" || row !== rowCount - 1) return false;
      if (data.offsets[row] === data.offsets[row + 1]) return false;
      data.offsets[row + 1] = (data.offsets[row + 1] ?? 0) - 1;
      return true;
    case "the last bytes of an array": {
      // Long enough to be read a word at a time, with some bytes left over.
      if (row !== rowCount - 1) return false;
      if (data.layout !== "bool" && data.layout !== "varlen") return false;
      const bytes = data.layout === "bool" ? data.values : data.bytes;
      const last = bytes.length - 1;
      if (bytes.length < 16 || bytes.length % 4 === 0) return false;
      if (data.layout === "varlen" && (data.offsets[row] ?? 0) > last) return false;
      bytes[last] = (bytes[last] ?? 0) ^ 1;
      return true;
    }
    case "0 or -0":
      if ((data.layout !== "f32" && data.layout !== "f64") || data.values[row] !== 0) return false;
      (data.values as Numbers)[row] = Object.is(data.values[row], 0) ? -0 : 0;
      return true;
    case "another code of a dictionary":
      return false;
  }
}

/** One of the results: a change needs a column of a type that can have it. */
function resultOf(change: Change | null, int: Int): EncodedLiveResult {
  const fitting: readonly TypeName[] = change === null ? NAMES : CHANGES[change];
  const names = from(1 + int(3), () => NAMES[int(NAMES.length)] ?? "text");
  const at = int(names.length);
  names[at] = fitting[int(fitting.length)] ?? "text";
  const frames = framesOf(names, 1 + int(100), int);
  return {
    columns: names.map((name, column) => ({
      name: `c${String(column)}`,
      type: TYPES[name],
      sqlType: name,
      nullable: true,
      render: null,
    })),
    frames: change === "another code of a dictionary" ? withDictionary(frames, at) : frames,
  };
}
const rowsOf = (result: EncodedLiveResult): unknown[][] =>
  decodeResult({ ...result, summary: SUMMARY }).tuples();
const generator = (seed: number): Int => {
  const random = mulberry32(seed);
  return (n) => Math.floor(random() * n);
};
const RUNS = 150;

describe.each(changes)("the same frames except one cell: %s", (change) => {
  for (const seed of seedsFor("next-live-equal-one-cell", [0x5a3f01, 0x5a3f02]))
    it(`is seen where the decoded rows show it (seed ${String(seed)})`, () => {
      const int = generator(seed);
      for (let run = 0; run < RUNS; run++) {
        reach.beginHistory();
        const before = resultOf(change, int);
        const after = structuredClone(before);
        // Every cell that can change this way, and one of them.
        const cells = after.frames.flatMap((frame, at) =>
          frame.columns.flatMap((_, column) =>
            Array.from({ length: frame.rowCount }, (__, row) => ({ frame, at, column, row })),
          ),
        );
        let changed: (typeof cells)[number] | undefined;
        while (changed === undefined && cells.length > 0) {
          const [cell] = cells.splice(int(cells.length), 1);
          const vector = cell?.frame.columns[cell.column];
          if (cell === undefined || vector === undefined) break;
          if (changeCell(change, vector, cell.row, cell.frame.rowCount)) changed = cell;
        }
        if (changed === undefined) continue;
        const { at, column } = changed;
        const row =
          changed.row + before.frames.slice(0, at).reduce((sum, { rowCount }) => sum + rowCount, 0);

        const [old, now] = [rowsOf(before), rowsOf(after)];
        const different = old.flatMap((cellsOfRow, r) =>
          cellsOfRow.flatMap((value, c) => (sameLiveValue(value, now[r]?.[c]) ? [] : [[r, c]])),
        );
        const hidden = change === "bytes under a NULL";
        expect(different).toEqual(hidden ? [] : [[row, column]]);

        expect(sameLiveResult(before, after)).toBe(hidden);
        expect(sameLiveResult(after, before)).toBe(hidden);
        const comparer = new LiveRowComparer(before, after);
        const columns = before.columns.map((_, c) => c);
        for (const r of old.keys())
          expect(comparer.sameRow(columns, r, r)).toBe(hidden || r !== row);
        for (const c of columns)
          expect(comparer.sameCell(c, row, row)).toBe(hidden || c !== column);
        reach.reach(state(change));
        if (change === "another value")
          reach.reach(`another value: ${before.columns[column]?.sqlType as TypeName}`);
      }
    });
});

for (const seed of seedsFor("next-live-equal-other-rows", [0x5a3f11, 0x5a3f12]))
  it(`rows with other numbers are read although their frames are equal (seed ${String(seed)})`, () => {
    const int = generator(seed);
    for (let run = 0; run < RUNS; run++) {
      reach.beginHistory();
      const before = resultOf(null, int);
      const after = structuredClone(before);
      expect(sameLiveResult(before, after)).toBe(true);
      const rows = rowsOf(before);
      const comparer = new LiveRowComparer(before, after);
      const columns = before.columns.map((_, c) => c);
      for (let pair = 0; pair < 20; pair++) {
        const left = int(rows.length),
          right = int(rows.length);
        const same = columns.map((c) => sameLiveValue(rows[left]?.[c], rows[right]?.[c]));
        expect(comparer.sameRow(columns, left, right)).toBe(!same.includes(false));
        for (const c of columns) expect(comparer.sameCell(c, left, right)).toBe(same[c]);
        if (same.includes(false)) reach.reach("the same frames, rows with other numbers");
      }
    }
  });
