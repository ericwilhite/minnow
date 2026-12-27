/**
 * Law: contract comment of live/equal.ts: two results are the same when their columns are and
 * their rows hold the same values, however the frames encode them. The oracle is the decoded rows.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { FramePayload, WireFlat, WireVector } from "../owner/frame.js";
import type { StatementSummary, WireColumnMeta } from "../owner/protocol.js";
import { decodeResult } from "../owner/result.js";
import type { PhysicalType } from "../types.js";
import type { Int64Values, VectorData } from "../vector/vector.js";
import { sameLiveValue } from "../live/rows.js";
import { sameLiveResult, type EncodedLiveResult } from "../live/equal.js";

const SUMMARY: StatementSummary = {
  command: "SELECT",
  rowCount: 0,
  counts: null,
  lsn: 1,
  replayed: false,
  closedEarly: false,
  transaction: "idle",
  catalogVersion: 1,
};
const TYPES: Readonly<Record<string, PhysicalType>> = {
  bool: { kind: "bool" },
  int32: { kind: "int32", bits: 32 },
  date: { kind: "date" },
  float64: { kind: "float64" },
  int64: { kind: "int64" },
  timestamp: { kind: "timestamp", zoned: true },
  decimal: { kind: "decimal", precision: null, scale: null },
  interval: { kind: "interval" },
  uuid: { kind: "uuid" },
  text: { kind: "text" },
};
const FORMS = ["flat", "constant", "dictionary"] as const;
const reach = createReach("live result equality", [
  ...Object.keys(TYPES),
  ...FORMS,
  "same rows, other bytes",
  "one value changed",
  "other frame borders",
  "NULL over other bytes",
]);
afterAll(() => reach.assertReached());

/** Values are small numbers (null for NULL); the type gives each its own value. */
type Cell = number | null;
type Draw = (n: number) => number;

const int64 = (values: readonly number[], big: boolean): Int64Values =>
  big
    ? { repr: "int64", values: BigInt64Array.from(values, BigInt) }
    : { repr: "safe", values: Float64Array.from(values) };
function dataOf(type: PhysicalType, values: readonly number[], draw: Draw): VectorData {
  switch (type.kind) {
    case "bool":
      return { layout: "bool", values: Uint8Array.from(values, (value) => value % 2) };
    case "int32":
    case "date":
      return { layout: "i32", values: Int32Array.from(values) };
    case "float64":
      return { layout: "f64", values: Float64Array.from(values, (value) => (value - 2) / 3) };
    case "interval":
      return {
        layout: "interval",
        months: Int32Array.from(values, (value) => value % 2),
        days: Int32Array.from(values, (value) => value >> 1),
        micros: int64(values, draw(2) === 0),
      };
    case "decimal": {
      const perSlot = draw(2) === 0;
      return {
        layout: "decimal",
        scale: perSlot ? null : 2,
        scales: perSlot ? new Uint16Array(values.length).fill(2) : null,
        coefficients: int64(values, draw(2) === 0),
        specials: values.includes(3)
          ? Uint8Array.from(values, (value) => (value === 3 ? 1 : 0))
          : null,
      };
    }
    case "uuid":
      return {
        layout: "fixed16",
        bytes: Uint8Array.from(values.flatMap((v) => new Array<number>(16).fill(v))),
      };
    case "text": {
      // The values lie in the buffer in any order, with bytes nobody points to between them.
      const texts = values.map((value) => new TextEncoder().encode("né".repeat(value)));
      const start = draw(5);
      const offsets = Int32Array.of(start, ...texts.map(() => 0));
      texts.forEach((text, at) => (offsets[at + 1] = (offsets[at] ?? 0) + text.length));
      const bytes = new Uint8Array((offsets.at(-1) ?? 0) + draw(5)).fill(65 + draw(20));
      texts.forEach((text, at) => {
        bytes.set(text, offsets[at]);
      });
      return { layout: "varlen", bytes, offsets };
    }
    default:
      return { layout: "int64", values: int64(values, draw(2) === 0) };
  }
}
function flat(type: PhysicalType, cells: readonly Cell[], draw: Draw): WireFlat {
  const validity = new Uint32Array(Math.ceil(cells.length / 32));
  cells.forEach((cell, at) => {
    if (cell !== null) validity[at >>> 5] = (validity[at >>> 5] ?? 0) | (1 << (at & 31));
  });
  const nulls = cells.includes(null);
  if (nulls) reach.reach("NULL over other bytes");
  return {
    form: "flat",
    length: cells.length,
    validity: nulls || draw(2) === 0 ? validity : null,
    data: dataOf(
      type,
      cells.map((cell) => cell ?? draw(4)),
      draw,
    ),
  };
}
function encode(
  names: readonly string[],
  rows: ReadonlyArray<readonly Cell[]>,
  draw: Draw,
): EncodedLiveResult {
  const columns = names.map((name, at): WireColumnMeta => ({
    name: `c${String(at)}`,
    type: TYPES[name] ?? { kind: "text" },
    sqlType: name,
    nullable: true,
    render: null,
  }));
  const frames: FramePayload[] = [];
  /** Entries each column's stream dictionary has so far, once the column uses one. */
  const known = new Map<number, number[]>();
  for (let from = 0; from < rows.length || from === 0;) {
    const part = rows.slice(from, from + 1 + draw(rows.length + 1));
    if (from > 0) reach.reach("other frame borders");
    const dictionaries: Array<FramePayload["dictionaries"][number]> = [];
    const vectors = columns.map(({ type }, at): WireVector => {
      const cells = part.map((row) => row[at] ?? null);
      const [first] = cells;
      if (first !== undefined && cells.every((cell) => cell === first) && draw(2) === 0) {
        reach.reach("constant");
        return { form: "constant", length: cells.length, value: flat(type, [first], draw) };
      }
      if (draw(2) === 0) {
        reach.reach("flat");
        return flat(type, cells, draw);
      }
      reach.reach("dictionary");
      const entries = known.get(at) ?? [];
      known.set(at, entries);
      const size = entries.length;
      const codes = cells.map((cell) => {
        const value = cell ?? 0;
        if (!entries.includes(value)) entries.push(value);
        return entries.indexOf(value);
      });
      if (entries.length > size)
        dictionaries.push({ id: at, from: size, values: flat(type, entries.slice(size), draw) });
      const { validity } = flat({ kind: "bool" }, cells, draw);
      return {
        form: "dictionary",
        length: cells.length,
        dictionary: at,
        codes: Int32Array.from(codes),
        validity,
      };
    });
    frames.push({ sequence: frames.length, rowCount: part.length, dictionaries, columns: vectors });
    from += part.length;
    if (part.length === 0) break;
  }
  return { columns, frames };
}

for (const seed of seedsFor("next-live-equal", [0x5a3e01, 0x5a3e02]))
  it(`says what the decoded rows say (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.array(fc.constantFrom(...Object.keys(TYPES)), { minLength: 1, maxLength: 4 }),
        fc.array(fc.array(fc.option(fc.nat(3)), { minLength: 4, maxLength: 4 }), { maxLength: 40 }),
        fc.option(fc.tuple(fc.nat(), fc.nat(), fc.option(fc.nat(3)))),
        fc.infiniteStream(fc.nat()),
        (types, rows, change, stream) => {
          reach.beginHistory();
          const draw: Draw = (n) => {
            const next = stream.next();
            return next.done === true ? 0 : next.value % n;
          };
          const other = rows.map((row) => [...row]);
          const row = change === null ? undefined : other[change[0] % Math.max(1, other.length)];
          if (row !== undefined && change !== null) row[change[1] % types.length] = change[2];
          const a = encode(types, rows, draw),
            b = encode(types, other, draw);
          const decoded = [a, b].map((input) =>
            decodeResult({ ...input, summary: { ...SUMMARY, rowCount: rows.length } }).rows(),
          );
          const same = sameLiveValue(decoded[0], decoded[1]);
          expect(sameLiveResult(a, b)).toBe(same);
          for (const type of types) reach.reach(type);
          if (!same) reach.reach("one value changed");
          else if (!sameLiveValue(a.frames, b.frames)) reach.reach("same rows, other bytes");
        },
      ),
      { seed, numRuns: 400 },
    );
  });

it("tells apart columns with another name or type", () => {
  reach.beginHistory();
  const draw: Draw = () => 0;
  const one = encode(["int32"], [], draw);
  expect(sameLiveResult(one, encode(["int32"], [], draw))).toBe(true);
  expect(sameLiveResult(one, encode(["text"], [], draw))).toBe(false);
});
