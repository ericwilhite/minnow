/**
 * Law (join-frames.ts): the small frames of a result as one frame have the same rows in the same
 * order, take less, own every buffer they send, and stay apart when a column has different forms.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { FramePayload, WireFlat, WireVector } from "../owner/frame.js";
import { joinFrames, KeptFrames } from "./join-frames.js";
import { JOINED_BYTES, valueBytes } from "./result-size.js";
import type { Frame } from "./tight-frame.js";

const KINDS = [
  "bool",
  "i32",
  "f32",
  "f64",
  "safe",
  "int64",
  "decimal",
  "scales",
  "int128",
  "text",
  "uuid",
  "interval",
  "dictionary",
] as const;
type Kind = (typeof KINDS)[number];
const reach = createReach("joined live frames", [
  ...KINDS,
  "nulls in some frames only",
  "text that starts inside its buffer",
  "a buffer longer than its rows",
  "a buffer two columns share",
  "dictionary entries in a later frame",
  "special decimals in some frames only",
  "frames of different forms",
]);
afterAll(() => reach.assertReached());

type Numbers = Int32Array | Float64Array | BigInt64Array;
/** The cells of a column, read slot by slot. Codes read as their entries. */
function cells(frames: readonly FramePayload[], at: number): unknown[] {
  const entries = new Map<number, unknown[]>();
  const slot = (data: WireFlat["data"], row: number): unknown => {
    switch (data.layout) {
      case "int64":
        return String(data.values.values[row]);
      case "decimal": {
        const { coefficients } = data;
        const value =
          coefficients.repr === "int128"
            ? [...coefficients.limbs.subarray(row * 4, row * 4 + 4)].join()
            : String(coefficients.values[row]);
        return [data.scale ?? data.scales?.[row], data.specials?.[row] ?? 0, value];
      }
      case "varlen":
        return [...data.bytes.subarray(data.offsets[row], data.offsets[row + 1])].join();
      case "fixed16":
        return [...data.bytes.subarray(row * 16, row * 16 + 16)].join();
      case "interval":
        return [data.months[row], data.days[row], String(data.micros.values[row])];
      default:
        return data.values[row];
    }
  };
  return frames.flatMap((frame) => {
    for (const { id, from, values } of frame.dictionaries) {
      const known = entries.get(id) ?? [];
      expect(from).toBe(known.length);
      for (let row = 0; row < values.length; row++) known.push(slot(values.data, row));
      entries.set(id, known);
    }
    const column = frame.columns[at] as Exclude<WireVector, { form: "constant" }>;
    expect(column.length).toBe(frame.rowCount);
    return Array.from({ length: column.length }, (_, row) => {
      if (
        column.validity !== null &&
        (((column.validity[row >>> 5] ?? 0) >>> (row & 31)) & 1) === 0
      )
        return null;
      return column.form === "flat"
        ? slot(column.data, row)
        : entries.get(column.dictionary)?.[column.codes[row] ?? -1];
    });
  });
}

const frame = (payload: FramePayload): Frame => {
  const transfer = new Set<ArrayBuffer>();
  const visit = (value: unknown): void => {
    if (ArrayBuffer.isView(value)) transfer.add(value.buffer as ArrayBuffer);
    else if (typeof value === "object" && value !== null) Object.values(value).forEach(visit);
  };
  visit(payload);
  return { payload, transfer: [...transfer] };
};

for (const seed of seedsFor("next-live-join-frames", [0x10f1, 0x10f2, 0x10f3]))
  it(`small frames as one have the same rows (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.array(fc.integer({ min: 0, max: 70 }), { minLength: 2, maxLength: 6 }),
        fc.array(fc.constantFrom(...KINDS), { minLength: 1, maxLength: 5 }),
        fc.infiniteStream(fc.nat(0x7fffffff)),
        fc.record({ spare: fc.boolean(), shared: fc.boolean(), apart: fc.boolean() }),
        (counts, kinds, stream, { spare, shared, apart }) => {
          reach.beginHistory();
          const random = (below: number): number => (stream.next().value ?? 0) % below;
          const size = (rows: number) => rows + (spare ? 3 : 0);
          if (spare) reach.reach("a buffer longer than its rows");
          const sent = kinds.map(() => 0);
          const text = (rows: number): WireFlat["data"] => {
            const start = random(3);
            if (start > 0 && rows > 0) reach.reach("text that starts inside its buffer");
            const offsets = new Int32Array(rows + 1).fill(start);
            for (let row = 1; row <= rows; row++)
              offsets[row] = (offsets[row - 1] ?? 0) + random(5);
            const bytes = new Uint8Array(offsets[rows] ?? 0).map(() => random(256));
            return { layout: "varlen", offsets, bytes };
          };
          const data = (kind: Kind, rows: number): WireFlat["data"] => {
            const fill = <T extends Numbers | Uint8Array | Float32Array>(array: T): T => {
              for (let i = 0; i < array.length; i++)
                (array as Record<number, unknown>)[i] =
                  array instanceof BigInt64Array ? BigInt(random(1e9)) << 20n : random(256) - 128;
              return array;
            };
            const n = size(rows);
            switch (kind) {
              case "bool":
                return { layout: "bool", values: fill(new Uint8Array(n)) };
              case "i32":
                return { layout: "i32", values: fill(new Int32Array(n)) };
              case "f32":
                return { layout: "f32", values: fill(new Float32Array(n)) };
              case "f64":
                return { layout: "f64", values: fill(new Float64Array(n)) };
              case "safe":
                return {
                  layout: "int64",
                  values: { repr: "safe", values: fill(new Float64Array(n)) },
                };
              case "int64":
                return {
                  layout: "int64",
                  values: { repr: "int64", values: fill(new BigInt64Array(n)) },
                };
              case "decimal":
              case "scales": {
                const some = random(3) === 0;
                if (some && rows > 0) reach.reach("special decimals in some frames only");
                return {
                  layout: "decimal",
                  scale: kind === "decimal" ? 2 : null,
                  scales: kind === "decimal" ? null : new Uint16Array(n).map(() => random(9)),
                  coefficients: { repr: "int64", values: fill(new BigInt64Array(n)) },
                  specials: some ? new Uint8Array(n).map(() => random(3)) : null,
                };
              }
              case "int128":
                return {
                  layout: "decimal",
                  scale: 4,
                  scales: null,
                  coefficients: {
                    repr: "int128",
                    limbs: new Uint32Array(n * 4).map(() => random(1e9)),
                  },
                  specials: null,
                };
              case "uuid":
                return { layout: "fixed16", bytes: fill(new Uint8Array(n * 16)) };
              case "interval":
                return {
                  layout: "interval",
                  months: fill(new Int32Array(n)),
                  days: fill(new Int32Array(n)),
                  micros: { repr: "int64", values: fill(new BigInt64Array(n)) },
                };
              default:
                return text(rows);
            }
          };
          const frames = counts.map((rows, sequence) => {
            const dictionaries: Array<FramePayload["dictionaries"][number]> = [];
            const columns = kinds.map((kind, at): WireVector => {
              reach.reach(kind);
              const nulls = random(3) === 0;
              if (nulls && rows > 0) reach.reach("nulls in some frames only");
              const validity = nulls
                ? new Uint32Array(Math.ceil(rows / 32)).map(() => random(0x7fffffff))
                : null;
              if (kind !== "dictionary")
                return { form: "flat", length: rows, validity, data: data(kind, rows) };
              const from = sent[at] ?? 0,
                more = from === 0 ? 2 : random(3);
              if (more > 0) {
                if (sequence > 0) reach.reach("dictionary entries in a later frame");
                const values: WireFlat = {
                  form: "flat",
                  length: more,
                  validity: null,
                  data: text(more),
                };
                dictionaries.push({ id: at, from, values });
                sent[at] = from + more;
              }
              const codes = new Int32Array(size(rows)).map(() => random(from + more));
              return { form: "dictionary", length: rows, codes, validity, dictionary: at };
            });
            if (shared && columns[0] !== undefined) {
              reach.reach("a buffer two columns share");
              columns.push(columns[0]);
            }
            return frame({ sequence, rowCount: rows, columns, dictionaries });
          });
          const payloads = frames.map(({ payload }) => payload);
          if (apart) {
            reach.reach("frames of different forms");
            const last = frames.at(-1);
            if (last === undefined) throw new Error("There are frames");
            const rows = last.payload.rowCount,
              validity = null,
              other: WireVector = { form: "flat", length: rows, validity, data: text(rows) },
              kind = kinds[0] === "text" ? "i32" : "text",
              column = kind === "text" ? other : { ...other, data: data("i32", rows) },
              columns = [column, ...last.payload.columns.slice(1)];
            expect(
              joinFrames([...frames.slice(0, -1), frame({ ...last.payload, columns })]),
            ).toBeNull();
            return;
          }
          const joined = joinFrames(frames);
          if (joined === null) throw new Error("These frames can be one");
          expect(joined.payload.rowCount).toBe(counts.reduce((sum, rows) => sum + rows, 0));
          for (const at of joined.payload.columns.keys())
            expect(cells([joined.payload], at)).toEqual(cells(payloads, at));
          expect(new Set(joined.transfer)).toEqual(new Set(frame(joined.payload).transfer));
          expect(joined.transfer.length).toBe(new Set(joined.transfer).size);
          expect(valueBytes(joined.payload)).toBeLessThan(
            payloads.reduce((sum, payload) => sum + valueBytes(payload), 0),
          );

          const kept = new KeptFrames();
          let taken = 0;
          for (const next of frames) {
            const bytes = valueBytes(next.payload);
            taken += bytes;
            if (kept.add(next, bytes) || random(3) === 0) taken -= kept.join();
          }
          taken -= kept.join();
          const result = kept.result();
          expect(result.frames.map(({ sequence }) => sequence)).toEqual([...result.frames.keys()]);
          expect(taken).toBe(result.frames.reduce((sum, payload) => sum + valueBytes(payload), 0));
          for (const at of joined.payload.columns.keys())
            expect(cells(result.frames, at)).toEqual(cells(payloads, at));
        },
      ),
      { seed, numRuns: 150 },
    );
  });

it("frames that hold much already stay as they are", () => {
  const big = (sequence: number) => {
    const values = new Float64Array(JOINED_BYTES / 8);
    const data = { layout: "f64" as const, values };
    const column: WireVector = { form: "flat", length: values.length, validity: null, data };
    return frame({ sequence, rowCount: values.length, columns: [column], dictionaries: [] });
  };
  const kept = new KeptFrames(),
    frames = [big(0), big(1), big(2)];
  for (const each of frames) {
    expect(kept.add(each, valueBytes(each.payload))).toBe(true);
    expect(kept.joining).toBe(0);
    expect(kept.join()).toBe(0);
  }
  expect(kept.result().transfer).toEqual(frames.flatMap(({ transfer }) => transfer));
});
