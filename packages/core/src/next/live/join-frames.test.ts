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
import {
  JOINED_BYTES,
  LARGEST_FRAME_BYTES,
  LIVE_FRAME_BYTES,
  ResultSize,
  valueBytes,
} from "./result-size.js";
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
  "full frames stay apart",
  "cramped join recovered",
  "oversized frame keeps prior small frames joined",
  "two-cut null bitmap and bool least bound",
  "wide one-row compaction bounds joins",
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
    expect(kept.add(each, valueBytes(each.payload))).toBe(false);
    expect(kept.joining).toBe(0);
    // Skipping join() when joining === 0 (as LiveRuntime does) must still leave them unjoined.
  }
  expect(kept.result().transfer).toEqual(frames.flatMap(({ transfer }) => transfer));
});

for (const seed of seedsFor("next-live-join-frames-bounds", [0x11f1, 0x11f2, 0x11f3]))
  it(`joined frames stay bounded, recover after cramped skips, and satisfy two-cut least bound (seed ${String(seed)})`, () => {
    const makeFrame = (
      sequence: number,
      rows: number,
      kind: "i32-text" | "bool-null" | "i32-null",
      textBytes: number,
      nullRate: number,
    ): Frame => {
      const makeValidity = (len: number): Uint32Array | null => {
        if (nullRate === 0 || len === 0) return null;
        const words = new Uint32Array(Math.ceil(len / 32));
        for (let r = 0; r < len; r++) {
          const valid = nullRate === 100 ? false : (sequence + r) % 10 !== 0;
          if (valid) words[r >>> 5] = (words[r >>> 5] ?? 0) | (1 << (r & 31));
        }
        return words;
      };
      if (kind === "bool-null") {
        const columns: WireVector[] = Array.from({ length: 8 }, () => ({
          form: "flat",
          length: rows,
          validity: makeValidity(rows),
          data: { layout: "bool", values: new Uint8Array(rows) },
        }));
        return frame({ sequence, rowCount: rows, columns, dictionaries: [] });
      }
      if (kind === "i32-null") {
        const columns: WireVector[] = Array.from({ length: 8 }, () => ({
          form: "flat",
          length: rows,
          validity: makeValidity(rows),
          data: { layout: "i32", values: new Int32Array(rows) },
        }));
        return frame({ sequence, rowCount: rows, columns, dictionaries: [] });
      }
      const id = new Int32Array(rows);
      for (let i = 0; i < rows; i++) id[i] = i;
      const offsets = new Int32Array(rows + 1);
      for (let i = 1; i <= rows; i++) offsets[i] = i * textBytes;
      const bytes = new Uint8Array(rows * textBytes);
      return frame({
        sequence,
        rowCount: rows,
        columns: [
          {
            form: "flat",
            length: rows,
            validity: makeValidity(rows),
            data: { layout: "i32", values: id },
          },
          {
            form: "flat",
            length: rows,
            validity: makeValidity(rows),
            data: { layout: "varlen", offsets, bytes },
          },
        ],
        dictionaries: [],
      });
    };
    const dataBytes = (f: Frame) => f.transfer.reduce((sum, buf) => sum + buf.byteLength, 0);
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            kind: fc.constantFrom(
              "small" as const,
              "nearFull" as const,
              "exactFull" as const,
              "oversized" as const,
            ),
            rows: fc.integer({ min: 1, max: 20 }),
            cramped: fc.boolean(),
          }),
          { minLength: 2, maxLength: 16 },
        ),
        (specs) => {
          reach.beginHistory();
          const kept = new KeptFrames();
          const uncramped = new KeptFrames();
          const size = new ResultSize();
          let taken = 0;
          let hadCramped = false;
          let hadSmallBeforeOversized = false;
          let openSmall = 0;
          const exactFullBuffers = new Set<ArrayBuffer>();
          for (const [sequence, spec] of specs.entries()) {
            const f =
              spec.kind === "small"
                ? makeFrame(sequence, spec.rows, "i32-text", 200, 0)
                : spec.kind === "nearFull"
                  ? makeFrame(sequence, 60, "i32-text", 1000, 0)
                  : spec.kind === "exactFull"
                    ? makeFrame(sequence, 4, "i32-text", 16_375, 0)
                    : makeFrame(sequence, 1, "i32-text", LIVE_FRAME_BYTES + 4096, 0);
            if (spec.kind === "exactFull") {
              if (openSmall === 0) for (const b of f.transfer) exactFullBuffers.add(b);
              openSmall = 0;
            } else if (spec.kind === "oversized") {
              if (openSmall >= 2) hadSmallBeforeOversized = true;
              openSmall = 0;
            } else {
              openSmall++;
            }
            const counted = size.add({ ...f, unused: 0 });
            taken += counted;
            const ready = kept.add(f, counted);
            if (uncramped.add(f, counted)) while (uncramped.joining > 0) uncramped.join();
            if (ready && spec.cramped) {
              hadCramped = true;
              continue;
            }
            if (ready) while (kept.joining > 0) taken -= kept.join();
          }
          // Memory returns: draining joins every pending group and recovers the uncramped size.
          while (kept.joining > 0) taken -= kept.join();
          while (uncramped.joining > 0) uncramped.join();
          expect(kept.pending).toBe(false);
          const result = kept.result();
          const actual = result.frames.reduce((sum, payload) => sum + valueBytes(payload), 0);
          const ideal = uncramped
            .result()
            .frames.reduce((sum, payload) => sum + valueBytes(payload), 0);
          expect(taken).toBe(actual);
          expect(actual).toBe(ideal);
          expect(size.least).toBeLessThanOrEqual(actual);
          for (const payload of result.frames) {
            const d = dataBytes(frame(payload));
            if (payload.rowCount > 1) expect(d).toBeLessThanOrEqual(LARGEST_FRAME_BYTES);
          }
          if (exactFullBuffers.size > 0) {
            const outBuffers = new Set(result.transfer);
            for (const buf of exactFullBuffers) expect(outBuffers.has(buf)).toBe(true);
            reach.reach("full frames stay apart");
          }
          if (hadCramped) reach.reach("cramped join recovered");
          if (hadSmallBeforeOversized)
            reach.reach("oversized frame keeps prior small frames joined");
        },
      ),
      { seed, numRuns: 100 },
    );

    // Two-cut law: `least` measured on tiny pressure cuts never exceeds what full joined frames take.
    fc.assert(
      fc.property(
        fc.constantFrom("i32-text" as const, "bool-null" as const, "i32-null" as const),
        fc.constantFrom(0, 10, 100),
        fc.constantFrom(1, 3, 8),
        fc.integer({ min: 200, max: 1_200 }),
        (shape, nullRate, smallRows, totalRows) => {
          reach.beginHistory();
          const textBytes = shape === "i32-text" ? 340 : 0;
          const fullRows = shape === "i32-text" ? 60 : 512;
          const fullKept = new KeptFrames();
          for (let at = 0, seq = 0; at < totalRows; at += fullRows, seq++) {
            const f = makeFrame(
              seq,
              Math.min(fullRows, totalRows - at),
              shape,
              textBytes,
              nullRate,
            );
            if (fullKept.add(f, valueBytes(f.payload)))
              while (fullKept.joining > 0) fullKept.join();
          }
          while (fullKept.joining > 0) fullKept.join();
          const fullActual = fullKept
            .result()
            .frames.reduce((sum, payload) => sum + valueBytes(payload), 0);

          const smallSize = new ResultSize();
          for (let at = 0, seq = 0; at < totalRows; at += smallRows, seq++) {
            const f = makeFrame(
              seq,
              Math.min(smallRows, totalRows - at),
              shape,
              textBytes,
              nullRate,
            );
            smallSize.add({ ...f, unused: 0 });
          }
          expect(smallSize.least).toBeLessThanOrEqual(fullActual);
          if (shape !== "i32-text" && nullRate > 0)
            reach.reach("two-cut null bitmap and bool least bound");
        },
      ),
      { seed: seed + 1, numRuns: 60 },
    );
  });

it("wide one-row frames compact in bounded joins rather than re-joining every frame", () => {
  reach.beginHistory();
  const cols = 300;
  const count = 200;
  const kept = new KeptFrames();
  let joins = 0;
  for (let seq = 0; seq < count; seq++) {
    const columns: WireVector[] = Array.from({ length: cols }, () => ({
      form: "flat",
      length: 1,
      validity: new Uint32Array(1),
      data: { layout: "bool", values: new Uint8Array(1) },
    }));
    const f = frame({ sequence: seq, rowCount: 1, columns, dictionaries: [] });
    if (kept.add(f, valueBytes(f.payload))) {
      while (kept.joining > 0) {
        kept.join();
        joins++;
      }
    }
  }
  while (kept.joining > 0) {
    kept.join();
    joins++;
  }
  // At 8 frames per in-place compaction (7 new frames + 1 kept), 200 frames take ~29 joins,
  // not ~198 (one per frame).
  expect(joins).toBeLessThanOrEqual(35);
  reach.reach("wide one-row compaction bounds joins");
});
