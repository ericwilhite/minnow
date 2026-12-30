/**
 * Law (contract of `tightFrame`): the same rows, every view over the whole of its buffer, exactly
 * those buffers in the transfer list, and at least three quarters of each buffer in use.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { frameTransferList } from "../exec/frame-buffers.js";
import type { FramePayload, WireVector } from "../owner/frame.js";
import { tightFrame } from "../live/tight-frame.js";

const VIEWS = { bool: Uint8Array, i32: Int32Array, f32: Float32Array, f64: Float64Array };

/** A column of `rows` values with room for `room` of them, and for `more` bytes of text. */
const column = (rows: number) =>
  fc
    .record({
      kind: fc.constantFrom("bool", "i32", "f32", "f64", "text", "codes", "constant"),
      room: fc.integer({ min: rows, max: 8 * rows + 1 }),
      more: fc.integer({ min: 0, max: 4_000 }),
      values: fc.array(fc.integer({ min: 0, max: 100 }), { minLength: rows, maxLength: rows }),
    })
    .map(({ kind, room, more, values }): WireVector => {
      const flat = { form: "flat", length: rows, validity: null } as const;
      if (kind === "codes") {
        const codes = new Int32Array(room);
        codes.set(values);
        return { form: "dictionary", length: rows, codes, validity: null, dictionary: 0 };
      }
      if (kind === "constant") {
        const one = new Int32Array(1).fill(values[0] ?? 0);
        const value = { ...flat, length: 1, data: { layout: "i32", values: one } } as const;
        return { form: "constant", length: rows, value };
      }
      if (kind === "text") {
        const offsets = new Int32Array(room + 1);
        for (const [at, length] of values.entries()) offsets[at + 1] = (offsets[at] ?? 0) + length;
        const bytes = new Uint8Array((offsets[rows] ?? 0) + more).map((_, at) => at % 251);
        return { ...flat, data: { layout: "varlen", bytes, offsets } };
      }
      const layout = kind as "i32";
      const all = new VIEWS[layout](room);
      all.set(values.map((value) => value % 2));
      return { ...flat, data: { layout, values: all } };
    });
const payloads = fc
  .integer({ min: 0, max: 40 })
  .chain((rows) =>
    fc.record({
      sequence: fc.constant(0),
      rowCount: fc.constant(rows),
      columns: fc.array(column(rows), { minLength: 1, maxLength: 6 }),
      dictionaries: fc.constant([]),
    }),
  )
  // Some columns are there twice, with the same buffers.
  .chain((payload) =>
    fc
      .boolean()
      .map((twice) =>
        twice ? { ...payload, columns: payload.columns.flatMap((one) => [one, one]) } : payload,
      ),
  );

/** The used part of every column. */
const values = (payload: FramePayload) =>
  payload.columns.map((one) => {
    if (one.form === "constant") return one;
    if (one.form === "dictionary") return [...one.codes.slice(0, one.length)];
    if (one.data.layout !== "varlen") {
      if (!("values" in one.data) || !ArrayBuffer.isView(one.data.values)) return one;
      return [...one.data.values.slice(0, one.length)];
    }
    const offsets = [...one.data.offsets.slice(0, one.length + 1)];
    return [offsets, [...one.data.bytes.slice(0, offsets.at(-1))]];
  });
const used = (payload: FramePayload) =>
  payload.columns.flatMap((one) => {
    if (one.form === "constant") return [];
    if (one.form === "dictionary") return [[4 * one.length, one.codes.byteLength]];
    const { data } = one;
    if (data.layout === "varlen")
      return [
        [data.offsets[one.length] ?? 0, data.bytes.byteLength],
        [4 * (one.length + 1), data.offsets.byteLength],
      ];
    if (!("values" in data) || !("BYTES_PER_ELEMENT" in data.values)) return [];
    return [[one.length * data.values.BYTES_PER_ELEMENT, data.values.byteLength]];
  });

for (const seed of seedsFor("next-live-tight-frame", [0x2c001]))
  it(`a tight frame has the same rows in less (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(payloads, (payload) => {
        const transfer = frameTransferList(payload);
        const before = values(payload);
        const tight = tightFrame({ payload, transfer });
        expect(values(tight.payload)).toEqual(before);
        expect(new Set(tight.transfer)).toEqual(new Set(frameTransferList(tight.payload)));
        expect(tight.transfer).toHaveLength(new Set(tight.transfer).size);
        for (const [bytes = 0, of = 0] of used(tight.payload))
          expect(bytes).toBeGreaterThanOrEqual(0.75 * of);
        if (used(payload).every(([bytes = 0, of = 0]) => bytes > 0.75 * of))
          expect(tight.payload).toBe(payload);
        // The execution still owns what the run made.
        expect(values(payload)).toEqual(before);
      }),
      { seed, numRuns: 300 },
    );
  });
