/**
 * Law (result-size.ts, `ResultSize`): a result has about the same size however a run cut it into
 * frames, and never more than what its frames took. The least it can take is never over that size.
 */
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { KeptFrames } from "./join-frames.js";
import { ResultSize, valueBytes } from "./result-size.js";

const reach = createReach("live result size", [
  "small frames count several times as much",
  "a row is larger than a frame",
  "many small varlen frames do not inflate least",
  "one-row nullable frames match KeptFrames",
]);
afterAll(() => reach.assertReached());

/** `rows` rows of `columns` short texts, `each` in a frame. */
function sized(rows: number, columns: number, each: number) {
  const size = new ResultSize();
  let counted = 0;
  for (let at = 0; at < rows; at += each) {
    const count = Math.min(each, rows - at);
    const vectors = Array.from({ length: columns }, () => ({
      form: "flat" as const,
      length: count,
      validity: null,
      data: {
        layout: "varlen" as const,
        offsets: new Int32Array(count + 1),
        bytes: new Uint8Array(12 * count),
      },
    }));
    const taken = size.add({
      payload: { sequence: at / each, rowCount: count, columns: vectors, dictionaries: [] },
      transfer: vectors.flatMap(({ data }) => [data.offsets.buffer, data.bytes.buffer]),
      unused: 0,
    });
    counted += taken;
    expect(taken).toBeGreaterThan(16 * columns * count);
  }
  return { bytes: size.bytes, counted };
}

for (const columns of [3, 40])
  it(`${String(columns)} columns in frames of any size`, () => {
    const full = sized(6_000, columns, Math.floor((64 * 1024) / (16 * columns)));
    for (const each of [1, 3, 20, 90]) {
      const cut = sized(6_000, columns, each);
      const ratio = cut.bytes / full.bytes;
      expect(ratio, `${String(each)} rows in a frame`).toBeGreaterThan(0.8);
      expect(ratio, `${String(each)} rows in a frame`).toBeLessThan(1.3);
      expect(cut.bytes).toBeLessThanOrEqual(cut.counted);
      reach.beginHistory();
      if (cut.counted > 4 * full.counted) reach.reach("small frames count several times as much");
    }
  });

it("wide-column half-full frames match what KeptFrames actually keeps", () => {
  for (const columns of [60, 100, 150, 250]) {
    const each = 2 ** Math.floor(Math.log2((64 * 1024) / (16 * columns)));
    const size = new ResultSize();
    const kept = new KeptFrames();
    const rows = 40 * each;
    for (let at = 0; at < rows; at += each) {
      const count = Math.min(each, rows - at);
      const vectors = Array.from({ length: columns }, () => {
        const offsets = new Int32Array(count + 1);
        for (let r = 1; r <= count; r++) offsets[r] = 12 * r;
        return {
          form: "flat" as const,
          length: count,
          validity: null,
          data: {
            layout: "varlen" as const,
            offsets,
            bytes: new Uint8Array(12 * count),
          },
        };
      });
      const frame = {
        payload: { sequence: at / each, rowCount: count, columns: vectors, dictionaries: [] },
        transfer: vectors.flatMap(({ data }) => [data.offsets.buffer, data.bytes.buffer]),
      };
      const counted = size.add({ ...frame, unused: 0 });
      if (kept.add(frame, counted)) while (kept.joining > 0) kept.join();
    }
    while (kept.joining > 0) kept.join();
    const actual = kept.result().frames.reduce((sum, payload) => sum + valueBytes(payload), 0);
    expect(size.least, `${String(columns)} columns least`).toBeLessThanOrEqual(actual);
    expect(size.bytes, `${String(columns)} columns bytes`).toBeGreaterThanOrEqual(actual * 0.95);
    expect(size.bytes, `${String(columns)} columns bytes`).toBeLessThanOrEqual(actual * 1.15);
  }
});

it("no count of the least is over the size, also of rows larger than a frame", () => {
  for (const wide of [100, 5_000, 40_000, 90_000, 150_000, 2_000_000])
    for (const columns of [1, 6, 40]) {
      const size = new ResultSize();
      for (let sequence = 0; sequence < 50; sequence++) {
        const vectors = Array.from({ length: columns }, (_, at) => ({
          form: "flat" as const,
          length: 1,
          validity: null,
          data: {
            layout: "varlen" as const,
            offsets: new Int32Array(2),
            bytes: new Uint8Array(at === 0 ? wide : 4),
          },
        }));
        size.add({
          payload: { sequence, rowCount: 1, columns: vectors, dictionaries: [] },
          transfer: vectors.flatMap(({ data }) => [data.offsets.buffer, data.bytes.buffer]),
          unused: 0,
        });
        expect(size.least, `${String(wide)} bytes, ${String(columns)} columns`).toBeLessThanOrEqual(
          size.bytes,
        );
        expect(size.least).toBeGreaterThan(wide * (sequence + 1));
      }
      reach.beginHistory();
      if (wide > 100_000) reach.reach("a row is larger than a frame");
    }
});

it("a result without rows has a size, and one frame counts as it came", () => {
  expect(new ResultSize().bytes).toBe(0);
  const one = sized(5, 3, 5);
  expect(one.bytes).toBe(one.counted);
});

it("splitting many varlen columns into 1-row frames does not push least past full frames", () => {
  reach.beginHistory();
  const build = (each: number) => {
    const size = new ResultSize();
    const rows = 4_000,
      columns = 20;
    for (let at = 0; at < rows; at += each) {
      const count = Math.min(each, rows - at);
      const vectors = Array.from({ length: columns }, () => ({
        form: "flat" as const,
        length: count,
        validity: null,
        data: {
          layout: "varlen" as const,
          offsets: new Int32Array(count + 1),
          bytes: new Uint8Array(10 * count),
        },
      }));
      size.add({
        payload: { sequence: at / each, rowCount: count, columns: vectors, dictionaries: [] },
        transfer: vectors.flatMap(({ data }) => [data.offsets.buffer, data.bytes.buffer]),
        unused: 0,
      });
    }
    return size;
  };
  const full = build(200);
  const tiny = build(1);
  expect(tiny.least).toBeLessThanOrEqual(full.bytes);
  expect(tiny.least).toBe(full.least);
  expect(Number.isSafeInteger(tiny.bytes)).toBe(true);
  expect(Number.isSafeInteger(tiny.least)).toBe(true);
  expect(Number.isSafeInteger(tiny.copied)).toBe(true);
  reach.reach("many small varlen frames do not inflate least");
});

it("one-row nullable and wide text frames match what KeptFrames keeps without drift", () => {
  reach.beginHistory();
  for (const spec of [
    { kind: "bool" as const, cols: 40, rows: 1_500 },
    { kind: "bool" as const, cols: 100, rows: 1_200 },
    { kind: "i32" as const, cols: 100, rows: 600 },
    { kind: "varlen" as const, cols: 100, rows: 200 },
  ]) {
    const size = new ResultSize();
    const kept = new KeptFrames();
    for (let seq = 0; seq < spec.rows; seq++) {
      const columns = Array.from({ length: spec.cols }, () => {
        const validity = spec.kind === "varlen" ? null : new Uint32Array(1);
        if (spec.kind === "bool") {
          return {
            form: "flat" as const,
            length: 1,
            validity,
            data: { layout: "bool" as const, values: new Uint8Array(1) },
          };
        }
        if (spec.kind === "i32") {
          return {
            form: "flat" as const,
            length: 1,
            validity,
            data: { layout: "i32" as const, values: new Int32Array(1) },
          };
        }
        const offsets = new Int32Array([0, 12]);
        return {
          form: "flat" as const,
          length: 1,
          validity: null,
          data: { layout: "varlen" as const, offsets, bytes: new Uint8Array(12) },
        };
      });
      const transfer: ArrayBuffer[] = [];
      for (const col of columns) {
        if (col.validity !== null) transfer.push(col.validity.buffer);
        if (col.data.layout === "varlen") {
          transfer.push(col.data.offsets.buffer, col.data.bytes.buffer);
        } else {
          transfer.push(col.data.values.buffer);
        }
      }
      const f = {
        payload: { sequence: seq, rowCount: 1, columns, dictionaries: [] },
        transfer,
      };
      const counted = size.add({ ...f, unused: 0 });
      if (kept.add(f, counted)) while (kept.joining > 0) kept.join();
    }
    while (kept.joining > 0) kept.join();
    const actual = kept.result().frames.reduce((sum, payload) => sum + valueBytes(payload), 0);
    const label = `${spec.kind} ${String(spec.cols)} cols`;
    expect(Number.isSafeInteger(size.bytes), label).toBe(true);
    expect(Number.isSafeInteger(size.least), label).toBe(true);
    expect(Number.isSafeInteger(size.copied), label).toBe(true);
    expect(size.least, label).toBeLessThanOrEqual(actual);
    expect(actual / size.bytes, label).toBeGreaterThanOrEqual(0.85);
    expect(actual / size.bytes, label).toBeLessThanOrEqual(1.15);
  }
  reach.reach("one-row nullable frames match KeptFrames");
});
