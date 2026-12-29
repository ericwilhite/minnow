/**
 * Law (result-size.ts, `ResultSize`): a result has about the same size however a run cut it into
 * frames, and never more than what its frames took. The least it can take is never over that size.
 */
import { afterAll, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { ResultSize } from "./result-size.js";

const reach = createReach("live result size", [
  "small frames count several times as much",
  "a row is larger than a frame",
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

it("rows so wide that a full frame is little more than half full count as they came", () => {
  for (const columns of [60, 100, 150, 250]) {
    const each = 2 ** Math.floor(Math.log2((64 * 1024) / (16 * columns)));
    const came = sized(100 * each, columns, each);
    expect(came.bytes, `${String(columns)} columns`).toBe(came.counted);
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
