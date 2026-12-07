/**
 * `ColumnChunk.append`'s dense byte path (one copy for contiguous non-null text) stores exactly
 * what the value-by-value path stores, and a refused arena growth appends nothing.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import type { FlatVector } from "../vector/vector.js";
import type { Charge } from "./bytes.js";
import { ColumnChunk, MEMORY_CHUNK_ROWS } from "./columns.js";
import { TEXT, texts } from "./test-support.js";

const value = fc.oneof(
  fc.constant(""),
  fc.string({ maxLength: 8 }),
  fc.string({ unit: "grapheme", maxLength: 6 }),
  fc.string({ minLength: 33, maxLength: 300 }),
);

function stored(chunk: ColumnChunk): { length: number; nulls: number[]; values: string[] } {
  const view = chunk.view();
  if (view.data.layout !== "varlen") throw new Error("not a byte column");
  const { bytes, offsets } = view.data;
  const decoder = new TextDecoder();
  const values: string[] = [];
  const nulls: number[] = [];
  for (let row = 0; row < view.length; row++) {
    if (view.validity !== null && ((view.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
      nulls.push(row);
    values.push(decoder.decode(bytes.subarray(offsets[row] ?? 0, offsets[row + 1] ?? 0)));
  }
  return { length: view.length, nulls, values };
}

function identity(length: number): Uint16Array {
  return Uint16Array.from({ length }, (_, k) => k);
}

function budget(limit: number): Charge & { used: number } {
  const charge = {
    used: 0,
    allocate(bytes: number): boolean {
      if (charge.used + bytes > limit) return false;
      charge.used += bytes;
      return true;
    },
    free(bytes: number): void {
      charge.used -= bytes;
    },
  };
  return charge;
}

for (const seed of seedsFor("next-write-dense-append", [0xde45e]))
  it(`stores the same values as the value-by-value path (${String(seed)})`, () => {
    let dense = 0;
    fc.assert(
      fc.property(
        fc.array(
          fc.record({
            values: fc.array(value, { minLength: 1, maxLength: 40 }),
            from: fc.nat(),
            to: fc.nat(),
            // A NULL first gives the chunk a validity bitmap: the dense path must step aside.
            nullFirst: fc.boolean(),
            // Then truncating it re-opens a NULL slot: the next value must be valid again.
            truncate: fc.boolean(),
          }),
          { minLength: 1, maxLength: 12 },
        ),
        (batches) => {
          const fast = new ColumnChunk(TEXT);
          const slow = new ColumnChunk(TEXT);
          for (const batch of batches) {
            const vector: FlatVector = texts(batch.values);
            const from = batch.from % vector.length;
            const to = from + (batch.to % (vector.length - from + 1));
            if (batch.nullFirst) {
              const nulls = texts([null, "x"]);
              fast.append(nulls, null, 0, 1);
              slow.append(nulls, identity(1), 0, 1);
              if (batch.truncate) {
                fast.truncate(fast.length - 1);
                slow.truncate(slow.length - 1);
              }
            }
            if (fast.length + (to - from) > MEMORY_CHUNK_ROWS) break;
            if (fast.validity === null && to > from) dense += 1;
            fast.append(vector, null, from, to);
            slow.append(vector, identity(vector.length), from, to);
            expect(stored(fast)).toEqual(stored(slow));
          }
        },
      ),
      { seed, numRuns: 200 },
    );
    expect(dense, "appends that took the dense path").toBeGreaterThan(50);
  });

it("appends nothing when the arena's growth is refused, then appends on retry", () => {
  const values = Array.from({ length: 64 }, (_, k) => "v".repeat(k * 7));
  const vector = texts(values);
  const charge = budget(Number.POSITIVE_INFINITY);
  const chunk = new ColumnChunk(TEXT, charge);
  chunk.append(vector, null, 0, 4);
  const before = stored(chunk);
  const limit = budget(charge.used);
  const refused = new ColumnChunk(TEXT, limit);
  refused.append(vector, null, 0, 4);
  expect(() => {
    refused.append(vector, null, 4, 64);
  }).toThrow();
  expect(stored(refused), "a refused dense append leaves the chunk as it was").toEqual(before);
  expect(limit.used).toBe(refused.chargedBytes);
  const retry = new ColumnChunk(TEXT, budget(Number.POSITIVE_INFINITY));
  retry.append(vector, null, 0, 4);
  retry.append(vector, null, 4, 64);
  expect(stored(retry).values).toEqual(values);
});
