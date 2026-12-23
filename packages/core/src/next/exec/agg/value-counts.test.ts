/**
 * MODE's table of values, against a plain count: over random batches, with memory refused at any
 * allocation. What it holds then goes on as rows, each value as often as it was counted.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, VALUE_COUNTS_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import { BATCH_ROWS, type FlatVector, type Vector } from "../../vector/vector.js";
import type { SortColumn } from "../sort-keys.js";
import { ValueCounts } from "./value-counts.js";

const LONG = "x".repeat(50);
const KEY: SortColumn = { column: 0, direction: "asc", nulls: "last", collation: null };
function texts(values: readonly string[]): FlatVector {
  const encoded = values.map((value) => new TextEncoder().encode(value));
  const offsets = new Int32Array(values.length + 1);
  encoded.forEach((bytes, k) => {
    offsets[k + 1] = (offsets[k] ?? 0) + bytes.length;
  });
  const bytes = new Uint8Array(offsets[values.length] ?? 0);
  encoded.forEach((value, k) => {
    bytes.set(value, offsets[k]);
  });
  return {
    form: "flat",
    type: { kind: "text" },
    length: values.length,
    validity: null,
    data: { layout: "varlen", bytes, offsets },
  };
}
function textAt(vector: Vector, row: number): string {
  if (vector.form !== "flat" || vector.data.layout !== "varlen") throw new Error("Expected text");
  const { bytes, offsets } = vector.data;
  return new TextDecoder().decode(bytes.subarray(offsets[row], offsets[row + 1]));
}

it.each(seedsFor("next-value-counts", [0xc0a1, 0xc0a2, 0xc0a3]))(
  "counts, and gives up nothing it counted (seed %i)",
  async (seed) => {
    const reach = createReach<string>("counted values", VALUE_COUNTS_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            /** The batches of one group: how many rows, and out of how many values. */
            batches: fc.array(
              fc.tuple(fc.integer({ min: 1, max: 700 }), fc.constantFrom(1, 3, 40, 900, 5000)),
              { minLength: 1, maxLength: 6 },
            ),
            salt: fc.nat(1000),
          }),
          { minLength: 1, maxLength: 4 },
        ),
        fc.option(fc.nat(30), { nil: null }),
        async (groups, refusedAt) => {
          reach.beginHistory();
          let held = 0,
            allocations = 0;
          const table = new ValueCounts(
            { kind: "text" },
            KEY,
            {
              allocate: (bytes) => {
                if (refusedAt !== null && allocations++ >= refusedAt) return false;
                held += bytes;
                return true;
              },
              free: (bytes) => {
                held -= bytes;
              },
            },
            new Uint16Array(BATCH_ROWS),
          );
          for (const [g, { batches, salt }] of groups.entries()) {
            const expected = new Map<string, number>(),
              drained = new Map<string, number>();
            let counting = true;
            const note = (into: Map<string, number>, x: string): void => {
              into.set(x, (into.get(x) ?? 0) + 1);
            };
            for (const [b, [rows, spread]] of batches.entries()) {
              const values = Array.from({ length: rows }, (_, k) => {
                const x = String((k * 7919 + salt + b) % spread);
                // The middle of a long text is not in its hash: many of these agree.
                return k % 5 === 0 ? `${LONG}${x.padStart(4, "0")}${LONG}` : "é".repeat(k % 3) + x;
              });
              const vector = texts(values),
                ids = Uint16Array.from(values, (_, k) => k);
              if (!table.add(vector, ids, rows)) {
                for (const x of values.slice(0, table.taken)) note(expected, x);
                await table.drain(vector, (from, chosen, count) => {
                  for (const row of chosen.subarray(0, count)) note(drained, textAt(from, row));
                  return Promise.resolve();
                });
                counting = false;
                reach.reach(table.taken === rows ? "values left in the batch" : "ended in a batch");
                break;
              }
              for (const x of values) note(expected, x);
            }
            if (counting) {
              const most = await table.most(() => Promise.resolve());
              const wanted = [...expected].reduce((best, next) =>
                next[1] > best[1] ||
                (next[1] === best[1] &&
                  Buffer.compare(Buffer.from(next[0]), Buffer.from(best[0])) < 0)
                  ? next
                  : best,
              );
              expect(most && textAt(most.vector, most.row)).toBe(wanted[0]);
              reach.reach(expected.size > 1024 ? "table freed after a long group" : "small group");
              if (g > 0) reach.reach("used again");
            } else
              expect([...drained].sort(), "every counted row goes on").toEqual(
                [...expected].sort(),
              );
            table.reset();
          }
          table.close();
          expect(held).toBe(0);
        },
      ),
      { seed, numRuns: 150 },
    );
    reach.assertReached();
  },
);
