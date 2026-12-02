/**
 * `MarkTable` against a `Map` model, with its charge observed through a counting budget.
 *
 * Law (memtable rule 2, write/memtable.ts): every buffer is charged before it exists and given
 * back with it; a deletion mark's table is explicitly sized, so what it holds is what it charged
 * (#70 round 12 review, P1: `Map`s of marks held up to 25 MB more than 32 B a mark paid for, and a
 * memtable's were not charged at all). A quote (`MarkTable.growth`) is never below the peak a
 * batch of new marks charges, and a refused resize changes nothing.
 *
 * Generated: sequences of marks (new and restamped), unmarks, prunes and clears over a position
 * range that makes tables resize up and down, with a budget that refuses past a random limit.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, MARK_TABLE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MemtableMemoryError } from "./bytes.js";
import { MARK_ARRAY_BYTES, MARK_SLOT_BYTES, MARK_TABLE_BYTES, MarkTable } from "./mark-table.js";

const reach = createReach("mark table", MARK_TABLE_REACH);
afterAll(() => {
  reach.assertReached();
});

type Op =
  | { readonly kind: "set"; readonly position: number; readonly seq: number }
  | { readonly kind: "batch"; readonly from: number; readonly count: number; readonly seq: number }
  | { readonly kind: "delete"; readonly position: number }
  | { readonly kind: "prune"; readonly through: number }
  | { readonly kind: "clear" };

const opArb = (range: number): fc.Arbitrary<Op> =>
  fc.oneof(
    {
      weight: 6,
      arbitrary: fc.record({
        kind: fc.constant("set" as const),
        position: fc.nat(range),
        seq: fc.integer({ min: 1, max: 64 }),
      }),
    },
    {
      weight: 2,
      arbitrary: fc.record({
        kind: fc.constant("batch" as const),
        from: fc.nat(range),
        count: fc.integer({ min: 1, max: 600 }),
        seq: fc.integer({ min: 1, max: 64 }),
      }),
    },
    {
      weight: 3,
      arbitrary: fc.record({ kind: fc.constant("delete" as const), position: fc.nat(range) }),
    },
    {
      weight: 1,
      arbitrary: fc.record({
        kind: fc.constant("prune" as const),
        through: fc.integer({ min: 0, max: 64 }),
      }),
    },
    { weight: 1, arbitrary: fc.constant({ kind: "clear" as const }) },
  );

for (const seed of seedsFor("next-mark-table", [0x70d1, 0x70d2]))
  it(`a mark table matches a map and charges exactly what it holds (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 16, max: 4096 }),
        fc.option(fc.integer({ min: 512, max: 64 * 1024 }), { nil: null }),
        fc.array(opArb(4096), { minLength: 1, maxLength: 80 }),
        (range, limit, ops) => {
          reach.beginHistory();
          let held = 0,
            peak = 0;
          const charge = {
            allocate: (bytes: number) => {
              if (limit !== null && held + bytes > limit) return false;
              held += bytes;
              peak = Math.max(peak, held);
              return true;
            },
            free: (bytes: number) => {
              held -= bytes;
            },
          };
          const table = new MarkTable(charge);
          const model = new Map<number, number>();
          const mark = (position: number, seq: number): boolean => {
            const before = held;
            try {
              table.set(position % (range + 1), seq);
              model.set(position % (range + 1), seq);
              return true;
            } catch (error) {
              expect(error).toBeInstanceOf(MemtableMemoryError);
              // Refused: nothing changed, nothing charged.
              expect(held, "a refused resize charges nothing").toBe(before);
              reach.reach("a resize refused");
              return false;
            }
          };
          for (const op of ops) {
            switch (op.kind) {
              case "set":
                if (model.has(op.position % (range + 1))) reach.reach("a mark restamped");
                mark(op.position, op.seq);
                break;
              case "batch": {
                // The quote covers the batch's peak: every position counted new.
                peak = held;
                const quote = MarkTable.growth(table, op.count);
                const start = held;
                let all = true;
                for (let k = 0; k < op.count && all; k++) all = mark(op.from + k, op.seq);
                if (all) {
                  expect(peak - start, "the quote covers the batch's peak").toBeLessThanOrEqual(
                    quote,
                  );
                  reach.reach("a quoted batch");
                }
                break;
              }
              case "delete":
                expect(table.delete(op.position % (range + 1))).toBe(
                  model.delete(op.position % (range + 1)),
                );
                break;
              case "prune":
                for (const [position, seq] of model) if (seq <= op.through) model.delete(position);
                table.prune(op.through);
                reach.reach("a prune");
                break;
              case "clear":
                model.clear();
                table.clear();
                break;
            }
            expect(table.size).toBe(model.size);
            expect(new Map(table.entries())).toEqual(model);
            for (const [position, seq] of model) expect(table.get(position)).toBe(seq);
            // What it charges is its one array and the table object, or nothing when empty.
            expect(table.bytes, "charged as counted").toBe(held);
            if (model.size === 0) {
              expect(held, "an empty table holds no charge").toBe(0);
              reach.reach("emptied");
            } else {
              const slots = (held - MARK_TABLE_BYTES - MARK_ARRAY_BYTES) / MARK_SLOT_BYTES;
              expect(Number.isInteger(Math.log2(slots)), `slots ${String(slots)}`).toBe(true);
              expect(model.size * 4, "at most three quarters full").toBeLessThanOrEqual(slots * 3);
              if (slots >= 1024) reach.reach("a table of 1,024 slots or more");
            }
          }
        },
      ),
      { seed, numRuns: 200 },
    );
  });
