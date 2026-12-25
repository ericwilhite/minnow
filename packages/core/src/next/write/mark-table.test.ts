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
 * range that makes tables resize up and down, with a budget that refuses past a random limit; and
 * a table filled past a growth point, pruned of all but a few marks, then given a quoted batch
 * (#70 round 13 review, P2: tombstones a batch may reuse before its first resize, where the quote
 * had counted an assumed shrink as headroom and quoted −14,592 B for a batch that grew 384 B).
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, MARK_TABLE_COMPACT_REACH, MARK_TABLE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MAX_STATEMENTS, PENDING_BASE } from "../access/snapshot.js";
import { MemtableMemoryError } from "./bytes.js";
import { MarkTable } from "./mark-table.js";
import { MARK_ARRAY_BYTES, MARK_SLOT_BYTES, MARK_TABLE_BYTES } from "./step-charge.js";

const reach = createReach("mark table", MARK_TABLE_REACH);
const compactReach = createReach("mark table compact", MARK_TABLE_COMPACT_REACH);
afterAll(() => {
  reach.assertReached();
  compactReach.assertReached();
});

type Op =
  | { readonly kind: "set"; readonly position: number; readonly seq: number }
  | { readonly kind: "batch"; readonly from: number; readonly count: number; readonly seq: number }
  | { readonly kind: "delete"; readonly position: number }
  | { readonly kind: "prune"; readonly through: number }
  | { readonly kind: "clear" }
  | {
      readonly kind: "refill";
      readonly from: number;
      readonly count: number;
      readonly keep: number;
      readonly batch: number;
    };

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
    {
      weight: 1,
      arbitrary: fc.record({
        kind: fc.constant("refill" as const),
        from: fc.nat(range),
        count: fc.integer({ min: 7, max: 1200 }),
        keep: fc.integer({ min: 0, max: 8 }),
        batch: fc.integer({ min: 1, max: 64 }),
      }),
    },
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
          /** A batch of `count` marks from `from`: the quote covers its peak, every one counted new. */
          const quoted = (from: number, count: number, seq: number): boolean => {
            peak = held;
            const quote = MarkTable.growth(table, count);
            const start = held;
            let all = true;
            for (let k = 0; k < count && all; k++) all = mark(from + k, seq);
            if (all) {
              expect(peak - start, "the quote covers the batch's peak").toBeLessThanOrEqual(quote);
              reach.reach("a quoted batch");
            }
            return all;
          };
          for (const op of ops) {
            switch (op.kind) {
              case "set":
                if (model.has(op.position % (range + 1))) reach.reach("a mark restamped");
                mark(op.position, op.seq);
                break;
              case "batch":
                quoted(op.from, op.count, op.seq);
                break;
              case "refill": {
                // Marks with rising seqs past the others', all but the last `keep` pruned, then a
                // quoted batch of new positions beside the tombstones the prune left.
                const base = 1000;
                let filled = 0;
                for (let k = 0; k < op.count; k++) if (mark(op.from + k, base + k)) filled++;
                const through = base + op.count - 1 - op.keep;
                for (const [position, seq] of model) if (seq <= through) model.delete(position);
                table.prune(through);
                const left = model.size;
                if (quoted(op.from + op.count, op.batch, base + op.count) && filled > 6 && left > 0)
                  reach.reach("a quoted batch after a partial prune");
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

it("countUnder, countBetween, collect*, fillBitsUnder, and prunedBytes match Map across pending and committed marks", () => {
  const charge = { allocate: () => true, free: () => undefined };
  const table = new MarkTable(charge);
  const model = new Map<number, number>();
  const ALL = PENDING_BASE + MAX_STATEMENTS;

  const checkAll = () => {
    const bounds = [0, 5, 10, 50, PENDING_BASE - 1, PENDING_BASE + 1, ALL];
    const rowLimits = [0, 1, 10, 64, 500];
    for (const bound of bounds) {
      for (const rows of rowLimits) {
        const expected = [...model.entries()]
          .filter(([p, s]) => p < rows && s <= bound)
          .map(([p]) => p)
          .sort((a, b) => a - b);
        expect(table.countUnder(bound, rows)).toBe(expected.length);
        expect(table.collectUnder(bound, rows).sort((a, b) => a - b)).toEqual(expected);
        const bits = new Uint32Array(Math.ceil(rows / 32));
        expect(table.fillBitsUnder(bits, rows, bound)).toBe(expected.length);
        const setPositions: number[] = [];
        for (let p = 0; p < rows; p++)
          if (((bits[p >>> 5] ?? 0) & (1 << (p & 31))) !== 0) setPositions.push(p);
        expect(setPositions).toEqual(expected);
      }
      for (const after of [0, 5, 10, 50]) {
        const expected = [...model.entries()]
          .filter(([, s]) => s > after && s <= bound)
          .map(([p]) => p)
          .sort((a, b) => a - b);
        expect(table.countBetween(after, bound)).toBe(expected.length);
        expect(table.collectBetween(after, bound).sort((a, b) => a - b)).toEqual(expected);
      }
      const allLe = [...model.values()].every((s) => s <= bound);
      expect(table.prunedBytes(bound)).toBe(allLe ? table.bytes : 0);
    }
  };

  checkAll();
  // Insert committed marks
  for (let i = 0; i < 40; i++) {
    const seq = 1 + (i % 15);
    table.set(i * 3, seq);
    model.set(i * 3, seq);
  }
  checkAll();

  // Add pending marks
  for (let i = 0; i < 20; i++) {
    const pos = 200 + i;
    const seq = PENDING_BASE + 1 + (i % 3);
    table.set(pos, seq);
    model.set(pos, seq);
  }
  checkAll();

  // Restamp half of pending marks to committed LSN 25; delete the other half (rollback)
  const positions = Uint16Array.from({ length: 400 }, (_, i) => 200 + i);
  expect(table.restampFew(positions, 0, 400, 24)).toBe(false); // Too many: a walk is cheaper.
  checkAll();
  expect(table.restampFew(positions, 0, 10, 25)).toBe(true);
  for (let i = 0; i < 10; i++) model.set(200 + i, 25);
  checkAll();
  for (let i = 10; i < 20; i++) {
    expect(table.delete(200 + i)).toBe(true);
    model.delete(200 + i);
  }
  checkAll();

  // Prune committed marks <= 10
  table.prune(10);
  for (const [p, s] of model) if (s <= 10) model.delete(p);
  checkAll();

  table.clear();
  model.clear();
  checkAll();
});

for (const seed of seedsFor("next-mark-table-compact", [0x70c1, 0x70c2]))
  it(`compact uniform-seq mark table matches Map, respects quotes, and keeps dense batches tiny (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 64, max: 4096 }),
        fc.option(fc.integer({ min: 1024, max: 64 * 1024 }), { nil: null }),
        fc.array(opArb(4096), { minLength: 1, maxLength: 80 }),
        (range, limit, ops) => {
          compactReach.beginHistory();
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
          const table = new MarkTable(charge, true);
          const model = new Map<number, number>();
          const mark = (position: number, seq: number): boolean => {
            const before = held;
            try {
              table.set(position % (range + 1), seq);
              model.set(position % (range + 1), seq);
              return true;
            } catch (error) {
              expect(error).toBeInstanceOf(MemtableMemoryError);
              expect(held, "a refused resize/promotion charges nothing").toBe(before);
              return false;
            }
          };
          const quoted = (from: number, count: number, seq: number): boolean => {
            peak = held;
            let maxPos = -1;
            for (let k = 0; k < count; k++) {
              const p = (from + k) % (range + 1);
              if (p > maxPos) maxPos = p;
            }
            const quote = MarkTable.growth(table, count);
            const tight = MarkTable.quote(table, count, seq, maxPos >= 0 ? maxPos : undefined);
            const start = held;
            let all = true;
            for (let k = 0; k < count && all; k++) all = mark(from + k, seq);
            if (all) {
              expect(peak - start, "the quote covers the batch's peak").toBeLessThanOrEqual(quote);
              expect(
                peak - start,
                "the tight (seq, maxPos) quote covers the batch's peak",
              ).toBeLessThanOrEqual(tight.net + tight.copied);
            }
            return all;
          };
          for (const op of ops) {
            switch (op.kind) {
              case "set":
                mark(op.position, op.seq);
                break;
              case "batch":
                quoted(op.from, op.count, op.seq);
                break;
              case "refill": {
                const base = 1000;
                for (let k = 0; k < op.count; k++) mark(op.from + k, base + k);
                const through = base + op.count - 1 - op.keep;
                for (const [position, seq] of model) if (seq <= through) model.delete(position);
                table.prune(through);
                quoted(op.from + op.count, op.batch, base + op.count);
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
                break;
              case "clear":
                model.clear();
                table.clear();
                break;
            }
            expect(table.size).toBe(model.size);
            expect(table.bytes).toBe(held);
            expect(new Map(table.entries())).toEqual(model);
            expect([...table.keys()].sort((a, b) => a - b)).toEqual(
              [...model.keys()].sort((a, b) => a - b),
            );
            expect([...table.values()].sort((a, b) => a - b)).toEqual(
              [...model.values()].sort((a, b) => a - b),
            );
            for (const [position, seq] of model) expect(table.get(position)).toBe(seq);
            const bound = 32;
            const rows = Math.min(range + 1, 512);
            const expectedUnder = [...model.entries()]
              .filter(([p, s]) => p < rows && s <= bound)
              .map(([p]) => p)
              .sort((a, b) => a - b);
            expect(table.countUnder(bound, rows)).toBe(expectedUnder.length);
            expect(table.collectUnder(bound, rows).sort((a, b) => a - b)).toEqual(expectedUnder);
            const bits = new Uint32Array(Math.ceil(rows / 32));
            expect(table.fillBitsUnder(bits, rows, bound)).toBe(expectedUnder.length);
            const expectedBetween = [...model.entries()]
              .filter(([, s]) => s > 8 && s <= bound)
              .map(([p]) => p)
              .sort((a, b) => a - b);
            expect(table.countBetween(8, bound)).toBe(expectedBetween.length);
            expect(table.collectBetween(8, bound).sort((a, b) => a - b)).toEqual(expectedBetween);
          }
        },
      ),
      { seed, numRuns: 100 },
    );
  });

it("compact uniform-seq bitmap covers growth, O(1) pending restamp, promotion, refusal rollback, and O(1) prune", () => {
  compactReach.beginHistory();
  let held = 0;
  let limit = Infinity;
  const charge = {
    allocate: (bytes: number) => {
      if (held + bytes > limit) return false;
      held += bytes;
      return true;
    },
    free: (bytes: number) => {
      held -= bytes;
    },
  };
  const table = new MarkTable(charge, true);

  // 1. Dense 32,768-row batch at one pending seq stays in bitmap mode (<= 16 KiB vs > 512 KiB hash).
  const pendingSeq = PENDING_BASE + 1;
  for (let p = 0; p < 32_768; p++) table.set(p, pendingSeq);
  expect(table.size).toBe(32_768);
  expect(table.bytes).toBeLessThanOrEqual(16 * 1024);
  expect(table.bytes).toBe(held);
  compactReach.reach("uniform bitmap stored marks");
  compactReach.reach("uniform bitmap grew");

  // 2. O(1) restampAllPending changes every pending mark to committed LSN 42 with zero allocation.
  limit = held;
  // One row's restamp would turn the bitmap into a hash table: left to the restamp of all.
  expect(table.restampFew(Uint16Array.of(5), 0, 1, 42)).toBe(false);
  expect(table.get(5)).toBe(pendingSeq);
  expect(table.restampAllPending(42)).toBe(true);
  expect(table.get(0)).toBe(42);
  expect(table.get(32_767)).toBe(42);
  expect(table.bytes).toBe(held);
  compactReach.reach("uniform bitmap restamped pending in O(1)");

  // 3. Refused promotion on a second seq leaves bitmap and charge untouched.
  expect(() => table.set(0, 43)).toThrow(MemtableMemoryError);
  expect(table.size).toBe(32_768);
  expect(table.get(0)).toBe(42);
  expect(table.bytes).toBe(held);
  compactReach.reach("uniform bitmap promotion refused");

  // 4. Prune <= 42 clears bitmap in O(1) and frees everything.
  expect(table.prunedBytes(42)).toBe(held);
  table.prune(42);
  expect(table.size).toBe(0);
  expect(held).toBe(0);
  compactReach.reach("uniform bitmap pruned in O(1)");

  // 5. Promotion on second seq preserves every mark accurately.
  limit = Infinity;
  for (let p = 0; p < 128; p++) table.set(p, 10);
  table.set(50, 20);
  expect(table.size).toBe(128);
  expect(table.get(50)).toBe(20);
  expect(table.get(51)).toBe(10);
  compactReach.reach("uniform bitmap promoted on second seq");
  table.clear();
  expect(held).toBe(0);

  // 6. Promotion on sparse position far beyond hash equivalent preserves all marks.
  table.set(0, 10);
  table.set(1, 10);
  table.set(200_000, 10);
  expect(table.size).toBe(3);
  expect(table.get(0)).toBe(10);
  expect(table.get(1)).toBe(10);
  expect(table.get(200_000)).toBe(10);
  compactReach.reach("uniform bitmap promoted on sparse position");
  table.clear();
  expect(held).toBe(0);
});

it("MarkTable.quote covers bitmap growth, sparse promotion, and second-seq promotion deterministically", () => {
  let held = 0;
  let peak = 0;
  const charge = {
    allocate: (bytes: number) => {
      held += bytes;
      if (held > peak) peak = held;
      return true;
    },
    free: (bytes: number) => {
      held -= bytes;
    },
  };
  const table = new MarkTable(charge, true);

  // Seed 64 contiguous positions at seq 10 so table compacts into a 16-word uniform bitmap.
  for (let p = 0; p < 64; p++) table.set(p, 10);
  expect(table.bytes).toBeLessThanOrEqual(512);

  // 1. In-place within existing 16-word (512-position) bitmap costs 0.
  peak = held;
  const startInPlace = held;
  const qInPlace = MarkTable.quote(table, 10, 10, 100);
  for (let p = 91; p <= 100; p++) table.set(p, 10);
  expect(peak - startInPlace).toBeLessThanOrEqual(qInPlace.net + qInPlace.copied);

  // 2. Bitmap growth (position 1024 needs 64 words > 16 words, still <= hash size): quote must
  //    cover the transient overlap of old + new Uint32Array (kills too-small / zero bitmap quote).
  peak = held;
  const startGrow = held;
  const qGrow = MarkTable.quote(table, 1, 10, 1024);
  table.set(1024, 10);
  expect(peak - startGrow).toBeGreaterThan(0);
  expect(peak - startGrow).toBeLessThanOrEqual(qGrow.net + qGrow.copied);

  // 3. Promotion on a second seq (must cover full hash table allocation while old bitmap is live).
  peak = held;
  const startPromoteSeq = held;
  const qPromoteSeq = MarkTable.quote(table, 20, 11, 200);
  for (let p = 180; p < 200; p++) table.set(p, 11);
  expect(peak - startPromoteSeq).toBeGreaterThan(0);
  expect(peak - startPromoteSeq).toBeLessThanOrEqual(qPromoteSeq.net + qPromoteSeq.copied);
  table.clear();

  // 4. Promotion on sparse position past hash-equivalent bitmap size.
  for (let p = 0; p < 32; p++) table.set(p, 10);
  peak = held;
  const startSparse = held;
  const qSparse = MarkTable.quote(table, 1, 10, 60_000);
  table.set(60_000, 10);
  expect(peak - startSparse).toBeGreaterThan(0);
  expect(peak - startSparse).toBeLessThanOrEqual(qSparse.net + qSparse.copied);
  table.clear();
  expect(held).toBe(0);
});

it("compact uniform bitmap rejects marks from a second statement's pending seq (kills cross-statement bitmap reuse)", () => {
  let held = 0;
  const charge = {
    allocate: (bytes: number) => {
      held += bytes;
      return true;
    },
    free: (bytes: number) => {
      held -= bytes;
    },
  };
  const table = new MarkTable(charge, true);
  const stmt1 = PENDING_BASE + 1;
  const stmt2 = PENDING_BASE + 2;
  for (let p = 0; p < 64; p++) table.set(p, stmt1);
  // A second statement in the same transaction marks position 64 at PENDING_BASE + 2.
  table.set(64, stmt2);
  expect(table.get(0)).toBe(stmt1);
  expect(table.get(63)).toBe(stmt1);
  expect(table.get(64)).toBe(stmt2);
  expect(table.countUnder(stmt1, 100)).toBe(64);
  expect(table.countUnder(stmt2, 100)).toBe(65);
  table.clear();
  expect(held).toBe(0);
});
