/**
 * KeyDelta.forEachSorted (perf step 1): the stream a run is encoded from yields
 * exactly what `sorted` lists, filtered by the same bound and predicate, in the same order.
 * Generated (fast-check, `seedsFor`): keys of 1-6 bytes from a small alphabet (so keys repeat),
 * puts and tombstones, row ids, seqs on both sides of the bound, pops of the newest entries.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { PENDING_BASE } from "../access/snapshot.js";
import { seedsFor } from "../../testing/seeds.js";
import { KeyDelta } from "./key-hash.js";

describe("KeyDelta.forEachSorted", () => {
  for (const seed of seedsFor("next-write-key-delta-stream", [0x4b44]))
    it(`streams what sorted() lists (seed ${String(seed)})`, async () => {
      await fc.assert(
        fc.asyncProperty(
          fc.array(
            fc.record({
              key: fc.uint8Array({ minLength: 1, maxLength: 6, min: 0, max: 3 }),
              rowId: fc.integer({ min: 1, max: 40 }),
              seq: fc.integer({ min: 1, max: 20 }),
              tombstone: fc.boolean(),
            }),
            { maxLength: 200 },
          ),
          fc.integer({ min: 0, max: 30 }),
          fc.integer({ min: 0, max: 21 }),
          fc.integer({ min: 0, max: 3 }),
          async (entries, pops, bound, filter) => {
            const delta = new KeyDelta();
            for (const entry of entries)
              delta.add(entry.key, 0, entry.key.length, entry.rowId, entry.seq, entry.tombstone);
            for (let k = 0; k < Math.min(pops, delta.entryCount); k++)
              delta.pop(delta.entryCount - 1);
            const keep =
              filter === 0
                ? null
                : (rowId: number, tombstone: boolean) =>
                    filter === 1 ? !tombstone : filter === 2 ? rowId % 2 === 0 : rowId < 20;
            const expected: string[] = [];
            for (const { key, entries: listed } of delta.sorted(bound))
              for (const entry of listed)
                if (keep === null || keep(entry.rowId, entry.tombstone))
                  expected.push(
                    `${key.join(".")}:${String(entry.rowId)}:${String(entry.tombstone)}`,
                  );
            const actual: string[] = [];
            await delta.forEachSorted(
              bound,
              (arena, start, end, rowId, tombstone) => {
                actual.push(
                  `${arena.subarray(start, end).join(".")}:${String(rowId)}:${String(tombstone)}`,
                );
              },
              keep,
            );
            expect(actual).toEqual(expected);
          },
        ),
        { seed, numRuns: 2000 },
      );
    });
});

describe("KeyDelta seq bounds (_committed* / minSeq / maxSeq)", () => {
  const seqArb = fc.oneof(
    fc.integer({ min: 1, max: 50 }),
    fc.integer({ min: 0, max: 10 }).map((n) => PENDING_BASE + n),
  );

  for (const seed of seedsFor("next-write-key-delta-seq-bounds", [0x534551]))
    it(`matches brute-force scan across add/pop/restamp sequences (seed ${String(seed)})`, () => {
      fc.assert(
        fc.property(
          fc.array(
            fc.oneof(
              fc.record({
                op: fc.constant("add" as const),
                key: fc.uint8Array({ minLength: 1, maxLength: 5, min: 0, max: 4 }),
                seq: seqArb,
                tombstone: fc.boolean(),
              }),
              fc.record({
                op: fc.constant("pop" as const),
                count: fc.integer({ min: 1, max: 4 }),
              }),
              fc.record({
                op: fc.constant("restamp" as const),
                fromFrac: fc.integer({ min: 0, max: 100 }),
                len: fc.integer({ min: 1, max: 8 }),
                seq: seqArb,
              }),
              fc.record({
                op: fc.constant("restampTail" as const),
                tailLen: fc.integer({ min: 1, max: 6 }),
                seq: fc.integer({ min: 1, max: 100 }),
              }),
            ),
            { minLength: 1, maxLength: 120 },
          ),
          (ops) => {
            const delta = new KeyDelta();
            const seqs: number[] = [];
            let nextRowId = 1;
            const check = () => {
              let expectedMin = Infinity;
              let expectedMax = 0;
              for (const s of seqs) {
                if (s < expectedMin) expectedMin = s;
                if (s > expectedMax) expectedMax = s;
              }
              expect(delta.entryCount).toBe(seqs.length);
              expect(delta.minSeq()).toBe(expectedMin);
              expect(delta.maxSeq()).toBe(expectedMax);
            };
            for (const step of ops) {
              if (step.op === "add") {
                delta.add(step.key, 0, step.key.length, nextRowId++, step.seq, step.tombstone);
                seqs.push(step.seq);
              } else if (step.op === "pop") {
                const n = Math.min(step.count, delta.entryCount);
                for (let k = 0; k < n; k++) {
                  delta.pop(delta.entryCount - 1);
                  seqs.pop();
                }
              } else if (step.op === "restamp" && delta.entryCount > 0) {
                const from = Math.floor((step.fromFrac * delta.entryCount) / 101);
                const to = Math.min(delta.entryCount, from + step.len);
                delta.restampRange(from, to, step.seq);
                for (let i = from; i < to; i++) seqs[i] = step.seq;
              } else if (step.op === "restampTail" && delta.entryCount > 0) {
                const from = Math.max(0, delta.entryCount - step.tailLen);
                delta.restampRange(from, delta.entryCount, step.seq);
                for (let i = from; i < delta.entryCount; i++) seqs[i] = step.seq;
              }
              check();
            }
          },
        ),
        { seed, numRuns: 500 },
      );
    });
});
