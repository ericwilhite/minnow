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
import {
  KEY_DELTA_OBJECT_BYTES,
  KeyDelta,
  keyDeltaInitialBytes,
  residualOrderBytes,
} from "./key-hash.js";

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

describe("KeyDelta short-key collisions and residual delta order", () => {
  it("distinguishes short keys with identical zero-padded 6-byte orderPrefix across add, find, and buildBulkOrder", async () => {
    const keys = [
      new Uint8Array([1]),
      new Uint8Array([1, 0]),
      new Uint8Array([1, 0, 0]),
      new Uint8Array([1, 0, 0, 0]),
      new Uint8Array([1, 0, 0, 0, 0]),
      new Uint8Array([1, 0, 0, 0, 0, 0]),
      new Uint8Array([1, 0, 0, 0, 0, 0, 0]),
      new Uint8Array([1, 0, 0, 0, 0, 0, 0, 0, 0]), // 9-byte fast path
      new Uint8Array([1, 0, 0, 0, 0, 0, 0, 0, 1]), // 9-byte fast path differing in last byte
    ];
    const delta = new KeyDelta();
    // Insert in reverse order to force out-of-order comparison on equal prefixes.
    for (let i = keys.length - 1; i >= 0; i--) {
      const k = keys[i] ?? new Uint8Array(0);
      delta.addUnorderedExact(k, 0, k.length, i + 1, 1, false);
    }
    await delta.buildBulkOrderInSlices(() => undefined);
    expect(delta.keyCount).toBe(keys.length);
    for (let i = 0; i < keys.length; i++) {
      const k = keys[i] ?? new Uint8Array(0);
      const slot = delta.find(k);
      expect(slot).toBeGreaterThanOrEqual(0);
      expect(delta.keyBytes(slot)).toEqual(k);
    }
    const ordered: number[] = [];
    await delta.forEachSorted(10, (_a, _s, _e, rowId) => {
      ordered.push(rowId);
    });
    expect(ordered).toEqual(keys.map((_, i) => i + 1));
  });

  it("copyResidualInto preserves newest-first chains and exact sorted order for multi-entry keys", async () => {
    const old = new KeyDelta();
    const kA = new Uint8Array([1, 0, 0, 0, 1]);
    const kB = new Uint8Array([1, 0, 0, 0, 2]);
    // Own range [100, 200): own puts are dropped, tombstones and foreign-rowId entries stay.
    old.add(kB, 0, kB.length, 10, 1, false); // kept (foreign put)
    old.add(kB, 0, kB.length, 10, PENDING_BASE + 1, true); // kept (tombstone)
    old.add(kB, 0, kB.length, 105, PENDING_BASE + 1, false); // dropped (own put)
    old.add(kA, 0, kA.length, 101, PENDING_BASE + 1, false); // dropped (own put)
    old.add(kA, 0, kA.length, 5, PENDING_BASE + 1, true); // kept (tombstone)
    old.add(kA, 0, kA.length, 5, PENDING_BASE + 2, true); // kept (newer tombstone on same key)

    const stats = await old.residualStats(100, 200);
    expect(stats).toEqual({ keys: 2, entries: 4, arena: 10, ascendingLinear: false });
    const next = new KeyDelta(undefined, 0, stats);
    const remap = new Int32Array(old.entryCount).fill(-1);
    await old.copyResidualInto(next, 100, 200, remap);
    const beforeOrder = next.chargedBytes;
    await next.buildBulkOrderInSlices(() => undefined);
    const orderPlan = residualOrderBytes(stats);
    expect(next.chargedBytes - beforeOrder).toBeLessThanOrEqual(orderPlan.retained);
    expect(orderPlan.peak).toBeGreaterThanOrEqual(orderPlan.retained);

    expect(Array.from(remap)).toEqual([0, 1, -1, -1, 2, 3]);
    // Chain for kB must remain newest-first: tombstone (entry 1) -> foreign put (entry 0).
    const slotB = next.find(kB);
    expect(next.head(slotB)).toBe(1);
    expect(next.nextEntry(1)).toBe(0);
    expect(next.nextEntry(0)).toBe(-1);

    // Sorted stream must match old filtered to residual entries.
    const streamed: string[] = [];
    await next.forEachSorted(PENDING_BASE + 10, (arena, start, end, rowId, tomb) => {
      streamed.push(`${arena.subarray(start, end).join(".")}:${String(rowId)}:${String(tomb)}`);
    });
    expect(streamed).toEqual([
      "1.0.0.0.1:5:true",
      "1.0.0.0.1:5:true",
      "1.0.0.0.2:10:false",
      "1.0.0.0.2:10:true",
    ]);
  });

  it("residualStats detects ascendingLinear residuals and residualOrderBytes bounds buildBulkOrderInSlices", async () => {
    const old = new KeyDelta();
    const count = 256;
    for (let i = 0; i < count; i++) {
      const k = new Uint8Array([1, 0, 0, (i >> 8) & 0xff, i & 0xff]);
      old.add(k, 0, k.length, i, PENDING_BASE + 1, true); // kept tombstone
      old.add(k, 0, k.length, 1000 + i, PENDING_BASE + 1, false); // dropped own put
    }
    const plan = await old.residualStats(1000, 1000 + count);
    expect(plan).toEqual({ keys: count, entries: count, arena: count * 5, ascendingLinear: true });
    let peak = 0;
    let live = 0;
    const charge = {
      allocate(bytes: number) {
        live += bytes;
        if (live > peak) peak = live;
        return true;
      },
      free(bytes: number) {
        live -= bytes;
      },
    };
    const baseBytes = keyDeltaInitialBytes(plan, KEY_DELTA_OBJECT_BYTES);
    const order = residualOrderBytes(plan);
    const next = new KeyDelta(charge, KEY_DELTA_OBJECT_BYTES, plan);
    expect(live).toBe(baseBytes);
    const remap = new Int32Array(old.entryCount).fill(-1);
    await old.copyResidualInto(next, 1000, 1000 + count, remap);
    await next.buildBulkOrderInSlices(() => undefined);
    expect(peak).toBe(baseBytes + order.peak);
    expect(live).toBe(baseBytes + order.retained);
    expect(order.peak).toBeLessThan(1024);
  });
});
