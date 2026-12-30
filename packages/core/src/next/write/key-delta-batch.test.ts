/**
 * `KeyDelta.addBatch` against `add`, entry by entry. Law: the contract on `addBatch` (the entries
 * and their order are what one `add` at a time leaves; a refused slice adds nothing) and on
 * `OrderedEntries` (ascending order both ways). Generated: batches that repeat a key inside
 * themselves and against earlier ones, skip entries, follow every key so far or fall between them,
 * are puts or tombstones, meet a refused charge, and are popped back.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, KEY_DELTA_BATCH_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MemtableMemoryError } from "./bytes.js";
import { KeyDelta } from "./key-hash.js";

const reach = createReach("key delta batches", KEY_DELTA_BATCH_REACH);
afterAll(() => {
  reach.assertReached();
});

interface BatchOp {
  readonly keys: readonly number[];
  readonly skip: number;
  readonly tombstone: boolean;
  readonly text: boolean;
  readonly refuseAt: number | null;
  readonly pop: number;
}
const op: fc.Arbitrary<BatchOp> = fc
  .record({
    base: fc.constantFrom(0, 0, 500, 5000),
    keys: fc.array(fc.integer({ min: 0, max: 700 }), {
      minLength: 1,
      maxLength: 400,
      size: "large",
    }),
    sorted: fc.boolean(),
    skip: fc.constantFrom(0, 0, 3),
    tombstone: fc.boolean(),
    text: fc.boolean(),
    refuseAt: fc.option(fc.integer({ min: 0, max: 6 }), { freq: 3 }),
    pop: fc.constantFrom(0, 0, 1, 50),
  })
  .map(({ base, keys, sorted, ...rest }) => ({
    ...rest,
    keys: (sorted ? [...new Set(keys)].sort((a, b) => a - b) : keys).map((key) => base + key),
  }));

/** Every entry in key order, and each key's chain newest first. */
function contents(delta: KeyDelta) {
  const ordered = delta.ordered();
  const entries = Array.from({ length: delta.entryCount }, (_, entry) => ({
    row: delta.rowId(entry),
    seq: delta.seq(entry),
    tombstone: delta.isTombstone(entry),
  }));
  const walk = (direction: 1 | -1): number[] => {
    const seen: number[] = [];
    if (ordered !== null)
      for (
        let p = ordered.first(direction);
        p !== -1 && seen.length <= delta.entryCount;
        p = ordered.step(p, direction)
      )
        seen.push(ordered.at(p));
    return seen;
  };
  const order = walk(1);
  expect(walk(-1), "the same order backwards").toEqual(order.slice().reverse());
  const chains = new Map<string, number[]>();
  for (let slot = 0; slot < delta.keyCount; slot++) {
    const chain: number[] = [];
    for (let entry = delta.head(slot); entry >= 0; entry = delta.nextEntry(entry))
      chain.push(entry);
    if (chain.length > 0) chains.set(delta.keyBytes(slot).join(), chain);
  }
  return {
    entries,
    order,
    chains: [...chains].sort(([a], [b]) => (a < b ? -1 : 1)),
    min: delta.entryCount === 0 ? null : delta.minSeq(),
    max: delta.entryCount === 0 ? null : delta.maxSeq(),
  };
}

for (const seed of seedsFor("next-key-delta-batch", [0xde17, 0xde18]))
  it(`adds a batch as one entry at a time (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(fc.array(op, { minLength: 1, maxLength: 12 }), (ops) => {
        reach.beginHistory();
        let paid = 0;
        /** Charges until one is refused. */
        let left = Infinity;
        const batched = new KeyDelta({
          allocate(bytes) {
            if (left-- <= 0) return false;
            paid += bytes;
            return true;
          },
          free(bytes) {
            paid -= bytes;
          },
        });
        const single = new KeyDelta();
        let highest = -1;
        ops.forEach(({ keys, skip, tombstone, text, refuseAt, pop }, at) => {
          const encoded = keys.map((key) => {
            const digits = String(key).padStart(5, "0");
            return Array.from(text ? `shared prefix ${digits}` : digits, (c) => c.charCodeAt(0));
          });
          const bytes = Uint8Array.from(encoded.flat());
          const offsets = new Int32Array(keys.length + 1);
          encoded.forEach((key, k) => (offsets[k + 1] = (offsets[k] ?? 0) + key.length));
          const rows = keys.map((_, k) => at * 1000 + ((k * 7) % 1000));
          const skipped = (k: number): boolean => skip > 0 && k % skip === 0;
          const wanted = keys.flatMap((_, k) => (skipped(k) ? [] : [k]));
          const add = (k: number): number =>
            single.add(
              bytes,
              offsets[k] ?? 0,
              offsets[k + 1] ?? 0,
              rows[k] ?? 0,
              at + 1,
              tombstone,
            );
          const batch = (): void => {
            batched.addBatch(bytes, offsets, keys.length, rows, 0, at + 1, tombstone, skipped);
          };
          const names = wanted.map((k) => (encoded[k] ?? []).join());
          if (new Set(names).size < names.length) reach.reach("key twice in a batch");
          if (
            names.some((_, i) => {
              const k = wanted[i] ?? 0;
              return batched.find(bytes, offsets[k] ?? 0, offsets[k + 1] ?? 0) >= 0;
            })
          )
            reach.reach("key already there");
          if (wanted.length < keys.length) reach.reach("skipped entry");
          if (!text && Math.min(...keys) > highest && highest >= 0)
            reach.reach("keys after all others");
          if (!text) highest = Math.max(highest, ...keys);
          if (refuseAt !== null) {
            const before = contents(batched);
            left = refuseAt;
            let refused = false;
            try {
              batch();
            } catch (error) {
              expect(error).toBeInstanceOf(MemtableMemoryError);
              refused = true;
            }
            left = Infinity;
            if (refused) {
              reach.reach("refused partway");
              // (One slice: fewer keys than `BATCH_ENTRIES`.)
              expect(contents(batched), "a refused slice adds nothing").toEqual(before);
              batch();
            }
          } else batch();
          for (const k of wanted) add(k);
          for (let k = 0; k < Math.min(pop, wanted.length); k++) {
            batched.pop(batched.entryCount - 1);
            single.pop(single.entryCount - 1);
            reach.reach("popped after a batch");
          }
          expect(contents(batched)).toEqual(contents(single));
          expect(paid, "charged what it holds").toBe(batched.bytes);
        });
        batched.releaseCharge();
        expect(paid).toBe(0);
      }),
      { seed, numRuns: 120, endOnFailure: true },
    );
  });
