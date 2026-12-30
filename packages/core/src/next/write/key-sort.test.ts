/**
 * The prefix sort of key slots (write/key-sort.ts) against a comparator sort. Law: the slots end in
 * the order of their keys' bytes (`compareBytes`), which is what a run's and an index order's
 * readers assume. Generated: keys that share long prefixes, are each other's prefixes, or differ
 * in trailing zero bytes alone, in groups either side of the size a comparator takes over.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, KEY_SORT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { compareBytes } from "../vector/varlen.js";
import { keySortBytes, sortKeySlots } from "./key-sort.js";

const reach = createReach("key sort", KEY_SORT_REACH);
afterAll(() => {
  reach.assertReached();
});

/** Few distinct bytes, so prefixes repeat; zeros, which past a key's end look the same. */
const byte = fc.constantFrom(0, 0, 0, 1, 7, 128, 255);
const key = fc
  .tuple(
    fc.constantFrom("", "\0\0\0\0", "aaaa", "aaaabbbb", "aaaabbb"),
    fc.array(byte, { maxLength: 9 }),
  )
  .map(([prefix, rest]) => [...Array.from(prefix, (c) => c.charCodeAt(0)), ...rest]);
/** One key and what it is with up to 40 zeros after it: no byte tells any two of them apart. */
const zeroTails = fc
  .tuple(key, fc.uniqueArray(fc.nat(40), { maxLength: 40, size: "max" }))
  .map(([bytes, tails]) => tails.map((zeros) => [...bytes, ...new Array<number>(zeros).fill(0)]));
const keys = fc
  .tuple(fc.array(key, { minLength: 1, maxLength: 600, size: "large" }), zeroTails)
  .map(([some, tails]) => [...tails, ...some]);

for (const seed of seedsFor("next-key-sort", [0x5047, 0x5048]))
  it(`sorts key slots by their bytes (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(keys, (list) => {
        reach.beginHistory();
        const distinct = [...new Map(list.map((bytes) => [bytes.join(), bytes])).values()];
        const arena = Uint8Array.from(distinct.flat());
        const starts = new Int32Array(distinct.length);
        const ends = new Int32Array(distinct.length);
        let at = 0;
        distinct.forEach((bytes, slot) => {
          starts[slot] = at;
          ends[slot] = at += bytes.length;
        });
        const compare = (a: number, b: number): number =>
          compareBytes(arena, starts[a] ?? 0, ends[a] ?? 0, arena, starts[b] ?? 0, ends[b] ?? 0);
        const expected = Array.from(distinct, (_, slot) => slot).sort(compare);
        const order = Int32Array.from(distinct, (_, slot) => slot);
        expect(keySortBytes(distinct.length)).toBe(8 * distinct.length);
        sortKeySlots(order, new Float64Array(distinct.length), arena, starts, ends);
        expect([...order]).toEqual(expected);
        // Without the scratch (more slots than a double has room for) a comparator sorts.
        const plain = Int32Array.from(distinct, (_, slot) => slot);
        sortKeySlots(plain, null, arena, starts, ends);
        expect([...plain]).toEqual(expected);
        if (distinct.length <= 16) reach.reach("small run");
        else {
          let zeros = 0;
          for (let k = 1; k < expected.length; k++) {
            const [a, b] = [distinct[expected[k - 1] ?? 0] ?? [], distinct[expected[k] ?? 0] ?? []];
            let same = 0;
            while (same < a.length && a[same] === b[same]) same++;
            if (same >= 4) reach.reach("tie past the first digit");
            if (same === a.length) {
              reach.reach("one key a prefix of another");
              if (b.slice(same).every((value) => value === 0)) {
                reach.reach("trailing zero bytes");
                if (++zeros > 16) reach.reach("many keys apart in trailing zeros alone");
                continue;
              }
            }
            zeros = 0;
          }
        }
      }),
      { seed, numRuns: 150, endOnFailure: true },
    );
  });
