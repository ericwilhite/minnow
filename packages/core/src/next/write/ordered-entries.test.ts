/**
 * Ordered entries in shared slabs (#70 round 9 review: a leaf of its own, its array, headers and
 * object, held 606 bytes, so an UPDATE of 8,192 indexed rows held 2,360 leaves, 1.36 MB at 576
 * bytes each, and was refused at 32 MiB where main committed). Round 10 review: slabs grow from
 * one leaf (a full slab for an index's first leaf cost a sparse index 4,436 B); a refused slab
 * leaves the order as it was (the count rose first, and the next insert found a leaf that was
 * never made); a freed slab's place is reused (a mutant that never reused one passed); and the
 * directory goes with the last slab. Law: the contract on `OrderedEntries` (ascending `compare`
 * order through `first`/`step`/`at`, newest-first removal) and memtable rule 2 (every buffer is
 * charged before it exists, and given back with it). Generated: entries added in random key
 * order (ties included), some after the last, popped newest first one at a time or several at
 * once (`removeFrom`, a rollback's: #173 review), and slab charges refused at random, each
 * refused add retried once the charge is allowed.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { createReach, ORDERED_SLABS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MemtableMemoryError } from "./bytes.js";
import { OrderedEntries, type OrderSite } from "./ordered-entries.js";

const reach = createReach("ordered slabs", ORDERED_SLABS_REACH);
afterAll(() => {
  reach.assertReached();
});

type Op =
  | { readonly kind: "add"; readonly key: number; readonly refuse: boolean }
  | { readonly kind: "pop" }
  | { readonly kind: "cut"; readonly count: number }
  | { readonly kind: "burst"; readonly key: number; readonly count: number };

const opArb: fc.Arbitrary<Op> = fc.oneof(
  {
    weight: 12,
    arbitrary: fc
      .record({ key: fc.integer({ min: 0, max: 400 }), refuse: fc.boolean() })
      .map(({ key, refuse }) => ({ kind: "add", key, refuse }) as const),
  },
  { weight: 4, arbitrary: fc.constant({ kind: "pop" } as const) },
  // Many entries of one key: a run in the middle of the order, whole leaves a cut empties there.
  {
    weight: 1,
    arbitrary: fc
      .record({ key: fc.integer({ min: 0, max: 400 }), count: fc.integer({ min: 1, max: 300 }) })
      .map(({ key, count }) => ({ kind: "burst", key, count }) as const),
  },
  // The newest `count` at once (a rollback's, `removeFrom`): a few, or most of the order.
  {
    weight: 1,
    arbitrary: fc
      .oneof(fc.integer({ min: 1, max: 8 }), fc.integer({ min: 1, max: 3000 }))
      .map((count) => ({ kind: "cut", count }) as const),
  },
);

function walk(entries: OrderedEntries, direction: number, limit: number): number[] {
  const seen: number[] = [];
  // (Bounded: a corrupt order may cycle.)
  for (
    let p = entries.first(direction);
    p !== -1 && seen.length <= limit;
    p = entries.step(p, direction)
  )
    seen.push(entries.at(p));
  return seen;
}

/** Churn with slabs left live (the review's reuse mutant): 400 descending entries over four
 * slabs, popped back to 80 (later slabs freed, the first kept), then 320 more, descending. */
const CHURN: Array<[Op[], boolean]> = [
  [
    [
      ...Array.from({ length: 400 }, (_, k): Op => ({
        kind: "add",
        key: 10_000 - k,
        refuse: false,
      })),
      ...Array.from({ length: 320 }, (): Op => ({ kind: "pop" })),
      ...Array.from({ length: 320 }, (_, k): Op => ({
        kind: "add",
        key: 9_600 - k,
        refuse: false,
      })),
    ],
    false,
  ],
];

for (const seed of seedsFor("next-ordered-slabs", [0x51ab, 0x51ac]))
  it(`keeps entries ordered and charged in shared slabs (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.array(opArb, { minLength: 1, maxLength: 3000, size: "large" }),
        fc.boolean(),
        (ops, ascendingRun) => {
          reach.beginHistory();
          let paid = 0,
            refusing = false,
            /** Which sites a refusal refuses, and the site it refused. */
            refuses: (site: OrderSite) => boolean = () => true;
          const last: { refused: OrderSite | null } = { refused: null };
          const keys: number[] = [];
          const entries = OrderedEntries.over(
            {
              allocate(bytes) {
                if (refusing && refuses(OrderedEntries.site)) {
                  last.refused = OrderedEntries.site;
                  return false;
                }
                paid += bytes;
                return true;
              },
              free(bytes) {
                paid -= bytes;
                expect(paid, "never gives back more than it took").toBeGreaterThanOrEqual(0);
              },
            },
            (a, b) => (keys[a] ?? 0) - (keys[b] ?? 0) || a - b,
          );
          const check = (): void => {
            const expected = keys.map((_, entry) => entry);
            expected.sort((a, b) => (keys[a] ?? 0) - (keys[b] ?? 0) || a - b);
            expect(walk(entries, 1, keys.length), "ascending order").toEqual(expected);
          };
          // An optional ascending run first: the implicit prefix, then the leaves after it.
          let run = ascendingRun ? 70 : 0;
          for (let k = 0; k < run; k++) {
            keys.push(k - 1000);
            entries.add(k, true);
          }
          let peakLive = 0,
            longest = 0,
            slabsMade = 0;
          for (const op of ops) {
            if (op.kind === "add") {
              const entry = keys.length;
              keys.push(op.key);
              const live = entries.slabSlots.live,
                slots = entries.slabSlots.slots;
              if (op.refuse) {
                refusing = true;
                // Every allocation, slabs only, or leaf lists only (#70 round 11 review, P3: a
                // list granted before a refused slab stayed charged, and a generator that
                // refused everything could not see it).
                const policy = op.key % 3;
                refuses =
                  policy === 0
                    ? () => true
                    : policy === 1
                      ? (site) => site === "slab" || site === "solo"
                      : (site) => site === "list";
                last.refused = null;
                const before = paid;
                try {
                  entries.add(entry);
                } catch (error) {
                  expect(error).toBeInstanceOf(MemtableMemoryError);
                  // Refused: nothing changed, the entry is not in the order, and it adds after.
                  expect(paid, `a refused add keeps nothing (${String(last.refused)})`).toBe(
                    before,
                  );
                  keys.pop();
                  check();
                  keys.push(op.key);
                  refusing = false;
                  entries.add(entry);
                  // Set by the charge during the add (narrowing does not see it).
                  const refused = last.refused as OrderSite | null;
                  if (refused === "slab" || refused === "solo")
                    reach.reach("a refused slab retried");
                  if (refused === "list") reach.reach("a refused leaf list retried");
                  if (refused === "directory") reach.reach("a refused directory retried");
                }
                refusing = false;
              } else entries.add(entry);
              if (entries.slabSlots.live > live) slabsMade++;
              // A new slab in a freed slab's place: more slabs live, no more places (#70 round 10
              // review, P3: a mutant that never reused a place passed every committed seed).
              if (entries.slabSlots.live > live && entries.slabSlots.slots === slots && slots > 0)
                reach.reach("a freed slab's place reused");
              peakLive = Math.max(peakLive, entries.slabSlots.live);
              longest = Math.max(longest, keys.length - run);
            } else if (op.kind === "burst") {
              for (let k = 0; k < op.count; k++) {
                const live = entries.slabSlots.live;
                keys.push(op.key);
                entries.add(keys.length - 1);
                if (entries.slabSlots.live > live) slabsMade++;
                peakLive = Math.max(peakLive, entries.slabSlots.live);
              }
              longest = Math.max(longest, keys.length - run);
            } else if (op.kind === "cut") {
              const from = Math.max(0, keys.length - op.count);
              // 127 removed in a row hold a whole leaf (64 at most): one emptied before a kept one.
              let removed = 0;
              for (const entry of walk(entries, 1, keys.length)) {
                if (entry >= from) removed++;
                else if (removed >= 127) {
                  reach.reach("a cut empties a leaf before kept ones");
                  break;
                } else removed = 0;
              }
              // Most of what the leaves hold goes in one pass.
              if (keys.length - from > (keys.length - run) / 4)
                reach.reach("a cut of most entries");
              if (from < run) reach.reach("a cut into the implicit prefix");
              const versionBefore = entries.version;
              entries.removeFrom(from, keys.length);
              if (from < keys.length)
                expect(entries.version, "cut advances version").toBeGreaterThan(versionBefore);
              keys.length = from;
              run = Math.min(run, from);
            } else if (keys.length > run) {
              const live = entries.slabSlots.live;
              entries.remove(keys.length - 1);
              keys.pop();
              if (entries.slabSlots.live < live) reach.reach("a slab freed");
            }
            // A freed slab's place is reused before a new one is made (#70 round 10 review, P3).
            expect(
              entries.slabSlots.slots,
              "slab places at most the most slabs live at once",
            ).toBeLessThanOrEqual(peakLive);
          }
          // In order, every entry once, both ways.
          check();
          const expected = walk(entries, 1, keys.length);
          expect(walk(entries, -1, keys.length), "descending order").toEqual(
            expected.slice().reverse(),
          );
          // Every entry seeks to itself.
          for (const entry of expected.slice(0, 64))
            expect(
              entries.at(entries.seek((e) => (keys[e] ?? 0) - (keys[entry] ?? 0) || e - entry)),
            ).toBe(entry);
          if (slabsMade > 0) reach.reach("leaves in slabs");
          if (slabsMade > 1) reach.reach("more than one slab");
          // More entries than a leaf holds (beyond the implicit prefix): leaves split.
          if (longest > 128) reach.reach("a split");
          // Popped to the run: every slab, the directory and the leaf list given back.
          while (keys.length > run) {
            entries.remove(keys.length - 1);
            keys.pop();
          }
          expect(entries.slabSlots, "no directory once the last slab goes").toEqual({
            slots: 0,
            live: 0,
          });
          expect(paid, "nothing held but by the implicit prefix").toBe(0);
          // Re-adding after every slab was freed starts again at a one-leaf slab.
          if (run === 0 && slabsMade > 0) {
            keys.push(5, 1);
            entries.add(0);
            entries.add(1);
            expect(entries.slabSlots, "one slab again").toEqual({ slots: 1, live: 1 });
          }
        },
      ),
      {
        seed,
        numRuns: 100 + CHURN.length,
        endOnFailure: true,
        examples: CHURN,
      },
    );
  });
