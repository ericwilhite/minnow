/**
 * Replay's slot reuse against a fresh encode (#124 r3 gate P3-1, its property as the gate wrote
 * it; only the harness differs: reach declared in testing/reach.ts, the patched prototype restored
 * in `finally`).
 *
 * Law: replay's put (`putKeys`) must leave each key delta exactly as encoding, hashing and finding
 * every row's key would (`KeyDelta.add`): reusing a slot pricing found is an optimization, not a
 * change of what the delta holds. And the early stop must leave the step's charge exactly what
 * looking every distinct key up gives (the PR's claim, from `appendBytes`' monotonicity).
 *
 * Generated: one to three indexes over a text, an INT and a NUMERIC column (scalar and composite,
 * two indexes over the same columns), deltas prefilled to a full key array from the same pools the
 * step draws from, independent NULLs, repeats before and after later distinct keys (so pricing
 * records rows out of order), NUMERIC values equal under different scales (1.5 and 1.50), steps
 * priced once or twice, puts of fewer rows than were priced, puts skipped (a stale record), row ids
 * by range or by list, and steps past `LOOKUP_HITS` held rows.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, REPLAY_SLOT_REUSE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import type { FlatVector, Vector } from "../vector/vector.js";
import { need } from "./bytes.js";
import { KeyDelta } from "./key-hash.js";
import {
  deltaKeys,
  KeyLookup,
  LOOKUP_HITS,
  LookupBytes,
  lookupBatchBytes,
  putKeys,
  type StepTable,
} from "./step-charge.js";
import { ints, texts } from "./test-support.js";

const FREE = { allocate: () => true, free: () => undefined };
const WIDTH = 4096;

function decimals(values: ReadonlyArray<readonly [number, number] | null>): FlatVector {
  const validity = values.some((v) => v === null)
    ? new Uint32Array(Math.ceil(values.length / 32))
    : null;
  values.forEach((v, k) => {
    if (validity !== null && v !== null)
      validity[k >>> 5] = (validity[k >>> 5] ?? 0) | (1 << (k & 31));
  });
  return {
    form: "flat",
    type: { kind: "decimal", precision: null, scale: null },
    length: values.length,
    validity,
    data: {
      layout: "decimal",
      scale: null,
      scales: Uint16Array.from(values, (v) => v?.[1] ?? 0),
      coefficients: { repr: "safe", values: Float64Array.from(values, (v) => v?.[0] ?? 0) },
      specials: null,
    },
  };
}

const columnsOf = (vectors: readonly Vector[], ids: readonly number[]): KeyColumn[] =>
  ids.map((id) => ({ vector: need(vectors[id]), direction: "asc", nulls: "first" }));

function encoded(columns: readonly KeyColumn[], row: number): Uint8Array | null {
  for (const c of columns) {
    const v = c.vector as FlatVector;
    if (v.validity !== null && ((v.validity[row >>> 5] ?? 0) & (1 << (row & 31))) === 0)
      return null;
  }
  const batch = new KeyBatch(FREE);
  try {
    const r = encodeKeyBatch("equality", columns, { length: row + 1, selection: null }, batch, row);
    expect(r.encoded).toBe(1);
    return batch.key(0).slice();
  } finally {
    batch.close();
  }
}

/** Everything a delta holds, its capacities included, and its ordered entries in order. */
function state(delta: KeyDelta): unknown {
  const d = delta as unknown as Record<string, unknown>;
  const arrays = [
    "_slots",
    "_hashes",
    "_bloomHashes",
    "_keyStart",
    "_keyEnd",
    "_head",
    "_arena",
    "_rowIds",
    "_seqs",
    "_tombstones",
    "_next",
    "_keyOf",
  ].map((name) => [name, Array.from(d[name] as ArrayLike<number>)]);
  const scalars = [
    "keyCount",
    "entryCount",
    "_arenaUsed",
    "_mask",
    "_maxKeyBytes",
    "_ascendingKeys",
    "_lastPrefix",
    "_ascendingEntryPrefix",
    "chargedBytes",
  ].map((name) => [name, d[name]]);
  const ordered = delta.ordered();
  const order: number[] = [];
  if (ordered !== null)
    for (
      let p = ordered.first(1);
      p !== -1 && order.length <= delta.entryCount;
      p = ordered.step(p, 1)
    )
      order.push(ordered.at(p));
  return {
    arrays,
    scalars,
    order,
    leaves: ordered?.leafCount ?? 0,
    slab: ordered?.slabSlots ?? null,
  };
}

const INDEXES: ReadonlyArray<readonly number[]> = [
  [0],
  [1],
  [0, 1],
  [2],
  [1, 2],
  [0, 2],
  [2, 0, 1],
];
const TEXT_POOL = [
  "",
  "a",
  "b",
  "ab",
  "a\0b",
  "\0",
  "x".repeat(300),
  "y".repeat(900),
  "zz",
  "h1",
  "h2",
  "h3",
];
const DECIMAL_POOL: ReadonlyArray<readonly [number, number]> = [
  [15, 1],
  [150, 2],
  [0, 0],
  [0, 3],
  [-7, 0],
  [123456789, 4],
  [1, 0],
  [10, 1],
];

const cell = fc.record({
  t: fc.option(fc.integer({ min: 0, max: TEXT_POOL.length - 1 }), { freq: 6 }),
  i: fc.option(fc.integer({ min: 0, max: 9 }), { freq: 6 }),
  d: fc.option(fc.integer({ min: 0, max: DECIMAL_POOL.length - 1 }), { freq: 6 }),
});

const scenario = fc.record({
  indexes: fc.array(fc.integer({ min: 0, max: INDEXES.length - 1 }), {
    minLength: 1,
    maxLength: 3,
  }),
  prefill: fc.array(cell, { minLength: 0, maxLength: 80 }),
  prefillTo: fc.constantFrom(0, 15, 16, 31, 32, 63, 64, -1),
  rows: fc.oneof(
    { weight: 8, arbitrary: fc.array(cell, { minLength: 1, maxLength: 200 }) },
    {
      weight: 1,
      arbitrary: fc.array(cell, { minLength: LOOKUP_HITS + 50, maxLength: LOOKUP_HITS + 400 }),
    },
  ),
  steps: fc.array(
    fc.record({
      count: fc.oneof(fc.integer({ min: 1, max: 300 }), fc.constant(2048)),
      takeShort: fc.integer({ min: 0, max: 3 }),
      twice: fc.boolean(),
      skip: fc.integer({ min: -1, max: 2 }),
    }),
    { minLength: 1, maxLength: 6 },
  ),
  rowIds: fc.boolean(),
});

const reach = createReach("replay slot reuse", REPLAY_SLOT_REUSE_REACH);

for (const seed of seedsFor("review124r3-slot-reuse", [0x7c61, 0x7c62, 0x7c63]))
  it(`a put reusing what pricing found leaves every delta as a fresh encode does (seed ${String(seed)})`, () => {
    let lookups = 0,
      outOfOrder = 0,
      pastRecord = 0,
      reusedRows = 0;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const addHeld = KeyDelta.prototype.addHeld;
    KeyDelta.prototype.addHeld = function (
      this: KeyDelta,
      slot: number,
      rowId: number,
      seq: number,
    ) {
      reusedRows++;
      return addHeld.call(this, slot, rowId, seq);
    };
    try {
      fc.assert(
        fc.property(scenario, (s) => {
          reach.beginHistory();
          const vectorsOf = (
            cells: ReadonlyArray<{ t: number | null; i: number | null; d: number | null }>,
          ) => [
            texts(cells.map((c) => (c.t === null ? null : (TEXT_POOL[c.t] ?? "")))),
            ints(cells.map((c) => c.i)),
            decimals(cells.map((c) => (c.d === null ? null : (DECIMAL_POOL[c.d] ?? [0, 0])))),
          ];
          const indexes = s.indexes.map((i) => INDEXES[i] ?? [0]);
          if (new Set(s.indexes).size < s.indexes.length)
            reach.reach("two indexes over the same columns");
          const pre = vectorsOf(s.prefill);
          // Two copies of each delta, filled alike: one put with the lookup, one without.
          // Each index's delta is filled in its own row order, so two indexes over the same columns
          // hold their keys at different slots (a record applied to the wrong delta shows).
          const fill = (ids: readonly number[], x: number) => {
            const delta = new KeyDelta();
            const cols = columnsOf(pre, ids);
            for (let i = 0; i < s.prefill.length; i++) {
              const r = (i + 7 * x) % s.prefill.length;
              if (s.prefillTo >= 0 && delta.keyCount >= s.prefillTo) break;
              const key = encoded(cols, r);
              if (key !== null) delta.add(key, 0, key.length, 1_000_000 + r, 1, false);
            }
            return delta;
          };
          const reused = indexes.map((ids, x) => fill(ids, x)),
            plain = indexes.map((ids, x) => fill(ids, x));
          const vectors = vectorsOf(s.rows);
          const n = s.rows.length;
          // Rows pricing records out of order: a repeat of a held key before a later held key.
          let heldOutOfOrder = false;
          {
            const cols = columnsOf(vectors, indexes[0] ?? [0]);
            const seen = new Set<string>();
            let repeat = false;
            for (let r = 0; r < Math.min(n, 2048) && !heldOutOfOrder; r++) {
              const key = encoded(cols, r);
              if (key === null || need(plain[0]).find(key) < 0) continue;
              const name = Buffer.from(key).toString("hex");
              if (seen.has(name)) repeat = true;
              else if (repeat) heldOutOfOrder = true;
              seen.add(name);
            }
          }
          const ids = Array.from({ length: n }, (_, k) => 5_000 + 3 * k);
          const bytes = new LookupBytes();
          bytes.size = lookupBatchBytes(WIDTH);
          const lookup = new KeyLookup(bytes, WIDTH);
          const built = bytes.used;
          const t = {
            replay: true,
            lookup: () => lookup,
            key: (v: readonly Vector[], id: number) => need(v[id]),
          } as unknown as StepTable;
          let from = 0,
            seq = 2;
          for (const step of s.steps) {
            if (from >= n) break;
            const count = Math.min(step.count, n - from);
            const take = Math.max(1, count - step.takeShort);
            let heldRows = 0;
            for (let round = 0; round < (step.twice ? 2 : 1); round++)
              indexes.forEach((cols, x) => {
                const delta = need(reused[x]);
                // The exact charge, every distinct key looked up, derived here: rows without a NULL,
                // grouped by encoded bytes (a NUMERIC key is never grouped: `sameKey`'s bound).
                const groups = new Map<string, number>();
                let entries = 0,
                  single = 0;
                const keyColumns = columnsOf(vectors, cols);
                for (let r = from; r < from + count; r++) {
                  const key = encoded(keyColumns, r);
                  if (key === null) continue;
                  entries++;
                  if (round === 0 && delta.find(key) >= 0) heldRows++;
                  const name = cols.includes(2)
                    ? `#${String(single++)}`
                    : Buffer.from(key).toString("hex");
                  if (!groups.has(name)) groups.set(name, delta.find(key) >= 0 ? -1 : key.length);
                }
                let keys = 0,
                  keyBytes = 0;
                for (const length of groups.values())
                  if (length >= 0) {
                    keys++;
                    keyBytes += length;
                  }
                const priced = deltaKeys(t, vectors, { rows: null, from, count }, cols, delta);
                expect(priced.entries).toBe(entries);
                // The charge and the replaced half the sequential charge takes back (`deltaCharge`).
                const got = { overlap: 0 },
                  want = { overlap: 0 };
                expect(
                  delta.appendBytes(priced.keys, priced.entries, priced.keyBytes, got),
                  "the early-stopped charge is the exhaustive one",
                ).toBe(delta.appendBytes(keys, entries, keyBytes, want));
                expect(got.overlap).toBe(want.overlap);
                if (priced.keys < groups.size) {
                  lookups++;
                  reach.reach("a step finds held keys");
                  if (round === 1) reach.reach("a step priced twice");
                }
              });
            if (heldRows > LOOKUP_HITS) {
              pastRecord++;
              reach.reach("a step past the record's rows");
            }
            if (take < count) reach.reach("a put of fewer rows than were priced");
            // The puts, in index order; one may be skipped (its record goes stale).
            indexes.forEach((cols, x) => {
              if (x === step.skip) {
                reach.reach("a put skipped, its record left");
                return;
              }
              const run = (delta: KeyDelta, with_: KeyLookup | undefined) => {
                const keys = new KeyBatch(FREE);
                try {
                  return putKeys(
                    delta,
                    columnsOf(vectors, cols),
                    from,
                    from + take,
                    keys,
                    s.rowIds ? ids : null,
                    s.rowIds ? 0 : 77,
                    seq,
                    with_,
                  );
                } finally {
                  keys.close();
                }
              };
              const taken = run(need(reused[x]), lookup);
              expect(taken).toBe(run(need(plain[x]), undefined));
            });
            expect(bytes.used, "the lookup allocates nothing past what it was built with").toBe(
              built,
            );
            reused.forEach((delta, x) => {
              expect(state(delta), `index ${String(x)} after the step at ${String(from)}`).toEqual(
                state(need(plain[x])),
              );
            });
            from += take;
            seq++;
          }
          if (heldOutOfOrder) {
            outOfOrder++;
            reach.reach("a held key's repeat before a later held key");
          }
          lookup.close();
          expect(bytes.used).toBe(0);
        }),
        { seed, numRuns: 150, endOnFailure: true },
      );
    } finally {
      KeyDelta.prototype.addHeld = addHeld;
    }
    // Reach: lookups happened, the record took rows out of order, and steps passed the record.
    expect(lookups).toBeGreaterThan(20);
    expect(outOfOrder).toBeGreaterThan(5);
    expect(pastRecord).toBeGreaterThan(0);
    expect(reusedRows).toBeGreaterThan(1000);
  });

it("reaches the slot-reuse shapes it checks", () => {
  reach.assertReached();
});
