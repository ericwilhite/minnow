/**
 * The bytes an aggregate says one batch may add, against the bytes it then asks for.
 *
 * Law (exec/agg/growth.ts, `growthBytes`): the answer is an upper bound of what the accumulator's
 * new buffers add at any moment of the batch, so a table that was granted it applies the batch
 * without running out partway. The ledger here counts the requests themselves.
 *
 * Generated: MIN, MAX and MINNOW_SINGLE_VALUE, which keep a copied value per group, over text,
 * uuid and NUMERIC past 128 bits; flat, dictionary and constant batches; values in random order or
 * always better than the one before; selections, NULLs, few and many groups, tight growth. And SUM
 * and AVG of NUMERIC, declared or not, of up to PostgreSQL's 131,072 digits and 16,383 after the
 * point: the sums are compared with BigInt ones.
 *
 * Limits: the accumulators alone. Key tables, DISTINCT and the split into smaller batches are not
 * covered.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { AGG_GROWTH_REACH, createReach, DECIMAL_SUM_GROWTH_REACH } from "../../../testing/reach.js";
import { mulberry32, seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { FlatVector, Vector } from "../../vector/vector.js";
import {
  constant,
  decimals,
  dictionary,
  TEXT,
  texts,
  UNCHARGED,
  valueAt,
} from "../kernels/test-support.js";
import { StateReader, StateRow } from "./state-row.js";
import { accumulatorFor } from "./states.js";

const reach = createReach("aggregate growth bound", AGG_GROWTH_REACH);
const sums = createReach("NUMERIC sum growth bound", DECIMAL_SUM_GROWTH_REACH);
afterAll(() => {
  reach.assertReached();
  sums.assertReached();
});

const UUID: PhysicalType = { kind: "uuid" };
const NUMERIC: PhysicalType = { kind: "decimal", precision: 900, scale: 0 };
type Kind = "text" | "uuid" | "wide NUMERIC";

/** `count` values, each greater and longer than the one before, NULL where `nulls` says. */
function valuesOf(kind: Kind, count: number, size: number, nulls: (i: number) => boolean) {
  const each = <T>(value: (i: number) => T) =>
    Array.from({ length: count }, (_, i) => (nulls(i) ? null : value(i)));
  if (kind === "text")
    return texts(
      each((i) => String.fromCharCode(97 + (i % 26)).repeat(1 + (i % size)) + String(i)),
    );
  if (kind === "wide NUMERIC")
    return decimals(
      NUMERIC,
      each((i) => [(1n << BigInt(130 + (size % 700) + (i % 1000))) + BigInt(i), 0] as const),
      "wide",
      0,
    );
  const bytes = new Uint8Array(count * 16);
  new Array(count).fill(0).forEach((_, i) => new DataView(bytes.buffer).setUint32(i * 16, i));
  const flags = each(() => 1);
  return {
    ...texts(flags.map((flag) => (flag === null ? null : ""))),
    type: UUID,
    data: { layout: "fixed16", bytes },
  } satisfies FlatVector;
}

it.each(seedsFor("next-agg-growth", [0x6701, 0x6702, 0x6703]))(
  "a batch never needs more than its growth bound (seed %i)",
  (seed) => {
    fc.assert(
      fc.property(
        fc.constantFrom("min", "max", "single_value"),
        fc.constantFrom<Kind>("text", "uuid", "wide NUMERIC"),
        fc.boolean(),
        fc.integer(),
        (fn, kind, tight, history) => {
          reach.beginHistory();
          const random = mulberry32(history);
          const under = (n: number) => Math.floor(random() * n);
          const pick = <T>(from: readonly T[]): T => from[under(from.length)] as T;
          const type = kind === "text" ? TEXT : kind === "uuid" ? UUID : NUMERIC;
          let held = 0;
          let peak = 0;
          const state = accumulatorFor(fn, type, type, {
            allocate: (bytes) => {
              held += bytes;
              peak = Math.max(peak, held);
              return true;
            },
            free: (bytes) => {
              held -= bytes;
            },
          });
          const once = fn === "single_value";
          let groups = 0;
          for (let step = 1 + under(5); step > 0; step--) {
            const length = pick([1, 40, 700, 2048]);
            const form = pick(["flat", "dictionary", "constant"] as const);
            const nullEvery = pick([0, 0, 7]);
            const nulls = (i: number) => nullEvery > 0 && i % nullEvery === 3;
            const entries = form === "constant" ? 1 : form === "flat" ? length : pick([2, 60, 900]);
            const values = valuesOf(kind, entries, pick([4, 300, 900]), nulls);
            const climbs = random() < 0.5;
            const order = Array.from({ length }, (_, i) =>
              climbs
                ? Math.min(entries - 1, fn === "min" ? entries - 1 - (i % entries) : i)
                : under(entries),
            );
            const vector: Vector =
              form === "flat"
                ? values
                : form === "constant"
                  ? constant(values, length)
                  : dictionary(values, order);
            const chosen = Array.from({ length }, (_, i) => i).filter(() => random() < 0.6);
            const selection =
              random() < 0.4 ? { rows: Uint16Array.from(chosen), count: chosen.length } : null;
            const rows = selection?.rows ?? Uint16Array.from({ length }, (_, i) => i);
            const count = selection?.count ?? length;
            // SINGLE_VALUE takes one row per group, so its rows all make new groups.
            const first = groups;
            groups = once ? groups + length : Math.max(groups, pick([1, 3, 90, 2048, 5000]));
            const gids = Int32Array.from({ length }, (_, i) => (once ? first + i : under(groups)));
            const before = held;
            const bound = state.growthBytes?.(groups, vector, count, selection, tight);
            if (bound === undefined) throw new Error("No growth bound");
            peak = held;
            state.grow(groups);
            state.update(vector, gids, rows, count, false);
            expect(
              peak - before,
              `${fn} of ${kind}, ${form}, ${String(count)} rows, ${String(groups)} groups`,
            ).toBeLessThanOrEqual(bound);
            if (held === before) continue;
            reach.reach(`${form} ${kind}`);
            if (selection !== null) reach.reach("selected rows");
            if (tight) reach.reach("tight growth");
            if (climbs && groups <= 3 && form !== "constant" && !once)
              reach.reach("one group copied many values");
          }
          state.close();
          expect(held).toBe(0);
        },
      ),
      {
        seed,
        numRuns: 250,
        endOnFailure: false,
        // A constant past 128 bits in each group, and one group that climbs through a dictionary.
        examples: [
          ["single_value", "wide NUMERIC", false, -1910717549],
          ["max", "text", true, -1221370697],
        ],
      },
    );
  },
);

const bits = (value: bigint): number => 4 * (value < 0n ? -value : value).toString(16).length;
/** What a group's sum of a few digits takes, with twice the arrays while they grow fourfold. */
const SMALL_SUM_BYTES = 2 * 4 * (25 + 11 + 18);

it.each(seedsFor("next-agg-decimal-sum-growth", [0x6711, 0x6712, 0x6713]))(
  "a NUMERIC sum says what its batches need, and no more than its values can take (seed %i)",
  (seed) => {
    fc.assert(
      fc.property(
        fc.constantFrom("sum", "avg"),
        /** Precision and scale of the column, and the most digits of a value. */
        fc.constantFrom<readonly [number | null, number | null, number]>(
          [5, 2, 5],
          [12, 4, 12],
          [18, 0, 18],
          [30, 6, 30],
          [38, 10, 38],
          [4, -3, 7],
          [null, null, 15],
          [null, null, 18],
          [null, null, 30],
          [null, null, 38],
          [null, null, 300],
          [null, null, 20_000],
          [null, null, 131_072],
        ),
        fc.integer(),
        (fn, [precision, declared, longest], history) => {
          sums.beginHistory();
          sums.reach(precision === null ? "no precision" : "declared precision");
          const random = mulberry32(history);
          const under = (n: number) => Math.floor(random() * n);
          const pick = <T>(from: readonly T[]): T => from[under(from.length)] as T;
          const type: PhysicalType = { kind: "decimal", precision, scale: declared };
          let held = 0,
            peak = 0;
          const charge = {
            allocate: (bytes: number) => {
              held += bytes;
              peak = Math.max(peak, held);
              return true;
            },
            free: (bytes: number) => {
              held -= bytes;
            },
          };
          let state = accumulatorFor(fn, type, type, charge);
          const long = longest > 1000,
            model = new Map<number, { sum: bigint; scale: number; special: boolean }>();
          let groups = 0,
            large = false,
            wide = false;
          const coefficient = (most: number): bigint => {
            const length = random() < 0.3 ? most : 1 + under(most);
            const text = Array.from({ length: Math.min(length, 20) }, () => String(under(10)));
            const value = BigInt(text.join("").padEnd(length, "9"));
            return random() < 0.4 ? -value : value;
          };
          for (let step = 1 + under(5); step > 0; step--) {
            if (model.size > 0 && groups <= 90 && random() < 0.3) {
              // As a pass that spilled reads its groups again, into a state of its own.
              const again = accumulatorFor(fn, type, type, charge);
              for (let group = 0; group < groups; group++) {
                const row = new StateRow(UNCHARGED);
                state.save?.(group, row);
                again.restore?.(group, new StateReader(row.columns, 0));
                row.close();
              }
              state.close();
              state = again;
              sums.reach("saved and restored");
            }
            const length = pick(long ? [1, 6] : [1, 40, 700, 2048]);
            const form = pick(["flat", "dictionary", "constant"] as const);
            const entries = form === "constant" ? 1 : form === "flat" ? length : pick([2, 6]);
            /** Values of a few digits, whose scale makes every sum so far 20 digits longer. */
            const lifts = precision === null && !large && random() < 0.3;
            const uniform = lifts
              ? 20
              : declared !== null
                ? Math.max(0, declared)
                : random() < 0.5
                  ? pick([0, 2, 6])
                  : null;
            const scales = pick([[0, 4], [2, 9], long ? [0, 16_383] : [0, 20]]);
            const special = random() < 0.2,
              most = lifts ? 5 : longest;
            const values = Array.from({ length: entries }, (_, i) =>
              i % 7 === 3
                ? null
                : special && i % 5 === 1
                  ? pick(["NaN", "Infinity", "-Infinity"] as const)
                  : ([coefficient(most), uniform ?? pick(scales)] as const),
            );
            const widest = Math.max(
              ...values.map((value) => (Array.isArray(value) ? bits(value[0] as bigint) : 1)),
            );
            // A cast can keep small values in the form of large ones.
            const tier =
              random() < 0.1
                ? "wide"
                : widest <= 52
                  ? "safe"
                  : widest <= 60
                    ? "int64"
                    : widest <= 124
                      ? "int128"
                      : "wide";
            const flat = decimals(type, values, tier, uniform);
            const slots = Array.from({ length }, (_, i) => (form === "flat" ? i : under(entries)));
            const vector: Vector =
              form === "flat"
                ? flat
                : form === "constant"
                  ? constant(flat, length)
                  : dictionary(
                      flat,
                      slots.map((slot) => (values[slot] === null ? null : slot)),
                    );
            const chosen = Array.from({ length }, (_, i) => i).filter(() => random() < 0.6);
            const selection =
              random() < 0.4 ? { rows: Uint16Array.from(chosen), count: chosen.length } : null;
            const rows = selection?.rows ?? Uint16Array.from({ length }, (_, i) => i),
              count = selection?.count ?? length;
            groups = Math.max(groups, pick(long ? [1, 3] : [1, 3, 90, 2048, 5000]));
            const gids = Int32Array.from({ length }, () => under(groups));

            const before = held,
              bound = state.growthBytes?.(groups, vector, count, selection),
              byType = state.growthBytes?.(groups, null, count, selection);
            if (bound === undefined || byType === undefined) throw new Error("No growth bound");
            peak = held;
            state.grow(groups);
            const grown = peak;
            state.update(vector, gids, rows, count, false);
            const where = `${fn}(${String(precision)}), ${tier}, ${form}, ${String(count)} rows, ${String(groups)} groups`;
            expect(peak - before, where).toBeLessThanOrEqual(bound);
            expect(peak - before, `${where}, from the type`).toBeLessThanOrEqual(byType);
            wide ||= tier === "wide";
            if (longest <= 18 && precision !== null && !wide)
              expect(bound, where).toBeLessThanOrEqual(4096 + SMALL_SUM_BYTES * groups);

            let past = false,
              raised = false,
              scaled = false;
            for (const row of rows.subarray(0, count)) {
              const value = values[form === "constant" ? 0 : (slots[row] ?? 0)] ?? null;
              if (value === null) continue;
              const group = gids[row] ?? 0,
                had = model.get(group) ?? { sum: 0n, scale: 0, special: false };
              if (!Array.isArray(value)) {
                model.set(group, { ...had, special: true });
                continue;
              }
              const [c, s] = value as [bigint, number],
                to = Math.max(s, had.scale);
              past ||= bits(had.sum) > 132;
              raised ||= bits(had.sum) > 132 && s > had.scale;
              const aligned = had.sum * 10n ** BigInt(to - had.scale),
                sum = aligned + c * 10n ** BigInt(to - s);
              scaled ||= !large && bits(aligned) > 132 && lifts;
              model.set(group, { ...had, sum, scale: to });
            }
            large ||= [...model.values()].some(({ sum }) => bits(sum) > 120);
            if (count === 0) continue;
            sums.reach(form);
            if (selection !== null) sums.reach("selected rows");
            if (special) sums.reach("special values");
            if (groups >= 2048 && longest <= 18) sums.reach("many groups of small values");
            if (long) sums.reach("thousands of digits");
            if (peak > grown) {
              sums.reach(past ? "a sum past 128 bits that grows" : "a first sum past 128 bits");
              if (raised) sums.reach("a sum past 128 bits at a larger scale");
              if (scaled) sums.reach("a sum that a larger scale alone takes past 128 bits");
            }
          }
          if (fn === "sum" && longest < 131_072) {
            const out = state.emit(0, groups);
            for (const [group, { sum, special }] of model)
              if (!special) expect(valueAt(out, group)).toEqual([sum, expect.any(Number)]);
          }
          state.close();
          expect(held).toBe(0);
        },
      ),
      { seed, numRuns: 150 },
    );
  },
  120_000,
);
