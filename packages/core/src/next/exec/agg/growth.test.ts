/**
 * The bytes an aggregate says one batch may add, against the bytes it then asks for.
 *
 * Law (exec/agg/growth.ts, `growthBytes`): the answer is an upper bound of what the accumulator's
 * new buffers add at any moment of the batch, so a table that was granted it applies the batch
 * without running out partway. The ledger here counts the requests themselves.
 *
 * Generated: MIN, MAX and MINNOW_SINGLE_VALUE, which keep a copied value per group, over text,
 * uuid and NUMERIC past 128 bits; flat, dictionary and constant batches; values in random order or
 * always better than the one before; selections, NULLs, few and many groups, tight growth.
 *
 * Limits: the accumulators alone. Key tables, DISTINCT and the split into smaller batches are not
 * covered.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { AGG_GROWTH_REACH, createReach } from "../../../testing/reach.js";
import { mulberry32, seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { FlatVector, Vector } from "../../vector/vector.js";
import { constant, decimals, dictionary, TEXT, texts } from "../kernels/test-support.js";
import { accumulatorFor } from "./states.js";

const reach = createReach("aggregate growth bound", AGG_GROWTH_REACH);
afterAll(() => {
  reach.assertReached();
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
