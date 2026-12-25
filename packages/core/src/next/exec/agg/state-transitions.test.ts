/**
 * The accumulators' states, one update at a time.
 *
 * Law: AVG and the variances of float8 keep PostgreSQL's float8_accum state (N, Sx, Sxx) bit for
 * bit, and raise 22003 where it does (PGlite is the authority). A batch is borrowed: its buffers
 * may be overwritten once `update` returns (exec/pipeline.ts). A refused allocation is 53200 and
 * `close` then returns every charge.
 *
 * Generated: flat, dictionary and constant batches with NULL, a selection, NaN, infinities, signed
 * zero, squares near 2^800 and squares that overflow; groups that appear while the stream runs;
 * a second state fed between the first one's batches; and a refusal at each allocation of every
 * kind of state.
 *
 * Limits: one state, without key tables. Certified "safe" AVG keeps no Sxx and is not covered.
 */
import { PGlite } from "@electric-sql/pglite";
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import { AGG_REFUSAL_REACH, AGG_TRANSITION_REACH, createReach } from "../../../testing/reach.js";
import { mulberry32, seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { Vector } from "../../vector/vector.js";
import {
  bigints,
  constant,
  decimal,
  decimals,
  dictionary,
  F64,
  I32,
  I64,
  numbers,
  sqlLiteral,
  TEXT,
  texts,
  UNCHARGED,
} from "../kernels/test-support.js";
import { IDENTITY } from "../kernels/vectors.js";
import { accumulatorFor } from "./states.js";

let pg: PGlite;
beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);
afterAll(async () => {
  await pg.close();
});

type Cell = number | null;
type State = readonly [number, number, number];

/** float8_accum over each list in turn: its state, or PostgreSQL's SQLSTATE. */
async function accumulated(values: readonly Cell[]): Promise<State | string> {
  const present = values.filter((value) => value !== null);
  if (present.length === 0) return [0, 0, 0];
  try {
    const { rows } = await pg.query<{ s: string }>(
      `WITH RECURSIVE x(v) AS (SELECT ARRAY[${present.map((v) => sqlLiteral("float8", v)).join(",")}]),
         walk(n, s) AS (
           SELECT 0, '{0,0,0}'::float8[]
           UNION ALL SELECT n + 1, float8_accum(s, v[n + 1]) FROM walk, x WHERE n < ${String(present.length)}
         )
       SELECT s::text AS s FROM walk ORDER BY n DESC LIMIT 1`,
    );
    const [n = NaN, sx = NaN, sxx = NaN] = (rows[0]?.s ?? "").slice(1, -1).split(",").map(Number);
    return [n, sx, sxx];
  } catch (error) {
    if (!(error instanceof Error) || !("code" in error)) throw error;
    return String(error.code);
  }
}

const KINDS = ["ordinary", "special", "near 2^400", "overflow"] as const;
const FORMS = ["flat", "dictionary", "constant"] as const;

it.each(seedsFor("next-agg-transitions", [0xb461, 0xb462, 0xb463]))(
  "keeps float8_accum's state through forms, growth and interleaved states (seed %i)",
  async (seed) => {
    const reach = createReach("aggregate transitions", AGG_TRANSITION_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(...KINDS),
        fc.constantFrom("avg", "stddev_samp"),
        fc.integer(),
        async (kind, fn, history) => {
          reach.beginHistory();
          const random = mulberry32(history);
          const under = (n: number) => Math.floor(random() * n);
          const pick = <T>(from: readonly T[]): T => from[under(from.length)] as T;
          const value = (): Cell => {
            if (random() < 0.15) return null;
            const plain = (under(20_001) - 10_000) / 8;
            if (random() < 0.6) return plain;
            if (kind === "special") return pick([NaN, Infinity, -Infinity, -0, 0]);
            if (kind === "near 2^400") return pick([1, -1]) * 2 ** 400 * (1 + Number.EPSILON);
            return kind === "overflow" ? pick([1e154, -1e154]) : plain;
          };
          const state = accumulatorFor(fn, F64, F64, UNCHARGED);
          const other = accumulatorFor(fn, F64, F64, UNCHARGED);
          other.grow(1);
          const fed: Cell[][] = [];
          let failure: string | undefined;
          let otherRows = 0;
          for (let step = 0; step < 4 && failure === undefined; step++) {
            const groups = Math.max(fed.length, pick([1, 3, 6]));
            if (step > 0 && groups > fed.length) reach.reach("groups grow");
            while (fed.length < groups) fed.push([]);
            state.grow(groups);
            const length = pick([1, 6, 14]);
            const form = pick(FORMS);
            const values = Array.from({ length }, value);
            if (form === "constant") values.fill(values[0] ?? null);
            const flat = numbers(F64, form === "constant" ? values.slice(0, 1) : values, 77);
            const vector: Vector =
              form === "flat"
                ? flat
                : form === "constant"
                  ? constant(flat, length)
                  : dictionary(
                      flat,
                      values.map((v, row) => (v === null ? null : row)),
                    );
            const selected = random() < 0.4;
            const rows = selected
              ? Uint16Array.from(Array.from({ length }, (_, row) => row).filter((r) => r % 2 === 0))
              : IDENTITY;
            const count = selected ? rows.length : length;
            const gids = Int32Array.from({ length }, () => under(groups));
            for (let k = 0; k < count; k++) {
              const row = rows[k] ?? 0;
              fed[gids[row] ?? 0]?.push(values[row] ?? null);
            }
            try {
              state.update(vector, gids, rows, count, false);
            } catch (error) {
              if (!(error instanceof Error) || !("sqlState" in error)) throw error;
              failure = String(error.sqlState);
            }
            if (flat.data.layout === "f64") flat.data.values.fill(-12345);
            other.update(numbers(F64, [10, 10, 10]), new Int32Array(3), IDENTITY, 3, false);
            otherRows += 3;
            reach.reach(form);
            if (selected) reach.reach("selection");
            if (values.includes(null)) reach.reach("NULL");
          }
          const expected = await Promise.all(fed.map(accumulated));
          if (failure === undefined) {
            fed.forEach((_, group) => {
              expect(state.floatTransition?.(group), `group ${String(group)}`).toEqual(
                expected[group],
              );
            });
            reach.reach(`${kind} values`);
          } else {
            expect(failure).toBe("22003");
            expect(expected).toContain("22003");
            reach.reach("Sxx overflow");
          }
          expect(other.floatTransition?.(0)).toEqual([otherRows, 10 * otherRows, 0]);
          state.close();
          other.close();
        },
      ),
      { seed, numRuns: 100 },
    );
    reach.assertReached();
  },
  60_000,
);

const D = decimal(null, null);
const STATES: ReadonlyArray<readonly [fn: string, type: PhysicalType, input: PhysicalType | null]> =
  [
    ["count_star", I64, null],
    ["sum", I64, I32],
    ["avg", D, I32],
    ["sum", D, I64],
    ["sum", D, D],
    ["avg", F64, F64],
    ["max", F64, F64],
    ["min", I64, I64],
    ["min", D, D],
    ["max", TEXT, TEXT],
  ];

it.each(seedsFor("next-agg-refusals", [0xb474, 0xb475]))(
  "returns every charge after a refusal at any allocation (seed %i)",
  (seed) => {
    const reach = createReach("aggregate state refusals", AGG_REFUSAL_REACH);
    fc.assert(
      fc.property(
        fc.constantFrom(...STATES),
        fc.integer({ min: 1, max: 14 }),
        fc.integer({ min: 1, max: 200 }),
        ([fn, type, input], refused, groups) => {
          reach.beginHistory();
          let held = 0;
          let asked = 0;
          const state = accumulatorFor(fn, type, input, {
            allocate(bytes) {
              if (++asked === refused) return false;
              held += bytes;
              return true;
            },
            free(bytes) {
              held -= bytes;
              expect(held).toBeGreaterThanOrEqual(0);
            },
          });
          const row = Array.from({ length: groups }, (_, i) => i);
          const wide = 1n << 140n;
          const batch = (step: number): Vector | null => {
            switch (input?.kind) {
              case undefined:
                return null;
              case "text":
                return texts(row.map((i) => "x".repeat(20 * step) + String(i)));
              case "int64":
                return bigints(
                  I64,
                  row.map(() => 2n ** 63n - 1n),
                );
              case "decimal":
                return decimals(
                  D,
                  row.map((i) => [wide + BigInt(i), 0] as const),
                  "wide",
                );
              default:
                return numbers(input, row);
            }
          };
          let error: unknown;
          try {
            for (let step = 1; step <= 3; step++) {
              state.grow(step * groups);
              state.update(batch(step), Int32Array.from(row), IDENTITY, groups, false);
            }
          } catch (thrown) {
            error = thrown;
          }
          if (error === undefined) {
            expect(asked).toBeLessThan(refused);
            reach.reach("complete");
          } else {
            expect(error).toMatchObject({ sqlState: "53200" });
            reach.reach(held === 0 ? "refused first" : "refused with buffers held");
          }
          state.close();
          expect(held).toBe(0);
        },
      ),
      { seed, numRuns: 300 },
    );
    reach.assertReached();
  },
);
