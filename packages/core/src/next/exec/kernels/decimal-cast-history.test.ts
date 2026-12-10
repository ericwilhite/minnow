/**
 * One compiled numeric → NUMERIC cast reused over a history of batches, as an expression node is
 * across a scan. Each batch's result must equal a fresh node's and an independent BigInt model
 * of PostgreSQL's apply_typmod / apply_typmod_special (numeric.c): half away from zero to the
 * scale, 22003 "numeric field overflow" at 10^precision or for ±Infinity under a precision, NaN
 * kept. The reused node's buffers carry state between batches (specials, the wide tier), so the
 * history checks what an earlier batch leaves behind: a special where a later finite value
 * lands, a batch widened after selected safe rows, a safe batch after a wide one.
 */
import fc from "fast-check";
import { PGlite } from "@electric-sql/pglite";
import { expect, it } from "vitest";
import { createReach, DECIMAL_CAST_HISTORY_REACH } from "../../../testing/reach.js";
import { seedsFor } from "../../../testing/seeds.js";
import type { PhysicalType } from "../../types.js";
import type { Batch, Vector } from "../../vector/vector.js";
import { ExecutionError, NumericOutOfRangeError } from "../errors.js";
import { compileCast } from "./cast.js";
import { coefficientAt, scaleAt, specialAt } from "./numeric.js";
import { decimal, decimals, UNCHARGED, type DecimalValue } from "./test-support.js";
import { OutputArena, slotOf, validAt } from "./vectors.js";

const SOURCE = decimal(null, null);
const CAPACITY = 8;
const SAFE = 2n ** 53n - 1n;

type Outcome = "NULL" | "NaN" | "Infinity" | "-Infinity" | readonly [bigint, number];

/** apply_typmod on `[c, s]`, or "refused". */
function model(value: DecimalValue, type: Extract<PhysicalType, { kind: "decimal" }>) {
  if (value === null) return "NULL" as const;
  if (typeof value === "string") {
    if (value !== "NaN" && type.precision !== null) return "refused" as const;
    return value;
  }
  let [c, s] = value;
  const target = type.scale;
  if (target !== null && s > target) {
    const d = 10n ** BigInt(s - target);
    const q = c / d;
    const r = c - q * d;
    c = 2n * (r < 0n ? -r : r) >= d ? q + (c < 0n ? -1n : 1n) : q;
    s = target;
  } else if (target !== null && s < target) {
    c *= 10n ** BigInt(target - s);
    s = target;
  }
  if (type.precision !== null && (c < 0n ? -c : c) >= 10n ** BigInt(type.precision))
    return "refused" as const;
  if (s < 0) {
    c *= 10n ** BigInt(-s);
    s = 0;
  }
  return [c, s] as const;
}

function read(vector: Vector, row: number): Outcome {
  const [flat, slot] = slotOf(vector, row);
  if (!validAt(flat.validity, slot)) return "NULL";
  if (flat.data.layout !== "decimal") throw new Error("decimal expected");
  const special = specialAt(flat.data, slot);
  if (special !== 0) return special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity";
  return [coefficientAt(flat.data, slot), scaleAt(flat.data, slot)];
}

const finite = fc.oneof(
  fc.tuple(fc.bigInt({ min: -999_999n, max: 999_999n }), fc.integer({ min: 0, max: 4 })),
  // Ties at the cents and around NUMERIC(5, −2)'s hundreds.
  fc.tuple(
    fc.integer({ min: -9_999, max: 9_999 }).map((u) => BigInt(u) * 10n + (u < 0 ? -5n : 5n)),
    fc.integer({ min: 0, max: 3 }),
  ),
  // Either side of 2^53, and far past it.
  fc.tuple(
    fc.bigInt({ min: -4n, max: 4n }).map((d) => SAFE + d),
    fc.integer({ min: 0, max: 3 }),
  ),
  fc.tuple(
    fc.bigInt({ min: 10n ** 20n, max: 10n ** 26n }).chain((c) => fc.constantFrom(c, -c)),
    fc.integer({ min: 0, max: 6 }),
  ),
);
const value: fc.Arbitrary<DecimalValue> = fc.oneof(
  { weight: 6, arbitrary: finite },
  { weight: 1, arbitrary: fc.constantFrom<DecimalValue>("NaN", "Infinity", "-Infinity", null) },
);
const batch = fc.record({
  values: fc.array(value, { minLength: 1, maxLength: CAPACITY }),
  wide: fc.boolean(),
  /** Each row's chance to be selected; null is no selection. */
  selection: fc.option(fc.array(fc.boolean(), { minLength: CAPACITY, maxLength: CAPACITY })),
  constant: fc.integer({ min: 0, max: 7 }),
});
const target = fc.constantFrom(
  decimal(null, null),
  decimal(12, 2),
  decimal(5, -2),
  decimal(30, 3),
  decimal(18, 0),
  decimal(null, 2),
  decimal(40, null),
) as fc.Arbitrary<Extract<PhysicalType, { kind: "decimal" }>>;

for (const seed of seedsFor("next-kernels-decimal-cast-history", [0xdc01, 0xdc02]))
  it(`a reused numeric → NUMERIC cast matches a fresh one and apply_typmod (${String(seed)})`, () => {
    const reach = createReach(`decimal cast history ${String(seed)}`, DECIMAL_CAST_HISTORY_REACH);
    fc.assert(
      fc.property(target, fc.array(batch, { minLength: 2, maxLength: 6 }), (type, history) => {
        reach.beginHistory();
        reach.reach(type.scale === null && type.precision === null ? "unconstrained" : "typmod");
        if (type.scale !== null && type.scale < 0) reach.reach("negativeScale");
        let current: Vector | null = null;
        const input = {
          type: SOURCE,
          evaluate: () => {
            if (current === null) throw new Error("no input batch");
            return current;
          },
        };
        const reused = compileCast(type, input, new OutputArena(UNCHARGED, CAPACITY));
        let lastSpecials = new Set<number>();
        let lastWide = false;
        let refusedBefore = false;
        for (const spec of history) {
          const constant = spec.constant === 0;
          const values = constant ? spec.values.slice(0, 1) : spec.values;
          const length = constant ? Math.min(CAPACITY, 1 + spec.values.length) : values.length;
          const tier =
            spec.wide || values.some((v) => Array.isArray(v) && (v[0] > SAFE || v[0] < -SAFE))
              ? "wide"
              : "safe";
          const flat = decimals(SOURCE, values, tier);
          current = constant ? { form: "constant", type: SOURCE, length, value: flat } : flat;
          if (constant) reach.reach("constant");
          const rows =
            spec.selection === null
              ? Array.from({ length }, (_, i) => i)
              : spec.selection.slice(0, length).flatMap((on, i) => (on ? [i] : []));
          const selection =
            spec.selection === null ? null : { rows: Uint16Array.from(rows), count: rows.length };
          if (selection !== null) reach.reach("selection");
          const at = (row: number) => values[constant ? 0 : row] ?? null;
          const expected = rows.map((row) => model(at(row), type));
          const batchOf: Batch = { length, columns: [], selection };
          if (expected.includes("refused")) {
            expect(() => reused.evaluate(batchOf, selection)).toThrow(NumericOutOfRangeError);
            expect(() => reused.evaluate(batchOf, selection)).toThrow("numeric field overflow");
            reach.reach("refused");
            refusedBefore = true;
            continue;
          }
          if (refusedBefore) reach.reach("batch after refusal");
          const out = reused.evaluate(batchOf, selection);
          const fresh = compileCast(type, input, new OutputArena(UNCHARGED, CAPACITY)).evaluate(
            batchOf,
            selection,
          );
          rows.forEach((row, k) => {
            const want = expected[k];
            expect(read(out, row), `row ${String(row)}`).toEqual(want);
            expect(read(fresh, row), `fresh row ${String(row)}`).toEqual(want);
            if (want === "NULL") reach.reach("NULL");
            if (Array.isArray(want) && lastSpecials.has(row))
              reach.reach("finite where a special was");
            const source = at(row);
            if (Array.isArray(source) && type.scale !== null && source[1] > type.scale) {
              const d = 10n ** BigInt(source[1] - type.scale);
              const r = source[0] % d;
              if (2n * (r < 0n ? -r : r) === d) reach.reach("tie");
            }
          });
          const flatOut = out.form === "flat" ? out : null;
          const wideNow =
            flatOut?.data.layout === "decimal" && flatOut.data.coefficients.repr === "wide";
          const finiteRows = expected.filter(Array.isArray);
          if (wideNow) {
            const widePosition = expected.findIndex(
              (o) => Array.isArray(o) && (o[0] > SAFE || o[0] < -SAFE),
            );
            if (
              selection !== null &&
              expected.slice(0, widePosition).some((o, k) => Array.isArray(o) && rows[k] !== k)
            )
              reach.reach("widened after a selected safe row");
            if (expected.some((o) => typeof o === "string" && o !== "NULL"))
              reach.reach("special with wide");
          } else if (lastWide && finiteRows.length > 0) reach.reach("safe after wide");
          lastWide = wideNow;
          lastSpecials = new Set(
            rows.filter(
              (_, k) =>
                expected[k] === "NaN" || expected[k] === "Infinity" || expected[k] === "-Infinity",
            ),
          );
        }
      }),
      { seed, numRuns: 300 },
    );
    reach.assertReached();
  });

it("refuses a typmod outside PostgreSQL's range before reading a value", async () => {
  const pg = new PGlite();
  await pg.waitReady;
  try {
    for (const [type, sql] of [
      [decimal(2_000_000_000, null), "numeric(2000000000)"],
      [decimal(1001, 0), "numeric(1001, 0)"],
      [decimal(0, 0), "numeric(0)"],
      [decimal(10, 1001), "numeric(10, 1001)"],
      [decimal(10, -1001), "numeric(10, -1001)"],
    ] as const) {
      let expected: { code?: string; message?: string } = {};
      try {
        await pg.query(`SELECT 1::${sql}`);
      } catch (error) {
        expected = error as typeof expected;
      }
      expect(expected.code, sql).toBe("22023");
      const input = { type: SOURCE, evaluate: () => decimals(SOURCE, [[1n, 0]]) };
      let thrown: unknown = null;
      try {
        compileCast(type, input, new OutputArena(UNCHARGED, CAPACITY));
      } catch (error) {
        thrown = error;
      }
      expect(thrown, sql).toBeInstanceOf(ExecutionError);
      expect((thrown as ExecutionError).sqlState, sql).toBe("22023");
      expect((thrown as ExecutionError).message, sql).toBe(expected.message);
    }
  } finally {
    await pg.close();
  }
});
