/**
 * Buffers of one call, some lent by the operator's step, return to where they came from. Law:
 * row-expr-host.ts, `StepCharge`: every holder of the grant may allocate and free beside it.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { ReservedGrant } from "./admission.js";
import { DecimalOutputBuffer } from "./kernels/numeric.js";
import { ExpressionMemoryError, OutputArena } from "./kernels/vectors.js";
import { StepCharge } from "./row-expr-host.js";

const FIXED = 4096,
  STEP = 8192;
async function reserved() {
  const governor = new Governor(8 << 20);
  const admit = (label: string, minimumBytes: number) =>
    governor.admit({ label, minimumBytes, spillable: true });
  const fixed = await admit("fixed", FIXED),
    extra = await admit("extra", 0),
    lane = await admit("lane", STEP);
  // Nothing grows: what does not fit the fixed part must come from the step.
  governor.grow = () => false;
  return {
    governor,
    grant: new ReservedGrant(fixed, extra, FIXED, new StepLoans(lane, STEP, "lane")),
  };
}

it.each(seedsFor("step-charge", [0x57e1, 0x57e2]))(
  "a grant shared with its step's borrowers is whole again when all are done (seed %i)",
  async (seed) => {
    await fc.assert(
      fc.asyncProperty(
        fc.array(
          fc.record({
            from: fc.constantFrom("grant", "arena", "call", "step"),
            bytes: fc.integer({ min: 1, max: 3000 }),
            // Which of the buffers held then is returned next, if any.
            back: fc.option(fc.nat(8)),
          }),
          { minLength: 1, maxLength: 30 },
        ),
        async (steps) => {
          const { grant } = await reserved();
          const charge = new StepCharge(grant);
          const arena = new OutputArena(grant, 16);
          arena.varlenCharge = charge;
          const held: Array<{ from: (typeof steps)[number]["from"]; bytes: number }> = [];
          const take = {
            grant: (bytes: number) => grant.allocate(bytes),
            arena: (bytes: number) => taken(() => arena.take(bytes)),
            call: (bytes: number) => taken(() => arena.takeVarlen(bytes)),
            step: (bytes: number) => charge.lend(bytes),
          };
          const give = {
            grant: (bytes: number) => grant.free(bytes),
            arena: (bytes: number) => arena.give(bytes),
            call: (bytes: number) => arena.giveVarlen(bytes),
            step: (bytes: number) => charge.free(bytes),
          };
          const sum = () => held.reduce((total, { bytes }) => total + bytes, 0);
          for (const { from, bytes, back } of steps) {
            if (take[from](bytes)) held.push({ from, bytes });
            else expect(sum() + bytes).toBeGreaterThan(from === "step" ? STEP : FIXED);
            expect(grant.allocated).toBe(sum());
            const [gone] = back === null ? [] : held.splice(back % Math.max(1, held.length), 1);
            if (gone !== undefined) give[gone.from](gone.bytes);
            expect(grant.allocated).toBe(sum());
          }
          for (const { from, bytes } of held) give[from](bytes);
          expect(grant.allocated).toBe(0);
        },
      ),
      { seed, numRuns: 300 },
    );
  },
);
function taken(take: () => void): boolean {
  try {
    take();
    return true;
  } catch (error) {
    if (error instanceof ExpressionMemoryError) return false;
    throw error;
  }
}

it("coefficients of an evaluation that failed on its way do not reach the next one", () => {
  const room = { allocated: 0, limit: Infinity };
  const charge = {
    allocate: (bytes: number) => {
      if (room.allocated + bytes > room.limit) return false;
      room.allocated += bytes;
      return true;
    },
    free: (bytes: number) => {
      room.allocated -= bytes;
    },
  };
  const arena = new OutputArena(charge, 4);
  const out = new DecimalOutputBuffer({ kind: "decimal", scale: 0, precision: 38 }, arena, 0);
  const fixed = room.allocated,
    wide = 10n ** 30n,
    rows = Uint16Array.of(0, 1);
  const evaluate = (values: readonly bigint[]) => {
    out.beginBatch();
    out.validity.fill(0xffffffff);
    let anyWide = false;
    for (const [row, value] of values.entries())
      if (out.writeCoefficient(row, value)) anyWide = true;
    const { data } = out.finish(2, rows, 2, anyWide);
    if (data.layout !== "decimal" || data.coefficients.repr !== "wide")
      throw new Error("Expected wide decimals");
    return data.coefficients.values.slice(0, 2);
  };
  room.limit = fixed + 40;
  expect(() => evaluate([wide, wide])).toThrow(ExpressionMemoryError);
  arena.retireVarlen();
  expect(room.allocated).toBe(fixed);
  expect(evaluate([7n, wide])).toEqual([7n, wide]);
  arena.retireVarlen();
  expect(room.allocated).toBe(fixed);
});
