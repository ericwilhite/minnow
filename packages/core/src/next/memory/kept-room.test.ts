/**
 * Law (governor.ts, `Grant.keepForStep`): room that a step was given stays for that step; a request
 * that asks for it meanwhile is looked at again afterwards. That is so whatever the grant uses,
 * also the bytes of a loan, and never fails.
 */
import fc from "fast-check";
import { afterAll, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "./governor.js";

const reach = createReach("room kept for a step", [
  "a loan in use",
  "without a loan",
  "closed meanwhile",
]);
afterAll(() => reach.assertReached());

const KIB = 1024,
  MIB = KIB * KIB;
for (const seed of seedsFor("next-memory-kept-room", [0x4e01, 0x4e02]))
  it(`is looked at again after the step (seed ${String(seed)})`, async () => {
    vi.useFakeTimers({ toFake: ["setTimeout"] });
    try {
      await fc.assert(
        fc.asyncProperty(
          fc.record({
            held: fc.integer({ min: 1, max: 4 * KIB }),
            loan: fc.option(fc.integer({ min: 1, max: 2 * KIB })),
            grows: fc.integer({ min: 0, max: KIB }),
            asks: fc.integer({ min: 1, max: 16 * KIB }),
            closes: fc.boolean(),
          }),
          async ({ held, loan, grows, asks, closes }) => {
            reach.beginHistory();
            const governor = new Governor(16 * MIB);
            const step = await governor.admit({
              label: "step",
              minimumBytes: held * KIB,
              spillable: true,
            });
            const lent = loan === null ? null : await step.borrow(loan * KIB);
            expect(step.allocate(step.held)).toBe(true);
            expect(await step.reclaimRoom?.(grows * KIB, undefined, true)).toBe(true);
            reach.reach(lent === null ? "without a loan" : "a loan in use");
            const other = await governor.admit({
              label: "other",
              minimumBytes: 0,
              spillable: true,
            });
            void (await other.reclaimRoom?.(asks * KIB));
            if (closes) {
              step.close();
              reach.reach("closed meanwhile");
            }
            const used = governor.usedBytes;
            expect(() => vi.runAllTimers()).not.toThrow();
            expect(governor.usedBytes).toBe(used);
            step.close();
            other.close();
            expect(governor.usedBytes).toBe(0);
          },
        ),
        { seed, numRuns: 100 },
      );
    } finally {
      vi.useRealTimers();
    }
  });

it("whoever listens for memory that comes back hears nothing of a release of zero bytes", async () => {
  const governor = new Governor(32 * MIB);
  const [grant] = await governor.admitGroup({
    label: "a statement",
    includesProgress: false,
    grants: [{ label: "a statement", minimumBytes: MIB, spillable: false }],
    holdings: () => ({ grants: [] }),
  });
  let heard = 0;
  const stop = governor.watchFreed(() => heard++);
  grant?.release(0);
  expect(heard).toBe(0);
  grant?.release(1);
  expect(heard).toBe(1);
  grant?.close();
  expect(heard).toBe(2);
  stop();
});
