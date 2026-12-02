/**
 * The production fallback for an owner that does not place its figure (#71 r12 review P3): test
 * builds refuse such an owner where placement is ambiguous (`OwnerPlacementRequiredError`), so no
 * other suite runs the fallback. This file loads the governor with that check off
 * (`MINNOW_REQUIRE_HOLDER_REPORTS` unset), as production runs it.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; `LentHoldings.retained`; memory/README.md "the contract"):
 * an unplaced figure counts beside the grants a statement keeps, as far as the owner's other open
 * grants hold it (`min(figure, outside)`): never above what can come back. So the bound is at most
 * the exact one (equal where the figure lies outside the kept grant, early where it lies in it),
 * a request within the bound is served, and none is left waiting once the finite holder ends.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach, OWNER_FIGURE_FALLBACK_REACH } from "../../testing/reach.js";
import type { LentHoldings, WaitingHoldings } from "./governor.js";

const M = 1 << 20;
const turns = async () => {
  for (let i = 0; i < 8; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};
const answerOf = (error: unknown) => {
  const { sqlState, message } = error as { sqlState?: string; message?: string };
  return sqlState ?? message ?? String(error);
};

let Governor: typeof import("./governor.js").Governor;
beforeAll(async () => {
  vi.stubEnv("MINNOW_REQUIRE_HOLDER_REPORTS", "");
  vi.resetModules();
  ({ Governor } = await import("./governor.js"));
});
afterAll(() => {
  vi.unstubAllEnvs();
  vi.resetModules();
});

it("bounds a statement beside an unplaced owner by what can come back, generated", async () => {
  const reach = createReach("next-owner-figure-fallback", OWNER_FIGURE_FALLBACK_REACH);
  const above: unknown[] = [],
    stuck: unknown[] = [],
    refused: unknown[] = [];
  for (const seed of seedsFor("next-owner-figure-fallback", [71131, 71132]))
    for (const [a, b, same, queued, over] of fc.sample(
      fc.tuple(
        fc.integer({ min: 1, max: 5 }),
        fc.integer({ min: 2, max: 7 }),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
      ),
      { seed, numRuns: 100 },
    )) {
      reach.beginHistory();
      const g = new Governor(20 * M),
        stop = new AbortController();
      const take = (label: string, n: number) =>
        g.admit({ label, minimumBytes: n * M, spillable: false });
      // The owner can return `shared` once only it waits; its figure stays in `kept`.
      const shared = await take("shared", a),
        kept = await take("writer account that stays", b);
      const filler = await take("finite job", 17.5 - a - b);
      // Unplaced: no `retainedIn`. With `same`, the statement keeps the very account the figure
      // lies in; otherwise the one it does not.
      const owner: LentHoldings = { grants: [shared, kept], retained: () => kept.held };
      expect(kept.allocate(kept.held)).toBe(true);
      if (!same) expect(shared.allocate(shared.held)).toBe(true);
      const own: WaitingHoldings = { grants: [same ? kept : shared], lent: owner };
      const chain = g.openHolderChain("writer", "writer");
      const holder = queued
        ? g
            .admitGroup({
              label: "single holder",
              owner,
              holdsCredit: chain,
              signal: stop.signal,
              grants: [{ label: "temporary", minimumBytes: M, spillable: false }],
            })
            .then((grants) => {
              for (const grant of grants) grant.close();
            })
        : Promise.resolve();
      const exact = 17.5 - b - (same ? 0 : a);
      const bound = g.servableNow(own) / M;
      // Where the figure lies in the kept grant, `min(figure, outside)` counts it again beside it.
      const fallback = same ? exact - Math.min(b, a) : exact;
      const need = (over ? bound + 1 : bound) * M;
      let answer = "pending";
      const waiting = g
        .admit({
          label: "one reader",
          minimumBytes: Math.max(1, need),
          spillable: false,
          holdings: () => own,
          signal: stop.signal,
        })
        .then(
          (grant) => {
            grant.close();
            answer = "served";
          },
          (error: unknown) => {
            answer = answerOf(error);
          },
        );
      filler.close();
      if (same) shared.close();
      await holder;
      await turns();
      const context = { seed, a, b, same, queued, over, bound, exact, answer };
      if (bound > exact) above.push(context);
      if (bound !== fallback) above.push({ ...context, fallback });
      if (answer === "pending") stuck.push(context);
      if (!over && answer !== "served") refused.push(context);
      if (over && answer === "53200")
        reach.reach("a request above the fallback bound refused 53200");
      if (!over && answer === "served") reach.reach("a request within the fallback bound served");
      reach.reach(
        same
          ? "an unplaced figure lying in the kept grant, counted beside it (early)"
          : "an unplaced figure lying outside the kept grant, exact",
      );
      stop.abort(new Error("watchdog"));
      await waiting;
      shared.close();
      kept.close();
      chain.close();
      expect(g.usedBytes).toBe(0);
    }
  expect({ above, stuck, refused }).toEqual({ above: [], stuck: [], refused: [] });
  reach.assertReached();
});
