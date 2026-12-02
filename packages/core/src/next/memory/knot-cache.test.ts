/**
 * The knot check's cache (#77 perf, `Governor.#knotInputs`): a drain that serves nothing skips the
 * safety order when its inputs are those of the last check that found no knot. Each input the
 * order reads must be one the cache compares: here a knot forms through one input alone, nothing
 * queued or released, and the next drain must find it and refuse its youngest member (53200).
 *
 * Law: memory/README.md "Knots" (a knot no finite holder's release can untie is broken by refusing
 * its youngest member, never left waiting); GOVERNOR-WAIT-POLICY point 5.
 *
 * The knot in each: cap 20 (ordinary 17.5). S1 and S2 wait, each keeping credit, behind a finite
 * holder F; with the input changed, neither fits beside what both keep, and each fits once the
 * other goes: S2 (the younger) is refused, and S1 waits on.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, type Grant, type LentHoldings, type WaitingHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<"pending">((resolve) => setImmediate(() => resolve("pending")));
const reason = (e: unknown) => (e as { sqlState?: string }).sqlState ?? String(e);
afterEach(() => {
  Governor.stallAfterMs = null;
});

const take = (g: Governor, label: string, bytes: number) =>
  g.admit({ label, minimumBytes: bytes, spillable: false });

function step(g: Governor, label: string, bytes: number, holdings: () => WaitingHoldings) {
  const stop = new AbortController();
  const outcome = g
    .admitGroup({
      label,
      grants: [{ label, minimumBytes: bytes, spillable: false }],
      holdings,
      signal: stop.signal,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (e: unknown) => reason(e),
    );
  return { outcome, stop: () => stop.abort(new Error("cleanup")) };
}

/** Queues S1 then S2, checks no knot, changes one input, drains, and returns what each got. */
async function knot(
  g: Governor,
  s1: () => WaitingHoldings,
  s2: () => WaitingHoldings,
  ask: number,
  change: () => void,
) {
  const a = step(g, "S1", ask, s1);
  const b = step(g, "S2", ask, s2);
  await turn();
  g.give(0);
  const before = [await Promise.race([a.outcome, turn()]), await Promise.race([b.outcome, turn()])];
  change();
  g.give(0);
  await turn();
  const after = [await Promise.race([a.outcome, turn()]), await Promise.race([b.outcome, turn()])];
  a.stop();
  b.stop();
  await Promise.all([a.outcome, b.outcome]);
  return { before, after };
}

it("finds a knot formed by the permanent holdings alone", async () => {
  const g = new Governor(20 * M);
  let permanent = 0;
  const unregister = g.registerPermanent(() => permanent, "test lifetime");
  const A = await take(g, "A", 4 * M);
  const B = await take(g, "B", 4 * M);
  const F = await take(g, "F", g.capBytes - g.reserveBytes - g.usedBytes);
  // 4 + 4 + 4 fits; with 8 permanent, 8 + 4 + 4 + 4 = 20 does not, and 8 + 4 + 4 = 16 does.
  const result = await knot(
    g,
    () => ({ grants: [A] }),
    () => ({ grants: [B] }),
    4 * M,
    () => {
      permanent = 8 * M;
    },
  );
  expect(result.before).toEqual(["pending", "pending"]);
  expect(result.after).toEqual(["pending", "53200"]);
  for (const grant of [F, A, B]) grant.close();
  unregister();
  expect(g.usedBytes).toBe(0);
});

it("finds a knot formed by a member's retained input alone (#71 r8)", async () => {
  const g = new Governor(20 * M);
  const A = await take(g, "A", 4 * M);
  const B = await take(g, "B", 4 * M);
  const F = await take(g, "F", g.capBytes - g.reserveBytes - g.usedBytes);
  // S1's retained input (a load's, outside any grant): 0, then 6. 4 + 4 + 4.5 fits; 6 + 4 + 4 +
  // 4.5 = 18.5 does not; without S2, 6 + 4 + 4.5 = 14.5 does; without S1 (its input goes with it),
  // 4 + 4.5 does.
  let input = 0;
  const result = await knot(
    g,
    () => ({ grants: [A], retainedInput: () => input }),
    () => ({ grants: [B] }),
    4.5 * M,
    () => {
      input = 6 * M;
    },
  );
  expect(result.before).toEqual(["pending", "pending"]);
  expect(result.after).toEqual(["pending", "53200"]);
  for (const grant of [F, A, B]) grant.close();
  expect(g.usedBytes).toBe(0);
});

it("finds a knot formed by what a kept grant holds alone", async () => {
  const g = new Governor(20 * M);
  const A = await take(g, "A", 4 * M);
  const B = await take(g, "B", 4 * M);
  const F = await take(g, "F", g.capBytes - g.reserveBytes - g.usedBytes);
  // 4 + 4 + 4.5 fits; A grown to 10 (from F's credit): 10 + 4 + 4.5 = 18.5 does not, alone 14.5.
  const result = await knot(
    g,
    () => ({ grants: [A] }),
    () => ({ grants: [B] }),
    4.5 * M,
    () => {
      expect(g.transferCredit(F, A, 6 * M)).toBe(true);
    },
  );
  expect(result.before).toEqual(["pending", "pending"]);
  expect(result.after).toEqual(["pending", "53200"]);
  for (const grant of [F, A, B]) grant.close();
  expect(g.usedBytes).toBe(0);
});

it("finds a knot formed by an owner's figure alone", async () => {
  const g = new Governor(20 * M);
  const W = await take(g, "writer", 10 * M);
  const B = await take(g, "B", 4 * M);
  const F = await take(g, "F", g.capBytes - g.reserveBytes - g.usedBytes);
  // S1 holds the writer's turn (lent W): its figure 2, then 10. 10 + 4 + 4 = 18 does not fit;
  // without S2, 10 + 4 = 14 does; without S1 (W's figure goes with it), 4 + 4 = 8 does.
  let figure = 2 * M;
  const writer: LentHoldings = { grants: [W], retained: () => figure };
  const result = await knot(
    g,
    () => ({ grants: [], lent: writer }),
    () => ({ grants: [B] }),
    4 * M,
    () => {
      figure = 10 * M;
    },
  );
  expect(result.before).toEqual(["pending", "pending"]);
  expect(result.after).toEqual(["pending", "53200"]);
  for (const grant of [F, W, B]) grant.close();
  expect(g.usedBytes).toBe(0);
});

it("finds a knot formed by what a queued job returns alone", async () => {
  const g = new Governor(20 * M);
  const chain = g.openHolderChain("writer", "writer");
  const W = await take(g, "writer account", 8 * M);
  const B = await take(g, "B", 4 * M);
  const F = await take(g, "F", 3 * M);
  // S1 holds the writer's turn (lent W, figure 8); the writer's job J (3, owner W) returns v of W.
  // Returning 8: after J, S1 needs 6 beside 0 + 4, and then S2 fits. Returning none: 8 + 4 + 6 =
  // 18 does not fit; without S2, 8 + 6 = 14 does; without S1 (W goes with it), 4 + 6 = 10 does.
  const writer: LentHoldings = { grants: [W], retained: () => W.held };
  let returned = 8 * M;
  const stop = new AbortController();
  const job: Promise<string> = g
    .admitGroup({
      label: "J",
      grants: [{ label: "J", minimumBytes: 3 * M, spillable: false }],
      holdsCredit: chain,
      owner: writer,
      returns: () => [{ grant: W, bytes: returned }],
      signal: stop.signal,
    })
    .then(
      (grants: readonly Grant[]) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (e: unknown) => reason(e),
    );
  const result = await knot(
    g,
    () => ({ grants: [], lent: writer }),
    () => ({ grants: [B] }),
    6 * M,
    () => {
      returned = 0;
    },
  );
  expect(result.before).toEqual(["pending", "pending"]);
  expect(result.after).toEqual(["pending", "53200"]);
  stop.abort(new Error("cleanup"));
  await job;
  for (const grant of [F, W, B]) grant.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});

// The #77 r4 review's finding 3: K1 (the knot cache blind to placements) is reachable through
// the governor API, and under K1 it is a stall ("stall": no request can ever be served, and
// production has no watchdog). Placing owners are never cached (finding 1), so it cannot recur.
//
// Law: memory/README.md "Knots" (a knot no finite holder's release can untie is refused, its
// youngest member, at once; never a wait that cannot end); `LentHoldings.retainedIn` (the bound
// counts the owner's figure less its share in grants a statement keeps: exact).
//
// History (cap 40 U, U = 0.5 MiB, reserve 5 U; a finite fill, so nothing fits physically):
// - W lists wAcct (4 U), X0 (4 U), X1 (4 U), and places its figure: wAcct 4, X0 1, X1 3 (8 U).
//   The rest of its grants is finite: W releases it once no statement keeps that grant.
// - J: W's queued work, `ask` U, returns wAcct (4 U) once served.
// - S holds W's turn (lends W), keeps X1 (whole, 4 U), asks 28 U.
// - The order: J (X1 4 + W 8 − 3 = 5 → 9 + ask ≤ 35), then S (4 + 1 = 5 → 33 ≤ 35): no knot. Not
//   everyone fits at once and nobody may go first, so the key decides (a miss, the order).
// - W's staying bytes move from X1 to X0 (wAcct 4, X0 4, X1 0): its figure, every grant's bytes,
//   every pin, every other input the same.
// - An unrelated finite holder releases 1 U (a drain; finite holders are not in the key).
// - Now W beside X1 is 8. "late" (ask 10): J still fits (22), but after it S needs 4 + 4 + 28 = 36:
//   S can never be served. "stall" (ask 24): J no longer fits beside S (12 + 24 = 36) either.
//   Either way S alone is the knot: refused 53200 at once; J is then served.
// - Then every finite holder releases (the fill, and W's finite part of grants no statement keeps).
{
  const U = M / 2;
  const turns = async (n = 6) => {
    for (let i = 0; i < n; i++) await new Promise<void>((resolve) => setImmediate(resolve));
  };
  for (const [variant, ask] of [
    ["late", 10],
    ["stall", 24],
  ] as const)
    it(`a placement that moves alone after a no-knot order refuses the knot it makes (${variant})`, async () => {
      const g = new Governor(40 * U);
      Governor.stallAfterMs = 1500;
      Governor.knotCacheStats = { hits: 0, misses: 0, fits: 0, rejudged: 0 };
      const take = (label: string, units: number) =>
        g.admit({ label, minimumBytes: units * U, spillable: false });
      const wAcct = await take("W account", 4),
        x0 = await take("X0", 4),
        x1 = await take("X1", 4);
      const stay = new Map<Grant, number>([
        [x0, 1 * U],
        [x1, 3 * U],
      ]);
      let returning = 0;
      const W: LentHoldings = {
        grants: [wAcct, x0, x1],
        retained: () => wAcct.held - returning + (stay.get(x0) ?? 0) + (stay.get(x1) ?? 0),
        retainedIn: (grant) => (grant === wAcct ? wAcct.held - returning : (stay.get(grant) ?? 0)),
      };
      const finite = await take("finite", 35 - 12);
      const [reserveFill] = await g.admitGroup({
        label: "finite reserve",
        includesProgress: true,
        grants: [{ label: "f", minimumBytes: 40 * U - g.usedBytes, spillable: false }],
      });
      const chain = g.openHolderChain("writer", "writer");
      const stopJ = new AbortController(),
        stopS = new AbortController();
      let job = "pending",
        statement = "pending",
        // Set false once S settles (in its callback: not narrowed here).
        sKeeps = true as boolean;
      const J = g
        .admitGroup({
          label: "J",
          holdsCredit: chain,
          signal: stopJ.signal,
          owner: W,
          returns: () => [{ grant: wAcct, bytes: wAcct.held }],
          onLeave: () => {
            returning = wAcct.held;
          },
          grants: [{ label: "J", minimumBytes: ask * U, spillable: false }],
        })
        .then(
          (gs) => {
            job = "served";
            gs.forEach((x) => x.close());
            wAcct.release(returning);
            returning = 0;
          },
          (error: unknown) => {
            const e = error as { sqlState?: string; name?: string };
            job = e.sqlState ?? e.name ?? "error";
          },
        );
      await turns();
      const S = g
        .admit({
          label: "S",
          minimumBytes: 28 * U,
          spillable: false,
          signal: stopS.signal,
          holdings: () => ({ grants: [x1], lent: W }),
        })
        .then(
          (x) => {
            statement = "served";
            x.close();
          },
          (error: unknown) => {
            const e = error as { sqlState?: string; name?: string };
            statement = e.sqlState ?? e.name ?? "error";
          },
        )
        .finally(() => {
          sKeeps = false;
        });
      await turns();
      const before = {
        statement,
        servable: g.servableNow({ grants: [x1], lent: W }) / U,
        stats: { ...Governor.knotCacheStats },
      };
      // The placement moves alone.
      stay.set(x0, 4 * U);
      stay.set(x1, 0);
      let threw: string | null = null;
      try {
        finite.release(U);
      } catch (error) {
        threw = (error as Error).name;
      }
      await turns();
      const atOnce = {
        statement,
        servable: g.servableNow({ grants: [x1], lent: W }) / U,
        stats: { ...Governor.knotCacheStats },
        threw,
      };
      // Every finite holder releases: the fill, and W's finite part of a grant no statement keeps.
      finite.close();
      reserveFill?.close();
      await turns();
      if (!sKeeps) x1.release(x1.held - (stay.get(x1) ?? 0));
      await new Promise<void>((resolve) => setTimeout(resolve, 2500));
      const afterRelease = { statement, job };
      Governor.knotCacheStats = null;
      Governor.stallAfterMs = null;
      stopS.abort(new Error("cleanup"));
      stopJ.abort(new Error("cleanup"));
      await Promise.all([J, S]);
      for (const x of [wAcct, x0, x1]) x.close();
      chain.close();
      expect(g.usedBytes).toBe(0);
      expect(before.statement).toBe("pending");
      expect(atOnce.threw).toBe(null);
      expect(atOnce.statement).toBe("53200");
      expect(afterRelease).toEqual({ statement: "53200", job: "served" });
    });
}
