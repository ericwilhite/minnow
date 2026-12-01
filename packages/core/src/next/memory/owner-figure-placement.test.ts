/**
 * Where an owner's figure lies among its grants (#71 r10 review P1 3, P2): the figure says how
 * much of an owner's grants stays, not which of them hold it.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; `LentHoldings.retained`; lead ruling 2026-11-30: a bound may
 * refuse early, never leave a request waiting for room that cannot come back): a statement's
 * bound is never above what can come back. So an owner's figure counts beside the grants the
 * statement keeps itself, as far as the owner's other grants can hold it; and two owners are two
 * whatever grants they share, so neither's figure stands for the other's.
 *
 * Where the statement keeps the very account the figure lies in, no figure alone can say so: the
 * owner places it (`LentHoldings.retainedIn`, lead ruling of 2026-12-01 on #71 r12), and the bound
 * is exact. An owner that does not, where the placement is ambiguous, is refused in test builds
 * (`OwnerPlacementRequiredError`, memory/README.md); no SQL path keeps its writer's account (the
 * r10 review's SQL survey).
 *
 * The review's witnesses, through the governor API (no pins): the minimal wait, the generated
 * placements (the review's `partial-owner` property, seeded by `seedsFor`), and two owners sharing a
 * zero-byte grant listed first or last.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import {
  Governor,
  OwnerPlacementRequiredError,
  type Grant,
  type LentHoldings,
  type WaitingHoldings,
} from "./governor.js";

const M = 1 << 20;
const answerOf = (error: unknown) => {
  const { sqlState, message } = error as { sqlState?: string; message?: string };
  return sqlState ?? message ?? String(error);
};
const turns = async (n = 4) => {
  for (let i = 0; i < n; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};

it("counts a lender's figure beside the account the statement keeps (the minimal wait)", async () => {
  const g = new Governor(20 * M),
    stop = new AbortController();
  const take = (label: string, size: number) =>
    g.admit({ label, minimumBytes: size * M, spillable: false });
  const a = await take("A", 5),
    b = await take("B", 3);
  expect(a.allocate(a.held)).toBe(true);
  expect(b.allocate(b.held)).toBe(true);
  // The reader keeps A; its lender lists A and B and keeps 3 MiB: B, which never returns here.
  // The figure lies in B, placed by account (the contract for an owner a statement shares).
  const own: WaitingHoldings = {
    grants: [a],
    lent: {
      grants: [a, b],
      retained: () => b.held,
      retainedIn: (grant: Grant) => (grant === b ? b.held : 0),
    },
  };
  const bound = g.servableNow(own) / M;
  let outcome = "pending";
  const result = g
    .admit({
      label: "reader",
      minimumBytes: 10.5 * M,
      spillable: false,
      holdings: () => own,
      signal: stop.signal,
    })
    .then(
      (grant) => {
        grant.close();
        outcome = "served";
      },
      (error: unknown) => {
        outcome = answerOf(error);
      },
    );
  await turns();
  const observed = outcome;
  stop.abort(new Error("withdraw"));
  await result;
  a.close();
  b.close();
  expect(g.usedBytes).toBe(0);
  // 17.5 MiB ordinary room less A and B.
  expect(bound).toBe(9.5);
  expect(observed).toBe("53200");
});

for (const placed of [false, true])
  for (const same of [false, true])
    for (const queued of [false, true])
      it(`bounds a statement by what can come back, wherever the figure lies (same account ${String(same)}, holder queued ${String(queued)}${placed ? ", placed by account" : ""})`, async () => {
        let checks = 0;
        const wrong: unknown[] = [],
          stuck: unknown[] = [],
          refused: unknown[] = [];
        for (const seed of seedsFor("next-owner-figure-placement", [71010, 71011]))
          for (const [a, b, over] of fc.sample(
            fc.tuple(fc.integer({ min: 1, max: 5 }), fc.integer({ min: 2, max: 7 }), fc.boolean()),
            { seed, numRuns: 100 },
          )) {
            const g = new Governor(20 * M),
              stop = new AbortController();
            const take = (label: string, n: number) =>
              g.admit({ label, minimumBytes: n * M, spillable: false });
            // The owner can return `shared` if only it waits; the turn always keeps `kept`.
            const shared = await take("shared", a),
              kept = await take("writer account that stays", b);
            const filler = await take("finite job", 17.5 - a - b);
            // Placed (`retainedIn`): the figure lies in `kept`, and the bound is exact either way.
            const owner: LentHoldings = {
              grants: [shared, kept],
              retained: () => kept.held,
              ...(placed ? { retainedIn: (grant: Grant) => (grant === kept ? kept.held : 0) } : {}),
            };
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
            // Not placed: the owner breaks the contract (it shares a grant with the statement and
            // has others), and test builds refuse the judged request, typed, never a guess.
            let actual = Number.NaN;
            let contract = false;
            try {
              actual = g.servableNow(own) / M;
            } catch (error) {
              if (!(error instanceof OwnerPlacementRequiredError)) throw error;
              contract = true;
            }
            const expected = 17.5 - b - (same ? 0 : a);
            const need = expected + (over ? 1 : 0);
            let answer = "pending";
            const waiting = g
              .admit({
                label: "one reader",
                minimumBytes: need * M,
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
            const context = { seed, a, b, over, actual, expected, answer };
            if (placed) {
              // Exact, wherever the figure lies.
              if (actual !== expected) wrong.push(context);
              if (answer === "pending") stuck.push(context);
              if (need <= expected && answer === "53200") refused.push(context);
            } else if (!contract || answer !== "XX000") wrong.push(context);
            stop.abort(new Error("watchdog"));
            await waiting;
            shared.close();
            kept.close();
            chain.close();
            expect(g.usedBytes).toBe(0);
            checks++;
          }
        expect(checks).toBeGreaterThan(0);
        expect({ wrong, stuck, refused }).toEqual({ wrong: [], stuck: [], refused: [] });
      });

for (const commonFirst of [false, true])
  it(`counts two owners sharing a zero-byte grant as two (listed ${commonFirst ? "first" : "last"})`, async () => {
    const g = new Governor(20 * M),
      stop = new AbortController();
    const take = (label: string, n: number) =>
      g.admit({ label, minimumBytes: n * M, spillable: false });
    const common = await take("shared bookkeeping", 0),
      a = await take("A", 4),
      b = await take("B", 5),
      finite = await take("finite", 8.5);
    const owner = (grant: typeof a): LentHoldings => ({
      grants: commonFirst ? [common, grant] : [grant, common],
      retained: () => grant.held,
    });
    const A = owner(a),
      B = owner(b),
      chain = g.openHolderChain("A", "owner");
    // A's 9 MiB step waits for B; B's statement waits for A: both accounts stay, and no schedule
    // fits 9 MiB beside the 9 MiB that stay in 17.5 MiB.
    const job = g
      .admitGroup({
        label: "A growth",
        holdsCredit: chain,
        owner: A,
        signal: stop.signal,
        grants: [{ label: "step", minimumBytes: 9 * M, spillable: false }],
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          return "served";
        },
        (error: unknown) => answerOf(error),
      );
    const own: WaitingHoldings = { grants: [], lent: B };
    const bound = g.servableNow(own) / M;
    let status = "pending";
    const read = g
      .admit({
        label: "B statement",
        minimumBytes: M,
        holdings: () => own,
        signal: stop.signal,
        spillable: false,
      })
      .then(
        (grant) => {
          grant.close();
          status = "served";
        },
        (error: unknown) => {
          status = answerOf(error);
        },
      );
    finite.close();
    await turns(1);
    const atQuiescence = status;
    stop.abort(new Error("end test"));
    await Promise.all([job, read]);
    chain.close();
    common.close();
    a.close();
    b.close();
    expect(g.usedBytes).toBe(0);
    expect(bound).toBeLessThanOrEqual(0);
    expect(atQuiescence).toBe("53200");
  });

// P2 (#71 r10 review): an owner's grant list read live (the engine's writer's) that throws faults
// only the request that lends it, typed, and never escapes through an unrelated release.
it("refuses only the request whose lent owner's grants throw", async () => {
  const g = new Governor(20 * M),
    stop = new AbortController();
  const account = await g.admit({ label: "owner", minimumBytes: 2 * M, spillable: false });
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  let fails = false;
  const owner: LentHoldings = {
    get grants() {
      if (fails) throw new Error("live holdings unavailable");
      return [account];
    },
    retained: () => account.held,
  };
  let status = "pending";
  const reader = g
    .admit({
      label: "reader",
      minimumBytes: M,
      spillable: false,
      signal: stop.signal,
      holdings: () => ({ grants: [], lent: owner }),
    })
    .then(
      (grant) => {
        grant.close();
        status = "served";
      },
      (error: unknown) => {
        status = answerOf(error);
      },
    );
  await turns(1);
  fails = true;
  let escaped: unknown;
  try {
    finite.release(1);
  } catch (error) {
    escaped = error;
  }
  await turns(1);
  const observed = status;
  fails = false;
  stop.abort(new Error("watchdog"));
  await reader;
  finite.close();
  account.close();
  expect(g.usedBytes).toBe(0);
  expect(escaped).toBeUndefined();
  expect(observed).toBe("XX000");
});
