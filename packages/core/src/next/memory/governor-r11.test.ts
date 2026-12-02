/**
 * The #71 r11 review's governor witnesses, through the governor API.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; `roomShortfall`: an ordinary request fits when
 * used − loaned + ask ≤ cap − reserve, each loaned byte once; `NativeGrantGroupOptions.holdings`:
 * a request above its bound is refused 53200 wherever it sits, never left waiting; the
 * callback-fault contract, `GovernorCallbackError`):
 * - a reserve loan in a grant the waiting statement keeps, which its lent owner also lists, counts
 *   once (P1: counted as the statement's and again as the owner's, the bound was 1 MiB above what
 *   could come back and an impossible request waited forever);
 * - a waiter whose bound drops below its ask as bytes move into a grant it keeps (a carved or
 *   adopted grant ending, a credit transfer) is refused at once (P2: no drain ran until an
 *   unrelated wake);
 * - a queued holder's owner's grant list is read once per pass, guarded (P3: read again,
 *   unguarded, its throw escaped through an unrelated release).
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant, type LentHoldings, type WaitingHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const answerOf = (error: unknown) => {
  const { sqlState, message } = error as { sqlState?: string; message?: string };
  return sqlState ?? message ?? String(error);
};

for (const queued of [false, true])
  for (const loanMiB of [0, 1])
    it(`counts a loan in the statement's own grant once (owner work queued ${String(queued)}, loan ${String(loanMiB)} MiB)`, async () => {
      const g = new Governor(20 * M),
        stop = new AbortController();
      const take = (label: string, bytes: number) =>
        g.admit({ label, minimumBytes: bytes, spillable: false });
      const A = await take("the statement's account, the owner lists it", 3 * M);
      const B = await take("the owner's account, its figure", 3 * M);
      const loan = loanMiB > 0 ? await A.borrow(loanMiB * M) : null;
      expect(A.allocate(A.held)).toBe(true);
      expect(B.allocate(B.held)).toBe(true);
      // The figure lies in B, and the owner says so (`retainedIn`): the statement keeps A.
      const owner: LentHoldings = {
        grants: [A, B],
        retained: () => B.held,
        retainedIn: (grant) => (grant === B ? B.held : 0),
      };
      const own: WaitingHoldings = { grants: [A], lent: owner };
      // What can come back: all but A (its ordinary 3 MiB; its loan is the reserve's) and B.
      const possible = g.capBytes - g.reserveBytes - 6 * M;
      const finite = await take("finite", possible);
      const chain = g.openHolderChain("writer", "writer");
      const first = queued
        ? g
            .admitGroup({
              label: "owner work",
              holdsCredit: chain,
              owner,
              returns: () => [],
              grants: [{ label: "step", minimumBytes: 1, spillable: false }],
            })
            .then((grants) => {
              for (const grant of grants) grant.close();
            })
        : Promise.resolve();
      const bound = g.servableNow(own);
      let state = "pending";
      const waiting = g
        .admit({
          label: "impossible read",
          minimumBytes: possible + 1,
          spillable: false,
          signal: stop.signal,
          holdings: () => own,
        })
        .then(
          (grant) => {
            grant.close();
            state = "served";
          },
          (error: unknown) => {
            state = answerOf(error);
          },
        );
      finite.close();
      await first;
      for (let i = 0; i < 8; i++) await turn();
      const settled = state;
      stop.abort(new Error("cleanup"));
      await waiting;
      A.free(A.allocated);
      B.free(B.allocated);
      loan?.repay();
      A.close();
      B.close();
      chain.close();
      expect(g.usedBytes).toBe(0);
      expect(bound).toBe(possible);
      expect(settled).toBe("53200");
    });

for (const mode of ["carve", "adopt", "transfer", "independent"] as const)
  it(`refuses a waiter once bytes moved into its grant drop its bound below its ask (${mode})`, async () => {
    const g = new Governor(20 * M),
      stop = new AbortController();
    const take = (label: string, mib: number) =>
      g.admit({ label, minimumBytes: mib * M, spillable: false });
    // The waiting statement keeps K; finite work F is why it waits.
    const K = await take("kept", mode === "carve" ? 8 : 3);
    let F: Grant;
    if (mode === "carve") {
      const carved = g.carve(K, "finite carved", false, 5 * M);
      if (carved === null) throw new Error("no carve");
      F = carved;
    } else F = await take("finite", 5);
    if (mode === "adopt") expect(g.adopt(K, F)).toBe(true);
    expect(F.allocate(5 * M)).toBe(true);
    const own: WaitingHoldings = { grants: [K] };
    const ask = 10.5 * M;
    let state = "pending";
    const waiting = g
      .admit({
        label: "reader",
        minimumBytes: ask,
        spillable: false,
        holdings: () => own,
        signal: stop.signal,
      })
      .then(
        (grant) => {
          grant.close();
          state = "served";
        },
        (error: unknown) => {
          state = answerOf(error);
        },
      );
    await turn();
    F.free(5 * M);
    // A transfer is observed before F ends (its close would wake the queue itself).
    if (mode === "transfer") expect(g.transferCredit(F, K, 5 * M)).toBe(true);
    else F.close();
    for (let i = 0; i < 8; i++) await turn();
    const observed = state,
      after = g.servableNow(own);
    if (mode === "transfer") F.close();
    stop.abort();
    await waiting;
    K.close();
    expect(g.usedBytes).toBe(0);
    if (mode === "independent") expect(observed).toBe("served");
    else {
      expect(after).toBeLessThan(ask);
      expect(observed).toBe("53200");
    }
  });

for (const throws of ["on its second read", "on every read once armed"] as const)
  it(`never lets a queued holder's owner grant list escape through a release (${throws})`, async () => {
    const g = new Governor(20 * M),
      stop = new AbortController(),
      chain = g.openHolderChain("worker", "owner");
    const finite = await g.admit({
      label: "finite",
      minimumBytes: g.capBytes - g.reserveBytes,
      spillable: false,
    });
    let reads = 0,
      armed = false;
    const owner: LentHoldings = {
      get grants(): readonly Grant[] {
        if (armed && (throws === "on every read once armed" || ++reads === 2))
          throw new Error("holder list inaccessible");
        return [];
      },
      retained: () => 0,
    };
    let state = "pending";
    const holder = g
      .admitGroup({
        label: "queued owner growth",
        holdsCredit: chain,
        owner,
        signal: stop.signal,
        grants: [{ label: "part", minimumBytes: 2048, spillable: false }],
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          state = "served";
        },
        (error: unknown) => {
          state = answerOf(error);
        },
      );
    const other = g
      .admit({
        label: "bounded reader",
        minimumBytes: 4096,
        holdings: () => ({ grants: [] }),
        spillable: false,
        signal: stop.signal,
      })
      .then(
        (grant) => {
          grant.close();
        },
        () => undefined,
      );
    await turn();
    armed = true;
    let escaped: unknown;
    try {
      finite.release(1);
    } catch (error) {
      escaped = error;
    }
    await turn();
    const observed = state;
    armed = false;
    stop.abort();
    await Promise.all([holder, other]);
    finite.close();
    chain.close();
    expect(g.usedBytes).toBe(0);
    expect(escaped).toBeUndefined();
    // Read once a pass: a list that throws only on a second read is never read twice, and one
    // that throws when read refuses its holder, typed.
    if (throws === "on every read once armed") expect(observed).toBe("XX000");
    else expect(["pending", "XX000"]).toContain(observed);
  });

// P1, generated (the review's loan-placement, seeded): a shared account with a partial reserve
// loan, retained input beside it, and owner work queued or not: the bound is what can come back,
// and once the finite holder has finished, the request above it is refused, never left waiting.
it("counts a shared account's partial reserve loan once, generated", async () => {
  const over: unknown[] = [],
    pending: unknown[] = [];
  let histories = 0;
  for (const seed of seedsFor("next-loan-placement", [71101, 71102]))
    for (const [a, b, loanQuarters, inputQuarters, earlier] of fc.sample(
      fc.tuple(
        fc.integer({ min: 2, max: 5 }),
        fc.integer({ min: 2, max: 6 }),
        fc.integer({ min: 1, max: 4 }),
        fc.integer({ min: 0, max: 3 }),
        fc.boolean(),
      ),
      { seed, numRuns: 100 },
    )) {
      const g = new Governor(20 * M),
        stop = new AbortController();
      const take = (label: string, n: number) =>
        g.admit({ label, minimumBytes: n, spillable: false });
      const A = await take("shared A", a * M),
        B = await take("retained B", b * M);
      const loan = await A.borrow((loanQuarters * M) / 4);
      expect(A.allocate(A.held)).toBe(true);
      expect(B.allocate(B.held)).toBe(true);
      // A raw governor charge backs the input, outside either grant.
      const input = (inputQuarters * M) / 4;
      const cache = g.registerCache({ label: "retained input", evictableBytes: 0, evict: () => 0 });
      expect(cache.charge(input)).toBe(true);
      // The figure lies in B, and the owner says so (`retainedIn`): the statement keeps A.
      const owner: LentHoldings = {
        grants: [A, B],
        retained: () => B.held,
        retainedIn: (grant) => (grant === B ? B.held : 0),
      };
      const own: WaitingHoldings = { grants: [A], lent: owner, retainedInput: () => input };
      const correct = g.capBytes - g.reserveBytes - (a + b) * M - input;
      const finite = await take("finite", correct);
      const chain = g.openHolderChain("writer", "writer");
      const first = earlier
        ? g
            .admitGroup({
              label: "first",
              holdsCredit: chain,
              owner,
              grants: [{ label: "step", minimumBytes: 1, spillable: false }],
            })
            .then((grants) => {
              for (const grant of grants) grant.close();
            })
        : Promise.resolve();
      const bound = g.servableNow(own);
      let status = "pending";
      const waiting = g
        .admit({
          label: "last",
          minimumBytes: correct + 1,
          signal: stop.signal,
          holdings: () => own,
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
      await first;
      for (let i = 0; i < 8; i++) await turn();
      histories++;
      const context = { seed, a, b, loanQuarters, inputQuarters, earlier, bound, correct };
      if (bound > correct) over.push(context);
      if (status === "pending") pending.push(context);
      stop.abort(new Error("withdrawn after the observation"));
      await waiting;
      A.free(A.allocated);
      B.free(B.allocated);
      loan.repay();
      A.close();
      B.close();
      chain.close();
      cache.release(input);
      cache.unregister();
      expect(g.usedBytes).toBe(0);
    }
  expect(histories).toBe(200);
  expect({ over, pending }).toEqual({ over: [], pending: [] });
});
