/**
 * The #71 r12 review's P3 and nits, through the governor API.
 *
 * Law (`NativeGrantGroupOptions.holdings`: a request above its bound is refused 53200, never left
 * waiting; the callback-fault contract, `GovernorCallbackError`; `LentHoldings.retainedIn` and the
 * placement contract, memory/README.md):
 * - a credit move into a grant no waiter's bound reads judges nobody (P3: every move judged every
 *   waiter, 10–25 µs at 100 waiters); one into a grant a waiter keeps still refuses it at once;
 * - an owner whose kept grant holds nothing places nothing: no contract error (its figure can lie
 *   only outside);
 * - a placement that throws refuses the request judged, typed, never counted unplaced.
 */
import { expect, it } from "vitest";
import { Governor, type Grant, type LentHoldings, type WaitingHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const answerOf = (error: unknown) => {
  const { sqlState, message } = error as { sqlState?: string; message?: string };
  return sqlState ?? message ?? String(error);
};

it("judges no waiter on a credit move into a grant no bound reads, and refuses one whose grant it is", async () => {
  const g = new Governor(20 * M),
    stop = new AbortController();
  const take = (label: string, mib: number) =>
    g.admit({ label, minimumBytes: mib * M, spillable: false });
  const K = await take("kept by the waiter", 3),
    X = await take("unread source", 2),
    Y = await take("unread target", 1);
  const F = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  let reads = 0;
  const own: WaitingHoldings = { grants: [K] };
  // Asks exactly what can come back: everything but K (F, X and Y are finite).
  const ask = g.capBytes - g.reserveBytes - 3 * M;
  let state = "pending";
  const waiting = g
    .admit({
      label: "reader",
      minimumBytes: ask,
      spillable: false,
      signal: stop.signal,
      holdings: () => {
        reads++;
        return own;
      },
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
  const before = reads;
  // Between two grants no bound reads: nobody is judged.
  expect(g.transferCredit(X, Y, M)).toBe(true);
  expect(reads).toBe(before);
  expect(state).toBe("pending");
  // Into the waiter's own grant: judged at once, and above its bound now.
  expect(g.transferCredit(X, K, M)).toBe(true);
  expect(reads).toBeGreaterThan(before);
  await turn();
  const observed = state;
  stop.abort();
  await waiting;
  for (const grant of [K, X, Y, F]) grant.close();
  expect(g.usedBytes).toBe(0);
  expect(observed).toBe("53200");
});

it("asks no placement of an owner whose kept grant holds nothing", async () => {
  const g = new Governor(20 * M);
  const empty = g.tryAdmit({ label: "empty account", minimumBytes: 0, spillable: false });
  if (empty === null) throw new Error("no empty grant");
  const W = await g.admit({ label: "writer account", minimumBytes: 4 * M, spillable: false });
  const owner: LentHoldings = { grants: [empty, W], retained: () => W.held };
  // The statement keeps the empty account: the figure can only lie in W.
  const bound = g.servableNow({ grants: [empty], lent: owner });
  expect(bound).toBe(g.capBytes - g.reserveBytes - 4 * M);
  empty.close();
  W.close();
  expect(g.usedBytes).toBe(0);
});

it("refuses the request judged, typed, when an owner's placement throws", async () => {
  const g = new Governor(20 * M),
    stop = new AbortController();
  const A = await g.admit({ label: "shared account", minimumBytes: 2 * M, spillable: false });
  const W = await g.admit({ label: "writer account", minimumBytes: 2 * M, spillable: false });
  const F = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const owner: LentHoldings = {
    grants: [A, W],
    retained: () => W.held,
    retainedIn: (grant: Grant) => {
      if (grant === A) throw new Error("placement unavailable");
      return W.held;
    },
  };
  expect(() => g.servableNow({ grants: [A], lent: owner })).toThrow(
    expect.objectContaining({ name: "GovernorCallbackError" }),
  );
  let state = "pending";
  const waiting = g
    .admit({
      label: "reader",
      minimumBytes: M,
      spillable: false,
      signal: stop.signal,
      holdings: () => ({ grants: [A], lent: owner }),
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
  const observed = state;
  stop.abort();
  await waiting;
  for (const grant of [A, W, F]) grant.close();
  expect(g.usedBytes).toBe(0);
  expect(observed).toBe("XX000");
});

// The grants a bound reads beyond the waiter's own (`#boundReads`): its lent owner's accounts, and
// a queued holder's owner's. A move into either is judged at once.
for (const into of [
  "the lent owner's account",
  "a queued job's owner account",
  "a grant a queued job names",
] as const)
  it(`refuses a waiter at once when bytes move into ${into}`, async () => {
    const g = new Governor(20 * M),
      stop = new AbortController();
    const take = (label: string, mib: number) =>
      g.admit({ label, minimumBytes: mib * M, spillable: false });
    const W = await take("owner account", 2),
      X = await take("finite source", 2);
    // The owner keeps all its account holds (its figure reads it live).
    const owner: LentHoldings = { grants: [W], retained: () => W.held };
    const chain = g.openHolderChain("writer", "writer");
    const job =
      into !== "the lent owner's account"
        ? g
            .admitGroup({
              label: "owner work",
              holdsCredit: chain,
              // Its owner's account, or a grant its work names and holds until it is served.
              ...(into === "a queued job's owner account"
                ? { owner, returns: () => [] }
                : { returns: () => [{ grant: W, bytes: 0 }] }),
              signal: stop.signal,
              // Fits beside W once the finite holders end, but not beside W grown by 1 MiB.
              grants: [
                {
                  label: "step",
                  minimumBytes: g.capBytes - g.reserveBytes - 2 * M,
                  spillable: false,
                },
              ],
            })
            .then(
              (grants) => {
                for (const grant of grants) grant.close();
              },
              () => undefined,
            )
        : Promise.resolve();
    const own: WaitingHoldings =
      into === "the lent owner's account" ? { grants: [], lent: owner } : { grants: [] };
    // Lending the owner: asks exactly what can come back (everything but W).
    const ask = into === "the lent owner's account" ? g.capBytes - g.reserveBytes - 2 * M : 4096;
    let state = "pending";
    const waiting = g
      .admit({
        label: "reader",
        minimumBytes: ask,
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
    await turn();
    expect(state).toBe("pending");
    expect(g.transferCredit(X, W, M)).toBe(true);
    await turn();
    const observed = state;
    stop.abort();
    await Promise.all([waiting, job]);
    W.close();
    X.close();
    chain.close();
    expect(g.usedBytes).toBe(0);
    expect(observed).toBe("53200");
  });
