/**
 * A waiting statement's memoized bound (`BoundMemo`, #71 r9 perf; under R*, the knot check's cache)
 * follows every input it was read from: each case lowers the bound through one input alone, and the
 * next drain refuses the waiter.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, memory/README.md "Execution admission"): the governor checks
 * every waiting group against its bound on every drain; one above it is refused with 53200. A
 * memo may only save the work of reading an unchanged bound again, never answer with an old one.
 * `servableNow` (never memoized) gives the bound read fresh.
 *
 * Test builds also read every memoized bound again and throw `StaleBoundError` on a difference
 * (`MINNOW_VERIFY_CACHED_BYTES=1`, set for every Vitest suite).
 */
import { expect, it } from "vitest";
import {
  Governor,
  type Grant,
  type LentHoldings,
  type PinSet,
  type PinSpace,
  type WaitingHoldings,
} from "./governor.js";

const M = 2 ** 20;

const turns = async () => {
  for (let i = 0; i < 5; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};

interface Fixture {
  readonly g: Governor;
  /** The waiter's holdings, read on every drain. */
  readonly holdings: () => WaitingHoldings;
  /** The waiter's outcome so far. */
  readonly outcome: () => string;
  readonly done: Promise<void>;
  /** A 3 MiB grant held from the start, outside the waiter's holdings. */
  readonly spare: Grant;
  /** What the waiter asks. */
  readonly asked: number;
  readonly close: () => Promise<void>;
}

/** What one case may change: the inputs the waiter's bound is read from. */
interface Inputs {
  /** The waiter's grants. */
  grants: Grant[];
  /** What the waiter's pin keeps (its space's union of it). */
  pin: number;
  /** Added to the owner's figure at a nonzero pin (the waiter's), not at none (the walk's). */
  figureAtPin: number;
  /** Added to the owner's figure everywhere (the holder's walk sees it). */
  figure: number;
  /** The owner's figure leaves out the pins inside it (else it keeps its account whole). */
  figureLeavesPins: boolean;
}

/**
 * A governor of 40 MiB (35 MiB ordinary) with an owner's 7 MiB account, of which its figure keeps
 * 4 MiB (beside the pins in it) to begin with: room inside the account for each change below, as
 * `LentHoldings.retained`'s contract requires (a figure never exceeds the owner's grants; test
 * builds throw `OwnerFigureContractError`, #71 r10), a holder of that owner
 * asking 28 MiB queued behind a finite blocker, and a waiter asking 1 MiB below its bound, which
 * fits nowhere now: it waits. The holder fits beside the owner (3 MiB of figure, 1 MiB of the
 * waiter's pin) and the waiter's own 2 MiB with 1 MiB to spare, so each change of 3 MiB below
 * lowers the waiter's bound below what it asks (to 0 where the holder stops fitting).
 */
async function fixture(inputs: Inputs): Promise<Fixture> {
  const g = new Governor(40 * M);
  const take = (label: string, bytes: number) =>
    g.admit({ label, minimumBytes: bytes, spillable: false });
  const account = await take("owner account", 7 * M);
  inputs.grants.push(await take("waiter's own", 2 * M));
  const spare = await take("spare", 3 * M);
  const blocker = await take("finite", g.capBytes - g.reserveBytes - g.usedBytes - 6 * M);
  const space: PinSpace = { union: (sets) => (sets.length > 0 ? inputs.pin : 0) };
  const set: PinSet = { space };
  const owner: LentHoldings = {
    grants: [account],
    pins: space,
    retained: (p) =>
      Math.max(0, 4 * M - (inputs.figureLeavesPins ? p : 0)) +
      inputs.figure +
      (p > 0 ? inputs.figureAtPin : 0),
  };
  const chain = g.openHolderChain("writer", "writer");
  const stop = new AbortController();
  const holder = g
    .admitGroup({
      label: "holder",
      holdsCredit: chain,
      signal: stop.signal,
      grants: [{ label: "holder", minimumBytes: 28 * M, spillable: false }],
      owner,
      returns: () => [{ grant: account, bytes: 0 }],
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
      },
      () => undefined,
    );
  const holdings = (): WaitingHoldings => ({ grants: inputs.grants, pins: () => set });
  const bound = g.servableNow(holdings());
  expect(bound, "the waiter's bound to begin with").toBeGreaterThan(8 * M);
  let result = "waiting";
  const done = g
    .admitGroup({
      label: "waiter",
      signal: stop.signal,
      grants: [{ label: "waiter", minimumBytes: bound - M, spillable: false }],
      holdings,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        result = "served";
      },
      (error: unknown) => {
        const refused = error as { sqlState?: string; capacity?: number };
        result =
          refused.sqlState === "53200"
            ? `refused at ${String(refused.capacity)}`
            : (error as Error).message;
      },
    );
  await turns();
  // Unchanged: every drain keeps it waiting.
  for (let i = 0; i < 4; i++) g.give(0);
  await turns();
  expect(result, "unchanged, it waits").toBe("waiting");
  return {
    g,
    holdings,
    outcome: () => result,
    done,
    spare,
    asked: bound - M,
    close: async () => {
      stop.abort(new Error("cleanup"));
      await Promise.all([holder, done]);
      for (const grant of inputs.grants) grant.close();
      spare.close();
      account.close();
      blocker.close();
      chain.close();
      expect(g.usedBytes).toBe(0);
    },
  };
}

/** Lowers the waiter's bound by `change`, drains, and expects a refusal at the bound read fresh. */
async function lowered(f: Fixture, change: () => void): Promise<void> {
  change();
  const fresh = f.g.servableNow(f.holdings());
  expect(fresh, "the change lowers the bound below what it asks").toBeLessThan(f.asked);
  f.g.give(0);
  await turns();
  // R* (#77): refused as the knot it now forms (memory/README.md "Knots"), with the room the
  // safety order leaves it, not FIFO's bound: what matters is that the change is seen at once,
  // through the knot check's cache (`#knotInputs`), never a cached "no knot".
  expect(f.outcome()).toMatch(/^refused at /);
}

const start = (): Inputs => ({
  grants: [],
  pin: M,
  figureAtPin: 0,
  figure: 0,
  figureLeavesPins: true,
});

it("follows the waiter's own grants", async () => {
  const inputs = start();
  const f = await fixture(inputs);
  await lowered(f, () => {
    inputs.grants.push(f.spare);
  });
  await f.close();
});

for (const figureLeavesPins of [true, false])
  it(`follows what the waiter's pin keeps (the owner's figure ${figureLeavesPins ? "leaves it out" : "stays"})`, async () => {
    // With a figure that stays, only the pin's union changes: no other input of the memo moves.
    const inputs = { ...start(), figureLeavesPins };
    const f = await fixture(inputs);
    await lowered(f, () => {
      inputs.pin += 3 * M;
    });
    await f.close();
  });

it("follows its owner's figure at the waiter's pin, where the holder's walk is unchanged", async () => {
  const inputs = start();
  const f = await fixture(inputs);
  await lowered(f, () => {
    inputs.figureAtPin += 3 * M;
  });
  await f.close();
});

it("follows the holder's walk", async () => {
  const inputs = start();
  const f = await fixture(inputs);
  await lowered(f, () => {
    inputs.figure += 3 * M;
  });
  await f.close();
});

// The #71 r9 review's N14 witness: two owners' figures change in opposite directions, the walked
// total stays, and only the per-bucket figure comparison (`sameWalk`) tells the walks apart.
it("follows opposite changes in two owners' figures that leave the walked total", async () => {
  const g = new Governor(20 * M);
  const stop = new AbortController();
  const take = (name: string, n: number) =>
    g.admit({ label: name, minimumBytes: n * M, spillable: false });
  const a = await take("account A", 6),
    b = await take("account B", 6),
    finite = await take("finite", 5.5);
  const spaceA: PinSpace = { union: () => 2 * M },
    spaceB: PinSpace = { union: () => 2 * M };
  const setA: PinSet = { space: spaceA },
    setB: PinSet = { space: spaceB };
  let changed = false;
  const first: LentHoldings = {
    grants: [a],
    pins: spaceA,
    retained: (p) => (changed ? 5 : 4) * M - p,
  };
  const second: LentHoldings = {
    grants: [b],
    pins: spaceB,
    retained: (p) => Math.min(4 * M, (changed ? 5 : 6) * M - p),
  };
  const chain = g.openHolderChain("work", "owner");
  const queue = (label: string, need: number, options: object) =>
    g
      .admitGroup({
        label,
        holdsCredit: chain,
        signal: stop.signal,
        grants: [{ label, minimumBytes: need * M, spillable: false }],
        ...options,
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
        },
        () => undefined,
      );
  const h1 = queue("first", 7, { holdings: () => ({ grants: [], lent: first, pins: () => setB }) });
  const h2 = queue("second", 1, { owner: second });
  const own = { grants: [], pins: () => setA };
  try {
    const initial = g.servableNow(own);
    changed = true;
    const next = g.servableNow(own);
    expect([initial / M, next / M]).toEqual([15.5, 15.5]);
  } finally {
    stop.abort();
    await Promise.all([h1, h2]);
    chain.close();
    a.close();
    b.close();
    finite.close();
    expect(g.usedBytes).toBe(0);
  }
});
