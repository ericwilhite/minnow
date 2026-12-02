/**
 * The knot check's cache is checked mechanically in test builds (`VERIFY_KNOT_CACHE`, set for
 * every suite by vitest.config.ts): every hit also runs the whole safety order and throws
 * `KnotCacheInvariantError` if the order finds a knot the cache skipped. A wrong cached "no knot"
 * would be a stall, so the cache's argument ("an owner's figure changes with its grants or queued
 * work") is not trusted: this test builds the case it does not cover.
 *
 * The blind spot: the cache reads an owner's figure at the pins in it and at 0. As members leave
 * the order reads it at the pins left, values the cache never reads. Here an owner's figure
 * changes only at such a value (the pin left once S1 has left), with nothing else changing: the
 * cache's inputs are equal, the order now finds S2 blocked, and the check must throw.
 *
 * Law: memory/README.md "Knots" (a knot is broken by refusing its youngest member, never left
 * waiting), which a skipped knot would break.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, KnotCacheInvariantError, type LentHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
afterEach(() => {
  Governor.stallAfterMs = null;
});

it("throws when a cache hit skips a knot the order finds (a figure changed at an unread pin)", async () => {
  expect(process.env.MINNOW_VERIFY_KNOT_CACHE).toBe("1");
  // Within `LentHoldings.retained`'s contract (never more than its grants hold: test builds throw
  // `OwnerFigureContractError` otherwise, #71 r10): a 30 MiB account at a 40 MiB cap.
  const g = new Governor(40 * M);
  const chain = g.openHolderChain("writer", "writer");
  chain.transactionOpen = true;
  const w = await g.admit({ label: "writer", minimumBytes: 30 * M, spillable: false });
  // The finite holder takes the rest of the ordinary room, so nothing is served now.
  const f = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  // The owner's figure: what it holds beyond the pins in it. With the knob on, at the pin S2
  // alone keeps (2 MiB, read only once S1 has left), it says it keeps its whole account.
  let knob = false;
  const owner: LentHoldings = {
    grants: [w],
    retained: (pins) => (knob && pins === 2 * M ? w.held : Math.max(0, w.held - pins)),
  };
  const stop = new AbortController();
  const holder = (label: string, pin: number, step: number) =>
    g
      .admitGroup({
        label,
        grants: [{ label, minimumBytes: step, spillable: false }],
        holdsCredit: chain,
        signal: stop.signal,
        holdings: () => ({ grants: [], lent: owner, pinned: () => pin }),
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          return "served";
        },
        (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
      );
  const s1 = holder("S1", M, 2 * M);
  const s2 = holder("S2", 2 * M, 4 * M);
  await turn();
  // No knot: S1 leaves (3 + 27 + 2 = 32), then S2 (2 + 28 + 4 = 34). The cache keeps these
  // inputs.
  g.give(0);
  // Only the figure at the unread pin changes: after S1 leaves, S2 needs 2 + 30 + 4 > 35.
  knob = true;
  expect(() => {
    g.give(0);
  }).toThrow(KnotCacheInvariantError);
  knob = false;
  stop.abort(new Error("cleanup"));
  await Promise.all([s1, s2]);
  f.close();
  w.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});

/**
 * The control: the same figure from the start, nothing cached. It breaks `LentHoldings.retained`'s
 * contract (pins plus figure grow as a pin leaves: 1 + 2 + 27 = 30, then 2 + 30 = 32), which the
 * order's own shortcuts rely on (a sweep judged against its opening state, the all-fit stop). Test
 * builds read the order eagerly beside them and throw rather than skip the knot; production
 * relies on the contract (the engine's writer figure keeps it).
 */
it("a figure that breaks the contract is caught in test builds, never a skipped knot (the control)", async () => {
  const g = new Governor(40 * M);
  const chain = g.openHolderChain("writer", "writer");
  chain.transactionOpen = true;
  const w = await g.admit({ label: "writer", minimumBytes: 30 * M, spillable: false });
  const f = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const owner: LentHoldings = {
    grants: [w],
    retained: (pins) => (pins === 2 * M ? w.held : Math.max(0, w.held - pins)),
  };
  const stop = new AbortController();
  const holder = (label: string, pin: number, step: number) =>
    g
      .admitGroup({
        label,
        grants: [{ label, minimumBytes: step, spillable: false }],
        holdsCredit: chain,
        signal: stop.signal,
        holdings: () => ({ grants: [], lent: owner, pinned: () => pin }),
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          return "served";
        },
        (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
      );
  const s1 = holder("S1", M, 2 * M);
  const s2 = holder("S2", 2 * M, 4 * M);
  await turn();
  // S2 can never finish beside the owner's figure once S1 leaves: the order read eagerly finds
  // the knot the shortcuts skip, and the check throws.
  expect(() => {
    g.give(0);
  }).toThrow(KnotCacheInvariantError);
  stop.abort(new Error("cleanup"));
  await Promise.all([s1, s2]);
  f.close();
  w.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});
