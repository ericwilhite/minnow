/**
 * The governor's two shortcuts for a waiting statement's bound (#71 r10 perf), each checked
 * against bounds computed by hand; test builds also walk every statement in full beside them and
 * throw on a difference:
 * - for a statement lending an owner, with no holder queued and no grant named, the bound is read
 *   directly (`Governor.#quietTotals`): what the permanent holdings, the statement's own grants,
 *   its lent owner (its figure less its grants the statement keeps, beside the pin in it) and a
 *   pin in no owner keep;
 * - statements lending one owner share one walk per pass, apart from statements lending none.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; memory/README.md "Execution admission"; `LentHoldings`): the
 * bound is `cap − reserve` less what stays held while the statement waits, each grant counted once.
 */
import { expect, it } from "vitest";
import { Governor, type LentHoldings, type PinSet, type PinSpace } from "./governor.js";

const M = 1 << 20;
/** 20 MiB less the reserve. */
const ORDINARY = 17.5 * M;

async function setup() {
  const g = new Governor(20 * M);
  const account = await g.admit({ label: "owner account", minimumBytes: 6 * M, spillable: false });
  const own = await g.admit({ label: "statement's own", minimumBytes: M, spillable: false });
  const space: PinSpace = { union: () => 2 * M };
  const owner: LentHoldings = { grants: [account], pins: space, retained: () => 4 * M };
  return { g, account, own, space, owner, close: () => (account.close(), own.close()) };
}

it("counts the lent owner's figure beside the statement's own grant", async () => {
  const s = await setup();
  expect(s.g.servableNow({ grants: [s.own], lent: s.owner })).toBe(ORDINARY - M - 4 * M);
  s.close();
});

it("leaves the lent owner's grants the statement keeps out of its figure", async () => {
  // The statement keeps the owner's 6 MiB account itself: the figure (4 MiB) lies inside it.
  const s = await setup();
  expect(s.g.servableNow({ grants: [s.own, s.account], lent: s.owner })).toBe(ORDINARY - M - 6 * M);
  s.close();
});

it("counts a pin in the lent owner's space beside its figure", async () => {
  const s = await setup();
  const pin: PinSet = { space: s.space };
  expect(s.g.servableNow({ grants: [s.own], lent: s.owner, pins: () => pin })).toBe(
    ORDINARY - M - 4 * M - 2 * M,
  );
  s.close();
});

it("counts a pin in another space whole, and without a lent owner", async () => {
  const s = await setup();
  const pin: PinSet = { space: { union: () => 3 * M } };
  expect(s.g.servableNow({ grants: [s.own], lent: s.owner, pins: () => pin })).toBe(
    ORDINARY - M - 4 * M - 3 * M,
  );
  expect(s.g.servableNow({ grants: [s.own], pins: () => pin })).toBe(ORDINARY - M - 3 * M);
  s.close();
});

it("gives statements lending an owner and statements lending none their own walks", async () => {
  // Queued together behind the owner's work, in one drain pass: the one lending the owner is read
  // first. Lent, the owner's 2 MiB figure stays while it waits; lending nothing, it stays only
  // while the owner's job queues, so the other may ask everything beside nothing kept.
  const g = new Governor(20 * M);
  const account = await g.admit({ label: "owner account", minimumBytes: 2 * M, spillable: false });
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const owner: LentHoldings = { grants: [account], retained: () => account.held };
  const chain = g.openHolderChain("writer", "writer");
  const served = (grants: ReadonlyArray<{ close(): void }>) => {
    for (const grant of grants) grant.close();
    return "served";
  };
  const refused = (error: unknown) =>
    (error as { sqlState?: string }).sqlState ?? (error as Error).message;
  const work = g
    .admitGroup({
      label: "owner work",
      holdsCredit: chain,
      owner,
      grants: [{ label: "growth", minimumBytes: 2 * M, spillable: false }],
    })
    .then((grants) => {
      served(grants);
      account.close();
      return "served";
    }, refused);
  const lent = g
    .admitGroup({
      label: "lending the owner",
      grants: [{ label: "step", minimumBytes: M, spillable: false }],
      holdings: () => ({ grants: [], lent: owner }),
    })
    .then(served, refused);
  const alone = g
    .admitGroup({
      label: "lending none",
      grants: [{ label: "step", minimumBytes: 16 * M, spillable: false }],
      holdings: () => ({ grants: [] }),
    })
    .then(served, refused);
  expect(g.servableNow({ grants: [], lent: owner })).toBe(ORDINARY - 2 * M);
  // R* (memory/README.md "Admission order (R*)"): the statement lending the owner keeps credit,
  // so the drain promotes it and serves it before a statement that keeps nothing; the safety order
  // judges it so too (#77 r3 review finding 1: judged after this one, it held the owner's figure
  // beside it, ORDINARY − 2 MiB). Once it is served, nothing it keeps is in the way.
  expect(g.servableNow({ grants: [] })).toBe(ORDINARY);
  finite.close();
  expect(await Promise.all([work, lent, alone])).toEqual(["served", "served", "served"]);
  chain.close();
  expect(g.usedBytes).toBe(0);
});
