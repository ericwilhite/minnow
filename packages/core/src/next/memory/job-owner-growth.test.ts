/**
 * While an owner's own work waits as holder growth, the owner's accounts cannot gain ordinary
 * memory, so the job never comes to need more than it could ever get (#77 r3 review, for #71: in
 * the review's oracle an owner account grew while its own job waited until the job could never
 * fit, and the governor refuses no job).
 *
 * Law (memory/README.md "Holder inventory"; the holder-growth contract): growth of any grant is
 * refused while anything is queued (`Governor.grow`, so `Grant.tryGrow`), a new admission queues
 * behind the holder (FIFO: holder growth first), and a loan comes from the reserve, which a job's
 * ordinary room does not count. The engine moves credit into the writer's accounts only from its
 * other accounts (no change to what they hold together) or from credit the job itself was admitted
 * with (write/credits.ts), so these are the only routes, each closed here.
 */
import { expect, it } from "vitest";
import { Governor, type Grant, type LentHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

it("keeps an owner's accounts from growing while its own job waits", async () => {
  const g = new Governor(20 * M),
    chain = g.openHolderChain("writer", "writer");
  const W = await g.admit({ label: "writer account", minimumBytes: 8 * M, spillable: false });
  const finite = await g.admit({
    label: "finite",
    minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
    spillable: false,
  });
  const owner: LentHoldings = { grants: [W], retained: () => W.held };
  // The writer's own work: 9 MiB beside its 8 MiB account fits once the finite holder goes.
  let job = "pending";
  const growth = g
    .admitGroup({
      label: "flush growth",
      holdsCredit: chain,
      owner,
      returns: () => [],
      grants: [{ label: "step", minimumBytes: 9 * M, spillable: false }],
    })
    .then(
      (grants) => {
        job = "served";
        return grants;
      },
      (error: unknown) => {
        job = String((error as { sqlState?: string }).sqlState ?? error);
        return [] as Grant[];
      },
    );
  await turn();
  expect(job).toBe("pending");
  // Growth of the owner's account is refused while its job waits.
  expect(W.tryGrow(M)).toBe(false);
  // A new grant for the owner queues behind its job.
  let added = "pending";
  const more = g.admit({ label: "new writer account", minimumBytes: M, spillable: false }).then(
    (grant) => {
      added = "served";
      return grant;
    },
    () => null,
  );
  await turn();
  expect(added).toBe("pending");
  // A reserve loan adds to what is held and what is loaned alike: the job's ordinary room stays.
  const room = g.capBytes - g.reserveBytes - (g.usedBytes - g.loanedBytes);
  const loan = await W.borrow(M);
  expect(g.capBytes - g.reserveBytes - (g.usedBytes - g.loanedBytes)).toBe(room);
  loan.repay();
  // The finite holder ends: the job is served first, then the new account.
  finite.close();
  for (let i = 0; i < 8; i++) await turn();
  expect(job).toBe("served");
  for (const grant of await growth) grant.close();
  for (let i = 0; i < 8; i++) await turn();
  expect(added).toBe("served");
  (await more)?.close();
  W.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});
