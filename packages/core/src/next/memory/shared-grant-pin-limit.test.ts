/**
 * A declared limit (lead ruling 2026-11-30, #71 r9 review P2): a waiting statement that keeps an
 * owner's whole account and an identity pin whose bytes lie inside that account counts the pin
 * again, beside the account. FIFO could serve it, so it is refused early (53200), typed; it is
 * never admitted past the cap.
 *
 * Why it stays: an owner reports a pin space and its accounts, not which account holds which pinned
 * bytes, and the engine's pins are not all inside the writer's accounts (a reader hold can keep a
 * grant of its own: write/statement-view-pins.test.ts), so capping a pin at an account could count
 * too little. Per-account pin reports by owners belong to R* PR 4 (read funding). This test pins
 * the refusal and its type: a change that serves the reader (the limit lifted) or refuses it
 * untyped fails here.
 */
import { expect, it } from "vitest";
import { Governor, type LentHoldings, type PinSet, type PinSpace } from "./governor.js";

const M = 1 << 20;

it("refuses, typed, a reader keeping an owner's account and a pin inside it (a declared limit)", async () => {
  const g = new Governor(20 * M);
  const chain = g.openHolderChain("writer", "writer");
  const account = await g.admit({ label: "owner", minimumBytes: 6 * M, spillable: false });
  const finite = await g.admit({ label: "finite", minimumBytes: 11.5 * M, spillable: false });
  const space: PinSpace = { union: () => 2 * M };
  const owner: LentHoldings = {
    grants: [account],
    pins: space,
    retained: (p) => Math.max(0, account.held - p),
  };
  const work = g
    .admitGroup({
      label: "owner work",
      holdsCredit: chain,
      owner,
      grants: [{ label: "growth", minimumBytes: 10 * M, spillable: false }],
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (error: unknown) => error,
    );
  const own = { grants: [account], pins: (): PinSet => ({ space }) };
  const read = g
    .admit({ label: "reader", minimumBytes: 10 * M, spillable: false, holdings: () => own })
    .then(
      (grant) => {
        grant.close();
        return "served";
      },
      (error: unknown) => error,
    );
  finite.close();
  const [worked, refused] = await Promise.all([work, read]);
  expect(worked).toBe("served");
  // FIFO serves it in 17.5 MiB (6 + 10 once the owner's work ends); the pin counted again beside
  // the account leaves 9.5 MiB.
  expect(refused).toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200" });
  account.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
});
