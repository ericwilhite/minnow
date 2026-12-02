/**
 * An owner's grant list is read once a pass, guarded, in the safety order too (#71 r11 review P3,
 * in R*): read again, unguarded, a throw escaped through an unrelated release.
 *
 * Law (the callback-fault contract, `GovernorCallbackError`; `LentHoldings.grants` may be computed
 * when read): a callback that throws refuses its own request, typed, and never escapes through
 * another caller's release. R* reads an owner's list where it first meets the owner, guarded
 * (`guardedHoldings` for a waiting statement's lent owner, `#ownerOf` for a queued job's, the
 * all-fit check), and every later reader in the pass (the order's state, the ledger, `ownerKey`,
 * the knot check's inputs) sees that list (`OwnerAsRead`). So whichever read is the first to
 * throw, the release returns, and the request that reported the owner is refused XX000 or waits.
 */
import { expect, it } from "vitest";
import { Governor, type Grant, type LentHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const answerOf = (error: unknown) => {
  const { sqlState, message } = error as { sqlState?: string; message?: string };
  return sqlState ?? message ?? String(error);
};

for (const who of ["a queued job's owner", "a waiting statement's lent owner"] as const)
  for (let from = 1; from <= 6; from++)
    it(`never lets ${who}'s grant list escape through a release (throwing from read ${String(from)})`, async () => {
      const g = new Governor(20 * M),
        stop = new AbortController(),
        chain = g.openHolderChain("worker", "owner");
      const account = await g.admit({ label: "owner account", minimumBytes: M, spillable: false });
      const finite = await g.admit({
        label: "finite",
        minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
        spillable: false,
      });
      let reads = 0,
        armed = false;
      const owner: LentHoldings = {
        get grants(): readonly Grant[] {
          if (armed && ++reads >= from) throw new Error("holder list inaccessible");
          return [account];
        },
        retained: () => 0,
      };
      let state = "pending";
      const settle = (done: Promise<unknown>) =>
        done.then(
          () => {
            state = "served";
          },
          (error: unknown) => {
            state = answerOf(error);
          },
        );
      const reporter =
        who === "a queued job's owner"
          ? settle(
              g
                .admitGroup({
                  label: "queued owner growth",
                  holdsCredit: chain,
                  owner,
                  signal: stop.signal,
                  grants: [{ label: "part", minimumBytes: 2 * M, spillable: false }],
                })
                .then((grants) => {
                  for (const grant of grants) grant.close();
                }),
            )
          : settle(
              g
                .admit({
                  label: "statement lending the owner",
                  minimumBytes: 2 * M,
                  spillable: false,
                  signal: stop.signal,
                  holdings: () => ({ grants: [], lent: owner }),
                })
                .then((grant) => {
                  grant.close();
                }),
            );
      // A bystander whose bound the order judges beside the owner.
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
      await Promise.all([reporter, other]);
      finite.close();
      account.close();
      chain.close();
      expect(g.usedBytes).toBe(0);
      expect(escaped).toBeUndefined();
      expect(["pending", "XX000"]).toContain(observed);
    });
