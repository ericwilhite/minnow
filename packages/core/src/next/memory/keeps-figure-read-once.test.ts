/**
 * A lent owner's figure must not be read a second time, unguarded, by `#keeps`.
 *
 * Law (the callback-fault contract, `GovernorCallbackError`: a callback that throws refuses its own
 * request, typed, and never escapes through another caller's release; owner-read-once.test.ts's
 * own law, for the figure instead of the grant list; `servableNow`: "No side effects: a throwing
 * callback counts as naming nothing").
 *
 * `guardedHoldings` reads the lent owner's figure once, guarded. `#keeps` (whether a statement
 * keeps credit) reads it again, unguarded: in `#members` (since c37bd9f3, for every admissions
 * request, on every knot check and every `servableNow`) and in `#serveStatements` (before).
 * A statement that keeps nothing but its lent owner reaches that read.
 */
import { expect, it } from "vitest";
import { Governor, type Grant, type LentHoldings } from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));
const answerOf = (error: unknown) => {
  const { sqlState, message } = error as { sqlState?: string; message?: string };
  return sqlState ?? message ?? String(error);
};

for (const path of [
  "holder queued (#members)",
  "no holder (#serveStatements)",
  "servableNow (#members)",
] as const)
  for (let from = 1; from <= 4; from++)
    it(`never lets a lent owner's figure escape (${path}, throwing from read ${String(from)})`, async () => {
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
        grants: [account] as readonly Grant[],
        retained: () => {
          if (armed && ++reads >= from) throw new Error("figure inaccessible");
          return 0;
        },
      };
      let state = "pending";
      const holder =
        path === "no holder (#serveStatements)"
          ? Promise.resolve()
          : g
              .admitGroup({
                label: "queued holder",
                holdsCredit: chain,
                owner: { grants: [], retained: () => 0 },
                returns: () => [],
                signal: stop.signal,
                grants: [{ label: "part", minimumBytes: 4 * M, spillable: false }],
              })
              .then(
                (grants) => grants.forEach((x) => x.close()),
                () => undefined,
              );
      const reporter = g
        .admit({
          label: "statement lending the owner",
          minimumBytes: 2 * M,
          spillable: false,
          signal: stop.signal,
          holdings: () => ({ grants: [], lent: owner }),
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
      armed = true;
      let escaped: unknown;
      try {
        if (path === "servableNow (#members)") g.servableNow({ grants: [] });
        else finite.release(1);
      } catch (error) {
        escaped = error;
      }
      await turn();
      const observed = state;
      armed = false;
      stop.abort();
      await Promise.all([reporter, holder]);
      finite.close();
      account.close();
      chain.close();
      expect(g.usedBytes).toBe(0);
      expect(escaped).toBeUndefined();
      expect(["pending", "XX000"]).toContain(observed);
    });
