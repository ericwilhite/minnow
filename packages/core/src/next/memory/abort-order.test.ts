/**
 * An admission whose signal aborts is withdrawn while it is still queued, even when an earlier
 * listener of that signal releases memory and its drain would serve it (#71 r9 review P2, "an
 * earlier listener can serve a queued request after its signal has aborted").
 *
 * Law (lead ruling 2026-11-30, memory/README.md "Cancellation ends a reopen wait"; `waitOnly`):
 * cancellation ends a wait, never an admission that fits: one that fits when it is made is served
 * even with its signal already aborted, one served before the abort is kept, and one still queued
 * when the abort arrives is withdrawn with the caller's reason. The governor checks the signal at
 * the moment it would serve, so the order of the signal's listeners does not matter.
 */
import { expect, it } from "vitest";
import { Governor, waitOnly, type Grant } from "./governor.js";

const ORDERS = [
  "already aborted, fits",
  "served before the abort",
  "queued at the abort",
  "an earlier listener releases",
] as const;

for (const grouped of [false, true])
  for (const order of ORDERS)
    it(`${grouped ? "a group" : "one admission"}: ${order}`, async () => {
      const governor = new Governor(20 << 20);
      const stop = new AbortController();
      const reason = new Error("withdraw the pending reopen");
      const part = { label: "part", minimumBytes: 2 << 20, spillable: false };
      const held = await governor.admit({ ...part, minimumBytes: 17 << 20 });
      if (order === "already aborted, fits") {
        held.close();
        stop.abort(reason);
      }
      if (order === "an earlier listener releases")
        stop.signal.addEventListener("abort", () => {
          held.close();
        });
      const pending: Promise<readonly Grant[]> = grouped
        ? governor.admitGroup({ label: "reopen", grants: [part], ...waitOnly(stop.signal) })
        : governor.admit({ ...part, ...waitOnly(stop.signal) }).then((grant) => [grant]);
      if (order === "served before the abort") held.close();
      stop.abort(reason);
      held.close();
      const answer = await pending.then(
        (grants) => {
          for (const grant of grants) grant.close();
          return "served";
        },
        (error: unknown) => error,
      );
      expect(governor.usedBytes).toBe(0);
      expect(answer).toBe(
        order === "already aborted, fits" || order === "served before the abort"
          ? "served"
          : reason,
      );
    });
