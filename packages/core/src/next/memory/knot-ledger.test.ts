/**
 * The knot check's per-member reuse (`KnotLedger`, #77 r4): a member's part is read into the
 * totals again only when its inputs change, and every input that changes what it keeps is one of
 * them. Two waiting statements fit beside each other until one member's inputs change (its kept
 * grant, its pin set, its pin space's version, its retained input); then neither can finish while
 * the other keeps what it keeps: a knot, and its youngest is refused with 53200.
 *
 * Law (memory/README.md "Knots"; GOVERNOR-WAIT-POLICY point 5): a knot is broken by refusing its
 * youngest member, never left waiting. A ledger that kept the member's old part would see no knot:
 * test builds compare the ledger's state with the order's own and throw `StaleKnotLedgerError`; in
 * production the knot would stand.
 */
import { expect, it } from "vitest";
import {
  Governor,
  type Grant,
  type PinSet,
  type PinSpace,
  type WaitingHoldings,
} from "./governor.js";

const M = 1 << 20;
const turn = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const change of ["grant", "pin set", "space version", "retained input"] as const)
  it(`refuses a knot formed by a change in one member's ${change}`, async () => {
    const g = new Governor(20 * M);
    const g1 = await g.admit({ label: "S1 keeps", minimumBytes: 2 * M, spillable: false });
    const g2 = await g.admit({ label: "S2 keeps", minimumBytes: 2 * M, spillable: false });
    const big = await g.admit({ label: "big", minimumBytes: 10 * M, spillable: false });
    const finite = await g.admit({
      label: "finite",
      minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
      spillable: false,
    });
    let version = 0;
    let large = false;
    const space: PinSpace = {
      union: (sets) => (sets.some((set) => set === bigSet) || large ? 10 * M : 0),
      version: () => version,
    };
    const smallSet: PinSet = { space };
    const bigSet: PinSet = { space };
    // S2's holdings before and after the change.
    let changed = false;
    const s2 = (): WaitingHoldings => {
      if (!changed) return { grants: [g2], pins: () => smallSet };
      switch (change) {
        case "grant":
          return { grants: [g2, big], pins: () => smallSet };
        case "pin set":
          return { grants: [g2], pins: () => bigSet };
        case "space version":
          return { grants: [g2], pins: () => smallSet };
        case "retained input":
          // Only the retained input changes: the same grant and pin set.
          return { grants: [g2], pins: () => smallSet, retainedInput: () => 10 * M };
      }
    };
    const stop = new AbortController();
    const step = (label: string, holdings: () => WaitingHoldings) =>
      g
        .admitGroup({
          label,
          signal: stop.signal,
          grants: [{ label, minimumBytes: 7 * M, spillable: false }],
          holdings,
        })
        .then(
          (grants: readonly Grant[]) => {
            for (const grant of grants) grant.close();
            return "served";
          },
          (error: unknown) => String((error as { sqlState?: string }).sqlState ?? error),
        );
    const s1 = step("S1", () => ({ grants: [g1] }));
    const s2Step = step("S2", s2);
    await turn();
    // Beside each other: 2 + 2 + 7 ≤ 17.5 for either. Drained again: the ledger keeps both parts.
    g.give(0);
    g.give(0);
    let first: string | null = null;
    void s2Step.then((answer) => (first ??= answer));
    await turn();
    expect(first, "both wait").toBeNull();
    // S2 now keeps 10 MiB more: each needs 2 + 2 + 10 + 7 > 17.5 while the other keeps its part.
    changed = true;
    if (change === "space version") {
      large = true;
      version += 1;
    }
    g.give(0);
    expect(await s2Step, "the youngest member of the knot").toBe("53200");
    stop.abort(new Error("cleanup"));
    expect(await s1).not.toBe("53200");
    finite.close();
    for (const grant of [g1, g2, big]) grant.close();
    expect(g.usedBytes).toBe(0);
  });
