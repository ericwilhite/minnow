/**
 * #77 r4 review: the knot cache reads an owner's placement (`retainedIn`) at 0 and at the full
 * pins only, as it reads the figure. For the figure that is enough by contract (`retained`: "either
 * constant or max(0, A − pinned)"). `retainedIn` states no shape in `pinned`, only that its amounts
 * sum to the figure; the order reads placements at the pins in between, as members leave.
 *
 * History (cap 40 U, U = 0.5 MiB, reserve 5 U; a finite fill, so nothing fits physically):
 * - W: wAcct 10 U (its two pinned regions, 2 U each, lie there; 2 U J returns; 2 U W may keep or
 *   not) and X 4 U. Figure F(p) = max(0, 9 − p). Placement A: X holds 3 at every p, wAcct the
 *   rest. Placement B: X holds 3 at p = 0 and p = 4, 1 at p = 2, wAcct the rest. Both are
 *   physically possible (every amount plus the pins in its grant fits the grant, before and after
 *   J's return) and sum to the figure (test builds check that): under B, at p = 2, two bytes of X
 *   become finite and wAcct's last two stay.
 * - J: W's queued work, 10 U, returns 2 U of wAcct.
 * - S1 keeps G1 (4 U), pins region r1, lends W, asks 22 U.
 * - S2 keeps X, pins region r2, lends W, asks 26 U.
 * - Under A: J (14 + 10), S1 (12 + 22 = 34), then S2 (X 4 + pin 2 + W 7 − 3 − 2 = 8; 8 + 26 = 34):
 *   no knot. Not everyone fits at once and nobody may go first: the key decides (a miss).
 * - The placement turns to B: the values at p = 0 and p = 4, every grant, pin, version: the same.
 * - Three unrelated drains (1 U each). Under B, after J and S1: W beside X is 7 − 1 − 2 = 4, so
 *   S2 needs 10 + 26 = 36 > 35: it can never be served. Refused 53200 at once (alone a knot).
 * - "control": B from the start (S2 refused when it queues).
 * (What happens after the finite fill releases depends on when W lets its finite bytes go, which
 * this owner does not model; the law is about the answer at once.)
 */
import { expect, it } from "vitest";
import { Governor, type Grant, type LentHoldings, type PinSet, type PinSpace } from "./governor.js";

interface RegionSet extends PinSet {
  readonly r: readonly number[];
}

const M = 1 << 20;
const U = M / 2;
const turns = async (n = 6) => {
  for (let i = 0; i < n; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};

for (const mode of ["change", "control"] as const)
  it(`a placement that changes only between 0 and the full pins refuses the knot it makes (${mode})`, async () => {
    const g = new Governor(40 * U);
    Governor.knotCacheStats = { hits: 0, misses: 0, fits: 0, rejudged: 0 };
    const take = (label: string, units: number) =>
      g.admit({ label, minimumBytes: units * U, spillable: false });
    const wAcct = await take("W account", 10),
      x = await take("X", 4),
      g1 = await take("G1", 4);
    let returning = 0,
      finitePart = 2 * U;
    let policy: "A" | "B" = mode === "control" ? "B" : "A";
    const inX = (p: number) => (policy === "B" && p > 0 && p < 4 * U ? 1 * U : 3 * U);
    // The contract's exact form, max(0, A − p), A = 9 U.
    const figure = (p: number) =>
      Math.max(0, wAcct.held - finitePart - 2 * U - returning + 3 * U - p);
    // Each set pins the 2 U regions it names; a union keeps each region once.
    const space: PinSpace = {
      union: (sets) => 2 * U * new Set(sets.flatMap((s) => (s as RegionSet).r)).size,
      version: () => 1,
    };
    const W: LentHoldings = {
      pins: space,
      grants: [wAcct, x],
      retained: figure,
      retainedIn: (grant, p) => (grant === x ? inX(p) : grant === wAcct ? figure(p) - inX(p) : 0),
    };
    const set1 = { space, r: [1] },
      set2 = { space, r: [2] };
    const finite = await take("finite", 35 - 18);
    const [reserveFill] = await g.admitGroup({
      label: "finite reserve",
      includesProgress: true,
      grants: [{ label: "f", minimumBytes: 40 * U - g.usedBytes, spillable: false }],
    });
    const chain = g.openHolderChain("writer", "writer");
    const stop = new AbortController();
    const out: Record<string, string> = { J: "pending", S1: "pending", S2: "pending" };
    const settle = (name: string, p: Promise<readonly Grant[] | Grant>) =>
      p.then(
        (y) => {
          out[name] = "served";
          for (const z of Array.isArray(y) ? y : [y]) (z as Grant).close();
          if (name === "J") {
            wAcct.release(returning);
            returning = 0;
          }
          if (name === "S1") g1.close();
        },
        (error: unknown) => {
          const e = error as { sqlState?: string; name?: string };
          out[name] = e.sqlState ?? e.name ?? "error";
        },
      );
    const waits = [
      settle(
        "J",
        g.admitGroup({
          label: "J",
          holdsCredit: chain,
          signal: stop.signal,
          owner: W,
          returns: () => [{ grant: wAcct, bytes: finitePart }],
          onLeave: () => {
            returning = finitePart;
            finitePart = 0;
          },
          grants: [{ label: "J", minimumBytes: 10 * U, spillable: false }],
        }),
      ),
    ];
    await turns();
    waits.push(
      settle(
        "S1",
        g.admit({
          label: "S1",
          minimumBytes: 22 * U,
          spillable: false,
          signal: stop.signal,
          holdings: () => ({ grants: [g1], lent: W, pins: () => set1 }),
        }),
      ),
    );
    await turns();
    waits.push(
      settle(
        "S2",
        g.admit({
          label: "S2",
          minimumBytes: 26 * U,
          spillable: false,
          signal: stop.signal,
          holdings: () => ({ grants: [x], lent: W, pins: () => set2 }),
        }),
      ),
    );
    await turns();
    const before = { S2: out.S2, stats: { ...Governor.knotCacheStats } };
    policy = "B";
    let threw: string | null = null;
    for (let k = 0; k < 3; k++) {
      try {
        finite.release(U);
      } catch (error) {
        threw = (error as Error).name;
      }
      await turns();
    }
    const atOnce = { S2: out.S2, stats: { ...Governor.knotCacheStats }, threw };
    Governor.knotCacheStats = null;
    stop.abort(new Error("cleanup"));
    await Promise.all(waits);
    finite.close();
    reserveFill?.close();
    for (const y of [wAcct, x, g1]) y.close();
    chain.close();
    expect(g.usedBytes).toBe(0);
    if (mode === "control") expect(before.S2).toBe("53200");
    else {
      expect(before.S2).toBe("pending");
      expect(atOnce.threw).toBe(null);
      expect(atOnce.S2).toBe("53200");
    }
  });
