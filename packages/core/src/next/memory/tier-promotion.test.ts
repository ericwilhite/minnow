/**
 * #77 r3 review: a statement that keeps credit but queues while maintenance is queued stays in the
 * admissions queue (`#serveStatements`, which promotes it to the session tier, runs only once the
 * maintenance tier is empty). The safety order (`#bank`) takes its tier from its queue, so it is
 * judged after every session member. Yet the drain promotes it before it serves any statement,
 * so in the drain it goes in any order with the session tier.
 *
 * Law: README "Knots" / GOVERNOR-WAIT-POLICY point 5: a request is refused 53200 only when no
 * order the drain can serve gives it room (a knot no finite holder's release can untie), and only
 * a knot's member; `#bank`'s doc: "The tiers are served as the drain serves them".
 *
 * Scenario (cap 20 MiB, reserve 2.5 MiB; every request ordinary, so it must fit 17.5 MiB):
 * - S keeps 2 MiB and asks 12 MiB: promoted to the session tier at once (nothing else queued).
 * - J, writer maintenance, asks 3 MiB; its owner's account O (1 MiB) returns whole once it is served.
 * - K keeps 4 MiB and asks 1 MiB: queued while J waits, so it stays in the admissions queue.
 * - A finite holder F fills the rest; it closes later.
 * Physically, once F closes: J (7 + 3 = 10) is served; K is promoted and served (6 + 1); K's 4 MiB
 * return; S (2 + 12 = 14) is served. Nobody needs refusing.
 */
import { expect, it } from "vitest";
import { Governor, type Grant } from "./governor.js";

const M = 1 << 20;
const tick = () => new Promise<void>((resolve) => setImmediate(resolve));

for (const variant of [
  "K queued behind maintenance",
  "control: K queued after J is served",
] as const)
  it(`a keeper queued behind maintenance is judged as the drain serves it (${variant})`, async () => {
    const g = new Governor(20 * M);
    const chain = g.openHolderChain("writer", "writer");
    const gS = await g.admit({ label: "S keeps", minimumBytes: 2 * M, spillable: false });
    const gK = await g.admit({ label: "K keeps", minimumBytes: 4 * M, spillable: false });
    const O = await g.admit({ label: "O", minimumBytes: 1 * M, spillable: false });
    const F = await g.admit({
      label: "F",
      minimumBytes: g.capBytes - g.reserveBytes - g.usedBytes,
      spillable: false,
    });
    const answers: string[] = [];
    const settle = (name: string, keep: Grant | null) =>
      [
        (grants: readonly Grant[]) => {
          answers.push(`${name} served`);
          for (const x of grants) x.close();
          keep?.close();
        },
        (e: { sqlState?: string; name?: string }) => {
          answers.push(`${name} ${e.sqlState ?? e.name ?? "error"}`);
          keep?.close();
        },
      ] as const;
    const s = g
      .admitGroup({
        label: "S",
        grants: [{ label: "S", minimumBytes: 12 * M, spillable: false }],
        holdings: () => ({ grants: [gS] }),
      })
      .then(...settle("S", gS));
    await tick();
    const queuedS = g.queueLengths;
    const j = g
      .admitGroup({
        label: "J",
        holdsCredit: chain,
        grants: [{ label: "J", minimumBytes: 3 * M, spillable: false }],
        owner: { grants: [O], retained: () => O.held },
        returns: () => [{ grant: O, bytes: O.held }],
      })
      .then(...settle("J", O));
    await tick();
    let k: Promise<void> | null = null;
    const queueK = () =>
      g
        .admitGroup({
          label: "K",
          grants: [{ label: "K", minimumBytes: 1 * M, spillable: false }],
          holdings: () => ({ grants: [gK] }),
        })
        .then(...settle("K", gK));
    if (variant === "K queued behind maintenance") {
      k = queueK();
      await tick();
    }
    const queuedBefore = g.queueLengths;
    const before = [...answers];
    F.close();
    await tick();
    if (k === null) {
      k = queueK();
      await tick();
    }
    await Promise.all([s, j, k]);
    chain.close();
    const report = { queuedS, queuedBefore, before, answers, used: g.usedBytes };
    console.log(JSON.stringify(report));
    expect(g.usedBytes).toBe(0);
    expect(before).toEqual([]);
    expect(answers.filter((a) => !a.endsWith("served"))).toEqual([]);
  });
