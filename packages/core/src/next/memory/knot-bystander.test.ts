/**
 * Who a knot's refusal may take (#77 review P1): only a member of the knot, never a bystander.
 *
 * Law (GOVERNOR-WAIT-POLICY point 5, memory/README.md "Admission order (R*)"): a request is
 * refused (53200) once it could never be served beside what waiting statements keep. A knot is a
 * set of waiting statements each of which needs credit another keeps; its youngest member is
 * refused. A member is in a knot when it cannot be served even with every other blocked member's
 * credit returned, or when its removal lets another member proceed. A request that waits only
 * behind a knot (a lower tier, or a member's credit that a finite transaction returns) waits.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, type WaitingHoldings } from "./governor.js";

const MiB = 1 << 20;
const CAP = 20 * MiB;
const turn = () => new Promise<"pending">((r) => setImmediate(() => r("pending")));
const settled = <T>(p: Promise<T>) => Promise.race([p, turn()]);
const failure = (e: unknown) =>
  (e as { sqlState?: string }).sqlState ?? (e instanceof Error ? e.message : String(e));
const take = (g: Governor, label: string, bytes: number, spillable = false) =>
  g.admit({ label, minimumBytes: bytes, spillable });

function request(
  g: Governor,
  label: string,
  bytes: number,
  holdings: (() => WaitingHoldings) | null,
  progress = true,
): Promise<string> {
  return g
    .admitGroup({
      label,
      grants: [{ label, minimumBytes: bytes, spillable: false }],
      ...(holdings === null ? {} : { holdings }),
      ...(progress ? { includesProgress: true } : {}),
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
      return "served";
    }, failure);
}

afterEach(() => {
  Governor.stallAfterMs = null;
});

it("a keep-nothing admission younger than a statement that becomes unservable is not refused", async () => {
  // S keeps 6 MiB and asks 9; a finite holder F keeps 8: S waits for F.
  // A keeps nothing (an autocommit read's preparation: holdings with no credit yet) and asks 2.
  // Then S's snapshot comes to pin 6 MiB (a drop it is older than): 6 + 6 + 9 > 20, S can never
  // be served: S alone is refused (point 5). A fits beside S's keeps (6 + 6 + 2 <= 20): served.
  const g = new Governor(CAP);
  const keep = await take(g, "S keeps", 6 * MiB);
  const finite = await take(g, "F", 8 * MiB);
  const dropped = await take(g, "dropped rows", 0);
  let pinned = 0;
  const s = request(g, "S asks", 9 * MiB, () => ({ grants: [keep], pinned: () => pinned }));
  expect(await settled(s)).toBe("pending");
  const a = request(g, "A asks", 2 * MiB, () => ({ grants: [] }));
  expect(await settled(a)).toBe("pending");
  // A drop: its rows move to S's pin; the hold wakes the queue (release(0)).
  pinned = 6 * MiB;
  finite.release(0);
  const sAnswer = await settled(s);
  const aAnswer = await settled(a);
  expect(sAnswer, "S can never be served beside what it keeps").toBe("53200");
  expect(aAnswer, "A fits beside what is held now: served, never refused").toBe("served");
  finite.close();
  expect(await a, "A keeps nothing and fits: it is not part of any knot").toBe("served");
  keep.close();
  dropped.close();
  expect(g.usedBytes).toBe(0);
});

it("a keep-nothing admission younger than a two-statement knot formed by a pin change", async () => {
  // S1 keeps 6, asks 8; S2 keeps 4, asks 8; F keeps 4. Each waits for F. A (keeps nothing) asks 2.
  // Then S2's pin grows to 3 (7 kept): each needs the other's credit (6 + 7 + 8 = 21 > 20), and
  // each fits alone. The knot is S1 and S2; its youngest, S2, is refused. A waits for neither.
  const g = new Governor(CAP);
  const k1 = await take(g, "S1 keeps", 6 * MiB);
  const k2 = await take(g, "S2 keeps", 4 * MiB);
  const finite = await take(g, "F", 4 * MiB);
  let pinned2 = 0;
  const s1 = request(g, "S1 asks", 8 * MiB, () => ({ grants: [k1] }));
  const s2 = request(g, "S2 asks", 8 * MiB, () => ({ grants: [k2], pinned: () => pinned2 }));
  expect(await settled(s1)).toBe("pending");
  expect(await settled(s2)).toBe("pending");
  const a = request(g, "A asks", 2 * MiB, () => ({ grants: [] }));
  expect(await settled(a)).toBe("pending");
  pinned2 = 3 * MiB;
  finite.release(0);
  const answers = { s1: await settled(s1), s2: await settled(s2), a: await settled(a) };
  expect(answers, "only the knot's youngest is refused").toEqual({
    s1: "pending",
    s2: "53200",
    a: "pending",
  });
  finite.close();
  k1.close();
  k2.close();
  await Promise.all([s1, s2, a]);
  expect(g.usedBytes).toBe(0);
});

it("a younger statement that keeps credit and waits only for a knot member's credit is not refused", async () => {
  // S keeps 6 and asks 9; C keeps 1 (its prepared recipe) and asks 9; F keeps 5. Both wait for F.
  // S's pin grows to 6: S can never be served (6 + 6 + 9 > 20): refused. C waits for S's credit
  // (1 + 12 + 9 > 20), which S's transaction returns when it ends (a finite holder once S is
  // refused): C waits, it is never refused (it alone, 1 + 9, fits).
  const g = new Governor(CAP);
  const keep = await take(g, "S keeps", 6 * MiB);
  const recipe = await take(g, "C recipe", MiB);
  const finite = await take(g, "F", 5 * MiB);
  let pinned = 0;
  const s = request(g, "S asks", 9 * MiB, () => ({ grants: [keep], pinned: () => pinned }));
  const c = request(g, "C asks", 9 * MiB, () => ({ grants: [recipe] }));
  expect(await settled(s)).toBe("pending");
  expect(await settled(c)).toBe("pending");
  pinned = 6 * MiB;
  finite.release(0);
  const answers = { s: await settled(s), c: await settled(c) };
  expect(answers.s).toBe("53200");
  expect(answers.c, "C waits for S's transaction, a finite holder").toBe("pending");
  finite.close();
  pinned = 0;
  keep.close();
  expect(await c).toBe("served");
  recipe.close();
  expect(g.usedBytes).toBe(0);
});

it("counts a grant a queued job names once a statement keeping it is served in the safety order", async () => {
  // A statement's step S1 in the maintenance tier (it holds the writer's chain) keeps A (6); a
  // queued job J of the writer names A too (it holds it until served) and asks 7; the waiting
  // statement keeps B (5). S1 is served first and finishes, but A stays held by J: 6 + 5 + 7 > 17.5,
  // J never fits beside B, so nothing behind it can be served (the bound is 0 or less). Dropping A
  // once S1 leaves, the bound would be 12.5.
  const g = new Governor(CAP);
  const writer = g.openHolderChain("writer", "writer");
  const A = await take(g, "A", 6 * MiB);
  const B = await take(g, "B", 5 * MiB);
  const F = await take(g, "finite", 6 * MiB);
  const stop = new AbortController();
  const s1 = g
    .admitGroup({
      label: "S1",
      grants: [{ label: "S1", minimumBytes: MiB, spillable: false }],
      holdsCredit: writer,
      signal: stop.signal,
      holdings: () => ({ grants: [A] }),
    })
    .catch(() => undefined);
  const job = g
    .admitGroup({
      label: "J",
      grants: [{ label: "J", minimumBytes: 7 * MiB, spillable: false }],
      holdsCredit: writer,
      signal: stop.signal,
      returns: () => [{ grant: A, bytes: 0 }],
    })
    .catch(() => undefined);
  await turn();
  expect(g.servableNow({ grants: [B] }), "A stays held by J").toBeLessThanOrEqual(0);
  stop.abort(new Error("done"));
  await Promise.all([s1, job]);
  for (const grant of [F, B, A]) grant.close();
  writer.close();
  expect(g.usedBytes).toBe(0);
});

/** The refusal's whole text, `sqlState message`, or "served". */
function answer(p: Promise<unknown>): Promise<string> {
  return p.then(
    () => "served",
    (e: unknown) => `${(e as { sqlState?: string }).sqlState ?? "?"} ${(e as Error).message}`,
  );
}

it("a knot's refusal names the waiting statements, also beside the write path's own lifetime holding", async () => {
  // #89 r6 review P3-1: the reason was chosen by `permanentBytes > 0`, and every open write path
  // registers its own lifetime holding, so a knot of two statements (no reader, nothing held for
  // good by anyone else) said "other sessions hold for good: retry once they end". The cause is
  // the call site: a knot's youngest is refused for what the other waiting statements keep.
  for (const lifetime of [0, MiB]) {
    const g = new Governor(CAP);
    const unregister =
      lifetime > 0 ? g.registerPermanent(() => lifetime, "write path lifetime") : null;
    const k1 = await take(g, "S1 keeps", 6 * MiB);
    const k2 = await take(g, "S2 keeps", 4 * MiB);
    const finite = await take(g, "F", 3 * MiB);
    let pinned2 = 0;
    const grant = (label: string, keep: typeof k1, pinned: () => number) =>
      answer(
        g
          .admitGroup({
            label,
            grants: [{ label, minimumBytes: 8 * MiB, spillable: false }],
            holdings: () => ({ grants: [keep], pinned }),
            includesProgress: true,
          })
          .then((grants) => {
            for (const each of grants) each.close();
          }),
      );
    const s1 = grant("S1 asks", k1, () => 0);
    const s2 = grant("S2 asks", k2, () => pinned2);
    expect(await settled(s1)).toBe("pending");
    expect(await settled(s2)).toBe("pending");
    pinned2 = 3 * MiB;
    finite.release(0);
    expect(await settled(s1), `lifetime ${String(lifetime)}`).toBe("pending");
    expect(await settled(s2), `lifetime ${String(lifetime)}`).toMatch(
      /^53200 S2 asks needs memory other waiting statements keep: retry once they finish \(8388608 bytes, \d+ available\)$/,
    );
    finite.close();
    k1.close();
    k2.close();
    expect(await s1).toBe("served");
    unregister?.();
    expect(g.usedBytes).toBe(0);
  }
});

it("a refusal beside lifetime holdings never says another session holds, also once that holder closed", async () => {
  // #89 r6 review P3-1: once the reader holding for good (R) had closed, a refusal beside the
  // write path's own lifetime holding still said "other sessions hold for good: retry once they
  // end": no other session held anything, and the engine's own holding never ends.
  const g = new Governor(CAP);
  const own = g.registerPermanent(() => 4 * MiB, "write path lifetime");
  const closeR = g.registerPermanent(() => 10 * MiB, "R");
  const ask = (bytes: number) =>
    answer(
      g.admitGroup({
        label: "step",
        grants: [{ label: "step", minimumBytes: bytes, spillable: false }],
        holdings: () => ({ grants: [] }),
        includesProgress: true,
      }),
    );
  expect(await ask(8 * MiB), "beside R's holding").toBe(
    `53200 step needs memory held for good beside it (${String(8 * MiB)} bytes, ${String(6 * MiB)} available)`,
  );
  closeR();
  expect(await ask(18 * MiB), "R has closed: only the write path's own holding is left").toBe(
    `53200 step needs memory held for good beside it (${String(18 * MiB)} bytes, ${String(16 * MiB)} available)`,
  );
  expect(await ask(21 * MiB), "above the cap: a batch too large").toBe(
    `53200 step needs a minimum above the cap: plan smaller batches (${String(21 * MiB)} bytes, ${String(16 * MiB)} available)`,
  );
  own();
  expect(g.usedBytes).toBe(0);
});

it("a knot of one names the lifetime holdings only when it would fit without them", async () => {
  // #89 r7 review P3-3: a statement keeping 20 MiB of its own and asking 14 MiB more at a 32 MiB
  // cap was told "needs memory held for good beside it" beside a 4 KiB lifetime holding (its
  // shortfall is 2 MiB: it is refused without that holding too), and "needs memory other waiting
  // statements keep" with none registered and nothing else waiting. Its own keeps are the cause.
  // Beside 6 MiB held for good it is served up to 12 MiB, and 13 MiB is refused with or without
  // that holding: its own keeps again. (A knot of one the lifetime holdings cause is step-hold's
  // declared tight family: "needs memory held for good beside it".)
  const told: Record<string, string> = {};
  for (const [lifetime, ask] of [
    [0, 14 * MiB],
    [4 * 1024, 14 * MiB],
    [6 * MiB, 13 * MiB],
    [6 * MiB, 12 * MiB],
  ] as const) {
    const g = new Governor(32 * MiB);
    const unregister =
      lifetime > 0 ? g.registerPermanent(() => lifetime, "write path lifetime") : null;
    const keep = await g.admit({ label: "S keeps", minimumBytes: 20 * MiB, spillable: false });
    keep.allocate(20 * MiB);
    told[`${String(lifetime)} held for good, ${String(ask / MiB)} MiB more`] = await answer(
      g
        .admitGroup({
          label: "step",
          grants: [{ label: "step", minimumBytes: ask, spillable: false }],
          holdings: () => ({ grants: [keep] }),
          includesProgress: true,
        })
        .then((grants) => {
          for (const grant of grants) grant.close();
        }),
    );
    keep.close();
    unregister?.();
    expect(g.usedBytes).toBe(0);
  }
  const own = (lifetime: number, ask: number) =>
    `53200 step needs memory its own statement keeps beside it: plan smaller batches (${String(ask)} bytes, ${String(12 * MiB - lifetime)} available)`;
  expect(told).toEqual({
    "0 held for good, 14 MiB more": own(0, 14 * MiB),
    "4096 held for good, 14 MiB more": own(4096, 14 * MiB),
    "6291456 held for good, 13 MiB more": own(6 * MiB, 13 * MiB),
    "6291456 held for good, 12 MiB more": "served",
  });
});
