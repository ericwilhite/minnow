/**
 * #77 r2 review: the knot rule (`#knotMember`) over four waiters: the youngest member of a minimal
 * knot is refused, never a request hanging off it.
 *
 * Law (memory/README.md "Knots", as this PR states it): "Only a member of the knot is refused,
 * never a bystander that waits behind it: a request of a lower tier, or one that needs only the
 * credit of a member whose transaction ends once that member is refused."
 *
 * Every request here is a private-progress group (whole cap). Each statement keeps a real grant
 * (counted in usedBytes) plus a pin (the bank only) that grows later, so the knot forms only once
 * every waiter is queued, as in the first review's histories. A finite holder F keeps every
 * request waiting for real until it closes.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, type Grant, type WaitingHoldings } from "./governor.js";

const MiB = 1 << 20;
const turn = () => new Promise<"pending">((r) => setImmediate(() => r("pending")));
const settled = <T>(p: Promise<T>) => Promise.race([p, turn()]);
const failure = (e: unknown) =>
  (e as { sqlState?: string }).sqlState ?? (e instanceof Error ? e.message : String(e));
const take = (g: Governor, label: string, bytes: number) =>
  g.admit({ label, minimumBytes: bytes, spillable: false });

interface Waiter {
  readonly label: string;
  keep: Grant;
  pin: number;
  answer: Promise<string>;
}

async function waiter(g: Governor, label: string, keepMiB: number, askMiB: number) {
  const keep = await take(g, `${label} keeps`, keepMiB * MiB);
  const w: Waiter = { label, keep, pin: 0, answer: Promise.resolve("") };
  return { w, ask: () => queue(g, w, askMiB) };
}

function queue(g: Governor, w: Waiter, askMiB: number): Waiter {
  const label = w.label;
  const holdings = (): WaitingHoldings => ({ grants: [w.keep], pinned: () => w.pin });
  w.answer = g
    .admitGroup({
      label: `${label} asks`,
      grants: [{ label: `${label} asks`, minimumBytes: askMiB * MiB, spillable: false }],
      holdings,
      includesProgress: true,
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
      return "served";
    }, failure);
  return w;
}

/** The order in which refusals arrive (each answer settles in its own microtask). */
function watch(ws: readonly Waiter[], order: string[]) {
  for (const w of ws)
    void w.answer.then((a) => {
      if (a !== "served") order.push(`${w.label}:${a}`);
    });
}

afterEach(() => {
  Governor.stallAfterMs = null;
});

it("a knot of two with a chain of two keepers hanging off it: only a knot member is refused", async () => {
  // Bank (cap 100): S1, S2 keep 30 each and ask 45: each needs the other gone (60 + 45 > 100,
  // 30 + 10 + 10 + 45 <= 100). C keeps 10 and asks 35: it needs S1's or S2's credit (60 + 10 + 35
  // > 100, 30 + 10 + 10 + 35 <= 100), never D's (70 + 35 > 100 with D gone). D keeps 10 and asks
  // 25: it needs only C's credit (70 + 25 <= 100). C's credit plays no part in the knot (S1, S2
  // stay blocked with C and D gone: 60 + 45 > 100). By the README, C and D are bystanders: C
  // needs only the credit of a member whose transaction ends once that member is refused.
  // Expected: S2 (the knot's youngest) refused, alone; S1, C, D served once their holders end.
  const g = new Governor(100 * MiB);
  const pending = [
    await waiter(g, "S1", 10, 45),
    await waiter(g, "S2", 10, 45),
    await waiter(g, "C", 10, 35),
    await waiter(g, "D", 10, 25),
  ];
  const finite = await take(g, "F", 40 * MiB);
  const [s1, s2, c, d] = pending.map((p) => p.ask()) as [Waiter, Waiter, Waiter, Waiter];
  void c;
  void d;
  const ws = [s1, s2, c, d];
  for (const w of ws) expect(await settled(w.answer), w.label).toBe("pending");
  const order: string[] = [];
  watch(ws, order);
  // The knot forms: S1 and S2's snapshots come to pin 20 more each (a drop they are older than).
  s1.pin = 20 * MiB;
  s2.pin = 20 * MiB;
  finite.release(0);
  const answers = Object.fromEntries(
    await Promise.all(ws.map(async (w) => [w.label, await settled(w.answer)] as const)),
  );
  // Let everything end so usedBytes can be checked whatever the answers were.
  finite.close();
  for (const w of ws)
    if ((await settled(w.answer)) !== "pending") {
      w.pin = 0;
      w.keep.close();
    }
  for (let k = 0; k < 4; k++) {
    for (const w of ws)
      if ((await settled(w.answer)) !== "pending" && g.isOpen(w.keep)) {
        w.pin = 0;
        w.keep.close();
      }
    await turn();
  }
  await Promise.all(ws.map((w) => w.answer));
  for (const w of ws) if (g.isOpen(w.keep)) w.keep.close();
  expect(g.usedBytes).toBe(0);
  expect(answers, "only the knot's youngest member is refused").toEqual({
    S1: "pending",
    S2: "53200",
    C: "pending",
    D: "pending",
  });
});

it("a knot of three that only together block, with a younger keeper bystander: the bystander is not refused", async () => {
  // Bank (cap 100): S1, S2, S3 keep 30 each and ask 41: each needs two others gone (61 + 41 > 100,
  // 31 + 41 <= 100). B keeps 1 and asks 40 (youngest): it fits beside S1 alone (31 + 40), and its
  // 1 MiB plays no part in the knot (90 + 41 > 100, 60 + 41 > 100 with B gone). Neither the
  // "alone" test nor the "without" test names anyone, so the fallback takes the youngest keeper.
  // Expected: S3 and S2 refused (both are needed); S1 and B served once their holders end.
  const g = new Governor(100 * MiB);
  const pending = [
    await waiter(g, "S1", 10, 41),
    await waiter(g, "S2", 10, 41),
    await waiter(g, "S3", 10, 41),
    await waiter(g, "B", 1, 40),
  ];
  const finite = await take(g, "F", 35 * MiB);
  const [s1, s2, s3, b] = pending.map((p) => p.ask()) as [Waiter, Waiter, Waiter, Waiter];
  const ws = [s1, s2, s3, b];
  for (const w of ws) expect(await settled(w.answer), w.label).toBe("pending");
  const order: string[] = [];
  watch(ws, order);
  s1.pin = s2.pin = s3.pin = 20 * MiB;
  finite.release(0);
  const answers = Object.fromEntries(
    await Promise.all(ws.map(async (w) => [w.label, await settled(w.answer)] as const)),
  );
  finite.close();
  for (let k = 0; k < 4; k++) {
    for (const w of ws)
      if ((await settled(w.answer)) !== "pending" && g.isOpen(w.keep)) {
        w.pin = 0;
        w.keep.close();
      }
    await turn();
  }
  await Promise.all(ws.map((w) => w.answer));
  for (const w of ws) if (g.isOpen(w.keep)) w.keep.close();
  expect(g.usedBytes).toBe(0);
  expect(answers, "B waits for S1's credit; only S3 and S2 are needed").toEqual({
    S1: "pending",
    S2: "53200",
    S3: "53200",
    B: "pending",
  });
});

it("K2 (no 'alone' test) is not equivalent: an unservable member with two keepers behind it", async () => {
  // Bank (cap 20): X keeps 6 and asks 15: alone unservable (6 + 15 > 20). Y and Z keep 4 each and
  // ask 9: each needs X's credit (14 + 9 > 20; 8 + 9 <= 20). Expected (and the PR's code): X
  // refused alone, Y and Z served. With the "alone" test removed, the "without" test takes Z
  // first (youngest keeper; its going lets Y proceed: 10 + 9 <= 20), a bystander.
  const g = new Governor(20 * MiB);
  const pending = [
    await waiter(g, "X", 1, 15),
    await waiter(g, "Y", 1, 9),
    await waiter(g, "Z", 1, 9),
  ];
  const finite = await take(g, "F", 9 * MiB);
  const [x, y, z] = pending.map((p) => p.ask()) as [Waiter, Waiter, Waiter];
  const ws = [x, y, z];
  for (const w of ws) expect(await settled(w.answer), w.label).toBe("pending");
  const order: string[] = [];
  watch(ws, order);
  x.pin = 5 * MiB;
  y.pin = 3 * MiB;
  z.pin = 3 * MiB;
  finite.release(0);
  const answers = Object.fromEntries(
    await Promise.all(ws.map(async (w) => [w.label, await settled(w.answer)] as const)),
  );
  finite.close();
  for (let k = 0; k < 4; k++) {
    for (const w of ws)
      if ((await settled(w.answer)) !== "pending" && g.isOpen(w.keep)) {
        w.pin = 0;
        w.keep.close();
      }
    await turn();
  }
  await Promise.all(ws.map((w) => w.answer));
  for (const w of ws) if (g.isOpen(w.keep)) w.keep.close();
  expect(g.usedBytes).toBe(0);
  expect(answers).toEqual({ X: "53200", Y: "pending", Z: "pending" });
});

it("K4 (the 'without' test ignoring queued maintenance) is not equivalent: maintenance behind a knot of three", async () => {
  // Bank (cap 100): S1, S2, S3 keep 30 each and ask 41 (each needs two others gone); B keeps 1
  // and asks 40 (youngest; it needs two S gone). Maintenance J (holder growth, holds nothing)
  // asks 20: it fits beside any two S and B (61 + 20), not beside all three (91 + 20), and while
  // it waits no statement is reached. Expected (and the PR's code): S3 refused (its going lets J
  // proceed), then S2; B and S1 served. With queued maintenance ignored by the "without" test, no
  // keeper passes it and the fallback refuses B, a bystander, first.
  const g = new Governor(100 * MiB);
  const pending = [
    await waiter(g, "S1", 10, 41),
    await waiter(g, "S2", 10, 41),
    await waiter(g, "S3", 10, 41),
    await waiter(g, "B", 1, 40),
  ];
  const finite = await take(g, "F", 50 * MiB);
  const [s1, s2, s3, b] = pending.map((p) => p.ask()) as [Waiter, Waiter, Waiter, Waiter];
  const ws = [s1, s2, s3, b];
  const chain = g.openHolderChain("writer", "writer");
  const job = g
    .admitGroup({
      label: "J growth",
      holdsCredit: chain,
      // It names what it holds: nothing (#71 r3: one naming nothing holds credit nobody named).
      returns: () => [],
      includesProgress: true,
      grants: [{ label: "J growth", minimumBytes: 20 * MiB, spillable: false }],
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
      return "served";
    }, failure);
  for (const w of ws) expect(await settled(w.answer), w.label).toBe("pending");
  expect(await settled(job)).toBe("pending");
  const order: string[] = [];
  watch(ws, order);
  s1.pin = s2.pin = s3.pin = 20 * MiB;
  finite.release(0);
  const answers = Object.fromEntries(
    await Promise.all(ws.map(async (w) => [w.label, await settled(w.answer)] as const)),
  );
  finite.close();
  for (let k = 0; k < 6; k++) {
    for (const w of ws)
      if ((await settled(w.answer)) !== "pending" && g.isOpen(w.keep)) {
        w.pin = 0;
        w.keep.close();
      }
    await turn();
  }
  await Promise.all([...ws.map((w) => w.answer), job]);
  for (const w of ws) if (g.isOpen(w.keep)) w.keep.close();
  chain.close();
  expect(g.usedBytes).toBe(0);
  expect(answers).toEqual({ S1: "pending", S2: "53200", S3: "53200", B: "pending" });
});
