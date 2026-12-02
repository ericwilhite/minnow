/**
 * The R* admission order (admission-ordering council 2026-11-24, adopted by the lead): the tiers
 * below loans and reads are maintenance (holder growth), the session tier (requests of statements
 * that keep credit while they wait) and new admissions. Every request here is queued for real and
 * observed through the drain (`observeGrants`).
 *
 * Law (memory/README.md, GOVERNOR-WAIT-POLICY):
 * - Tier precedence: no session grant while maintenance waits; no admission grant while the
 *   session tier waits, except the bounded bypass below.
 * - The session tier is scanned: a request that fits is served though an earlier one waits (S7).
 * - A knot no finite holder's release can untie (each member waits for credit another keeps) is
 *   broken by refusing its youngest member 53200; none is left waiting (S8). Pins several waiting
 *   statements share are counted once (S9: both refused only when neither could ever fit).
 * - A request whose statement comes to keep credit moves from the admissions to the session tier
 *   (dynamic promotion, S6).
 * - Bounded fairness: a waiting admission that does not need the session tier's credit goes first
 *   after `SESSION_BYPASS_LIMIT` session grants past it (R6s).
 */
import { afterEach, expect, it } from "vitest";
import {
  Governor,
  SESSION_BYPASS_LIMIT,
  WRITER_TURN_LIMIT,
  type Grant,
  type PinSet,
  type PinSpace,
  type WaitingHoldings,
} from "./governor.js";
import { failure, take, turn } from "./servable-queue.test-support.js";

const MiB = 1 << 20;
const CAP = 20 * MiB;

afterEach(() => {
  Governor.stallAfterMs = null;
});

const settled = <T>(pending: Promise<T>) => Promise.race([pending, turn()]);

/** A statement's request: "served" (its grants closed at once), else its SQLSTATE or message. */
function request(
  governor: Governor,
  label: string,
  bytes: number,
  holdings: (() => WaitingHoldings) | null,
  options: { readonly progress?: boolean; readonly signal?: AbortSignal; keep?: Grant[] } = {},
): Promise<string> {
  return governor
    .admitGroup({
      label,
      grants: [{ label, minimumBytes: bytes, spillable: false }],
      ...(holdings === null ? {} : { holdings }),
      ...(options.progress === true ? { includesProgress: true } : {}),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    })
    .then((grants) => {
      if (options.keep === undefined) for (const grant of grants) grant.close();
      else options.keep.push(...grants);
      return "served";
    }, failure);
}

it("serves no session request while maintenance waits, and no admission while the session tier waits", async () => {
  const governor = new Governor(CAP);
  const chain = governor.openHolderChain("writer", "writer");
  const order: string[] = [];
  governor.observeGrants((event) => order.push(`${event.source}:${event.label}`));
  const statement = await take(governor, "statement", 2 * MiB);
  const blocker = await take(governor, "blocker", 15 * MiB);
  // Arrival order: an admission, a session request, holder growth. Serving order: the reverse.
  const admission = request(governor, "admission", 2 * MiB, null);
  const session = request(governor, "session", 2 * MiB, () => ({ grants: [statement] }));
  const maintenance = governor
    .admitGroup({
      label: "maintenance",
      grants: [{ label: "maintenance", minimumBytes: 2 * MiB, spillable: false }],
      holdsCredit: chain,
      // The owner's work names what it holds (here nothing): finite (#71 r3: one naming nothing
      // holds credit nobody named).
      returns: () => [],
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
      return "served";
    }, failure);
  expect(await settled(admission)).toBe("pending");
  // Free room for one request at a time: each goes in tier order.
  blocker.release(3 * MiB);
  expect(await maintenance).toBe("served");
  expect(await session).toBe("served");
  expect(await admission).toBe("served");
  expect(order.slice(-3)).toEqual(["holder:maintenance", "session:session", "admission:admission"]);
  blocker.close();
  statement.close();
  chain.close();
  expect(governor.usedBytes).toBe(0);
});

it("serves a session request that fits past an earlier one that waits (S7)", async () => {
  // W keeps 4 and asks 10; R keeps 4 and asks 3; 7 free. FIFO, R waits behind W, W waits for
  // memory only R's end returns: both forever. Scanned, R is served, ends, and W fits.
  const governor = new Governor(CAP);
  const w = await take(governor, "W keeps", 4 * MiB);
  const r = await take(governor, "R keeps", 4 * MiB);
  const other = await take(governor, "finite", 5 * MiB);
  const order: string[] = [];
  governor.observeGrants((event) => order.push(event.label));
  const wKept: Grant[] = [];
  const wAsk = request(governor, "W asks", 10 * MiB, () => ({ grants: [w] }), {
    progress: true,
    keep: wKept,
  });
  const rKept: Grant[] = [];
  const rAsk = request(governor, "R asks", 3 * MiB, () => ({ grants: [r] }), {
    progress: true,
    keep: rKept,
  });
  expect(await rAsk, "R served past W").toBe("served");
  expect(await settled(wAsk)).toBe("pending");
  // R's statement ends: its credit returns; the finite holder too.
  for (const grant of [...rKept, r, other]) grant.close();
  expect(await wAsk).toBe("served");
  expect(order).toEqual(["R asks", "W asks"]);
  for (const grant of [...wKept, w]) grant.close();
  expect(governor.usedBytes).toBe(0);
});

it("refuses the youngest member of a knot and serves the other (S8)", async () => {
  // W keeps 6 and asks 9; R keeps 6 and asks 9: 6 + 6 + 9 > 20, so neither can be served while
  // the other keeps its 6, whatever else releases. Each alone (6 + 9) fits.
  const governor = new Governor(CAP);
  const w = await take(governor, "W keeps", 6 * MiB);
  const r = await take(governor, "R keeps", 6 * MiB);
  const finite = await take(governor, "finite", 5 * MiB);
  const wAsk = request(governor, "W asks", 9 * MiB, () => ({ grants: [w] }), { progress: true });
  expect(await settled(wAsk), "W alone waits for the finite holder").toBe("pending");
  const rAsk = request(governor, "R asks", 9 * MiB, () => ({ grants: [r] }), { progress: true });
  expect(await settled(rAsk), "R, the youngest, refused at once").toBe("53200");
  expect(await settled(wAsk)).toBe("pending");
  // R's statement fails and its transaction rolls back: what it kept returns.
  r.close();
  finite.close();
  expect(await wAsk).toBe("served");
  w.close();
  expect(governor.usedBytes).toBe(0);
});

it("counts pins two waiting statements share once (S9)", async () => {
  // Two readers keep the same 6 MiB from release (a drop both are older than). Each asks 9:
  // counted once, either fits beside the drop (6 + 9) and both are served in turn once the finite
  // holder releases; counted per statement (6 + 6 + 9 > 20) the youngest would be refused.
  const governor = new Governor(CAP);
  const dropped = await take(governor, "dropped rows", 6 * MiB);
  const finite = await take(governor, "finite", 8 * MiB);
  // Both snapshots keep the one drop: any union of them keeps it once.
  const space: PinSpace = { union: (sets) => (sets.length > 0 ? dropped.held : 0) };
  const pins = (member: string) => (): PinSet => ({ space, member }) as PinSet;
  const holdings = (member: string) => (): WaitingHoldings => ({
    grants: [],
    pinned: () => dropped.held,
    pins: pins(member),
  });
  const first = request(governor, "R1 asks", 9 * MiB, holdings("R1"), { progress: true });
  const second = request(governor, "R2 asks", 9 * MiB, holdings("R2"), { progress: true });
  expect(await settled(first)).toBe("pending");
  expect(await settled(second)).toBe("pending");
  finite.close();
  expect([await first, await second]).toEqual(["served", "served"]);
  dropped.close();
  expect(governor.usedBytes).toBe(0);
});

it("moves a request whose statement comes to keep credit to the session tier (S6)", async () => {
  const governor = new Governor(CAP);
  const blocker = await take(governor, "blocker", 15 * MiB);
  let pinned = 0;
  // B waits first; R's statement keeps nothing yet, so it queues as a new admission behind B.
  const b = request(governor, "B asks", 4 * MiB, null);
  const r = request(governor, "R asks", 2 * MiB, () => ({ grants: [], pinned: () => pinned }));
  expect(await settled(r)).toBe("pending");
  const order: string[] = [];
  governor.observeGrants((event) => order.push(`${event.source}:${event.label}`));
  // Now R's snapshot keeps 1 MiB (a drop it is older than): it goes before B.
  pinned = MiB;
  blocker.release(3 * MiB);
  expect(await r).toBe("served");
  blocker.release(2 * MiB);
  expect(await b).toBe("served");
  expect(order).toEqual(["session:R asks", "admission:B asks"]);
  blocker.close();
  expect(governor.usedBytes).toBe(0);
});

it("serves an admission that does not need the session tier's credit after the bypass limit (R6s)", async () => {
  // A session keeps 2 MiB and buffers, and asks for its next buffer before it releases the
  // oldest, in a loop. B asks 6, which fits beside what A keeps (2 + 8 + 6 ≤ 17.5), but never
  // while A loops and the blocker holds 7.
  const governor = new Governor(CAP);
  const a = await take(governor, "A keeps", 2 * MiB);
  const blocker = await take(governor, "blocker", 7 * MiB);
  const held: Grant[] = [];
  for (let k = 0; k < 4; k++) held.push(await take(governor, `A buffer ${String(k)}`, 2 * MiB));
  const b = request(governor, "B asks", 6 * MiB, null);
  expect(await settled(b)).toBe("pending");
  let served = 0;
  let last: Promise<string> | null = null;
  for (let k = 0; k < 12; k++) {
    last = request(governor, "A next", 2 * MiB, () => ({ grants: [a, ...held] }), { keep: held });
    held.shift()?.close();
    if ((await settled(last)) !== "served") break;
    served += 1;
  }
  expect(served, "A was served past B at most the limit").toBe(SESSION_BYPASS_LIMIT);
  expect(await settled(b), "B goes first now; it waits for the blocker").toBe("pending");
  expect(await settled(last ?? Promise.resolve("none")), "A waits behind B").toBe("pending");
  blocker.close();
  expect(await b).toBe("served");
  expect(await last).toBe("served");
  for (const grant of [...held, a]) grant.close();
  expect(governor.usedBytes).toBe(0);
});

it("withdraws a cancelled request from the tier it was promoted to, leaving nothing held", async () => {
  // Found by source-read-recipe's generator on this change: the cancel removed the request from
  // the queue it arrived in; promoted, it stayed queued, was served later and its grant leaked.
  const governor = new Governor(CAP);
  const blocker = await take(governor, "blocker", 15 * MiB);
  let pinned = 0;
  const stop = new AbortController();
  const r = request(governor, "R asks", 4 * MiB, () => ({ grants: [], pinned: () => pinned }), {
    signal: stop.signal,
  });
  expect(await settled(r)).toBe("pending");
  pinned = MiB;
  // A drain promotes it (its statement now keeps credit); it still does not fit.
  blocker.release(0);
  expect(await settled(r)).toBe("pending");
  stop.abort(new Error("cancelled"));
  expect(await r).toBe("cancelled");
  blocker.close();
  await turn();
  expect(governor.usedBytes).toBe(0);
});

it("closes the turnstile after the writer-turn limit, and opens it when the admission is served (S11)", async () => {
  // Continuous writers keep rows the idle writer's reclaim would return; B needs them back.
  const governor = new Governor(CAP);
  let idle = false;
  const rows = await take(governor, "writer rows", 10 * MiB, true);
  rows.onReclaimRequest(() => {
    if (idle && rows.held > 0) rows.release(rows.held);
  });
  const blocker = await take(governor, "blocker", 4 * MiB);
  const b = request(governor, "B asks", 5 * MiB, null);
  expect(await settled(b)).toBe("pending");
  let turns = 0;
  for (; turns < 10 && governor.turnstile() === null; turns++) governor.writerTurnEnded(false);
  expect(turns, "writer turns before the turnstile closed").toBe(WRITER_TURN_LIMIT);
  const stop = new AbortController();
  const gate = governor.turnstile(stop.signal);
  expect(gate).not.toBeNull();
  // The last writer's turn ends with none queued behind it: idle, its rows return, B is served.
  idle = true;
  governor.writerTurnEnded(true);
  expect(await b).toBe("served");
  await gate;
  expect(governor.turnstile()).toBeNull();
  rows.close();
  blocker.close();
  expect(governor.usedBytes).toBe(0);
});

it("opens another batch when the idle writer cannot help the admission, and cancels a wait at it", async () => {
  // B waits for a holder that is not the writer's: the writer's idleness frees nothing it needs.
  const governor = new Governor(CAP);
  const blocker = await take(governor, "blocker", 15 * MiB);
  const b = request(governor, "B asks", 5 * MiB, null);
  expect(await settled(b)).toBe("pending");
  for (let k = 0; k < WRITER_TURN_LIMIT; k++) governor.writerTurnEnded(false);
  const stop = new AbortController();
  const cancelled = governor.turnstile(stop.signal);
  expect(cancelled).not.toBeNull();
  stop.abort(new Error("writer cancelled"));
  await expect(cancelled).rejects.toThrow("writer cancelled");
  const gate = governor.turnstile();
  expect(gate).not.toBeNull();
  governor.writerTurnEnded(true);
  await gate;
  expect(governor.turnstile(), "a new batch of turns").toBeNull();
  blocker.close();
  expect(await b).toBe("served");
  expect(governor.usedBytes).toBe(0);
});

it("keeps a session request that fits waiting while maintenance waits", async () => {
  // Maintenance asks 4 with 3 free: it waits. A session request asking 2 fits now, but the
  // maintenance tier goes first: the session request waits until it is served.
  const governor = new Governor(CAP);
  const chain = governor.openHolderChain("writer", "writer");
  const statement = await take(governor, "statement", 2 * MiB);
  const blocker = await take(governor, "blocker", 12.5 * MiB);
  const maintenance = governor
    .admitGroup({
      label: "maintenance",
      grants: [{ label: "maintenance", minimumBytes: 4 * MiB, spillable: false }],
      holdsCredit: chain,
      // The owner's work names what it holds (here nothing): finite (#71 r3: one naming nothing
      // holds credit nobody named).
      returns: () => [],
    })
    .then((grants) => {
      for (const grant of grants) grant.close();
      return "served";
    }, failure);
  const session = request(governor, "session", 2 * MiB, () => ({ grants: [statement] }));
  expect(await settled(maintenance)).toBe("pending");
  expect(await settled(session), "behind the waiting maintenance").toBe("pending");
  blocker.release(MiB);
  expect(await maintenance).toBe("served");
  expect(await session).toBe("served");
  blocker.close();
  statement.close();
  chain.close();
  expect(governor.usedBytes).toBe(0);
});

it("closes the turnstile for a request in the session tier, and serves it within the bound (#77 review)", async () => {
  // As S11, but B's statement keeps 1 MiB while it waits (its prepared source recipe, as every
  // executor query does once prepared): B waits in the session tier, not the admissions. The
  // turnstile still closes after WRITER_TURN_LIMIT turns, and B is served once the writer idles.
  const governor = new Governor(CAP);
  let idle = false;
  const rows = await governor.admit({
    label: "writer rows",
    minimumBytes: 10 * MiB,
    spillable: true,
  });
  rows.onReclaimRequest(() => {
    if (idle && rows.held > 0) rows.release(rows.held);
  });
  const blocker = await take(governor, "blocker", 3 * MiB);
  const recipe = await take(governor, "B recipe", MiB);
  let served = false;
  const b = governor
    .admitGroup({
      label: "B asks",
      grants: [{ label: "B asks", minimumBytes: 5 * MiB, spillable: false }],
      holdings: () => ({ grants: [recipe] }),
    })
    .then((grants) => {
      served = true;
      for (const grant of grants) grant.close();
    });
  await turn();
  expect(governor.queueLengths, "B waits in the session tier").toMatchObject({
    session: 1,
    admissions: 0,
  });
  let turns = 0;
  for (; turns < 20 && governor.turnstile() === null; turns++) governor.writerTurnEnded(false);
  expect(turns, "closed after the turn limit").toBe(WRITER_TURN_LIMIT);
  expect(served).toBe(false);
  idle = true;
  governor.writerTurnEnded(true);
  await b;
  expect(served, "served once the writer idles").toBe(true);
  rows.close();
  blocker.close();
  recipe.close();
  expect(governor.usedBytes).toBe(0);
});

it("counts an identity pin of an uncounted owner on its own beside the only owner (#71 r6 D14)", async () => {
  // W (8 MiB) keeps a waiting statement's 6 MiB pin, but no queued work or member of W is
  // counted; B (2 MiB) is the only owner counted, through its queued job J (10). The pin is W's
  // space's: it lies in no counted owner, so it counts on its own: 6 + 2 + 10 > 17.5, J never
  // fits, and nothing behind it can be promised (≤ 0). Absorbed into B's figure (2 − 6 → 0), J
  // would seem to fit and the bound would be 11.5.
  const governor = new Governor(CAP);
  const w = await take(governor, "W", 8 * MiB);
  const b = await take(governor, "B", 2 * MiB);
  const finite = await take(governor, "finite", 7.5 * MiB);
  const space: PinSpace = { union: (sets) => (sets.length > 0 ? 6 * MiB : 0) };
  const chain = governor.openHolderChain("B's work", "owner");
  const stop = new AbortController();
  const job = governor
    .admitGroup({
      label: "J",
      grants: [{ label: "J", minimumBytes: 10 * MiB, spillable: false }],
      holdsCredit: chain,
      owner: { grants: [b], retained: (p: number) => Math.max(0, b.held - p) },
      returns: () => [],
      signal: stop.signal,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served";
      },
      (error: unknown) => String(error),
    );
  await new Promise<void>((resolve) => setImmediate(resolve));
  const bound = governor.servableNow({ grants: [], pins: () => ({ space }) });
  expect(bound).toBeLessThanOrEqual(0);
  stop.abort(new Error("cleanup"));
  await job;
  for (const grant of [w, b, finite]) grant.close();
  chain.close();
  expect(governor.usedBytes).toBe(0);
});
