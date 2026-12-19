/**
 * Work parked on an outside caller (`MemoryGovernor.waitForCaller`), and the cause a knot of one is
 * refused with (`Governor.#breakKnots`).
 *
 * Law: GOVERNOR-WAIT-POLICY point 5 (next/memory/README.md): a waiting request no finite holder's
 * release can serve is refused 53200, never left waiting. A streaming cursor waiting for its caller
 * to take frames is not finite: nothing running here makes it go on (Astra High P1: an UPDATE
 * waited 45 s beside such a cursor's grants, forever under a liveness lock). `overCap`
 * (memory-values.ts, docs engine/errors.mdx): deterministic only when the request fails the same
 * way on an otherwise idle database; transient when it fits once an outside event (a live query
 * closing, a cursor's caller reading or closing it) releases what stays.
 *
 * Neon High P3: the room beside what stays was clamped to 0 before the cause was named, so a
 * request whose shortfall exceeded the external bytes was still named transient.
 */
import { afterEach, expect, it } from "vitest";
import { Governor, reserveFor, type WaitingHoldings } from "./governor.js";

const MiB = 1 << 20;
const CAP = 32 * MiB;
const USABLE = CAP - reserveFor(CAP);
const PENDING = Symbol("pending");
const within = <T>(work: Promise<T>, ms = 200) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);

afterEach(() => {
  Governor.stallAfterMs = null;
});

/** A group carrying its statement's holdings; resolves "served" or the error. */
function group(governor: Governor, bytes: number, holdings: WaitingHoldings) {
  return governor
    .admitGroup({
      label: "q/step",
      grants: [{ label: "part", minimumBytes: bytes, spillable: false }],
      holdings: () => holdings,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served" as const;
      },
      (error: unknown) => error,
    );
}

it("waits beside a running holder, but refuses at once, transient, beside the same holder parked on its caller", async () => {
  const governor = new Governor(CAP);
  const own = await governor.admit({ label: "own", minimumBytes: 4 * MiB, spillable: false });
  const cursor = await governor.admit({ label: "cursor", minimumBytes: 8 * MiB, spillable: false });
  // Running: finite, its end wakes the queue. The wait is kept.
  const waiting = group(governor, USABLE - 8 * MiB, { grants: [own] });
  expect(await within(waiting)).toBe(PENDING);
  // It parks on its caller: what it holds stays until an outside event. Refused at once,
  // transient (it fits once the cursor goes), naming open cursors.
  const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
  expect(governor.callerHeldBytes).toBe(8 * MiB);
  const refused = await within(waiting);
  expect(refused).toMatchObject({
    name: "MemoryAdmissionError",
    sqlState: "53200",
    overCap: false,
  });
  expect((refused as Error).message).toMatch(/open cursors/u);
  // A request that fits beside it is served.
  expect(await within(group(governor, USABLE - 12 * MiB, { grants: [own] }))).toBe("served");
  // Resumed (its caller read a frame): finite again, a new wait is kept, and served once it ends.
  unpark();
  unpark(); // idempotent
  expect(governor.callerHeldBytes).toBe(0);
  const later = group(governor, USABLE - 8 * MiB, { grants: [own] });
  expect(await within(later)).toBe(PENDING);
  cursor.close();
  expect(await within(later)).toBe("served");
  own.close();
  expect(governor.usedBytes).toBe(0);
});

it("refuses a parked work's wait as deterministic when it cannot fit even once the cursor goes", async () => {
  const governor = new Governor(CAP);
  const own = await governor.admit({ label: "own", minimumBytes: 10 * MiB, spillable: false });
  const cursor = await governor.admit({ label: "cursor", minimumBytes: 2 * MiB, spillable: false });
  const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
  // Beside its own 10 MiB it needs more than the 2 MiB the cursor holds would free.
  const refused = await within(group(governor, USABLE - 10 * MiB + 2 * MiB + 1, { grants: [own] }));
  expect(refused).toMatchObject({ name: "MemoryAdmissionError", overCap: true });
  unpark();
  cursor.close();
  own.close();
  expect(governor.usedBytes).toBe(0);
});

it("does not count a parked work's grants as running work (`quiescentBeside`)", async () => {
  const governor = new Governor(CAP);
  const own = await governor.admit({ label: "own", minimumBytes: 4 * MiB, spillable: false });
  const cursor = await governor.admit({ label: "cursor", minimumBytes: 8 * MiB, spillable: false });
  const holdings = (): WaitingHoldings => ({ grants: [own] });
  // Fits once the cursor goes: kept while the cursor runs.
  const request = governor
    .admitGroup({
      label: "q/step",
      grants: [{ label: "part", minimumBytes: USABLE - 8 * MiB, spillable: false }],
      holdings,
    })
    .then(
      (grants) => {
        for (const grant of grants) grant.close();
        return "served" as const;
      },
      (error: unknown) => error,
    );
  expect(await within(request)).toBe(PENDING);
  expect(governor.quiescentBeside(holdings)).toBe(false);
  // A parked registration whose list throws names nothing: still running work.
  const broken = governor.waitForCaller(() => {
    throw new Error("unreadable");
  });
  expect(governor.quiescentBeside(holdings)).toBe(false);
  expect(await within(request)).toBe(PENDING);
  broken();
  const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
  // Refused by the order itself now; were it still queued, nothing running would be beside it.
  expect(await within(request)).toMatchObject({ overCap: false });
  unpark();
  cursor.close();
  own.close();
  expect(governor.usedBytes).toBe(0);
});

it("counts a parked work's grant once when a waiting statement keeps it too", async () => {
  const governor = new Governor(CAP);
  const shared = await governor.admit({ label: "shared", minimumBytes: 8 * MiB, spillable: false });
  const unpark = governor.waitForCaller(() => ({ grants: [shared] }));
  // Counted twice, this would be refused; counted once, it fits now.
  expect(await within(group(governor, USABLE - 8 * MiB, { grants: [shared] }))).toBe("served");
  unpark();
  shared.close();
  expect(governor.usedBytes).toBe(0);
});

/**
 * Neon High P3: the room beside what stays may be negative (what a member keeps already passes
 * the ordinary limit). Clamped to 0 before the cause was named, a request needing more than the
 * pinned bytes would free was named transient ("external"). A live query's cache pins `pinned`;
 * the member keeps `kept` through a private-progress grant and asks 2 MiB more. Room beside what
 * stays: USABLE − (pinned + kept). Transient only when that room plus the pinned bytes covers the
 * ask: the request fits once the live query closes.
 */
it.each([
  // Room −2 MiB; with the 2 MiB gone, room 0 < 2 MiB: never fits beside what it keeps.
  { pinned: 2 * MiB, kept: USABLE, overCap: true },
  // Room −2 MiB; with the 4 MiB gone, room 2 MiB: fits once the live query closes.
  { pinned: 4 * MiB, kept: USABLE - 2 * MiB, overCap: false },
])(
  "names a refusal transient only when the pinned bytes cover the whole shortfall (Neon P3: pinned $pinned, overCap $overCap)",
  async ({ pinned, kept, overCap }) => {
    const governor = new Governor(CAP);
    expect(pinned + kept).toBeLessThanOrEqual(CAP);
    const cache = governor.registerCache({
      label: "live query records",
      evictableBytes: 0,
      evict: () => 0,
      pinnedBytes: pinned,
    });
    expect(cache.charge(pinned)).toBe(true);
    const [own] = await governor.admitGroup({
      label: "own",
      includesProgress: true,
      grants: [{ label: "own", minimumBytes: kept, spillable: false }],
    });
    if (own === undefined) throw new Error("admitted");
    const refused = await within(group(governor, 2 * MiB, { grants: [own] }));
    expect(refused).toMatchObject({ name: "MemoryAdmissionError", sqlState: "53200", overCap });
    if (!overCap) expect((refused as Error).message).toMatch(/live queries/u);
    cache.release(pinned);
    cache.unregister();
    own.close();
    expect(governor.usedBytes).toBe(0);
  },
);

/**
 * Owner work a statement waits for (`statementWaits`: a commit's preparation) is no member of a
 * knot, yet beside a parked cursor it waits for the same outside event a statement would. Seen
 * under load: an UPDATE's commit preparation queued while a second client's cursor ran, the
 * cursor parked, and the UPDATE waited until that cursor's reader finished (11–31 s). Refused,
 * transient, once nothing finite is left to wait for; other owner work keeps waiting, and so
 * does such a job that would not fit even once the cursor goes.
 */
it.each([
  { statementWaits: true, bytes: USABLE - 8 * MiB, outcome: "refused" },
  { statementWaits: false, bytes: USABLE - 8 * MiB, outcome: "waits" },
  { statementWaits: true, bytes: USABLE - 4 * MiB + MiB, outcome: "waits" },
])(
  "owner work beside a parked cursor (statementWaits $statementWaits, $bytes bytes): $outcome",
  async ({ statementWaits, bytes, outcome }) => {
    const governor = new Governor(CAP);
    const chain = governor.openHolderChain("writer", "writer");
    const owner = await governor.admit({
      label: "writer",
      minimumBytes: 4 * MiB,
      spillable: false,
    });
    let ownerClosed = false;
    const cursor = await governor.admit({
      label: "cursor",
      minimumBytes: 8 * MiB,
      spillable: false,
    });
    const job = governor
      .admitGroup({
        label: "complete grow write commit buffers",
        grants: [{ label: "growth", minimumBytes: bytes, spillable: false }],
        holdsCredit: chain,
        returns: () => [{ grant: owner, bytes: 0 }],
        ...(statementWaits ? { statementWaits: true as const } : {}),
      })
      .then(
        (grants) => {
          for (const grant of grants) grant.close();
          return "served" as const;
        },
        (error: unknown) => error,
      );
    // The cursor runs: finite, the job waits for it.
    expect(await within(job)).toBe(PENDING);
    const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
    const parked = await within(job);
    if (outcome === "refused") {
      expect(parked).toMatchObject({
        name: "MemoryAdmissionError",
        sqlState: "53200",
        overCap: false,
      });
      expect((parked as Error).message).toMatch(/open cursors/u);
      unpark();
      cursor.close();
    } else {
      expect(parked).toBe(PENDING);
      unpark();
      cursor.close();
      // The cursor's end serves what fits; what does not fit even then is not this rule's.
      const after = await within(job);
      if (bytes <= USABLE - 4 * MiB) expect(after).toBe("served");
      else {
        expect(after).toBe(PENDING);
        owner.close();
        ownerClosed = true;
        expect(await within(job)).toBe("served");
      }
    }
    if (!ownerClosed) owner.close();
    chain.close();
    expect(governor.usedBytes).toBe(0);
  },
);
