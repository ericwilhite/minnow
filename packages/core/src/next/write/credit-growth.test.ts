/** Governor rules2/4/7: surrender dormant forecasts and admit the whole remaining step. */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import {
  createReach,
  NATIVE_WRITE_GROWTH_REACH,
  WRITE_WARM_CREDIT_REACH,
} from "../../testing/reach.js";
import { Governor, type Grant } from "../memory/governor.js";
import { yieldTask } from "../task.js";
import { WriteCredits } from "./credits.js";

const MiB = 1 << 20;
/** Far above a growth's answer once it is cancelled or served (a few ms), far below the test's
 * timeout: a growth that ignores a cancellation fails by assertion. */
const ANSWER_DEADLINE_MS = 5000;
/** Whether `work` settles within `ms`. */
const settlesWithin = (work: Promise<unknown>, ms: number): Promise<boolean> =>
  Promise.race([
    work.then(
      () => true,
      () => true,
    ),
    new Promise<boolean>((resolve) => setTimeout(() => resolve(false), ms)),
  ]);
for (const seed of seedsFor("next-native-write-growth", [0xb7a5, 0xb7a6]))
  it(
    "waits once for net new native credit and remains cancellable (seed " + String(seed) + ")",
    async () => {
      const reach = createReach("native write growth", NATIVE_WRITE_GROWTH_REACH);
      await fc.assert(
        fc.asyncProperty(
          fc.constantFrom("rows" as const, "metadata" as const),
          // Who cancels the waiting growth: nobody (the competitor releases), its statement (the
          // signal it was given), or its owner (`WriteCredits.cancel`).
          fc.constantFrom("none" as const, "statement" as const, "owner" as const),
          fc.integer({ min: 1, max: 3 }),
          async (kind, cancel, idleMiB) => {
            reach.beginHistory();
            const governor = new Governor(32 * MiB);
            const credits = await WriteCredits.open(governor, {
              rows: 4 * MiB,
              metadata: MiB,
              commits: MiB / 4,
              merge: MiB / 4,
            });
            credits.rows.onReclaimRequest(() => credits.reclaimRows());
            credits.metadata.onReclaimRequest(() => credits.reclaimMetadata());
            const target = kind === "rows" ? credits.rows : credits.metadata;
            const liveBytes = 64 << 10,
              delta = MiB / 4;
            let paidLive = 0;
            let live: Uint8Array | undefined,
              head: Uint8Array | undefined,
              tail: Uint8Array | undefined;
            let holder: Grant | undefined;
            const otherBuffers = new Map<Grant, Uint8Array>();
            let pending: Promise<unknown> | undefined;
            let restore: () => void = () => undefined;
            const stop = new AbortController(),
              reason = new Error("cancel native growth");
            try {
              expect(target.allocate(liveBytes)).toBe(true);
              paidLive = liveBytes;
              live = new Uint8Array(liveBytes).fill(3);
              await credits.prepareMetadata(MiB);
              // Rules2/4/7 make other accounts' forecasts revocable. Give them
              // real buffers so this unchanged requested step actually needs
              // external credit; never count a future estimate as live input.
              for (const account of [
                credits.rows,
                credits.metadata,
                credits.commits,
                credits.merge,
              ]) {
                if (account === target) continue;
                const bytes = account.held;
                expect(account.allocate(bytes)).toBe(true);
                otherBuffers.set(account, new Uint8Array(bytes).fill(41));
              }
              reach.reach("other native accounts own real buffers");
              const floor = kind === "rows" ? credits.minimum.rows : liveBytes + MiB;
              const idle = idleMiB * MiB,
                wanted = floor + idle + delta;
              expect(target.tryGrow(floor + idle - target.held)).toBe(true);
              const spare = governor.capBytes - governor.reserveBytes - governor.usedBytes;
              holder = await governor.admit({
                label: "live competing read",
                minimumBytes: spare,
                spillable: false,
              });
              expect(holder.allocate(spare)).toBe(true);
              head = new Uint8Array(delta).fill(7);
              tail = new Uint8Array(spare - delta).fill(7);
              reach.reach("real competing buffers");
              let entered!: () => void;
              const ready = new Promise<void>((resolve) => {
                entered = resolve;
              });
              const requests: number[] = [];
              const admit = governor.admitGroup.bind(governor);
              const observed = vi.spyOn(governor, "admitGroup").mockImplementation((options) => {
                requests.push(options.grants.reduce((sum, part) => sum + part.minimumBytes, 0));
                // A broken immediate-credit loop must fail a work bound, never exhaust V8
                // while starving the timer that could cancel the operation.
                if (requests.length > 2) throw new Error("Native growth recycled its own credit");
                entered();
                return admit(options);
              });
              restore = () => observed.mockRestore();
              let settled = false;
              pending = credits.growTo(target, wanted, stop.signal).then(
                () => {
                  settled = true;
                  return null;
                },
                (error: unknown) => {
                  settled = true;
                  return error;
                },
              );
              await Promise.race([
                ready,
                pending.then(() => {
                  throw new Error("Growth completed before competing credit was released");
                }),
              ]);
              expect(requests).toEqual([wanted - liveBytes]);
              expect(target.held).toBe(liveBytes);
              expect(target.allocated).toBe(liveBytes);
              for (const buffer of otherBuffers.values()) expect(buffer.at(-1)).toBe(41);
              reach.reach("unused working floors surrendered");
              reach.reach("complete deficit after surrender");
              await yieldTask();
              expect(settled).toBe(false);
              expect(live.at(-1)).toBe(3);
              reach.reach("task runs while growth waits");
              if (cancel === "statement") stop.abort(reason);
              else if (cancel === "owner") credits.cancel(reason);
              else {
                expect(head.at(-1)).toBe(7);
                head = undefined;
                holder.free(delta);
                holder.release(delta);
              }
              expect(
                await settlesWithin(pending, ANSWER_DEADLINE_MS),
                "the growth answered once cancelled or served",
              ).toBe(true);
              expect(await pending).toBe(cancel === "none" ? null : reason);
              if (cancel === "none") expect(target.held).toBeGreaterThanOrEqual(wanted);
              expect(requests).toHaveLength(1);
              expect(target.loaned).toBe(0);
              expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
              reach.reach(kind);
              reach.reach(
                cancel === "none"
                  ? "net new credit completes"
                  : cancel === "statement"
                    ? "cancellation without competitor release"
                    : "owner cancellation without competitor release",
              );
            } finally {
              // Both cancellations: a growth that ignores one still ends.
              stop.abort(reason);
              credits.cancel(reason);
              await pending;
              restore();
              if (tail !== undefined) expect(tail.at(-1)).toBe(7);
              // eslint-disable-next-line no-useless-assignment -- drop owned buffers before refund
              head = tail = undefined;
              holder?.free(holder.allocated);
              holder?.close();
              // eslint-disable-next-line no-useless-assignment -- drop the live buffer before refund
              live = undefined;
              target.free(paidLive);
              for (const [account, buffer] of otherBuffers) {
                const bytes = buffer.byteLength;
                expect(buffer.at(-1)).toBe(41);
                otherBuffers.delete(account);
                account.free(bytes);
              }
              credits.close();
            }
            expect(governor.usedBytes).toBe(0);
            reach.reach("zero final charge");
          },
        ),
        {
          seed,
          numRuns: 8,
          examples: [
            ["rows", "none", 1],
            ["rows", "statement", 3],
            ["metadata", "none", 2],
            ["metadata", "statement", 3],
            ["rows", "owner", 2],
            ["metadata", "owner", 1],
          ],
          endOnFailure: true,
        },
      );
      reach.assertReached();
    },
  );

// A growth checks both its cancellations before it grows, also when the governor could serve it at
// once: its owner's (`WriteCredits.cancel`) first, then its statement's (the signal it is given).
// The two are joined into one signal only when a growth waits (write/credits.ts `#growTo`).
it.each(["statement", "owner", "both"] as const)(
  "a growth whose %s cancelled is refused at once (the owner's reason first), though it fits",
  async (cancelled) => {
    const governor = new Governor(32 * MiB);
    const credits = await WriteCredits.open(governor, {
      rows: 4 * MiB,
      metadata: MiB,
      commits: MiB / 4,
      merge: MiB / 4,
    });
    const statement = new AbortController(),
      statementReason = new Error("the statement was cancelled"),
      ownerReason = new Error("the owner was cancelled");
    try {
      const held = credits.metadata.held;
      if (cancelled !== "owner") statement.abort(statementReason);
      if (cancelled !== "statement") credits.cancel(ownerReason);
      const answer = await credits.growTo(credits.metadata, held + MiB, statement.signal).then(
        () => "grown",
        (error: unknown) => error,
      );
      expect(answer).toBe(cancelled === "statement" ? statementReason : ownerReason);
      expect(credits.metadata.held, "nothing grown").toBe(held);
    } finally {
      credits.close();
    }
    expect(governor.usedBytes).toBe(0);
  },
);

/** An owner whose metadata growth by 8 MiB waits while `occupy` holds the governor's spare memory. */
async function waitingOwner() {
  const governor = new Governor(32 * MiB);
  const credits = await WriteCredits.open(governor, {
    rows: 4 * MiB,
    metadata: MiB,
    commits: MiB / 4,
    merge: MiB / 4,
  });
  credits.rows.onReclaimRequest(() => credits.reclaimRows());
  credits.metadata.onReclaimRequest(() => credits.reclaimMetadata());
  let competitor: Grant | null = null;
  return {
    governor,
    credits,
    async occupy(): Promise<void> {
      const spare = governor.capBytes - governor.reserveBytes - governor.usedBytes;
      competitor = await governor.admit({
        label: "competitor",
        minimumBytes: spare,
        spillable: false,
      });
      expect(competitor.allocate(spare)).toBe(true);
    },
    leave(): void {
      competitor?.free(competitor.allocated);
      competitor?.close();
      competitor = null;
    },
    queued(): number {
      const q = governor.queueLengths;
      return q.loans + q.reads + q.holders + q.session + q.admissions;
    },
  };
}

// Both cancelled after those checks and before the wait (`onQueuedGrowth` runs in between): the
// joined signal is already aborted and answers with the first aborted in argument order, the
// owner's, as the checks do, whichever was cancelled first (#95 review, P3-1).
it.each(["owner then statement", "statement then owner"] as const)(
  "a growth whose owner and statement are cancelled (%s) after its checks, before it waits, gives the owner's reason",
  async (order) => {
    const o = await waitingOwner();
    await o.occupy();
    const statement = new AbortController(),
      statementReason = new Error("the statement was cancelled"),
      ownerReason = new Error("the owner was cancelled");
    const off = o.credits.onQueuedGrowth(() => {
      if (order === "owner then statement") {
        o.credits.cancel(ownerReason);
        statement.abort(statementReason);
      } else {
        statement.abort(statementReason);
        o.credits.cancel(ownerReason);
      }
    });
    try {
      const held = o.credits.metadata.held;
      const growth = o.credits.growTo(o.credits.metadata, held + 8 * MiB, statement.signal).then(
        () => "grown",
        (error: unknown) => error,
      );
      expect(await settlesWithin(growth, ANSWER_DEADLINE_MS), "answered").toBe(true);
      expect(await growth).toBe(ownerReason);
      expect(o.credits.metadata.held, "nothing grown").toBeLessThanOrEqual(held);
      expect(o.queued(), "nothing left queued").toBe(0);
    } finally {
      off();
      o.leave();
      o.credits.close();
    }
    expect(o.governor.usedBytes).toBe(0);
  },
);

// Relief awaits and then tries again, and the next round may fit at once: each round checks both
// cancellations again, so one cancelled during relief is never granted (#95 review, P3-2: checks
// made once, before the loop, granted it).
it.each(["statement", "owner"] as const)(
  "a growth whose %s is cancelled during relief is refused, though it then fits at once",
  async (who) => {
    const o = await waitingOwner();
    await o.occupy();
    // Something retained, so relief runs.
    expect(o.credits.metadata.allocate(64 << 10)).toBe(true);
    const statement = new AbortController(),
      reason = new Error(`the ${who} was cancelled`);
    let relieved = 0;
    o.credits.bindLiveRelief(async () => {
      relieved++;
      await yieldTask();
      // The competitor leaves, so the growth would be served at once, and the work is cancelled.
      o.leave();
      if (who === "statement") statement.abort(reason);
      else o.credits.cancel(reason);
    });
    try {
      const wanted = o.credits.metadata.held + 8 * MiB;
      const growth = o.credits.growTo(o.credits.metadata, wanted, statement.signal).then(
        () => "grown",
        (error: unknown) => error,
      );
      expect(await settlesWithin(growth, ANSWER_DEADLINE_MS), "answered").toBe(true);
      expect(relieved, "relief ran").toBe(1);
      expect(await growth).toBe(reason);
      expect(o.credits.metadata.held < wanted, "nothing grown").toBe(true);
      expect(o.queued(), "nothing left queued").toBe(0);
    } finally {
      o.credits.metadata.free(64 << 10);
      o.leave();
      o.credits.close();
    }
    expect(o.governor.usedBytes).toBe(0);
  },
);

// Warm forecasts may survive a non-waiting admission, but never a queued one.
for (const seed of seedsFor("next-write-warm-credit", [47253, 47254]))
  it(`preserves warm windows only while immediate credit fits (seed ${String(seed)})`, async () => {
    const reach = createReach("warm native credit", WRITE_WARM_CREDIT_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom("rows" as const, "metadata" as const),
        fc.integer({ min: 1, max: 4 }),
        async (kind, units) => {
          reach.beginHistory();
          const governor = new Governor(32 * MiB);
          const credits = await WriteCredits.open(governor, {
            rows: MiB,
            metadata: MiB / 4,
            commits: 6 * MiB,
            merge: MiB,
          });
          const target = credits[kind];
          let holder: Grant | undefined;
          let buffer: Uint8Array | undefined, competing: Uint8Array | undefined;
          const queue = vi.spyOn(governor, "admitGroup");
          try {
            await credits.growTo(target, 3 * MiB + units * 1024);
            expect(credits.commits.held, "warm WAL credit survives immediate growth").toBe(6 * MiB);
            expect(credits.merge.held).toBe(MiB);
            expect(queue).not.toHaveBeenCalled();
            reach.reach("warm WAL and merge preserved");
            const live = target.held;
            expect(target.allocate(live)).toBe(true);
            buffer = new Uint8Array(live).fill(73);
            holder = await governor.admit({
              label: "real warm-credit competitor",
              minimumBytes: 0,
              spillable: true,
            });
            const spare = governor.capBytes - governor.reserveBytes - governor.usedBytes;
            expect(holder.tryGrow(spare)).toBe(true);
            expect(holder.allocate(spare)).toBe(true);
            competing = new Uint8Array(spare).fill(41);
            const coldGrowth = vi.spyOn(target, "tryGrow");
            try {
              await credits.growTo(target, live + units * 65536);
              expect(
                coldGrowth,
                "internal credit precedes a denied global attempt",
              ).not.toHaveBeenCalled();
            } finally {
              coldGrowth.mockRestore();
            }
            reach.reach("no denied growth before internal transfer");
            expect(
              credits.commits.held,
              "cold transfer donates dormant WAL before any wait",
            ).toBeLessThan(6 * MiB);
            expect(queue).not.toHaveBeenCalled();
            expect(buffer.at(-1)).toBe(73);
            expect(competing.at(-1)).toBe(41);
            expect(governor.peakBytes).toBeLessThanOrEqual(governor.capBytes);
            reach.reach("cold forecasts transferred before wait");
            reach.reach("real buffers retained");
            reach.reach(kind);
          } finally {
            queue.mockRestore();
            // eslint-disable-next-line no-useless-assignment -- drop buffers before refunding ownership
            buffer = competing = undefined;
            holder?.free(holder.allocated);
            holder?.close();
            target.free(target.allocated);
            credits.close();
          }
          expect(governor.usedBytes).toBe(0);
          reach.reach("zero final charge");
        },
      ),
      {
        seed,
        numRuns: 8,
        examples: [
          ["rows", 1],
          ["metadata", 4],
        ],
        endOnFailure: true,
      },
    );
    reach.assertReached();
  });
