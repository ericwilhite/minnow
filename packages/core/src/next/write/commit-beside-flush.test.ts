/**
 * A COMMIT while a flush waits for metadata memory it was refused.
 *
 * Law (memory/README.md, "The backstop"; the memory guide): a statement is refused as too large
 * only when it can never fit. A flush that waits has unwound and uses nothing, so what it will ask
 * for is no part of what the COMMIT needs: the COMMIT goes first, and the flush after it. One
 * exception: a flush that does not fit beside the transaction's rows at all. The rows a COMMIT
 * keeps stay until a flush has written them, so that flush might never run again and would end the
 * write path; there the COMMIT is refused, which only rolls it back.
 *
 * The sizes below are the law's own sums, never what the engine reports.
 */
import fc from "fast-check";
import { afterAll, expect, it } from "vitest";
import { COMMIT_BESIDE_FLUSH_REACH, createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MetadataBudget, MetadataPressure } from "./budget.js";
import { WriteCredits } from "./credits.js";

const SUITE = "commit beside flush";
const reach = createReach(SUITE, COMMIT_BESIDE_FLUSH_REACH);
const KIB = 1024;
const MIB = 1024 * KIB;

const turns = async (count = 4) => {
  for (let i = 0; i < count; i++) await new Promise<void>((resolve) => setImmediate(resolve));
};
type Outcome = "waits" | "done" | Error;
/** What became of `work`, read without waiting for it. */
function watch(work: Promise<unknown>) {
  const seen: { outcome: Outcome } = { outcome: "waits" };
  const settled = work.then(
    () => void (seen.outcome = "done"),
    (error: unknown) => void (seen.outcome = error as Error),
  );
  return { settled, outcome: () => seen.outcome };
}

const shapes = fc.record({
  cap: fc.constantFrom(20 * MIB, 24 * MIB, 32 * MIB),
  /** Rows the open transaction wrote, in % of the cap. */
  rows: fc.integer({ min: 2, max: 60 }),
  /** The metadata the refused flush needs, in % of what growth may use. */
  flush: fc.integer({ min: 5, max: 100 }),
  /** How much of it the writer already holds, unused, in %. */
  idle: fc.integer({ min: 0, max: 90 }),
  commit: fc.constantFrom(2 * MIB, 4 * MIB, 6 * MIB),
});

it("a COMMIT goes before a flush that waits for memory", async () => {
  for (const seed of seedsFor("next-commit-beside-flush", [0x3d01, 0x3d02, 0x3d03]))
    for (const shape of fc.sample(shapes, { seed, numRuns: 120 })) {
      const label = JSON.stringify({ seed, ...shape });
      const governor = new Governor(shape.cap);
      const ordinary = governor.capBytes - governor.reserveBytes;
      const rows = Math.floor((shape.cap * shape.rows) / 100);
      const need = Math.floor((ordinary * shape.flush) / 100);
      // A transaction whose own COMMIT does not fit is another law's.
      if (rows + shape.commit > ordinary) continue;
      reach.beginHistory();
      const credits = await WriteCredits.open(governor, {
        rows,
        metadata: 0,
        commits: shape.commit,
        merge: 0,
      });
      expect(credits.rows.allocate(rows), label).toBe(true);
      credits.holderChain.transactionOpen = true;
      // The commit window went to other work, as it does between commits at a small cap.
      credits.commits.release(shape.commit);
      const idle = Math.min(Math.floor((need * shape.idle) / 100), ordinary - governor.usedBytes);
      expect(credits.metadata.tryGrow(idle), label).toBe(true);
      // Everything else is held by somebody who lets go later.
      const others = await governor.admit({
        label: "another holder",
        minimumBytes: 0,
        spillable: true,
      });
      expect(others.tryGrow(ordinary - governor.usedBytes), label).toBe(true);

      const budget: MetadataBudget = new MetadataBudget(
        credits.metadata,
        () => 0,
        shape.cap,
        (wanted, funding) =>
          credits.growTo(credits.metadata, wanted, undefined, false, false, undefined, funding),
      );
      credits.bindWorkingMinimum(() => ({ metadata: budget.fundedBytes }));
      let attempts = 0,
        wrote = 0;
      // As the engine runs a flush's metadata step: retried once funded, its credit given back after.
      const flush = watch(
        Promise.resolve(
          budget.retry(
            () => {
              attempts += 1;
              // Another request's reclaim, before the attempt takes what it was funded for.
              credits.reclaimIdleForecasts();
              if (attempts > 4) return;
              if (credits.metadata.held - credits.metadata.allocated < need)
                throw new MetadataPressure(need, credits.metadata.allocated + need);
              wrote += 1;
            },
            () => undefined,
          ),
        ).finally(() => credits.retireMetadataHeadroom(0)),
      );
      await turns();
      expect(flush.outcome(), `${label}: the flush waits`).toBe("waits");
      if (idle > 0) reach.reach("the flush had been funded in part");

      // The law's sums. Growth that may not use the progress reserve fits below it.
      const flushFits = rows + need <= ordinary;
      // An integrity check gives its memory back to a write that waits for memory, and only then:
      // nothing it holds helps a flush that waits for the transaction.
      expect(credits.waitedMs > 0, `${label}: a write waits for memory`).toBe(flushFits);
      const commit = watch(Promise.resolve(credits.prepareCommit()));
      await turns();
      const together = rows + need + shape.commit > ordinary;
      if (!flushFits) reach.reach("the flush above the cap beside the transaction");
      else reach.reach(together ? "together above the cap" : "together within the cap");

      if (!flushFits) {
        const refusal = commit.outcome();
        expect(refusal, `${label}: refused, never left waiting`).toBeInstanceOf(
          MemoryAdmissionError,
        );
        // It fits on its own: rolled back and run again once the flush has written, it finishes.
        expect((refusal as MemoryAdmissionError).overCap, String(refusal)).toBe(false);
        // Asked again beside the same flush, the answer is the same.
        const again = watch(Promise.resolve(credits.prepareCommit()));
        await turns();
        expect(again.outcome(), `${label}: asked again`).toBeInstanceOf(MemoryAdmissionError);
        expect(flush.outcome(), `${label}: the flush goes on`).toBe("waits");
      } else {
        expect(
          commit.outcome() instanceof Error ? String(commit.outcome()) : null,
          `${label}: the COMMIT fits without the flush`,
        ).toBe(null);
        others.close();
        await commit.settled;
        expect(commit.outcome(), label).toBe("done");
        // The commit runs in its window, then gives it back; the transaction is over, its rows stay.
        expect(credits.commits.allocate(shape.commit), label).toBe(true);
        expect(credits.prepareCommit(), label).toBe(undefined);
        credits.commits.free(shape.commit);
      }
      // The transaction ends: a refused COMMIT takes its rows along, a finished one leaves them.
      if (commit.outcome() !== "done") credits.rows.free(rows);
      credits.holderChain.transactionOpen = false;
      others.close();
      credits.notifyReclaimable();
      await flush.settled;
      expect(flush.outcome(), `${label}: the flush ran`).toBe("done");
      expect(wrote, `${label}: written`).toBe(1);
      expect(attempts, `${label}: refused once, then kept what it was given`).toBe(2);
      expect(budget.fundedBytes, label).toBe(0);
      if (credits.rows.allocated > 0) credits.rows.free(credits.rows.allocated);
      credits.close();
      expect(governor.usedBytes, `${label}: everything is given back`).toBe(0);
    }
});

it("a read that only queues behind such a flush is told to retry", async () => {
  // Law: `overCap` names a refusal that repeats on an idle database. This one ends with the
  // transaction the flush waits for.
  const cap = 24 * MIB;
  const governor = new Governor(cap);
  const credits = await WriteCredits.open(governor, {
    rows: 4 * MIB,
    metadata: 0,
    commits: 0,
    merge: 0,
  });
  expect(credits.rows.allocate(4 * MIB)).toBe(true);
  // The engine's own lifetime holding: the reason the refusal used to name.
  const kept = await governor.admit({ label: "kept", minimumBytes: MIB, spillable: false });
  const unregister = governor.registerPermanent(() => MIB);
  credits.holderChain.transactionOpen = true;
  const stop = new AbortController();
  const flush = watch(
    credits.growTo(credits.metadata, cap - governor.reserveBytes - 2 * MIB, stop.signal),
  );
  await turns();
  expect(flush.outcome()).toBe("waits");
  const read = {
    label: "read",
    minimumBytes: 64 * KIB,
    spillable: false,
    holdings: () => ({ grants: [] }),
  };
  const refusal: unknown = await governor.admit(read).then(
    (grant) => {
      grant.close();
      return null;
    },
    (error: unknown) => error,
  );
  if (!(refusal instanceof MemoryAdmissionError)) throw new Error("The read was not refused");
  expect(refusal.overCap, refusal.message).toBe(false);
  expect(refusal.message).toContain("retry once open transactions end");
  credits.holderChain.transactionOpen = false;
  credits.rows.free(4 * MIB);
  credits.notifyReclaimable();
  await flush.settled;
  expect(flush.outcome()).toBe("done");
  (await governor.admit(read)).close();
  unregister();
  kept.close();
  credits.close();
  expect(governor.usedBytes).toBe(0);
});

afterAll(() => {
  reach.assertReached();
});
