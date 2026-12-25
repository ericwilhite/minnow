/**
 * The writer's background growth (a flush's metadata) beside an open transaction.
 *
 * Law (memory/README.md, "The backstop" and the row step's hold): what an open transaction keeps is
 * finite, since its end frees it. The writer's own work waits for that and never fails beside it;
 * a statement that waits for the work is the one refused. Once no transaction is open, a growth
 * whose complete minimum is above the cap can never be served, and is refused (53200).
 */
import { expect, it, onTestFinished } from "vitest";
import { Governor } from "../memory/governor.js";
import { WriteCredits } from "./credits.js";

const MiB = 1 << 20;

/** A writer whose open transaction has `rows` bytes in memory, and a flush's metadata growth of
 * `step` bytes, as `MetadataBudget` asks it: with no statement named. */
async function setting(rows: number) {
  const governor = new Governor(20 * MiB);
  const ordinary = governor.capBytes - governor.reserveBytes;
  const credits = await WriteCredits.open(governor, {
    rows: MiB,
    metadata: 0,
    commits: 0,
    merge: 0,
  });
  let stored = 0;
  const free = () => {
    credits.rows.free(stored);
    credits.reclaimRows();
    stored = 0;
  };
  onTestFinished(() => {
    free();
    credits.close();
    expect(governor.usedBytes).toBe(0);
  });
  expect(credits.rows.tryGrow(rows - credits.rows.held)).toBe(true);
  expect(credits.rows.allocate(rows)).toBe(true);
  stored = rows;
  credits.holderChain.transactionOpen = true;
  const grow = (step: number, statementWaits = false) => {
    const seen: string[] = [];
    const growth = credits.growTo(credits.metadata, step, undefined, false, statementWaits);
    const settled = growth.then(
      () => seen.push("served"),
      (error: unknown) => seen.push((error as { code?: string }).code ?? String(error)),
    );
    return { seen, settled };
  };
  return { governor, credits, ordinary, free, grow };
}

const turns = async () => {
  for (let i = 0; i < 5; i++) await new Promise((resolve) => setImmediate(resolve));
};

it("waits beside an open transaction's rows, and is served once they are freed", async () => {
  const { governor, credits, ordinary, free, grow } = await setting(16 * MiB);
  const flush = grow(ordinary - 16 * MiB + 1);
  await turns();
  expect(flush.seen, "neither served nor refused").toEqual([]);
  expect(credits.queuedBackground).toBe(1);
  free();
  await flush.settled;
  expect(flush.seen).toEqual(["served"]);
  expect(governor.queueLengths.holders).toBe(0);
});

it("is refused once the transaction ended and it is still above the cap", async () => {
  const { credits, ordinary, grow } = await setting(16 * MiB);
  const flush = grow(ordinary - 16 * MiB + 1);
  await turns();
  expect(flush.seen).toEqual([]);
  // Committed: the rows stay, and nothing else frees them.
  credits.holderChain.transactionOpen = false;
  credits.notifyReclaimable();
  await turns();
  expect(flush.seen).toEqual(["MINNOW_MEMORY_ADMISSION"]);
  expect(credits.queuedBackground).toBe(0);
});

it("refuses the transaction's own growth above the cap at once", async () => {
  const { credits, ordinary, grow } = await setting(16 * MiB);
  const own = grow(ordinary - 16 * MiB + 1, true);
  await turns();
  expect(own.seen).toEqual(["MINNOW_MEMORY_ADMISSION"]);
  expect(credits.queuedOwnWork).toBe(0);
});

it("neither counts nor asks for what a waiting row step still lacks", async () => {
  const { governor, credits, ordinary, grow } = await setting(8 * MiB);
  credits.holderChain.transactionOpen = false;
  // The step waits for 9 MiB more than the 8 it holds: with those the growth would be above the cap.
  const release = credits.holdRowsWhileWaiting(9 * MiB);
  expect(17 * MiB + 2 * MiB).toBeGreaterThan(ordinary);
  const other = await governor.admit({
    label: "another query",
    minimumBytes: ordinary - 9 * MiB,
    spillable: false,
  });
  const flush = grow(2 * MiB);
  await turns();
  expect(flush.seen, "waits for the other query").toEqual([]);
  other.close();
  await flush.settled;
  expect(flush.seen).toEqual(["served"]);
  expect(credits.rows.held, "the step's deficit is its own request's").toBe(8 * MiB);
  release();
});
