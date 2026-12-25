/**
 * A writer's turn, and a refused statement's one retry, beside a cursor nobody reads.
 *
 * Law (next/memory/README.md, "The backstop" and "A flush"): what waits for the writer's own work
 * (a recycle or a compaction that holds the turn, a flush of idle rows) is refused with 53200,
 * `overCap: false`, when that work waits for memory the cursor keeps. It never waits for the
 * cursor's reader. Once the cursor ends, the work runs and a new writer gets its turn.
 */
import { expect, it } from "vitest";
import { createReach, PARKED_CURSOR_TURN_REACH } from "../../testing/reach.js";
import { Governor } from "../memory/governor.js";
import { autocommit, batch, column, Harness, INT, ints, tableInput } from "./test-support.js";

const MIB = 1024 * 1024;
const CAP = 40 * MIB;
const DEADLINE_MS = 5_000;

interface Case {
  readonly wait: "a writer's turn" | "a statement's retry";
  /** What a flush reads for its metadata, beyond what the writer keeps for it. */
  readonly flushNeeds: number;
  /** What the cursor leaves free. */
  readonly leaves: number;
}

async function decided<T>(work: Promise<T>, what: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const late = new Promise<never>((_, reject) => {
    timer = setTimeout(() => {
      reject(new Error(`${what} still waits`));
    }, DEADLINE_MS);
  });
  try {
    return await Promise.race([work, late]);
  } finally {
    clearTimeout(timer);
  }
}

async function runCase(it: Case, reach: (state: string) => void): Promise<void> {
  const name = JSON.stringify(it);
  let flushNeeds = 0;
  const harness = new Harness("strict", "memory", undefined, undefined, {
    flushMetadataBytes: () => flushNeeds,
  });
  const governor = new Governor(CAP);
  Object.defineProperty(harness, "governor", { value: governor });
  const path = await harness.open();
  let table = 0;
  const insert = (from: number) =>
    autocommit(path, (statement) =>
      statement
        .table(table)
        .insert(batch(ints(Array.from({ length: 40_000 }, (_, k) => from + k))), null),
    );
  await autocommit(path, async (statement) => {
    const made = await statement.changeCatalog({
      kind: "createTable",
      table: tableInput("t", [column("id", INT, false)]),
    });
    table = made.id ?? 0;
  });
  await insert(0);
  flushNeeds = it.flushNeeds;

  // Every idle forecast of the writer goes to the cursor, whose reader has stopped.
  const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - it.leaves;
  const cursor = await governor.admit({
    label: "a cursor",
    minimumBytes: free,
    spillable: false,
  });
  const unpark = governor.waitForCaller(() => ({ grants: [cursor] }));
  const recycle = it.wait === "a writer's turn" ? path.recycleLog() : Promise.resolve();
  const work: Promise<unknown> =
    it.wait === "a writer's turn"
      ? path.begin().then((transaction) => {
          transaction.rollback();
        })
      : path.reclaimIdleForRetry();
  const answer = work.then(
    () => "went on",
    (error: unknown) => {
      expect(error, name).toMatchObject({ sqlState: "53200", overCap: false });
      return "refused";
    },
  );
  try {
    reach(`${it.wait} ${await decided(answer, name)}`);
  } finally {
    unpark();
    cursor.close();
  }
  await decided(recycle, `the recycle of ${name}`);
  await decided(insert(100_000), `the next writer of ${name}`);
  await decided(path.quiesce(), `the writer of ${name}`);
  expect(path.failure, name).toBeNull();
  await decided(harness.close(), `the close of ${name}`);
  expect(governor.usedBytes, name).toBe(0);
}

it("ends without the cursor's reader", { timeout: 120_000 }, async () => {
  const reach = createReach<string>("turns beside a parked cursor", PARKED_CURSOR_TURN_REACH);
  reach.beginHistory();
  for (const wait of ["a writer's turn", "a statement's retry"] as const)
    for (const flushNeeds of [0, 4 * MIB, 8 * MIB, 16 * MIB])
      for (const leaves of [0, 64 * 1024, 2 * MIB])
        await runCase({ wait, flushNeeds, leaves }, (state) => {
          reach.reach(state);
        });
  reach.assertReached();
});
