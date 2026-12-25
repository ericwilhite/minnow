/**
 * What the writer must do for a statement that keeps nearly all the memory.
 *
 * Law (next/memory/README.md "Waiting for the caller"): writer growth a statement awaits either
 * gets its memory or is refused with 53200. It never waits for memory only that statement can
 * give back, whichever way it waits: for its own growth, for a flush that needs room, or for a
 * log that a recycle keeps back. Every step a statement can ask of the writer is tried beside
 * every state the writer can be in. (Whole statements against PostgreSQL:
 * testing/sequence-memory-pglite.test.ts.)
 */
import { expect, it } from "vitest";
import {
  createReach,
  BLIND_FIGURE_REACH,
  STATEMENT_OWN_MEMORY_REACH,
} from "../../testing/reach.js";
import { Governor, type Grant } from "../memory/governor.js";
import { taskClock } from "../task.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

type Transaction = Awaited<ReturnType<Awaited<ReturnType<Harness["open"]>>["begin"]>>;
type Statement = ReturnType<Transaction["statement"]>;

const MIB = 1024 * 1024;
const CAP = 40 * MIB;
/** How long the statement gets before the flush beside it may publish. */
const BESIDE_MS = 150;
/**
 * A wait without end is one in which nothing moves: this many ticks in a row. Work that goes on may
 * take as long as its machine needs, but only so many steps: the longest case takes about 1,000.
 */
const TICK_MS = 100;
const STILL_TICKS = 50;
const MOST_STEPS = 20_000;

const OPERATIONS = [
  "insert",
  "insert many",
  "wide insert",
  "update",
  "delete",
  "create table",
  "sequence in a write",
  "sequence in a read",
  "commit",
] as const;
type Operation = (typeof OPERATIONS)[number];
interface Case {
  readonly operation: Operation;
  readonly beside: "nothing" | "a flush" | "a recycle";
  /** What a flush reads for its metadata, beyond what the writer keeps for it. */
  readonly flushNeeds: number;
  /** What the statement leaves free. */
  readonly leaves: number;
  /** The writer's idle forecasts went to an earlier reader. */
  readonly retired: boolean;
  /** Who keeps the rest: the statement, or another owner for good (DDL and COMMIT keep nothing
   * of their own, so they name no holdings). */
  readonly keeper: "the statement" | "another owner";
  /** The writer's figure says that nothing it holds stays, whatever does: no bound refuses a wait
   * for it then, only the quiet watch (`MemoryGovernor.watchQuiet`). */
  readonly blind?: true;
}

const sleep = (ms: number) => new Promise<void>((resolve) => setTimeout(resolve, ms));
/**
 * `work`, or an error when it waits or goes round without end. Sixteen cases share this thread, so
 * the quiet watch may be put off while another one computes (`taskClock.resumed`): not still yet.
 */
async function decided<T>(governor: Governor, work: Promise<T>, what: string): Promise<T> {
  let timer: ReturnType<typeof setInterval> | undefined;
  const first = governor.progressStamp;
  let last = -1;
  let still = 0;
  try {
    return await Promise.race([
      work,
      new Promise<never>((_, reject) => {
        timer = setInterval(() => {
          const moved = governor.progressStamp + taskClock.resumed;
          still = moved === last ? still + 1 : 0;
          last = moved;
          if (still >= STILL_TICKS) reject(new Error(`${what} still waits`));
          else if (governor.progressStamp - first > MOST_STEPS)
            reject(new Error(`${what} goes round without end`));
        }, TICK_MS);
      }),
    ]);
  } finally {
    clearInterval(timer);
  }
}

/** Forty reservations through one statement's buffer; the LSN its rows wait for. */
async function numbers(path: Harness["path"], sequence: number): Promise<number> {
  const output = { repr: "safe" as const, values: new Float64Array(5000) };
  let lsn = 0;
  for (let k = 0; k < 40; k += 1) lsn = await path.sequences.next(sequence, 5000, output, 0);
  expect(output.values[4999]).toBe(200_000);
  return lsn;
}

async function runCase(it: Case, reach: (state: string) => void): Promise<void> {
  const name = JSON.stringify(it);
  let hold = false;
  /** The flushes held back before they publish. */
  const waiting: Array<() => void> = [];
  let flushNeeds = 0;
  const harness = new Harness("strict", "memory", 4, undefined, {
    flushMetadataBytes: () => flushNeeds,
    beforeFlushPublish: () =>
      hold ? new Promise<void>((resolve) => void waiting.push(resolve)) : Promise.resolve(),
  });
  const governor = new Governor(CAP);
  Object.defineProperty(harness, "governor", { value: governor });
  const path = await harness.open();
  let table = 0;
  let sequence = 0;
  const insert = (ids: number[], value: string) =>
    autocommit(path, (statement) =>
      statement.table(table).insert(batch(ints(ids), texts(ids.map(() => value))), null),
    );
  await autocommit(path, async (statement) => {
    table =
      (
        await statement.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
        })
      ).id ?? 0;
    sequence =
      (
        await statement.changeCatalog({
          kind: "createSequence",
          sequence: {
            name: "s",
            start: 1n,
            increment: 1n,
            min: 1n,
            max: 10_000_000n,
            cycle: false,
            ownedBy: null,
          },
        })
      ).id ?? 0;
  });
  await insert([-1, -2], "a");
  if (it.operation !== "sequence in a read") await path.quiesce();
  if (it.retired) {
    const large = await governor
      .admit({
        label: "a large read",
        minimumBytes: governor.capBytes - governor.reserveBytes - 4 * MIB,
        spillable: false,
        signal: AbortSignal.timeout(2000),
      })
      .catch(() => null);
    large?.close();
    if (large !== null) reach("the writer's idle memory was given away");
  }
  flushNeeds = it.flushNeeds;
  if (it.beside === "a flush") {
    hold = true;
    for (let id = 0; id < 5; id += 1) await insert([id], "v".repeat(100));
    for (let turn = 0; turn < 100 && waiting.length === 0; turn += 1) await sleep(2);
  }

  const reads = it.operation === "sequence in a read";
  let recycle: Promise<void> | undefined;
  if (reads && it.beside === "a recycle") recycle = path.recycleLog();
  let transaction: Transaction | undefined;
  let statement: Statement | undefined;
  let found: Awaited<ReturnType<typeof locatedRowsOf>> = [];
  if (!reads) {
    transaction = await path.begin();
    const view = path.pin();
    try {
      found = await locatedRowsOf(view, table);
    } finally {
      view.release();
    }
    statement = transaction.statement({ rules });
  }
  const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - it.leaves;
  const kept: Grant | null =
    free > 0
      ? governor.tryAdmit({ label: "the statement", minimumBytes: free, spillable: false })
      : null;
  reach(it.leaves === 0 ? "nothing free" : "some memory free");
  reach(`kept by ${it.keeper}`);
  const forGood = it.keeper === "another owner";
  const keptBytes = kept?.held ?? 0;
  const unregister = forGood
    ? governor.registerPermanent(() => keptBytes, "another owner", kept ?? undefined)
    : undefined;
  const holdings = forGood
    ? undefined
    : () => {
        const { grants, pins } = path.writerHoldings();
        return {
          grants: kept === null ? [] : [kept],
          lent:
            it.blind === true
              ? { grants, ...(pins === undefined ? {} : { pins }), retained: () => 0 }
              : path.writerHoldings(),
        };
      };
  if (statement !== undefined && holdings !== undefined) statement.waitHoldings = holdings;
  if (!reads && it.beside === "a recycle") recycle = path.recycleLog();

  const [first = { locator: 0 }] = found;
  const work = async (): Promise<void> => {
    if (reads) {
      await path.durable(await numbers(path, sequence));
      return;
    }
    if (statement === undefined || transaction === undefined) throw new Error("No statement");
    const target = statement.table(table);
    switch (it.operation) {
      case "insert":
      case "commit":
        await target.insert(batch(ints([100]), texts(["x"])), null);
        break;
      case "insert many":
        for (let id = 100; id < 140; id += 5) {
          const ids = Array.from({ length: 5 }, (_, k) => id + k);
          await target.insert(batch(ints(ids), texts(ids.map(() => "y".repeat(60_000)))), null);
        }
        break;
      case "wide insert":
        await target.insert(batch(ints([100]), texts(["z".repeat(3 * MIB)])), null);
        break;
      case "update":
        await statement
          .table(table, { assigned: [2] })
          .update(batch(locators([first.locator], table), texts(["u"])), null);
        break;
      case "delete":
        await target.delete(batch(locators([first.locator], table)), null);
        break;
      case "create table":
        await statement.changeCatalog({
          kind: "createTable",
          table: tableInput("u", [column("id", INT, false)]),
        });
        break;
      case "sequence in a write":
        await numbers(path, sequence);
        break;
    }
    if (it.operation === "commit") {
      await statement.end();
      await transaction.commit(null, holdings);
    }
  };
  const answer = work().then(
    () => "completes",
    (error: unknown) => {
      if ((error as { sqlState?: string }).sqlState !== "53200") throw error;
      return "refused";
    },
  );
  try {
    // First beside the flush as it stands, then with the flush free to go on.
    const early = await Promise.race([answer, sleep(BESIDE_MS)]);
    hold = false;
    for (const go of waiting.splice(0)) go();
    const outcome = early ?? (await decided(governor, answer, name));
    reach(outcome);
    // A sequence's own log always has its room.
    if (it.operation.startsWith("sequence")) expect(outcome, name).toBe("completes");
    reach(it.operation);
    if (it.beside === "a flush") reach("beside a running flush");
    if (it.beside === "a recycle") reach("beside a recycle");
    if (it.flushNeeds > MIB) reach("beside a flush that needs more memory");
    if (outcome === "refused" && it.flushNeeds > 0)
      reach("refused beside a flush that waits for it");
  } finally {
    unregister?.();
    kept?.close();
    const ended = await answer.catch(() => undefined);
    if (it.operation !== "commit" || ended !== "completes") {
      statement?.rollback();
      transaction?.rollback();
    }
  }
  await decided(governor, recycle ?? Promise.resolve(), `the recycle of ${name}`);
  if (path.maintenance.stages > 0) reach("rows staged");
  if (path.maintenance.recyclesAbandoned > 0) reach("a recycle gave its frames back");
  expect(path.failure, name).toBeNull();
  await decided(governor, harness.close(), `the close of ${name}`);
  expect(governor.usedBytes, name).toBe(0);
}

it("is decided for every step beside every flush and recycle", { timeout: 120_000 }, async () => {
  const cases: Case[] = [];
  for (const operation of OPERATIONS)
    for (const beside of ["nothing", "a flush", "a recycle"] as const)
      for (const flushNeeds of [0, 16 * 1024, 4 * MIB])
        for (const leaves of [0, 64 * 1024, 2 * MIB])
          for (const retired of [false, true])
            for (const keeper of ["the statement", "another owner"] as const)
              // A flush that needs more than will ever be free again fails the store, whatever
              // waits for it: another owner leaves room for one.
              if (keeper === "the statement" || (flushNeeds === 0 && leaves === 2 * MIB))
                cases.push({ operation, beside, flushNeeds, leaves, retired, keeper });
  const reach = createReach<string>("statements that keep memory", STATEMENT_OWN_MEMORY_REACH);
  reach.beginHistory();
  const failures: string[] = [];
  let next = 0;
  await Promise.all(
    Array.from({ length: 16 }, async () => {
      for (;;) {
        const it = cases[next++];
        if (it === undefined) return;
        await runCase(it, (state) => {
          reach.reach(state);
        }).catch((error: unknown) => failures.push(String(error)));
      }
    }),
  );
  expect(failures).toEqual([]);
  reach.assertReached();
});

it("is decided when the writer's figure leaves out what stays", { timeout: 120_000 }, async () => {
  const reach = createReach<string>("statements beside a blind figure", BLIND_FIGURE_REACH);
  const states = new Set<string>(BLIND_FIGURE_REACH);
  reach.beginHistory();
  // One at a time: work of another database in this worker puts the watch off.
  for (const operation of ["insert many", "wide insert", "update", "commit"] as const)
    for (const beside of ["nothing", "a flush", "a recycle"] as const)
      for (const leaves of [64 * 1024, 2 * MIB])
        await runCase(
          {
            operation,
            beside,
            leaves,
            flushNeeds: 4 * MIB,
            retired: true,
            keeper: "the statement",
            blind: true,
          },
          (state) => {
            if (states.has(state)) reach.reach(state);
          },
        );
  reach.assertReached();
});
