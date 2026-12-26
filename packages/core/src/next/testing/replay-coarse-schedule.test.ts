/**
 * A replay whose steps run at once on their coarse bound (write/engine.ts `#replayRows`, #70 round
 * 16) admits, waits and is served exactly as the precise-bound engine does, under generated
 * concurrent schedules of competing admissions.
 *
 * Law: the governor contract (memory/governor.ts rules 2/4/5/7): replay admits a step before it
 * stores it, from the row account's free credit at once or by growth that may wait; competing
 * requests are served in their queues' order. The coarse bound is at least the precise one
 * (write/step-charge-coarse.test.ts), and a step takes it only when it fits the same free credit
 * the precise engine's fast path reads, which grants with no growth and asks no queue. So the
 * precise engine runs that step at once too, and every governor call, grant and wait is the same.
 * A step on its coarse bound never yields (`#replayInsertStep` is synchronous): no other work runs
 * while it runs, so none can see or take the credit it was admitted from.
 *
 * Each case writes a log tail (flushes held, so every row is replayed), then opens two power-loss
 * forks of it on equal governors, one with the precise engine (`REPLAY_ACTIVITY.precise`), with
 * the same schedule: at generated replay steps, a temporary reader takes part of the governor's
 * free credit, a query queues for more than is free (so the governor asks the write path to
 * reclaim), or a reader leaves. Each action records the grants so far, what replay had begun, and
 * whether a step was running on its coarse bound. A replay growth that waits releases every reader.
 * Both opens must record the same, open with every row, and leave nothing held.
 */
import fc from "fast-check";
import { afterEach, beforeEach, expect, it } from "vitest";
import { createReach, REPLAY_COARSE_SCHEDULE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor, type Grant } from "../memory/governor.js";
import { need } from "../write/bytes.js";
import { REPLAY_ACTIVITY } from "../write/engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  onGroupWait,
  powerLossImage,
  rowsOf,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";

const MiB = 1 << 20;
const GROWTH = "complete grow write path";
/** The most a tail's rows take in its memtable, their index keys included. */
const TAIL_BYTES = 6 * MiB;

interface Action {
  readonly step: number;
  readonly kind: "hold" | "queue" | "release";
  readonly part: number;
}
interface Case {
  readonly commits: ReadonlyArray<{ readonly rows: number; readonly length: number }>;
  readonly index: boolean;
  readonly capMiB: number;
  readonly actions: readonly Action[];
}

const cases: fc.Arbitrary<Case> = fc.record({
  // Mostly small commits; a few of up to three wide values (steps the coarse bound does not fit,
  // or does not price).
  commits: fc.array(
    fc.record({
      rows: fc.oneof(
        { arbitrary: fc.integer({ min: 1, max: 8 }), weight: 3 },
        { arbitrary: fc.integer({ min: 9, max: 300 }), weight: 2 },
        // Up to a whole step: a tail past the row account's credit, so its growth may wait.
        { arbitrary: fc.integer({ min: 301, max: 2048 }), weight: 1 },
      ),
      length: fc.oneof(
        { arbitrary: fc.integer({ min: 1, max: 64 }), weight: 4 },
        { arbitrary: fc.integer({ min: 65, max: 4096 }), weight: 2 },
        { arbitrary: fc.integer({ min: 64 * 1024, max: 256 * 1024 }), weight: 1 },
      ),
    }),
    { minLength: 8, maxLength: 40 },
  ),
  index: fc.boolean(),
  capMiB: fc.integer({ min: 24, max: 48 }),
  actions: fc.array(
    fc.record({
      step: fc.integer({ min: 1, max: 12 }),
      kind: fc.constantFrom<Action["kind"]>("hold", "hold", "hold", "queue", "queue", "release"),
      // A share of the free credit; 100 takes all of it.
      part: fc.oneof(
        { arbitrary: fc.integer({ min: 5, max: 99 }), weight: 1 },
        { arbitrary: fc.constant(100), weight: 2 },
      ),
    }),
    { minLength: 2, maxLength: 16 },
  ),
});

const value = (id: number, length: number) => String(id).padEnd(length, "x");

/** Writes the case's tail with its flushes held, and returns the disk as a power loss leaves it. */
async function writeTail(c: Case) {
  const h = new Harness("strict", "sim", undefined, undefined, {
    beforeFlushPublish: () => new Promise<void>(() => undefined),
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    table =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
        })
      ).id ?? 0;
  });
  if (c.index)
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: {
          name: "t_v",
          tableId: table,
          columnIds: [need(path.catalog.table(table)?.columns[1]).id],
          unique: false,
          role: "secondary",
        },
      });
    });
  let id = 0;
  const rows: Array<[number, string]> = [];
  // The tail stays in one memtable (below its 8 MiB, `MEMTABLE_BYTES`): its flush is held.
  let bytes = 0;
  for (const commit of c.commits) {
    const length = commit.rows > 3 ? Math.min(commit.length, 4096) : commit.length;
    const added = commit.rows * (length + 64) * (c.index ? 2 : 1);
    if (bytes + added > TAIL_BYTES) break;
    bytes += added;
    const ids = Array.from({ length: commit.rows }, () => id++);
    const values = ids.map((k) => value(k, length));
    for (const [k, v] of ids.map((k, i) => [k, need(values[i])] as const)) rows.push([k, v]);
    await autocommit(path, (s) => s.table(table).insert(batch(ints(ids), texts(values)), null));
  }
  return { image: powerLossImage(h.disk), table, rows };
}

/** Opens a fork of `image` with the case's schedule; returns what it recorded. */
async function scheduledOpen(
  c: Case,
  tail: Awaited<ReturnType<typeof writeTail>>,
  precise: boolean,
) {
  const h = new Harness("strict", "sim", undefined, powerLossImage(tail.image), {
    logRecycleBytes: 1 << 30,
    merges: { mode: "off" },
  });
  const governor = new Governor(c.capMiB * MiB);
  Object.defineProperty(h, "governor", { value: governor, configurable: true });
  const log: string[] = [];
  const stop = governor.observeGrants((event) => {
    log.push(`grant ${event.label} ${event.source} ${String(event.bytes)}`);
  });
  const readers: Grant[] = [];
  const queued: Array<Promise<null>> = [];
  const abort = new AbortController();
  // An action that runs while a step holds its coarse bound cancels the open at once: the step
  // yielded, and whatever it meets next (a reclaim of its credit, a wait) is not this law's.
  const open = new AbortController();
  h.signal = open.signal;
  const seen = { coarseActions: 0, queued: 0, served: 0 };
  // A replay growth that waits: every reader leaves, and every query served so far.
  const leave = () => {
    for (const reader of readers.splice(0)) reader.close();
  };
  const waits = onGroupWait(governor, GROWTH, leave);
  // The state pin replay prepays (`prepareMetadata`) may wait too.
  const metadataWaits = onGroupWait(governor, `${GROWTH} metadata`, leave);
  let begun = 0;
  const run = (action: Action) => {
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
    const held = REPLAY_ACTIVITY.coarseHeld;
    if (held) {
      seen.coarseActions++;
      open.abort(new Error("Work ran while a replay step held its coarse bound"));
    }
    let result: string;
    if (action.kind === "hold") {
      const reader = governor.tryAdmit({
        label: "temporary reader",
        minimumBytes: Math.max(1, Math.floor((free * action.part) / 100)),
        spillable: false,
      });
      if (reader !== null) readers.push(reader);
      result = reader === null ? "refused" : "held";
    } else if (action.kind === "queue") {
      seen.queued++;
      const request = governor
        .admit({
          label: "queued query",
          minimumBytes: Math.min(
            governor.capBytes - governor.reserveBytes,
            free + action.part * 64 * 1024,
          ),
          spillable: false,
          signal: abort.signal,
        })
        .then(
          (grant) => {
            seen.served++;
            log.push(`served queued query at step ${String(begun)}`);
            // A served query holds what it was granted as a reader does, until a replay growth
            // waits or a reader leaves.
            readers.push(grant);
            return null;
          },
          () => null,
        );
      queued.push(request);
      result = "queued";
    } else {
      const reader = readers.shift();
      reader?.close();
      result = reader === undefined ? "none" : "released";
    }
    log.push(`${action.kind} ${result} at step ${String(begun)} coarse held ${String(held)}`);
  };
  REPLAY_ACTIVITY.precise = precise;
  const coarseBefore = REPLAY_ACTIVITY.coarse;
  REPLAY_ACTIVITY.step = () => {
    begun++;
    for (const action of c.actions) if (action.step === begun) queueMicrotask(() => run(action));
  };
  let error: unknown = null;
  try {
    await h.open();
  } catch (caught) {
    error = caught;
  } finally {
    REPLAY_ACTIVITY.step = null;
    REPLAY_ACTIVITY.precise = false;
    stop();
  }
  const coarse = REPLAY_ACTIVITY.coarse - coarseBefore;
  for (const reader of readers.splice(0)) reader.close();
  abort.abort();
  await Promise.all(queued);
  for (const reader of readers.splice(0)) reader.close();
  let rows: unknown[][] = [];
  if (error === null) {
    try {
      const view = h.path.pin();
      try {
        rows = await rowsOf(view, tail.table);
      } finally {
        view.release();
      }
    } finally {
      await h.close();
    }
  }
  return {
    log,
    outcome:
      error === null
        ? "opened"
        : error instanceof Error
          ? `${error.name}: ${error.message}`
          : "failed",
    rows,
    used: governor.usedBytes,
    waits: waits.waits + metadataWaits.waits,
    begun,
    coarse,
    seen,
  };
}

// A wait nothing releases fails at once, naming its holders, rather than at the test's timeout.
beforeEach(() => {
  Governor.stallAfterMs = 10_000;
});
afterEach(() => {
  Governor.stallAfterMs = null;
  REPLAY_ACTIVITY.step = null;
  REPLAY_ACTIVITY.precise = false;
});

const reach = createReach("replay coarse schedule", REPLAY_COARSE_SCHEDULE_REACH, {
  minimum: 4,
});

for (const seed of seedsFor("next-replay-coarse-schedule", [0x7d01, 0x7d02]))
  it(`replays on coarse bounds as the precise engine does under competing admissions (seed ${String(seed)})`, async () => {
    await fc.assert(
      fc.asyncProperty(cases, async (c) => {
        reach.beginHistory();
        const tail = await writeTail(c);
        const exact = await scheduledOpen(c, tail, true);
        const coarse = await scheduledOpen(c, tail, false);
        expect(exact.coarse, "the precise engine takes no coarse step").toBe(0);
        if (coarse.coarse > 0) reach.reach("coarse step");
        if (coarse.begun > coarse.coarse) reach.reach("precise step");
        if (coarse.seen.queued > 0) reach.reach("admission queued during replay");
        if (coarse.seen.served > 0) reach.reach("admission served during replay");
        if (coarse.waits > 0) reach.reach("replay waited");
        expect(coarse.seen.coarseActions, "no work runs while a step holds its coarse bound").toBe(
          0,
        );
        expect(exact.outcome).toBe("opened");
        expect(coarse.outcome).toBe("opened");
        expect(coarse.log, "the same grants, actions and waits as the precise engine").toEqual(
          exact.log,
        );
        expect(coarse.waits).toBe(exact.waits);
        expect(coarse.begun).toBe(exact.begun);
        expect(coarse.rows).toEqual(tail.rows);
        expect(exact.rows).toEqual(tail.rows);
        expect(coarse.used, "the open leaves nothing held").toBe(0);
        expect(exact.used).toBe(0);
      }),
      // Each history is two opens over a simulated disk: a failure reports its seed and path
      // (replayed with `MINNOW_SEED`) rather than shrinking for minutes.
      { seed, numRuns: 32, endOnFailure: true },
    );
  }, 600_000);

it("reaches the schedules it checks", () => {
  reach.assertReached();
});
