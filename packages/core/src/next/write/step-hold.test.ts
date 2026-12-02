/**
 * A write step keeps the rows it was admitted until it has stored them (R* PR 3a, G1): a request
 * queued behind it, served from what a finite holder frees, never reclaims them first.
 *
 * Before, `#waitForRows` released its floor when the wait was served, and the step appended a
 * turn later. A request R queued behind the step was served by the same drain or the next, and
 * its reclaim took the step's idle rows back: the step was refused part way, 53200 "write path
 * memtable … (2097152 bytes, 0 available)", although it completes alone. The step's hold now
 * runs from `admit` to its last allocation (`stepStored`); the wait refreshes it, and a hold's
 * release clears the floor only while it is still the newest (`holdRowsWhileWaiting`, by
 * identity).
 *
 * Law (GOVERNOR-WAIT-POLICY point 5; design note §7, "hold the step's protection until use"):
 * a step that completes alone completes beside other waiting work; refused only before its
 * effect, typed, when it could never be served. PostgreSQL statement atomicity.
 *
 * The pressure is placed directly, as in row-wait.test.ts: the writer's idle credit is allocated,
 * and another holder takes all free memory but 64 KiB (the step's metadata) after the statement
 * starts. The step waits; R queues; the holder closes. INSERT, and UPDATE (its new row versions
 * go through the same admission and append).
 */
import fc from "fast-check";
import { afterEach, expect, it } from "vitest";
import type { Snapshot } from "../access/snapshot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { Governor, type Grant } from "../memory/governor.js";
import { createReach, STEP_HOLD_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { need } from "./bytes.js";
import { WriteCredits } from "./credits.js";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

const MiB = 1 << 20;
const PENDING = Symbol("pending");
const FREE = { allocate: () => true, free: () => undefined };
const within = <T>(work: Promise<T>, ms: number) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);
const sleep = (ms: number) =>
  new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
const answerOf = (error: unknown) => {
  const { name, sqlState, message } = error as {
    name?: string;
    sqlState?: string;
    message?: string;
  };
  return `${String(name)} ${sqlState ?? ""} ${String(message).slice(0, 120)}`;
};

afterEach(() => {
  Governor.stallAfterMs = null;
});

/** The row locators of `ids` in `view` (primary-key probes). */
async function locate(view: Snapshot, t: number, ids: readonly number[]): Promise<number[]> {
  const keys = new KeyBatch(FREE);
  encodeKeyBatch(
    "equality",
    [{ vector: ints(ids), direction: "asc", nulls: "first" }],
    { length: ids.length, selection: null },
    keys,
  );
  const out = {
    probes: new Int32Array(ids.length + 1),
    locators: new Float64Array(ids.length + 1),
    count: 0,
  };
  await view.index(t, need(view.catalog.table(t)?.primaryKey)).probe(keys, out);
  keys.close();
  return Array.from(out.locators.subarray(0, out.count));
}

interface History {
  readonly kind: "insert" | "update";
  readonly rows: number;
  /** Each row's value, in bytes. */
  readonly width: number;
  readonly memtableRows: number | undefined;
  /** R's ask, as a share of what the finite holder frees. */
  readonly share: number;
  /** The metadata account cut to one rollback pin above its allocations: the step's metadata
   * minimum then waits before its rows are funded (its relief's growth lands in the drain that
   * also serves R). */
  readonly tightMetadata?: boolean;
  /** The writer keeps idle row credit that covers the step (an earlier write's, flushed) instead of
   * having it allocated away: R can be served only by reclaiming it. */
  readonly idleRows?: boolean;
  /** R keeps its grant until the step has settled (a long-running reader), instead of closing it
   * once served. */
  readonly rHolds?: boolean;
  /** Committed rows left in the live memtable before the statement (its relief flushes them),
   * `width` wide or one byte (`preWide`); earlier rows are flushed first. */
  readonly preRows?: number;
  readonly preWide?: boolean;
  /** Metadata each flush charges while it writes its groups beside the step
   * (`tuning.flushMetadataBytes`): at 512 KiB and above, more than the writer's idle credit, so
   * the flush's metadata account must grow. */
  readonly flushMetadata?: number;
  /** Free memory the other holder leaves beside the step's metadata (default 64 KiB). */
  readonly leftKiB?: number;
}

interface Outcome {
  readonly step: string;
  readonly waited: boolean;
  readonly r: string;
  /** The write path's failure afterwards (`path.failure`), or "null". */
  readonly failure: string;
  /** Flushes during the step; pins its freezes funded from its hold. */
  readonly flushes: number;
  readonly pins: number;
}

/** One history: R queued behind the waiting step, or (`withR` false) the step alone. */
async function history(h: History, withR = true, released?: () => void): Promise<Outcome> {
  Governor.stallAfterMs = 5_000;
  let flushing = false;
  const harness = new Harness("strict", "memory", h.memtableRows, undefined, {
    flushMetadataBytes: () => (flushing ? (h.flushMetadata ?? 0) : 0),
  });
  const governor = new Governor(32 * MiB);
  Object.defineProperty(harness, "governor", { value: governor });
  const path: WritePathImpl = await harness.open();
  const undo: Array<() => void> = [];
  let other: Grant | null = null;
  try {
    let t = 0;
    await autocommit(path, async (s) => {
      t =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("id", INT, false), column("v", TEXT)]),
          })
        ).id ?? 0;
    });
    const ids = Array.from({ length: h.rows }, (_, i) => i + 1);
    let idle = 0;
    if (h.idleRows === true) {
      // An earlier write of the same size, flushed: its row credit stays with the writer, idle.
      await autocommit(path, async (s) => {
        const w =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput("w", [column("id", INT, false), column("v", TEXT)]),
            })
          ).id ?? 0;
        await s.table(w).insert(batch(ints(ids), texts(ids.map(() => "w".repeat(h.width)))), null);
      });
      await path.runMaintenance();
      const rows = path.writerHoldings().grants[0];
      idle = rows === undefined ? 0 : rows.held - rows.allocated - rows.loaned;
    }
    if (h.kind === "update")
      await autocommit(path, async (s) => {
        await s.table(t).insert(batch(ints(ids), texts(ids.map(() => "x"))), null);
      });
    const preRows = h.preRows ?? 0;
    if (h.preRows !== undefined) await path.runMaintenance();
    if (preRows > 0) {
      const pre = Array.from({ length: preRows }, (_, i) => 1000 + i);
      const value = "p".repeat(h.preWide === false ? 1 : h.width);
      await autocommit(path, async (s) => {
        await s.table(t).insert(batch(ints(pre), texts(pre.map(() => value))), null);
      });
    }
    flushing = true;
    const tx = await path.begin();
    const statement = tx.statement({ rules });
    let result = "pending";
    try {
      statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
      const located = h.kind === "update" ? await locate(statement.view, t, ids) : [];
      // No idle credit of the writer's own (rows, commits, merge), and no free memory but the
      // step's metadata: another holder, finite, takes it.
      const [rows, metadata, commits, merge] = path.writerHoldings().grants;
      for (const grant of h.idleRows === true ? [commits, merge] : [rows, commits, merge]) {
        if (grant === undefined) continue;
        const idle = grant.held - grant.allocated - grant.loaned;
        if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
      }
      if (h.tightMetadata === true && metadata !== undefined) {
        const idle = metadata.held - metadata.allocated - metadata.loaned - 346;
        if (idle > 0 && metadata.allocate(idle)) undo.push(() => metadata.free(idle));
      }
      const free =
        governor.capBytes - governor.reserveBytes - governor.usedBytes - (h.leftKiB ?? 64) * 1024;
      other = governor.tryAdmit({ label: "another holder", minimumBytes: free, spillable: false });
      if (other === null) throw new Error("the other holder");
      const waitsBefore = path.maintenance.rowWaits;
      const flushesBefore = path.maintenance.flushes;
      const pinsBefore = path.maintenance.stepPins;
      const values = texts(ids.map(() => "w".repeat(h.width)));
      const v = need(path.catalog.table(t)?.columns[1]).id;
      const write = Promise.resolve(
        h.kind === "insert"
          ? statement.table(t).insert(batch(ints(ids), values), null)
          : statement.table(t, { assigned: [v] }).update(batch(locators(located, t), values), null),
      ).then(
        () => "written",
        (error: unknown) => answerOf(error),
      );
      const early = await within(write, 200);
      const waited = path.maintenance.rowWaits > waitsBefore;
      // R queues behind the waiting step, asking a share of what the holder will free (and, with
      // the writer's rows idle, half of them: served only by reclaiming them).
      let r = "none";
      let rGrant: Grant | null = null;
      const asked = Math.max(1, Math.floor(h.share * free + idle / 2));
      const queued =
        early === PENDING && withR
          ? governor.admit({ label: "R", minimumBytes: asked, spillable: false }).then(
              (grant) => {
                r = "served";
                if (h.rHolds === true && result === "pending") rGrant = grant;
                else grant.close();
              },
              (error: unknown) => {
                r = answerOf(error);
              },
            )
          : Promise.resolve();
      await sleep(10);
      other.close();
      other = null;
      released?.();
      for (const step of undo.splice(0)) step();
      const settled = await within(write, 8_000);
      result = settled === PENDING ? "pending" : settled;
      const flushes = path.maintenance.flushes - flushesBefore;
      const pins = path.maintenance.stepPins - pinsBefore;
      (rGrant as Grant | null)?.close();
      // The step's hold ends with it, stored or failed: never left on the row account.
      if (result !== "pending") expect(path.stepHeld, "the step's hold released").toBe(false);
      if (result === "written") {
        await statement.end();
        await tx.commit(null);
      } else {
        statement.rollback();
        tx.rollback();
      }
      // The statement has ended: R is served, or refused typed, never left waiting.
      await within(queued, 6_000);
      if (result === "written") {
        const view = path.pin();
        try {
          const stored = (await rowsOf(view, t))
            .filter((row) => Number(row[0]) < 1000)
            .map((row) => [row[0], String(row[1]).length]);
          expect(stored, "every row the step wrote").toEqual(ids.map((id) => [id, h.width]));
        } finally {
          view.release();
        }
      }
      const failure = path.failure === null ? "null" : answerOf(path.failure);
      return { step: result, waited, r, failure, flushes, pins };
    } finally {
      if (result === "pending") {
        statement.rollback();
        tx.rollback();
      }
    }
  } finally {
    other?.close();
    for (const step of undo) step();
    await harness.close();
  }
}

for (const kind of ["insert", "update"] as const)
  it(`keeps a waiting ${kind} step's rows from a request queued behind it, to its last append`, async () => {
    const outcome = await history({ kind, rows: 4, width: MiB, memtableRows: 2, share: 0.9 });
    expect(outcome.waited, "the step waited for its rows").toBe(true);
    expect(outcome.step, "written, never refused part way").toBe("written");
    expect(outcome.r, "R served once the statement ended").toBe("served");
    expect(outcome.failure, "the write path stays usable").toBe("null");
  }, 60_000);

// The hold starts at `admit`, not when the rows are funded: here the step's metadata minimum
// waits first, and the drain that grants its relief's rows serves R in the same pass.
it("keeps a step's rows when its metadata step waits first", async () => {
  const outcome = await history({
    kind: "insert",
    rows: 4,
    width: MiB,
    memtableRows: 2,
    share: 0.6,
    tightMetadata: true,
  });
  expect(outcome.step, "written, never refused part way").toBe("written");
  expect(outcome.r, "R served once the statement ended").toBe("served");
  expect(outcome.failure, "the write path stays usable").toBe("null");
}, 60_000);

// The hold covers the step before its rows are funded: here the writer's idle credit covers them,
// the metadata minimum waits first, and R, queued behind, could be served only by reclaiming that
// credit. Taken, R keeps it while the step waits for rows, and the step stalls and is refused.
it("keeps a step's idle row credit while its metadata step waits", async () => {
  const outcome = await history({
    kind: "insert",
    rows: 4,
    width: MiB,
    memtableRows: 2,
    share: 0.5,
    tightMetadata: true,
    idleRows: true,
    rHolds: true,
  });
  expect(outcome.step, "written, never refused part way").toBe("written");
  expect(outcome.r, "R served once the statement ended").toBe("served");
  expect(outcome.failure, "the write path stays usable").toBe("null");
}, 60_000);

/** A step's histories beside R that also complete alone, checked against what it may answer. */
function lawsOf(beside: Outcome, alone: Outcome | null): string[] {
  const wrong: string[] = [];
  // Completes alone: completes beside R (a step that waits for a finite holder is served once it
  // releases). Never fails the write path; R settles once the statement has ended.
  if (beside.step !== "written" && alone?.step === "written") wrong.push("the step completes");
  // A step that stalls alone stalls beside R too, and is not this law's: a step waiting for more
  // than its own write path's holdings leave below the cap is pre-existing (#89 r2 Limits).
  for (const outcome of alone === null ? [beside] : [beside, alone])
    if (outcome.failure !== "null") wrong.push("the write path stays usable");
  if (beside.r !== "none" && beside.r !== "served" && !beside.r.includes(" 53200 "))
    wrong.push("R served or refused typed");
  return wrong;
}

async function besideAndAlone(h: History) {
  const beside = await history(h);
  // Alone only when beside did not complete: the law compares them.
  const alone = beside.step === "written" ? null : await history(h, false);
  return { beside, alone, wrong: lawsOf(beside, alone) };
}

// Pinned histories of the generator below (#89 r2 review): each completes alone, and beside R.
const PINNED: ReadonlyArray<readonly [string, History]> = [
  // P1: relief flushes a memtable whose metadata must grow; the step's full need, held through
  // relief, counted beside the flushing rows, and the growth was refused as above the cap.
  [
    "a flush whose metadata grows during the step's relief",
    {
      kind: "update",
      rows: 4,
      width: MiB,
      memtableRows: 2,
      share: 0.6,
      idleRows: true,
      preRows: 1,
      flushMetadata: 2 * MiB,
    },
  ],
  // H7: relief flushes committed rows, and its last drain serves R; held only once `admit`
  // resumed, the rows were reclaimed first.
  [
    "relief flushing committed rows (INSERT)",
    {
      kind: "insert",
      rows: 5,
      width: MiB,
      memtableRows: 8,
      share: 0.9,
      idleRows: true,
      preRows: 4,
    },
  ],
  // H2: without the idle-credit hold from the start of `admit`, the reclaim for the step's own
  // relief returned the rows it already held, and it asked for them again until the stall detector.
  [
    "the idle credit kept through relief, flushing committed rows",
    {
      kind: "update",
      rows: 9,
      width: MiB / 2,
      memtableRows: 4,
      share: 0.6,
      idleRows: true,
      preRows: 7,
      leftKiB: 512,
    },
  ],
  [
    "relief flushing committed rows (UPDATE)",
    {
      kind: "update",
      rows: 5,
      width: MiB,
      memtableRows: 8,
      share: 0.9,
      idleRows: true,
      preRows: 8,
    },
  ],
  // G2: a step crossing memtables reserves a rollback pin (346 bytes) per memtable it freezes;
  // the metadata account could not grow for it past R, queued.
  [
    "a rollback pin while R is queued (INSERT)",
    {
      kind: "insert",
      rows: 4,
      width: MiB,
      memtableRows: 2,
      share: 0.9,
      preRows: 1,
      preWide: false,
    },
  ],
  [
    "a rollback pin while R is queued (UPDATE)",
    {
      kind: "update",
      rows: 4,
      width: MiB,
      memtableRows: 2,
      share: 0.9,
      preRows: 1,
      preWide: false,
    },
  ],
  [
    "a rollback pin after relief flushed committed rows",
    { kind: "insert", rows: 5, width: MiB / 2, memtableRows: 2, share: 0.9, preRows: 4 },
  ],
];

for (const [label, h] of PINNED)
  it(`completes beside R as alone: ${label}`, async () => {
    const { beside, alone, wrong } = await besideAndAlone(h);
    expect({ wrong, beside: beside.step, alone: alone?.step }).toEqual({
      wrong: [],
      beside: "written",
      alone: undefined,
    });
  }, 60_000);

it("keeps every waiting step's rows from requests queued behind it, generated", async () => {
  const reach = createReach("step hold", STEP_HOLD_REACH);
  const wrong: unknown[] = [];
  for (const seed of seedsFor("next-step-hold", [0x3a01, 0x3a02]))
    for (const h of fc.sample(
      fc
        .record<History>({
          kind: fc.constantFrom("insert", "update"),
          rows: fc.integer({ min: 1, max: 10 }),
          width: fc.constantFrom(MiB / 4, MiB / 2, MiB),
          memtableRows: fc.constantFrom(2, 4, 8, undefined),
          // R's share: below 0.6 it fits beside the step's rows, and nothing is at stake.
          share: fc.constantFrom(0.6, 0.75, 0.9, 0.95),
          tightMetadata: fc.boolean(),
          // Idle credit usually funds the step at once: a third of the histories.
          idleRows: fc.constantFrom(false, false, true),
          rHolds: fc.boolean(),
          // Committed rows its relief flushes (#89 r2 review P2-1), wide or not.
          preRows: fc.constantFrom(undefined, 0, 1, 2, 4, 8),
          preWide: fc.boolean(),
          // A flush whose metadata must grow beside the step (P1), half the histories.
          flushMetadata: fc.constantFrom(0, 0, 512 * 1024, 2 * MiB),
          leftKiB: fc.constantFrom(64, 64, 512),
        })
        .filter(
          // Within the 32 MiB cap: the step up to 6 MiB, with its committed rows up to 14 MiB.
          (h) =>
            h.rows * h.width <= 6 * MiB &&
            (h.rows + (h.preWide === false ? 0 : (h.preRows ?? 0))) * h.width <= 14 * MiB,
        ),
      { seed, numRuns: 24 },
    )) {
      reach.beginHistory();
      const outcome = await besideAndAlone(h);
      const { beside } = outcome;
      for (const law of outcome.wrong)
        wrong.push({ seed, ...h, beside, alone: outcome.alone, law });
      reach.reach(h.kind === "insert" ? "an INSERT step" : "an UPDATE step");
      if (beside.waited) reach.reach("a step that waited for its rows");
      if (beside.waited && beside.r !== "none") reach.reach("a request queued behind it");
      if (beside.waited && beside.r === "served") reach.reach("the request served after it");
      if (h.memtableRows !== undefined && h.rows > h.memtableRows)
        reach.reach("a step crossing memtables");
      if (h.tightMetadata === true && beside.r !== "none")
        reach.reach("a step whose metadata minimum was tight");
      if (h.idleRows === true && beside.r !== "none")
        reach.reach("a step whose rows were idle credit when it began");
      if (h.rHolds === true && beside.r === "served") reach.reach("a request that kept its grant");
      if ((h.preRows ?? 0) > 0 && beside.flushes > 0 && beside.r !== "none")
        reach.reach("a step whose relief flushed committed rows");
      if ((h.flushMetadata ?? 0) >= 512 * 1024 && beside.flushes > 0 && beside.r !== "none")
        reach.reach("a flush whose metadata outgrew the writer's idle credit beside a step");
      if (beside.pins > 0 && beside.step === "written")
        reach.reach("a step's rollback pin funded from its hold");
    }
  expect(wrong).toEqual([]);
  reach.assertReached();
}, 900_000);

// A hold that throws as it is armed again after the wait ends the step's hold with the step (#89 r2
// review P3-2): its re-arm was outside the failure handling, and the hold stayed set after the
// statement had failed, keeping the row account's idle credit from reclaim.
it("ends the step's hold when its re-arm after the wait throws", async () => {
  const probe = WriteCredits.prototype as unknown as {
    holdRowsWhileWaiting: (this: WriteCredits, bytes: number) => () => void;
  };
  const original = probe.holdRowsWhileWaiting;
  let armed = false;
  probe.holdRowsWhileWaiting = function (this: WriteCredits, bytes: number) {
    if (armed) {
      armed = false;
      throw new Error("the hold refused");
    }
    return original.call(this, bytes);
  };
  try {
    // `history` checks that the hold ends once the step has settled.
    const outcome = await history(
      { kind: "insert", rows: 4, width: MiB, memtableRows: 2, share: 0.9 },
      false,
      () => {
        armed = true;
      },
    );
    expect(outcome.waited, "the step waited for its rows").toBe(true);
    expect(outcome.step).toContain("the hold refused");
    expect(armed, "the re-arm ran").toBe(false);
  } finally {
    probe.holdRowsWhileWaiting = original;
  }
}, 60_000);

// The row account's floor is the newest hold's, and a release clears it only while it is still that
// hold, by identity: a step's hold and its wait's refresh may have equal floors, and the older one's
// release cleared the newer one's (by value) and opened the gap again.
it("clears the row floor only on the newest hold's release, by identity", async () => {
  const KiB = 1 << 10;
  const governor = new Governor(32 * MiB);
  const credits = await WriteCredits.open(governor, {
    rows: 64 * KiB,
    metadata: 64 * KiB,
    commits: 64 * KiB,
    merge: 64 * KiB,
  });
  try {
    await credits.growTo(credits.rows, credits.rows.held + 4 * MiB);
    const older = credits.holdRowsWhileWaiting(2 * MiB);
    const newer = credits.holdRowsWhileWaiting(2 * MiB);
    older();
    credits.reclaimRows();
    expect(credits.rows.held, "the newer hold's floor stays").toBeGreaterThanOrEqual(
      credits.rows.allocated + 2 * MiB,
    );
    newer();
    credits.reclaimRows();
    expect(credits.rows.held, "released: back to the row minimum").toBeLessThan(
      credits.rows.allocated + 2 * MiB,
    );
  } finally {
    credits.close();
  }
  expect(governor.usedBytes).toBe(0);
});
