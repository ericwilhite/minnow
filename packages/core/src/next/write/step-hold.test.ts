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
}

interface Outcome {
  readonly step: string;
  readonly waited: boolean;
  readonly r: string;
}

async function history(h: History): Promise<Outcome> {
  Governor.stallAfterMs = 5_000;
  const harness = new Harness("strict", "memory", h.memtableRows);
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
      const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - 65536;
      other = governor.tryAdmit({ label: "another holder", minimumBytes: free, spillable: false });
      if (other === null) throw new Error("the other holder");
      const waitsBefore = path.maintenance.rowWaits;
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
        early === PENDING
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
      for (const step of undo.splice(0)) step();
      const settled = await within(write, 8_000);
      result = settled === PENDING ? "pending" : settled;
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
          const stored = (await rowsOf(view, t)).map((row) => [row[0], String(row[1]).length]);
          expect(stored, "every row the step wrote").toEqual(ids.map((id) => [id, h.width]));
        } finally {
          view.release();
        }
      }
      expect(path.failure).toBeNull();
      return { step: result, waited, r };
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
}, 60_000);

it("keeps every waiting step's rows from requests queued behind it, generated", async () => {
  const reach = createReach("step hold", STEP_HOLD_REACH);
  const wrong: unknown[] = [];
  for (const seed of seedsFor("next-step-hold", [0x3a01, 0x3a02]))
    for (const h of fc.sample(
      fc.record<History>({
        kind: fc.constantFrom("insert", "update"),
        rows: fc.integer({ min: 1, max: 6 }),
        width: fc.constantFrom(MiB / 4, MiB / 2, MiB),
        memtableRows: fc.constantFrom(2, 4, undefined),
        // R's share: below 0.6 it fits beside the step's rows, and nothing is at stake.
        share: fc.constantFrom(0.6, 0.75, 0.9, 0.95),
        tightMetadata: fc.boolean(),
        // Idle credit usually funds the step at once: a third of the histories.
        idleRows: fc.constantFrom(false, false, true),
        rHolds: fc.boolean(),
      }),
      { seed, numRuns: 14 },
    )) {
      reach.beginHistory();
      const outcome = await history(h);
      const context = { seed, ...h, ...outcome };
      // Completes alone (a step that waits for a finite holder is served once it releases):
      // completes beside R. R settles once the statement has ended.
      if (outcome.step !== "written") wrong.push({ ...context, law: "the step completes" });
      if (outcome.r !== "none" && outcome.r !== "served" && !outcome.r.includes(" 53200 "))
        wrong.push({ ...context, law: "R served or refused typed" });
      reach.reach(h.kind === "insert" ? "an INSERT step" : "an UPDATE step");
      if (outcome.waited) reach.reach("a step that waited for its rows");
      if (outcome.waited && outcome.r !== "none") reach.reach("a request queued behind it");
      if (outcome.waited && outcome.r === "served") reach.reach("the request served after it");
      if (h.memtableRows !== undefined && h.rows > h.memtableRows)
        reach.reach("a step crossing memtables");
      if (h.tightMetadata === true && outcome.r !== "none")
        reach.reach("a step whose metadata minimum was tight");
      if (h.idleRows === true && outcome.r !== "none")
        reach.reach("a step whose rows were idle credit when it began");
      if (h.rHolds === true && outcome.r === "served") reach.reach("a request that kept its grant");
    }
  expect(wrong).toEqual([]);
  reach.assertReached();
}, 600_000);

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
