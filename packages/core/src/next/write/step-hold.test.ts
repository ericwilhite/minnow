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
import { MAX_LSN, type Snapshot } from "../access/snapshot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { Governor, type Grant } from "../memory/governor.js";
import { createReach, STEP_HOLD_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { need } from "./bytes.js";
import { WriteCredits } from "./credits.js";
import { MetadataBudget } from "./budget.js";
import { WritePathImpl } from "./engine.js";
import { ViewIndex } from "./view.js";
import { ReadDeniedError } from "../storage/extents.js";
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
/** The row of t a `parentDelete` statement deletes: no row of c references it. */
const UNREFERENCED = 5001;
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
  /** The metadata account cut to one rollback pin above its allocations (`pin`), or to none
   * (`zero`): the step's metadata minimum then waits before its rows are funded (its relief's
   * growth lands in the drain that also serves R), and every pin its freezes charge must come from
   * its hold. */
  readonly tight?: "pin" | "zero";
  /** R queued before the statement begins, not behind the waiting step: the step's relief and
   * wait run while R is first in the queue (#89 r3 review P2-1). */
  readonly rFirst?: boolean;
  /** A reader pins the state before the statement: each state the step publishes keeps its pin
   * beside the old one's, so its state pins do not net out. */
  readonly snapshot?: boolean;
  /** The flushes the earlier writes scheduled may still be running when the step begins; else they
   * have ended (`quiesce`), and whether the step waits is the history's, not the machine's. */
  readonly flushRunning?: boolean;
  /** The step's last id is already stored (INSERT): it is written, and its statement's end refuses
   * it, 23505, once its unique check has read the stored key. */
  readonly duplicate?: boolean;
  /** The writer keeps idle row credit that covers the step (an earlier write's, flushed) instead of
   * having it allocated away: R can be served only by reclaiming it. */
  readonly idleRows?: boolean;
  /** R keeps its grant until the step has settled (a long-running reader), instead of closing it
   * once served, and says so: it registers what it holds as a lifetime holding
   * (`registerPermanent`), so the governor refuses a request that could be served only once R
   * ends (53200) instead of leaving it waiting. Unregistered, R's hold waited on the step the
   * governor took to wait on R, a cycle it could not see, and the step stalled (#89 r4 review
   * P2-1). */
  readonly rHolds?: boolean;
  /** Committed rows left in the live memtable before the statement (its relief flushes them),
   * `width` wide or one byte (`preWide`); earlier rows are flushed first. */
  readonly preRows?: number;
  readonly preWide?: boolean;
  /** A request asked the writer to reclaim between the earlier writes and the statement: its idle
   * live memtable spilled (frozen), and that flush publishes once the step has settled, so the
   * statement finds no live memtable (UPDATE's delete half opens one, and pins its state, before
   * the step's admission and hold). */
  readonly spilled?: boolean;
  /** Metadata each flush charges while it writes its groups beside the step
   * (`tuning.flushMetadataBytes`): at 512 KiB and above, more than the writer's idle credit, so
   * the flush's metadata account must grow. */
  readonly flushMetadata?: number;
  /** The table written is a foreign-key child of a parent with the same ids, written and flushed
   * before the statement: its end's check reads the parent's stored key (#89 r4 review P3-5). */
  readonly fk?: boolean;
  /** Free memory the other holder leaves beside the step's metadata (default 64 KiB). */
  readonly leftKiB?: number;
  /** The table updated is a foreign-key parent: c references each row the step writes (ON DELETE
   * RESTRICT), and the statement also deletes a row of t c does not reference, so its end runs the
   * parent-side check of c's index (`#actions`; #89 r4 review P2-2). */
  readonly parentDelete?: boolean;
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
  /** How far the row floor rose above what the row account holds once a pin moved (0: never). */
  readonly floorAbove: number;
  /** The step reached its admission (`hooks.admit`); false: answered before it. */
  readonly admitted: boolean;
  /** A pin moved once the step had appended rows (they are in the floor its hold keeps). */
  readonly movedAfterRows: boolean;
  /** The statement's end once the step was written: "committed", or its answer. */
  readonly ended: string;
  /** R held its grant for good (`rHolds`, registered) while the step had not settled. */
  readonly rHeld: boolean;
  /** The step waited for its rows in the governor at any time before it settled (`waited` looks
   * only at its first 200 ms). */
  readonly rowWaited: boolean;
}

/** One history: R queued behind the waiting step, or (`withR` false) the step alone. */
async function history(h: History, withR = true, released?: () => void): Promise<Outcome> {
  Governor.stallAfterMs = 5_000;
  // A pin moved mid-step holds the rest again: its floor must stay within the row account, the
  // rows already appended counted once (#89 r3 review P2-2).
  let watched: WritePathImpl | null = null;
  let floorAbove = 0;
  let pinsSeen = 0;
  let movedAfterRows = false;
  // The open transaction's rows in the live and frozen memtables (none before its step).
  const pendingRows = (path: WritePathImpl) => {
    let rows = 0;
    for (const table of path.state().tables.values())
      for (const memtable of table.memtables)
        rows += memtable.rowCount - memtable.visibleRows(MAX_LSN);
    return rows;
  };
  const probe = WriteCredits.prototype as unknown as {
    holdRowsWhileWaiting: (this: WriteCredits, bytes: number) => () => void;
  };
  const original = probe.holdRowsWhileWaiting;
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const admit = engine.admit;
  let admits = 0;
  engine.admit = function (this: WritePathImpl, ...args: Parameters<WritePathImpl["admit"]>) {
    admits++;
    return admit.apply(this, args);
  };
  probe.holdRowsWhileWaiting = function (this: WriteCredits, bytes: number) {
    const release = original.call(this, bytes);
    const pins = watched?.maintenance.stepPins ?? 0;
    if (pins > pinsSeen && watched !== null) {
      pinsSeen = pins;
      floorAbove = Math.max(floorAbove, this.rowWaitFloor - this.rows.held);
      if (pendingRows(watched) > 0) movedAfterRows = true;
    }
    return release;
  };
  try {
    return await run();
  } finally {
    probe.holdRowsWhileWaiting = original;
    engine.admit = admit;
  }
  async function run(): Promise<Outcome> {
    let flushing = false;
    let spillFlush: Promise<void> | null = null;
    let openSpillFlush: (() => void) | null = null;
    const harness = new Harness("strict", "memory", h.memtableRows, undefined, {
      flushMetadataBytes: () => (flushing ? (h.flushMetadata ?? 0) : 0),
      beforeFlushPublish: () => spillFlush ?? Promise.resolve(),
    });
    const governor = new Governor(32 * MiB);
    Object.defineProperty(harness, "governor", { value: governor });
    const path: WritePathImpl = await harness.open();
    watched = path;
    pinsSeen = path.maintenance.stepPins;
    const undo: Array<() => void> = [];
    let other: Grant | null = null;
    let snapshot: Snapshot | null = null;
    try {
      let t = 0;
      const ids = Array.from({ length: h.rows }, (_, i) => i + 1);
      let foreignKeys: Parameters<typeof tableInput>[2] = {};
      if (h.fk === true) {
        let p = 0;
        await autocommit(path, async (s) => {
          p =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("p", [column("id", INT, false), column("v", TEXT)]),
              })
            ).id ?? 0;
        });
        await autocommit(path, async (s) => {
          await s.table(p).insert(batch(ints(ids), texts(ids.map(() => "p"))), null);
        });
        await path.runMaintenance();
        await path.quiesce();
        const parentIndexId = need(path.catalog.table(p)?.primaryKey);
        foreignKeys = {
          foreignKeys: [
            {
              name: "fk",
              columns: [2],
              parentTableId: p,
              parentIndexId,
              enforced: true,
              onDelete: "restrict",
            },
          ],
        };
      }
      await autocommit(path, async (s) => {
        t =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(
                "t",
                [
                  column("id", INT, false),
                  column("v", TEXT),
                  ...(h.fk === true ? [column("pid", INT)] : []),
                ],
                foreignKeys,
              ),
            })
          ).id ?? 0;
      });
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
          await s
            .table(w)
            .insert(batch(ints(ids), texts(ids.map(() => "w".repeat(h.width)))), null);
        });
        await path.runMaintenance();
        const rows = path.writerHoldings().grants[0];
        idle = rows === undefined ? 0 : rows.held - rows.allocated - rows.loaned;
      }
      if (h.duplicate === true && h.kind === "insert")
        await autocommit(path, async (s) => {
          await s.table(t).insert(batch(ints([h.rows]), texts(["x"])), null);
        });
      if (h.kind === "update")
        await autocommit(path, async (s) => {
          await s.table(t).insert(batch(ints(ids), texts(ids.map(() => "x"))), null);
        });
      if (h.parentDelete === true) {
        await autocommit(path, async (s) => {
          await s.table(t).insert(batch(ints([UNREFERENCED]), texts(["x"])), null);
        });
        const parentIndexId = need(path.catalog.table(t)?.primaryKey);
        let c = 0;
        await autocommit(path, async (s) => {
          c =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput("c", [column("id", INT, false), column("pid", INT)], {
                  foreignKeys: [
                    {
                      name: "cfk",
                      columns: [1],
                      parentTableId: t,
                      parentIndexId,
                      enforced: true,
                      onDelete: "restrict",
                    },
                  ],
                }),
              })
            ).id ?? 0;
        });
        await autocommit(path, async (s) => {
          await s.table(c).insert(batch(ints(ids), ints(ids)), null);
        });
        await path.runMaintenance();
      }
      const preRows = h.preRows ?? 0;
      if (h.preRows !== undefined) await path.runMaintenance();
      if (preRows > 0) {
        const pre = Array.from({ length: preRows }, (_, i) => 1000 + i);
        const value = "p".repeat(h.preWide === false ? 1 : h.width);
        await autocommit(path, async (s) => {
          await s.table(t).insert(batch(ints(pre), texts(pre.map(() => value))), null);
        });
      }
      // The flushes and merges those writes scheduled end first: one still running when the step
      // began decided by timing whether it waited (#89 r3: the H2 pin was written, or waited and
      // was refused, run to run, on r2 and here). Only the H7 pins keep it running.
      if (h.flushRunning !== true) await path.quiesce();
      if (h.spilled === true) {
        spillFlush = new Promise((resolve) => {
          openSpillFlush = resolve;
        });
        undo.push(() => {
          openSpillFlush?.();
        });
        // An admission above what is free asks the writer to reclaim; withdrawn once it has.
        const ask = new AbortController();
        const asking = governor
          .admit({
            label: "spill",
            minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes + 1,
            spillable: false,
            signal: ask.signal,
          })
          .then(
            (grant) => {
              grant.close();
            },
            () => undefined,
          );
        await sleep(50);
        ask.abort();
        await asking;
      }
      if (h.snapshot === true) snapshot = path.pin();
      flushing = true;
      const tx = await path.begin();
      const statement = tx.statement({ rules });
      let result = "pending";
      try {
        statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
        const located = h.kind === "update" ? await locate(statement.view, t, ids) : [];
        if (h.parentDelete === true)
          await statement
            .table(t)
            .delete(batch(locators(await locate(statement.view, t, [UNREFERENCED]), t)), null);
        // No idle credit of the writer's own (rows, commits, merge), and no free memory but the
        // step's metadata: another holder, finite, takes it.
        const [rows, metadata, commits, merge] = path.writerHoldings().grants;
        for (const grant of h.idleRows === true ? [commits, merge] : [rows, commits, merge]) {
          if (grant === undefined) continue;
          const idle = grant.held - grant.allocated - grant.loaned;
          if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
        }
        if (h.tight !== undefined && metadata !== undefined) {
          const idle =
            metadata.held - metadata.allocated - metadata.loaned - (h.tight === "pin" ? 346 : 0);
          if (idle > 0 && metadata.allocate(idle)) undo.push(() => metadata.free(idle));
        }
        const free =
          governor.capBytes - governor.reserveBytes - governor.usedBytes - (h.leftKiB ?? 64) * 1024;
        other = governor.tryAdmit({
          label: "another holder",
          minimumBytes: free,
          spillable: false,
        });
        if (other === null) throw new Error("the other holder");
        const waitsBefore = path.maintenance.rowWaits;
        const flushesBefore = path.maintenance.flushes;
        const pinsBefore = path.maintenance.stepPins;
        const values = texts(ids.map(() => "w".repeat(h.width)));
        const v = need(path.catalog.table(t)?.columns[1]).id;
        // R asks a share of what the holder will free (and, with the writer's rows idle, half of
        // them: served only by reclaiming them), queued behind the waiting step or (`rFirst`) before
        // the statement's step begins.
        let r = "none";
        let rGrant: Grant | null = null;
        let rLifetime: (() => void) | null = null;
        // R held for good while the step had not settled: the step may then be refused typed.
        let rHeldBeside = false;
        const asked = Math.max(1, Math.floor(h.share * free + idle / 2));
        let queued: Promise<void> = Promise.resolve();
        const queueR = () => {
          queued = governor.admit({ label: "R", minimumBytes: asked, spillable: false }).then(
            (grant) => {
              r = "served";
              if (h.rHolds === true && result === "pending") {
                rGrant = grant;
                rHeldBeside = true;
                rLifetime = governor.registerPermanent(() => grant.held, "R");
              } else grant.close();
            },
            (error: unknown) => {
              r = answerOf(error);
            },
          );
        };
        if (withR && h.rFirst === true) queueR();
        const admitsBefore = admits;
        // A refusal thrown at once (UPDATE's delete half) is the step's answer too.
        const write = (async () => {
          await (h.kind === "insert"
            ? statement
                .table(t)
                .insert(
                  h.fk === true ? batch(ints(ids), values, ints(ids)) : batch(ints(ids), values),
                  null,
                )
            : statement
                .table(t, { assigned: [v] })
                .update(batch(locators(located, t), values), null));
        })().then(
          () => "written",
          (error: unknown) => answerOf(error),
        );
        const early = await within(write, 200);
        const waited = path.maintenance.rowWaits > waitsBefore;
        if (early === PENDING && withR && h.rFirst !== true) queueR();
        await sleep(10);
        other.close();
        other = null;
        released?.();
        for (const step of undo.splice(0)) step();
        // A free of the writer's credit wakes reclaim as production's does (`MetadataBudget.free` →
        // `notifyReclaimable`, engine.ts: a `release(0)` on an account not backed by a loan). Freed
        // directly, nothing asked again, and a step servable only by reclaiming the writer's
        // metadata waited until the stall detector (#89 r4 review P2-2, seed 1999).
        const account = path
          .writerHoldings()
          .grants.find((grant) => grant.held >= grant.allocated + grant.loaned);
        account?.release(0);
        const settled = await within(write, 8_000);
        result = settled === PENDING ? "pending" : settled;
        const rowWaited = path.maintenance.rowWaits > waitsBefore;
        const flushes = path.maintenance.flushes - flushesBefore;
        const pins = path.maintenance.stepPins - pinsBefore;
        const admitted = admits > admitsBefore;
        (rLifetime as (() => void) | null)?.();
        (rGrant as Grant | null)?.close();
        // The step's hold ends with it, stored or failed: never left on the row account.
        if (result !== "pending") expect(path.stepHeld, "the step's hold released").toBe(false);
        let ended = "n/a";
        if (result === "written")
          try {
            await statement.end();
            await tx.commit(null);
            ended = "committed";
          } catch (error) {
            ended = answerOf(error);
            statement.rollback();
            tx.rollback();
          }
        else {
          statement.rollback();
          tx.rollback();
        }
        // The statement has ended: R is served, or refused typed, never left waiting.
        await within(queued, 6_000);
        if (ended === "committed") {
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
        return {
          step: result,
          waited,
          r,
          failure,
          flushes,
          pins,
          floorAbove,
          admitted,
          movedAfterRows,
          ended,
          rHeld: rHeldBeside,
          rowWaited,
        };
      } finally {
        if (result === "pending") {
          statement.rollback();
          tx.rollback();
        }
      }
    } finally {
      other?.close();
      snapshot?.release();
      for (const step of undo) step();
      await harness.close();
    }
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
    tight: "pin",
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
    tight: "pin",
    idleRows: true,
    rHolds: true,
  });
  expect(outcome.step, "written, never refused part way").toBe("written");
  expect(outcome.r, "R served once the statement ended").toBe("served");
  expect(outcome.failure, "the write path stays usable").toBe("null");
}, 60_000);

/** The write path's typed memory refusal (53200 over SQL), or the governor's. */
const typed = (answer: string) =>
  answer.startsWith("MemtableMemoryError ") || answer.includes(" 53200 ");

/**
 * Refused before the step's admission: an UPDATE's delete half grows its memtable's key delta
 * (`#deleteRows` → `KeyDelta.add`, 96 bytes), and reads the old versions' pages, before `admit`,
 * with no hold and no wait, and R queued first takes what they would grow into. Pre-existing on
 * main: the delta growth is typed (53200) and the step's exact charge funds it (R* PR 3b, G4; #89 r3
 * review P2-3, pinned below); the read is untyped (`ReadDeniedError`), the write path's unfunded
 * reads (R* PR 4). Not this law's: the hold starts at `admit`.
 */
const deleteHalf = (h: History, outcome: Outcome) =>
  h.kind === "update" &&
  h.rFirst === true &&
  !outcome.admitted &&
  (typed(outcome.step) || outcome.step.startsWith("ReadDeniedError "));

/** A step's histories beside R that also complete alone, checked against what it may answer. */
function lawsOf(h: History, beside: Outcome, alone: Outcome | null): string[] {
  const wrong: string[] = [];
  // Completes alone: completes beside R (a step that waits for a finite holder is served once it
  // releases), or, beside an R that holds for good, is refused typed by its wait when only R's
  // end could serve it (GOVERNOR-WAIT-POLICY point 5); never refused part way without waiting.
  // Never fails the write path; R settles once the statement has ended.
  if (
    beside.step !== "written" &&
    alone?.step === "written" &&
    !deleteHalf(h, beside) &&
    !(beside.rHeld && beside.rowWaited && typed(beside.step))
  )
    wrong.push("the step completes");
  for (const outcome of alone === null ? [beside] : [beside, alone]) {
    // Never left waiting, alone or beside: a bound that drops below what it asks is refused
    // then (`Grant.free` judges the waiters again; it woke nothing, and the step waited until
    // the stall detector, #89 r3).
    if (outcome.step === "pending" || outcome.step.startsWith("GovernorStallError"))
      wrong.push("the step never stalls");
    // Refused only typed: a freeze's pin its hold cannot fund too (#89 r3 review P2-1).
    else if (outcome.step !== "written" && !typed(outcome.step) && !deleteHalf(h, outcome))
      wrong.push("the step refused typed");
    if (outcome.failure !== "null") wrong.push("the write path stays usable");
    // The statement's end: committed, its own violation, or refused typed (#89 r3 review P3-3).
    if (
      outcome.ended !== "n/a" &&
      outcome.ended !== "committed" &&
      !outcome.ended.includes(" 23505 ") &&
      !typed(outcome.ended)
    )
      wrong.push("the statement's end typed");
    // A pin moved mid-step holds the rest, never more than the row account holds (P2-2).
    if (outcome.floorAbove > 0) wrong.push("the row floor within the row account");
  }
  if (beside.r !== "none" && beside.r !== "served" && !beside.r.includes(" 53200 "))
    wrong.push("R served or refused typed");
  return wrong;
}

async function besideAndAlone(h: History) {
  const beside = await history(h);
  // Alone only when beside did not complete: the law compares them.
  const alone = beside.step === "written" ? null : await history(h, false);
  return { beside, alone, wrong: lawsOf(h, beside, alone) };
}

// G2b (#89 r3 review P2-1, 15378:16): R first, no idle metadata, the old state pinned. The step
// moves both pins for most memtables it opens; with half the count it was refused part way,
// untyped (ParseBudgetError "Parsing manifest metadata needs 346 bytes").
const PINNED_G2B: History = {
  kind: "insert",
  rows: 10,
  width: MiB / 2,
  memtableRows: 2,
  share: 0.75,
  idleRows: true,
  preRows: 4,
  leftKiB: 512,
  tight: "zero",
  rFirst: true,
  snapshot: true,
};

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
  // resumed, the rows were reclaimed first. It needs the earlier writes' flush still running when
  // the step begins (`flushRunning`): quiesced first, H7 survives.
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
      flushRunning: true,
    },
  ],
  // H2: without the idle-credit hold from the start of `admit`, the reclaim for R, queued first,
  // took the rows the step held while its relief ran; R keeps them until the step settles, and the
  // step waited behind R for them until the stall detector. Found by the generator (seed 503).
  [
    "the idle credit kept through relief, R queued first",
    {
      kind: "insert",
      rows: 8,
      width: MiB / 2,
      memtableRows: 2,
      share: 0.75,
      preRows: 8,
      flushMetadata: 512 * 1024,
      leftKiB: 512,
      rFirst: true,
      rHolds: true,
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
      flushRunning: true,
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
  // #89 r4 review P2-2 (seed 1999): the test frees the `tight` cut of the writer's metadata
  // directly, R queued first: the step is servable only by reclaiming that metadata. Nothing asked
  // the writer again (the free's knot check only refuses), and the step stalled; production's
  // frees wake reclaim (`notifyReclaimable`), and so does the harness's now.
  [
    "the writer's freed metadata reclaimed for the step, R first (seed 1999)",
    {
      kind: "insert",
      rows: 9,
      width: MiB / 2,
      memtableRows: 2,
      share: 0.95,
      tight: "pin",
      rFirst: true,
      snapshot: true,
      idleRows: true,
      preRows: 8,
    },
  ],
  // G2b: see `PINNED_G2B`.
  ["both pins of each freeze, beside a snapshot of the old state", PINNED_G2B],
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

// The #89 r4 review's failing histories with R holding for good (seeds 23, 91157, 5150, and 1999
// with R holding), as drawn then: the step stalled. r4's generator draws other histories for those
// seeds (#89 r4 review P3-2), so they are pinned. Now each is written alone, and beside R written or
// refused typed by its wait (GOVERNOR-WAIT-POLICY point 5), naming R's lifetime holding as the cause,
// not a batch too large (it said "needs a minimum above the cap: plan smaller batches" for a 1.7 MB
// step at a 32 MiB cap; #89 r4 review P3-1). Seed 1999 with R closing is pinned above.
const R4_HOLDING: ReadonlyArray<readonly [string, History]> = [
  [
    "seed 23",
    {
      kind: "update",
      rows: 9,
      width: MiB / 2,
      memtableRows: undefined,
      share: 0.9,
      tight: "zero",
      snapshot: true,
      rHolds: true,
      preRows: 1,
      preWide: true,
      flushMetadata: 0,
      leftKiB: 512,
    },
  ],
  [
    "seed 91157",
    {
      kind: "update",
      rows: 9,
      width: MiB / 2,
      memtableRows: 2,
      share: 0.9,
      tight: "zero",
      snapshot: true,
      rHolds: true,
      preRows: 1,
      preWide: true,
      flushMetadata: MiB / 2,
      leftKiB: 512,
    },
  ],
  [
    "seed 5150",
    {
      kind: "update",
      rows: 6,
      width: MiB,
      memtableRows: 2,
      share: 0.95,
      tight: "pin",
      rHolds: true,
      preRows: 1,
      preWide: true,
      flushMetadata: 0,
      leftKiB: 512,
    },
  ],
  [
    "seed 1999, R holding",
    {
      kind: "insert",
      rows: 9,
      width: MiB / 2,
      memtableRows: 2,
      share: 0.95,
      tight: "pin",
      rFirst: true,
      snapshot: true,
      idleRows: true,
      rHolds: true,
      preRows: 8,
      preWide: true,
      flushMetadata: 0,
      leftKiB: 64,
    },
  ],
];

for (const [label, h] of R4_HOLDING)
  it(`refuses beside an R holding for good only typed, naming it: ${label}`, async () => {
    const { beside, alone, wrong } = await besideAndAlone(h);
    const besideAnswer =
      beside.step === "written"
        ? "written"
        : typed(beside.step) && beside.step.includes("other sessions hold for good")
          ? "refused typed, naming R's holding"
          : beside.step;
    expect(wrong).toEqual([]);
    expect(["written", "refused typed, naming R's holding"]).toContain(besideAnswer);
    expect(alone?.step ?? "written").toBe("written");
  }, 60_000);

const anyHistory: fc.Arbitrary<History> = fc
  .record<History>({
    kind: fc.constantFrom("insert", "update"),
    rows: fc.integer({ min: 1, max: 10 }),
    width: fc.constantFrom(MiB / 4, MiB / 2, MiB),
    memtableRows: fc.constantFrom(2, 4, 8, undefined),
    // R's share: below 0.6 it fits beside the step's rows, and nothing is at stake.
    share: fc.constantFrom(0.6, 0.75, 0.9, 0.95),
    tight: fc.constantFrom(undefined, "pin", "zero"),
    // R first in the queue while the step's relief and wait run (#89 r3 review P2-1).
    rFirst: fc.boolean(),
    snapshot: fc.boolean(),
    // Idle credit usually funds the step at once: a third of the histories.
    idleRows: fc.constantFrom(false, false, true),
    rHolds: fc.boolean(),
    // The earlier writes' flushes still running when the step begins, a third of the
    // histories (#89 r4 review: drawn only in pins, H7 was rejected by them alone).
    flushRunning: fc.constantFrom(false, false, true),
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
  );
/**
 * Relief that flushes committed rows the step's live memtable shares, beside the earlier writes'
 * flush still running, R queued behind (H7's family, #89 r4 review: the uniform draw almost never
 * reached it, and H7 was rejected by its two pins alone).
 */
const reliefHistory: fc.Arbitrary<History> = fc.record<History>({
  kind: fc.constantFrom("insert", "update"),
  rows: fc.constantFrom(5, 6),
  width: fc.constant(MiB),
  memtableRows: fc.constantFrom(8, undefined),
  share: fc.constantFrom(0.75, 0.9, 0.95),
  tight: fc.constantFrom(undefined, "pin", "zero"),
  snapshot: fc.boolean(),
  idleRows: fc.constant(true),
  rHolds: fc.boolean(),
  preRows: fc.constant(4),
  flushRunning: fc.constant(true),
  flushMetadata: fc.constantFrom(0, 0, 512 * 1024, 2 * MiB),
  leftKiB: fc.constantFrom(64, 64, 512),
});

/**
 * A step crossing 2-row memtables with no idle metadata, R first, the old state often pinned: its
 * freezes' pins come from its hold (G2b's family; the uniform draw funds none in 192 histories).
 */
const pinHistory: fc.Arbitrary<History> = fc.record<History>({
  kind: fc.constantFrom("insert", "update"),
  rows: fc.integer({ min: 6, max: 10 }),
  width: fc.constant(MiB / 2),
  memtableRows: fc.constant(2),
  share: fc.constantFrom(0.75, 0.9),
  tight: fc.constant("zero"),
  rFirst: fc.constant(true),
  snapshot: fc.constantFrom(true, true, false),
  idleRows: fc.constant(true),
  rHolds: fc.boolean(),
  preRows: fc.constantFrom(2, 4),
  leftKiB: fc.constantFrom(64, 512, 512),
});

it("keeps every waiting step's rows from requests queued behind it, generated", async () => {
  const reach = createReach("step hold", STEP_HOLD_REACH);
  const wrong: unknown[] = [];
  for (const seed of seedsFor("next-step-hold", [0x3a01, 0x3a02]))
    for (const h of fc.sample(
      fc.oneof(
        { weight: 2, arbitrary: anyHistory },
        { weight: 1, arbitrary: reliefHistory },
        { weight: 1, arbitrary: pinHistory },
      ),
      // 96 (was 64): half the draws are relief's or the pins' family now (#89 r4 review).
      { seed, numRuns: 96 },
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
      if (h.tight !== undefined && beside.r !== "none")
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
      if (h.rFirst === true && beside.admitted && beside.r !== "none")
        reach.reach("a request queued before the step");
      if (h.tight === "zero" && beside.pins > 0)
        reach.reach("a step's pin funded with no idle metadata");
      if (h.snapshot === true && beside.pins > 0)
        reach.reach("a step's pins beside a snapshot of the old state");
      if (beside.movedAfterRows) reach.reach("a pin moved after the step appended rows");
      if (h.flushRunning === true && beside.flushes > 0 && beside.r !== "none")
        reach.reach("a step beside a flush still running when it began");
      if (beside.rHeld && beside.rowWaited)
        reach.reach("a request that held for good while the step waited");
    }
  expect(wrong).toEqual([]);
  reach.assertReached();
}, 900_000);

// UPDATE's delete half grows its memtable's key delta before the step's admission, with no hold and
// no wait: R queued first takes what it would grow into, and the UPDATE is refused there, typed,
// before its effect, although it is written alone (#89 r3 review P2-3; 15361:2). Pre-existing on
// main: the step's exact charge funds it (R* PR 3b, G4). Pinned as a typed refusal, so a change
// that lets it escape untyped, or wait forever, fails here.
it("refuses an R-first UPDATE's delete half before its admission, typed (3b, G4)", async () => {
  const h: History = {
    kind: "update",
    rows: 1,
    width: MiB / 2,
    memtableRows: 2,
    share: 0.95,
    preRows: 1,
    flushMetadata: 2 * MiB,
    rFirst: true,
  };
  const beside = await history(h);
  const alone = await history(h, false);
  expect({
    admitted: beside.admitted,
    typed: typed(beside.step),
    failure: beside.failure,
    alone: alone.step,
  }).toEqual({ admitted: false, typed: true, failure: "null", alone: "written" });
}, 60_000);

// UPDATE's delete half opens a live memtable for its tombstones when none is live, before the
// step's admission and hold, and pins the new state (346 bytes). Its refusal escaped as an untyped
// ParseBudgetError (#89 r4 review P2-3: an upsert over SQL, beside other sessions): only a step's
// freeze was typed. Now every freeze's pin is 53200, before the statement's effect. Pre-existing on
// main; the step's exact charge funds it (R* PR 3b, G4). The metadata account refuses here.
it("refuses the pin of the delete half's new memtable typed, before the step's admission", async () => {
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { liveMemtable } = engine;
  const budget = MetadataBudget.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { allocate } = budget;
  let deleteHalf = false;
  let refused = 0;
  engine.liveMemtable = function (this: WritePathImpl, ...args) {
    deleteHalf = args[1] === 0;
    try {
      return liveMemtable.apply(this, args);
    } finally {
      deleteHalf = false;
    }
  };
  budget.allocate = function (this: MetadataBudget, bytes: number) {
    if (deleteHalf) {
      refused++;
      return false;
    }
    return allocate.call(this, bytes);
  };
  try {
    const outcome = await history(
      { kind: "update", rows: 2, width: MiB / 2, memtableRows: 2, share: 0.9, spilled: true },
      false,
    );
    expect(refused, "the new state's pin was refused").toBeGreaterThan(0);
    expect({
      admitted: outcome.admitted,
      step: typed(outcome.step) ? "typed" : outcome.step,
      failure: outcome.failure,
    }).toEqual({ admitted: false, step: "typed", failure: "null" });
  } finally {
    engine.liveMemtable = liveMemtable;
    budget.allocate = allocate;
  }
}, 60_000);

// Relief's freezes (`#relieve`: the largest live memtables frozen to make room for a step's rows)
// published their new state outside `#freezing`, so a refused pin escaped as the untyped
// ParseBudgetError (346 bytes; #89 r4 review P2-2, 6 of 6 runs). Now it is charged as a step's
// freeze's: from the step's hold, else refused typed before relief's effect (the memtable live, the
// state unpublished), and that refusal is relief's "not enough freed": the step waits for its rows
// in the governor, and is written or refused 53200 (the history checks every row stored). Forced: the
// metadata account and the move of the hold's credit into it refuse only relief's publication,
// once the history's setup has run. Relief is private, so it is told by its frame.
for (const kind of ["insert", "update"] as const)
  it(`refuses the pin of relief's freeze typed, and the step waits for its rows (${kind})`, async () => {
    const governor = Governor.prototype;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
    const { tryAdmit, transferCredit } = governor;
    const budget = MetadataBudget.prototype;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
    const { allocate } = budget;
    let armed = false;
    let refused = 0;
    const relief = () => {
      if (!armed) return false;
      // Deeper than V8's default ten frames: the charge is reached through the state's pin.
      const limit = Error.stackTraceLimit;
      Error.stackTraceLimit = 40;
      const stack = new Error().stack ?? "";
      Error.stackTraceLimit = limit;
      return stack.includes("#relieve") && stack.includes("#setView");
    };
    governor.tryAdmit = function (this: Governor, ...args) {
      if (args[0].label === "another holder") armed = true;
      return tryAdmit.apply(this, args);
    };
    governor.transferCredit = function (this: Governor, source: Grant, target: Grant, bytes) {
      return relief() ? false : transferCredit.call(this, source, target, bytes);
    };
    budget.allocate = function (this: MetadataBudget, bytes: number) {
      if (relief()) {
        refused++;
        return false;
      }
      return allocate.call(this, bytes);
    };
    try {
      const outcome = await history(
        { kind, rows: 4, width: MiB, memtableRows: 8, share: 0.9, preRows: 4, preWide: false },
        false,
      );
      expect(refused, "relief's new state's pin was refused").toBeGreaterThan(0);
      expect({
        step: outcome.step === "written" || typed(outcome.step) ? "written or typed" : outcome.step,
        ended: outcome.ended,
        failure: outcome.failure,
      }).toEqual({
        step: "written or typed",
        ended: outcome.step === "written" ? "committed" : "n/a",
        failure: "null",
      });
    } finally {
      governor.tryAdmit = tryAdmit;
      governor.transferCredit = transferCredit;
      budget.allocate = allocate;
    }
  }, 60_000);

// A statement that deletes a parent's row runs the parent-side check at its end (`#actions`:
// `#deleted` reads the children's index for the key); its refused read escaped as the untyped
// ReadDeniedError (32 bytes; #89 r4 review P2-2, 2 of 2 runs), outside the check's mapping. Now
// 53200, typed, before the statement's effect is kept. Forced: the children's index read refuses only
// under `#deleted`, alone and beside R. The read's funding is R* PR 4's.
it("refuses a parent-side foreign-key check's read at the statement's end, typed", async () => {
  const index = ViewIndex.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (call)
  const { holders } = index;
  let refused = 0;
  index.holders = function (this: ViewIndex, ...args: Parameters<ViewIndex["holders"]>) {
    if ((new Error().stack ?? "").includes("#deleted")) {
      refused++;
      return Promise.reject(new ReadDeniedError(32));
    }
    return holders.apply(this, args);
  };
  try {
    const h: History = {
      kind: "update",
      rows: 2,
      width: MiB / 2,
      memtableRows: 2,
      share: 0.6,
      parentDelete: true,
    };
    const ends = [];
    for (const withR of [false, true]) {
      const outcome = await history(h, withR);
      ends.push({ step: outcome.step, ended: typed(outcome.ended) ? "typed" : outcome.ended });
      expect(outcome.failure).toBe("null");
    }
    expect(refused, "the children's index read was refused").toBeGreaterThan(0);
    expect(ends).toEqual([
      { step: "written", ended: "typed" },
      { step: "written", ended: "typed" },
    ]);
  } finally {
    index.holders = holders;
  }
}, 60_000);

// A duplicate key beside R: the step is written and R served once it is stored, and the unique
// check at the statement's end reads the stored key in memory R now holds. Its refusal escaped
// untyped (ReadDeniedError, 17 bytes; #89 r3 review P3-3): now 53200, typed, before the statement's
// effect is kept, or its own 23505 when the read fits. Alone: 23505.
it("ends a duplicate key's statement beside R with its violation or a typed refusal", async () => {
  const h: History = {
    kind: "insert",
    rows: 4,
    width: MiB,
    memtableRows: 2,
    share: 0.9,
    duplicate: true,
  };
  const beside = await history(h);
  const alone = await history(h, false);
  expect(beside.step, "the step is written").toBe("written");
  expect(
    beside.ended.includes(" 23505 ") || beside.ended.startsWith("MemoryAdmissionError "),
    beside.ended,
  ).toBe(true);
  expect({ failure: beside.failure, alone: alone.ended.includes(" 23505 ") }).toEqual({
    failure: "null",
    alone: true,
  });
}, 60_000);

// An ordinary foreign-key child beside R: the step is written and R served once it is stored, and
// the check at the statement's end reads the parent's stored key in memory R now holds. It is
// refused there, typed (53200), before the statement's effect is kept, or committed when the read
// fits; alone, committed (#89 r4 review P3-5: 4 of 8 such runs refused). The read's funding is
// R* PR 3b's and 4's: the statement could be served once R ends.
it("ends a foreign-key child's statement beside R committed or refused typed", async () => {
  const h: History = { kind: "insert", rows: 4, width: MiB, memtableRows: 2, share: 0.9, fk: true };
  const beside = await history(h);
  const alone = await history(h, false);
  expect(beside.step, "the step is written").toBe("written");
  expect(
    beside.ended === "committed" ||
      beside.ended.startsWith("MemoryAdmissionError 53200 statement constraint check was refused"),
    beside.ended,
  ).toBe(true);
  expect({ failure: beside.failure, alone: alone.ended }).toEqual({
    failure: "null",
    alone: "committed",
  });
}, 60_000);

// A freeze's pin the step's hold cannot fund is refused typed, before the step's effect, and the
// write path stays usable (#89 r3 review P2-1): the state pin's ParseBudgetError escaped untyped
// when the pin count ran out (`#chargeMetadata`; only a rollback reserve's was mapped). Here, while
// the step's freezes charge, the metadata account cannot grow and the move of a pin's credit into it
// is refused, as when the count is spent. Both are forced: left to the history, whether the account
// grew decided whether a pin moved at all (#89 r3 CI 46953183965: none moved under coverage).
it("refuses a freeze's pin its hold cannot fund, typed", async () => {
  // Refused only for the new state's pin of a step's freeze (`liveMemtable` with rows, inside the
  // step's hold): the metadata account's other growth moves credit from the rows too.
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { liveMemtable } = engine;
  const governor = Governor.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const transfer = governor.transferCredit;
  const budget = MetadataBudget.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { allocate } = budget;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { tryAdmit } = governor;
  // Armed once the history's setup has run: its earlier writes take steps of their own.
  let armed = false;
  let freezing = false;
  let refused = 0;
  governor.tryAdmit = function (this: Governor, ...args) {
    if (args[0].label === "another holder") armed = true;
    return tryAdmit.apply(this, args);
  };
  engine.liveMemtable = function (this: WritePathImpl, ...args) {
    freezing = armed && this.stepHeld && args[1] !== 0;
    try {
      return liveMemtable.apply(this, args);
    } finally {
      freezing = false;
    }
  };
  governor.transferCredit = function (this: Governor, source: Grant, target: Grant, bytes: number) {
    if (freezing && target.label === "write path metadata") {
      refused++;
      return false;
    }
    return transfer.call(this, source, target, bytes);
  };
  budget.allocate = function (this: MetadataBudget, bytes: number) {
    return freezing ? false : allocate.call(this, bytes);
  };
  try {
    const outcome = await history(PINNED_G2B);
    expect(refused, "a pin's move was refused").toBeGreaterThan(0);
    expect({ typed: typed(outcome.step), failure: outcome.failure }).toEqual({
      typed: true,
      failure: "null",
    });
  } finally {
    engine.liveMemtable = liveMemtable;
    governor.transferCredit = transfer;
    governor.tryAdmit = tryAdmit;
    budget.allocate = allocate;
  }
}, 60_000);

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
