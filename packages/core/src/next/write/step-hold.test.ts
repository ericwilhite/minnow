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
import { AsyncLocalStorage } from "node:async_hooks";
import fc from "fast-check";
import { afterEach, expect, it } from "vitest";
import { MAX_LSN, type Snapshot } from "../access/snapshot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { Governor, GovernorStallError, type Grant } from "../memory/governor.js";
import { createReach, STEP_CANCEL_REACH, STEP_HOLD_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { need } from "./bytes.js";
import { WriteCredits } from "./credits.js";
import { MetadataBudget } from "./budget.js";
import { WritePathImpl } from "./engine.js";
import { TableWriterImpl } from "./transaction.js";
import { ViewIndex } from "./view.js";
import { ReadDeniedError } from "../storage/extents.js";
import { UnsupportedPlanError } from "../errors.js";
import type { FlatVector } from "../vector/vector.js";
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
/** The row of t a `parentDelete` statement deletes: a row of c references it only with a cascade or
 * SET NULL. */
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
/** The row wait a step's admission makes in the governor (`#waitForRows`, engine.ts). */
const ROW_WAIT = "write path memtable";
/** The step a governor request is made for: the work run inside `stepTag.run(tag, …)`. */
const stepTag = new AsyncLocalStorage<object>();
/** The flush or merge a governor request is made for (`WritePathImpl.nameWork`). */
const workTag = new AsyncLocalStorage<{
  readonly kind: "flush" | "merge";
  readonly table: number;
}>();
/** One request a step waits on in the governor; `left`: when it left the queue (`clock`). */
interface StepWait {
  readonly label: string;
  left?: number;
  /** The steps it is listed under now: the step that made it, or the steps it is credited to. */
  readonly steps: Set<object>;
  /** Made outside every step, inside a flush of this table (`WritePathImpl.nameWork`). */
  readonly flush?: number | undefined;
}
/** The writer's own growth (credits.ts `#growTo`): the only waits made outside a step that may be
 * credited to one (`watchStepWaits`). */
const WRITER_GROWTH = "complete grow write";
/** One step's view in `watchStepWaits`. */
interface StepView {
  /** Its requests waiting in the governor now, by label. */
  own(): readonly string[];
  /** The first request of its own that the governor's stall detector ended. */
  stalled(): string | undefined;
}
/**
 * Each wait a step makes in the governor, by the step that made it (STEP_HOLD_REACH_TIMING; #115
 * review: net queue counts credited a flush begun before the step to it, and missed a waiter the
 * stall detector replaced). An `admit` or `admitGroup` made inside `stepTag.run(tag, …)` is the
 * step's: its row wait, its metadata growth (credits.ts `#growTo`), and the growth of a flush its
 * relief runs on its call path. Work begun outside the step, such as an earlier write's flush
 * still running, keeps the context it began in and is the step's only while the step's relief
 * awaits that flush (`WritePathImpl.observeRelief`, by the step's admission token, naming the
 * tables whose frozen memtables it awaits): then the writer's growth (`WRITER_GROWTH`) made inside
 * a flush of one of those tables (`WritePathImpl.nameWork`) is credited to the step, under its
 * own label, from the window's opening (a growth already queued is listed then) until it leaves
 * the queue or the window closes. Only that flush's: a merge grows the same account under the same
 * label, and the step's relief does not await it (#115 in a narrower window). Credited before the
 * window, an earlier flush's growth released the other holder before the step had begun (#115);
 * never credited, the step's relief waited on that growth beside a holder the harness never
 * released, and the governor's stall detector ended it (LIVE_KEY_WRITER_UNSTEPPED, seed 14850).
 * A request is listed from its call until it leaves the queue: `onLeave`, which the governor runs
 * as it serves or withdraws it, or its settlement. Once the microtasks have run, a listed one is
 * queued, since the governor queues a request it cannot serve in the call itself. `tick` orders
 * those leaves against another request's (`onLeave` of R's).
 */
function watchStepWaits() {
  const prototype = Governor.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (call)
  const { admit, admitGroup } = prototype;
  const waits = new Map<object, Set<StepWait>>();
  /** The first of each step's requests the governor's stall detector ended. */
  const stalls = new Map<object, string>();
  let clock = 0;
  /** Steps whose relief awaits a flush now, with the tables it awaits (`observeRelief`). */
  const relieving = new Map<object, ReadonlySet<number>>();
  /** Each admission token's step (`observeRelief` names the token, run inside the step's tag). */
  const tokens = new WeakMap<object, object>();
  const observed = new Map<object, object>();
  /** The writer's growth made outside every step inside a flush, still listed. */
  const outside = new Set<StepWait>();
  const list = (step: object, wait: StepWait) => {
    const listed = waits.get(step) ?? new Set<StepWait>();
    waits.set(step, listed);
    listed.add(wait);
    wait.steps.add(step);
  };
  const unlist = (step: object, wait: StepWait) => {
    waits.get(step)?.delete(wait);
    wait.steps.delete(step);
  };
  WritePathImpl.observeRelief = (token, flushing) => {
    let step = tokens.get(token);
    if (step === undefined) {
      step = stepTag.getStore();
      if (step === undefined) return;
      tokens.set(token, step);
      observed.set(token, step);
    }
    if (flushing !== null && flushing.length > 0) {
      const tables = new Set(flushing);
      relieving.set(step, tables);
      for (const wait of outside) if (tables.has(need(wait.flush))) list(step, wait);
    } else {
      relieving.delete(step);
      for (const wait of outside) unlist(step, wait);
    }
  };
  WritePathImpl.nameWork = (kind, table, work) => workTag.run({ kind, table }, work);
  const enter = (label: string) => {
    const tag = stepTag.getStore();
    const named = workTag.getStore();
    const flush = named?.kind === "flush" ? named.table : undefined;
    const wait: StepWait = { label, steps: new Set(), flush };
    if (flush !== undefined && label.startsWith(WRITER_GROWTH)) {
      outside.add(wait);
      for (const [step, tables] of relieving) if (tables.has(flush)) list(step, wait);
    } else if (named === undefined && tag !== undefined) list(tag, wait);
    else return null;
    // Leaves once, when the governor serves or withdraws it (`onLeave`) or it settles: its own
    // tick, never the window's closing.
    const leave = () => {
      if (wait.left !== undefined) return;
      wait.left = ++clock;
      outside.delete(wait);
      for (const step of [...wait.steps]) waits.get(step)?.delete(wait);
    };
    return {
      leave,
      settled: (made: Promise<unknown>) => {
        made.then(leave, (error: unknown) => {
          // The steps it was listed under when the stall detector ended it: their stall.
          const steps = [...wait.steps];
          leave();
          if (error instanceof GovernorStallError)
            for (const step of steps) if (!stalls.has(step)) stalls.set(step, label);
        });
      },
    };
  };
  prototype.admit = function (this: Governor, options: Parameters<Governor["admit"]>[0]) {
    const entered = enter(options.label);
    const made = admit.call(this, options);
    entered?.settled(made);
    return made;
  };
  prototype.admitGroup = function (this: Governor, options: Parameters<Governor["admitGroup"]>[0]) {
    const entered = enter(options.label);
    if (entered === null) return admitGroup.call(this, options);
    const { onLeave } = options;
    const made = admitGroup.call(this, {
      ...options,
      onLeave: () => {
        entered.leave();
        onLeave?.();
      },
    });
    entered.settled(made);
    return made;
  };
  /** The step's requests waiting now, by label. */
  const of = (tag: object): readonly string[] =>
    [...(waits.get(tag) ?? [])].map((wait) => wait.label);
  return {
    of,
    /** The step's request with this label waiting now, if any. */
    pending: (tag: object, label: string) =>
      [...(waits.get(tag) ?? [])].find((wait) => wait.label === label),
    /** The step's waits, and the request of its own the stall detector ended, if any. */
    step: (tag: object): StepView => ({
      own: () => of(tag),
      stalled: () => stalls.get(tag),
    }),
    /** The next leave time, for a request this does not watch. */
    tick: () => ++clock,
    /** Whether the step's relief awaits a flush now (`WritePathImpl.observeRelief`). */
    relieving: (tag: object) => relieving.has(tag),
    /** The admission tokens each step's relief was observed under. */
    tokens: (tag: object) =>
      [...observed].filter(([, step]) => step === tag).map(([token]) => token),
    restore() {
      WritePathImpl.observeRelief = null;
      WritePathImpl.nameWork = null;
      prototype.admit = admit;
      prototype.admitGroup = admitGroup;
    },
  };
}
/**
 * The work settles, its step waits in the governor on a request of its own (`own`, from
 * `watchStepWaits`), or the test itself holds it (`parked`: a hook it awaits), whichever comes
 * first, checked after each timer turn: decided by the step's state, never by a clock
 * (STEP_HOLD_REACH_TIMING: a 200 ms window let a slow run free the step's tight metadata before its
 * freezes, so no pin came from its hold; the cancel property's windows decided whether A and B had
 * waited). It never advances a history on the clock: a step that does none of these in 8 s fails,
 * after one more check, with what it saw; so does one whose own wait the governor's stall detector
 * ended (5 s, `Governor.stallAfterMs`), which only a wait this missed can reach.
 */
async function settledOrWaiting<T>(
  step: string,
  work: Promise<T>,
  governor: Governor,
  own: StepView,
  parked: () => boolean = () => false,
): Promise<{ result: T | typeof PENDING; own: readonly string[]; parked: boolean }> {
  const outcome: { settled: boolean; value?: T } = { settled: false };
  void work.then((value) => {
    outcome.settled = true;
    outcome.value = value;
  });
  for (const stall = Date.now() + 8_000; ;) {
    await sleep(0);
    const expired = Date.now() >= stall;
    const stalled = own.stalled();
    if (stalled !== undefined)
      throw new Error(
        `${step}'s wait "${stalled}" was ended by the governor's stall detector: it waited ` +
          `unreleased, the governor's ${JSON.stringify(governor.queueLengths)}`,
      );
    if (outcome.settled) return { result: outcome.value as T, own: [], parked: false };
    if (parked()) return { result: PENDING, own: [], parked: true };
    const waits = own.own();
    if (waits.length > 0) return { result: PENDING, own: waits, parked: false };
    if (expired)
      throw new Error(
        `${step} neither settled, waited in the governor nor was parked in 8 s: its waits none, ` +
          `the governor's ${JSON.stringify(governor.queueLengths)}, turnstile ` +
          String(governor.turnstileWaiters),
      );
  }
}
/** A release that found the step waiting found a request of the step's own (#115 review). */
const expectOwnWait = (
  step: string,
  released: { result: unknown; own: readonly string[]; parked: boolean },
) => {
  if (released.result === PENDING && !released.parked)
    expect(released.own, `${step} waits on a request of its own`).not.toEqual([]);
};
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
  /** The other holder keeps its memory for good, registered as a lifetime holding
   * (`registerPermanent`), instead of closing once the step waits on a request of its own: no
   * release the step could wait for comes, so it must be written or refused typed, never stall
   * (OWN_CREDIT_HOLD_AND_WAIT's control). */
  readonly otherHolds?: boolean;
  /** Committed rows left in the live memtable before the statement (its relief flushes them),
   * `width` wide or one byte (`preWide`); earlier rows are flushed first. */
  readonly preRows?: number;
  readonly preWide?: boolean;
  /** A request asked the writer to reclaim between the earlier writes and the statement: its idle
   * live memtable spilled (frozen), and that flush is held at its publish until the step's relief
   * awaits it (`watchStepWaits` `relieving`), so the statement finds no live memtable (UPDATE's
   * delete half opens one, and pins its state, inside the step). Held until the step settled, it
   * waited on the step whose relief waited on it: the harness's cycle, not the engine's. */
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
   * parent-side check of c's index (`#actions`; #89 r4 review P2-2). With "cascade" or "setNull",
   * c's foreign key has that action and one row of c references the deleted row: the check's
   * action writes c (#89 r6 review P3-3). */
  readonly parentDelete?: true | "cascade" | "setNull";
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
  /** The step waited for its rows in the governor at any time before it settled (`waited` is
   * sampled when the test decides to release the other holder; this, after the write). */
  readonly rowWaited: boolean;
  /** R queued behind the step's own row wait: asked while it waited, and not served at once. */
  readonly rBehind: boolean;
  /** R, queued behind, was served once the step's row wait had been. */
  readonly rAfter: boolean;
  /** The statement's rows stored once it ended (ids below 1000, `width` wide): 0 when refused. */
  readonly stored: number;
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
  const steps = watchStepWaits();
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
    steps.restore();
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
    let otherLifetime: (() => void) | null = null;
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
      if (h.parentDelete !== undefined) {
        const action = h.parentDelete;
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
                      onDelete: action === true ? "restrict" : action,
                    },
                  ],
                }),
              })
            ).id ?? 0;
        });
        const children = action === true ? ids : [...ids, UNREFERENCED];
        await autocommit(path, async (s) => {
          await s.table(c).insert(batch(ints(children), ints(children)), null);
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
        if (h.parentDelete !== undefined)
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
        const held = other;
        if (h.otherHolds === true)
          otherLifetime = governor.registerPermanent(() => held.held, "another holder");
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
        const stepId = {};
        // Set by `queueR` (a closure, so not narrowed here).
        const rAsked = { behind: false };
        let rBehind = false;
        let rAfter = false;
        const queueR = () => {
          // Behind the step: asked while its own row wait is queued (`rFirst` asks before it).
          const ahead = steps.pending(stepId, ROW_WAIT);
          rAsked.behind = ahead !== undefined;
          // One grant, admitted as `admit` admits it, for `onLeave`: the governor runs it as it
          // serves R, so the order against the step's row wait is the drain's, not the promises'.
          let rLeft = 0;
          queued = governor
            .admitGroup({
              label: "R",
              grants: [{ label: "R", minimumBytes: asked, spillable: false }],
              onLeave: () => {
                rLeft = steps.tick();
              },
            })
            .then(
              ([served]) => {
                const grant = need(served);
                r = "served";
                // Served after the step's row wait it queued behind left the queue.
                if (ahead?.left !== undefined && ahead.left < rLeft) rAfter = true;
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
        const write = stepTag
          .run(stepId, async () => {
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
          })
          .then(
            () => "written",
            (error: unknown) => answerOf(error),
          );
        // The other holder and the tight metadata stay until the step is written, refused or
        // waiting on its own request: the freezes before its wait meet them every run, whatever
        // the machine's speed. A spilled flush held at its publish is released once the step's
        // relief awaits it.
        const gate = await settledOrWaiting("the step", write, governor, steps.step(stepId), () => {
          if (h.spilled !== true || !steps.relieving(stepId)) return false;
          openSpillFlush?.();
          return true;
        });
        expectOwnWait("the step", gate);
        const early = gate.result;
        const waited = path.maintenance.rowWaits > waitsBefore;
        // The row wait the release saw is one the engine counted for this step.
        if (gate.own.includes(ROW_WAIT)) expect(waited, "the step's row wait counted").toBe(true);
        if (early === PENDING && withR && h.rFirst !== true) {
          queueR();
          // Queued, not served or refused at once: still pending once the microtasks have run.
          await sleep(0);
          rBehind = rAsked.behind && r === "none";
        }
        await sleep(10);
        if (h.otherHolds !== true) {
          other.close();
          other = null;
        }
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
        // Beside a holder kept for good, the writer's own growth left the queue once settled: a
        // growth its own credit funded was withdrawn cleanly, none left queued behind.
        if (h.otherHolds === true && result !== "pending")
          expect(governor.queueLengths.holders, "no writer growth left queued").toBe(0);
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
        expect(await within(queued, 6_000), "R settles once the statement has ended").not.toBe(
          PENDING,
        );
        let stored = 0;
        if (path.failure === null) {
          const view = path.pin();
          try {
            stored = (await rowsOf(view, t)).filter(
              (row) => Number(row[0]) < 1000 && String(row[1]).length === h.width,
            ).length;
          } finally {
            view.release();
          }
        }
        if (ended === "committed") {
          const view = path.pin();
          try {
            const stored = (await rowsOf(view, t)).filter((row) => Number(row[0]) < 1000);
            const value = "w".repeat(h.width);
            expect(
              stored.map((row) => row[0]),
              "every row the step wrote",
            ).toEqual(ids);
            expect(
              stored.every((row) => row[1] === value),
              "each row has the new value",
            ).toBe(true);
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
          rBehind,
          rAfter,
          stored,
        };
      } finally {
        if (result === "pending") {
          statement.rollback();
          tx.rollback();
        }
      }
    } finally {
      otherLifetime?.();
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

// OWN_CREDIT_HOLD_AND_WAIT's control: the other holder keeps its memory for good. The step's relief
// flushes the committed rows, and the flush's metadata growth (2 MiB beside it) queues while the
// writer's commit and merge credit is in use; once the step waits on it, that credit is freed (the
// harness's `undo`) and lies idle in the writer's own accounts. It funds the growth: the step is
// written. Without the re-check on a free, the growth waited beside it for memory only the other
// holder's release gives, here never: the governor's stall detector ended it (3/3 on main).
it("funds a relief flush's growth from the writer's own credit freed while it waits, beside a holder kept for good", async () => {
  const outcome = await history(
    {
      kind: "insert",
      rows: 2,
      width: MiB,
      memtableRows: undefined,
      share: 0.95,
      rFirst: true,
      rHolds: true,
      snapshot: true,
      flushRunning: true,
      flushMetadata: 2 * MiB,
      idleRows: false,
      leftKiB: 512,
      preWide: true,
      preRows: 2,
      otherHolds: true,
    },
    false,
  );
  expect(outcome.step, "written, never stalled").toBe("written");
  expect(outcome.flushes, "its relief flushed the committed rows").toBeGreaterThan(0);
  expect(outcome.failure, "the write path stays usable").toBe("null");
  expect(outcome.ended, "committed").toBe("committed");
}, 60_000);

// OWN_CREDIT_HOLD_AND_WAIT through the engine, with nothing allocated by the test: a commit's log
// append is in flight (held in the store) when a flush's metadata growth queues, so the commit's
// window (`COMMIT_MINIMUM_BYTES`) is the writer's working floor and the growth waits beside it. Once
// the append lands the window closes, and its credit, idle in the writer's commit account, funds the
// growth. Without the re-check it waited for memory only the other holder's release gives, here
// never: the governor's stall detector ended it and failed the write path. With more metadata than
// the window frees, the window and the free memory the other holder leaves fund it together
// (OWN_CREDIT_WITH_FREE): without the surrender it waited beside both, as before.
async function flushBesideClosingWindow(metadata: number, freeKiB: number, alone: boolean) {
  Governor.stallAfterMs = 5_000;
  let flushing = false;
  // The first flush waits at its publish (`hold`, after its charge): the next one charges once it
  // is resumed.
  let hold: Promise<void> | null = null;
  let atPublish: (() => void) | null = null;
  let resume: (() => void) | null = null;
  const harness = new Harness("strict", "memory", 2, undefined, {
    // Beyond what the writer holds idle beside its commit window, with the other holder in place.
    flushMetadataBytes: () => (flushing ? metadata : 0),
    beforeFlushPublish: () => {
      const held = hold;
      hold = null;
      if (held === null) return Promise.resolve();
      atPublish?.();
      return held;
    },
    merges: { mode: "off" },
  });
  const governor = new Governor(32 * MiB);
  Object.defineProperty(harness, "governor", { value: governor });
  // The store's log append, held until `landed` (a slow disk): the commit's frames stay in flight.
  interface Session {
    appendLog(bytes: Uint8Array): Promise<number>;
  }
  const backend = harness.backend as unknown as { open(lease: unknown): Promise<Session> };
  const open = backend.open.bind(backend);
  let land: (() => void) | null = null;
  let landed: Promise<void> | null = null;
  backend.open = async (lease) => {
    const session = await open(lease);
    const append = session.appendLog.bind(session);
    session.appendLog = (bytes) =>
      landed === null ? append(bytes) : landed.then(() => append(bytes));
    return session;
  };
  const path = await harness.open();
  let other: Grant | null = null;
  let lifetime: (() => void) | null = null;
  try {
    const ids: number[] = [];
    await autocommit(path, async (s) => {
      for (const name of ["x", "t", "w"])
        ids.push(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("id", INT, false), column("v", TEXT)]),
            })
          ).id ?? 0,
        );
    });
    const [x, t, w] = ids as [number, number, number];
    await path.quiesce();
    // Two full memtables, x's and t's, committed and durable: two flushes, the first held.
    const reached = new Promise<void>((resolve) => {
      atPublish = resolve;
    });
    hold = new Promise<void>((resolve) => {
      resume = resolve;
    });
    for (const table of [x, t]) {
      await autocommit(path, async (s) => {
        await s
          .table(table)
          .insert(batch(ints([1, 2]), texts(["a", "b"].map((v) => v.repeat(4096)))), null);
      });
      await autocommit(path, async (s) => {
        await s.table(table).insert(batch(ints([3]), texts(["c".repeat(4096)])), null);
      });
    }
    expect(await within(reached, 2_000), "the first flush waits at its publish").not.toBe(PENDING);
    // A commit whose log append is in flight: its window stays the writer's floor until it lands.
    landed = new Promise<void>((resolve) => {
      land = resolve;
    });
    const tx = await path.begin();
    const statement = tx.statement({ rules });
    await statement.table(w).insert(batch(ints([1]), texts(["w"])), null);
    await statement.end();
    // Committed, not yet durable: its frames are in flight.
    const receipt = await tx.commit(null);
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - freeKiB * 1024;
    other = governor.tryAdmit({ label: "another holder", minimumBytes: free, spillable: false });
    if (other === null) throw new Error("the other holder");
    const held = other;
    lifetime = governor.registerPermanent(() => held.held, "another holder");
    flushing = true;
    (resume as (() => void) | null)?.();
    for (let i = 0; i < 200 && governor.queueLengths.holders === 0; i++) await sleep(10);
    const commits = need(path.writerHoldings().grants[2]);
    expect(governor.queueLengths.holders, "the flush's growth waits").toBe(1);
    expect(commits.held - commits.allocated, "beside the commit's window").toBeGreaterThan(4 * MiB);
    const lacks = metadata - need(path.writerHoldings().grants[1]).held;
    expect(commits.held - commits.allocated >= lacks, "the window alone funds it").toBe(alone);
    landed = null;
    (land as (() => void) | null)?.();
    await receipt.durable;
    expect(
      await within(
        path.quiesce().then(
          () => "quiet",
          (error: unknown) => answerOf(error),
        ),
        8_000,
      ),
      "the flushes end",
    ).toBe("quiet");
    expect(path.failure, "the write path stays usable").toBe(null);
    expect(governor.queueLengths.holders, "no growth left queued").toBe(0);
    const view = path.pin();
    try {
      for (const table of [x, t]) expect((await rowsOf(view, table)).length).toBe(3);
      expect((await rowsOf(view, w)).length).toBe(1);
    } finally {
      view.release();
    }
  } finally {
    lifetime?.();
    other?.close();
    (land as (() => void) | null)?.();
    (resume as (() => void) | null)?.();
    await harness.close();
    Governor.stallAfterMs = null;
  }
}

it("funds a flush's growth from a commit window that closes while it waits, beside a holder kept for good", async () => {
  await flushBesideClosingWindow(4 * MiB, 64, true);
}, 60_000);

it("funds a flush's growth from a closing commit window and free memory together, beside a holder kept for good", async () => {
  await flushBesideClosingWindow(10 * MiB, 3 * 1024, false);
}, 60_000);

// LIVE_KEY_WRITER_UNSTEPPED's harness credit (#115's rule), pinned: an earlier write's flush loop,
// begun outside the step, runs a flush the step's relief awaits, and that flush's metadata growth
// queues beside the other holder. It is the step's wait only while the step's relief awaits it
// (`WritePathImpl.observeRelief`): listed under its own label, never as the row wait; it leaves when
// the governor serves it, not when the window closes; and the stall detector ending it is the
// step's stall. Never credited, the harness kept the other holder and the step stalled (seed 14850
// on the WIP, 3/10).
for (const holder of ["lets go", "keeps"] as const)
  it(`credits an earlier flush's growth to the step only while its relief awaits it (holder ${holder})`, async () => {
    Governor.stallAfterMs = 5_000;
    let charging = false;
    let reachedPublish: (() => void) | null = null;
    let resume: (() => void) | null = null;
    let hold: Promise<void> | null = null;
    const harness = new Harness("strict", "memory", 2, undefined, {
      flushMetadataBytes: () => (charging ? 2 * MiB : 0),
      beforeFlushPublish: () => {
        const held = hold;
        hold = null;
        if (held === null) return Promise.resolve();
        reachedPublish?.();
        return held;
      },
      merges: { mode: "off" },
    });
    const governor = new Governor(32 * MiB);
    Object.defineProperty(harness, "governor", { value: governor });
    const path = await harness.open();
    const engine = WritePathImpl.prototype;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply)
    const admit = engine.admit;
    const admitted: object[] = [];
    engine.admit = function (this: WritePathImpl, ...args: Parameters<WritePathImpl["admit"]>) {
      if (args[4] !== undefined) admitted.push(args[4]);
      return admit.apply(this, args);
    };
    const steps = watchStepWaits();
    const undo: Array<() => void> = [];
    let other: Grant | null = null;
    try {
      const ids: number[] = [];
      await autocommit(path, async (s) => {
        for (const name of ["x", "t", "w"])
          ids.push(
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput(name, [column("id", INT, false), column("v", TEXT)]),
              })
            ).id ?? 0,
          );
      });
      const [x, t, w] = ids as [number, number, number];
      await path.quiesce();
      // Two full memtables, x's and t's, committed: one flush loop, begun here, outside the step,
      // its first flush held at its publish.
      const reached = new Promise<void>((resolve) => {
        reachedPublish = resolve;
      });
      hold = new Promise<void>((resolve) => {
        resume = resolve;
      });
      for (const table of [x, t]) {
        await autocommit(path, async (s) => {
          await s
            .table(table)
            .insert(batch(ints([1, 2]), texts(["a", "b"].map((v) => v.repeat(4096)))), null);
        });
        await autocommit(path, async (s) => {
          await s.table(table).insert(batch(ints([3]), texts(["c".repeat(4096)])), null);
        });
      }
      expect(await within(reached, 2_000), "the loop's first flush waits at its publish").not.toBe(
        PENDING,
      );
      const tx = await path.begin();
      const statement = tx.statement({ rules });
      statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
      // No idle credit of the writer's own but its metadata account's (the step's metadata minimum
      // is funded, so its relief is its first wait), and no free memory but 64 KiB: another
      // holder takes it.
      const [rows, , ...rest] = path.writerHoldings().grants;
      for (const grant of [need(rows), ...rest]) {
        const idle = grant.held - grant.allocated - grant.loaned;
        if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
      }
      const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - 64 * 1024;
      other = governor.tryAdmit({ label: "another holder", minimumBytes: free, spillable: false });
      if (other === null) throw new Error("the other holder");
      const rowWaits = path.maintenance.rowWaits;
      charging = true;
      const stepId = {};
      const view = steps.step(stepId);
      const write = stepTag
        .run(stepId, async () => {
          await statement
            .table(w)
            .insert(batch(ints([1, 2]), texts(["w", "w"].map((v) => v.repeat(MiB)))), null);
        })
        .then(
          () => "written",
          (error: unknown) => answerOf(error),
        );
      // Its relief awaits the held loop: the window opens before any growth of that loop is
      // queued, and nothing of the loop's is the step's yet.
      for (let i = 0; i < 400 && !steps.relieving(stepId); i++) await sleep(5);
      expect(steps.relieving(stepId), "the step's relief awaits the loop").toBe(true);
      expect(view.own(), "nothing credited before the loop's growth").toEqual([]);
      // The loop's next flush, t's, charges its metadata growth: queued beside the other holder,
      // made outside every step while the step's relief awaits it.
      (resume as (() => void) | null)?.();
      if (holder === "keeps") {
        // Nothing releases: the stall detector ends the loop's growth, the step's stall.
        const failed = await settledOrWaiting("the step", write, governor, view).then(
          (outcome) => outcome.own,
          (error: unknown) => answerOf(error),
        );
        if (Array.isArray(failed)) {
          expect(failed.join(), "the credited wait").toMatch(/^complete grow write path metadata$/);
          for (let i = 0; i < 1_600 && view.stalled() === undefined; i++) await sleep(5);
        }
        expect(view.stalled(), "the loop's growth ended by the stall detector is the step's").toBe(
          "complete grow write path metadata",
        );
        return;
      }
      const gate = await settledOrWaiting("the step", write, governor, view);
      expect(gate.result, "the step waits").toBe(PENDING);
      // Under its own label, never the row wait: the step made no row wait.
      expect(gate.own, "the loop's growth credited").toEqual(["complete grow write path metadata"]);
      expect(path.maintenance.rowWaits, "no row wait of the step's").toBe(rowWaits);
      const wait = steps.pending(stepId, "complete grow write path metadata");
      expect(wait?.left, "listed until it leaves the queue").toBe(undefined);
      other.close();
      other = null;
      for (const step of undo.splice(0)) step();
      // The governor served it in that drain: it left then, with its own tick, while the step's
      // relief still awaits the loop.
      expect(wait?.left, "left when the governor served it").not.toBe(undefined);
      expect(steps.relieving(stepId), "before the window closes").toBe(true);
      expect(steps.of(stepId), "no wait listed once served").toEqual([]);
      expect(await within(write, 8_000), "written").toBe("written");
      await statement.end();
      await (
        await tx.commit(null)
      ).durable;
      expect(steps.relieving(stepId), "the window closed").toBe(false);
      // Observed by the step's admission tokens, never the write path's state.
      const observed = steps.tokens(stepId);
      expect(observed.length, "observed").toBeGreaterThan(0);
      for (const token of observed) expect(admitted, "an admission token").toContain(token);
      expect(path.failure, "the write path stays usable").toBe(null);
    } finally {
      engine.admit = admit;
      steps.restore();
      other?.close();
      for (const step of undo) step();
      (resume as (() => void) | null)?.();
      await harness.close();
    }
  }, 60_000);

// The same window, #115's rule from the other side: a merge grows the writer's accounts under the
// same label prefix, outside every step, while the step's relief awaits a flush. The step does not
// await the merge, so its growth is never the step's (credited, the harness would release the other
// holder for work the step is not blocked on).
it("never credits a merge's growth to a step whose relief awaits a flush", async () => {
  Governor.stallAfterMs = 5_000;
  let merging = false;
  let reachedPublish: (() => void) | null = null;
  let resume: (() => void) | null = null;
  let hold: Promise<void> | null = null;
  const harness = new Harness("strict", "memory", 2, undefined, {
    mergeCreditBytes: () => (merging ? 8 * MiB : 0),
    beforeFlushPublish: () => {
      const held = hold;
      hold = null;
      if (held === null) return Promise.resolve();
      reachedPublish?.();
      return held;
    },
    merges: { mode: "manual", fanIn: 2 },
  });
  const governor = new Governor(32 * MiB);
  Object.defineProperty(harness, "governor", { value: governor });
  const path = await harness.open();
  const steps = watchStepWaits();
  const undo: Array<() => void> = [];
  let other: Grant | null = null;
  let maintenance: Promise<string> | null = null;
  try {
    const ids: number[] = [];
    await autocommit(path, async (s) => {
      for (const name of ["m", "x", "t", "w"])
        ids.push(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("id", INT, false), column("v", TEXT)]),
            })
          ).id ?? 0,
        );
    });
    const [m, x, t, w] = ids as [number, number, number, number];
    // Two runs of m's, flushed: a merge is due when maintenance runs (manual merges).
    for (const first of [1, 4]) {
      await autocommit(path, async (s) => {
        await s.table(m).insert(batch(ints([first, first + 1]), texts(["m", "m"])), null);
      });
      await autocommit(path, async (s) => {
        await s.table(m).insert(batch(ints([first + 2]), texts(["m"])), null);
      });
      await path.quiesce();
    }
    const merges = path.maintenance.merges;
    // Two full memtables, x's and t's, committed: one flush loop, its first flush held at its
    // publish.
    const reached = new Promise<void>((resolve) => {
      reachedPublish = resolve;
    });
    hold = new Promise<void>((resolve) => {
      resume = resolve;
    });
    for (const table of [x, t]) {
      await autocommit(path, async (s) => {
        await s
          .table(table)
          .insert(batch(ints([1, 2]), texts(["a", "b"].map((v) => v.repeat(4096)))), null);
      });
      await autocommit(path, async (s) => {
        await s.table(table).insert(batch(ints([3]), texts(["c".repeat(4096)])), null);
      });
    }
    expect(await within(reached, 2_000), "the loop's first flush waits at its publish").not.toBe(
      PENDING,
    );
    const tx = await path.begin();
    const statement = tx.statement({ rules });
    statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
    // As above: no idle credit but the metadata account's, no free memory but 64 KiB.
    const [rows, , ...rest] = path.writerHoldings().grants;
    for (const grant of [need(rows), ...rest]) {
      const idle = grant.held - grant.allocated - grant.loaned;
      if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
    }
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - 64 * 1024;
    other = governor.tryAdmit({ label: "another holder", minimumBytes: free, spillable: false });
    if (other === null) throw new Error("the other holder");
    const stepId = {};
    const view = steps.step(stepId);
    const write = stepTag
      .run(stepId, async () => {
        await statement
          .table(w)
          .insert(batch(ints([1, 2]), texts(["w", "w"].map((v) => v.repeat(MiB)))), null);
      })
      .then(
        () => "written",
        (error: unknown) => answerOf(error),
      );
    for (let i = 0; i < 400 && !steps.relieving(stepId); i++) await sleep(5);
    expect(steps.relieving(stepId), "the step's relief awaits the held flush").toBe(true);
    // m's merge, outside every step, charges its credit: queued beside the other holder while the
    // step's relief awaits the flush.
    merging = true;
    const queued = governor.queueLengths.holders;
    maintenance = path.runMaintenance().then(
      () => "merged",
      (error: unknown) => answerOf(error),
    );
    for (let i = 0; i < 400 && governor.queueLengths.holders === queued; i++) await sleep(5);
    expect(governor.queueLengths.holders, "the merge's growth waits").toBe(queued + 1);
    expect(steps.relieving(stepId), "while the step's relief awaits the flush").toBe(true);
    expect(view.own(), "the merge's growth is not the step's").toEqual([]);
    expect(await within(write, 50), "the step still waits for its flush").toBe(PENDING);
    other.close();
    other = null;
    for (const step of undo.splice(0)) step();
    (resume as (() => void) | null)?.();
    expect(await within(write, 8_000), "written").toBe("written");
    expect(await within(maintenance, 8_000), "merged").toBe("merged");
    expect(path.maintenance.merges, "the merge ran").toBeGreaterThan(merges);
    await statement.end();
    await (
      await tx.commit(null)
    ).durable;
    expect(view.stalled(), "no stall").toBe(undefined);
    expect(path.failure, "the write path stays usable").toBe(null);
  } finally {
    steps.restore();
    other?.close();
    for (const step of undo) step();
    (resume as (() => void) | null)?.();
    await maintenance;
    await harness.close();
  }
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
// refused typed by its wait (GOVERNOR-WAIT-POLICY point 5), naming memory held for good as the cause,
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
        : typed(beside.step) && beside.step.includes("needs memory held for good beside it")
          ? "refused typed, naming memory held for good"
          : beside.step;
    expect(wrong).toEqual([]);
    expect(["written", "refused typed, naming memory held for good"]).toContain(besideAnswer);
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
      if (beside.rBehind) reach.reach("a request queued behind it");
      if (beside.rBehind && beside.rAfter) reach.reach("the request served after it");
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

// UPDATE's delete half (its tombstones, marks and key delta) is funded by its step: admitted for
// both halves before either allocates (R* PR 3b, G4; LIVE_KEY_WRITER_UNSTEPPED ruling 1). It grew
// its memtable's key delta before the step's admission, with no hold and no wait, and R queued
// first took what it would grow into: refused there, typed, though written alone (#89 r3 review
// P2-3; 15361:2). Now it waits beside R and is written, R is served once the statement has ended,
// and no hold is left (`history`). An untyped escape fails the outcome, and an unbounded wait the
// history's own checks (`settledOrWaiting`, `within`).
it("funds an R-first UPDATE's delete half in its step, and writes it beside R (3b, G4)", async () => {
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const admit = engine.admit;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const live = engine.liveMemtable;
  const writes: Array<{ rows: number | undefined; token: object | undefined }> = [];
  let active: object | undefined;
  let pinsDuringSizing = 0;
  engine.liveMemtable = function (id, rows) {
    if (stepTag.getStore() !== undefined && workTag.getStore() === undefined)
      writes.push({ rows, token: this.stepHeld ? active : undefined });
    return live.call(this, id, rows);
  };
  engine.admit = function (this: WritePathImpl, bytes, growth, wait, rows, token) {
    if (stepTag.getStore() !== undefined && workTag.getStore() === undefined) active = token;
    if (growth === undefined) return admit.call(this, bytes, growth, wait, rows, token);
    const shared = this.shared;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
    const pin = shared.pinState;
    return admit.call(
      this,
      bytes,
      () => {
        shared.pinState = function (...args) {
          pinsDuringSizing++;
          return pin.apply(this, args);
        };
        try {
          return growth();
        } finally {
          shared.pinState = pin;
        }
      },
      wait,
      rows,
      token,
    );
  };
  let beside: Outcome;
  try {
    beside = await history({
      kind: "update",
      rows: 1,
      width: MiB / 2,
      memtableRows: 2,
      share: 0.95,
      preRows: 1,
      flushMetadata: 2 * MiB,
      rFirst: true,
    });
  } finally {
    engine.admit = admit;
    engine.liveMemtable = live;
  }
  expect(pinsDuringSizing, "repricing after a flush uses no unadmitted snapshot pin").toBe(0);
  expect(writes.map((write) => write.rows)).toEqual([0, 1]);
  expect(writes[0]?.token, "the tombstone and append share an admitted step").toBeDefined();
  expect(writes[1]?.token).toBe(writes[0]?.token);
  expect({
    admitted: beside.admitted,
    step: beside.step,
    ended: beside.ended,
    r: beside.r,
    failure: beside.failure,
    stored: beside.stored,
  }).toEqual({
    admitted: true,
    step: "written",
    ended: "committed",
    r: "served",
    failure: "null",
    stored: 1,
  });
}, 60_000);

// Its misfit: the same UPDATE beside a holder that keeps all but 64 KiB for good, with nothing its
// relief could free. Its step can never be funded: refused in its admission, typed 53200, before
// either half's effect, and nothing stored; the write path stays usable.
it("refuses an UPDATE whose step can never be funded, typed, before either half", async () => {
  const outcome = await history(
    { kind: "update", rows: 4, width: MiB, memtableRows: 2, share: 0.95, otherHolds: true },
    false,
  );
  expect({
    admitted: outcome.admitted,
    step: typed(outcome.step) ? "typed" : outcome.step,
    failure: outcome.failure,
    stored: outcome.stored,
  }).toEqual({ admitted: true, step: "typed", failure: "null", stored: 0 });
}, 60_000);

// UPDATE's delete half opens a live memtable for its tombstones when none is live, and pins the new
// state: inside its step now (LIVE_KEY_WRITER_UNSTEPPED ruling 1), so a pin neither the metadata
// account nor the step's hold funds is the step's freeze's refusal, typed 53200, before the
// statement's effect, nothing stored. It escaped as an untyped ParseBudgetError (#89 r4 review
// P2-3: an upsert over SQL, beside other sessions). Forced: the metadata account and the move of the
// hold's credit into it refuse only the delete half's publication. `spilled`: the statement finds
// no live memtable, and the spill's flush is released once the step's relief awaits it.
it("refuses the pin of the delete half's new memtable in its step, typed, nothing stored", async () => {
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { liveMemtable } = engine;
  const governor = Governor.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply/call)
  const { transferCredit } = governor;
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
  governor.transferCredit = function (this: Governor, source: Grant, target: Grant, bytes) {
    return deleteHalf ? false : transferCredit.call(this, source, target, bytes);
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
      stored: outcome.stored,
    }).toEqual({ admitted: true, step: "typed", failure: "null", stored: 0 });
  } finally {
    engine.liveMemtable = liveMemtable;
    governor.transferCredit = transferCredit;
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

/** A step rolled back while it waits for its rows, then the next step (#89 r6 review P2-2). */
interface Cancelled {
  /** A's INSERT: rows × width, waiting for its rows when its owner rolls it back. */
  readonly aRows: number;
  readonly aWidth: number;
  /** B's INSERT, begun while A's admission is still suspended. */
  readonly bRows: number;
  readonly bWidth: number;
  readonly memtableRows: number | undefined;
  /** R, queued behind B's wait: a share of what the other holder frees. */
  readonly share: number;
  /** B's metadata cut to none: its freezes' pins come from its hold (`#stepPin`). */
  readonly tight: boolean;
  /** "statement": A's statement rolled back, B in the same transaction; "transaction": both. */
  readonly mode: "statement" | "transaction";
  /** Free memory the other holder leaves (KiB): B's begin fits its metadata in it. */
  readonly leftKiB: number;
  /** A's admission completes only once B's step was admitted: A's end (`#stored`, its statement
   * already rolled back) comes after B began, as a slower turn order has it. */
  readonly late: boolean;
}

/**
 * B's step, after A's (`withA`) was rolled back while it waited in the governor with no abort
 * (`WriteTransaction.rollback`, `Statement.rollback`: the owner may cancel at any await). A's wait
 * stays queued, and once served its admission chain resumes after B's began. Then the other
 * holder closes.
 */
async function cancelled(o: Cancelled, withA: boolean) {
  Governor.stallAfterMs = 5_000;
  const harness = new Harness("strict", "memory", o.memtableRows);
  const governor = new Governor(32 * MiB);
  Object.defineProperty(harness, "governor", { value: governor });
  const path = await harness.open();
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply)
  const { admit } = engine;
  let bAdmitted = false;
  let bSettled = false;
  let who = "setup";
  let admittedB: () => void = () => undefined;
  const bAdmits = new Promise<void>((resolve) => {
    admittedB = resolve;
  });
  /** A's admission completed after B's step was admitted (`late`). */
  let aLate = false;
  /** A's admission, served, held by `late` until B's step is admitted. */
  let aParked = false;
  const steps = watchStepWaits();
  engine.admit = function (this: WritePathImpl, ...args: Parameters<WritePathImpl["admit"]>) {
    if (who === "B") {
      bAdmitted = true;
      admittedB();
    }
    const admitted = admit.apply(this, args);
    if (who !== "A" || !o.late) return admitted;
    return Promise.resolve(admitted).then(async () => {
      aParked = true;
      await bAdmits;
      aLate = true;
    });
  };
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
    await path.quiesce();
    const txA = await path.begin();
    const sA = withA ? txA.statement({ rules }) : null;
    if (sA !== null) sA.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
    const [rows, metadata, commits, merge] = path.writerHoldings().grants;
    const forecasts: Array<() => void> = [];
    const take = (grant: Grant | undefined, list: Array<() => void>) => {
      if (grant === undefined) return;
      const idle = grant.held - grant.allocated - grant.loaned;
      if (idle > 0 && grant.allocate(idle)) list.push(() => grant.free(idle));
    };
    take(rows, undo);
    take(commits, forecasts);
    take(merge, forecasts);
    undo.push(() => {
      for (const each of forecasts.splice(0)) each();
    });
    const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - o.leftKiB * 1024;
    other = governor.tryAdmit({ label: "another holder", minimumBytes: free, spillable: false });
    if (other === null) throw new Error("the other holder");
    const waitsBefore = path.maintenance.rowWaits;
    let aWaited = false;
    /** A had its own row wait in the governor when it was rolled back. */
    let aLiveWait = false;
    /** When A's insert settled: before B's step was admitted, while it was in flight, or after. */
    let aEnded = "before B";
    let aWrite: Promise<unknown> = Promise.resolve();
    if (sA !== null) {
      who = "A";
      const aId = {};
      const ids = Array.from({ length: o.aRows }, (_, i) => 100 + i);
      aWrite = stepTag
        .run(aId, async () => {
          await sA
            .table(t)
            .insert(batch(ints(ids), texts(ids.map(() => "a".repeat(o.aWidth)))), null);
        })
        .then(
          () => undefined,
          () => {
            if (bAdmitted) aEnded = bSettled ? "after B" : "in flight";
          },
        );
      // Rolled back once its insert waits in the governor on a request of its own, is held by
      // `late`, or settled: not after a fixed 100 ms.
      expectOwnWait(
        "A",
        await settledOrWaiting("A", aWrite, governor, steps.step(aId), () => aParked),
      );
      aLiveWait = steps.of(aId).includes(ROW_WAIT);
      aWaited = path.maintenance.rowWaits > waitsBefore;
      sA.rollback();
      if (o.mode === "transaction") txA.rollback();
    }
    let txB = txA;
    if (sA !== null && o.mode === "transaction") {
      for (const each of forecasts.splice(0)) each();
      txB = await path.begin();
      take(commits, forecasts);
      take(merge, forecasts);
    }
    const sB = txB.statement({ rules });
    sB.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
    if (o.tight && metadata !== undefined) take(metadata, undo);
    who = "B";
    // B's own requests: A's wait, still queued, is not one of them.
    const bId = {};
    const bIds = Array.from({ length: o.bRows }, (_, i) => 1 + i);
    const bWrite = stepTag
      .run(bId, async () => {
        await sB
          .table(t)
          .insert(batch(ints(bIds), texts(bIds.map(() => "b".repeat(o.bWidth)))), null);
      })
      .then(
        () => "written",
        (error: unknown) => answerOf(error),
      )
      .finally(() => {
        bSettled = true;
      });
    const released = await settledOrWaiting("B", bWrite, governor, steps.step(bId));
    expectOwnWait("B", released);
    const early = released.result;
    const bWaited = path.maintenance.rowWaits > waitsBefore + (aWaited ? 1 : 0);
    // The row wait B's release saw is one the engine counted for B, not A's.
    if (released.own.includes(ROW_WAIT)) expect(bWaited, "B's row wait counted").toBe(true);
    const asked = Math.max(1, Math.floor(o.share * free));
    const queued =
      early === PENDING
        ? governor.admit({ label: "R", minimumBytes: asked, spillable: false }).then(
            (grant) => {
              grant.close();
            },
            () => undefined,
          )
        : Promise.resolve();
    await sleep(10);
    other.close();
    other = null;
    for (const each of undo.splice(0)) each();
    path
      .writerHoldings()
      .grants.find((grant) => grant.held >= grant.allocated + grant.loaned)
      ?.release(0);
    const settled = await within(bWrite, 8_000);
    const b = settled === PENDING ? "pending" : settled;
    // The rolled-back write answers its caller (#115 review P1): a lost answer hangs it.
    expect(await within(aWrite, 2_000), "the rolled-back write settles").not.toBe(PENDING);
    let ended = "n/a";
    if (b === "written")
      try {
        await sB.end();
        await txB.commit(null);
        ended = "committed";
      } catch (error) {
        ended = answerOf(error);
        sB.rollback();
        txB.rollback();
      }
    else {
      sB.rollback();
      txB.rollback();
    }
    expect(await within(queued, 6_000), "R settles once B's statement has ended").not.toBe(PENDING);
    return {
      b,
      ended,
      bWaited,
      aWaited,
      aLiveWait,
      aEnded,
      aLate,
      failure: path.failure === null ? "null" : answerOf(path.failure),
    };
  } finally {
    engine.admit = admit;
    steps.restore();
    other?.close();
    for (const each of undo) each();
    await harness.close();
  }
}

// The step's admission state (its hold, its need record, its pins) was one slot per write path,
// keyed by the published state, not by the step (#89 r6 review P2-2): a statement rolled back while
// its step waited (no abort) left its admission chain alive, and once served it reused the next
// step's need, replaced its hold and ended it while that step was in flight. B was refused 53200
// where it is written alone (statement mode, 6 or 8 × 512 KiB, tight, 2 MiB left: a regression
// since r4), and beside A's chain in 8 more statement shapes (pre-existing). Each step now owns its
// admission (a token): a chain whose step is no longer current transfers nothing and ends nothing.
// Law: B answers no worse than it does alone (WriteTransaction.rollback, "the owner may cancel
// before commit": a cancelled statement leaves the next one nothing to pay).
// Drawn: the review's 32 shapes, and a wider family around them.
const CANCEL_SHAPES: fc.Arbitrary<Cancelled> = fc
  .record<Cancelled>({
    aRows: fc.constant(4),
    aWidth: fc.constant(MiB),
    bRows: fc.constantFrom(4, 6, 8),
    bWidth: fc.constant(MiB / 2),
    memtableRows: fc.constantFrom(2, undefined),
    share: fc.constantFrom(0.6, 0.9),
    tight: fc.boolean(),
    mode: fc.constantFrom("statement", "transaction"),
    leftKiB: fc.constantFrom(1024, 2048),
    late: fc.boolean(),
  })
  .map((o) =>
    // The review's 32: 4 × 1 MiB untight (memtables of 2 or the default), or 6 or 8 × 512 KiB tight.
    o.bRows === 4 ? { ...o, bWidth: MiB, tight: false } : { ...o, memtableRows: 2, tight: true },
  );
const CANCEL_WIDER: fc.Arbitrary<Cancelled> = fc
  .record<Cancelled>({
    aRows: fc.integer({ min: 1, max: 4 }),
    aWidth: fc.constantFrom(MiB / 2, MiB),
    bRows: fc.integer({ min: 2, max: 10 }),
    bWidth: fc.constantFrom(MiB / 4, MiB / 2, MiB),
    memtableRows: fc.constantFrom(2, 4, undefined),
    share: fc.constantFrom(0.6, 0.75, 0.9, 0.95),
    tight: fc.boolean(),
    mode: fc.constantFrom("statement", "transaction"),
    // At least 1 MiB: B's begin fits its metadata in what the other holder leaves.
    leftKiB: fc.constantFrom(1024, 2048),
    late: fc.boolean(),
  })
  // A up to the review's 4 MiB: B's next transaction begins beside the other holder, and its begin's
  // metadata must fit in what is left (a holder that never lets go would stall it by construction).
  .filter((o) => o.bRows * o.bWidth <= 6 * MiB);

it("lets a step rolled back while it waits take nothing from the next step, generated", async () => {
  const reach = createReach("step cancel", STEP_CANCEL_REACH);
  const wrong: unknown[] = [];
  for (const seed of seedsFor("next-step-hold-cancel", [0x3a11, 0x3a12]))
    for (const o of fc.sample(
      fc.oneof({ weight: 1, arbitrary: CANCEL_SHAPES }, { weight: 1, arbitrary: CANCEL_WIDER }),
      { seed, numRuns: 24 },
    )) {
      reach.beginHistory();
      const beside = await cancelled(o, true);
      const alone = await cancelled(o, false);
      const answer = (outcome: typeof beside) => ({
        b: outcome.b,
        ended: outcome.ended,
        failure: outcome.failure,
      });
      // Never worse than alone: written alone, written beside with the same end; refused alone
      // (typed: a tight shape main refuses too), written or refused typed beside.
      const laws =
        beside.failure === "null" &&
        alone.failure === "null" &&
        (alone.b === "written"
          ? beside.b === "written" && beside.ended === alone.ended
          : typed(alone.b) && (beside.b === "written" || typed(beside.b)));
      if (!laws) wrong.push({ seed, ...o, beside: answer(beside), alone: answer(alone) });
      // Credited only when A had its own row wait queued at its rollback (#115 review).
      if (beside.aLiveWait) reach.reach(`a step rolled back while it waited (${o.mode})`);
      if (beside.aWaited && beside.aEnded !== "before B")
        reach.reach("its admission resumed after the next step began");
      if (beside.aWaited && beside.aEnded === "in flight")
        reach.reach("its admission resumed while the next step was in flight");
      if (beside.bWaited) reach.reach("the next step waited for its rows");
      if (beside.aLate) reach.reach("its admission completed after the next step was admitted");
      if (beside.b === "written") reach.reach("the next step written beside the rolled-back one");
    }
  expect(wrong).toEqual([]);
  reach.assertReached();
}, 600_000);

// Relief refused part way (#89 r6 review P2-1): `#relieve` freezes the two largest live memtables,
// and a refused pin threw out of the loop before relief staged and scheduled the flush. With the
// first freeze published and the second refused, the first memtable stayed frozen with no flush,
// and the step waited in the governor for memory its own flush would free: stalled while the other
// holder kept its memory, refused 53200 once it let go, where it is written in milliseconds
// unforced. A refusal now stops the freezing, not the relief. Forced at each of relief's pins in
// turn (the first, the second, every one), with the other holder keeping its memory or letting go.
// Shape: u holds 6 × 1 MiB committed live rows, t one small row; the other holder takes all free
// memory but 64 KiB; the step inserts 2 × 1 MiB into t. Or the first freeze is short (#89 r7 review
// P2-1): v holds 3 × 1 MiB and u 2 × 1 MiB, so flushing v, relief's first freeze, does not fund the
// step on its own; relief that threw the refusal after that attempt left the step waiting in the
// governor for u's memory (stalled while the holder kept its memory), and it now tries again,
// freezing u, the memtable whose pin was refused, and t. Or, with no pin refused, the memory relief
// could free is spread over 40 live memtables of 128 KiB (#89 r8 review P2-1): relief that stopped
// after 8 attempts (16 freezes) left the step waiting in the governor for the 24 it had not frozen,
// stalled while the holder kept its memory (main the same); it now goes on while an attempt froze
// something.
// With the first pin refused, nothing is frozen and u's rows stay: the step waits, so only a holder
// that lets go is drawn there (one that keeps its memory would stall it by construction).
const RELIEF_REFUSED = [
  ["first", "lets go", "first freeze funds"],
  ["second", "keeps", "first freeze funds"],
  ["second", "lets go", "first freeze funds"],
  ["every", "lets go", "first freeze funds"],
  ["second", "keeps", "first freeze short"],
  ["second", "lets go", "first freeze short"],
  ["no", "keeps", "forty small"],
  ["no", "lets go", "forty small"],
] as const;
for (const [refused, holder, shape] of RELIEF_REFUSED)
  it(`relief whose ${refused} pin is refused still flushes what it froze (holder ${holder}, ${shape})`, async () => {
    Governor.stallAfterMs = 5_000;
    const harness = new Harness("strict", "memory");
    const governor = new Governor(32 * MiB);
    Object.defineProperty(harness, "governor", { value: governor });
    const path = await harness.open();
    const budget = MetadataBudget.prototype;
    const prototype = Governor.prototype;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (call)
    const { allocate } = budget;
    // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (call)
    const { transferCredit } = prototype;
    const steps = watchStepWaits();
    let armed = false;
    let pins = 0;
    let refusedPins = 0;
    const reliefPin = () => {
      if (!armed) return false;
      const limit = Error.stackTraceLimit;
      Error.stackTraceLimit = 40;
      const stack = new Error().stack ?? "";
      Error.stackTraceLimit = limit;
      return stack.includes("#relieve") && stack.includes("#setView");
    };
    // The pin a relief publication charges: refused when it is the one this case refuses. The
    // move of the hold's credit into the account is refused with it.
    let refusing = false;
    budget.allocate = function (this: MetadataBudget, bytes: number) {
      if (reliefPin()) {
        pins++;
        refusing =
          refused === "every" ||
          (refused === "first" ? pins === 1 : refused === "second" && pins === 2);
        if (refusing) {
          refusedPins++;
          return false;
        }
      }
      return allocate.call(this, bytes);
    };
    prototype.transferCredit = function (this: Governor, source: Grant, target: Grant, bytes) {
      return reliefPin() && refusing ? false : transferCredit.call(this, source, target, bytes);
    };
    const undo: Array<() => void> = [];
    let other: Grant | null = null;
    try {
      // [table, rows, KiB each]
      const committed: ReadonlyArray<readonly [string, number, number]> =
        shape === "first freeze funds"
          ? [["u", 6, 1024]]
          : shape === "first freeze short"
            ? [
                ["v", 3, 1024],
                ["u", 2, 1024],
              ]
            : Array.from({ length: 40 }, (_, k) => [`f${String(k)}`, 1, 128] as const);
      let t = 0;
      const filled: number[] = [];
      for (const name of ["t", ...committed.map(([table]) => table)])
        await autocommit(path, async (s) => {
          const id =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput(name, [column("id", INT, false), column("v", TEXT)]),
              })
            ).id ?? 0;
          if (name === "t") t = id;
          else filled.push(id);
        });
      for (const [k, [, count, width]] of committed.entries()) {
        const ids = Array.from({ length: count }, (_, i) => i + 1);
        await autocommit(path, async (s) => {
          await s
            .table(filled[k] ?? 0)
            .insert(batch(ints(ids), texts(ids.map(() => "u".repeat(width * 1024)))), null);
        });
      }
      await autocommit(path, async (s) => {
        await s.table(t).insert(batch(ints([1000]), texts(["p"])), null);
      });
      await path.quiesce();
      const tx = await path.begin();
      const statement = tx.statement({ rules });
      statement.waitHoldings = () => ({ grants: [], lent: path.writerHoldings() });
      const [rows, , commits, merge] = path.writerHoldings().grants;
      for (const grant of [rows, commits, merge]) {
        if (grant === undefined) continue;
        const idle = grant.held - grant.allocated - grant.loaned;
        if (idle > 0 && grant.allocate(idle)) undo.push(() => grant.free(idle));
      }
      const free = governor.capBytes - governor.reserveBytes - governor.usedBytes - 64 * 1024;
      other = governor.tryAdmit({
        label: "another holder",
        minimumBytes: free,
        spillable: false,
      });
      if (other === null) throw new Error("the other holder");
      const waitsBefore = path.maintenance.rowWaits;
      armed = true;
      const ids = [1, 2];
      const stepId = {};
      const write = stepTag
        .run(stepId, async () => {
          await statement
            .table(t)
            .insert(batch(ints(ids), texts(ids.map(() => "w".repeat(MiB)))), null);
        })
        .then(
          () => "written",
          (error: unknown) => answerOf(error),
        );
      if (holder === "lets go") {
        // The holder lets go once the step is written, refused or waiting on its own request, so
        // relief meets it first on every machine (#115 review): not after a fixed 200 ms.
        expectOwnWait(
          "the step",
          await settledOrWaiting("the step", write, governor, steps.step(stepId)),
        );
        other.close();
        other = null;
        for (const step of undo.splice(0)) step();
      }
      const settled = await within(write, 8_000);
      armed = false;
      const step = settled === PENDING ? "pending" : settled;
      const frozen = [t, ...filled]
        .flatMap((id) => path.state().tables.get(id)?.memtables ?? [])
        .filter((memtable) => memtable.state === "frozen").length;
      if (refused === "no") expect(refusedPins).toBe(0);
      else expect(refusedPins, "the pin this case refuses was refused").toBeGreaterThan(0);
      const answer = step === "written" ? step : typed(step) ? "written or typed" : step;
      expect({
        answer,
        waited: path.maintenance.rowWaits > waitsBefore,
        frozen,
        failure: path.failure === null ? "null" : answerOf(path.failure),
      }).toEqual({
        // What the first freeze made room for funds the step at once: written with no wait. When it
        // is short, relief's next attempt freezes the rest: written with no wait too, as when relief
        // needs more than 8 attempts. With nothing frozen, the step waits, then is written or
        // refused typed.
        answer:
          refused === "second" || refused === "no"
            ? "written"
            : answer === "written"
              ? step
              : "written or typed",
        waited: refused !== "second" && refused !== "no",
        frozen: 0,
        failure: "null",
      });
      other?.close();
      other = null;
      for (const each of undo.splice(0)) each();
      if (step === "written") {
        await statement.end();
        await tx.commit(null);
      } else {
        statement.rollback();
        tx.rollback();
      }
    } finally {
      armed = false;
      budget.allocate = allocate;
      prototype.transferCredit = transferCredit;
      steps.restore();
      other?.close();
      for (const each of undo) each();
      await harness.close();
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
  // The figure the refusal prints: what the governor had free above its reserve when the check was
  // refused, read from the governor the step's write path runs under (#89 r8 review P3-2: a
  // constant "0 available" with 13,255,492 B free).
  const governors = Governor.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply)
  const { admit } = governors;
  // The governors that admitted anything, newest last: the current history's.
  const admitted: Governor[] = [];
  governors.admit = function (this: Governor, ...args: Parameters<Governor["admit"]>) {
    admitted.push(this);
    return admit.apply(this, args);
  };
  const engine = WritePathImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (call)
  const { governorFree } = engine;
  const free: number[] = [];
  engine.governorFree = function (this: WritePathImpl) {
    const governor = admitted.at(-1);
    const measured =
      governor === undefined ? -1 : governor.capBytes - governor.reserveBytes - governor.usedBytes;
    const reported = governorFree.call(this);
    expect(reported, "the governor's free bytes above its reserve").toBe(measured);
    free.push(reported);
    return reported;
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
      // Its reason names what happened, a refused read, not who holds the memory: alone, R has
      // closed and nothing else holds any (#89 r7 review P3-2: "other sessions hold", alone too).
      expect(outcome.ended).toContain("statement constraint check was refused memory for its read");
      const printed = Number(/\(32 bytes, (\d+) available\)/.exec(outcome.ended)?.[1] ?? NaN);
      expect(printed, "the free memory the refusal prints").toBeGreaterThan(0);
      expect(printed, "the governor's free memory at the refusal").toBe(free.at(-1));
      expect(outcome.failure).toBe("null");
    }
    expect(refused, "the children's index read was refused").toBeGreaterThan(0);
    expect(ends).toEqual([
      { step: "written", ended: "typed" },
      { step: "written", ended: "typed" },
    ]);
  } finally {
    index.holders = holders;
    governors.admit = admit;
    engine.governorFree = governorFree;
  }
}, 60_000);

// The 53200 mapping covers the check's own reads only (#89 r6 review P3-3): it wrapped all of
// `#actions`, so a cascade's or SET NULL's child write refused memory was answered "statement
// constraint check … other sessions hold", alone too. Forced: the child write (`#deleted`'s
// `applyDelete` or `applyUpdate`) is refused as its old rows' read is, untyped until R* PR 4 funds
// it. Alone, the statement's end answers that refusal as it is, with its own type and text.
it("keeps a cascade's or SET NULL's own refusal at the statement's end, not the check's", async () => {
  const writer = TableWriterImpl.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- invoked below with the original receiver (apply)
  const { applyDelete, applyUpdate } = writer;
  const thrown: ReadDeniedError[] = [];
  const refuse = () => {
    const error = new ReadDeniedError(32);
    thrown.push(error);
    return Promise.reject(error);
  };
  writer.applyDelete = function (this: TableWriterImpl, ...args: Parameters<typeof applyDelete>) {
    return (new Error().stack ?? "").includes("#deleted")
      ? refuse()
      : applyDelete.apply(this, args);
  };
  writer.applyUpdate = function (this: TableWriterImpl, ...args: Parameters<typeof applyUpdate>) {
    return (new Error().stack ?? "").includes("#deleted")
      ? refuse()
      : applyUpdate.apply(this, args);
  };
  try {
    for (const action of ["cascade", "setNull"] as const) {
      const before = thrown.length;
      const outcome = await history(
        {
          kind: "update",
          rows: 2,
          width: MiB / 2,
          memtableRows: 2,
          share: 0.6,
          parentDelete: action,
        },
        false,
      );
      expect(thrown.length, `${action}: the child write was refused`).toBe(before + 1);
      expect({ action, step: outcome.step, ended: outcome.ended }).toEqual({
        action,
        step: "written",
        ended: answerOf(need(thrown.at(-1))),
      });
    }
  } finally {
    writer.applyDelete = applyDelete;
    writer.applyUpdate = applyUpdate;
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

it("holds a DELETE publication pin when admission relief flushes the tombstone receiver", async () => {
  const h = new Harness("strict", "memory");
  const path = await h.open();
  const admit = path.admit.bind(path);
  const live = path.liveMemtable.bind(path);
  const budget = MetadataBudget.prototype;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with its receiver
  const allocate = budget.allocate;
  try {
    const tables: number[] = [];
    for (const name of ["other", "target"]) {
      let id = 0;
      await autocommit(path, async (s) => {
        id = need(
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("v", INT, false)]),
            })
          ).id,
        );
      });
      await autocommit(path, (s) => s.table(id).insert(batch(ints([42])), null));
      tables.push(id);
    }
    const t = need(tables[1]);
    const receivers = tables.map((id) => need(path.state().tables.get(id)?.memtables.at(-1)));
    const receiver = need(receivers[1]);
    expect(receiver.state).toBe("live");
    const reliefDenied = new Set<number>();
    let opening = false;
    let denied = false;
    path.admit = (bytes, growth, wait, rows, token) =>
      admit(
        bytes,
        () => (growth?.() ?? 0) + (receiver.state === "live" ? 1 << 30 : 0),
        wait,
        rows,
        token,
      );
    path.liveMemtable = (id, rows) => {
      if (rows !== 0) return live(id, rows);
      expect(receiver.state, "relief published the old receiver before the mutation").toBe(
        "published",
      );
      opening = true;
      try {
        return live(id, rows);
      } finally {
        opening = false;
      }
    };
    budget.allocate = function (bytes) {
      if (opening && !denied) {
        denied = true;
        return false;
      }
      // Both relief freezes must use the fallback too. Deny the first state-pin charge for each
      // frozen memtable, without denying the allocation once its transfer funded the pin.
      const frozen = receivers.find(
        (memtable) => memtable.state === "frozen" && !reliefDenied.has(memtable.tableId),
      );
      if (bytes === 346 && frozen !== undefined) {
        reliefDenied.add(frozen.tableId);
        return false;
      }
      return allocate.call(this, bytes);
    };
    const pins = path.maintenance.stepPins;
    await autocommit(path, async (s) => {
      expect(await s.table(t).delete(batch(locators(await locate(s.view, t, [42]), t)), null)).toBe(
        1,
      );
    });
    expect(reliefDenied.size, "both relief freezes needed fallback credit").toBe(2);
    expect(denied, "the new publication had to use its fallback credit").toBe(true);
    expect(path.maintenance.stepPins - pins).toBe(3);
    const view = path.pin();
    try {
      expect(await rowsOf(view, t)).toEqual([]);
    } finally {
      view.release();
    }
  } finally {
    path.admit = admit;
    path.liveMemtable = live;
    budget.allocate = allocate;
    await h.close();
  }
});

/**
 * A live insert's text arenas are charged each at its own peak, summed (REPLAY_LIVE_COLUMNS_SUMMED
 * keeps the sum for live inserts; only replay charges the live chunk's columns one after another).
 * Two text columns of the live chunk resize once each, 512 KiB to 1 MiB, value by value (every
 * fifth value NULL); a third, indexed, has room in its arena and its key delta and takes 100 keys of
 * 4,003 B. The step allocates 1,830,944 B: its arenas at their final sizes beside the live writer's
 * key batch (`WritePathImpl.keys`, grown from 4 KiB as the keys are encoded). Its arenas are
 * charged 2,120,148 B summed, 1,595,860 B one column after another. Before the key batch was
 * charged (LIVE_KEY_BATCH_UNADMITTED_GROWTH, `liveKeyBatchBytes`) only the sum's margin held it,
 * and the prefix was refused part way here, 53200; the step is now charged its batch beside the
 * sum. Once it is admitted a reader takes every free byte: it completes as it does alone (G1).
 */
it("completes a live insert of resized text columns and an index's keys beside a reader admitted after it", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
  const proto = WritePathImpl.prototype as unknown as { admit: (...args: unknown[]) => unknown };
  const admit = proto.admit;
  let armed = false;
  let reader: Grant | null = null;
  proto.admit = function (this: unknown, ...args: unknown[]) {
    const admitted = admit.apply(this, args);
    const take = () => {
      if (!armed) return;
      armed = false;
      const governor = h.governor;
      reader = governor.tryAdmit({
        label: "reader",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      });
    };
    if (admitted instanceof Promise) return admitted.then(take);
    take();
    return admitted;
  };
  try {
    const path = await h.open();
    let table = 0;
    await autocommit(path, async (s) => {
      table =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("a", TEXT), column("b", TEXT), column("c", TEXT)], {
              primaryKey: null,
            }),
          })
        ).id ?? 0;
    });
    const c = need(need(path.catalog.table(table)).columns[2]).id;
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { name: "c", tableId: table, columnIds: [c], unique: false, role: "secondary" },
      });
    });
    const rows = (count: number, base: number, a: number, cWidth: number, nulls: boolean) =>
      batch(
        ...[0, 1].map((k) =>
          texts(
            Array.from({ length: count }, (_, r) =>
              nulls && r % 5 === k ? null : String(base + r).padEnd(a, "a"),
            ),
          ),
        ),
        texts(Array.from({ length: count }, (_, r) => String(base + r).padEnd(cWidth, "c"))),
      );
    // a and b: 480,000 B (512 KiB arenas); c: 1,080,000 B (2 MiB arena and key arena).
    await autocommit(path, (s) => s.table(table).insert(rows(300, 0, 1600, 3600, false), null));
    // One short key: its batch shrinks the writer the 300 rows grew (`KeyWriter.reset` runs as a
    // batch starts), so the next step's batch grows from 4 KiB.
    await autocommit(path, (s) =>
      s.table(table).insert(batch(texts([null]), texts([null]), texts(["k"])), null),
    );
    armed = true;
    await autocommit(path, (s) => s.table(table).insert(rows(100, 1000, 1000, 4000, true), null));
    expect(reader, "a reader took every free byte once the step was admitted").not.toBeNull();
  } finally {
    proto.admit = admit;
    (reader as Grant | null)?.close();
    await h.close();
  }
}, 60_000);

/**
 * A live insert step's key batch (LIVE_KEY_BATCH_UNADMITTED_GROWTH): the live writer's key batch
 * (`WritePathImpl.keys`) grows from 4 KiB as the step's keys are encoded, each replaced buffer beside
 * the next, and was in no live step's charge. The store of the case above; the step's text columns
 * are NULL, so no arena grows, and its 100 keys of 4,003 B grow the batch to 512 KiB. It needed
 * 22,996 B and allocated 782,368 B; once it is admitted a reader takes every free byte, and it was
 * refused part way, 53200 "(32768 bytes, 0 available)". Charged its batch (`liveKeyBatchBytes`), it
 * completes as it does alone (G1).
 */
it("completes a live insert whose keys grow the key batch beside a reader admitted after it", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
  const proto = WritePathImpl.prototype as unknown as { admit: (...args: unknown[]) => unknown };
  const admit = proto.admit;
  let armed = false;
  let reader: Grant | null = null;
  proto.admit = function (this: unknown, ...args: unknown[]) {
    const admitted = admit.apply(this, args);
    const take = () => {
      if (!armed) return;
      armed = false;
      const governor = h.governor;
      reader = governor.tryAdmit({
        label: "reader",
        minimumBytes: governor.capBytes - governor.reserveBytes - governor.usedBytes,
        spillable: false,
      });
    };
    if (admitted instanceof Promise) return admitted.then(take);
    take();
    return admitted;
  };
  try {
    const path = await h.open();
    let table = 0;
    await autocommit(path, async (s) => {
      table =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("a", TEXT), column("b", TEXT), column("c", TEXT)], {
              primaryKey: null,
            }),
          })
        ).id ?? 0;
    });
    const c = need(need(path.catalog.table(table)).columns[2]).id;
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { name: "c", tableId: table, columnIds: [c], unique: false, role: "secondary" },
      });
    });
    const rows = (count: number, base: number, a: number | null, cWidth: number) =>
      batch(
        ...[0, 1].map(() =>
          texts(
            Array.from({ length: count }, (_, r) =>
              a === null ? null : String(base + r).padEnd(a, "a"),
            ),
          ),
        ),
        texts(Array.from({ length: count }, (_, r) => String(base + r).padEnd(cWidth, "c"))),
      );
    await autocommit(path, (s) => s.table(table).insert(rows(300, 0, 1600, 3600), null));
    await autocommit(path, (s) =>
      s.table(table).insert(batch(texts([null]), texts([null]), texts(["k"])), null),
    );
    armed = true;
    await autocommit(path, (s) => s.table(table).insert(rows(100, 1000, null, 4000), null));
    expect(reader, "a reader took every free byte once the step was admitted").not.toBeNull();
  } finally {
    proto.admit = admit;
    (reader as Grant | null)?.close();
    await h.close();
  }
}, 60_000);

/**
 * The live and replay key bounds (write/step-charge.ts `keyBytes`) count a decimal key column at a
 * fixed width (32 bytes live, 33 replay), which holds only because a stored NUMERIC's coefficient is
 * at most 128 bits (39 digits, a key of at most 27 bytes). A wider one is refused before its row is
 * stored, so before any key of it is encoded: nothing reaches the key batch or the index. A change
 * that lifts this refusal ("numeric-past-128-bits") must widen both key bounds in the same change:
 * a 1,000-digit key is 507 bytes.
 */
it("refuses a NUMERIC key past 128 bits before encoding it", async () => {
  const h = new Harness("strict", "sim", undefined, undefined, { merges: { mode: "off" } });
  try {
    const path = await h.open();
    const NUMERIC = { kind: "decimal", precision: null, scale: null } as const;
    let table = 0;
    await autocommit(path, async (s) => {
      table =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("t", [column("k", NUMERIC)], { primaryKey: null }),
          })
        ).id ?? 0;
    });
    const k = need(need(path.catalog.table(table)).columns[0]).id;
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { name: "k", tableId: table, columnIds: [k], unique: false, role: "secondary" },
      });
    });
    const values = Array.from({ length: 64 }, (_, r) =>
      BigInt("8".repeat(990) + String(2 * r + 1).padStart(10, "1")),
    );
    const wide: FlatVector = {
      form: "flat",
      type: NUMERIC,
      length: values.length,
      validity: null,
      data: {
        layout: "decimal",
        scale: 0,
        scales: null,
        coefficients: { repr: "wide", values },
        specials: null,
      },
    };
    let encoded = 0;
    const keys = path.keys;
    const reserve = keys.reserveOffsets.bind(keys);
    keys.reserveOffsets = (entries: number) => {
      encoded++;
      return reserve(entries);
    };
    try {
      const refused = await autocommit(path, (s) => s.table(table).insert(batch(wide), null)).then(
        () => null,
        (error: unknown) => error,
      );
      expect(refused).toBeInstanceOf(UnsupportedPlanError);
      expect((refused as UnsupportedPlanError).construct).toBe("numeric-past-128-bits");
      expect(encoded, "no key of the refused rows was encoded").toBe(0);
    } finally {
      keys.reserveOffsets = reserve;
    }
  } finally {
    await h.close();
  }
}, 60_000);
