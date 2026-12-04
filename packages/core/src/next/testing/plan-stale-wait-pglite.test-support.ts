/**
 * Writes and DDL that arrive while another writer holds the writer turn answer as PostgreSQL
 * answers them: generated histories, each compared with a PostgreSQL schedule run in PGlite.
 *
 * A history: a holder, either connection A's transaction (BEGIN, one schema change of t or of
 * another relation, or none) or an autocommit statement held in begin()'s real merge stall; then
 * one to three waiters, each on its own connection, sending a write of t (INSERT, INSERT …
 * SELECT, UPDATE, DELETE, INSERT … ON CONFLICT), prepared or not, with literals or `$n`
 * parameters, with no RETURNING, a computed one or `RETURNING *`, or DDL whose answer depends on
 * where PostgreSQL locks. Some are cancelled while they wait. Then the holder ends (COMMIT or
 * ROLLBACK; a stalled statement is released, or cancelled), and every waiter's answer (its
 * columns and rows, or its SQLSTATE), when it was answered (while the holder was there, or
 * after), the rows of t and audit, and which relation names exist are compared.
 *
 * Law (lead ruling 2026-11-30; PostgreSQL 18 explicit locking, Table 13.2): PostgreSQL resolves
 * every name a statement uses against the committed catalog when it arrives, taking each
 * relation's lock in a fixed order (a DML target before its sources, CREATE TABLE AS's and CREATE
 * VIEW's query before their name, CREATE INDEX's table before its name, `DROP TRIGGER … ON t`'s
 * table AccessShare before the trigger):
 * - a name not visible then (missing, or created by an uncommitted writer) is answered at once:
 *   42P01, 42704, or the IF EXISTS skip; a new name already taken is 42P07 at once, or the IF NOT
 *   EXISTS skip (the name check locks nothing);
 * - a lock that conflicts with one the holder holds, or with one a waiter ahead requested, makes
 *   it wait; once granted, the statement resolves again on the catalog the writers ahead left;
 * - a lock only a fired action takes (a trigger body's read) is requested as it executes, after
 *   the statement's own target and columns were resolved: an analysis error is its answer at once;
 * - otherwise it runs at once, on the catalog it arrived to; a new name another uncommitted writer
 *   created waits on the catalog's unique index and is 23505 once that writer commits.
 *
 * The oracle runs exactly this schedule (`postgres`), from lock modes declared here per change and
 * per verb (independent of owner/locks.ts) and visibility read from PGlite's own catalog at each
 * arrival: a waiter answered at once is run when it arrives, one that runs at once is run then
 * and its effects stay, the holder's change is applied when it commits, and the waiters that wait
 * run after it in order. A prepared statement is analysed again with the parameter types it was
 * prepared with, and refused 0A000 while its result columns differ (plancache.c).
 *
 * next/ has one writer turn: a waiter PostgreSQL runs at once still waits for the turn, with the
 * resolution it arrived with (divergences.ts SINGLE_WRITER_TURN_WAIT). So next/ must answer at
 * once exactly the waiters PostgreSQL answers at once with an error or a skip, and answer every
 * waiter as PostgreSQL does. A waiter that PostgreSQL runs at once is not cancelled (it has
 * finished there); one that waits may be, and is answered 57014 and left out of the schedule.
 *
 * A's change may also be a locking read of t's row 1 (FOR UPDATE, FOR NO KEY UPDATE, FOR SHARE or
 * FOR KEY SHARE), beside a child table tc: a waiter whose row lock on row 1 conflicts with A's
 * (Table 13.3: a DELETE's FOR UPDATE, a non-key UPDATE's FOR NO KEY UPDATE, a child INSERT's
 * foreign-key check FOR KEY SHARE, and its own trigger's UPDATE of row 1 where tc has one) waits
 * for A and then for the waiters queued on the row before it, in arrival order; the others run at
 * once. So does one whose row lock on tc's row 5 conflicts with A's lock of it (a DELETE of it, or
 * a DELETE of t's row 1 whose foreign key's NO ACTION check or CASCADE reaches it).
 *
 * Outside what one PGlite connection can run, and pinned in plan-stale-wait.test.ts and
 * plan-stale-wait-postgres.test.ts (recorded PostgreSQL 18.3 traces) instead: a waiter's data
 * read while the holder changed rows it reads (SINGLE_WRITER_READS_HOLDER_COMMIT); the holder
 * here changes schema, or locks a row without changing it.
 *
 * Shapes the generator leaves out, each a limit next/ has with no one waiting:
 * - RETURNING beside a trigger (native modification RETURNING is refused 0A000);
 * - a secondary index beside a trigger (native trigger indexed-domain preflight), A's or a
 *   waiter's;
 * - DROP TRIGGER after a waiter dropped t: next/'s `DROP TRIGGER name` names no table, so it is
 *   42704 where PostgreSQL's `… ON t` is 42P01 (and a DROP TRIGGER of a trigger nobody has is
 *   answered 42704 at once, where PostgreSQL's waits for a conflicting lock on t first: the same
 *   answer, sooner; expected so);
 * - DROP COLUMN of a column a waiter indexed, or of w while the index A drops stays (A rolls
 *   back): next/ refuses it 2BP01; PostgreSQL drops the index with it (next-parity-gaps.ts);
 * - a non-key value as a parameter of an unprepared write (the wire value's type is the
 *   client's);
 * - an integer literal written to a text column, `text = integer` comparisons, and a prepared
 *   INSERT … ON CONFLICT (k) with no unique index on k (separate defects, found here).
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, expect } from "vitest";
import {
  createReach,
  PLAN_STALE_WAIT_ANALYSIS_REACH,
  PLAN_STALE_WAIT_ARMS_REACH,
  PLAN_STALE_WAIT_REACH,
  PLAN_STALE_WAIT_RELEASE_REACH,
} from "../../testing/reach.js";
import { planStaleReset } from "./plan-stale-wait-pglite-reset.test-support.js";
import {
  AFTER,
  CHANGES,
  CONFLICTS,
  DDL,
  finalState,
  minnow,
  type Answer,
  type History,
  type Mode,
  type Observed,
  PINNED,
  ROW_CONFLICTS,
  type RowLock,
  render,
  SCANS,
  type Snapshot,
  type Waiter,
  served,
  steps,
  ddl,
} from "./plan-stale-wait.test-support.js";

export type Reach = ReturnType<typeof createReach<(typeof PLAN_STALE_WAIT_REACH)[number]>>;
export type ArmsReach = ReturnType<typeof createReach<(typeof PLAN_STALE_WAIT_ARMS_REACH)[number]>>;
type AnalysisReach = ReturnType<
  typeof createReach<(typeof PLAN_STALE_WAIT_ANALYSIS_REACH)[number]>
>;
type ReleaseReach = ReturnType<typeof createReach<(typeof PLAN_STALE_WAIT_RELEASE_REACH)[number]>>;
/**
 * The campaign's reaches: its states, its pairs', `analysisHistory`'s and those of
 * `releaseHistory` and `quotedHistory` (generated histories only; the last two asserted where
 * those properties run, part 2).
 */
export const planStaleReach = () => ({
  reach: createReach("plan-stale wait", PLAN_STALE_WAIT_REACH),
  arms: createReach("plan-stale wait (generated pairs)", PLAN_STALE_WAIT_ARMS_REACH, {
    minimum: 3,
  }),
  analysis: createReach(
    "plan-stale wait (analysis and execution locks)",
    PLAN_STALE_WAIT_ANALYSIS_REACH,
    {
      minimum: 3,
    },
  ),
  release: createReach(
    "plan-stale wait (analysis order and lock releases)",
    PLAN_STALE_WAIT_RELEASE_REACH,
    { minimum: 3 },
  ),
});
const PINNED_KEYS = new Set(PINNED.map((h) => JSON.stringify(h)));

let pg: PGlite;
let resetPostgres: Awaited<ReturnType<typeof planStaleReset>>;
let postgresHistories = 0;
afterAll(async () => {
  await (pg as PGlite | undefined)?.close();
});

/** How PostgreSQL treats waiter i when it arrives (header). */
type Class = "prepare failed" | "at once" | "runs" | "waits" | "blocked";

interface Expected {
  readonly classes: readonly Class[];
  readonly answers: ReadonlyArray<Answer | null>;
  /** What each answered when it arrived, as far as PostgreSQL got then (an error, a skip, a row). */
  readonly arrival: readonly Answer[];
  /** Waiters PostgreSQL answers at once with an error or a skip: next/ answers these at once. */
  readonly early: ReadonlySet<number>;
  /** Waiters cancelled while they wait (only those PostgreSQL does not finish at once). */
  readonly cancelled: ReadonlySet<number>;
  /** Waiters PostgreSQL queued for a lock when they arrived (for reach). */
  readonly waited: ReadonlySet<number>;
  readonly state: string;
  readonly heldCopy?: boolean;
  /** next/ runs after the holder a waiter PostgreSQL ran before it, on what the holder changed:
   * `answers` and `state` are the schedule `serialAfterHolder` gives (declared). */
  readonly afterHolder: boolean;
}

const pgCode = (error: unknown) => String((error as { code?: unknown }).code);
/** What A's transaction commits: its change, then what it does after the waiters arrived. */
const holderStatements = (h: History, change: { readonly postgres: readonly string[] }) => [
  ...change.postgres,
  ...(h.after === undefined ? [] : (AFTER[h.after]?.postgres ?? [])),
];
async function pgAnswer(sql: string, params: readonly unknown[] = []): Promise<Answer> {
  return pg.query<unknown[]>(sql, params as unknown[], { rowMode: "array" }).then(
    (result) =>
      served(
        result.fields.map((field) => field.name),
        result.rows,
      ),
    pgCode,
  );
}
/** Whether a relation of this name is visible in PostgreSQL's committed catalog now. */
async function pgVisible(name: string): Promise<boolean> {
  const result = await pg.query<{ found: boolean }>("SELECT to_regclass($1) IS NOT NULL AS found", [
    name,
  ]);
  return result.rows[0]?.found === true;
}
/** The columns of table `name` in PostgreSQL's committed catalog now. */
async function pgColumns(name: string): Promise<string[]> {
  const result = await pg.query<{ c: string }>(
    "SELECT attname AS c FROM pg_attribute WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped",
    [name],
  );
  return result.rows.map((row) => row.c);
}
async function pgTrigger(name: string): Promise<boolean> {
  const result = await pg.query<{ n: number }>(
    "SELECT count(*)::int AS n FROM pg_trigger WHERE tgname = $1 AND NOT tgisinternal",
    [name],
  );
  return (result.rows[0]?.n ?? 0) > 0;
}
/** Which of `NAMES` are taken (CREATE INDEX of the name, rolled back: 42P07 when taken). */
/** A fresh PGlite state for `h`: its tables, the holder change's setup, the waiters prepared. */
async function pgPrepare(h: History) {
  const change = await resetPostgres(h);
  const rendered = h.waiters.map((w, i) => {
    const r = render(w, i);
    return { sql: r.postgres ?? r.sql, params: r.params };
  });
  /** What a waiting scan read on arrival (`Snapshot`), set by `snapshot`; `run` reads with it.
   * `also`: rows PostgreSQL committed before it arrived that the oracle has not run yet (a copy
   * of row 1 it holds back, declared). */
  const snapshots = new Map<number, Snapshot>();
  const snapshot = async (i: number, also: readonly number[] = []): Promise<void> => {
    const w = h.waiters[i];
    if (w === undefined || !SCANS.has(w.verb) || snapshots.has(i)) return;
    if (w.verb === "update by predicate") {
      const ids = await pg.query<{ id: number }>(
        "SELECT id FROM t WHERE id = 1 OR id >= 100 ORDER BY id",
      );
      const all = new Set([...ids.rows.map((row) => row.id), ...also]);
      snapshots.set(i, { ids: [...all].sort((x, y) => x - y) });
    } else {
      const empty = await pg.query<{ e: boolean }>("SELECT NOT EXISTS (SELECT 1 FROM t2) AS e");
      snapshots.set(i, { scalar: empty.rows[0]?.e === true ? "true" : "false" });
    }
  };
  const prepared: Array<Answer | null> = [];
  for (const [i, w] of h.waiters.entries())
    prepared.push(
      w.prepared
        ? await pg
            .exec(`PREPARE w${String(i)} AS ${rendered[i]?.sql ?? ""}`)
            .then(() => null, pgCode)
        : null,
    );
  for (const sql of change.afterPrepare ?? []) await pg.exec(sql);
  /** Whether waiter i's statement analyses on the catalog now (PREPARE plans without running). */
  const analyses = async (i: number): Promise<boolean> => {
    if (h.waiters[i]?.prepared === true) return prepared[i] === null;
    const ok = await pg.exec(`PREPARE analysed AS ${rendered[i]?.sql ?? ""}`).then(
      () => true,
      () => false,
    );
    if (ok) await pg.exec("DEALLOCATE analysed");
    return ok;
  };
  const run = async (i: number): Promise<Answer> => {
    const w = h.waiters[i];
    const taken = snapshots.get(i);
    const { sql, params } =
      w !== undefined && taken !== undefined
        ? render(w, i, taken)
        : (rendered[i] ?? { sql: "", params: [] });
    if (w?.prepared === true) {
      const args = params.map((p) => (typeof p === "number" ? String(p) : `'${p}'`)).join(", ");
      return pgAnswer(`EXECUTE w${String(i)}${params.length === 0 ? "" : `(${args})`}`);
    }
    return pgAnswer(sql, params);
  };
  return { change, prepared, run, analyses, snapshot, snapshots };
}

/**
 * next/'s outcome where it runs a waiter after the holder that PostgreSQL ran before it
 * (divergences.ts WAITING_WRITE_RUNS_AFTER_HOLDER, lead ruling 2026-12-01; #69 r9 review P1 1):
 * the waiters next/ answers at once answer as PostgreSQL did on arrival; then the holder's change
 * (on COMMIT); then every other waiter not cancelled, in the writer turn's order
 * (`BeginOptions.waits`: those PostgreSQL would have run already, then those blocked on a catalog
 * row, then those that wait for a lock, each in arrival order), each resolving on what is there
 * then; a blocked one whose name is taken by then is the catalog unique index's 23505.
 */
async function serialAfterHolder(
  h: History,
  pgOrder: Pick<Expected, "classes" | "answers" | "early" | "cancelled">,
): Promise<{ answers: Array<Answer | null>; state: string }> {
  const { change, run } = await pgPrepare(h);
  const answers: Array<Answer | null> = h.waiters.map((_, i) =>
    pgOrder.early.has(i) ? (pgOrder.answers[i] ?? null) : null,
  );
  if (h.end === "COMMIT") {
    await pg.exec("BEGIN");
    for (const sql of holderStatements(h, change)) await pg.exec(sql);
    await pg.exec("COMMIT");
  }
  const rank = (cls: Class | undefined) => (cls === "waits" ? 2 : cls === "blocked" ? 1 : 0);
  const kept = [...h.waiters.keys()].filter(
    (i) => !pgOrder.early.has(i) && !pgOrder.cancelled.has(i),
  );
  // A waiter PostgreSQL would run at once stays behind one waiting ahead of it where one writes a
  // table the other reads or writes (#69 r17, owner/locks.ts `arrivalDecision`): neither then
  // sees the other's rows, PostgreSQL's snapshot order where one scans what the other writes, and
  // main's arrival order where it copies what the other changes (ROW_LOCKS_BY_TABLE). A name
  // a waiter creates is one it writes: a statement naming u stays behind a creator of u held so
  // (#69 r17 review P1 1).
  const tables = (i: number) =>
    steps(h.waiters[i] ?? ddl("insert"), i, change).flatMap((step) =>
      "lock" in step
        ? [{ name: step.lock, writes: step.mode === "RX" }]
        : "create" in step
          ? [{ name: step.create, writes: true }]
          : [],
    );
  const classOf = new Map<number, Class | undefined>();
  for (const i of kept) {
    const cls = pgOrder.classes[i];
    const behind =
      rank(cls) === 0 &&
      kept.some(
        (j) =>
          j < i &&
          rank(classOf.get(j)) > 0 &&
          tables(i).some((mine) =>
            tables(j).some((theirs) => theirs.name === mine.name && (mine.writes || theirs.writes)),
          ),
      );
    classOf.set(i, behind ? "waits" : cls);
  }
  const order = kept.sort((x, y) => rank(classOf.get(x)) - rank(classOf.get(y)) || x - y);
  for (const i of order) {
    if (pgOrder.classes[i] === "blocked") {
      const taken = steps(h.waiters[i] ?? ddl("insert"), i).some(
        (step) => "create" in step && (change.creates ?? []).includes(step.create),
      );
      if (taken && h.end === "COMMIT") {
        answers[i] = "23505";
        continue;
      }
    }
    answers[i] = await run(i);
  }
  return { answers, state: await settled((sql) => pgAnswer(sql)) };
}

async function postgres(h: History, postgresCopy = false): Promise<Expected> {
  const { change, prepared, run, analyses, snapshot, snapshots } = await pgPrepare(h);
  // What a waiter answers on arrival, before anything (for reach): run and rolled back.
  const arrival: Answer[] = [];
  for (const i of h.waiters.keys()) {
    if (prepared[i] !== null && prepared[i] !== undefined) {
      arrival.push(prepared[i]);
      continue;
    }
    await pg.exec("BEGIN");
    arrival.push(await run(i));
    await pg.exec("ROLLBACK");
  }
  const holderCreates = new Set(change.creates ?? []);
  // What A holds: what its change took, then, once it rolls back to its savepoint, what it took
  // before it (`Change.retained`).
  let holderLocks = change.locks;
  // The lock queue: waiters that wait (their locks up to the one they wait for) or block on a
  // catalog row (all theirs, granted), in arrival order.
  interface Queued {
    readonly i: number;
    readonly locks: ReadonlyArray<{ readonly name: string; readonly mode: Mode }>;
    readonly creates: readonly string[];
    readonly blocked: boolean;
    /** The row locks it took before the one it waits for (a parent DELETE's row 1, before its
     * foreign key's check or cascade waits): held while it waits (`RowHeld`). */
    readonly rows: readonly RowHeld[];
    /** Every row lock its steps take, the one it waits for too (`ROW_LOCKS_BY_TABLE` below). */
    readonly wants: readonly RowHeld[];
  }
  /** A row lock: on t's row 1, or on tc's row 5. */
  interface RowHeld {
    readonly row: "t1" | "tc5";
    readonly lock: RowLock;
  }
  const queue: Queued[] = [];
  /** The row locks waiter i's steps take. */
  const rowsOf = (i: number): RowHeld[] =>
    steps(h.waiters[i] ?? ddl("insert"), i, change).flatMap((step) =>
      "lock" in step
        ? [
            ...(step.row === undefined ? [] : [{ row: "t1" as const, lock: step.row }]),
            ...(step.childRow === undefined ? [] : [{ row: "tc5" as const, lock: step.childRow }]),
          ]
        : [],
    );
  const conflicting = (name: string, mode: Mode, ahead: readonly Queued[]) =>
    (holderLocks[name] ?? []).some((held) => CONFLICTS[mode].includes(held)) ||
    ahead.some((q) => q.locks.some((l) => l.name === name && CONFLICTS[mode].includes(l.mode)));
  /** Waiter i's class, decided on the catalog now behind the waiters `ahead` (header). */
  const classify = async (i: number, ahead: readonly Queued[]) => {
    const w = h.waiters[i] ?? ddl("insert");
    let cls: Class = "runs";
    const locks: Array<{ name: string; mode: Mode }> = [];
    const creates: string[] = [];
    const rows: RowHeld[] = [];
    let blocked = false;
    let beforeFired = false;
    // IF EXISTS steps skipped: a statement that skips all of its runs as a no-op.
    let skipped = 0;
    const all = steps(w, i, change);
    for (const step of all) {
      if ("create" in step) {
        if (await pgVisible(step.create)) {
          cls = "at once";
          break;
        }
        // Uncommitted elsewhere: the catalog insertion waits on that writer's row.
        if (holderCreates.has(step.create) || ahead.some((q) => q.creates.includes(step.create)))
          blocked = true;
        creates.push(step.create);
        continue;
      }
      if ("trigger" in step) {
        if (!(await pgTrigger(step.trigger))) {
          cls = "at once";
          break;
        }
        locks.push({ name: "t", mode: "AX" });
        if (conflicting("t", "AX", ahead)) {
          cls = "waits";
          break;
        }
        continue;
      }
      // An INSERT's target columns, checked once its target's lock was granted and before its
      // SELECT's sources are locked (transformInsertStmt): a missing or repeated one is its answer
      // at once, whatever lock a source then needs (#69 r19 review P1-1).
      if (step.afterTargets !== undefined) {
        const columns = await pgColumns(step.afterTargets.table);
        const named = step.afterTargets.columns;
        if (named.some((c) => !columns.includes(c)) || new Set(named).size < named.length) {
          cls = "at once";
          break;
        }
      }
      if (!(await pgVisible(step.lock))) {
        if (step.ifExists === true) skipped++;
        if (step.ifExists === true || step.ifVisible === true) continue;
        cls = "at once";
        break;
      }
      locks.push({ name: step.lock, mode: step.mode });
      if (conflicting(step.lock, step.mode, ahead)) {
        // A fired action takes its lock as it executes, after the statement's own relations and
        // columns were resolved: an analysis error is its answer at once (#69 r18 review P1-1).
        if (step.fired === true && !(await analyses(i))) {
          cls = "at once";
          beforeFired = true;
        } else cls = "waits";
        break;
      }
      // A row lock that conflicts with A's on row 1 waits for A (Table 13.3), and then for the
      // waiters already queued on the row, in arrival order (the tuple lock the first waiter
      // takes); one that does not conflict with A's runs at once. Its relation locks were
      // granted, so it was analysed first: an analysis error is its answer at once.
      // The same for tc's row 5 (`Change.childRowLock`; not when A holds row 6). A row lock a
      // waiter queued ahead took before it waited conflicts the same way: it waits for that
      // waiter (heap_lock_tuple waits for the row's deleter; #69 r14 review P2).
      const taken: RowHeld[] = [
        ...(step.row === undefined ? [] : [{ row: "t1" as const, lock: step.row }]),
        ...(step.childRow === undefined ? [] : [{ row: "tc5" as const, lock: step.childRow }]),
      ];
      if (
        (step.row !== undefined &&
          change.rowLock !== undefined &&
          change.otherRow !== true &&
          ROW_CONFLICTS[step.row].includes(change.rowLock)) ||
        (step.childRow !== undefined &&
          change.childRowLock !== undefined &&
          change.otherChildRow !== true &&
          ROW_CONFLICTS[step.childRow].includes(change.childRowLock)) ||
        taken.some((mine) =>
          ahead.some((q) =>
            q.rows.some((r) => r.row === mine.row && ROW_CONFLICTS[mine.lock].includes(r.lock)),
          ),
        ) ||
        // Declared (divergences.ts ROW_LOCKS_BY_TABLE, #69 r16): next/ queues a row lock behind a
        // waiter ahead whose row lock on the same row conflicts, also one that waiter has not
        // taken yet (it waits for A's lock of that row): PostgreSQL's runs at once beside A's
        // weaker lock (a child INSERT's FOR KEY SHARE beside A's FOR KEY SHARE, while a DELETE
        // waits). Main's arrival order; the data are those of the waiters in arrival order.
        taken.some((mine) =>
          ahead.some((q) =>
            q.wants.some((r) => r.row === mine.row && ROW_CONFLICTS[mine.lock].includes(r.lock)),
          ),
        )
      ) {
        cls = (await analyses(i)) ? "waits" : "at once";
        break;
      }
      for (const row of taken) rows.push(row);
    }
    if (cls === "runs" && blocked) cls = "blocked";
    // Declared (ROW_LOCKS_BY_TABLE, #69 r17): a copy of row 1 behind a waiter queued to write it
    // waits behind it and copies what it left. PostgreSQL's copy runs at once and reads row 1 as
    // committed; main's waits in arrival order, and next/ keeps main's (it compares by table).
    const held =
      !postgresCopy &&
      cls === "runs" &&
      w.verb === "copy row 1" &&
      ahead.some((q) =>
        q.wants.some((r) => r.row === "t1" && (r.lock === "update" || r.lock === "no key update")),
      );
    if (held) cls = "waits";
    return {
      cls,
      locks,
      creates,
      rows,
      held,
      beforeFired,
      skippedAll: cls === "runs" && skipped === all.length,
    };
  };
  const classes: Class[] = [];
  const waited = new Set<number>();
  const skips = new Set<number>();
  /** Copies of row 1 held behind a queued write of it (declared above), not cancelled. */
  const heldCopies = new Set<number>();
  /** Answered at once with an analysis error, beside a lock only a fired action needs. */
  const analysedBeforeFired = new Set<number>();
  /** For a DROP TRIGGER: whether the trigger was committed when it arrived. */
  const triggersAtArrival: Array<boolean | undefined> = [];
  const answers: Array<Answer | null> = h.waiters.map(() => null);
  for (const [i, w] of h.waiters.entries()) {
    if (prepared[i] !== null && prepared[i] !== undefined) {
      classes.push("prepare failed");
      answers[i] = prepared[i];
      continue;
    }
    if (w.verb === "drop trigger") triggersAtArrival[i] = await pgTrigger("t_bump");
    const { cls, locks, creates, rows, held, beforeFired, skippedAll } = await classify(i, queue);
    classes.push(cls);
    if (beforeFired) analysedBeforeFired.add(i);
    if (skippedAll) skips.add(i);
    if (held) heldCopies.add(i);
    if (cls === "at once" || cls === "runs") answers[i] = await run(i);
    else {
      // A scan that waits reads what was committed when it arrived (`Snapshot`): with the copy of
      // row 1 (301) PostgreSQL ran at once and next/ runs ahead of the scan, held back above.
      await snapshot(i, heldCopies.size > 0 ? [301] : []);
      queue.push({ i, locks, creates, rows, wants: rowsOf(i), blocked: cls === "blocked" });
      waited.add(i);
    }
  }
  // Answered at once by next/ too: PostgreSQL's at-once answers (an error, a skip, a prepare
  // failure), except one naming what an earlier waiter PostgreSQL ran at once touched. next/'s
  // earlier waiter still waits for the turn, so this one waits for it and resolves after it, with
  // PostgreSQL's answer (divergences.ts SINGLE_WRITER_TURN_WAIT).
  const early = new Set<number>();
  const ranNames = new Set<string>();
  const names = (i: number): string[] =>
    steps(h.waiters[i] ?? ddl("insert"), i).map((step) =>
      "create" in step ? step.create : "trigger" in step ? "t" : step.lock,
    );
  /** What a waiter may change the catalog object of: creates, drops and alters (not rows). */
  const changed = (i: number): string[] =>
    steps(h.waiters[i] ?? ddl("insert"), i).flatMap((step) =>
      "create" in step
        ? [step.create]
        : "trigger" in step
          ? ["t"]
          : step.mode === "AS" || step.mode === "RS" || step.mode === "RX"
            ? []
            : [step.lock],
    );
  // next/ compares rows by table (ROW_LOCKS_BY_TABLE): beside A's lock of tc's row 6, a waiter
  // that reaches tc's rows waits for the turn where PostgreSQL ran it at once; and a waiter whose
  // row lock conflicts with one such a waiter took waits behind it, as PostgreSQL's behind a row
  // its deleter holds (#69 r14 review P2; owner/locks.ts `arrivalDecision`).
  const heldForTurn: RowHeld[] = [];
  for (const [i, cls] of classes.entries()) {
    const answer = answers[i] ?? "";
    const rows = cls === "runs" ? rowsOf(i) : [];
    const turnRows =
      (change.otherChildRow === true && rows.some((r) => r.row === "tc5")) ||
      rows.some((mine) =>
        heldForTurn.some((r) => r.row === mine.row && ROW_CONFLICTS[mine.lock].includes(r.lock)),
      );
    const atOnce =
      cls === "prepare failed" ||
      cls === "at once" ||
      (cls === "runs" && ((!answer.startsWith("ok ") && !executing(answer)) || skips.has(i)));
    // next/'s `DROP TRIGGER name` names no table: a trigger neither committed nor the holder's
    // names none, so it is answered 42704 at once, where PostgreSQL's `… ON t` first waits for a
    // lock on t that conflicts and then gives the same 42704 (header). Naming no table, it is not
    // behind a waiter run at once that changed t (#69 r12: seed 31, a DROP COLUMN run at once).
    const noTable =
      h.waiters[i]?.verb === "drop trigger" &&
      triggersAtArrival[i] === false &&
      !holderCreates.has("trigger t_bump");
    const behindRun =
      cls !== "prepare failed" && !noTable && names(i).some((name) => ranNames.has(name));
    // A read never waits for the writer turn: next/ answers it at once on the committed state, the
    // serial order "the read, then the writes queued" (divergences.ts
    // SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE), where PostgreSQL's reads what a waiter it ran at
    // once created. Its answer is the one on arrival, before anything (`arrival`).
    const read = h.waiters[i]?.verb === "select u";
    if (read) answers[i] = arrival[i] ?? null;
    const answeredAtOnce = read || ((atOnce || noTable) && !behindRun && !turnRows);
    if (!answeredAtOnce) for (const row of rows) heldForTurn.push(row);
    if (answeredAtOnce) early.add(i);
    // Queued in next/ as one PostgreSQL ran at once, whose answer is not fixed yet (owner/locks.ts
    // `ranAtOnce`, `inert`): it ran (served), or it fails on something other than a name next/
    // kept from its arrival. So is one PostgreSQL answers at once that waits in next/ behind such
    // a waiter: what it may change is undecided until its turn, as in the re-decision below (#69
    // r12: seed 123, a CREATE TABLE u behind a deferred CREATE VIEW u).
    else if ((atOnce && behindRun) || (cls === "runs" && (answer.startsWith("ok ") || behindRun)))
      for (const name of changed(i)) ranNames.add(name);
  }
  // Cancelled while they wait (not one next/ answers at once), in order: gone from the queue and
  // from the schedule. PostgreSQL grants a request queued behind the cancelled one once nothing
  // else conflicts (#69 r7 review P1 4): each waiter behind it is decided again, in order, on the
  // catalog then. One answered then is no longer waiting (a later cancellation finds it done);
  // next/ answers an error or a skip at once too, and queues one PostgreSQL runs for its turn.
  /** Each waiter queued from `from` on, decided again in order on the catalog now. */
  const redecide = async (from: number): Promise<void> => {
    for (const q of queue.slice(from)) {
      const place = queue.indexOf(q);
      const again = await classify(q.i, queue.slice(0, place));
      if (again.cls === "waits" || again.cls === "blocked") {
        queue[place] = {
          i: q.i,
          locks: again.locks,
          creates: again.creates,
          rows: again.rows,
          wants: q.wants,
          blocked: again.cls === "blocked",
        };
        continue;
      }
      queue.splice(place, 1);
      classes[q.i] = again.cls;
      const answer = (answers[q.i] = await run(q.i));
      const behindRun = names(q.i).some((name) => ranNames.has(name));
      const atOnce =
        again.cls === "at once" ||
        (!answer.startsWith("ok ") && !executing(answer)) ||
        again.skippedAll;
      if (atOnce && !behindRun) early.add(q.i);
      else for (const name of changed(q.i)) ranNames.add(name);
    }
  };
  const cancelled = new Set<number>();
  for (const i of h.waiters.keys()) {
    const at = queue.findIndex((q) => q.i === i);
    if (h.waiters[i]?.cancel !== true || at < 0 || early.has(i)) continue;
    cancelled.add(i);
    queue.splice(at, 1);
    // A held copy cancelled stored nothing: the scans after it never see its row.
    if (heldCopies.delete(i) && heldCopies.size === 0)
      for (const [j, taken] of snapshots)
        if (j > i && taken.ids !== undefined)
          snapshots.set(j, { ids: taken.ids.filter((id) => id !== 301) });
    await redecide(at);
  }
  // A rolls back to its savepoint once every waiter arrived (`History.after`): the locks it took
  // after it are released, and every analysis waiting on them runs again at once, in queue order,
  // on the committed catalog; those A took before it stay (#69 r19 review P1-2).
  if (h.after?.startsWith("rollback to s") === true) {
    holderLocks = change.retained ?? {};
    await redecide(0);
  }
  if (h.end === "COMMIT") {
    await pg.exec("BEGIN");
    for (const sql of holderStatements(h, change)) await pg.exec(sql);
    await pg.exec("COMMIT");
  }
  // Granted once the holder ends, each resolving again on what is there then: those blocked on a
  // catalog row hold their locks already, so they go before those that wait for one (a waiter
  // that conflicts with one of them waits for it; the others are independent). A new name taken
  // meanwhile by the writer it waited on is the catalog unique index's 23505.
  for (const q of [...queue.filter((q) => q.blocked), ...queue.filter((q) => !q.blocked)]) {
    if (q.blocked) {
      let taken = false;
      for (const name of q.creates) if (await pgVisible(name)) taken = true;
      if (taken) {
        answers[q.i] = "23505";
        continue;
      }
    }
    answers[q.i] = await run(q.i);
  }
  // A waiter PostgreSQL finished while the holder was open, that next/ runs on its turn, naming
  // what the committed holder changed: next/'s outcome is the serial order "the holder, then the
  // waiters" (WAITING_WRITE_RUNS_AFTER_HOLDER).
  const touched = new Set([...Object.keys(change.locks), ...(change.creates ?? [])]);
  const afterHolder =
    h.end === "COMMIT" &&
    [...h.waiters.keys()].some(
      (i) =>
        !early.has(i) &&
        !cancelled.has(i) &&
        (classes[i] === "runs" || classes[i] === "at once") &&
        names(i).some((name) => touched.has(name)),
    );
  const heldCopy =
    heldCopies.size > 0 ||
    (afterHolder &&
      h.waiters.some(
        (w, i) =>
          w.verb === "create table u as" &&
          classes[i] === "runs" &&
          classes.slice(0, i).includes("waits"),
      ));
  if (afterHolder && !postgresCopy) {
    const serial = await serialAfterHolder(h, { classes, answers, early, cancelled });
    return { classes, arrival, early, cancelled, waited, ...serial, afterHolder, heldCopy };
  }
  const state = await settled((sql) => pgAnswer(sql));
  return {
    classes,
    answers,
    arrival,
    early,
    cancelled,
    waited,
    state,
    afterHolder: afterHolder && !postgresCopy,
    heldCopy,
  };
}

/** Reach, from what was observed: next/'s phases and answers, and the oracle's classes. */
function noteReach(
  h: History,
  expected: Expected,
  actual: Observed,
  reach: Reach,
  /** Absent for a pinned history: the pairs count only where the generator drew them. */
  arms: ArmsReach | undefined,
  analysis: AnalysisReach | undefined,
  release: ReleaseReach | undefined,
): void {
  const committed = h.end === "COMMIT";
  if (!committed) reach.reach("rolled back");
  if (expected.afterHolder) reach.reach("a waiter PostgreSQL ran before the holder, run after it");
  if (h.waiters.length === 3) reach.reach("three waiters");
  if (h.holder === "stalled") {
    reach.reach("holder in begin's merge stall");
    if (!committed && actual.holderCancelledAtOnce) reach.reach("stalled holder cancelled at once");
  }
  if (
    !committed &&
    expected.classes[0] === "runs" &&
    expected.classes[1] === "blocked" &&
    expected.classes[2] === "blocked" &&
    h.waiters[1]?.verb === "create index u" &&
    h.waiters[2]?.verb === "create table u" &&
    actual.answers[1]?.startsWith("ok ") === true &&
    actual.answers[2] === "23505"
  )
    arms?.reach("a granted creator and a later catalog waiter contend for the same name");
  if (committed) {
    if (h.change.startsWith("recreate")) reach.reach("table recreated");
    if (h.change === "rename column") reach.reach("column renamed");
    if (h.change === "drop column") reach.reach("column dropped");
    if (h.change === "add trigger") reach.reach("trigger added");
    if (h.change === "drop trigger") reach.reach("trigger dropped");
  }
  for (const [i, w] of h.waiters.entries()) {
    if (actual.cancelledWaiting.has(i)) reach.reach("cancelled while waiting");
    const answer = actual.answers[i];
    if (answer === null || answer === undefined) continue;
    const cls = expected.classes[i];
    const early = actual.early.has(i);
    const ok = answer.startsWith("ok ");
    if (ok) reach.reach("served");
    reach.reach(w.prepared ? "prepared" : "unprepared");
    if (w.parameters !== "none") reach.reach("parameters");
    if (w.returning === "computed") reach.reach("returning computed");
    if (w.returning === "star") reach.reach("returning star");
    const arrival = expected.arrival[i] ?? "";
    const arrivalFailed = !arrival.startsWith("ok ");
    if (cls === "waits" && !early && !w.prepared && arrivalFailed) {
      reach.reach(ok ? "planned after the turn, served" : "planned after the turn, refused");
      if (DDL.has(w.verb) && ok) reach.reach("DDL planned on its turn");
    }
    if (early && cls === "at once" && !w.prepared) reach.reach("answered at once");
    // Only after a write that ran (#69 r7 review P3: a write refused 42703 at once credited it).
    if (
      DDL.has(w.verb) &&
      h.waiters
        .slice(0, i)
        .some(
          (earlier, j) => !DDL.has(earlier.verb) && actual.answers[j]?.startsWith("ok ") === true,
        )
    )
      reach.reach("DDL after an earlier waiter's write");
    if (!w.prepared && !arrivalFailed && answer === "42703") reach.reach("re-planned, refused");
    if (w.prepared && answer === "0A000") reach.reach("prepared result shape refused");
    if (w.prepared && w.parameters === "key and value" && answer === "42804")
      reach.reach("prepared parameter type kept");
    if (
      !w.prepared &&
      ok &&
      w.returning === "star" &&
      !arrivalFailed &&
      arrival.split(" ")[1] !== answer.split(" ")[1]
    )
      reach.reach("result shape changed, unprepared");
    if (cls === "runs" && !early) reach.reach("a write PostgreSQL runs at once waits for the turn");
    if (cls === "blocked" && answer === "23505")
      reach.reach("a name another writer created first (23505)");
    const creates = steps(w, i).some((s) => "create" in s && s.create === "u");
    if (early && cls === "at once" && answer === "42P07") {
      reach.reach("a name taken, answered at once");
      if (h.change === "drop and recreate u" && creates)
        reach.reach("a name A drops and creates again");
      if (w.verb === "create index t_k on t2")
        reach.reach("CREATE INDEX on a table A did not change");
    }
    if (
      w.verb === "create index t_k on t" &&
      h.change === "drop index t_k" &&
      cls === "waits" &&
      !early
    )
      reach.reach("CREATE INDEX on a table A changed, planned on its turn");
    if (w.verb === "drop trigger" && h.change === "add trigger" && early && answer === "42704")
      reach.reach("DROP TRIGGER of A's uncommitted trigger, answered at once");
    if (w.verb === "drop trigger" && h.change === "drop trigger" && cls === "waits" && !early)
      reach.reach("DROP TRIGGER waiting for A's lock on t");
    if (
      w.verb === "drop column w" &&
      (h.change === "drop view on w" || h.change === "drop index on w") &&
      cls === "waits" &&
      !early
    )
      reach.reach("DROP COLUMN beside A's drop of a dependent object");
    if (
      w.verb === "create spare" &&
      ok &&
      !early &&
      h.waiters
        .slice(0, i)
        .some((e, j) => e.verb === "drop spare" && expected.answers[j]?.startsWith("ok "))
    )
      reach.reach("a CREATE served after an earlier waiter's DROP of its name");
    if (w.verb === "drop u if exists" && h.change === "other table" && early && ok)
      reach.reach("IF EXISTS of a name A created, skipped at once");
    if (w.verb === "create u if not exists" && h.change === "drop u" && early && ok)
      reach.reach("IF NOT EXISTS of a name A drops, skipped at once");
    // #69 r11 review P2: a child INSERT's foreign-key check of row 1.
    if (
      w.verb === "insert child" &&
      h.change === "lock row 1 for update" &&
      cls === "waits" &&
      answer === "23503"
    )
      reach.reach("a foreign-key check behind A's FOR UPDATE, after a DELETE queued ahead of it");
    if (
      w.verb === "insert child" &&
      h.change === "lock row 1 for key share" &&
      cls === "runs" &&
      ok
    )
      reach.reach("a foreign-key check PostgreSQL runs at once beside A's FOR KEY SHARE");
    // #69 r16 (ROW_LOCKS_BY_TABLE): behind a DELETE of row 1 waiting for A's weaker lock of it,
    // next/'s child INSERT waits behind the DELETE, where PostgreSQL's check runs at once.
    if (
      w.verb === "insert child" &&
      h.change.startsWith("lock row 1 for ") &&
      h.change !== "lock row 1 for update" &&
      cls === "waits" &&
      answer === "23503" &&
      h.waiters.slice(0, i).some((e, j) => e.verb === "delete" && j === 0)
    )
      reach.reach("a foreign-key check behind a DELETE waiting for A's weaker lock of its row");
    // #69 r13 review P2s: a generated unique column A's trigger changes; a waiter's own trigger
    // write of row 1; a parent DELETE's check or cascade of a child row A holds; an action that
    // changes a unique child column. Each waits for A behind a write queued ahead of it.
    const queuedAhead = h.waiters
      .slice(0, i)
      .some((_, j) => expected.classes[j] === "waits" && !expected.cancelled.has(j));
    if (cls === "waits" && queuedAhead) {
      if (w.verb === "insert child" && h.change.endsWith("generating a unique g"))
        reach.reach("a foreign-key check behind A's change of a generated unique column");
      if (w.verb === "insert child" && CHANGES[h.change]?.childTrigger === true)
        reach.reach("a waiter's trigger write of row 1 behind A's row lock");
      if (w.verb === "delete parent")
        reach.reach(
          CHANGES[h.change]?.cascadesChild === true
            ? "a parent DELETE's cascade behind A's lock of a child row"
            : "a parent DELETE's NO ACTION check behind A's lock of a child row",
        );
      if (w.verb === "insert child" && h.change.endsWith("'s unique pid"))
        reach.reach("a foreign-key check behind A's action on a unique child column");
      // #69 r14 review P2, same row: a child INSERT of row 1 behind a parent DELETE that waits for
      // A's lock of row 1's child.
      if (
        w.verb === "insert child" &&
        CHANGES[h.change]?.childRowLock !== undefined &&
        CHANGES[h.change]?.otherChildRow !== true
      )
        reach.reach("a child INSERT behind a parent DELETE waiting for A's lock of its child row");
    }
    // #69 r15 review P1 2: beside A's hold of t's row 4, PostgreSQL ran the DELETE of row 1 at once,
    // and a child INSERT under row 1 (23503), or an INSERT of key 1 again (served), after it; next/
    // keeps each behind the DELETE.
    if (
      CHANGES[h.change]?.otherRow === true &&
      !early &&
      h.waiters.slice(0, i).some((e, j) => e.verb === "delete" && j === 0)
    ) {
      if (w.verb === "insert child" && answer === "23503")
        reach.reach("a child INSERT behind a DELETE of its parent beside A's hold of another row");
      if (w.verb === "insert deleted key" && ok)
        reach.reach("an INSERT of a deleted key behind its DELETE beside A's hold of another row");
    }
    // #69 r14 review P2, another row: PostgreSQL ran the parent DELETE at once beside A's lock of
    // tc's row 6, and the child INSERT after it fails 23503.
    if (
      w.verb === "insert child" &&
      CHANGES[h.change]?.otherChildRow === true &&
      h.waiters.slice(0, i).some((e) => e.verb === "delete parent") &&
      answer === "23503"
    )
      reach.reach(
        "a child INSERT after a parent DELETE PostgreSQL runs at once beside A's lock of another child row",
      );
    // #69 r16 review P1: a write PostgreSQL runs at once after a waiting scan it would reach.
    const waitingAhead = (verbs: ReadonlyArray<Waiter["verb"]>) =>
      h.waiters
        .slice(0, i)
        .some(
          (e, j) =>
            verbs.includes(e.verb) &&
            expected.classes[j] === "waits" &&
            !expected.cancelled.has(j) &&
            actual.answers[j]?.startsWith("ok ") === true,
        );
    if (ok && !early) {
      if (
        (w.verb === "insert" ||
          w.verb === "upsert" ||
          w.verb === "insert select" ||
          w.verb === "copy row 1") &&
        waitingAhead(["update by predicate"])
      )
        arms?.reach("a write into a waiting predicate scan's range, served");
      if (w.verb === "insert t2" && waitingAhead(["update while t2 is empty"]))
        arms?.reach("a write of t2 beside a waiting subquery read of it, served");
      if (
        w.verb === "copy row 1" &&
        waitingAhead(["update", "delete", "update by predicate", "update while t2 is empty"])
      )
        arms?.reach("a copy of row 1 behind a waiting write of it, served");
    }
    // #69 r17 review P1 1: a creator of u PostgreSQL ran at once behind a waiting write of row 1,
    // then a statement naming u, served after it (in next/, on its turn); a read of u before the
    // creator was acknowledged (declared: SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE).
    const creator = (j: number) =>
      CREATORS.has(h.waiters[j]?.verb ?? "insert") &&
      expected.classes[j] === "runs" &&
      !actual.early.has(j) &&
      actual.answers[j]?.startsWith("ok ") === true;
    if (
      CREATORS.has(w.verb) &&
      cls === "runs" &&
      ok &&
      !early &&
      waitingAhead(["update", "delete"])
    )
      arms?.reach("a creator of u PostgreSQL runs at once, behind a waiting write, served");
    const afterCreator = h.waiters.slice(0, i).some((_, j) => creator(j));
    if (DEPENDENTS.has(w.verb) && ok && !early && afterCreator)
      arms?.reach("a statement naming u behind a creator PostgreSQL ran at once, served");
    if (w.verb === "select u" && early && answer === "42P01" && afterCreator)
      arms?.reach("a read of u before its creator was acknowledged (42P01)");
    if (CREATORS.has(w.verb) && creator(i) && actual.state.includes("\nu: ok "))
      arms?.reach("u's rows read after its creator was acknowledged");
    // #69 r17 review P1 2: an INSERT whose trigger body reads row 1, run at once by PostgreSQL,
    // behind a waiting write of row 1.
    if (
      w.verb.startsWith("insert tr") &&
      cls === "runs" &&
      ok &&
      !early &&
      waitingAhead(["update"])
    )
      arms?.reach("a trigger body's read of row 1 behind a waiting write of it, served");
    // #69 r18 review P1-1: an INSERT naming a column trv lacks, beside A's lock of t, which only
    // its trigger reads; its target locked by A instead; a valid one waiting for the trigger.
    if (w.verb === "insert trv" && !w.prepared) {
      if (h.change === "alter t beside trv" && w.column === "c" && early && answer === "42703")
        analysis?.reach("a planning error reached before a fired action would block");
      if (h.change === "alter trv" && w.column === "c" && !early && ok)
        analysis?.reach(
          "an INSERT whose target A holds waits, then is served on the column A added",
        );
      if (h.change === "alter t beside trv" && w.column === "v" && !early && ok)
        analysis?.reach("a valid INSERT waits for its trigger's lock, then is served");
    }
    // #69 r18 review P1-2: the trigger's read of t nested in 59 or 64 ORs.
    if (
      (w.verb === "insert tr59" || w.verb === "insert tr64") &&
      cls === "runs" &&
      ok &&
      !early &&
      waitingAhead(["update"])
    )
      analysis?.reach(
        committed
          ? "a trigger read nested past the old walk cutoff, behind a waiting write, committed"
          : "a trigger read nested past the old walk cutoff, behind a waiting write, rolled back",
      );
    // #69 r18 review P1-3: a prepared INSERT behind a cancelled CREATE … REFERENCES t.
    if (
      w.prepared &&
      w.verb === "insert" &&
      CHANGES[h.change]?.afterPrepare !== undefined &&
      h.waiters.slice(0, i).some((_, j) => actual.cancelledWaiting.has(j))
    ) {
      if (early && answer === "0A000")
        analysis?.reach(
          "a prepared write whose last analysis blocker was cancelled, refused at once",
        );
      if (!early && ok)
        analysis?.reach(
          "a prepared write still blocked after a cancellation, served on the shape A restored",
        );
      if (!early && answer === "0A000")
        analysis?.reach("a prepared write still blocked after a cancellation, refused after A");
    }
    // #69 r19 review P1-1 and P1-2 (`releaseHistory`): which relation A locked, how its lock ended.
    if (w.verb.startsWith("insert rt")) {
      const relation = /^(?:alter|write) (r[tspr])/u.exec(h.change)?.[1];
      const end = h.change.startsWith("write")
        ? "cancel"
        : h.change.endsWith("before and after a savepoint")
          ? "kept"
          : h.change.endsWith("after a savepoint")
            ? "rollback to"
            : "end";
      const sourceError = w.verb === "insert rt from rs's c";
      const targetError = !sourceError && w.column === "c";
      const waited = expected.waited.has(i);
      const refused = answer === "42703";
      if (targetError && early && refused && !waited) {
        if (relation === "rs")
          release?.reach("a target-column error answered before its SELECT's source is locked");
        if (relation === "rp")
          release?.reach(
            "a target-column error answered before its foreign key's parent is locked",
          );
        if (relation === "rr")
          release?.reach(
            "a target-column error answered before the table its trigger reads is locked",
          );
      }
      if (sourceError && early && refused && !waited && (relation === "rp" || relation === "rr"))
        release?.reach("a source-column error answered before a fired action's table is locked");
      if (targetError && relation === "rt" && !early)
        release?.reach("an INSERT waiting for its target's lock, its columns checked after A");
      if (sourceError && relation === "rs" && !early)
        release?.reach("an INSERT waiting for its source's lock, its SELECT analysed after A");
      if ((targetError || sourceError) && waited && early && refused) {
        if (end === "rollback to")
          release?.reach("a waiting analysis released by ROLLBACK TO, refused before A goes on");
        if (end === "cancel")
          release?.reach(
            "a waiting analysis released by a cancelled waiter ahead, refused at once",
          );
      }
      if ((targetError || sourceError) && waited && !early && end === "kept")
        release?.reach("an analysis kept waiting by a lock A took before its savepoint");
      if (!targetError && !sourceError && (relation === "rp" || relation === "rr") && waited && ok)
        release?.reach("a valid INSERT waiting for a fired action's lock, served");
    }
    // #69 r19 review P2-3 (`quotedHistory`): a DDL of qp behind the RowShare A's trigger took.
    if (w.verb === "drop qp's c" && !early)
      release?.reach(
        !h.change.includes('"a,b"')
          ? "a DDL waiting for a foreign-key lock a trigger took, beside a column named ab"
          : h.change.endsWith("quoted first")
            ? 'a DDL waiting for a foreign-key lock a trigger took after updating "a,b"'
            : 'a DDL waiting for a foreign-key lock a trigger took before updating "a,b"',
      );
    // #69 r14 review (R5): a cascade's DELETE of a child row A holds FOR KEY SHARE waits for A.
    if (
      w.verb === "delete parent" &&
      cls === "waits" &&
      h.change === "lock child row 5 for key share, cascading"
    )
      reach.reach("a parent DELETE's cascade behind A's FOR KEY SHARE of a child row");
  }
}

/**
 * An error PostgreSQL raises as the statement executes (class 23, an integrity violation): a run-at-
 * once waiter's 23505 against the row a waiter run at once before it stored (two copies of row 1).
 * next/ cannot know it on arrival, so the waiter waits for the turn and answers the same after it
 * (divergences.ts SINGLE_WRITER_TURN_WAIT: the answer and the data are PostgreSQL's, not its time).
 */
function executing(answer: string): boolean {
  return answer.startsWith("23");
}

/**
 * The final state, and u's rows where u is there: a read once its creator was acknowledged sees
 * what PostgreSQL's does (#69 r17 review, SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE's other side).
 */
async function settled(ask: (sql: string) => Promise<Answer>): Promise<string> {
  const lines = [await finalState(ask)];
  // u where a waiter created it; `releaseHistory`'s rt and `quotedHistory`'s qp and qm.
  for (const table of ["u", "rt", "qp", "qm"]) {
    const rows = await ask(`SELECT * FROM ${table} ORDER BY 1`);
    if (rows !== "42P01") lines.push(`${table}: ${rows}`);
  }
  return lines.join("\n");
}

/** Creators of u, and statements naming what one created (`HELD_DEPENDENT_DDL`). */
const CREATORS = new Set<Waiter["verb"]>(["create table u as", "create view u", "create table u"]);
const DEPENDENTS = new Set<Waiter["verb"]>([
  "insert u",
  "drop u if exists",
  "create u if not exists",
  "create index on u",
  "drop view u if exists",
]);

/**
 * A served answer with its rows in a canonical order: a waiter's `RETURNING` rows come in no
 * promised order (PostgreSQL 18 SELECT: without ORDER BY, "rows are returned in whatever order the
 * system finds fastest to produce"; an UPDATE's RETURNING list is computed like a SELECT's), and
 * PostgreSQL's order of two updated rows depends on where their new versions landed.
 */
function unordered(answer: Answer | null): Answer | null {
  if (answer?.startsWith("ok ") !== true) return answer;
  const body = answer.slice(3);
  const at = body.indexOf("] [");
  const rows = JSON.parse(body.slice(at + 2)) as unknown[];
  return `ok ${body.slice(0, at + 1)} ${JSON.stringify(rows.map((row) => JSON.stringify(row)).sort())}`;
}

/** A fresh PGlite for the next seed or batch. */
export async function freshPostgres(): Promise<void> {
  if ((pg as PGlite | undefined) !== undefined) await pg.close();
  pg = new PGlite();
  resetPostgres = await planStaleReset(pg);
  postgresHistories = 0;
}

/** One history of the campaign: PostgreSQL's schedule in PGlite, then next/, compared (header). */
export async function checkHistory(
  h: History,
  { reach, arms, analysis, release }: ReturnType<typeof planStaleReach>,
): Promise<void> {
  // PGlite 0.5.5 wears out on errors: a bare instance with no schema answers 54001 (stack depth
  // limit exceeded) after 1,701 caught `SELECT 1/0`, while 20,000 statements that succeed pass.
  // PostgreSQL's schedule alone (no next/), with the fresh-catalog reset, met it at seed 23's
  // history 525. A fresh PGlite every 250 histories, counted, so MINNOW_SEED replays the same.
  if (postgresHistories >= 250) await freshPostgres();
  postgresHistories++;
  reach.beginHistory();
  arms.beginHistory();
  analysis.beginHistory();
  release.beginHistory();
  let expected = await postgres(h);
  const actual = await minnow(h, expected.cancelled, settled);
  const context = JSON.stringify(h);
  // A copy that runs in arrival order may instead give PostgreSQL's answer. Accept one whole
  // history, not (for example) the old row in RETURNING and the new row in storage.
  const outcome = (e: Pick<Expected, "answers" | "early" | "state">) =>
    JSON.stringify([e.answers.map(unordered), [...e.early].sort(), e.state]);
  if (expected.heldCopy && outcome(expected) !== outcome(actual)) {
    const alternative = await postgres(h, true);
    if (
      alternative.cancelled.size === expected.cancelled.size &&
      [...expected.cancelled].every((i) => alternative.cancelled.has(i)) &&
      outcome(alternative) === outcome(actual)
    )
      expected = alternative;
  }
  const answers = expected.answers.map((a, i) => (expected.cancelled.has(i) ? null : unordered(a)));
  expect(actual.answers.map(unordered), `${context}: the waiters' answers`).toEqual(answers);
  // Answered at once exactly where PostgreSQL answers with an error or a skip on arrival;
  // every other waiter waits for the turn (PostgreSQL's that run at once too: declared).
  expect(
    [...actual.early].sort(),
    `${context}: answered while the holder was there (classes ${JSON.stringify(expected.classes)})`,
  ).toEqual([...expected.early].sort());
  expect(actual.state, `${context}: t, audit and the names taken`).toBe(expected.state);
  const pinned = PINNED_KEYS.has(context);
  noteReach(
    h,
    expected,
    actual,
    reach,
    pinned ? undefined : arms,
    pinned ? undefined : analysis,
    pinned ? undefined : release,
  );
}
