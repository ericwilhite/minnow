/**
 * TRUNCATE in the write path (catalog op `truncateTable`, write/engine.ts `truncateTableState`):
 * the table keeps its definition and gets empty storage, transactionally.
 *
 * Law: PostgreSQL 18 TRUNCATE: it removes every row of each named table; it is transactional (it
 * rolls back, and ROLLBACK TO a savepoint taken before it undoes it); a table another table's
 * foreign key references is refused (0A000, "cannot truncate a table referenced in a foreign key
 * constraint") unless that table is truncated in the same command (heap_truncate_check_FKs).
 * Divergence, by ruling (testing/divergences.ts `TRUNCATE_KEEPS_OLDER_SNAPSHOTS`): PostgreSQL's
 * TRUNCATE is not MVCC-safe (its docs: an older snapshot sees the table empty once it commits);
 * here a snapshot pinned before the truncate keeps reading the rows it saw.
 *
 * Generated: units (autocommit, or a transaction that commits, rolls back, or rolls back to a
 * savepoint taken mid-way) of statements (inserts, truncates of any subset of a parent, a child
 * whose enforced foreign key references the parent, and a lone table), with flushes, reopens and
 * power losses between, and a reader pinned before each unit. Before a unit, an index may be built
 * on another table whose rows have not flushed: until they do, every root's global LSN stays below
 * the build, so roots carry tables truncated after it (#88 r2 review P1: replay truncated such a
 * root's staged rows again, and their commit found no staging). A committing unit may close the
 * write path in its acknowledgment's turn, another table's flush held: with a second transaction's
 * truncate pending too (committed, of the same or other tables, or open over the same ones; #88
 * r4 review P2), and with the power cut at a step of the close (P3). Rows match the model after
 * every unit, for the pinned reader, after a reopen and after a power loss (an unacknowledged
 * commit whole or not at all); storage audits clean and memory returns at close.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, type Reach, TRUNCATE_STORAGE_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MAX_LSN } from "../access/snapshot.js";
import type { WritePathImpl } from "../write/engine.js";
import type { SimDisk } from "../storage/sim-disk.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  rowsOf,
  rules,
  tableInput,
} from "../write/test-support.js";

vi.setConfig({ testTimeout: 600_000 });

/**
 * The open transaction holds staged rows of `tableId` it has not committed: a staged memtable of
 * the latest write state with rows no committed bound sees (one transaction is open at a time).
 */
function stagedPending(path: WritePathImpl, tableId: number): boolean {
  const view = path.state().tables.get(tableId);
  return (
    view?.memtables.some(
      (memtable) => memtable.staged !== null && memtable.visibleRows(MAX_LSN) < memtable.rowCount,
    ) === true
  );
}

/** The statement `autocommit` hands its callback (and `begin().statement()`'s interface). */
type Statement = Parameters<Parameters<typeof autocommit>[1]>[0];

const NAMES = ["parent", "child", "lone"] as const;
type Name = (typeof NAMES)[number];
type Model = Record<Name, number[]>;

const statementArb = fc.oneof(
  fc.record({
    kind: fc.constant("insert" as const),
    table: fc.constantFrom(...NAMES),
    rows: fc.integer({ min: 1, max: 12 }),
  }),
  fc.record({
    kind: fc.constant("truncate" as const),
    tables: fc.subarray([...NAMES], { minLength: 1 }),
  }),
);
/**
 * Weighted to "none": a truncate a later transaction's staged commit follows, before anything
 * flushes the pending build, is the shape the staging-past-the-global-LSN states need.
 */
const afterArb: fc.Arbitrary<After> = fc.oneof(
  { arbitrary: fc.constant("none" as const), weight: 3 },
  { arbitrary: fc.constant("flush" as const), weight: 1 },
  { arbitrary: fc.constant("reopen" as const), weight: 2 },
  { arbitrary: fc.constant("power loss" as const), weight: 2 },
);
const unitArb = fc.record({
  /** Before the unit: a row into `aside`, then an index on it, built while that row is unflushed. */
  build: fc.boolean(),
  statements: fc.array(statementArb, { minLength: 1, maxLength: 4 }),
  mode: fc.constantFrom("autocommit", "commit", "rollback", "savepoint"),
  after: afterArb,
});
/**
 * What follows a unit. The two closes apply to a committing transaction only (`closeBranch`):
 * another table's flush is held before its publish, and the write path closes in the commit's
 * acknowledgment's own turn, then the flush goes on; "close" then opens a power-loss image of the
 * closed store, "close, reopen" reopens it.
 */
type After = "none" | "flush" | "reopen" | "power loss" | "close" | "close, reopen";
/**
 * The close dimension's second transaction, begun while the closing unit's commit waits for its
 * log flush (held), so the close in that commit's acknowledgment finds two truncates pending
 * (#88 r4 review P2): it commits a truncate of the same tables ("same") or of the others
 * ("other"), or truncates the same tables and stays open ("open"), a younger open truncate over
 * the committed one.
 */
type Pipeline = "same" | "other" | "open";
type Unit = (typeof unitArb extends fc.Arbitrary<infer T> ? T : never) & {
  readonly pipeline?: Pipeline;
  /** A power cut at this physical step of the close (#88 r4 review P3: during it, not after). */
  readonly cutAt?: number;
};
interface Case {
  readonly memtableRows: number;
  readonly units: readonly Unit[];
}
const anyCase: fc.Arbitrary<Case> = fc.record({
  memtableRows: fc.constantFrom(4, 64),
  units: fc.array(unitArb, { minLength: 2, maxLength: 7 }),
});

/**
 * Most histories are drawn from everything; the rest start with a rare shape and stay random in
 * what follows, so each committed seed's random runs reach every state on their own (#86 r4
 * review: a reach met only by pinned examples leaves the generator dimension unguarded).
 */
const caseArb: fc.Arbitrary<Case> = fc.oneof(
  { weight: 3, arbitrary: anyCase },
  // A truncate while another table's index build is pending, then a transaction that stages rows
  // of the truncated table and commits, then a reopen or a power loss (#88 r2 review P1).
  {
    weight: 1,
    arbitrary: fc
      .tuple(
        anyCase,
        fc.constantFrom("lone" as const, "parent" as const),
        fc.constantFrom("autocommit" as const, "commit" as const),
        fc.integer({ min: 9, max: 12 }),
        fc.integer({ min: 1, max: 4 }),
        fc.constantFrom("reopen" as const, "power loss" as const),
      )
      .map(([c, table, mode, rows, more, after]): Case => {
        // The table has flushed rows, so its truncate replaces stored storage.
        const flushed: Unit = {
          build: false,
          statements: [{ kind: "insert", table, rows: 1 }],
          mode: "autocommit",
          after: "flush",
        };
        const truncate: Unit = {
          build: true,
          statements: [{ kind: "truncate", tables: [table] }],
          mode,
          after: "none",
        };
        const stage: Unit = {
          build: false,
          statements: [
            { kind: "insert", table, rows },
            { kind: "insert", table, rows: more },
          ],
          mode: "commit",
          after,
        };
        return { memtableRows: 4, units: [flushed, truncate, stage, ...c.units.slice(0, 3)] };
      }),
  },
  // A committed TRUNCATE of stored rows, acknowledged while another table's flush is held before
  // its publish, and the write path closed in the acknowledgment's own turn (#88 r3 review P1:
  // close() suppressed the truncate's finalize, the held flush's root claimed its LSN with the
  // replaced storage, and the rows came back after a clean reopen). A second transaction may
  // leave another truncate pending at the close (`Pipeline`), and the power may go during it.
  {
    weight: 1,
    arbitrary: fc
      .tuple(
        anyCase,
        fc.constantFrom("lone" as const, "parent" as const),
        fc.integer({ min: 0, max: 5 }),
        fc.constantFrom("close" as const, "close, reopen" as const),
        fc.constantFrom(undefined, "same" as const, "other" as const, "open" as const),
        fc.option(fc.integer({ min: 0, max: 199 }), { nil: undefined }),
      )
      .map(([c, table, rows, after, pipeline, cutAt]): Case => {
        const flushed: Unit = {
          build: false,
          statements: [
            { kind: "insert", table, rows: 3 },
            { kind: "insert", table: table === "lone" ? "parent" : "lone", rows: 3 },
          ],
          mode: "autocommit",
          after: "flush",
        };
        const truncate: Unit = {
          build: false,
          statements: [
            { kind: "truncate", tables: table === "parent" ? ["parent", "child"] : [table] },
            ...(rows > 0 ? [{ kind: "insert" as const, table, rows }] : []),
          ],
          mode: "commit",
          after,
          ...(pipeline === undefined ? {} : { pipeline }),
          ...(cutAt === undefined ? {} : { cutAt }),
        };
        return { memtableRows: 4, units: [flushed, truncate, ...c.units.slice(0, 3)] };
      }),
  },
  // A transaction that stages rows, then truncates their table.
  {
    weight: 1,
    arbitrary: fc
      .tuple(
        anyCase,
        fc.constantFrom("lone" as const, "parent" as const),
        fc.integer({ min: 5, max: 12 }),
        fc.constantFrom("commit" as const, "rollback" as const, "savepoint" as const),
      )
      .map(([c, table, rows, mode]): Case => {
        const unit: Unit = {
          build: false,
          statements: [
            { kind: "insert", table, rows },
            { kind: "truncate", tables: [table] },
          ],
          mode,
          after: c.units[0]?.after ?? "none",
        };
        return { memtableRows: 4, units: [unit, ...c.units.slice(0, 4)] };
      }),
  },
);

async function keys(path: WritePathImpl, ids: Record<Name, number>): Promise<Model> {
  const view = path.pin();
  try {
    return await read(view, ids);
  } finally {
    view.release();
  }
}

async function read(view: ReturnType<WritePathImpl["pin"]>, ids: Record<Name, number>) {
  const out = {} as Model;
  for (const name of NAMES)
    out[name] = (await rowsOf(view, ids[name])).map((row) => Number(row[0])).sort((a, b) => a - b);
  return out;
}

/** The rows of `aside`, the table whose index builds hold the global LSN back. */
async function asideRows(path: WritePathImpl, aside: number): Promise<number[]> {
  const view = path.pin();
  try {
    return (await rowsOf(view, aside)).map((row) => Number(row[0])).sort((a, b) => a - b);
  } finally {
    view.release();
  }
}

/**
 * Whether the installed root stages rows in the storage a TRUNCATE made (its entry is that
 * truncate's, `truncatedAt`: each table's last committed one) while its global LSN does not cover
 * the truncate: replay starts before it and must leave that storage, staging included.
 */
function stagedPastGlobal(
  path: WritePathImpl,
  ids: Record<Name, number>,
  truncatedAt: ReadonlyMap<Name, number>,
): boolean {
  const root = path.state().root;
  return NAMES.some((name) => {
    const lsn = truncatedAt.get(name);
    const entry = root.tables.find((table) => table.tableId === ids[name]);
    return (
      lsn !== undefined &&
      root.globalLsn < lsn &&
      entry !== undefined &&
      entry.truncatedThroughLsn >= lsn &&
      entry.staged.length > 0
    );
  });
}

function deferred(): { promise: Promise<void>; resolve: () => void } {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

const sorted = (model: Model): Model =>
  Object.fromEntries(NAMES.map((name) => [name, [...model[name]].sort((a, b) => a - b)])) as Model;
const clone = (model: Model): Model =>
  Object.fromEntries(NAMES.map((name) => [name, [...model[name]]])) as Model;

/** One generated or pinned history; `reach` counts the states it enters. */
async function history(c: Case, reach: Reach<(typeof TRUNCATE_STORAGE_REACH)[number]>) {
  reach.beginHistory();
  const closes = c.units.some((unit) => unit.after === "close" || unit.after === "close, reopen");
  /** A flush held before its publish (the close dimension): the next one to reach it waits. */
  let hold: { reached: () => void; gate: Promise<void> } | null = null;
  const h = new Harness(
    "strict",
    "sim",
    c.memtableRows,
    undefined,
    closes
      ? {
          beforeFlushPublish: async () => {
            const held = hold;
            if (held === null) return;
            hold = null;
            held.reached();
            await held.gate;
          },
        }
      : {},
  );
  /**
   * The log flush held while `armed` (the close dimension's second transaction), and the power cut
   * during a close: the store's image at the `at`th physical step after the close begins.
   */
  const logGate = { armed: false, entered: deferred(), resume: deferred() };
  const cut: { at: number | null; steps: number; image: SimDisk | null } = {
    at: null,
    steps: 0,
    image: null,
  };
  if (closes) {
    const backend = h.backend as unknown as {
      open: (...args: unknown[]) => Promise<{ flushLog: () => Promise<unknown> }>;
    };
    const open = backend.open.bind(backend);
    backend.open = async (...args) => {
      const session = await open(...args);
      const flush = session.flushLog.bind(session);
      session.flushLog = async () => {
        if (logGate.armed) {
          logGate.armed = false;
          logGate.entered.resolve();
          await logGate.resume.promise;
        }
        return flush();
      };
      return session;
    };
    const step = h.disk.step.bind(h.disk);
    h.disk.step = (state, operation) => {
      step(state, operation);
      if (cut.at !== null && cut.image === null && cut.steps++ === cut.at)
        cut.image = powerLossImage(h.disk);
    };
  }
  let path = await h.open();
  let next = 1;
  try {
    const ids = {} as Record<Name, number>;
    for (const name of NAMES)
      await autocommit(path, async (st) => {
        const parentId = ids.parent;
        const table =
          name === "child"
            ? tableInput("child", [column("id", INT, false), column("pid", INT)], {
                foreignKeys: [
                  {
                    name: "child_parent",
                    columns: [1],
                    parentTableId: parentId,
                    parentIndexId: path.catalog.table(parentId)?.primaryKey ?? 0,
                    onDelete: "noAction",
                    enforced: true,
                  },
                ],
              } as never)
            : tableInput(name, [column("id", INT, false), column("v", INT)]);
        ids[name] = (await st.changeCatalog({ kind: "createTable", table })).id ?? 0;
      });
    let aside = 0;
    await autocommit(path, async (st) => {
      const table = tableInput("aside", [column("id", INT, false), column("v", INT)]);
      aside = (await st.changeCatalog({ kind: "createTable", table })).id ?? 0;
    });
    const asideModel: number[] = [];
    /** The table whose flush the close dimension holds. */
    let busy = 0;
    const busyModel: number[] = [];
    if (closes)
      await autocommit(path, async (st) => {
        const table = tableInput("busy", [column("id", INT, false), column("v", INT)]);
        busy = (await st.changeCatalog({ kind: "createTable", table })).id ?? 0;
      });
    let model: Model = { parent: [], child: [], lone: [] };
    /** Each table's last committed TRUNCATE (its LSN). */
    const truncatedAt = new Map<Name, number>();
    for (const [u, unit] of c.units.entries()) {
      if (unit.build) {
        const key = next++;
        await autocommit(path, (st) =>
          st.table(aside).insert(batch(ints([key]), ints([key])), null),
        );
        asideModel.push(key);
        await autocommit(path, async (st) => {
          await st.changeCatalog({
            kind: "createIndex",
            index: {
              name: `aside_v${String(u)}`,
              tableId: aside,
              columnIds: [path.catalog.table(aside)?.columns[1]?.id ?? 0],
              unique: false,
              role: "secondary",
            },
          });
        });
      }
      const closing =
        (unit.after === "close" || unit.after === "close, reopen") && unit.mode === "commit";
      /** Releases the held flush (the close dimension). */
      let release: (() => void) | null = null;
      if (closing) {
        let reachedFlush: () => void = () => undefined;
        let releaseFlush: () => void = () => undefined;
        const reached = new Promise<void>((resolve) => (reachedFlush = resolve));
        const gate = new Promise<void>((resolve) => (releaseFlush = resolve));
        hold = { reached: reachedFlush, gate };
        // Two full memtables of `busy`: their flush starts, and is held before its publish.
        for (let k = 0; k < 2; k++) {
          const rows = Array.from({ length: c.memtableRows }, () => next++);
          await autocommit(path, (st) =>
            st.table(busy).insert(batch(ints(rows), ints(rows)), null),
          );
          busyModel.push(...rows);
        }
        await reached;
        release = releaseFlush;
      }
      /** The model without the close dimension's unacknowledged second commit. */
      let unacknowledged: Model | null = null;
      const pinned = path.pin();
      const seen = sorted(model);
      const working = clone(model);
      const tx = unit.mode === "autocommit" ? null : await path.begin();
      let savepointModel: Model | null = null;
      let savepoint: ReturnType<NonNullable<typeof tx>["savepoint"]> | null = null;
      let truncated = false;
      /** Tables this unit truncated, and those as of its savepoint. */
      let truncating = new Set<Name>();
      let savepointTruncating: Set<Name> | null = null;
      const exact = {
        /** A truncate succeeded after the savepoint was taken (ROLLBACK TO undoes it). */
        afterSavepoint: false,
        /** A truncate discarded this transaction's staged rows of a table it truncated. */
        discardedStaging: false,
      };
      for (const [k, statement] of unit.statements.entries()) {
        if (
          tx !== null &&
          unit.mode === "savepoint" &&
          k === Math.floor(unit.statements.length / 2)
        ) {
          savepoint = tx.savepoint();
          savepointModel = clone(working);
          savepointTruncating = new Set(truncating);
        }
        const run = async (st: Statement) => {
          if (statement.kind === "insert") {
            const parents = working.parent;
            if (statement.table === "child" && parents.length === 0) return "skipped";
            const rows = Array.from({ length: statement.rows }, () => next++);
            const second =
              statement.table === "child"
                ? rows.map((_, r) => parents[r % parents.length] ?? 0)
                : rows;
            await st.table(ids[statement.table]).insert(batch(ints(rows), ints(second)), null);
            return () => working[statement.table].push(...rows);
          }
          const staged =
            tx !== null && statement.tables.some((name) => stagedPending(path, ids[name]));
          for (const name of statement.tables)
            await st.changeCatalog({ kind: "truncateTable", tableId: ids[name] });
          return () => {
            for (const name of statement.tables) {
              working[name] = [];
              truncating.add(name);
            }
            if (staged) exact.discardedStaging = true;
            if (savepoint !== null) exact.afterSavepoint = true;
          };
        };
        const apply = async (st: Statement) => {
          const result = await run(st);
          await st.end();
          return result;
        };
        // A truncate of the parent without the child is refused, and the statement undone.
        const refuses =
          statement.kind === "truncate" &&
          statement.tables.includes("parent") &&
          !statement.tables.includes("child");
        let outcome: unknown;
        try {
          if (tx === null) {
            let result: unknown;
            const lsn = await autocommit(path, async (st) => {
              result = await run(st);
            });
            outcome = result;
            if (statement.kind === "truncate")
              for (const name of statement.tables) truncatedAt.set(name, lsn);
          } else {
            const st = tx.statement({ rules });
            try {
              outcome = await apply(st);
            } catch (error) {
              st.rollback();
              throw error;
            }
          }
        } catch (error) {
          expect(refuses, `unexpected refusal ${String(error)}`).toBe(true);
          expect(error).toMatchObject({ sqlState: "0A000" });
          reach.reach("foreign key refusal");
          continue;
        }
        expect(refuses, "a parent truncated without its child is refused").toBe(false);
        if (typeof outcome === "function") (outcome as () => void)();
        if (statement.kind === "truncate") {
          truncated = true;
          if (statement.tables.includes("child") && statement.tables.includes("parent"))
            reach.reach("parent with child");
          if (tx !== null) {
            // A reader pinned now holds the swapped state: it reads through the pending
            // truncate's link to the committed rows.
            const during = path.pin();
            expect(await read(during, ids), "a reader during the open truncate").toEqual(seen);
            during.release();
            if (statement.tables.some((name) => seen[name].length > 0))
              reach.reach("reader during an open truncate");
          }
        }
      }
      if (tx !== null) {
        // Inside its transaction, the transaction reads its own state.
        const own = tx.statement({ rules });
        expect(await read(own.current(), ids), "the transaction's own view").toEqual(
          sorted(working),
        );
        await own.end();
        if (unit.mode === "rollback") {
          tx.rollback();
          if (truncated) reach.reach("rolled back");
        } else {
          if (unit.mode === "savepoint" && savepoint !== null && savepointModel !== null) {
            tx.rollbackTo(savepoint);
            if (exact.afterSavepoint) reach.reach("savepoint undone");
            model = savepointModel;
            truncating = savepointTruncating ?? new Set();
          } else model = working;
          if (release !== null) {
            // The pinned reader is checked now: the path closes at the acknowledgment.
            expect(await read(pinned, ids), "the pinned reader").toEqual(seen);
            pinned.release();
          }
          const second = release === null ? undefined : unit.pipeline;
          if (second !== undefined) logGate.armed = true;
          const receipt = await tx.commit(null);
          for (const name of truncating) truncatedAt.set(name, receipt.lsn);
          if (release !== null) {
            // The application closes in the acknowledgment's own turn, a flush held before its
            // publish; then the flush goes on, and close() waits for it.
            const unblock = release;
            let publications = 0;
            let closed: Promise<void> = Promise.resolve();
            const closeNow = () => {
              publications = path.publications;
              if (unit.cutAt !== undefined) Object.assign(cut, { at: unit.cutAt, steps: 0 });
              closed = path.close();
              unblock();
            };
            if (second === undefined) {
              await receipt.durable;
              closeNow();
            } else {
              // The commit's log flush is held: a second transaction truncates while it is
              // pending, and the close runs in the first commit's acknowledgment (newer than the
              // truncate's own waiter, so it runs first).
              const table = truncating.has("lone") ? "lone" : "parent";
              const tables: Name[] =
                (second === "other") === (table === "lone") ? ["parent", "child"] : ["lone"];
              const tx2 = await path.begin();
              let st = tx2.statement({ rules });
              for (const name of tables)
                await st.changeCatalog({ kind: "truncateTable", tableId: ids[name] });
              await st.end();
              if (second === "open") {
                const rows = Array.from({ length: 5 }, () => next++);
                st = tx2.statement({ rules });
                await st.table(ids[table]).insert(batch(ints(rows), ints(rows)), null);
                await st.end();
                reach.reach("a younger open truncate over a committed one at the close");
              } else {
                const committed = await tx2.commit(null);
                // Unacknowledged: a power cut during the close keeps it or loses it, whole.
                unacknowledged = clone(model);
                model = clone(model);
                for (const name of tables) {
                  model[name] = [];
                  truncatedAt.set(name, committed.lsn);
                }
              }
              const acknowledged = receipt.durable.then(closeNow);
              await logGate.entered.promise;
              logGate.resume.resolve();
              await acknowledged;
              if (second === "same") reach.reach("a second commit truncated the same tables");
              if (second === "other") reach.reach("a second commit truncated other tables");
            }
            await closed;
            const image = cut.image;
            Object.assign(cut, { at: null, image: null });
            logGate.entered = deferred();
            logGate.resume = deferred();
            reach.reach("closed at the acknowledgment, a flush held");
            if (truncated && path.publications > publications)
              reach.reach("a root published during that close");
            if (image !== null) {
              // Cut during the close: every acknowledged commit is there, an unacknowledged one
              // whole or not at all.
              const lost = new Harness("strict", "sim", c.memtableRows, image);
              try {
                const reopened = await lost.open();
                const rows = await keys(reopened, ids);
                expect(
                  unacknowledged === null
                    ? [sorted(model)]
                    : [sorted(model), sorted(unacknowledged)],
                  "rows of the store cut during the close",
                ).toContainEqual(rows);
                expect(await asideRows(reopened, busy), "busy rows, cut during the close").toEqual(
                  busyModel,
                );
                expect(await asideRows(reopened, aside), "aside, cut during the close").toEqual(
                  asideModel,
                );
                await reopened.quiesce();
                await lost.space.audit();
              } finally {
                await lost.close();
              }
              expect(lost.governor.usedBytes, "the cut store's image returned everything").toBe(0);
              if (truncated) reach.reach("power cut during the close");
            }
          } else await receipt.durable;
          if (truncated) reach.reach("committed in a transaction");
        }
      } else {
        model = working;
        if (truncated) reach.reach("autocommit");
      }
      if (exact.discardedStaging) reach.reach("staged rows in a truncating transaction");
      if (release !== null) {
        // Closed at the acknowledgment: the store holds every acknowledged commit, read from a
        // power-loss image of it ("close") or from a reopen ("close, reopen").
        if (unit.after === "close") {
          const lost = new Harness("strict", "sim", c.memtableRows, powerLossImage(h.disk));
          try {
            const reopened = await lost.open();
            expect(await keys(reopened, ids), "rows of the closed store").toEqual(sorted(model));
            expect(await asideRows(reopened, busy), "busy rows of the closed store").toEqual(
              busyModel,
            );
            await reopened.quiesce();
            await lost.space.audit();
          } finally {
            await lost.close();
          }
          expect(lost.governor.usedBytes, "the closed store's image returned everything").toBe(0);
          if (truncated) reach.reach("power-loss image of the store closed at the acknowledgment");
        }
        path = await h.reopen();
        expect(await keys(path, ids), "rows after a reopen").toEqual(sorted(model));
        expect(await asideRows(path, busy), "busy rows after a reopen").toEqual(busyModel);
        expect(await asideRows(path, aside), "aside after a reopen").toEqual(asideModel);
        if (truncated) reach.reach("reopened after a close at the acknowledgment");
        continue;
      }
      // A reader pinned before the unit still sees what it saw (the divergence by ruling).
      expect(await read(pinned, ids), "the pinned reader").toEqual(seen);
      if (truncated && seen.parent.length + seen.child.length + seen.lone.length > 0)
        reach.reach("older snapshot keeps rows");
      pinned.release();
      expect(await keys(path, ids), "rows after the unit").toEqual(sorted(model));
      if (unit.build && path.pendingIndexBuilds > 0) reach.reach("index build pending elsewhere");
      const pastGlobal = stagedPastGlobal(path, ids, truncatedAt);
      if (unit.after === "flush") {
        await path.quiesce();
        reach.reach("flushed");
      } else if (unit.after === "reopen") {
        path = await h.reopen();
        expect(await keys(path, ids), "rows after a reopen").toEqual(sorted(model));
        expect(await asideRows(path, aside), "aside after a reopen").toEqual(asideModel);
        if (truncated) reach.reach("reopened after a truncate");
        if (pastGlobal) reach.reach("reopened with staging past the global LSN");
      } else if (unit.after === "power loss") {
        // Every acknowledged commit is durable (strict): a power loss keeps the model.
        const lost = new Harness("strict", "sim", c.memtableRows, powerLossImage(h.disk));
        try {
          const reopened = await lost.open();
          expect(await keys(reopened, ids), "rows after a power loss").toEqual(sorted(model));
          expect(await asideRows(reopened, aside), "aside after a power loss").toEqual(asideModel);
          await reopened.quiesce();
          await lost.space.audit();
        } finally {
          await lost.close();
        }
        expect(lost.governor.usedBytes, "the power-loss image returned everything").toBe(0);
        if (truncated) reach.reach("power loss after a truncate");
        if (pastGlobal) reach.reach("power loss with staging past the global LSN");
      }
    }
    await path.quiesce();
    await h.space.audit();
    path = await h.reopen();
    expect(await keys(path, ids), "rows at the end, reopened").toEqual(sorted(model));
    expect(await asideRows(path, aside), "aside at the end, reopened").toEqual(asideModel);
    await h.space.audit();
  } finally {
    await h.close();
  }
  expect(h.governor.usedBytes, "everything returned at close").toBe(0);
}

for (const seed of seedsFor("next-truncate-storage", [0x7c01, 0x7c02]))
  it(`TRUNCATE replaces a table's storage transactionally (seed ${String(seed)})`, async () => {
    // Random histories alone meet the reach; the pinned ones run in their own test (#86 r4
    // review: a reach met only by pinned examples leaves the generator dimension unguarded).
    const reach = createReach("truncate storage", TRUNCATE_STORAGE_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, (c) => history(c, reach)),
      { seed, numRuns: 96 },
    );
    reach.assertReached();
  });

it("TRUNCATE replaces a table's storage transactionally (the reviews' pinned histories)", async () => {
  const reach = createReach("truncate storage, pinned", TRUNCATE_STORAGE_REACH);
  for (const c of PINNED) await history(c, reach);
});

/**
 * The interactions whose credit is exact (#88 review: the savepoint and staging counters credited
 * any truncate of the unit): a transaction whose full memtables staged before it truncated that
 * table, committed and rolled back to a savepoint; and a truncate after the savepoint, undone.
 */
const PINNED: Case[] = [
  {
    memtableRows: 4,
    units: [
      {
        build: false,
        statements: [
          { kind: "insert", table: "lone", rows: 12 },
          { kind: "truncate", tables: ["lone"] },
          { kind: "insert", table: "lone", rows: 3 },
        ],
        mode: "commit",
        after: "reopen",
      },
      {
        build: false,
        statements: [{ kind: "insert", table: "lone", rows: 2 }],
        mode: "autocommit",
        after: "flush",
      },
    ],
  },
  {
    memtableRows: 4,
    units: [
      {
        build: false,
        statements: [{ kind: "insert", table: "lone", rows: 5 }],
        mode: "autocommit",
        after: "flush",
      },
      {
        build: false,
        statements: [
          { kind: "insert", table: "lone", rows: 12 },
          { kind: "insert", table: "lone", rows: 1 },
          { kind: "truncate", tables: ["lone"] },
          { kind: "insert", table: "lone", rows: 2 },
        ],
        mode: "savepoint",
        after: "reopen",
      },
    ],
  },
  // #88 r2 review P1: an index build on another unflushed table holds the global LSN below a
  // TRUNCATE; a later transaction's staged rows of the truncated table are in a durable root and
  // commit. Recovery truncated them again ("Transaction 1 is not staged"), on a clean reopen and
  // after a power loss alike.
  ...(["reopen", "power loss"] as const).map((after): Case => ({
    memtableRows: 4,
    units: [
      {
        build: false,
        statements: [{ kind: "insert", table: "lone", rows: 1 }],
        mode: "autocommit",
        after: "flush",
      },
      {
        build: true,
        statements: [{ kind: "truncate", tables: ["lone"] }],
        mode: "autocommit",
        after: "none",
      },
      {
        build: false,
        statements: [
          { kind: "insert", table: "lone", rows: 12 },
          { kind: "insert", table: "lone", rows: 4 },
        ],
        mode: "commit",
        after,
      },
    ],
  })),
];

/**
 * A root published while a truncate is uncommitted (another table's flush, during the open
 * transaction) carries the table as committed: rolled back, the table is whole, and its storage
 * audits clean (no root ever named the empty table or dropped the old one's extents).
 */
it("a root published during an open truncate keeps the committed table", async () => {
  const h = new Harness("strict", "sim", 4);
  let path = await h.open();
  try {
    const ids: number[] = [];
    for (const name of ["kept", "busy"])
      await autocommit(path, async (st) => {
        ids.push(
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0,
        );
      });
    const [kept = 0, busy = 0] = ids;
    const rows = Array.from({ length: 20 }, (_, k) => k + 1);
    for (let k = 0; k < rows.length; k += 5) {
      const part = rows.slice(k, k + 5);
      await autocommit(path, (st) => st.table(kept).insert(batch(ints(part), ints(part)), null));
    }
    await path.quiesce();
    const publications = path.publications;
    // Committed rows of another table, waiting to flush.
    for (let k = 0; k < 3; k++)
      await autocommit(path, (st) =>
        st
          .table(busy)
          .insert(
            batch(
              ints([k * 10, k * 10 + 1, k * 10 + 2, k * 10 + 3, k * 10 + 4]),
              ints([1, 1, 1, 1, 1]),
            ),
            null,
          ),
      );
    const tx = await path.begin();
    const st = tx.statement({ rules });
    await st.changeCatalog({ kind: "truncateTable", tableId: kept });
    await st.end();
    await path.quiesce();
    expect(path.publications, "another table published a root meanwhile").toBeGreaterThan(
      publications,
    );
    await h.space.audit();
    tx.rollback();
    const view = path.pin();
    expect((await rowsOf(view, kept)).length).toBe(rows.length);
    view.release();
    path = await h.crash();
    const reopened = path.pin();
    expect((await rowsOf(reopened, kept)).length, "after a crash").toBe(rows.length);
    reopened.release();
    await path.quiesce();
    await h.space.audit();
  } finally {
    await h.close();
  }
});

/**
 * A committed TRUNCATE that finalizes while a multi-table flush batch is already in flight
 * (yielding between plans, or waiting to start) must never cause `#writeFlushBatch` to retain
 * a released `GroupDirectory` (`write/groups.ts`). The stale flush aborts cleanly and storage
 * stays intact.
 */
it("a truncate finalizing while a multi-table flush yields does not retain a released group directory", async () => {
  let reachedHold!: () => void;
  let holdFirst!: () => void;
  let holding: Promise<void> | null = null;
  let onBusyWrite: (() => Promise<void>) | null = null;
  const h = new Harness("strict", "sim", 4, undefined, {
    beforeFlushPublish: async () => {
      if (holding !== null) {
        const wait = holding;
        holding = null;
        reachedHold();
        await wait;
      }
    },
  });
  h.onSpace = (space) => {
    const beginWrite = space.beginWrite.bind(space);
    space.beginWrite = (label, options) => {
      const writer = beginWrite(label, options);
      const write = writer.write.bind(writer);
      writer.write = async (payloads) => {
        const hook = onBusyWrite;
        if (hook !== null && label.startsWith("flush ") && label.includes(",")) {
          onBusyWrite = null;
          await hook();
        }
        return write(payloads);
      };
      return writer;
    };
  };
  let path = await h.open();
  try {
    const ids: number[] = [];
    for (const name of ["hold", "busy", "target"])
      await autocommit(path, async (st) => {
        ids.push(
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0,
        );
      });
    const [hold = 0, busy = 0, target = 0] = ids;
    // Give target a flushed GroupDirectory so TRUNCATE replaces and releases it.
    await autocommit(path, (st) =>
      st.table(target).insert(batch(ints([1, 2, 3, 4]), ints([1, 1, 1, 1])), null),
    );
    await autocommit(path, (st) => st.table(target).insert(batch(ints([5]), ints([1])), null));
    await path.quiesce();

    // Hold a flush on `hold` so subsequent inserts into `busy` and `target` queue together into
    // one multi-table flush batch `[busy, target]`.
    const holdPaused = new Promise<void>((resolve) => {
      reachedHold = resolve;
    });
    holding = new Promise<void>((resolve) => {
      holdFirst = resolve;
    });
    await autocommit(path, (st) =>
      st.table(hold).insert(batch(ints([1, 2, 3, 4]), ints([1, 1, 1, 1])), null),
    );
    await autocommit(path, (st) => st.table(hold).insert(batch(ints([5]), ints([1])), null));
    await holdPaused;
    await autocommit(path, async (st) => {
      await st.table(busy).insert(batch(ints([1, 2, 3, 4]), ints([2, 2, 2, 2])), null);
      await st.table(busy).insert(batch(ints([5]), ints([2])), null);
      await st.table(target).insert(batch(ints([10, 11, 12, 13]), ints([2, 2, 2, 2])), null);
      await st.table(target).insert(batch(ints([14]), ints([2])), null);
    });
    // While `#writeFlushBatch` is writing plans[0] (`busy`), commit and finalize `TRUNCATE target`
    // so target's old `GroupDirectory` drops to 0 refs before plans[1] (`target`) runs.
    let truncated = false;
    onBusyWrite = async () => {
      await autocommit(path, async (st) => {
        await st.changeCatalog({ kind: "truncateTable", tableId: target });
      });
      truncated = true;
    };
    holdFirst();
    await path.quiesce();
    expect(truncated).toBe(true);
    expect(path.failure).toBeNull();
    const view = path.pin();
    expect(await rowsOf(view, target)).toEqual([]);
    expect((await rowsOf(view, busy)).length).toBe(5);
    view.release();
    await h.space.audit();
    path = await h.reopen();
    const reopened = path.pin();
    expect(await rowsOf(reopened, target)).toEqual([]);
    expect((await rowsOf(reopened, busy)).length).toBe(5);
    reopened.release();
    await h.space.audit();
  } finally {
    await h.close();
  }
});

/**
 * When a multi-table flush batch hits a funding refusal and falls back to flushing each table
 * individually (`#writeFlushBatchWithFallback`), a TRUNCATE on a later table in the batch may
 * finalize during an earlier table's fallback flush—dropping the replaced table state's
 * `GroupDirectory` to 0 refs BEFORE `#writeFlushBatch` even enters for the truncated table.
 * `#writeFlushBatch` must skip replaced table states (`#tables.get(tableId) !== state`) before
 * retaining `view.groups`.
 */
it("a truncate finalizing before a fallback flush entry starts does not retain a released group directory", async () => {
  let reachedHold!: () => void;
  let holdFirst!: () => void;
  let holding: Promise<void> | null = null;
  let refuseBatchOnce = false;
  let onBusyFallbackWrite: (() => Promise<void>) | null = null;
  const h = new Harness("strict", "sim", 4, undefined, {
    beforeFlushPublish: async () => {
      if (holding !== null) {
        const wait = holding;
        holding = null;
        reachedHold();
        await wait;
      }
    },
    flushMetadataBytes: () => {
      if (!refuseBatchOnce) return 0;
      refuseBatchOnce = false;
      // Exceeds the single metadata allocation cap, raising MetadataAllocationTooLargeError so
      // `#writeFlushBatchWithFallback` falls back to flushing `busy` then `target` one by one.
      return 300 * 1024 * 1024;
    },
  });
  h.onSpace = (space) => {
    const beginWrite = space.beginWrite.bind(space);
    space.beginWrite = (label, options) => {
      const writer = beginWrite(label, options);
      const write = writer.write.bind(writer);
      writer.write = async (payloads) => {
        const hook = onBusyFallbackWrite;
        if (hook !== null && label === "flush t2") {
          onBusyFallbackWrite = null;
          await hook();
        }
        return write(payloads);
      };
      return writer;
    };
  };
  let path = await h.open();
  try {
    const ids: number[] = [];
    for (const name of ["hold", "busy", "target"])
      await autocommit(path, async (st) => {
        ids.push(
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput(name, [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0,
        );
      });
    const [hold = 0, busy = 0, target = 0] = ids;
    expect(busy).toBe(2);
    // Give target a flushed GroupDirectory so TRUNCATE replaces and releases it.
    await autocommit(path, (st) =>
      st.table(target).insert(batch(ints([1, 2, 3, 4]), ints([1, 1, 1, 1])), null),
    );
    await autocommit(path, (st) => st.table(target).insert(batch(ints([5]), ints([1])), null));
    await path.quiesce();

    // Hold a flush on `hold` so `[busy, target]` enter `#writeFlushBatchWithFallback` together.
    const holdPaused = new Promise<void>((resolve) => {
      reachedHold = resolve;
    });
    holding = new Promise<void>((resolve) => {
      holdFirst = resolve;
    });
    await autocommit(path, (st) =>
      st.table(hold).insert(batch(ints([1, 2, 3, 4]), ints([1, 1, 1, 1])), null),
    );
    await autocommit(path, (st) => st.table(hold).insert(batch(ints([5]), ints([1])), null));
    await holdPaused;
    await autocommit(path, async (st) => {
      await st.table(busy).insert(batch(ints([1, 2, 3, 4]), ints([2, 2, 2, 2])), null);
      await st.table(busy).insert(batch(ints([5]), ints([2])), null);
      await st.table(target).insert(batch(ints([10, 11, 12, 13]), ints([2, 2, 2, 2])), null);
      await st.table(target).insert(batch(ints([14]), ints([2])), null);
    });
    let truncated = false;
    refuseBatchOnce = true;
    onBusyFallbackWrite = async () => {
      await autocommit(path, async (st) => {
        await st.changeCatalog({ kind: "truncateTable", tableId: target });
      });
      truncated = true;
    };
    holdFirst();
    await path.quiesce();
    expect(refuseBatchOnce).toBe(false);
    expect(truncated).toBe(true);
    expect(path.failure).toBeNull();
    const view = path.pin();
    expect(await rowsOf(view, target)).toEqual([]);
    expect((await rowsOf(view, busy)).length).toBe(5);
    view.release();
    await h.space.audit();
    path = await h.reopen();
    const reopened = path.pin();
    expect(await rowsOf(reopened, target)).toEqual([]);
    expect((await rowsOf(reopened, busy)).length).toBe(5);
    reopened.release();
    await h.space.audit();
  } finally {
    await h.close();
  }
});
