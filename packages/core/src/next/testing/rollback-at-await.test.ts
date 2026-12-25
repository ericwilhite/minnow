/**
 * A rollback while a write step is suspended at an await leaves nothing of that step behind (#86
 * r4 review P1: an insert resumed after its unique-key probe's read and appended its next take to
 * a transaction already rolled back; the next commit to the table, or the same transaction's own
 * commit after a statement rollback, made those rows durable).
 *
 * Law: access/write-path.ts `WriteTransaction.rollback` ("Undoes everything and frees the writer
 * slot"; the owner may cancel before commit by calling it); access/modify.ts `Statement.rollback`
 * ("Undoes everything the statement wrote"); `rollback()` of an ended statement does nothing.
 *
 * Generated: a table with a primary key, optionally a unique secondary index and a child table
 * whose foreign key cascades, its rows cold (recycled, then reopened: probes and row reads go to
 * the store) or warm; memtables of 4 or 64 rows; in one transaction, a warm-up statement of 0 to
 * 3 rows (3 of 4 leave one free slot, so the step's first take is one probed key), then one write
 * step (an insert, an update of the key or of a value, a delete, a
 * cascading delete of referenced parents, or a CREATE INDEX that backfills), ended. Every await of
 * the step and its end (an asynchronous store read, run, group root or bitmap open, admission,
 * catalog preparation) counts, or only the store reads of an update's or delete's read of its old
 * rows; the rollback, of the transaction or of the statement only (then a later statement writes
 * a row and the transaction commits), lands at the `at`-th of them, or after the step when it has
 * fewer. After a statement rollback, the old statement is rolled
 * back again once the next statement has written (it must not undo that). The rows of both tables
 * match the model for a committed reader, after a recycle, after a reopen and on a power-loss
 * image; there, every index also holds exactly one entry per live row and none for another, each
 * row's key finds it through the primary key, and inserting again a key the step touched (or key
 * 0) is refused as a duplicate (23505) (#86 r5 review: a statement rolled back while an update or
 * delete loaded its old rows left their primary-key entries tombstoned, so the rows stayed but
 * their key no longer found them and the same key was accepted again); storage audits clean and
 * memory returns at close.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, ROLLBACK_AT_AWAIT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Snapshot } from "../access/snapshot.js";
import type { WriteTransaction } from "../access/write-path.js";
import { KeyBatch, encodeKeyBatch } from "../keys/key-encoding.js";
import { withAlwaysDueClock } from "../task.js";
import type { WritePathImpl } from "../write/engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locatedRowsOf,
  locators,
  powerLossImage,
  rowsOf,
  rules,
  tableInput,
} from "../write/test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const STEPS = [
  "insert",
  "update key",
  "update value",
  "delete",
  "cascade",
  "create index",
] as const;

const fields = {
  memtableRows: fc.constantFrom(4, 64),
  cold: fc.boolean(),
  uniqueValue: fc.boolean(),
  child: fc.boolean(),
  /**
   * A warm-up statement first (keys past every run: no probe read): none, one row, or every slot
   * of the live memtable but one, so the step's first take is one key. Only a one-key take resumes
   * after a rollback during its probe's read (a second key's probe meets the released view); the
   * #86 r4 review's door.
   */
  warm: fc.constantFrom("none" as const, "one" as const, "fill" as const),
  step: fc.constantFrom(...STEPS),
  /** Rows the step writes or targets. */
  rows: fc.integer({ min: 1, max: 12 }),
  mode: fc.constantFrom("transaction" as const, "statement" as const),
  /** The await the rollback lands at (0: the first); mostly an early one. */
  at: fc.oneof(
    { arbitrary: fc.nat({ max: 3 }), weight: 3 },
    { arbitrary: fc.nat({ max: 10 }), weight: 1 },
  ),
};
/** The steps that read their old rows (write/rows.ts `readRows`). */
const ROW_READING = ["update key", "update value", "delete", "cascade"] as const;
/**
 * Which awaits `at` counts: every one, or only the store reads of an update's or delete's read of
 * its old rows (then the `at % 2`-th of them). Over cold rows that read comes after a dozen
 * others (the locators' probe, group roots, a chunk open per column), past most `at` draws (#86
 * r5 review: the update-read door was never reached).
 */
const caseArb = fc.oneof(
  {
    weight: 3,
    arbitrary: fc.record({ ...fields, counts: fc.constant("every await" as const) }),
  },
  {
    weight: 1,
    arbitrary: fc.record({
      ...fields,
      // Only over cold rows, a small memtable and three rows or more does that read go to the
      // store: otherwise the locators' probe already loaded its pages.
      memtableRows: fc.constant(4),
      cold: fc.constant(true),
      step: fc.constantFrom(...ROW_READING),
      rows: fc.integer({ min: 3, max: 12 }),
      counts: fc.constant("row reads" as const),
    }),
  },
);
type Case = typeof caseArb extends fc.Arbitrary<infer T> ? T : never;

/** The preloaded parent keys (even, so an insert of odd keys probes between them). */
const EVENS = Array.from({ length: 200 }, (_, k) => 2 * k);
/** The warm-up's keys (past every run). */
const warmKeys = (c: Case): number[] =>
  Array.from(
    { length: c.warm === "none" ? 0 : c.warm === "one" ? 1 : c.memtableRows - 1 },
    (_, k) => 9001 + 2 * k,
  );
/** Parents the child table references. */
const REFERENCED = EVENS.slice(0, 6);
const FREE = { allocate: () => true, free: () => undefined };

type Statement = ReturnType<WriteTransaction["statement"]>;
interface Model {
  parent: number[];
  child: number[];
}

async function locate(view: Snapshot, table: number, keys: readonly number[]): Promise<number[]> {
  const encoded = new KeyBatch(FREE);
  try {
    encodeKeyBatch(
      "equality",
      [{ vector: ints(keys), direction: "asc", nulls: "first" }],
      { length: keys.length, selection: null },
      encoded,
    );
    const out = {
      probes: new Int32Array(keys.length + 1),
      locators: new Float64Array(keys.length + 1),
      count: 0,
    };
    await view.index(table, view.catalog.table(table)?.primaryKey ?? 0).probe(encoded, out);
    return Array.from(out.locators.subarray(0, out.count));
  } finally {
    encoded.close();
  }
}

async function keysOf(view: Snapshot, table: number): Promise<number[]> {
  return (await rowsOf(view, table)).map((row) => Number(row[0])).sort((a, b) => a - b);
}

/**
 * Counts the awaits of the write path while `armed` is set: each call of a store read, a run,
 * group-root or bitmap open, an admission or a catalog preparation that returns a promise.
 */
function awaitPoints(h: Harness) {
  const points = { armed: null as ((kind: "read" | "row read" | "other") => void) | null };
  /**
   * A store read made by an update's or delete's read of its old rows: write/rows.ts
   * `readColumns`, whose durable segments' directory, page and value reads all run under its
   * `runDurable` (it replaced `readGroupRows`; a rename leaves this door unreached, and the
   * declared reach says so).
   */
  const rowRead = () => {
    const limit = Error.stackTraceLimit;
    Error.stackTraceLimit = 64;
    try {
      return new Error().stack?.includes("runDurable") === true;
    } finally {
      Error.stackTraceLimit = limit;
    }
  };
  const backendOpen = h.backend.open.bind(h.backend);
  h.backend.open = async (...args) => {
    const session = await backendOpen(...args);
    for (const name of ["readData", "readDataInto"] as const) {
      const read = (session[name] as (...a: unknown[]) => Promise<unknown>).bind(session);
      (session as unknown as Record<string, unknown>)[name] = (...a: unknown[]) => {
        points.armed?.(rowRead() ? "row read" : "read");
        return read(...a);
      };
    }
    return session;
  };
  const wrap = (path: WritePathImpl) => {
    const shared = path.shared as unknown as Record<string, (...a: unknown[]) => unknown>;
    const hooks = path as unknown as Record<string, (...a: unknown[]) => unknown>;
    for (const [target, names] of [
      [shared, ["runReader", "groupRoot", "bitmap"]],
      [hooks, ["admit", "prepareCatalog", "advanceIdentity"]],
    ] as const)
      for (const name of names) {
        const original = (target[name] as (...a: unknown[]) => unknown).bind(target);
        target[name] = (...a: unknown[]) => {
          const result = original(...a);
          if (result instanceof Promise)
            points.armed?.(
              name === "runReader" || name === "groupRoot" || name === "bitmap" ? "read" : "other",
            );
          return result;
        };
      }
  };
  return { points, wrap };
}

async function setup(h: Harness, c: Case, wrap: (path: WritePathImpl) => void) {
  let path = await h.open();
  const ids = { parent: 0, child: 0 };
  await autocommit(path, async (st) => {
    ids.parent =
      (
        await st.changeCatalog({
          kind: "createTable",
          table: tableInput("parent", [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  if (c.uniqueValue)
    await autocommit(path, (st) =>
      st.changeCatalog({
        kind: "createIndex",
        index: {
          name: "parent_v",
          tableId: ids.parent,
          columnIds: [path.catalog.table(ids.parent)?.columns[1]?.id ?? 0],
          unique: true,
          role: "secondary",
        },
      }),
    );
  if (c.child)
    await autocommit(path, async (st) => {
      ids.child =
        (
          await st.changeCatalog({
            kind: "createTable",
            table: tableInput("child", [column("id", INT, false), column("pid", INT)], {
              foreignKeys: [
                {
                  name: "child_parent",
                  columns: [1],
                  parentTableId: ids.parent,
                  parentIndexId: path.catalog.table(ids.parent)?.primaryKey ?? 0,
                  onDelete: "cascade",
                  enforced: true,
                },
              ],
            } as never),
          })
        ).id ?? 0;
    });
  for (let k = 0; k < EVENS.length; k += 50) {
    const keys = EVENS.slice(k, k + 50);
    await autocommit(path, (st) =>
      st.table(ids.parent).insert(batch(ints(keys), ints(keys.map((key) => key + 100))), null),
    );
  }
  if (c.child)
    await autocommit(path, (st) =>
      st
        .table(ids.child)
        .insert(batch(ints(REFERENCED.map((key) => key + 500)), ints(REFERENCED)), null),
    );
  await path.quiesce();
  if (c.cold) {
    await path.recycleLog();
    path = await h.reopen();
  }
  wrap(path);
  return { path, ids };
}

/** The parent keys the step writes, rewrites or deletes. */
function touchedKeys(c: Case): number[] {
  switch (c.step) {
    case "insert":
      return Array.from({ length: c.rows }, (_, k) => 2 * k + 1);
    case "cascade":
      return REFERENCED.slice(0, Math.min(c.rows, 6));
    case "create index":
      return [];
    default:
      return EVENS.slice(EVENS.length - c.rows);
  }
}

/** The write step, through `st`, then the statement's end. */
async function writeStep(c: Case, st: Statement, ids: { parent: number; child: number }) {
  const parent = ids.parent;
  const def = st.catalog.table(parent);
  const targets = EVENS.slice(EVENS.length - c.rows);
  switch (c.step) {
    case "insert": {
      const keys = Array.from({ length: c.rows }, (_, k) => 2 * k + 1);
      await st.table(parent).insert(batch(ints(keys), ints(keys.map((key) => key + 100))), null);
      break;
    }
    case "update key":
    case "update value": {
      const at = await locate(st.view, parent, targets);
      const key = c.step === "update key";
      const assigned = [def?.columns[key ? 0 : 1]?.id ?? 0];
      await st
        .table(parent, { assigned })
        .update(
          batch(locators(at, parent), ints(targets.map((k) => k + (key ? 1001 : 3000)))),
          null,
        );
      break;
    }
    case "delete":
    case "cascade": {
      const keys = c.step === "cascade" ? REFERENCED.slice(0, Math.min(c.rows, 6)) : targets;
      const at = await locate(st.view, parent, keys);
      await st.table(parent).delete(batch(locators(at, parent)), null);
      break;
    }
    case "create index":
      await st.changeCatalog({
        kind: "createIndex",
        index: {
          name: "parent_v_plain",
          tableId: parent,
          columnIds: [def?.columns[1]?.id ?? 0],
          unique: false,
          role: "secondary",
        },
      });
      break;
  }
  await st.end();
}

const ALL = { lower: null, upper: null } as const;

/**
 * Index ↔ row consistency of `table` (#86 r5 review: a rolled-back delete's tombstones left rows
 * their key no longer found): every index holds exactly one entry for each live row and none
 * for another locator, and each live row's key finds that row through the primary key. Returns
 * the inconsistencies, empty when there are none.
 */
async function indexFaults(view: Snapshot, table: number): Promise<string[]> {
  const rows = await locatedRowsOf(view, table);
  const live = rows.map((row) => row.locator).sort((a, b) => a - b);
  const faults: string[] = [];
  for (const index of view.catalog.table(table)?.indexes ?? []) {
    const cursor = view.index(table, index.id).range(ALL, "asc");
    const entries: number[] = [];
    try {
      const out = new Float64Array(64);
      for (;;) {
        const read = cursor.next(out);
        const count = read instanceof Promise ? await read : read;
        if (count === 0) break;
        entries.push(...out.subarray(0, count));
      }
    } finally {
      cursor.close();
    }
    entries.sort((a, b) => a - b);
    if (JSON.stringify(entries) !== JSON.stringify(live))
      faults.push(
        `${index.name}: rows without an entry [${live.filter((l) => !entries.includes(l)).join(",")}], entries without a row or doubled [${entries.filter((l, k) => !live.includes(l) || entries[k - 1] === l).join(",")}]`,
      );
  }
  const keys = rows.map((row) => Number(row.values[0]));
  const found = await locate(view, table, keys);
  const missed = rows.filter((row, k) => found[k] !== row.locator || found.length !== keys.length);
  if (missed.length > 0)
    faults.push(`primary key misses [${missed.map((row) => String(row.values[0])).join(",")}]`);
  return faults;
}

/**
 * Inserts each existing parent key in `keys` again, alone, in a transaction then rolled back: each
 * must be refused as a duplicate (23505). Returns the keys that were accepted.
 */
async function duplicatesAccepted(
  path: WritePathImpl,
  parent: number,
  keys: readonly number[],
): Promise<number[]> {
  const accepted: number[] = [];
  for (const key of keys) {
    const tx = await path.begin();
    try {
      const st = tx.statement({ rules });
      const refused = await (async () => {
        await st.table(parent).insert(batch(ints([key]), ints([-key])), null);
        await st.end();
      })().then(
        () => null,
        (error: unknown) => (error as { sqlState?: string }).sqlState ?? String(error),
      );
      if (refused !== "23505") accepted.push(key);
    } finally {
      tx.rollback();
    }
  }
  return accepted;
}

async function check(
  path: WritePathImpl,
  ids: { parent: number; child: number },
  touched: readonly number[],
) {
  const view = path.pin();
  try {
    const parent = await keysOf(view, ids.parent);
    return {
      parent,
      child: ids.child === 0 ? [] : await keysOf(view, ids.child),
      index: view.catalog.table(ids.parent)?.indexes.some((i) => i.name === "parent_v_plain"),
      faults: [
        ...(await indexFaults(view, ids.parent)),
        ...(ids.child === 0 ? [] : await indexFaults(view, ids.child)),
      ],
      duplicates: await duplicatesAccepted(
        path,
        ids.parent,
        touched.filter((key) => parent.includes(key)),
      ),
    };
  } finally {
    view.release();
  }
}

/** How the step is rolled back: `sliced` is the owner's `rollbackAsync` and `rollbackToAsync`
 * (ROLLBACK, ROLLBACK TO), which give the task away between two slices of the undo; a clock that is
 * always due makes every slice one. */
type Rollback = "at once" | "sliced";

async function rollsBackAtAwait(
  c: Case,
  rollback: Rollback,
  reach: ReturnType<typeof createReach>,
): Promise<void> {
  const h = new Harness("strict", "sim", c.memtableRows, undefined, {
    merges: { mode: "off" },
  });
  const { points, wrap } = awaitPoints(h);
  try {
    const opened = await setup(h, c, wrap);
    let path = opened.path;
    const { ids } = opened;
    const model: Model = {
      parent: [...EVENS],
      child: c.child ? REFERENCED.map((key) => key + 500) : [],
    };
    const tx = await path.begin();
    const warmed = warmKeys(c);
    if (warmed.length > 0) {
      const warm = tx.statement({ rules });
      await warm.table(ids.parent).insert(batch(ints(warmed), ints(warmed)), null);
      await warm.end();
    }
    // An ended statement cannot be rolled back: a step the rollback did not reach is undone
    // through a savepoint taken before it.
    const savepoint = tx.savepoint();
    const st = tx.statement({ rules });
    let ended = false;
    let rolling = Promise.resolve();
    const rollBack = () => {
      if (rollback === "sliced") {
        rolling = withAlwaysDueClock(async () => {
          if (c.mode === "transaction") await tx.rollbackAsync();
          else if (ended) await tx.rollbackToAsync(savepoint);
          else await st.rollbackAsync();
        });
        rolling.catch(() => undefined); // Awaited below, once the step has settled.
      } else if (c.mode === "transaction") tx.rollback();
      else if (ended) tx.rollbackTo(savepoint);
      else st.rollback();
    };
    let seen = 0;
    let rolledBack = false as boolean; // set by the armed callback
    let landed = "other" as "read" | "row read" | "other";
    points.armed = (kind) => {
      if (c.counts === "row reads" && kind !== "row read") return;
      if (seen++ !== (c.counts === "row reads" ? c.at % 2 : c.at)) return;
      points.armed = null;
      landed = kind;
      // Lands while that await is in flight.
      queueMicrotask(() => {
        rolledBack = true;
        rollBack();
      });
    };
    const outcome = await writeStep(c, st, ids).then(
      () => {
        ended = true;
        return "done" as const;
      },
      (error: unknown) => error,
    );
    points.armed = null;
    if (rolledBack) {
      reach.reach(`${c.step} rolled back at an await`);
      reach.reach(`${c.mode} rolled back at an await`);
      if (outcome !== "done") reach.reach("a write refused after its rollback");
      // An insert reads only for its unique probes: with a one-key take, the probe whose
      // read the rollback interrupts is that take's last, and the insert would resume.
      if (c.step === "insert" && landed === "read" && c.warm === "fill" && c.rows > 1)
        reach.reach("insert rolled back at a one-key take's probe read");
      // The #86 r5 review's door: the old rows' page load in flight, then the step writes
      // their tombstones before it reads again.
      if (landed === "row read" && c.mode === "statement")
        reach.reach(
          c.step.startsWith("update")
            ? "update statement rolled back at its row read"
            : "delete statement rolled back at its row read",
        );
    } else rollBack();
    await rolling;
    if (c.mode === "statement") {
      // The transaction goes on: a later statement writes a row, the old statement is rolled
      // back again (nothing), and the transaction commits.
      const next = tx.statement({ rules });
      await next.table(ids.parent).insert(batch(ints([777]), ints([777])), null);
      st.rollback();
      await next.end();
      st.rollback();
      await (
        await tx.commit(null)
      ).durable;
      model.parent.push(...warmed, 777);
      if (rolledBack) reach.reach("the transaction committed after a statement rollback");
    }
    const expected = {
      parent: [...model.parent].sort((a, b) => a - b),
      child: [...model.child].sort((a, b) => a - b),
      index: false,
      faults: [] as string[],
      duplicates: [] as number[],
    };
    // The keys the step touched, and one it did not: each, inserted again, is a duplicate.
    const touched = [...touchedKeys(c), 0];
    // Another transaction commits a row to the table (it restamps the live memtable).
    await autocommit(path, (w) =>
      w.table(ids.parent).insert(batch(ints([1000]), ints([1000])), null),
    );
    expected.parent = [...expected.parent, 1000].sort((a, b) => a - b);
    expect(await check(path, ids, touched), "a committed reader").toEqual(expected);
    await path.quiesce();
    await path.recycleLog();
    expect(await check(path, ids, touched), "after a recycle").toEqual(expected);
    const lost = new Harness("strict", "sim", c.memtableRows, powerLossImage(h.disk));
    try {
      expect(await check(await lost.open(), ids, touched), "after a power loss").toEqual(expected);
      await lost.space.audit();
    } finally {
      await lost.close();
    }
    expect(lost.governor.usedBytes, "the power-loss image returned everything").toBe(0);
    path = await h.reopen();
    expect(await check(path, ids, touched), "after a reopen").toEqual(expected);
    await path.quiesce();
    await h.space.audit();
  } finally {
    points.armed = null;
    await h.close();
  }
  expect(h.governor.usedBytes, "everything returned at close").toBe(0);
}

for (const rollback of ["at once", "sliced"] as const)
  for (const seed of seedsFor("next-rollback-at-await", [0x86c, 0x86d]))
    it(`a rollback ${rollback} at any await of a write step leaves nothing of it (seed ${String(seed)})`, async () => {
      const reach = createReach("rollback at await", ROLLBACK_AT_AWAIT_REACH);
      await fc.assert(
        fc.asyncProperty(caseArb, async (drawn) => {
          reach.beginHistory();
          // Left out: the open defect below, a statement's own sliced rollback of a CREATE INDEX.
          const c: Case =
            rollback === "sliced" && drawn.step === "create index"
              ? { ...drawn, mode: "transaction" }
              : drawn;
          await rollsBackAtAwait(c, rollback, reach);
        }),
        { seed, numRuns: 64 },
      );
      reach.assertReached();
    });

/**
 * Open defect: `StatementImpl.rollbackAsync` awaits its undo before it marks the statement ended
 * (the synchronous `rollback()` leaves no such gap), so DDL whose wait ends in
 * those few microtasks goes on and is never undone: the table here, or the index of a CREATE INDEX
 * rolled back at its first await.
 * No public path reaches it today: the owner rolls an open statement back at once.
 */
it.fails("DDL that goes on once its statement's sliced rollback began adds nothing", async () => {
  const h = new Harness("strict", "sim", 4, undefined, { merges: { mode: "off" } });
  try {
    const path = await h.open();
    const create = {
      kind: "createTable",
      table: tableInput("t", [column("id", INT, false), column("v", INT)]),
    } as const;
    const tx = await path.begin();
    const st = tx.statement({ rules });
    // The step's wait ends in the same turn as the rollback begins, just before it.
    const hooks = path as unknown as { prepareCatalog: () => Promise<void> };
    let resume: () => void = () => undefined;
    hooks.prepareCatalog = () => new Promise((resolve) => (resume = resolve));
    const step = Promise.resolve(st.changeCatalog(create));
    resume();
    const rolling = st.rollbackAsync();
    await step.catch(() => undefined); // Refused, as after the synchronous rollback.
    await rolling;
    await (
      await tx.commit(null)
    ).durable;
    expect(path.catalog.tables.map((table) => table.name)).toEqual([]);
  } finally {
    await h.close();
  }
});

/**
 * The #86 r4 review's probes: a statement's first take fills the live memtable's last slot, and
 * the rollback lands while that key's unique probe reads a cold run; the insert must not append
 * its next takes (they became durable, and 139,024 B stayed charged).
 */
for (const mode of ["transaction", "statement"] as const)
  it(`an insert does not resume after its probe's read once rolled back (${mode})`, async () => {
    const h = new Harness("strict", "sim", 4, undefined, { merges: { mode: "off" } });
    let path = await h.open();
    try {
      let t = 0;
      await autocommit(path, async (st) => {
        t =
          (
            await st.changeCatalog({
              kind: "createTable",
              table: tableInput("t", [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
      });
      const evens = Array.from({ length: 200 }, (_, k) => 2 * k);
      for (let k = 0; k < evens.length; k += 50) {
        const keys = evens.slice(k, k + 50);
        await autocommit(path, (st) => st.table(t).insert(batch(ints(keys), ints(keys)), null));
      }
      await path.quiesce();
      await path.recycleLog();
      path = await h.reopen();
      const tx = await path.begin();
      const warm = tx.statement({ rules });
      await warm.table(t).insert(batch(ints([5001, 5002, 5003]), ints([0, 0, 0])), null);
      await warm.end();
      const st = tx.statement({ rules });
      const shared = path.shared as unknown as { runReader: (...a: unknown[]) => unknown };
      const runReader = shared.runReader.bind(shared);
      let reads = 0;
      shared.runReader = (...a: unknown[]) => {
        if (reads++ === 0)
          queueMicrotask(() => {
            if (mode === "transaction") tx.rollback();
            else st.rollback();
          });
        return runReader(...a);
      };
      const odd = [1, 3, 5, 7, 9, 11, 13, 15, 17, 19];
      await expect(st.table(t).insert(batch(ints(odd), ints(odd)), null)).rejects.toMatchObject({
        name: "TransactionStateError",
      });
      expect(reads, "the insert stopped after the first probe's read").toBe(1);
      const expected = [...evens];
      if (mode === "statement") {
        const next = tx.statement({ rules });
        await next.table(t).insert(batch(ints([777]), ints([0])), null);
        await next.end();
        await (
          await tx.commit(null)
        ).durable;
        expected.push(5001, 5002, 5003, 777);
      }
      await autocommit(path, (w) => w.table(t).insert(batch(ints([1000]), ints([0])), null));
      expected.push(1000);
      expected.sort((a, b) => a - b);
      await path.quiesce();
      await path.recycleLog();
      path = await h.reopen();
      const view = path.pin();
      try {
        expect(await keysOf(view, t), "after a recycle and a reopen").toEqual(expected);
      } finally {
        view.release();
      }
    } finally {
      await h.close();
    }
    expect(h.governor.usedBytes, "everything returned at close").toBe(0);
  });
