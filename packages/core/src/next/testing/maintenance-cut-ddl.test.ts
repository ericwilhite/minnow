/**
 * Every root cut chosen after an await validates what that cut's catalog requires (write/engine.ts
 * `#cutAdmits`, `#nextRootIf`): a flush, merge, log recycle or stage that waits at its root
 * selection while tables and indexes are created, altered and dropped publishes a root that
 * carries every table root it changes with every index the cut's catalog names, or abandons and
 * retries. #86's review (Astra): a flush of a dropped table whose selected catalog still required
 * an index the flush never encoded threw in root assembly, and the flush loop kept that exception
 * for every later write; a merge whose root no longer had its table handed an unowned run to the
 * extent list.
 *
 * Law: format/manifest.ts "Checkpoints and replay" (a root's table carries every index its catalog
 * has); access/write-path.ts `ExtentDeltaSink` (a new root reaches every extent it adds, checked
 * at open by `verifyAtOpen`); memory/governor.ts and PostgreSQL's DDL semantics (committed DDL and
 * rows are kept, a later write behaves as if the maintenance never overlapped).
 *
 * Generated: maintenance kind (flush, merge, recycle, stage) × the boundary it waits at (before or
 * after its cut) × whether the maintained table has a secondary index × one to four catalog or row
 * changes while it waits (drop, index, drop index, rename or truncate on the maintained table;
 * index, drop, insert or truncate on a sibling; the maintained table truncated in a transaction
 * held open until the maintenance finishes, then rolled back) × whether, before a merge, the
 * owner is truncated with its log flush held and the merge's cut resumes the moment that truncate
 * is durable, ahead of the truncate's own durability waiter (the appender publishes the durable
 * LSN, then settles waiters newest first; #88 r2 review P1: that root claimed the truncate's LSN
 * with the replaced storage, and a power loss brought the rows back). Afterwards: no write-path
 * failure, an audit, rows and index probes match the model, the same on the disk a power loss at
 * the truncate's durability leaves, after a reopen (which cross-checks each root's extent list
 * against a walk) and after one more write and reopen.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, MAINTENANCE_CUT_DDL_REACH, type Reach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import type { Snapshot } from "../access/snapshot.js";
import type { WriteTransaction } from "../access/write-path.js";
import { KeyBatch, encodeKeyBatch } from "../keys/key-encoding.js";
import type { SimDisk } from "../storage/sim-disk.js";
import type { WritePathImpl } from "../write/engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  powerLossImage,
  rowsOf,
  rules,
  tableInput,
} from "../write/test-support.js";

vi.setConfig({ testTimeout: 600_000 });

const KINDS = ["flush", "merge", "recycle", "stage"] as const;
const ACTIONS = [
  "drop owner",
  "index owner",
  "drop index owner",
  "rename owner",
  "index sibling",
  "drop sibling",
  "insert sibling",
  // A stage only: its transaction rolls back while the stage waits, then another transaction
  // commits a row to the same table (#86 r3 review: the rolled-back rows became durable with it).
  "roll back the stager",
  "truncate owner",
  "truncate sibling",
  "truncate owner rolled back",
] as const;
type Action = (typeof ACTIONS)[number];

const anyCase = fc.record({
  kind: fc.constantFrom(...KINDS),
  phase: fc.constantFrom("before" as const, "after" as const),
  indexed: fc.boolean(),
  /** The maintained table has no primary key: a merge can only be its secondary index's. */
  keyless: fc.boolean(),
  /**
   * The maintained table's rows are inserted and deleted again before the maintenance, so a merge
   * cancels every entry and writes no run (#86 r3 review: its dropped index's inputs were retired
   * twice).
   */
  emptied: fc.boolean(),
  /**
   * A merge waiting before its cut: the owner is truncated first, with its log flush held, and
   * the cut resumes on that truncate's durability (the sibling has runs to merge meanwhile).
   */
  window: fc.boolean(),
  actions: fc.array(fc.constantFrom(...ACTIONS), { minLength: 1, maxLength: 4 }),
});
type Case = typeof anyCase extends fc.Arbitrary<infer T> ? T : never;

/**
 * Most histories are drawn from everything; the rest stay random in every field but the one that
 * makes a rare interleaving likely, so each committed seed's random runs reach every state on
 * their own (#86 r4 review: the pinned examples met the reach, and a generator that never drew a
 * keyless owner still passed).
 */
const caseArb: fc.Arbitrary<Case> = fc.oneof(
  { weight: 4, arbitrary: anyCase },
  // A stage whose transaction rolls back among the changes, at a drawn position, and sometimes
  // an owner truncate held open after it (the stage installs under it, then it rolls back).
  {
    weight: 2,
    arbitrary: fc.tuple(anyCase, fc.nat(), fc.boolean()).map(([c, at, truncate]) => {
      const actions: Action[] = c.actions.slice(0, 2);
      const k = at % (actions.length + 1);
      actions.splice(k, 0, "roll back the stager");
      if (truncate) actions.splice(k + 1, 0, "truncate owner rolled back");
      return { ...c, kind: "stage" as const, actions };
    }),
  },
  // Any kind, with a truncate among the changes at a drawn position.
  {
    weight: 2,
    arbitrary: fc
      .tuple(
        anyCase,
        fc.constantFrom("truncate owner", "truncate sibling", "truncate owner rolled back"),
        fc.nat(),
      )
      .map(([c, truncate, at]) => {
        const actions: Action[] = c.actions.slice(0, 3);
        actions.splice(at % (actions.length + 1), 0, truncate);
        return { ...c, actions };
      }),
  },
  // A merge whose cut resumes at the owner's truncate's durability (the window).
  {
    weight: 1,
    arbitrary: anyCase.map((c) => ({
      ...c,
      kind: "merge" as const,
      phase: "before" as const,
      window: true,
    })),
  },
  // A merge whose owner's index is dropped first: the merge's own index when the owner is keyless.
  {
    weight: 1,
    arbitrary: anyCase.map((c) => ({
      ...c,
      kind: "merge" as const,
      indexed: true,
      actions: ["drop index owner" as const, ...c.actions.slice(0, 3)],
    })),
  },
  // A flush while the owner gains an index and is dropped, so the cut moves under it.
  {
    weight: 1,
    arbitrary: fc
      .tuple(
        anyCase,
        fc.array(fc.constantFrom("index sibling", "insert sibling"), { maxLength: 2 }),
      )
      .map(([c, between]) => ({
        ...c,
        kind: "flush" as const,
        actions: ["index owner" as const, ...between, "drop owner" as const],
      })),
  },
);

interface Model {
  readonly rows: Map<string, number[]>;
  /** Secondary indexes (on `v`) by table name. */
  readonly indexes: Map<string, string[]>;
  ownerColumn: string;
}

async function create(path: WritePathImpl, name: string, keyless = false): Promise<number> {
  let id = 0;
  await autocommit(path, async (st) => {
    id =
      (
        await st.changeCatalog({
          kind: "createTable",
          table: tableInput(
            name,
            [column("id", INT, false), column("v", INT)],
            keyless ? { primaryKey: null } : {},
          ),
        })
      ).id ?? 0;
  });
  return id;
}

const insert = (path: WritePathImpl, table: number, keys: readonly number[]) =>
  autocommit(path, (st) => st.table(table).insert(batch(ints(keys), ints(keys)), null));

function tableId(path: WritePathImpl, name: string): number | undefined {
  return path.catalog.tableByName(name)?.id;
}

async function createIndex(path: WritePathImpl, table: string, name: string): Promise<void> {
  const def = path.catalog.tableByName(table);
  if (def === undefined) throw new Error(`no ${table}`);
  await autocommit(path, async (st) => {
    await st.changeCatalog({
      kind: "createIndex",
      index: {
        name,
        tableId: def.id,
        columnIds: [def.columns[1]?.id ?? 0],
        unique: false,
        role: "secondary",
      },
    });
  });
}

/** What an action may need of the paused maintenance: releasing it, and its completion. */
interface Paused {
  readonly resume: () => void;
  readonly work: Promise<unknown>;
}

/** Applies `action` and records it in the model; false when it does not apply. */
/** The staging transaction, once the stage kind has begun it. */
interface Stager {
  tx: WriteTransaction | null;
  rolledBack: boolean;
}

/** Deletes every live row of `table` through its locators (a keyless table has no key). */
async function deleteAll(path: WritePathImpl, table: number): Promise<void> {
  await autocommit(path, async (st) => {
    const view = await st.view.table(table, {
      budget: { allocate: () => true, free: () => undefined },
    });
    const found: number[] = [];
    for (const segment of view.segments) {
      const deletions = await segment.deletions();
      for (let position = 0; position < segment.rowCount; position++)
        if (deletions?.isDeleted(position) !== true) found.push(segment.index * 65_536 + position);
    }
    if (found.length > 0) await st.table(table).delete(batch(locators(found, table)), null);
  });
}

async function apply(
  path: WritePathImpl,
  model: Model,
  action: Action,
  step: number,
  stager: Stager,
  paused: Paused,
) {
  const owner = model.rows.has("own");
  const sibling = model.rows.has("sib");
  switch (action) {
    case "roll back the stager": {
      if (!owner || stager.tx?.state !== "open") return false;
      stager.tx.rollback();
      stager.rolledBack = true;
      await insert(path, tableId(path, "own") ?? 0, [88]);
      model.rows.get("own")?.push(88);
      return true;
    }
    case "drop owner":
    case "drop sibling": {
      const name = action === "drop owner" ? "own" : "sib";
      if (!model.rows.has(name)) return false;
      const id = tableId(path, name) ?? 0;
      await autocommit(path, (st) => st.changeCatalog({ kind: "dropTable", tableId: id }));
      model.rows.delete(name);
      model.indexes.delete(name);
      return true;
    }
    case "index owner":
    case "index sibling": {
      const name = action === "index owner" ? "own" : "sib";
      if (!model.rows.has(name)) return false;
      const index = `${name}_v${String(step)}`;
      await createIndex(path, name, index);
      model.indexes.get(name)?.push(index);
      return true;
    }
    case "drop index owner": {
      const index = model.indexes.get("own")?.[0];
      if (!owner || index === undefined) return false;
      const def = path.catalog.tableByName("own");
      const id = def?.indexes.find((entry) => entry.name === index)?.id ?? 0;
      await autocommit(path, (st) => st.changeCatalog({ kind: "dropIndex", indexId: id }));
      model.indexes.set("own", model.indexes.get("own")?.slice(1) ?? []);
      return true;
    }
    case "rename owner": {
      const def = path.catalog.tableByName("own");
      if (!owner || def === undefined) return false;
      const name = `value${String(step)}`;
      await autocommit(path, (st) =>
        st.changeCatalog({
          kind: "alterTable",
          tableId: def.id,
          table: tableInput(
            "own",
            [
              { ...column("id", INT, false), id: def.columns[0]?.id ?? 0 },
              { ...column(name, INT), id: def.columns[1]?.id ?? 0 },
            ],
            def.primaryKey === null ? { primaryKey: null } : {},
          ),
        }),
      );
      model.ownerColumn = name;
      return true;
    }
    case "truncate owner":
    case "truncate sibling": {
      const name = action === "truncate owner" ? "own" : "sib";
      if (!model.rows.has(name)) return false;
      const id = tableId(path, name) ?? 0;
      await autocommit(path, (st) => st.changeCatalog({ kind: "truncateTable", tableId: id }));
      model.rows.set(name, []);
      return true;
    }
    case "truncate owner rolled back": {
      // The maintenance finishes while the truncate is open (it may install into the replaced
      // generation), then the truncate rolls back: the rows it replaced are the table's again
      // (#88 review: the rollback restored a released directory).
      if (!owner) return false;
      const id = tableId(path, "own") ?? 0;
      const tx = await path.begin();
      try {
        const st = tx.statement({ rules });
        await st.changeCatalog({ kind: "truncateTable", tableId: id });
        await st.end();
        paused.resume();
        // Its outcome is judged by the history (a stager rolled back before this ends refused).
        await paused.work.catch(() => undefined);
      } finally {
        tx.rollback();
      }
      return true;
    }
    case "insert sibling": {
      if (!sibling) return false;
      const keys = [100 + step * 2, 101 + step * 2];
      await insert(path, tableId(path, "sib") ?? 0, keys);
      model.rows.get("sib")?.push(...keys);
      return true;
    }
  }
}

async function probes(
  view: Snapshot,
  table: number,
  index: number,
  values: readonly number[],
  h: Harness,
) {
  if (values.length === 0) return;
  const grant = await h.governor.admit({
    label: "cut probe",
    minimumBytes: 64 * 1024,
    spillable: true,
  });
  const keys = new KeyBatch(grant);
  try {
    if (
      !encodeKeyBatch(
        "equality",
        [{ vector: ints(values), direction: "asc", nulls: "first" }],
        { length: values.length, selection: null },
        keys,
      ).done
    )
      throw new Error("A key batch was not encoded whole");
    const output = {
      probes: new Int32Array(values.length),
      locators: new Float64Array(values.length),
      count: 0,
    };
    await view.index(table, index).probe(keys, output);
    expect(output.count, `index ${String(index)} finds every row`).toBe(values.length);
  } finally {
    keys.close();
    grant.close();
  }
}

async function check(path: WritePathImpl, model: Model, h: Harness, label: string) {
  expect(path.failure, `${label}: the write path did not fail`).toBeNull();
  await path.quiesce();
  await h.space.audit();
  // The durable root agrees with its catalog (format/manifest.ts "Checkpoints and replay"): a
  // table root carries runs only for an index that catalog has (#86 r2 review: a merge kept a
  // dropped index's runs). Checked when the root's catalog is the current one.
  const root = path.state().root;
  if (root.catalogVersion === path.catalog.version)
    for (const table of root.tables) {
      const def = path.catalog.table(table.tableId);
      for (const index of [table.keyIndex, ...table.secondaryIndexes])
        if (index !== null && index.runs.length > 0)
          expect(
            def?.indexes.some((entry) => entry.id === index.indexId),
            `${label}: the root carries runs only for indexes its catalog has (${String(index.indexId)})`,
          ).toBe(true);
    }
  const view = path.pin();
  try {
    for (const name of ["own", "sib"]) {
      const def = view.catalog.tableByName(name);
      const expected = model.rows.get(name);
      expect(def === undefined, `${label}: ${name} dropped`).toBe(expected === undefined);
      if (def === undefined || expected === undefined) continue;
      const rows = (await rowsOf(view, def.id)).map((row) => Number(row[0])).sort((a, b) => a - b);
      expect(rows, `${label}: ${name} rows`).toEqual([...expected].sort((a, b) => a - b));
      const names = def.indexes
        .filter((index) => index.id !== def.primaryKey)
        .map((index) => index.name)
        .sort();
      expect(names, `${label}: ${name} indexes`).toEqual(
        [...(model.indexes.get(name) ?? [])].sort(),
      );
      for (const index of def.indexes)
        if (index.id !== def.primaryKey) await probes(view, def.id, index.id, expected, h);
      if (name === "own")
        expect(def.columns[1]?.name, `${label}: own's column`).toBe(model.ownerColumn);
    }
  } finally {
    view.release();
  }
}

/** One generated or pinned history; `reach` counts the states it enters. */
async function history(c: Case, reach: Reach<(typeof MAINTENANCE_CUT_DDL_REACH)[number]>) {
  reach.beginHistory();
  let armed = false;
  let entered!: () => void;
  let resume!: () => void;
  const atCut = new Promise<"cut">((resolve) => {
    entered = () => resolve("cut");
  });
  const gate = new Promise<void>((resolve) => {
    resume = resolve;
  });
  const window = c.window && c.kind === "merge" && c.phase === "before";
  /** The truncate whose durability the cut waits for (the window), once committed. */
  let windowLsn: number | null = null;
  let holdFlush = false;
  let flushHeld!: () => void;
  const flushEntered = new Promise<void>((resolve) => {
    flushHeld = resolve;
  });
  let releaseFlush!: () => void;
  const flushReleased = new Promise<void>((resolve) => {
    releaseFlush = resolve;
  });
  const h = new Harness("strict", "sim", 4, undefined, {
    logRecycleBytes: 1 << 30,
    merges: { mode: "manual", fanIn: 2 },
    // Not async: the window's cut awaits the durability promise itself, one microtask hop.
    rootSelectionBoundary: (at, kind): Promise<void> => {
      if (!armed || at !== c.phase || kind !== c.kind) return Promise.resolve();
      armed = false;
      entered();
      if (windowLsn === null) return gate;
      // Registered after the truncate's own waiter, so settled before it.
      const durable: Promise<void> = path.durable(windowLsn) ?? Promise.resolve();
      releaseFlush();
      return durable;
    },
  });
  const backendOpen = h.backend.open.bind(h.backend);
  h.backend.open = async (...args) => {
    const session = await backendOpen(...args);
    const flushLog = session.flushLog.bind(session);
    session.flushLog = async () => {
      if (holdFlush) {
        holdFlush = false;
        flushHeld();
        await flushReleased;
      }
      await flushLog();
    };
    return session;
  };
  let path: WritePathImpl = await h.open();
  const model: Model = {
    rows: new Map([
      ["own", []],
      ["sib", [21, 22]],
    ]),
    indexes: new Map([
      ["own", []],
      ["sib", []],
    ]),
    ownerColumn: "v",
  };
  try {
    const own = await create(path, "own", c.keyless);
    const sib = await create(path, "sib");
    if (c.indexed) {
      await createIndex(path, "own", "own_v");
      model.indexes.get("own")?.push("own_v");
    }
    await insert(path, sib, [21, 22]);
    for (const keys of [[1, 2, 3, 4], [5, 6, 7, 8], [9]]) {
      await insert(path, own, keys);
      model.rows.get("own")?.push(...keys);
    }
    if (c.emptied) {
      // Puts in one run, their tombstones in the next: a merge of the two writes nothing.
      await path.recycleLog();
      await deleteAll(path, own);
      model.rows.set("own", []);
      await path.recycleLog();
    }
    let windowImage: { disk: SimDisk; model: Model } | null = null;
    if (window) {
      // The sibling gets runs to merge (the owner is skipped while its truncate is pending).
      for (const keys of [
        [31, 32, 33, 34],
        [35, 36, 37, 38],
      ]) {
        await insert(path, sib, keys);
        model.rows.get("sib")?.push(...keys);
      }
    }
    await path.quiesce();
    const merges = path.maintenance.merges;
    const mergedOut = path.maintenance.mergeEntriesOut;
    const stager: Stager = { tx: null, rolledBack: false };
    if (window) {
      holdFlush = true;
      const tx = await path.begin();
      const st = tx.statement({ rules });
      await st.changeCatalog({ kind: "truncateTable", tableId: own });
      await st.end();
      const receipt = await tx.commit(null);
      await flushEntered;
      windowLsn = receipt.lsn;
      model.rows.set("own", []);
    }
    armed = true;
    let work: Promise<unknown>;
    switch (c.kind) {
      case "merge":
        work = path.runMaintenance();
        break;
      case "recycle":
        work = path.recycleLog();
        break;
      case "flush": {
        const extra = [10, 11, 12, 13, 14];
        model.rows.get("own")?.push(...extra);
        work = insert(path, own, extra).then(() => path.quiesce());
        break;
      }
      case "stage":
        work = (async () => {
          const tx = await path.begin();
          stager.tx = tx;
          try {
            for (let n = 20; n < 60; n += 4) {
              const st = tx.statement({ rules });
              const ids = Array.from({ length: 4 }, (_, k) => 1000 + n + k);
              await st.table(own).insert(batch(ints(ids), ints(ids)), null);
              await st.end();
            }
          } finally {
            tx.rollback();
          }
        })();
        break;
    }
    work.catch(() => undefined);
    if (window && windowLsn !== null) {
      // The disk as a power loss right after the merge's root leaves it, before anything
      // else publishes (the changes below run after it).
      await work;
      const lsn = windowLsn;
      if (path.state().root.globalLsn >= lsn && path.maintenance.merges > merges)
        reach.reach("merge cut at a truncate's durability");
      windowImage = {
        disk: powerLossImage(h.disk),
        model: {
          rows: new Map([...model.rows].map(([name, rows]) => [name, [...rows]])),
          indexes: new Map([...model.indexes].map(([name, names]) => [name, [...names]])),
          ownerColumn: model.ownerColumn,
        },
      };
    }
    const reached = window
      ? ("done" as const)
      : await Promise.race([atCut, work.then(() => "done" as const)]);
    armed = false;
    // The changes run while the maintenance waits. Those that need the writer slot (held
    // by a recycle or the staging transaction) queue until it ends.
    let applied = 0;
    let stagerRolledBack = false;
    const changes = (async () => {
      for (const [step, action] of c.actions.entries())
        if (await apply(path, model, action, step, stager, { resume, work })) {
          applied += 1;
          const owned = action.endsWith("owner") || action === "truncate owner rolled back";
          reach.reach(`${c.kind} ${owned ? "owner" : "sibling"} change`);
          if (action === "drop owner") reach.reach(`${c.kind} owner dropped`);
          if (action === "truncate owner") reach.reach(`${c.kind} owner truncated`);
          if (action === "truncate sibling") reach.reach(`${c.kind} sibling truncated`);
          if (action === "truncate owner rolled back")
            reach.reach(`${c.kind} owner truncate rolled back`);
          if (action === "roll back the stager") {
            reach.reach(`stage rolled back at ${c.phase}`);
            stagerRolledBack = true;
          }
          if (action === "truncate owner rolled back" && stagerRolledBack)
            reach.reach("stage rolled back, then installed under an open truncate");
        }
    })();
    let settled = false as boolean; // set by the callbacks below
    void changes.then(
      () => (settled = true),
      () => (settled = true),
    );
    for (let k = 0; k < 2_000 && !settled; k++)
      await new Promise((resolve) => setImmediate(resolve));
    resume();
    await changes;
    // A rolled-back stager's own statements end with the rollback's refusal.
    await work.catch((error: unknown) => {
      if (!stager.rolledBack) throw error;
    });
    if (reached === "cut" && applied > 0) reach.reach(`${c.kind} at ${c.phase}`);
    if (path.maintenance.flushesCutMoved > 0) reach.reach("flush cut declined");
    if (path.maintenance.mergesAbandoned > 0) reach.reach("merge abandoned");
    if (path.maintenance.merges > merges && path.maintenance.mergeEntriesOut === mergedOut) {
      reach.reach("merge with no output");
      if (c.actions.includes("drop index owner") && applied > 0)
        reach.reach("merge with no output, its index dropped");
    }
    // A keyless owner's only index is the secondary one: the merge is of the index dropped.
    if (
      c.kind === "merge" &&
      c.keyless &&
      c.indexed &&
      reached === "cut" &&
      c.actions[0] === "drop index owner"
    )
      reach.reach("merge of the dropped index");
    await check(path, model, h, "after the changes");
    if (windowImage !== null) {
      // The acknowledged TRUNCATE stays applied (strict: it was durable at the cut).
      const cold = new Harness("strict", "sim", 4, windowImage.disk);
      try {
        await check(await cold.open(), windowImage.model, cold, "after a power loss");
      } finally {
        await cold.close();
      }
      expect(cold.governor.usedBytes, "the power-loss image returned everything").toBe(0);
      reach.reach("power loss at a truncate's durability");
    }
    if (stager.rolledBack) {
      // The aborted staging leaves the root: a recycle's root names none (#86 r3 review: it
      // stayed named, its extents and memory held).
      await path.recycleLog();
      for (const table of path.state().root.tables)
        expect(table.staged, "no root names the rolled-back staging").toEqual([]);
      // A power loss keeps only what committed (the staging transaction did not).
      const cold = new Harness("strict", "sim", 4, powerLossImage(h.disk));
      try {
        await check(await cold.open(), model, cold, "after a power loss");
      } finally {
        await cold.close();
      }
      expect(cold.governor.usedBytes, "the power-loss image returned everything").toBe(0);
      reach.reach("power loss after a rolled-back stage");
    }
    path = await h.reopen();
    await check(path, model, h, "after a reopen");
    for (const name of ["own", "sib"]) {
      const id = tableId(path, name);
      if (id === undefined) continue;
      await insert(path, id, [500]);
      model.rows.get(name)?.push(500);
    }
    path = await h.reopen();
    await check(path, model, h, "after a write and a reopen");
    reach.reach("reopened");
  } finally {
    resume();
    await h.close();
  }
  expect(h.governor.usedBytes, "everything returned at close").toBe(0);
}

for (const seed of seedsFor("next-maintenance-cut-ddl", [0x86a, 0x86b]))
  it(`maintenance at its cut keeps every table root its catalog requires (seed ${String(seed)})`, async () => {
    // Random histories alone meet the reach: the pinned ones run in their own test (#86 r4 review:
    // the pinned examples met it, and a generator that never drew a keyless owner still passed).
    const reach = createReach("maintenance cut DDL", MAINTENANCE_CUT_DDL_REACH);
    await fc.assert(
      fc.asyncProperty(caseArb, (c) => history(c, reach)),
      { seed, numRuns: 128 },
    );
    reach.assertReached();
  });

it("maintenance at its cut keeps the reviews' pinned histories", async () => {
  const reach = createReach("maintenance cut DDL, pinned", MAINTENANCE_CUT_DDL_REACH);
  for (const c of PINNED) await history(c, reach);
});

/** The review's two findings, and each kind with its owner dropped. */
const PINNED: Case[] = [
  // #88 r3 (found by this generator): the stage's transaction rolls back while the stage waits;
  // an owner truncate held open lets it install into the state the truncate replaced, then rolls
  // back. Its drop searched only current states, and the restored state kept the staging.
  {
    kind: "stage",
    phase: "before",
    indexed: false,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["roll back the stager", "truncate owner rolled back"],
  },
  // #88 r2 review P1: a merge's cut resumes the moment the owner's TRUNCATE is durable, before the
  // truncate's waiter finalizes it (with and without an index on the owner).
  ...[true, false].map((indexed): Case => ({
    kind: "merge",
    phase: "before",
    indexed,
    keyless: false,
    emptied: false,
    window: true,
    actions: ["insert sibling"],
  })),
  // #86 r3 review: a merge that cancels every entry of the index being dropped (keyless: the
  // secondary is the merge's index), and of the key index while a secondary is dropped.
  {
    kind: "merge",
    phase: "before",
    indexed: true,
    keyless: true,
    emptied: true,
    window: false,
    actions: ["drop index owner"],
  },
  {
    kind: "merge",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: true,
    window: false,
    actions: ["drop index owner"],
  },
  // #86 r3 review: the staging transaction rolls back while its stage waits at either side of
  // the cut, and a later commit to the same table must not take its rows.
  {
    kind: "stage",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["roll back the stager"],
  },
  {
    kind: "stage",
    phase: "after",
    indexed: false,
    keyless: true,
    emptied: false,
    window: false,
    actions: ["roll back the stager", "index sibling"],
  },
  // #88 review P1 1: a flush or merge prepared before a TRUNCATE published the replaced
  // generation under the truncate's catalog (rows came back; the retirement walk released
  // storage the merged root still named).
  {
    kind: "flush",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate owner"],
  },
  {
    kind: "flush",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate owner"],
  },
  {
    kind: "merge",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate owner"],
  },
  {
    kind: "merge",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate owner"],
  },
  // #88 review P1 2: a root assembled before another table's TRUNCATE is adopted into the
  // generation it carried, not the one the truncate made.
  {
    kind: "flush",
    phase: "after",
    indexed: false,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate sibling"],
  },
  {
    kind: "merge",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate sibling"],
  },
  // #88 review P1 4: maintenance installed into a generation an open TRUNCATE replaced, then the
  // truncate rolled back.
  {
    kind: "flush",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate owner rolled back"],
  },
  {
    kind: "merge",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["truncate owner rolled back"],
  },
  // The slot holders queue the truncates behind them (their reach entries count the change).
  ...(["recycle", "stage"] as const).flatMap((kind) =>
    (["truncate owner", "truncate sibling", "truncate owner rolled back"] as const).map(
      (action): Case => ({
        kind,
        phase: "before",
        indexed: true,
        keyless: false,
        emptied: false,
        window: false,
        actions: [action],
      }),
    ),
  ),
  // #86 r2 review: an index dropped while a merge waits (the merge's own index, or another).
  {
    kind: "merge",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["drop index owner"],
  },
  {
    kind: "merge",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["drop index owner"],
  },
  // The merge is of the index being dropped (no primary key to merge instead).
  {
    kind: "merge",
    phase: "before",
    indexed: true,
    keyless: true,
    emptied: false,
    window: false,
    actions: ["drop index owner"],
  },
  // #86 finding 1: the sibling's unbuilt index holds the cut between the owner's new index and
  // its DROP, so the selected catalog keeps the owner with an index this flush never encoded.
  {
    kind: "flush",
    phase: "before",
    indexed: false,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["index owner", "index sibling", "insert sibling", "drop owner"],
  },
  {
    kind: "flush",
    phase: "before",
    indexed: false,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["index owner", "drop owner"],
  },
  {
    kind: "flush",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["drop owner"],
  },
  {
    kind: "merge",
    phase: "before",
    indexed: false,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["drop owner"],
  },
  {
    kind: "merge",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["drop owner"],
  },
  {
    kind: "recycle",
    phase: "before",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["drop owner", "insert sibling"],
  },
  {
    kind: "stage",
    phase: "after",
    indexed: true,
    keyless: false,
    emptied: false,
    window: false,
    actions: ["index sibling", "drop owner"],
  },
];
