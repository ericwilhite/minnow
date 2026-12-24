/**
 * Random transactions that empty, make, drop and index several tables, while an index build on
 * another table holds the durable root below them; power is lost at the storage steps between.
 *
 * Law: a commit is there whole or not at all (access/write-path.ts), and an index holds exactly
 * its table's rows (docs, indexes: an index changes how rows are found, never which). A root's
 * table carries every index its catalog has (format/manifest.ts "Checkpoints and replay"), so
 * whatever a table's storage was when it was indexed, the store opens, writes, compacts and opens
 * again, every index agrees with a scan, the extent audit passes and `checkIntegrity()` finds
 * nothing.
 *
 * Generated: how a table came to have no root or an empty one (made earlier or in the same
 * transaction, by CREATE TABLE or CREATE TABLE AS, truncated before, with or after the index, all
 * rows deleted, dropped and made again under its name), what its rows met before the index
 * (deleted, their keys moved, moved and moved back, a change undone by a savepoint, a key too long
 * for the index inserted and deleted), the DDL that logs an index (CREATE INDEX, unique or not,
 * and the ALTER TABLE that rebuilds a foreign key's support), indexes dropped again, rows enough
 * for a transaction to stage them before it commits, whether a build is written as sorted pieces,
 * strict and relaxed durability, and what follows the commit.
 *
 * Limits: one writer and no older reader. Each kind of emptying is cut at ten steps spread
 * over its history from the index's log on, a random history at four
 * (`MINNOW_INDEX_ROOT_STEPS=all` cuts at every sync and one write in nine between). The memory cap is the
 * harness's own; the unmocked 32 MB case is index-root-cap.test.ts's.
 *
 * The cases and the random histories are split across index-root-generated-1..4.test.ts, so
 * parallel runners can share them. Each file records what it reached (testing/reach-union.ts), and
 * index-root-generated.reach.test.ts asserts the union.
 */
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { heavyTestTimeout } from "../../engine/storage-test-helpers.js";
import type { INDEX_ROOT_REACH, Reach } from "../../testing/reach.js";
import { committedSeeds, mulberry32, seedsFor } from "../../testing/seeds.js";
import type { Durability } from "../access/write-path.js";
import { MinnowDatabaseClient } from "../owner/database-client.js";
import type { SimDisk } from "../storage/sim-disk.js";
import { FastSimDisk, type PreCrashSnapshot } from "../storage/fast-sim-disk.test-support.js";
import { need } from "../write/bytes.js";
import { WritePathImpl } from "../write/engine.js";
import { Harness, powerLossImage } from "../write/test-support.js";
import { StatementImpl } from "../write/transaction.js";
import { publicOwner } from "./public-owner.test.fixture.js";
import { StorageCore } from "./storage-core.js";

/** How many files the campaign is split across. */
const PARTS = 4;
/** The campaign's reach, as this file's part records it. */
let reach: Reach<(typeof INDEX_ROOT_REACH)[number]>;
/** `MINNOW_INDEX_ROOT_STEPS=all`: many more of the storage steps (a soak, not the suite's run). */
const SOAK = process.env.MINNOW_INDEX_ROOT_STEPS === "all";
const MEMTABLE_ROWS = 16;
/** Values of `v`: the keys of `p`, which the tables with a foreign key reference. */
const KEYS = 7;
const NAMES = ["a", "b", "c", "d"];
/** A key past what any index takes (write/index-limits.ts), so no index holds a row with it. */
const LONG = "x".repeat(20_000);

interface TableModel {
  readonly id: number;
  readonly rows: Map<number, readonly [v: number, w: number]>;
  /** Its key is (v, id, z), which serves the foreign key on `v` until `z` is dropped. */
  readonly keyed: boolean;
  z: boolean;
  added: number;
  readonly indexes: Map<string, string>;
}
type Model = Map<string, TableModel>;

const clone = (model: Model): Model =>
  new Map(
    [...model].map(([name, table]) => [
      name,
      { ...table, rows: new Map(table.rows), indexes: new Map(table.indexes) },
    ]),
  );
const content = (model: Model) =>
  [...model]
    .map(([name, table]) => ({
      name,
      rows: [...table.rows]
        .map(([id, [v, w]]) => [id, v, w])
        .sort((x, y) => (x[0] ?? 0) - (y[0] ?? 0)),
      indexes: [...table.indexes.keys()].sort(),
    }))
    .sort((x, y) => (x.name < y.name ? -1 : 1));

async function open(disk: SimDisk, durability: Durability) {
  // Only its transaction writes while a stage publishes, so the root it selects always takes it
  // (write/engine.ts `#publishStaging`): one declined keeps every row in memory until the cap.
  let staging = false;
  const harness = new Harness(durability, "sim", MEMTABLE_ROWS, disk, {
    rootSelectionBoundary: (at, kind) => {
      if (kind !== "stage") return Promise.resolve();
      if (at === "before" && staging) declined += 1;
      staging = at === "before";
      return Promise.resolve();
    },
  });
  const owner = await publicOwner({ core: new StorageCore(undefined, undefined, harness) });
  const db = new MinnowDatabaseClient(owner.client, { ready: Promise.resolve() });
  return { harness, path: owner.core.harness.path, db, close: () => owner.close() };
}
type Store = Awaited<ReturnType<typeof open>>;

/** Stages declined at their root since the test began (counted at the next one's start). */
let declined = 0;
/** Opens since the test began that replayed an index build the root's catalog had already. */
let covered = 0;

/** The user tables of an opened store, as a model, or why it is not one. */
async function stored(store: Store): Promise<ReturnType<typeof content>> {
  const found: ReturnType<typeof content> = [];
  for (const table of store.path.catalog.tables) {
    if (table.name === "p") continue;
    const { name } = table;
    const rows = (await store.db.query(`SELECT id, v, w FROM ${name} ORDER BY id`)).tuples();
    const indexes = table.indexes.map((index) => index.name).filter((x) => x.includes("_ix"));
    found.push({ name, rows: rows as number[][], indexes: indexes.sort() });
  }
  return found.sort((x, y) => (x.name < y.name ? -1 : 1));
}

/** The store's own checks, and every value of `v` and `w` by predicate against `expected`. */
async function agree(store: Store, expected: ReturnType<typeof content>, why: string) {
  for (const { name, rows } of expected)
    for (const [at, column] of ["v", "w"].entries()) {
      const table = store.path.catalog.tableByName(name);
      if (table === undefined) throw new Error(`${why}: no table ${name}`);
      const { indexes, columns } = table;
      const id = columns.find((candidate) => candidate.name === column)?.id;
      // Only what an index leads with can differ from the scan above.
      if (!indexes.some((index) => index.columnIds[0] === id)) continue;
      for (let key = 0; key < KEYS; key += 2) {
        const sql = `SELECT id FROM ${name} WHERE ${column} = ${String(key)} ORDER BY id`;
        const ids = (await store.db.query(sql)).tuples().map((row) => row[0]);
        const wanted = rows.filter((row) => row[at + 1] === key).map((row) => row[0]);
        expect(ids, `${why}: ${sql}`).toEqual(wanted);
      }
    }
  await store.harness.space.audit();
  expect(await store.db.checkIntegrity(), why).toMatchObject({ ok: true, issues: [] });
}

/** Opens `disk`, holds it to one of `allowed`, writes, compacts and opens it again. */
async function survives(
  disk: SimDisk,
  durability: Durability,
  allowed: ReadonlyArray<ReturnType<typeof content>>,
  why: string,
): Promise<void> {
  let store = await open(disk, durability);
  try {
    if (store.path.pendingIndexBuilds > 0) reach.reach("index builds replayed");
    if (store.path.maintenance.coveredBuilds > 0) {
      covered += 1;
      reach.reach("index build replayed under a root whose catalog has it");
    }
    const found = await stored(store);
    expect(allowed, `${why}: rows and indexes`).toContainEqual(found);
    await agree(store, found, why);
    // More writes, to every table in turn: each flush makes a root of what replay left.
    for (const { name, rows } of found) {
      await insert(store.db, store, name, [9_000]);
      rows.push([9_000, 9_000 % KEYS, 9_000 % 5]);
    }
    await store.path.quiesce();
    await store.db.compact();
    expect(await stored(store), `${why}: compacted`).toEqual(found);
    await agree(store, found, `${why}: compacted`);
    await store.close();
    store = await open(disk, durability);
    expect(await stored(store), `${why}: opened again`).toEqual(found);
    await agree(store, found, `${why}: opened again`);
  } catch (error) {
    throw new Error(`${why}: ${String(error)}`, { cause: error });
  } finally {
    await store.close().catch(() => undefined);
  }
}

interface Runner {
  execute(sql: string): Promise<unknown>;
}

/** Rows `ids` of `name`, whose key column `z` may be gone. */
function insert(on: Runner, store: Store, name: string, ids: number[], z?: boolean) {
  const has =
    z ?? store.path.catalog.tableByName(name)?.columns.some((column) => column.name === "z");
  const values = ids.map(
    (id) => `(${String(id)}, ${String(id % KEYS)}, ${String(id % 5)}${has === true ? ", 0" : ""})`,
  );
  return on.execute(
    `INSERT INTO ${name} (id, v, w${has === true ? ", z" : ""}) VALUES ${values.join(", ")}`,
  );
}

/**
 * What rows meet before an index: every second one deleted; the keys of every third moved; moved
 * and moved back; a row deleted and one inserted under a savepoint rolled back; a row whose key no
 * index takes, inserted and deleted.
 */
const CHANGES = ["some", "move", "back", "undone", "long"] as const;
type Change = (typeof CHANGES)[number];
type Step =
  | { readonly op: "insert"; readonly table: string; readonly rows: number }
  | { readonly op: "delete" | "truncate" | "drop" | "add" | "support"; readonly table: string }
  | { readonly op: Change; readonly table: string }
  | { readonly op: "create"; readonly table: string; readonly keyed: boolean }
  | { readonly op: "copy"; readonly table: string; readonly from: string }
  | { readonly op: "index"; readonly table: string; readonly on: string }
  | { readonly op: "unindex"; readonly table: string };
/** The reach of an index logged after each change, on a table its transaction made or truncated. */
const MET = {
  some: "rows deleted before the index in the transaction that made their table",
  move: "keys moved before the index in the transaction that made their table",
  back: "keys moved and moved back before the index in the transaction that made their table",
  undone: "rows changed under a savepoint rolled back before the index",
  long: "a key too long for the index deleted before it",
} as const satisfies Record<Change, (typeof INDEX_ROOT_REACH)[number]>;
type After =
  "none" | "other flush" | "other root" | "compact" | "quiesce" | "reopen" | "power loss";
interface Unit {
  readonly steps: readonly Step[];
  /**
   * `other flush` fills `u`'s memtables; `other root` also waits for the root they make, and
   * loses power there.
   */
  readonly after: After;
  /** Its transaction must have staged rows before it committed. */
  readonly stages?: boolean;
}

/**
 * Runs `units` and checks the store after each; then every image `sample` chose of a power loss
 * at a storage step, each held to what was committed then.
 */
async function history(
  units: readonly Unit[],
  options: {
    readonly durability: Durability;
    readonly pieces: boolean;
    /** Whether to check a power loss at storage step `step` of unit `unit` (`sync`: a flush). */
    readonly sample: (step: number, unit: number, sync: boolean) => boolean;
    /** The most images to check: more sampled steps than that are thinned evenly. */
    readonly most: number;
    readonly label: string;
  },
): Promise<number> {
  const { durability, label } = options;
  if (options.pieces)
    vi.spyOn(WritePathImpl.prototype, "indexBuildBytes", "get").mockReturnValue(512);
  const disk = new FastSimDisk({ seed: 7 });
  let store = await open(disk, durability);
  let model: Model = new Map();
  let nextId = 1;
  let nextName = 1;
  let nextTable = 1;
  /** Every committed model with its LSN: relaxed commits may be lost, newest first. */
  const committed: Array<{ lsn: number; model: ReturnType<typeof content> }> = [];
  let pending: Model | null = null;
  const images: Array<{
    disk: PreCrashSnapshot;
    allowed: Array<ReturnType<typeof content>>;
    why: string;
  }> = [];
  let step = 0;
  let unitAt = -1;
  const take = disk.step.bind(disk);
  disk.step = (state, operation) => {
    if (unitAt >= 0 && options.sample(step++, unitAt, operation === null)) {
      const durable = store.path.durableLsn;
      let floor = 0;
      for (const [k, { lsn }] of committed.entries()) if (lsn <= durable) floor = k;
      images.push({
        disk: disk.snapshotPreCrash(),
        allowed: [
          ...committed.slice(floor).map((entry) => entry.model),
          ...(pending === null ? [] : [content(pending)]),
        ],
        why: `${label}, power lost at step ${String(step - 1)} (unit ${String(unitAt)})`,
      });
    }
    take(state, operation);
  };

  const apply = async (on: Runner, to: Model, unit: Step, seen: Map<string, Set<string>>) => {
    const { op, table: name } = unit;
    const table = to.get(name);
    const before = seen.get(name) ?? new Set<string>();
    seen.set(name, before);
    if (op === "create" || op === "copy") {
      const source = op === "copy" ? to.get(unit.from) : undefined;
      if (table !== undefined || (op === "copy" && source === undefined)) return;
      const keyed = op === "create" && unit.keyed;
      await on.execute(
        op === "copy"
          ? `CREATE TABLE ${name} AS SELECT id, v, w, s FROM ${unit.from}`
          : `CREATE TABLE ${name} (id INT${keyed ? "" : " PRIMARY KEY"}, v INT${keyed ? " REFERENCES p (k)" : ""}, w INT, s TEXT${keyed ? ", z INT, PRIMARY KEY (v, id, z)" : ""})`,
      );
      to.set(name, {
        id: nextTable++,
        rows: new Map(source?.rows),
        keyed,
        z: keyed,
        added: 0,
        indexes: new Map(),
      });
      // What the transaction did to a table of this name before is not this one's history.
      const again = before.has("drop");
      before.clear();
      if (again) before.add("recreate");
      before.add("create");
      if (op === "copy") before.add("copy");
      return;
    }
    if (table === undefined) return;
    const indexed = () => {
      reach.reach("index logged");
      if (before.has("truncate")) reach.reach("indexed after its TRUNCATE in one transaction");
      if (before.has("create")) reach.reach("indexed in the transaction that made it");
      if (before.has("recreate")) reach.reach("indexed under a dropped table's name");
      if (before.has("delete")) reach.reach("indexed after all its rows were deleted");
      if (before.has("index")) reach.reach("several indexes in one transaction");
      if (before.has("create") || before.has("truncate"))
        for (const change of CHANGES) if (before.has(change)) reach.reach(MET[change]);
      if (before.has("copy"))
        reach.reach("indexed in the CREATE TABLE AS transaction that made it");
      before.add("index");
    };
    const { rows: held } = table;
    switch (op) {
      case "insert": {
        const ids = Array.from({ length: unit.rows }, () => nextId++);
        await insert(on, store, name, ids, table.z);
        for (const id of ids) table.rows.set(id, [id % KEYS, id % 5]);
        break;
      }
      case "delete":
        await on.execute(`DELETE FROM ${name}`);
        table.rows.clear();
        break;
      case "some":
        await on.execute(`DELETE FROM ${name} WHERE id % 2 = 0`);
        if (![...held.keys()].some((id) => id % 2 === 0)) return;
        for (const id of [...held.keys()]) if (id % 2 === 0) held.delete(id);
        break;
      case "move":
      case "back": {
        const moved = [...held].filter(([id]) => id % 3 === 0);
        await on.execute(`UPDATE ${name} SET v = (v + 3) % ${String(KEYS)} WHERE id % 3 = 0`);
        if (op === "back")
          await on.execute(`UPDATE ${name} SET v = (v + 4) % ${String(KEYS)} WHERE id % 3 = 0`);
        else for (const [id, [v, w]] of moved) held.set(id, [(v + 3) % KEYS, w]);
        if (moved.length === 0) return;
        break;
      }
      case "undone":
        await on.execute("SAVEPOINT s");
        await on.execute(`DELETE FROM ${name} WHERE id % 2 = 1`);
        await insert(on, store, name, [nextId++], table.z);
        await on.execute("ROLLBACK TO SAVEPOINT s");
        break;
      case "long": {
        // A valid index on `s` could not take the key: it would be marked invalid, by design.
        if ([...table.indexes.values()].includes("s")) return;
        const id = nextId++;
        await on.execute(
          `INSERT INTO ${name} (id, v, w, s${table.z ? ", z" : ""}) VALUES (${String(id)}, 0, 0, '${LONG}'${table.z ? ", 0" : ""})`,
        );
        await on.execute(`DELETE FROM ${name} WHERE id = ${String(id)}`);
        break;
      }
      case "truncate":
        await on.execute(`TRUNCATE ${name}`);
        table.rows.clear();
        if (before.has("index")) reach.reach("truncated after its index in one transaction");
        for (const change of CHANGES) before.delete(change);
        break;
      case "drop":
        await on.execute(`DROP TABLE ${name}`);
        to.delete(name);
        break;
      case "add":
        await on.execute(`ALTER TABLE ${name} ADD COLUMN e${String(++table.added)} INT`);
        break;
      case "support":
        if (!table.z) return;
        indexed();
        await on.execute(`ALTER TABLE ${name} DROP COLUMN z`);
        table.z = false;
        reach.reach("support index rebuilt by ALTER TABLE");
        break;
      case "index": {
        indexed();
        const index = `${name}_ix${String(nextName++)}`;
        const unique = unit.on === "id" ? "UNIQUE " : "";
        await on.execute(`CREATE ${unique}INDEX ${index} ON ${name} (${unit.on})`);
        table.indexes.set(index, unit.on);
        break;
      }
      case "unindex": {
        const index = [...table.indexes.keys()].at(-1);
        if (index === undefined) return;
        await on.execute(`DROP INDEX ${index}`);
        table.indexes.delete(index);
        if (before.has("index")) reach.reach("index dropped in the transaction that made it");
        break;
      }
    }
    before.add(op);
  };

  try {
    await store.db.execute("CREATE TABLE p (k INT PRIMARY KEY)");
    await store.db.execute(
      `INSERT INTO p VALUES ${Array.from({ length: KEYS }, (_, k) => `(${String(k)})`).join(", ")}`,
    );
    // `u` flushes on its own, at a root another table's build holds back.
    for (const name of [...NAMES, "u"]) {
      const work: Step = { op: "create", table: name, keyed: name === "c" };
      await apply(store.db, model, work, new Map());
    }
    await store.path.flush();
    committed.push({ lsn: store.path.appliedLsn, model: content(model) });
    for (const [at, unit] of units.entries()) {
      unitAt = at;
      const builds = store.path.pendingIndexBuilds;
      if (builds > 0 && unit.steps.some(({ op }) => op === "truncate"))
        reach.reach("truncated while a build is pending");
      if (builds > 0 && unit.steps.some(({ op }) => op === "unindex"))
        reach.reach("index dropped while a build is pending");
      const next = clone(model);
      const { publications } = store.path;
      const { stages } = store.path.maintenance;
      // Tables whose durable root is empty and lacks an index the table has.
      const lacking = store.path.state().root.tables.filter((root) => {
        const has = new Set([root.keyIndex, ...root.secondaryIndexes].map((x) => x?.indexId));
        const def = store.path.catalog.table(root.tableId);
        return root.groupCount === 0 && def?.indexes.some((index) => !has.has(index.id)) === true;
      });
      const named = new Set(store.path.state().root.tables.map((table) => table.tableId));
      const unnamed = unit.steps.some(
        ({ op, table }) =>
          op === "drop" &&
          (model.get(table)?.rows.size ?? 0) > 0 &&
          !named.has(store.path.catalog.tableByName(table)?.id ?? 0),
      );
      const seen = new Map<string, Set<string>>();
      const settle = () => {
        model = next;
        pending = null;
        committed.push({ lsn: store.path.appliedLsn, model: content(model) });
      };
      // (`pending` is what a commit in flight leaves: known once the statements ran.)
      await store.db.transaction(async (tx) => {
        for (const work of unit.steps) await apply(tx, next, work, seen);
        pending = next;
      });
      settle();
      const staged = store.path.maintenance.stages - stages;
      expect(declined, `${label}: stages declined by unit ${String(at)}`).toBe(0);
      if (unit.stages === true)
        expect(staged, `${label}: rows staged by unit ${String(at)}`).toBeGreaterThan(0);
      if (
        staged > 0 &&
        lacking.some((root) =>
          unit.steps.some(
            ({ op, table }) =>
              op === "insert" && store.path.catalog.tableByName(table)?.id === root.tableId,
          ),
        )
      )
        reach.reach("rows staged for an empty table whose root lacks its index");
      const held = store.path.pendingIndexBuilds > 0;
      const other = unit.after === "other flush" || unit.after === "other root";
      if (other) {
        const flushed = clone(model);
        const rows: Step = { op: "insert", table: "u", rows: 3 * MEMTABLE_ROWS };
        pending = flushed;
        // The rows are fixed before the statement runs, so an image within it knows them.
        const from = nextId;
        for (let id = from; id < from + rows.rows; id++)
          flushed.get("u")?.rows.set(id, [id % KEYS, id % 5]);
        await apply(store.db, clone(model), rows, new Map());
        model = flushed;
        pending = null;
        committed.push({ lsn: store.path.appliedLsn, model: content(model) });
      }
      if (unit.after === "other root")
        await expect
          .poll(() => store.path.publications, { timeout: 20_000 })
          .toBeGreaterThan(publications);
      if (unit.after === "quiesce" || other) await store.path.quiesce();
      if (held && store.path.pendingIndexBuilds > 0 && store.path.publications > publications)
        reach.reach("root published below a pending build");
      if (builds > 0 && unnamed && store.path.publications > publications)
        reach.reach("root published below the DROP of a table no root had");
      if (unit.after === "compact") await store.db.compact();
      if (unit.after === "reopen") {
        await store.close();
        store = await open(disk, durability);
        if (store.path.pendingIndexBuilds > 0) reach.reach("index builds replayed");
        if (store.path.maintenance.coveredBuilds > 0) {
          covered += 1;
          reach.reach("index build replayed after a close under a root whose catalog has it");
          if (options.pieces) reach.reach("covered index build replayed as sorted pieces");
        }
        if (options.pieces && store.path.pendingIndexBuilds > 1)
          reach.reach("several builds in sorted pieces replayed");
        const twice = NAMES.filter(
          (name) => unit.steps.filter(({ op, table }) => op === "index" && table === name)[1],
        );
        if (options.pieces && twice.length > 1 && store.path.pendingIndexBuilds >= 4)
          reach.reach("several tables' builds in sorted pieces replayed");
      }
      // (Quiesced, relaxed commits are durable too.)
      if (unit.after === "other root" || (unit.after === "power loss" && durability === "strict")) {
        reach.reach("power lost after the commit");
        await survives(
          powerLossImage(disk),
          durability,
          [content(model)],
          `${label}, power lost after unit ${String(at)}`,
        );
      }
      const after = `${label}, after unit ${String(at)}`;
      expect(await stored(store), after).toEqual(content(model));
      // (Before a write or a merge can hide what the open left.)
      if (unit.after === "reopen") await agree(store, content(model), after);
    }
    await store.db.compact();
    await agree(store, content(model), `${label}, at the end`);
    unitAt = -1;
  } catch (error) {
    throw new Error(`${label}: ${String(error)}\n${JSON.stringify(units)}`, { cause: error });
  } finally {
    unitAt = -1;
    await store.close().catch(() => undefined);
  }
  if (images.length > 0) reach.reach("power lost at a storage step");
  const checked = Math.min(images.length, SOAK ? Infinity : options.most);
  for (let k = 0; k < checked; k++) {
    const image = need(images[Math.floor((k * images.length) / checked)]);
    try {
      const crashed = FastSimDisk.crashedFrom(image.disk, k + 1);
      await survives(crashed, durability, image.allowed, image.why);
    } catch (error) {
      const at = `${image.why}: ${String(error)}`;
      throw new Error(`${at}\n${JSON.stringify(units)}`, { cause: error });
    }
  }
  return checked;
}

const index = (table: string, on = "v"): Step => ({ op: "index", table, on });
const rows = (table: string, count: number): Step => ({ op: "insert", table, rows: count });
/** Statements enough that all but the last memtables stage before the commit. */
const many = (table: string): Step[] => Array.from({ length: 4 }, () => rows(table, 20));
const on = (
  op: "delete" | "truncate" | "drop" | "support" | "unindex" | Change,
  table: string,
): Step => ({
  op,
  table,
});
/** `b` has rows no flush took, so an index on it holds the root below its transaction. */
const HOLD: Unit = { steps: [rows("b", 6)], after: "none" };

/** Each way the indexed table `a` has no root, or an empty one, when its index is logged. */
const EMPTIED: Record<string, readonly Unit[]> = {
  "truncated in the index's transaction": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [on("truncate", "a"), index("a"), index("b")], after: "other root" },
  ],
  "truncated after its index, both held": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [index("a"), index("b")], after: "none" },
    { steps: [on("truncate", "a")], after: "other root" },
  ],
  "truncated after its index in one transaction": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [index("a"), on("truncate", "a"), index("b")], after: "other root" },
  ],
  "truncated, indexed, then truncated again": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [on("truncate", "a"), index("a"), index("b")], after: "none" },
    { steps: [rows("a", 3), on("truncate", "a"), index("a", "w")], after: "other root" },
  ],
  "all rows deleted": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [on("delete", "a"), index("a"), index("b")], after: "other root" },
  ],
  "never written": [HOLD, { steps: [index("a"), index("b")], after: "other root" }],
  "made in the index's transaction": [
    { steps: [on("drop", "a")], after: "none" },
    HOLD,
    {
      steps: [{ op: "create", table: "a", keyed: false }, index("a"), index("b")],
      after: "other root",
    },
  ],
  "made again under its name": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    {
      steps: [
        on("drop", "a"),
        { op: "create", table: "a", keyed: false },
        rows("a", 2),
        index("a"),
        index("b"),
      ],
      after: "other root",
    },
  ],
  "its index dropped again": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [on("truncate", "a"), index("a"), index("b")], after: "none" },
    { steps: [on("unindex", "a"), index("a", "w")], after: "other root" },
  ],
  "dropped after its index": [
    { steps: [rows("a", 5)], after: "compact" },
    HOLD,
    { steps: [index("a"), index("b")], after: "none" },
    { steps: [on("drop", "a")], after: "other root" },
  ],
  // (`a`'s rows, their DELETE and its DROP are all in the log above the first root, its rows in
  // commits of their own below the one that root's LSN is.)
  "dropped before any root had it": [
    { steps: [rows("a", 5)], after: "none" },
    { steps: [rows("a", 3)], after: "none" },
    HOLD,
    { steps: [index("b"), on("delete", "a")], after: "none" },
    { steps: [on("drop", "a")], after: "other root" },
  ],
  "truncated, its support index rebuilt": [
    { steps: [rows("c", 5)], after: "compact" },
    HOLD,
    { steps: [on("truncate", "c"), on("support", "c"), index("b")], after: "other root" },
  ],
};

/**
 * A table made or emptied by the transaction that indexes it holds no root back, so the root `u`'s
 * flush makes has the index in its catalog while the table's rows are only in the log: replay
 * meets what the transaction did to them before the index under a catalog that has it.
 */
const FRESH: Unit = { steps: [on("drop", "a"), on("drop", "c")], after: "compact" };
const make = (table: string, keyed = false): Step => ({ op: "create", table, keyed });
const COVERED: Record<
  string,
  {
    readonly units: readonly Unit[];
    readonly pieces?: true;
    /**
     * The commit's own flushes make both roots, `u`'s and the table's, in either order: power is
     * lost between them, but only some runs have the table's last.
     */
    readonly either?: true;
  }
> = {
  "rows deleted": {
    units: [
      FRESH,
      { steps: [make("a"), rows("a", 5), on("some", "a"), index("a")], after: "none" },
    ],
  },
  "every row deleted": {
    units: [
      FRESH,
      { steps: [make("a"), rows("a", 5), on("delete", "a"), index("a")], after: "none" },
    ],
  },
  "keys moved": {
    units: [
      FRESH,
      { steps: [make("a"), rows("a", 7), on("move", "a"), index("a", "w, v")], after: "none" },
    ],
  },
  "keys moved and moved back, a unique index": {
    units: [
      FRESH,
      {
        steps: [make("a"), rows("a", 7), on("back", "a"), index("a", "id"), index("a")],
        after: "none",
      },
    ],
  },
  "a savepoint rolled back": {
    units: [
      FRESH,
      {
        steps: [make("a"), rows("a", 5), on("undone", "a"), on("some", "a"), index("a")],
        after: "none",
      },
    ],
  },
  "a key too long deleted": {
    units: [
      FRESH,
      { steps: [make("a"), rows("a", 3), on("long", "a"), index("a", "s")], after: "none" },
    ],
  },
  "truncated in its transaction": {
    units: [
      FRESH,
      {
        steps: [
          make("a"),
          rows("a", 3),
          index("a", "w"),
          on("truncate", "a"),
          rows("a", 5),
          on("some", "a"),
          index("a"),
        ],
        after: "none",
      },
    ],
  },
  // Replayed under a root below it, whose own replay then holds no root back.
  "truncated, opened again before its root": {
    units: [
      { steps: [rows("a", 5)], after: "compact" },
      {
        steps: [on("truncate", "a"), rows("a", 5), on("some", "a"), index("a")],
        after: "reopen",
      },
    ],
  },
  "made by CREATE TABLE AS": {
    units: [
      { steps: [rows("b", 5), on("drop", "a")], after: "compact" },
      {
        steps: [{ op: "copy", table: "a", from: "b" }, on("some", "a"), index("a")],
        after: "none",
      },
    ],
  },
  // The ALTER freezes the rows before it, so the commit's own flushes take them.
  "its support index rebuilt": {
    either: true,
    units: [
      FRESH,
      {
        steps: [
          make("c", true),
          rows("c", 5),
          on("some", "c"),
          on("support", "c"),
          rows("u", 16),
          rows("u", 1),
        ],
        after: "none",
      },
    ],
  },
  "indexed again between changes": {
    units: [
      FRESH,
      {
        steps: [
          make("a"),
          rows("a", 6),
          on("some", "a"),
          index("a"),
          on("move", "a"),
          index("a", "w"),
          rows("a", 4),
          on("unindex", "a"),
          on("some", "a"),
          index("a", "w, v"),
        ],
        after: "none",
      },
    ],
  },
  "a build in sorted pieces": {
    pieces: true,
    units: [
      FRESH,
      {
        steps: [make("a"), rows("a", 15), on("some", "a"), index("a"), index("a", "w")],
        after: "none",
      },
    ],
  },
  // Its rows and their DELETE are commits of their own, replayed under the root `b`'s build holds
  // between the index and the DROP.
  "a key too long deleted, its table dropped above the root": {
    units: [
      FRESH,
      { steps: [make("a")], after: "none" },
      { steps: [rows("a", 2), on("long", "a")], after: "none" },
      { steps: [index("a", "s")], after: "none" },
      HOLD,
      { steps: [index("b")], after: "none" },
      { steps: [on("drop", "a")], after: "none" },
    ],
  },
};

const logs = (unit: Unit): boolean => unit.steps.some(({ op }) => op === "index");

/** Every written case; each part runs every fourth of them. */
const CASES: Array<{ readonly name: string; readonly run: () => Promise<void> }> = [];
const test = (name: string, run: () => Promise<void>) => void CASES.push({ name, run });

{
  for (const [name, units] of Object.entries(EMPTIED))
    for (const durability of ["strict", "relaxed"] as const)
      test(`an index on an empty table, ${name} (${durability}): power lost from its log to its roots`, async () => {
        reach.beginHistory();
        // The second replays the build at an open, before anything flushes past it.
        const cases = [
          units,
          [...units.slice(0, -1), { ...need(units.at(-1)), after: "reopen" as const }],
        ];
        // An open replays the log alike under either durability.
        if (durability === "relaxed" && !SOAK) cases.pop();
        for (const [k, listed] of cases.entries()) {
          const taken = await history(
            [...listed, { steps: [rows("a", 2), rows("c", 2)], after: "other flush" }],
            {
              durability,
              pieces: false,
              // From the units that log the indexes on. Between two syncs only which unsynced
              // writes survive differs, so fewer of those steps are taken.
              sample: (step, unit, sync) =>
                unit >= units.findIndex(logs) && (sync || step % (SOAK ? 9 : 31) === 0),
              most: 10,
              label: `${name} #${String(k)}`,
            },
          );
          expect(taken).toBeGreaterThanOrEqual(10);
        }
      });
}

for (const [name, { units, pieces, either }] of Object.entries(COVERED))
  for (const durability of ["strict", "relaxed"] as const)
    test(`${name} before the index of the transaction (${durability}): its root made, closed or power lost`, async () => {
      reach.beginHistory();
      const taken = await history(
        [
          ...units,
          // The root of `u`'s flush claims the transaction, whose table no flush took.
          { steps: [rows("d", 1)], after: "other root" },
          { steps: [rows("d", 1)], after: "reopen" },
          { steps: [rows("a", 2), rows("c", 2)], after: "other flush" },
        ],
        {
          durability,
          pieces: pieces === true,
          sample: (step, unit, sync) =>
            unit >= units.length - (either === true ? 1 : 0) && (sync || step % 31 === 0),
          most: either === true ? 12 : 6,
          label: name,
        },
      );
      expect(taken).toBeGreaterThan(5);
      if (either !== true)
        expect(covered, "opens that replayed the build under its own catalog").toBeGreaterThan(0);
    });

// The rule the replay above must not loosen (testing/long-key-limits.test.ts): a row that is there
// with a key its index cannot take has a logged invalidation. The writer's is suppressed here.
for (const order of ["before", "after"] as const)
  test(`refuses a log whose root has an index with no invalidation, its key too long made ${order} it`, async () => {
    reach.beginHistory();
    const disk = new FastSimDisk({ seed: 7 });
    const store = await open(disk, "strict");
    const fault = vi
      .spyOn(StatementImpl.prototype, "invalidateIndexes")
      .mockImplementation(() => undefined);
    try {
      await store.db.execute("CREATE TABLE u (id INT PRIMARY KEY)");
      await store.db.transaction(async (tx) => {
        await tx.execute("CREATE TABLE a (id INT PRIMARY KEY, s TEXT)");
        const long = `INSERT INTO a VALUES (1, '${LONG}')`;
        if (order === "before") await tx.execute(long);
        await tx.execute("CREATE INDEX a_ix ON a (s)");
        if (order === "after") await tx.execute(long);
      });
      for (const from of [1, 100])
        await store.db.execute(
          `INSERT INTO u SELECT g FROM generate_series(${String(from)}, ${String(from + MEMTABLE_ROWS)}) x(g)`,
        );
      await store.path.quiesce();
      const { globalLsn, tables } = store.path.state().root;
      const at = tables.find(({ tableId }) => store.path.catalog.table(tableId)?.name === "a");
      expect(need(at).flushedThroughLsn, "the root has the index, not its rows").toBeLessThan(
        globalLsn,
      );
    } finally {
      fault.mockRestore();
      await store.close();
    }
    await expect(open(disk, "strict")).rejects.toThrow(
      "Oversized index key lacks a logged invalidation or build",
    );
  });

test("two indexes of one table, replayed as sorted pieces: power lost between their roots", async () => {
  reach.beginHistory();
  reach.reach("builds in sorted pieces");
  const units: Unit[] = [
    { steps: [rows("b", 2)], after: "compact" },
    { steps: [rows("b", 3)], after: "none" },
    { steps: [index("b", "w"), index("b", "v")], after: "reopen" },
  ];
  // What is due once the open ends is flushed beside the next statement.
  const taken = await history([...units, { steps: [rows("a", 2)], after: "none" }], {
    durability: "strict",
    pieces: true,
    sample: (step, unit, sync) => unit === units.length && (sync || step % 7 === 0),
    most: 15,
    label: "replayed pieces",
  });
  expect(taken).toBe(SOAK ? taken : 15);
});

test("two tables with two indexes each, replayed as sorted pieces: power lost between their roots", async () => {
  reach.beginHistory();
  const units: Unit[] = [
    { steps: [rows("a", 20), rows("b", 20)], after: "compact" },
    { steps: [rows("a", 3), rows("b", 3)], after: "none" },
    { steps: [index("a"), index("b"), index("a", "w"), index("b", "w")], after: "reopen" },
  ];
  // Each table's builds hold back the root of the other's flush.
  const taken = await history([...units, { steps: [rows("a", 1)], after: "other flush" }], {
    durability: "strict",
    pieces: true,
    sample: (step, unit, sync) => unit === units.length && (sync || step % 7 === 0),
    most: 24,
    label: "two tables' pieces",
  });
  expect(taken).toBe(SOAK ? taken : 24);
});

/** Indexes dropped in the transaction whose staged rows took their entries. */
const TEMPORARY: Record<string, readonly Step[]> = {
  // Three memtables of rows: the first two are staged before the commit.
  "dropped after the last rows": [index("b", "w"), rows("b", 37), on("unindex", "b")],
  // The first memtable has entries of both, the second of one, and the last staged of neither.
  "dropped between rows": [
    index("b", "w"),
    index("b"),
    rows("b", 20),
    on("unindex", "b"),
    rows("b", 20),
    on("unindex", "b"),
    ...many("b"),
  ],
};
for (const [name, steps] of Object.entries(TEMPORARY))
  test(`an index ${name} of the transaction that made it: power lost beside its stage`, async () => {
    reach.beginHistory();
    const units: Unit[] = [{ steps: [...steps, index("d")], after: "none", stages: true }, HOLD];
    const taken = await history(units, {
      durability: "strict",
      pieces: false,
      sample: (_step, _unit, sync) => sync,
      most: 20,
      label: name,
    });
    expect(taken).toBeGreaterThan(5);
  });

/** `a` is empty, and the root has not the indexes the catalog of its stage's root has. */
const STAGED: Record<string, readonly Unit[]> = {
  "truncated after its index": [
    { steps: [rows("a", 20)], after: "compact" },
    HOLD,
    { steps: [index("a"), index("b")], after: "none" },
    { steps: [on("truncate", "a")], after: "other root" },
    { steps: [on("drop", "b")], after: "none" },
  ],
  // Its older index keeps runs of entries and tombstones for rows no group has any more.
  "all rows deleted": [
    { steps: [index("a", "w"), rows("a", 20)], after: "compact" },
    { steps: [on("delete", "a")], after: "compact" },
    HOLD,
    { steps: [index("a"), index("b")], after: "other root" },
    { steps: [on("drop", "b")], after: "none" },
  ],
  // The root the stage makes claims an LSN below the index: its catalog lacks it too.
  "indexed after the build that holds the root": [
    { steps: [rows("a", 20), on("truncate", "a")], after: "compact" },
    HOLD,
    { steps: [index("b")], after: "other root" },
    { steps: [index("a")], after: "none" },
  ],
  // `c`'s build holds the root between `a`'s index and its DROP: that root still has the index.
  "its index dropped above the root": [
    { steps: [rows("a", 20)], after: "compact" },
    HOLD,
    { steps: [index("a"), index("b")], after: "none" },
    { steps: [on("truncate", "a")], after: "other root" },
    { steps: [rows("c", 3)], after: "none" },
    { steps: [index("c")], after: "none" },
    { steps: [on("unindex", "a")], after: "none" },
    { steps: [on("drop", "b")], after: "none" },
  ],
  "in no root, its index dropped above the root": [
    { steps: [on("drop", "a")], after: "compact" },
    HOLD,
    { steps: [{ op: "create", table: "a", keyed: false }], after: "none" },
    { steps: [index("a")], after: "none" },
    { steps: [rows("a", 3), on("truncate", "a")], after: "none" },
    { steps: [index("b")], after: "none" },
    { steps: [on("unindex", "a")], after: "none" },
  ],
};
for (const [name, units] of Object.entries(STAGED))
  for (const durability of ["strict", "relaxed"] as const)
    test(`stages rows of a table ${name} (${durability}): power lost beside it`, async () => {
      reach.beginHistory();
      const large: Unit = { steps: many("a"), after: "none", stages: true };
      const last: Unit = { steps: [rows("a", 2)], after: "other flush" };
      const taken = await history([...units, large, last], {
        durability,
        pieces: false,
        sample: (step, unit, sync) => unit >= units.length && (sync || step % 7 === 0),
        most: 20,
        label: name,
      });
      expect(taken).toBeGreaterThan(10);
    });

const SEEDS = [0x1007, 0x1008, 0x1009, 0x100a];
const randomHistories = (seed: number) => {
  it(`keeps every index through random DDL and power loss (seed ${String(seed)})`, async () => {
    const random = mulberry32(seed);
    const pick = <T>(list: readonly T[]): T => list[Math.floor(random() * list.length)] as T;
    const some = () => 1 + Math.floor(random() * (random() < 0.2 ? 40 : 6));
    for (let k = 0; k < 24; k++) {
      reach.beginHistory();
      const pieces = random() < 0.4;
      if (pieces) reach.reach("builds in sorted pieces");
      const durability = random() < 0.7 ? "strict" : "relaxed";
      const units: Unit[] = [];
      for (let u = 0; u < 7; u++) {
        const steps: Step[] = [];
        const count = 1 + Math.floor(random() * 5);
        for (let s = 0; s < count; s++) {
          const table = pick(NAMES);
          const at = random();
          if (at < 0.06) for (const step of many(table)) steps.push(step);
          else if (at < 0.22) steps.push(rows(table, some()));
          else if (at < 0.38) steps.push(on("truncate", table));
          else if (at < 0.46) steps.push(on("delete", table));
          else if (at < 0.54) steps.push(on("drop", table));
          else if (at < 0.62) steps.push({ op: "create", table, keyed: random() < 0.3 });
          else if (at < 0.7) steps.push(on("unindex", table));
          else if (at < 0.74) steps.push({ op: "add", table });
          else if (at < 0.78) steps.push(on("support", table));
          else if (at < 0.84) steps.push(on(pick(CHANGES), table));
          else steps.push(index(table, pick(["v", "w", "w, v"])));
          // Emptied, then indexed: what the campaign is about.
          const last = need(steps.at(-1));
          if (["truncate", "delete", "drop", "create"].includes(last.op) && random() < 0.6) {
            if (last.op === "drop")
              steps.push(
                random() < 0.2
                  ? { op: "copy", table, from: pick(NAMES) }
                  : { op: "create", table, keyed: random() < 0.3 },
              );
            // Its rows, and what they meet before the index.
            if (random() < 0.6) {
              steps.push(rows(table, some()));
              for (let more = random(); more < 0.7; more += 0.3)
                steps.push(on(pick(CHANGES), table));
            }
            steps.push(index(table, pick(["v", "w", "id", "s"])));
          }
        }
        // A table with unflushed rows, indexed too: its build holds the root.
        if (random() < 0.5) {
          const table = pick(NAMES);
          units.push({ steps: [rows(table, 1 + Math.floor(random() * 6))], after: "none" });
          steps.push(index(table, pick(["v", "w"])));
        }
        units.push({
          steps,
          after: pick([
            "none",
            "none",
            "other flush",
            "other flush",
            "compact",
            "quiesce",
            "reopen",
            "power loss",
          ]),
        });
      }
      const every = (SOAK ? 11 : 60) + Math.floor(random() * 30);
      await history(units, {
        durability,
        pieces,
        sample: (step) => step % every === every - 1,
        most: 4,
        label: `seed ${String(seed)} history ${String(k)}`,
      });
      vi.restoreAllMocks();
    }
  });
};

/** Part `part` of the campaign: its cases and its seeds, recorded in `recorded`. */
export function indexRootPart(part: number, recorded: typeof reach): void {
  reach = recorded;
  vi.setConfig({ testTimeout: heavyTestTimeout(300_000) });
  beforeEach(() => {
    declined = 0;
    covered = 0;
  });
  afterEach(() => {
    vi.restoreAllMocks();
  });
  const mine = (at: number) => at % PARTS === part - 1;
  for (const [at, { name, run }] of CASES.entries()) if (mine(at)) it(name, run);
  const committed = committedSeeds("next-index-root", SEEDS);
  for (const seed of seedsFor("next-index-root", SEEDS))
    // A seed that is not a committed one (a soak's) runs in the first part.
    if (mine(Math.max(0, committed.indexOf(seed)))) randomHistories(seed);
}
