/**
 * The exhaustive crash sweep's scenarios and checks (review B3-p2a-1), shared by
 * crash-sweep.test.ts and crash-sweep-merges.test.ts. The sweep is split across two files only so
 * parallel test runners can start its longest case beside the others; every case, step, and check
 * is the one the single file ran.
 *
 * `MINNOW_CRASH_STEP=n` starts each sweep at step n (to replay a failure first).
 */
import { expect } from "vitest";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { SimDisk } from "../storage/sim-disk.js";
import { FastSimDisk } from "../storage/fast-sim-disk.test-support.js";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  type Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  stored,
  tableInput,
} from "./test-support.js";

export const FREE = { allocate: () => true, free: () => undefined };
export const MEMTABLE_ROWS = 32;

type Expect = Map<number, number | "deleted">;

export interface Outcome {
  readonly acked: Expect;
  /** Ids an interrupted operation touched: either state is allowed. */
  readonly uncertain: Map<number, Array<number | "deleted" | "absent">>;
  /** Ids one transaction inserted: after any crash, all of them or none (atomic commit). */
  readonly atomic?: number[][];
  /**
   * One transaction that removes `before` and adds `after` (an insert-truncate-insert commit):
   * after any crash exactly one side holds, all of `before` and none of `after`, or the reverse.
   * Two independent atomic groups would also accept both sides, or neither (#88 review).
   */
  readonly replacements?: Array<{ readonly before: number[]; readonly after: number[] }>;
  /** Indexes whose creation was acknowledged: each is there after any crash. */
  readonly indexes?: string[];
}

let probeScratchBusy = false;
const probeScratch = {
  probes: new Int32Array(4096),
  locators: new Float64Array(4096),
  count: 0,
};

export async function probe(
  path: WritePathImpl,
  t: number,
  indexId: number,
  keys: number[],
): Promise<number[]> {
  const view = path.pin();
  const useScratch = !probeScratchBusy;
  if (useScratch) probeScratchBusy = true;
  const out = useScratch
    ? probeScratch
    : { probes: new Int32Array(4096), locators: new Float64Array(4096), count: 0 };
  out.count = 0;
  try {
    const encoded = new KeyBatch(FREE);
    encodeKeyBatch(
      "equality",
      [{ vector: ints(keys), direction: "asc", nulls: "first" }],
      { length: keys.length, selection: null },
      encoded,
    );
    await view.index(t, indexId).probe(encoded, out);
    encoded.close();
    return Array.from(out.locators.subarray(0, out.count));
  } finally {
    if (useScratch) probeScratchBusy = false;
    view.release();
  }
}

async function probePerKeyCounts(
  path: WritePathImpl,
  t: number,
  indexId: number,
  keys: number[],
): Promise<Int32Array> {
  const view = path.pin();
  const useScratch = !probeScratchBusy;
  if (useScratch) probeScratchBusy = true;
  const out = useScratch
    ? probeScratch
    : { probes: new Int32Array(4096), locators: new Float64Array(4096), count: 0 };
  out.count = 0;
  try {
    const encoded = new KeyBatch(FREE);
    encodeKeyBatch(
      "equality",
      [{ vector: ints(keys), direction: "asc", nulls: "first" }],
      { length: keys.length, selection: null },
      encoded,
    );
    await view.index(t, indexId).probe(encoded, out);
    encoded.close();
    const counts = new Int32Array(keys.length);
    for (let i = 0; i < out.count; i++) {
      const k = out.probes[i] ?? -1;
      if (k >= 0 && k < counts.length) counts[k] = (counts[k] ?? 0) + 1;
    }
    return counts;
  } finally {
    if (useScratch) probeScratchBusy = false;
    view.release();
  }
}

/** Runs the scenario until it finishes or the disk crashes; records what was acknowledged. */
export async function scenario(harness: Harness, outcome: Outcome): Promise<void> {
  let path = await harness.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  const step = async (
    ids: number[],
    states: Array<number | "deleted">,
    work: (path: WritePathImpl) => Promise<unknown>,
  ) => {
    ids.forEach((id, k) => {
      const before = outcome.acked.get(id);
      outcome.uncertain.set(id, [before ?? "absent", states[k] ?? "absent"]);
    });
    await work(path);
    ids.forEach((id, k) => {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, states[k] ?? "deleted");
    });
  };
  const insert = (ids: number[]) =>
    step(
      ids,
      ids.map((id) => id * 10),
      (p) =>
        autocommit(p, (s) =>
          s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 10))), null),
        ),
    );
  for (let k = 0; k < 4; k++) await insert(Array.from({ length: 12 }, (_, j) => k * 12 + j));
  const v = path.catalog.table(t)?.columns[1]?.id ?? 0;
  await autocommit(path, (s) =>
    s.changeCatalog({
      kind: "createIndex",
      index: { tableId: t, name: "v_idx", columnIds: [v], unique: false, role: "secondary" },
    }),
  );
  const primary = path.catalog.table(t)?.primaryKey ?? 0;
  const doomed = [3, 20, 40];
  const located = await probe(path, t, primary, doomed);
  await step(doomed, ["deleted", "deleted", "deleted"], (p) =>
    autocommit(p, (s) => s.table(t).delete(batch(locators(located, t)), null)),
  );
  const [five] = await probe(path, t, primary, [5]);
  await step([5], [555], (p) =>
    autocommit(p, (s) =>
      s.table(t, { assigned: [v] }).update(batch(locators([five ?? 0], t), ints([555])), null),
    ),
  );
  for (let k = 4; k < 7; k++) await insert(Array.from({ length: 12 }, (_, j) => k * 12 + j));
  await path.quiesce();
  path = await harness.reopen();
  await insert([1000, 1001]);
  await path.quiesce();
  await harness.close();
}

/**
 * Large transactions (format/replay.ts "Large transactions"): committed rows, then a transaction
 * of many calls over small memtables that stages, deletes one of its staged rows, rolls back to a
 * savepoint and commits; then one that stages and rolls back; then a reopen and more rows. A crash
 * at any step keeps or loses each transaction whole.
 */
export async function stagedScenario(harness: Harness, outcome: Outcome): Promise<void> {
  let path = await harness.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  const v = path.catalog.table(t)?.columns[1]?.id ?? 0;
  await autocommit(path, (s) =>
    s.changeCatalog({
      kind: "createIndex",
      index: { tableId: t, name: "v_idx", columnIds: [v], unique: false, role: "secondary" },
    }),
  );
  const commit = async (ids: number[]) => {
    for (const id of ids) outcome.uncertain.set(id, ["absent", id * 10]);
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 10))), null),
    );
    for (const id of ids) {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, id * 10);
    }
  };
  await commit(Array.from({ length: 12 }, (_, k) => k));
  // The large transaction: 6 calls of 8 rows stage; a savepoint drops the last 2 calls.
  const tx = await path.begin();
  const kept: number[] = [];
  const s = tx.statement({ rules });
  for (let call = 0; call < 6; call++) {
    const ids = Array.from({ length: 8 }, (_, k) => 100 + call * 8 + k);
    await s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 10))), null);
    kept.push(...ids);
  }
  await s.end();
  const savepoint = tx.savepoint();
  const later = tx.statement({ rules });
  for (let call = 0; call < 2; call++) {
    const ids = Array.from({ length: 8 }, (_, k) => 200 + call * 8 + k);
    await later.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 10))), null);
  }
  await later.end();
  expect(path.maintenance.stages).toBeGreaterThan(0);
  tx.rollbackTo(savepoint);
  // A staged row deleted by a later statement.
  const d = tx.statement({ rules });
  const [located] = await probeIn(d, t, [100]);
  await d.table(t).delete(batch(locators([located ?? 0], t)), null);
  await d.end();
  const committed = kept.filter((id) => id !== 100);
  for (const id of committed) outcome.uncertain.set(id, ["absent", id * 10]);
  outcome.atomic?.push(committed);
  const receipt = await tx.commit(null);
  await stored(path, receipt);
  for (const id of committed) {
    outcome.uncertain.delete(id);
    outcome.acked.set(id, id * 10);
  }
  // One that stages and rolls back: none of it may ever appear.
  const gone = await path.begin();
  const g = gone.statement({ rules });
  for (let call = 0; call < 4; call++) {
    const ids = Array.from({ length: 8 }, (_, k) => 300 + call * 8 + k);
    await g.table(t).insert(batch(ints(ids), ints(ids)), null);
  }
  await g.end();
  gone.rollback();
  await path.quiesce();
  path = await harness.reopen();
  await commit(Array.from({ length: 20 }, (_, k) => 400 + k));
  await path.quiesce();
  await harness.close();
}

/**
 * Indexes of existing rows, built as many sorted pieces (write/index-build.ts; the caller bounds
 * one): a build of a savepoint that rolls back, one with writes around it in its transaction, a
 * crash before its flush (so the open builds it again), and its flush, then more rows.
 */
export async function indexBuildScenario(harness: Harness, outcome: Outcome): Promise<void> {
  let path = await harness.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  const insert = async (ids: number[]) => {
    for (const id of ids) outcome.uncertain.set(id, ["absent", id * 10]);
    await autocommit(path, (s) =>
      s.table(t).insert(batch(ints(ids), ints(ids.map((id) => id * 10))), null),
    );
    for (const id of ids) {
      outcome.uncertain.delete(id);
      outcome.acked.set(id, id * 10);
    }
  };
  for (let k = 0; k < 4; k++) await insert(Array.from({ length: 24 }, (_, j) => k * 24 + j));
  const v = path.catalog.table(t)?.columns[1]?.id ?? 0;
  const index = (name: string, unique: boolean) => ({
    kind: "createIndex" as const,
    index: { tableId: t, name, columnIds: [v], unique, role: "secondary" as const },
  });
  const tx = await path.begin();
  const savepoint = tx.savepoint();
  const undone = tx.statement({ rules });
  await undone.changeCatalog(index("undone", false));
  await undone.end();
  tx.rollbackTo(savepoint);
  // Rows before the build and after it, and a row it indexed deleted: one transaction.
  const before = Array.from({ length: 6 }, (_, k) => 200 + k);
  const after = Array.from({ length: 6 }, (_, k) => 300 + k);
  const s = tx.statement({ rules });
  await s.table(t).insert(batch(ints(before), ints(before.map((id) => id * 10))), null);
  await s.end();
  const b = tx.statement({ rules });
  await b.changeCatalog(index("v_idx", true));
  await b.end();
  const w = tx.statement({ rules });
  await w.table(t).insert(batch(ints(after), ints(after.map((id) => id * 10))), null);
  await w.end();
  const d = tx.statement({ rules });
  const [located] = await probeIn(d, t, [7]);
  await d.table(t).delete(batch(locators([located ?? 0], t)), null);
  await d.end();
  const added = [...before, ...after];
  for (const id of added) outcome.uncertain.set(id, ["absent", id * 10]);
  outcome.uncertain.set(7, [70, "deleted"]);
  outcome.replacements?.push({ before: [7], after: added });
  await stored(path, await tx.commit(null));
  outcome.indexes?.push("v_idx");
  for (const id of added) {
    outcome.uncertain.delete(id);
    outcome.acked.set(id, id * 10);
  }
  outcome.uncertain.delete(7);
  outcome.acked.set(7, "deleted");
  // The process dies with the runs in no root: the open builds the index again.
  path = await harness.crash();
  await insert([400, 401]);
  await path.quiesce();
  path = await harness.reopen();
  await insert(Array.from({ length: 24 }, (_, k) => 500 + k));
  await path.quiesce();
  await harness.close();
}

/** Locators of `ids` in a statement's view (primary key). */
async function probeIn(
  statement: { view: import("../access/snapshot.js").Snapshot },
  t: number,
  ids: number[],
): Promise<number[]> {
  const view = statement.view;
  const encoded = new KeyBatch(FREE);
  encodeKeyBatch(
    "equality",
    [{ vector: ints(ids), direction: "asc", nulls: "first" }],
    { length: ids.length, selection: null },
    encoded,
  );
  const out = { probes: new Int32Array(64), locators: new Float64Array(64), count: 0 };
  await view.index(t, view.catalog.table(t)?.primaryKey ?? 0).probe(encoded, out);
  encoded.close();
  return Array.from(out.locators.subarray(0, out.count));
}

export async function verify(harness: Harness, outcome: Outcome): Promise<void> {
  const path = await harness.open();
  const t = path.catalog.tableByName("t")?.id;
  if (t === undefined) {
    // Crashed before the table was durable: nothing may have been acknowledged.
    expect(outcome.acked.size).toBe(0);
    await harness.close();
    return;
  }
  const view = path.pin();
  const rows = new Map((await rowsOf(view, t)).map((row) => [Number(row[0]), Number(row[1])]));
  view.release();
  for (const [id, state] of outcome.acked) {
    if (outcome.uncertain.has(id)) continue;
    if (state === "deleted") {
      if (rows.has(id)) expect(rows.has(id), `acknowledged delete of ${String(id)}`).toBe(false);
    } else {
      const actual = rows.get(id);
      if (actual !== state) expect(actual, `acknowledged row ${String(id)}`).toBe(state);
    }
  }
  for (const [id, value] of rows) {
    const uncertain = outcome.uncertain.get(id);
    if (uncertain !== undefined) {
      if (!uncertain.includes(value))
        expect(uncertain, `row ${String(id)} = ${String(value)}`).toContain(value);
    } else if (outcome.acked.get(id) !== value) {
      const allowed = [outcome.acked.get(id) ?? "absent"];
      expect(allowed, `row ${String(id)} = ${String(value)}`).toContain(value);
    }
  }
  for (const group of outcome.atomic ?? []) {
    let present = 0;
    for (const id of group) if (rows.has(id)) present += 1;
    if (present !== 0 && present !== group.length)
      expect(
        [0, group.length],
        `a transaction's ${String(group.length)} rows, all or none`,
      ).toContain(present);
  }
  for (const { before, after } of outcome.replacements ?? []) {
    const old = before.every((id) => rows.has(id)) && after.every((id) => !rows.has(id));
    const fresh = before.every((id) => !rows.has(id)) && after.every((id) => rows.has(id));
    if (!old && !fresh)
      expect(
        false,
        `one transaction replaced ${String(before.length)} rows with ${String(after.length)}: before or after, never both or neither`,
      ).toBe(true);
  }
  for (const name of outcome.indexes ?? [])
    expect(
      path.catalog.table(t)?.indexes.some((index) => index.name === name),
      `acknowledged index ${name}`,
    ).toBe(true);
  // Indexes agree with the rows: every present key is found, and no absent one (a removed
  // generation's entries must not answer), in the primary and the secondary index.
  const def = path.catalog.table(t);
  const primaryId = def?.primaryKey ?? 0;
  const ids = [...rows.keys()];
  if (ids.length > 0) {
    const found = (await probe(path, t, primaryId, ids)).length;
    if (found !== ids.length) expect(found).toBe(ids.length);
  }
  const known = new Set([...outcome.acked.keys(), ...outcome.uncertain.keys()]);
  const absent: number[] = [];
  for (const id of known) if (!rows.has(id)) absent.push(id);
  for (let from = 0; from < absent.length; from += 512) {
    const hits = await probe(path, t, primaryId, absent.slice(from, from + 512));
    if (hits.length !== 0) expect(hits, "absent keys have no primary-key entry").toEqual([]);
  }
  const secondary = def?.indexes.find((index) => index.name === "v_idx");
  if (secondary !== undefined) {
    const valueCounts = new Map<number, number>();
    const candidates = new Set<number>();
    for (const value of rows.values()) {
      candidates.add(value);
      valueCounts.set(value, (valueCounts.get(value) ?? 0) + 1);
    }
    for (const value of outcome.acked.values()) if (value !== "deleted") candidates.add(value);
    for (const states of outcome.uncertain.values())
      for (const value of states) if (typeof value === "number") candidates.add(value);
    const all = [...candidates];
    for (let from = 0; from < all.length; from += 512) {
      const values = all.slice(from, from + 512);
      const actualCounts = await probePerKeyCounts(path, t, secondary.id, values);
      for (let k = 0; k < values.length; k++) {
        const expected = valueCounts.get(values[k] ?? 0) ?? 0;
        const actual = actualCounts[k] ?? 0;
        if (actual !== expected)
          expect(
            actual,
            `secondary-index entries for value ${String(values[k])} match the present rows`,
          ).toBe(expected);
      }
    }
  }
  await path.quiesce();
  await harness.space.audit();
  // Writing continues, and survives another reopen.
  await autocommit(path, (s) => s.table(t).insert(batch(ints([9999]), ints([1])), null));
  const reopened = await harness.reopen();
  const reopenedFound = (await probe(reopened, t, primaryId, [9999])).length;
  if (reopenedFound !== 1) expect(reopenedFound).toBe(1);
  await reopened.quiesce();
  await harness.space.audit();
  await harness.close();
}

/** Crashes `make(disk)`'s scenario at every step of a clean run's step count. */
export async function sweep(
  make: (disk?: SimDisk) => Harness,
  run: (harness: Harness, outcome: Outcome) => Promise<void> = scenario,
): Promise<void> {
  const clean = make(new FastSimDisk());
  await run(clean, { acked: new Map(), uncertain: new Map() });
  const steps = clean.disk.steps;
  // The scenario really crosses flushes: the clean store holds several published groups.
  const done = await clean.open();
  const t = done.catalog.tableByName("t")?.id ?? 0;
  const view = done.pin();
  const table = view.table(t, { budget: FREE });
  expect(
    table.segments.filter((segment) => segment.kind === "group").length,
  ).toBeGreaterThanOrEqual(3);
  view.release();
  await clean.close();
  let crashes = 0;
  for (let at = Number(process.env.MINNOW_CRASH_STEP ?? 0); at < steps; at++) {
    const disk = new FastSimDisk({ seed: at, crashAtStep: at });
    const outcome: Outcome = {
      acked: new Map(),
      uncertain: new Map(),
      atomic: [],
      replacements: [],
      indexes: [],
    };
    try {
      await run(make(disk), outcome);
    } catch (error) {
      // Any failure after the power loss is the dead world; one before it is a real bug.
      if (disk.steps <= at) throw error;
      crashes += 1;
    }
    // Real task-clock yields can give this replay fewer physical mutations than
    // the reference. Consume its unspent fault at the completed scenario boundary,
    // not during recovery/continued-write verification. Every case still loses power.
    if (disk.crashes === 0) disk.powerLoss();
    try {
      await verify(make(disk), outcome);
    } catch (error) {
      throw new Error(`Crash at step ${String(at)} of ${String(steps)}: ${String(error)}`, {
        cause: error,
      });
    }
  }
  expect(crashes).toBeGreaterThan(steps / 2);
  console.info(`crash sweep: ${String(steps)} steps, ${String(crashes)} crashed mid-scenario`);
}
