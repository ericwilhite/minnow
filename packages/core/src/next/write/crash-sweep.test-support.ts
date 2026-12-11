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
import { SimDisk, SimFile, SimulatedCrash, type SimDiskOptions } from "../storage/sim-disk.js";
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
  await receipt.durable;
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
    const present = group.filter((id) => rows.has(id)).length;
    expect(
      [0, group.length],
      `a transaction's ${String(group.length)} rows, all or none`,
    ).toContain(present);
  }
  for (const { before, after } of outcome.replacements ?? []) {
    const old = before.every((id) => rows.has(id)) && after.every((id) => !rows.has(id));
    const fresh = before.every((id) => !rows.has(id)) && after.every((id) => rows.has(id));
    expect(
      old || fresh,
      `one transaction replaced ${String(before.length)} rows with ${String(after.length)}: before or after, never both or neither`,
    ).toBe(true);
  }
  // Indexes agree with the rows: every present key is found, and no absent one (a removed
  // generation's entries must not answer), in the primary and the secondary index.
  const def = path.catalog.table(t);
  const ids = [...rows.keys()];
  if (ids.length > 0)
    expect((await probe(path, t, def?.primaryKey ?? 0, ids)).length).toBe(ids.length);
  const known = new Set([...outcome.acked.keys(), ...outcome.uncertain.keys()]);
  const absent = [...known].filter((id) => !rows.has(id));
  for (let from = 0; from < absent.length; from += 60)
    expect(
      await probe(path, t, def?.primaryKey ?? 0, absent.slice(from, from + 60)),
      "absent keys have no primary-key entry",
    ).toEqual([]);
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
    for (let from = 0; from < all.length; from += 60) {
      const values = all.slice(from, from + 60);
      let expected = 0;
      for (const value of values) expected += valueCounts.get(value) ?? 0;
      const actual = (await probe(path, t, secondary.id, values)).length;
      if (actual !== expected)
        expect(actual, "secondary-index entries match the present rows").toBe(expected);
    }
  }
  await path.quiesce();
  await harness.space.audit();
  // Writing continues, and survives another reopen.
  await autocommit(path, (s) => s.table(t).insert(batch(ints([9999]), ints([1])), null));
  const reopened = await harness.reopen();
  expect((await probe(reopened, t, def?.primaryKey ?? 0, [9999])).length).toBe(1);
  await reopened.quiesce();
  await harness.space.audit();
  await harness.close();
}

type SimFileState = SimDisk["files"] extends Map<string, infer S> ? S : never;
type SimOp = SimFileState["pending"][number];

/** mulberry32, stream-identical to storage/sim-disk.ts `generator`. */
function simGenerator(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = state;
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}

class FastSimFile extends SimFile {
  override write(buffer: Uint8Array, options: { at: number }): number {
    // Once crashed (during verify), powerLoss will not run again so we avoid cloning `buffer`.
    if (this.disk.crashes > 0) {
      if (this.dead) return super.write(buffer, options);
      this.disk.step(this.state, { kind: "write", at: options.at, bytes: buffer });
      return buffer.length;
    }
    return super.write(buffer, options);
  }
}

/**
 * Drop-in `SimDisk` for honest-flush crash sweeps that avoids copying the entire file
 * (e.g. the 1.47 MiB `space-meta` journal) on every in-place write and during `powerLoss()`.
 * Keeps `current`, `durable`, `pending`, `steps`, and `powerLoss()` bit-for-bit identical to
 * `SimDisk`.
 */
class FastSimDisk extends SimDisk {
  readonly #crashAt: number | undefined;
  readonly #onCrash: (() => void) | undefined;
  readonly #random: () => number;
  readonly #durableCap = new WeakMap<SimFileState, Uint8Array>();
  #armedLocal = true;

  constructor(options: SimDiskOptions = {}) {
    if (options.flush === "lying") {
      throw new Error("FastSimDisk supports honest-flush sweeps only");
    }
    const { crashAtStep, onCrash, ...rest } = options;
    super(rest);
    this.#crashAt = crashAtStep;
    this.#onCrash = onCrash;
    this.#random = simGenerator(options.seed ?? 1);
  }

  override open(name: string, exclusive: boolean): SimFile {
    const base = super.open(name, exclusive);
    const fast = new FastSimFile(this, base.state, exclusive);
    base.state.handles.delete(base);
    base.state.handles.add(fast);
    return fast;
  }

  override powerLoss(): void {
    if (this.crashes > 0) {
      throw new Error("FastSimDisk supports at most one powerLoss()");
    }
    this.#armedLocal = false;
    this.crashes += 1;
    const random = this.#random;
    for (const state of this.files.values()) {
      state.append = null;
      state.appendEnd = 0;
      let image = state.durable;
      let cap = this.#durableCap.get(state) ?? null;
      if (cap !== null && (cap.buffer !== image.buffer || image.byteOffset !== 0)) cap = null;
      const ensureCap = (needed: number): Uint8Array => {
        if (cap?.buffer !== image.buffer || image.byteOffset !== 0 || needed > cap.length) {
          const nextCap = Math.max(needed, 4096, image.length * 2);
          const next = new Uint8Array(nextCap);
          next.set(image);
          cap = next;
          image = next.subarray(0, image.length);
        }
        return cap;
      };
      const applyInPlace = (op: SimOp) => {
        if (op.kind === "truncate") {
          const curLen = image.length;
          if (op.size > curLen) {
            const buf = ensureCap(op.size);
            buf.fill(0, curLen, op.size);
            image = buf.subarray(0, op.size);
          } else {
            image = image.subarray(0, op.size);
          }
          return;
        }
        const end = op.at + op.bytes.length;
        const curLen = image.length;
        const nextLen = Math.max(end, curLen);
        const buf = ensureCap(nextLen);
        if (op.at > curLen) buf.fill(0, curLen, op.at);
        buf.set(op.bytes, op.at);
        image = buf.subarray(0, nextLen);
      };
      const applyTornInPlace = (op: Extract<SimOp, { kind: "write" }>) => {
        const len = op.bytes.length;
        const end = op.at + len;
        const curLen = image.length;
        const nextLen = Math.max(end, curLen);
        const buf = ensureCap(nextLen);
        if (end > curLen) buf.fill(0, curLen, end);
        const sectors = Math.ceil(len / 512);
        const torn = Math.floor(random() * sectors);
        for (let sector = 0; sector < sectors; sector++) {
          const start = sector * 512;
          const sectorEnd = Math.min(len, start + 512);
          if (sector === torn) {
            const cut = start + Math.floor(random() * (sectorEnd - start));
            buf.set(op.bytes.subarray(start, cut), op.at + start);
          } else if (random() < 0.5) {
            buf.set(op.bytes.subarray(start, sectorEnd), op.at + start);
          }
        }
        image = buf.subarray(0, nextLen);
      };
      let survived = true;
      if (state.queued.length > 0) {
        const kept = Math.floor(random() * (state.queued.length + 1));
        for (const op of state.queued.slice(0, kept)) applyInPlace(op);
        survived = kept === state.queued.length;
      }
      if (survived) {
        for (const op of state.pending) {
          const outcome = random();
          if (op.kind === "truncate") {
            if (outcome < 0.5) applyInPlace(op);
          } else if (outcome < 2 / 3) {
            if (outcome < 1 / 3) applyInPlace(op);
            else applyTornInPlace(op);
          }
        }
      }
      state.durable = image;
      state.current = image;
      if (cap !== null && cap.buffer === image.buffer && image.byteOffset === 0) {
        state.append = cap;
        state.appendEnd = image.length;
      }
      this.#durableCap.delete(state);
      state.pending = [];
      state.queued = [];
      for (const handle of state.handles) handle.dead = true;
      state.handles.clear();
    }
  }

  override step(state: SimFileState, operation: SimOp | null): void {
    const step = this.steps++;
    if (operation !== null) {
      const postCrash = this.crashes > 0;
      if (operation.kind === "write") {
        const end = operation.at + operation.bytes.length;
        const curLen = state.current.length;
        const nextLen = Math.max(end, curLen);
        let buf = state.append;
        if (
          (!postCrash && state.current.buffer === state.durable.buffer) ||
          buf?.buffer !== state.current.buffer ||
          state.current.byteOffset !== 0 ||
          end > buf.length
        ) {
          const cap = Math.max(nextLen, 4096, curLen * 2);
          buf = new Uint8Array(cap);
          buf.set(state.current);
          state.append = buf;
        }
        if (operation.at > curLen) buf.fill(0, curLen, operation.at);
        buf.set(operation.bytes, operation.at);
        state.current = buf.subarray(0, nextLen);
        state.appendEnd = nextLen;
      } else {
        const size = operation.size;
        const curLen = state.current.length;
        let buf = state.append;
        if (
          (!postCrash && state.current.buffer === state.durable.buffer) ||
          buf?.buffer !== state.current.buffer ||
          state.current.byteOffset !== 0 ||
          size > buf.length
        ) {
          const cap = Math.max(size, 4096);
          buf = new Uint8Array(cap);
          buf.set(state.current.subarray(0, Math.min(size, curLen)));
          state.append = buf;
        } else if (size > curLen) {
          buf.fill(0, curLen, size);
        }
        state.current = buf.subarray(0, size);
        state.appendEnd = size;
      }
      if (!postCrash) state.pending.push(operation);
    }
    if (this.#armedLocal && step === this.#crashAt) {
      this.#onCrash?.();
      this.powerLoss();
      throw new SimulatedCrash();
    }
  }

  override flushFile(state: SimFileState): void {
    this.step(state, null);
    if (this.crashes > 0) {
      state.durable = state.current;
      state.pending = [];
      return;
    }
    if (state.pending.length === 0) return;
    let dBuf = state.durable;
    let dCap = this.#durableCap.get(state) ?? null;
    for (const op of state.pending) {
      if (op.kind === "write") {
        const end = op.at + op.bytes.length;
        const dLen = dBuf.length;
        const nextLen = Math.max(end, dLen);
        if (
          dCap?.buffer !== dBuf.buffer ||
          dBuf.byteOffset !== 0 ||
          dBuf.buffer === state.current.buffer ||
          end > dCap.length
        ) {
          const cap = Math.max(nextLen, 4096, dLen * 2);
          dCap = new Uint8Array(cap);
          dCap.set(dBuf);
          this.#durableCap.set(state, dCap);
        }
        if (op.at > dLen) dCap.fill(0, dLen, op.at);
        dCap.set(op.bytes, op.at);
        dBuf = dCap.subarray(0, nextLen);
      } else {
        const size = op.size;
        const dLen = dBuf.length;
        if (
          dCap?.buffer !== dBuf.buffer ||
          dBuf.byteOffset !== 0 ||
          dBuf.buffer === state.current.buffer ||
          size > dCap.length
        ) {
          const cap = Math.max(size, 4096);
          dCap = new Uint8Array(cap);
          dCap.set(dBuf.subarray(0, Math.min(size, dLen)));
          this.#durableCap.set(state, dCap);
        } else if (size > dLen) {
          dCap.fill(0, dLen, size);
        }
        dBuf = dCap.subarray(0, size);
      }
    }
    state.durable = dBuf;
    state.pending = [];
  }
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
