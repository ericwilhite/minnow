/**
 * A key lookup's record lives one step, so a record no put takes, past a rolled-back staging's
 * row-id gap or for an index skipped over its key limit, keeps nothing. A record pricing leaves in
 * the held `KeyLookup` (`begin`/`hit`) is taken by the step's put only when the put names the same
 * delta (`take`). When the put goes elsewhere (write/engine.ts `#replayInsertStep` opens a new
 * memtable past a row-id gap, `#liveAt`, after pricing the live one; `#putEntries` skips a
 * non-unique index over its key limit), the record stayed:
 *
 * 1. it kept the step's key vectors (the commit's decoded columns) reachable after the step, past
 *    their charge;
 * 2. `begin` resets the record only when it is empty or names the same delta, so every later
 *    step's hits piled onto its count, and past `LOOKUP_HITS` nothing more was recorded: the puts
 *    found every key again for the rest of the replay.
 *
 * `#putEntries` now forgets the record when the step's puts end (`KeyLookup.forget`), as `put`
 * below does. Each case has a control where the put takes the record; both now end alike.
 *
 * Before the fix (a6e8b854) the orphaned cases kept the vector and found [0, 154, 1100] keys
 * again.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it, vi } from "vitest";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { Vector } from "../vector/vector.js";
import { need } from "./bytes.js";
import { KeyDelta } from "./key-hash.js";
import { deltaKeys, KeyLookup, putKeys, type StepTable } from "./step-charge.js";
import { REPLAY_ACTIVITY } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  powerLossImage,
  rules,
  tableInput,
  TEXT,
  texts,
} from "./test-support.js";

const FREE = { allocate: () => true, free: () => undefined };

function key(value: string): Uint8Array {
  const batch = new KeyBatch(FREE);
  try {
    const v = texts([value]);
    if (
      !encodeKeyBatch(
        "equality",
        [{ vector: v, direction: "asc", nulls: "first" }],
        { length: 1, selection: null },
        batch,
        0,
      ).done
    )
      throw new Error("A key batch was not encoded whole");
    return batch.key(0).slice();
  } finally {
    batch.close();
  }
}

/** A delta holding `held 0` … `held 15`: its first key arrays full, so one new key grows them. */
function full(): KeyDelta {
  const delta = new KeyDelta();
  for (let k = 0; k < 16; k++) {
    const bytes = key(`held ${String(k)}`);
    delta.add(bytes, 0, bytes.length, k, 1, false);
  }
  return delta;
}

const step = (lookup: KeyLookup) =>
  ({
    replay: true,
    lookup: () => lookup,
    key: (vectors: readonly Vector[], id: number) => need(vectors[id]),
  }) as unknown as StepTable;

function put(delta: KeyDelta, vector: Vector, rows: number, lookup: KeyLookup): number {
  const keys = new KeyBatch(FREE);
  try {
    return putKeys(
      delta,
      [{ vector, direction: "asc", nulls: "first" }],
      0,
      rows,
      keys,
      null,
      0,
      2,
      lookup,
    );
  } finally {
    keys.close();
    // As write/engine.ts `#putEntries` does when the step's puts end.
    lookup.forget();
  }
}

const tick = () => new Promise((resolve) => setTimeout(resolve, 0));

for (const putsElsewhere of [true, false])
  it(`a step's key vectors go with its step when its put ${putsElsewhere ? "lands in another delta" : "takes the record"}`, async () => {
    setFlagsFromString("--expose-gc");
    const gc = runInNewContext("gc") as () => void;
    const lookup = new KeyLookup(FREE, 4096);
    const live = full();
    const ref = (() => {
      const vector = texts(["held 1", "held 2", "new"]);
      expect(
        deltaKeys(step(lookup), [vector], { rows: null, from: 0, count: 3 }, [0], live).keys,
      ).toBe(1);
      put(putsElsewhere ? new KeyDelta() : live, vector, 3, lookup);
      return new WeakRef(vector);
    })();
    await tick();
    gc();
    gc();
    await tick();
    expect(ref.deref() !== undefined, "the step's key vector still reachable").toBe(false);
    lookup.close();
  });

for (const stale of [true, false])
  it(`later steps' held rows are all reused${stale ? " after a record its put never took" : ""}`, () => {
    const lookup = new KeyLookup(FREE, 4096);
    if (stale) {
      // One step priced against a delta its put never takes (a row-id gap's new memtable).
      const vector = texts(["held 1", "held 2", "new"]);
      deltaKeys(step(lookup), [vector], { rows: null, from: 0, count: 3 }, [0], full());
      put(new KeyDelta(), vector, 3, lookup);
    }
    // Then three ordinary steps of 1,100 rows, each repeating the 16 keys another delta holds.
    const target = full();
    const finds: number[] = [];
    for (let s = 0; s < 3; s++) {
      const vector = texts(Array.from({ length: 1100 }, (_, k) => `held ${String(k % 16)}`));
      expect(
        deltaKeys(step(lookup), [vector], { rows: null, from: 0, count: 1100 }, [0], target).keys,
      ).toBe(0);
      const find = vi.spyOn(target, "find");
      expect(put(target, vector, 1100, lookup)).toBe(1100);
      finds.push(find.mock.calls.length);
      find.mockRestore();
    }
    // Recorded rows are added at their slots; the rest are encoded and found (`add`).
    expect(finds).toEqual([0, 0, 0]);
    lookup.close();
  });

it("replay forgets each step's record when its puts end, past a rolled-back staging's row-id gap", async () => {
  // One table, two text indexes over one column, 256-row memtables; 128 keys of 8,188 B, then a
  // staged transaction rolled back (its row ids skipped), then the same keys in four commits.
  // The first step past the gap is priced against the live memtable, whose deltas hold its keys,
  // and put into a new one (`#replayInsertStep`, `#liveAt`): no put takes what pricing recorded.
  const tune = { merges: { mode: "off" as const }, logRecycleBytes: 1 << 30 };
  const h = new Harness("strict", "sim", 256, undefined, tune);
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    const input = tableInput("items", [column("v", TEXT)], { primaryKey: null });
    table = (await s.changeCatalog({ kind: "createTable", table: input })).id ?? 0;
  });
  const v = need(need(path.catalog.table(table)).columns[0]).id;
  for (const name of ["a", "b"])
    await autocommit(path, async (s) => {
      await s.changeCatalog({
        kind: "createIndex",
        index: { name, tableId: table, columnIds: [v], unique: false, role: "secondary" },
      });
    });
  const keys = Array.from({ length: 128 }, (_, k) => String(k).padEnd(8188, "x"));
  await autocommit(path, (s) => s.table(table).insert(batch(texts(keys)), null));
  const tx = await path.begin();
  const staged = tx.statement({ rules });
  for (let c = 0; c < 16; c++) {
    const values = Array.from({ length: 64 }, (_, k) => `t${String(c * 64 + k)}`);
    await staged.table(table).insert(batch(texts(values)), null);
  }
  await staged.end();
  expect(path.maintenance.stages).toBeGreaterThan(0);
  tx.rollback();
  for (let c = 0; c < 4; c++)
    await autocommit(path, (s) => s.table(table).insert(batch(texts(keys)), null));
  const image = powerLossImage(h.disk);
  await h.close();

  // The held lookup, seen as pricing begins a record; what each step finds left in it as it
  // begins, before it is priced; and the deltas pricing recorded that no put took.
  let lookup: KeyLookup | null = null;
  const begun = new Set<KeyDelta>();
  const taken = new Set<KeyDelta>();
  const left: number[] = [];
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const { begin, take } = KeyLookup.prototype;
  KeyLookup.prototype.begin = function (this: KeyLookup, ...args: Parameters<KeyLookup["begin"]>) {
    // eslint-disable-next-line @typescript-eslint/no-this-alias -- the engine's held lookup
    lookup = this;
    begun.add(args[0]);
    begin.apply(this, args);
  };
  KeyLookup.prototype.take = function (this: KeyLookup, ...args: Parameters<KeyLookup["take"]>) {
    const result = take.apply(this, args);
    if (result !== null) taken.add(args[0]);
    return result;
  };
  REPLAY_ACTIVITY.step = () => {
    if (lookup !== null) left.push(lookup.pending);
  };
  const fork = new Harness("strict", "sim", 256, image, tune);
  try {
    await fork.open();
  } finally {
    KeyLookup.prototype.begin = begin;
    KeyLookup.prototype.take = take;
    REPLAY_ACTIVITY.step = null;
  }
  await fork.close();
  // The gap step was reached: pricing recorded deltas no put took, and later steps began.
  expect([...begun].filter((delta) => !taken.has(delta)).length).toBeGreaterThan(0);
  expect(left.length).toBeGreaterThan(0);
  expect(left).toEqual(left.map(() => 0));
}, 300_000);

it("replay forgets a backfill chunk's record when its put skips the index over its key limit", async () => {
  // One table, one text column, no primary key; 1,500 rows of 150 keys of 13,100 characters in
  // turn (a key arena near 2 MiB), but row 900 at 13,200, past a text tuple key's limit; then
  // CREATE INDEX in the log. The writer builds it and invalidates it. Replay backfills it a
  // segment at a time: the chunk holding row 900 is priced against the index's delta, whose keys
  // it holds, and its put skips the index over the key limit (`#putEntries`), so no put takes
  // what pricing recorded. Each pricing of this one delta must begin with nothing pending.
  const tune = { merges: { mode: "off" as const }, logRecycleBytes: 1 << 30 };
  const h = new Harness("strict", "sim", undefined, undefined, tune);
  const path = await h.open();
  let table = 0;
  await autocommit(path, async (s) => {
    const input = tableInput("items", [column("v", TEXT)], { primaryKey: null });
    table = (await s.changeCatalog({ kind: "createTable", table: input })).id ?? 0;
  });
  const value = (k: number) => ("v" + String(k)).padEnd(k === 900 ? 13_200 : 13_100, "x");
  for (let from = 0; from < 1500; from += 64)
    await autocommit(path, (s) =>
      s
        .table(table)
        .insert(
          batch(
            texts(
              Array.from({ length: Math.min(64, 1500 - from) }, (_, k) => from + k).map((k) =>
                value(k === 900 ? 900 : k % 150),
              ),
            ),
          ),
          null,
        ),
    );
  const v = need(need(path.catalog.table(table)).columns[0]).id;
  await autocommit(path, async (s) => {
    await s.changeCatalog({
      kind: "createIndex",
      index: { name: "a", tableId: table, columnIds: [v], unique: false, role: "secondary" },
    });
  });
  expect(need(path.catalog.table(table)).indexes[0]?.invalid, "the writer invalidated it").toBe(
    true,
  );
  const image = powerLossImage(h.disk);
  await h.close();

  // What each pricing finds left as it begins, and how many records pricing made and puts took.
  const left: number[] = [];
  let recorded = 0,
    took = 0;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const { begin, take } = KeyLookup.prototype;
  KeyLookup.prototype.begin = function (this: KeyLookup, ...args: Parameters<KeyLookup["begin"]>) {
    left.push(this.pending);
    recorded++;
    begin.apply(this, args);
  };
  KeyLookup.prototype.take = function (this: KeyLookup, ...args: Parameters<KeyLookup["take"]>) {
    const result = take.apply(this, args);
    if (result !== null) took++;
    return result;
  };
  const fork = new Harness("strict", "sim", undefined, image, tune);
  let invalid: boolean | undefined;
  try {
    const reopened = await fork.open();
    invalid = need(reopened.catalog.table(table)).indexes[0]?.invalid;
  } finally {
    KeyLookup.prototype.begin = begin;
    KeyLookup.prototype.take = take;
  }
  await fork.close();
  // Reached: the replayed index ends invalid, and a record pricing made was never taken, with a
  // pricing after it.
  expect(invalid, "replay invalidated it").toBe(true);
  expect(took, "a record no put took").toBeLessThan(recorded);
  expect(left.length).toBeGreaterThan(1);
  expect(left).toEqual(left.map(() => 0));
}, 300_000);
