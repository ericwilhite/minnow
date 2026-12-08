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
import { texts } from "./test-support.js";

const FREE = { allocate: () => true, free: () => undefined };

function key(value: string): Uint8Array {
  const batch = new KeyBatch(FREE);
  try {
    const v = texts([value]);
    encodeKeyBatch(
      "equality",
      [{ vector: v, direction: "asc", nulls: "first" }],
      { length: 1, selection: null },
      batch,
      0,
    );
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
