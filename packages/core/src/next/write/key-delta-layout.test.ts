/**
 * A key delta holds what it charges whatever the process did before (#70 round 14).
 *
 * Law: memtable rule 2 (write/memtable.ts). A staged group's delta charges its arrays
 * (`KEY_DELTA_INITIAL_BYTES`) and their objects beside them (`KEY_DELTA_OBJECT_BYTES`); the replay
 * heap law (testing/replay-heap.ts) allows 8 MiB of anything else.
 *
 * V8 sizes a class's objects from its first few instances (in-object slack tracking). When those
 * die and a full collection runs before tracking ends, it keeps no in-object fields, and an object
 * that then defines more than 12 fields as keyed stores, as private `#` fields are, becomes a
 * dictionary: a delta held about 1.6 KB of properties instead of 264 B, so 25,103 staged deltas
 * held 40 MB of property dictionaries that were charged as 6.6 MB (a replay of a staged commit
 * after four unrelated tails, its heap 14 MB past the allowance where it alone was 0.5 MB). This
 * file's first deltas are made that way, each dropped before the next and collected; a fresh module
 * per test file makes the class fresh, so tracking starts here.
 */
import { expect, it } from "vitest";
import { liveBytes } from "../testing/replay-heap.js";
import { KEY_DELTA_INITIAL_BYTES, KEY_DELTA_OBJECT_BYTES, KeyDelta } from "./key-hash.js";

it("keeps a delta within its charge after its first deltas died before V8 sized them", () => {
  for (let k = 0; k < 10; k++) {
    new KeyDelta(undefined, KEY_DELTA_OBJECT_BYTES).releaseCharge();
    liveBytes();
  }
  const count = 20_000;
  const before = liveBytes();
  const deltas = Array.from(
    { length: count },
    () => new KeyDelta(undefined, KEY_DELTA_OBJECT_BYTES),
  );
  const each = (liveBytes() - before) / count;
  expect(deltas.length).toBe(count);
  // Its array of `count` slots is the test's, about 8 B a delta.
  expect(each - 8, "a delta's live bytes within what it charges").toBeLessThanOrEqual(
    KEY_DELTA_INITIAL_BYTES + KEY_DELTA_OBJECT_BYTES,
  );
});
