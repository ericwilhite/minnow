import { expect, it } from "vitest";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import type { FlatVector } from "../vector/vector.js";
import { KeyDelta } from "./key-hash.js";
import { deltaKeys, KeyLookup, putKeys, type StepTable } from "./step-charge.js";
import { ints } from "./test-support.js";

const FREE = { allocate: () => true, free: () => undefined };

function snapshot(delta: KeyDelta) {
  const ordered = delta.ordered();
  const order: number[] = [];
  if (ordered !== null)
    for (let p = ordered.first(1); p !== -1; p = ordered.step(p, 1)) order.push(ordered.at(p));
  return {
    bytes: delta.chargedBytes,
    prefix: delta.ascendingEntryPrefix,
    keys: Array.from({ length: delta.keyCount }, (_, i) => [delta.keyBytes(i), delta.head(i)]),
    entries: order.map((e) => [delta.keyOf(e), delta.rowId(e), delta.nextEntry(e), delta.seq(e)]),
  };
}

for (const layout of ["i32", "f32", "f64"] as const)
  it(`replays dense ${layout} keys with the charge, chains and order of scalar inserts`, () => {
    const scalar = new KeyDelta();
    const replay = new KeyDelta();
    const lookup = new KeyLookup(FREE, 4096);
    const batch = new KeyBatch(FREE);
    const range = Array.from({ length: 256 }, (_, i) => i - 128);
    const special = layout === "i32" ? [-1, 0, 1] : [NaN, -0, 0, -Infinity, Infinity, NaN, 0.5];
    const steps = [
      range,
      range.map((x) => x + 256),
      [...special, ...range, ...special],
      range.slice(0, 64).reverse(),
    ];
    for (const [seq, step] of steps.entries()) {
      const values = [99, ...step];
      const vector: FlatVector =
        layout === "i32"
          ? ints(values)
          : {
              form: "flat",
              type: { kind: layout === "f32" ? "float32" : "float64" },
              length: values.length,
              validity: null,
              data:
                layout === "f32"
                  ? { layout, values: Float32Array.from(values) }
                  : { layout, values: Float64Array.from(values) },
            };
      const columns = [{ vector, direction: "asc" as const, nulls: "first" as const }];
      const table = {
        replay: true,
        key: () => vector,
        lookup: () => lookup,
      } as unknown as StepTable;
      const added = deltaKeys(
        table,
        [vector],
        { rows: null, from: 1, count: step.length },
        [0],
        replay,
      );
      const result = encodeKeyBatch(
        "equality",
        columns,
        { length: values.length, selection: null },
        batch,
        1,
      );
      expect(result.encoded).toBe(step.length);
      const fresh = new Set<string>();
      for (let i = 0; i < step.length; i++) {
        const key = batch.key(i);
        if (scalar.find(key) < 0) fresh.add(key.join(","));
      }
      expect(replay.appendBytes(added.keys, added.entries, added.keyBytes)).toBe(
        scalar.appendBytes(fresh.size, step.length, fresh.size * batch.key(0).length),
      );
      const base = seq * 1000;
      const ids = seq < 2 ? null : values.map((_, i) => base + 2 * i);
      for (let i = 0; i < step.length; i++) {
        const key = batch.key(i);
        scalar.add(key, 0, key.length, ids?.[i + 1] ?? base + i + 1, seq, false);
      }
      putKeys(replay, columns, 1, values.length, batch, ids, base, seq, lookup);
      expect(snapshot(replay)).toEqual(snapshot(scalar));
    }
    batch.close();
    lookup.close();
  });
