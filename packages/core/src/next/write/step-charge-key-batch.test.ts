/**
 * A replay step's key batch is charged what its buffers hold (write/step-charge.ts
 * `replayEntryBytes`, `keyWriterBytes`; #70 rounds 4 and 5), as replay charges it: from the
 * estimate `keyBytes` gives replay, through `replayEntryBytes`.
 *
 * Law: the key batch's own growth (keys/key-encoding.ts `KeyBatch`, `KeyWriter.#ensure` and
 * `encodeKeyBatch`, which write/engine.ts `#putEntries` runs once per index of the step with one
 * batch): a 4 KiB writer and 65 offsets when made; `reserveOffsets` takes `count + 1` offsets
 * beside the first 65; the writer doubles, holding the replaced buffer beside each new one, and
 * stops at the batch target (1 MiB: the batch is emitted and the writer reset), except that one
 * larger key is held alone. The charge must cover the most the batch holds at once. When no key
 * is longer than the writer's first 4 KiB, each resize doubles once and holds exactly half its
 * new size beside it, so the charge is exact: it exceeds the peak by no more than the first 65
 * offsets (freed before the writer's peak). A longer key may jump several doublings at once,
 * beside a smaller buffer than the charge's half: then it is a bound.
 *
 * The bound the replay suite allows (testing/replay-admission-generated.test.ts) is too wide to
 * see a key batch charged at twice its keys (round 3's: 0.5 MiB over a 1 MiB batch, and under
 * for keys just past a power of two); this checks it alone.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import type { TableDef } from "../access/catalog.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { seedsFor } from "../../testing/seeds.js";
import { need } from "./bytes.js";
import { leafBytes, replayEntryBytes, type StepTable } from "./step-charge.js";
import { autocommit, column, Harness, INT, ints, tableInput, TEXT, texts } from "./test-support.js";

/** A charge that records the most it held at once. */
function counting() {
  let held = 0,
    peak = 0;
  return {
    charge: {
      allocate(bytes: number): boolean {
        held += bytes;
        peak = Math.max(peak, held);
        return true;
      },
      free(bytes: number): void {
        held -= bytes;
      },
    },
    peak: () => peak,
  };
}

let harness: Harness;
/** t(id INT primary key, v TEXT) with an index on v. */
let def: TableDef;

beforeAll(async () => {
  harness = new Harness("strict", "memory");
  const path = await harness.open();
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput("t", [column("id", INT, false), column("v", TEXT, false)]),
        })
      ).id ?? 0;
  });
  await autocommit(path, async (s) => {
    await s.changeCatalog({
      kind: "createIndex",
      index: {
        name: "t_v",
        tableId: t,
        columnIds: [need(path.catalog.table(t)?.columns[1]).id],
        unique: false,
        role: "secondary",
      },
    });
  });
  def = need(path.catalog.table(t));
});

afterAll(async () => {
  await harness.close();
});

for (const seed of seedsFor("next-step-charge-key-batch", [0x7a01, 0x7a02]))
  it(`charges a replay key batch what it holds (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.integer({ min: 1, max: 2048 }),
        fc.integer({ min: 1, max: 8192 }),
        fc.integer({ min: 0, max: 4096 }),
        (count, length, spread) => {
          const values = Array.from({ length: count }, (_, k) =>
            String(k).padEnd(length + ((k * 7919) % (spread + 1)), "x"),
          );
          const columns = [ints(Array.from({ length: count }, (_, k) => k)), texts(values)];
          const step: StepTable = {
            def,
            invalid: () => false,
            live: () => undefined,
            memtableRows: undefined,
            replay: true,
            key: (input, columnId) =>
              need(input[def.columns.findIndex((candidate) => candidate.id === columnId)]),
          };
          const plan = { rows: null, from: 0, count };
          // What replay charges for the batch: its entry bytes less the leaves of each index
          // (no existing entries here) and the copied column list.
          const charged =
            replayEntryBytes(step, columns, plan) -
            def.indexes.length * leafBytes(count, 0) -
            64 -
            8 * def.columns.length;
          // What the batch holds, encoding each index in turn as #putEntries does.
          const { charge, peak } = counting();
          const keys = new KeyBatch(charge);
          let largest = 0;
          for (const index of def.indexes) {
            const keyColumns = index.columnIds.map((id) => ({
              vector: step.key(columns, id),
              direction: "asc" as const,
              nulls: "first" as const,
            }));
            for (let from = 0; from < count;) {
              const result = encodeKeyBatch(
                "equality",
                keyColumns,
                { length: count, selection: null },
                keys,
                from,
              );
              for (let k = 0; k < result.encoded; k++)
                largest = Math.max(largest, (keys.offsets[k + 1] ?? 0) - (keys.offsets[k] ?? 0));
              from += result.encoded;
            }
          }
          keys.close();
          expect(peak(), "the charge covers what the batch holds").toBeLessThanOrEqual(charged);
          if (largest > 4096) return;
          expect(
            charged - peak(),
            "and exceeds it by at most the first offsets",
          ).toBeLessThanOrEqual(4 * 65);
        },
      ),
      { seed, numRuns: 64 },
    );
  }, 120_000);
