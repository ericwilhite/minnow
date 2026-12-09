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
 * The bound the replay suite allows (testing/replay-admission.test-support.ts) is too wide to
 * see a key batch charged at twice its keys (round 3's: 0.5 MiB over a 1 MiB batch, and under
 * for keys just past a power of two); this checks it alone.
 */
import fc from "fast-check";
import { afterAll, beforeAll, expect, it } from "vitest";
import type { TableDef } from "../access/catalog.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { createReach, LIVE_KEY_PAST_TARGET_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { setInt128 } from "../vector/int128.js";
import { BATCH_TARGET_BYTES, type FlatVector, type Vector } from "../vector/vector.js";
import { need } from "./bytes.js";
import {
  keyBytes,
  leafBytes,
  liveKeyBatchBytes,
  replayEntryBytes,
  type StepTable,
} from "./step-charge.js";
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

/**
 * A live insert step's key batch (LIVE_KEY_BATCH_UNADMITTED_GROWTH, `liveKeyBatchBytes`): the live
 * writer's batch, at its first 4 KiB and 65 offsets as each step begins (write/transaction.ts
 * `#encode` resets it), encodes the step's keys one index after another, each `encodeKeyBatch`
 * resetting the writer first. Its growth beyond those first buffers must be within the charge,
 * which sizes it from the widest index's live key bound (`keyBytes`). The engine's own step
 * property (write/live-key-batch.test.ts) cannot see the batch's terms apart from the step's other
 * slack; this checks them alone: 66 to 128 short keys grow only the offsets, past the 65 they
 * start with, and keys of 512 to 768 KiB grow the writer to 1 MiB beside its replaced 512 KiB.
 */
for (const seed of seedsFor("next-live-key-batch-alone", [0x7a11, 0x7a12]))
  it(`charges a live step's key batch what it holds (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.oneof(
          fc.record({
            count: fc.integer({ min: 1, max: 2048 }),
            length: fc.integer({ min: 0, max: 8192 }),
          }),
          fc.record({
            count: fc.integer({ min: 66, max: 110 }),
            length: fc.integer({ min: 0, max: 1 }),
          }),
          fc
            .record({
              count: fc.integer({ min: 64, max: 256 }),
              total: fc.integer({ min: 530_000, max: 780_000 }),
            })
            .map(({ count, total }) => ({ count, length: Math.floor(total / count) })),
        ),
        fc.integer({ min: 0, max: 64 }),
        ({ count, length }, spread) => {
          const values = Array.from({ length: count }, (_, k) =>
            String(k).padEnd(length + ((k * 7919) % (spread + 1)), "x"),
          );
          const columns = [ints(Array.from({ length: count }, (_, k) => k)), texts(values)];
          const step: StepTable = {
            def,
            invalid: () => false,
            live: () => undefined,
            memtableRows: undefined,
            key: (input, columnId) =>
              need(input[def.columns.findIndex((candidate) => candidate.id === columnId)]),
          };
          const plan = { rows: null, from: 0, count };
          let widest = 0;
          for (const index of def.indexes)
            widest = Math.max(widest, keyBytes(step, columns, plan, index.columnIds));
          const charged = liveKeyBatchBytes(step, columns, plan, widest);
          const { charge, peak } = counting();
          const keys = new KeyBatch(charge);
          for (const index of def.indexes) {
            const keyColumns = index.columnIds.map((id) => ({
              vector: step.key(columns, id),
              direction: "asc" as const,
              nulls: "first" as const,
            }));
            for (let from = 0; from < count;)
              from += encodeKeyBatch(
                "equality",
                keyColumns,
                { length: count, selection: null },
                keys,
                from,
              ).encoded;
          }
          keys.close();
          expect(
            peak() - (4096 + 4 * 65),
            "the charge covers what the batch holds past its first buffers",
          ).toBeLessThanOrEqual(charged);
          // Every key here is within the batch target, so the keys are encoded a target at a time:
          // the writer never holds more than the target beside its replaced half. Its charge was
          // the step's keys taken as one key once they passed the target (2,048 keys of 8 KiB:
          // 67,178,500 B for 1,576,704 B).
          expect(
            charged - (count + 1 > 65 ? 4 * (count + 1) : 0),
            "a step of keys within the target is charged at most a full batch",
          ).toBeLessThanOrEqual(BATCH_TARGET_BYTES + BATCH_TARGET_BYTES / 2 - 4096);
        },
      ),
      { seed, numRuns: 200 },
    );
  }, 300_000);

const pastTarget = createReach("live key past the target", LIVE_KEY_PAST_TARGET_REACH);

/** One bytea value per row of `length` bytes, `zeros` of every three of them 0x00. */
function bytesColumn(rows: number, length: number, zeros: number): FlatVector {
  const offsets = Int32Array.from({ length: rows + 1 }, (_, k) => k * length);
  const bytes = new Uint8Array(rows * length);
  for (let b = 0; b < bytes.length; b++) bytes[b] = b % 3 < zeros ? 0 : 97 + (b % 26);
  return {
    form: "flat",
    type: { kind: "bytes" },
    length: rows,
    validity: null,
    data: { layout: "varlen", bytes, offsets },
  };
}

/** A NUMERIC column of 39-digit coefficients at scale 1,000 (a 27 B key with its header), or a uuid
 * column (17 B), with a NULL where `values` has one. */
function wideFixed(kind: "numeric" | "uuid", values: ReadonlyArray<number | null>): FlatVector {
  const n = values.length;
  const bits = new Uint32Array(Math.ceil(n / 32));
  values.forEach((v, k) => {
    if (v !== null) bits[k >>> 5] = (bits[k >>> 5] ?? 0) | (1 << (k & 31));
  });
  const validity = values.includes(null) ? bits : null;
  if (kind === "uuid")
    return {
      form: "flat",
      type: { kind: "uuid" },
      length: n,
      validity,
      data: { layout: "fixed16", bytes: new Uint8Array(16 * n).fill(0x5a) },
    };
  const limbs = new Uint32Array(4 * n);
  values.forEach((_, k) => setInt128(limbs, k, -(2n ** 127n - 1n) + BigInt(k)));
  return {
    form: "flat",
    type: { kind: "decimal", precision: null, scale: null },
    length: n,
    validity,
    data: {
      layout: "decimal",
      scale: null,
      scales: Uint16Array.from(values, () => 1000),
      coefficients: { repr: "int128", limbs },
      specials: null,
    },
  };
}

/**
 * A key past the batch target (LIVE_KEY_PAST_TARGET, `keyWriterBytes`): once a key passes it,
 * `KeyWriter.#ensure` grows the writer to exactly what each later column needs, each new buffer
 * beside the one it replaces, so the batch holds up to twice the key; it was charged its bound plus
 * half a power of two (a bytea of 1 MiB − 32 zero bytes, escaped to twice its length, and an INT:
 * 4,190,092 B held, 3,141,632 B charged). Only a foreign key's child key or a tuple with a NULL
 * passes the target (an index limit counts neither): a bytea of 300,000 to 1,100,000 bytes, none to
 * all of them 0x00, with one to three INT, text, NUMERIC or uuid columns after it or before it, any
 * of them NULL, as an index's key or an enforced foreign key's child key, over one or two rows. A
 * NUMERIC at 128 bits (27 B with its header) and a uuid (17 B) are the widest fixed-width values
 * the 32 B a column covers (`largestKeyBytes`); with INT and text alone, 3 B a column passed. And
 * no more than twice its largest key and 32 B a column: the key is sized at its encoded length
 * (each 0x00 two bytes), not at the live bound's twice its bytes, which charged one 8 MiB text
 * value ending a tuple four times what it held (33,550,400 B for 8,388,612 B).
 */
for (const seed of seedsFor("next-live-key-past-target", [0x7a21, 0x7a22]))
  it(`charges a key past the batch target what it holds (seed ${String(seed)})`, () => {
    fc.assert(
      fc.property(
        fc.record({
          rows: fc.integer({ min: 1, max: 2 }),
          length: fc.integer({ min: 300_000, max: 1_100_000 }),
          zeros: fc.integer({ min: 0, max: 3 }),
          rest: fc.array(
            fc.record({
              kind: fc.constantFrom(
                "int" as const,
                "text" as const,
                "numeric" as const,
                "uuid" as const,
              ),
              isNull: fc.boolean(),
            }),
            { minLength: 1, maxLength: 3 },
          ),
          foreignKey: fc.boolean(),
          last: fc.boolean(),
        }),
        ({ rows, length, zeros, rest, foreignKey, last }) => {
          pastTarget.beginHistory();
          const others = rest.map(({ kind, isNull }) => {
            const values = Array.from({ length: rows }, (_, k) => (isNull ? null : k));
            return kind === "text"
              ? texts(values.map((v) => (v === null ? null : `t${String(v)}`)))
              : kind === "int"
                ? ints(values)
                : wideFixed(kind, values);
          });
          const large = bytesColumn(rows, length, zeros);
          const columns: Vector[] = last ? [...others, large] : [large, ...others];
          const ids = columns.map((_, c) => c);
          const step = {
            def: {
              indexes: foreignKey ? [] : [{ id: 1, columnIds: ids }],
              foreignKeys: foreignKey ? [{ enforced: true, columnIds: ids }] : [],
            },
            invalid: () => false,
            live: () => undefined,
            memtableRows: undefined,
            key: (input: readonly Vector[], id: number) => need(input[id]),
          } as unknown as StepTable;
          const plan = { rows: null, from: 0, count: rows };
          const charged = liveKeyBatchBytes(
            step,
            columns,
            plan,
            foreignKey ? 0 : keyBytes(step, columns, plan, ids),
          );
          let held = 0,
            peak = 0,
            grown = 0;
          const keys = new KeyBatch({
            allocate(bytes: number): boolean {
              if (bytes > BATCH_TARGET_BYTES) grown++;
              held += bytes;
              peak = Math.max(peak, held);
              return true;
            },
            free(bytes: number): void {
              held -= bytes;
            },
          });
          const keyColumns = columns.map((vector) => ({
            vector,
            direction: "asc" as const,
            nulls: "first" as const,
          }));
          let largest = 0;
          for (let from = 0; from < rows;) {
            const result = encodeKeyBatch(
              "equality",
              keyColumns,
              { length: rows, selection: null },
              keys,
              from,
            );
            for (let k = 0; k < result.encoded; k++)
              largest = Math.max(largest, (keys.offsets[k + 1] ?? 0) - (keys.offsets[k] ?? 0));
            from += result.encoded;
          }
          keys.close();
          if (largest > BATCH_TARGET_BYTES) {
            pastTarget.reach("a key passes the batch target");
            if (grown > rows) pastTarget.reach("a later column regrows a key past the target");
            if (!last && rest.some((r) => r.isNull))
              pastTarget.reach("a NULL follows a key past the target");
            if (foreignKey) pastTarget.reach("a foreign key's child key passes the target");
            if (zeros === 0) pastTarget.reach("a key past the target holds no 0x00 byte");
            if (last) pastTarget.reach("a key past the target ends its tuple");
            if (rest.some((r) => r.kind === "numeric" || r.kind === "uuid"))
              pastTarget.reach("a NUMERIC or uuid column shares a key past the target");
            expect(
              charged,
              "a key past the target is charged at most twice its encoded length and 32 B a column",
            ).toBeLessThanOrEqual(2 * largest + 32 * columns.length);
          }
          expect(
            peak - (4096 + 4 * 65),
            "the charge covers what the batch holds past its first buffers",
          ).toBeLessThanOrEqual(charged);
        },
      ),
      { seed, numRuns: 48 },
    );
  }, 300_000);

it("reaches the past-target key states it checks", () => {
  pastTarget.assertReached();
});
