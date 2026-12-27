/**
 * Small finished rows kept together (row-batch.ts). Rows kept by a checkpoint come back in the order they were written, each value as it was, whether
 * they went out alone or in a batch (row-batch.ts), as streamed fields or as vectors.
 */
import fc from "fast-check";
import { expect, it } from "vitest";
import { createReach, JSON_ROW_BATCH_REACH, ROW_OUTPUT_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import type { Batch, FlatVector } from "../vector/vector.js";
import {
  ANYNUM,
  BOOL,
  INT,
  TEXT,
  rowsOf,
  vectorOf,
  type Row,
  type Value,
} from "./join-fixtures.js";
import { BATCHED_ROW_BYTES, ROW_BATCH_BYTES, RowOutput } from "./row-batch.js";
import { JsonRecords, type StreamedJsonField } from "./json-records.js";
import { Charge, Pool, SpillIo } from "./spill-pool.js";
import { PageWriter, SpillFiles } from "./spill-pages.js";

const POOL = 4 << 20;
/** Past 128 bits a NUMERIC is a BigInt, which no page of several rows holds. */
const WIDE = 10n ** 45n + 7n;
const TYPES: readonly PhysicalType[] = [INT, TEXT, TEXT, ANYNUM, BOOL];

/** `value` in row `at` of a column; the rows before it are NULL. */
function cell(type: PhysicalType, value: Value, at: number): FlatVector {
  const wide = value === WIDE;
  const vector = vectorOf(type, [
    ...Array.from({ length: at }, () => null),
    wide ? 0n : value,
  ]) as FlatVector;
  if (!wide || vector.data.layout !== "decimal") return vector;
  const coefficients = {
    repr: "wide" as const,
    values: [...Array.from({ length: at }, () => 0n), WIDE],
  };
  return { ...vector, data: { ...vector.data, coefficients } };
}

/** A field read in pieces, held in memory or (`far`) only read. */
function streamed(type: PhysicalType, text: Value, far: boolean): StreamedJsonField {
  const bytes = new TextEncoder().encode(typeof text === "string" ? text : "");
  const cut = bytes.length >> 1;
  const parts = [bytes.subarray(0, cut), bytes.subarray(cut)];
  return {
    stream: true,
    type,
    length: text === null ? null : bytes.length,
    ...(far ? {} : { parts }),
    read: async (visit) => {
      for (const part of parts) await visit(part);
    },
  };
}

it.each(seedsFor("next-json-row-batch", [0xba7c, 0xba7d]))(
  "gives back what was written, in order (seed %i)",
  async (seed) => {
    const reach = createReach<string>("checkpoint row batches", JSON_ROW_BATCH_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.nat({ max: 900 }),
        fc.constantFrom(0, 12, 300, BATCHED_ROW_BYTES),
        fc.constantFrom(0, 3, 40),
        fc.boolean(),
        fc.constantFrom(1, 1, 3, 300),
        fc.constantFrom(INT, TEXT),
        fc.nat({ max: 2 }),
        fc.nat({ max: 0xffff }),
        async (count, width, unusual, batched, copies, extra, source, salt) => {
          reach.beginHistory();
          let state = salt * 2 + 1;
          const random = (below: number) => {
            state = (Math.imul(state, 1103515245) + 12345) >>> 0;
            return (state >>> 8) % below;
          };
          const row = (id: number): Row => {
            const odd = unusual > 0 && random(unusual) === 0 ? random(4) : -1;
            const text = odd === 0 ? 70_000 : odd === 1 ? BATCHED_ROW_BYTES + 1 : random(width + 1);
            return [
              odd === 2 ? null : id,
              odd === 2 ? null : "é".repeat(text >> 1) + "x".repeat(text & 1),
              `after ${String(id)}`,
              odd === 3 ? WIDE : BigInt(random(1000)),
              random(3) === 0 ? null : random(2) === 0,
            ];
          };
          const input = Array.from({ length: count }, (_, id) => row(id));
          // More columns leave a page less room for rows, and at last none. A text column takes
          // room even for no rows.
          const types = [...TYPES, ...Array.from({ length: copies - 1 }, () => extra)];
          const governor = new Governor(16 << 20),
            spill = new MemorySpillService();
          const grant = await governor.admit({
            label: "row batches",
            minimumBytes: POOL,
            spillable: true,
          });
          const pool = new Pool(new Charge(grant), POOL),
            pages = new PageWriter(pool, 16384);
          const files = new SpillFiles(spill, 1, {
            allocate: () => false,
            free: () => {
              throw new Error("No write cache");
            },
          });
          const io = new SpillIo(pool, files, pages, { grant, queryId: 1 }, () => undefined);
          const held = () => pool.used - pages.retainedBytes;
          const idle = held();
          const records = [
            new JsonRecords(io, spill, types, undefined, batched),
            new JsonRecords(io, spill, types, undefined, batched),
          ] as const;
          const write = async (target: JsonRecords, values: Row) => {
            const cells = [
              ...values,
              ...Array.from({ length: copies - 1 }, () => (extra === INT ? 5 : "")),
            ];
            const columns = cells.map((value, c) => cell(types[c] ?? INT, value, 1));
            if (source === 0) return target.write(columns, 1);
            // A group's key comes from a batch, its finished values one by one.
            const far = source === 2 && random(4) === 0;
            const [id, , , ...rest] = cells.map((value, c) => cell(types[c] ?? INT, value, 0));
            const [key] = columns;
            if (id === undefined || key === undefined) throw new Error("Missing cell");
            const text = streamed(TEXT, values[1] ?? null, far);
            const more = streamed(TEXT, values[2] ?? null, false);
            reach.reach(far ? "streamed from a file" : "streamed from memory");
            return target.writeStreamed([key, text, more, ...rest], 1, 1);
          };
          try {
            // Half of the rows are written, saved and copied, as a resumed phase does.
            const half = count >> 1;
            for (const values of input.slice(0, half)) await write(records[0], values);
            await records[0].seal();
            await records[0].copyTo(records[1], io);
            for (const values of input.slice(half)) await write(records[1], values);
            await records[1].seal();
            expect(held()).toBe(idle);
            expect(records[1].rowCount).toBe(count);
            const output: Row[] = [];
            const prepaid = records[1].retainedBytes;
            expect(pool.allocate(prepaid)).toBe(true);
            let alone = 0,
              together = 0;
            await records[1].read(io, prepaid, async (columns, length) => {
              if (length > 1) together++;
              else alone++;
              output.push(...rowsOf({ columns, length, selection: null }));
            });
            pool.free(prepaid);
            expect(held()).toBe(idle);
            expect(output.map((cells) => cells.slice(0, TYPES.length))).toEqual(input);
            if (!batched || copies === 300) expect(together).toBe(0);
            // Small rows must not come back one at a time.
            else if (unusual === 0 && width <= 300 && source !== 2)
              expect(alone + together).toBeLessThan(40);
            reach.reach(batched ? "batched" : "not batched");
            if (copies === 300) reach.reach(extra === INT ? "many columns" : "many text columns");
            if (count > half && half > 0) reach.reach("copied, then more rows");
            if (together > 0 && alone > 0) reach.reach("small rows and others");
            if (input.some((cells) => cells[1] === null)) reach.reach("NULL");
            if (input.some((cells) => cells[3] === WIDE)) reach.reach("wide number");
            if (input.some((cells) => String(cells[1]).length > 30_000)) reach.reach("large value");
            if (count === 0) reach.reach("no rows");
          } finally {
            await Promise.allSettled(records.map((r) => r.close()));
            await files.closeAll();
            pages.close();
            pool.settle();
            pool.close();
            expect(grant.allocated).toBe(0);
            grant.close();
            expect(governor.usedBytes).toBe(0);
            expect(spill.bytesInUse).toBe(0);
          }
        },
      ),
      { seed, numRuns: 40, examples: [[0, 0, 0, true, 1, INT, 0, 0]] },
    );
    reach.assertReached();
  },
  120_000,
);

it.each(seedsFor("next-row-output", [0xba7e]))(
  "hands groups on in batches, in order, with or without room for one (seed %i)",
  async (seed) => {
    const reach = createReach<string>("row output", ROW_OUTPUT_REACH);
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.constantFrom(0, 5, 5, 5, 300, BATCHED_ROW_BYTES, BATCHED_ROW_BYTES + 1, -1), {
          maxLength: 700,
          size: "max",
        }),
        fc.boolean(),
        async (widths, room) => {
          reach.beginHistory();
          const governor = new Governor(16 << 20);
          const size = room ? ROW_BATCH_BYTES : 1024;
          const grant = await governor.admit({
            label: "row output",
            minimumBytes: size,
            spillable: true,
          });
          const pool = new Pool(new Charge(grant), size);
          const types = [INT, TEXT, ANYNUM];
          const input = widths.map((width, id): Row => [
            id,
            width < 0 ? null : "w".repeat(width),
            width < 0 ? WIDE : 3n,
          ]);
          const output: Row[] = [];
          let pushes = 0;
          let held: Batch | null = null;
          const settle = () => {
            // The rows are read only now: until the downstream is ready they must not change.
            if (held !== null) output.push(...rowsOf(held));
            held = null;
          };
          const rows = new RowOutput(types, pool, {
            push: (batch) => {
              expect(held).toBeNull();
              pushes++;
              held = batch;
              return "blocked";
            },
            ready: async () => {
              for (let turn = 0; turn < 20; turn++) await Promise.resolve();
              settle();
            },
            finish: () => undefined,
            abort: () => undefined,
          });
          for (const values of input)
            await rows.push(values.map((value, c) => cell(types[c] ?? INT, value, 0)));
          await rows.flush();
          rows.close();
          expect(output).toEqual(input);
          expect(pool.used).toBe(0);
          pool.close();
          grant.close();
          const alone = widths.filter((width) => width < 0 || width > BATCHED_ROW_BYTES).length;
          if (!room) expect(pushes).toBe(input.length);
          else if (alone === 0 && Math.max(0, ...widths) <= 5)
            expect(pushes).toBeLessThanOrEqual(1 + (input.length >> 6));
          reach.reach(room ? "batches" : "no room for a batch");
          if (room && alone > 0 && pushes > alone) reach.reach("a large row between small ones");
        },
      ),
      { seed, numRuns: 60, examples: [[Array.from({ length: 700 }, () => 5), true]] },
    );
    reach.assertReached();
  },
  120_000,
);
