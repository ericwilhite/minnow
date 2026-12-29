/**
 * The kept rows of a CTE (cte-rows.ts): every reader gets all of them in order, whenever it starts
 * and however slow the others are, from memory or from scratch pages, and everything goes back.
 */
import fc from "fast-check";
import { expect, it, vi } from "vitest";
import { createReach, CTE_ROWS_REACH } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { Governor } from "../memory/governor.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import { CteRows, rowsBudget } from "./cte-rows.js";
import { ANYNUM, BIG, DBL, INT, NUM, rowsOf, TEXT, vectorOf } from "./join-fixtures.js";
import type { Row, Value } from "./join-fixtures.js";
import type { Operator } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import { workLayout } from "./work-queue.js";

const KIB = 1024,
  MIB = 1024 * KIB;
const TYPES: readonly PhysicalType[] = [INT, TEXT, BIG, DBL, NUM, ANYNUM];
const nextTask = () => new Promise<void>((resolve) => setImmediate(resolve));

/** A value of `type`: NULL now and then, a text of up to `wide` bytes, a number past 38 digits. */
function valueOf(type: PhysicalType, at: number, wide: number): Value {
  if (at % 11 === 5) return null;
  if (type === TEXT) return String.fromCharCode(97 + (at % 26)).repeat((at * 7919) % (wide + 1));
  if (type === INT) return at;
  if (type === DBL) return at / 8;
  if (type === ANYNUM && at % 3 === 0) return 10n ** 40n + BigInt(at);
  return BigInt(at) * 1009n;
}
/** `ANYNUM` columns with numbers of any size, which the fixtures do not make. */
function batchOf(types: readonly PhysicalType[], rows: readonly Row[], skip: number): Batch {
  const picked = rows.flatMap((_, row) => (skip > 0 && row % skip === 0 ? [] : [row]));
  return {
    length: rows.length,
    columns: types.map((type, column) => {
      const values = rows.map((row) => row[column] ?? null);
      if (type !== ANYNUM) return vectorOf(type, values);
      const flat = vectorOf(
        type,
        values.map((value) => (value === null ? null : 0n)),
      );
      if (flat.form !== "flat" || flat.data.layout !== "decimal") throw new Error("Expected flat");
      return {
        ...flat,
        data: {
          ...flat.data,
          coefficients: {
            repr: "wide" as const,
            values: values.map((value) => (typeof value === "bigint" ? value : 0n)),
          },
        },
      };
    }),
    selection: skip > 0 ? { rows: Uint16Array.from(picked), count: picked.length } : null,
  };
}

/** Waits `pauses` tasks after each batch; `limit` rows end it, `failAt` rows fail it. */
class Reader implements Operator {
  readonly rows: Row[] = [];
  #pause: Promise<void> = Promise.resolve();
  constructor(
    readonly pauses: number,
    readonly limit: number,
    readonly failAt: number,
  ) {}
  get stopped() {
    return this.rows.length >= this.limit;
  }
  push(batch: Batch) {
    this.rows.push(...rowsOf(batch));
    if (this.rows.length >= this.failAt) throw new RangeError("a reader failed");
    if (this.pauses === 0) return "ready" as const;
    this.#pause = (async () => {
      for (let i = 0; i < this.pauses; i++) await nextTask();
    })();
    return "blocked" as const;
  }
  ready() {
    return this.#pause;
  }
  finish() {
    return undefined;
  }
  abort() {
    return undefined;
  }
}

async function kept(types: readonly PhysicalType[], capBytes: number) {
  const governor = new Governor(capBytes),
    spill = new MemorySpillService(),
    controller = new AbortController();
  const grant = await governor.admit({
    label: "cte",
    minimumBytes: workLayout(types).minimum,
    spillable: true,
  });
  const runtime = {
    request: { governor, spill, queryId: 1 },
    signal: controller.signal,
  } as unknown as QueryRuntime;
  return {
    governor,
    spill,
    controller,
    rows: new CteRows(types, grant, runtime, rowsBudget(capBytes)),
  };
}

it.each(seedsFor("next-cte-rows", [0xc7e1, 0xc7e2]))(
  "gives every reader every row in order (seed %i)",
  async (seed) => {
    const reach = createReach<string>("Kept rows of a CTE", CTE_ROWS_REACH);
    const reader = fc.record({
      start: fc.nat(12),
      pauses: fc.nat(3),
      limit: fc.oneof(
        { weight: 3, arbitrary: fc.constant(Infinity) },
        fc.integer({ min: 1, max: 900 }),
      ),
      failAt: fc.oneof(
        { weight: 6, arbitrary: fc.constant(Infinity) },
        fc.integer({ min: 1, max: 900 }),
      ),
    });
    await fc.assert(
      fc.asyncProperty(
        fc.array(fc.constantFrom(...TYPES), { minLength: 1, maxLength: 4 }),
        fc.array(
          fc.record({ rows: fc.integer({ min: 1, max: 700 }), skip: fc.constantFrom(0, 0, 2, 3) }),
          {
            maxLength: 6,
          },
        ),
        fc.constantFrom(8, 300, 4000, 400_000),
        fc.constantFrom(3 * MIB, 8 * MIB, 64 * MIB),
        fc.array(reader, { minLength: 1, maxLength: 4 }),
        fc.boolean(),
        async (types, sizes, wide, capBytes, readers, full) => {
          reach.beginHistory();
          const { governor, spill, rows } = await kept(types, capBytes),
            expected: Row[] = [];
          try {
            let at = 0,
              text = 0;
            for (const { rows: count, skip } of sizes) {
              const batch = batchOf(
                types,
                Array.from({ length: wide === 400_000 ? Math.ceil(count / 40) : count }, () => {
                  at++;
                  return types.map((type, column) => valueOf(type, at * 5 + column, wide));
                }),
                skip,
              );
              if ((batch.selection?.count ?? batch.length) === 0) continue;
              const given = rowsOf(batch);
              expected.push(...given);
              for (const row of given)
                for (const value of row) if (typeof value === "string") text += value.length;
              await rows.append(batch);
              if (skip > 0) reach.reach("some rows of a batch");
            }
            await rows.complete();
            expect(rows.started).toBe(expected.length > 0);
            if (rows.spilledBytes > 0) reach.reach("on scratch pages");
            else reach.reach(expected.length > 0 ? "in memory" : "no rows");
            // What does not fit is written, so memory stays near the limit whatever the rows take.
            expect(governor.usedBytes).toBeLessThan(capBytes / 16 + 3 * MIB);
            if (text > capBytes / 8) expect(rows.spilledBytes).toBeGreaterThan(0);
            // Another statement may have taken the rest of the memory.
            const other = full
              ? await governor.admit({ label: "other", minimumBytes: 1024, spillable: true })
              : null;
            for (let step = capBytes; other !== null && step >= 1024;)
              if (!other.tryGrow(step)) step = Math.floor(step / 2);
            let open = 0;
            await Promise.all(
              readers.map(async ({ start, pauses, limit, failAt }) => {
                for (let i = 0; i < start; i++) await nextTask();
                if (open > 0) reach.reach("reads beside another");
                open++;
                const sink = new Reader(pauses, limit, failAt);
                try {
                  await rows.read(sink, () => sink.stopped, new AbortController().signal);
                } catch (error) {
                  if ((error as { sqlState?: unknown }).sqlState === "53200") {
                    // Pages of wide rows, or no memory left: never otherwise.
                    expect(rows.spilledBytes).toBeGreaterThan(0);
                    expect(full || (wide === 400_000 && capBytes < 64 * MIB)).toBe(true);
                    reach.reach("no room for a reader");
                  } else {
                    expect(error).toBeInstanceOf(RangeError);
                    expect(sink.rows.length).toBeGreaterThanOrEqual(failAt);
                    reach.reach("a reader fails");
                  }
                  expect(sink.rows).toEqual(expected.slice(0, sink.rows.length));
                  return;
                } finally {
                  open--;
                }
                expect(sink.rows).toEqual(expected.slice(0, sink.rows.length));
                if (sink.rows.length < expected.length) {
                  expect(sink.rows.length).toBeGreaterThanOrEqual(limit);
                  reach.reach("a reader stops early");
                }
              }),
            );
            other?.close();
          } finally {
            await rows.close();
          }
          expect(governor.usedBytes).toBe(0);
          expect(spill.bytesInUse).toBe(0);
        },
      ),
      {
        seed,
        numRuns: 120,
        // Wide pages and no memory left: whether a drawn case has both, and a reader that asks
        // while no other gives its page back, is up to the scheduler.
        examples: [
          [
            [TEXT],
            [{ rows: 700, skip: 0 }],
            400_000,
            3 * MIB,
            [
              { start: 0, pauses: 3, limit: Infinity, failAt: Infinity },
              { start: 1, pauses: 3, limit: Infinity, failAt: Infinity },
              { start: 2, pauses: 3, limit: Infinity, failAt: Infinity },
            ],
            true,
          ],
        ],
      },
    );
    reach.assertReached();
  },
  60000,
);

it("closes only once the page a reader waits for has come", async () => {
  const { governor, spill, controller, rows } = await kept([TEXT], 16 * MIB);
  let reads = 0,
    arrive: () => void = () => undefined;
  const page = new Promise<void>((resolve) => {
    arrive = resolve;
  });
  const create = spill.create.bind(spill);
  spill.create = async (queryId) => {
    const file = await create(queryId),
      read = file.read.bind(file);
    file.read = async (ref) => {
      reads++;
      await page;
      return read(ref);
    };
    return file;
  };
  // One page, larger than the room of the queue: its text does not compress.
  let state = 7;
  const wide = Array.from({ length: 900_000 }, () => {
    state = (state * 48271) % 2147483647;
    return String.fromCharCode(33 + (state % 94));
  }).join("");
  await rows.append(batchOf([TEXT], [[wide]], 0));
  await rows.complete();
  expect(rows.spilledBytes).toBeGreaterThan(0);
  const sink = new Reader(0, Infinity, Infinity);
  const reading = Promise.resolve(rows.read(sink, () => false, controller.signal)).catch(
    (error: unknown) => error,
  );
  await vi.waitFor(() => {
    expect(reads).toBe(1);
  });
  const reserved = rows.grant.allocated;
  expect(reserved).toBeGreaterThan(900_000);
  controller.abort(new Error("cancelled"));
  expect(String(await reading)).toContain("cancel");
  // The page is still written into a buffer of the reader, which stays charged.
  expect(rows.grant.allocated).toBe(reserved);
  let closed = false;
  const closing = rows.close().then(() => {
    closed = true;
  });
  await nextTask();
  expect(closed).toBe(false);
  arrive();
  await closing;
  await rows.close();
  expect(governor.usedBytes).toBe(0);
  expect(spill.bytesInUse).toBe(0);
});
