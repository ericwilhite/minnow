/** Emitting fewer rows does not bound chunk() decode for wide intervals. */
import fc from "fast-check";
import { expect, it } from "vitest";
import { seedsFor } from "../../testing/seeds.js";
import { createReach } from "../../testing/reach.js";
import { Governor, MemoryAdmissionError } from "../memory/governor.js";
import { MAX_BLOB_BYTES } from "../storage/extents.js";
import { PageBudgetError } from "./reader.js";
import { INT32_MAX, type PhysicalType } from "../types.js";
import { boundSource } from "./read-bounds.js";

it.each(seedsFor("next-legacy-memory-minimum", [0xc41d, 0xc41e]))(
  "conservatively sizes the legacy interval without probing its unbounded decoder (seed %i)",
  async (seed) => {
    const reach = createReach("legacy memory minimum", [
      "empty",
      "fixed",
      "variable",
      "limit-prefix",
      "fits",
      "over-cap",
      "no-probe",
    ]);
    await fc.assert(
      fc.asyncProperty(
        fc.constantFrom(0, 1, 2048, 4096),
        fc.integer({ min: 1, max: 8 }),
        fc.boolean(),
        fc.boolean(),
        fc.boolean(),
        async (rows, columns, variable, prefix, largeCap) => {
          reach.beginHistory();
          let touched = false;
          const kinds: PhysicalType[] = Array.from({ length: columns }, () =>
            variable ? { kind: "text" } : { kind: "int32", bits: 32 },
          );
          const view = {
            pages: {
              peek() {
                touched = true;
                throw new Error("sizing must not probe a memory value");
              },
              read() {
                touched = true;
                throw new Error("sizing must not read a memory value");
              },
            },
            table: () => ({
              columns: kinds.map((_, id) => ({ id })),
              segments: [{ kind: "memory" as const, rowCount: rows, liveRowCount: rows }],
            }),
          };
          const gov = new Governor(largeCap ? 2 ** 47 : 16 * 1024 * 1024),
            source = {
              id: 1,
              tableId: 1,
              columns: kinds.map((_, id) => id),
              types: kinds,
              windowBytes: 0,
              stagingBytes: 4096,
              rows: prefix ? 1 : null,
            };
          let bound: Awaited<ReturnType<typeof boundSource>> | null = null;
          try {
            bound = await boundSource(view, source, gov, new AbortController().signal, 4096);
          } catch (error) {
            expect(error).toBeInstanceOf(MemoryAdmissionError);
            if (!(error instanceof MemoryAdmissionError)) throw error;
            expect(error.label).toBe("read-step/legacy-memory-interval");
            expect(error.bytes).toBeGreaterThan(error.capacity);
            reach.reach("over-cap");
          }
          if (bound !== null) {
            expect(Number.isSafeInteger(bound.bytes)).toBe(true);
            expect(bound.bytes).toBeLessThanOrEqual(gov.capBytes);
            if (rows > 0) {
              expect(bound.bytes).toBeGreaterThanOrEqual(columns * 64 * 1024 * 1024);
              if (variable)
                expect(
                  bound.bytes,
                  "legacy minimum must count full logical values, not one blob",
                ).toBeGreaterThanOrEqual(8 * Math.min(2048, rows) * columns * INT32_MAX);
            } else {
              expect(bound.bytes).toBe(0);
              reach.reach("empty");
            }
            reach.reach("fits");
          }
          expect(touched).toBe(false);
          expect(gov.usedBytes).toBe(0);
          reach.reach("no-probe");
          reach.reach(variable ? "variable" : "fixed");
          if (prefix) reach.reach("limit-prefix");
        },
      ),
      {
        seed,
        numRuns: 32,
        examples: [
          [0, 1, true, true, false],
          [2048, 1, true, true, false],
          [2048, 1, false, false, true],
          [2048, 1, true, true, true],
        ],
      },
    );
    reach.assertReached();
  },
);

it("admits preferred memory-sizing capacity without retry and terminates retries under pressure or tight caps", async () => {
  const workCharge = 2 * MAX_BLOB_BYTES + 512 * 1024 + 2048;
  const makeView = (
    chargeBytes: number,
    attempts: number[],
    onSummary?: (cap: number) => void,
  ) => ({
    pages: {
      peek: () => null,
      read: () => {
        throw new Error("unexpected page read");
      },
    },
    table: () => ({
      columns: [{ id: 1 }, { id: 2 }],
      segments: [
        {
          kind: "memory" as const,
          rowCount: 4096,
          liveRowCount: 4096,
          readHint: () => {
            throw new Error("expected readSummary");
          },
          readSummary: (
            _req: { columns: readonly number[]; chunk: number; rows: number },
            ctx: { budget: { allocate(n: number): boolean; free(n: number): void } },
          ) => {
            attempts.push(chargeBytes);
            onSummary?.(chargeBytes);
            if (!ctx.budget.allocate(chargeBytes)) throw new PageBudgetError(chargeBytes);
            ctx.budget.free(chargeBytes);
            return {
              rowBytes: 64,
              totalBytes: 4096 * 64,
              residentBytes: 4 * 1024 * 1024,
              scratchBytes: chargeBytes,
              ioBytes: MAX_BLOB_BYTES,
            };
          },
        },
      ],
    }),
  });
  const source = {
    id: 1,
    tableId: 1,
    columns: [1, 2],
    types: [{ kind: "int32" as const, bits: 32 as const }, { kind: "text" as const }],
    windowBytes: 0,
    stagingBytes: 4096,
    rows: null,
  };

  // Warm path: unretained memory segment fits in the preferred non-blocking grant on attempt 1.
  const warmAttempts: number[] = [];
  const warmGov = new Governor(32 * 1024 * 1024);
  const warmBound = await boundSource(
    makeView(workCharge, warmAttempts),
    source,
    warmGov,
    new AbortController().signal,
    4096,
  );
  expect(warmAttempts).toHaveLength(1);
  expect(warmBound.unretainedMemory).toBe(true);
  expect(warmGov.usedBytes).toBe(0);

  // Under memory pressure: preferred grant is unavailable, falls back to 64 KiB and succeeds for retained work.
  const pressureAttempts: number[] = [];
  const pressureGov = new Governor(8 * 1024 * 1024);
  const blocker = pressureGov.tryAdmit({
    label: "other",
    minimumBytes: 7 * 1024 * 1024,
    spillable: false,
  });
  expect(blocker).not.toBeNull();
  try {
    const pressureBound = await boundSource(
      makeView(8192, pressureAttempts),
      source,
      pressureGov,
      new AbortController().signal,
      4096,
    );
    expect(pressureAttempts).toHaveLength(1);
    expect(pressureBound.bytes).toBeGreaterThan(0);
  } finally {
    blocker?.close();
  }
  expect(pressureGov.usedBytes).toBe(0);

  // Exceeding preferredMemCapacity: retries past preferred capacity and succeeds cleanly.
  const hugeCharge = 4 * 1024 * 1024;
  const retryAttempts: number[] = [];
  const retryGov = new Governor(16 * 1024 * 1024);
  const retryBound = await boundSource(
    makeView(hugeCharge, retryAttempts),
    source,
    retryGov,
    new AbortController().signal,
    4096,
  );
  expect(retryAttempts).toHaveLength(2);
  expect(retryBound.bytes).toBeGreaterThan(0);
  expect(retryGov.usedBytes).toBe(0);

  // Exceeding capBytes: terminates with MemoryAdmissionError instead of looping.
  const capAttempts: number[] = [];
  const tightGov = new Governor(4 * 1024 * 1024);
  await expect(
    boundSource(
      makeView(5 * 1024 * 1024, capAttempts),
      source,
      tightGov,
      new AbortController().signal,
      4096,
    ),
  ).rejects.toThrow(MemoryAdmissionError);
  expect(capAttempts.length).toBeLessThanOrEqual(2);
  expect(tightGov.usedBytes).toBe(0);
});

it("caches unchanged memory-segment bounds across snapshots and invalidates on id, epoch, schema, retained, completeness, rows, or pressure", async () => {
  const workCharge = 2 * MAX_BLOB_BYTES + 512 * 1024 + 2048;
  let summaryCalls = 0;
  let segId = 101;
  let epoch = 1;
  let schema = 1;
  let retained = false;
  let rowCount = 4096;
  let rowBytes = 64;
  let published = false;
  const pages = {
    peek: () => null,
    read: () => {
      throw new Error("unexpected page read");
    },
  };
  const view = {
    pages,
    table: () => ({
      columns: [{ id: 1 }, { id: 2 }],
      segments: [
        {
          kind: "memory" as const,
          rowCount,
          liveRowCount: rowCount,
          sizingIdentity: () => (published ? null : { id: segId, epoch, schema, retained }),
          readHint: () => {
            throw new Error("expected readSummary");
          },
          readSummary: (
            req: { columns: readonly number[]; chunk: number; rows: number },
            ctx: { budget: { allocate(n: number): boolean; free(n: number): void } },
          ) => {
            summaryCalls++;
            if (!retained) {
              if (!ctx.budget.allocate(workCharge)) throw new PageBudgetError(workCharge);
              ctx.budget.free(workCharge);
            }
            return {
              rowBytes,
              totalBytes: req.rows * rowBytes,
              residentBytes: retained ? 0 : 4 * 1024 * 1024,
              scratchBytes: retained ? 4096 : workCharge,
              ioBytes: MAX_BLOB_BYTES,
            };
          },
        },
      ],
    }),
  };
  const makeSource = (rows: number | null = null) => ({
    id: 1,
    tableId: 1,
    columns: [1, 2],
    types: [{ kind: "int32" as const, bits: 32 as const }, { kind: "text" as const }],
    windowBytes: 0,
    stagingBytes: 4096,
    rows,
  });
  const source = makeSource(null);
  const gov = new Governor(32 * 1024 * 1024);

  // First sizing misses and calls readSummary once.
  const first = await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(1);
  expect(first.hasMemorySegment).toBe(true);
  expect(first.unretainedMemory).toBe(true);

  // Repeated sizing of the unchanged segment hits synchronously without calling readSummary.
  const secondMaybe = boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(secondMaybe instanceof Promise).toBe(false);
  const second = await secondMaybe;
  expect(summaryCalls).toBe(1);
  expect(second).toEqual(first);

  // Memtable id change (same tableId, epoch, schema, rowCount) invalidates the cache.
  segId = 102;
  rowBytes = 6000;
  const afterId = await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(2);
  expect(afterId.bytes).toBeGreaterThan(first.bytes);

  // Epoch bump (append / truncate) invalidates the cache.
  epoch++;
  rowBytes = 8192;
  const afterEpoch = await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(3);
  expect(afterEpoch.bytes).toBeGreaterThan(afterId.bytes);

  // Schema identity change (ALTER TABLE, including after rollback) invalidates the cache.
  schema++;
  await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(4);

  // Retention toggle invalidates the cache and flips unretainedMemory.
  retained = true;
  const afterRetained = await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(5);
  expect(afterRetained.unretainedMemory).toBeUndefined();
  expect(afterRetained.bytes).toBeLessThan(afterEpoch.bytes);
  retained = false;

  // Prefix rows change (`LIMIT 10` vs `LIMIT 100` on same segment) invalidates the cache.
  rowBytes = 64;
  const lim10Partial = await boundSource(
    view,
    makeSource(10),
    gov,
    new AbortController().signal,
    65536,
  );
  expect(summaryCalls).toBe(6);
  const lim100Partial = await boundSource(
    view,
    makeSource(100),
    gov,
    new AbortController().signal,
    65536,
  );
  expect(summaryCalls).toBe(7);
  expect(lim100Partial.valueBytes ?? 0).toBeGreaterThan(lim10Partial.valueBytes ?? 0);

  // Completeness (`rows === segment.rowCount` vs `rows < segment.rowCount`) invalidates the cache
  // even when `rows` is identical (10), because partial scans apply the `target` floor.
  rowCount = 10;
  const lim10Complete = await boundSource(
    view,
    makeSource(10),
    gov,
    new AbortController().signal,
    65536,
  );
  expect(summaryCalls).toBe(8);
  expect(lim10Complete.bytes).toBeLessThan(lim10Partial.bytes);
  rowCount = 4096;

  // Publication (`sizingIdentity() === null`) bypasses the cache.
  published = true;
  await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(9);
  published = false;

  // Tight governor cap below minSizingCap misses the cache and still throws MemoryAdmissionError.
  const tinyGov = new Governor(1024 * 1024);
  await expect(
    boundSource(view, source, tinyGov, new AbortController().signal, 4096),
  ).rejects.toThrow(MemoryAdmissionError);
  expect(summaryCalls).toBe(11);
  expect(gov.usedBytes).toBe(0);
  expect(tinyGov.usedBytes).toBe(0);

  // Bounded eviction: > 2048 distinct epochs remain bounded without leaking.
  for (let e = 10; e < 2100; e++) {
    epoch = e;
    rowCount = 4096;
    await boundSource(view, source, gov, new AbortController().signal, 4096);
  }
  const callsAfterEviction = summaryCalls;
  // Earliest epoch (10) was evicted and must re-size.
  epoch = 10;
  await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(callsAfterEviction + 1);
  // Most recent epoch (2099) is still cached.
  epoch = 2099;
  await boundSource(view, source, gov, new AbortController().signal, 4096);
  expect(summaryCalls).toBe(callsAfterEviction + 1);
});
