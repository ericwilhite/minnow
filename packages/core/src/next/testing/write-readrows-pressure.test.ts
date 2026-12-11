/**
 * Deterministic pressure, exhaustion, cancellation, and cleanup tests for write-path `readRows()`
 * (`TableWriterImpl.#update`, `TableWriterImpl.#delete`, `StatementImpl.#backfill`) over flushed
 * `GroupSegment` rows under concurrent read pressure.
 *
 * Law:
 * - GOVERNOR-WAIT-POLICY point 5 (`next/memory/README.md`): a write statement whose `readRows()`
 *   cannot fit immediately in `shared.budget` because concurrent readers reclaimed idle credit or
 *   hold transient memory must obtain room (grow / borrow idle forecasts / wait in the session
 *   tier bounded by `StatementImpl.waitingHoldings()`) and complete cleanly once finite holders
 *   release, never throwing an untyped `ReadDeniedError` or `PageBudgetError`.
 * - Genuine memory-cap exhaustion must surface a typed `MemoryAdmissionError` (`sqlState: "53200"`,
 *   `code: "MINNOW_MEMORY_ADMISSION"`) with clean rollback and zero leaked governor bytes.
 * - Cancellation (`AbortSignal`) during a retry wait must end promptly with SQLSTATE `57014`,
 *   clean rollback, and zero leaked governor bytes.
 * - `write/rows.ts` must settle already-started segment reads and free every workspace/gathered
 *   byte on error so retries start with zero leaked bytes.
 */
import { afterEach, describe, expect, it } from "vitest";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { Governor, MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { CancelledError } from "../owner/errors.js";
import type { ByteBudget } from "../storage/extents.js";
import { ReadDeniedError } from "../storage/extents.js";
import { need } from "../write/bytes.js";
import type { WritePathImpl } from "../write/engine.js";
import { readIndexedRows, readRowRoots } from "../write/rows.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  locators,
  rowsOf,
  rules,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";
import type { TableSnapshotImpl } from "../write/view.js";

const MiB = 1 << 20;
const PENDING = Symbol("pending");

const within = <T>(work: Promise<T>, ms: number) =>
  Promise.race([
    work,
    new Promise<typeof PENDING>((resolve) => {
      setTimeout(() => {
        resolve(PENDING);
      }, ms);
    }),
  ]);

const sortedBalances = (rows: ReadonlyArray<readonly unknown[]>) =>
  [...rows]
    .map((r) => [Number(r[0]), Number(r[1])] as [number, number])
    .sort((a, b) => a[0] - b[0]);

afterEach(() => {
  Governor.stallAfterMs = null;
});

/**
 * Opens a write path with rows 1..2 flushed into a cold durable `GroupSegment` (segment 0,
 * locators 0 and 1) and rows 3..4 in a live memtable (segment 1).
 */
async function setupFlushedTable(capBytes = 32 * MiB) {
  Governor.stallAfterMs = 5_000;
  const harness = new Harness("strict", "memory", 2);
  const governor = new Governor(capBytes);
  Object.defineProperty(harness, "governor", { value: governor });
  let path: WritePathImpl = await harness.open();
  let tableId = 0;
  await autocommit(path, async (s) => {
    tableId =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput(
            "accounts",
            [column("id", INT, false), column("bal", INT, false), column("payload", TEXT, false)],
            { primaryKey: [0] },
          ),
        })
      ).id ?? 0;
  });
  await autocommit(path, (s) =>
    s
      .table(tableId)
      .insert(
        batch(ints([1, 2]), ints([100, -100]), texts(["a".repeat(120), "b".repeat(120)])),
        null,
      ),
  );
  await autocommit(path, (s) =>
    s
      .table(tableId)
      .insert(
        batch(ints([3, 4]), ints([50, -50]), texts(["c".repeat(120), "d".repeat(120)])),
        null,
      ),
  );
  await path.quiesce();
  // Reopen on the same store so group roots and column pages are cold on disk (not pre-cached in
  // MetadataReader / PageCache), matching a freshly flushed GroupSegment under read eviction.
  path = await harness.reopen();
  const checkPin = path.pin();
  try {
    const table = checkPin.internalTable(tableId);
    expect(table.segments[0]?.kind, "segment 0 must be a flushed GroupSegment").toBe("group");
    expect(table.segments[0]?.rowCount, "segment 0 holds rows 1..2").toBe(2);
  } finally {
    checkPin.release();
  }
  return { harness, governor, path, tableId };
}

/**
 * Releases idle headroom from the writer's row grant (and optionally commits/merge/metadata),
 * mirroring what `reclaimIdleForecasts()` does under real concurrent read pressure, leaving at
 * most `leaveRowBytes` (< 277 B) free in `shared.budget` (`credits.rows`).
 */
function releaseWriterIdle(
  path: WritePathImpl,
  options: {
    readonly leaveRowBytes?: number;
    readonly releaseAllIdle?: boolean;
    readonly releaseMetadata?: boolean;
  } = {},
): void {
  const leave = options.leaveRowBytes ?? 0;
  const [rows, metadata, commits, merge] = path.writerHoldings().grants;
  if (rows !== undefined) {
    const idle = rows.held - rows.allocated - rows.loaned - leave;
    if (idle > 0) rows.release(idle);
  }
  if (options.releaseAllIdle === true) {
    for (const grant of [commits, merge]) {
      if (grant === undefined) continue;
      const idle = grant.held - grant.allocated - grant.loaned;
      if (idle > 0) grant.release(idle);
    }
    if (options.releaseMetadata === true && metadata !== undefined) {
      const idle = metadata.held - metadata.allocated - metadata.loaned;
      if (idle > 0) metadata.release(idle);
    }
  }
}

/**
 * Admits grants until 0 ordinary bytes (including evictable caches) remain free in `governor`.
 */
function fillOrdinaryCapacity(governor: Governor, label: string): Grant[] {
  const grants: Grant[] = [];
  let step = Math.max(governor.capBytes - governor.reserveBytes - governor.usedBytes, 1 << 20);
  let i = 0;
  while (step >= 1) {
    const g = governor.tryAdmit({
      label: `${label}#${String(i)}`,
      minimumBytes: step,
      spillable: false,
    });
    if (g !== null) {
      grants.push(g);
      i++;
    } else {
      step = Math.floor(step / 2);
    }
  }
  return grants;
}

function closeGrants(grants: Grant[]): void {
  for (const g of grants.splice(0)) g.close();
}

describe("write-path readRows() under concurrent read pressure", () => {
  for (const kind of ["update", "delete"] as const) {
    it(`completes ${kind.toUpperCase()} over a flushed GroupSegment when shared.budget has < 277 B free and a concurrent reader is queued`, async () => {
      const { harness, governor, path, tableId } = await setupFlushedTable();
      const readerHolds: Grant[] = [];
      let queuedReader: Promise<void> = Promise.resolve();
      const cancelQueued = new AbortController();
      try {
        const tx = await path.begin();
        const statement = tx.statement({ rules });
        try {
          // Segment 0 is the cold flushed GroupSegment (positions 0 and 1).
          const targetLocators = [0, 1];
          const def = need(path.catalog.table(tableId));
          const balCol = need(def.columns[1]).id;

          // 1. Leave only 64 B (< 277 B) free in shared.budget (`credits.rows`), matching a writer
          //    whose idle row forecast was reclaimed by concurrent readers.
          releaseWriterIdle(path, { leaveRowBytes: 64, releaseAllIdle: false });

          // 2. A concurrent reader holds almost all remaining ordinary capacity and a second reader
          //    is queued in `#admissions`, so `Grant.tryGrow()` returns false (the exact CI failure
          //    mode in concurrency-resiliency-stress.test.ts).
          const free = governor.capBytes - governor.reserveBytes - governor.usedBytes;
          const readerHold = governor.tryAdmit({
            label: "concurrent reader",
            minimumBytes: Math.max(1, free - 128 * 1024),
            spillable: false,
          });
          expect(readerHold).not.toBeNull();
          if (readerHold !== null) readerHolds.push(readerHold);
          queuedReader = governor
            .admit({
              label: "queued concurrent reader",
              minimumBytes: 512 * 1024,
              spillable: false,
              signal: cancelQueued.signal,
            })
            .then(
              (g) => {
                g.close();
              },
              () => undefined,
            );
          expect(governor.queueLengths.admissions).toBe(1);

          if (kind === "update") {
            const updated = await statement
              .table(tableId, { assigned: [balCol] })
              .update(batch(locators(targetLocators, tableId), ints([250, -250])), null);
            expect(updated).toBe(2);
          } else {
            const deleted = await statement
              .table(tableId)
              .delete(batch(locators(targetLocators, tableId)), null);
            expect(deleted).toBe(2);
          }
          closeGrants(readerHolds);
          cancelQueued.abort();
          await queuedReader;
          await statement.end();
          await tx.commit(null);
        } catch (error) {
          statement.rollback();
          tx.rollback();
          throw error;
        }

        const pin = path.pin();
        try {
          const rows = await rowsOf(pin, tableId);
          if (kind === "update") {
            expect(sortedBalances(rows)).toEqual([
              [1, 250],
              [2, -250],
              [3, 50],
              [4, -50],
            ]);
          } else {
            expect(sortedBalances(rows)).toEqual([
              [3, 50],
              [4, -50],
            ]);
          }
        } finally {
          pin.release();
        }
        expect(path.failure).toBeNull();
      } finally {
        cancelQueued.abort();
        closeGrants(readerHolds);
        await queuedReader;
        await harness.close();
      }
      expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
    }, 30_000);

    it(`waits in the session tier and completes ${kind.toUpperCase()} when a concurrent reader holds all remaining capacity and then releases`, async () => {
      const { harness, governor, path, tableId } = await setupFlushedTable();
      const readerHolds: Grant[] = [];
      try {
        const tx = await path.begin();
        const statement = tx.statement({ rules });
        try {
          const targetLocators = [0, 1];
          const def = need(path.catalog.table(tableId));
          const balCol = need(def.columns[1]).id;

          // Release writer idle credit (rows, commits, merge) AND let a concurrent finite reader
          // occupy all remaining ordinary capacity (including evictable caches) so tryGrow,
          // arenaPool.clear, fundFromIdle, and reclaimRoom all fail and readRows must wait in the
          // governor's session tier until the reader finishes.
          releaseWriterIdle(path, { leaveRowBytes: 0, releaseAllIdle: true });
          readerHolds.push(...fillOrdinaryCapacity(governor, "transient heavy reader"));
          expect(readerHolds.length).toBeGreaterThan(0);

          const work = Promise.resolve(
            kind === "update"
              ? statement
                  .table(tableId, { assigned: [balCol] })
                  .update(batch(locators(targetLocators, tableId), ints([777, -777])), null)
              : statement.table(tableId).delete(batch(locators(targetLocators, tableId)), null),
          );

          // Confirm the write waits cleanly in the session tier rather than throwing ReadDeniedError.
          expect(await within(work, 150), "write waits while concurrent reader holds cap").toBe(
            PENDING,
          );
          expect(governor.queueLengths.session, "queued in session tier").toBeGreaterThanOrEqual(1);

          // Reader finishes and releases its memory.
          closeGrants(readerHolds);

          const count = await within(work, 5_000);
          expect(count).toBe(2);
          await statement.end();
          await tx.commit(null);
        } catch (error) {
          statement.rollback();
          tx.rollback();
          throw error;
        }

        const pin = path.pin();
        try {
          const rows = await rowsOf(pin, tableId);
          if (kind === "update") {
            expect(sortedBalances(rows)).toEqual([
              [1, 777],
              [2, -777],
              [3, 50],
              [4, -50],
            ]);
          } else {
            expect(sortedBalances(rows)).toEqual([
              [3, 50],
              [4, -50],
            ]);
          }
        } finally {
          pin.release();
        }
        expect(path.failure).toBeNull();
      } finally {
        closeGrants(readerHolds);
        await harness.close();
      }
      expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
    }, 30_000);
  }

  it("completes CREATE INDEX backfill over flushed GroupSegment rows under concurrent read pressure", async () => {
    const { harness, governor, path, tableId } = await setupFlushedTable();
    const readerHolds: Grant[] = [];
    // eslint-disable-next-line @typescript-eslint/unbound-method -- rebound below with .call(this)
    const originalAddIndexDelta = path.addIndexDelta;
    try {
      const def = need(path.catalog.table(tableId));
      const balCol = need(def.columns[1]).id;

      const tx = await path.begin();
      const statement = tx.statement({ rules });
      try {
        // Trigger concurrent read pressure right as `#backfill` starts (after `prepareCatalog`
        // finishes its metadata growth) so `#backfill`'s `readRows` itself hits 0 B free on
        // `shared.budget` with all remaining ordinary capacity held by a concurrent reader.
        path.addIndexDelta = function (this: WritePathImpl, tid: number, iid: number) {
          const delta = originalAddIndexDelta.call(this, tid, iid);
          releaseWriterIdle(path, {
            leaveRowBytes: 0,
            releaseAllIdle: true,
            releaseMetadata: true,
          });
          readerHolds.push(
            ...fillOrdinaryCapacity(governor, "concurrent reader during index backfill"),
          );
          return delta;
        };

        const work = Promise.resolve(
          statement.changeCatalog({
            kind: "createIndex",
            index: {
              tableId,
              name: "accounts_bal_idx",
              columnIds: [balCol],
              unique: false,
              role: "secondary",
            },
          }),
        );
        expect(await within(work, 150)).toBe(PENDING);
        expect(readerHolds.length).toBeGreaterThan(0);
        expect(
          governor.queueLengths.session + governor.queueLengths.admissions,
          "queued in governor",
        ).toBeGreaterThanOrEqual(1);

        closeGrants(readerHolds);

        const created = await within(work, 5_000);
        expect(created).not.toBe(PENDING);
        await statement.end();
        await tx.commit(null);
      } catch (error) {
        statement.rollback();
        tx.rollback();
        throw error;
      }
      expect(path.failure).toBeNull();
    } finally {
      path.addIndexDelta = originalAddIndexDelta;
      closeGrants(readerHolds);
      await harness.close();
    }
    expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
  }, 30_000);

  for (const kind of ["update", "delete"] as const) {
    it(`surfaces typed MemoryAdmissionError (53200) on genuine cap exhaustion during ${kind.toUpperCase()} with clean rollback and zero leak`, async () => {
      const { harness, governor, path, tableId } = await setupFlushedTable();
      const permanentGrants: Grant[] = [];
      const cleanups: Array<() => void> = [];
      const releasePermanent = () => {
        for (const fn of cleanups.splice(0).reverse()) fn();
        closeGrants(permanentGrants);
      };
      try {
        const tx = await path.begin();
        const statement = tx.statement({ rules });
        let caught: unknown = null;
        try {
          const targetLocators = [0, 1];
          const def = need(path.catalog.table(tableId));
          const balCol = need(def.columns[1]).id;

          // Release all writer idle credit AND register the rest of ordinary capacity as permanent
          // so the governor cap is genuinely exhausted even if every finite holder released.
          releaseWriterIdle(path, {
            leaveRowBytes: 0,
            releaseAllIdle: true,
            releaseMetadata: false,
          });
          permanentGrants.push(...fillOrdinaryCapacity(governor, "permanent cap exhaustor"));
          expect(permanentGrants.length).toBeGreaterThan(0);
          cleanups.push(
            governor.registerPermanent(
              () => permanentGrants.reduce((sum, g) => sum + g.held, 0),
              "permanent cap exhaustor",
            ),
          );

          if (kind === "update") {
            await statement
              .table(tableId, { assigned: [balCol] })
              .update(batch(locators(targetLocators, tableId), ints([999, -999])), null);
          } else {
            await statement.table(tableId).delete(batch(locators(targetLocators, tableId)), null);
          }
        } catch (error) {
          caught = error;
          statement.rollback();
          tx.rollback();
        }

        expect(
          caught,
          "must refuse with typed MemoryAdmissionError, never ReadDeniedError",
        ).toBeInstanceOf(MemoryAdmissionError);
        expect(caught).not.toBeInstanceOf(ReadDeniedError);
        expect(caught).toMatchObject({
          code: "MINNOW_MEMORY_ADMISSION",
          sqlState: "53200",
        });

        // Release cap pressure and confirm original rows are completely intact and write path works.
        releasePermanent();

        const pin = path.pin();
        try {
          const rows = await rowsOf(pin, tableId);
          expect(sortedBalances(rows)).toEqual([
            [1, 100],
            [2, -100],
            [3, 50],
            [4, -50],
          ]);
        } finally {
          pin.release();
        }
        expect(path.failure).toBeNull();
      } finally {
        releasePermanent();
        await harness.close();
      }
      expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
    }, 30_000);

    it(`aborts ${kind.toUpperCase()} retry wait promptly with SQLSTATE 57014 on AbortSignal cancellation and leaks zero bytes`, async () => {
      const { harness, governor, path, tableId } = await setupFlushedTable();
      const readerHolds: Grant[] = [];
      try {
        const tx = await path.begin();
        const cancel = new AbortController();
        const statement = tx.statement({ rules, signal: cancel.signal });
        try {
          const targetLocators = [0, 1];
          const def = need(path.catalog.table(tableId));
          const balCol = need(def.columns[1]).id;

          releaseWriterIdle(path, { leaveRowBytes: 0, releaseAllIdle: true });
          readerHolds.push(...fillOrdinaryCapacity(governor, "blocking concurrent reader"));
          expect(readerHolds.length).toBeGreaterThan(0);

          const work = Promise.resolve(
            kind === "update"
              ? statement
                  .table(tableId, { assigned: [balCol] })
                  .update(batch(locators(targetLocators, tableId), ints([888, -888])), null)
              : statement.table(tableId).delete(batch(locators(targetLocators, tableId)), null),
          ).then(
            () => ({ ok: true as const, error: null }),
            (error: unknown) => ({ ok: false as const, error }),
          );

          expect(await within(work, 150), "write waits for memory before cancellation").toBe(
            PENDING,
          );
          expect(governor.queueLengths.session).toBeGreaterThanOrEqual(1);

          cancel.abort(new CancelledError());
          const settled = await within(work, 1_000);
          expect(settled).not.toBe(PENDING);
          if (settled === PENDING) throw new Error("expected cancellation settlement");
          expect(settled.ok).toBe(false);
          expect(settled.error).toMatchObject({
            code: "MINNOW_CANCELLED",
            sqlState: "57014",
          });

          statement.rollback();
          tx.rollback();
        } finally {
          statement.rollback();
          tx.rollback();
        }

        closeGrants(readerHolds);

        const pin = path.pin();
        try {
          const rows = await rowsOf(pin, tableId);
          expect(sortedBalances(rows)).toEqual([
            [1, 100],
            [2, -100],
            [3, 50],
            [4, -50],
          ]);
        } finally {
          pin.release();
        }
        expect(path.failure).toBeNull();
      } finally {
        closeGrants(readerHolds);
        await harness.close();
      }
      expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
    }, 30_000);
  }

  it("readColumns settles in-flight segment reads and frees charges.gathered when a later segment throws synchronously", async () => {
    const { harness, governor, path, tableId } = await setupFlushedTable(32 * MiB);
    try {
      const pin = path.pin();
      try {
        const realTable = pin.internalTable(tableId);
        const realSeg0 = need(realTable.segments[0]);
        if (realSeg0.kind !== "group") throw new Error("expected flushed GroupSegment");
        const balCol = need(realTable.columns[1]).id;
        const payloadCol = need(realTable.columns[2]).id;
        const wantedCols = new Set([balCol, payloadCol]);

        // Pre-warm segment 0's root and page cache on an independent budget so `budget` below
        // tracks only readColumns workspace, ChunkReader scratch, and charges.gathered.
        const preloadBudget: ByteBudget = { allocate: () => true, free: () => undefined };
        const preloadedRoot = await realSeg0.root(preloadBudget);
        const warmup = await readIndexedRows(
          realTable,
          [realTable.rowId(0)],
          preloadBudget,
          wantedCols,
        );
        expect(warmup.charged).toBeGreaterThan(0);

        let held = 0;
        let peakHeld = 0;
        let seg0Released = false;
        let allocationsAfterRelease = 0;
        const budget: ByteBudget = {
          allocate: (bytes) => {
            held += bytes;
            if (held > peakHeld) peakHeld = held;
            if (seg0Released) allocationsAfterRelease += bytes;
            return true;
          },
          free: (bytes) => {
            held -= bytes;
          },
        };

        let releaseSeg0!: () => void;
        const seg0Gate = new Promise<void>((resolve) => {
          releaseSeg0 = resolve;
        });
        const syncRefusal = new ParseBudgetError(512);
        const wrappedTable = {
          columns: realTable.columns,
          schemaVersion: realTable.schemaVersion,
          snapshot: realTable.snapshot,
          locator: (rowId: number) => (rowId === 0 ? 0 : 65_536),
          segments: [
            {
              kind: "group",
              root: () => seg0Gate.then(() => preloadedRoot),
            },
            {
              kind: "group",
              root: () => {
                throw syncRefusal;
              },
            },
          ],
        } as unknown as TableSnapshotImpl;

        const raw = readIndexedRows(wrappedTable, [0, 1], budget, wantedCols);
        expect(
          raw,
          "readColumns must return a promise settling segment 0 rather than throwing synchronously",
        ).toBeInstanceOf(Promise);

        const settled = Promise.resolve(raw).then(
          () => ({ ok: true as const, error: null }),
          (error: unknown) => ({ ok: false as const, error }),
        );

        expect(
          await within(settled, 40),
          "rejection must wait until segment 0 finishes reading and gathering",
        ).toBe(PENDING);
        const heldBeforeRelease = held;
        expect(heldBeforeRelease, "workspace stays funded until segment 0 settles").toBeGreaterThan(
          0,
        );

        // Release segment 0 so readGroupRows opens ChunkReader, loads pages, and adds to
        // charges.gathered AFTER segment 1 has already thrown synchronously.
        seg0Released = true;
        releaseSeg0();

        const outcome = await settled;
        expect(outcome.ok).toBe(false);
        expect(outcome.error).toBe(syncRefusal);
        expect(
          allocationsAfterRelease,
          "segment 0 actually gathered real column pages after segment 1 threw",
        ).toBeGreaterThan(0);
        expect(peakHeld).toBeGreaterThan(heldBeforeRelease);
        expect(held, "all workspace and charges.gathered bytes freed after segment 0 settled").toBe(
          0,
        );
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
    expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
  });

  it("readRowRoots settles in-flight segment root reads before rejecting when a later segment throws synchronously", async () => {
    const budget: ByteBudget = { allocate: () => true, free: () => undefined };
    for (const seg0Outcome of ["resolve", "reject"] as const) {
      let settleFirst!: () => void;
      let firstSettled = false;
      const firstRoot = new Promise<unknown>((resolve, reject) => {
        settleFirst = () => {
          firstSettled = true;
          if (seg0Outcome === "resolve") {
            resolve({ rowCount: 1, rowIds: { kind: "dense" }, columns: [] });
          } else {
            reject(new ReadDeniedError(64));
          }
        };
      });
      const syncRefusal = new ParseBudgetError(512);
      const table = {
        locator: (rowId: number) => (rowId === 0 ? 0 : 65_536),
        segments: [
          {
            kind: "group",
            root: () => firstRoot,
          },
          {
            kind: "group",
            root: () => {
              throw syncRefusal;
            },
          },
        ],
      } as unknown as TableSnapshotImpl;

      const raw = readRowRoots(table, [0, 1], budget);
      expect(
        raw,
        `readRowRoots (${seg0Outcome}) must return a promise settling segment 0`,
      ).toBeInstanceOf(Promise);

      const settled = Promise.resolve(raw).then(
        () => ({ ok: true as const, error: null }),
        (error: unknown) => ({ ok: false as const, error }),
      );

      expect(
        await within(settled, 40),
        `readRowRoots (${seg0Outcome}) must wait for segment 0 before rejecting`,
      ).toBe(PENDING);
      expect(firstSettled).toBe(false);

      settleFirst();
      const outcome = await settled;
      expect(firstSettled).toBe(true);
      expect(outcome.ok).toBe(false);
      expect(outcome.error).toBe(syncRefusal);
    }
  });
});
