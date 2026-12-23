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
import { afterEach, describe, expect, it, vi } from "vitest";
import { ParseBudgetError } from "../format/manifest-codec.js";
import { Governor, MemoryAdmissionError, type Grant } from "../memory/governor.js";
import { CancelledError } from "../owner/errors.js";
import { directoryCacheFor } from "../page/directory-cache.js";
import { VALUE_PART_BYTES } from "../page/large-value.js";
import { ChunkReader, PageBudgetError } from "../page/reader.js";
import type { ByteBudget } from "../storage/extents.js";
import { ReadDeniedError } from "../storage/extents.js";
import { need } from "../write/bytes.js";
import type { WritePathImpl } from "../write/engine.js";
import { KnownReadBytes, readIndexedRows, readRowRoots, readRows } from "../write/rows.js";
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
    const originalIndexFill = path.indexFill;
    try {
      const def = need(path.catalog.table(tableId));
      const balCol = need(def.columns[1]).id;

      const tx = await path.begin();
      const statement = tx.statement({ rules });
      try {
        // Trigger concurrent read pressure right as `#backfill` starts (after `prepareCatalog`
        // finishes its metadata growth) so `#backfill`'s `readRows` itself hits 0 B free on
        // `shared.budget` with all remaining ordinary capacity held by a concurrent reader.
        path.indexFill = function (
          this: WritePathImpl,
          ...args: Parameters<typeof originalIndexFill>
        ) {
          const fill = originalIndexFill.apply(this, args);
          releaseWriterIdle(path, {
            leaveRowBytes: 0,
            releaseAllIdle: true,
            releaseMetadata: true,
          });
          readerHolds.push(
            ...fillOrdinaryCapacity(governor, "concurrent reader during index backfill"),
          );
          return fill;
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
      path.indexFill = originalIndexFill;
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
          // Row 0 is the first segment's only row, row 1 the second's.
          tableView: {
            groups: { count: 0 },
            memtables: [{ firstRowId: 0 }, { firstRowId: 1 }],
          },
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

        // Release segment 0: in 2-pass readColumns, Pass 1 settles segment 0's in-flight root
        // promise cleanly and unwinds without wasting Pass 2 column page gathers after segment 1
        // has already thrown synchronously.
        seg0Released = true;
        releaseSeg0();

        const outcome = await settled;
        expect(outcome.ok).toBe(false);
        expect(outcome.error).toBe(syncRefusal);
        expect(
          allocationsAfterRelease,
          "2-pass readColumns must not gather column pages after segment 1 already threw",
        ).toBe(0);
        expect(held, "all workspace bytes freed after segment 0 root settled").toBe(0);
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
        // Row 0 is the first segment's only row, row 1 the second's.
        tableView: {
          groups: { count: 0 },
          memtables: [{ firstRowId: 0 }, { firstRowId: 1 }],
        },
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

  it("Pass 1b openTasks settles in-flight cold directory reads when a later cached directory throws PageBudgetError synchronously", async () => {
    for (const readerFn of ["readRows", "readIndexedRows"] as const) {
      for (const coldOutcome of ["resolve", "reject"] as const) {
        const { harness, governor, path, tableId } = await setupFlushedTable();
        const unhandled: unknown[] = [];
        const onUnhandled = (reason: unknown) => {
          unhandled.push(reason);
        };
        process.on("unhandledRejection", onUnhandled);
        try {
          const pin = path.pin();
          try {
            const realTable = pin.internalTable(tableId);
            const seg0 = need(realTable.segments[0]);
            if (seg0.kind !== "group") throw new Error("expected GroupSegment");
            const shared = realTable.snapshot.shared;
            const preloadBudget: ByteBudget = { allocate: () => true, free: () => undefined };
            const root = await seg0.root(preloadBudget);
            const dirs = directoryCacheFor(shared.space);
            expect(dirs).toBeDefined();

            // Pre-warm ONLY the last column (payload, colId 2) in the shared directory cache,
            // leaving earlier columns (id/bal) cold on disk.
            const balCol = need(realTable.columns[1]).id;
            const payloadCol = need(realTable.columns[2]).id;
            const payloadChunk = need(root.columns.find((c) => c.columnId === payloadCol));
            const warmReader = await ChunkReader.open(shared.space, payloadChunk, {
              budget: preloadBudget,
              ...(dirs === undefined ? {} : { directories: dirs }),
            });
            warmReader.close();

            // Gate the cold directory extent read of `bal` (or `id`) so it stays pending while
            // the cached `payload` ChunkReader.open executes synchronously in the same loop.
            let releaseCold!: () => void;
            let coldStarted = false;
            let coldSettled = false;
            const coldGate = new Promise<void>((resolve) => {
              releaseCold = resolve;
            });
            const origRead = shared.space.read.bind(shared.space);
            const readSpy = vi.spyOn(shared.space, "read").mockImplementation((extent, b) => {
              if (!coldStarted) {
                coldStarted = true;
                if (coldOutcome === "reject") {
                  return coldGate.then(() => {
                    coldSettled = true;
                    throw new ReadDeniedError(64);
                  });
                }
                const real = origRead(extent, b);
                return coldGate.then(() => {
                  coldSettled = true;
                  return real;
                });
              }
              return origRead(extent, b);
            });

            // Budget allows workspace + cold read start, then denies the cached payload directory
            // charge so ChunkReader.open throws PageBudgetError synchronously inside Pass 1b.
            let held = 0;
            let failNextPayloadOpen = false;
            const budget: ByteBudget = {
              allocate: (bytes) => {
                if (failNextPayloadOpen) return false;
                held += bytes;
                if (coldStarted) failNextPayloadOpen = true;
                return true;
              },
              free: (bytes) => {
                held -= bytes;
              },
            };

            try {
              const rowIds = [realTable.rowId(0)];
              const raw =
                readerFn === "readRows"
                  ? readRows(realTable, rowIds, budget, true)
                  : readIndexedRows(realTable, rowIds, budget, new Set([balCol, payloadCol]));
              expect(raw).toBeInstanceOf(Promise);
              const settled = Promise.resolve(raw).then(
                () => ({ ok: true as const, error: null }),
                (error: unknown) => ({ ok: false as const, error }),
              );

              // Must wait until the in-flight cold directory read settles.
              expect(
                await within(settled, 40),
                `${readerFn} (${coldOutcome}) must settle cold directory read before rejecting`,
              ).toBe(PENDING);
              expect(coldStarted).toBe(true);
              expect(coldSettled).toBe(false);

              releaseCold();
              const outcome = await settled;
              expect(coldSettled).toBe(true);
              expect(outcome.ok).toBe(false);
              expect(outcome.error).toBeInstanceOf(
                coldOutcome === "reject" ? ReadDeniedError : PageBudgetError,
              );
              // Give microtasks a turn to surface any stray unhandled rejections.
              await new Promise((r) => setTimeout(r, 20));
              expect(held, `${readerFn} (${coldOutcome}) must leak 0 B`).toBe(0);
              expect(unhandled, `${readerFn} (${coldOutcome}) zero unhandled rejections`).toEqual(
                [],
              );
            } finally {
              readSpy.mockRestore();
            }
          } finally {
            pin.release();
          }
        } finally {
          process.off("unhandledRejection", onUnhandled);
          await harness.close();
        }
        expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
      }
    }
  });

  it("Pass 2a headerTasks settles in-flight async header load when a later varlen reader throws synchronously", async () => {
    const { harness, governor, path, tableId } = await setupFlushedTable();
    try {
      const pin = path.pin();
      try {
        const realTable = pin.internalTable(tableId);
        const seg0 = need(realTable.segments[0]);
        if (seg0.kind !== "group") throw new Error("expected GroupSegment");
        const shared = realTable.snapshot.shared;
        const preloadBudget: ByteBudget = { allocate: () => true, free: () => undefined };
        const root = await seg0.root(preloadBudget);
        const payloadCol = need(realTable.columns[2]).id;
        const payloadChunk = need(root.columns.find((c) => c.columnId === payloadCol));
        const dirs = directoryCacheFor(shared.space);
        // Pre-warm directory so Pass 1b finishes synchronously, leaving Pass 2a to load headers.
        const w = await ChunkReader.open(shared.space, payloadChunk, {
          budget: preloadBudget,
          ...(dirs === undefined ? {} : { directories: dirs }),
        });
        w.close();

        // Build a two-segment synthetic view over the same GroupSegment: segment 0's header load
        // is async and gated; segment 1's header load throws PageBudgetError synchronously.
        let releaseHeader!: () => void;
        let headerSettled = false;
        const headerGate = new Promise<void>((resolve) => {
          releaseHeader = resolve;
        });
        let loadCall = 0;
        const syncErr = new PageBudgetError(256);
        const origLoad = Object.getOwnPropertyDescriptor(ChunkReader.prototype, "load")?.value as
          | ((this: ChunkReader, pages: readonly number[]) => ReturnType<ChunkReader["load"]>)
          | undefined;
        if (origLoad === undefined) throw new Error("expected ChunkReader.prototype.load");
        const loadSpy = vi.spyOn(ChunkReader.prototype, "load").mockImplementation(function (
          this: ChunkReader,
          pages,
        ) {
          loadCall++;
          if (loadCall === 1) {
            return headerGate.then(() => {
              headerSettled = true;
              return origLoad.call(this, pages);
            });
          }
          throw syncErr;
        });

        let held = 0;
        const budget: ByteBudget = {
          allocate: (bytes) => {
            held += bytes;
            return true;
          },
          free: (bytes) => {
            held -= bytes;
          },
        };
        const wrappedTable = {
          columns: realTable.columns,
          schemaVersion: realTable.schemaVersion,
          snapshot: realTable.snapshot,
          locator: (rowId: number) => (rowId === 0 ? 0 : 65_536),
          // Row 0 is the first segment's only row, row 1 the second's.
          tableView: {
            groups: { count: 0 },
            memtables: [{ firstRowId: 0 }, { firstRowId: 1 }],
          },
          segments: [
            { kind: "group", root: () => root },
            { kind: "group", root: () => root },
          ],
        } as unknown as TableSnapshotImpl;

        try {
          const raw = readRows(wrappedTable, [0, 1], budget, true);
          expect(raw).toBeInstanceOf(Promise);
          const settled = Promise.resolve(raw).then(
            () => ({ ok: true as const, error: null }),
            (error: unknown) => ({ ok: false as const, error }),
          );

          expect(
            await within(settled, 40),
            "Pass 2a must wait for segment 0 header load before rejecting",
          ).toBe(PENDING);
          expect(headerSettled).toBe(false);

          releaseHeader();
          const outcome = await settled;
          expect(headerSettled).toBe(true);
          expect(outcome.ok).toBe(false);
          expect(outcome.error).toBe(syncErr);
          expect(held, "Pass 2a unwind must leak 0 B").toBe(0);
        } finally {
          loadSpy.mockRestore();
        }
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
    expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
  });

  it("ChunkReader.copyValueInto enforces budget on warm-cache #peek and readRows runs checkKnown before loading headers or copying values", async () => {
    const harness = new Harness("strict", "memory", 2);
    const governor = new Governor(32 * MiB);
    Object.defineProperty(harness, "governor", { value: governor });
    let path: WritePathImpl = await harness.open();
    try {
      let tableId = 0;
      await autocommit(path, async (s) => {
        tableId =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(
                "blobs",
                [column("id", INT, false), column("payload", TEXT, false)],
                { primaryKey: [0] },
              ),
            })
          ).id ?? 0;
      });
      const halfMiB = 512 * 1024;
      await autocommit(path, (s) =>
        s
          .table(tableId)
          .insert(batch(ints([1, 2]), texts(["a".repeat(halfMiB), "b".repeat(halfMiB)])), null),
      );
      await autocommit(path, (s) =>
        s.table(tableId).insert(batch(ints([3, 4]), texts(["c", "d"])), null),
      );
      await path.quiesce();
      path = await harness.reopen();

      const pin = path.pin();
      try {
        const realTable = pin.internalTable(tableId);
        const seg0 = need(realTable.segments[0]);
        if (seg0.kind !== "group") throw new Error("expected GroupSegment");
        const shared = realTable.snapshot.shared;
        const unlimited: ByteBudget = { allocate: () => true, free: () => undefined };
        const root = await seg0.root(unlimited);
        const payloadCol = need(realTable.columns[1]).id;
        const payloadChunk = need(root.columns.find((c) => c.columnId === payloadCol));

        // 1. Mutant killer: warm PageCache via copyValueInto, then verify a tight budget fails on
        //    the warm #peek path with PageBudgetError and leaks 0 B.
        const warmer = await ChunkReader.open(shared.space, payloadChunk, { budget: unlimited });
        try {
          await warmer.load(warmer.pagesForRows(new Int32Array([0])));
          const sink = new Uint8Array(halfMiB);
          await warmer.copyValueInto(0, sink, 0);
        } finally {
          warmer.close();
        }
        let tightHeld = 0;
        const tightCap = 64 * 1024; // allows directory + inline header, denies 512 KiB part
        const tightBudget: ByteBudget = {
          allocate: (bytes) => {
            if (tightHeld + bytes > tightCap) return false;
            tightHeld += bytes;
            return true;
          },
          free: (bytes) => {
            tightHeld -= bytes;
          },
        };
        const tightReader = await ChunkReader.open(shared.space, payloadChunk, {
          budget: tightBudget,
        });
        try {
          await tightReader.load(tightReader.pagesForRows(new Int32Array([0])));
          const sink = new Uint8Array(halfMiB);
          let err: unknown = null;
          try {
            await tightReader.copyValueInto(0, sink, 0);
          } catch (e) {
            err = e;
          }
          expect(err, "warm-cache #peek in copyValueInto must charge budget").toBeInstanceOf(
            PageBudgetError,
          );
        } finally {
          tightReader.close();
        }
        expect(tightHeld, "tightReader close must free all bytes").toBe(0);

        // 2. Mutant killer: Pass 1 checkKnown rejects whole-page large read BEFORE reader.load or
        //    copyValueInto runs, and multi-row page records exact per-row streamingPart (512 KiB).
        const loadSpy = vi.spyOn(ChunkReader.prototype, "load");
        const copySpy = vi.spyOn(ChunkReader.prototype, "copyValueInto");
        try {
          const sentinel = new Error("pass1-cap-refusal");
          const known1 = new KnownReadBytes();
          let p1Held = 0;
          const p1Budget: ByteBudget = {
            allocate: (b) => {
              p1Held += b;
              return true;
            },
            free: (b) => {
              p1Held -= b;
            },
          };
          await expect(
            readRows(
              realTable,
              [realTable.rowId(0), realTable.rowId(1)],
              p1Budget,
              true,
              known1,
              () => {
                if (known1.total >= 2 * halfMiB) throw sentinel;
              },
            ),
          ).rejects.toBe(sentinel);
          expect(loadSpy).not.toHaveBeenCalled();
          expect(copySpy).not.toHaveBeenCalled();
          expect(p1Held).toBe(0);

          // 3. Mutant killer: Pass 2a checkKnown rejects partial-page read BEFORE copyValueInto
          //    and records exact 512 KiB streamingPart (not 1 MiB) for a 512 KiB row.
          loadSpy.mockClear();
          copySpy.mockClear();
          const sentinel2 = new Error("pass2a-cap-refusal");
          const known2 = new KnownReadBytes();
          let p2Held = 0;
          const p2Budget: ByteBudget = {
            allocate: (b) => {
              p2Held += b;
              return true;
            },
            free: (b) => {
              p2Held -= b;
            },
          };
          await expect(
            readRows(realTable, [realTable.rowId(0)], p2Budget, true, known2, () => {
              if (known2.total >= halfMiB) throw sentinel2;
            }),
          ).rejects.toBe(sentinel2);
          expect(known2.total).toBe(halfMiB + halfMiB); // 512 KiB value + 512 KiB streaming part
          expect(loadSpy).toHaveBeenCalled();
          expect(copySpy).not.toHaveBeenCalled();
          expect(p2Held).toBe(0);
        } finally {
          loadSpy.mockRestore();
          copySpy.mockRestore();
        }
      } finally {
        pin.release();
      }
    } finally {
      await harness.close();
    }
    expect(governor.usedBytes, "zero governor bytes leaked after close").toBe(0);
  });

  it("KnownReadBytes accounts for streamingPart and takes max(readPeak, stagePeak) in totalFor", () => {
    const known = new KnownReadBytes();
    known.record(0, 1, 10_000, VALUE_PART_BYTES);
    expect(known.total).toBe(10_000 + VALUE_PART_BYTES);
    expect(known.totalFor(new Set())).toBe(10_000 + VALUE_PART_BYTES);
    expect(known.totalFor(new Set([1]))).toBe(10_000 + VALUE_PART_BYTES);

    const large = new KnownReadBytes();
    large.record(0, 1, 2 * MiB, VALUE_PART_BYTES);
    expect(large.total).toBe(2 * MiB + VALUE_PART_BYTES);
    // Once streamingPart is released and UPDATE stages the unchanged copy: max(3 MiB, 4 MiB) = 4 MiB (not 5 MiB).
    expect(large.totalFor(new Set([1]))).toBe(4 * MiB);
  });
});
