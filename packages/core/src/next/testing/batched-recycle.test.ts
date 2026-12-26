/**
 * Batched recycle/flush publication, lazy staging, idle-ack deferral, and single-write metadata:
 * 1. Multi-table recycle and `#nextFlush` batch multiple tables into far fewer `publish()` /
 *    `data:flush` / `root:flush` operations over OPFS `SimDisk` + `observe`.
 * 2. Lazy staging keeps multi-memtable transactions resident while funded and below the cap,
 *    staging only under memory pressure or above the bound, with 100% crash/reopen integrity.
 * 3. Low-cap / metadata-pressure fallback unwinds an unfunded multi-table batch and completes
 *    via per-table flushes with zero leaks or deadlocks.
 * 4. Bounded idle-acknowledgement deferral skips redundant `log:flush` during active writer
 *    turns while strictly bounding maximum deferral delay.
 * 5. `FileMetadata.write()` writes 256-byte small metadata frames in a single 260-byte I/O.
 */
import { afterEach, describe, expect, it, vi } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { Governor } from "../memory/governor.js";
import {
  METADATA_PAGE_BYTES,
  METADATA_SMALL_BYTES,
  type StorageObserver,
  type StoreSession,
} from "../storage/contract.js";
import { createOpfsBackend, type OpfsDirectoryLike } from "../storage/opfs.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { SimDisk, SimLocks } from "../storage/sim-disk.js";
import { need } from "../write/bytes.js";
import { MetadataPressure } from "../write/budget.js";
import {
  IDLE_ARM_MS,
  IDLE_DEFER_MAX_COUNT,
  IDLE_DEFER_MAX_MS,
  IDLE_DEFER_STEP_MS,
  LogAppender,
} from "../write/log.js";
import { MEMTABLE_ROWS } from "../write/memtable.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  powerLossImage,
  rowsOf,
  tableInput,
  TEXT,
  texts,
} from "../write/test-support.js";

function opfsOver(disk: SimDisk) {
  const counts = new Map<string, number>();
  const observe: StorageObserver = (request) => {
    const key = `${request.target}:${request.op}`;
    counts.set(key, (counts.get(key) ?? 0) + 1);
    return () => undefined;
  };
  const directory: OpfsDirectoryLike = {
    getFileHandle: async (name) => ({
      createSyncAccessHandle: async () => disk.open(name, true),
    }),
  };
  const backend = createOpfsBackend({
    directory,
    name: "batched-recycle-test",
    locks: new SimLocks(),
    observe,
  });
  const count = (key: string) => counts.get(key) ?? 0;
  const rootFlushes = () => count("root-0:flush") + count("root-1:flush");
  return { backend, counts, count, rootFlushes, reset: () => counts.clear() };
}

afterEach(() => {
  vi.useRealTimers();
});

describe("batched recycle/flush publication, lazy staging, idle-ack deferral & single-write metadata", () => {
  it("batches multi-table recycle publications into far fewer data/root flushes and survives crash/reopen", async () => {
    const disk = new SimDisk();
    const opfs = opfsOver(disk);
    const harness = new Harness("strict", "sim", undefined, disk, {
      logRecycleBytes: 1 << 30,
      merges: { mode: "off" },
    });
    Object.assign(harness, { backend: opfs.backend });

    const path = await harness.open();
    const tableCount = 20;
    const tableIds: number[] = [];
    for (let i = 0; i < tableCount; i++) {
      await autocommit(path, async (s) => {
        const id =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`t_${String(i)}`, [column("id", INT, false), column("v", INT)]),
            })
          ).id ?? 0;
        tableIds.push(id);
      });
    }
    for (let i = 0; i < tableCount; i++) {
      const tid = need(tableIds[i]);
      const ids = Array.from({ length: 25 }, (_, k) => i * 100 + k);
      await autocommit(path, (s) =>
        s.table(tid).insert(batch(ints(ids), ints(ids.map((x) => x * 3))), null),
      );
    }

    opfs.reset();
    const flushesBefore = path.maintenance.flushes;
    await path.recycleLog();
    const flushesDuring = path.maintenance.flushes - flushesBefore;

    // All 20 tables flush in ONE batched root publish (plus 1 recycle incarnation root = 2 publishes total).
    expect(flushesDuring).toBe(1);
    expect(path.maintenance.recycleFlushedTables).toBe(tableCount);
    expect(opfs.count("data:flush")).toBeLessThanOrEqual(2);
    expect(opfs.rootFlushes()).toBeLessThanOrEqual(2);

    // Clean reopen preserves 100% of rows across every table.
    const reopened = await harness.reopen();
    const view = reopened.pin();
    try {
      for (let i = 0; i < tableCount; i++) {
        const rows = await rowsOf(view, need(tableIds[i]));
        expect(rows).toHaveLength(25);
        expect(rows[0]).toEqual([i * 100, i * 100 * 3]);
        expect(rows[24]).toEqual([i * 100 + 24, (i * 100 + 24) * 3]);
      }
    } finally {
      view.release();
    }

    // Power-loss crash after batched recycle also recovers 100% of rows cleanly.
    const crashed = await harness.crash();
    const crashView = crashed.pin();
    try {
      for (const tid of tableIds) {
        const rows = await rowsOf(crashView, tid);
        expect(rows).toHaveLength(25);
      }
    } finally {
      crashView.release();
    }
    await harness.space.audit();
    await harness.close();
  });

  it("batches multiple frozen tables in #nextFlush into one root publication", async () => {
    const disk = new SimDisk();
    const opfs = opfsOver(disk);
    let resolveReached: () => void = () => undefined;
    const firstReached = new Promise<void>((resolve) => {
      resolveReached = resolve;
    });
    let releaseFirst: () => void = () => undefined;
    const waitRelease = new Promise<void>((resolve) => {
      releaseFirst = resolve;
    });
    let holdFirst = false;
    const harness = new Harness("strict", "sim", 4, disk, {
      logRecycleBytes: 1 << 30,
      merges: { mode: "off" },
      beforeFlushPublish: async () => {
        if (!holdFirst) return;
        holdFirst = false;
        resolveReached();
        await waitRelease;
      },
    });
    Object.assign(harness, { backend: opfs.backend });
    const path = await harness.open();

    const tableIds: number[] = [];
    for (let i = 0; i < 8; i++) {
      await autocommit(path, async (s) => {
        const id =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`nf_${String(i)}`, [column("id", INT, false)]),
            })
          ).id ?? 0;
        tableIds.push(id);
      });
    }
    await path.quiesce();

    // Freeze table 0 first and pause its flush in flight while tables 1..7 also freeze their
    // memtables; once table 0 completes, `#nextFlush` sees all 7 remaining frozen tables together
    // and publishes them in ONE batched root instead of 7 separate roots.
    holdFirst = true;
    const firstTable = need(tableIds[0]);
    await autocommit(path, (s) => s.table(firstTable).insert(batch(ints([1, 2, 3, 4])), null));
    await autocommit(path, (s) => s.table(firstTable).insert(batch(ints([5])), null));
    await firstReached;

    for (let i = 1; i < tableIds.length; i++) {
      const tid = need(tableIds[i]);
      const base = i * 100;
      await autocommit(path, (s) =>
        s.table(tid).insert(batch(ints([base + 1, base + 2, base + 3, base + 4])), null),
      );
      await autocommit(path, (s) => s.table(tid).insert(batch(ints([base + 5])), null));
    }

    opfs.reset();
    const flushesBefore = path.maintenance.flushes;
    releaseFirst();
    await path.quiesce();

    // Table 0 finishes its in-flight flush (1) + tables 1..7 batch into ONE publication (1) = 2 total,
    // instead of 8 separate publications.
    const flushesDuring = path.maintenance.flushes - flushesBefore;
    expect(flushesDuring).toBe(2);
    expect(opfs.rootFlushes()).toBe(2);

    const reopened = await harness.reopen();
    const view = reopened.pin();
    try {
      for (const tid of tableIds) {
        const rows = await rowsOf(view, tid);
        expect(rows).toHaveLength(5);
      }
    } finally {
      view.release();
    }
    await harness.close();
  });

  it("defers staging lazily on >65,536-row inserts when funded and survives reopen & crash", async () => {
    const disk = new SimDisk();
    const opfs = opfsOver(disk);
    const db = await MinnowDatabase.open({ backend: opfs.backend, durability: "strict" });
    const rowCount = MEMTABLE_ROWS + 10_000;
    try {
      await db.execute("CREATE TABLE bulk_lazy (id INT PRIMARY KEY, v INT, tag TEXT)");
      const id = new Array<number>(rowCount);
      const v = new Array<number>(rowCount);
      const tag = new Array<string>(rowCount);
      for (let i = 0; i < rowCount; i++) {
        id[i] = i + 1;
        v[i] = i * 7;
        tag[i] = `row-${String(i + 1)}`;
      }
      opfs.reset();
      await db.insert("bulk_lazy", { columns: { id, v, tag } });
      // No synchronous mid-insert staging publication: zero data/root flushes during the insert.
      expect(opfs.count("data:flush")).toBe(0);
      expect(opfs.rootFlushes()).toBe(0);
      expect(opfs.count("space-meta-index:write")).toBe(0);

      const counted = await db.query(
        "SELECT COUNT(*) AS c, MIN(id) AS lo, MAX(id) AS hi FROM bulk_lazy",
      );
      expect(counted.rows()[0]).toEqual({ c: rowCount, lo: 1, hi: rowCount });

      // Power-loss crash right after the unstaged multi-memtable commit recovers every row from WAL.
      const crashedDisk = powerLossImage(disk);
      const crashedDb = await MinnowDatabase.open({
        backend: opfsOver(crashedDisk).backend,
        durability: "strict",
      });
      try {
        const recovered = await crashedDb.query(
          "SELECT COUNT(*) AS c, MIN(v) AS lo, MAX(v) AS hi FROM bulk_lazy",
        );
        expect(recovered.rows()[0]).toEqual({ c: rowCount, lo: 0, hi: (rowCount - 1) * 7 });
      } finally {
        await crashedDb.close();
      }
    } finally {
      await db.close();
    }

    // Reopen over the same OPFS disk: every row survives cleanly.
    const opfs2 = opfsOver(disk);
    const reopened = await MinnowDatabase.open({ backend: opfs2.backend, durability: "strict" });
    try {
      const check = await reopened.query(
        "SELECT COUNT(*) AS c, MIN(v) AS lo, MAX(v) AS hi FROM bulk_lazy",
      );
      expect(check.rows()[0]).toEqual({ c: rowCount, lo: 0, hi: (rowCount - 1) * 7 });
    } finally {
      await reopened.close();
    }
  });

  it("still stages lazily at default memtableRows when unstaged frozen bytes exceed the cap", async () => {
    // 32 MiB governor cap -> eager staging threshold is min(16 MiB, cap/4) = 8 MiB.
    const harness = new Harness("strict", "memory", undefined, undefined, {
      logRecycleBytes: 1 << 30,
      merges: { mode: "off" },
    });
    Object.assign(harness, { governor: new Governor(32 * 1024 * 1024) });
    const path = await harness.open();
    let tid = 0;
    await autocommit(path, async (s) => {
      tid =
        (
          await s.changeCatalog({
            kind: "createTable",
            table: tableInput("big_tx", [column("id", INT, false), column("body", TEXT, false)]),
          })
        ).id ?? 0;
    });
    const pad = "x".repeat(1024);
    await autocommit(path, async (s) => {
      // ~10 MiB of text across batches: fills the first byte-limited memtable (8 MiB >= 8 MiB cap)
      // and stages lazily on the next batch without running out of memory.
      for (let from = 0; from < 10_000; from += 500) {
        const ids = Array.from({ length: 500 }, (_, k) => from + k);
        const bodies = ids.map((id) => `${String(id)}:${pad}`);
        await s.table(tid).insert(batch(ints(ids), texts(bodies)), null);
      }
    });
    expect(path.maintenance.stages).toBeGreaterThan(0);
    await path.quiesce();
    const view = path.pin();
    try {
      expect((await rowsOf(view, tid)).length).toBe(10_000);
    } finally {
      view.release();
    }
    await harness.close();
    expect(harness.governor.usedBytes).toBe(0);
  });

  it("falls back cleanly from an unfunded multi-table flush batch to per-table flushes", async () => {
    const harness = new Harness("strict", "sim", undefined, undefined, {
      logRecycleBytes: 1 << 30,
      merges: { mode: "off" },
    });
    const path = await harness.open();
    const tableIds: number[] = [];
    for (let i = 0; i < 6; i++) {
      await autocommit(path, async (s) => {
        const id =
          (
            await s.changeCatalog({
              kind: "createTable",
              table: tableInput(`fb_${String(i)}`, [column("id", INT, false)]),
            })
          ).id ?? 0;
        tableIds.push(id);
      });
    }
    for (let i = 0; i < tableIds.length; i++) {
      const tid = need(tableIds[i]);
      await autocommit(path, (s) =>
        s.table(tid).insert(batch(ints([i * 10 + 1, i * 10 + 2])), null),
      );
    }

    // Inject a MetadataPressure refusal specifically on any multi-table flush writer ("flush t1,t2,..."),
    // while letting single-table flushes ("flush t1") succeed normally.
    let multiBatchRefusals = 0;
    const origBeginWrite = harness.space.beginWrite.bind(harness.space);
    harness.space.beginWrite = (label, options) => {
      if (label.startsWith("flush ") && label.includes(",")) {
        multiBatchRefusals += 1;
        throw new MetadataPressure(1024, 1024);
      }
      return origBeginWrite(label, options);
    };

    const flushesBefore = path.maintenance.flushes;
    await path.recycleLog();
    expect(multiBatchRefusals).toBeGreaterThan(0);
    // Fallback flushed all 6 tables individually without deadlock or write-path failure.
    expect(path.failure).toBeNull();
    expect(path.maintenance.flushes - flushesBefore).toBe(tableIds.length);

    const reopened = await harness.reopen();
    const view = reopened.pin();
    try {
      for (let i = 0; i < tableIds.length; i++) {
        expect(await rowsOf(view, need(tableIds[i]))).toEqual([[i * 10 + 1], [i * 10 + 2]]);
      }
    } finally {
      view.release();
    }
    await harness.space.audit();
    await harness.close();
    expect(harness.governor.usedBytes).toBe(0);
  });

  it("defers idle-ack flush during an active writer turn and strictly caps maximum delay", async () => {
    vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout", "performance"] });

    async function makeAppender(shouldDeferIdle: () => boolean) {
      const backend = new MemoryBackend();
      const lease = await backend.acquire();
      const session: StoreSession = await backend.open(lease);
      let headerWrites = 0;
      let logFlushes = 0;
      const origWriteHeader = session.writeLogHeader.bind(session);
      session.writeLogHeader = (slot, header) => {
        headerWrites += 1;
        return origWriteHeader(slot, header);
      };
      const origFlushLog = session.flushLog.bind(session);
      session.flushLog = () => {
        logFlushes += 1;
        return origFlushLog();
      };
      const log = new LogAppender(
        session,
        {
          salt: 1,
          chain: 1,
          end: 0,
          lastLsn: 0,
          generation: 0,
          nextSlot: 0,
          acked: { end: 0, chain: 1, lsn: 0 },
          rootSequence: 1,
        },
        true,
        () => undefined,
        undefined,
        undefined,
        undefined,
        shouldDeferIdle,
      );
      return {
        log,
        counts: () => ({ headerWrites, logFlushes }),
        cleanup: async () => {
          await log.close();
          await session.close();
          await lease.release();
        },
      };
    }

    // Case 1: Active writer commits at 110 ms -> idle flush is deferred and piggybacked onto the commit.
    let writerActive = true;
    const active = await makeAppender(() => writerActive);
    try {
      const lsn1 = await active.log.append(new Uint8Array([1, 2, 3]));
      await active.log.durable(lsn1);
      expect(active.counts()).toEqual({ headerWrites: 1, logFlushes: 1 });

      // Past IDLE_ARM_MS (45 ms) and first deferral step: still no redundant idle flush.
      await vi.advanceTimersByTimeAsync(110);
      expect(active.counts()).toEqual({ headerWrites: 1, logFlushes: 1 });

      // Next commit arrives and acknowledges lsn1 in its own header -> only 2 flushes total, not 3.
      writerActive = false;
      const lsn2 = await active.log.append(new Uint8Array([4, 5, 6]));
      await active.log.durable(lsn2);
      expect(active.counts()).toEqual({ headerWrites: 2, logFlushes: 2 });
    } finally {
      await active.cleanup();
    }

    // Case 2: Writer stays active forever -> strictly bounded by IDLE_DEFER_MAX_COUNT / IDLE_DEFER_MAX_MS.
    const stuck = await makeAppender(() => true);
    try {
      const lsn = await stuck.log.append(new Uint8Array([7, 8, 9]));
      await stuck.log.durable(lsn);
      expect(stuck.counts()).toEqual({ headerWrites: 1, logFlushes: 1 });

      // Still deferred right before the cap.
      const beforeCap =
        Math.min(IDLE_DEFER_MAX_MS, IDLE_ARM_MS + IDLE_DEFER_MAX_COUNT * IDLE_DEFER_STEP_MS) - 5;
      await vi.advanceTimersByTimeAsync(beforeCap);
      expect(stuck.counts()).toEqual({ headerWrites: 1, logFlushes: 1 });

      // Flushes once the cap is reached.
      await vi.advanceTimersByTimeAsync(10);
      expect(stuck.counts()).toEqual({ headerWrites: 2, logFlushes: 2 });
    } finally {
      await stuck.cleanup();
    }

    // Case 3: Writer becomes idle (e.g., rolls back) after 1 deferral -> flushes on next step.
    let rollbackActive = true;
    const rolledBack = await makeAppender(() => rollbackActive);
    try {
      const lsn = await rolledBack.log.append(new Uint8Array([10, 11]));
      await rolledBack.log.durable(lsn);
      await vi.advanceTimersByTimeAsync(IDLE_ARM_MS + 5);
      expect(rolledBack.counts()).toEqual({ headerWrites: 1, logFlushes: 1 });
      rollbackActive = false;
      await vi.advanceTimersByTimeAsync(IDLE_DEFER_STEP_MS);
      expect(rolledBack.counts()).toEqual({ headerWrites: 2, logFlushes: 2 });
    } finally {
      await rolledBack.cleanup();
    }
  });

  it("writes 256-byte small FileMetadata frames in a single space-meta-index write", async () => {
    const disk = new SimDisk();
    const opfs = opfsOver(disk);
    const lease = await opfs.backend.acquire();
    const session = await opfs.backend.open(lease);
    try {
      const metadata = session.metadata?.();
      if (metadata == null) throw new Error("Expected metadata store");
      await metadata.reset();
      opfs.reset();
      const small = new Uint8Array(METADATA_SMALL_BYTES).fill(0x5a);
      await metadata.write(0, small);
      await metadata.write(1, small);
      await metadata.write(2, small);
      // Exactly 1 write per small frame (3 total, down from 6).
      expect(opfs.count("space-meta-index:write")).toBe(3);

      const target = new Uint8Array(METADATA_PAGE_BYTES);
      for (let page = 0; page < 3; page++) {
        await metadata.read(page, target);
        expect(target.subarray(0, METADATA_SMALL_BYTES).every((b) => b === 0x5a)).toBe(true);
        expect(target.subarray(METADATA_SMALL_BYTES).every((b) => b === 0)).toBe(true);
      }
    } finally {
      await session.close();
      await lease.release();
    }
  });
});
