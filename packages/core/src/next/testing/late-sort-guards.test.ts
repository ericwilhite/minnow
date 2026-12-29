/**
 * Guard coverage for sparse memory-scan paths and LateFetchOperator fast-store fallback/cleanup:
 * - `!emitLocator` in table-scan.ts: sparse in-memory rows keep physical locators across Top-N,
 *   UPDATE, and DELETE.
 * - `store.reset()` in memory-scan.ts: sparse in-memory rows spanning multiple chunks do not
 *   retain stale rows across chunks.
 * - `LateFetchOperator` (`late-fetch.ts`): single-batch fast permute refused growth, multi-batch
 *   mid-collection refusal (`drainCollectedToSort` place & tail rows), `finish()` refusal,
 *   blocked downstream `ready()` closing fast stores, and `abort()` releasing all grants/spill.
 */
import { describe, expect, it, vi } from "vitest";
import { createReach } from "../../testing/reach.js";
import { ColumnStore } from "../exec/column-store.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { LateFetchOperator, ORDINAL_TYPE } from "../exec/late-fetch.js";
import type { Operator, PushResult, Transfer } from "../exec/pipeline.js";
import { chunkReads } from "../exec/scan.js";
import { SortOperator, sortMinimumBytes } from "../exec/sort.js";
import { Governor, type Grant } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { PhysicalType } from "../types.js";
import { packLocator } from "../vector/locator.js";
import { BATCH_ROWS, type Batch, type FlatVector } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1024 * 1024;

/** Wraps `grant` so `allocate` / `tryGrow` refuse once `limit` allocations succeed (fast-store refusal). */
function capGrant(
  grant: Grant,
  config: {
    allowAllocates?: number;
    denyTryGrowAfter?: number;
    onFree?: (bytes: number) => void;
    onRelease?: (bytes: number) => void;
  },
): Grant {
  let allocs = 0;
  let grows = 0;
  return {
    get label() {
      return grant.label;
    },
    get spillable() {
      return grant.spillable;
    },
    get held() {
      return grant.held;
    },
    get allocated() {
      return grant.allocated;
    },
    get loaned() {
      return grant.loaned;
    },
    allocate(bytes: number) {
      if (config.allowAllocates !== undefined && allocs >= config.allowAllocates) return false;
      allocs++;
      return grant.allocate(bytes);
    },
    free(bytes: number) {
      config.onFree?.(bytes);
      grant.free(bytes);
    },
    tryGrow(bytes: number) {
      if (config.denyTryGrowAfter !== undefined && grows >= config.denyTryGrowAfter) return false;
      grows++;
      return grant.tryGrow(bytes);
    },
    release(bytes: number) {
      config.onRelease?.(bytes);
      grant.release(bytes);
    },
    makeRoom: (bytes, signal) => grant.makeRoom?.(bytes, signal) ?? Promise.resolve(false),
    borrow: (bytes, signal) => grant.borrow(bytes, signal),
    onReclaimRequest: (cb) => grant.onReclaimRequest(cb),
    close: () => grant.close(),
  };
}

/** Collects rows pushed into downstream; optionally returns `"blocked"` to exercise `ready()`. */
function makeSink(types: readonly PhysicalType[], blockOnPush: boolean, onFirstBlock?: () => void) {
  const rows: Array<Record<string, unknown>> = [];
  const columns = types.map((type, i) => ({ name: `c${String(i)}`, type, nullable: true }));
  let pending: Promise<void> | null = null;
  let resolvePending: (() => void) | null = null;
  let blockedOnce = false;
  const sink: Operator = {
    push(batch: Batch, transfer?: Transfer): PushResult {
      const n = batch.selection?.count ?? batch.length;
      const flatCols = batch.columns.map((col, c) => {
        if (col.form !== "flat") throw new Error("expected flat output");
        const type = types[c];
        if (!type) throw new Error("missing output type");
        return { ...col, type };
      });
      rows.push(
        ...oracleRows({
          columns,
          batches: [{ length: batch.length, selection: batch.selection, columns: flatCols }],
        }),
      );
      transfer?.release();
      if (blockOnPush && n > 0) {
        pending = new Promise<void>((resolve) => {
          resolvePending = resolve;
        });
        if (!blockedOnce) {
          blockedOnce = true;
          onFirstBlock?.();
        }
        queueMicrotask(() => {
          resolvePending?.();
          resolvePending = null;
        });
        return "blocked";
      }
      return "ready";
    },
    ready() {
      const p = pending;
      pending = null;
      return p ?? Promise.resolve();
    },
    finish() {
      return undefined;
    },
    abort() {
      resolvePending?.();
      resolvePending = null;
    },
  };
  return { sink, rows };
}

describe("sparse memory-scan guards", () => {
  for (const cap of [64, 256]) {
    for (const shape of ["wide", "narrow"] as const) {
      it(`sparse in-memory rows keep their locators (${shape}, ${String(cap)} MiB)`, async () => {
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: cap * MiB,
        });
        try {
          const cols = Array.from({ length: shape === "wide" ? 18 : 1 }, (_, i) => `c${String(i)}`);
          await db.execute(
            `CREATE TABLE t (id INT PRIMARY KEY, n INT, ${cols.map((c) => `${c} TEXT`).join(", ")})`,
          );
          await db.execute(
            `INSERT INTO t SELECT x, x, ${cols.map((c) => `'${c}-' || x`).join(", ")} FROM generate_series(1, 1500) s(x)`,
          );
          await db.execute("DELETE FROM t WHERE id % 50 <> 7");
          const top = (await db.query("SELECT * FROM t ORDER BY n DESC LIMIT 5")).tuples();
          expect(top.map((r) => [r[0], r[2]])).toEqual(
            [1457, 1407, 1357, 1307, 1257].map((x) => [x, `c0-${String(x)}`]),
          );
          await db.execute("UPDATE t SET c0 = 'new' WHERE n = 57");
          await db.execute("DELETE FROM t WHERE n = 107");
          const all = (await db.query("SELECT id, c0 FROM t ORDER BY id LIMIT 4")).tuples();
          expect(all).toEqual([
            [7, "c0-7"],
            [57, "new"],
            [157, "c0-157"],
            [207, "c0-207"],
          ]);
        } finally {
          await db.close();
        }
      }, 60_000);
    }
  }

  for (const width of [2, 18]) {
    it(`sparse rows across multiple memory chunks reset scratch cleanly (${String(width)} columns)`, async () => {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: 256 * MiB,
      });
      try {
        const cols = Array.from({ length: width }, (_, i) => `c${String(i)}`);
        await db.execute(
          `CREATE TABLE t (id INT PRIMARY KEY, n INT, ${cols.map((c) => `${c} TEXT`).join(", ")})`,
        );
        await db.execute(
          `INSERT INTO t SELECT x, x * 7919 % 10007, ${cols.map((c) => `'${c}-' || x`).join(", ")} FROM generate_series(1, 9000) s(x)`,
        );
        const want = Array.from({ length: 9000 }, (_, i) => [i + 1, ((i + 1) * 7919) % 10007])
          .sort((a, b) => (a[1] ?? 0) - (b[1] ?? 0))
          .slice(0, 30)
          .map((r) => [r[0], `c0-${String(r[0])}`]);
        const top = (await db.query("SELECT * FROM t ORDER BY n LIMIT 30")).tuples();
        expect(top.map((r) => [r[0], r[2]])).toEqual(want);
        await db.execute("DELETE FROM t WHERE id % 500 <> 7");
        const all = (await db.query("SELECT id, c0 FROM t")).tuples();
        expect(all.map((r) => r.join()).sort()).toEqual(
          Array.from(
            { length: 18 },
            (_, i) => `${String(i * 500 + 7)},c0-${String(i * 500 + 7)}`,
          ).sort(),
        );
      } finally {
        await db.close();
      }
    }, 60_000);
  }
});

describe("LateFetchOperator fast-store drain, refusal, and closeFastStores guards", () => {
  it("handles single-batch refusal, multi-batch mid-collection drain, finish refusal, ready() close, and abort cleanup", async () => {
    const reach = createReach("late-fetch-fast-store", [
      "single-batch-fast",
      "single-batch-blocked-ready",
      "single-batch-refused-fallback",
      "multi-batch-fast",
      "multi-batch-blocked-ready",
      "multi-batch-first-empty-refusal",
      "multi-batch-mid-drain",
      "multi-batch-finish-refused-drain",
      "abort-closes-fast-stores",
    ]);

    const runCase = async (options: {
      groupRows: number;
      rowCount: number;
      pickIds: readonly number[];
      blockOnPush?: boolean;
      capRestore?: { allowAllocates?: number; denyTryGrowAfter?: number };
      refuseAppendFrom?: boolean;
      abortOnBlock?: boolean;
      extraRestoreBytes?: number;
    }) => {
      const core = await new StorageCore(options.groupRows).open();
      const governor = new Governor(64 * MiB);
      let snapshot: ReturnType<typeof core.harness.path.pin> | null = null;
      try {
        await core.execute(
          "CREATE TABLE lf (id INT PRIMARY KEY, body TEXT NOT NULL, tag TEXT NOT NULL)",
        );
        const input = Array.from({ length: options.rowCount }, (_, id) => ({
          id,
          body: `row-${String(id).padStart(4, "0")}-${"x".repeat(400 + (id % 97))}`,
          tag: `tag-${String((id * 17) % 13)}`,
        }));
        await core.writeBatch("insertBatch", "lf", input);
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();

        const def = core.harness.path.catalog.tableByName("lf");
        if (!def) throw new Error("missing lf table");
        snapshot = core.harness.path.pin();

        const types: PhysicalType[] = def.columns.map((c) => c.type);
        const restoreMin = sortMinimumBytes([...types, ORDINAL_TYPE]);
        const fetchGrant = await governor.admit({
          label: "test/fetch",
          minimumBytes: 4 * MiB,
          spillable: true,
        });
        const baseRestoreGrant = await governor.admit({
          label: "test/restore",
          minimumBytes: restoreMin + (options.extraRestoreBytes ?? 0),
          spillable: true,
        });
        const restoreGrant =
          options.capRestore !== undefined
            ? capGrant(baseRestoreGrant, options.capRestore)
            : baseRestoreGrant;

        const table = snapshot.table(def.id, { budget: fetchGrant });
        // Map each id to its physical locator across stored groups.
        const locById = new Map<number, number>();
        let cursor = 0;
        for (const seg of table.segments) {
          for (let pos = 0; pos < seg.rowCount; pos++, cursor++) {
            locById.set(cursor, packLocator(seg.index, pos));
          }
        }
        const pickLocs = options.pickIds.map((id) => {
          const loc = locById.get(id);
          if (loc === undefined) throw new Error(`missing locator for ${String(id)}`);
          return loc;
        });

        const arena = new OutputArena(fetchGrant, BATCH_ROWS);
        const controller = new AbortController();
        let op: LateFetchOperator | null = null;
        const { sink, rows } = makeSink(types, options.blockOnPush === true, () => {
          if (options.abortOnBlock === true) op?.abort(new Error("test abort"));
        });
        const locVec: FlatVector = {
          form: "flat",
          type: { kind: "locator", tableId: def.id },
          length: pickLocs.length,
          validity: null,
          data: { layout: "f64", values: Float64Array.from(pickLocs) },
        };
        const inputBatch: Batch = {
          length: pickLocs.length,
          selection: null,
          columns: [locVec],
        };

        try {
          op = new LateFetchOperator(
            {
              onePass: true,
              snapshot,
              tableId: def.id,
              columns: def.columns.map((c) => c.id),
              types,
              locator: 0,
              compile: {
                arena,
                params: { slots: [] },
                input: [{ kind: "locator", tableId: def.id }],
              },
              grant: fetchGrant,
              restoreGrant,
              reads: chunkReads,
              spill: core.spill,
              queryId: 900,
              targetBytes: 64 * 1024,
              signal: controller.signal,
              onPipeline: () => undefined,
              readTable: () => table,
              boundedMemory: true,
            },
            sink,
          );

          let failed: unknown = null;
          let sortFinishes = 0;
          let partialAppends = 0;
          let midBatchPartialAppends = 0;
          let emptyAppends = 0;
          let failedAppendFroms = 0;
          // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
          const origFinish = SortOperator.prototype.finish;
          // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
          const origAppend = ColumnStore.prototype.append;
          // eslint-disable-next-line @typescript-eslint/unbound-method -- forwarded with receiver
          const origAppendFrom = ColumnStore.prototype.appendFrom;
          const spyFinish = vi.spyOn(SortOperator.prototype, "finish").mockImplementation(function (
            this: SortOperator,
          ) {
            sortFinishes++;
            return origFinish.call(this);
          });
          const spyAppend = vi.spyOn(ColumnStore.prototype, "append").mockImplementation(function (
            this: ColumnStore,
            vectors,
            ids,
            from,
            count,
            dense,
          ) {
            const beforeRows = this.rows;
            const written = origAppend.call(this, vectors, ids, from, count, dense);
            if (written < count) {
              if (beforeRows + written === 0) emptyAppends++;
              else {
                partialAppends++;
                if (written > 0) midBatchPartialAppends++;
              }
            }
            return written;
          });
          const spyAppendFrom = vi
            .spyOn(ColumnStore.prototype, "appendFrom")
            .mockImplementation(function (this: ColumnStore, src, cols, ids, start, count) {
              const written =
                options.refuseAppendFrom === true && failedAppendFroms === 0
                  ? 0
                  : origAppendFrom.call(this, src, cols, ids, start, count);
              if (written < count) failedAppendFroms++;
              return written;
            });
          try {
            const pushed = op.push(inputBatch);
            if (pushed === "blocked") await op.ready();
            await op.finish();
          } catch (error) {
            failed = error;
          } finally {
            spyFinish.mockRestore();
            spyAppend.mockRestore();
            spyAppendFrom.mockRestore();
            await op.closed;
          }
          const expected = options.pickIds.map((id) => {
            const r = input[id];
            if (!r) throw new Error(`missing input row ${String(id)}`);
            return { c0: r.id, c1: r.body, c2: r.tag };
          });
          return {
            rows,
            expected,
            failed,
            sortFinishes,
            partialAppends,
            midBatchPartialAppends,
            emptyAppends,
            failedAppendFroms,
            restoreAllocated: baseRestoreGrant.allocated,
            restoreHeld: baseRestoreGrant.held,
            restoreMin,
            spillBytes: core.spill.bytesInUse,
          };
        } finally {
          arena.close();
          fetchGrant.close();
          baseRestoreGrant.close();
        }
      } finally {
        snapshot?.release();
        await core.close();
        expect(governor.usedBytes).toBe(0);
        expect(core.spill.bytesInUse).toBe(0);
      }
    };

    // Reversed / scrambled pick order so `direct` is false and reordering must happen.
    const singlePicks = [19, 3, 14, 0, 11, 7, 15, 2, 18, 6];
    const multiPicks = [
      185, 12, 140, 4, 99, 173, 28, 115, 63, 191, 7, 154, 42, 88, 127, 1, 166, 51, 108, 35,
    ];

    // 1. Single-batch fast permute (ready downstream).
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 256,
        rowCount: 32,
        pickIds: singlePicks,
        extraRestoreBytes: 256 * 1024,
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.restoreAllocated).toBe(0);
      reach.reach("single-batch-fast");
    }

    // 2. Single-batch fast permute (blocked downstream -> ready() calls closeFastStores).
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 256,
        rowCount: 32,
        pickIds: singlePicks,
        blockOnPush: true,
        extraRestoreBytes: 256 * 1024,
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.restoreAllocated).toBe(0);
      expect(r.restoreHeld).toBeLessThanOrEqual(r.restoreMin);
      reach.reach("single-batch-blocked-ready");
    }

    // 3. Single-batch fast permute refused growth (`store.append < count`) -> SortOperator fallback.
    reach.beginHistory();
    {
      // With 0 extra bytes and tryGrow denied, single-batch ColumnStore cannot fit beside restoreMin;
      // Wait: single-batch fast permute charges `context.restoreGrant` directly, so allow 1 alloc
      // (enough for chunk header, not varlen slab) then deny tryGrow/allocs? Actually capGrant
      // denying allocate after 1 call forces `store.append < count`, then SortOperator needs
      // allocations! Use `denyTryGrowAfter: 0` with `extraRestoreBytes: 0` so ColumnStore's
      // allocation fails or exceeds restoreGrant! Wait: restoreGrant ALREADY holds `restoreMin`
      // (> 512 KiB), so deny allocate ONLY for ColumnStore by using `extraRestoreBytes: 0` on
      // multi-batch `collectedCharge` (which preserves `restoreMin` headroom) — and for single-batch
      // use a 1-shot refusal on the very first allocate that returns false once, then allows!
      const core = await new StorageCore(256).open();
      const governor = new Governor(64 * MiB);
      let snapshot: ReturnType<typeof core.harness.path.pin> | null = null;
      try {
        await core.execute("CREATE TABLE lf (id INT PRIMARY KEY, body TEXT NOT NULL)");
        const input = Array.from({ length: 32 }, (_, id) => ({
          id,
          body: `v-${String(id)}-${"z".repeat(400)}`,
        }));
        await core.writeBatch("insertBatch", "lf", input);
        await core.harness.path.recycleLog();
        await core.harness.path.quiesce();
        const def = core.harness.path.catalog.tableByName("lf");
        if (!def) throw new Error("missing lf table");
        snapshot = core.harness.path.pin();
        const types: PhysicalType[] = def.columns.map((c) => c.type);
        const restoreMin = sortMinimumBytes([...types, ORDINAL_TYPE]);
        const fetchGrant = await governor.admit({
          label: "test/fetch",
          minimumBytes: 4 * MiB,
          spillable: true,
        });
        const baseRestoreGrant = await governor.admit({
          label: "test/restore",
          minimumBytes: restoreMin,
          spillable: true,
        });
        // Fail the first allocation (ColumnStore's fast single-batch attempt), then allow
        // the fallback SortOperator to allocate normally.
        let refused = 0;
        const restoreGrant: Grant = {
          ...baseRestoreGrant,
          get label() {
            return baseRestoreGrant.label;
          },
          get spillable() {
            return baseRestoreGrant.spillable;
          },
          get held() {
            return baseRestoreGrant.held;
          },
          get allocated() {
            return baseRestoreGrant.allocated;
          },
          get loaned() {
            return baseRestoreGrant.loaned;
          },
          allocate(bytes: number) {
            if (refused < 1) {
              refused++;
              return false;
            }
            return baseRestoreGrant.allocate(bytes);
          },
          free: (b) => baseRestoreGrant.free(b),
          tryGrow: (b) => baseRestoreGrant.tryGrow(b),
          release: (b) => baseRestoreGrant.release(b),
          makeRoom: (b, s) => baseRestoreGrant.makeRoom?.(b, s) ?? Promise.resolve(false),
          borrow: (b, s) => baseRestoreGrant.borrow(b, s),
          onReclaimRequest: (cb) => baseRestoreGrant.onReclaimRequest(cb),
          close: () => baseRestoreGrant.close(),
        };
        const table = snapshot.table(def.id, { budget: fetchGrant });
        const arena = new OutputArena(fetchGrant, BATCH_ROWS);
        const controller = new AbortController();
        const { sink, rows } = makeSink(types, false);
        const locVec: FlatVector = {
          form: "flat",
          type: { kind: "locator", tableId: def.id },
          length: singlePicks.length,
          validity: null,
          data: {
            layout: "f64",
            values: Float64Array.from(singlePicks.map((pos) => packLocator(0, pos))),
          },
        };
        try {
          const op = new LateFetchOperator(
            {
              onePass: true,
              snapshot,
              tableId: def.id,
              columns: def.columns.map((c) => c.id),
              types,
              locator: 0,
              compile: {
                arena,
                params: { slots: [] },
                input: [{ kind: "locator", tableId: def.id }],
              },
              grant: fetchGrant,
              restoreGrant,
              reads: chunkReads,
              spill: core.spill,
              queryId: 901,
              targetBytes: 64 * 1024,
              signal: controller.signal,
              onPipeline: () => undefined,
              readTable: () => table,
              boundedMemory: true,
            },
            sink,
          );
          if (
            op.push({ length: singlePicks.length, selection: null, columns: [locVec] }) ===
            "blocked"
          )
            await op.ready();
          await op.finish();
          await op.closed;
          expect(refused).toBeGreaterThan(0);
          expect(rows).toEqual(
            singlePicks.map((id) => {
              const r = input[id];
              if (!r) throw new Error(`missing input row ${String(id)}`);
              return { c0: r.id, c1: r.body };
            }),
          );
          expect(baseRestoreGrant.allocated).toBe(0);
          reach.reach("single-batch-refused-fallback");
        } finally {
          arena.close();
          fetchGrant.close();
          baseRestoreGrant.close();
        }
      } finally {
        snapshot?.release();
        await core.close();
        expect(governor.usedBytes).toBe(0);
        expect(core.spill.bytesInUse).toBe(0);
      }
    }

    // 4. Multi-batch fast path (ready downstream) across multiple 32-row stored groups.
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 32,
        rowCount: 200,
        pickIds: multiPicks,
        extraRestoreBytes: 512 * 1024,
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.restoreAllocated).toBe(0);
      reach.reach("multi-batch-fast");
    }

    // 5. Multi-batch fast path (blocked downstream -> finish() returns ready().finally(closeFastStores)).
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 32,
        rowCount: 200,
        pickIds: multiPicks,
        blockOnPush: true,
        extraRestoreBytes: 512 * 1024,
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.restoreAllocated).toBe(0);
      expect(r.restoreHeld).toBeLessThanOrEqual(r.restoreMin);
      reach.reach("multi-batch-blocked-ready");
    }

    // 6. Multi-batch first-batch zero-row refusal (`store.rows === 0`): deny tryGrow on first batch
    //    with 0 extra bytes so collectedCharge refuses before any row is written, then SortOperator runs.
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 32,
        rowCount: 200,
        pickIds: multiPicks,
        extraRestoreBytes: 0,
        capRestore: { denyTryGrowAfter: 0 },
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.emptyAppends).toBeGreaterThan(0);
      expect(r.sortFinishes).toBe(1);
      expect(r.restoreAllocated).toBe(0);
      reach.reach("multi-batch-first-empty-refusal");
    }

    // 7. Multi-batch mid-collection refusal (`0 < written < n`, `store.rows > 0`): pick 8 rows per
    //    32-row group (interleaved ordinals) and give enough extra bytes for the first batch plus
    //    part of the second batch, then refuse further `tryGrow`, forcing `drainCollectedToSort`
    //    to drain collected rows AND forward the unwritten tail `written .. n - 1` at `at + written`!
    reach.beginHistory();
    {
      const midPicks = [
        66, 2, 34, 69, 5, 37, 72, 8, 40, 75, 11, 43, 78, 14, 46, 81, 17, 49, 84, 20, 52, 87, 23, 55,
      ];
      const r = await runCase({
        groupRows: 32,
        rowCount: 128,
        pickIds: midPicks,
        extraRestoreBytes: 12 * 1024,
        capRestore: { denyTryGrowAfter: 0 },
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.partialAppends).toBeGreaterThan(0);
      expect(r.midBatchPartialAppends).toBeGreaterThan(0);
      expect(r.sortFinishes).toBe(1);
      expect(r.restoreAllocated).toBe(0);
      reach.reach("multi-batch-mid-drain");
    }

    // 8. Multi-batch finish() refusal (`dst.appendFrom < count`): collect all 20 rows in
    //    `collected`, then refuse `dst.appendFrom` in `finish()`, forcing
    //    `drainCollectedToSort(src, null, count).then(() => ensureSort().finish())`!
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 32,
        rowCount: 200,
        pickIds: multiPicks,
        extraRestoreBytes: 512 * 1024,
        refuseAppendFrom: true,
      });
      expect(r.failed).toBeNull();
      expect(r.rows).toEqual(r.expected);
      expect(r.failedAppendFroms).toBeGreaterThan(0);
      expect(r.sortFinishes).toBe(1);
      expect(r.restoreAllocated).toBe(0);
      reach.reach("multi-batch-finish-refused-drain");
    }

    // 9. Abort while downstream is blocked holding `reordered` -> closeFastStores frees all bytes.
    reach.beginHistory();
    {
      const r = await runCase({
        groupRows: 32,
        rowCount: 200,
        pickIds: multiPicks,
        blockOnPush: true,
        abortOnBlock: true,
        extraRestoreBytes: 512 * 1024,
      });
      expect(r.failed).not.toBeNull();
      expect(r.restoreAllocated).toBe(0);
      expect(r.restoreHeld).toBeLessThanOrEqual(r.restoreMin);
      reach.reach("abort-closes-fast-stores");
    }

    reach.assertReached();
  }, 120_000);
});
