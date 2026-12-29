/**
 * Guard coverage for sparse memory-scan paths and LateFetchOperator fast-store fallback/cleanup:
 * - `!emitLocator` in table-scan.ts: sparse in-memory rows keep physical locators across Top-N,
 *   UPDATE, and DELETE.
 * - `store.reset()` in memory-scan.ts: sparse in-memory rows spanning multiple chunks do not
 *   retain stale rows across chunks.
 * - `LateFetchOperator` (`late-fetch.ts`): rows put in order without a sort, and what happens when
 *   memory for that is refused at any step, when downstream blocks, and on abort.
 */
import { describe, expect, it, vi } from "vitest";
import { ReservedGrant } from "../exec/admission.js";
import { ColumnStore } from "../exec/column-store.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { LateFetchOperator, ORDINAL_TYPE } from "../exec/late-fetch.js";
import type { Operator, PushResult, Transfer } from "../exec/pipeline.js";
import { chunkReads } from "../exec/scan.js";
import { SortOperator, sortMinimumBytes } from "../exec/sort.js";
import { Governor, type Grant } from "../memory/governor.js";
import { StepLoans } from "../memory/step-loans.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { PhysicalType } from "../types.js";
import { packLocator } from "../vector/locator.js";
import { BATCH_ROWS, type Batch, type FlatVector } from "../vector/vector.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1024 * 1024;

/** `grant`, which refuses its first allocation. */
function refusingFirst(grant: Grant): Grant {
  let refused = false;
  return new Proxy(grant, {
    get(target, key) {
      if (key === "allocate")
        return (bytes: number) => {
          if (refused) return target.allocate(bytes);
          refused = true;
          return false;
        };
      const value: unknown = Reflect.get(target, key, target);
      return typeof value === "function" ? (value.bind(target) as unknown) : value;
    },
  });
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

describe("late-fetched rows put back in order", () => {
  interface FetchCase {
    readonly groupRows: number;
    readonly rowCount: number;
    readonly pickIds: readonly number[];
    /** Memory left for growth past what the operator was admitted with; all of it by default. */
    readonly room?: number;
    readonly refuseFirst?: boolean;
    readonly refuseAppendFrom?: boolean;
    readonly blockOnPush?: boolean;
    readonly abortOnBlock?: boolean;
  }
  const laneBytes = 2 * MiB;

  const runCase = async (options: FetchCase) => {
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
      const fixed = await governor.admit({
        label: "test/restore-fixed",
        minimumBytes: restoreMin + laneBytes,
        spillable: true,
      });
      const growth = await governor.admit({
        label: "test/restore",
        minimumBytes: 0,
        spillable: true,
      });
      const others = await governor.admit({
        label: "test/others",
        minimumBytes:
          options.room === undefined
            ? 0
            : governor.capBytes - governor.reserveBytes - governor.usedBytes - options.room,
        spillable: true,
      });
      // As a plan reserves it: the sort's minimum, growth, and a lane that only loans may use.
      const reserved = new ReservedGrant(
        fixed,
        growth,
        restoreMin,
        new StepLoans(fixed, laneBytes, "test/restore-lane"),
      );
      const restoreGrant = options.refuseFirst === true ? refusingFirst(reserved) : reserved;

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
          midBatchPartialAppends,
          emptyAppends,
          failedAppendFroms,
          allocated: reserved.allocated,
          grown: growth.held,
        };
      } finally {
        arena.close();
        fetchGrant.close();
        reserved.close();
        for (const grant of [growth, fixed, others]) grant.close();
      }
    } finally {
      snapshot?.release();
      await core.close();
      expect(governor.usedBytes).toBe(0);
      expect(core.spill.bytesInUse).toBe(0);
    }
  };

  // Out of order, so the rows cannot pass straight through.
  const oneBatch: FetchCase = {
    groupRows: 256,
    rowCount: 32,
    pickIds: [19, 3, 14, 0, 11, 7, 15, 2, 18, 6],
  };
  const manyBatches: FetchCase = {
    groupRows: 32,
    rowCount: 200,
    pickIds: [185, 12, 140, 4, 99, 173, 28, 115, 63, 191, 7, 154, 42, 88, 127, 1, 166, 51, 108, 35],
  };
  const eightPerBatch: FetchCase = {
    groupRows: 32,
    rowCount: 128,
    pickIds: [
      66, 2, 34, 69, 5, 37, 72, 8, 40, 75, 11, 43, 78, 14, 46, 81, 17, 49, 84, 20, 52, 87, 23, 55,
    ],
  };

  it.each<[string, FetchCase, "stores" | "sort"]>([
    ["one batch", oneBatch, "stores"],
    ["one batch, downstream blocks", { ...oneBatch, blockOnPush: true }, "stores"],
    ["one batch, its store refused", { ...oneBatch, refuseFirst: true }, "sort"],
    ["several batches", manyBatches, "stores"],
    ["several batches, downstream blocks", { ...manyBatches, blockOnPush: true }, "stores"],
    ["several batches, no room for the first", { ...manyBatches, room: 0 }, "sort"],
    ["several batches, room for a part", { ...eightPerBatch, room: 12 * 1024 }, "sort"],
    ["several batches, last copy refused", { ...manyBatches, refuseAppendFrom: true }, "sort"],
  ])("%s", async (name, options, by) => {
    const r = await runCase(options);
    expect(r.failed).toBeNull();
    expect(r.rows).toEqual(r.expected);
    expect(r.sortFinishes).toBe(by === "sort" ? 1 : 0);
    if (options.room === 0) expect(r.emptyAppends).toBeGreaterThan(0);
    if (name.endsWith("for a part")) expect(r.midBatchPartialAppends).toBeGreaterThan(0);
    if (options.refuseAppendFrom === true) expect(r.failedAppendFroms).toBeGreaterThan(0);
    expect(r.allocated).toBe(0);
    expect(r.grown).toBe(0);
  });

  it("returns all memory when it is aborted while downstream is blocked", async () => {
    const r = await runCase({ ...manyBatches, blockOnPush: true, abortOnBlock: true });
    expect(r.failed).not.toBeNull();
    expect(r.allocated).toBe(0);
    expect(r.grown).toBe(0);
  });
});
