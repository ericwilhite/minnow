/**
 * Adversarial tests for the idle fold (F8, PR #153, branch `f8/idle-fold`).
 *
 * Each test below fails on `f8/idle-fold` (head 096b96bb) and passes on `main`.
 */
import { describe, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import type { WritePathImpl } from "./engine.js";
import {
  autocommit,
  batch,
  column,
  Harness,
  INT,
  ints,
  rowsOf,
  tableInput,
} from "./test-support.js";

const pause = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));

async function createIntTable(path: WritePathImpl, name: string): Promise<number> {
  let t = 0;
  await autocommit(path, async (s) => {
    t =
      (
        await s.changeCatalog({
          kind: "createTable",
          table: tableInput(name, [column("id", INT, false), column("v", INT)]),
        })
      ).id ?? 0;
  });
  return t;
}

async function insertInts(
  path: WritePathImpl,
  t: number,
  from: number,
  count: number,
): Promise<void> {
  const ids = Array.from({ length: count }, (_, k) => from + k);
  await autocommit(path, (s) =>
    s.table(t).insert(batch(ints(ids), ints(ids.map((x) => x * 10))), null),
  );
}

describe("idle fold (F8) adversarial findings", () => {
  /**
   * Finding 1: Multi-table idle fold freezes every qualifying live memtable in one batch,
   * pushing `frozenMemtableBytes` past `FROZEN_MEMTABLE_CAP_BYTES` (16 MiB) and triggering
   * backpressure in `begin()` (`while (this.#frozenBytes() > FROZEN_MEMTABLE_CAP_BYTES)`).
   * A writer to an unrelated table is then blocked until the idle fold's flushes drain.
   *
   * Uses default `FOLD_ROWS` (1,024), default `FOLD_BYTES` (4 MiB), default `LOG_RECYCLE_BYTES`
   * (8 MiB), and default `Governor`. Passes on `main` (no idle fold freezes the tables).
   */
  it("finding 1: multi-table idle fold freezes past FROZEN_MEMTABLE_CAP_BYTES and blocks an unrelated writer", async () => {
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    let armPark = false;
    let parked = false;
    const harness = new Harness("strict", "memory", undefined, undefined, {
      beforeFlushPublish: async () => {
        if (!armPark || parked) return;
        parked = true;
        entered();
        await gate;
      },
    });
    const path = await harness.open();
    try {
      // 5 tables with 4 secondary indexes each: ~4.8 MiB live memtable per table (< MEMTABLE_BYTES
      // 8 MiB), ~24 MiB total (> FROZEN_MEMTABLE_CAP_BYTES 16 MiB), ~1 MiB WAL (< LOG_RECYCLE_BYTES
      // 8 MiB), 0 frozen memtables, backpressure = false.
      for (let i = 0; i < 5; i++) {
        let t = 0;
        await autocommit(path, async (s) => {
          t =
            (
              await s.changeCatalog({
                kind: "createTable",
                table: tableInput(`t${String(i)}`, [
                  column("id", INT, false),
                  column("a", INT),
                  column("b", INT),
                  column("c", INT),
                  column("d", INT),
                ]),
              })
            ).id ?? 0;
        });
        const def = path.catalog.table(t);
        if (def === undefined) throw new Error(`missing table ${String(t)}`);
        for (const col of def.columns.slice(1)) {
          await autocommit(path, (s) =>
            s.changeCatalog({
              kind: "createIndex",
              index: {
                tableId: t,
                name: `idx_${String(i)}_${col.name}`,
                columnIds: [col.id],
                unique: false,
                role: "secondary",
              },
            }),
          );
        }
        const ids = Array.from({ length: 10_000 }, (_, k) => k);
        await autocommit(path, (s) =>
          s.table(t).insert(batch(ints(ids), ints(ids), ints(ids), ints(ids), ints(ids)), null),
        );
      }
      const other = await createIntTable(path, "other");
      expect(path.stats().frozenMemtables).toBe(0);
      expect(path.stats().backpressure).toBe(false);
      expect(path.stats().memtableBytes).toBeGreaterThan(16 * 1024 * 1024);

      armPark = true;
      // On f8/idle-fold, the idle fold fires after ~100 ms and parks in beforeFlushPublish.
      // On main, no idle fold runs so the 300 ms wait simply elapses.
      await Promise.race([started, pause(300)]);

      // A tiny write to an unrelated table must not be blocked by the idle fold.
      const writeResult = await Promise.race([
        insertInts(path, other, 0, 1).then(() => "committed" as const),
        pause(500).then(() => "blocked" as const),
      ]);
      resume();
      await path.quiesce();
      expect(writeResult).toBe("committed");
    } finally {
      resume();
      await harness.close();
    }
    expect(harness.governor.usedBytes).toBe(0);
  }, 30_000);

  /**
   * Finding 2: While an idle fold is running (`#spilling = true`, `#flushesWriting > 0`),
   * `#canRetireIdleForecasts()` returns `false`, so `reclaimWriter()` refuses to call
   * `credits.reclaimIdleForecasts()` and keeps ~9 MiB of idle commit/merge/row forecasts held.
   * A reader/query admission that fits within `governor.usableCapacity()` (and succeeds
   * immediately on `main`) is blocked until the idle fold finishes.
   *
   * Uses default `FOLD_ROWS` (1,024). Passes on `main`.
   */
  it("finding 2: in-flight idle fold blocks a reader admission that needs idle-forecast credit", async () => {
    let resume!: () => void;
    const gate = new Promise<void>((resolve) => (resume = resolve));
    let entered!: () => void;
    const started = new Promise<void>((resolve) => (entered = resolve));
    let armPark = false;
    let parked = false;
    const harness = new Harness("strict", "memory", undefined, undefined, {
      beforeFlushPublish: async () => {
        if (!armPark || parked) return;
        parked = true;
        entered();
        await gate;
      },
    });
    Object.defineProperty(harness, "governor", { value: new Governor(32 << 20) });
    const path = await harness.open();
    const governor = harness.governor;
    try {
      const t = await createIntTable(path, "t");
      await insertInts(path, t, 0, 1200);
      await path.quiesce();
      armPark = true;

      // On f8/idle-fold, the idle fold starts after ~100 ms and parks in beforeFlushPublish.
      // On main, no fold runs so 300 ms passes with the writer idle.
      await Promise.race([started, pause(300)]);

      // Request 20 MiB (< usableCapacity ~26 MiB, > immediately free ~16 MiB while idle forecasts
      // are held). On main, reclaimIdleForecasts() serves it immediately; on f8/idle-fold it blocks.
      const readerResult = await Promise.race([
        governor
          .admit({ label: "reader during fold", minimumBytes: 20 << 20, spillable: false })
          .then((g) => {
            g.close();
            return "admitted" as const;
          }),
        pause(500).then(() => "blocked" as const),
      ]);
      resume();
      await path.quiesce();
      expect(readerResult).toBe("admitted");
    } finally {
      resume();
      await harness.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 20_000);

  /**
   * Finding 3: A speculative idle fold that encounters a `MemoryAdmissionError` (SQLSTATE 53200)
   * when its flush metadata cannot fit beside another permanent holder on the shared governor
   * permanently poisons `path.failure`, breaking all subsequent writes even after the memory
   * pressure is released.
   *
   * Uses default `FOLD_ROWS` (1,024). Passes on `main` (nothing speculatively flushes on idle).
   */
  it("finding 3: speculative idle fold hitting 53200 (OOM) permanently poisons the write path", async () => {
    const harness = new Harness("strict", "memory", undefined, undefined, {
      flushMetadataBytes: () => 22 * 1024 * 1024,
    });
    Object.defineProperty(harness, "governor", { value: new Governor(32 << 20) });
    const path = await harness.open();
    const governor = harness.governor;
    try {
      const t = await createIntTable(path, "t");
      // A peer permanent subsystem holds 12 MiB on the shared 32 MiB governor.
      const peer = await governor.admit({
        label: "peer subsystem",
        minimumBytes: 12 * 1024 * 1024,
        spillable: false,
      });
      const unreg = governor.registerPermanent(() => peer.held, "peer subsystem");

      await insertInts(path, t, 0, 1200);
      expect(path.maintenance.flushes).toBe(0);

      // Wait for the idle fold to fire and attempt its speculative flush.
      await pause(400);

      // Peer subsystem releases its permanent holdings.
      unreg();
      peer.close();
      await pause(100);

      // A speculative background fold must not permanently fail the write path.
      expect(path.failure).toBeNull();
      await insertInts(path, t, 1200, 10);
      const view = path.pin();
      try {
        expect((await rowsOf(view, t)).length).toBe(1210);
      } finally {
        view.release();
      }
    } finally {
      await harness.close();
    }
    expect(governor.usedBytes).toBe(0);
  }, 20_000);
});
