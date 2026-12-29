/**
 * Admission and fallback for wide Top-N late materialization:
 * - Unretained memory segments must be retained before running the late plan when the unretained
 *   publication envelope exceeds `budgetRoom` while staying below `servable` (no 53200 refusal at
 *   61..66 MiB with `LIMIT $1` or non-fixed sort keys, and peak governor demand stays bounded).
 * - If the late plan's own admission (`runtime.reserve`) is refused beside a concurrent holder such
 *   as an open cursor, execution must reset sizing state and fall back cleanly to the ordinary plan
 *   without leaking grants or refusing a query that the ordinary plan can serve.
 */
import fc from "fast-check";
import { describe, expect, it } from "vitest";
import { createReach } from "../../testing/reach.js";
import { seedsFor } from "../../testing/seeds.js";
import { MinnowDatabase } from "../owner/database.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
import { MemoryBackend } from "../storage/memory-store.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1024 * 1024;
const KiB = 1024;

describe("wide Top-N late-sort admission and cursor fallback", () => {
  it.each(seedsFor("next-late-sort-resident-cap", [0xe101, 0xe102]))(
    "retains resident memory sources at 61..66 MiB without requesting an unretained 60 MiB envelope (seed %i)",
    async (seed) => {
      const reach = createReach("late-sort-resident-cap", [
        "int-literal",
        "int-param",
        "text-param",
        "decimal-param",
        "uuid-param",
        "critical-63744k",
      ]);
      // 20-column shape matching the exact critical boundary where the unretained envelope sits
      // right at servable (~62.19 MiB) at 63,744 KiB.
      const cols18 = Array.from({ length: 18 }, (_, i) => `c${String(i)}`);
      const ddl20 = `CREATE TABLE t (id INT PRIMARY KEY, n INT, ${cols18.map((c) => `${c} TEXT`).join(", ")})`;
      const insert20 = `INSERT INTO t SELECT x, x, ${cols18.map(() => `'abcdefghij' || x`).join(", ")} FROM generate_series(1, 100) s(x)`;
      const criticalShapes = [
        { label: "int-literal", sql: "SELECT * FROM t ORDER BY n LIMIT 10", params: [] },
        { label: "int-param", sql: "SELECT * FROM t ORDER BY n LIMIT $1", params: [10] },
        { label: "text-param", sql: "SELECT * FROM t ORDER BY c0 LIMIT $1", params: [10] },
      ] as const;

      for (const shape of criticalShapes) {
        reach.beginHistory();
        const db = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: 63_744 * KiB,
        });
        try {
          await db.execute(ddl20);
          await db.execute(insert20);
          const res = await db.query(shape.sql, [...shape.params]);
          expect(res.tuples().length, `${shape.label} @ 63744 KiB`).toBe(10);
          reach.reach(shape.label);
          reach.reach("critical-63744k");
        } finally {
          await db.close();
        }
      }

      // Check peak governor demand directly across all key types at 64 MiB: retaining the resident
      // memory segment drops the ~50 MiB publication envelope so peak usage stays well under 25 MiB.
      const ddlTyped = `CREATE TABLE t (
        id INT PRIMARY KEY,
        n INT,
        dec NUMERIC(12,2),
        u UUID,
        ${cols18.map((c) => `${c} TEXT`).join(", ")}
      )`;
      const insertTyped = `INSERT INTO t
        SELECT
          x,
          (x * 7919) % 10007,
          (x * 13 + 0.25)::numeric(12,2),
          ('00000000-0000-4000-8000-' || lpad(x::text, 12, '0'))::uuid,
          ${cols18.map((_, i) => `'abcdefghij' || ((x + ${String(i)}) % 97)::text`).join(", ")}
        FROM generate_series(1, 100) s(x)`;
      const typedShapes = [
        { label: "int-literal", sql: "SELECT * FROM t ORDER BY n, id LIMIT 10", params: [] },
        { label: "int-param", sql: "SELECT * FROM t ORDER BY n, id LIMIT $1", params: [10] },
        { label: "text-param", sql: "SELECT * FROM t ORDER BY c0, id LIMIT $1", params: [10] },
        {
          label: "decimal-param",
          sql: "SELECT * FROM t ORDER BY dec DESC, id LIMIT $1",
          params: [10],
        },
        { label: "uuid-param", sql: "SELECT * FROM t ORDER BY u DESC, id LIMIT $1", params: [10] },
      ] as const;

      for (const shape of typedShapes) {
        reach.beginHistory();
        const core = new StorageCore(undefined);
        const governor = new Governor(64 * MiB);
        (core.harness as { governor: Governor }).governor = governor;
        await core.open();
        try {
          await core.execute(ddlTyped);
          await core.execute(insertTyped);
          let held = 0,
            queryPeak = 0;
          Governor.observeHoldings = (_grant, delta) => {
            held += delta;
            if (held > queryPeak) queryPeak = held;
          };
          try {
            const res = await core.execute(shape.sql, shape.params);
            expect("batches" in res).toBe(true);
          } finally {
            Governor.observeHoldings = null;
          }
          expect(queryPeak, `${shape.label} queryPeak @ 64 MiB`).toBeLessThan(20 * MiB);
          expect(core.lastProfile?.pipelines).toBe(2);
          reach.reach(shape.label);
        } finally {
          await core.close();
        }
      }

      // Generated cap sweep across 61..66 MiB in 64 KiB increments.
      await fc.assert(
        fc.asyncProperty(
          fc.integer({ min: 0, max: 80 }),
          fc.integer({ min: 0, max: criticalShapes.length - 1 }),
          async (step, shapeIndex) => {
            const capKiB = 61 * 1024 + step * 64;
            const shape = criticalShapes[shapeIndex];
            if (!shape) throw new Error("shape");
            const db = await MinnowDatabase.open({
              backend: new MemoryBackend(),
              memoryLimitBytes: capKiB * KiB,
            });
            try {
              await db.execute(ddl20);
              await db.execute(insert20);
              const res = await db.query(shape.sql, [...shape.params]);
              expect(res.tuples().length, `${shape.label} @ ${String(capKiB)} KiB`).toBe(10);
            } finally {
              await db.close();
            }
          },
        ),
        { seed, numRuns: 8 },
      );
      reach.assertReached();
    },
    120_000,
  );

  it("falls back to the ordinary plan when late-sort admission is refused beside an open cursor", async () => {
    const reach = createReach("late-sort-cursor-fallback", [
      "wide-18x300-cap32",
      "wide-60x20-cap32",
      "fallback-pipeline-1",
    ]);

    const makeLoader = (width: number, len: number) => {
      const cols = Array.from({ length: width }, (_, i) => `c${String(i)}`);
      const ddl = `CREATE TABLE t (id INT PRIMARY KEY, k INT, ${cols.map((c) => `${c} TEXT`).join(", ")})`;
      const load = async (
        exec: (sql: string) => Promise<unknown>,
        compact?: () => Promise<unknown>,
      ) => {
        await exec(ddl);
        for (let from = 1; from <= 1200; from += 100) {
          const to = Math.min(1200, from + 99);
          await exec(
            `INSERT INTO t SELECT x, x * 7919 % 10007, ${cols
              .map(
                (_, i) =>
                  `CASE WHEN x % 5 = ${String(i % 5)} THEN NULL ELSE repeat('v', x * ${String(i + 3)} % ${String(len)}) || x::text END`,
              )
              .join(", ")} FROM generate_series(${String(from)}, ${String(to)}) s(x)`,
          );
          if (compact && from % 700 === 1) await compact();
        }
      };
      return { load };
    };

    // 1. Real owner + open cursor: 18x300 @ 30.5 MiB (tightened from 32 MiB to match exact-packed
    //    result frames and columnar 20-column sort savings; `prefetchBytes: MiB` keeps the 2.5 MiB
    //    exact-packed cursor paused mid-sort beside the Top-N query across all 5 rounds).
    for (const { label, width, len, capMiB } of [
      { label: "wide-18x300-cap32", width: 18, len: 300, capMiB: 30.5 },
      { label: "wide-60x20-cap32", width: 60, len: 20, capMiB: 32 },
    ] as const) {
      reach.beginHistory();
      const { load } = makeLoader(width, len);
      const expected = new Map<number, unknown[][]>();
      {
        const ref = await MinnowDatabase.open({
          backend: new MemoryBackend(),
          memoryLimitBytes: 256 * MiB,
        });
        try {
          await load(
            (sql) => ref.execute(sql),
            () => ref.compact(),
          );
          for (const lim of [40, 300]) {
            expected.set(
              lim,
              (await ref.query(`SELECT * FROM t ORDER BY k, id LIMIT ${String(lim)}`)).tuples(),
            );
          }
        } finally {
          await ref.close();
        }
      }

      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: capMiB * MiB,
      });
      try {
        await load(
          (sql) => db.execute(sql),
          () => db.compact(),
        );
        let firstRefusals = 0;
        let fallbackEvents = 0;
        QueryRuntime.onReservationFallback = () => {
          fallbackEvents++;
        };
        try {
          for (let round = 0; round < 5; round++) {
            const cur = db.cursor("SELECT * FROM t ORDER BY id", [], { prefetchBytes: MiB });
            try {
              const first = await cur.next();
              expect(first.done).toBe(false);
              let idx = 0;
              for (const lim of [40, 40, 300]) {
                for (const parameterized of [true, false]) {
                  const sql = `SELECT * FROM t ORDER BY k, id LIMIT ${parameterized ? "$1" : String(lim)}`;
                  const params = parameterized ? [lim] : [];
                  const res = await db.query(sql, params).catch((e: unknown) => e);
                  if (res instanceof Error) {
                    expect((res as { sqlState?: string }).sqlState).toBe("53200");
                    if (idx === 0) firstRefusals++;
                  } else {
                    expect(
                      (res as { tuples(): unknown[][] }).tuples(),
                      `${label} round=${String(round)} lim=${String(lim)} param=${String(parameterized)}`,
                    ).toEqual(expected.get(lim));
                  }
                  idx++;
                }
              }
            } finally {
              await cur.close();
            }
          }
        } finally {
          QueryRuntime.onReservationFallback = null;
        }
        // At 32 MiB (18x300), late-sort fallback matches ordinary sort (<= 1/5 first-query refusals)
        // and directly triggers the reservation fallback hook; at 32 MiB (60x20), 0 refusals.
        expect(firstRefusals, `${label} first-query refusals out of 5`).toBeLessThanOrEqual(
          label === "wide-18x300-cap32" ? 1 : 0,
        );
        if (label === "wide-18x300-cap32") {
          expect(fallbackEvents, `${label} must invoke reservation fallback`).toBeGreaterThan(0);
        }
        reach.reach(label);
      } finally {
        await db.close();
      }
    }

    // 2. Direct StorageCore proof that a transient reservation refusal on the late plan resets
    //    sizing state, falls back to the ordinary single-pipeline sort (`pipelines === 1`), and
    //    leaves zero leaked governor bytes.
    {
      reach.beginHistory();
      const { load } = makeLoader(18, 300);
      const core = new StorageCore(undefined);
      const governor = new Governor(34 * MiB);
      (core.harness as { governor: Governor }).governor = governor;
      await core.open();
      try {
        await load(
          (sql) => core.execute(sql),
          async () => {
            await core.harness.path.recycleLog();
            await core.harness.path.quiesce();
          },
        );
        // Find a transient caller-waited hold right inside the window where the late plan's
        // Find a caller-waited hold where the late plan's minimum exceeds servableBytes while its
        // ordinary twin fits (`smallerProgram` switches cleanly with zero leaked grants).
        const maxHold = Math.max(0, governor.capBytes - governor.usedBytes - 4 * MiB);
        let sawFallback = false;
        for (let holdBytes = maxHold; holdBytes >= 4 * MiB; holdBytes -= 512 * KiB) {
          if (holdBytes > governor.capBytes - governor.reserveBytes - governor.usedBytes) continue;
          const holder = governor.tryAdmit({
            label: "test/parked-cursor-hold",
            minimumBytes: holdBytes,
            spillable: false,
          });
          if (holder === null) continue;
          const stopWait = governor.waitForCaller(() => ({ grants: [holder] }));
          try {
            const usedBefore = governor.usedBytes - governor.evictableCacheBytes;
            const res = await core
              .execute("SELECT * FROM t ORDER BY k, id LIMIT $1", [40])
              .catch((e: unknown) => e);
            if (!(res instanceof Error)) {
              expect(typeof res === "object" && res !== null && "batches" in res).toBe(true);
              expect(governor.usedBytes - governor.evictableCacheBytes).toBeLessThanOrEqual(
                usedBefore + 64 * KiB,
              );
              if (core.lastProfile?.pipelines === 1) {
                sawFallback = true;
                reach.reach("fallback-pipeline-1");
                break;
              }
            } else {
              expect((res as { sqlState?: string }).sqlState).toBe("53200");
            }
          } finally {
            stopWait();
            holder.close();
          }
        }
        expect(sawFallback, "must reach ordinary fallback beside parked hold").toBe(true);
      } finally {
        await core.close();
      }
    }

    reach.assertReached();
  }, 120_000);
});
