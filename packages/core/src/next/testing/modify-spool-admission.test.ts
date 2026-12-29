/**
 * ModifySpool admission under tight pool headroom and tight-cap SQL write sweeps:
 * spilling must never surface raw RangeError from late PageWriter or RecursiveTape metadata
 * admission, and every admitted byte must be returned on close.
 */
import { describe, expect, it } from "vitest";
import { ModifySpool, modifySpoolBytes } from "../exec/modify-spool.js";
import { Charge, Pool } from "../exec/spill-pool.js";
import { Governor } from "../memory/governor.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemorySpillService } from "../spill/memory-spill.js";
import { MemoryBackend } from "../storage/memory-store.js";
import type { PhysicalType } from "../types.js";
import type { Batch } from "../vector/vector.js";
import { ints, texts } from "../write/test-support.js";

const TYPES: readonly PhysicalType[] = [{ kind: "int32", bits: 32 }, { kind: "text" }];

function makeBatch(rows: number): Batch {
  return {
    length: rows,
    selection: null,
    columns: [
      ints(Array.from({ length: rows }, (_, i) => i)),
      texts(Array.from({ length: rows }, () => "ab")),
    ],
  };
}

describe("ModifySpool admission under tight headroom", () => {
  it("spills without raw RangeError across tight pool headroom levels and returns all bytes", async () => {
    for (const leftKiB of [8, 20, 40, 120]) {
      const governor = new Governor(64 << 20);
      const bytes = modifySpoolBytes(2);
      const grant = await governor.admit({ label: "m", minimumBytes: bytes, spillable: true });
      const abort = new AbortController();
      const pool = new Pool(new Charge(grant), bytes);
      const spill = new MemorySpillService();
      const spool = new ModifySpool(
        TYPES,
        grant,
        spill,
        1,
        abort.signal,
        pool,
        1,
        (missing, available): never => {
          throw new Error(`typed refusal ${String(missing)}/${String(available)}`);
        },
      );
      let hog = 0;
      try {
        expect(spool.push(makeBatch(256))).toBe("ready");
        // Occupy pool headroom down to `leftKiB` so the next batch forces a spill.
        for (let step = 65536; step >= 1024; step >>= 1) {
          while (pool.allocate(step, leftKiB * 1024)) hog += step;
        }
        for (let k = 0; k < 3; k++) {
          spool.push(makeBatch(256));
          try {
            await spool.ready();
          } catch (error) {
            // Only typed refusals are permitted; raw admission RangeErrors are defects.
            expect(error, `left=${String(leftKiB)}K iter=${String(k)}`).not.toBeInstanceOf(
              RangeError,
            );
          }
        }
      } finally {
        if (hog > 0) pool.free(hog);
        await spool.close();
        pool.close();
        expect(grant.allocated, `left=${String(leftKiB)}K leaked bytes`).toBe(0);
        grant.close();
      }
      expect(governor.usedBytes, `left=${String(leftKiB)}K governor leak`).toBe(0);
    }
  }, 30_000);

  it("never surfaces raw RangeError across tight-cap DML and RETURNING write sweeps", async () => {
    for (const capMiB of [22, 32, 64]) {
      const db = await MinnowDatabase.open({
        backend: new MemoryBackend(),
        memoryLimitBytes: capMiB * 1024 * 1024,
      });
      try {
        await db.execute("CREATE TABLE d (id INT PRIMARY KEY, k INT, w TEXT)");
        await db.execute("CREATE TABLE e (id INT PRIMARY KEY, k INT, w TEXT)");
        let id = 0;
        for (const kb of [1, 30, 62, 66, 120, 300, 900]) {
          const rows = Math.max(3, Math.min(200, Math.floor(600 / kb)));
          const stmts: ReadonlyArray<readonly [string, readonly number[]]> = [
            [
              "INSERT INTO d SELECT g + $1::int, 1, repeat('w', $2::int) FROM generate_series(1, $3::int) g",
              [id, kb * 1024, rows],
            ],
            ["UPDATE d SET w = w || 'q' WHERE id > $1 RETURNING w", [id]],
            ["UPDATE d SET k = 3 WHERE id > $1 RETURNING id, w", [id]],
            ["INSERT INTO e SELECT id, k, w FROM d WHERE id > $1 RETURNING w", [id]],
            ["DELETE FROM e RETURNING w", []],
            ["DELETE FROM d WHERE id > $1", [id]],
          ];
          for (const [sql, params] of stmts) {
            try {
              await db.execute(sql, [...params]);
            } catch (error) {
              const sqlState = (error as { sqlState?: string }).sqlState;
              expect(
                sqlState,
                `cap=${String(capMiB)}M kb=${String(kb)} ${sql}: ${String(error)}`,
              ).toBeDefined();
            }
          }
          id += 1000;
        }
      } finally {
        await db.close();
      }
    }
  }, 60_000);
});
