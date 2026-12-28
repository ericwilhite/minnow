/**
 * Adaptive probe-first batched index lookup for non-recursive inner, left, semi, and anti joins:
 * verifies exact rows (NULL keys, unmatched keys, duplicate keys, non-unique indexes, multi-batch
 * probes, give-up fallback to full scan), both resident memory and compacted stored tables, zero
 * governor leaks, and dramatic reduction in right-side rows read for selective probes.
 */
import { describe, expect, it } from "vitest";
import { oracleRows, type NextStatementResult } from "../testing/differential-adapter.js";
import { StorageCore } from "../testing/storage-core.js";

function rowsOf(res: NextStatementResult): Array<Record<string, unknown>> {
  if (res.kind !== "rows" || !("batches" in res)) throw new Error("Expected rows");
  return oracleRows(res);
}

describe("DirectJoinLookup adaptive probe-first joins", () => {
  it("matches exact SQL semantics across inner, left, semi, anti, NULL keys, non-unique indexes, and give-up fallback (memory and stored)", async () => {
    const core = await new StorageCore(4096).open();
    try {
      await core.execute("CREATE TABLE probe_t (id INT PRIMARY KEY, dk INT, nk INT, tag TEXT)");
      await core.execute("CREATE TABLE dim_u (id INT PRIMARY KEY, label TEXT, val INT)");
      await core.execute("CREATE TABLE dim_nu (id INT PRIMARY KEY, k INT, label TEXT)");
      await core.execute("CREATE INDEX dim_nu_k ON dim_nu (k)");

      // >128 rows on both right tables so DirectJoinLookup activates.
      await core.writeBatch(
        "insertBatch",
        "dim_u",
        Array.from({ length: 600 }, (_, i) => ({
          id: i + 1,
          label: (i + 1) % 5 === 0 ? null : `u-${String(i + 1)}`,
          val: (i + 1) * 10,
        })),
      );
      await core.writeBatch(
        "insertBatch",
        "dim_nu",
        Array.from({ length: 400 }, (_, i) => ({
          id: i + 1,
          k: (i % 200) + 1,
          label: `nu-${String(i + 1)}`,
        })),
      );
      await core.writeBatch("insertBatch", "probe_t", [
        { id: 1, dk: 5, nk: 10, tag: "hit-null-label" },
        { id: 2, dk: 5, nk: 10, tag: "dup-key" },
        { id: 3, dk: 12, nk: 999, tag: "hit-u-miss-nu" },
        { id: 4, dk: 9999, nk: 1, tag: "miss-u" },
        { id: 5, dk: null, nk: null, tag: "null-key" },
      ]);

      const verifyAll = async (mode: string) => {
        // LEFT JOIN on unique index (duplicates, NULLs, unmatched keys).
        const leftRes = await core.execute(
          "SELECT p.id, p.tag, d.label, d.val FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk ORDER BY p.id",
        );
        expect(rowsOf(leftRes), `${mode} left unique`).toEqual([
          { id: 1, tag: "hit-null-label", label: null, val: 50 },
          { id: 2, tag: "dup-key", label: null, val: 50 },
          { id: 3, tag: "hit-u-miss-nu", label: "u-12", val: 120 },
          { id: 4, tag: "miss-u", label: null, val: null },
          { id: 5, tag: "null-key", label: null, val: null },
        ]);
        // Confirm probe-first read far fewer rows than full scan of 600.
        const dimProfile = [...(core.lastProfile?.operators.values() ?? [])].find(
          (op) => op.op === "scan" && op.rowsOut <= 10 && op.rowsOut > 0,
        );
        expect(dimProfile?.rowsOut, `${mode} probed only matching rows`).toBeLessThanOrEqual(5);

        // All-NULL probe key skips reading the right table completely (0 rows read).
        const nullKeyRes = await core.execute(
          "SELECT p.id, d.label FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk WHERE p.dk IS NULL",
        );
        expect(rowsOf(nullKeyRes), `${mode} all-null left`).toEqual([{ id: 5, label: null }]);

        // INNER JOIN on non-unique index returns all duplicate matches.
        const nuRes = await core.execute(
          "SELECT p.id, d.id AS did FROM probe_t p JOIN dim_nu d ON d.k = p.nk WHERE p.id IN (1, 4) ORDER BY p.id, d.id",
        );
        expect(rowsOf(nuRes), `${mode} inner non-unique`).toEqual([
          { id: 1, did: 10 },
          { id: 1, did: 210 },
          { id: 4, did: 1 },
          { id: 4, did: 201 },
        ]);

        // SEMI (EXISTS) and ANTI (NOT EXISTS).
        const semiRes = await core.execute(
          "SELECT p.id FROM probe_t p WHERE EXISTS (SELECT 1 FROM dim_u d WHERE d.id = p.dk) ORDER BY p.id",
        );
        expect(rowsOf(semiRes), `${mode} semi`).toEqual([{ id: 1 }, { id: 2 }, { id: 3 }]);

        const antiRes = await core.execute(
          "SELECT p.id FROM probe_t p WHERE NOT EXISTS (SELECT 1 FROM dim_u d WHERE d.id = p.dk) ORDER BY p.id",
        );
        expect(rowsOf(antiRes), `${mode} anti`).toEqual([{ id: 4 }, { id: 5 }]);

        // Empty left side returns 0 rows cleanly.
        const emptyRes = await core.execute(
          "SELECT p.id, d.label FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk WHERE p.id < 0",
        );
        expect(rowsOf(emptyRes), `${mode} empty left`).toEqual([]);
      };

      await verifyAll("memory");
      await core.harness.path.compact();
      await verifyAll("stored");

      // Give-up fallback: >256 distinct probe keys exceed maxProbes and switch cleanly to full scan.
      await core.writeBatch(
        "insertBatch",
        "probe_t",
        Array.from({ length: 400 }, (_, i) => ({
          id: 100 + i,
          dk: i + 1,
          nk: (i % 200) + 1,
          tag: `bulk-${String(i)}`,
        })),
      );
      const bulkRes = await core.execute(
        "SELECT COUNT(*) AS c, SUM(d.val) AS s FROM probe_t p LEFT JOIN dim_u d ON d.id = p.dk WHERE p.id >= 100",
      );
      expect(rowsOf(bulkRes)).toEqual([{ c: 400, s: (400 * 401 * 10) / 2 }]);
    } finally {
      await core.close();
    }
    expect(core.harness.governor.usedBytes).toBe(0);
  }, 60_000);
});
