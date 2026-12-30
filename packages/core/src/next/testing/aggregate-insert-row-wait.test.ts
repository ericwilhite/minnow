/**
 * An INSERT of an aggregate wider than the memtable can take is decided, never spun.
 *
 * At 64 MiB, `INSERT INTO t SELECT 11, string_agg($1, ''), 'x' FROM generate_series(1, 11)` with
 * a 1,000,000-character `$1` must be refused typed in milliseconds rather than spinning in
 * `WritePathImpl.#waitForRows` (where giving rows back to its own admission's reclaim would hit
 * the retry guard or hang).
 *
 * Law (GOVERNOR-WAIT-POLICY, next/memory/README.md): every request is served, or refused with
 * 53200 before its effect; none waits forever. PostgreSQL statement atomicity for the refusal.
 */
import { afterEach, expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

afterEach(() => {
  Governor.stallAfterMs = null;
});

it("decides an aggregate INSERT at 64 MiB: written or refused typed, never spun", async () => {
  Governor.stallAfterMs = 3_000;
  const core = new StorageCore();
  Object.defineProperty(core.harness, "governor", { value: new Governor(64 * 2 ** 20) });
  await core.open();
  try {
    await core.execute("CREATE TABLE t(id INT PRIMARY KEY, v TEXT, w TEXT)");
    const outcome: unknown = await core
      .execute("INSERT INTO t SELECT 11, string_agg($1, ''), 'x' FROM generate_series(1, 11)", [
        "a".repeat(1_000_000),
      ])
      .then(
        () => "written",
        (error: unknown) => error,
      );
    if (outcome !== "written")
      expect(outcome, "refused typed, never a spin or stall").toMatchObject({
        name: "MemoryAdmissionError",
        sqlState: "53200",
      });
    const rows = await core.execute("SELECT id FROM t");
    if (!("batches" in rows)) throw new Error("rows");
    expect(oracleRows(rows).length, "statement atomicity").toBe(outcome === "written" ? 1 : 0);
    expect(core.harness.path.failure).toBeNull();
  } finally {
    await core.close();
  }
}, 60_000);
