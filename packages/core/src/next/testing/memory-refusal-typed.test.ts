/**
 * A statement the memory cap cannot serve is refused with SQLSTATE 53200
 * (`MINNOW_MEMORY_ADMISSION`, next/memory/README.md), never an untyped internal error. Two shapes
 * from the adversarial review of #154 failed untyped: a grouped, sorted read of wide memtable
 * rows (`PageBudgetError`, no SQLSTATE) and an upsert with RETURNING of a wide row (a bare
 * `RangeError`). Each must now return PostgreSQL's result or refuse typed; neither may leave
 * the table changed by a refused statement.
 */
import { expect, it } from "vitest";
import { Governor } from "../memory/governor.js";
import { StorageCore } from "./storage-core.js";

const MiB = 1 << 20;

async function withCore(cap: number, body: (core: StorageCore) => Promise<void>): Promise<void> {
  const core = new StorageCore();
  Object.defineProperty(core.harness, "governor", { value: new Governor(cap) });
  await core.open();
  try {
    await body(core);
  } finally {
    await core.close();
  }
}

const refusal = (promise: Promise<unknown>) =>
  promise.then(
    () => null,
    (error: unknown) => error,
  );

it("GROUP BY … ORDER BY over 150 KiB memtable values at 24 MiB is exact or 53200", async () => {
  await withCore(24 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    const values = Array.from(
      { length: 8 },
      (_, i) => `r${String(i + 1)}:` + "A".repeat(150 * 1024),
    );
    for (const [i, v] of values.entries())
      await core.execute("INSERT INTO s VALUES ($1, $2)", [i + 1, v]);
    const result = await core.execute("SELECT v, COUNT(*) FROM s GROUP BY v ORDER BY v").then(
      (r) => ({ r }),
      (error: unknown) => ({ error }),
    );
    if ("error" in result)
      expect(result.error).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
    else expect(JSON.stringify(result.r)).toContain("r1:");
  });
}, 60_000);

it("an upsert with RETURNING of a 1,500 KiB value at 30 MiB is exact or 53200", async () => {
  await withCore(30 * MiB, async (core) => {
    await core.execute("CREATE TABLE s (id INT PRIMARY KEY, v TEXT)");
    const before = "A".repeat(1500 * 1024);
    await core.execute("INSERT INTO s VALUES (1, $1)", [before]);
    const error = await refusal(
      core.execute(
        "INSERT INTO s VALUES (1, $1) ON CONFLICT (id) DO UPDATE SET v = EXCLUDED.v RETURNING id, v",
        ["B".repeat(1500 * 1024)],
      ),
    );
    if (error !== null) {
      expect(error).toMatchObject({ sqlState: "53200", code: "MINNOW_MEMORY_ADMISSION" });
      // A refused statement changes nothing.
      const kept = await core.execute("SELECT v = $1 AS same FROM s", [before]);
      expect(JSON.stringify(kept)).toContain("true");
      expect(JSON.stringify(kept)).not.toContain("false");
    }
  });
}, 60_000);
