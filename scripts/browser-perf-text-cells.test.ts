import { afterEach, expect, it, vi } from "vitest";
import { generateEntityBatch } from "../apps/site/bench/benchmark.ts";
import { MinnowDatabase } from "../packages/core/src/next/owner/entries/index.js";
import type { Param } from "../packages/core/src/next/owner/entries/client.js";
import { MemoryBackend } from "../packages/core/src/next/owner/entries/storage/memory.js";
import { MemorySpillFile } from "../packages/core/src/next/spill/memory-spill.js";
import { analyticsCells, analyticsDataset, sqlFor } from "./browser-perf/catalogue.ts";
import { documents } from "./browser-perf/entities.ts";
import { starTypes } from "./browser-perf/star-types.ts";

const cells = analyticsCells(analyticsDataset("T5K"));
const spills = cells.flatMap(({ id, query, budget }) =>
  budget === undefined ? [] : [{ id, sql: query.sql, bytes: budget.bytes }],
);

afterEach(() => vi.restoreAllMocks());

// A spill cell whose data fits in memory would be fast and prove nothing.
it.each(spills)("$id writes its texts to disk", { timeout: 60_000 }, async ({ sql, bytes }) => {
  const db = await MinnowDatabase.open({ backend: new MemoryBackend(), memoryLimitBytes: bytes });
  try {
    const rows = 5_000;
    const types = starTypes(documents, rows);
    await db.execute(
      `CREATE TABLE documents (${documents.columns.map(({ name }, i) => `${name} ${String(types[i]?.next)}`).join(", ")})`,
    );
    await db.insert("documents", {
      columns: generateEntityBatch(documents, 0, rows, rows, rows) as Record<string, Param[]>,
    });
    // Right after the load, and once the engine has settled and holds the least: the runs the lane
    // measures come after a warmup.
    for (const settle of [0, 1_000]) {
      await new Promise((resolve) => setTimeout(resolve, settle));
      const append = vi.spyOn(MemorySpillFile.prototype, "append");
      await db.query(sql);
      const written = append.mock.calls.reduce((sum, [page]) => sum + page.byteLength, 0);
      append.mockRestore();
      // The texts are 10 MB; a better plan may keep some of them in memory.
      expect(written, `after ${String(settle)} ms`).toBeGreaterThan(1_000_000);
    }
  } finally {
    await db.close();
  }
});

it("never makes DuckDB download its JSON extension", () => {
  expect(spills).toHaveLength(3);
  for (const { id, query } of cells) expect(sqlFor(query, "duckdb", 0), id).not.toContain("->");
});
