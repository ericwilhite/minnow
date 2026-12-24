/**
 * Three WITH TIES queries at once over many texts, a few of them large, under a small memory limit.
 * The row each one holds gives its buffer back when memory is owed, and keeps its room while it
 * asks for more: given up, the room goes to another query, and one of the three is refused.
 */
import { expect, it } from "vitest";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const ROWS = 3_000;
const LARGE = 150_000;
const texts = Array.from(
  { length: 12 },
  (_, c) =>
    `CASE WHEN (g + ${String(c * 37)}) % 200 = 0 THEN repeat('w', ${String(LARGE)}) ` +
    `ELSE repeat('x', (g * ${String(c + 3)}) % 40) END AS t${String(c)}`,
).join(", ");
const sql =
  `SELECT count(*)::int AS rows, sum(length(t0))::int AS bytes FROM (` +
  `SELECT g, ${texts} FROM generate_series(1, ${String(ROWS)}) s(g) ` +
  `ORDER BY (g * 7919) % 100003 FETCH FIRST ${String(ROWS - 1)} ROWS WITH TIES) q`;

for (const mebibytes of [26, 28, 30])
  it(`three at once at ${String(mebibytes)} MiB all finish`, async () => {
    const db = await MinnowDatabase.open({
      backend: new MemoryBackend(),
      memoryLimitBytes: mebibytes << 20,
    });
    const keys = Array.from({ length: ROWS }, (_, i) => i + 1);
    const last = keys.reduce((a, b) => ((b * 7919) % 100_003 > (a * 7919) % 100_003 ? b : a));
    const bytes = keys
      .filter((g) => g !== last)
      .reduce((sum, g) => sum + (g % 200 === 0 ? LARGE : (g * 3) % 40), 0);
    try {
      const results = await Promise.all([db.query(sql), db.query(sql), db.query(sql)]);
      for (const result of results) expect(result.rows()).toEqual([{ rows: ROWS - 1, bytes }]);
    } finally {
      await db.close();
    }
  }, 60_000);
