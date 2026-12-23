/**
 * Operators that finish one group at a time hand small groups on together. A push per group is a
 * result frame per group, which cost more than the aggregates themselves.
 */
import { afterEach, expect, it, vi } from "vitest";
import { ResultSink } from "../exec/result-sink.js";
import { MinnowDatabase } from "../owner/entries/index.js";
import { MemoryBackend } from "../owner/entries/storage/memory.js";

const GROUPS = 4000;

afterEach(() => {
  vi.restoreAllMocks();
});

it.each([
  ["string_agg", "string_agg(t, ',' ORDER BY id)", "a,b"],
  ["array_agg", "array_agg(id > 0)", [true, true]],
  ["jsonb_agg", "jsonb_agg(t ORDER BY id)", '["a", "b"]'],
  ["jsonb_object_agg", "jsonb_object_agg(t, v)", '{"a": 1, "b": 2}'],
  ["percentile_cont", "percentile_cont(0.5) WITHIN GROUP (ORDER BY v)", 1.5],
  ["mode", "mode() WITHIN GROUP (ORDER BY t)", "a"],
])(
  "%s sends its groups in a few frames",
  async (_, call, value) => {
    const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
    try {
      await db.execute("CREATE TABLE r (id INT PRIMARY KEY, k INT, v INT, t TEXT)");
      await db.execute(
        `INSERT INTO r SELECT g, g % ${String(GROUPS)}, 1 + g / ${String(GROUPS)},
              CASE WHEN g < ${String(GROUPS)} THEN 'a' ELSE 'b' END
       FROM generate_series(0, ${String(2 * GROUPS - 1)}) g`,
      );
      const push = vi.spyOn(ResultSink.prototype, "push");
      const rows = (await db.query(`SELECT k, ${call} AS x FROM r GROUP BY k`)).rows();
      expect(rows).toHaveLength(GROUPS);
      expect(rows.find((row) => row.k === 7)?.x).toEqual(value);
      expect(push.mock.calls.length).toBeGreaterThan(0);
      expect(push.mock.calls.length).toBeLessThan(GROUPS / 20);
    } finally {
      await db.close();
    }
  },
  60_000,
);
