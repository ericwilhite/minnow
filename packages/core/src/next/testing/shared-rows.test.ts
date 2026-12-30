/**
 * What it costs to name a CTE, a view or a subquery several times: its groups, windows and distinct
 * rows are computed once, as PostgreSQL computes a CTE named more than once (docs: WITH Queries,
 * Common Table Expression Materialization). Counted as the rows the table scans give, over every
 * plan a statement runs. One computation takes less memory than several: each cap that serves a
 * statement whose uses compute their own serves it. (Results against PostgreSQL:
 * shared-rows-pglite.test.ts.)
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { CteRows } from "../exec/cte-rows.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const lowering = vi.hoisted(() => ({ alone: false }));
vi.mock("../lower/shared-rows.js", async (original) => {
  const real = await original<typeof import("../lower/shared-rows.js")>();
  return {
    ...real,
    shareRepeatedRows: (...args: Parameters<typeof real.shareRepeatedRows>) =>
      lowering.alone ? args[0] : real.shareRepeatedRows(...args),
  };
});

const ROWS = 6000;
const core = new StorageCore();
beforeAll(async () => {
  await core.open();
  await core.execute(
    "CREATE TABLE o(id INTEGER PRIMARY KEY,cid INTEGER NOT NULL,s TEXT NOT NULL,total NUMERIC(12,2) NOT NULL)",
  );
  await core.execute(
    `INSERT INTO o SELECT g,g%600,'s'||(g%7)::text,(g*7919%10007)+0.25 FROM generate_series(1,${String(ROWS)}) x(g)`,
  );
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
});
afterAll(() => core.close());

/** Rows the scans of `sql` give, those of nested plans too. */
async function scanned(sql: string, governor?: Governor): Promise<number> {
  let rows = 0;
  // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
  const { close } = QueryRuntime.prototype;
  const spy = vi.spyOn(QueryRuntime.prototype, "close").mockImplementation(function (
    this: QueryRuntime,
  ) {
    for (const profile of this.profiles.values()) {
      if (profile.op === "scan") rows += profile.rowsOut;
      profile.rowsOut = 0;
    }
    return close.call(this);
  });
  try {
    await core.execute(sql, [], undefined, governor);
  } finally {
    spy.mockRestore();
  }
  return rows;
}

const M = "WITH m AS (SELECT cid,sum(total) s,count(*) n,avg(total) v FROM o GROUP BY cid)";
const ONCE: ReadonlyArray<readonly [string, string]> = [
  [
    "scalar subqueries over a CTE",
    `${M} SELECT (SELECT max(s) FROM m),(SELECT avg(s) FROM m),count(*) FROM m WHERE s>(SELECT avg(s) FROM m)`,
  ],
  [
    "a CTE joined with itself",
    `${M} SELECT count(*) FROM m a JOIN m b ON a.cid=b.cid+1 AND a.s>b.s`,
  ],
  [
    "uses that read other columns",
    `${M} SELECT cid,s FROM m WHERE s>(SELECT avg(s) FROM m) AND n<=(SELECT max(n) FROM m) ORDER BY s`,
  ],
  [
    "the arms of a UNION ALL",
    `${M} SELECT max(s) FROM m UNION ALL SELECT min(v) FROM m UNION ALL SELECT max(n) FROM m`,
  ],
  [
    "a window",
    "WITH w AS (SELECT cid,total,row_number() OVER (PARTITION BY cid ORDER BY id) r FROM o) SELECT count(*) FROM w a JOIN w b ON a.cid=b.cid AND a.r=b.r+1",
  ],
  [
    "distinct rows",
    "WITH d AS (SELECT DISTINCT cid,s FROM o) SELECT count(*) FROM d a JOIN d b ON a.cid=b.cid AND a.s<b.s",
  ],
  [
    "subqueries written twice",
    "SELECT cid FROM o GROUP BY cid HAVING sum(total)>(SELECT avg(x) FROM (SELECT sum(total) x FROM o GROUP BY cid) t)",
  ],
  [
    "scalar aggregates of one table",
    "SELECT (SELECT max(total) FROM o),(SELECT min(total) FROM o),(SELECT avg(total) FROM o)",
  ],
];

describe("a repeated subquery reads its table once", () => {
  it.each(ONCE)("%s", async (_name, sql) => {
    expect(await scanned(sql)).toBe(ROWS);
  });

  it("which a use that stops early still ends early", async () => {
    const W = "WITH w AS (SELECT id,row_number() OVER () r FROM o)";
    expect(
      await scanned(`${W} SELECT * FROM (SELECT r FROM w LIMIT 1) a,(SELECT id FROM w LIMIT 1) b`),
    ).toBeLessThan(ROWS);
  });

  it("without an error only an unused part of it raises", async () => {
    // One plan would compute both aggregates; the second is never asked for.
    const result = await core.execute(
      "SELECT CASE WHEN o.id=1 THEN (SELECT max(n) FROM (SELECT cid,sum(id-cid) n FROM o GROUP BY cid) a) ELSE (SELECT max(e) FROM (SELECT cid,sum(1/(id-id)) e FROM o GROUP BY cid) b) END v FROM o WHERE id=1",
    );
    if (!("batches" in result)) throw new TypeError("Expected a query");
    expect(oracleRows(result)).toEqual([{ v: 33000 }]);
  });

  it("but not where its uses differ, or a use sees other rows", async () => {
    // Its filter goes below the groups of one use.
    expect(
      await scanned(`${M} SELECT (SELECT max(s) FROM m),(SELECT s FROM m WHERE cid=3)`),
    ).toBeGreaterThan(ROWS);
    // Each has its own numbers, which only a CTE would share (volatile-cte.test.ts).
    const R = "(SELECT cid,sum(random()) x FROM o GROUP BY cid) r";
    expect(await scanned(`SELECT (SELECT max(x) FROM ${R}),(SELECT min(x) FROM ${R})`)).toBe(
      2 * ROWS,
    );
  });
});

describe("one computation needs no more than several", () => {
  const run = async (sql: string, cap: number) => {
    const governor = new Governor(cap);
    try {
      const result = await core.execute(sql, [], undefined, governor);
      if (!("batches" in result)) throw new TypeError("Expected a query");
      return oracleRows(result)
        .map((row) => JSON.stringify(row))
        .sort();
    } catch (error) {
      return String((error as { sqlState?: unknown }).sqlState);
    } finally {
      expect(governor.usedBytes, `${sql} at ${String(cap)}`).toBe(0);
    }
  };

  it.each(ONCE)(
    "%s: every cap that serves it alone serves it",
    async (_name, sql) => {
      let served = 0,
        refused = 0;
      // A wait that only its own statement could end fails at once, without an SQLSTATE.
      Governor.stallAfterMs = 1250;
      try {
        for (let cap = 96 * 1024 * 1024; cap > 1.4 * 1024 * 1024; cap /= 1.3) {
          const at = Math.floor(cap);
          lowering.alone = true;
          const expected = await run(sql, at);
          lowering.alone = false;
          const shared = await run(sql, at);
          if (typeof expected === "string") refused++;
          else {
            served++;
            expect(shared, `at ${String(at)} bytes`).toEqual(expected);
          }
        }
      } finally {
        lowering.alone = false;
        Governor.stallAfterMs = null;
      }
      expect(served).toBeGreaterThan(3);
      expect(refused).toBeGreaterThan(0);
    },
    60000,
  );

  it("writes rows that do not fit to scratch pages, and computes them once", async () => {
    // 6,000 texts of 400 bytes; a statement may keep a sixteenth of its cap in memory.
    await core.execute("CREATE TABLE wide(id INTEGER PRIMARY KEY,k INTEGER NOT NULL,t TEXT)");
    await core.execute(
      `INSERT INTO wide SELECT g,g%600,repeat(chr(97+g%26),396)||(g+1000)::text FROM generate_series(1,${String(ROWS)}) x(g)`,
    );
    const spilled = vi.spyOn(CteRows.prototype, "read");
    const sql =
      "WITH w AS (SELECT k,t,row_number() OVER (PARTITION BY k ORDER BY id) r FROM wide) SELECT count(*),max(a.t),min(b.t) FROM w a JOIN w b ON a.k=b.k AND a.r=b.r+1";
    for (const [capMiB, pages] of [
      [128, false],
      [32, true],
    ] as const) {
      spilled.mockClear();
      expect(await scanned(sql, new Governor(capMiB * 1024 * 1024))).toBe(ROWS);
      expect(spilled.mock.contexts).toHaveLength(2);
      for (const rows of spilled.mock.contexts as CteRows[])
        expect(rows.spilledBytes > 0, `at ${String(capMiB)} MiB`).toBe(pages);
    }
    expect(core.spill.bytesInUse).toBe(0);
  });

  it("cancels inside the plan of the kept rows, and gives everything back", async () => {
    const governor = new Governor(64 * 1024 * 1024),
      controller = new AbortController(),
      reason = new Error("enough");
    // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
    const { enterInitPlan } = QueryRuntime.prototype;
    vi.spyOn(QueryRuntime.prototype, "enterInitPlan").mockImplementation(function (
      this: QueryRuntime,
    ) {
      enterInitPlan.call(this);
      controller.abort(reason);
    });
    await expect(
      core.execute(
        `${M} SELECT count(*) FROM m a JOIN m b ON a.cid=b.cid+1`,
        [],
        controller.signal,
        governor,
      ),
    ).rejects.toThrow("The query was cancelled");
    expect(governor.usedBytes).toBe(0);
  });

  it("serves other statements while a reader of kept rows waits for its client", async () => {
    const governor = new Governor(96 * 1024 * 1024);
    let ended = 0;
    // 4.8 MB of text, more than a reader is sent before it returns a frame (RESULT_WINDOW_BYTES).
    const use = "SELECT *,repeat(s,100) FROM w";
    const sql = `WITH w AS (SELECT id,cid,total,s,row_number() OVER (PARTITION BY cid ORDER BY id) r FROM o) ${Array.from({ length: 4 }, () => use).join(" UNION ALL ")}`;
    // Two: a third would fill the cap with what it needs itself, kept rows or not.
    const parked = Array.from({ length: 2 }, () =>
      core.start(core.prepare(sql), [], undefined, governor),
    );
    try {
      // One frame each, and no more.
      for (const { execution } of parked) {
        void execution.executed.then(
          () => ended++,
          () => undefined,
        );
        (await execution.results.next())?.release();
      }
      const result = await core.execute(
        "SELECT cid,sum(total) FROM o GROUP BY cid ORDER BY 2 DESC LIMIT 3",
        [],
        undefined,
        governor,
      );
      if (!("batches" in result)) throw new TypeError("Expected a query");
      expect(oracleRows(result)).toHaveLength(3);
      expect(ended).toBe(0);
    } finally {
      for (const { execution, release } of parked) {
        execution.cancel(new Error("done"));
        await Promise.allSettled([execution.executed, execution.delivered]);
        release();
      }
    }
    expect(governor.usedBytes).toBe(0);
  });
});
