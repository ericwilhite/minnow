/**
 * What a CTE with a volatile function costs, and what happens when memory is short: its query runs
 * once, whatever its rows take, or the statement fails with 53200. (Results against PostgreSQL:
 * volatile-cte-pglite.test.ts.)
 */
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { CteRows } from "../exec/cte-rows.js";
import { QueryRuntime } from "../exec/run.js";
import { Governor } from "../memory/governor.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const MIB = 1024 * 1024;
const ROWS = 3000;
const core = new StorageCore();
beforeAll(async () => {
  await core.open();
  await core.execute("CREATE TABLE o(id INTEGER PRIMARY KEY,cid INTEGER NOT NULL,s TEXT)");
  await core.execute(
    `INSERT INTO o SELECT g,g%600,CASE WHEN g%7=0 THEN NULL ELSE repeat(chr(97+g%26),g%19*40)||g::text END FROM generate_series(1,${String(ROWS)}) x(g)`,
  );
}, 60000);
afterEach(() => {
  vi.restoreAllMocks();
  expect(core.spill.bytesInUse).toBe(0);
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

const R = "WITH r AS (SELECT id,cid,s,random() x FROM o)";
const USES: ReadonlyArray<readonly [string, string]> = [
  ["a join with itself", "SELECT count(*)::integer n FROM r a JOIN r b ON a.id=b.id AND a.x=b.x"],
  [
    "scalar subqueries",
    `SELECT CASE WHEN (SELECT max(x) FROM r)=(SELECT max(x) FROM r) THEN ${String(ROWS)} END n`,
  ],
  ["a set operation", "SELECT count(*)::integer n FROM (SELECT * FROM r UNION SELECT * FROM r) u"],
  [
    "a use per row",
    `SELECT count(*)::integer+${String(ROWS - 40)} n FROM (SELECT cid k FROM o WHERE id<=40) k WHERE (SELECT min(x) FROM r WHERE r.id=k.k)=(SELECT max(x) FROM r WHERE r.id=k.k)`,
  ],
];

describe("a CTE with a volatile function", () => {
  it.each(USES)("runs once for %s", async (name, uses) => {
    expect(await scanned(`${R} ${uses}`)).toBe(ROWS + (name === "a use per row" ? 40 : 0));
  });

  it("does not run when nothing reads it, and stops with its one reader", async () => {
    expect(await scanned(`${R} SELECT 1`)).toBe(0);
    expect(await scanned(`${R},q AS (SELECT a.x FROM r a,r b) SELECT 1`)).toBe(0);
    expect(await scanned(`${R} SELECT CASE WHEN false THEN (SELECT max(x) FROM r) END`)).toBe(0);
    expect(await scanned(`${R} SELECT id FROM r LIMIT 1`)).toBeLessThan(ROWS);
  });

  it.each(USES)(
    "answers with the rows of one run, or 53200, at every cap: %s",
    async (_name, uses) => {
      let served = 0,
        refused = 0,
        paged = 0;
      // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
      const { read } = CteRows.prototype;
      vi.spyOn(CteRows.prototype, "read").mockImplementation(function (this: CteRows, ...args) {
        if (this.spilledBytes > 0) paged++;
        return read.apply(this, args);
      });
      const caps: number[] = [];
      for (let cap = 96 * MIB; cap > 1.4 * MIB; cap /= 1.25) caps.push(cap);
      // More caps where the rows no longer fit in memory, but the query still does.
      for (const mib of [28, 26, 24, 23, 22]) caps.push(mib * MIB);
      for (const cap of caps) {
        const governor = new Governor(Math.floor(cap));
        try {
          const result = await core.execute(`${R} ${uses}`, [], undefined, governor);
          if (!("batches" in result)) throw new TypeError("Expected a query");
          expect(oracleRows(result), `at ${String(cap)} bytes`).toEqual([{ n: ROWS }]);
          served++;
        } catch (error) {
          expect((error as { sqlState?: unknown }).sqlState, String(error)).toBe("53200");
          refused++;
        }
        expect(governor.usedBytes, `at ${String(cap)} bytes`).toBe(0);
        expect(core.spill.bytesInUse).toBe(0);
      }
      expect(served).toBeGreaterThan(5);
      expect(refused).toBeGreaterThan(0);
      expect(paged).toBeGreaterThan(2);
    },
    60000,
  );

  it.each(["while it runs", "while its rows are read"])(
    "gives everything back when cancelled %s",
    async (when) => {
      const governor = new Governor(24 * MIB),
        controller = new AbortController();
      const at = when === "while it runs" ? ("append" as const) : ("read" as const);
      // eslint-disable-next-line @typescript-eslint/unbound-method -- called with its receiver below
      const original = CteRows.prototype[at] as (...args: unknown[]) => unknown;
      vi.spyOn(CteRows.prototype, at as "read").mockImplementation(function (
        this: CteRows,
        ...args: unknown[]
      ) {
        const done = original.apply(this, args);
        controller.abort(new Error("enough"));
        return done as Promise<void>;
      });
      await expect(
        core.execute(`${R} ${USES[0]?.[1] ?? ""}`, [], controller.signal, governor),
      ).rejects.toThrow("The query was cancelled");
      expect(governor.usedBytes).toBe(0);
    },
  );

  it("gives everything back when its query fails", async () => {
    const governor = new Governor(24 * MIB);
    await expect(
      core.execute(
        "WITH r AS (SELECT id,s,random()/(2999-id) x FROM o) SELECT count(*) FROM r a JOIN r b ON a.id=b.id",
        [],
        undefined,
        governor,
      ),
    ).rejects.toMatchObject({ sqlState: "22012" });
    expect(governor.usedBytes).toBe(0);
  });

  it("lets other statements run while a reader waits for its client", async () => {
    const governor = new Governor(96 * MIB);
    const { execution, release } = core.start(
      core.prepare(`${R} SELECT * FROM r UNION ALL SELECT * FROM r`),
      [],
      undefined,
      governor,
    );
    try {
      (await execution.results.next())?.release();
      expect(await scanned(`${R} ${USES[0]?.[1] ?? ""}`, governor)).toBe(ROWS);
    } finally {
      execution.cancel(new Error("done"));
      await Promise.allSettled([execution.executed, execution.delivered]);
      release();
    }
    expect(governor.usedBytes).toBe(0);
  });
});
