/**
 * What a page read in index order costs, and what it does when it cannot be had
 * (exec/ordered-page.ts). Its rows are ordered-page-pglite.test.ts's to compare.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { observeOrderedPages } from "../exec/ordered-page.js";
import { oracleRows } from "./differential-adapter.js";
import { StorageCore } from "./storage-core.js";

const ROWS = 30_000;
let core: StorageCore;
/** Each page read since the last query: rows given (null: none, the source reads), rows tested. */
let failures: unknown[] = [];
let pages: Array<readonly [found: number | null, tested: number]> = [];

async function open(stored: boolean): Promise<void> {
  core = await new StorageCore().open();
  await core.execute(
    "CREATE TABLE m (id INT PRIMARY KEY, chat INT NOT NULL, at INT NOT NULL, seen INT, body TEXT NOT NULL)",
  );
  // `at` lies all over the table: reading in its order visits a stretch of storage for each row.
  await core.execute(
    `INSERT INTO m SELECT n, n % 40, (n * 7919) % ${String(ROWS)}, CASE WHEN n % 3 = 0 THEN n END,
      'body ' || n FROM generate_series(1, ${String(ROWS)}) AS s(n)`,
  );
  await core.execute("CREATE INDEX m_at ON m (at)");
  await core.execute("CREATE INDEX m_chat ON m (chat, at)");
  await core.execute("CREATE INDEX m_seen ON m (seen)");
  if (stored) await core.harness.path.recycleLog();
  observe();
}
afterEach(async () => {
  observeOrderedPages(null);
  vi.restoreAllMocks();
  await core.close();
  expect(failures).toEqual([]);
});

function observe(budget = (scan: number) => scan): void {
  pages = [];
  failures = [];
  observeOrderedPages({
    budget,
    done: (found, tested) => pages.push([found, tested]),
    // A page may fail where the scan does not, but none of these should.
    failed: (error) => failures.push(error),
  });
}

async function rows(sql: string, parameters: readonly number[] = []) {
  pages = [];
  const result = await core.execute(sql, parameters);
  if (!("batches" in result)) throw new Error("Expected rows");
  return oracleRows(result).map((row) => Object.values(row).map(Number));
}

/** The table as the statements below see it. */
const TABLE = Array.from({ length: ROWS }, (_, at) => {
  const id = at + 1;
  return { id, chat: id % 40, at: (id * 7919) % ROWS, seen: id % 3 === 0 ? id : null };
});
const FIBONACCI = new Set([1, 2, 3, 5, 8, 13, 21, 34]);
const ids = (list: typeof TABLE) => list.map(({ id }) => [id]);
const newest = [...TABLE].sort((a, b) => b.at - a.at);

describe.each([
  { where: "in memory", stored: false },
  { where: "stored", stored: true },
])("a page in index order, its rows $where", ({ stored }) => {
  beforeEach(() => open(stored), 60_000);

  it("reads the page's rows and no others", async () => {
    expect(await rows("SELECT id FROM m WHERE chat = 7 ORDER BY at DESC LIMIT 15")).toEqual(
      ids(newest.filter(({ chat }) => chat === 7).slice(0, 15)),
    );
    expect(pages).toEqual([[15, 0]]);
    expect(await rows("SELECT id FROM m ORDER BY at DESC, id LIMIT 10 OFFSET 4")).toEqual(
      ids(newest.slice(4, 14)),
    );
    expect(pages).toEqual([[14, 0]]);
    expect(
      await rows("SELECT id FROM m WHERE at < $1 ORDER BY at DESC LIMIT $2", [900, 5]),
    ).toEqual(ids(newest.filter(({ at }) => at < 900).slice(0, 5)));
    expect(pages).toEqual([[5, 0]]);
  });

  it("reads one row for a largest or smallest value", async () => {
    expect(await rows("SELECT max(at) AS v FROM m WHERE chat = 7")).toEqual([
      [Math.max(...TABLE.filter(({ chat }) => chat === 7).map(({ at }) => at))],
    ]);
    expect(pages).toEqual([[1, 0]]);
    expect(await rows("SELECT min(seen) AS v FROM m")).toEqual([[3]]);
    expect(pages).toEqual([[1, 0]]);
  });

  it("tests another condition on few more rows than it needs", async () => {
    expect(
      await rows("SELECT id FROM m WHERE chat = 7 AND id % 3 <> 0 ORDER BY at DESC LIMIT 5"),
    ).toEqual(ids(newest.filter(({ id, chat }) => chat === 7 && id % 3 !== 0).slice(0, 5)));
    const [[found, tested] = [null, 0]] = pages;
    expect(found).toBe(5);
    expect(tested).toBeLessThan(40);
  });

  it("soon leaves a condition that few rows satisfy to the scan", async () => {
    expect(await rows("SELECT id FROM m WHERE id % 5000 = 17 ORDER BY at DESC LIMIT 5")).toEqual(
      ids(newest.filter(({ id }) => id % 5000 === 17).slice(0, 5)),
    );
    const [[found, tested] = [0, 0]] = pages;
    expect(found).toBeNull();
    expect(tested).toBeGreaterThan(0);
    expect(tested).toBeLessThan(ROWS / 50);
  });

  it("does not start a page that costs more than the scan", async () => {
    expect(await rows("SELECT id FROM m ORDER BY at DESC LIMIT 2000")).toEqual(
      ids(newest.slice(0, 2000)),
    );
    expect(pages).toEqual([]);
  });

  it("leaves a source that reads another index's few rows alone", async () => {
    expect(
      await rows("SELECT id FROM m WHERE seen > 26000 AND seen < 29990 ORDER BY at DESC LIMIT 5"),
    ).toEqual(
      ids(newest.filter(({ seen }) => seen !== null && seen > 26_000 && seen < 29_990).slice(0, 5)),
    );
    expect(pages).toEqual([]);
    expect(
      await rows("SELECT id FROM m WHERE seen IN (3, 9, 300, 29999) ORDER BY at LIMIT 2"),
    ).toEqual(
      ids(
        [...newest]
          .reverse()
          .filter(({ id }) => [3, 9, 300].includes(id))
          .slice(0, 2),
      ),
    );
    expect(pages).toEqual([]);
  });

  it.each([
    ["a range", "seen > 3000 AND seen < 29990", (id: number) => id % 3 === 0 && id > 3000],
    ["several keys", "chat IN (1, 2, 3, 5, 8, 13, 21, 34)", (id: number) => FIBONACCI.has(id % 40)],
    [
      "an array's keys",
      "chat = ANY('{1,2,3,5,8,13,21,34}')",
      (id: number) => FIBONACCI.has(id % 40),
    ],
  ])("reads the page where another index has many rows: %s", async (_, condition, passes) => {
    const expected = newest.filter(({ id }) => passes(id) && id < 29_990).slice(0, 5);
    expect(
      await rows(`SELECT id FROM m WHERE ${condition} AND id < 29990 ORDER BY at DESC LIMIT 5`),
    ).toEqual(ids(expected));
    const [[found, tested] = [0, 0]] = pages;
    expect(pages).toHaveLength(1);
    expect(found).toBe(5);
    expect(tested).toBeLessThan(100);
  });

  it("leaves a full-text condition to its own operator", async () => {
    expect(
      await rows("SELECT id FROM m WHERE MATCH(body) AGAINST '777' ORDER BY at DESC LIMIT 5"),
    ).toEqual([[777]]);
    expect(pages).toEqual([]);
  });

  it("orders the rows without a value by the scan", async () => {
    const seen = "SELECT id FROM m WHERE id < 40 ORDER BY seen, id LIMIT 20";
    const expected = TABLE.filter(({ id }) => id < 40).sort(
      (a, b) => (a.seen ?? Infinity) - (b.seen ?? Infinity) || a.id - b.id,
    );
    observe(() => Infinity);
    expect(await rows(seen)).toEqual(ids(expected.slice(0, 20)));
    expect(pages.map(([found]) => found)).toEqual([null]);
  });

  it("reads in full without memory for it", async () => {
    const { governor } = core.harness;
    const admit = governor.tryAdmit.bind(governor);
    let refused = 0;
    vi.spyOn(governor, "tryAdmit").mockImplementation((request) => {
      if (!request.label.includes("/ordered-page#")) return admit(request);
      refused++;
      return null;
    });
    expect(await rows("SELECT id FROM m ORDER BY at DESC LIMIT 3")).toEqual(
      ids(newest.slice(0, 3)),
    );
    expect(refused).toBe(1);
    expect(pages).toEqual([[null, 0]]);
  });

  it("keeps no memory, and ends when the statement is cancelled", async () => {
    const { governor } = core.harness;
    await rows("SELECT id FROM m WHERE id % 7 <> 3 ORDER BY at DESC LIMIT 5");
    const before = governor.usedBytes;
    const abort = new AbortController();
    const admit = governor.tryAdmit.bind(governor);
    vi.spyOn(governor, "tryAdmit").mockImplementation((request) => {
      if (request.label.includes("/ordered-page#")) queueMicrotask(() => abort.abort());
      return admit(request);
    });
    await expect(
      core.execute("SELECT id FROM m WHERE id % 7 <> 3 ORDER BY at DESC LIMIT 5", [], abort.signal),
    ).rejects.toThrow("The query was cancelled");
    expect(governor.usedBytes).toBeLessThanOrEqual(before);
  });

  it("gives a write the rows it selects", async () => {
    pages = [];
    await core.execute("DELETE FROM m WHERE id IN (SELECT id FROM m ORDER BY at DESC LIMIT 10)");
    expect(pages).toEqual([[10, 0]]);
    expect(await rows("SELECT id FROM m ORDER BY at DESC LIMIT 5")).toEqual(
      ids(newest.slice(10, 15)),
    );
    expect(pages).toEqual([[5, 0]]);
  });

  it("reads the page of a subquery with parameters of its own", async () => {
    const sql =
      "SELECT id + $1 AS id FROM m WHERE at > (SELECT at FROM m WHERE chat = $2 ORDER BY at DESC LIMIT 1 OFFSET $3) ORDER BY at LIMIT 2";
    for (const [chat, skip] of [
      [7, 0],
      [8, 3],
    ] as const) {
      const at = newest.filter((row) => row.chat === chat)[skip]?.at ?? 0;
      const above = newest.filter((row) => row.at > at).reverse();
      expect(await rows(sql, [100, chat, skip])).toEqual(
        above.slice(0, 2).map(({ id }) => [id + 100]),
      );
      expect(pages[0]).toEqual([skip + 1, 0]);
    }
  });
});
