/**
 * Edge states for Top-N scan pushdown against PGlite:
 * 1. Long distinct text keys whose pages are cut by bytes so one scan batch spans several key
 *    pages (verifying page-level zone-map pruning inspects every page in `[firstPage, stopPage)`,
 *    not just `firstPage`).
 * 2. Fat rows whose dense batch exceeds `targetBytes`, forcing `#tryDenseTopNLate` to fall back
 *    with relative survivor offsets rebased to absolute group positions (`from + survivors[k]`).
 *
 * Law: every query returns PostgreSQL's exact rows and order.
 */
import { PGlite } from "@electric-sql/pglite";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createReach, TOPN_SCAN_EDGES_REACH } from "../../testing/reach.js";
import { TableScan } from "../exec/table-scan.js";
import { MinnowDatabase } from "../owner/database.js";
import { MemoryBackend } from "../storage/memory-store.js";

const reach = createReach("next-topn-scan-edges", TOPN_SCAN_EDGES_REACH);

let pg: PGlite;

beforeAll(async () => {
  pg = await PGlite.create();
}, 60_000);

afterAll(async () => {
  await pg.close();
  reach.assertReached();
});

async function runEdgeSuite(
  setupPg: readonly string[],
  setupMinnow: readonly string[],
  queries: readonly string[],
): Promise<{
  groupsPruned: number;
  pagesPruned: number;
  topNMultiPageBatches: number;
  topNFallbacks: number;
  topNFilteredFallbacks: number;
}> {
  await pg.exec("DROP SCHEMA public CASCADE; CREATE SCHEMA public;");
  const db = await MinnowDatabase.open({ backend: new MemoryBackend() });
  const origClose = Object.getOwnPropertyDescriptor(TableScan.prototype, "close")
    ?.value as typeof TableScan.prototype.close;
  let groupsPruned = 0;
  let pagesPruned = 0;
  let topNMultiPageBatches = 0;
  let topNFallbacks = 0;
  let topNFilteredFallbacks = 0;
  TableScan.prototype.close = function (this: TableScan) {
    groupsPruned += this.stats.groupsPruned;
    pagesPruned += this.stats.pagesPruned;
    topNMultiPageBatches += this.stats.topNMultiPageBatches;
    topNFallbacks += this.stats.topNFallbacks;
    topNFilteredFallbacks += this.stats.topNFilteredFallbacks;
    return origClose.call(this);
  };
  try {
    for (const s of setupPg) await pg.exec(s);
    for (const s of setupMinnow) await db.execute(s);
    await db.compact();

    const format = (rows: ReadonlyArray<Record<string, unknown>>) =>
      JSON.stringify(rows.map((row) => Object.values(row).map(String)));
    const bad: string[] = [];
    for (const q of queries) {
      const want = format((await pg.query<Record<string, unknown>>(q)).rows);
      const got = format((await db.query(q)).rows());
      if (want !== got) {
        bad.push(`${q}\n  want: ${want.slice(0, 160)}\n  got:  ${got.slice(0, 160)}`);
      }
    }
    expect(bad.slice(0, 3)).toEqual([]);
    return {
      groupsPruned,
      pagesPruned,
      topNMultiPageBatches,
      topNFallbacks,
      topNFilteredFallbacks,
    };
  } finally {
    TableScan.prototype.close = origClose;
    await db.close();
  }
}

describe("Top-N scan multi-page and fat-batch edge cases vs PGlite", () => {
  it("long text keys: several key pages in one batch", async () => {
    reach.beginHistory();
    // Level by blocks of 300 rows; every value is distinct, so it stays plain text in byte-cut pages.
    const insert =
      "INSERT INTO t SELECT x, CASE WHEN (x / 300 * 7) % 11 = 3 THEN NULL ELSE chr(97 + (x / 300 * 7) % 11) || repeat(md5(CAST(x AS text)), 12) END, (x / 300 * 7) % 11 FROM generate_series(1, 12000) s(x)";
    const queries = (["ASC", "DESC"] as const).flatMap((dir) =>
      (["FIRST", "LAST"] as const).flatMap((nulls) =>
        (["LIMIT 5", "LIMIT 1500", "OFFSET 900 LIMIT 700"] as const).flatMap((tail) => [
          `SELECT id FROM t ORDER BY k ${dir} NULLS ${nulls}, id ${tail}`,
          `SELECT id FROM t WHERE n <> 2 ORDER BY k ${dir} NULLS ${nulls}, id DESC ${tail}`,
        ]),
      ),
    );
    const stats = await runEdgeSuite(
      ['CREATE TABLE t (id INT PRIMARY KEY, k TEXT COLLATE "C", n INT)', insert],
      ["CREATE TABLE t (id INT PRIMARY KEY, k TEXT, n INT)", insert],
      queries,
    );
    expect(stats.topNMultiPageBatches).toBeGreaterThan(0);
    if (stats.topNMultiPageBatches > 0) reach.reach("multi-page-key-batch");
    expect(stats.pagesPruned).toBeGreaterThan(0);
    if (stats.pagesPruned > 0) reach.reach("multi-page-pruned");
  }, 160_000);

  it("fat rows: a dense batch split in parts", async () => {
    reach.beginHistory();
    const queries: string[] = [];
    for (const k of ["a", "b", "c"] as const) {
      for (const dir of ["ASC", "DESC"] as const) {
        for (const tail of ["LIMIT 4", "LIMIT 600"] as const) {
          queries.push(
            `SELECT id, length(p) AS n FROM f ORDER BY ${k} ${dir}, id ${tail}`,
            `SELECT id FROM f WHERE p <> 'x' ORDER BY ${k} ${dir}, id ${tail}`,
            `SELECT id, length(p) AS n FROM f WHERE c = 2 ORDER BY ${k} ${dir}, id ${tail}`,
            `SELECT id, substr(p, 1, 40) AS s FROM f ORDER BY ${k} ${dir}, id DESC ${tail}`,
            `SELECT id, md5(p) AS p FROM (SELECT id, p FROM f ORDER BY ${k} ${dir}, id ${tail}) z ORDER BY id`,
          );
        }
      }
    }
    const inserts = [0, 1, 2, 3].map(
      (b) =>
        `INSERT INTO f SELECT x, 7, 'same', CASE WHEN x % 10 = 0 THEN 1 ELSE 2 END, repeat(md5(CAST(x AS text)), ${String(b % 2 === 1 ? 90 : 60)}) FROM generate_series(${String(b * 2500 + 1)}, ${String(b * 2500 + 2500)}) s(x)`,
    );
    const stats = await runEdgeSuite(
      ['CREATE TABLE f (id INT PRIMARY KEY, a INT, b TEXT COLLATE "C", c INT, p TEXT)', ...inserts],
      ["CREATE TABLE f (id INT PRIMARY KEY, a INT, b TEXT, c INT, p TEXT)", ...inserts],
      queries,
    );
    expect(stats.topNFallbacks).toBeGreaterThan(0);
    if (stats.topNFallbacks > 0) reach.reach("fat-dense-batch-fallback");
    expect(stats.topNFilteredFallbacks).toBeGreaterThan(0);
    if (stats.topNFilteredFallbacks > 0) reach.reach("fat-dense-filtered");
  }, 160_000);
});
