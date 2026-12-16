import { describe, expect, it } from "vitest";
import { MinnowDatabase } from "@minnowdb/core";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { retailBatches, retailDefinition } from "../../lib/dataset/retail";
import { sampleQueries } from "./queries";

async function build(scale: number): Promise<MinnowDatabase> {
  const database = await MinnowDatabase.open({ backend: new MemoryBackend() });
  await database.migrate(retailDefinition);
  for (const batch of retailBatches({ scale })) {
    await database.insert(batch.table, batch.rows);
  }
  return database;
}

/**
 * Generous next to the tens of milliseconds these actually take, because what it is guarding
 * against is not a slow machine (or V8 coverage instrumentation under parallel CI workers).
 * A market-basket self-join whose ON clause loses its hash key, or a grouped COUNT(DISTINCT)
 * that falls into unbatched external spill, runs for minutes rather than tenths of a second —
 * the failure this budget catches is that one, in whatever form it comes back.
 */
const budgetMs = 15_000;

const ORIGINAL_RETURNS_DISTINCT_SQL = `SELECT p.category,
       COUNT(DISTINCT r.return_id) AS returns,
       COUNT(DISTINCT i.order_item_id) AS lines_sold,
       ROUND(100.0 * COUNT(DISTINCT r.return_id) / COUNT(DISTINCT i.order_item_id), 2) AS return_rate,
       ROUND(SUM(COALESCE(r.refund_amount, 0))::NUMERIC, 2) AS refunded
FROM order_items i
JOIN products p ON p.product_id = i.product_id
LEFT JOIN returns r ON r.order_item_id = i.order_item_id
GROUP BY p.category
ORDER BY return_rate DESC`;

const ORIGINAL_STORE_PERF_DISTINCT_SQL = `SELECT s.name AS store,
       s.city,
       s.country,
       COUNT(DISTINCT o.order_id) AS orders,
       ROUND(SUM(o.total)::NUMERIC, 2) AS revenue,
       ROUND((SUM(o.total) / s.floor_sqm)::NUMERIC, 2) AS revenue_per_sqm
FROM stores s
JOIN orders o ON o.store_id = s.store_id
WHERE o.status = 'completed'
GROUP BY s.store_id, s.name, s.city, s.country, s.floor_sqm
ORDER BY revenue_per_sqm DESC
LIMIT 20`;

const ORIGINAL_LAPSED_DISTINCT_SQL = `SELECT c.country,
       COUNT(*) AS signed_up,
       SUM(CASE WHEN o.order_id IS NULL THEN 1 ELSE 0 END) AS never_ordered,
       ROUND(100.0 * SUM(CASE WHEN o.order_id IS NULL THEN 1 ELSE 0 END) / COUNT(*), 1) AS pct
FROM customers c
LEFT JOIN (SELECT DISTINCT customer_id, order_id FROM orders) AS o
  ON o.customer_id = c.customer_id
GROUP BY c.country
HAVING COUNT(*) > 200
ORDER BY pct DESC`;

describe("playground sample queries", () => {
  it("every chip runs at realistic scale (scale 1), answers with rows, and answers quickly", async () => {
    const database = await build(1);
    try {
      const failures: string[] = [];
      const empty: string[] = [];
      const slow: string[] = [];
      const results = new Map<string, ReadonlyArray<Record<string, unknown>>>();
      for (const query of sampleQueries) {
        const started = performance.now();
        try {
          const result = await database.query(query.sql);
          if (result.rowCount === 0) empty.push(query.id);
          results.set(query.id, result.rows());
        } catch (error) {
          failures.push(`${query.id}: ${error instanceof Error ? error.message : String(error)}`);
          continue;
        }
        const elapsed = performance.now() - started;
        if (elapsed > budgetMs) slow.push(`${query.id}: ${elapsed.toFixed(0)}ms`);
      }
      expect(failures).toEqual([]);
      // A query that compiles but answers nothing is a broken demonstration too.
      expect(empty).toEqual([]);
      expect(slow).toEqual([]);

      // Also verify the original grouped COUNT(DISTINCT) forms run quickly and match row-for-row.
      const distinctStarted = performance.now();
      const distinctReturns = await database.query(ORIGINAL_RETURNS_DISTINCT_SQL);
      expect(performance.now() - distinctStarted).toBeLessThan(budgetMs);
      expect(distinctReturns.rows()).toEqual(results.get("returns"));

      const distinctStoreStarted = performance.now();
      const distinctStore = await database.query(ORIGINAL_STORE_PERF_DISTINCT_SQL);
      expect(performance.now() - distinctStoreStarted).toBeLessThan(budgetMs);
      expect(distinctStore.rows()).toEqual(results.get("store-performance"));

      const distinctLapsedStarted = performance.now();
      const distinctLapsed = await database.query(ORIGINAL_LAPSED_DISTINCT_SQL);
      expect(performance.now() - distinctLapsedStarted).toBeLessThan(budgetMs);
      expect(distinctLapsed.rows()).toEqual(results.get("lapsed"));
    } finally {
      await database.close();
    }
  }, 120_000);
});
