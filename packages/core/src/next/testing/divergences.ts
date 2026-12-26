/**
 * Where 1.0 deliberately differs from PostgreSQL, or where PostgreSQL leaves the answer open and
 * a test has to pin one: each entry names its authority and the decision behind it.
 */
export const ROUND_OVERLOAD_AUTHORITY =
  "PostgreSQL 18 functions-math: round(double precision) and round(numeric, integer), no round(double precision, integer); R19 keeps the overload signatures exact. https://www.postgresql.org/docs/18/functions-math.html";

/** Capability refusals are not successful executions or intended result divergences.
 * R17.6 (next/errors.ts) owns UnsupportedPlanError's stage/construct. The three ROUND
 * overload refusals were corrected and refrozen with explicit NUMERIC inputs. */
export type CatalogueRefusal =
  | { readonly class: "PlanningError"; readonly sqlState: "42883" }
  | {
      readonly class: "UnsupportedPlanError";
      readonly sqlState: "0A000";
      readonly stage: "lower" | "execute";
      readonly construct: string | null;
    };
export const CATALOGUE_REFUSALS: Readonly<Record<string, CatalogueRefusal>> = {};

/** No frozen catalogue cells remain refused. Refusals outside this catalogue are
 * `UnsupportedConstruct` keys (lower/errors.ts). */
export const CATALOGUE_REFUSAL_REASONS: Readonly<
  Record<string, { readonly reason: string; readonly pgState: "00000" | "42725" }>
> = {};

/** JSON aggregates preserve their input stream order. The frozen SQL omits aggregate ORDER BY,
 * which PostgreSQL documents as unspecified. For this fixed, plentiful-memory catalogue shape,
 * next's join emits each order's items in order_item_id DESC (verified by the harness). Pin PG
 * to that same input order, without changing frozen SQL, data, or comparing reordered arrays.
 * The correlated record aggregate receives order_id ASC; pin its authority likewise.
 * JSON parser overrides in the harness preserve PG's wire text, including whitespace and keys.
 */
const JSON_GUIDE_7 = `SELECT JSON_OBJECT(
  'id' VALUE o.order_id, 'detail' VALUE JSON_OBJECT('status' VALUE o.status),
  'items' VALUE JSON_ARRAYAGG(JSON_OBJECT('sku' VALUE p.sku) ORDER BY i.order_item_id DESC)
) AS document FROM orders o JOIN order_items i ON i.order_id=o.order_id
JOIN products p ON p.product_id=i.product_id GROUP BY o.order_id,o.status`;
const JSON_GUIDE_8 = `SELECT c.customer_id,
  (SELECT COALESCE(json_agg(agg ORDER BY agg.order_id), '[]')
   FROM (SELECT o.order_id,o.total FROM orders o WHERE o.customer_id=c.customer_id) agg) AS orders
FROM customers c`;

/** PostgreSQL's unordered FLOAT8 SUM permits different accumulation orders. These two
 * unchanged catalogue cells promise next-core input order (agg/states.ts, stable group radix
 * order in agg/aggregate.ts). The catalogue verifies the stored orders scan is order_id ASC.
 * Their LAG window emits month ASC before the global SUM window, so that sum is month ASC.
 * Pin only the independent PG authority to those same orders; no epsilon or SQL refreeze.
 * https://www.postgresql.org/docs/18/functions-aggregate.html (input order unspecified).
 */
export const CATALOGUE_QUERY_AUTHORITY: Readonly<Record<string, string>> = {
  "guide-7": JSON_GUIDE_7,
  "guide-8": JSON_GUIDE_8,
  "guide-13": `WITH monthly AS (
    SELECT DATE_TRUNC('month', placed_at) AS month, SUM(total ORDER BY order_id) AS revenue
    FROM orders WHERE status = 'completed' GROUP BY DATE_TRUNC('month', placed_at)
  ) SELECT month, revenue, revenue - LAG(revenue) OVER (ORDER BY month) AS change
  FROM monthly ORDER BY month`,
  "guide-17": `WITH monthly AS (
    SELECT DATE_TRUNC('month', placed_at) AS month, SUM(total ORDER BY order_id) AS revenue
    FROM orders WHERE status = 'completed' GROUP BY DATE_TRUNC('month', placed_at)
  ) SELECT month, revenue, revenue - LAG(revenue) OVER (ORDER BY month) AS change,
  100.0 * revenue / SUM(revenue) OVER (ORDER BY month ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS pct_of_total
  FROM monthly ORDER BY month`,
};

/** R24.2 explicitly keeps the well-defined non-equi FULL extension. PostgreSQL refuses the
 * original with 0A000; independent evidence uses LEFT JOIN UNION ALL unmatched right rows. */
export const KEYLESS_FULL_AUTHORITY = {
  id: "non-equi-full-join",
  ruling: "PHASE-B-joint-review-1.md R24.2",
  sqlState: "0A000",
  authority:
    "PostgreSQL FULL JOIN requires a hash/merge-joinable condition; FULL's bag semantics are LEFT JOIN plus each unmatched right row exactly once. https://www.postgresql.org/docs/18/queries-table-expressions.html#QUERIES-JOIN",
} as const;

/** Full-text search reads a value's PostgreSQL text (`::text`): TIME without trailing fractional
 * zeros, array quoting, JSON as written and JSONB as stored. fts-render-pglite.test.ts checks it. */
export const FTS_RENDERING_AUTHORITY = {
  ruling: "B7 FTS renderer canonicalization, lead 2026-11-13",
  nativeRenderVersion: 2,
  types: ["time", "array", "json", "jsonb"],
} as const;

/**
 * Lead ruling 2026-11-23 (#59, after Neon's review): next/ cannot tell PostgreSQL's raw parse
 * from its own (its parser reads a subset of PostgreSQL's grammar), so a statement that fails to
 * lower counts as raw-parsed, and its first words decide its snapshot (lower/snapshot-rule.ts).
 * Only statements PostgreSQL rejects before its snapshot are affected: a raw syntax error, or
 * several statements in one request (refused by PostgreSQL's extended protocol, and by next/),
 * fixes a transaction's snapshot in next/ unless its first word starts a statement that takes
 * none (`SELEC 1` takes one; bare `SHOW` takes none); in PostgreSQL it takes none. So does a
 * syntax next/ accepts as an extension (`?` placeholders, MATCH ... AGAINST, `SELECT 1e`).
 * Prepared, such text takes the snapshot when it starts like a statement PostgreSQL's Parse
 * analyses (`failedPrepareTakesSnapshot`). snapshot-corpus-pglite.test.ts checks every other
 * statement of its seeded corpus agrees, run and prepared, and reports how many take the snapshot
 * through this divergence; there is no ceiling.
 */
export const SYNTAX_ERROR_SNAPSHOT = {
  id: "syntax-error-snapshot",
  ruling:
    "lead 2026-11-23, #59 after Neon's review: a failed statement counts as raw-parsed; its first words decide",
  authority:
    "PostgreSQL takes the transaction snapshot only after a statement's raw parse succeeds (exec_simple_query, exec_parse_message); probed in PGlite with 25001 (snapshot-statement-kind-pglite.test.ts, snapshot-corpus-pglite.test.ts)",
} as const;

/**
 * Found while fixing #59 (2026-11-23), not changed by it: PostgreSQL's extended-protocol Parse
 * that fails (a syntax error, an unknown column) aborts the open transaction, and every later
 * statement is refused with 25P02 until ROLLBACK (checked in PGlite). next/'s failed prepare
 * request (`prepareTask`, owner/server.ts `#prepare`) answers the error and leaves the
 * transaction open. Its snapshot does follow PostgreSQL's Parse (snapshot-planning-only.test.ts).
 */
export const FAILED_PREPARE_KEEPS_TRANSACTION = {
  id: "failed-prepare-keeps-transaction",
  ruling: "lead 2026-11-23: register it; not widened into #59",
  authority:
    "PostgreSQL exec_parse_message: an error during Parse aborts the transaction (25P02 after), observed in PGlite",
} as const;

/**
 * TRUNCATE keeps older snapshots: a snapshot pinned before a TRUNCATE commits keeps reading the
 * rows it saw (write/engine.ts `truncateTableState`, state.ts `resolveTableView`). PostgreSQL
 * documents its TRUNCATE as not MVCC-safe: once it commits, a transaction whose snapshot predates
 * it sees the table empty. Minnow keeps the safer behaviour by ruling.
 */
export const TRUNCATE_KEEPS_OLDER_SNAPSHOTS = {
  id: "truncate-keeps-older-snapshots",
  ruling:
    "lead 2026-12-01: keep the safer behaviour; record it here, in the changelog and the docs",
  authority:
    "PostgreSQL 18 docs, TRUNCATE (Notes): TRUNCATE is not MVCC-safe; after truncation the table appears empty to concurrent transactions whose snapshot was taken before the truncation",
} as const;
