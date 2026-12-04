/**
 * The registry of intended divergences from the current engine (ruling R21): places where the new
 * core deliberately behaves differently from the differential oracle (`MinnowDatabase`). Each entry
 * names its authority (PostgreSQL behaviour, verified in PGlite) and the decision behind it, and
 * carries a matcher. A differential harness that sees the current engine disagree with PostgreSQL
 * asks `intendedDivergence`: a match is reported as intended; no match fails the run.
 *
 * A matcher must establish that its cause explains the discrepancy (review B3-p2a-2 #4): which
 * side refused, for what, and through which statement, not merely that a relevant value appears
 * in the step.
 *
 * R21 lists further entries (25P02 after a failed statement, ON CONFLICT DO UPDATE's 42702, DATE
 * parameters as text, TIMESTAMP as ISO text with µs, BIGINT as bigint, REAL as float32, byte-order
 * text, tables without a primary key). They are added here, with matchers, by the harnesses that
 * observe them.
 */
import { DEFAULT_KEY_FORWARD_RETENTION_MS } from "../../engine/key-forwards.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";

/** The constraint class a statement failed with, or "ok". */
export type OutcomeClass = "ok" | "unique" | "foreignKey";

/** What one statement of the step does, in terms a matcher can check. */
export interface StatementFacts {
  readonly sql: string;
  readonly kind: "insert" | "update" | "delete" | "rekey";
  /** The table it writes. */
  readonly table: string;
  /** Primary-key values it writes as new keys: inserted rows' keys, a rekey's target. */
  readonly newKeys: readonly number[];
  /** Primary-key values it finds rows by: UPDATE / DELETE … WHERE key = v, a rekey's source. */
  readonly matchedKeys: readonly number[];
  /** Foreign-key values it writes, with the table each references. */
  readonly references: ReadonlyArray<{ readonly table: string; readonly value: number }>;
  /** For an UPDATE: the columns (positions in the table's column order) it assigns. */
  readonly assigned?: readonly number[];
}

/** How one side ended a step. */
export interface StepOutcome {
  readonly outcome: OutcomeClass;
  /** The error message (PostgreSQL's with its DETAIL appended, `message: detail`), if it failed. */
  readonly message: string | null;
  /** The index in `statements` of the statement that failed, when known. */
  readonly statement?: number | null;
}

/** One side's version of a differing row: its foreign-key values, in the table's FK order. */
export interface RowSide {
  /** Every column's value, in the table's column order (review B3-p2b-2 A1). */
  readonly values: readonly unknown[];
  /** Its foreign-key columns: which column (into `values`), the table it references, the value. */
  readonly references: ReadonlyArray<{
    readonly column: number;
    readonly table: string;
    readonly value: number | null;
  }>;
}

/** A row that differs between the two sides after a step both committed. */
export interface DifferingRow {
  readonly table: string;
  /** Its primary key. */
  readonly key: number;
  /** The row on the current engine's side, or null when it lacks it. */
  readonly oracle: RowSide | null;
  /** The row on PostgreSQL's side, or null when it lacks it. */
  readonly authority: RowSide | null;
}

/** One step on which the current engine and the authority disagreed. */
export interface DivergenceObservation {
  readonly statements: readonly StatementFacts[];
  /** The current engine's outcome. */
  readonly oracle: StepOutcome;
  /** PostgreSQL's outcome. */
  readonly authority: StepOutcome;
  /** Both succeeded and their rows differ. */
  readonly rowsDiffer: boolean;
  /** When `rowsDiffer`: exactly the rows that differ (by primary key, either side). */
  readonly differingRows?: readonly DifferingRow[];
  readonly facts: DivergenceFacts;
}

export interface DivergenceFacts {
  /** The current engine's clock (ms), as given by its `now` option. */
  readonly nowMs: number;
  /** Each table's primary-key column (single-column keys). */
  readonly primaryKeys: ReadonlyMap<string, string>;
  /**
   * The same column's position in the table's column order (into `RowSide.values`): a rekey
   * explains a change there only, never in a column that merely holds the key's value
   * (review B3-p2b-4 A3).
   */
  readonly keyColumns: ReadonlyMap<string, number>;
  /** Primary keys a committed rekey moved a row away from, per table: key → when (same clock). */
  readonly rekeyedAway: ReadonlyMap<string, ReadonlyMap<number, number>>;
  /** Where each of those keys moved, per table: old key → new key (a later rekey may move it on). */
  readonly movedTo?: ReadonlyMap<string, ReadonlyMap<number, number>>;
  /** The current engine's `keyForwardRetentionMs` (default 10 days). */
  readonly keyForwardRetentionMs?: number;
}

export interface Divergence {
  readonly id: string;
  readonly summary: string;
  /** Why the new core is right: PostgreSQL behaviour (verified in PGlite) and the decision. */
  readonly authority: string;
  matches(observation: DivergenceObservation): boolean;
}

/** Whether `key` of `table` still forwards in the current engine (rekeyed away in the window). */
function forwarding(observation: DivergenceObservation, table: string, key: number): boolean {
  const window = observation.facts.keyForwardRetentionMs ?? DEFAULT_KEY_FORWARD_RETENTION_MS;
  const at = observation.facts.rekeyedAway.get(table)?.get(key);
  return at !== undefined && observation.facts.nowMs - at < window;
}

const DUPLICATE = /^Duplicate value for (\w+)\.(\w+): (-?\d+)$/u;
/** PostgreSQL's 23503 DETAIL for a missing parent: `Key (col)=(v) is not present in table "t".` */
const MISSING_PARENT = /Key \((\w+)\)=\((-?\d+)\) is not present in table "(\w+)"/u;

/**
 * The key a forwarding key of `table` reaches in the current engine: its row's key now, following
 * later rekeys of that row; null when the move is unknown.
 */
function forwardTarget(
  observation: DivergenceObservation,
  table: string,
  key: number,
): number | null {
  const moves = observation.facts.movedTo?.get(table);
  const first = moves?.get(key);
  if (moves === undefined || first === undefined) return null;
  let at: number = first;
  for (let hop = 0; hop < 64; hop++) {
    const next: number | undefined = moves.get(at);
    if (next === undefined || !forwarding(observation, table, at)) return at;
    at = next;
  }
  return at;
}

/**
 * Key forwarding explains a step when its effect is the one forwarding has (docs:
 * engine/rekeying, "The old key keeps working"):
 * - the current engine refuses a duplicate PostgreSQL accepts, and the duplicate is a forwarding
 *   key in its table's primary-key column, written as a new key (an INSERT, or a rekey onto it);
 * - the current engine accepts a foreign-key write PostgreSQL refuses: the statement PostgreSQL
 *   refused writes a reference to the key PostgreSQL names as missing, and that key forwards (the
 *   engine stored the key it forwards to);
 * - the current engine refuses (RESTRICT) a DELETE or rekey PostgreSQL accepts, and that refused
 *   statement matched a forwarding key (the engine reached the moved row and its children);
 * - both succeed with different rows, and every differing row is one the current engine reached
 *   through a forwarding key an UPDATE, DELETE or rekey matched: the row it forwards to (a rekey's
 *   new key too), or a child referencing one of those.
 */
function explainedByForwarding(observation: DivergenceObservation): boolean {
  const { oracle, authority, statements } = observation;
  if (oracle.outcome === "unique" && authority.outcome === "ok") {
    const duplicate = DUPLICATE.exec(oracle.message ?? "");
    if (duplicate === null) return false;
    const [, table = "", column = "", text = ""] = duplicate;
    const key = Number(text);
    return (
      observation.facts.primaryKeys.get(table) === column &&
      forwarding(observation, table, key) &&
      statements.some(
        (statement) =>
          statement.table === table &&
          (statement.kind === "insert" || statement.kind === "rekey") &&
          statement.newKeys.includes(key),
      )
    );
  }
  if (oracle.outcome === "ok" && authority.outcome === "foreignKey") {
    // PostgreSQL refused a reference to a missing parent: the refused key must be a forwarding
    // key, written as a reference by the very statement PostgreSQL refused (review B3-p2a-3 #4).
    const missing = MISSING_PARENT.exec(authority.message ?? "");
    if (missing === null) return false;
    const [, , text = "", table = ""] = missing;
    const key = Number(text);
    const at = authority.statement;
    if (at === undefined || at === null || !forwarding(observation, table, key)) return false;
    return (
      statements[at]?.references.some(
        (reference) => reference.table === table && reference.value === key,
      ) ?? false
    );
  }
  if (oracle.outcome === "foreignKey" && authority.outcome === "ok") {
    // The statement the current engine refused must itself be the DELETE or rekey that reached a
    // forwarding key (review B3-p2a-4 #1): the engine followed it to the moved row's children.
    const at = oracle.statement;
    const refused = at === undefined || at === null ? undefined : statements[at];
    return (
      refused !== undefined &&
      (refused.kind === "delete" || refused.kind === "rekey") &&
      refused.matchedKeys.some((key) => forwarding(observation, refused.table, key))
    );
  }
  if (oracle.outcome === "ok" && authority.outcome === "ok" && observation.rowsDiffer) {
    // Every differing row must be one the current engine reached through a forwarding key
    // (review B3-p2a-4 #2): the parent it forwards to (or a rekey's new key), or a child whose
    // difference is exactly what following the forward produces: a DELETE removes the child or
    // sets its reference to NULL (CASCADE / SET NULL), a rekey moves its reference to the new key.
    // A non-key UPDATE explains no child difference.
    const differing = observation.differingRows ?? [];
    if (differing.length === 0) return false;
    interface Reach {
      readonly table: string;
      readonly kind: StatementFacts["kind"];
      readonly target: number;
      readonly newKeys: readonly number[];
      readonly assigned: readonly number[];
    }
    const reaches: Reach[] = [];
    for (const statement of statements) {
      if (statement.kind === "insert") continue;
      for (const key of statement.matchedKeys) {
        if (!forwarding(observation, statement.table, key)) continue;
        const target = forwardTarget(observation, statement.table, key);
        if (target !== null)
          reaches.push({
            table: statement.table,
            kind: statement.kind,
            target,
            newKeys: statement.kind === "rekey" ? statement.newKeys : [],
            assigned: statement.kind === "update" ? (statement.assigned ?? []) : [],
          });
      }
    }
    if (reaches.length === 0) return false;
    // A parent row is explained only by the effect its operation has (review B3-p2b-3 A2): a
    // forwarded DELETE removed the forwarded-to row (the current engine lacks it, PostgreSQL keeps
    // it as it was); a rekey moved it to the new key (the moved row equals PostgreSQL's original
    // apart from the key column, found by position: review B3-p2b-4 A3); an UPDATE changed only
    // the columns it assigns.
    const differs = (a: readonly unknown[], b: readonly unknown[]): number[] | null => {
      if (a.length !== b.length) return null;
      const out: number[] = [];
      for (let column = 0; column < a.length; column++)
        if (!Object.is(a[column], b[column])) out.push(column);
      return out;
    };
    const parent = (row: DifferingRow) =>
      reaches.some((reach) => {
        if (reach.table !== row.table) return false;
        const { oracle: after, authority: before } = row;
        if (reach.kind === "delete")
          return row.key === reach.target && after === null && before !== null;
        if (reach.kind === "update") {
          if (row.key !== reach.target || after === null || before === null) return false;
          const changed = differs(before.values, after.values);
          return changed?.every((column) => reach.assigned.includes(column)) === true;
        }
        if (reach.kind === "rekey") {
          if (row.key === reach.target) return after === null && before !== null;
          if (!reach.newKeys.includes(row.key) || after === null || before !== null) return false;
          // The moved row: PostgreSQL's original, with the old key replaced by the new one.
          const original = differing.find(
            (candidate) => candidate.table === row.table && candidate.key === reach.target,
          )?.authority;
          const keyColumn = observation.facts.keyColumns.get(row.table);
          if (original === undefined || original === null || keyColumn === undefined) return false;
          const changed = differs(original.values, after.values);
          return (
            changed?.length === 1 &&
            changed[0] === keyColumn &&
            Object.is(original.values[keyColumn], reach.target) &&
            Object.is(after.values[keyColumn], row.key)
          );
        }
        return false;
      });
    // A child is explained only if every column that differs is explained (review B3-p2b-2
    // A1): one reference the forward explains cannot excuse another reference or a value.
    const child = (row: DifferingRow) => {
      const before = row.authority;
      if (before === null) return false;
      const after = row.oracle;
      // Gone on the current engine's side: a CASCADE through a DELETE of a parent it referenced.
      if (after === null)
        return before.references.some((reference) =>
          reaches.some(
            (reach) =>
              reach.kind === "delete" &&
              reach.table === reference.table &&
              reach.target === reference.value,
          ),
        );
      if (before.values.length !== after.values.length) return false;
      for (let column = 0; column < before.values.length; column++) {
        if (Object.is(before.values[column], after.values[column])) continue;
        const reference = before.references.find((candidate) => candidate.column === column);
        if (reference === undefined) return false; // a non-key value changed
        const now = after.references.find((candidate) => candidate.column === column)?.value;
        const explained = reaches.some(
          (reach) =>
            reach.table === reference.table &&
            reach.target === reference.value &&
            ((reach.kind === "delete" && now === null) ||
              (reach.kind === "rekey" && now != null && reach.newKeys.includes(now))),
        );
        if (!explained) return false;
      }
      return true;
    };
    return differing.every((row) => parent(row) || child(row));
  }
  return false;
}

export const DIVERGENCES: readonly Divergence[] = [
  {
    id: "key-forwarding",
    summary:
      "A primary key rekeyed away keeps forwarding in the current engine for keyForwardRetentionMs " +
      "(docs: engine/rekeying): an INSERT of it, or a rekey onto it, is refused as a duplicate, and " +
      "an UPDATE, DELETE or foreign-key write naming it reaches the row it moved to. The new core " +
      "has no key forwarding: the old key is free at once.",
    authority:
      "Decision D14 removes key forwarding; PostgreSQL frees a key the moment its row moves " +
      "(after `UPDATE t SET id = 15 WHERE id = 51`, `INSERT INTO t VALUES (51, …)` succeeds and " +
      "`WHERE id = 51` matches nothing), verified in PGlite.",
    matches: explainedByForwarding,
  },
];

/** The registered divergence that explains `observation`, or null (an unexplained difference). */
export function intendedDivergence(observation: DivergenceObservation): Divergence | null {
  return DIVERGENCES.find((divergence) => divergence.matches(observation)) ?? null;
}

/** Documented query compatibility/representation decisions; matchers stay specific. */
export const QUERY_DIVERGENCES = [
  {
    id: "current-json-number-lexical-normalization",
    authority:
      'PostgreSQL JSON retains numeric spelling; ->> on {"n":2.00} returns 2.00, verified in json-pglite.test.ts. The shipped engine normalizes this number text to 2. Native extraction follows PG. https://www.postgresql.org/docs/18/functions-json.html',
  },
  {
    id: "integer-average-float64",
    authority:
      "next/DECISIONS.md C11: AVG of integer/float inputs returns float64; AVG(NUMERIC) stays NUMERIC. PostgreSQL's pg_typeof(avg(integer)) is numeric (PGlite probe in executor-catalogue.test.ts).",
  },
  {
    id: "current-null-bound-refusal",
    authority:
      "PostgreSQL 7.6 https://www.postgresql.org/docs/18/queries-limit.html: NULL LIMIT means unlimited; NULL OFFSET means zero. Verified against PGlite by executor-key-order.test.ts. The new core follows PG; the current engine's bindBlockLimits rejects NULL as nonnumeric.",
  },
] as const;

/** A NULL must belong to an active bound, the refusal must come from its numeric binder,
 * and an independent retry with equivalent finite bounds must match PG's original rows. */
export function currentNullBoundRefusal(
  plan: PhysicalPlan,
  parameters: readonly unknown[],
  error: unknown,
  retryMatchesAuthority: boolean,
): string | null {
  if (
    !retryMatchesAuthority ||
    !(error instanceof TypeError) ||
    error.message !== "Arithmetic and numeric aggregates require numbers" ||
    !error.stack?.includes("bindBlockLimits")
  )
    return null;
  let rel = plan.root;
  while (rel.op === "project" && rel.exprs.every((expr) => expr.op === "column")) rel = rel.input;
  if (rel.op !== "sort" && rel.op !== "limit") return null;
  const slots = new Set(
    [rel.limit, rel.offset].flatMap((bound) => (bound?.kind === "param" ? [bound.slot] : [])),
  );
  const nulls = parameters.flatMap((value, i) => (value === null ? [i] : []));
  return nulls.length > 0 && nulls.every((slot) => slots.has(slot))
    ? "current-null-bound-refusal"
    : null;
}

/** Narrow R21 witness: an exact literal decimal with zero fraction, extracted as text.
 * The caller also runs PG's independent int4::text witness; unrelated mismatches never match. */
export function currentJsonNumberText(
  plan: PhysicalPlan,
  oracle: ReadonlyArray<Record<string, unknown>>,
  native: ReadonlyArray<Record<string, unknown>>,
  canonicalPG: ReadonlyArray<Record<string, unknown>>,
): string | null {
  if (plan.root.op !== "project" || plan.root.exprs.length !== 1 || plan.columns[0]?.name !== "j")
    return null;
  const expr = plan.root.exprs[0];
  if (expr?.op !== "call" || expr.fn !== "json_get_text" || expr.args.length !== 2) return null;
  const [document, key] = expr.args;
  if (
    document?.op !== "literal" ||
    document.type.kind !== "json" ||
    document.type.binary ||
    document.value.validity !== null ||
    document.value.data.layout !== "varlen" ||
    key?.op !== "literal" ||
    key.type.kind !== "text" ||
    key.value.validity !== null ||
    key.value.data.layout !== "varlen"
  )
    return null;
  const text = (data: { bytes: Uint8Array; offsets: Int32Array }): string =>
    new TextDecoder().decode(data.bytes.subarray(data.offsets[0] ?? 0, data.offsets[1] ?? 0));
  if (text(key.value.data) !== "n") return null;
  const match = /^\{"n":(-?(?:0|[1-9]\d{0,5})\.0{1,6})\}$/u.exec(text(document.value.data));
  const raw = match?.[1];
  if (raw === undefined) return null;
  const canonical = raw.replace(/\.0+$/u, "");
  const one = (rows: ReadonlyArray<Record<string, unknown>>, value: string): boolean =>
    rows.length === 1 && Object.keys(rows[0] ?? {}).length === 1 && rows[0]?.j === value;
  return one(native, raw) && one(oracle, canonical) && one(canonicalPG, canonical)
    ? "current-json-number-lexical-normalization"
    : null;
}

/** Trace an unchanged output position to the aggregate that produced it. Computed expressions,
 * joins and other transformations are deliberately outside this representation rule. */
function integerAverage(rel: Rel, column: number): boolean {
  if (rel.op === "project") {
    const expr = rel.exprs[column];
    return expr?.op === "column" && integerAverage(rel.input, expr.index);
  }
  if (rel.op === "sort" || rel.op === "limit" || rel.op === "filter")
    return integerAverage(rel.input, column);
  if (rel.op === "window" && column < rel.input.output.length)
    return integerAverage(rel.input, column);
  if (rel.op !== "aggregate" && rel.op !== "window") return false;
  const call =
    rel.op === "aggregate"
      ? rel.aggregates[column - rel.groupBy.length]
      : rel.functions[column - rel.input.output.length];
  const kind = call?.args[0]?.type.kind;
  return (
    call?.fn === "avg" && call.type.kind === "float64" && (kind === "int32" || kind === "int64")
  );
}

/** C11 authorizes converting this NUMERIC wire text to float64, not a tolerance or a changed
 * value. The harness then compares exact IEEE bytes. A wrong next-core value still fails.
 * No conversion for AVG(NUMERIC), an arbitrary float projection, or another aggregate. */
export function queryAuthorityValue(plan: PhysicalPlan, column: number, value: unknown): unknown {
  if (typeof value !== "string" || !integerAverage(plan.root, column)) return value;
  if (!/^[+-]?\d+(?:\.\d+)?$/u.test(value)) return value;
  const result = Number(value);
  return Number.isFinite(result) ? result : value;
}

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

/** No frozen catalogue cells remain refused. Refusals outside this catalogue stay in INVENTORY. */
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
const JSON_GUIDE_7 = (direction: "ASC" | "DESC") => `SELECT JSON_OBJECT(
  'id' VALUE o.order_id, 'detail' VALUE JSON_OBJECT('status' VALUE o.status),
  'items' VALUE JSON_ARRAYAGG(JSON_OBJECT('sku' VALUE p.sku) ORDER BY i.order_item_id ${direction})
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
  "guide-7": JSON_GUIDE_7("DESC"),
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

/** R21: witnesses for four frozen catalogue cells. The new executor is still compared exactly
 * with the original PostgreSQL SQL. The legacy engine is compared exactly with these independent
 * PG answers, with no epsilon, rounding, or changed next-core expectation.
 * PostgreSQL documents float8 as inexact and aggregate input order as unspecified without an
 * aggregate ORDER BY (docs/18/datatype-numeric.html and docs/18/functions-aggregate.html).
 * Legacy windows return source order, so their outer float SUM accumulates in id order.
 * C2/R17.2 types 1.0 as NUMERIC; the old engine instead uses a plain double in S_q10.
 */
// R21: the shipped engine's EXTRACT yields float8, while PostgreSQL/next use NUMERIC.
// Cast only the independent legacy witness. The frozen guide-15 SQL and next PG answer stay exact.
export const CATALOGUE_CURRENT_AUTHORITY: Readonly<Record<string, string>> = {
  // R21: legacy emits compact JSON strings. These frozen documents have no JSON nulls
  // (asserted in the harness), so PG json_strip_nulls changes whitespace only. The
  // independent PG witness stays exact text; next is compared to the original spelling.
  "guide-7": `SELECT json_strip_nulls(document)::text AS document FROM (${JSON_GUIDE_7("ASC")})q`,
  "guide-8": `SELECT customer_id,json_strip_nulls(orders)::text AS orders FROM (${JSON_GUIDE_8})q`,
  "guide-15": `SELECT day, COUNT(o.order_id) AS orders,
    (EXTRACT(EPOCH FROM MAX(o.placed_at)-MIN(o.placed_at))/3600)::double precision AS busy_hours
    FROM generate_series(TIMESTAMP '2025-03-01',TIMESTAMP '2025-03-31',INTERVAL '1 day') AS day
    LEFT JOIN orders o ON DATE_TRUNC('day',o.placed_at)=day GROUP BY day ORDER BY day`,
  join_fact_fact_int:
    "SELECT COUNT(*) AS n, SUM(b.f01 ORDER BY a.id) AS s FROM events_wide a JOIN events_wide b ON b.id=a.i20 WHERE a.i05<5",
  win_running_sum:
    "SELECT COUNT(*) AS n,SUM(rs ORDER BY id) AS total,MAX(rs) AS mx FROM(SELECT id,SUM(f06) OVER(PARTITION BY d00 ORDER BY id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS rs FROM events_wide)t",
  win_moving_avg:
    "SELECT SUM(ma ORDER BY id) AS s,MAX(ma) AS mx FROM(SELECT id,AVG(f07) OVER(PARTITION BY d03 ORDER BY id ROWS BETWEEN 9 PRECEDING AND CURRENT ROW) AS ma FROM events_wide)t",
  S_q10:
    "SELECT p.category,COUNT(*) AS items,COUNT(r.item_id) AS returns,COUNT(r.item_id)*CAST(1.0 AS DOUBLE PRECISION)/COUNT(*) AS return_rate FROM products p JOIN order_items i ON i.product_id=p.product_id LEFT JOIN(SELECT DISTINCT item_id AS item_id FROM returns)r ON r.item_id=i.item_id GROUP BY p.category ORDER BY p.category",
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

/** R17.1/R21: a narrow setup-refusal witness, never a waiver of next-core query results.
 * PostgreSQL BIGINT spans signed 64 bits; the shipped INTEGER/BIGINT storage model is number
 * (docs/sql/ddl) and refuses values outside the JS safe range. The next core uses int64.
 * The ordered-set precision test first proves the INSERT and result against PGlite.
 * https://www.postgresql.org/docs/18/datatype-numeric.html#DATATYPE-INT
 */
export const ORDERED_SET_LEGACY_BIGINT = {
  authority: "PostgreSQL signed int64; R17.1 bigint rendering versus shipped safe-integer storage",
  matches(ddl: string, values: readonly bigint[], error: unknown): boolean {
    return (
      ddl === "CREATE TABLE precise_ordered(id integer PRIMARY KEY,x bigint)" &&
      values.length > 0 &&
      values.every((v) => v >= -(1n << 63n) && v < 1n << 63n) &&
      values.some(
        (v) => v < BigInt(Number.MIN_SAFE_INTEGER) || v > BigInt(Number.MAX_SAFE_INTEGER),
      ) &&
      error instanceof TypeError &&
      error.message === "x must be a safe integer"
    );
  },
} as const;

/** C6/R21 REAL boundary witness: original input retained as FLOAT8 for the legacy comparison.
 * Always compare next with the original REAL table first. No rounding/epsilon is applied to
 * next outputs. The independent FLOAT8 table represents the shipped number storage model.
 * https://www.postgresql.org/docs/18/datatype-numeric.html#DATATYPE-FLOAT
 */
export const ORDERED_SET_CURRENT_REAL_AUTHORITY = {
  table: "ordered_real_source",
  type: "double precision",
  authority: "C6/R21: REAL rounds on storage to float32; shipped REAL columns store JS doubles",
} as const;

/** Lead ruling 2026-11-13 (B7 stage2): representation loss must not refuse FTS.
 * This is an explicit fixture authority, not a general result/error waiver. The renderer
 * suite compares native text directly with PostgreSQL ::text and asserts both v1 and v2
 * outcomes on each named difference. Tokenizer/scorer semantics are unchanged.
 */
export const FTS_RENDERING_AUTHORITY = {
  ruling: "B7 FTS renderer canonicalization, lead 2026-11-13",
  nativeRenderVersion: 2,
  shippedRenderVersion: 1,
  types: ["time", "array", "json", "jsonb"],
  authority:
    "PostgreSQL type output (::text), verified by fts-render-pglite.test.ts; canonical TIME fractions and array quoting, JSON source text and JSONB stored text",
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

/**
 * Found by the CREATE TABLE AS differential (ctas-pglite.test.ts, 2026-12-01), not changed by it:
 * inside a transaction that a failed statement aborted, a later statement that fails to plan (an
 * unknown table, 42P01) answers its own planning error. PostgreSQL refuses every statement there
 * with 25P02 before parse analysis (exec_simple_query, IsAbortedTransactionBlockState). Both
 * refuse the statement and the transaction stays aborted until ROLLBACK; only the code differs.
 */
export const PLANNING_ERROR_IN_ABORTED_TRANSACTION = {
  id: "planning-error-in-aborted-transaction",
  ruling: "found by the CTAS differential 2026-12-01; reported to the lead, not changed here",
  authority:
    "PostgreSQL exec_simple_query: a statement in an aborted transaction block is refused with 25P02 before analysis; observed in PGlite",
} as const;

/**
 * R21's "REAL as float32", an intended divergence (found by the CREATE TABLE AS writer-turn
 * generator at seed 1001, #87 r7 review): a REAL value reaches the client as the float32 it
 * stores, as a JavaScript number, so 12345.67 reads back as 12345.669921875. PostgreSQL's float4
 * output prints the shortest text that reads back as the same float4 ("12345.67"). Both hold the
 * same float4; main is the same.
 */
export const REAL_AS_FLOAT32 = {
  id: "real-as-float32",
  ruling: "R21: REAL values are float32 on the wire (intended divergence)",
  authority:
    "PostgreSQL float4out prints the shortest text that reads back as the same float4 (docs: datatype-numeric, extra_float_digits); observed in PGlite",
} as const;

/**
 * Found by the CREATE TABLE AS writer-turn generator (#87 r3, 2026-12-01; the #87 r2 review noted
 * it), not changed by it: a statement is planned when it arrives, against the committed catalog,
 * before it waits for the writer turn. A copy whose plan fails there (a column the holder is
 * renaming into existence, or an operator over the column's old type) is refused at once with that
 * plan's code. PostgreSQL analyses it after taking its locks, behind the holder, and runs it on the
 * holder's catalog. The writer-turn rule (#69 r9) covers a write once it waits. Under #69 r10's
 * rule a waiting statement decides its answers on its turn, so such a copy should wait and plan
 * again (lead, 2026-12-02): registered until #69 merges, then CTAS aligns with it.
 */
export const COPY_PLANNED_BEFORE_THE_TURN = {
  id: "copy-planned-before-the-turn",
  ruling:
    "registered until #69 merges (r10: a waiting statement decides on its turn); then CTAS waits and re-plans (lead 2026-12-02)",
  authority:
    "PostgreSQL: parse analysis takes AccessShareLock on the source, which waits for the holder's AccessExclusiveLock; observed in PGlite serial order",
} as const;

/**
 * KNOWN BUG, on main too, the comparison twin of the real + integer arithmetic bug #94 fixed
 * (found by the CREATE TABLE AS writer-turn generator, #87 r6; reported to the lead): `int = real` (and
 * `bigint = real`) compares in real here, so `16777217::int = 16777216::real` is true. PostgreSQL
 * resolves it to `float84eq` (the integer takes its preferred float type, double precision) and
 * finds them unequal. A prepared handle whose `$1` stays real while its column becomes an integer
 * (as PostgreSQL keeps it) reaches it; main reached it through plain SQL (`WHERE intcol = realcol`).
 */
export const REAL_INTEGER_COMPARISON_IS_REAL = {
  id: "real-integer-comparison-is-real",
  ruling:
    "known bug, on main too (#87 r6, 2026-12-02): reported to the lead with its arithmetic twin",
  authority:
    "PostgreSQL operator resolution: int4 = float4 is float84eq (int4 cast to float8), so 16777217 <> 16777216::real; observed in PGlite",
} as const;

/**
 * KNOWN BUG, on main too (found by the CREATE TABLE AS writer-turn generator's assignment forms,
 * #87 r6; reported to the lead): an autocommit INSERT, UPDATE or DELETE that arrives while another
 * transaction changes the schema keeps the plan it was lowered with on arrival, waits for the
 * writer turn, and is refused when it runs after the holder committed: 0A000 "The plan was lowered
 * at catalog version N, the snapshot is at M". PostgreSQL analyses it after the holder's locks are
 * released and runs it on the holder's catalog. CREATE TABLE AS re-plans on its turn (#87 r2);
 * other writes wait for #69 (r10: a waiting statement decides its answers on its turn).
 */
export const DML_PLANNED_BEFORE_THE_TURN = {
  id: "dml-planned-before-the-turn",
  ruling:
    "known bug, on main too (#87 r6, 2026-12-02): reported to the lead; #69's writer-turn rule",
  authority:
    "PostgreSQL: parse analysis takes RowExclusiveLock on the target, which waits for the holder's AccessExclusiveLock; observed in PGlite serial order",
} as const;

/**
 * KNOWN BUG, on main too (found by the CREATE TABLE AS writer-turn generator, #87 r7; reported to
 * the lead): a SELECT with an error in both its select list and its WHERE reports the WHERE's
 * (`SELECT a + 1 FROM t WHERE missing = 1` over a text `a` answers 42703 for `missing`).
 * PostgreSQL analyses the select list first (transformSelectStmt: transformTargetList before
 * transformWhereClause) and reports its error (42883, text + integer). Both refuse the
 * statement; only which error is reported differs.
 */
export const WHERE_BEFORE_SELECT_LIST = {
  id: "where-before-select-list",
  ruling: "known bug, on main too (#87 r7, 2026-12-02): reported to the lead",
  authority:
    "PostgreSQL transformSelectStmt: the target list is transformed before the WHERE clause, so its error is reported first; observed in PGlite",
} as const;

/**
 * Found by #63's generator (Neon's review), not changed by it: a simple CASE whose test is an
 * untyped literal (`CASE '1' WHEN i THEN 1 END`, `CASE NULL WHEN 1 ...`) is typed text by
 * PostgreSQL's transformCaseExpr, so a non-text WHEN is "operator does not exist: text =
 * integer" (42883). The shared front end desugars CASE x WHEN v into `x = v` before next/'s
 * lowering sees the test, which then takes the WHEN value's type and runs. Fixing it needs the
 * desugar to mark its test (engine/query.ts, the 0.x bundles).
 */
export const SIMPLE_CASE_UNTYPED_TEST = {
  id: "simple-case-untyped-test",
  ruling: "lead 2026-11-23 (#63 review): register; not widened into #63",
  authority: "PostgreSQL transformCaseExpr: an unknown-type CASE test is coerced to text (PGlite)",
} as const;

/**
 * Found by #63's review (Neon), narrowed by it: next/'s coercion has an implicit json -> jsonb
 * cast (ir/functions.ts IMPLICIT_CASTS, used by lower/coerce.ts) PostgreSQL does not.
 * Comparisons over json are refused as PostgreSQL does (42883, `comparisonType`), and every
 * common type refuses json beside jsonb (42846, lower/coerce.ts `resultCast`: UNION, VALUES,
 * CASE, COALESCE, GREATEST, LEAST, ARRAY). The cast itself, which a function argument may still
 * take, is a follow-up.
 */
export const JSON_TO_JSONB_IMPLICIT_CAST = {
  id: "json-to-jsonb-implicit-cast",
  ruling: "lead 2026-11-23 (#63 review): register and list as a follow-up",
  authority: "PostgreSQL pg_cast: json -> jsonb is an assignment/explicit cast only (PGlite 42846)",
} as const;

/**
 * Main's, kept by #63 (round 10, the lead's decision on the round-9 review): PostgreSQL's
 * transformAExprIn compares an IN item that reads a column of the query level on its own, and
 * only the other items in one common type. next/ compares a list that holds a column in one
 * common type with the left side, as main does (lower/expressions.ts IN), so `n IN (g, f)` over
 * numeric 2^53 + 1, bigint 2^53 and a float compares all three as float8 and finds the row
 * PostgreSQL does not; an untyped literal beside a column takes the list's type, not the left
 * side's (`i IN (n52, '1.2345')` runs where PostgreSQL refuses '1.2345' as integer, 22P02). A list
 * of constants only, or without a common type, is PostgreSQL's. The same rule is why `$1 IN
 * (ch, s)` with an untyped `$1` runs here, where PostgreSQL's item-by-item typing gives 42P08.
 * Rounds 5-9 split the items by
 * marks the 0.x optimizer threaded through its rewrites, which four more rewrites lost; the
 * follow-up classifies references from next/'s own scope analysis before those rewrites
 * (plan: handoff/next-scope-analysis.md, with the round 5-9 cases as its acceptance set).
 */
export const IN_LIST_OVER_COLUMNS = {
  id: "in-list-over-columns",
  ruling:
    "lead 2026-11-29 (#63 round 10): keep main's common-type IN list; scope analysis follow-up",
  authority:
    "PostgreSQL transformAExprIn: contain_vars_of_level(item, 0) items compared on their own (PGlite)",
} as const;

/**
 * #87 r9 (lead's ruling 1 on the r8 review): next/ has no blank-padded (bpchar) semantics, so a
 * char(n) column beside a `$n` or an untyped literal in CASE, COALESCE or UNION keeps char(n) as
 * the common type, and the value's cast to it is refused 0A000 on every plan of the statement
 * (lower/coerce.ts `commonType`). PostgreSQL types the result bpchar and compares it without
 * trailing blanks; r8 typed it as text and answered `COALESCE(c3, 'ab ') = 'ab'` false. Beside
 * NULL alone the result is character(n) where PostgreSQL says bpchar, with the same rows, and so is
 * min, max, lag or first_value of a char(n) column (#87 r10). A typed text or varchar value after a
 * char(n) one (`COALESCE(c3, tx)`, `CASE … THEN tx ELSE c3 END`) is cast to char(n) and refused
 * the same way, since select_common_type keeps the first of two string types (#87 r12 review
 * P1-2: r13 typed it text); before it (`COALESCE(tx, c3)`) the common type is text in both. A
 * view over such a CASE is created, and reading its column is the same refusal; CREATE TABLE AS
 * of a bpchar column is refused (CTAS_TYPE_NEXT_CANNOT_CREATE).
 */
export const CHAR_BESIDE_A_VALUE_IS_REFUSED = {
  id: "char-beside-a-value-is-refused",
  ruling:
    "lead 2026-12-03 (#87 r9 ruling 1): refuse 0A000 until next/ has bpchar; never answer with text semantics",
  authority:
    "PostgreSQL datatype-character: trailing blanks of character(n) are insignificant and removed on conversion to text; observed in PGlite",
} as const;

/**
 * #87 r15 (lead's ruling 8 on the r14 review, P3-5): `CREATE TABLE t (a, b) AS …` names the
 * created columns in PostgreSQL (the list may be shorter than the query's columns). next/'s
 * front end recognizes the simple list followed immediately by AS and refuses it with 0A000
 * without checking its length, duplicates, or reserved words (PostgreSQL: 42601, 42701, 42601).
 * A list followed by storage options is not recognized and gets 42601 even if valid. Filed.
 */
export const CTAS_COLUMN_NAME_LIST = {
  id: "ctas-column-name-list",
  ruling:
    "lead 2026-12-03 (#87 r16 ruling 5): simple lists refused 0A000; validation and storage options filed",
  authority: "PostgreSQL sql-createtableas: column_name list",
} as const;

/**
 * KNOWN BUG, on main too (#87 r8 review P3; filed unowned by the lead's #87 r9 ruling 6): the
 * common type of varchar(n) beside a value, or of two bounded text types, is named `text`
 * (lower/coerce.ts `matchTypes` takes the base type) where PostgreSQL says `character varying`;
 * so is lag or first_value of a varchar(n) column (#87 r10). The values are the same.
 * CREATE TABLE AS and a view of such a column are refused (CTAS_TYPE_NEXT_CANNOT_CREATE; #87 r15
 * ruling 8). Two CHAR lengths are bpchar to PostgreSQL and refused, not named text
 * (CHAR_BESIDE_A_VALUE_IS_REFUSED; #87 r14 review P1-C).
 */
export const BOUNDED_TEXT_COMMON_TYPE_RENDERS_TEXT = {
  id: "bounded-text-common-type-renders-text",
  ruling: "known bug, on main too: filed unowned (lead 2026-12-03, #87 r9 ruling 6)",
  authority:
    "PostgreSQL select_common_type: varchar beside an unknown is varchar (character varying); observed in PGlite",
} as const;

/**
 * #87 r10 (lead's #87 r9 rulings 3 and 4): a CREATE TABLE AS column has PostgreSQL's type, the
 * type of the planned query (createas.c, after eval_const_expressions: `COALESCE(n42, NULL)` is
 * numeric(4,2); WITH NO DATA, numeric). Where next/ cannot create that type it refuses 0A000,
 * never a different type: a column PostgreSQL types as unbounded bpchar (`max(c3)`, `lag(c3)`,
 * `COALESCE(c3, NULL) WITH NO DATA`) or unbounded character varying (`lag(v3)`,
 * `COALESCE(v3, NULL) WITH NO DATA`), which next/ has no column for; and one whose planned type
 * depends on a fold next/ does not follow: a subquery's or CTE's column whose own plan keeps a
 * modifier its analysis drops (PostgreSQL may or may not flatten it: `WITH s AS MATERIALIZED` is
 * numeric, `WITH s AS` numeric(4,2)), a CASE or COALESCE over a constant expression next/ does
 * not evaluate (`WHEN 1 = 1`, `WHEN $1`), or a UNION of such a column; and a COALESCE of a `$n`
 * bound to NULL, which PostgreSQL's plan drops (`COALESCE(n42, $1)` is numeric(4,2) for NULL,
 * numeric for 1.005: next/ creates numeric and refuses the NULL at execution). A folded varchar(n)
 * column (`COALESCE(v3, NULL)`) is refused too: its rows are text, which next/ cannot write into
 * a bounded text column yet. A query, a view and WITH NO DATA are typed by the analysis, as in
 * PostgreSQL.
 *
 * #87 r14 (lead's r14 ruling 1): this is an allow-list, closed by construction
 * (lower/allow-list.ts). A CREATE TABLE AS, WITH NO DATA or view column of a numeric or string
 * type is created only for a listed form (a column, a CAST, a constant or `$n`, a function with one
 * result type, and COALESCE, CASE, NULLIF, GREATEST, LEAST, a set operation, a scalar subquery and
 * the aggregates and window functions that take their argument's type, over listed values); and
 * next/ follows a fold only of a NULL, true or false literal, a `$n`, or a value it shows the
 * planner never folds. Any other form, and any other fold (`id = 1 OR 1 = 1`, `NULLIF(1, 1)`, a
 * boolean or constant pulled up from a subquery), is this refusal (#87 r12 review P1-1).
 */
export const CTAS_TYPE_NEXT_CANNOT_CREATE = {
  id: "ctas-type-next-cannot-create",
  ruling:
    "lead 2026-12-03 (#87 r9 rulings 3-4): a CTAS column's type equals PostgreSQL's; where next/ cannot match, 0A000",
  authority:
    "PostgreSQL createas.c builds the table from the planned target list (exprTypmod after eval_const_expressions); observed in PGlite",
} as const;

export const NUMERIC_WINDOW_MAX_IS_REFUSED = {
  id: "numeric-window-max-is-refused",
  ruling:
    "lead 2026-12-03 (#87 r17 ruling 2): numeric window max is a declared 0A000, including a mixed-type merged column",
  authority:
    "PostgreSQL 18 window functions: an ordinary aggregate can be used as a window function; observed in PGlite",
} as const;

export const NOOP_CAST_AGG_WINDOW_TARGET_MATCH = {
  id: "noop-cast-agg-window-target-match",
  ruling: "#87 r19: declare the inherited refusal; do not match these targets until typed",
  authority:
    "PostgreSQL REL_18_STABLE parse_coerce.c skips a same-type cast; parse_clause.c compares analysed targets. Observed in PGlite.",
  sqlState: "42P10",
} as const;

/**
 * Main's, kept by #87 r10: PostgreSQL refuses DROP INDEX of a UNIQUE constraint's index (2BP01,
 * "cannot drop index t_v_key because constraint t_v_key on table t requires it") and drops a
 * CREATE UNIQUE INDEX's. next/ stores both as a unique index (role "unique") and cannot tell them
 * apart without a catalog field, so it drops either, with its uniqueness rule, as main does. A
 * primary key's and a foreign key's index are refused with 2BP01.
 */
export const UNIQUE_CONSTRAINT_INDEX_IS_DROPPED = {
  id: "unique-constraint-index-is-dropped",
  ruling: "#87 r10: kept from main; telling them apart needs a stored catalog field (follow-up)",
  authority:
    "PostgreSQL index_drop / dependency.c: a constraint's index is an internal dependency (2BP01); observed in PGlite",
} as const;

/**
 * #87 r12 (ruling 4): PostgreSQL creates a foreign key between columns of different types when
 * the key's equality operator takes the referencing type (bigint → int, numeric → numeric(4,2),
 * varchar(5) → varchar(3), varchar → text). next/'s catalog compares one physical type per key
 * column, so it refuses those pairs with 0A000 (lower/ddl.ts `checkForeignKeyTypes`); pairs
 * PostgreSQL refuses answer its 42804. Neither reaches the catalog's own check (XX000).
 */
export const FOREIGN_KEY_TYPE_NEXT_CANNOT_COMPARE = {
  id: "foreign-key-type-next-cannot-compare",
  ruling:
    "lead 2026-12-03 (#87 r12 ruling 4): 42804 where PostgreSQL refuses; else create it if next/ compares the pair, else a declared 0A000",
  authority:
    'PostgreSQL tablecmds.c ATAddForeignKeyConstraint (42804 "cannot be implemented" without a usable equality operator); observed in PostgreSQL 18.7',
} as const;

/**
 * #87 r12 (ruling 6): a DDL statement that waits for another connection's transaction is planned
 * again under its turn only when its first plan succeeded. One whose first plan fails (the holder
 * is adding the column it names: `ALTER TABLE t DROP COLUMN y`, `CREATE INDEX i ON t (y)`) answers
 * 42703 at once. PostgreSQL waits on the lock and then
 * succeeds. next/'s answer is still a serial order, the waiter before the holder, and loses
 * nothing; it is the same on main.
 */
export const FAILED_FIRST_PLAN_DDL_IS_SERIAL = {
  id: "failed-first-plan-ddl-is-serial",
  ruling:
    "lead 2026-12-03 (#87 r12 ruling 6): declared; the waiter's refusal is the serial order waiter-before-holder",
  authority:
    "PostgreSQL: ALTER TABLE and CREATE INDEX take their lock before resolving column names, so they wait for the holder (tablecmds.c, indexcmds.c); observed in PostgreSQL 18.7",
} as const;

/**
 * #87 r14 (lead's r14 ruling 5; r12 review P3-3; on main too): a row constructor `(a, b)` in the
 * select list of a CTE, a derived table, a later UNION member or a scalar subquery under CREATE
 * TABLE AS answers 42601 ("A row constructor is only allowed in a comparison or IN list"), the
 * shared parser's answer for a row constructor outside a comparison. PostgreSQL answers 42P16
 * ("column … has pseudo-type record") when the record reaches a created column, and creates the
 * table when it does not; the parser cannot tell the two apart. Both refuse with no table; the
 * statement's own select list answers 42P16, as in PostgreSQL.
 */
export const CTAS_NESTED_ROW_CONSTRUCTOR_IS_42601 = {
  id: "ctas-nested-row-constructor-is-42601",
  ruling: "lead 2026-12-03 (#87 r14 ruling 5): 42P16 if small, else declared; declared",
  authority:
    "PostgreSQL createas.c / heap.c CheckAttributeType: a created column of type record is 42P16; observed in PostgreSQL 18.7 (r12 review cases-record2)",
} as const;

/**
 * KNOWN BUG, on main too (filed as TRIGGER_BODY_DEPENDENCY_BLOCKS_DROP; owner L-D, later):
 * `DROP TABLE audit`, where a trigger body on another table writes `audit`, answers 2BP01 here in
 * every mode. next/ records the tables a trigger body writes as dependencies. PostgreSQL does not
 * track what a PL/pgSQL body reads or writes: it drops `audit`, and the next write that fires the
 * trigger fails inside it with 42P01.
 */
export const TRIGGER_BODY_DEPENDENCY_BLOCKS_DROP = {
  id: "trigger-body-dependency-blocks-drop",
  ruling:
    "lead 2026-12-03 (#87 r12 ruling 6): declared; filed main bug TRIGGER_BODY_DEPENDENCY_BLOCKS_DROP, L-D later",
  authority:
    "PostgreSQL: a PL/pgSQL function body records no pg_depend entries for the relations it uses (only the trigger's own table); observed in PostgreSQL 18.7",
} as const;
