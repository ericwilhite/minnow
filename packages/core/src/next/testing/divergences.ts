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
 * next/ has one writer turn (#69; lead rulings 2026-11-29 and 2026-11-30). A write or DDL statement
 * that arrives while another connection's transaction holds the turn waits for it, even when
 * PostgreSQL's locks would let it run at once (none of the turn holder's locks conflicts with its
 * own: owner/locks.ts `arrivalDecision` "run"). It keeps the resolution it arrived with: a name
 * free on arrival that the holder created first is 23505, as PostgreSQL's catalog unique index
 * answers it, and a writer queued ahead that PostgreSQL would already have run is waited for
 * before a name it touches is resolved. Its answer and the data it leaves are PostgreSQL's; only
 * the moment differs (and a later statement of the same connection waits for it in turn).
 * testing/plan-stale-wait-postgres.test.ts and the plan-stale-wait generator expect it.
 */
export const SINGLE_WRITER_TURN_WAIT = {
  id: "single-writer-turn-wait",
  ruling: "lead 2026-11-30 (#69 r6): resolve names at arrival; one writer turn",
  authority:
    "PostgreSQL 18 explicit locking (Table 13.2): non-conflicting table locks are granted together; recorded traces in plan-stale-wait-postgres.json",
} as const;

/**
 * A read never waits for the writer turn: it is answered at once on the committed state, before
 * the writes queued for the turn (`SINGLE_WRITER_TURN_WAIT`) that have not been acknowledged.
 * PostgreSQL runs some of those writes at once and its read sees them: behind a write waiting for
 * a row lock, `CREATE TABLE u AS …` or `CREATE VIEW u …` runs at once there, and a `SELECT … FROM
 * u` sent after it reads u, where next/'s answers 42P01 (recorded heldcreator/…). next/'s answer
 * is the serial order "the read, then the queued writes". Only for writes not acknowledged yet: a
 * read sent after a write was acknowledged sees it, as in PostgreSQL. The plan-stale-wait
 * generator checks both sides.
 */
export const SINGLE_WRITER_READ_BEFORE_QUEUED_WRITE = {
  id: "single-writer-read-before-queued-write",
  ruling: "lead 2026-12-03 (#69 r18): declare the read beside SINGLE_WRITER_TURN_WAIT",
  authority:
    "PostgreSQL 18 READ COMMITTED (transaction-iso.html): a statement sees rows committed before it began; recorded traces heldcreator/…",
} as const;

/**
 * Such a write (`SINGLE_WRITER_TURN_WAIT`) that reads a table the turn holder changed rows of
 * reads the rows the holder committed: PostgreSQL's ran at once and read the rows committed
 * before the holder (READ COMMITTED). A copy made by `INSERT … SELECT` then differs.
 */
export const SINGLE_WRITER_READS_HOLDER_COMMIT = {
  id: "single-writer-reads-holder-commit",
  ruling: "lead 2026-11-30 (#69 r6): declare each remaining single-writer divergence",
  authority:
    "PostgreSQL 18 READ COMMITTED (transaction-iso.html): a statement sees rows committed before it began; recorded trace source-dml-other",
} as const;

/**
 * A write that waits for the writer turn runs after the turn holder ends, by name, on the catalog
 * the holder left: next/'s outcome equals the serial order "the holder, then the waiting write"
 * (lead ruling 2026-12-01). PostgreSQL runs some such writes when they arrive (no lock of the
 * holder's conflicts with theirs), on the objects they found then; where the holder later drops or
 * replaces such an object, PostgreSQL's data is the other order's: its write went to the old object
 * (a row in a table the holder then dropped, a column the holder renamed away, a trigger the holder
 * replaced, fired), next/'s to the new one. A name not visible or already taken on arrival is
 * answered at once, as in PostgreSQL; a statement that waits decides everything else on its turn,
 * its IF [NOT] EXISTS skips and its query together, on the catalog the holder left (#69 r9 review
 * P1 1: a skip kept from arrival beside a query planned after the holder matched no serial order;
 * recorded traces conditional-ctas and conditional-index, whose serial orders the review ran).
 * Replaces #69 r8's binding to the object found on arrival (`RAN_ON_A_GONE_OBJECT`), which voided
 * such a write and so lost its effects elsewhere (#69 r8 review P1 1, P1 2).
 *
 * The same for a waiting schema change whose table a writer PostgreSQL ran at once changed: it is
 * decided after the holder, on the catalog the holder left, where PostgreSQL's answers at once on
 * the catalog that writer left (recorded `fk/non-key-child-update`: behind B's `ALTER TABLE p ADD
 * COLUMN b`, C's `CREATE INDEX ix ON p (id)` creates ix once the holder, which dropped the table
 * ix, commits; PostgreSQL's C is 42P07 at once). next/ does not model that catalog at arrival
 * (RUN_AT_ONCE_CATALOG_VIEW, filed). Lead ruling 2026-12-03 (#69 r17 item 8): the recorded
 * exceptions to "no regression where main equals PostgreSQL" are closed at the 14 recorded
 * traces the #69 r17 commit lists (replace-target/…, conditional-…, independent/… and this one).
 */
export const WAITING_WRITE_RUNS_AFTER_HOLDER = {
  id: "waiting-write-runs-after-holder",
  ruling: "lead 2026-12-01 (#69 r9): a serial order, declared",
  authority:
    "Serializability (the holder, then the waiting write); recorded traces replace-target/* (PostgreSQL 18.3 ran the write first, on the old object)",
} as const;

/**
 * The one answer that is not a serial order's: a write creating a name that another writer had
 * already created, uncommitted, when it arrived (an IF NOT EXISTS CREATE too) waits for that writer
 * and is refused 23505 once it commits, as PostgreSQL's catalog unique index refuses it; the
 * serial order "that writer, then this one" would skip it, or 42P07. The data stay serial: the
 * refused write had no effect. A name free when it arrived, created by a writer ahead only later,
 * or only looked up by it (a DROP … IF EXISTS of a missing relation), is decided on its turn (#69
 * r10 review P1 2, r11 review P1). Recorded: plan-stale-wait-postgres `creator-race`,
 * `creator-race/two waiters` (COMMIT), `later-creator`, `phantom-creator/*`.
 */
export const CREATOR_RACE = {
  id: "creator-race",
  ruling: "#69 r11: PostgreSQL's answer to the catalog insertion race, kept",
  authority:
    "PostgreSQL 18.3 (recorded): CREATE TABLE IF NOT EXISTS dest behind another transaction's uncommitted CREATE TABLE dest waits, then fails 23505 on its COMMIT",
} as const;

/**
 * Two writes creating the same name that both wait on another writer's uncommitted creation of it
 * (`CREATOR_RACE`): when that writer rolls back, PostgreSQL wakes both, and one of them, either,
 * creates the name while the other, waiting on its catalog row in turn, fails 23505. next/ serves
 * the first to arrive and refuses the second 23505: one of PostgreSQL's outcomes, and the serial
 * order "the first, then the second" but for the second's 23505 (which no serial order gives; its
 * data stay serial: it had no effect). Recorded: plan-stale-wait-postgres `creator-race/two
 * waiters` (ROLLBACK; either waiter created dest across 9 runs, 5 and 4).
 */
export const WAITING_CREATOR_RACE = {
  id: "waiting-creator-race",
  ruling: "lead 2026-12-02 (#69 r11 review P2): the waiter-against-waiter race, declared",
  authority:
    "PostgreSQL 18.3 (recorded 2026-12-02): two CREATE TABLE IF NOT EXISTS dest behind another transaction's uncommitted CREATE TABLE IF NOT EXISTS dest; on its ROLLBACK one is served and the other fails 23505",
} as const;

/**
 * Writers held at the memory governor's turnstile (memory pressure: `WRITER_TURN_LIMIT` writer turns
 * ended while an admission waited) take the writer turn in arrival order when it opens, so a lock
 * waiter that arrived first is served before a write PostgreSQL ran at once; with the turnstile
 * open, #69 serves the latter first, PostgreSQL's finishing order (#69 r11 review P3). Both orders
 * are serial. Pinned: testing/plan-stale-wait-turnstile.test.ts.
 */
export const TURNSTILE_ARRIVAL_ORDER = {
  id: "turnstile-arrival-order",
  ruling: "lead 2026-12-02 (#69 r11 review P3): declared; the turnstile is #77's, unchanged in #69",
  authority:
    "Serializability (each writer served alone, in arrival order); PostgreSQL 18 runs a write whose locks do not conflict at once",
} as const;

/**
 * A prepared statement whose parameter type is an enum that was dropped and created again, however
 * alike, is refused with 0A000 ("cached plan must not change result type") where PostgreSQL 18.3
 * fails its re-analysis with the internal XX000 "cache lookup failed for type" (#69 r10 review P1
 * 1; testing/prepared-replaced-type.test.ts, recorded). No row is stored on either: the serial
 * outcome of both orders. A typed refusal stands in for PostgreSQL's internal error.
 */
export const PREPARED_PARAMETER_TYPE_REPLACED = {
  id: "prepared-parameter-type-replaced",
  ruling: "#69 r11: PostgreSQL's internal error answered with its typed re-analysis refusal",
  authority:
    "PostgreSQL 18.3 (recorded 2026-12-02): EXECUTE of PREPARE p AS INSERT … VALUES (7, $1::mood) after DROP TYPE mood; CREATE TYPE mood … fails XX000, no row",
} as const;

/**
 * An UPDATE, DELETE or MERGE arriving while the turn holder has updated or deleted rows of the same
 * table waits for the holder, as PostgreSQL's waits for a row lock the holder holds; next/ does not
 * know which rows the holder locked, so it waits even when the rows differ, and even when the
 * holder's statement changed no row at all (#69 r8 review: an UPDATE of a missing key), an
 * `INSERT … ON CONFLICT DO UPDATE` that took its insert arm among them (#69 r9 review finding 5:
 * it is counted as updating, since what it did is known only as it runs). An UPDATE counts as
 * changing a key when it assigns a key column, whatever the value: PostgreSQL's compares the values
 * (`UPDATE p SET id = 1 WHERE id = 1` takes FOR NO KEY UPDATE), so a foreign-key check of p behind
 * it, which PostgreSQL runs at once, waits (#69 r11 review; recorded `fk-check/key set to
 * itself`). It then answers after writers PostgreSQL would have run after it: where those take a
 * unique key it would have taken, or delete the parent it checks, the winner differs (a serial
 * order: the holder, then the writers in next/'s order).
 *
 * The same by table behind a waiting writer: a write that reaches rows of a table a writer waiting
 * ahead of it deletes from, or changes or locks the keys of, waits behind that writer, whatever
 * rows each names, as main's arrival order does. Where PostgreSQL's writer ahead waits for a row of
 * the holder's and the later write needs another row (a key it inserts, a parent it checks),
 * PostgreSQL runs the later write first, and the writer ahead may then fail 23505 or 23503 where
 * next/'s succeeds and the later write fails: main's answer, a serial order in arrival order (#69
 * r15 review P1 2; recorded `row-lock-queue`, `locking-read/…`, `fk-check/…`, `action keyLocks/…`,
 * `trigger keyLocks/…`). The same on the very row the writer ahead waits for, where the later
 * write needs only a lock A's does not block: a child INSERT's check beside A's FOR NO KEY UPDATE,
 * FOR SHARE or FOR KEY SHARE of the parent a waiting DELETE removes (PostgreSQL: the child is
 * stored, the DELETE fails 23503; the PGlite generator's `lock row 1 for key share` pair), and an
 * INSERT of the key a waiting DELETE frees (PostgreSQL: 23505 at once, the key still there; next/
 * serves it after the DELETE). r15 skipped this comparison on a table the holder held rows of, and with
 * the holder on another row of the table a later child INSERT, or an INSERT of a key, passed a
 * waiting DELETE it depended on: data that neither PostgreSQL nor main gives (`held/…`).
 *
 * The same by table where one reads what the other writes: a write that writes a table a writer
 * waiting ahead of it reads or writes, or reads a table that writer writes, waits behind it. PostgreSQL's
 * waiting writer scans, and runs its subqueries, on the snapshot it took on arrival, so it misses
 * the rows a write it lets run first adds; next/ keeps that by arrival order (#69 r16 review P1;
 * recorded `phantom/…`, `subquery/…`; the PGlite generator's predicate and subquery verbs). Where
 * the later write copies a row the waiting writer changes (`INSERT … SELECT`), PostgreSQL's copies
 * the committed value at once, and next/'s copies it after the waiting writer: the same data when
 * the holder commits, the waiting writer's value when it rolls back (recorded `copy/…`; the
 * generator's `copy row 1`), main's answer. A `CREATE TABLE … AS` is such a copy: one that reads
 * a table a waiting writer changes is held behind that writer, though it still counts as run for
 * the names it creates (a later statement naming them is held behind it too). Its rows are the
 * waiting writer's at both ends, where PostgreSQL's are the committed rows: the serial order of
 * arrival (holder, waiting writer, copy), where main refuses the copy (42P01; #69 r17 review P1 1,
 * recorded `heldcreator/…`; the PGlite generator's `create y from u`). The same where the later
 * write's trigger body reads that table (`EXISTS`, `IN`, a join inside a subquery): the trigger
 * runs after the waiting writer, so on ROLLBACK it sees that writer's change, main's answer, where
 * PostgreSQL's ran on the committed rows (#69 r17 review P1 2, recorded `trigbody/…`).
 */
export const ROW_LOCKS_BY_TABLE = {
  id: "row-locks-by-table",
  ruling: "lead 2026-11-30 (#69 r8): fix what changes data; declare what remains",
  authority:
    "PostgreSQL 18 row-level locks (explicit-locking.html#LOCKING-ROWS); recorded trace row-lock-queue",
} as const;

/**
 * #69b (lead 2026-11-30: answer codes and timing, fixed in a follow-up). `CREATE TABLE u (…
 * REFERENCES p)` while the turn holder created u and p uncommitted: PostgreSQL creates the relation
 * before its foreign key, so it waits on the holder's catalog row of u and answers 23505 on COMMIT
 * (42P01 on ROLLBACK); next/ resolves the foreign key's parent first and answers 42P01 at once.
 */
export const FK_CREATION_ORDER = {
  id: "fk-creation-order",
  ruling: "lead 2026-11-30 (#69 r8): #69b",
  authority:
    "PostgreSQL 18 parse_utilcmd.c (the relation, then its constraints); recorded trace fk-creation-order",
} as const;

/**
 * #69b. A plain BEGIN that arrives while a write waits for the turn holder takes the turn before
 * it (`WritePath.begin` with no statements has priority 0), so the waiting write waits for that
 * transaction too, however long it stays idle; PostgreSQL's BEGIN takes no lock, and the write
 * finishes once the holder ends. Only while that holder holds the turn: a BEGIN arriving after it
 * ended goes behind the waiting write (#69 r9 review P1 2, the turn's fairness).
 */
export const ANONYMOUS_BEGIN_PRIORITY = {
  id: "anonymous-begin-priority",
  ruling: "lead 2026-11-30 (#69 r8): #69b",
  authority:
    "PostgreSQL 18 BEGIN (sql-begin.html) takes no table lock; the #69 r7 review's turn.test.ts",
} as const;

/**
 * #69b. Waiters granted together (compatible locks, released by one holder) that create the same
 * name: PostgreSQL runs them at once and the one whose catalog row comes second waits on the first
 * and answers 23505 (42710 for a CREATE TABLE AS's row type), and which one wins is a race; next/
 * runs them in arrival order and the later one answers 42P07. The race also decides which object
 * survives, its kind and its contents (#69 r8 review: in history 26 a populated table or an index
 * named u, PostgreSQL's index in 22 of 24 fresh runs); next/'s is the first to arrive, the result
 * of running them one after the other in arrival order.
 */
export const LIVE_CONCURRENT_CREATORS = {
  id: "live-concurrent-creators",
  ruling: "lead 2026-11-30 (#69 r8): answer codes in #69b; the live oracle's race",
  authority:
    "PostgreSQL 18 index-unique-checks.html (a second inserter waits on the first); plan-stale-wait-live.json histories 0, 3 and 26",
} as const;

/**
 * #69b. Two `DROP TRIGGER … ON t` that hold AccessShare on t and both upgrade to AccessExclusive
 * deadlock in PostgreSQL, which aborts one with 40P01 (and the other drops the trigger); next/'s
 * turns serialize them and the later answers 42704.
 */
export const LIVE_LOCK_UPGRADE_DEADLOCK = {
  id: "live-lock-upgrade-deadlock",
  ruling: "lead 2026-11-30 (#69 r8): answer codes in #69b",
  authority:
    "PostgreSQL 18 explicit-locking.html#LOCKING-DEADLOCKS; plan-stale-wait-live.json histories 6 and 20",
} as const;

/**
 * #69b (lead 2026-12-01: accepted, a valid serial outcome). A prepared statement waiting for the
 * turn holder whose cached plan the holder's change invalidated. PostgreSQL releases its locks to
 * plan it again (plancache.c), so a conflicting waiter queued behind it is granted first: a DROP
 * TABLE then makes it 42P01, a DROP COLUMN changes its result type (0A000), and it writes nothing.
 * next/ keeps its place and runs it first. next/'s result equals running the two waiters one
 * after the other in arrival order (the prepared statement, then the one behind it) once the
 * holder ended: a serial order, not a lost write or a write to the wrong object (the #69 r8
 * review's serial controls: histories 5, 8, 18 and 23 equal serial PostgreSQL, answers, rows and
 * final data). PostgreSQL reaches the other order only through its plan cache's lock release.
 */
export const LIVE_PREPARED_REPLAN_ORDER = {
  id: "live-prepared-replan-order",
  ruling: "lead 2026-12-01 (#69 r8): a serial outcome, #69b",
  authority:
    "PostgreSQL 18 plancache.c (CheckCachedPlan releases the plan's locks before re-planning); plan-stale-wait-live.json histories 5, 8, 18 and 23",
} as const;

/**
 * #69b (lead 2026-12-01: accepted, a valid serial outcome). `DROP TRIGGER … ON t` locks t
 * AccessShare to find the trigger, then AccessExclusive. A write queued behind it is granted with
 * its AccessShare and runs first, firing the trigger; next/ runs the DROP first. next/'s result
 * equals running the two waiters one after the other in arrival order (the DROP TRIGGER, then the
 * write, which fires no trigger) once the holder ended: a serial order (the #69 r8 review's serial
 * control: history 7 equals serial PostgreSQL, audit 0). PostgreSQL reaches the other order only
 * through its lock upgrade.
 */
export const LIVE_LOCK_UPGRADE_ORDER = {
  id: "live-lock-upgrade-order",
  ruling: "lead 2026-12-01 (#69 r8): a serial outcome, #69b",
  authority:
    "PostgreSQL 18 objectaddress.c (get_object_address_relobject: AccessShare, then the drop's AccessExclusive); plan-stale-wait-live.json history 7",
} as const;

/**
 * A write that waits behind the turn holder's row locks (`ROW_LOCKS_BY_TABLE`) is ordered by the
 * tables its locking reads name, not by the rows PostgreSQL locks there. Each outcome is serial
 * (the #69 r12 and r13 reviews: no acknowledged write lost):
 * - A's `SELECT … FROM pv … FOR UPDATE` through a view of p locks p's rows on PostgreSQL; next/
 *   counts the view, not p, so B's key UPDATE of p runs first and C's INSERT of the new key fails
 *   23505, where PostgreSQL's B waits and fails 23505 after C is served. On main too (main runs
 *   every waiter in arrival order).
 * - A's `… FROM p JOIN q … FOR UPDATE OF q` locks q's rows only; next/ locks p's too (the parser
 *   keeps only a read's strongest lock, not its `OF` targets), so B's key UPDATE of p waits behind
 *   A, where PostgreSQL's runs at once. C's INSERT of key 2 waits behind B (`ROW_LOCKS_BY_TABLE`),
 *   so the answers and data are PostgreSQL's (plan-stale-wait-postgres.json `row-lock/FOR UPDATE OF
 *   another table`; r15 let C go first, and p kept row 1).
 * - A parent DELETE's check or cascade, and a waiter's own trigger or action write, compared with
 *   A's row locks by table (#69 r13 review P2; owner/locks.ts `arrivalDecision`): it waits for A
 *   when A holds another row of that table too, where PostgreSQL's runs at once. A write arriving
 *   after it that reaches the rows it changes first (a child INSERT under the parent it deletes,
 *   an INSERT of the key it frees or its trigger takes) waits behind it, in arrival order, so the
 *   data are PostgreSQL's when A holds another row (#69 r14 review P2; plan-stale-wait-postgres.json
 *   `fired/…`, `held/…`). Residues where A holds the very row B's trigger or cascade reaches, each
 *   a serial order, main's answer, no acknowledged write lost:
 *   - a key a queued trigger or action takes or frees: when A holds the row B's trigger changes
 *     the key of, PostgreSQL's C inserts that key first, unblocked, and B's trigger write fails
 *     23505; next/ keeps C behind B, which takes the key, and C fails 23505 (`fired/trigger key,
 *     same row`). When A holds the row B's cascade deletes, or the row whose unique value B's
 *     trigger moves, PostgreSQL's C inserts the key B is about to free first and fails 23505;
 *     next/'s C waits behind B, which frees it, and is served (#69 r15 review P3; `frees/…`).
 *   - next/ does not know the order of a fired write's actions: B's `ON DELETE CASCADE` blocked on
 *     c1's row A holds has not reached c2 on PostgreSQL, which moves c2(8) to another parent at
 *     once; next/'s move waits behind B, whose cascade deletes c2(8) first, and updates no row
 *     (#69 r15 review P3; `order/…, c1's foreign key first`).
 * Ruled per item by the lead for #69 r13, r14, r15 and r16 (exact row locks: ROW_LOCK_PRECISION).
 */
export const ROW_LOCK_SOURCES = {
  id: "row-lock-sources",
  ruling:
    "lead 2026-12-02 (#69 r12 review P3 5; r13 review P2): the view's rows on main, FOR UPDATE OF #69's; declared",
  authority:
    "PostgreSQL 18 row-level locks (explicit-locking.html#LOCKING-ROWS, SELECT's FOR UPDATE OF); the #69 r12 review's probes; plan-stale-wait-postgres.json row-lock/FOR UPDATE OF another table",
} as const;

/**
 * A row-lock deadlock between the turn holder and a waiting write: B waits for a row A holds (its
 * trigger's UPDATE, or its parent DELETE's foreign-key check, of a row A locked), and A then
 * writes a row B holds (the key B inserted, or the parent row B deleted). PostgreSQL's deadlock
 * detector aborts one of them with 40P01, which one "difficult to predict" (explicit-locking.html
 * #LOCKING-DEADLOCKS): each waiting backend checks for a deadlock once it has waited
 * deadlock_timeout (1 s by default, runtime-config-locks.html), and the one whose check finds the
 * cycle aborts itself. When A's write comes at once, B's check runs first and B is aborted; when it
 * comes more than deadlock_timeout after B began waiting, B's check has already found nothing, A's
 * runs and A is aborted, and B is served (`deadlock/…, A waits 1.5 s`). next/'s waiting write holds
 * no row while it waits for the turn, so A goes on, and B runs after A ends, on what A left: B's
 * answer and the final data are those of the serial order A, then B (23505 for the key A took, or
 * a DELETE of the parent A moved that finds none). Nothing waits forever, and no acknowledged write
 * is lost (#69 r14 and r15 review P3; plan-stale-wait-postgres.json `deadlock/…`). On main the
 * same.
 */
export const ROW_LOCK_DEADLOCK_SERIAL = {
  id: "row-lock-deadlock-serial",
  ruling:
    "lead 2026-12-03 (#69 r15 (6), r16 (5)): declared in #69; ROW_LOCK_DEADLOCK_NOT_40P01 filed",
  authority:
    "PostgreSQL 18 deadlock detection (explicit-locking.html#LOCKING-DEADLOCKS; runtime-config-locks.html deadlock_timeout); plan-stale-wait-postgres.json deadlock/…",
} as const;

/**
 * A write PostgreSQL runs at once that names a type (or a sequence, by `nextval`'s string) an
 * earlier writer PostgreSQL also ran at once created: PostgreSQL analyses it after that writer, and
 * serves it; next/'s arrival plan has not got the type, and its error (42704) is answered at once.
 * A write that waits for A's row locks behind such a writer is planned on its turn instead (#69 r12
 * review P2, owner/locks.ts `UNNAMED_CHANGE`); one PostgreSQL runs at once is not (#69 r12 review
 * P3 5: the same on 34b8c279). Ruled per item by the lead for #69 r13.
 */
export const RAN_AT_ONCE_TYPE = {
  id: "ran-at-once-type",
  ruling: "lead 2026-12-02 (#69 r12 review P3 5): declared; ruled per item",
  authority:
    "PostgreSQL 18 parse analysis (transformStmt) after the lock wait; the #69 r12 review's probe analysed/control",
} as const;
