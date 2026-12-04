import { parseQuery } from "../../packages/core/src/next/lower/frontend.js";
import type { Expression, SelectItem } from "../../packages/core/src/plan/model.js";
import type { AnalyticsQuery } from "../browser-perf/catalogue.ts";

type Reduction = readonly [column: string, operand: string, operation?: "avg"];

const joins = [["s", "b.f02"]] as const;
const highCardinality = ["h00", [["s", "f00"]]] as const;
const reductions: Readonly<Record<string, readonly [keys: string, values: readonly Reduction[]]>> =
  {
    scan_proj3_agg: ["", [["s", "f03"]]],
    agg_3dims_20aggs: [
      "d00, d01, d02",
      [
        ["a_f10", "f10", "avg"],
        ["a_f11", "f11", "avg"],
        ["a_f12", "f12", "avg"],
        ["a_f13", "f13", "avg"],
        ["a_f14", "f14", "avg"],
        ["s_f17", "f17"],
        ["s_f18", "f18"],
      ],
    ],
    agg_highcard_text: highCardinality,
    agg_highcard_int: ["i02", [["s", "f01"]]],
    spill_group_1m: highCardinality,
    join_star_3dims: ["a.tier AS tier_a, b.tier AS tier_b, c.label AS label_c", [["s", "e.f00"]]],
    join_fact_fact_int: ["", [["s", "b.f01"]]],
    join_fact_fact_text: ["", joins],
    spill_hash_join_text: ["", joins],
    S_q3: [
      "status",
      [
        ["revenue", "total"],
        ["avg_order", "total", "avg"],
      ],
    ],
    S_q4: ["c.customer_id, c.segment", [["revenue", "p.captured_amount"]]],
    S_q5: ["p.category", [["net_revenue", "i.quantity * i.unit_price * (1 - i.discount_pct)"]]],
    S_q7: [
      "p.category AS category, i.product_id AS product_id",
      [["revenue", "i.quantity * i.unit_price"]],
    ],
    S_q8: ["cohort_month", [["revenue", "revenue"]]],
    S_q9: ["region, segment", [["revenue", "revenue"]]],
    S_q11: ["j.name", [["tax_collected", "t.tax_amount"]]],
    S_q14: ["kind, status", [["amount", "amount"]]],
    S_q15: [
      "o.status",
      [
        ["discounts", "COALESCE(d.amount, 0)"],
        ["taxes", "COALESCE(t.amount, 0)"],
      ],
    ],
    S_fact_fact: ["o.status", [["revenue", "i.quantity * i.unit_price"]]],
  };

export interface FloatCompanion {
  readonly sql: string;
  readonly keys: readonly string[];
  readonly columns: readonly string[];
  readonly averages: readonly boolean[];
  readonly window?: true;
}

const keyNames = (keys: string) =>
  keys === "" ? [] : keys.split(", ").map((key) => key.replace(/^.*(?: AS |\.)/, ""));

const abs = (operand: string) =>
  `CASE WHEN (${operand}) < 0 THEN -(${operand}) ELSE (${operand}) END`;

function isReduction(
  select: readonly SelectItem[],
  alias: string,
  name: string,
  input: Expression | undefined,
): boolean {
  const value = select.find((item) => item.alias === alias)?.expression;
  return (
    input !== undefined &&
    value?.kind === "call" &&
    value.name === name &&
    !value.distinct &&
    !value.aggregateOrderBy &&
    value.arguments.length === 1 &&
    JSON.stringify(value.arguments[0]) === JSON.stringify(input)
  );
}

function exposesColumn(select: readonly SelectItem[], column: string): boolean {
  const expression = select.find((item) => item.alias === column)?.expression;
  return expression?.kind === "column" && expression.reference === column;
}

/** Preserve the timed query's relation and grouping; change only its select list and remove its
 * top-level sort and limit. The companion sizes the comparison bound, not the timed answer. */
export function floatCompanion({
  id,
  sql,
}: Pick<AnalyticsQuery, "id" | "sql">): FloatCompanion | undefined {
  if (id === "win_running_sum" || id === "win_moving_avg") {
    const moving = id === "win_moving_avg";
    const match = /\b(SUM|AVG)\((f\d+)\) OVER \(([^)]+)\) AS (rs|ma) FROM events_wide\) t$/.exec(
      sql,
    );
    const [, operation, operand, frame, alias] = match ?? [];
    const parsed = parseQuery(sql);
    const windowed = parsed.base.derived?.base.windowed;
    const window = windowed?.windows.find((item) => item.alias === alias);
    const input = windowed?.block.select.find(
      (item) => item.alias === window?.argumentAlias,
    )?.expression;
    const outerInput =
      alias === undefined ? undefined : ({ kind: "column", reference: alias } as const);
    if (
      !operand ||
      !frame ||
      operation !== (moving ? "AVG" : "SUM") ||
      window?.name !== operation ||
      input?.kind !== "column" ||
      input.reference !== (moving ? "f07" : "f06") ||
      !isReduction(parsed.select, moving ? "s" : "total", "SUM", outerInput) ||
      !isReduction(parsed.select, "mx", "MAX", outerInput)
    )
      throw new Error(`${id}: invalid declared float8 window`);
    return {
      keys: ["id"],
      columns: [moving ? "s" : "total", "mx"],
      averages: [moving, false],
      window: true,
      sql: `WITH frames AS (SELECT id, COUNT(${operand}) OVER w AS n, SUM(${abs(operand)}) OVER w AS s, ${operation}(${operand}) OVER w AS value FROM events_wide WINDOW w AS (${frame})) SELECT id, n, s, value, CAST(NULL AS DOUBLE PRECISION) AS mx FROM frames UNION ALL SELECT CAST(-1 AS BIGINT), COUNT(value), SUM(${abs("value")}), SUM(value), MAX(value) FROM frames ORDER BY id`,
    };
  }
  const declaration = reductions[id];
  if (declaration === undefined) return undefined;
  const [keys, values] = declaration;
  // S_q7 limits ranks inside a CTE; its declared operand belongs to the grouped query before it.
  const grouped =
    id === "S_q7" ? sql.slice(sql.indexOf("SELECT "), sql.indexOf("), ranked AS (")) : sql;
  const start = grouped.lastIndexOf("SELECT ");
  const from = grouped.indexOf(" FROM ", start);
  const order = grouped.indexOf(" ORDER BY ", from);
  const end = order < 0 ? grouped.length : order;
  let parsed: ReturnType<typeof parseQuery>;
  try {
    parsed = parseQuery(sql);
  } catch (cause) {
    throw new Error(`${id}: missing declared unordered float8 aggregate`, { cause });
  }
  // Follow the actual CTE chain rather than trusting a matching SQL fragment or alias.
  const ranked = id === "S_q7" ? parsed.base.derived : undefined;
  const rankInput = ranked?.base.windowed?.block;
  const aggregate = id === "S_q7" ? rankInput?.base.derived : parsed;
  if (
    start < 0 ||
    from < 0 ||
    values.some(([column, operand, operation]) => {
      const input = parseQuery(`SELECT ${operand} AS operand FROM events_wide`).select[0]
        ?.expression;
      return (
        !aggregate ||
        !isReduction(aggregate.select, column, operation === "avg" ? "AVG" : "SUM", input) ||
        (id === "S_q7" &&
          (!ranked ||
            !rankInput ||
            !exposesColumn(rankInput.select, column) ||
            !exposesColumn(ranked.select, column) ||
            !exposesColumn(parsed.select, column)))
      );
    })
  )
    throw new Error(`${id}: missing declared unordered float8 aggregate`);
  const projection = [
    ...(keys === "" ? [] : [keys]),
    ...values.flatMap(([, operand, operation], i) => [
      `COUNT(${operand}) AS n${i}`,
      `SUM(${abs(operand)}) AS s${i}`,
      `${operation === "avg" ? "AVG" : "SUM"}(${operand}) AS v${i}`,
    ]),
  ];
  return {
    sql: `${grouped.slice(0, start)}SELECT ${projection.join(", ")}${grouped.slice(from, end)}`,
    keys: keyNames(keys),
    columns: values.map(([column]) => column),
    averages: values.map(([, , operation]) => operation === "avg"),
  };
}

/** Maximum binary64 difference of two legal reductions. An AVG divides the accumulated error
 * by n and adds the rounding of each final division. */
export function floatBound(n: number, magnitude: number, avg = false): number {
  if (n <= 1) return 0;
  const u = 2 ** -53;
  const ku = (n - 1) * u;
  return 2 * (ku / (1 - ku) + (avg ? u : 0)) * (avg ? magnitude / n : magnitude);
}
