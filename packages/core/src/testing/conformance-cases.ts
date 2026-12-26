/**
 * The generated SQL conformance corpus: every template of conformance-source.ts over a seed, and
 * the crossings of each feature's axes (a second DISTINCT aggregate in one select, a window over
 * a grouped block or inside an expression, an ON clause with more than its equality). The
 * crossings do not vary with the seed.
 * next/testing/sql-conformance-pglite.test.ts runs the corpus in PostgreSQL and in the engine.
 */
import type { QueryParameter } from "../engine/query.js";
import { type Case, templates } from "./conformance-source.js";
import { mulberry32 } from "./seeds.js";

const aggregates = ["COUNT", "SUM", "AVG", "MIN", "MAX"] as const;
const groupings = [
  { keys: "", select: "", by: "" },
  { keys: "region", select: "region, ", by: " GROUP BY region" },
  { keys: "region, label", select: "region, label, ", by: " GROUP BY region, label" },
];

/** Every aggregate, DISTINCT and not, in every position a select list can put one. */
function distinctCases(): Case[] {
  const cases: Case[] = [];
  for (const aggregate of aggregates) {
    for (const grouping of groupings) {
      const plain = `${aggregate}(amount)`;
      const distinct = `${aggregate}(DISTINCT amount)`;
      // Beside its own plain form, beside a second DISTINCT over another column, and beside
      // COUNT(*) — the shapes the old one-DISTINCT-per-select rule made impossible.
      cases.push({
        sql: `SELECT ${grouping.select}${distinct} AS d, ${plain} AS p, COUNT(DISTINCT label) AS labels, COUNT(*) AS n FROM data${grouping.by}`,
        ordered: false,
      });
      // Inside an expression rather than as the whole select item.
      cases.push({
        sql: `SELECT ${grouping.select}${distinct} + COUNT(DISTINCT label) AS combined, ${plain} - ${distinct} AS gap FROM data${grouping.by}`,
        ordered: false,
      });
      if (grouping.by !== "") {
        cases.push({
          sql: `SELECT ${grouping.select}${distinct} AS d FROM data${grouping.by} HAVING ${distinct} > 1 AND COUNT(*) > 2`,
          ordered: false,
        });
      }
    }
  }
  return cases;
}

/**
 * Every window function over grouped and ungrouped input, as the whole select item and inside an
 * expression. Each ORDER BY inside OVER(...) ends in a unique, non-null tiebreak: without one the
 * rank handed to tied rows is the engine's own business and a diff would mean nothing.
 */
function windowCases(): Case[] {
  const ranks = ["ROW_NUMBER()", "RANK()", "DENSE_RANK()", "PERCENT_RANK()", "CUME_DIST()"];
  const cases: Case[] = [];
  for (const rank of ranks) {
    cases.push({
      sql: `SELECT id, ${rank} OVER (ORDER BY amount, id) AS r FROM data`,
      ordered: false,
    });
    cases.push({
      sql: `SELECT region, SUM(amount) AS total, ${rank} OVER (ORDER BY SUM(amount), region) AS r FROM data WHERE region IS NOT NULL GROUP BY region`,
      ordered: false,
    });
  }
  for (const aggregate of aggregates) {
    cases.push({
      sql: `SELECT id, ${aggregate}(amount) OVER (PARTITION BY region ORDER BY amount, id) AS w FROM data`,
      ordered: false,
    });
    cases.push({
      sql: `SELECT region, ${aggregate}(amount) AS agg, ${aggregate}(${aggregate}(amount)) OVER (PARTITION BY region) AS nested FROM data WHERE region IS NOT NULL GROUP BY region, label`,
      ordered: false,
    });
  }
  // Windows inside expressions: arithmetic around one, two of them combined, one inside a CASE.
  cases.push(
    {
      sql: `SELECT id, amount - LAG(amount) OVER (ORDER BY amount, id) AS change FROM data`,
      ordered: false,
    },
    {
      sql: `SELECT id, ROW_NUMBER() OVER (ORDER BY amount, id) + LEAD(id, 1, 0) OVER (ORDER BY amount, id) AS mixed FROM data`,
      ordered: false,
    },
    {
      sql: `SELECT id, CASE WHEN ROW_NUMBER() OVER (ORDER BY amount, id) > 75 THEN 'late' ELSE 'early' END AS half FROM data`,
      ordered: false,
    },
    {
      sql: `SELECT id, 100.0 * amount / SUM(amount) OVER () AS share FROM data`,
      ordered: false,
    },
    {
      sql: `SELECT region, SUM(amount) AS total, 100.0 * SUM(amount) / SUM(SUM(amount)) OVER () AS pct FROM data WHERE region IS NOT NULL GROUP BY region`,
      ordered: false,
    },
  );
  return cases;
}

/** Both join kinds against every shape an ON clause takes, since only one of them keeps a key. */
function joinCases(): Case[] {
  const conditions = [
    "d.region = m.region",
    "d.region = m.region AND m.rank > 1",
    "d.region = m.region AND d.amount > 4",
    "d.region = m.region AND m.rank > 1 AND d.amount > 4",
    "d.region = m.region AND m.label > d.label",
    "m.region = d.region AND m.rank = d.id % 4",
    "d.amount > m.rank",
  ];
  return ["JOIN", "LEFT JOIN"].flatMap((kind) =>
    conditions.map((on) => ({
      sql: `SELECT d.id AS id, m.label AS place FROM data d ${kind} dims m ON ${on} WHERE d.id <= 60 ORDER BY d.id, place`,
      ordered: true,
    })),
  );
}

/**
 * ORDER BY a qualified column the select list does not carry, while another source's column is
 * output under the same bare name. A qualified name is always an input column in PostgreSQL —
 * output names cannot be qualified — so `ORDER BY d.label` under `SELECT m.label` sorts by
 * data's label, and under USING `d.region` is data's own column, not the merged `region`
 * (COALESCE under FULL JOIN, dims' column under RIGHT JOIN). Crossed: every join kind × ON and
 * USING × which source's column sorts × direction, and a window over the block (whose desugar
 * resolves ORDER BY again), plus the single-table and derived-table forms. The `d.id, m.rank`
 * tail makes the order total: one side's key is non-NULL on every joined row.
 */
function qualifiedOrderCases(): Case[] {
  const shapes = [
    { on: "ON m.region = d.region", select: "m.label, d.id, m.rank", key: "d.label" },
    { on: "ON m.region = d.region", select: "d.label, d.id, m.rank", key: "m.label" },
    { on: "ON m.region = d.region", select: "m.region, d.id, m.rank", key: "d.region" },
    { on: "USING (region)", select: "region, d.id, m.rank", key: "d.region" },
    { on: "USING (region)", select: "region, d.id, m.rank", key: "m.region" },
    { on: "USING (region)", select: "m.label, d.id, m.rank", key: "d.label" },
  ];
  const directions = ["NULLS FIRST", "DESC NULLS LAST"];
  const cases: Case[] = [];
  for (const kind of ["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"])
    for (const { on, select, key } of shapes) {
      const shape = `${kind} ${on.startsWith("USING") ? "USING" : "ON"}`;
      for (const direction of directions)
        cases.push({
          sql: `SELECT ${select} FROM data d ${kind} dims m ${on} ORDER BY ${key} ${direction}, d.id NULLS FIRST, m.rank NULLS FIRST`,
          ordered: true,
          reach: [shape],
        });
      // FULL JOIN under a window is refused (it is only supported as the block's sole source).
      if (kind !== "FULL JOIN")
        cases.push({
          sql: `SELECT ${select}, COUNT(*) OVER () AS n FROM data d ${kind} dims m ${on} ORDER BY ${key} NULLS FIRST, d.id NULLS FIRST, m.rank NULLS FIRST`,
          ordered: true,
          reach: [`${shape} window`],
        });
    }
  cases.push(
    {
      sql: `SELECT label AS region, id FROM data d ORDER BY d.region NULLS FIRST, d.id`,
      ordered: true,
      reach: ["single table"],
    },
    {
      sql: `SELECT d.label AS region, d.id FROM data d ORDER BY d.region DESC NULLS LAST, d.id`,
      ordered: true,
      reach: ["single table"],
    },
    {
      sql: `SELECT s.label, m.rank FROM (SELECT id, region, label FROM data) s FULL JOIN dims m ON m.region = s.region ORDER BY m.label NULLS FIRST, s.id NULLS FIRST, m.rank`,
      ordered: true,
      reach: ["derived FULL JOIN"],
    },
  );
  return cases;
}

/**
 * A correlated scalar subquery over an aggregate without GROUP BY yields one row per outer row,
 * so its LIMIT and OFFSET apply to that row: LIMIT n ≥ 1 keeps it, LIMIT 0 or any OFFSET leaves
 * the subquery empty and its value NULL — COUNT included (PostgreSQL). Crossed: aggregate ×
 * LIMIT / OFFSET × equality or non-equality correlation in the select list, and the bounds that
 * empty the subquery in WHERE.
 */
function correlatedAggregateLimitCases(): Case[] {
  const aggregates = [
    "MAX(d.amount)",
    "MIN(d.amount)",
    "SUM(d.amount)",
    "COUNT(*)",
    "COUNT(DISTINCT d.label)",
    "MAX(d.id) - MIN(d.id)",
  ];
  const bounds = [
    "LIMIT 1",
    "LIMIT 0",
    "LIMIT 1 OFFSET 1",
    "OFFSET 0",
    "OFFSET 1",
    "ORDER BY 1 DESC LIMIT 1",
  ];
  const correlations = ["d.region = m.region", "d.id < m.rank * 20"];
  const cases: Case[] = [];
  for (const aggregate of aggregates)
    for (const bound of bounds)
      for (const where of correlations) {
        const subquery = `(SELECT ${aggregate} FROM data d WHERE ${where} ${bound})`;
        const correlation =
          where === correlations[0] ? "equality correlation" : "range correlation";
        cases.push({
          sql: `SELECT m.region, ${subquery} AS x FROM dims m ORDER BY m.region`,
          ordered: true,
          reach: [`bound ${bound}`, correlation, "select list"],
        });
        if (where === correlations[0] && ["LIMIT 1", "LIMIT 0", "OFFSET 1"].includes(bound))
          cases.push({
            sql: `SELECT m.region FROM dims m WHERE ${subquery} > 1 ORDER BY m.region`,
            ordered: true,
            reach: [`bound ${bound}`, correlation, "where"],
          });
      }
  return cases;
}

/**
 * An expression over the aggregates of a correlated subquery without GROUP BY. An outer row with
 * no inner rows ("central" has none) reads the aggregates as NULL of their own types and COUNT as
 * the bigint 0, so the expression picks the operators it picks over rows (PostgreSQL). Crossed:
 * expression × where the subquery stands.
 */
function correlatedAggregateExpressionCases(): Case[] {
  const expressions: ReadonlyArray<readonly [reach: string, sql: string]> = [
    ["integer operands", "MAX(d.id) - MIN(d.id)"],
    ["integer operands", "-MAX(d.id)"],
    ["integer operands", "MOD(MAX(d.id), MIN(d.id))"],
    ["float operands", "MAX(d.amount) * MIN(d.amount)"],
    ["float operands", "COALESCE(SUM(d.amount), 3) / 2"],
    ["numeric operands", "COALESCE(AVG(d.id), 1) / 2"],
    ["bigint operands", "COUNT(*) + 2147483647 + 1"],
    ["bigint operands", "(MAX(d.id) - MIN(d.id)) * COUNT(*)"],
    ["temporal operands", "MAX(d.noted) - MIN(d.noted)"],
    ["temporal operands", "MAX(d.noted) + INTERVAL '1 day'"],
    ["overloaded function", "TO_CHAR(MAX(d.noted), 'YYYY-MM')"],
    ["overloaded function", "DATE_TRUNC('month', MAX(d.noted))"],
    ["overloaded function", "ROUND(AVG(d.id) - MIN(d.id), 1)"],
    ["common type", "COALESCE(MAX(d.id), MIN(d.id))"],
    ["common type", "GREATEST(MAX(d.noted), MIN(d.noted))"],
    ["common type", "NULLIF(MAX(d.id), MIN(d.id))"],
    ["common type", "CASE WHEN MAX(d.id) IS NULL THEN 0 ELSE MAX(d.id) - MIN(d.id) END"],
    ["outer column", "MAX(d.id) - MIN(d.id) + m.rank"],
  ];
  const places: ReadonlyArray<readonly [reach: string, sql: (expression: string) => string]> = [
    [
      "select list",
      (e) =>
        `SELECT m.region, (SELECT ${e} FROM data d WHERE d.region = m.region) AS x FROM dims m ORDER BY m.region`,
    ],
    [
      "range correlation",
      (e) =>
        `SELECT m.region, (SELECT ${e} FROM data d WHERE d.id < m.rank * 20 - 20) AS x FROM dims m ORDER BY m.region`,
    ],
    [
      "bounded",
      (e) =>
        `SELECT m.region, (SELECT ${e} FROM data d WHERE d.region = m.region LIMIT 1) AS x FROM dims m ORDER BY m.region`,
    ],
    [
      "where",
      (e) =>
        `SELECT m.region FROM dims m WHERE (SELECT ${e} FROM data d WHERE d.region = m.region) IS NOT NULL ORDER BY m.region`,
    ],
    [
      "lateral",
      (e) =>
        `SELECT m.region, s.x, s.one FROM dims m, LATERAL (SELECT ${e} AS x, 1 AS one FROM data d WHERE d.region = m.region) s ORDER BY m.region`,
    ],
  ];
  return expressions.flatMap(([operands, expression]) =>
    places.map(([place, sql]) => ({
      sql: sql(expression),
      ordered: true,
      reach: [operands, place],
    })),
  );
}

/**
 * EXISTS over a correlated aggregate without GROUP BY: the subquery yields one row whatever it
 * reads, so EXISTS is TRUE unless LIMIT 0 or an OFFSET empties it (PostgreSQL). Crossed:
 * aggregate × bound × EXISTS in WHERE, NOT EXISTS with a non-equality correlation, and EXISTS
 * as a selected value.
 */
function existsAggregateCases(): Case[] {
  const cases: Case[] = [];
  for (const aggregate of ["COUNT(*)", "MAX(d.amount)"])
    for (const bound of ["", "LIMIT 0", "OFFSET 1"]) {
      const over = (where: string) => `(SELECT ${aggregate} FROM data d WHERE ${where} ${bound})`;
      const tags = [`exists ${aggregate}`, `exists ${bound === "" ? "unbounded" : bound}`];
      cases.push(
        {
          sql: `SELECT m.region FROM dims m WHERE EXISTS ${over("d.region = m.region")} ORDER BY m.region`,
          ordered: true,
          reach: [...tags, "where exists"],
        },
        {
          sql: `SELECT m.region FROM dims m WHERE NOT EXISTS ${over("d.id < m.rank * 20")} ORDER BY m.region`,
          ordered: true,
          reach: [...tags, "where not exists"],
        },
        {
          sql: `SELECT m.region, EXISTS ${over("d.region = m.region")} AS e FROM dims m ORDER BY m.region`,
          ordered: true,
          reach: [...tags, "selected exists"],
        },
      );
    }
  return cases;
}

/** Datetime literals and calendar arithmetic, which only PostgreSQL spells the same way. */
function datetimeCases(): Case[] {
  const cases: Case[] = [
    { sql: `SELECT id FROM data WHERE joined >= DATE '2026-01-01' ORDER BY id`, ordered: true },
    {
      sql: `SELECT id FROM data WHERE joined >= TIMESTAMP '2026-01-02 03:04:05' ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE joined BETWEEN TIMESTAMP '2025-12-01' AND TIMESTAMP '2026-02-01 12:00:00' ORDER BY id`,
      ordered: true,
    },
  ];
  for (const interval of ["1 month", "3 months", "1 year", "2 days", "36 hours", "90 minutes"]) {
    cases.push({
      sql: `SELECT id, joined + INTERVAL '${interval}' AS later, joined - INTERVAL '${interval}' AS earlier FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ordered: true,
    });
  }
  // Month arithmetic has to clamp: 31 January plus a month is the end of February, not March 3.
  cases.push({
    sql: `SELECT TIMESTAMP '2026-01-31' + INTERVAL '1 month' AS clamped, TIMESTAMP '2024-02-29' + INTERVAL '1 year' AS leap FROM data LIMIT 1`,
    ordered: false,
  });
  // A zoneless string cast to TIMESTAMP is UTC, like the literal; `new Date("2026-01-02 03:04:05")`
  // would read the host's zone and answer differently on two machines.
  cases.push({
    sql: `SELECT CAST('2026-01-02 03:04:05' AS TIMESTAMP) AS spaced, CAST('2026-01-02' AS TIMESTAMP) AS midnight, CAST('2026-01-02T03:04:05.250Z' AS TIMESTAMP) AS iso FROM data LIMIT 1`,
    ordered: false,
  });
  // CURRENT_TIMESTAMP resolves once per statement, including when the ORDER BY hides a column
  // the select list does not carry: that desugar wraps the block, and the executor runs the
  // inner one. Every fixture date is in the past, so the answer is the fixture ordered by id.
  cases.push({
    sql: `SELECT id, region FROM data WHERE joined < CURRENT_TIMESTAMP ORDER BY amount, id`,
    ordered: true,
  });
  return cases;
}

/** A CTE naming its own columns, including the recursive form where the step reads them back. */
function cteCases(): Case[] {
  return [
    {
      sql: `WITH totals(place, total) AS (SELECT region, SUM(amount) FROM data GROUP BY region) SELECT place, total FROM totals`,
      ordered: false,
    },
    {
      sql: `WITH RECURSIVE counter(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM counter WHERE n < 10) SELECT n FROM counter ORDER BY n`,
      ordered: true,
    },
    {
      sql: `WITH ranked(id, place, position) AS (SELECT id, region, ROW_NUMBER() OVER (ORDER BY amount, id) FROM data) SELECT position, place FROM ranked WHERE position <= 10 ORDER BY position`,
      ordered: true,
    },
  ];
}

/**
 * Crosses every spelling of a derived block's row window with every outer shape that reads the
 * block. An outer filter is pushed inside a plain derived table or CTE, which is wrong below a
 * window, however the window is spelled.
 */
function derivedWindowCases(): Case[] {
  const windows: ReadonlyArray<{ sql: string; params: QueryParameter[] }> = [
    { sql: "LIMIT 6", params: [] },
    { sql: "LIMIT ?", params: [6] },
    { sql: "LIMIT ? OFFSET ?", params: [6, 3] },
    { sql: "OFFSET 4", params: [] },
    { sql: "OFFSET 4 ROWS", params: [] },
    { sql: "OFFSET ?", params: [4] },
    { sql: "FETCH FIRST ? ROWS ONLY", params: [5] },
  ];
  const outers: ReadonlyArray<{
    sql: (source: string) => string;
    params: QueryParameter[];
    ordered: boolean;
  }> = [
    {
      sql: (source) => `SELECT d.id FROM ${source} WHERE d.region = 'west'`,
      params: [],
      ordered: false,
    },
    {
      sql: (source) =>
        `SELECT d.id, o.label FROM ${source} JOIN data o ON o.id = d.id WHERE d.region = 'west'`,
      params: [],
      ordered: false,
    },
    {
      sql: (source) =>
        `SELECT d.id FROM ${source} WHERE d.region = 'west' ORDER BY d.id DESC LIMIT 2`,
      params: [],
      ordered: true,
    },
    // The outer window itself: a literal LIMIT over a placeholder OFFSET must not merge inward.
    {
      sql: (source) => `SELECT d.id FROM ${source} ORDER BY d.id LIMIT 2 OFFSET ?`,
      params: [1],
      ordered: true,
    },
  ];
  const cases: Case[] = [];
  for (const window of windows) {
    const block = `SELECT id, region FROM data ORDER BY id ${window.sql}`;
    const sources = [
      { prefix: "", source: `(${block}) d` },
      { prefix: `WITH d AS (${block}) `, source: "d" },
    ];
    for (const { prefix, source } of sources) {
      for (const outer of outers) {
        const params = [...window.params, ...outer.params];
        cases.push({
          sql: `${prefix}${outer.sql(source)}`,
          ordered: outer.ordered,
          ...(params.length === 0 ? {} : { params }),
        });
      }
    }
  }
  return cases;
}

/**
 * Crosses both wildcard spellings with bare, qualified, and quoted ORDER BY references. These
 * features are independently valid, but expansion used to erase the qualifier from `d.*` before
 * ORDER BY resolution. Keeping the crossing generated prevents either feature's isolated example
 * from claiming support while their ordinary composition is broken.
 */
function wildcardOrderCases(): Case[] {
  const projections = [
    { select: "*", from: "data", qualifiedOrder: "data.id" },
    { select: "data.*", from: "data", qualifiedOrder: "data.id" },
    { select: '"data".*', from: '"data"', qualifiedOrder: '"data"."id"' },
    { select: "d.*", from: "data d", qualifiedOrder: "d.id" },
    { select: '"d".*', from: 'data AS "d"', qualifiedOrder: '"d"."id"' },
  ] as const;
  return projections.flatMap(({ select, from, qualifiedOrder }) =>
    ["id", qualifiedOrder].map((order) => ({
      sql: `SELECT ${select} FROM ${from} ORDER BY ${order} DESC LIMIT 17`,
      ordered: true,
    })),
  );
}

/**
 * Crosses wildcard width with every lowering that consumes a concrete select shape. These were
 * once separate late executor special cases, so each feature worked alone while ordinary
 * compositions failed or produced an internally misaligned result.
 */
function wildcardShapeCases(): Case[] {
  return [
    {
      sql: `SELECT * FROM data ORDER BY amount * 2 DESC, id LIMIT 19`,
      ordered: true,
    },
    {
      sql: `SELECT data.* FROM data ORDER BY data.amount * 2 DESC, data.id LIMIT 19`,
      ordered: true,
    },
    { sql: `SELECT data.* FROM data ORDER BY 3 DESC, 1 LIMIT 19`, ordered: true },
    {
      sql: `SELECT DISTINCT data.* FROM data ORDER BY data.id DESC LIMIT 19`,
      ordered: true,
    },
    {
      sql: `SELECT data.*, ROW_NUMBER() OVER (ORDER BY amount, id) AS position FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT data.*, COUNT(*) OVER () AS total_rows FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT d.* FROM data d WHERE id <= 40 UNION SELECT e.* FROM data e WHERE id >= 120 ORDER BY 1`,
      ordered: true,
    },
    {
      sql: `SELECT d.* FROM data d WHERE id <= 20 UNION ALL SELECT e.* FROM data e WHERE id >= 140 ORDER BY 1`,
      ordered: true,
    },
    {
      sql: `SELECT d.* FROM data d WHERE id <= 80 INTERSECT SELECT e.* FROM data e WHERE id >= 60 ORDER BY 1`,
      ordered: true,
    },
    {
      sql: `SELECT d.* FROM data d WHERE id <= 80 EXCEPT SELECT e.* FROM data e WHERE id <= 20 ORDER BY 1`,
      ordered: true,
    },
    // Ordinals name the compound's output columns, which are its first leaf query's, also when
    // the first member is a nested compound.
    {
      sql: `SELECT d.id, d.region FROM data d WHERE id <= 80 INTERSECT SELECT e.id, e.region FROM data e WHERE id >= 60 UNION SELECT f.id, f.region FROM data f WHERE id >= 150 ORDER BY 2 DESC, 1`,
      ordered: true,
    },
    {
      sql: `(SELECT id, region FROM data WHERE id <= 40 UNION SELECT id, region FROM data WHERE id >= 150) EXCEPT SELECT id, region FROM data WHERE id % 3 = 0 ORDER BY 1 DESC LIMIT 25`,
      ordered: true,
    },
    {
      sql: `WITH copied(ident, place, total, enabled, joined_at, title, noted_at) AS (SELECT * FROM data) SELECT ident, title FROM copied ORDER BY ident LIMIT 19`,
      ordered: true,
    },
    {
      sql: `SELECT copied.ident, copied.title FROM (SELECT * FROM data) AS copied(ident, place, total, enabled, joined_at, title, noted_at) ORDER BY copied.ident LIMIT 19`,
      ordered: true,
    },
  ];
}

/**
 * A trailing ORDER BY, LIMIT, or OFFSET belongs to the whole set operation and names the first
 * member's output columns. The parser used to let the last member swallow the tail and resolve
 * it against its own select list, so an alias only the first member declared, a third member,
 * or an aggregate member all failed, and the two-member same-name case hid the whole class.
 */
function setOperationCases(): Case[] {
  return [
    { sql: `SELECT 1 AS a UNION SELECT 2 ORDER BY a DESC`, ordered: true },
    {
      sql: `SELECT id AS key FROM data WHERE id < 3 UNION SELECT id FROM data WHERE id < 5 ORDER BY key`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id < 3 UNION SELECT id FROM data WHERE id < 5 UNION SELECT 9 ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id < 3 UNION ALL SELECT id FROM data WHERE id < 5 UNION ALL SELECT 9 ORDER BY id DESC LIMIT 4`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id < 5 INTERSECT SELECT id FROM data WHERE id > 2 UNION SELECT 100 ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id < 5 EXCEPT SELECT id FROM data WHERE id = 2 EXCEPT SELECT 1 ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id < 6 INTERSECT SELECT id FROM data WHERE id > 2 ORDER BY id DESC`,
      ordered: true,
    },
    {
      sql: `SELECT COUNT(*) AS n FROM data UNION ALL SELECT COUNT(*) FROM dims ORDER BY n`,
      ordered: true,
    },
    {
      sql: `SELECT region, COUNT(*) AS n FROM data GROUP BY region UNION ALL SELECT region, COUNT(*) FROM dims GROUP BY region ORDER BY region NULLS LAST, n`,
      ordered: true,
    },
    {
      sql: `SELECT id, 'data' AS kind FROM data WHERE id < 3 UNION ALL SELECT rank, 'dim' FROM dims ORDER BY kind, id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id < 3 UNION SELECT id FROM data WHERE id < 5 ORDER BY id LIMIT 2 OFFSET 1`,
      ordered: true,
    },
    { sql: `VALUES (2), (1), (3) ORDER BY 1 DESC`, ordered: true },
    {
      sql: `SELECT id FROM data WHERE id < 3 UNION ALL VALUES (7), (8) ORDER BY 1 DESC`,
      ordered: true,
    },
  ];
}

/**
 * Untyped string constants beside typed columns read in the column's type, as PostgreSQL types
 * an unknown-typed literal by its context.
 */
function coercionCases(): Case[] {
  return [
    { sql: `SELECT id FROM data WHERE joined >= '2026-01-01' ORDER BY id`, ordered: true },
    {
      sql: `SELECT id FROM data WHERE joined = '2026-01-02T03:04:05.000Z' ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE joined BETWEEN '2025-12-01' AND '2026-02-01 12:00:00' ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE joined IN ('2026-01-02T03:04:05.000Z', '2025-12-30T00:00:00.000Z') ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE joined > ? ORDER BY id`,
      params: ["2026-02-01"],
      ordered: true,
    },
    // The untyped-constant reading also applies beside a datetime that is not a column: an
    // aggregate, a scalar subquery, the statement clock, or a COALESCE fallback.
    {
      sql: `SELECT region, COUNT(*) AS n FROM data GROUP BY region HAVING MAX(joined) > '2026-01-01' ORDER BY region NULLS LAST`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE joined IS NOT NULL AND (SELECT MAX(joined) FROM data) > '2026-01-01' ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, MAX(joined) > '2026-01-01' AS recent FROM data GROUP BY id ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, CURRENT_DATE >= '2020-01-01' AS later FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE COALESCE(joined, '2000-01-01') < '2026-01-01' ORDER BY id`,
      ordered: true,
    },
    { sql: `SELECT id FROM data WHERE amount = '10' ORDER BY id`, ordered: true },
    { sql: `SELECT id FROM data WHERE amount > '90.5' ORDER BY id`, ordered: true },
    { sql: `SELECT id FROM data WHERE id IN ('1', '2', '3') ORDER BY id`, ordered: true },
    { sql: `SELECT id FROM data WHERE amount >= ? ORDER BY id`, params: ["95"], ordered: true },
    { sql: `SELECT id FROM data WHERE active = 't' ORDER BY id`, ordered: true },
    {
      sql: `SELECT id FROM data WHERE CAST(joined AS DATE) >= '2026-01-02' ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, amount::INTEGER AS whole, -amount::INTEGER * 2 AS scaled, 'r-' || id || '/' || amount AS tag FROM data ORDER BY id`,
      ordered: true,
    },
  ];
}

/** The table-driven PostgreSQL functions and operators. */
function functionCases(): Case[] {
  const cases: Case[] = [
    {
      // date(x) is the DATE cast spelled as a function; POW is POWER's other spelling.
      sql: `SELECT id, CAST(DATE(joined) AS TEXT) AS day, POW(2, id) AS doubled, POWER(id, 2) AS squared FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, CONCAT(region, '-', label, '-', amount) AS tag, CONCAT_WS('/', region, label) AS joined, LEFT(label, 2) AS l2, RIGHT(label, -2) AS rn2, REVERSE(label) AS rev, INITCAP(label || ' ' || label) AS cap, SPLIT_PART(label, 'l', 1) AS part, STRPOS(label, 'l') AS at, STARTS_WITH(label, 'a') AS starts, TRANSLATE(label, 'ao', 'AO') AS tr, ASCII(label) AS code, BTRIM(label, 'a') AS trimmed FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, MD5(label) AS digest, FORMAT('%s:%s', label, amount) AS formatted, REGEXP_REPLACE(label, '[aeiou]', '_', 'g') AS vowels, REGEXP_REPLACE(label, 'l+', 'L') AS first FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE label ~ '^[a-c]' AND label !~* 'O$' ORDER BY id`,
      ordered: true,
    },
    { sql: `SELECT id, (label ~ 'a') || '!' AS tagged FROM data ORDER BY id`, ordered: true },
    {
      sql: `SELECT id FROM data WHERE region ~* '^W' OR label ~ ('l' || 'ta') ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, amount ^ 2 AS squared, 2 ^ 3 ^ 2 AS left_assoc, -2 ^ 2 AS negated, CAST(ROUND(CAST(EXP(1) AS NUMERIC), 6) AS DOUBLE PRECISION) AS e, CAST(ROUND(CAST(LN(amount + 1) AS NUMERIC), 6) AS DOUBLE PRECISION) AS ln, CAST(ROUND(CAST(LOG(amount + 1) AS NUMERIC), 6) AS DOUBLE PRECISION) AS lg, CAST(ROUND(LOG(2, CAST(amount + 1 AS NUMERIC)), 6) AS DOUBLE PRECISION) AS lg2, SIGN(amount - 50) AS sign, TRUNC(CAST(amount AS NUMERIC) / 7, 2) AS trunc, CBRT(27) AS cbrt, DIV(CAST(amount AS NUMERIC), 7) AS quotient, WIDTH_BUCKET(amount, 0, 100, 4) AS bucket FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, TO_CHAR(joined, 'YYYY-MM-DD HH24:MI:SS.MS') AS iso, TO_CHAR(joined, 'FMDay, DD FMMonth YYYY') AS spoken, TO_CHAR(joined, 'Dy Mon DD HH12:MI AM') AS clock, TO_CHAR(joined, 'IW DDD Q D J') AS calendar, TO_CHAR(joined, 'YY "week" IW') AS quoted FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id, TO_CHAR(amount, '999.99') AS padded, TO_CHAR(amount, 'FM999.00') AS trimmed, TO_CHAR(-amount, '9999.9') AS negative, TO_CHAR(amount, '00009') AS zeros, TO_CHAR(amount * 1000, '9,999,999.99') AS grouped, TO_CHAR(amount, 'S999.99') AS signed, TO_CHAR(amount, '999.99MI') AS trailing, TO_CHAR(amount / 400, '9.99') AS fraction FROM data ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT TO_TIMESTAMP('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS') AS at, TO_TIMESTAMP('02/01/2026 03:04 PM', 'DD/MM/YYYY HH12:MI AM') AS pm, TO_TIMESTAMP(1767322800) AS epoch, MAKE_TIMESTAMP(2026, 1, 2, 3, 4, 5.5) AS made FROM data LIMIT 1`,
      ordered: false,
    },
    {
      sql: `SELECT id, DATE_PART('year', joined) AS y, DATE_PART('month', joined) AS m, EXTRACT(DOY FROM joined) AS doy, EXTRACT(ISODOW FROM joined) AS isodow, EXTRACT(ISOYEAR FROM joined) AS isoyear, EXTRACT(DECADE FROM joined) AS decade, EXTRACT(CENTURY FROM joined) AS century, EXTRACT(MILLISECONDS FROM joined) AS ms, EXTRACT(MICROSECONDS FROM joined) AS us, EXTRACT(YEAR FROM DATE '2026-03-04') AS from_date FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE TO_CHAR(joined, 'YYYY-MM') = '2026-01' ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT TO_CHAR(joined, 'YYYY-MM') AS month, COUNT(*) AS n FROM data WHERE joined IS NOT NULL GROUP BY 1 ORDER BY 1`,
      ordered: true,
    },
    // AGE and TO_DATE agree on the value; PostgreSQL renders intervals and dates differently.
    {
      sql: `SELECT id, AGE(TIMESTAMP '2026-06-15 12:00:00', joined) > INTERVAL '3 months' AS quarter_old, TO_DATE('02/01/2026', 'DD/MM/YYYY') < joined AS after FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ordered: true,
    },
  ];
  return cases;
}

/**
 * Name resolution PostgreSQL performs from the catalog: unquoted identifiers fold to the unique
 * case-insensitive match when no exact name exists (output names keep the catalog spelling),
 * and a primary key in GROUP BY lets the row's other columns appear ungrouped.
 */
/**
 * PostgreSQL's JSON spellings — json_agg, json_build_object, to_json, row_to_json — and a table
 * alias used as a value, which is the row as a JSON object. These are the shapes Kysely's
 * jsonArrayFrom/jsonObjectFrom and Drizzle's relational queries emit.
 */
function jsonSpellingCases(): Case[] {
  const pg = (sql: string): Case => ({ sql, ordered: true });
  return [
    pg(
      `SELECT region, JSON_AGG(amount ORDER BY amount) AS amounts, JSONB_AGG(label ORDER BY id) AS labels FROM data GROUP BY region ORDER BY region NULLS LAST`,
    ),
    pg(
      `SELECT id, JSON_BUILD_OBJECT('id', id, 'region', region, 'active', active) AS doc, JSONB_BUILD_OBJECT('amount', amount) AS amount_doc FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, TO_JSON(amount) AS amount_doc, TO_JSONB(region) AS region_doc, TO_JSON(active) AS active_doc FROM data ORDER BY id`,
    ),
    pg(
      `SELECT r.id, ROW_TO_JSON(r) AS row_doc FROM (SELECT id, region, amount FROM data) r ORDER BY r.id`,
    ),
    {
      sql: `SELECT JSON_AGG(r ORDER BY r.id) AS rows_doc FROM (SELECT id, amount FROM data WHERE id <= 3) r`,
      ordered: false,
    },
    pg(
      `SELECT d.region, (SELECT COALESCE(JSON_AGG(agg), '[]') FROM (SELECT m.label, m.rank FROM dims m WHERE m.region = d.region ORDER BY m.rank) agg) AS dims FROM data d WHERE d.id <= 5 ORDER BY d.id`,
    ),
    pg(
      `SELECT d.id, (SELECT TO_JSON(obj) FROM (SELECT m.label, m.rank FROM dims m WHERE m.region = d.region ORDER BY m.rank LIMIT 1) obj) AS dim FROM data d WHERE d.id <= 5 ORDER BY d.id`,
    ),
    pg(
      `SELECT region, JSON_AGG(JSON_BUILD_OBJECT('id', id, 'amount', amount) ORDER BY id) AS items FROM data WHERE id <= 6 GROUP BY region ORDER BY region NULLS LAST`,
    ),
  ];
}

/**
 * PostgreSQL date and timestamp arithmetic: date - date is whole days, an integer that divides
 * as one, date ± integer is a date, and a timestamp difference is an interval a timestamp can be
 * shifted by again. Intervals render as PostgreSQL's text, so they compare directly as well as
 * through EXTRACT.
 */
function dateArithmeticCases(): Case[] {
  const pg = (sql: string, params?: QueryParameter[]): Case => ({
    sql,
    ordered: true,
    ...(params === undefined ? {} : { params }),
  });
  return [
    pg(
      `SELECT id, CAST(joined AS DATE) - DATE '2026-01-01' AS days, DATE '2026-03-01' - CAST(joined AS DATE) AS until, CAST(joined AS DATE) - CAST(joined AS DATE) AS zero FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(joined AS DATE) + id AS later, CAST(joined AS DATE) - 30 AS earlier, 7 + CAST(joined AS DATE) AS week, CAST(joined AS DATE) - -2 AS minus_negative FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, DATE '2024-02-28' + 1 AS leap, DATE '2026-01-01' - 1 AS eve FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id FROM data WHERE CAST(joined AS DATE) + 10 > DATE '2026-01-10' AND CAST(joined AS DATE) - DATE '2025-12-01' < 90 ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(joined AS DATE) - CAST(? AS DATE) AS since, CAST(joined AS DATE) + CAST(? AS INTEGER) AS shifted FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ["2026-01-01", 3],
    ),
    pg(
      `SELECT id, EXTRACT(EPOCH FROM joined - TIMESTAMP '2026-01-01') AS seconds, EXTRACT(DAY FROM TIMESTAMP '2026-04-01' - joined) AS days, EXTRACT(HOUR FROM TIMESTAMP '2026-04-01' - joined) AS hours, EXTRACT(MINUTE FROM joined - TIMESTAMP '2027-01-01') AS minutes FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, joined - TIMESTAMP '2026-01-01' > INTERVAL '10 days' AS later, joined - TIMESTAMP '2026-01-01' < INTERVAL '-30 days' AS much_earlier FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, EXTRACT(EPOCH FROM joined - CAST(joined AS DATE)) AS into_day, EXTRACT(EPOCH FROM CAST(joined AS DATE) - TIMESTAMP '2026-01-01 12:00:00') AS from_noon FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, joined + (TIMESTAMP '2026-01-02 06:00:00' - TIMESTAMP '2026-01-01') AS shifted, joined - (TIMESTAMP '2026-01-03' - TIMESTAMP '2026-01-01') AS back, CAST(joined AS DATE) + (TIMESTAMP '2026-01-01 01:00:00' - TIMESTAMP '2026-01-01') AS from_date FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT region, EXTRACT(EPOCH FROM MAX(joined) - MIN(joined)) AS span, MAX(CAST(joined AS DATE)) - MIN(CAST(joined AS DATE)) AS day_span FROM data GROUP BY region ORDER BY region`,
    ),
    pg(
      `SELECT id, NULL - CAST(joined AS DATE) AS gone, CAST(joined AS DATE) + CAST(NULL AS INTEGER) AS none FROM data WHERE id <= 5 ORDER BY id`,
    ),
    // date - date is an integer, so dividing it truncates toward zero.
    pg(
      `SELECT id, (CAST(joined AS DATE) - DATE '2025-11-01') / 7 AS weeks, (DATE '2026-04-01' - CAST(joined AS DATE)) / 30 AS months, (DATE '2025-11-02' - CAST(joined AS DATE)) / 7 AS back, (CAST(joined AS DATE) - DATE '2025-11-01') % 7 AS rest, (CAST(joined AS DATE) - DATE '2025-11-01') / 7.0 AS exact FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, (DATE '2026-03-01' - DATE '2026-01-01') / 7 AS literal, (CAST('2026-03-01' AS DATE) - CAST(joined AS DATE)) / 7 AS cast_text, (CAST(joined AS DATE) - CAST(? AS DATE)) / 7 AS bound, (CURRENT_DATE - CURRENT_DATE) / 7 AS today FROM data WHERE joined IS NOT NULL ORDER BY id`,
      ["2025-10-01"],
    ),
    pg(
      `SELECT id, days / 7 AS weeks, days / 2 * 2 AS even FROM (SELECT id, CAST(joined AS DATE) - DATE '2025-11-01' AS days FROM data WHERE joined IS NOT NULL) s ORDER BY id`,
    ),
    pg(
      `SELECT region, SUM(CAST(joined AS DATE) - DATE '2025-11-01') / COUNT(*) AS mean_days, MAX(CAST(joined AS DATE)) - MIN(CAST(joined AS DATE)) AS spread, (MAX(CAST(joined AS DATE)) - MIN(CAST(joined AS DATE))) / 7 AS spread_weeks FROM data WHERE joined IS NOT NULL GROUP BY region ORDER BY region NULLS LAST`,
    ),
  ];
}

/**
 * `expr op ANY(array)` and `op ALL(array)`: an ARRAY constructor, an array bound to a single
 * placeholder (the usual way an application passes an IN list), a cast placeholder, and an
 * array-valued column.
 */
function arrayQuantifierCases(): Case[] {
  const pg = (sql: string, params?: QueryParameter[]): Case => ({
    sql,
    ordered: true,
    ...(params === undefined ? {} : { params }),
  });
  return [
    pg(`SELECT id FROM data WHERE id = ANY(ARRAY[1, 5, 9, 200]) ORDER BY id`),
    pg(`SELECT id FROM data WHERE region = ANY(ARRAY['west', 'north']) ORDER BY id`),
    pg(`SELECT id FROM data WHERE region = SOME(ARRAY['east']) ORDER BY id`),
    pg(`SELECT id FROM data WHERE region <> ALL(ARRAY['west', 'north']) ORDER BY id`),
    pg(`SELECT id FROM data WHERE amount > ANY(ARRAY[90, 95]) ORDER BY id`),
    pg(`SELECT id FROM data WHERE amount < ALL(ARRAY[10, 20]) ORDER BY id`),
    pg(`SELECT id FROM data WHERE NOT (id = ANY(ARRAY[1, 2, 3])) AND id < 8 ORDER BY id`),
    pg(
      `SELECT id, region = ANY(ARRAY['west', NULL]) AS hit, region <> ALL(ARRAY['east', NULL]) AS miss, amount >= ALL(ARRAY[10, 50]) AS above FROM data ORDER BY id`,
    ),
    pg(`SELECT id FROM data WHERE 'west' = ANY(ARRAY[region, label]) ORDER BY id`),
    pg(`SELECT id FROM data WHERE id = ANY(?) ORDER BY id`, [[3, 7, 11, 150, 999]]),
    pg(`SELECT id FROM data WHERE id = ANY($1) AND region = ANY($2) ORDER BY id`, [
      [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],
      ["west", "east"],
    ]),
    pg(`SELECT id FROM data WHERE region <> ALL(?) ORDER BY id`, [["west", "south"]]),
    pg(`SELECT id FROM data WHERE id = ANY(?) ORDER BY id`, [[]]),
    pg(`SELECT id FROM data WHERE id <> ALL(?) ORDER BY id`, [[]]),
    pg(`SELECT id FROM data WHERE id = ANY(?) ORDER BY id`, [null]),
    pg(`SELECT id FROM data WHERE id = ANY($1::int[]) ORDER BY id`, [[1, 2, 3]]),
    pg(`SELECT id FROM data WHERE label = ANY($1::text[]) ORDER BY id`, [["alpha", "echo"]]),
    pg(`SELECT id FROM data WHERE amount >= ANY(?) ORDER BY id`, [[50.5, 99]]),
    pg(`SELECT id FROM data WHERE amount < ALL(?) ORDER BY id`, [[10, 20.25]]),
    pg(`SELECT id, id = ANY(?) AS chosen, id <> ALL(?) AS other FROM data ORDER BY id`, [
      [1, null, 3],
      [2, null],
    ]),
    pg(`SELECT id FROM data WHERE joined = ANY(?) ORDER BY id`, [
      [new Date("2025-12-30T00:00:00.000Z"), new Date("2026-03-15T23:59:59.000Z")],
    ]),
    pg(`SELECT id FROM data WHERE active = ANY(?) AND id < 20 ORDER BY id`, [[true]]),
    pg(`SELECT region, COUNT(*) AS n FROM data WHERE id = ANY(?) GROUP BY region ORDER BY region`, [
      [2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 40, 80],
    ]),
    pg(
      `SELECT d.id FROM data d JOIN dims m ON m.region = d.region WHERE m.rank = ANY(?) ORDER BY d.id`,
      [[1, 3]],
    ),
    pg(
      `SELECT id, (SELECT COUNT(*) FROM dims m WHERE m.rank = ANY(?) AND m.region = d.region) AS ranked FROM data d WHERE id <= 12 ORDER BY id`,
      [[2, 3]],
    ),
    pg(
      `WITH a AS (SELECT ARRAY[1, 2, 3, 40] AS ids, ARRAY['east', 'south'] AS regions) SELECT d.id FROM data d CROSS JOIN a WHERE d.id = ANY(a.ids) OR d.region = ANY(a.regions) ORDER BY d.id`,
    ),
    pg(
      `WITH a AS (SELECT ARRAY[10, 20] AS bounds) SELECT d.id, d.amount > ALL(a.bounds) AS high FROM data d CROSS JOIN a WHERE d.id <= 10 ORDER BY d.id`,
    ),
  ];
}

/** GENERATE_SERIES in FROM over integers and timestamps. */
function generateSeriesCases(): Case[] {
  const pg = (sql: string, params?: QueryParameter[], ordered = true): Case => ({
    sql,
    ordered,
    ...(params === undefined ? {} : { params }),
  });
  return [
    pg(`SELECT n FROM generate_series(1, 5) AS n ORDER BY n`),
    pg(`SELECT n FROM GENERATE_SERIES(10, 1, -3) AS n ORDER BY n`),
    pg(`SELECT n FROM generate_series(0, 20, 7) n ORDER BY n`),
    pg(`SELECT * FROM generate_series(1, 3) ORDER BY 1`),
    pg(`SELECT generate_series FROM generate_series(-2, 2) ORDER BY generate_series`),
    pg(`SELECT g.n FROM generate_series(0, 20, 5) AS g(n) ORDER BY g.n`),
    pg(`SELECT n FROM generate_series(5, 1) AS n`, undefined, false),
    pg(`SELECT n FROM generate_series(1, 5, -1) AS n`, undefined, false),
    pg(`SELECT n FROM generate_series(3, 3) AS n`, undefined, false),
    pg(
      `SELECT COUNT(*) AS c, SUM(n) AS total, MAX(n) AS top FROM generate_series(1, 2500) AS n`,
      undefined,
      false,
    ),
    pg(`SELECT n * 2 AS doubled FROM generate_series(1, 4) AS n WHERE n % 2 = 0 ORDER BY doubled`),
    pg(
      `SELECT n, COUNT(d.id) AS c FROM generate_series(1, 6) AS n LEFT JOIN data d ON d.id % 6 + 1 = n GROUP BY n ORDER BY n`,
    ),
    pg(
      `SELECT d.id, n FROM data d CROSS JOIN generate_series(1, 2) AS n WHERE d.id < 4 ORDER BY d.id, n`,
    ),
    pg(
      `SELECT n FROM generate_series(CAST(? AS INTEGER), CAST(? AS INTEGER)) AS n ORDER BY n`,
      [3, 6],
    ),
    pg(`SELECT n FROM generate_series(1, 10, CAST(? AS INTEGER)) AS n ORDER BY n`, [4]),
    pg(`SELECT n FROM generate_series(1, (SELECT COUNT(*) FROM dims)) AS n ORDER BY n`),
    pg(`SELECT n FROM generate_series(7 / 2, 13 / 2, 6 / 4) AS n ORDER BY n`),
    pg(
      `SELECT COUNT(*) AS c, MAX(n) AS hi FROM generate_series(1, (SELECT MAX(id) * 100 FROM data)) AS n`,
      undefined,
      false,
    ),
    pg(
      `WITH s AS (SELECT n FROM generate_series(1, 4) AS n) SELECT a.n AS lo, b.n AS hi FROM s a JOIN s b ON b.n = a.n + 1 ORDER BY a.n`,
    ),
    pg(
      `SELECT t FROM generate_series(TIMESTAMP '2026-01-01', TIMESTAMP '2026-01-05', INTERVAL '1 day') AS t ORDER BY t`,
    ),
    pg(
      `SELECT t FROM generate_series(TIMESTAMP '2026-01-31', TIMESTAMP '2026-07-01', INTERVAL '1 month') AS t ORDER BY t`,
    ),
    pg(
      `SELECT t FROM generate_series(TIMESTAMP '2026-01-02 00:00:00', TIMESTAMP '2026-01-01 12:00:00', INTERVAL '-5 hours') AS t ORDER BY t`,
    ),
    pg(
      `SELECT t, COUNT(d.id) AS joined_that_month FROM generate_series(TIMESTAMP '2025-11-01', TIMESTAMP '2026-03-01', INTERVAL '1 month') AS t LEFT JOIN data d ON DATE_TRUNC('month', d.joined) = t GROUP BY t ORDER BY t`,
    ),
  ];
}

/**
 * PostgreSQL's ordered-set aggregates: PERCENTILE_CONT interpolates, PERCENTILE_DISC returns
 * an input value, and MODE returns the most frequent one, ties to the first in sort order.
 */
function orderedSetAggregateCases(): Case[] {
  const pg = (sql: string, params?: QueryParameter[], ordered = true): Case => ({
    sql,
    ordered,
    ...(params === undefined ? {} : { params }),
  });
  return [
    pg(
      `SELECT region, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount) AS median, PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY amount) AS q1, MODE() WITHIN GROUP (ORDER BY label) AS common FROM data GROUP BY region ORDER BY region`,
    ),
    pg(
      `SELECT PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY amount DESC) AS p, PERCENTILE_DISC(0) WITHIN GROUP (ORDER BY id) AS lo, PERCENTILE_DISC(1) WITHIN GROUP (ORDER BY id) AS hi, PERCENTILE_CONT(1) WITHIN GROUP (ORDER BY id) AS top, PERCENTILE_CONT(0) WITHIN GROUP (ORDER BY id DESC) AS bottom FROM data`,
      undefined,
      false,
    ),
    pg(
      `SELECT active, PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY joined) AS mid_joined, MODE() WITHIN GROUP (ORDER BY region DESC) AS top_region, MODE() WITHIN GROUP (ORDER BY region) AS first_region FROM data GROUP BY active ORDER BY active`,
    ),
    pg(
      `SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount) AS m, MODE() WITHIN GROUP (ORDER BY amount) AS mo FROM data WHERE id > 1000`,
      undefined,
      false,
    ),
    pg(
      `SELECT region, COUNT(*) AS n, PERCENTILE_CONT(0.25) WITHIN GROUP (ORDER BY amount) AS q FROM data GROUP BY region HAVING PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount) > 40 ORDER BY region`,
    ),
    pg(
      `SELECT region, PERCENTILE_CONT(?) WITHIN GROUP (ORDER BY amount) AS p FROM data GROUP BY region ORDER BY region`,
      [0.3],
    ),
    pg(
      `SELECT label, PERCENTILE_CONT(0.75) WITHIN GROUP (ORDER BY id) AS p, PERCENTILE_DISC(0.75) WITHIN GROUP (ORDER BY id DESC) AS d, MODE() WITHIN GROUP (ORDER BY active) AS a FROM data GROUP BY label ORDER BY label`,
    ),
    pg(
      `SELECT region, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount) - AVG(amount) AS skew, MIN(amount) AS lo FROM data WHERE active GROUP BY region ORDER BY region`,
    ),
    pg(
      `SELECT PERCENTILE_DISC(0.5) WITHIN GROUP (ORDER BY CAST(joined AS DATE)) AS mid_day, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY id % 7) AS mid_mod FROM data`,
      undefined,
      false,
    ),
    pg(
      `SELECT r.region, r.median FROM (SELECT region, PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY amount) AS median FROM data GROUP BY region) r WHERE r.median > 30 ORDER BY r.region`,
    ),
    pg(
      `SELECT m.region, (SELECT PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY d.amount) FROM data d WHERE d.region = m.region) AS median, (SELECT MODE() WITHIN GROUP (ORDER BY d.label) FROM data d WHERE d.region = m.region) AS common FROM dims m ORDER BY m.rank`,
    ),
    pg(
      `SELECT id FROM data WHERE amount > (SELECT PERCENTILE_CONT(0.9) WITHIN GROUP (ORDER BY amount) FROM data) ORDER BY id`,
    ),
  ];
}

/**
 * Every path that turns a datetime into SQL text, diffed against PostgreSQL's own output: CAST
 * and `::text`, `||`, CONCAT, CONCAT_WS, FORMAT, QUOTE_LITERAL, string functions over the text,
 * LIKE and equality on it, STRING_AGG, the JSON constructors and aggregates, and the text of
 * DATE, TIME, and INTERVAL values. `joined` is declared TIMESTAMPTZ on both engines, an
 * instant, so it renders `2026-01-02 03:04:05+00`; `noted` is declared TIMESTAMP, and it, a
 * TIMESTAMP literal, a cast to TIMESTAMP, MAKE_TIMESTAMP, `date + interval`, and the derived,
 * CTE, series, set-operation, subquery, aggregate, and window outputs built from them render
 * without the zone.
 */
function datetimeTextCases(): Case[] {
  const pg = (sql: string, params?: QueryParameter[]): Case => ({
    sql,
    ordered: true,
    ...(params === undefined ? {} : { params }),
  });
  return [
    pg(
      `SELECT id, CAST(joined AS TEXT) AS t, joined::text AS u, CAST(joined AS VARCHAR) AS v, CAST(joined AS VARCHAR(40)) AS w, CAST(joined + INTERVAL '0.05 seconds' AS TEXT) AS fraction, CAST(joined + INTERVAL '1.25 seconds' AS CHARACTER VARYING) AS quarter FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, 'at ' || joined AS a, joined || '!' AS b, label || ' ' || joined AS c, joined::text || joined::text AS twice FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, CONCAT(label, ' ', joined) AS c, CONCAT_WS('|', region, joined, amount) AS w, FORMAT('%s at %s', label, joined) AS f, FORMAT('%L', joined) AS l, QUOTE_LITERAL(joined) AS q FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, LENGTH(CAST(joined AS TEXT)) AS n, UPPER(joined::text) AS u, SUBSTRING(joined::text FROM 12 FOR 8) AS clock, LEFT(joined::text, 10) AS day, RIGHT(joined::text, 3) AS zone, POSITION('+' IN joined::text) AS plus FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id FROM data WHERE CAST(joined AS TEXT) LIKE '2026-01-%' OR joined::text = '2025-12-30 00:00:00+00' ORDER BY id`,
    ),
    // PostgreSQL's output reads back: as an untyped constant beside a column, through a cast,
    // and through the text a cast produced.
    pg(
      `SELECT id FROM data WHERE joined = '2026-01-02 03:04:05+00' OR joined >= '2026-03-15 23:59:59.5+00' ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(CAST(joined AS TEXT) AS TIMESTAMPTZ) = joined AS same, CAST(CAST(joined + INTERVAL '0.5 seconds' AS TEXT) AS TIMESTAMP) - joined AS half FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(CAST(joined - TIMESTAMP '2026-01-01' AS TEXT) AS INTERVAL) = joined - TIMESTAMP '2026-01-01' AS same FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT region, STRING_AGG(CAST(joined AS TEXT), ', ' ORDER BY id) AS times, CAST(MAX(joined) AS TEXT) AS latest, MIN(joined)::text AS earliest FROM data GROUP BY region ORDER BY region NULLS LAST`,
    ),
    pg(
      `SELECT id, TO_JSON(joined) AS j, JSON_BUILD_OBJECT('id', id, 'at', joined) AS o, JSON_BUILD_ARRAY(joined, label) AS a, JSON_OBJECT('at' VALUE joined) AS standard FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, JSON_BUILD_OBJECT(joined, id) AS keyed FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT region, JSON_AGG(joined ORDER BY id) AS times, JSON_AGG(CAST(joined AS TIMESTAMP) ORDER BY id) AS local_times FROM data GROUP BY region ORDER BY region NULLS LAST`,
    ),
    // Timestamps without time zone: no `+00`, and no offset in JSON.
    pg(
      `SELECT id, CAST(TIMESTAMP '2026-01-02 03:04:05.5' AS TEXT) AS literal, CAST(CAST(joined AS TIMESTAMP) AS TEXT) AS local, CAST(joined::timestamp + INTERVAL '1 hour' AS TEXT) AS later, CAST(DATE_TRUNC('month', joined::timestamp) AS TEXT) AS month, CAST(DATE_TRUNC('month', joined) AS TEXT) AS zoned_month FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, 'x' || TIMESTAMP '2026-01-02 03:04:05' AS a, CONCAT(MAKE_TIMESTAMP(2026, 1, 2, 3, 4, 5.25)) AS b, TO_JSON(TIMESTAMP '2026-01-02 03:04:05.125') AS j, CAST(CAST(joined AS DATE) + INTERVAL '6 hours' AS TEXT) AS from_date, CAST(DATE_TRUNC('day', CAST(joined AS DATE)) AS TEXT) AS truncated_date FROM data WHERE id <= 8 ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(COALESCE(CAST(joined AS TIMESTAMP), TIMESTAMP '2000-01-01') AS TEXT) AS local, CAST(COALESCE(joined, TIMESTAMP '2000-01-01') AS TEXT) AS zoned, CAST(CASE WHEN active THEN joined::timestamp ELSE TIMESTAMP '1999-12-31 23:59:59' END AS TEXT) AS chosen, CAST(GREATEST(joined::timestamp, TIMESTAMP '2026-01-01') AS TEXT) AS floor FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(t AS TEXT) AS t, t || '' AS concatenated FROM (SELECT id, joined::timestamp AS t FROM data) s ORDER BY id`,
    ),
    pg(
      `WITH s AS (SELECT id, joined::timestamp AS t, joined AS z FROM data) SELECT id, t::text AS t, z::text AS z, TO_JSON(t) AS j FROM s ORDER BY id`,
    ),
    pg(
      `SELECT t::text AS t, TO_JSON(t) AS j FROM generate_series(TIMESTAMP '2026-01-30', TIMESTAMP '2026-05-02', INTERVAL '1 month') AS t ORDER BY t`,
    ),
    pg(
      `SELECT t::text AS t FROM generate_series(CAST('2026-01-01' AS TIMESTAMPTZ), CAST('2026-01-03' AS TIMESTAMPTZ), INTERVAL '1 day') AS t ORDER BY t`,
    ),
    pg(
      `SELECT CAST(t AS TEXT) AS t FROM (SELECT TIMESTAMP '2026-01-01' AS t UNION ALL SELECT TIMESTAMP '2026-01-02 12:00:00') u ORDER BY t`,
    ),
    pg(
      `SELECT id, CAST((SELECT MAX(joined)::timestamp FROM data) AS TEXT) AS latest, CAST(FIRST_VALUE(joined::timestamp) OVER (ORDER BY id) AS TEXT) AS first FROM data WHERE id <= 6 ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(LOCALTIMESTAMP AS TEXT) LIKE '%+00' AS local_zoned, CAST(CURRENT_TIMESTAMP AS TEXT) LIKE '%+00' AS now_zoned, CAST(NOW() AS TEXT) LIKE '% %:%' AS now_spaced FROM data WHERE id = 1 ORDER BY id`,
    ),
    // A column declared TIMESTAMP: every rendering drops the zone, beside the TIMESTAMPTZ one.
    pg(
      `SELECT id, CAST(noted AS TEXT) AS t, noted::text AS u, CAST(noted AS VARCHAR(40)) AS v, CAST(noted AS CHARACTER VARYING) AS w, joined::text AS z FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, 'at ' || noted AS a, noted || '!' AS b, label || ' ' || noted || ' ' || joined AS c, CONCAT(label, ' ', noted) AS d, CONCAT_WS('|', region, noted, joined, amount) AS e, FORMAT('%s / %s', noted, joined) AS f, FORMAT('%L', noted) AS g, QUOTE_LITERAL(noted) AS q FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, LENGTH(noted::text) AS n, SUBSTRING(noted::text FROM 12 FOR 8) AS clock, RIGHT(noted::text, 3) AS tail, POSITION('+' IN noted::text) AS plus FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, TO_JSON(noted) AS j, JSON_BUILD_OBJECT('n', noted, 'j', joined) AS o, JSON_BUILD_ARRAY(noted, joined) AS a, JSON_OBJECT('n' VALUE noted) AS s FROM data ORDER BY id`,
    ),
    pg(
      `SELECT id, JSON_BUILD_OBJECT(noted, id) AS keyed FROM data WHERE noted IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT region, JSON_AGG(noted ORDER BY id) AS notes, STRING_AGG(noted::text, ', ' ORDER BY id) AS texts, MAX(noted)::text AS latest, 'first ' || MIN(noted) AS earliest FROM data GROUP BY region ORDER BY region NULLS LAST`,
    ),
    pg(
      `SELECT id FROM data WHERE CAST(noted AS TEXT) LIKE '2026-01-0%' OR noted::text = '2026-01-05 12:05:00' ORDER BY id`,
    ),
    pg(
      `WITH s AS (SELECT id, noted, joined FROM data) SELECT id, noted::text AS n, joined::text AS j, TO_JSON(noted) AS doc FROM s ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(n AS TEXT) AS n, n || '' AS concatenated FROM (SELECT id, noted AS n FROM data) d ORDER BY id`,
    ),
    pg(
      `SELECT CAST(u AS TEXT) AS u FROM (SELECT noted AS u FROM data WHERE id <= 6 UNION ALL SELECT noted FROM data WHERE id >= 146) s ORDER BY u NULLS LAST`,
    ),
    pg(
      `SELECT id, CAST((SELECT MAX(noted) FROM data) AS TEXT) AS latest, CAST(LAG(noted) OVER (ORDER BY id) AS TEXT) AS prev, 'first ' || FIRST_VALUE(noted) OVER (ORDER BY id) AS first, TO_JSON(MAX(noted) OVER ()) AS top FROM data WHERE id <= 8 ORDER BY id`,
    ),
    // PostgreSQL's common type of timestamp and timestamptz is timestamptz; timestamp arithmetic
    // and truncation stay timestamps.
    pg(
      `SELECT id, CAST(COALESCE(noted, joined) AS TEXT) AS c, CAST(CASE WHEN active THEN noted ELSE TIMESTAMP '2000-01-01' END AS TEXT) AS k, CAST(CASE WHEN active THEN noted ELSE joined END AS TEXT) AS mixed, CAST(noted + INTERVAL '90 minutes' AS TEXT) AS later, CAST(DATE_TRUNC('hour', noted) AS TEXT) AS hour, CAST(GREATEST(noted, TIMESTAMP '2026-01-03') AS TEXT) AS g FROM data ORDER BY id`,
    ),
    // TO_CHAR writes no zone for a timestamp without one.
    pg(
      `SELECT id, TO_CHAR(noted, 'YYYY-MM-DD HH24:MI:SS TZ') AS n, TO_CHAR(joined, 'YYYY-MM-DD HH24:MI:SS TZ') AS j, TO_CHAR(TIMESTAMP '2026-01-02 03:04:05', 'HH24 TZ') AS l FROM data ORDER BY id`,
    ),
    // Comparisons and arithmetic read the same instants as before: UTC on both engines.
    pg(
      `SELECT id, noted = joined AS same, noted - TIMESTAMP '2026-01-01' AS since, noted - joined AS gap, EXTRACT(EPOCH FROM noted) AS epoch FROM data WHERE noted IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id FROM data WHERE noted >= TIMESTAMP '2026-01-03' AND noted < CAST('2026-01-04 00:00:00+00' AS TIMESTAMPTZ) ORDER BY id`,
    ),
    pg(
      `SELECT id, CAST(CAST(? AS TIMESTAMPTZ) AS TEXT) AS bound, CAST(CAST(? AS TIMESTAMP) AS TEXT) AS bound_local FROM data WHERE id = 1 ORDER BY id`,
      [new Date("2026-02-03T04:05:06.007Z"), "2026-02-03 04:05:06.75"],
    ),
    // DATE, TIME, and INTERVAL text.
    pg(
      `SELECT id, CAST(CAST(joined AS DATE) AS TEXT) AS day, 'on ' || CAST(joined AS DATE) AS said, TO_JSON(CAST(joined AS DATE)) AS j, CAST(TIME '10:00:00.500' AS TEXT) AS t, 'at ' || TIME '23:59:59.120' AS said_time, TO_JSON(TIME '01:02:03') AS jt FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, joined - TIMESTAMP '2026-01-01' AS since, AGE(TIMESTAMP '2026-06-15 12:00:00', joined) AS age, CAST(joined - TIMESTAMP '2025-12-31 12:00:00.5' AS TEXT) AS t, 'took ' || (TIMESTAMP '2026-04-01' - joined) AS s, TO_JSON(joined - TIMESTAMP '2026-01-01') AS j FROM data WHERE joined IS NOT NULL ORDER BY id`,
    ),
    pg(
      `SELECT id, INTERVAL '1 year 2 months 3 days 04:05:06.5' AS a, INTERVAL '-1 second' AS b, INTERVAL '-3 days 4 hours' AS c, INTERVAL '25 hours' AS d, INTERVAL '0 seconds' AS e, CAST(INTERVAL '1 mon -1 day' AS TEXT) AS f, INTERVAL '-1 year -2 months' AS g, INTERVAL '1 day -00:00:01' AS h, INTERVAL '1.5 days' AS i, INTERVAL '100 hours 30 minutes' AS j FROM data WHERE id = 1 ORDER BY id`,
    ),
  ];
}

function postgresFormCases(): Case[] {
  return [
    ...datetimeTextCases(),
    ...dateArithmeticCases(),
    ...arrayQuantifierCases(),
    ...generateSeriesCases(),
    ...orderedSetAggregateCases(),
  ];
}

/** DISTINCT ON: the first row per key in ORDER BY order. */
function distinctOnCases(): Case[] {
  const pg = (sql: string, ordered = true): Case => ({ sql, ordered });
  return [
    pg(
      `SELECT DISTINCT ON (region) region, id, amount FROM data ORDER BY region NULLS LAST, amount DESC, id`,
    ),
    pg(
      `SELECT DISTINCT ON (region, active) region, active, id FROM data ORDER BY region NULLS LAST, active, id`,
    ),
    pg(
      `SELECT DISTINCT ON (region) id, amount * 2 AS doubled FROM data ORDER BY region NULLS LAST, doubled DESC, id`,
    ),
    pg(
      `SELECT DISTINCT ON (d.region) d.region, d.id FROM data d WHERE d.amount > 20 ORDER BY d.region NULLS LAST, d.joined DESC NULLS LAST, d.id LIMIT 3`,
    ),
    pg(
      `SELECT DISTINCT ON (region) region, COUNT(*) AS n FROM data GROUP BY region, active ORDER BY region NULLS LAST, n DESC, active`,
    ),
    pg(`SELECT DISTINCT ON (region) region FROM data ORDER BY region NULLS LAST`),
    // An output alias that is also a column name (`amount AS label` beside data.label) orders
    // the window by the labelled expression, as ORDER BY reads it, not by the column.
    pg(
      `SELECT DISTINCT ON (region) region, amount AS label, id FROM data ORDER BY region NULLS LAST, label DESC, id`,
    ),
    pg(
      `SELECT DISTINCT ON (region) region, amount AS label FROM data ORDER BY region NULLS LAST, label, id`,
    ),
    // Integer constants are select-list positions in DISTINCT ON and in its ORDER BY, which
    // decides both the row each group keeps and the order of the result.
    // A qualified spelling inside an expression is the same sort target (review B6-streamA-1).
    {
      ...pg(`SELECT DISTINCT ON (id + 0) id, amount FROM data ORDER BY data.id + 0, amount DESC`),
      reach: ["qualified expression key"],
    },
    {
      ...pg(`SELECT DISTINCT ON (1) region, id, amount FROM data ORDER BY 1 NULLS LAST, 3 DESC, 2`),
      reach: ["ordinal key", "ordinal sort"],
    },
    {
      ...pg(
        `SELECT DISTINCT ON (region) region, id, amount FROM data ORDER BY 1 NULLS LAST, 3, 2 DESC`,
      ),
      reach: ["ordinal sort"],
    },
    {
      ...pg(
        `SELECT DISTINCT ON (2, 1) active, region, id FROM data ORDER BY 1, 2 NULLS LAST, 3 DESC`,
      ),
      reach: ["ordinal key", "ordinal sort"],
    },
  ];
}

function resolutionCases(): Case[] {
  return [
    { sql: `SELECT ID, Region, AMOUNT FROM DATA WHERE Id < 4 ORDER BY id`, ordered: true },
    { sql: `SELECT D.id, d.LABEL FROM Data AS D ORDER BY D.ID`, ordered: true },
    {
      sql: `SELECT d.Region, COUNT(*) AS n FROM DATA d GROUP BY D.region ORDER BY d.REGION NULLS LAST`,
      ordered: true,
    },
    {
      sql: `SELECT id, region, label, COUNT(*) AS n FROM data GROUP BY id ORDER BY id`,
      ordered: true,
    },
    {
      sql: `SELECT d.id, d.region, dm.label AS dim, SUM(d.amount) AS total FROM data d LEFT JOIN dims dm ON dm.region = d.region GROUP BY d.id, dm.label ORDER BY d.id`,
      ordered: true,
    },
    {
      sql: `SELECT d.id, d.amount FROM data d GROUP BY d.id HAVING d.amount > 50 ORDER BY d.amount DESC, d.id`,
      ordered: true,
    },
  ];
}

/** Other spellings PostgreSQL accepts for one thing, and clauses in unusual places. */
function spellingCases(): Case[] {
  const cases: Case[] = [];
  // SELECT [ALL | DISTINCT] × a label with AS, without AS, quoted either way, and a label after
  // a parenthesized or signed expression.
  for (const prefix of ["", "ALL ", "DISTINCT "]) {
    for (const label of ["AS total", "total", '"total"', 'AS "total"']) {
      cases.push({
        sql: `SELECT ${prefix}label, amount * 2 ${label} FROM data WHERE amount > 80 ORDER BY 1, 2`,
        ordered: true,
      });
    }
    cases.push({
      sql: `SELECT ${prefix}(amount) a, + amount b, - amount c, id n FROM data WHERE id <= 20 ORDER BY n`,
      ordered: true,
    });
    cases.push({
      sql: `SELECT ${prefix}COUNT(ALL amount) n, MIN(ALL label) first_label, MAX(region) last_region FROM data`,
      ordered: false,
    });
  }
  // A grouped column spelled bare on one side and qualified on the other, over a table named
  // by itself, with AS, and with a bare alias; alone, inside arithmetic, both spellings in one
  // expression, under HAVING and DISTINCT, and ordered by the other spelling. NULL regions stay
  // out of the sort keys.
  for (const { from, q } of [
    { from: "data", q: "data" },
    { from: "data AS d", q: "d" },
    { from: "data d", q: "d" },
  ]) {
    const shapes = [
      { select: "region", by: `${q}.region` },
      { select: `${q}.region`, by: "region" },
      { select: `${q}.region || '-' || region AS pair`, by: "region" },
      { select: `region || '-' || ${q}.region AS pair`, by: `${q}.region` },
      { select: `${q}.amount * 2 + amount AS triple`, by: "amount" },
      { select: `amount * 2 + ${q}.amount AS triple`, by: `${q}.amount` },
    ];
    for (const { select, by } of shapes) {
      cases.push({
        sql: `SELECT ${select}, COUNT(*) AS n, SUM(${q}.amount) AS total FROM ${from} WHERE region IS NOT NULL GROUP BY ${by} ORDER BY 1`,
        ordered: true,
      });
      cases.push({
        sql: `SELECT ${select} FROM ${from} GROUP BY ${by} HAVING COUNT(*) > 1`,
        ordered: false,
      });
    }
    cases.push({
      sql: `SELECT region, ${q}.label, COUNT(*) AS n FROM ${from} WHERE region IS NOT NULL GROUP BY ${q}.region, label ORDER BY region, ${q}.label`,
      ordered: true,
    });
    cases.push({
      sql: `SELECT DISTINCT ${q}.region FROM ${from} GROUP BY region, label`,
      ordered: false,
    });
    cases.push({
      sql: `SELECT region, MAX(amount) AS peak FROM ${from} WHERE region IS NOT NULL GROUP BY ${q}.region ORDER BY ${q}.region`,
      ordered: true,
    });
  }
  // Several sources: a bare name belongs to the one source that has it.
  cases.push({
    sql: "SELECT rank, d.active, COUNT(*) AS n FROM data d JOIN dims m ON m.region = d.region GROUP BY m.rank, active ORDER BY rank, d.active",
    ordered: true,
  });
  cases.push({
    sql: "SELECT m.rank + 1 AS next_rank, active FROM data d JOIN dims m ON m.region = d.region GROUP BY rank, d.active ORDER BY next_rank, active",
    ordered: true,
  });
  // A parenthesized join group as the whole FROM, nested, beside a comma, and as the operand
  // of CROSS JOIN and INNER JOIN.
  for (const from of [
    "( data d CROSS JOIN dims m )",
    "( data AS d CROSS JOIN dims AS m )",
    "( data d JOIN dims m ON m.region = d.region )",
    "( ( data d CROSS JOIN dims m ) )",
    "( data d CROSS JOIN dims m ) CROSS JOIN dims x",
    "dims x CROSS JOIN ( data d CROSS JOIN dims m )",
    "dims x, ( data d JOIN dims m ON m.region = d.region )",
    "dims x JOIN ( data d JOIN dims m ON m.region = d.region ) ON x.rank = m.rank",
  ]) {
    cases.push({
      sql: `SELECT COUNT(*) AS n, SUM(d.amount) AS total FROM ${from}`,
      ordered: false,
    });
    cases.push({
      sql: `SELECT d.id, m.label AS place FROM ${from} WHERE d.id <= 10 ORDER BY d.id, place`,
      ordered: true,
    });
  }
  // LIMIT ALL is PostgreSQL's spelling of no limit, alone, before OFFSET, and on a compound.
  for (const tail of ["LIMIT ALL", "LIMIT ALL OFFSET 3"]) {
    cases.push({
      sql: `SELECT id, amount FROM data WHERE amount > 60 ORDER BY id ${tail}`,
      ordered: true,
    });
    cases.push({
      sql: `SELECT label FROM data WHERE amount > 90 UNION SELECT label FROM dims ORDER BY 1 ${tail}`,
      ordered: true,
    });
  }
  return cases;
}

export function combinationCases(): Case[] {
  return [
    ...spellingCases(),
    ...coercionCases(),
    ...functionCases(),
    ...distinctCases(),
    ...windowCases(),
    ...joinCases(),
    ...qualifiedOrderCases(),
    ...correlatedAggregateLimitCases(),
    ...correlatedAggregateExpressionCases(),
    ...existsAggregateCases(),
    ...datetimeCases(),
    ...cteCases(),
    ...derivedWindowCases(),
    ...wildcardOrderCases(),
    ...wildcardShapeCases(),
    ...setOperationCases(),
  ];
}

export function buildCorpus(seed: number): Case[] {
  const rng = mulberry32(seed);
  const corpus: Case[] = [];
  for (let round = 0; round < 12; round += 1) {
    for (const template of templates) corpus.push(template(rng));
  }
  corpus.push(...combinationCases());
  corpus.push(...divisionCases());
  corpus.push(...resolutionCases());
  corpus.push(...groupByPrecedenceCases());
  corpus.push(...outputNameCases());
  corpus.push(...joinUsingCases());
  corpus.push(...jsonSpellingCases());
  corpus.push(...distinctOnCases());
  corpus.push(...postgresFormCases());
  return corpus;
}

/**
 * Division follows PostgreSQL's typing: `/` over two integers truncates toward zero, and a
 * float or NUMERIC operand makes it fractional. `id` is an INTEGER, `amount` is a
 * double, and constants type by their spelling, so every operand pairing is diffed here: column
 * and constant, integer aggregate and count, CAST, CASE and COALESCE, a scalar subquery, a
 * derived table and CTE output, a bound parameter, and the WHERE and ORDER BY positions where
 * a truncated quotient selects different rows.
 */
function divisionCases(): Case[] {
  const ordered = (sql: string, params?: QueryParameter[]): Case => ({
    sql,
    ordered: true,
    ...(params === undefined ? {} : { params }),
  });
  return [
    ordered(
      `SELECT 7 / 2 AS q, -7 / 2 AS nq, 7 / -2 AS qn, 1 / 3 AS third, 10 / 4 * 4 AS back, 7 / 2 * 1.5 AS mixed FROM data WHERE id = 1 ORDER BY id`,
    ),
    ordered(
      `SELECT id, id / 2 AS half, id / 3 AS third, -id / 2 AS neg, id / 2.0 AS exact, id / 4 * 4 AS floored FROM data ORDER BY id`,
    ),
    ordered(
      `SELECT id, amount / 2 AS half, amount / id AS ratio, id / amount AS inverse FROM data WHERE amount <> 0 ORDER BY id`,
    ),
    {
      // PostgreSQL rounds a float-to-integer cast.
      sql: `SELECT id, CAST(amount AS INTEGER) / 2 AS half, CAST(id AS DOUBLE PRECISION) / 2 AS exact FROM data ORDER BY id`,
      ordered: true,
    },
    ordered(`SELECT id FROM data WHERE id / 2 = 1 ORDER BY id`),
    ordered(`SELECT id FROM data WHERE id / 3 > 1 AND id / 2 * 2 = id ORDER BY id`),
    // An untyped string constant beside an integer is an integer: `'7' / 2` is 3, and
    // so is `id / '2'`; beside a decimal constant it stays exact division.
    ordered(
      `SELECT id, '7' / 2 AS q, 2 / '7' AS inverse, id / '2' AS half, (id + 1) / '2' AS shifted, '7' / 2.0 AS exact FROM data ORDER BY id`,
    ),
    ordered(`SELECT id FROM data WHERE id / '2' = 1 AND '7' / 2 = 3 ORDER BY id`),
    // ROUND with a negative count rounds left of the point on a plain number as on a NUMERIC
    // (PostgreSQL types these constants NUMERIC).
    {
      sql: `SELECT id, ROUND(id * 1234.5, -2) AS hundreds, ROUND(12345.678, -2) AS fixed, ROUND(1250, -2) AS up, ROUND(-1250, -2) AS down, ROUND(id * 1234.5, -1) AS tens FROM data ORDER BY id`,
      ordered: true,
    },
    ordered(`SELECT id, id / 2 AS bucket FROM data ORDER BY id / 2 DESC, id`),
    ordered(
      `SELECT id / 2 AS bucket, COUNT(*) AS n, SUM(id) / COUNT(*) AS mean, SUM(id) / 2 AS half, MIN(id) / 2 AS low, MAX(id) / 2 AS high FROM data GROUP BY id / 2 ORDER BY bucket`,
    ),
    ordered(
      `SELECT COUNT(*) / 2 AS half_count, SUM(amount) / COUNT(*) AS mean_amount, AVG(id) / 2 AS half_mean FROM data ORDER BY 1`,
    ),
    ordered(
      `SELECT id, CASE WHEN active THEN id ELSE 0 END / 2 AS half, COALESCE(NULLIF(id, 3), 0) / 2 AS coalesced, ABS(-id) / 2 AS absolute FROM data ORDER BY id`,
    ),
    ordered(
      `SELECT id, (SELECT COUNT(*) FROM data) / 2 AS half_count, (SELECT SUM(id) FROM data) / 2 AS half_sum FROM data ORDER BY id`,
    ),
    ordered(`SELECT d.half FROM (SELECT id, id / 2 AS half FROM data) d ORDER BY d.half, d.id`),
    ordered(`SELECT d.total / 2 AS half FROM (SELECT SUM(id) AS total FROM data) d ORDER BY 1`),
    ordered(`SELECT d.id FROM (SELECT id, amount FROM data) d WHERE d.id / 2 = 2 ORDER BY d.id`),
    ordered(
      `WITH halves AS (SELECT id, id / 2 AS half FROM data) SELECT id, half FROM halves WHERE half > 1 ORDER BY id`,
    ),
    // PostgreSQL types a parameter beside an integer as an integer.
    {
      sql: `SELECT id / ? AS q FROM data ORDER BY id`,
      params: [2],
      ordered: true,
    },
    {
      sql: `SELECT id FROM data WHERE id / ? = ? ORDER BY id`,
      params: [3, 1],
      ordered: true,
    },
    ordered(`SELECT id, id / 2 AS half FROM data UNION ALL SELECT 9, 9 / 2 ORDER BY id, half`),
    ordered(
      `SELECT id, id % 3 AS remainder, -id % 3 AS neg_remainder, id / 3 * 3 + id % 3 AS rebuilt FROM data ORDER BY id`,
    ),
    // A NULL branch has no type of its own, so a CASE, COALESCE, or NULLIF whose other values
    // are integers is an integer, and `/` over it truncates.
    ordered(
      `SELECT id, CASE id WHEN 3 THEN NULL ELSE id END / 2 AS simple, CASE WHEN id > 4 THEN NULL ELSE -id END / 2 AS searched, COALESCE(NULL, id) / 2 AS coalesced, 7 / CASE 1 WHEN 2 THEN NULL ELSE 2 END AS constant FROM data ORDER BY id`,
    ),
    ordered(
      `SELECT id + CASE 42 WHEN id THEN NULL ELSE -id END / 17 AS shifted FROM data GROUP BY id ORDER BY id`,
    ),
    ordered(
      `SELECT COUNT(*) / CASE WHEN COUNT(*) > 0 THEN NULL ELSE 7 END AS none, SUM(id) / CASE MIN(id) WHEN 0 THEN NULL ELSE 7 END AS sevenths FROM data ORDER BY 1`,
    ),
    // Functions PostgreSQL declares as returning integer, every integer-typed window column,
    // and a recursive CTE's columns (typed by its non-recursive term) all divide as integers.
    ordered(`SELECT id, LENGTH(label) / 3 AS a, LENGTH(label) * id / 4 AS b FROM data ORDER BY id`),
    {
      sql: `SELECT id, POSITION('a' IN label) / 2 AS a, STRPOS(label, 'o') / 2 AS b, ASCII(label) / 7 AS c, OCTET_LENGTH(label) / 3 AS d FROM data ORDER BY id`,
      ordered: true,
    },
    ordered(
      `SELECT id, ROW_NUMBER() OVER (ORDER BY id) / 3 AS rn, RANK() OVER (ORDER BY label) / 3 AS rk, DENSE_RANK() OVER (ORDER BY label) / 2 AS dr, NTILE(4) OVER (ORDER BY id) / 3 AS nt, COUNT(*) OVER (PARTITION BY region) / 4 AS c FROM data ORDER BY id`,
    ),
    ordered(
      `SELECT id, SUM(id) OVER (ORDER BY id) / 7 AS s, MAX(id) OVER (PARTITION BY region) / 3 AS m, LAG(id, 1, 0) OVER (ORDER BY id) / 2 AS lg, FIRST_VALUE(id) OVER (PARTITION BY label ORDER BY id) / 2 AS fv, AVG(id) OVER (PARTITION BY label) / 2 AS mean FROM data ORDER BY id`,
    ),
    ordered(
      `WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n + 1 FROM r WHERE n < 9) SELECT n, n / 2 AS half, n / 3 AS third FROM r ORDER BY n`,
    ),
    // A constant cast to a float type keeps that type when the cast is folded away.
    ordered(
      `SELECT id, id / CAST(2 AS DOUBLE PRECISION) AS a, id / CAST(2 AS REAL) AS b, id / CAST('2' AS FLOAT) AS c, id / CAST(2 AS INTEGER) AS d, SUM(id) / CAST(4 AS FLOAT) AS e FROM data GROUP BY id ORDER BY id`,
    ),
    {
      sql: `SELECT id, id / CAST(2 AS NUMERIC) AS a, id / CAST(4 AS NUMERIC(4, 1)) AS b FROM data ORDER BY id`,
      ordered: true,
    },
  ];
}

/**
 * USING and NATURAL join columns merge: an unqualified reference names the left side's value
 * (the right side's for RIGHT, COALESCE of both for FULL), and `SELECT *` lists it once, first.
 */
function joinUsingCases(): Case[] {
  const ordered = (sql: string): Case => ({
    sql,
    ordered: true,
  });
  return [
    ordered(`SELECT id, region, rank FROM data JOIN dims USING (region) ORDER BY id`),
    ordered(`SELECT id, region, rank FROM data LEFT JOIN dims USING (region) ORDER BY id`),
    ordered(`SELECT id FROM data JOIN dims USING (region) WHERE region <> 'west' ORDER BY id`),
    ordered(
      `SELECT region, COUNT(*) AS n, SUM(rank) AS r FROM data JOIN dims USING (region) GROUP BY region HAVING COUNT(*) > 1 ORDER BY region`,
    ),
    ordered(`SELECT region, rank, id FROM data RIGHT JOIN dims USING (region) ORDER BY region, id`),
    ordered(
      `SELECT region, COUNT(id) AS n, MAX(rank) AS r FROM data FULL JOIN dims USING (region) WHERE region IS NOT NULL GROUP BY region ORDER BY region`,
    ),
    ordered(
      `SELECT id, region, label FROM data JOIN (SELECT region, label FROM data WHERE id % 5 = 0) s USING (region, label) ORDER BY id, region, label`,
    ),
    // The second USING names a column of the second source, not the first.
    ordered(
      `SELECT id, region, rank, n FROM data JOIN dims USING (region) JOIN (SELECT rank, COUNT(*) AS n FROM dims GROUP BY rank) r USING (rank) ORDER BY id`,
    ),
    ordered(
      `SELECT * FROM (SELECT region, rank FROM dims) m JOIN (SELECT id, region, amount FROM data) d USING (region) ORDER BY id`,
    ),
    ordered(
      `SELECT region, rank, amount FROM (SELECT id, region, amount FROM data) d NATURAL JOIN (SELECT region, rank FROM dims) m ORDER BY id`,
    ),
    ordered(
      `SELECT * FROM (SELECT region, rank FROM dims) m NATURAL LEFT JOIN (SELECT id, region, amount FROM data) d ORDER BY region, id`,
    ),
  ];
}

/**
 * Unaliased select items take PostgreSQL's output names: a function call is named for the
 * function as written, whatever it compiles to, and a cast for what it casts.
 */
function outputNameCases(): Case[] {
  const named = (sql: string, ordered: boolean): Case => ({ sql, ordered });
  return [
    named(`SELECT COUNT(*)::int, SUM(id)::bigint, MAX(id)::text FROM data`, false),
    named(
      `SELECT id::text, CAST(label AS TEXT), UPPER(label)::text, CAST(LOWER(label) AS VARCHAR) FROM data ORDER BY id`,
      true,
    ),
    named(
      `SELECT VARIANCE(id), STDDEV_POP(id), BOOL_AND(active), EVERY(active), BOOL_OR(active) FROM data`,
      false,
    ),
    named(
      `SELECT id, POSITION('a' IN label), SUBSTRING(label FROM 2), CHAR_LENGTH(label), ROW_NUMBER() OVER (ORDER BY id), COUNT(*) OVER () FROM data ORDER BY id`,
      true,
    ),
    named(
      `SELECT region, COUNT(*) FILTER (WHERE active), STRING_AGG(label, ',' ORDER BY id) FROM data WHERE region IS NOT NULL GROUP BY region ORDER BY region`,
      true,
    ),
  ];
}

/**
 * A GROUP BY name that is both an output alias and an input column means the input column, in
 * PostgreSQL; an alias that names no input column means the aliased expression.
 * `LENGTH(label) AS label` collapses labels of equal length, so reading the alias changes counts.
 */
function groupByPrecedenceCases(): Case[] {
  const ordered = (sql: string): Case => ({
    sql,
    ordered: true,
  });
  return [
    ordered(`SELECT LENGTH(label) AS label, COUNT(*) AS n FROM data GROUP BY label ORDER BY 1, 2`),
    ordered(`SELECT LENGTH(label) AS len, COUNT(*) AS n FROM data GROUP BY len ORDER BY 1, 2`),
    ordered(`SELECT id % 3 AS id, COUNT(*) AS n FROM data GROUP BY id ORDER BY 1, 2`),
    ordered(`SELECT 10 AS id FROM data GROUP BY id ORDER BY 1`),
    ordered(`SELECT DISTINCT 10 AS id FROM data GROUP BY id ORDER BY 1`),
    ordered(`SELECT DISTINCT LENGTH(label) AS label FROM data GROUP BY label ORDER BY 1`),
    ordered(
      `SELECT UPPER(region) AS region, LENGTH(label) AS label, COUNT(*) AS n FROM data WHERE region IS NOT NULL GROUP BY region, label ORDER BY 1, 2, 3`,
    ),
    ordered(
      `SELECT LENGTH(label) AS label, COUNT(*) AS n FROM data GROUP BY label HAVING COUNT(*) > 1 ORDER BY 1, 2`,
    ),
    // A derived table's columns are known while the query compiles; a table's wait on binding.
    ordered(
      `SELECT LENGTH(d.label) AS label, COUNT(*) AS n FROM (SELECT label FROM data) d GROUP BY label ORDER BY 1, 2`,
    ),
    ordered(
      `SELECT LENGTH(d.tag) AS tag, COUNT(*) AS n FROM (SELECT label AS name, label AS tag FROM data) d GROUP BY tag ORDER BY 1, 2`,
    ),
    ordered(
      `SELECT LENGTH(label) AS label, COUNT(*) AS n FROM data GROUP BY ROLLUP(label) ORDER BY 1, 2`,
    ),
    // An output alias that is also a table alias: ORDER BY reads the output column, never the
    // source row the alias names.
    ordered(`SELECT d.id AS d FROM data d ORDER BY d.id`),
    ordered(`SELECT d.id AS d, d.label FROM data d ORDER BY d DESC`),
  ];
}

// --- Seeds --------------------------------------------------------------------------------------
