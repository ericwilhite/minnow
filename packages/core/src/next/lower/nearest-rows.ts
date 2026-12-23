/**
 * "Nearest row" joins: the previous reading, the next event, the price as of a time.
 *
 *     SELECT t.id, (SELECT q.price FROM q
 *                   WHERE q.sym = t.sym AND q.at <= t.at
 *                   ORDER BY q.at DESC LIMIT 1) FROM t
 *
 * Decorrelation makes this a range join of every pair, ranked or reduced per outer row. Where the
 * operator above the join keeps only the pairs with the lowest or highest build value, the join
 * says so (`JoinRel.nearest`, ir.ts): the executor's sorted range index then hands over the ends
 * of each run instead of all of it.
 *
 * Two operators need no other pairs. Both group by columns that all pairs of a probe row share
 * (probe columns, and the build side of an equality), so a group's extreme is the extreme of one
 * of its probe rows' extremes:
 * - `min(b)` (or `max(b)`) as the only aggregates;
 * - `row_number()` or `rank()` ordered by `b`, kept up to a constant. Columns shared per probe row
 *   may come first (`ORDER BY q.sym, q.at DESC`): they leave each probe row's pairs in `b`'s order.
 *   Every pair that ties with the last one stays, for the later sort keys to order.
 *
 * The index sorts the join's build side, so that has to be the side with `b`. Join ordering
 * builds on the smaller side; where the pairs would far outnumber the rows, the sides change
 * places.
 */
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { joinRangeShape } from "../ir/join-range.js";
import { estimatedDistinct } from "./access-path.js";
import { integerLiteralValue } from "./literals.js";
import { column, DEFAULT_TABLE_ROWS, mapColumns, type PlanBuilder } from "./plan.js";
import { mapInputs, sameColumn } from "./tree.js";

type JoinRel = Extract<Rel, { op: "join" }>;
type Nearest = NonNullable<JoinRel["nearest"]>;

/** Ranks above this keep whole runs: most are shorter. */
const MOST_ROWS = 1000;
/** Pairs per input row from which the sides change places so the pairs need not be formed. */
const SWAP_PAIRS = 4;
/** Distinct keys assumed without statistics (PostgreSQL's DEFAULT_NUM_DISTINCT). */
const DEFAULT_DISTINCT = 200;

/** Rows of `node`, roughly. */
export function rowsOf(node: Rel, builder: PlanBuilder): number {
  switch (node.op) {
    case "scan": {
      const rows = builder.rowsOf(node.tableId);
      return node.filter === null ? rows : rows / 3;
    }
    case "keyLookup":
      return Math.max(1, node.keys.length);
    case "indexRange":
      return builder.rowsOf(node.tableId) / (node.lower === null || node.upper === null ? 3 : 200);
    case "filter":
      return rowsOf(node.input, builder) / 3;
    case "aggregate":
      return node.groupBy.length === 0 ? 1 : rowsOf(node.input, builder);
    case "project":
    case "window":
    case "distinct":
      return rowsOf(node.input, builder);
    case "sort":
    case "limit": {
      const rows = rowsOf(node.input, builder);
      return node.limit?.kind === "const" ? Math.min(rows, node.limit.value) : rows;
    }
    case "join":
      return node.kind === "inner"
        ? Math.max(rowsOf(node.left, builder), rowsOf(node.right, builder))
        : rowsOf(node.left, builder);
    default:
      return DEFAULT_TABLE_ROWS;
  }
}

/** Distinct values of `node`'s column `index`, or null when unknown. */
function distinctOf(node: Rel, index: number, builder: PlanBuilder): number | null {
  switch (node.op) {
    case "scan":
    case "indexRange":
    case "keyLookup": {
      const table = builder.catalog.table(node.tableId);
      const id = node.columns[index];
      return table === undefined || id === undefined ? null : estimatedDistinct(table, id, builder);
    }
    case "project": {
      const expr = node.exprs[index];
      return expr?.op === "column" ? distinctOf(node.input, expr.index, builder) : null;
    }
    case "aggregate": {
      const from = node.groupBy[index];
      return from === undefined ? null : distinctOf(node.input, from, builder);
    }
    case "filter":
    case "window":
    case "distinct":
    case "sort":
      return distinctOf(node.input, index, builder);
    default:
      return null;
  }
}

/** The inner join with its sides exchanged; its output is the other side's columns first. */
export function swapped(node: JoinRel): JoinRel {
  const left = node.left.output.length;
  const right = node.right.output.length;
  const { skipEmptyProbe, ...rest } = node;
  void skipEmptyProbe;
  return {
    ...rest,
    left: node.right,
    right: node.left,
    leftKeys: node.rightKeys,
    rightKeys: node.leftKeys,
    residual:
      node.residual === null
        ? null
        : mapColumns(node.residual, (index) => (index < left ? index + right : index - left)),
    output: [...node.right.output, ...node.left.output],
  };
}

/** Whether `node`'s pairs far outnumber its rows, so sorting its left side is worth it. */
function manyPairs(node: JoinRel, builder: PlanBuilder): boolean {
  const left = rowsOf(node.left, builder);
  const right = rowsOf(node.right, builder);
  let keys = 1;
  for (const key of node.leftKeys) {
    const distinct = key.op === "column" ? distinctOf(node.left, key.index, builder) : null;
    keys *= distinct ?? DEFAULT_DISTINCT;
  }
  builder.dependsOnStatistics();
  return (left * right) / Math.max(1, Math.min(keys, left)) >= SWAP_PAIRS * (left + right);
}

/** A tagged input and, when its columns moved, where each one went. */
interface Tagged {
  readonly rel: Rel;
  readonly moved: ((index: number) => number) | null;
}

/** One sort key of the pairs: a column, and the end of it that comes first. */
interface OrderKey {
  readonly index: number;
  readonly end: Nearest["end"];
}

/** Whether output column `index` of `node` has one value in all pairs of a row of its left side. */
function sharedByPairs(node: JoinRel, index: number): boolean {
  const width = node.left.output.length;
  return (
    (index >= 0 && index < width) ||
    node.rightKeys.some(
      (key, position) =>
        key.op === "column" &&
        node.leftKeys[position]?.op === "column" &&
        sameColumn(node.right, key.index, index - width),
    )
  );
}

/** `node` marked, when its pairs, grouped by `group` and in `order`, only matter at one end. */
function markedFor(
  node: JoinRel,
  order: readonly OrderKey[],
  group: readonly number[],
  rows: number,
): JoinRel | null {
  if (!group.every((index) => sharedByPairs(node, index))) return null;
  const first = order.find(({ index }) => !sharedByPairs(node, index));
  return first === undefined ? null : marked(node, first.index, { end: first.end, rows });
}

/**
 * `node` with its join told that only the first `rows` pairs per left row matter in `order`, when
 * `group` are columns its pairs share; or null.
 */
function tagged(
  node: Rel,
  order: readonly OrderKey[],
  group: readonly number[],
  rows: number,
  builder: PlanBuilder,
): Tagged | null {
  if (node.op === "project") {
    const from = (index: number): number => {
      const expr = node.exprs[index];
      return expr?.op === "column" ? expr.index : -1;
    };
    const input = tagged(
      node.input,
      order.map(({ index, end }) => ({ index: from(index), end })),
      group.map(from),
      rows,
      builder,
    );
    if (input === null) return null;
    const { rel, moved } = input;
    const exprs = moved === null ? node.exprs : node.exprs.map((expr) => mapColumns(expr, moved));
    return { rel: { ...node, input: rel, exprs }, moved: null };
  }
  if (node.op !== "join" || (node.kind !== "inner" && node.kind !== "left")) return null;
  if (node.residual === null) return null;
  const join = markedFor(node, order, group, rows);
  if (join !== null) return { rel: join, moved: null };
  if (node.kind !== "inner") return null;
  const width = node.left.output.length;
  const right = node.right.output.length;
  const moved = (index: number) =>
    index < 0 ? index : index < width ? index + right : index - width;
  const other = markedFor(
    swapped(node),
    order.map(({ index, end }) => ({ index: moved(index), end })),
    group.map(moved),
    rows,
  );
  return other === null || !manyPairs(node, builder) ? null : { rel: other, moved };
}

/** `node` marked, when its whole residual bounds its output column `key` of the build side. */
function marked(node: JoinRel, key: number, nearest: Nearest): JoinRel | null {
  const width = node.left.output.length;
  if (key < width) return null;
  const shape = node.residual === null ? null : joinRangeShape(node.residual, width);
  if (shape?.whole !== true || shape.key.op !== "column") return null;
  // Lowering may project the compared column and the selected one apart.
  if (!sameColumn(node.right, shape.key.index - width, key - width)) return null;
  return { ...node, nearest };
}

/** As `tagged`, with `node`'s own column order. */
function taggedInput(
  node: Rel,
  order: readonly OrderKey[],
  group: readonly number[],
  rows: number,
  builder: PlanBuilder,
): Rel | null {
  const found = tagged(node, order, group, rows, builder);
  if (found === null) return null;
  const { rel, moved } = found;
  if (moved === null) return rel;
  const exprs = node.output.map(({ type }, index) => column(moved(index), type));
  return { op: "project", id: builder.id(), input: rel, exprs, output: node.output };
}

/** The most rows per partition that `predicate` keeps of rank column `rank`, or null. */
function limitOf(predicate: ScalarExpr, rank: (index: number) => boolean): number | null {
  if (predicate.op === "and") {
    for (const arg of predicate.args) {
      const limit = limitOf(arg, rank);
      if (limit !== null) return limit;
    }
    return null;
  }
  if (predicate.op !== "compare" || predicate.left.op !== "column") return null;
  if (!rank(predicate.left.index)) return null;
  const value = integerLiteralValue(predicate.right);
  if (value === null || value < 1n || value > BigInt(MOST_ROWS)) return null;
  const { cmp } = predicate;
  return cmp === "<=" || cmp === "=" ? Number(value) : cmp === "<" ? Number(value) - 1 : null;
}

/** The most rows per partition that `filter` keeps by the first function of `window`, or null. */
export function rankLimit(
  filter: Extract<Rel, { op: "filter" }>,
  window: Extract<Rel, { op: "window" }>,
): number | null {
  /** The window's output column that shows as `index` above `below`, or −1. */
  const trace = (below: Rel, index: number): number => {
    if (below.op !== "project") return index;
    const expr = below.exprs[index];
    return expr?.op === "column" ? trace(below.input, expr.index) : -1;
  };
  const rank = window.input.output.length;
  return limitOf(filter.predicate, (index) => trace(filter.input, index) === rank);
}

/** The column and end that all of `node`'s aggregates are the extreme of, or null. */
export function extremeColumn(node: Extract<Rel, { op: "aggregate" }>): OrderKey | null {
  const [first] = node.aggregates;
  const arg = first?.args[0];
  if (
    node.groupingSets !== null ||
    first === undefined ||
    (first.fn !== "min" && first.fn !== "max") ||
    arg?.op !== "column" ||
    !node.aggregates.every(
      (call) =>
        call.fn === first.fn &&
        call.filter === null &&
        call.args[0]?.op === "column" &&
        call.args[0].index === arg.index,
    )
  )
    return null;
  return { index: arg.index, end: first.fn === "min" ? "lowest" : "highest" };
}

function ofAggregate(node: Extract<Rel, { op: "aggregate" }>, builder: PlanBuilder): Rel {
  const order = extremeColumn(node);
  if (order === null) return node;
  const input = taggedInput(node.input, [order], node.groupBy, 1, builder);
  return input === null ? node : { ...node, input };
}

function ofRank(node: Extract<Rel, { op: "filter" }>, builder: PlanBuilder): Rel {
  let window: Rel = node.input;
  while (window.op === "project") window = window.input;
  if (window.op !== "window" || window.functions.length !== 1) return node;
  const [call] = window.functions;
  if (call?.fn !== "row_number" && call?.fn !== "rank") return node;
  const order: OrderKey[] = [];
  for (const { expr, direction } of window.orderBy) {
    if (expr.op !== "column") break;
    order.push({ index: expr.index, end: direction === "asc" ? "lowest" : "highest" });
  }
  const limit = rankLimit(node, window);
  if (limit === null || limit < 1) return node;
  const input = taggedInput(window.input, order, window.partitionBy, limit, builder);
  if (input === null) return node;
  const replaced = { ...window, input };
  const rebuild = (below: Rel): Rel => (below === window ? replaced : mapInputs(below, rebuild));
  return { ...node, input: rebuild(node.input) };
}

/** `rel` with the joins marked whose pairs only matter at one end of a range. */
export function markNearestRows(rel: Rel, builder: PlanBuilder): Rel {
  const node =
    rel.op === "aggregate"
      ? ofAggregate(rel, builder)
      : rel.op === "filter"
        ? ofRank(rel, builder)
        : rel;
  return mapInputs(node, (input) => markNearestRows(input, builder));
}
