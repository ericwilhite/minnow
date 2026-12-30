/**
 * Aggregates over DISTINCT arguments in groups: `sum(DISTINCT q) … GROUP BY k` reads the rows of
 * `SELECT k, q … GROUP BY k, q`. The inner grouping removes the repeats in a hash table, which
 * costs a small part of a sort of every group's values. `sum`, `avg` and `count` are then ordinary
 * aggregates; an aggregate that keeps its values in order stays DISTINCT, over fewer rows.
 *
 * The values read are the same, so an overflow is found as before. A row stands for its repeats
 * only where equal values cannot be told apart, and a sum of floats depends on its order, so both
 * the keys and the arguments must be of other types.
 */
import type { AggregateCall, OutputColumn, Rel } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { hasCanonicalEquality } from "./aggregate-pushdown.js";
import { mapColumns } from "./plan.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;

/** Aggregates of a set of values, whose order does not matter. */
const OF_A_SET = new Set(["sum", "avg", "count"]);
/** Aggregates that put DISTINCT values in order. */
const IN_ORDER = new Set(["string_agg", "array_agg", "json_agg", "jsonb_agg"]);

const interchangeable = (type: PhysicalType | undefined): boolean =>
  type !== undefined &&
  (type.kind === "decimal" ? type.scale !== null : hasCanonicalEquality(type));

const isConstant = (input: Rel, index: number): boolean =>
  input.op === "project" && input.exprs[index]?.op === "literal";

/** Every aggregate has a projected argument of its own: finds the first that is the same column. */
function sameColumns(input: Rel): (index: number) => number {
  if (input.op !== "project") return (index) => index;
  const first = new Map<number, number>();
  input.exprs.forEach((expr, index) => {
    if (expr.op === "column" && !first.has(expr.index)) first.set(expr.index, index);
  });
  return (index) => {
    const expr = input.exprs[index];
    return expr?.op === "column" ? (first.get(expr.index) ?? index) : index;
  };
}

/** The rewritten aggregate, or `rel` itself where the rule does not hold or `count` alone reads it. */
export function groupDistinctArguments(rel: AggregateRel, nextId: () => number): AggregateRel {
  const { aggregates, groupBy, input } = rel;
  if (
    rel.groupingSets !== null ||
    groupBy.length === 0 ||
    // Counting distinct values has a state of its own.
    aggregates.every(({ fn }) => fn === "count")
  )
    return rel;
  const same = sameColumns(input);
  /** The arguments every call reads. Rows of two sets of them would repeat a value of either. */
  let read: ReadonlySet<number> | null = null;
  const constants = new Set<number>();
  for (const call of aggregates) {
    if (!call.distinct || call.filter !== null || call.args.length === 0) return rel;
    if (!OF_A_SET.has(call.fn) && !IN_ORDER.has(call.fn)) return rel;
    const own = new Set<number>();
    for (const arg of call.args) {
      if (arg.op !== "column") return rel;
      // A constant, such as a delimiter, makes no more rows.
      if (isConstant(input, arg.index)) constants.add(arg.index);
      else own.add(same(arg.index));
    }
    if (
      call.orderBy.some(
        ({ expr }) =>
          expr.op !== "column" || !(constants.has(expr.index) || own.has(same(expr.index))),
      )
    )
      return rel;
    if (read !== null && !(own.size === read.size && [...own].every((x) => read?.has(x))))
      return rel;
    read = own;
  }
  const keys = [...new Set([...groupBy, ...(read ?? []), ...constants])];
  if (!keys.every((index) => interchangeable(input.output[index]?.type))) return rel;
  const output: OutputColumn[] = [];
  for (const index of keys) {
    const from = input.output[index];
    if (from === undefined) return rel;
    output.push(from);
  }
  const once: AggregateRel = {
    op: "aggregate",
    id: nextId(),
    input,
    groupBy: keys,
    groupingSets: null,
    aggregates: [],
    output,
  };
  const places = new Map(keys.map((index, place) => [index, place]));
  const place = (index: number): number => places.get(index) ?? places.get(same(index)) ?? -1;
  return {
    ...rel,
    input: once,
    groupBy: groupBy.map(place),
    aggregates: aggregates.map((call): AggregateCall => ({
      ...call,
      distinct: !OF_A_SET.has(call.fn),
      args: call.args.map((arg) => mapColumns(arg, place)),
      orderBy: call.orderBy.map((key) => ({ ...key, expr: mapColumns(key.expr, place) })),
    })),
  };
}
