/**
 * Float totals below a join. A group that the join drops may hold values whose total overflows,
 * where PostgreSQL never adds them. The total gives NULL there (`AggregateCall.overflow`), a count
 * beside it tells that from a group without values, and the error is raised above the join, for
 * the groups that are left.
 */
import { mint } from "../../engine/minted-names.js";
import { KEEP_VALUE, KEPT_ERROR_SEPARATOR, RAISE_KEPT } from "../ir/functions.js";
import type { AggregateCall, OutputColumn, Rel, ScalarExpr, WindowCall } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { integerLiteral, textLiteral } from "./literals.js";
import { at, column, required } from "./plan.js";
import { identity } from "./tree.js";

type AggregateRel = Extract<Rel, { op: "aggregate" }>;

export const BOOL: PhysicalType = { kind: "bool" };
export const TEXT: PhysicalType = { kind: "text" };
const INT8: PhysicalType = { kind: "int64" };

export const call = (fn: string, type: PhysicalType, ...args: ScalarExpr[]): ScalarExpr => ({
  op: "call",
  fn,
  type,
  args,
});
export const isNull = (arg: ScalarExpr, negated = false): ScalarExpr => ({
  op: "isNull",
  arg,
  negated,
  type: BOOL,
});

/** The first of `errors` there is. */
export const anyOf = (errors: readonly ScalarExpr[]): ScalarExpr =>
  errors.length === 1 ? at(errors, 0) : { op: "call", fn: "coalesce", type: TEXT, args: errors };

/** `value`, or the first of `errors` there is. */
export function raising(value: ScalarExpr, errors: readonly ScalarExpr[]): ScalarExpr {
  if (errors.length === 0) return value;
  const error = anyOf(errors);
  if (value.op === "call" && value.fn === RAISE_KEPT) {
    const [, raised] = value.args;
    if (raised !== undefined && identity(raised) === identity(error)) return value;
  }
  return call(RAISE_KEPT, value.type, value, error);
}

const TOTALS: ReadonlySet<string> = new Set([
  "sum",
  "avg",
  "var_pop",
  "var_samp",
  "stddev_pop",
  "stddev_samp",
]);
const OVERFLOW = textLiteral(
  ["MINNOW_NUMERIC_OUT_OF_RANGE", "22003", "value out of range: overflow"].join(
    KEPT_ERROR_SEPARATOR,
  ),
);

/** The calls of an aggregate to come, and its columns: `added` appends one, or finds its like. */
export class Calls {
  readonly calls: AggregateCall[] = [];
  readonly output: OutputColumn[];
  readonly #known = new Map<string, number>();
  constructor(readonly agg: AggregateRel) {
    this.output = agg.output.slice(0, agg.groupBy.length);
  }
  added(next: AggregateCall, like?: OutputColumn): ScalarExpr {
    const key = like === undefined ? this.#known.get(JSON.stringify(shapeOf(next))) : undefined;
    if (key !== undefined) return column(key, next.type);
    const index = this.output.length;
    this.calls.push(next);
    this.output.push(like ?? { name: mint("aggregate", index), type: next.type, nullable: true });
    this.#known.set(JSON.stringify(shapeOf(next)), index);
    return column(index, next.type);
  }
  /** The new aggregate over `input`. */
  over(input: Rel): AggregateRel {
    return { ...this.agg, input, aggregates: this.calls, output: this.output };
  }
}
const shapeOf = (next: AggregateCall): unknown => [
  next.fn,
  next.args.map(identity),
  next.distinct,
  next.filter === null ? null : identity(next.filter),
  next.orderBy.length === 0 ? null : next.orderBy.map((key) => identity(key.expr)),
  next.overflow ?? null,
];

export const plainCall = (
  fn: AggregateCall["fn"],
  arg: ScalarExpr,
  type: PhysicalType,
  filter: ScalarExpr | null,
  distinct = false,
): AggregateCall => ({ fn, args: [arg], distinct, filter, orderBy: [], type });

/** A float total (SUM, AVG, a variance): the one aggregate over plain values that overflows. */
export const overflows = ({ fn, args }: AggregateCall | WindowCall): boolean =>
  TOTALS.has(fn) && (args[0]?.type.kind === "float64" || args[0]?.type.kind === "float32");

/**
 * Adds `total` to `calls` without its error; returns its value and the overflow's error, over the output.
 * `present`: holds for the rows above that have a group, where every group has a value of the
 * argument; so NULL is the overflow there, and nothing is counted. Null: no such condition.
 */
export function addTotal(
  calls: Calls,
  total: AggregateCall,
  like: OutputColumn,
  present: readonly ScalarExpr[] | null,
): { readonly value: ScalarExpr; readonly overflow: ScalarExpr } {
  const value = calls.added({ ...total, overflow: "null" }, { ...like, nullable: true });
  const counted = (): ScalarExpr => {
    // A sample variance of one value is NULL.
    const least = total.fn.endsWith("_samp") ? 2n : 1n;
    return {
      op: "compare",
      cmp: ">=",
      left: calls.added(
        plainCall("count", at(total.args, 0), INT8, total.filter, total.distinct && least === 2n),
      ),
      right: required(integerLiteral(least, INT8)),
      collation: null,
      type: BOOL,
    };
  };
  const valued =
    present !== null &&
    total.filter === null &&
    !total.fn.endsWith("_samp") &&
    neverNull(at(total.args, 0), calls.agg.input);
  const args = [isNull(value), ...(valued ? present : [counted()])];
  const when: ScalarExpr = args.length === 1 ? isNull(value) : { op: "and", type: BOOL, args };
  return {
    value,
    overflow: { op: "case", branches: [{ when, then: OVERFLOW }], otherwise: null, type: TEXT },
  };
}

/**
 * `agg`, which has a key, whose float totals keep their overflow, and its output columns over it;
 * null when it has no such total.
 */
export function keepOverflow(
  agg: AggregateRel,
): { readonly agg: AggregateRel; readonly exprs: readonly ScalarExpr[] } | null {
  if (!agg.aggregates.some((next) => overflows(next) && next.overflow === undefined)) return null;
  const calls = new Calls(agg);
  const keys = calls.output.map(({ type }, index) => column(index, type));
  const values = agg.aggregates.map((next, index) => {
    const like = at(agg.output, agg.groupBy.length + index);
    if (!overflows(next) || next.overflow !== undefined) return calls.added(next, like);
    const { value, overflow } = addTotal(calls, next, like, []);
    return raising(value, [overflow]);
  });
  return { agg: calls.over(agg.input), exprs: [...keys, ...values] };
}

/** Functions of numbers that give NULL only for NULL. */
const ARITHMETIC: ReadonlySet<string> = new Set(["add", "sub", "mul", "div", "neg"]);

/**
 * Whether `expr` over the rows of `rel`, where it raises nothing, is never NULL: arithmetic on
 * NOT NULL columns of tables that no join has extended.
 */
export function neverNull(expr: ScalarExpr, rel: Rel): boolean {
  switch (expr.op) {
    case "literal":
      return expr.value.validity === null;
    case "cast":
      return neverNull(expr.input, rel);
    case "call":
      return (
        (ARITHMETIC.has(expr.fn) || expr.fn === KEEP_VALUE) &&
        expr.args.every((arg) => neverNull(arg, rel))
      );
    case "column":
      return filled(rel, expr.index);
    default:
      return false;
  }
}

function filled(rel: Rel, index: number): boolean {
  switch (rel.op) {
    case "scan":
    case "keyLookup":
    case "indexRange":
      return rel.output[index]?.nullable === false;
    case "filter":
      return filled(rel.input, index);
    case "project": {
      const expr = rel.exprs[index];
      return expr !== undefined && neverNull(expr, rel.input);
    }
    case "join": {
      if (rel.kind !== "inner") return false;
      const width = rel.left.output.length;
      return index < width ? filled(rel.left, index) : filled(rel.right, index - width);
    }
    default:
      return false;
  }
}
