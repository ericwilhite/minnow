/**
 * Columns that nothing reads.
 *
 *     SELECT s.id FROM (SELECT id, 10 / x AS share FROM items) s JOIN carts ON carts.item = s.id
 *
 * PostgreSQL leaves the unread columns of a subquery out, so an error in `share` fails no
 * statement. Here such an expression is NULL instead, and so is a float total that overflows; what
 * cannot raise stays as it is, and a volatile function runs. All columns count as read of a
 * subquery with DISTINCT or a set operation other than UNION ALL, of a CTE that PostgreSQL computes
 * whole, and of the rows of EXISTS where they still have their select list (quantified.ts).
 */
import type { AggregateCall, OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import { canRaise, isVolatile } from "./can-raise.js";
import { overflows } from "./float-totals.js";
import { nullLiteral } from "./literals.js";
import { columnsIn } from "./plan.js";
import { conjunctsOf, mapInputs } from "./tree.js";

/** Output columns that the relations above read; null: all of them. */
type Read = ReadonlySet<number> | null;

/** `read`, and the columns of `exprs`. */
function also(read: Read, exprs: readonly ScalarExpr[]): Read {
  if (read === null) return null;
  const all = new Set(read);
  for (const expr of exprs) columnsIn(expr, all);
  return all;
}

/** What a call reads of its rows. */
const inputsOf = ({ args, filter, orderBy }: AggregateCall): readonly ScalarExpr[] => [
  ...args,
  ...conjunctsOf(filter),
  ...orderBy.map((key) => key.expr),
];
/**
 * An unread `call` that raises no error of its own, or itself: a float total does not overflow,
 * and an object, which refuses a NULL key, is an array of its values.
 */
function quiet(call: AggregateCall): AggregateCall {
  if (overflows(call)) return { ...call, overflow: "null" };
  const fn = ARRAY_OF.get(call.fn);
  return fn === undefined ? call : { ...call, fn, args: call.args.slice(1), json: SKIPPED };
}
const ARRAY_OF: ReadonlyMap<string, AggregateCall["fn"]> = new Map([
  ["json_object_agg", "json_agg"],
  ["jsonb_object_agg", "jsonb_agg"],
]);
const SKIPPED = { skipNulls: true, unique: false, record: false };

/** `output`, where the columns `which` holds for take NULL. */
const withNulls = (output: readonly OutputColumn[], which: (index: number) => boolean) =>
  output.map((column, index) => (which(index) ? { ...column, nullable: true } : column));

/** `rel`, of whose output `above` is read, without the errors of the columns that are not. */
export function dropUnread(rel: Rel, all: ReadonlySet<number>, above: Read = null): Rel {
  const read = all.has(rel.id) ? null : above;
  const over = (columns: Read) => mapInputs(rel, (input) => dropUnread(input, all, columns));
  switch (rel.op) {
    case "project": {
      const unread = (expr: ScalarExpr, index: number): boolean =>
        read !== null && !read.has(index) && !isVolatile(expr);
      const raises = rel.exprs.map((expr, index) => unread(expr, index) && canRaise(expr));
      const exprs = raises.includes(true)
        ? rel.exprs.map((expr, index) => (raises[index] ? nullLiteral(expr.type) : expr))
        : rel.exprs;
      const used = rel.exprs.filter((expr, index) => !unread(expr, index));
      const input = dropUnread(rel.input, all, also(new Set(), used));
      if (input === rel.input && exprs === rel.exprs) return rel;
      const output = withNulls(rel.output, (index) => raises[index] === true);
      return { ...rel, input, exprs, output };
    }
    case "filter":
      return over(also(read, [rel.predicate]));
    case "limit":
      return over(read);
    case "sort": {
      const keys = rel.keys.map((key) => key.expr);
      return over(also(read, keys));
    }
    case "window": {
      if (read === null) return over(null);
      const width = rel.input.output.length;
      const unread = rel.functions.map((_, k) => !read.has(width + k));
      const args = rel.functions.flatMap((next, k) => (unread[k] ? [] : next.args));
      const keys = rel.orderBy.map((key) => key.expr);
      const below = new Set([...read, ...rel.partitionBy]);
      const next = over(also(below, [...args, ...keys]));
      const total = rel.functions.map((call, k) => unread[k] === true && overflows(call));
      if (next.op !== "window" || !total.includes(true)) return next;
      return {
        ...next,
        functions: next.functions.map((call, k) =>
          total[k] ? { ...call, args: call.args.map(({ type }) => nullLiteral(type)) } : call,
        ),
        output: withNulls(next.output, (index) => total[index - width] === true),
      };
    }
    case "setOp":
      return over(rel.kind === "union" && rel.all ? read : null);
    case "aggregate": {
      const width = rel.groupBy.length;
      const calls = rel.aggregates.map((call, k) =>
        read === null || read.has(width + k) ? call : quiet(call),
      );
      const used = rel.aggregates.filter((_, k) => read === null || read.has(width + k));
      const input = over(also(new Set(rel.groupBy), used.flatMap(inputsOf)));
      const changed = (k: number) => calls[k] !== rel.aggregates[k];
      if (input.op !== "aggregate" || !calls.some((_, k) => changed(k))) return input;
      const output = withNulls(rel.output, (index) => index >= width && changed(index - width));
      return { ...input, aggregates: calls, output };
    }
    case "join": {
      const width = rel.left.output.length;
      const pairs = also(read, [...conjunctsOf(rel.residual), ...conjunctsOf(rel.filter ?? null)]);
      let left: Read = null;
      let right: Read = null;
      if (pairs !== null) {
        const leftSet = new Set<number>();
        const rightSet = new Set<number>();
        for (const index of pairs) {
          if (index < width) leftSet.add(index);
          else rightSet.add(index - width);
        }
        for (const expr of rel.leftKeys) columnsIn(expr, leftSet);
        for (const expr of rel.rightKeys) columnsIn(expr, rightSet);
        left = leftSet;
        right = rightSet;
      }
      return mapInputs(rel, (input, at) => dropUnread(input, all, at === 0 ? left : right));
    }
    default:
      return over(null);
  }
}
