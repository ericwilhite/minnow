/**
 * Subqueries joined to a float column.
 *
 * The rewrites of a correlated subquery, and of an IN, join the subquery's rows grouped by the
 * columns they are joined by, so a row finds one group at most. Comparing a BIGINT or a NUMERIC
 * with a float makes it a float, and two values of it can be the same float: a row would find two
 * groups. Such a column is a float here before it is grouped.
 */
import type { CompiledQuery, Expression, Predicate } from "../plan/model.js";
import { isMinted } from "./minted-names.js";
import { isFloatSpelling, type OptimizeOptions } from "./optimizer.js";
import {
  clonePlanTree,
  FLOAT_KEY,
  forEachBlockExpression,
  forEachChildExpression,
  forEachNestedBlock,
} from "./query.js";

export function groupFloatKeysAsFloats(
  plan: CompiledQuery,
  spelling: NonNullable<OptimizeOptions["spelling"]>,
): void {
  const visit = (block: CompiledQuery): void => {
    let groupedDerived: Map<string, CompiledQuery> | undefined;
    for (const join of block.joins) {
      if (join.derived !== undefined && join.derived.groupBy.length > 0) {
        groupedDerived ??= new Map();
        groupedDerived.set(join.alias, join.derived);
      }
    }
    if (groupedDerived !== undefined) {
      for (const join of block.joins) {
        groupAsFloat(block, join, groupedDerived, spelling);
        if (join.on !== undefined)
          for (const condition of equalities(join.on))
            groupAsFloat(block, condition, groupedDerived, spelling);
      }
      for (const predicate of block.predicates)
        if (predicate.operator === "=") groupAsFloat(block, predicate, groupedDerived, spelling);
    }
    forEachNestedBlock(block, visit);
    forEachBlockExpression(block, visitExpression);
  };
  const visitExpression = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") visit(expression.block);
    else forEachChildExpression(expression, visitExpression);
  };
  visit(plan);
}

function equalities(expression: Expression): Array<Extract<Expression, { kind: "condition" }>> {
  if (expression.kind === "logical")
    return [...equalities(expression.left), ...equalities(expression.right)];
  return expression.kind === "condition" && expression.operator === "=" ? [expression] : [];
}

/** Of `left = right`: where one is a float and the other a group's key, makes the key a float. */
function groupAsFloat(
  block: CompiledQuery,
  { left, right }: Pick<Predicate, "left" | "right">,
  groupedDerived: ReadonlyMap<string, CompiledQuery>,
  spelling: NonNullable<OptimizeOptions["spelling"]>,
): void {
  for (const [key, value] of [
    [left, right],
    [right, left],
  ] as const) {
    if (key.kind !== "column") continue;
    const dot = key.reference.indexOf(".");
    if (dot === -1) continue;
    const alias = key.reference.slice(0, dot);
    const derived = groupedDerived.get(alias);
    if (derived === undefined) continue;
    const colName = key.reference.slice(dot + 1);
    if (!isMinted(colName)) continue;
    const item = derived.select.find((output) => output.alias === colName);
    if (item === undefined || !isFloatSpelling(spelling(block, value))) continue;
    const own = JSON.stringify(item.expression);
    const at = derived.groupBy.findIndex((group) => JSON.stringify(group) === own);
    if (at === -1) continue;
    // A type that has no `=` with a float keeps its value, and the comparison its error.
    item.expression = { kind: "call", name: FLOAT_KEY, arguments: [item.expression] };
    derived.groupBy[at] = clonePlanTree(item.expression);
  }
}
