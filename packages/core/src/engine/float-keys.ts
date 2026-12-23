/**
 * Subqueries joined to a float column (next/ only).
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
    for (const join of block.joins) {
      groupAsFloat(block, join, spelling);
      if (join.on !== undefined)
        for (const condition of equalities(join.on)) groupAsFloat(block, condition, spelling);
    }
    for (const predicate of block.predicates)
      if (predicate.operator === "=") groupAsFloat(block, predicate, spelling);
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
  spelling: NonNullable<OptimizeOptions["spelling"]>,
): void {
  for (const [key, value] of [
    [left, right],
    [right, left],
  ] as const) {
    if (key.kind !== "column") continue;
    for (const { alias, derived } of block.joins) {
      if (derived === undefined || !key.reference.startsWith(`${alias}.`)) continue;
      const item = derived.select.find(
        (output) => isMinted(output.alias) && key.reference === `${alias}.${output.alias}`,
      );
      if (item === undefined) continue;
      const own = JSON.stringify(item.expression);
      const at = derived.groupBy.findIndex((group) => JSON.stringify(group) === own);
      if (at === -1 || !isFloatSpelling(spelling(block, value))) continue;
      // A type that has no `=` with a float keeps its value, and the comparison its error.
      item.expression = { kind: "call", name: FLOAT_KEY, arguments: [item.expression] };
      derived.groupBy[at] = clonePlanTree(item.expression);
    }
  }
}
