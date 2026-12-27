/** FTS requires a task-sliced document loop; scalar kernels remain demand-sensitive. */
import type { ScalarExpr } from "./ir.js";
import { someChildExpr } from "./json-expression.js";

export function ftsExpression(expr: ScalarExpr): boolean {
  if (expr.op === "call" && expr.fn === "fts_match") return true;
  return someChildExpr(expr, ftsExpression);
}
