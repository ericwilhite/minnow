/** FTS requires a task-sliced document loop; scalar kernels remain demand-sensitive. */
import type { ScalarExpr } from "./ir.js";
import { operandsOf } from "./operands.js";

export function ftsExpression(expr: ScalarExpr): boolean {
  if (expr.op === "call" && expr.fn === "fts_match") return true;
  return operandsOf(expr).some(ftsExpression);
}
