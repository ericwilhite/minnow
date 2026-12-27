import type { ScalarExpr } from "./ir.js";

/** The expressions `expr` is directly made of. */
export function operandsOf(expr: ScalarExpr): readonly ScalarExpr[] {
  switch (expr.op) {
    case "column":
    case "literal":
    case "param":
      return [];
    case "call":
    case "and":
    case "or":
      return expr.args;
    case "cast":
      return [expr.input];
    case "compare":
    case "distinctFrom":
      return [expr.left, expr.right];
    case "not":
    case "isNull":
      return [expr.arg];
    case "case": {
      const branches = expr.branches.flatMap((branch) => [branch.when, branch.then]);
      return expr.otherwise === null ? branches : [...branches, expr.otherwise];
    }
    case "inList":
      return [expr.arg, ...expr.list];
    case "like":
      return [expr.arg, expr.pattern];
  }
}
