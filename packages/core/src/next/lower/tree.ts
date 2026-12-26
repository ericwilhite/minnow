/** Walks over the relational tree that rewrites share. */
import type { Rel, ScalarExpr } from "../ir/ir.js";

/** `node` over `map` of each input, by position; `node` itself when no input changes. */
export function mapInputs(node: Rel, map: (input: Rel, at: number) => Rel): Rel {
  switch (node.op) {
    case "scan":
    case "keyLookup":
    case "indexRange":
    case "input":
    case "values":
    case "workTableScan":
    case "cteScan":
      return node;
    case "join": {
      const left = map(node.left, 0);
      const right = map(node.right, 1);
      return left === node.left && right === node.right ? node : { ...node, left, right };
    }
    case "setOp": {
      const inputs = node.inputs.map(map);
      return inputs.some((input, at) => input !== node.inputs[at]) ? { ...node, inputs } : node;
    }
    case "recursive": {
      const base = map(node.base, 0);
      const step = map(node.step, 1);
      return base === node.base && step === node.step ? node : { ...node, base, step };
    }
    case "apply": {
      const outer = map(node.outer, 0);
      const inner = map(node.inner, 1);
      return outer === node.outer && inner === node.inner ? node : { ...node, outer, inner };
    }
    default: {
      const input = map(node.input, 0);
      return input === node.input ? node : { ...node, input };
    }
  }
}

/** Whether output columns `a` and `b` of `node` are projections of one column. */
export function sameColumn(node: Rel, a: number, b: number): boolean {
  if (a === b) return true;
  if (node.op !== "project") return false;
  const left = node.exprs[a];
  const right = node.exprs[b];
  return (
    left?.op === "column" &&
    right?.op === "column" &&
    sameColumn(node.input, left.index, right.index)
  );
}

/** The expressions `node` itself evaluates per row, its inputs' excluded. */
export function rowExpressions(node: Rel): readonly ScalarExpr[] {
  switch (node.op) {
    case "scan":
      return node.filter === null ? [] : [node.filter];
    case "filter":
      return [node.predicate];
    case "project":
      return node.exprs;
    case "values":
      return node.rows.flat();
    case "join": {
      const conditions = [node.filter ?? null, node.residual].filter((expr) => expr !== null);
      return [...node.leftKeys, ...node.rightKeys, ...conditions];
    }
    case "aggregate":
      return node.aggregates.flatMap((call) =>
        call.filter === null ? call.args : [...call.args, call.filter],
      );
    case "window":
      return node.functions.flatMap((call) => call.args);
    default:
      return [];
  }
}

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

/** What `expr` requires, condition by condition. */
export function conjunctsOf(expr: ScalarExpr | null): readonly ScalarExpr[] {
  if (expr === null) return [];
  return expr.op === "and" ? expr.args.flatMap(conjunctsOf) : [expr];
}

/** Structural identity (literals by value). */
/** `x IS TRUE` keeps the rows `x` does. */
export function conditionOf(expr: ScalarExpr): ScalarExpr {
  if (expr.op !== "distinctFrom" || !expr.negated) return expr;
  const { right } = expr;
  return right.op === "literal" &&
    right.type.kind === "bool" &&
    right.value.validity === null &&
    right.value.data.layout === "bool" &&
    (right.value.data.values[0] ?? 0) % 2 === 1
    ? expr.left
    : expr;
}

export { identity } from "../ir/join-range.js";
