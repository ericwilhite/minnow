/**
 * The range form of a join condition: conjuncts that bound a value of one side (the build) by a
 * value of the other (the probe), as in `o.at >= d.day AND o.at < d.day + INTERVAL '1 day'`. The
 * executor sorts the build rows by such a value and searches them (exec/join-range.ts), so
 * lowering keeps these conjuncts on the join.
 *
 * An operand is a whole expression over one side: columns, constants, casts, arithmetic. A
 * condition PostgreSQL's evaluation order guards (`CASE WHEN a THEN b ELSE FALSE END IS TRUE`, as
 * decorrelation writes `a AND b`) holds exactly when `a` and `b` do, so both sides of it count.
 */
import { VOLATILE_FUNCTIONS } from "./functions.js";
import type { ScalarExpr } from "./ir.js";
import { jsonExpression } from "./json-expression.js";
import type { PhysicalType } from "../types.js";

export type RangeCmp = "=" | "<" | "<=" | ">" | ">=";

export interface JoinRangeShape {
  /** The build operand to sort by. */
  readonly key: ScalarExpr;
  /** Its bounds: `key cmp probe`. */
  readonly bounds: ReadonlyArray<{ readonly cmp: RangeCmp; readonly probe: ScalarExpr }>;
  /** A bound on another build operand, from the end the key leaves open. */
  readonly other: {
    readonly cmp: RangeCmp;
    readonly probe: ScalarExpr;
    readonly build: ScalarExpr;
  } | null;
  /** The condition holds exactly when these bounds do. */
  readonly whole: boolean;
}

const FLIP: Readonly<Record<RangeCmp, RangeCmp>> = {
  "=": "=",
  "<": ">",
  "<=": ">=",
  ">": "<",
  ">=": "<=",
};

/** Types whose order is the order of a number. */
function numeric(type: PhysicalType): boolean {
  switch (type.kind) {
    case "int32":
    case "int64":
    case "float32":
    case "float64":
    case "decimal":
    case "date":
    case "time":
    case "timestamp":
      return true;
    default:
      return false;
  }
}

/** Calls `visit` on every expression node of `expr`; false as soon as one call is. */
function everyNode(expr: ScalarExpr, visit: (node: ScalarExpr) => boolean): boolean {
  const walk = (value: unknown): boolean => {
    if (typeof value !== "object" || value === null || ArrayBuffer.isView(value)) return true;
    if (Array.isArray(value)) return value.every(walk);
    if ("op" in value) {
      const node = value as ScalarExpr;
      if (!visit(node)) return false;
      if (node.op === "literal" || node.op === "param" || node.op === "column") return true;
    }
    return Object.values(value).every(walk);
  };
  return walk(expr);
}

/** The input columns `expr` reads. */
export function operandColumns(expr: ScalarExpr): readonly number[] {
  const columns = new Set<number>();
  everyNode(expr, (node) => {
    if (node.op === "column") columns.add(node.index);
    return true;
  });
  return [...columns];
}

/** The one side `expr` reads ("none": a constant), or null: both sides, or a volatile call. */
export function sideOf(expr: ScalarExpr, left: number): "probe" | "build" | "none" | null {
  let side: "probe" | "build" | "none" = "none";
  const single = everyNode(expr, (node) => {
    if (node.op === "call") return !VOLATILE_FUNCTIONS.has(node.fn);
    if (node.op !== "column") return true;
    const at = node.index < left ? "probe" : "build";
    if (side !== "none" && side !== at) return false;
    side = at;
    return true;
  });
  return single ? side : null;
}

/** Structural identity of an operand (literals by value). */
export function identity(expr: ScalarExpr): string {
  return JSON.stringify(expr, (_key, value: unknown) =>
    typeof value === "bigint"
      ? `${value.toString()}n`
      : typeof value === "number" && (!Number.isFinite(value) || Object.is(value, -0))
        ? `#${Object.is(value, -0) ? "-0" : String(value)}`
        : value,
  );
}

function booleanLiteral(expr: ScalarExpr): boolean | null {
  return expr.op === "literal" && expr.value.validity === null && expr.value.data.layout === "bool"
    ? expr.value.data.values[0] === 1
    : null;
}

/** The conditions that must all hold for `expr` to be TRUE, and only those. */
export function conjunctsOf(expr: ScalarExpr, out: ScalarExpr[]): void {
  if (expr.op === "and") {
    for (const arg of expr.args) conjunctsOf(arg, out);
    return;
  }
  if (expr.op === "distinctFrom" && expr.negated) {
    const { left, right } = expr;
    // A column is never distinct from itself.
    if (left.op === "column" && right.op === "column" && left.index === right.index) return;
    if (booleanLiteral(right) === true) {
      const branch =
        left.op === "case" && left.branches.length === 1 ? left.branches[0] : undefined;
      if (left.op !== "case") {
        conjunctsOf(left, out);
        return;
      }
      if (
        branch !== undefined &&
        (left.otherwise === null || booleanLiteral(left.otherwise) === false)
      ) {
        conjunctsOf(branch.when, out);
        conjunctsOf(branch.then, out);
        return;
      }
    }
  }
  out.push(expr);
}

/** The range form of `condition` over `left` probe columns ++ build columns, or null. */
export function joinRangeShape(condition: ScalarExpr, left: number): JoinRangeShape | null {
  interface Found {
    readonly cmp: RangeCmp;
    readonly probe: ScalarExpr;
    readonly build: ScalarExpr;
  }
  const conjuncts: ScalarExpr[] = [];
  conjunctsOf(condition, conjuncts);
  const groups = new Map<string, Map<string, Found>>();
  let whole = true;
  for (const expr of conjuncts) {
    const l = expr.op === "compare" ? sideOf(expr.left, left) : null;
    const r = expr.op === "compare" ? sideOf(expr.right, left) : null;
    if (
      expr.op !== "compare" ||
      expr.cmp === "<>" ||
      !numeric(expr.left.type) ||
      expr.left.type.kind !== expr.right.type.kind ||
      l === null ||
      r === null ||
      l === r ||
      (l !== "build" && r !== "build") ||
      jsonExpression(expr)
    ) {
      whole = false;
      continue;
    }
    const found: Found =
      l === "build"
        ? { cmp: expr.cmp, probe: expr.right, build: expr.left }
        : { cmp: FLIP[expr.cmp], probe: expr.left, build: expr.right };
    const id = identity(found.build);
    const group = groups.get(id) ?? new Map<string, Found>();
    groups.set(id, group.set(`${found.cmp} ${identity(found.probe)}`, found));
  }
  const all = [...groups.values()].map((group) => [...group.values()]);
  const lower = (bound: Found): boolean => bound.cmp !== "<" && bound.cmp !== "<=";
  const upper = (bound: Found): boolean => bound.cmp !== ">" && bound.cmp !== ">=";
  const bounds = all.find((group) => group.some(lower) && group.some(upper)) ?? all[0];
  const first = bounds?.[0];
  if (bounds === undefined || first === undefined) return null;
  const open = !bounds.some(upper) ? upper : !bounds.some(lower) ? lower : null;
  const other =
    open === null
      ? null
      : (all.flatMap((group) => (group === bounds ? [] : group)).find(open) ?? null);
  const used = bounds.length + (other === null ? 0 : 1);
  return {
    key: first.build,
    bounds,
    other,
    whole: whole && used === all.reduce((sum, group) => sum + group.length, 0),
  };
}
