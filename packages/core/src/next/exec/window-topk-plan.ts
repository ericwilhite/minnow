/** A sole immutable ranking upper-bound can discard rows before window materialization.
 * `row_number` keeps k rows, `rank` keeps all boundary peers at rank <= k, and `dense_rank`
 * keeps all rows in the top k distinct peer groups. Keep the actual filter; this helper only
 * provides an additional executor bound.
 */
import type { Rel, ScalarExpr } from "../ir/ir.js";
import type { FlatVector } from "../vector/vector.js";

const MAX_TOP_K = 1_000_000;

export type RankingBound =
  | { readonly kind: "const"; readonly k: number }
  | { readonly kind: "param"; readonly slot: number; readonly strict: boolean };

function vectorInteger(vector: FlatVector): number | null {
  if (vector.validity !== null && ((vector.validity[0] ?? 0) & 1) === 0) return null;
  const data = vector.data;
  const value =
    data.layout === "i32"
      ? data.values[0]
      : data.layout === "int64"
        ? data.values.values[0]
        : undefined;
  const n = typeof value === "bigint" ? Number(value) : value;
  return n !== undefined && Number.isSafeInteger(n) && n > 0 && n <= MAX_TOP_K ? n : null;
}

function boundFrom(
  expr: ScalarExpr,
  strict: boolean,
  placeholderCount: number,
): RankingBound | null {
  if (expr.op === "literal") {
    const n = vectorInteger(expr.value);
    if (n === null) return null;
    const k = n - (strict ? 1 : 0);
    return k > 0 ? { kind: "const", k } : null;
  }
  const inner =
    expr.op === "cast" &&
    expr.assignment !== true &&
    expr.type.kind === "int64" &&
    (expr.input.type.kind === "int32" || expr.input.type.kind === "int64")
      ? expr.input
      : expr;
  if (
    inner.op === "param" &&
    inner.slot >= 0 &&
    inner.slot < placeholderCount &&
    (inner.type.kind === "int32" || inner.type.kind === "int64")
  ) {
    return { kind: "param", slot: inner.slot, strict };
  }
  return null;
}

/** Resolves a ranking bound against execution-bound parameters, or undefined when unbounded. */
export function resolveRankingBound(
  bound: RankingBound | undefined,
  slots: readonly FlatVector[] | undefined,
): number | undefined {
  if (bound === undefined) return undefined;
  if (bound.kind === "const") return bound.k;
  const vector = slots?.[bound.slot];
  if (vector === undefined) return undefined;
  const n = vectorInteger(vector);
  if (n === null) return undefined;
  const k = n - (bound.strict ? 1 : 0);
  return k > 0 ? k : undefined;
}

export function rankingBounds(root: Rel, placeholderCount = 0): ReadonlyMap<number, RankingBound> {
  const bounds = new Map<number, RankingBound>();
  const uses = new Map<number, number>();
  const visit = (rel: Rel): void => {
    if (rel.op === "window") uses.set(rel.id, (uses.get(rel.id) ?? 0) + 1);
    if (rel.op === "filter" && rel.predicate.op === "compare") {
      const predicate = rel.predicate;
      const left = predicate.cmp === "<=" || predicate.cmp === "<";
      const right = predicate.cmp === ">=" || predicate.cmp === ">";
      const equal = predicate.cmp === "=";
      const column = left
        ? predicate.left
        : right
          ? predicate.right
          : equal
            ? predicate.left.op === "column"
              ? predicate.left
              : predicate.right
            : null;
      const limit = left
        ? predicate.right
        : right
          ? predicate.left
          : equal
            ? predicate.left.op === "column"
              ? predicate.right
              : predicate.left
            : null;
      const strict = predicate.cmp === "<" || predicate.cmp === ">";
      const candidate = limit === null ? null : boundFrom(limit, strict, placeholderCount);
      if (
        (left || right || equal) &&
        column !== null &&
        column.op === "column" &&
        candidate !== null
      ) {
        let input = rel.input,
          index = column.index;
        // Even an unrelated computed projection could throw or have an effect on discarded
        // rows. Only direct, row-preserving aliases may lie between filter and window.
        while (input.op === "project" && input.exprs.every((expr) => expr.op === "column")) {
          const expr = input.exprs[index];
          if (expr?.op !== "column") break;
          index = expr.index;
          input = input.input;
        }
        if (
          input.op === "window" &&
          input.functions.length === 1 &&
          index === input.input.output.length &&
          input.functions[0]?.frame === null &&
          (input.functions[0].fn === "rank" ||
            input.functions[0].fn === "row_number" ||
            input.functions[0].fn === "dense_rank")
        ) {
          const prev = bounds.get(input.id);
          if (prev === undefined) bounds.set(input.id, candidate);
          else if (prev.kind === "const" && candidate.kind === "const") {
            if (candidate.k < prev.k) bounds.set(input.id, candidate);
          } else if (candidate.kind === "const") {
            bounds.set(input.id, candidate);
          }
        }
      }
    }
    if (rel.op === "apply") {
      visit(rel.outer);
      visit(rel.inner);
    } else if (rel.op === "recursive") {
      visit(rel.base);
      visit(rel.step);
    } else {
      if ("input" in rel) visit(rel.input);
      if ("left" in rel) visit(rel.left);
      if ("right" in rel) visit(rel.right);
      if ("inputs" in rel) for (const input of rel.inputs) visit(input);
    }
  };
  visit(root);
  for (const [id, count] of uses) if (count !== 1) bounds.delete(id);
  return bounds;
}
