/**
 * The either-or form of a join condition: an OR of equalities between the sides, as in
 * `ON a.phone = b.phone OR a.email = b.email`. No single hash key covers it, so the executor
 * looks each arm's equalities up on their own (exec/join-either.ts).
 *
 * Every arm needs at least one equality between a probe and a build operand; other conditions may
 * stand beside it (`a.x = b.x AND a.day < b.day`) and beside the OR. The executor tests the whole
 * condition on each pair it finds, so the shape only has to name pairs that could hold.
 */
import type { ScalarExpr } from "./ir.js";
import { jsonExpression } from "./json-expression.js";
import { conjunctsOf, sideOf } from "./join-range.js";
import type { PhysicalType } from "../types.js";

export interface JoinEitherShape {
  /** Per arm of the OR, the equalities a pair must meet for the arm to hold. */
  readonly arms: ReadonlyArray<
    ReadonlyArray<{ readonly probe: ScalarExpr; readonly build: ScalarExpr }>
  >;
  /**
   * Conditions that are not evaluated for a pair the lookups leave out, though the condition read
   * from left to right may reach them: conjuncts before the OR and beside the arms' equalities.
   */
  readonly skipped: readonly ScalarExpr[];
}

/** Arms above this many are left to the pair-by-pair condition. */
const MOST_ARMS = 16;

/** Types whose equal values the executor hashes alike. */
function hashable(type: PhysicalType): boolean {
  switch (type.kind) {
    case "json":
    case "array":
    case "interval":
    case "locator":
      return false;
    default:
      return true;
  }
}

/** Hash keys use C8 byte equality. Locale-aware equalities remain vector comparisons. */
export const byteCollation = (collation: string | null | undefined): boolean =>
  collation == null || ["C", "POSIX", "default", "ucs_basic"].includes(collation);

function disjunctsOf(expr: ScalarExpr, out: ScalarExpr[]): void {
  if (expr.op === "or") for (const arg of expr.args) disjunctsOf(arg, out);
  else out.push(expr);
}

function armsOf(expr: ScalarExpr, left: number, skipped: ScalarExpr[]): JoinEitherShape["arms"] {
  const disjuncts: ScalarExpr[] = [];
  disjunctsOf(expr, disjuncts);
  if (disjuncts.length < 2 || disjuncts.length > MOST_ARMS) return [];
  const arms: Array<JoinEitherShape["arms"][number]> = [];
  for (const disjunct of disjuncts) {
    const conjuncts: ScalarExpr[] = [];
    conjunctsOf(disjunct, conjuncts);
    const arm: Array<{ probe: ScalarExpr; build: ScalarExpr }> = [];
    for (const conjunct of conjuncts) {
      if (
        conjunct.op === "compare" &&
        conjunct.cmp === "=" &&
        byteCollation(conjunct.collation) &&
        conjunct.left.type.kind === conjunct.right.type.kind &&
        hashable(conjunct.left.type) &&
        !jsonExpression(conjunct)
      ) {
        const l = sideOf(conjunct.left, left);
        const r = sideOf(conjunct.right, left);
        if (l === "probe" && r === "build") {
          arm.push({ probe: conjunct.left, build: conjunct.right });
          continue;
        }
        if (l === "build" && r === "probe") {
          arm.push({ probe: conjunct.right, build: conjunct.left });
          continue;
        }
      }
      skipped.push(conjunct);
    }
    if (arm.length === 0) return [];
    arms.push(arm);
  }
  return arms;
}

/** The either-or form of `condition` over `left` probe columns ++ build columns, or null. */
export function joinEitherShape(condition: ScalarExpr, left: number): JoinEitherShape | null {
  const conjuncts: ScalarExpr[] = [];
  conjunctsOf(condition, conjuncts);
  const before: ScalarExpr[] = [];
  for (const conjunct of conjuncts) {
    if (conjunct.op === "or") {
      const skipped: ScalarExpr[] = [];
      const arms = armsOf(conjunct, left, skipped);
      if (arms.length > 0) return { arms, skipped: [...before, ...skipped] };
    }
    before.push(conjunct);
  }
  return null;
}
