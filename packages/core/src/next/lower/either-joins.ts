/**
 * Marks the joins whose condition is an OR of equalities between the sides (`ON a.x = b.x OR
 * a.y = b.y`), which the executor may look up arm by arm (ir/join-either.ts).
 *
 * PostgreSQL reads such a condition for every pair, so an error in it is reported whichever pair
 * raises it. The mark is left off when a condition that pairs without a match would skip can fail.
 */
import type { Rel } from "../ir/ir.js";
import { joinEitherShape } from "../ir/join-either.js";
import { isNonThrowingPureExpr } from "./aggregate-pushdown.js";
import { mapInputs } from "./tree.js";

export function markEitherJoins(rel: Rel, initSlots: ReadonlySet<number>): Rel {
  const node = mapInputs(rel, (input) => markEitherJoins(input, initSlots));
  if (node.op !== "join" || node.kind === "mark" || node.residual === null) return node;
  const shape = joinEitherShape(node.residual, node.left.output.length);
  return shape?.skipped.every((expr) => isNonThrowingPureExpr(expr, initSlots)) === true
    ? { ...node, either: true }
    : node;
}
