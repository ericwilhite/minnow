/**
 * WITH RECURSIVE for next/: splits the query of a recursive CTE into its non-recursive and
 * recursive terms, and refuses the places PostgreSQL refuses a reference to the CTE itself
 * (`checkWellFormedRecursion` and `parseCheckAggregates`). It reads the parsed blocks, before any
 * rewrite: an optimizer may turn an outer join into an inner one, but the refusal is of the text.
 *
 * Errors carry PostgreSQL's messages; `FRONT_END_STATES` (next/lower/errors.ts) gives their codes.
 */
import type { CompiledQuery, Expression, SetOperator, TableSource } from "../plan/model.js";
import {
  compoundSelectBlock,
  forEachBlockExpression,
  forEachChildExpression,
  hasAggregate,
} from "./query.js";

/** Where a reference to the recursive CTE is not allowed; the text ends PostgreSQL's message. */
type Refused =
  "its non-recursive term" | "a subquery" | "an outer join" | "INTERSECT" | "EXCEPT" | null;

function checkReferences(
  name: string,
  reference: string,
  block: CompiledQuery,
  outer: Refused,
): void {
  const source = (from: TableSource, refused: Refused): void => {
    if (from.workTable === true && from.table === reference && refused !== null)
      throw new TypeError(
        `recursive reference to query "${name}" must not appear within ${refused}`,
      );
    if (from.derived !== undefined) checkReferences(name, reference, from.derived, refused);
    if (from.windowed !== undefined) checkReferences(name, reference, from.windowed.block, refused);
    if (from.recursive !== undefined) {
      checkReferences(name, reference, from.recursive.base, refused);
      checkReferences(name, reference, from.recursive.step, refused);
    }
    const { union } = from;
    // Left-associative: every operator reads the members before it as its left side.
    union?.blocks.forEach((member, index) => {
      let within = refused;
      if (index > 0 && union.ops[index - 1]?.startsWith("except") === true) within ??= "EXCEPT";
      for (const op of union.ops.slice(Math.max(0, index - 1)))
        if (op === "intersect all") within ??= "INTERSECT";
        else if (op === "except all") within ??= "EXCEPT";
      checkReferences(name, reference, member, within);
    });
  };
  const lastFull = block.joins.map((join) => join.full === true).lastIndexOf(true);
  source(block.base, lastFull >= 0 ? (outer ?? "an outer join") : outer);
  block.joins.forEach((join, index) => {
    source(join, join.kind === "left" || index <= lastFull ? (outer ?? "an outer join") : outer);
  });
  const expression = (node: Expression): void => {
    if (node.kind === "subquery" || node.kind === "exists")
      checkReferences(name, reference, node.block, outer ?? "a subquery");
    else forEachChildExpression(node, expression);
  };
  forEachBlockExpression(block, expression);
  if (
    [block.base, ...block.joins].some((from) => from.workTable === true && from.table === reference)
  )
    forEachBlockExpression(block, (node) => {
      if (hasAggregate(node))
        throw new TypeError(
          "aggregate functions are not allowed in a recursive query's recursive term",
        );
    });
}

/** `references`: how often the text of `body` names the CTE (a WITH inside may repeat a copy). */
export function splitRecursiveBody(
  name: string,
  reference: string,
  body: CompiledQuery,
  references: number,
  nextSequence: () => number,
): { base: CompiledQuery; step: CompiledQuery; all: boolean } {
  const union = body.base.union;
  const step = union?.blocks.at(-1),
    op = union?.ops.at(-1);
  if (union === undefined || step === undefined || (op !== "union" && op !== "union all"))
    throw new TypeError(
      `recursive query "${name}" does not have the form non-recursive-term UNION [ALL] recursive-term`,
    );
  const members = union.blocks.slice(0, -1),
    ops: SetOperator[] = union.ops.slice(0, -1);
  for (const member of members) checkReferences(name, reference, member, "its non-recursive term");
  checkReferences(name, reference, step, null);
  if (references > 1)
    throw new TypeError(`recursive reference to query "${name}" must not appear more than once`);
  for (const [clause, present] of [
    ["ORDER BY", body.orderBy.length > 0],
    ["OFFSET", body.offset !== undefined || body.offsetParameter !== undefined],
    ["LIMIT", body.limit !== undefined || body.limitParameter !== undefined],
  ] as const)
    if (present) throw new TypeError(`${clause} in a recursive query is not implemented`);
  const [first] = members;
  return {
    base:
      members.length === 1 && first !== undefined
        ? first
        : compoundSelectBlock("(cte)", members, ops, { orderBy: [] }, nextSequence),
    step,
    all: op === "union all",
  };
}
