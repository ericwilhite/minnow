/**
 * Runs UNION, INTERSECT and EXCEPT without ALL as a hash aggregation of their arms.
 *
 * The aggregation works on batches; the operator that counts copies (except.ts) works a row at a
 * time. That operator stays for:
 *
 * - the ALL forms, which need the counts;
 * - INTERSECT and EXCEPT over types whose equal values can print differently (-0, NUMERIC scale,
 *   intervals). They return the left arm's value, and after a spill only that operator still knows
 *   which row came first. A UNION may return either arm's;
 * - the spooled plan of a query with expanding expressions (expansion.ts), whose values may be
 *   as large as the cap allows: the operator holds fewer copies of one row.
 */
import type { OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";

const INT4: PhysicalType = { kind: "int32", bits: 32 };
const BOOL: PhysicalType = { kind: "bool" };
/** An arm's mark: the smallest and largest mark of a group say which arms have its row. */
const LEFT = 1,
  RIGHT = 2;
const markLiteral = (value: number): ScalarExpr => ({
  op: "literal",
  value: {
    form: "flat",
    type: INT4,
    length: 1,
    validity: null,
    data: { layout: "i32", values: Int32Array.of(value) },
  },
  type: INT4,
});
const column = (index: number, type: PhysicalType): ScalarExpr => ({ op: "column", index, type });

/** Whether the aggregation takes the type as a group key and returns the value asked for. */
function groups(type: PhysicalType, anyEqualValue: boolean): boolean {
  switch (type.kind) {
    case "bool":
    case "int32":
    case "int64":
    case "date":
    case "time":
    case "timestamp":
    case "uuid":
    case "bytes":
    case "enum":
      return true;
    case "text":
      return type.fixed !== true;
    case "decimal":
    case "float32":
    case "float64":
    case "interval":
      return anyEqualValue;
    default:
      return false;
  }
}

/** An aggregation that only removes duplicate rows. */
const removesDuplicates = (rel: Extract<Rel, { op: "aggregate" }>): boolean =>
  rel.aggregates.length === 0 &&
  rel.groupingSets === null &&
  rel.groupBy.length === rel.input.output.length &&
  rel.groupBy.every((column, position) => column === position);

/** The arms of `rel` when a distinct UNION above it removes their duplicates anyway. */
function unionArms(rel: Rel): readonly Rel[] {
  const union = rel.op === "aggregate" && removesDuplicates(rel) ? rel.input : rel;
  return union.op === "setOp" && union.kind === "union" && union.all ? union.inputs : [rel];
}

/** The set operation `left kind right` without ALL, or null where the operator must run it. */
function distinctSetOperation(
  kind: "union" | "intersect" | "except",
  left: Rel,
  right: Rel,
  output: readonly OutputColumn[],
  nextId: () => number,
): Rel | null {
  if (output.length === 0 || !output.every(({ type }) => groups(type, kind === "union")))
    return null;
  const groupBy = output.map((_, position) => position);
  if (kind === "union")
    return {
      op: "aggregate",
      id: nextId(),
      input: {
        op: "setOp",
        id: nextId(),
        kind,
        all: true,
        inputs: [...unionArms(left), ...unionArms(right)],
        output,
      },
      groupBy,
      groupingSets: null,
      aggregates: [],
      output,
    };
  const mark = (name: string): OutputColumn => ({ name, type: INT4, nullable: false });
  const marked = (input: Rel, value: number): Rel => ({
    op: "project",
    id: nextId(),
    input,
    exprs: [...output.map(({ type }, position) => column(position, type)), markLiteral(value)],
    output: [...output, mark("arm")],
  });
  const width = output.length;
  const extreme = (fn: "min" | "max") => ({
    fn,
    args: [column(width, INT4)],
    distinct: false,
    filter: null,
    orderBy: [],
    type: INT4,
  });
  const is = (position: number, value: number): ScalarExpr => ({
    op: "compare",
    cmp: "=",
    left: column(position, INT4),
    right: markLiteral(value),
    collation: null,
    type: BOOL,
  });
  const grouped: Rel = {
    op: "aggregate",
    id: nextId(),
    input: {
      op: "setOp",
      id: nextId(),
      kind: "union",
      all: true,
      inputs: [marked(left, LEFT), marked(right, RIGHT)],
      output: [...output, mark("arm")],
    },
    groupBy,
    groupingSets: null,
    // EXCEPT: no row of the right arm. INTERSECT: rows of both.
    aggregates: kind === "except" ? [extreme("max")] : [extreme("min"), extreme("max")],
    output: [...output, ...(kind === "except" ? [] : [mark("first")]), mark("last")],
  };
  return {
    op: "project",
    id: nextId(),
    input: {
      op: "filter",
      id: nextId(),
      input: grouped,
      predicate:
        kind === "except"
          ? is(width, LEFT)
          : { op: "and", args: [is(width, LEFT), is(width + 1, RIGHT)], type: BOOL },
      output: grouped.output,
    },
    exprs: output.map(({ type }, position) => column(position, type)),
    output,
  };
}

/** `root` with its set operations as aggregations where that is exact (see the file comment). */
export function aggregateSetOperations(root: Rel): Rel {
  let id = 0;
  const hasDistinct = (rel: Rel): boolean => {
    id = Math.max(id, rel.id);
    // Every relation is visited: its id is taken.
    return childrenOf(rel).reduce(
      (found, child) => hasDistinct(child) || found,
      rel.op === "setOp" && !rel.all,
    );
  };
  if (!hasDistinct(root)) return root;
  const rewrite = (rel: Rel): Rel => {
    if (rel.op !== "setOp") return withChildren(rel, rewrite);
    const inputs = rel.inputs.map(rewrite);
    const [left, right] = inputs;
    const grouped =
      rel.all || left === undefined || right === undefined || inputs.length !== 2
        ? null
        : distinctSetOperation(rel.kind, left, right, rel.output, () => ++id);
    return grouped ?? { ...rel, inputs };
  };
  return rewrite(root);
}

function childrenOf(rel: Rel): readonly Rel[] {
  if (rel.op === "setOp") return rel.inputs;
  if (rel.op === "apply") return [rel.outer, rel.inner];
  if ("left" in rel && "right" in rel) return [rel.left, rel.right];
  if (rel.op === "recursive") return [rel.base, rel.step];
  return "input" in rel ? [rel.input] : [];
}

function withChildren(rel: Rel, change: (rel: Rel) => Rel): Rel {
  if (rel.op === "apply") return { ...rel, outer: change(rel.outer), inner: change(rel.inner) };
  if ("left" in rel && "right" in rel)
    return { ...rel, left: change(rel.left), right: change(rel.right) };
  if (rel.op === "recursive") return { ...rel, base: change(rel.base), step: change(rel.step) };
  return "input" in rel ? { ...rel, input: change(rel.input) } : rel;
}
