/**
 * WITH RECURSIVE, and GENERATE_SERIES, which the front end writes as one.
 *
 * ## Types
 * The columns are the non-recursive term's. As PostgreSQL (`transformSetOperationTree`), the two
 * terms resolve a common type first, modifiers included, and one that differs from the
 * non-recursive term's is 42804. A constant of unknown type in the recursive term takes the
 * column's type.
 *
 * ## Shape of the recursive term
 * `probeWithWorkRows` puts the work rows on the probe side of every inner join, whatever the
 * join order's costs said: the other side then stays built for the whole recursion
 * (exec/recursive.ts) instead of being read once per level. A join whose keys an index of that
 * side covers names the index, so that a small recursion reads only the rows it reaches
 * (exec/join-lookup.ts).
 */
import { seriesArgumentCount } from "../../engine/series-sources.js";
import type { TableSource } from "../../plan/model.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { sameIndexKeyType } from "./access-path.js";
import { coerce, commonType, type Typed } from "./coerce.js";
import { PlanningError, unsupported } from "./errors.js";
import { callFunction, lowerExpression } from "./expressions.js";
import type { BlockLowerer, OuterResolver } from "./from.js";
import {
  column,
  mapColumns,
  outputColumns,
  type LoweredRel,
  type PlanBuilder,
  type RelColumn,
} from "./plan.js";
import { sqlTypeName } from "./result.js";

type RecursiveSource = NonNullable<TableSource["recursive"]>;

/**
 * Rows of a level, for join order: few, so that the joins start at the work table. The static
 * tables would otherwise join each other first, all rows of them.
 */
export const WORK_TABLE_ROWS = 100;

/** GENERATE_SERIES in FROM. */
function lowerSeries(
  recursive: RecursiveSource,
  kind: NonNullable<RecursiveSource["series"]>,
  builder: PlanBuilder,
): LoweredRel {
  // Bind the original SRF arguments before unknowns/parameters settle in a SELECT list.
  const arity = seriesArgumentCount(recursive);
  if (arity !== 2 && arity !== 3)
    throw unsupported("function", "GENERATE_SERIES without original-arity provenance");
  const args = recursive.base.select.map((item) =>
    lowerExpression(item.expression, { column: () => undefined }, builder.state),
  );
  const call = callFunction("generate_series", args.slice(0, arity), builder.state);
  if (call.expr.op !== "call") throw new TypeError("Expected series overload");
  if (call.expr.type.kind === "decimal") throw unsupported("function", "numeric GENERATE_SERIES");
  const expressions = [...call.expr.args];
  if (arity === 2) {
    const step = args[2];
    if (step === undefined) throw new TypeError("Missing default series step");
    expressions.push(coerce(step, call.expr.type, "implicit", builder.parameters).expr);
  }
  const columns = expressions.map((expr, index) => ({
    name: recursive.base.select[index]?.alias ?? "argument",
    type: expr.type,
    nullable: args[index]?.nullable ?? true,
    big: expr.type.kind === "int64" && call.big,
  }));
  const input: Rel = {
    op: "values",
    id: builder.id(),
    rows: [expressions],
    output: outputColumns(columns),
  };
  return {
    columns,
    rel: {
      op: "series",
      id: builder.id(),
      kind,
      input,
      output: outputColumns(columns),
    },
  };
}

/** The name PostgreSQL prints: VARCHAR without a width is not TEXT there. */
const typeLabel = (type: PhysicalType, col: RelColumn): string =>
  type.kind === "text" && type.maxLength === undefined && (col.varchar || type.fixed)
    ? type.fixed === true
      ? "bpchar"
      : "character varying"
    : sqlTypeName(type);

export function lowerRecursive(
  recursive: RecursiveSource,
  builder: PlanBuilder,
  lowerInner: BlockLowerer,
  outer?: OuterResolver,
): LoweredRel {
  if (recursive.series !== undefined) return lowerSeries(recursive, recursive.series, builder);
  const base = lowerInner(recursive.base, builder, outer);
  const workTable = builder.workTable();
  // The work table's columns are the base's, nullable (a step may produce NULLs).
  const columns = base.columns.map((col) => ({ ...col, nullable: true }));
  builder.workTables.set(recursive.reference, { id: workTable, columns });
  const step = lowerInner(recursive.step, builder, outer, { setOperand: true });
  builder.workTables.delete(recursive.reference);
  if (step.columns.length !== columns.length)
    throw new PlanningError("each UNION query must have the same number of columns", "42601");
  const casts = columns.map((col, position) => {
    const side = (from: RelColumn): Typed => ({
      expr: column(position, from.type),
      nullable: from.nullable,
      big: from.big,
    });
    const own = step.columns[position] ?? col;
    const value = step.pending?.[position] ?? side(own);
    const overall = commonType([side(col), value], "UNION");
    if (!samePhysicalType(overall, col.type))
      throw new PlanningError(
        `recursive query "${recursive.name ?? ""}" column ${String(position + 1)} has type ` +
          `${typeLabel(col.type, col)} in non-recursive term but type ` +
          `${typeLabel(overall, samePhysicalType(overall, own.type) ? own : col)} overall`,
        "42804",
      );
    return coerce(value, col.type, "implicit", builder.parameters);
  });
  if (!recursive.all && columns.some(({ type }) => type.kind === "json" && !type.binary))
    throw new PlanningError("could not identify an equality operator for type json", "42883");
  const input = probeWithWorkRows(step.rel, workTable, builder);
  const stepRel: Rel = casts.every(({ expr }, k) => expr.op === "column" && expr.index === k)
    ? input
    : {
        op: "project",
        id: builder.id(),
        input,
        exprs: casts.map((cast) => cast.expr),
        output: outputColumns(columns),
      };
  return {
    rel: {
      op: "recursive",
      id: builder.id(),
      workTable,
      all: recursive.all,
      base: base.rel,
      step: stepRel,
      output: outputColumns(columns),
    },
    columns,
    orderMeta: {
      __recursive: recursive.all,
      base: base.orderMeta ?? base.orderExprs,
      step: step.orderMeta ?? step.orderExprs,
    },
  };
}

const inputsOf = (rel: Rel): readonly Rel[] =>
  "inputs" in rel
    ? rel.inputs
    : "left" in rel
      ? [rel.left, rel.right]
      : rel.op === "recursive"
        ? [rel.base, rel.step]
        : rel.op === "apply"
          ? [rel.outer, rel.inner]
          : "input" in rel
            ? [rel.input]
            : [];

type JoinRel = Extract<Rel, { op: "join" }>;

/** `join` with the index its build side can be read through, if there is one. */
function withLookup(join: JoinRel, builder: PlanBuilder): JoinRel {
  if (!["inner", "cross", "left", "semi", "anti"].includes(join.kind)) return join;
  const indexOf = (expr: ScalarExpr | undefined) =>
    expr?.op === "column" ? expr.index : undefined;
  let scan = join.right;
  /** The column of `scan` each key is, if it is one. */
  let sources = join.rightKeys.map(indexOf);
  for (;;) {
    const node = scan;
    if (node.op === "project")
      sources = sources.map((k) => (k === undefined ? k : indexOf(node.exprs[k])));
    // Only a group key has the value every row of its group has.
    else if (node.op === "aggregate" && node.groupingSets === null)
      sources = sources.map((k) => (k === undefined ? k : node.groupBy[k]));
    else if (node.op !== "filter" && node.op !== "distinct") break;
    scan = node.input;
  }
  if (scan.op !== "scan" || scan.emitLocator) return join;
  const table = builder.catalog.table(scan.tableId);
  if (table === undefined) return join;
  /** Join keys that compare a column of the table as the index stores it, by column. */
  const keys = new Map<number, number>();
  for (const [k, source] of sources.entries()) {
    const type = join.leftKeys[k]?.type,
      id = source === undefined ? undefined : scan.columns[source],
      stored = table.columns.find((col) => col.id === id)?.type;
    if (id === undefined || stored === undefined || type === undefined || join.nullSafe[k])
      continue;
    if ([type, stored].some((each) => each.kind === "text" && each.fixed === true)) continue;
    if (sameIndexKeyType(type, stored) && !keys.has(id)) keys.set(id, k);
  }
  let best: { indexId: number; keys: number[]; full: boolean } | null = null;
  for (const index of table.indexes) {
    if (index.invalid === true) continue;
    const covered: number[] = [];
    for (const id of index.columnIds) {
      const key = keys.get(id);
      if (key === undefined) break;
      covered.push(key);
    }
    const full = covered.length === index.columnIds.length;
    if (covered.length === 0 || (!full && index.kind !== "ordered")) continue;
    // An index holds no row with a NULL in any key column: a prefix would miss those.
    if (
      index.columnIds
        .slice(covered.length)
        .some((id) => table.columns.find((col) => col.id === id)?.nullable !== false)
    )
      continue;
    if (full && index.unique) return { ...join, lookup: { indexId: index.id, keys: covered } };
    if (best === null || covered.length > best.keys.length || (full && !best.full))
      best = { indexId: index.id, keys: covered, full };
  }
  return best === null ? join : { ...join, lookup: { indexId: best.indexId, keys: best.keys } };
}

/** `rel` with every inner join of work rows and other rows probed by the work rows. */
function probeWithWorkRows(rel: Rel, workTable: number, builder: PlanBuilder): Rel {
  const reads = (node: Rel): boolean =>
    (node.op === "workTableScan" && node.workTable === workTable) || inputsOf(node).some(reads);
  const visit = (node: Rel): Rel => {
    if (!reads(node)) return node;
    switch (node.op) {
      case "join": {
        const left = visit(node.left),
          right = visit(node.right);
        if ((node.kind !== "inner" && node.kind !== "cross") || reads(left) || !reads(right)) {
          const join = { ...node, left, right };
          return reads(right) ? join : withLookup(join, builder);
        }
        const before = left.output.length,
          after = right.output.length;
        const swapped = (index: number): number =>
          index < before ? index + after : index - before;
        const { skipEmptyProbe: _side, ...join } = node;
        void _side;
        return {
          op: "project",
          id: builder.id(),
          input: withLookup(
            {
              ...join,
              left: right,
              right: left,
              leftKeys: node.rightKeys,
              rightKeys: node.leftKeys,
              residual: node.residual === null ? null : mapColumns(node.residual, swapped),
              publishes: [],
              output: [...right.output, ...left.output],
            },
            builder,
          ),
          exprs: node.output.map((col, index): ScalarExpr => column(swapped(index), col.type)),
          output: node.output,
        };
      }
      case "recursive":
        return { ...node, base: visit(node.base), step: visit(node.step) };
      case "apply":
        return { ...node, outer: visit(node.outer), inner: visit(node.inner) };
      case "setOp":
        return { ...node, inputs: node.inputs.map(visit) };
      default:
        return "input" in node ? { ...node, input: visit(node.input) } : node;
    }
  };
  return visit(rel);
}
