/** Gives an UPDATE or DELETE the old row its row triggers read (`Rel.modify.oldRow`). */
import type { TableDef } from "../access/catalog.js";
import type { OutputColumn, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { rebind } from "./trigger-batch-plan.js";

const known = new WeakMap<PhysicalPlan, PhysicalPlan | null>();

/**
 * `plan` with every column of `table` as its old row, or null where its rows come from more than
 * one read of the table. Lowering leaves the old row out where only batches need the statement
 * (`triggersNeedOldRow`): reading whole rows makes them slower.
 */
export function withOldRow(plan: PhysicalPlan, table: TableDef): PhysicalPlan | null {
  let widened = known.get(plan);
  if (widened === undefined) known.set(plan, (widened = widen(plan, table)));
  return widened;
}

function widen(plan: PhysicalPlan, table: TableDef): PhysicalPlan | null {
  const { root } = plan;
  if (root.op !== "modify") return null;
  if (root.kind === "insert" || root.oldRow === true) return plan;
  const { input } = root;
  if (input.op !== "project" || (root.passthrough ?? 0) > 0) return null;
  const read = wholeRows(input.input, table);
  if (read === null) return null;
  return {
    ...plan,
    root: {
      ...root,
      oldRow: true,
      input: {
        ...input,
        input: read.rel,
        exprs: [...input.exprs.map(read.moved), ...oldRow(read, table)],
        output: [...input.output, ...outputOf(table.columns)],
      },
    },
  };
}

interface WholeRows {
  readonly rel: Rel;
  /** The table's column at each place of `rel`'s first ones, or -1. */
  readonly columns: readonly number[];
  /** An expression over the narrower read, over this one. */
  readonly moved: (expr: ScalarExpr) => ScalarExpr;
}

function oldRow({ columns }: WholeRows, table: TableDef): ScalarExpr[] {
  return table.columns.map(({ id, type }) => ({ op: "column", index: columns.indexOf(id), type }));
}

function outputOf(columns: TableDef["columns"]): OutputColumn[] {
  return columns.map(({ name, type, nullable }) => ({ name, type, nullable }));
}

function wholeRows(rel: Rel, table: TableDef): WholeRows | null {
  if (rel.op === "filter") {
    const read = wholeRows(rel.input, table);
    if (read === null) return null;
    const { output } = read.rel;
    const predicate = read.moved(rel.predicate);
    return { ...read, rel: { ...rel, input: read.rel, predicate, output } };
  }
  if (rel.op === "project") {
    // Expressions the statement uses more than once.
    const read = wholeRows(rel.input, table);
    if (read === null) return null;
    return {
      rel: {
        ...rel,
        input: read.rel,
        exprs: [...rel.exprs.map(read.moved), ...oldRow(read, table)],
        output: [...rel.output, ...outputOf(table.columns)],
      },
      columns: [...rel.output.map(() => -1), ...table.columns.map(({ id }) => id)],
      moved: (expr) => expr,
    };
  }
  if (rel.op !== "scan" && rel.op !== "keyLookup" && rel.op !== "indexRange") return null;
  if (rel.tableId !== table.id || !rel.emitLocator) return null;
  const width = rel.columns.length;
  const missing = table.columns.filter(({ id }) => !rel.columns.includes(id));
  const columns = [...rel.columns, ...missing.map(({ id }) => id)];
  const output: OutputColumn[] = [
    ...rel.output.slice(0, width),
    ...outputOf(missing),
    ...rel.output.slice(width),
  ];
  const moved = (expr: ScalarExpr): ScalarExpr =>
    rebind(
      expr,
      (index, type) => ({
        op: "column",
        index: index < width ? index : index + missing.length,
        type,
      }),
      (slot, type) => ({ op: "param", slot, type }),
    );
  if (rel.op === "scan") {
    const filter = rel.filter === null ? null : moved(rel.filter);
    return { rel: { ...rel, columns, output, filter }, columns, moved };
  }
  const scanOnly = rel.scanOnly?.filter(({ id }) => !columns.includes(id));
  return {
    rel: { ...rel, columns, output, ...(scanOnly === undefined ? {} : { scanOnly }) },
    columns,
    moved,
  };
}
