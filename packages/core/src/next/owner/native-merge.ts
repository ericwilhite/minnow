/**
 * MERGE for the row-at-a-time path (native-command.ts). Its input is computed anew: the target's
 * locator (null for a source row that matches none), the clause that takes the row (null where
 * none does), then the values of each clause in turn, null in the rows other clauses take.
 */
import type { TableDef } from "../access/catalog.js";
import type { OutputColumn, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { allocateFlat, type FlatVector, type Vector } from "../vector/vector.js";
import { sourceSlot } from "../write/columns.js";
import { sequenceCalls } from "./sequence-order.js";
import { rebind } from "./trigger-batch-plan.js";

type Merge = Extract<Rel, { op: "modify" }> & { readonly merge: object };

export interface MergeClause {
  readonly kind: "insert" | "update" | "delete" | "nothing";
  /** The table columns it has values for, and the first of their input columns. */
  readonly columnIds: readonly number[];
  readonly start: number;
}
interface NativeMerge {
  readonly plan: PhysicalPlan;
  readonly clauses: readonly MergeClause[];
}

const INT: PhysicalType = { kind: "int32", bits: 32 };
const BOOL: PhysicalType = { kind: "bool" };
/** The input column that says which clause takes the row. */
const CLAUSE = 1;

const merges = new WeakMap<PhysicalPlan, NativeMerge | null>();
/** The same by the plan that was made. */
const made = new WeakMap<PhysicalPlan, NativeMerge>();

/** The clauses of a plan `nativeMerge` made; null for any other plan. */
export const mergeClauses = (plan: PhysicalPlan): readonly MergeClause[] | null =>
  made.get(plan)?.clauses ?? null;

/** The clause that takes an input row, by its place; null where none does. */
export function clauseAt(columns: readonly Vector[], row: number): number | null {
  const vector = columns[CLAUSE];
  const slot: { flat: FlatVector | null; index: number } = { flat: null, index: -1 };
  if (vector !== undefined) sourceSlot(vector, row, slot);
  if (slot.flat?.data.layout !== "i32") throw new TypeError("MERGE input names no clause");
  return slot.index < 0 ? null : (slot.flat.data.values[slot.index] ?? null);
}

/**
 * `plan`, a MERGE into `table`, over the input described above. Null where one sequence
 * gives values in two places (columns or clauses): they are computed here column by column.
 */
export function nativeMerge(plan: PhysicalPlan, table: TableDef): PhysicalPlan | null {
  let merge = merges.get(plan);
  if (merge === undefined) {
    const { root } = plan;
    if (root.op !== "modify" || root.merge === undefined) throw new TypeError("Not a MERGE");
    merge = rewrite(plan, root as Merge, table);
    merges.set(plan, merge);
    if (merge !== null) made.set(merge.plan, merge);
  }
  return merge?.plan ?? null;
}

function rewrite(plan: PhysicalPlan, root: Merge, table: TableDef): NativeMerge | null {
  const { sourceColumns, actions } = root.merge as NonNullable<Merge["merge"]>;
  const { input } = root;
  const locator = columnOf(sourceColumns, input.output);
  /** The first of one side's clauses whose condition holds. */
  const first = (when: "matched" | "notMatched"): ScalarExpr => {
    const branches: Array<{ when: ScalarExpr; then: ScalarExpr }> = [];
    for (const [place, action] of actions.entries())
      if (action.when === when)
        branches.push({ when: action.condition ?? TRUE, then: integer(place) });
    return branches.length === 0
      ? nothing(INT)
      : { op: "case", branches, otherwise: null, type: INT };
  };
  const width = input.output.length;
  const inner: OutputColumn[] = [...input.output, { name: "clause", type: INT, nullable: true }];
  const clauses: MergeClause[] = [];
  const values: ScalarExpr[] = [];
  const taken: Array<ReturnType<typeof sequenceCalls>[number]> = [];
  for (const [place, { action }] of actions.entries()) {
    const columnIds =
      action.kind === "update"
        ? action.assigned
        : action.kind === "insert"
          ? table.columns.map(({ id }) => id)
          : [];
    clauses.push({ kind: action.kind, columnIds, start: 2 + values.length });
    if (action.kind !== "update" && action.kind !== "insert") continue;
    const isTaken: ScalarExpr = {
      op: "compare",
      cmp: "=",
      left: columnOf(width, inner),
      right: integer(place),
      collation: null,
      type: BOOL,
    };
    for (const [at, value] of action.values.entries()) {
      const column = table.columns.find(({ id }) => id === columnIds[at]);
      // Computed when the row is written, after its BEFORE triggers.
      if (column?.generatedSql != null) {
        values.push(nothing(column.type));
        continue;
      }
      for (const call of sequenceCalls(value)) taken.push(call);
      const then = rebind(
        value,
        (index, type) => {
          if (index >= width) throw new TypeError("A MERGE value reads another one");
          return { op: "column", index, type };
        },
        (slot, type) => ({ op: "param", slot, type }),
      );
      values.push({
        op: "case",
        branches: [{ when: isTaken, then }],
        otherwise: null,
        type: value.type,
      });
    }
  }
  if (taken.some((a) => a.advances && taken.some((b) => b !== a && b.id === a.id))) return null;
  let id = 0;
  const visit = (value: unknown): void => {
    if (Array.isArray(value)) for (const item of value) visit(item);
    else if (value !== null && typeof value === "object" && !ArrayBuffer.isView(value)) {
      if ("op" in value && "id" in value && typeof value.id === "number")
        id = Math.max(id, value.id);
      for (const item of Object.values(value)) visit(item);
    }
  };
  visit([plan.root, plan.initPlans]);
  const chosen: Rel = {
    op: "project",
    id: id + 1,
    input,
    exprs: [
      ...input.output.map((_, index) => columnOf(index, input.output)),
      {
        op: "case",
        branches: [
          {
            when: { op: "isNull", arg: locator, negated: false, type: BOOL },
            then: first("notMatched"),
          },
        ],
        otherwise: first("matched"),
        type: INT,
      },
    ],
    output: inner,
  };
  const exprs = [locator, columnOf(width, inner), ...values];
  return {
    plan: {
      ...plan,
      root: {
        ...root,
        input: {
          op: "project",
          id: id + 2,
          input: chosen,
          exprs,
          output: exprs.map(({ type }, index) => ({
            name: `merge${String(index)}`,
            type,
            nullable: true,
          })),
        },
      },
    },
    clauses,
  };
}

function columnOf(index: number, columns: readonly OutputColumn[]): ScalarExpr {
  const column = columns[index];
  if (column === undefined) throw new TypeError("Missing MERGE input column");
  return { op: "column", index, type: column.type };
}

function literal(type: PhysicalType, set?: (value: FlatVector) => void): ScalarExpr {
  const value = allocateFlat(type, 1);
  value.length = 1;
  if (set === undefined) value.validity = new Uint32Array(1);
  else set(value);
  return { op: "literal", value, type };
}
const nothing = (type: PhysicalType): ScalarExpr => literal(type);
const integer = (value: number): ScalarExpr =>
  literal(INT, ({ data }) => {
    if (data.layout === "i32") data.values[0] = value;
  });
const TRUE = literal(BOOL, ({ data }) => {
  if (data.layout === "bool") data.values[0] = 1;
});
