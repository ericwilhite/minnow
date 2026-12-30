/**
 * Equal NUMERICs can print differently: 1.0 and 1.00. A group shows the value of one of its own
 * rows. The group table keeps one value for each distinct value of a key column
 * (exec/agg/groups.ts), which is the group's own while the column is the only key; beside another
 * key it can be from a row of another group. So such a key is read back as `min(key)`, which keeps
 * the first of equal values.
 */
import type { AggregateCall, Rel } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { column, outputColumns, type LoweredRel, type PlanBuilder } from "./plan.js";

/** A NUMERIC of a declared scale has one spelling for each value. */
const hasSpellings = (type: PhysicalType): boolean =>
  type.kind === "decimal" && type.scale === null;

/** Whether a table grouped by columns of these types can show another group's spelling. */
export const mixesSpellings = (types: readonly PhysicalType[]): boolean =>
  types.length > 1 && types.some(hasSpellings);

/** The aggregate `rel` grouped by its first `keys` columns, with each group's own spelling. */
export function ownSpellings(
  rel: Extract<Rel, { op: "aggregate" }>,
  keys: number,
  builder: PlanBuilder,
): Rel {
  const types = rel.output.slice(0, keys).map(({ type }) => type);
  if (!mixesSpellings(types)) return rel;
  const added: AggregateCall[] = [];
  const width = rel.output.length;
  const exprs = rel.output.map(({ type }, index) => {
    const input = index < keys ? rel.groupBy[index] : undefined;
    if (input === undefined || !hasSpellings(type)) return column(index, type);
    added.push({
      fn: "min",
      args: [column(input, type)],
      distinct: false,
      filter: null,
      orderBy: [],
      type,
    });
    return column(width + added.length - 1, type);
  });
  if (added.length === 0) return rel;
  return {
    op: "project",
    id: builder.id(),
    input: {
      ...rel,
      aggregates: [...rel.aggregates, ...added],
      output: [
        ...rel.output,
        ...added.map(({ type }, index) => ({
          name: String(width + index),
          type,
          nullable: true,
        })),
      ],
    },
    exprs,
    output: rel.output,
  };
}

/** `UNION` of rows whose columns can have several spellings: UNION ALL, then one row per group. */
export function distinctRows(all: LoweredRel, builder: PlanBuilder): Rel {
  const groupBy = all.columns.map((_, index) => index);
  return ownSpellings(
    {
      op: "aggregate",
      id: builder.id(),
      input: all.rel,
      groupBy,
      groupingSets: null,
      aggregates: [],
      output: outputColumns(all.columns),
    },
    groupBy.length,
    builder,
  );
}
