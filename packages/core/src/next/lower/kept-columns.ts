/**
 * What is kept of the rows that several operators read (`PhysicalPlan.ctePlans`): the columns that
 * one of them reads.
 *
 *     WITH w AS (SELECT id, k, row_number() OVER (PARTITION BY k ORDER BY id) r FROM items)
 *     SELECT count(*) FROM w a JOIN w b ON b.r = a.r + 1
 *
 * A window gives every column of its input, and here only `r` is read. Rows cost memory, or scratch
 * pages, by their width.
 */
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import { at, columnsIn, mapColumns, substitute } from "./plan.js";
import { mapInputs } from "./tree.js";

export type Plans = Pick<PhysicalPlan, "root" | "initPlans" | "pageAttempts" | "ctePlans">;

/** A projection of kept rows, with a filter of them between the two or none. */
interface Use {
  readonly project: Extract<Rel, { op: "project" }>;
  readonly filter: Extract<Rel, { op: "filter" }> | null;
  readonly scan: Extract<Rel, { op: "cteScan" }>;
}
/** `project` as a use of kept rows, without the projections in it that only name their columns. */
function useOf(project: Rel): Use | null {
  if (project.op !== "project") return null;
  let { exprs, input } = project,
    filter = null as Use["filter"];
  for (;;) {
    if (input.op === "cteScan") return { project: { ...project, exprs }, filter, scan: input };
    if (input.op === "filter" && filter === null) {
      filter = input;
      ({ input } = input);
    } else if (input.op === "project" && input.exprs.every(({ op }) => op === "column")) {
      const names = input.exprs;
      exprs = exprs.map((expr) => substitute(expr, names));
      if (filter !== null) filter = { ...filter, predicate: substitute(filter.predicate, names) };
      ({ input } = input);
    } else return null;
  }
}

function mapPlans(plans: Plans, map: (rel: Rel) => Rel): Plans {
  const each = <T extends { readonly plan: Rel }>(entries: readonly T[]): T[] =>
    entries.map((entry) => ({ ...entry, plan: map(entry.plan) }));
  const { pageAttempts, ctePlans } = plans;
  return {
    root: map(plans.root),
    initPlans: each(plans.initPlans),
    ...(pageAttempts === undefined ? {} : { pageAttempts: each(pageAttempts) }),
    ...(ctePlans === undefined ? {} : { ctePlans: each(ctePlans) }),
  };
}

/** `plans`, where those of `slots` give only the columns that some operator reads. */
export function keepReadColumns(
  plans: Plans,
  slots: ReadonlySet<number>,
  nextId: () => number,
): Plans {
  const read = new Map([...slots].map((slot) => [slot, new Set<number>()]));
  const collect = (rel: Rel): Rel => {
    const use = useOf(rel);
    if (use === null) {
      // Any other operator may read every column.
      if (rel.op === "cteScan") read.delete(rel.slot);
      return mapInputs(rel, collect);
    }
    const columns = read.get(use.scan.slot);
    if (columns !== undefined) {
      for (const expr of use.project.exprs) columnsIn(expr, columns);
      if (use.filter !== null) columnsIn(use.filter.predicate, columns);
    }
    return rel;
  };
  mapPlans(plans, collect);

  const kept = new Map<number, readonly number[]>();
  for (const { slot, plan } of plans.ctePlans ?? []) {
    const columns = read.get(slot);
    if (columns === undefined) continue;
    // A row that nothing reads a column of still counts.
    if (columns.size === 0) columns.add(0);
    if (columns.size < plan.output.length)
      kept.set(
        slot,
        [...columns].sort((a, b) => a - b),
      );
  }
  if (kept.size === 0) return plans;

  const narrow = (rel: Rel): Rel => {
    const use = useOf(rel),
      columns = use === null ? undefined : kept.get(use.scan.slot);
    if (use === null || columns === undefined) return mapInputs(rel, narrow);
    const { project, filter, scan } = use,
      place = (column: number) => columns.indexOf(column),
      output = columns.map((column) => at(scan.output, column)),
      rows = { ...scan, output };
    return {
      ...project,
      exprs: project.exprs.map((expr) => mapColumns(expr, place)),
      input:
        filter === null
          ? rows
          : { ...filter, input: rows, output, predicate: mapColumns(filter.predicate, place) },
    };
  };
  const mapped = mapPlans(plans, narrow);
  return {
    ...mapped,
    ctePlans: (mapped.ctePlans ?? []).map(({ slot, plan }) => {
      const columns = kept.get(slot);
      if (columns === undefined) return { slot, plan };
      const output = columns.map((column) => at(plan.output, column));
      return {
        slot,
        plan: {
          op: "project",
          id: nextId(),
          input: plan,
          exprs: columns.map((index) => ({
            op: "column",
            index,
            type: at(plan.output, index).type,
          })),
          output,
        },
      };
    }),
  };
}
