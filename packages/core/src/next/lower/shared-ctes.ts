/**
 * CTEs that are computed once (plan/model.ts `SharedCte`). PostgreSQL never inlines one that calls
 * a volatile function: it runs the query once, and every reference reads those rows. The same is
 * done for a CTE whose copies would make the plan too large (`copyLimits.cte`). So the query is
 * lowered once for a statement, on its own, and each reference is a `cteScan` leaf of its slot.
 *
 * - **Not used, not run.** Only the CTEs that the finished plan reads are part of it.
 * - **One reader.** Where a single operator reads the CTE, and reads it once, the query takes the
 *   place of that leaf (`placeCtes`): its rows are computed as they are read, with nothing kept.
 *   This is done after every rewrite, so no filter moves into the CTE and no column leaves it.
 * - **More readers.** The rows are computed when the first operator asks, and kept (exec/cte-rows.ts).
 *
 * A CTE that reads a row of the query around it has other rows for each of those. That is refused.
 */
import type { SharedCte } from "../../plan/model.js";
import {
  clonePlanRoot,
  forgetJoinScopes,
  LARGE_CTE_OF_OUTER_ROW,
  markUnclearCte,
} from "../../engine/query.js";
import { isMinted } from "../../engine/minted-names.js";
import type { PhysicalPlan, Rel } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { frontEndError, PlanningError, unsupported } from "./errors.js";
import { outerNames, type BlockLowerer, type OuterResolver } from "./from.js";
import { prepareNestedQuery, prepareQuery } from "./frontend.js";
import { outputColumns, type LoweredRel, type PlanBuilder } from "./plan.js";
import { mapInputs } from "./tree.js";

interface Entry {
  readonly cte: SharedCte;
  /** Lowered on first use. `slot` stands for the CTE until `placeCtes` gives it one of the plan. */
  lowered: { readonly slot: number; readonly rel: LoweredRel } | null;
  /** Cached lowering failure so repeated scans/column lookups do not re-lower exponentially. */
  failed?: { readonly error: unknown };
}

/** The front end binds a query in place. */
const copyOf = (cte: SharedCte) => {
  const body = clonePlanRoot(cte.body);
  // The conditions of a subquery as they were written name the rows around it. They were checked
  // there, before the subquery became a join, and its rows alone do not have those names.
  if (cte.ofJoin === true) forgetJoinScopes(body);
  return body;
};

/** The shared CTEs of one statement. */
export class SharedCtes {
  readonly #entries = new Map<string, Entry>();
  #lastSlot = 0;
  /** Whether a query that was lowered here calls a volatile function, or a sequence's. */
  volatile = false;
  sequences = false;
  /** The CTE whose query is being lowered: the recursions around it are out of its reach. */
  lowering: SharedCte | undefined;

  constructor(
    readonly builder: PlanBuilder,
    readonly lowerBlock: BlockLowerer,
  ) {}

  declare(cte: SharedCte): void {
    if (!this.#entries.has(cte.name)) this.#entries.set(cte.name, { cte, lowered: null });
  }

  /** The columns the front end resolves names with; undefined when the query does not lower. */
  columns(name: string): ReadonlyArray<{ name: string; type: PhysicalType }> | undefined {
    const entry = this.#entries.get(name);
    if (entry === undefined) return undefined;
    try {
      const { columns } = this.#lower(entry).rel;
      return entry.cte.ofJoin === true || entry.cte.ofGroups === true
        ? columns
        : columns.filter((column) => !isMinted(column.name));
    } catch (error) {
      // `scan` meets the same error, where it can be told what the query is inside of.
      if (mayReadOuterRow(entry.cte, nameErrorOf(error))) {
        if (entry.cte.large === true) markUnclearCte();
        return undefined;
      }
      throw error;
    }
  }

  /** One reference, inside the queries that `outer` resolves the columns of. */
  scan(cte: SharedCte, outer: OuterResolver | undefined): LoweredRel {
    this.declare(cte);
    const entry = this.#entries.get(cte.name) ?? { cte, lowered: null };
    let lowered;
    try {
      lowered = this.#lower(entry);
    } catch (error) {
      if (outer === undefined) throw error;
      this.#refuseOuterRows(cte, outer);
      // The query around it has not got the name either.
      throw nameErrorOf(error);
    }
    const { slot, rel } = lowered;
    return {
      rel: {
        op: "cteScan",
        id: this.builder.id(),
        slot,
        output: outputColumns(rel.columns),
      },
      columns: rel.columns,
      ...(rel.rows === undefined ? {} : { rows: rel.rows }),
    };
  }

  #lower(entry: Entry): { readonly slot: number; readonly rel: LoweredRel } {
    if (entry.lowered !== null) return entry.lowered;
    if (entry.failed !== undefined) throw entry.failed.error;
    const { builder } = this;
    try {
      const rel = this.#apart(entry.cte, () =>
        this.lowerBlock(
          prepareQuery(copyOf(entry.cte), builder.catalog, { nested: true, ctes: this }),
          builder,
        ),
      );
      return (entry.lowered = { slot: --this.#lastSlot, rel });
    } catch (failure) {
      const large = entry.cte.large === true && mayReadOuterRow(entry.cte, nameErrorOf(failure));
      const error = large ? outerRowsRefusal(entry.cte) : failure;
      // Of several queries around it, one that became a join no longer shows the rows around it, so
      // the name may be there.
      if (large && entry.cte.deep !== true) nameErrors.set(error as object, nameErrorOf(failure));
      entry.failed = { error };
      throw error;
    }
  }

  /** Runs `work` as if its query were a statement of its own. */
  #apart(cte: SharedCte, work: () => LoweredRel): LoweredRel {
    const { state, workTables } = this.builder;
    const { volatile, sequences, sawDecorrelated } = state;
    const tables = [...workTables],
      outer = this.lowering;
    workTables.clear();
    this.lowering = cte;
    state.volatile = false;
    state.sequences = false;
    try {
      return work();
    } finally {
      this.volatile ||= state.volatile;
      this.sequences ||= state.sequences;
      state.volatile = volatile;
      state.sequences = sequences;
      if (sawDecorrelated !== undefined) state.sawDecorrelated = sawDecorrelated;
      this.lowering = outer;
      workTables.clear();
      for (const [name, table] of tables) workTables.set(name, table);
    }
  }

  /** Raises the refusal if the query reads a column that `outer` has. */
  #refuseOuterRows(cte: SharedCte, outer: OuterResolver): void {
    const refuse = (found: unknown): undefined => {
      if (found !== undefined) throw outerRowsRefusal(cte);
      return undefined;
    };
    const { columnParts } = outer;
    const resolver: OuterResolver = Object.assign(
      (reference: string) => refuse((outer.peek ?? outer)(reference)),
      {
        columnParts: (parts: readonly string[]) =>
          refuse(columnParts === undefined ? outer(parts.join(".")) : columnParts(parts)),
        ...(outer.knowsQualifier === undefined ? {} : { knowsQualifier: outer.knowsQualifier }),
      },
    );
    this.#apart(cte, () =>
      this.lowerBlock(
        prepareNestedQuery(copyOf(cte), this.builder.catalog, this, outerNames(outer)),
        this.builder,
        resolver,
      ),
    );
  }

  /** The queries by slot, of the CTEs lowered so far. */
  plans(): ReadonlyMap<number, Rel> {
    const plans = new Map<number, Rel>();
    for (const { lowered } of this.#entries.values())
      if (lowered !== null) plans.set(lowered.slot, lowered.rel.rel);
    return plans;
  }

  /** The slots of `plans` that hold the rows of a subquery that became a join. */
  joinSlots(): readonly number[] {
    return [...this.#entries.values()].flatMap(({ cte, lowered }) =>
      cte.ofJoin === true && lowered !== null ? [lowered.slot] : [],
    );
  }
}

/** A name that is not in the query of a CTE, or not clear there. */
const NAME_ERRORS: ReadonlySet<string> = new Set(["42P01", "42703", "42702"]);

/** The refusals of large CTEs, with the name error of each: it stands if no outer row has the name. */
const nameErrors = new WeakMap<object, unknown>();
const nameErrorOf = (error: unknown): unknown => nameErrors.get(error as object) ?? error;

/** Whether the query of a CTE failed, on its own, for a name that queries around it may have. */
function mayReadOuterRow(cte: SharedCte, failure: unknown): boolean {
  if (cte.alone === true) return false;
  const error = frontEndError(failure);
  return error instanceof PlanningError && NAME_ERRORS.has(error.sqlState);
}

export const outerRowsRefusal = (cte: SharedCte) =>
  cte.large === true
    ? new PlanningError(LARGE_CTE_OF_OUTER_ROW, "54001")
    : unsupported(
        "correlatedSubquery",
        cte.ofGroups === true
          ? "grouping sets over rows of a volatile function that read an outer row"
          : "a CTE with a volatile function that reads an outer row",
      );

/**
 * Puts the CTE queries of a statement in its plan: in the place of the leaf, where one operator
 * reads the CTE once, else in `ctePlans`, with a slot from `newSlot`. `plans` are the queries,
 * rewritten; one that nothing reads is left out. Processes every root of the plan (`root`,
 * `initPlans`, and the attempts at a page) so no subplan can
 * retain an unplaced temporary CTE slot.
 */
export function placeCtes(
  root: Rel,
  initPlans: PhysicalPlan["initPlans"],
  plans: ReadonlyMap<number, Rel>,
  newSlot: () => number,
  pageAttempts: NonNullable<PhysicalPlan["pageAttempts"]> = [],
): Pick<PhysicalPlan, "root" | "initPlans" | "ctePlans" | "pageAttempts"> {
  if (plans.size === 0)
    return pageAttempts.length === 0 ? { root, initPlans } : { root, initPlans, pageAttempts };
  /** Leaves per slot; one that an operator may read again counts twice. */
  const readers = new Map<number, number>();
  const count = (rel: Rel, again: boolean): void => {
    if (rel.op === "cteScan") {
      const seen = readers.get(rel.slot);
      readers.set(rel.slot, (seen ?? 0) + (again ? 2 : 1));
      const plan = seen === undefined ? plans.get(rel.slot) : undefined;
      // The query itself runs once, whoever reads it.
      if (plan !== undefined) count(plan, false);
      return;
    }
    if (rel.op === "apply") {
      count(rel.outer, again);
      count(rel.inner, true);
    } else if (rel.op === "recursive") {
      count(rel.base, again);
      count(rel.step, true);
    } else
      mapInputs(rel, (input) => {
        count(input, again);
        return input;
      });
  };
  count(root, false);
  // A query that no operator of the statement reads may still name an init plan, and is then read
  // from there. Counting it when it never runs only keeps rows that could have been streamed.
  for (const init of initPlans) count(init.plan, false);
  for (const { plan } of pageAttempts) count(plan, false);
  const slots = new Map<number, number>();
  for (const [slot, uses] of readers) if (uses > 1) slots.set(slot, newSlot());
  const planOf = (slot: number): Rel => {
    const plan = plans.get(slot);
    if (plan === undefined) throw new TypeError("A CTE without a query");
    return plan;
  };
  const place = (rel: Rel): Rel => {
    if (rel.op !== "cteScan") return mapInputs(rel, place);
    const slot = slots.get(rel.slot);
    return slot === undefined ? place(planOf(rel.slot)) : { ...rel, slot };
  };
  const ctePlans = [...slots].map(([from, slot]) => ({ slot, plan: place(planOf(from)) }));
  return {
    root: place(root),
    initPlans: initPlans.map((init) => ({ slot: init.slot, plan: place(init.plan) })),
    ...(pageAttempts.length === 0
      ? {}
      : { pageAttempts: pageAttempts.map((entry) => ({ ...entry, plan: place(entry.plan) })) }),
    ...(ctePlans.length === 0 ? {} : { ctePlans }),
  };
}
