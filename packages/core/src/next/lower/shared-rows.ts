/**
 * Repeated subplans that run once (ir.ts `shared`). A CTE, view or subquery named more than once
 * is lowered once per use, so its groups and windows appear several times in the plan. PostgreSQL
 * computes such a CTE a single time; here the parts worth keeping are found by what they compute,
 * after every rewrite.
 *
 * - Uses share when their plans are equal but for operator ids and column names.
 * - A use computes only the aggregates it reads. So aggregations share when they group the same
 *   input by the same values: one plan computes the aggregates of all.
 * - A use that a rewrite narrowed (a filter pushed below the grouping) keeps its own plan.
 *
 * Only an aggregation, a DISTINCT or a window with an order or partitions is shared: each reads its
 * whole input before it gives a row, so running it whole costs a use that stops early little. A
 * scan, a filter and a join are cheaper to run again, with that use's own filters, than to keep.
 *
 * Not shared: aggregates whose values grow with the group, such as STRING_AGG (exec/ computes them
 * in phases of the statement), and what reads them; a use of the same groups without them is.
 * Never shared: a volatile function, a slot that changes within the statement (an `apply`
 * binding, a join's keys), a work table, and the rows of a client's batch.
 */
import { VOLATILE_FUNCTIONS } from "../ir/functions.js";
import type { AggregateCall, OutputColumn, PhysicalPlan, Rel, ScalarExpr } from "../ir/ir.js";
import { mapColumns, type PlanBuilder } from "./plan.js";
import { mapInputs } from "./tree.js";

/** Below this many rows read, two uses cost less than keeping rows does. */
const WORTH_ROWS = 1_000;
/** At this many uses or more, sharing avoids repeated aggregate/DISTINCT/window runs even on small tables. */
const WORTH_USES = 3;

const VOLATILE: ReadonlySet<string> = new Set([
  ...VOLATILE_FUNCTIONS,
  "currval",
  "lastval",
  "setval",
  "clock_timestamp",
  "timeofday",
]);

/** Aggregates whose value grows with the group. */
const GROWING: ReadonlySet<string> = new Set([
  "string_agg",
  "array_agg",
  "json_agg",
  "jsonb_agg",
  "json_object_agg",
  "jsonb_object_agg",
]);

type Aggregate = Extract<Rel, { op: "aggregate" }>;
type Shareable = Extract<Rel, { op: "aggregate" | "distinct" | "window" }>;
const isShareable = (rel: Rel): rel is Shareable =>
  rel.op === "aggregate" ||
  rel.op === "distinct" ||
  (rel.op === "window" && rel.partitionBy.length + rel.orderBy.length > 0);

interface Shape {
  /** Equal for equal plans. */
  readonly id: number;
  /** Whether every use of the plan in a statement gives the same rows, and may read kept ones. */
  readonly stable: boolean;
}

/** The input of an aggregation below the projection that computes its columns. */
interface Source {
  readonly rel: Rel;
  readonly exprs: readonly ScalarExpr[];
  readonly output: readonly OutputColumn[];
}
function source({ input }: Aggregate): Source {
  return input.op === "project"
    ? { rel: input.input, exprs: input.exprs, output: input.output }
    : {
        rel: input,
        exprs: input.output.map(({ type }, index) => ({ op: "column", index, type })),
        output: input.output,
      };
}

/** Numbers plans and expressions by what they are, each distinct one once. */
class Shapes {
  readonly #ids = new Map<string, Shape>();
  readonly #rels = new Map<Rel, Shape>();
  constructor(readonly constantSlots: ReadonlySet<number>) {}

  of(rel: Rel): Shape {
    let shape = this.#rels.get(rel);
    if (shape === undefined) this.#rels.set(rel, (shape = this.#object(rel, true)));
    return shape;
  }

  value(value: unknown): Shape {
    return this.#value(value);
  }

  /** Equal for operators one plan can compute the rows of. */
  family(rel: Shareable): Shape {
    const whole = this.of(rel);
    if (rel.op !== "aggregate") return whole;
    const { rel: input, exprs } = source(rel),
      groups = this.#value([rel.groupBy.map((column) => exprs[column]), rel.groupingSets]);
    return this.#intern(`groups:${String(this.of(input).id)},${String(groups.id)}`, whole.stable);
  }

  #intern(key: string, stable: boolean): Shape {
    let shape = this.#ids.get(key);
    if (shape === undefined) this.#ids.set(key, (shape = { id: this.#ids.size, stable }));
    return shape;
  }

  #value(value: unknown): Shape {
    if (Array.isArray(value)) return this.#parts("[", value);
    if (ArrayBuffer.isView(value))
      return this.#intern(`${value.constructor.name}:${(value as Uint8Array).join()}`, true);
    if (typeof value === "object" && value !== null) return this.#object(value, false);
    // -0 and 0 are different constants.
    return this.#intern(
      Object.is(value, -0) ? "number:-0" : `${typeof value}:${String(value)}`,
      true,
    );
  }

  #parts(open: string, values: readonly unknown[]): Shape {
    let key = open,
      stable = true;
    for (const value of values) {
      const part = this.#value(value);
      key += `${String(part.id)},`;
      stable &&= part.stable;
    }
    return this.#intern(key, stable);
  }

  #object(node: object, rel: boolean): Shape {
    const fields = Object.entries(node).filter(([, value]) => value !== undefined);
    fields.sort(([a], [b]) => (a < b ? -1 : 1));
    let key = "{",
      stable = this.#stable(node as Readonly<Record<string, unknown>>);
    for (const [name, value] of fields) {
      if (rel && name === "id") continue;
      const part =
        rel && name === "output"
          ? this.#parts(
              "output",
              (node as Rel).output.flatMap(({ type, nullable }) => [type, nullable]),
            )
          : isRel(value)
            ? this.of(value)
            : name === "inputs"
              ? this.#inputs(value as readonly Rel[])
              : this.#value(value);
      key += `${name}:${String(part.id)},`;
      stable &&= part.stable;
    }
    return this.#intern(key, stable);
  }

  #inputs(rels: readonly Rel[]): Shape {
    let key = "[",
      stable = true;
    for (const rel of rels) {
      const part = this.of(rel);
      key += `${String(part.id)},`;
      stable &&= part.stable;
    }
    return this.#intern(key, stable);
  }

  #stable(node: Readonly<Record<string, unknown>>): boolean {
    if (typeof node.slot === "number" && !this.constantSlots.has(node.slot)) return false;
    if (typeof node.fn === "string" && (VOLATILE.has(node.fn) || GROWING.has(node.fn)))
      return false;
    return node.op !== "workTableScan" && node.op !== "input" && node.op !== "modify";
  }
}

const isRel = (value: unknown): value is Rel =>
  typeof value === "object" && value !== null && "op" in value && "output" in value;

/** Rows `rel` reads; a series may be of any length. */
function rowsRead(rel: Rel, builder: PlanBuilder): number {
  let rows = rel.op === "series" ? Infinity : "tableId" in rel ? builder.rowsOf(rel.tableId) : 0;
  mapInputs(rel, (input) => {
    rows += rowsRead(input, builder);
    return input;
  });
  return rows;
}

/**
 * Bytes the rows of `rel` take at least. Known for a window over a whole table, which gives every
 * row: its columns that are the table's.
 */
function leastBytes(rel: Rel, builder: PlanBuilder): number {
  if (rel.op !== "window") return 0;
  let columns: Array<number | null> = rel.input.output.map((_, k) => k),
    input = rel.input;
  while (input.op === "project") {
    const { exprs } = input;
    columns = columns.map((column) => {
      const expr = column === null ? undefined : exprs[column];
      return expr?.op === "column" ? expr.index : null;
    });
    input = input.input;
  }
  if (input.op !== "scan" || input.filter !== null || input.runtimeFilters.length > 0) return 0;
  const table = builder.statistics.table(input.tableId);
  let bytes = 0;
  for (const column of columns) {
    const id = column === null ? undefined : input.columns[column],
      statistics = id === undefined ? undefined : table?.column(id);
    if (table && statistics)
      bytes += Math.max(0, table.rowCount - statistics.nullCount) * statistics.averageWidth;
  }
  return Math.floor(bytes);
}

/** Marks the repeated subplans of a statement, and gives their plans by slot. */
export function shareRepeatedRows(
  root: Rel,
  initPlans: PhysicalPlan["initPlans"],
  constantSlots: ReadonlySet<number>,
  builder: PlanBuilder,
): Pick<PhysicalPlan, "root" | "initPlans" | "sharedPlans"> {
  const plans = [root, ...initPlans.map((init) => init.plan)];
  let shareable = 0;
  const count = (rel: Rel): Rel => {
    if (isShareable(rel)) shareable++;
    return mapInputs(rel, count);
  };
  plans.forEach(count);
  if (shareable < 2) return { root, initPlans };

  const shapes = new Shapes(constantSlots);
  const families = new Map<number, Shareable[]>();
  const visit = (rel: Rel): Rel => {
    if (isShareable(rel)) {
      const { id, stable } = shapes.family(rel);
      if (stable) {
        const uses = families.get(id);
        if (uses !== undefined) {
          uses.push(rel);
          // What a repeated plan reads is read once, with it.
          return rel;
        }
        families.set(id, [rel]);
      }
    }
    return mapInputs(rel, visit);
  };
  plans.forEach(visit);

  const worth = (rel: Rel, uses: readonly Shareable[]): boolean => {
    if (uses.length >= WORTH_USES) return true;
    builder.dependsOnStatistics();
    return rowsRead(rel, builder) >= WORTH_ROWS;
  };
  const shared = new Map<number, Shared | null>();
  const sharedPlans: Array<NonNullable<PhysicalPlan["sharedPlans"]>[number]> = [];
  const mark = (rel: Rel): Rel => {
    const marked = mapInputs(rel, mark);
    if (!isShareable(rel) || !isShareable(marked)) return marked;
    const { id } = shapes.family(rel),
      uses = families.get(id);
    if (uses === undefined || uses.length < 2) return marked;
    let plan = shared.get(id);
    if (plan === undefined) {
      plan = worth(rel, uses) ? new Shared(builder, shapes, marked, uses) : null;
      shared.set(id, plan);
      if (plan !== null)
        sharedPlans.push({
          slot: plan.slot,
          plan: plan.plan,
          leastBytes: leastBytes(plan.plan, builder),
        });
    }
    if (plan === null) return marked;
    return { ...marked, shared: { slot: plan.slot, columns: plan.columnsOf(rel) } };
  };
  const marked = {
    root: mark(root),
    initPlans: initPlans.map((init) => ({ slot: init.slot, plan: mark(init.plan) })),
  };
  return sharedPlans.length === 0 ? marked : { ...marked, sharedPlans };
}

/** The one plan of several operators. */
class Shared {
  readonly slot: number;
  readonly plan: Rel;
  /** Each aggregate the plan computes, by shape, and the columns those read. */
  readonly #calls = new Map<number, number>();
  readonly #columns = new Map<number, number>();
  readonly #exprs: ScalarExpr[] = [];
  readonly #output: OutputColumn[] = [];

  constructor(
    builder: PlanBuilder,
    readonly shapes: Shapes,
    /** One of the operators, its inputs marked. */
    first: Shareable,
    uses: readonly Shareable[],
  ) {
    this.slot = builder.slot({ kind: "bool" });
    this.plan =
      first.op === "aggregate" && uses.some((use) => shapes.of(use).id !== shapes.of(first).id)
        ? this.#merge(builder, first, uses)
        : first;
  }

  #merge(builder: PlanBuilder, first: Aggregate, uses: readonly Shareable[]): Aggregate {
    const aggregates: AggregateCall[] = [],
      results: OutputColumn[] = [];
    // The groups are equal: those of the first operator stand for all.
    const groups = source(first),
      groupBy = first.groupBy.map((column) => this.#add(groups, column));
    for (const use of uses) {
      if (use.op !== "aggregate") continue;
      for (const [k, call] of use.aggregates.entries()) {
        const own = this.#call(use, call),
          { id } = this.shapes.value(own);
        if (this.#calls.has(id)) continue;
        this.#calls.set(id, aggregates.length);
        aggregates.push(own);
        const result = use.output[use.groupBy.length + k];
        if (result === undefined) throw new TypeError("An aggregation lacks an output column");
        results.push(result);
      }
    }
    return {
      ...first,
      id: builder.id(),
      input: {
        op: "project",
        id: builder.id(),
        input: groups.rel,
        exprs: this.#exprs,
        output: this.#output,
      },
      groupBy,
      aggregates,
      output: [...first.output.slice(0, first.groupBy.length), ...results],
    };
  }

  /** Adds column `column` of `from` to the plan's projection. */
  #add(from: Source, column: number): number {
    const expr = from.exprs[column],
      output = from.output[column];
    if (expr === undefined || output === undefined)
      throw new TypeError("IR column is out of range");
    this.#columns.set(this.shapes.value(expr).id, this.#exprs.length);
    this.#output.push(output);
    return this.#exprs.push(expr) - 1;
  }

  /** `call` of `rel` over the plan's projection. */
  #call(rel: Aggregate, call: AggregateCall): AggregateCall {
    const from = source(rel),
      map = (expr: ScalarExpr) =>
        mapColumns(
          expr,
          (column) =>
            this.#columns.get(this.shapes.value(from.exprs[column]).id) ?? this.#add(from, column),
        );
    return {
      ...call,
      args: call.args.map(map),
      filter: call.filter === null ? null : map(call.filter),
      orderBy: call.orderBy.map((key) => ({ ...key, expr: map(key.expr) })),
    };
  }

  /** The columns of the plan that are the output of `rel`. */
  columnsOf(rel: Shareable): readonly number[] {
    if (rel.op !== "aggregate" || this.#calls.size === 0) return rel.output.map((_, k) => k);
    return [
      ...rel.groupBy.keys(),
      ...rel.aggregates.map((call) => {
        const at = this.#calls.get(this.shapes.value(this.#call(rel, call)).id);
        if (at === undefined) throw new TypeError("A shared plan lacks an aggregate");
        return rel.groupBy.length + at;
      }),
    ];
  }
}
