/**
 * Repeated subplans that run once. A CTE, view or subquery named more than once is lowered once
 * per use, and so are the rows that a decorrelated subquery looks up, so the same groups and
 * windows appear several times in a plan. PostgreSQL computes such a CTE a single time; here the
 * repeated parts are found by what they compute, after every rewrite, and become one plan of
 * `PhysicalPlan.ctePlans`, which each use reads with a `cteScan`. One node with several readers is
 * lowered, compiled, given memory and run once, however often the statement names it.
 *
 * - Uses share when their plans are equal but for operator ids and column names.
 * - A use computes only the aggregates it reads. So aggregations share when they group the same
 *   input by the same values: one plan computes the aggregates of all. An aggregate that may raise
 *   an error is computed only where every use reads it, or a use would fail for another's.
 * - A use that a rewrite narrowed (a filter pushed below the grouping) keeps its own plan.
 *
 * Only an aggregation, which a DISTINCT is too, or a window with an order or partitions is shared:
 * each reads its whole input before it is done, so running it whole costs its uses little. A scan,
 * a filter and a join are cheaper to run again, with that use's own filters, than to keep.
 *
 * Running a plan to its end must not show. An aggregation reads its whole input before its first
 * row. A window whose arguments can raise does not: a use that may stop early (`LIMIT`, `EXISTS`)
 * keeps its own plan. A filter on a rank bounds the rows its window keeps
 * (exec/window-topk-plan.ts), so the two are shared together or not at all.
 *
 * Never shared: a volatile function, a slot that changes within the statement (an `apply`
 * binding, a join's keys), a work table, and the rows of a client's batch.
 */
import { VOLATILE_FUNCTIONS } from "../ir/functions.js";
import type { AggregateCall, AggregateFn, OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import { canRaise } from "./can-raise.js";
import { keepReadColumns, type Plans } from "./kept-columns.js";
import { columnsIn, mapColumns, type PlanBuilder } from "./plan.js";
import { mapInputs } from "./tree.js";

const VOLATILE: ReadonlySet<string> = new Set([
  ...VOLATILE_FUNCTIONS,
  "currval",
  "lastval",
  "setval",
  "clock_timestamp",
  "timeofday",
]);

type Aggregate = Extract<Rel, { op: "aggregate" }>;
type Window = Extract<Rel, { op: "window" }>;
type Shareable = Extract<Rel, { op: "aggregate" | "window" | "filter" }>;

/** Whether the executor may bound a rank by `expr` (exec/window-topk-plan.ts). */
const isLimit = (expr: ScalarExpr, placeholders: number): boolean =>
  expr.op === "literal" ||
  (expr.op === "param" && expr.slot < placeholders) ||
  (expr.op === "cast" && isLimit(expr.input, placeholders));

/** The window whose rank `filter` bounds from above. */
function rankedWindow(filter: Rel, placeholders: number): Window | null {
  if (filter.op !== "filter" || filter.predicate.op !== "compare") return null;
  const { cmp, left, right } = filter.predicate;
  const bounds = (rank: ScalarExpr, limit: ScalarExpr) =>
    rank.op === "column" && isLimit(limit, placeholders);
  const upper =
    ((cmp === "<" || cmp === "<=" || cmp === "=") && bounds(left, right)) ||
    ((cmp === ">" || cmp === ">=" || cmp === "=") && bounds(right, left));
  if (!upper) return null;
  let { input } = filter;
  while (input.op === "project") input = input.input;
  const [call, more] = input.op === "window" ? input.functions : [];
  const ranks = call?.fn === "row_number" || call?.fn === "rank" || call?.fn === "dense_rank";
  return input.op === "window" && ranks && more === undefined ? input : null;
}

/** Aggregates that raise for no values of their arguments. */
const SAFE_AGGREGATES: ReadonlySet<AggregateFn> = new Set([
  "count_star",
  "count",
  "min",
  "max",
  "bool_and",
  "bool_or",
  "string_agg",
  "array_agg",
  "json_agg",
  "jsonb_agg",
]);

/** Whether `call`, over a projection that computes `exprs`, may raise for some rows. */
function mayRaise(call: AggregateCall, exprs: readonly ScalarExpr[]): boolean {
  const reads = [...call.args, ...call.orderBy.map(({ expr }) => expr)];
  if (call.filter !== null) reads.push(call.filter);
  const type = call.args[0]?.type.kind;
  // A sum of floats raises 22003 past the range of its type.
  const total =
    (call.fn === "sum" || call.fn === "avg") &&
    (call.overflow === "null" || (type !== "float32" && type !== "float64"));
  if (!total && !SAFE_AGGREGATES.has(call.fn)) return true;
  return reads.some(
    (expr) =>
      canRaise(expr) ||
      [...columnsIn(expr)].some((column) => {
        const from = exprs[column];
        return from === undefined || canRaise(from);
      }),
  );
}

const isOrdered = ({ partitionBy, orderBy }: Window): boolean =>
  partitionBy.length + orderBy.length > 0;

/** Whether one plan may compute `rel` for several uses, one of which may `stop` early. */
function isShareable(rel: Rel, stops: boolean, placeholders: number): rel is Shareable {
  switch (rel.op) {
    case "aggregate":
      // The one row of an aggregation without columns has nothing to keep.
      return rel.output.length > 0;
    case "window":
      return isOrdered(rel) && !(stops && rel.functions.some(({ args }) => args.some(canRaise)));
    case "filter": {
      const window = rankedWindow(rel, placeholders);
      return window !== null && isOrdered(window);
    }
    default:
      return false;
  }
}

/** Whether input `at` of `rel` may be left before its last row, when `rel` itself `stops`. */
function inputStops(rel: Rel, at: number, stops: boolean): boolean {
  switch (rel.op) {
    case "limit":
      return true;
    case "apply":
      return at === 0 ? stops : rel.mode !== "scalar";
    case "aggregate":
    case "window":
    case "sort":
      return false;
    case "join":
      return at === 0 && stops;
    default:
      return stops;
  }
}

interface Shape {
  /** Equal for equal plans. */
  readonly id: number;
  /** Whether every use of the plan in a statement gives the same rows. */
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

/** `call` with the expressions it reads in the place of its columns. */
function resolved(call: AggregateCall, exprs: readonly ScalarExpr[]): unknown {
  const resolve = (value: unknown): unknown => {
    if (typeof value !== "object" || value === null || ArrayBuffer.isView(value)) return value;
    if (Array.isArray(value)) return value.map(resolve);
    if ("op" in value && value.op === "column" && "index" in value)
      return exprs[Number(value.index)];
    return Object.fromEntries(Object.entries(value).map(([key, part]) => [key, resolve(part)]));
  };
  return resolve(call);
}

/** Numbers plans and expressions by what they are, each distinct one once. */
class Shapes {
  readonly #ids = new Map<string, Shape>();
  readonly #rels = new Map<Rel, Shape>();
  readonly #objects = new Map<object, Shape>();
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
    const { rel: input, exprs } = source(rel);
    const raising = rel.aggregates
      .filter((call) => mayRaise(call, exprs))
      .map((call) => this.#value(resolved(call, exprs)).id);
    const groups = this.#value([
      rel.groupBy.map((column) => exprs[column]),
      rel.groupingSets,
      raising.sort((a, b) => a - b),
    ]);
    return this.#intern(`groups:${String(this.of(input).id)},${String(groups.id)}`, whole.stable);
  }

  #intern(key: string, stable: boolean): Shape {
    let shape = this.#ids.get(key);
    if (shape === undefined) this.#ids.set(key, (shape = { id: this.#ids.size, stable }));
    return shape;
  }

  #value(value: unknown): Shape {
    if (typeof value === "object" && value !== null) {
      const cached = this.#objects.get(value);
      if (cached !== undefined) return cached;
      let shape: Shape;
      if (Array.isArray(value)) {
        shape = this.#parts("[", value);
      } else if (ArrayBuffer.isView(value)) {
        shape = this.#intern(`${value.constructor.name}:${(value as Uint8Array).join()}`, true);
      } else {
        shape = this.#object(value, false);
      }
      this.#objects.set(value, shape);
      return shape;
    }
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

  #outputShape(output: readonly OutputColumn[]): Shape {
    const cached = this.#objects.get(output);
    if (cached !== undefined) return cached;
    let key = "output";
    for (const col of output) {
      const typePart = this.#value(col.type);
      key += `${String(typePart.id)},${col.nullable ? "1" : "0"},`;
    }
    const shape = this.#intern(key, true);
    this.#objects.set(output, shape);
    return shape;
  }

  #object(node: object, rel: boolean): Shape {
    const rec = node as Readonly<Record<string, unknown>>;
    if (!rel) {
      // Fast paths for the most common immutable leaves and scalar expression shapes.
      const op = rec.op;
      if (typeof op === "string") {
        if (
          op === "column" &&
          typeof rec.index === "number" &&
          rec.type !== undefined &&
          Object.keys(node).length === 3
        ) {
          const typeShape = this.#value(rec.type);
          return this.#intern(`col:${String(rec.index)}:${String(typeShape.id)}`, true);
        }
        if (
          op === "param" &&
          typeof rec.slot === "number" &&
          rec.type !== undefined &&
          Object.keys(node).length === 3
        ) {
          const typeShape = this.#value(rec.type);
          return this.#intern(
            `prm:${String(rec.slot)}:${String(typeShape.id)}`,
            this.constantSlots.has(rec.slot),
          );
        }
        if (
          op === "isNull" &&
          typeof rec.negated === "boolean" &&
          rec.arg !== undefined &&
          rec.type !== undefined &&
          Object.keys(node).length === 4
        ) {
          const arg = this.#value(rec.arg);
          const typeShape = this.#value(rec.type);
          return this.#intern(
            `isn:${rec.negated ? "1" : "0"}:${String(arg.id)}:${String(typeShape.id)}`,
            arg.stable,
          );
        }
        if (
          op === "not" &&
          rec.arg !== undefined &&
          rec.type !== undefined &&
          Object.keys(node).length === 3
        ) {
          const arg = this.#value(rec.arg);
          const typeShape = this.#value(rec.type);
          return this.#intern(`not:${String(arg.id)}:${String(typeShape.id)}`, arg.stable);
        }
        if (
          op === "compare" &&
          typeof rec.cmp === "string" &&
          rec.left !== undefined &&
          rec.right !== undefined &&
          rec.collation !== undefined &&
          rec.type !== undefined &&
          Object.keys(node).length === 6
        ) {
          const left = this.#value(rec.left);
          const right = this.#value(rec.right);
          const col = this.#value(rec.collation);
          const typeShape = this.#value(rec.type);
          return this.#intern(
            `cmp:${rec.cmp}:${String(left.id)}:${String(right.id)}:${String(col.id)}:${String(typeShape.id)}`,
            left.stable && right.stable,
          );
        }
        if (
          (op === "and" || op === "or") &&
          Array.isArray(rec.args) &&
          rec.type !== undefined &&
          Object.keys(node).length === 3
        ) {
          const args = this.#parts("[", rec.args);
          const typeShape = this.#value(rec.type);
          return this.#intern(`${op}:${String(args.id)}:${String(typeShape.id)}`, args.stable);
        }
      } else if (typeof rec.kind === "string" && Object.keys(node).length === 1) {
        return this.#intern(`type:${rec.kind}`, true);
      }
    }
    const keys = Object.keys(node);
    if (keys.length > 1) keys.sort();
    let key = "{",
      stable = this.#stable(rec);
    for (const name of keys) {
      if (rel && name === "id") continue;
      const value = rec[name];
      if (value === undefined) continue;
      const part =
        rel && name === "output"
          ? this.#outputShape((node as Rel).output)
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
    for (const item of rels) {
      const part = this.of(item);
      key += `${String(part.id)},`;
      stable &&= part.stable;
    }
    return this.#intern(key, stable);
  }

  #stable(node: Readonly<Record<string, unknown>>): boolean {
    if (typeof node.slot === "number" && !this.constantSlots.has(node.slot)) return false;
    if (typeof node.fn === "string" && VOLATILE.has(node.fn)) return false;
    return node.op !== "workTableScan" && node.op !== "input" && node.op !== "modify";
  }
}

const isRel = (value: unknown): value is Rel =>
  typeof value === "object" && value !== null && "op" in value && "output" in value;

/** `plans`, where each repeated subplan is a plan of its own that its uses read. */
export function shareRepeatedRows(
  plans: Plans,
  /** The slots below this are the statement's placeholders. */
  placeholders: number,
  constantSlots: ReadonlySet<number>,
  builder: PlanBuilder,
): Plans {
  const { root, initPlans, pageAttempts = [], ctePlans = [] } = plans;
  const all = [root, ...[...initPlans, ...pageAttempts, ...ctePlans].map(({ plan }) => plan)];
  let shareable = 0;
  const count = (rel: Rel): Rel => {
    if (isShareable(rel, false, placeholders)) shareable++;
    return mapInputs(rel, count);
  };
  all.forEach(count);
  if (shareable < 2) return plans;

  const shapes = new Shapes(constantSlots);
  const families = new Map<number, Shareable[]>();
  const uses = new Set<Rel>();
  const visit = (rel: Rel, stops: boolean): Rel => {
    if (isShareable(rel, stops, placeholders)) {
      const { id, stable } = shapes.family(rel);
      if (stable) {
        uses.add(rel);
        const family = families.get(id);
        if (family !== undefined) {
          family.push(rel);
          // What a repeated plan reads is read once, with it.
          return rel;
        }
        families.set(id, [rel]);
      }
    }
    const ranked = rankedWindow(rel, placeholders);
    if (ranked === null)
      return mapInputs(rel, (input, at) => visit(input, inputStops(rel, at, stops)));
    visit(ranked.input, false);
    return rel;
  };
  for (const plan of all) visit(plan, false);

  const shared = new Map<number, Shared>();
  const replace = (rel: Rel): Rel => {
    const own = mapInputs(rel, replace);
    if (!uses.has(rel)) return own;
    const { id } = shapes.family(rel as Shareable),
      family = families.get(id);
    if (family === undefined || family.length < 2) return own;
    let plan = shared.get(id);
    if (plan === undefined)
      shared.set(id, (plan = new Shared(builder, shapes, own as Shareable, family)));
    return plan.read(rel as Shareable, builder);
  };
  const placed = <T extends { readonly plan: Rel }>(entries: readonly T[]): T[] =>
    entries.map((entry) => ({ ...entry, plan: replace(entry.plan) }));
  const next: Plans = {
    root: replace(root),
    initPlans: placed(initPlans),
    ...(pageAttempts.length === 0 ? {} : { pageAttempts: placed(pageAttempts) }),
  };
  const ctes = placed(ctePlans);
  for (const { slot, plan } of shared.values()) ctes.push({ slot, plan });
  if (ctes.length === 0) return next;
  const slots = new Set([...shared.values()].map(({ slot }) => slot));
  return keepReadColumns({ ...next, ctePlans: ctes }, slots, () => builder.id());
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
    /** One of the operators, over what its inputs share. */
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

  /** The rows of `rel`, read from the plan's. */
  read(rel: Shareable, builder: PlanBuilder): Rel {
    const columns = this.#columnsOf(rel),
      whole = this.plan.output;
    const same = columns.length === whole.length && columns.every((column, k) => column === k);
    const scan: Rel = {
      op: "cteScan",
      id: builder.id(),
      slot: this.slot,
      output: same ? rel.output : whole,
    };
    if (same) return scan;
    return {
      op: "project",
      id: builder.id(),
      input: scan,
      exprs: columns.map((index, k) => {
        const type = rel.output[k]?.type;
        if (type === undefined) throw new TypeError("An aggregation lacks an output column");
        return { op: "column", index, type };
      }),
      output: rel.output,
    };
  }

  /** The columns of the plan that are the output of `rel`. */
  #columnsOf(rel: Shareable): readonly number[] {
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
