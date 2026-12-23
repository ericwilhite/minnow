/**
 * Moves conditions below the operators that would otherwise do their work for every row:
 *
 * 1. **Selection pushdown.** `WHERE` over a derived table that groups, ranks or combines rows
 *    (`SELECT … FROM (SELECT …, row_number() OVER (PARTITION BY cid …)) t WHERE cid = 7`), and
 *    `HAVING` conditions on group keys. A condition moves below
 *    - a `window` when it reads only partition columns (whole partitions leave or stay),
 *    - an `aggregate` when it reads only group keys (whole groups leave or stay),
 *    - `distinct`, `setOp` and an unlimited `sort`,
 *    - a join, onto the one input it reads, where that input is preserved.
 * 2. **Constants across join keys.** `l.k = r.k AND l.k = 7` implies `r.k = 7`: the inputs of an
 *    equality join restrict each other. An equality or IN list always moves across; a range only
 *    where it lets an index bound the read.
 *
 * A condition that reaches a table scan joins the scan's own, and the access path is chosen
 * again (access-path.ts), so it can use an index.
 *
 * ## Soundness
 * - Only conditions that cannot raise an error, run no volatile function and do not wait for an
 *   init plan move: evaluating one earlier, on more rows, is unobservable. Nothing moves below an
 *   operator that evaluates a volatile function per row.
 * - A plan with a constant that raises an error (`1 / 0 = 0`) keeps its shape: PostgreSQL raises it
 *   while planning, and fewer rows could hide it here. Elsewhere a condition moves ahead of one
 *   that can fail only if it is as cheap as any: PostgreSQL tests a scan's conditions by cost.
 * - Every operation allowed in a moved condition treats equal values alike (`0.0`/`-0.0`,
 *   `1.0`/`1.00`), so a condition holds for a group's or partition's every row or for none.
 * - Nothing moves below LIMIT, OFFSET, grouping sets, recursion, an ungrouped aggregate (one row
 *   for no input), or onto an outer join's null-extended input.
 */
import type { CatalogView } from "../access/catalog.js";
import type { Rel, ScalarExpr } from "../ir/ir.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { accessPath } from "./access-path.js";
import {
  isNonThrowingPureExpr,
  isPureNonVolatileExpr,
  VOLATILE_FNS,
} from "./aggregate-pushdown.js";
import type { Typed } from "./coerce.js";
import { evalActiveScalarConst } from "./const-eval.js";
import { columnsIn, mapColumns, TableRead, type PlanBuilder } from "./plan.js";
import { mapInputs, operandsOf, rowExpressions, sameColumn } from "./tree.js";

type JoinRel = Extract<Rel, { op: "join" }>;
type ScanRel = Extract<Rel, { op: "scan" }>;
type Comparison = Extract<ScalarExpr, { op: "compare" }>["cmp"];

const LEAVES = { column: true, literal: true, param: true };
const BOOL: PhysicalType = { kind: "bool" };

function conjunctsOf(expr: ScalarExpr | null): readonly ScalarExpr[] {
  if (expr === null) return [];
  return expr.op === "and" ? expr.args.flatMap(conjunctsOf) : [expr];
}

function conjunction(conjuncts: readonly ScalarExpr[]): ScalarExpr | null {
  const [first] = conjuncts;
  if (first === undefined) return null;
  return conjuncts.length === 1 ? first : { op: "and", args: conjuncts, type: BOOL };
}

/** Structural identity (literals by value). */
function identity(expr: ScalarExpr): string {
  return JSON.stringify(expr, (_key, value: unknown) =>
    typeof value === "bigint"
      ? `${value.toString()}n`
      : typeof value === "number" && (!Number.isFinite(value) || Object.is(value, -0))
        ? `#${Object.is(value, -0) ? "-0" : String(value)}`
        : value,
  );
}

/** `existing` and the conditions of `added` it does not already have. */
function merged(
  existing: readonly ScalarExpr[],
  added: readonly ScalarExpr[],
): readonly ScalarExpr[] {
  const known = new Set(existing.map(identity));
  const out = [...existing];
  for (const conjunct of added) {
    const key = identity(conjunct);
    if (known.has(key)) continue;
    known.add(key);
    out.push(conjunct);
  }
  return out;
}

/** `conjunct` over `node`'s input columns: `to` maps each column, or gives undefined. */
function remap(conjunct: ScalarExpr, to: (index: number) => number | undefined): ScalarExpr | null {
  const columns = new Map<number, number>();
  for (const index of columnsIn(conjunct)) {
    const mapped = to(index);
    if (mapped === undefined) return null;
    columns.set(index, mapped);
  }
  return mapColumns(conjunct, (index) => columns.get(index) ?? index);
}

const within =
  (width: number, offset = 0) =>
  (index: number): number | undefined =>
    index >= offset && index < offset + width ? index - offset : undefined;

/** The partition column holding the same value as output column `index`, if one does. */
function partitionColumn(node: Extract<Rel, { op: "window" }>, index: number): number | undefined {
  // Lowering projects the partition expressions beside the columns they came from.
  return node.partitionBy.find((at) => sameColumn(node.input, at, index));
}

export interface FilterPushdown {
  readonly catalog: CatalogView;
  readonly builder: PlanBuilder;
  readonly initSlots: ReadonlySet<number>;
}

class Pushdown {
  /** Scans that a moved condition turned into index reads. */
  #indexed = 0;
  constructor(readonly context: FilterPushdown) {}

  #constant(expr: ScalarExpr): boolean {
    return columnsIn(expr).size === 0 && isPureNonVolatileExpr(expr, this.context.initSlots);
  }

  #pure(exprs: readonly ScalarExpr[]): boolean {
    return exprs.every((expr) => isPureNonVolatileExpr(expr, this.context.initSlots));
  }

  /**
   * Whether `conjunct` may be tested before `predicate`: where that can fail, only one comparison,
   * which nothing is cheaper than. PostgreSQL tests a scan's conditions by cost, so a longer one
   * would hide an error it raises.
   */
  #before(predicate: ScalarExpr | null, conjunct: ScalarExpr): boolean {
    return (
      predicate === null ||
      isNonThrowingPureExpr(predicate, this.context.initSlots) ||
      (conjunct.op === "compare" && operandsOf(conjunct).every(({ op }) => op in LEAVES))
    );
  }

  #movable(expr: ScalarExpr): boolean {
    return columnsIn(expr).size > 0 && isNonThrowingPureExpr(expr, this.context.initSlots);
  }

  /**
   * Where `conjunct` over `node`'s output may move: the inputs it filters instead (by position, as
   * tree.ts `mapInputs` counts them), or null when it has to stay above `node`.
   */
  #through(
    node: Rel,
    conjunct: ScalarExpr,
  ): ReadonlyArray<readonly [input: number, conjunct: ScalarExpr]> | null {
    const one = (mapped: ScalarExpr | null, input = 0) =>
      mapped === null ? null : ([[input, mapped]] as const);
    switch (node.op) {
      case "filter":
        return this.#pure([node.predicate]) && this.#before(node.predicate, conjunct)
          ? one(conjunct)
          : null;
      case "project":
        if (!this.#pure(node.exprs)) return null;
        return one(
          remap(conjunct, (index) => {
            const expr = node.exprs[index];
            return expr?.op === "column" ? expr.index : undefined;
          }),
        );
      case "window":
        if (!this.#pure(node.functions.flatMap((fn) => fn.args))) return null;
        return one(remap(conjunct, (index) => partitionColumn(node, index)));
      case "aggregate":
        if (
          node.groupingSets !== null ||
          !this.#pure(
            node.aggregates.flatMap((call) => [
              ...call.args,
              ...(call.filter === null ? [] : [call.filter]),
            ]),
          )
        )
          return null;
        return one(remap(conjunct, (index) => node.groupBy[index]));
      case "distinct":
        return one(conjunct);
      case "sort":
        return node.limit === null && node.offset === null ? one(conjunct) : null;
      case "setOp":
        for (const index of columnsIn(conjunct)) {
          const type = node.output[index]?.type;
          if (
            type === undefined ||
            !node.inputs.every((input) => {
              const from = input.output[index]?.type;
              return from !== undefined && samePhysicalType(from, type);
            })
          )
            return null;
        }
        return node.inputs.map((_, input) => [input, conjunct] as const);
      case "apply":
        // A volatile subquery runs once per outer row, which is observable.
        return node.memoize ? one(remap(conjunct, within(node.outer.output.length))) : null;
      case "join": {
        const width = node.left.output.length;
        if (node.kind === "right" || node.kind === "full" || node.kind === "cross") return null;
        const left = remap(conjunct, within(width));
        if (left !== null) return one(left);
        return node.kind === "inner"
          ? one(remap(conjunct, within(node.right.output.length, width)), 1)
          : null;
      }
      default:
        return null;
    }
  }

  /** Whether `conjunct` moves below an operator other than a projection or another filter. */
  #worthMoving(node: Rel, conjunct: ScalarExpr): boolean {
    const moved = this.#through(node, conjunct);
    if (moved === null) return false;
    if (node.op !== "project" && node.op !== "filter") return true;
    return moved.some(([, inner]) => this.#worthMoving(node.input, inner));
  }

  /** `node`'s rows that satisfy `conjuncts`, each applied as far down as it can move. */
  #place(node: Rel, conjuncts: readonly ScalarExpr[]): Rel {
    if (conjuncts.length === 0) return node;
    if (node.op === "scan") return this.#scan(node, conjuncts);
    const stay: ScalarExpr[] = [];
    const down: ScalarExpr[][] = [];
    for (const conjunct of conjuncts) {
      const moved = this.#through(node, conjunct);
      if (moved === null) stay.push(conjunct);
      else for (const [input, inner] of moved) (down[input] ??= []).push(inner);
    }
    const placed = mapInputs(node, (input, at) => this.#place(input, down[at] ?? []));
    return this.#filtered(placed, stay);
  }

  #filtered(node: Rel, conjuncts: readonly ScalarExpr[]): Rel {
    if (conjuncts.length === 0) return node;
    const below = node.op === "filter" ? conjunctsOf(node.predicate) : [];
    const predicate = conjunction(merged(below, conjuncts));
    if (predicate === null) return node;
    if (node.op === "filter") return { ...node, predicate };
    return {
      op: "filter",
      id: this.context.builder.id(),
      input: node,
      predicate,
      output: node.output,
    };
  }

  /** The scan under its own conditions and `conjuncts`, by the best access path. */
  #scan(node: ScanRel, conjuncts: readonly ScalarExpr[]): Rel {
    if (!conjuncts.every((conjunct) => this.#before(node.filter, conjunct)))
      return this.#filtered(node, conjuncts);
    const { catalog, builder } = this.context;
    const own = conjunctsOf(node.filter);
    const all = merged(own, conjuncts);
    if (all.length === own.length) return node;
    const table = catalog.table(node.tableId);
    // A constant that raises an error keeps its place among the scan's conditions.
    if (
      table !== undefined &&
      node.runtimeFilters.length === 0 &&
      own.every((conjunct) => columnsIn(conjunct).size > 0)
    ) {
      const read = new TableRead(table, table.name);
      const defs = node.columns.map((id) => table.columns.find((def) => def.id === id));
      if (defs.every((def, at) => def !== undefined && read.use(def) === at)) {
        const typed = all.map((expr): Typed => ({ expr, nullable: true, big: false }));
        const path = accessPath(read, typed, builder, node.emitLocator);
        let leaf = path.rel;
        while (leaf.op === "filter") leaf = leaf.input;
        if (leaf.op !== "scan") {
          this.#indexed++;
          return path.rel;
        }
      }
    }
    return { ...node, filter: conjunction(all) };
  }

  /** Whether `conjunct` compares column `column` alone with constants: equality, IN or a range. */
  #bounds(conjunct: ScalarExpr, column: number): boolean {
    const is = (expr: ScalarExpr) => expr.op === "column" && expr.index === column;
    if (conjunct.op === "compare")
      return (
        conjunct.cmp !== "<>" &&
        ((is(conjunct.left) && this.#constant(conjunct.right)) ||
          (is(conjunct.right) && this.#constant(conjunct.left)))
      );
    return (
      conjunct.op === "inList" &&
      !conjunct.negated &&
      is(conjunct.arg) &&
      conjunct.list.every((item) => this.#constant(item))
    );
  }

  /** Adds the conjuncts of `predicate` that bound column `column` to `out`. */
  #collect(predicate: ScalarExpr | null, column: number, out: ScalarExpr[]): void {
    if (predicate === null) return;
    if (predicate.op === "and") for (const arg of predicate.args) this.#collect(arg, column, out);
    else if (this.#bounds(predicate, column)) out.push(predicate);
  }

  /**
   * Comparisons with constants that output column `column` of `node` satisfies in every row, each
   * over whatever single column holds it below. One path down the tree and no copies: nested
   * subqueries ask at every level.
   */
  #constants(node: Rel, column: number): readonly ScalarExpr[] {
    const out: ScalarExpr[] = [];
    let at = node;
    let index = column;
    for (;;) {
      switch (at.op) {
        case "scan":
          this.#collect(at.filter, index, out);
          return out;
        case "keyLookup":
        case "indexRange":
          for (const known of this.#indexConstants(at)) this.#collect(known, index, out);
          return out;
        case "filter":
          this.#collect(at.predicate, index, out);
          break;
        case "project": {
          const expr = at.exprs[index];
          if (expr?.op !== "column") return out;
          index = expr.index;
          break;
        }
        case "aggregate": {
          const from = at.groupBy[index];
          if (at.groupingSets !== null || from === undefined) return out;
          index = from;
          break;
        }
        case "window":
          if (index >= at.input.output.length) return out;
          break;
        case "distinct":
        case "sort":
        case "limit":
          break;
        case "fetch":
          if (index >= at.input.output.length) return out;
          break;
        case "apply":
          if (index >= at.outer.output.length) return out;
          at = at.outer;
          continue;
        case "join": {
          if (at.kind === "right" || at.kind === "full" || at.kind === "cross") return out;
          const width = at.left.output.length;
          if (index < width) {
            at = at.left;
            continue;
          }
          if (at.kind !== "inner") return out;
          index -= width;
          at = at.right;
          continue;
        }
        default:
          return out;
      }
      at = at.input;
    }
  }

  /** What an index read's keys say about its output columns. */
  #indexConstants(node: Extract<Rel, { op: "keyLookup" | "indexRange" }>): readonly ScalarExpr[] {
    const table = this.context.catalog.table(node.tableId);
    const index = table?.indexes.find((candidate) => candidate.id === node.indexId);
    if (table === undefined || index === undefined) return [];
    const columnAt = (position: number): ScalarExpr | null => {
      const id = index.columnIds[position];
      const at = id === undefined ? -1 : node.columns.indexOf(id);
      const type = node.output[at]?.type;
      return at === -1 || type === undefined ? null : { op: "column", index: at, type };
    };
    const compare = (position: number, cmp: Comparison, key: ScalarExpr): ScalarExpr[] => {
      const left = columnAt(position);
      return left === null
        ? []
        : [{ op: "compare", cmp, left, right: key, collation: "default", type: BOOL }];
    };
    if (node.op === "keyLookup") {
      if (node.arrayKeys !== undefined) return [];
      const [first] = node.keys;
      if (first === undefined) return [];
      if (node.keys.length === 1) return first.flatMap((key, at) => compare(at, "=", key));
      const arg = columnAt(0);
      if (first.length !== 1 || arg === null) return [];
      return [
        {
          op: "inList",
          negated: false,
          arg,
          list: node.keys.flatMap((tuple) => tuple.slice(0, 1)),
          collation: "default",
          type: BOOL,
        },
      ];
    }
    const lower = node.lower?.keys ?? [];
    const upper = node.upper?.keys ?? [];
    const out: ScalarExpr[] = [];
    let equal = 0;
    for (; equal < lower.length && equal < upper.length; equal++) {
      const low = lower[equal];
      const high = upper[equal];
      if (low === undefined || high === undefined || identity(low) !== identity(high)) break;
      const last = equal === lower.length - 1 || equal === upper.length - 1;
      if (last && (node.lower?.inclusive !== true || node.upper?.inclusive !== true)) break;
      for (const c of compare(equal, "=", low)) out.push(c);
    }
    const low = lower[equal];
    if (low !== undefined) {
      const above = equal === lower.length - 1 && node.lower?.inclusive === false ? ">" : ">=";
      for (const c of compare(equal, above, low)) out.push(c);
    }
    const high = upper[equal];
    if (high !== undefined) {
      const below = equal === upper.length - 1 && node.upper?.inclusive === false ? "<" : "<=";
      for (const c of compare(equal, below, high)) out.push(c);
    }
    return out;
  }

  /** Restricts each input of an equality join by what the other's key columns are known to be. */
  #acrossKeys(node: JoinRel): JoinRel {
    // Mark joins: only the correlation keys exclude build rows; a tested key's NULL or mismatch
    // decides the result.
    const keys = node.kind === "mark" ? (node.correlated ?? 0) : node.leftKeys.length;
    if (keys === 0 || node.kind === "right" || node.kind === "full" || node.kind === "cross")
      return node;
    const toRight = this.#restricted(node.left, node.leftKeys, node.right, node.rightKeys, keys);
    const right = toRight ?? node.right;
    const left =
      node.kind === "inner" || node.kind === "semi"
        ? this.#restricted(node.right, node.rightKeys, node.left, node.leftKeys, keys)
        : null;
    return toRight === null && left === null ? node : { ...node, left: left ?? node.left, right };
  }

  /** `to` under the constants of `from` that the first `count` keys carry over, or null: none. */
  #restricted(
    from: Rel,
    fromKeys: readonly ScalarExpr[],
    to: Rel,
    toKeys: readonly ScalarExpr[],
    count: number,
  ): Rel | null {
    const always: ScalarExpr[] = [];
    const ranges: ScalarExpr[] = [];
    for (let at = 0; at < count; at++) {
      const source = fromKeys[at];
      const target = toKeys[at];
      if (
        source?.op !== "column" ||
        target?.op !== "column" ||
        !samePhysicalType(source.type, target.type)
      )
        continue;
      const constants = this.#constants(from, source.index);
      if (constants.length === 0) continue;
      const over = (conjunct: ScalarExpr) => mapColumns(conjunct, () => target.index);
      const known = new Set(
        this.#constants(to, target.index).map((conjunct) => identity(over(conjunct))),
      );
      for (const constant of constants) {
        const moved = over(constant);
        const key = identity(moved);
        if (known.has(key)) continue;
        known.add(key);
        if (moved.op === "inList" || (moved.op === "compare" && moved.cmp === "="))
          always.push(moved);
        else ranges.push(moved);
      }
    }
    const placed = always.length === 0 ? to : this.#place(to, always);
    if (always.length === 0 && ranges.length > 0) {
      const before = this.#indexed;
      const bounded = this.#place(to, ranges);
      if (this.#indexed > before) return bounded;
    }
    return placed === to ? null : placed;
  }

  rewrite(node: Rel): Rel {
    let current = node;
    if (current.op === "filter") {
      const { input } = current;
      const down: ScalarExpr[] = [];
      const stay: ScalarExpr[] = [];
      // Lowering orders conditions by cost, as PostgreSQL does: one after a condition that can fail
      // must not hide its error.
      let ordered = false;
      for (const conjunct of conjunctsOf(current.predicate)) {
        if (!ordered && this.#movable(conjunct) && this.#worthMoving(input, conjunct)) {
          down.push(conjunct);
          continue;
        }
        stay.push(conjunct);
        ordered ||= !isNonThrowingPureExpr(conjunct, this.context.initSlots);
      }
      if (down.length > 0) {
        const placed = this.#place(input, down);
        const predicate = conjunction(stay);
        if (predicate === null) return this.rewrite(placed);
        current = { ...current, input: placed, predicate };
      }
    }
    if (current.op === "join") current = this.#acrossKeys(current);
    return mapInputs(current, (input) => this.rewrite(input));
  }
}

/** Whether `expr` holds a constant that raises an error, such as `1 / 0` or `CAST('x' AS INT)`. */
function hasConstantError(root: ScalarExpr, initSlots: ReadonlySet<number>): boolean {
  let found = false;
  const evaluate = (expr: ScalarExpr): void => {
    if (expr.op === "literal" || isNonThrowingPureExpr(expr, initSlots)) return;
    // Without an evaluator (a lowerer on its own) every constant left unfolded may fail.
    if (evalActiveScalarConst(expr)?.ok !== true) found = true;
  };
  // Only the largest constant expressions are evaluated: a chain of operators once, not per link.
  const constant = (expr: ScalarExpr): boolean => {
    if (expr.op === "literal") return true;
    if (expr.op === "column" || expr.op === "param") return false;
    const operands = operandsOf(expr);
    const constants = operands.filter(constant);
    if (constants.length === operands.length && !(expr.op === "call" && VOLATILE_FNS.has(expr.fn)))
      return true;
    for (const operand of constants) evaluate(operand);
    return false;
  };
  if (constant(root)) evaluate(root);
  return found;
}

/** Whether some expression of `rel` holds a constant that raises an error. */
function failsAlways(rel: Rel, initSlots: ReadonlySet<number>): boolean {
  let found = rowExpressions(rel).some(
    (expr) => !isNonThrowingPureExpr(expr, initSlots) && hasConstantError(expr, initSlots),
  );
  mapInputs(rel, (input) => {
    found ||= failsAlways(input, initSlots);
    return input;
  });
  return found;
}

/** `rel` with its conditions moved toward the tables they read (see the module comment). */
export function pushFilters(rel: Rel, context: FilterPushdown): Rel {
  if (failsAlways(rel, context.initSlots)) return rel;
  return new Pushdown(context).rewrite(rel);
}
