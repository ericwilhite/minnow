import type { Expression } from "../../plan/model.js";
import { encodeQueryIdentity } from "../../engine/query-identity.js";
import type { ScalarExpr, SortKey } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { settle, type Typed } from "./coerce.js";
import { sortCollation } from "./collation.js";
import { PlanningError, unsupported } from "./errors.js";
import { lowerExpression, type ExpressionState, type Scope } from "./expressions.js";

/** Exact structural identity after coercion (including privately normalized
 * temporal casts). No evaluation or reassociation: ORDER BY may reuse its
 * argument slot just as PostgreSQL's aggregate target list does. */
export function sameExpression(a: unknown, b: unknown): boolean {
  if (a === b) return true;
  if (a === null || b === null || typeof a !== "object" || typeof b !== "object") return false;
  if (ArrayBuffer.isView(a) || ArrayBuffer.isView(b)) {
    if (
      !ArrayBuffer.isView(a) ||
      !ArrayBuffer.isView(b) ||
      a.constructor !== b.constructor ||
      a.byteLength !== b.byteLength
    )
      return false;
    const x = new Uint8Array(a.buffer, a.byteOffset, a.byteLength),
      y = new Uint8Array(b.buffer, b.byteOffset, b.byteLength);
    for (let i = 0; i < x.length; i++) if (x[i] !== y[i]) return false;
    return true;
  }
  const x = Object.entries(a),
    y = Object.entries(b);
  return (
    x.length === y.length &&
    x.every(
      ([key, value]) =>
        Object.hasOwn(b, key) && sameExpression(value, (b as Record<string, unknown>)[key]),
    )
  );
}

/**
 * `sum(x ORDER BY y)`: the ORDER BY of an aggregate that is not a collecting one (string_agg,
 * array_agg and the JSON aggregates order their own input).
 *
 * PostgreSQL feeds each such aggregate its rows in that order. Most results don't depend on it, but
 * a sum of floats does (each addition rounds), and MIN / MAX return the last of equal values that
 * print differently (1.0 and 1.00, 0 and -0, 1 month and 30 days). Those need their input sorted;
 * for the others the clause is only checked and, where it could fail or have an effect of its own,
 * evaluated.
 */
export interface InputOrder {
  readonly keys: ReadonlyArray<{
    readonly typed: Typed;
    /** Under FILTER, `typed` is NULL for a dropped row; this is the key without that. */
    readonly unfiltered?: Typed;
    readonly direction: "asc" | "desc";
    readonly nulls: "first" | "last";
  }>;
  /** The aggregate's result depends on the order. */
  readonly matters: boolean;
}

const ROUNDING: ReadonlySet<string> = new Set(["float32", "float64"]);
const SEVERAL_FORMS: ReadonlySet<string> = new Set(["float32", "float64", "decimal", "interval"]);

/** Whether `fn` over `type` gives another result for another order of its input. */
function orderMatters(fn: string, type: PhysicalType): boolean {
  if (fn === "min" || fn === "max") return SEVERAL_FORMS.has(type.kind);
  return fn !== "count" && ROUNDING.has(type.kind);
}

/**
 * The ORDER BY of `call`, an aggregate `fn` over `input`: for DISTINCT, the order its distinct
 * values are taken in (ascending unless `orderBy` says otherwise); else the order of its input,
 * absent where that changes nothing.
 */
export function aggregateOrder(
  call: Extract<Expression, { kind: "call" }>,
  fn: string,
  input: Typed,
  scope: Scope,
  state: ExpressionState,
): { readonly orderBy: InputOrder["keys"]; readonly inputOrder?: InputOrder } {
  const order = call.aggregateOrderBy;
  if (order === undefined || order.length === 0) return { orderBy: [] };
  const argument = encodeQueryIdentity(call.arguments[0] ?? null);
  const lowerKey = (expression: Expression): Typed =>
    settle(lowerExpression(expression, scope, state), state.parameters);
  const keys = order.map((entry) => {
    const inner = call.distinct === true ? undefined : filteredKey(entry.expression, call);
    const unfiltered = inner === undefined ? undefined : lowerKey(inner);
    // A dropped row's place changes nothing, so its key is read as it is if that cannot fail.
    const plain = unfiltered !== undefined && inert(unfiltered.expr);
    const typed = plain ? unfiltered : lowerKey(entry.expression);
    if (typed.expr.type.kind === "json" && !typed.expr.type.binary)
      throw new PlanningError("could not identify an ordering operator for type json", "42883");
    if (call.distinct === true && encodeQueryIdentity(entry.expression) !== argument)
      throw new PlanningError(
        "in an aggregate with DISTINCT, ORDER BY expressions must appear in argument list",
        "42P10",
      );
    return {
      typed,
      ...(unfiltered === undefined || plain ? {} : { unfiltered }),
      direction: entry.direction,
      nulls: entry.nulls ?? (entry.direction === "desc" ? ("first" as const) : ("last" as const)),
    };
  });
  const matters = orderMatters(fn, input.expr.type);
  const [first] = keys;
  if (call.distinct === true)
    return {
      orderBy: matters && first?.direction === "desc" ? [{ ...first, typed: input }] : [],
    };
  return matters || keys.some(({ typed }) => !inert(typed.expr))
    ? { orderBy: [], inputOrder: { keys, matters } }
    : { orderBy: [] };
}

/** The key `key` stands for where the parser made it, and the argument, NULL for the rows FILTER
 * drops (`CASE WHEN condition THEN … END`). */
function filteredKey(
  key: Expression,
  call: Extract<Expression, { kind: "call" }>,
): Expression | undefined {
  const [argument] = call.arguments;
  if (key.kind !== "case" || argument?.kind !== "case") return undefined;
  const [branch] = key.branches,
    [own] = argument.branches;
  return branch !== undefined &&
    own !== undefined &&
    key.branches.length === 1 &&
    argument.branches.length === 1 &&
    key.otherwise === undefined &&
    argument.otherwise === undefined &&
    encodeQueryIdentity(branch.when) === encodeQueryIdentity(own.when)
    ? branch.then
    : undefined;
}

/** Whether evaluating `expr` can neither fail nor have an effect. */
function inert(expr: ScalarExpr): boolean {
  return expr.op === "column" || expr.op === "literal" || expr.op === "param";
}

/**
 * The sort below an aggregation that gives every aggregate the input order it asks for, or null
 * where none does. `keyOf` places an order expression in the sort's input.
 */
export function inputSort(
  orders: ReadonlyArray<InputOrder | undefined>,
  keyOf: (typed: Typed) => ScalarExpr,
): SortKey[] | null {
  // A key FILTER guards is the unguarded one of another aggregate, which computes it for all rows.
  const computed = orders.flatMap((order) =>
    (order?.keys ?? []).filter(({ unfiltered }) => unfiltered === undefined),
  );
  const sortKeys = (order: InputOrder): SortKey[] =>
    order.keys.map(({ typed: own, unfiltered, direction, nulls }) => {
      const typed =
        unfiltered !== undefined &&
        computed.some((key) => sameExpression(key.typed.expr, unfiltered.expr))
          ? unfiltered
          : own;
      return { expr: keyOf(typed), direction, nulls, collation: sortCollation(typed) };
    });
  const same = (a: SortKey, b: SortKey | undefined): boolean =>
    b !== undefined &&
    a.expr.op === "column" &&
    b.expr.op === "column" &&
    a.expr.index === b.expr.index &&
    a.direction === b.direction &&
    a.nulls === b.nulls &&
    a.collation === b.collation;
  let sorted: SortKey[] = [];
  const evaluated: SortKey[] = [];
  for (const order of orders) {
    if (order === undefined) continue;
    const keys = sortKeys(order);
    if (!order.matters) {
      evaluated.push(...keys);
      continue;
    }
    const [short, long] = keys.length < sorted.length ? [keys, sorted] : [sorted, keys];
    if (!short.every((key, index) => same(key, long[index])))
      throw unsupported("aggregate", "aggregates over inputs in different orders");
    sorted = long;
  }
  // An order that changes no result only has to be evaluated, for the errors it may raise.
  const keys = [
    ...sorted,
    ...evaluated.filter((key, index) => !evaluated.slice(0, index).some((k) => same(k, key))),
  ];
  return keys.length === 0 ? null : keys;
}
