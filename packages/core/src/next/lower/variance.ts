/**
 * VAR_POP, VAR_SAMP, STDDEV_POP and STDDEV_SAMP (VARIANCE and STDDEV are the sample forms).
 * PostgreSQL answers double precision for floats, from a running mean, and NUMERIC for integers
 * and NUMERIC, from exact sums. The float forms are aggregates of their own; the exact forms are
 * count(x), sum(x) and sum(x²) with the final built here over them.
 */
import type { ScalarExpr, VarianceFn } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { decimalLiteral, integerLiteral } from "./literals.js";

const NUMERIC: PhysicalType = { kind: "decimal", precision: null, scale: null };
const BOOL: PhysicalType = { kind: "bool" };
const INT8: PhysicalType = { kind: "int64" };

const VARIANCES: Readonly<Record<string, VarianceFn>> = {
  VAR_POP: "var_pop",
  VAR_SAMP: "var_samp",
  STDDEV_POP: "stddev_pop",
  STDDEV_SAMP: "stddev_samp",
};

/** The variance aggregate a front-end call or window names, if it names one. */
export function varianceOf(name: string): VarianceFn | undefined {
  return Object.hasOwn(VARIANCES, name) ? VARIANCES[name] : undefined;
}

/** Whether the variance of `type` comes from exact sums. */
export function exactVarianceInput(type: PhysicalType): boolean {
  return type.kind === "int32" || type.kind === "int64" || type.kind === "decimal";
}

const call = (fn: string, ...args: ScalarExpr[]): ScalarExpr => ({
  op: "call",
  fn,
  args,
  type: NUMERIC,
});

const numeric = (input: ScalarExpr): ScalarExpr =>
  input.type.kind === "decimal" ? input : { op: "cast", input, type: NUMERIC, implicit: true };

function required(literal: ScalarExpr | null): ScalarExpr {
  if (literal === null) throw new RangeError("A variance constant is out of range");
  return literal;
}

/** x² in NUMERIC, so no integer product overflows. */
export function square(x: ScalarExpr): ScalarExpr {
  return call("mul", numeric(x), numeric(x));
}

/** x < 0, or x ≥ 0: DISTINCT values with one sign have distinct squares. */
export function signed(x: ScalarExpr, negative: boolean): ScalarExpr {
  return {
    op: "compare",
    cmp: negative ? "<" : ">=",
    left: numeric(x),
    right: decimalLiteral(0n, 0, NUMERIC),
    collation: null,
    type: BOOL,
  };
}

/** a + b, where a missing sum adds nothing. */
export function addSums(a: ScalarExpr, b: ScalarExpr): ScalarExpr {
  const zero = decimalLiteral(0n, 0, NUMERIC);
  return call("add", call("coalesce", a, zero), call("coalesce", b, zero));
}

const FINAL = {
  var_pop: "numeric_var_pop",
  var_samp: "numeric_var_samp",
  stddev_pop: "numeric_stddev_pop",
  stddev_samp: "numeric_stddev_samp",
} as const satisfies Record<VarianceFn, string>;

/** The final over count(x) (bigint), sum(x) and sum(x²); NULL for too few values. */
export function exactVariance(
  fn: VarianceFn,
  count: ScalarExpr,
  sum: ScalarExpr,
  squares: ScalarExpr,
): ScalarExpr {
  const least = fn === "var_samp" || fn === "stddev_samp" ? 1n : 0n;
  return {
    op: "case",
    branches: [
      {
        when: {
          op: "compare",
          cmp: ">",
          left: count,
          right: required(integerLiteral(least, INT8)),
          collation: null,
          type: BOOL,
        },
        then: call(FINAL[fn], numeric(count), numeric(sum), squares),
      },
    ],
    otherwise: null,
    type: NUMERIC,
  };
}
