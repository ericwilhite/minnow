/**
 * Bridges constant-expression evaluation between `engine/optimizer.ts` / `next/lower/` and the
 * 1.0 scalar kernel evaluator injected by `next/owner/const-eval.ts` (keeping `next/lower/` free
 * of `next/exec/` dependencies).
 */
import type { AstConstEvaluator, AstConstResult } from "../../engine/optimizer.js";
import { withConstEvaluator } from "../../engine/optimizer.js";
import type { Expression } from "../../plan/model.js";
import type { CatalogView } from "../access/catalog.js";
import type { ScalarConstEvaluator } from "./active-const-eval.js";
import { ParameterTypes, settle } from "./coerce.js";
import { PlanningError } from "./errors.js";
import { lowerExpression, type ExpressionState, type Scope } from "./expressions.js";

const EMPTY_SCOPE: Scope = {
  column: () => undefined,
};

function isDataExceptionError(error: unknown): boolean {
  if (error instanceof PlanningError) {
    return error.sqlState.startsWith("22");
  }
  return false;
}

/**
 * Evaluates a column-free, parameter-free, subquery-free SQL AST expression through the real 1.0
 * lowerer and injected scalar kernel evaluator, matching PostgreSQL's `eval_const_expressions`
 * type resolution, implicit casts, and runtime errors without maintaining a duplicate evaluator.
 */
export function createAstConstEvaluator(
  evalScalar: ScalarConstEvaluator,
  catalog: CatalogView,
): AstConstEvaluator {
  const refCache = new WeakMap<Expression, AstConstResult>();
  return (expression: Expression): AstConstResult => {
    const byRef = refCache.get(expression);
    if (byRef !== undefined) return byRef;
    const flags = { usedClock: false };
    const state: ExpressionState = {
      parameters: new ParameterTypes(0),
      catalog,
      clock() {
        flags.usedClock = true;
        return 0;
      },
      volatile: false,
      sequences: false,
    };
    let outcome: AstConstResult;
    try {
      const lowered = withConstEvaluator(undefined, () =>
        lowerExpression(expression, EMPTY_SCOPE, state),
      );
      if (flags.usedClock || state.volatile || state.sequences || state.stable === true) {
        outcome = { ok: false, mayError: false };
      } else {
        const isUnknownText = lowered.pending?.kind === "text";
        const isBareNull = lowered.pending?.kind === "null";
        const settled = settle(lowered, state.parameters);
        const res = evalScalar(settled.expr);
        if (!res.ok) {
          outcome = res;
        } else {
          let key = isUnknownText ? `${res.key}:u` : isBareNull ? "const:null:" : res.key;
          if (!res.isNull && expression.kind === "call" && expression.name === "COALESCE") {
            for (const arg of expression.arguments) {
              const argLowered = withConstEvaluator(undefined, () =>
                lowerExpression(arg, EMPTY_SCOPE, state),
              );
              const argSettled = settle(argLowered, state.parameters);
              const argRes = evalScalar(argSettled.expr);
              if (!argRes.ok) break;
              if (!argRes.isNull) {
                if (argSettled.expr.type.kind === settled.expr.type.kind) {
                  key = argRes.key;
                }
                break;
              }
            }
          }
          const isBoolType = settled.expr.type.kind === "bool";
          outcome = {
            ok: true,
            isNull: res.isNull,
            ...(res.bool !== undefined ? { bool: res.bool } : {}),
            ...(res.text !== undefined ? { text: res.text } : {}),
            key,
            isBoolType,
            isBareNull,
            type: lowered.pending?.kind ?? settled.expr.type,
          };
        }
      }
    } catch (error) {
      outcome = isDataExceptionError(error)
        ? { ok: false, mayError: true }
        : { ok: false, mayError: false };
    }
    refCache.set(expression, outcome);
    return outcome;
  };
}
