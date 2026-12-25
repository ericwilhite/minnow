/**
 * The evaluator lowering uses for constants: `next/owner/const-eval.ts` injects the 1.0 scalar
 * kernels (`next/lower/` must not import `next/exec/`), and it is active while one statement is
 * lowered. Apart from `const-eval.ts` because coercion needs it, and that file needs coercion.
 */
import type { ScalarExpr } from "../ir/ir.js";

export type ScalarConstResult =
  | {
      readonly ok: true;
      readonly isNull: boolean;
      readonly bool?: boolean;
      readonly text?: string;
      readonly key: string;
    }
  | {
      readonly ok: false;
      readonly mayError: boolean;
      /** What the kernel raised, when it raised one of PostgreSQL's errors. */
      readonly error?: { readonly message: string; readonly sqlState: string };
    };

/**
 * The longest jsonb constant its kernel reads twice, once while the statement is lowered and once
 * where a row takes it. A longer one waits for the row, whose cast runs in slices.
 */
export const CHECKED_JSON_LENGTH = 4096;

/** `checksInput`: the caller needs the error of a malformed constant, however long it is. */
export type ScalarConstEvaluator = (expr: ScalarExpr, checksInput?: boolean) => ScalarConstResult;

const ATTACHED = new WeakMap<object, ScalarConstEvaluator>();

export function attachConstEval(lowerer: object, evaluator: ScalarConstEvaluator): void {
  if (!ATTACHED.has(lowerer)) ATTACHED.set(lowerer, evaluator);
}

export function getConstEval(lowerer: object): ScalarConstEvaluator | undefined {
  return ATTACHED.get(lowerer);
}

let activeScalarEvaluator: ScalarConstEvaluator | undefined;

export function withScalarConstEvaluator<T>(
  evaluator: ScalarConstEvaluator | undefined,
  run: () => T,
): T {
  const prev = activeScalarEvaluator;
  activeScalarEvaluator = evaluator;
  try {
    return run();
  } finally {
    activeScalarEvaluator = prev;
  }
}

export function evalActiveScalarConst(
  expr: ScalarExpr,
  checksInput = false,
): ScalarConstResult | undefined {
  return activeScalarEvaluator?.(expr, checksInput);
}
