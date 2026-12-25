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
      /** The canonical text of a jsonb constant that was read for `checksInput`. */
      readonly json?: string;
      readonly key: string;
    }
  | {
      readonly ok: false;
      readonly mayError: boolean;
      /** What the kernel raised, when it raised one of PostgreSQL's errors. */
      readonly error?: { readonly message: string; readonly sqlState: string };
    };

/** The longest jsonb constant that is read while its statement is lowered. */
export const CHECKED_JSON_LENGTH = 32_768;

/** The longest one that may hold a number like `1e131000`, which is far longer once it is read. */
const EXPANDING_JSON_LENGTH = 256;
/** Rules out nearly every document in half the time. */
const LONG_EXPONENT = /\d[eE][+-]?\d{3}/;
const EXPANDING_NUMBER = /(?:^|[[:,\s])-?\d+(?:\.\d+)?e[+-]?\d{3}/iu;

/**
 * Whether a jsonb constant is read while its statement is lowered, at once and to its end. Any other
 * is checked by the runtime's own parser and waits for the row, whose cast runs in slices.
 */
export const readsJsonNow = (text: string): boolean =>
  text.length <= EXPANDING_JSON_LENGTH ||
  (text.length <= CHECKED_JSON_LENGTH &&
    !(LONG_EXPONENT.test(text) && EXPANDING_NUMBER.test(text)));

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
