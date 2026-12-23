/** `PlanningError` alone, so the client can register it without loading the SQL front end. */
import { displayNames } from "../display-names.js";
import { MinnowError } from "../minnow-error.js";

/**
 * A SQL error found while typing and binding the statement against the catalog: an unknown
 * table (42P01) or column (42703), an ambiguous name (42702), no operator or function for the
 * argument types (42883), a type mismatch (42804), a constant out of its type's range (22003).
 * `sqlState` is PostgreSQL's code for the condition.
 */
export class PlanningError extends MinnowError {
  readonly code = "MINNOW_PLANNING";
  /** Where the parser failed: character offset and length in the statement text (additive). */
  readonly position?: { readonly offset: number; readonly length: number };
  constructor(
    message: string,
    override readonly sqlState: string,
    options?: {
      readonly cause?: unknown;
      readonly position?: { readonly offset: number; readonly length: number };
    },
  ) {
    super(
      displayNames(message),
      options?.cause === undefined ? undefined : { cause: options.cause },
    );
    this.name = "PlanningError";
    if (options?.position !== undefined) this.position = options.position;
  }
}

/**
 * A JavaScript stack overflow as PostgreSQL's 54001, or undefined for any other failure. The
 * parser bounds nesting and long flat chains are planned without recursion, so this is the net for
 * a statement deep enough to end the stack a small worker has.
 */
export function stackDepthError(error: unknown): PlanningError | undefined {
  // V8 and JavaScriptCore raise a RangeError; SpiderMonkey an InternalError.
  return error instanceof Error &&
    /^Maximum call stack size exceeded|^too much recursion/u.test(error.message)
    ? new PlanningError("stack depth limit exceeded", "54001", { cause: error })
    : undefined;
}
