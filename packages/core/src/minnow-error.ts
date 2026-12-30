/**
 * The base of every error Minnow raises on purpose. A shared leaf (next/dependency-rules.test.ts
 * `SHARED_LEAVES`): it imports nothing, so the 1.0 core, the SQL front end and the client can all
 * extend it without pulling each other in.
 *
 * - `code` is a stable `MINNOW_…` string; `sqlState` is PostgreSQL's SQLSTATE where one applies.
 * - Most Minnow errors extend this class directly. A few keep the built-in class they always had
 *   (`SqlCompileError` is a `TypeError`, `MemoryAdmissionError` a `RangeError`, …) because code
 *   matches on that; they are branded with `markMinnowError`, so `instanceof MinnowError` holds
 *   for them too.
 * - Errors that cross the owner/client port are rebuilt from the client's registry
 *   (next/owner/errors.ts `sqlErrorRegistry`, `ownerErrorRegistry`) on the class's own prototype, so both
 *   `instanceof MinnowError` and `instanceof` the specific class hold after the crossing.
 */

/** Global, so two copies of the package (two bundles, a worker and a page) recognise each other. */
const MINNOW_ERROR = Symbol.for("@minnowdb/core.MinnowError");

export abstract class MinnowError extends Error {
  /** Stable machine-readable code (`MINNOW_…`). */
  abstract readonly code: string;
  /** PostgreSQL's SQLSTATE for the condition, when it has one. */
  declare readonly sqlState?: string;

  /**
   * True for an instance of any Minnow error: one that extends this class, or one branded with
   * `markMinnowError` (including `MINNOW_…`-coded errors rebuilt onto `MinnowError.prototype` when
   * crossing the worker port). Subclasses keep ordinary prototype-chain `instanceof`.
   */
  static override [Symbol.hasInstance](value: unknown): boolean {
    if (this !== MinnowError) return Function.prototype[Symbol.hasInstance].call(this, value);
    return (
      (typeof value === "object" || typeof value === "function") &&
      value !== null &&
      MINNOW_ERROR in value
    );
  }

  static {
    Object.defineProperty(this.prototype, MINNOW_ERROR, { value: true });
  }
}

/**
 * Brands an error class that must keep another built-in base (`TypeError`, `RangeError`), so its
 * instances satisfy `instanceof MinnowError`. Call it from the class's static block; its
 * instances still need a `code`.
 */
export function markMinnowError(
  constructor: abstract new (...args: never[]) => Error & { readonly code: string },
): void {
  Object.defineProperty(constructor.prototype, MINNOW_ERROR, { value: true });
}
