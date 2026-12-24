import type { Collation } from "../ir/ir.js";
import type { PhysicalType } from "../types.js";
import { requireKeyType, type Typed } from "./coerce.js";
import { PlanningError } from "./errors.js";

/**
 * The collation of an expression, derived as PostgreSQL's parse_collate.c derives it: a COLLATE
 * clause sets it, a column carries its own, and any other text expression takes the one its
 * inputs agree on.
 */
export interface Collating {
  /** The collation as written; absent for the default one. */
  readonly collation?: string;
  /** From a COLLATE clause in this expression (it overrides a column's). */
  readonly explicitCollation?: true;
  /** Two columns of different collations: an operation that needs one refuses (42P22). */
  readonly collationConflict?: readonly [string, string];
  /**
   * A column whose expression had such a conflict. The column has no collation of its own: an
   * operation on it alone is 42P22, while beside another input, and through a function, it counts
   * for nothing (`upper(x)` fails, `upper(x || 'a')` does not).
   */
  readonly undeterminedCollation?: true;
}

/** A typed value with its collation (C8). */
export type Collated = Typed & Collating;

export const NO_COLLATION: Collating = {};

/** The collations of `exec/sort-keys.ts` that compare bytes. */
const BYTE_COLLATIONS: ReadonlySet<string> = new Set(["C", "POSIX", "ucs_basic"]);

/**
 * The collation a COLLATE clause names: one that compares bytes, or a locale of this runtime's
 * Intl, written as PostgreSQL's ICU collations (`en-x-icu`) or bare. Any other name is an error,
 * as it is in PostgreSQL; Intl would sort by the runtime's own locale.
 */
export function namedCollation(name: string): Collating {
  if (name === "default") return { explicitCollation: true };
  if (!BYTE_COLLATIONS.has(name) && !isLocale(name.replace(/-x-icu$/u, "")))
    throw new PlanningError(`collation "${name}" for encoding "UTF8" does not exist`, "42704");
  return { explicitCollation: true, collation: name };
}

function isLocale(tag: string): boolean {
  // ICU's root collation has no locale of its own.
  if (tag === "und") return true;
  try {
    return Intl.Collator.supportedLocalesOf([tag]).length > 0;
  } catch (error) {
    if (error instanceof RangeError) return false;
    throw error;
  }
}

/** The collation two inputs of one expression give it. */
export function joinCollations(a: Collating, b: Collating): Collating {
  if (a.undeterminedCollation) return b.undeterminedCollation ? NO_COLLATION : b;
  if (a === b || b === NO_COLLATION || b.undeterminedCollation) return a;
  if (a === NO_COLLATION) return b;
  if (a.explicitCollation && b.explicitCollation) {
    if (a.collation !== b.collation)
      throw new PlanningError(
        `collation mismatch between explicit collations "${a.collation ?? "default"}" and "${b.collation ?? "default"}"`,
        "42P21",
      );
    return a;
  }
  if (a.explicitCollation) return a;
  if (b.explicitCollation) return b;
  if (a.collationConflict) return a;
  if (b.collationConflict) return b;
  if (b.collation === undefined) return a;
  if (a.collation === undefined) return b;
  return a.collation === b.collation ? a : { collationConflict: [a.collation, b.collation] };
}

/** Whether values of `type` have a collation: text, and arrays of it. */
export function collatable(type: PhysicalType): boolean {
  return type.kind === "text" || (type.kind === "array" && collatable(type.element));
}

/** The collation `value` gives an expression over it. */
export function collatingOf(value: Collated): Collating {
  if (
    value.collation === undefined &&
    value.explicitCollation === undefined &&
    value.collationConflict === undefined &&
    value.undeterminedCollation === undefined
  )
    return NO_COLLATION;
  return collatable(value.expr.type) ? value : NO_COLLATION;
}

/** The fields of `from` alone, to spread into a result (its other fields stay the result's). */
export function collationFields(from: Collating): Collating {
  if (from === NO_COLLATION) return from;
  return {
    ...(from.collation === undefined ? {} : { collation: from.collation }),
    ...(from.explicitCollation ? { explicitCollation: true as const } : {}),
    ...(from.collationConflict ? { collationConflict: from.collationConflict } : {}),
    ...(from.undeterminedCollation ? { undeterminedCollation: true as const } : {}),
  };
}

/** `value` as a column that carries it: a COLLATE inside it is the column's collation. */
export function asColumn(value: Collated): Collated {
  if (!value.explicitCollation && !value.collationConflict) return value;
  return withCollation(value, columnCollation(value));
}

/** `value` with exactly the collation `from` gives it. */
export function withCollation<T extends Typed>(value: T, from: Collating): T & Collating {
  if (from === NO_COLLATION && collatingOf(value) === NO_COLLATION) return value;
  const {
    collation: _collation,
    explicitCollation: _explicit,
    collationConflict: _conflict,
    undeterminedCollation: _undetermined,
    ...rest
  } = value as T & Collating;
  void [_collation, _explicit, _conflict, _undetermined];
  return { ...rest, ...collationFields(from) } as T & Collating;
}

/** What a reference to a column that carries `from` sees. */
export function columnCollation(from: Collating): Collating {
  if (from.collationConflict) return { undeterminedCollation: true };
  const { explicitCollation: _written, ...column } = collationFields(from);
  void _written;
  return column;
}

/**
 * The collation of a set operation's column. PostgreSQL leaves one its sides do not agree on
 * undetermined, except where the operation itself compares rows (all but UNION ALL).
 */
export function setCollation(left: Collating, right: Collating, compares: boolean): Collating {
  if (left.undeterminedCollation && right.undeterminedCollation) {
    if (compares) refuseUndetermined("string comparison");
    return left;
  }
  const joined = joinCollations(left, right);
  if (compares) checkSortable(joined);
  return collationFields(joined);
}

/** A sort or grouping needs one collation. */
function checkSortable(from: Collating): void {
  if (from.collationConflict)
    throw new PlanningError(
      `collation mismatch between implicit collations "${from.collationConflict[0]}" and "${from.collationConflict[1]}"`,
      "42P21",
    );
}

/** `POSIX` is `C` under another name, for the executor too. */
function executed(collation: string | undefined): Collation {
  return collation === undefined ? null : collation === "POSIX" ? "C" : collation;
}

/** The first 42P22 of the statement being lowered; `undefined` outside one. */
let undetermined: PlanningError | null | undefined;

/**
 * Lowers one statement with `run`. PostgreSQL finds that an operation's collation is undetermined
 * (42P22) when the operation runs, so any error of the statement's analysis comes before it: the
 * GROUP BY key's own mismatch (42P21), an unknown column. It is thrown once `run` is done.
 */
export function withUndeterminedCollations<T>(run: () => T): T {
  const outer = undetermined;
  undetermined = null;
  try {
    const lowered = run();
    // Read through a call: `run` assigns it.
    const error = firstUndetermined();
    if (error !== null) throw error;
    return lowered;
  } finally {
    undetermined = outer;
  }
}
const firstUndetermined = (): PlanningError | null => undetermined ?? null;

/** `operation` has no collation: 42P22, once the statement is lowered. */
function refuseUndetermined(operation: string): null {
  const error = new PlanningError(
    `could not determine which collation to use for ${operation}`,
    "42P22",
  );
  if (undetermined === undefined) throw error;
  undetermined ??= error;
  return null;
}

/** The one collation `values` agree on, for `operation`; two columns' that differ are 42P22. */
export function collationOf(values: readonly Collated[], operation: string): Collation {
  let joined = NO_COLLATION,
    unknown = false,
    known = false;
  for (const value of values) {
    const own = collatingOf(value);
    if (own.undeterminedCollation) unknown = true;
    else known ||= collatable(value.expr.type);
    joined = joinCollations(joined, own);
  }
  if (joined.collationConflict || (unknown && !known)) return refuseUndetermined(operation);
  return executed(joined.collation);
}

/** The collation a sort by `value` uses. */
export function sortCollation(value: Collated): Collation {
  return keyCollation(value.expr.type, collatingOf(value));
}

/** The collation of a sort (or, for `equality`, a partition) by a column of `type`. */
export function keyCollation(
  type: PhysicalType,
  from: Collating,
  what: "ordering" | "equality" = "ordering",
): Collation {
  requireKeyType(type, what);
  checkSortable(from);
  if (from.undeterminedCollation)
    return refuseUndetermined(what === "equality" ? "string hashing" : "string comparison");
  return executed(from.collation);
}

/** The case functions, each with its kernel that changes ASCII letters alone. */
const CASE_FUNCTIONS: ReadonlyMap<string, string> = new Map([
  ["upper", "upper_c"],
  ["lower", "lower_c"],
  ["initcap", "initcap_c"],
]);

/** The kernel of a case function over `value`: under C and POSIX only ASCII letters have a case. */
export function caseFunction(fn: string, value: Collated | undefined): string {
  const ascii = CASE_FUNCTIONS.get(fn);
  if (value === undefined || ascii === undefined) return fn;
  const collation = collationOf([value], `${fn}() function`);
  return collation === "C" || collation === "ucs_basic" ? ascii : fn;
}
