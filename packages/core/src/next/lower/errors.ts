import { UnsupportedPlanError } from "../errors.js";
import { PlanningError, stackDepthError } from "../planning-error.js";
import { EscapeStringError } from "../../engine/escape-strings.js";
import { SqlTypeModifierError } from "../../engine/catalog-ddl-sources.js";

/**
 * Errors lowering raises. Every failure of `Lowerer.lower` is a `PlanningError` with a SQLSTATE
 * or an `UnsupportedPlanError` (0A000): front-end failures (the parser's `SqlCompileError`, the
 * passes' `TypeError`) are translated by `frontEndError`, keeping the original as `cause` and the
 * parser's position.
 */

export { PlanningError };

/**
 * A front-end construct lowering does not translate yet: one key per construct, so the
 * differential harness can count refusals per construct.
 */
export type UnsupportedConstruct =
  /** A MERGE form lowering cannot express (a generated column reading a later volatile value). */
  | "merge"
  /** CREATE TRIGGER / DROP TRIGGER and firing (the new catalog has no triggers). */
  | "trigger"
  /** Reserved category for enum forms beyond the implemented named catalog types. */
  | "enumType"
  /** `@@` / BM25 full-text search (no IR operator). */
  | "fullTextSearch"
  /** A LATERAL source the decorrelator left correlated (needs a relation-valued `apply`). */
  | "lateral"
  /** A correlated subquery the decorrelator left in a position `apply` cannot express. */
  | "correlatedSubquery"
  /** A function or operator overload with no kernel signature yet. */
  | "function"
  /** A column type the new core's catalog cannot declare yet (an array of an unknown element). */
  | "columnType"
  /** An ALTER TABLE form beyond ADD / RENAME / DROP COLUMN. */
  | "alterTable"
  /** A subquery where no FROM clause can attach it. */
  | "subquery"
  /** A window function lowering does not translate (explicit frames are carried as written). */
  | "window"
  /** A set operation whose equality types the executor cannot implement yet. */
  | "setOp"
  /** Ordered-set aggregates (percentile_cont/disc, mode) and JSON aggregates. */
  | "aggregate"
  /** An identity form beyond SERIAL / BY DEFAULT and schema counters. */
  | "identityColumn"
  /** Reserved category for self-reference forms beyond PRIMARY/UNIQUE targets. */
  | "selfReference"
  /** Reserved category for view replacement beyond compatible output descriptors. */
  | "replaceView"
  /** A batch write that finds rows by key (update / delete batches need a lookup join). */
  | "batchWrite";

/** Lowering refuses `detail`: the shared `UnsupportedPlanError` (next/errors.ts). */
export function unsupported(construct: UnsupportedConstruct, detail: string): UnsupportedPlanError {
  return new UnsupportedPlanError(detail, { stage: "lower", construct });
}

/** Minnow's own limits on the size of a statement, raised as RangeErrors. */
const SIZE_LIMIT = /^(?:A SQL statement|SQL text) cannot exceed /u;

/**
 * PostgreSQL's SQLSTATE for a front-end failure, by what its message says (the front end's
 * errors carry none). The front end checks some conditions in its own order, so a statement
 * with two faults may report the other one PostgreSQL would report first.
 */
export const FRONT_END_STATES: ReadonlyArray<readonly [RegExp, string]> = [
  [/^SELECT DISTINCT ON expressions must match initial ORDER BY expressions$/u, "42P10"],
  [/^recursive (reference to )?query ".*" (must not appear|does not have the form) /u, "42P19"],
  [/^aggregate functions are not allowed in a recursive query's recursive term$/u, "42P19"],
  [/ in a recursive query is not implemented$/u, "0A000"],
  [/^Multiple ON .* clauses are not allowed$/u, "42601"],
  // X is the message snapshot's interpolation marker; runtime diagnostics name the operator.
  [
    /^(?:->>?|X) (array positions are integers|keys are member names or array positions)$/u,
    "42883",
  ],
  [/^SELECT \* requires known columns for: /u, "42P01"],
  [/^Unknown table alias: /u, "42P01"],
  [/^Unknown table for \S+: /u, "42P01"],
  [/^aggregate functions are not allowed in FROM clause /u, "42803"],
  [/references an unavailable outer source: /u, "42P01"],
  // Grammar constructs, not functions: a wrong argument count is a syntax error in PostgreSQL.
  [/^(COALESCE|NULLIF|GREATEST|LEAST) requires /u, "42601"],
  [/^(Unknown|Unsupported) function: |^function \S+ does not exist/u, "42883"],
  [/^function \S+\(unknown\) is not unique$/u, "42725"],
  [/^could not determine polymorphic type because input has type unknown$/u, "42804"],
  // An argument count no overload takes: "LENGTH requires exactly one argument", "ROUND
  // requires one or two arguments", "CONCAT takes at least 1 arguments", "NOW takes no arguments".
  [
    /^\S+ (requires|takes) (exactly |at least |at most )?(no|one|two|three|four|\d+)( or (one|two|three|\d+))? arguments?$/u,
    "42883",
  ],
  // An argument type no overload takes: "UPPER requires a string argument".
  [/^\S+ (requires an? [\w ]+ argument|takes [\w ]+ arguments)$/u, "42883"],
  [
    /^(?:REPLACE|LPAD|RPAD|OVERLAY|SUBSTR|LAG|LEAD) (?:requires|takes) a (?:string|value), /u,
    "42883",
  ],
  [/^\S+ takes a string and optional trim characters$/u, "42883"],
  [/^GENERATE_SERIES takes a start, |^GENERATE_SERIES over timestamps takes /u, "42883"],
  [/^STRING_AGG requires a value and delimiter$/u, "42883"],
  [/^\S+\(DISTINCT\) requires exactly one scalar argument$/u, "42883"],
  [/^\S+ requires WITHIN GROUP \(ORDER BY \.\.\.\)$/u, "42883"],
  [/^\S+ takes exactly one ORDER BY expression$/u, "42883"],
  [/^A row (?:comparison takes a row on both sides|IN list takes row constructors)$/u, "42883"],
  [/^WITHIN GROUP is required for ordered-set aggregate /u, "42809"],
  [/^window function \S+ requires an OVER clause$/u, "42809"],
  [/^DISTINCT is only supported inside aggregate functions$/u, "42809"],
  [/^\S+ cannot order by another aggregate$/u, "42803"],
  [/^NTILE requires a positive integer bucket count$/u, "22014"],
  [/^NTH_VALUE requires a positive integer position$/u, "22016"],
  [/^Unsupported DATE_TRUNC unit: /u, "22023"],
  [/^Unsupported CAST target: /u, "42704"],
  [/^IDENTITY sequence options /u, "0A000"],
  [/^IDENTITY requires ALWAYS or BY DEFAULT$/u, "42601"],
  [/^Conflicting identity declarations for column /u, "42601"],
  [/^subquery (has too (few|many) columns|must return only one column)$/u, "42601"],
  [/^An? (scalar|IN|ANY\/ALL) subquery must select exactly one column$/u, "42601"],
  [/column names must be unique/u, "42701"],
  [/^(?:INSERT|Constraint) columns must be unique$/u, "42701"],
  [/^Duplicate CTE name: /u, "42712"],
  [/^MERGE source and target need distinct names$/u, "42712"],
  [/^CREATE TABLE has two PRIMARY KEYs$/u, "42P16"],
  [/^FOREIGN KEY and REFERENCES must name the same number of columns$/u, "42830"],
  [
    /^(?:CHECK .+|A generated column) cannot take a parameter$|^Parameter numbers start at /u,
    "42P02",
  ],
  [/^table name ".+" specified more than once$/u, "42712"],
  [/must appear in (?:the )?GROUP BY|uses ungrouped column/u, "42803"],
  [/^HAVING conditions must use aggregates, literals, or GROUP BY expressions$/u, "42803"],
  [/^column \S+ does not exist$/u, "42703"],
  [/^(?:CHECK|Generated column) .+ refers to a column this table has no: /u, "42703"],
  [/^Constraint column is not declared: /u, "42703"],
  [/^SET qualifier must name the target table: /u, "42703"],
  [/^Join column .+ is not a column of the join's /u, "42703"],
  [/^RETURNING qualifier must name the target table: /u, "42P01"],
  [/^column reference \S+ is ambiguous$/u, "42702"],
  [/^common column name \S+ appears more than once in /u, "42702"],
  [/^SQL (?:nesting cannot exceed|plan exceeds maximum AST size) /u, "54001"],
  [SIZE_LIMIT, "54000"],
  // SQL that PostgreSQL runs.
  [
    /^Row constructors cannot nest$|^A row constructor is only allowed in |^CUBE supports at most | positions cannot be used with SELECT \*|^GENERATE_SERIES arguments cannot refer to table rows$|^ON CONFLICT DO UPDATE cannot reassign the conflict key$|^JSON_TABLE (?:currently requires a constant document|document must be JSON text)$/u,
    "0A000",
  ],
  [/^number of columns does not match number of values$/u, "42601"],
  [/^non-integer constant in (?:GROUP BY|ORDER BY|DISTINCT ON)$/u, "42601"],
  [/^SELECT DISTINCT orders by selected columns or output aliases only$/u, "42P10"],
  [/^(?:GROUP BY|ORDER BY|DISTINCT ON) position -?\d+ is not in select list$/u, "42P10"],
  [/^ORDER BY .+ is ambiguous$/u, "42702"],
  [/^missing FROM-clause entry for table /u, "42P01"],
  [/^argument of (ROWS|GROUPS) must be type bigint, not type \S+$/u, "42804"],
  [/^frame (starting|ending) offset must not be negative$/u, "22013"],
  [/^frame (starting|ending) offset must not be null$/u, "22004"],
  [/^bigint out of range$/u, "22003"],
  [/^(LIMIT must not be negative|row count cannot be null in FETCH FIRST)/u, "2201W"],
  [/^OFFSET must not be negative$/u, "2201X"],
  [/^ORDER BY specified, but \S+ is not an aggregate function$/u, "42809"],
  [/^Offset RANGE frames require exactly one ORDER BY expression$/u, "42P20"],
  [/^Window frame (bounds are reversed|end cannot precede frame start)$/u, "42P20"],
  [/^GROUPS frames require ORDER BY inside/u, "42P20"],
  [/^(?:table|WITH query) ".*" has \d+ columns available but \d+ columns specified$/u, "42P10"],
  [/^invalid reference to FROM-clause entry for table .+: the combining JOIN type /u, "42P10"],
  [/^Unknown window name: /u, "42704"],
  [/^Duplicate window name: /u, "42P20"],
  [/^cannot (?:override (?:PARTITION|ORDER) BY clause of|copy) window /u, "42P20"],
  [/^(?:DISTINCT )?aggregate(?: function)?s are not allowed in /iu, "42803"],
  [/ must use aggregates or GROUP BY expressions in a grouped query: /u, "42803"],
  [/^aggregate function calls cannot contain window function calls$/u, "42803"],
  [/^RETURNING cannot use aggregate functions$/u, "42803"],
  [/^Generated column .+ cannot reference a generated column: /u, "42P17"],
  [/^window functions are (?:not allowed in|only allowed in the select list)/iu, "42P20"],
  [/^Ambiguous or missing column: /u, "42702"],
  [/^invalid input syntax for type json$|^JSON .+ contains an unpaired surrogate /u, "22P02"],
  [/^unsupported Unicode escape sequence$/u, "22P05"],
  [
    /not supported|is only supported|are supported only|supports? only|cannot (use|contain|select)|^Unsupported /u,
    "0A000",
  ],
];

/**
 * The SQLSTATE of a front-end failure: the first `FRONT_END_STATES` pattern its message
 * matches; else 42601 for the parser's positioned errors (a syntax error), and 42000 (syntax
 * error or access rule violation) for a pass's refusal.
 */
export function frontEndSqlState(message: string, positioned: boolean): string {
  return (
    FRONT_END_STATES.find(([pattern]) => pattern.test(message))?.[1] ??
    (positioned ? "42601" : "42000")
  );
}

/** A front-end failure as a `PlanningError` (see FRONT_END_STATES); others are returned as is. */
export function frontEndError(error: unknown): unknown {
  if (!(
    error instanceof TypeError ||
    (error instanceof RangeError && SIZE_LIMIT.test(error.message))
  ))
    return stackDepthError(error) ?? error;
  const message = error.message;
  if (message === "TIMESTAMP precision other than 6 is not supported")
    return unsupported("columnType", message);
  const located =
    "offset" in error && typeof error.offset === "number" && "length" in error
      ? { offset: error.offset, length: Number(error.length) }
      : undefined;
  const sqlState =
    error instanceof EscapeStringError || error instanceof SqlTypeModifierError
      ? error.sqlState
      : frontEndSqlState(message, located !== undefined);
  const relation = /^SELECT \* requires known columns for: (.+)$/u.exec(message)?.[1];
  return new PlanningError(
    relation === undefined ? message : `relation "${relation}" does not exist`,
    sqlState,
    { cause: error, ...(located === undefined ? {} : { position: located }) },
  );
}
