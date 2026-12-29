/**
 * The one place the engine makes names for what it builds itself: the source of a query with no
 * FROM, a recursive CTE's work table, derived, set-operation and window sources, hidden sort and
 * window columns, and the optimizer's rewrite columns.
 *
 * A minted name is NUL, a label, NUL. No SQL text can spell it: the tokenizer refuses NUL anywhere
 * in a statement, and PostgreSQL has no identifier that contains NUL. So no table, view, CTE,
 * alias or column a user names can equal or resolve to one.
 *
 * This module imports only the `display-names.ts` leaf, so the storage catalog can mint a name
 * without loading the SQL front end.
 */
import { NUL } from "../display-names.js";

export { displayNames, NUL } from "../display-names.js";

/** An UPDATE's `SET c = DEFAULT`, as the parser hands it on. NUL keeps it out of SQL text. */
export const UPDATE_DEFAULT_MARKER = "\u0000default";

/** Each kind of name the engine makes. */
export type MintKind =
  | "dual"
  | "series stop"
  | "series step"
  | "series work table"
  | "series source"
  | "series alias"
  | "catalog recursive"
  | "catalog subquery"
  | "catalog alias"
  | "distinct on"
  | "distinct on row"
  | "distinct on order"
  | "cte work table"
  | "recursive source"
  | "json table"
  | "full marker"
  | "full column"
  | "full row"
  | "full result"
  | "distinct"
  | "union"
  | "union alias"
  | "order"
  | "order visible"
  | "ordered"
  | "derived"
  | "window"
  | "window alias"
  | "window visible"
  | "window column"
  | "correlation alias"
  | "lateral key"
  | "lateral order"
  | "lateral row"
  | "lateral ranked"
  | "correlation key"
  | "correlation probe"
  | "correlation input"
  | "correlation order"
  | "correlation value"
  | "correlation match"
  | "correlation row number"
  | "correlation count"
  | "correlation non-null count"
  | "correlation decision count"
  | "correlation truth count"
  | "bound view"
  /** A CTE computed once (plan/model.ts `SharedCte`). */
  | "shared cte"
  /** A FROM entry that shared its alias with an outer one (engine/alias-scopes.ts). */
  | "written entry"
  | "bound entry"
  | "cte entry"
  | "view binding"
  | "row presence"
  | "view source"
  | "merge source"
  | "locator"
  | "old"
  | "passthrough"
  | "subquery"
  | "exists row"
  | "mark"
  | "bm25"
  | "group"
  | "argument"
  | "aggregate"
  | "sort"
  | "returning parameter"
  /** An index the engine builds to check a foreign key (write/catalog.ts); PostgreSQL makes none. */
  | "foreign key index"
  /** A page row's sort key or early computed value beside its columns (lower/page-first.ts). */
  | "page value"
  /** A page row's position, to restore the page's order above its joins. */
  | "page position"
  /** A set-returning JSON function in FROM (engine/json-row-sources.ts). */
  | "json rows"
  /** The query of an `ARRAY(query)`. */
  | "array subquery"
  /** The query of `UPDATE … SET (a, b) = (query)`, once for each column. */
  | "row assignment"
  /** A column of a grouped query's groups, below its HAVING (engine/subquery-places.ts). */
  | "group output"
  | "row value"
  /** The groups of every grouping set together, for what reads them all (engine/query.ts). */
  | "grouping sets"
  | "grouping sets rows"
  /** A query in FROM written without an alias. */
  | "unnamed source"
  /** A correlation key of a LATERAL subquery whose rows are the inner rows, one for one. */
  | "lateral row key"
  /** The value of a subquery in an outer join's ON, on the side it reads. */
  | "join value";

/**
 * The name the engine gives one thing of `kind`, told apart by `parts` (a sequence number, the
 * CTE or alias it stands for). Never a name SQL text can write.
 */
export function mint(kind: MintKind, ...parts: Array<string | number>): string {
  return `${NUL}${[kind, ...parts].join(" ")}${NUL}`;
}

/**
 * The name of a repeated output column after its first (`SELECT a AS c, b AS c`), numbered so a
 * result row keeps both; its label stays `c`. A visible column, so not NUL-prefixed (`isMinted`
 * hides those); the NUL inside keeps it out of SQL text.
 */
export function numbered(name: string, n: number): string {
  return `${name}${NUL}${String(n)}`;
}

/**
 * The name of a wildcard column that two sources both contribute (`SELECT * FROM t x, t y`): the
 * result row keeps both, and the label stays the column's own name. Visible, so not NUL-prefixed;
 * its NULs keep it out of SQL text and apart from `numbered`.
 */
export function qualifiedOutput(alias: string, name: string): string {
  return `${name}${NUL}${alias}${NUL}`;
}

/** The column's own name in a name that `numbered` or `qualifiedOutput` made. */
export function ownName(name: string): string {
  const mark = name.indexOf(NUL);
  return mark > 0 ? name.slice(0, mark) : name;
}

/** Whether `name` is one the engine made for itself: any NUL-prefixed name. */
export function isMinted(name: string): boolean {
  return name.startsWith(NUL);
}
