/**
 * The one place the engine makes names for what it builds itself: the source of a query with no
 * FROM, a recursive CTE's work table, derived, set-operation and window sources, hidden sort and
 * window columns, and the optimizer's rewrite columns (#109 r2 ruling).
 *
 * Under next/ (`compileWithDeclaredTypes`) a minted name is NUL, a label, NUL. No SQL text can spell
 * it: next/'s tokenizer refuses NUL anywhere in a statement, and PostgreSQL has no identifier
 * that contains NUL. So no table, view, CTE, alias or column a user names can equal or resolve
 * to one. The 0.x engine keeps the spellings it always had, which exist only in `LEGACY`.
 *
 * A0 replaces these names with structural ids; until then this function is the single seam.
 */
import { NUL } from "../display-names.js";

export { displayNames, NUL } from "../display-names.js";

/**
 * Whether next/'s spellings are on: query.ts `compileWithDeclaredTypes` sets it, so this module
 * imports only the `display-names.ts` leaf and next/'s storage catalog can mint without loading
 * the SQL front end.
 */
let nativeNames = false;

export function setNativeNames(on: boolean): void {
  nativeNames = on;
}

function declaredTypesActive(): boolean {
  return nativeNames;
}

/** Each kind of minted name, with the 0.x spelling of those the 0.x engine also makes. */
const LEGACY = {
  dual: () => "(dual)",
  "series stop": () => "(series stop)",
  "series step": () => "(series step)",
  "series work table": (n: string) => `(recursive generate_series ${n})`,
  "series source": (n: string) => `(recursive ${n}) generate_series`,
  "series alias": () => "(generate_series)",
  "catalog recursive": (name: string) => `(recursive catalog) ${name}`,
  "catalog subquery": () => "(subquery catalog)",
  "catalog alias": () => "__catalog_cte",
  "distinct on": () => "(distinct on)",
  "distinct on row": () => `${NUL}distinct_on`,
  "distinct on order": (n: string) => `${NUL}distinct_on_order_${n}`,
  "cte work table": (name: string) => `(recursive ${name})`,
  "recursive source": (n: string, table: string) => `(recursive ${n}) ${table}`,
  "json table": (n: string) => `(json table ${n})`,
  "full marker": (n: string) => `(full marker ${n})`,
  "full column": (n: string) => `(full column ${n})`,
  "full row": () => "(full row)",
  "full result": (n: string) => `(full result ${n})`,
  distinct: () => "(distinct)",
  union: (n: string) => `(union ${n})`,
  "union alias": () => "union",
  order: (n: string) => `(order ${n})`,
  "order visible": (n: string) => `(order visible ${n})`,
  ordered: () => "(ordered)",
  derived: (n: string, alias: string) => `(derived ${n}) ${alias}`,
  window: (n: string) => `(window ${n})`,
  "window alias": () => "window",
  "window visible": (n: string) => `(window visible ${n})`,
  "window column": (n: string) => `(window column ${n})`,
  "correlation alias": (n: string) => `corr_${n}`,
  "lateral key": (n: string) => `${NUL}lateral_key_${n}`,
  "lateral order": (n: string, m: string) => `${NUL}lateral_order_${n}_${m}`,
  "lateral row": (n: string) => `${NUL}lateral_row_${n}`,
  "lateral ranked": (n: string) => `${NUL}lateral_ranked_${n}`,
  "correlation key": (n: string) => `${NUL}correlation_key_${n}`,
  "correlation probe": (n: string) => `${NUL}correlation_probe_${n}`,
  "correlation input": (n: string) => `${NUL}correlation_input_${n}`,
  "correlation order": (n: string) => `${NUL}correlation_order_${n}`,
  "correlation value": () => `${NUL}correlation_value`,
  "correlation match": () => `${NUL}correlation_match`,
  "correlation row number": () => `${NUL}correlation_row_number`,
  "correlation count": () => `${NUL}correlation_count`,
  "correlation non-null count": () => `${NUL}correlation_non_null_count`,
  "correlation decision count": () => `${NUL}correlation_decision_count`,
  "correlation truth count": () => `${NUL}correlation_truth_count`,
} satisfies Record<string, (...parts: string[]) => string>;

/**
 * An UPDATE's `SET c = DEFAULT`, as the parser hands it on. A constant, not minted per mode, so
 * it reads the same wherever it is tested; NUL keeps it out of SQL text in both engines.
 */
export const UPDATE_DEFAULT_MARKER = "\u0000default";

/** Kinds only next/ makes (the lowering's own sources and IR columns): no 0.x spelling. */
type NativeKind =
  | "bound view"
  /** A CTE computed once (plan/model.ts `SharedCte`). */
  | "shared cte"
  /** A FROM entry that shared its alias with an outer one (engine/alias-scopes.ts). */
  | "written entry"
  | "bound entry"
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
  /** An index next/ builds to check a foreign key (write/catalog.ts); PostgreSQL makes none. */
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
  /** The groups of every grouping set together, for what reads them all (engine/query.ts). */
  | "grouping sets"
  /** A query in FROM written without an alias. */
  | "unnamed source"
  /** A correlation key of a LATERAL subquery whose rows are the inner rows, one for one. */
  | "lateral row key"
  /** The value of a subquery in an outer join's ON, on the side it reads. */
  | "join value";

export type MintKind = keyof typeof LEGACY | NativeKind;

const LEGACY_BY_KIND: Partial<Record<MintKind, (...parts: string[]) => string>> = LEGACY;

/**
 * The name the engine gives one thing of `kind`, told apart by `parts` (a sequence number, the
 * CTE or alias it stands for). Never a name SQL text can write under next/.
 */
export function mint(kind: MintKind, ...parts: Array<string | number>): string {
  const text = parts.map(String);
  const legacy = LEGACY_BY_KIND[kind];
  if (legacy !== undefined && !declaredTypesActive()) return legacy(...text);
  return `${NUL}${[kind, ...text].join(" ")}${NUL}`;
}

/**
 * The name of a repeated output column after its first (`SELECT a AS c, b AS c`), numbered so a
 * result row keeps both; its label stays `c`. A visible column, so not NUL-prefixed (`isMinted`
 * hides those): under next/ the NUL inside keeps it out of SQL text; 0.x keeps `c_2`.
 */
export function numbered(name: string, n: number): string {
  return `${name}${declaredTypesActive() ? NUL : "_"}${String(n)}`;
}

/**
 * The name of a wildcard column that two sources both contribute (`SELECT * FROM t x, t y`): the
 * result row keeps both, and the label stays the column's own name. Visible, so not NUL-prefixed;
 * under next/ its NULs keep it out of SQL text and apart from `numbered`; 0.x keeps `x.a`.
 */
export function qualifiedOutput(alias: string, name: string): string {
  return declaredTypesActive() ? `${name}${NUL}${alias}${NUL}` : `${alias}.${name}`;
}

/** The column's own name in a name that `numbered` or `qualifiedOutput` made (next/). */
export function ownName(name: string): string {
  const mark = name.indexOf(NUL);
  return mark > 0 ? name.slice(0, mark) : name;
}

/** Whether `name` is one the engine made (any NUL-prefixed name, the 0.x hidden ones too). */
export function isMinted(name: string): boolean {
  return name.startsWith(NUL);
}
