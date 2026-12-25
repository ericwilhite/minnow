/**
 * `SELECT x FROM (SELECT 1 AS x, 2 AS x) q`: a derived table, a CTE or a set operation may return
 * two columns of one name. `*` returns both, and a reference to the name is ambiguous. The engine
 * numbers the repeated columns (`numbered`, `qualifiedOutput`), so after this check the name alone
 * is the first of them (next/ only).
 */
import type { CompiledQuery, Expression, JoinPlan, TableSource } from "../plan/model.js";
import { nestedBlocks } from "./lateral-probes.js";
import { rowFieldSource } from "./json-call-sources.js";
import { isMinted, NUL } from "./minted-names.js";
import {
  childExpressions,
  columnExprParts,
  forEachBlockExpression,
  isAnonymousExpressionItem,
} from "./query.js";

type ColumnsOf = (table: string) => readonly string[] | undefined;

interface Scope {
  /** For each source, the names it returns and those it returns more than once. */
  readonly sources: ReadonlyArray<{
    readonly alias: string;
    readonly names: ReadonlySet<string>;
    readonly repeated: ReadonlySet<string>;
  }>;
  readonly outer: Scope | undefined;
}

/** PostgreSQL's name for an expression without one, which the engine calls `expression`. */
const UNNAMED = "?column?";
const NONE: ReadonlySet<string> = new Set();

const ambiguous = (name: string): TypeError =>
  new TypeError(`column reference "${name}" is ambiguous`);

/** The name a repeated column is shown under. */
function shown(column: string): string {
  const end = column.indexOf(NUL);
  return end > 0 ? column.slice(0, end) : column;
}

/** The names `source` returns, one for each column, or undefined where the catalog decides. */
export function sourceNames(
  source: TableSource,
  columnsOf: ColumnsOf,
): readonly string[] | undefined {
  if (source.columnAliases !== undefined) return source.columnAliases;
  if (source.derived !== undefined) return blockNames(source.derived, columnsOf);
  const [member] = source.union?.blocks ?? [];
  if (member !== undefined) return blockNames(member, columnsOf);
  if (source.windowed !== undefined) {
    const names = blockNames(source.windowed.block, columnsOf);
    return names && [...names, ...source.windowed.windows.map((window) => window.alias)];
  }
  if (source.recursive !== undefined) return blockNames(source.recursive.base, columnsOf);
  if (source.workTable === true) return source.workColumns;
  return source.noFrom === true ? [] : columnsOf(source.table);
}

function blockNames(block: CompiledQuery, columnsOf: ColumnsOf): readonly string[] | undefined {
  if (block.pendingOutputAliases !== undefined) return block.pendingOutputAliases.columns;
  const names: string[] = [];
  for (const item of block.select) {
    const { expression, alias } = item;
    if (expression.kind !== "wildcard") {
      if (isAnonymousExpressionItem(item)) names.push(UNNAMED);
      else if (!isMinted(alias)) names.push(shown(alias));
      continue;
    }
    const joined: string[] = [];
    for (const source of [block.base, ...block.joins]) {
      if (expression.table !== undefined && source.alias !== expression.table) continue;
      const columns = sourceNames(source, columnsOf);
      if (columns === undefined) return undefined;
      const { using, natural } = source as Partial<JoinPlan>;
      // `*` shows a column merged by USING or NATURAL once.
      const merged = (name: string): boolean =>
        expression.table === undefined &&
        (using?.includes(name) === true || (natural === true && joined.includes(name)));
      joined.push(...columns.map(shown).filter((name) => !merged(name)));
    }
    names.push(...joined);
  }
  return names;
}

function described(source: TableSource, columnsOf: ColumnsOf): Scope["sources"][number] {
  // The engine's own wrappers read their inner columns by position.
  const columns = isMinted(source.alias) ? undefined : sourceNames(source, columnsOf);
  const names = new Set<string>();
  const repeated = new Set<string>();
  for (const name of columns?.map(shown) ?? []) {
    if (names.has(name)) repeated.add(name);
    names.add(name);
  }
  return { alias: source.alias, names, repeated: repeated.size === 0 ? NONE : repeated };
}

/** Refuses (42702) a reference to a name that its source returns more than once. */
export function rejectRepeatedColumnReferences(
  block: CompiledQuery,
  columnsOf: ColumnsOf,
  outer?: Scope,
): void {
  const all = [block.base, ...block.joins];
  const scope: Scope = { sources: all.map((source) => described(source, columnsOf)), outer };
  for (const source of all)
    for (const nested of nestedBlocks(source))
      rejectRepeatedColumnReferences(nested, columnsOf, source.lateral === true ? scope : outer);
  for (const join of block.joins) {
    const right = scope.sources[all.indexOf(join)];
    for (const name of join.using ?? [])
      if (right?.repeated.has(name) === true)
        throw new TypeError(`common column name "${name}" appears more than once in right table`);
  }
  const check = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      rejectRepeatedColumnReferences(expression.block, columnsOf, scope);
      return;
    }
    // A field of a whole row (`SELECT q`) is read by its position.
    if (expression.kind === "column" && rowFieldSource(expression) === undefined)
      checkReference(expression, scope);
    childExpressions(expression).forEach(check);
  };
  const outputs = new Set(block.select.map((item) => item.alias));
  const sortsByOutput = new Set(
    block.orderBy.flatMap(({ expression }) => {
      const parts = expression.kind === "column" ? columnExprParts(expression) : undefined;
      return parts?.qualifier === undefined && outputs.has(parts?.column ?? "") ? [expression] : [];
    }),
  );
  forEachBlockExpression(block, (expression) => {
    if (!sortsByOutput.has(expression)) check(expression);
  });
}

function checkReference(expression: Extract<Expression, { kind: "column" }>, scope: Scope): void {
  const parts = columnExprParts(expression);
  if (parts === undefined) return;
  const { qualifier, column } = parts;
  for (let level: Scope | undefined = scope; level !== undefined; level = level.outer) {
    const owners = level.sources.filter(({ alias, names }) =>
      qualifier === undefined ? names.has(column) : alias === qualifier,
    );
    if (owners.length === 0) continue;
    if (owners.some(({ repeated }) => repeated.has(column))) throw ambiguous(column);
    return;
  }
}
