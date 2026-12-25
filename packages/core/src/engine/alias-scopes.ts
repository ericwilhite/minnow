/**
 * A FROM entry may have the alias of an entry of a query around it, and the names below it still
 * read the outer one where PostgreSQL's scopes say so (next/ only):
 *
 *     SELECT (SELECT max(u.c) FROM q AS n, (SELECT n.k AS c FROM p) AS u) FROM e AS n
 *     SELECT … FROM p AS e WHERE a >= (SELECT max(e.id) FROM q AS e WHERE a < e.id)
 *
 * The subquery in FROM does not see `q AS n` beside it, and `a` is a column of the outer `e`. The
 * rewrites move expressions between queries and tell sources apart by alias, so the entry that
 * such a name passes over gets a name of its own first.
 */
import type { CompiledQuery, Expression, TableSource } from "../plan/model.js";
import { identifierSource, rememberIdentifierSource } from "./identifier-sources.js";
import {
  rememberRowField,
  rememberRowObject,
  rowFieldSource,
  rowObjectSource,
} from "./json-call-sources.js";
import { nestedBlocks } from "./lateral-probes.js";
import { isMinted, mint } from "./minted-names.js";
import {
  childExpressions,
  clonePlanRoot,
  columnExprParts,
  forEachBlockExpression,
  forEachChildExpression,
  joinLeftAliasesOf,
  markJoinLeftAliases,
  markScopedAliases,
  recordedJoinScopesOf,
  recordJoinScopes,
  scopedAliasesOf,
} from "./query.js";
import { sourceNames } from "./repeated-columns.js";

type ColumnsOf = (table: string) => readonly string[] | undefined;

/** One query around a name: the entries of its FROM, and those the name can read. */
interface Level {
  readonly all: readonly TableSource[];
  readonly visible: readonly TableSource[];
  readonly outer: Level | undefined;
}

const fromOf = (block: CompiledQuery): readonly TableSource[] => [block.base, ...block.joins];

/** Visits `block` and every query in it, and each expression with the scope it is written in. */
function walk(
  block: CompiledQuery,
  outer: Level | undefined,
  enter: (block: CompiledQuery) => void,
  visit: (expression: Expression, level: Level) => void,
): void {
  enter(block);
  const all = fromOf(block);
  all.forEach((source, index) => {
    const visible = source.lateral === true ? all.slice(0, index) : [];
    for (const nested of nestedBlocks(source)) walk(nested, { all, visible, outer }, enter, visit);
  });
  const whole: Level = { all, visible: all, outer };
  const seen = new Set<Expression>();
  const each = (expression: Expression, level: Level): void => {
    if (seen.has(expression)) return;
    seen.add(expression);
    visit(expression, level);
    if (expression.kind === "subquery" || expression.kind === "exists")
      walk(expression.block, level, enter, visit);
    else for (const child of childExpressions(expression)) each(child, level);
  };
  // An ON reads the entries joined so far, so its conditions come first, with those alone.
  const within = (aliases: readonly string[] | undefined, ...of: readonly Expression[]): void => {
    if (aliases === undefined) return;
    const visible = all.filter(({ alias }) => aliases.includes(alias));
    for (const expression of of) each(expression, { all, visible, outer });
  };
  for (const owner of [block, block.base])
    for (const { expr, visibleAliases } of recordedJoinScopesOf(owner))
      within(visibleAliases, expr);
  for (const join of block.joins) {
    const { left, right, on } = join;
    const aliases = scopedAliasesOf(join) ?? (on === undefined ? undefined : scopedAliasesOf(on));
    within(aliases, left, right, ...(on === undefined ? [] : [on]));
  }
  for (const predicate of block.predicates)
    within(scopedAliasesOf(predicate), predicate.left, predicate.right);
  forEachBlockExpression(block, (expression) => {
    each(expression, whole);
  });
}

/**
 * Whether an entry of `plan`, at any level, has the alias of an entry of a query around it.
 * Without that no name passes over an entry of its own alias. Every statement with a subquery is
 * asked, so this is a walk of its own that allocates little.
 */
function hidesAlias(plan: CompiledQuery): boolean {
  /** The aliases of the queries around the place the walk is at. */
  const around: string[] = [];
  let found = false;
  const enter = ({ alias }: TableSource, outer: number): void => {
    if (isMinted(alias)) return;
    const at = around.indexOf(alias);
    if (at >= 0 && at < outer) found = true;
    around.push(alias);
  };
  const inSource = ({ derived, union, windowed, recursive }: TableSource): void => {
    if (derived !== undefined) inBlock(derived);
    if (union !== undefined) union.blocks.forEach(inBlock);
    if (windowed !== undefined) inBlock(windowed.block);
    if (recursive !== undefined) {
      inBlock(recursive.base);
      inBlock(recursive.step);
    }
  };
  const inExpression = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "subquery" || expression.kind === "exists") inBlock(expression.block);
    else forEachChildExpression(expression, inExpression);
  };
  const inBlock = (block: CompiledQuery): void => {
    const outer = around.length;
    enter(block.base, outer);
    for (const join of block.joins) enter(join, outer);
    if (found) return;
    inSource(block.base);
    for (const join of block.joins) inSource(join);
    forEachBlockExpression(block, inExpression);
    for (const { expr } of recordedJoinScopesOf(block)) inExpression(expr);
    for (const { expr } of recordedJoinScopesOf(block.base)) inExpression(expr);
    around.length = outer;
  };
  inBlock(plan);
  return found;
}

/** The entry `alias` names at `level`, and the entries of that alias it passes over. */
function entryNamed(
  alias: string,
  level: Level,
): { readonly source: TableSource; readonly passed: readonly TableSource[] } | undefined {
  const passed: TableSource[] = [];
  for (let at: Level | undefined = level; at !== undefined; at = at.outer) {
    const source = at.visible.find((entry) => entry.alias === alias);
    if (source !== undefined) return { source, passed };
    passed.push(...at.all.filter((entry) => entry.alias === alias));
  }
  return undefined;
}

/** The entries an unqualified `column` passes over that have the alias of the entry it reads. */
function passedByColumn(
  column: Extract<Expression, { kind: "column" }>,
  level: Level,
  columnsOf: ColumnsOf,
): readonly TableSource[] {
  const name = columnExprParts(column)?.column ?? column.reference;
  const below: TableSource[] = [];
  for (let at: Level | undefined = level; at !== undefined; at = at.outer) {
    for (const source of at.visible) {
      const names = sourceNames(source, columnsOf);
      if (names === undefined) return [];
      if (names.includes(name)) return below.filter(({ alias }) => alias === source.alias);
    }
    below.push(...at.all);
  }
  return [];
}

function qualifierOf(expression: Expression): string | undefined {
  if (expression.kind === "wildcard") return expression.table;
  if (expression.kind !== "column") return rowObjectSource(expression);
  const parts = columnExprParts(expression);
  if (parts === undefined || parts.qualifier !== undefined) return parts?.qualifier;
  // A quoted name written alone, once it is bound: its reference has the entry it was found in.
  const { reference } = expression;
  return reference !== parts.column && reference.endsWith(`.${parts.column}`)
    ? reference.slice(0, -parts.column.length - 1)
    : undefined;
}

/** The entries of `plan` that a name written below them passes over. */
function passedEntries(plan: CompiledQuery, columnsOf: ColumnsOf | undefined): Set<TableSource> {
  const passed = new Set<TableSource>();
  walk(
    plan,
    undefined,
    () => undefined,
    (expression, level) => {
      const alias = qualifierOf(expression);
      let found: readonly TableSource[] = [];
      if (alias !== undefined) found = entryNamed(alias, level)?.passed ?? [];
      else if (expression.kind === "column" && columnsOf !== undefined)
        found = passedByColumn(expression, level, columnsOf);
      for (const source of found) if (!isMinted(source.alias)) passed.add(source);
    },
  );
  return passed;
}

/**
 * Renames the entries of `plan` that a name passes over to read an outer entry of the same alias.
 * Without `columnsOf` only qualified names are known to do so.
 */
export function separateAliases(plan: CompiledQuery, columnsOf?: ColumnsOf): CompiledQuery {
  if (!hidesAlias(plan) || passedEntries(plan, columnsOf).size === 0) return plan;
  const copy = clonePlanRoot(plan);
  const names = new Map<TableSource, string>();
  for (const source of passedEntries(copy, columnsOf))
    names.set(
      source,
      mint(columnsOf === undefined ? "written entry" : "bound entry", names.size + 1, source.alias),
    );
  // Every name is read before any entry changes.
  const changes: Array<() => void> = [];
  walk(
    copy,
    undefined,
    (block) => changes.push(() => renameEntries(block, names)),
    (expression, level) => {
      const alias = qualifierOf(expression);
      const source = alias === undefined ? undefined : entryNamed(alias, level)?.source;
      const name = source === undefined ? undefined : names.get(source);
      if (name !== undefined) changes.push(() => requalify(expression, name));
    },
  );
  for (const change of changes) change();
  return copy;
}

function requalify(expression: Expression, name: string): void {
  if (expression.kind === "wildcard") {
    expression.table = name;
    return;
  }
  if (expression.kind !== "column") {
    rememberRowObject(expression, name);
    return;
  }
  const column = columnExprParts(expression)?.column ?? expression.reference;
  const field = rowFieldSource(expression);
  if (field !== undefined) rememberRowField(expression, name, field.ordinal);
  const written = identifierSource(expression);
  if (written !== undefined)
    rememberIdentifierSource(expression, [name, column], [true, written.quoted.at(-1) ?? false]);
  expression.reference = `${name}.${column}`;
}

/** Gives the entries of `block` their new aliases, in the FROM clause and its recorded scopes. */
function renameEntries(block: CompiledQuery, names: ReadonlyMap<TableSource, string>): void {
  const renamed = new Map<string, string>();
  for (const source of fromOf(block)) {
    const name = names.get(source);
    if (name === undefined || source.alias === name) continue;
    renamed.set(source.alias, name);
    source.alias = name;
  }
  if (renamed.size === 0) return;
  const now = (aliases: readonly string[]): string[] =>
    aliases.map((alias) => renamed.get(alias) ?? alias);
  for (const owner of [block, block.base]) {
    const scopes = recordedJoinScopesOf(owner);
    recordJoinScopes(
      owner,
      scopes.map((scope) => ({ ...scope, visibleAliases: now(scope.visibleAliases) })),
    );
  }
  const scoped = (node: object): void => {
    const aliases = scopedAliasesOf(node);
    if (aliases !== undefined) markScopedAliases(node, now(aliases));
  };
  for (const join of block.joins) {
    const left = joinLeftAliasesOf(join);
    if (left !== undefined) markJoinLeftAliases(join, now(left));
    scoped(join);
    if (join.on !== undefined) scoped(join.on);
  }
  block.predicates.forEach(scoped);
}
