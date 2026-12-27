/**
 * A FROM entry may have the alias of an entry of a query around it, and the names below it still
 * read the outer one where PostgreSQL's scopes say so:
 *
 *     SELECT (SELECT max(u.c) FROM q AS n, (SELECT n.k AS c FROM p) AS u) FROM e AS n
 *     SELECT … FROM p AS e WHERE a >= (SELECT max(e.id) FROM q AS e WHERE a < e.id)
 *
 * The subquery in FROM does not see `q AS n` beside it, and `a` is a column of the outer `e`. The
 * rewrites move expressions between queries and tell sources apart by alias, so the entry that
 * such a name passes over gets a name of its own first.
 *
 * The query of a CTE is copied to each place that reads it, but its names do not see the entries
 * around the copy. They mean what they mean where the WITH stands:
 *
 *     SELECT … FROM e AS n WHERE EXISTS (WITH w AS (SELECT n.k AS c)
 *       SELECT 1 FROM p AS n WHERE EXISTS (SELECT 1 FROM w WHERE w.c = 4))
 *
 * `n.k` is a column of `e`. `bindCteScopes` binds such names before a pass can move them.
 */
import type { CompiledQuery, Expression, JoinPlan, TableSource } from "../plan/model.js";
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
  cteScopesParsed,
  forEachBlockExpression,
  forEachChildExpression,
  forgetWithScopes,
  isAnonymousExpressionItem,
  joinLeftAliasesOf,
  markJoinLeftAliases,
  markScopedAliases,
  recordedJoinScopesOf,
  recordJoinScopes,
  scopedAliasesOf,
  withScopesOf,
  type WithScope,
} from "./query.js";
import { sourceNames } from "./repeated-columns.js";

type ColumnsOf = (table: string) => readonly string[] | undefined;

/** One query around a name: the entries of its FROM, and those the name can read. */
interface Level {
  readonly all: readonly TableSource[];
  readonly visible: readonly TableSource[];
  readonly outer: Level | undefined;
  /** Set for the queries between a CTE's copy and its WITH, whose entries the copy cannot see. */
  readonly between?: true;
}

/** Around the CTEs of the statement's own WITH: no query, whatever the plan is a part of. */
const NOWHERE: Level = { all: [], visible: [], outer: undefined };

/** The scope of the CTE that `source`, in a query with `level`, is a copy of. */
function cteLevel(
  source: TableSource,
  level: Level,
  scopes: ReadonlyMap<WithScope, Level | undefined>,
): Level | undefined {
  const [scope] = withScopesOf(source);
  if (scope === undefined) return undefined;
  const around = scope.statement ? NOWHERE : scopes.get(scope);
  const hidden = (at: Level | undefined): Level | undefined =>
    at === undefined || at === around
      ? around
      : { all: at.all, visible: [], outer: hidden(at.outer), between: true };
  return hidden(level);
}

const fromOf = (block: CompiledQuery): readonly TableSource[] => [block.base, ...block.joins];

/** Visits `block` and every query in it, and each expression with the scope it is written in. */
function walk(
  block: CompiledQuery,
  outer: Level | undefined,
  enter: (block: CompiledQuery) => void,
  visit: (expression: Expression, level: Level, block: CompiledQuery) => void,
  scopes = new Map<WithScope, Level | undefined>(),
): void {
  enter(block);
  for (const scope of withScopesOf(block)) scopes.set(scope, outer);
  const all = fromOf(block);
  all.forEach((source, index) => {
    const visible = source.lateral === true ? all.slice(0, index) : [];
    const beside: Level = { all, visible, outer };
    const level = cteLevel(source, beside, scopes) ?? beside;
    for (const nested of nestedBlocks(source)) walk(nested, level, enter, visit, scopes);
  });
  const whole: Level = { all, visible: all, outer };
  const seen = new Set<Expression>();
  const each = (expression: Expression, level: Level): void => {
    if (seen.has(expression)) return;
    seen.add(expression);
    visit(expression, level, block);
    if (expression.kind === "subquery" || expression.kind === "exists")
      walk(expression.block, level, enter, visit, scopes);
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

/**
 * The entries of the queries from `level` up to `until`, without it, that share their alias with
 * an entry of a query further out. A name that is read across them moves between those queries.
 */
function repeatedBelow(level: Level, until: Level): readonly TableSource[] {
  if (level === until || level.outer === until) return [];
  const repeated: TableSource[] = [];
  const further = new Set<string>();
  const below: Level[] = [];
  for (let at: Level | undefined = level; at !== undefined && at !== until; at = at.outer)
    below.push(at);
  for (const { all } of below.reverse()) {
    repeated.push(...all.filter(({ alias }) => further.has(alias)));
    for (const { alias } of all) further.add(alias);
  }
  return repeated;
}

/** The entry `alias` names at `level`, and the entries it passes over that need another alias. */
function entryNamed(
  alias: string,
  level: Level,
): { readonly source: TableSource; readonly passed: readonly TableSource[] } | undefined {
  const passed: TableSource[] = [];
  for (let at: Level | undefined = level; at !== undefined; at = at.outer) {
    const source = at.visible.find((entry) => entry.alias === alias);
    if (source !== undefined) return { source, passed: [...passed, ...repeatedBelow(level, at)] };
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
      if (names.includes(name))
        return [
          ...below.filter(({ alias }) => alias === source.alias),
          ...repeatedBelow(level, at),
        ];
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

/** Whether a source of `plan`, at any level, is a CTE that a subquery inside its WITH query reads. */
function readsCteInside(plan: CompiledQuery): boolean {
  let found = false;
  const inBlock = (block: CompiledQuery): void => {
    if (found) return;
    for (const source of fromOf(block)) {
      found ||= withScopesOf(source).length > 0;
      nestedBlocks(source).forEach(inBlock);
    }
    forEachBlockExpression(block, inExpression);
    for (const owner of [block, block.base])
      for (const { expr } of recordedJoinScopesOf(owner)) inExpression(expr);
  };
  const inExpression = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "subquery" || expression.kind === "exists") inBlock(expression.block);
    else forEachChildExpression(expression, inExpression);
  };
  inBlock(plan);
  return found;
}

/** What a name in the query of a CTE reads around that query, and the entries it passes over. */
interface Around {
  readonly owners: readonly TableSource[];
  readonly level: Level | undefined;
  readonly passed: readonly TableSource[];
  /** Whether an entry between the CTE's copy and its WITH would take the name. */
  readonly taken: boolean;
}

/**
 * The nearest entries that `owns`, or undefined where the CTE's own query has one, or where the
 * name is not in a CTE. `takes` tells whether an entry the name cannot see would take it.
 */
function aroundCte(
  level: Level,
  owns: (source: TableSource) => boolean,
  takes = owns,
): Around | undefined {
  const passed: TableSource[] = [];
  let taken = false;
  let between = false;
  for (let at: Level | undefined = level; at !== undefined; at = at.outer) {
    const owners = at.visible.filter(owns);
    if (owners.length > 0) return between ? { owners, level: at, passed, taken } : undefined;
    between ||= at.between === true;
    taken ||= at.between === true && at.all.some(takes);
    passed.push(...at.all);
  }
  return between ? { owners: [], level: undefined, passed, taken } : undefined;
}

/** Whether an ORDER BY or GROUP BY of `block` is `expression`, the name of one of its outputs. */
function readsOutput(expression: Expression, name: string, block: CompiledQuery): boolean {
  return (
    (block.groupBy.includes(expression) ||
      block.orderBy.some((order) => order.expression === expression)) &&
    block.select.some((item) => item.alias === name && !isAnonymousExpressionItem(item))
  );
}

/** The column `name` of `owners`, the entries of one query that have it. */
function mergedColumn(
  name: string,
  owners: readonly TableSource[],
  { visible }: Level,
  names: (source: TableSource) => readonly string[] | undefined,
): Expression {
  const read = ({ alias }: TableSource): Expression => {
    const column: Expression = { kind: "column", reference: `${alias}.${name}` };
    rememberIdentifierSource(column, [alias, name], [true, true]);
    return column;
  };
  let merged: Expression | undefined;
  for (const source of owners) {
    if (merged === undefined) {
      merged = read(source);
      continue;
    }
    const { using, natural, full } = source as JoinPlan;
    const shared =
      using?.includes(name) === true ||
      (natural === true &&
        visible.slice(0, visible.indexOf(source)).some((left) => names(left)?.includes(name)));
    if (!shared) throw new TypeError(`column reference "${name}" is ambiguous`);
    if (full === true)
      merged = { kind: "call", name: "COALESCE", arguments: [merged, read(source)] };
  }
  return merged ?? { kind: "column", reference: name };
}

/**
 * Binds the names that a CTE's query reads from the queries around its WITH: each entry between
 * the CTE's copy and the WITH that would take such a name gets an alias of its own, and a name
 * written alone gets the alias of its entry. `named` tells whether a query around `plan` has a
 * name; without it `plan` is a whole statement. Runs before every pass that reads a name.
 */
export function bindCteScopes(
  plan: CompiledQuery,
  columnsOf: ColumnsOf,
  named?: (reference: string) => boolean,
): CompiledQuery {
  if (!cteScopesParsed() || !readsCteInside(plan)) return plan;
  const copy = clonePlanRoot(plan);
  const known = new Map<TableSource, readonly string[] | undefined>();
  const names = (source: TableSource): readonly string[] | undefined => {
    if (!known.has(source)) known.set(source, sourceNames(source, columnsOf));
    return known.get(source);
  };
  const aliases = new Map<TableSource, string>();
  const rename = (sources: readonly TableSource[], alias: string): void => {
    for (const source of sources)
      if (source.alias === alias && !aliases.has(source))
        aliases.set(source, mint("cte entry", aliases.size + 1, alias));
  };
  const outside = (level: Level): boolean => {
    let at: Level = level;
    while (at.outer !== undefined) at = at.outer;
    return named !== undefined && at !== NOWHERE;
  };
  const changes: Array<() => void> = [];
  const bindColumn = (
    expression: Extract<Expression, { kind: "column" }>,
    level: Level,
    block: CompiledQuery,
  ): void => {
    const name = columnExprParts(expression)?.column ?? expression.reference;
    if (isMinted(name)) return;
    const has = (source: TableSource): boolean => names(source)?.includes(name) === true;
    const found = aroundCte(level, has, (source) => names(source)?.includes(name) !== false);
    if (found?.taken !== true || readsOutput(expression, name, block)) return;
    if (found.level === undefined) {
      if (!outside(level)) throw new TypeError(`column "${name}" does not exist`);
      if (named?.(name) === true)
        throw new TypeError(
          `A CTE inside an expression that reads the outer column "${name}" without a table name is not supported here`,
        );
      return;
    }
    const column = mergedColumn(name, found.owners, found.level, names);
    for (const { alias } of found.owners) rename(found.passed, alias);
    changes.push(() => {
      if (column.kind !== "column") {
        for (const key of Object.keys(expression)) Reflect.deleteProperty(expression, key);
        Object.assign(expression, column);
        return;
      }
      expression.reference = column.reference;
      const written = identifierSource(column);
      if (written !== undefined)
        rememberIdentifierSource(expression, written.parts, written.quoted);
    });
  };
  walk(
    copy,
    undefined,
    () => undefined,
    (expression, level, block) => {
      const alias = qualifierOf(expression);
      if (alias === undefined) {
        if (expression.kind === "column") bindColumn(expression, level, block);
        return;
      }
      const found = aroundCte(level, (source) => source.alias === alias);
      if (found === undefined) return;
      if (found.level === undefined && !outside(level) && !isMinted(alias))
        throw new TypeError(`missing FROM-clause entry for table "${alias}"`);
      rename(found.passed, alias);
    },
  );
  // Every name is read before any entry changes.
  walk(
    copy,
    undefined,
    (block) =>
      changes.push(() => {
        renameEntries(block, aliases);
        for (const node of [block, ...fromOf(block)]) forgetWithScopes(node);
      }),
    (expression, level) => {
      const alias = qualifierOf(expression);
      const source = alias === undefined ? undefined : entryNamed(alias, level)?.source;
      const name = source === undefined ? undefined : aliases.get(source);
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
