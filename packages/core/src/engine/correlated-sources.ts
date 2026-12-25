/**
 * Correlated subqueries whose FROM clause itself reads the outer row (next/ only):
 *
 *     SELECT t.id FROM t WHERE t.a IN
 *       (SELECT u.a FROM u WHERE u.k = t.k UNION SELECT w.a FROM w WHERE w.k = t.k)
 *
 * The decorrelation rewrites (optimizer.ts) join the rows of a subquery to the outer rows by
 * conditions in the subquery's own WHERE. A set operation, a CTE, a grouped or limited query
 * applies to the rows of one outer row, so its correlation cannot move there as it stands. Such a
 * source is computed once for every distinct tuple of the outer values it reads, and returns
 * those values as keys (lateral-probes.ts does the same for LATERAL). The subquery then has the
 * plain correlation `key IS NOT DISTINCT FROM outer`, which every rewrite takes.
 *
 * EXISTS over UNION needs none of this: it is an OR of one EXISTS for each member.
 */
import type { CompiledQuery, Expression, Predicate, TableSource } from "../plan/model.js";
import { crossJoinPlan } from "../plan/model.js";
import { identifierSource, rememberIdentifierSource } from "./identifier-sources.js";
import {
  asExpression,
  keySource,
  nameSetColumns,
  nestedBlocks,
  outerColumns,
  probeColumns,
  readKeys,
  seeSource,
  sourceKeys,
  type Probes,
} from "./lateral-probes.js";
import {
  blockHasOuterOnlyAggregate,
  collectExpressionOutsideReferences,
  collectOutsideReferences,
  isFallibleFreeExpression,
  splitAndConditionToPredicates,
  visibleAliasesAtJoinStep,
  type StructuredOuterRef,
} from "./optimizer.js";
import {
  blockHasRowWindow,
  childExpressions,
  clearCommaJoinBoundary,
  clonePlanTree,
  forEachBlockExpression,
  hasAggregate,
  isNoFromSource,
  joinConditions,
  type SetOperator,
} from "./query.js";

/** What reads the subquery's rows. */
export type SubqueryUse = "EXISTS" | "IN" | "ANY/ALL" | "scalar";

export interface OuterScope {
  /** The outer block and the aliases of its sources. */
  readonly block: CompiledQuery;
  readonly aliases: ReadonlySet<string>;
  readonly nextAlias: () => string;
  /** The distinct values of `outer` over the outer rows. */
  readonly probes: (outer: readonly Expression[]) => CompiledQuery;
}

const isGrouped = (block: CompiledQuery): boolean =>
  block.groupBy.length > 0 || block.having.length > 0;

const isAggregated = (block: CompiledQuery): boolean =>
  block.select.some(({ expression }) => hasAggregate(expression));

const allSources = (block: CompiledQuery): TableSource[] => [block.base, ...block.joins];

/** The columns outside `block` that its FROM source `source` reads. */
function sourceReferences(source: TableSource, block: CompiledQuery): StructuredOuterRef[] {
  const found: StructuredOuterRef[] = [];
  for (const nested of nestedBlocks(source)) collectOutsideReferences(nested, new Set(), [], found);
  if (source.lateral !== true) return found;
  const siblings = new Set(allSources(block).map(({ alias }) => alias));
  return found.filter(({ reference }) => !siblings.has(reference.split(".")[0] ?? ""));
}

/** Whether a source in `block`'s FROM clause reads a column of an enclosing query. */
export function sourcesReadOutside(block: CompiledQuery): boolean {
  return allSources(block).some((source) => sourceReferences(source, block).length > 0);
}

/** The aliases of enclosing queries that `condition`, which sees `visible`, reads. */
function outsideAliases(condition: Expression, visible: ReadonlySet<string>): string[] {
  const refs: string[] = [];
  collectExpressionOutsideReferences(condition, visible, refs);
  return refs.map((reference) => reference.split(".")[0] ?? "");
}

/** The aliases of queries around `block` and `enclosing` that the ON conditions of its joins read. */
const joinAliases = (block: CompiledQuery, enclosing: ReadonlySet<string> = new Set()): string[] =>
  block.joins.flatMap(({ left, right, on }, index) => {
    const visible = new Set([...enclosing, ...visibleAliasesAtJoinStep(block, index)]);
    return [left, right, ...(on === undefined ? [] : [on])].flatMap((side) =>
      outsideAliases(side, visible),
    );
  });

/** Whether the ON condition of a join in `block` reads a column of an enclosing query. */
export const joinsReadOutside = (block: CompiledQuery): boolean => joinAliases(block).length > 0;

/**
 * Whether an ON condition reads an outer source that a source of `block` hides from its WHERE:
 * `SELECT 1 FROM a JOIN b ON b.x = o.x, c o` in a subquery of a query over `o`.
 */
export function joinsReadHidden(block: CompiledQuery): boolean {
  const sources = new Set(allSources(block).map(({ alias }) => alias));
  return joinAliases(block).some((alias) => sources.has(alias));
}

/**
 * Whether the rewrites must wait until every name in `block` is resolved: one without a qualifier
 * may be a column of the outer query, and the recorded scopes of an ON condition are checked with
 * the resolved names, so no query around a condition on the outer row may move before that.
 */
export function needsResolvedNames(
  block: CompiledQuery,
  enclosing: ReadonlySet<string> = new Set(),
): boolean {
  if (joinAliases(block, enclosing).length > 0) return true;
  const inside = new Set([...enclosing, ...allSources(block).map(({ alias }) => alias)]);
  const waits = (expression: Expression): boolean => {
    if (expression.kind === "column")
      return (identifierSource(expression)?.parts ?? expression.reference.split(".")).length === 1;
    if (expression.kind === "subquery" || expression.kind === "exists")
      return needsResolvedNames(expression.block, inside);
    return childExpressions(expression).some(waits);
  };
  const expressions: Expression[] = [];
  forEachBlockExpression(block, (expression) => expressions.push(expression));
  return (
    expressions.some(waits) ||
    allSources(block).some((source) =>
      nestedBlocks(source).some((nested) =>
        needsResolvedNames(nested, source.lateral === true ? inside : enclosing),
      ),
    )
  );
}

/**
 * Moves what the ON conditions of `block`'s inner joins ask of the outer row to its WHERE, where
 * it means the same and the rewrites look for it. It would not below a FULL JOIN.
 */
export function hoistJoinConditions(block: CompiledQuery): void {
  if (block.joins.some((join) => join.full === true)) return;
  block.joins.forEach((join, index) => {
    if (join.kind !== "inner") return;
    const visible = visibleAliasesAtJoinStep(block, index);
    const moves = (condition: Expression): boolean => outsideAliases(condition, visible).length > 0;
    const cross = crossJoinPlan(join);
    if (moves({ kind: "condition", operator: "=", left: join.left, right: join.right })) {
      block.predicates.push({ left: join.left, operator: "=", right: join.right });
      Object.assign(join, { left: cross.left, right: cross.right, on: join.on ?? cross.on });
    }
    if (join.on === undefined || !moves(join.on)) return;
    const kept: Expression[] = [];
    for (const predicate of splitAndConditionToPredicates(join.on)) {
      const condition = asExpression(predicate);
      if (moves(condition)) block.predicates.push(predicate);
      else kept.push(condition);
    }
    Object.assign(join, { on: kept.length > 0 ? joinConditions("and", kept) : cross.on });
  });
}

/** Whether `block` must become a source of its own before a rewrite can add its conditions. */
export function needsOwnSource(block: CompiledQuery, use: SubqueryUse): boolean {
  if (isGrouped(block)) return true;
  const offset = (block.offset ?? 0) > 0 || block.offsetParameter !== undefined;
  if (use === "scalar") return block.limitWithTies === true && offset;
  if (use !== "EXISTS") return blockHasRowWindow(block) || isAggregated(block);
  return offset || block.limitParameter !== undefined;
}

function wrapped(block: CompiledQuery, use: SubqueryUse, scope: OuterScope): CompiledQuery {
  const alias = scope.nextAlias();
  const output = (name: string): Expression => {
    const expression: Expression = { kind: "column", reference: `${alias}.${name}` };
    if (name.includes(".")) rememberIdentifierSource(expression, [alias, name], [true, true]);
    return expression;
  };
  const computed =
    use === "EXISTS" && isAggregated(block)
      ? block.select.filter(({ expression }) => !isFallibleFreeExpression(expression))
      : [];
  return {
    sql: "(correlated subquery rows)",
    base: { table: alias, alias, derived: block },
    joins: [],
    select:
      use === "EXISTS"
        ? [{ expression: { kind: "literal", value: 1 }, alias: "value" }]
        : block.select.map(({ alias: name }) => ({ expression: output(name), alias: name })),
    // PostgreSQL computes what an aggregate query selects, which can fail, though EXISTS does not
    // read it. A condition that always holds keeps it in the plan.
    predicates: computed.map(({ alias: name }) => ({
      left: output(name),
      operator: "IS NOT DISTINCT FROM",
      right: output(name),
    })),
    groupBy: [],
    having: [],
    orderBy: [],
  };
}

function showsSpelling(subquery: CompiledQuery, scope: OuterScope): boolean {
  const refs: StructuredOuterRef[] = [];
  collectOutsideReferences(subquery, new Set(), [], refs);
  return outerColumns(scope.block, subquery, refs).some(({ target }) => target !== undefined);
}

/** `subquery`, rewritten so that only its own clauses, and no FROM source, read the outer row. */
export function separateCorrelatedSources(
  subquery: CompiledQuery,
  use: SubqueryUse,
  scope: OuterScope,
  ownSource = needsOwnSource(subquery, use),
): CompiledQuery {
  if (blockHasOuterOnlyAggregate(subquery))
    throw new TypeError("Correlated subqueries with outer-level aggregates are not supported");
  nameSetColumns(subquery);
  // Equal values that print differently (1.0 and 1.00) are different keys where the subquery shows
  // them. One source then holds every outer column, so no second rewrite merges their rows.
  const block =
    ownSource || showsSpelling(subquery, scope) ? wrapped(subquery, use, scope) : subquery;
  const correlated = allSources(block).filter(
    (source) => sourceReferences(source, block).length > 0,
  );
  // A FULL JOIN adds rows without a value of the sources up to it, which WHERE would remove.
  const joined = allSources(block);
  const lastFull = block.joins.reduce((last, join, at) => (join.full === true ? at + 1 : last), 0);
  const beside = correlated.some(
    (source) =>
      source.lateral === true ||
      joined.indexOf(source) < lastFull ||
      block.joins.some((join) => join === source && join.kind === "left"),
  );
  if (beside) return throughProbes(block, correlated, subquery, scope);
  for (const source of correlated) {
    const probes = probesFor(
      sourceReferences(source, block),
      { ...block, base: source, joins: [], select: [], predicates: [], orderBy: [] },
      subquery,
      scope,
    );
    keySource(source, probes);
    joinKeys(block, sourceKeys(source.alias, probes), probes);
  }
  return block;
}

/** `rows`, whose clauses read the outer row in any way, joined to the distinct outer values. */
export function readBesideOuterValues(rows: CompiledQuery, scope: OuterScope): CompiledQuery {
  return throughProbes(rows, [], rows, scope);
}

/**
 * A correlated source that an outer join adds NULLs for, or a LATERAL one, cannot be tied to the
 * outer row in WHERE. The distinct outer values become the first source instead, and everything
 * in the subquery reads those.
 */
function throughProbes(
  block: CompiledQuery,
  correlated: readonly TableSource[],
  parameterized: CompiledQuery,
  scope: OuterScope,
): CompiledQuery {
  if (block.joins.some((join) => join.full === true))
    throw new TypeError("Correlated subqueries with FULL JOIN are not supported");
  const refs: StructuredOuterRef[] = [];
  collectOutsideReferences(block, new Set(), [], refs);
  const probes = probesFor(refs, block, parameterized, scope);
  const source = probes.source();
  for (const join of block.joins) if (correlated.includes(join)) join.lateral = true;
  block.joins.unshift(
    crossJoinPlan(correlated.includes(block.base) ? { ...block.base, lateral: true } : block.base),
  );
  block.base = source;
  // The scopes of the query's own ON conditions are checked by now.
  for (const join of block.joins) clearCommaJoinBoundary(join);
  seeSource(block, source.alias);
  const keys = probeColumns(source.alias, probes);
  readKeys(block, keys, probes);
  joinKeys(block, keys, probes);
  return block;
}

function probesFor(
  found: readonly StructuredOuterRef[],
  reader: CompiledQuery,
  parameterized: CompiledQuery,
  scope: OuterScope,
): Probes {
  const refs = [...new Map(found.map((ref) => [ref.key, ref])).values()];
  const aliasOf = ({ reference }: StructuredOuterRef): string => reference.split(".")[0] ?? "";
  for (const ref of refs)
    if (!scope.aliases.has(aliasOf(ref)))
      throw new TypeError(
        `Correlated subquery references an unavailable outer source: ${ref.reference}`,
      );
  const columns = outerColumns(scope.block, reader, refs);
  const distinct = scope.probes(columns.map(({ value }) => value));
  return {
    columns,
    outerAliases: new Set(refs.map(aliasOf)),
    source: () => {
      const alias = scope.nextAlias();
      return { table: alias, alias, derived: clonePlanTree(distinct) };
    },
    nextAlias: scope.nextAlias,
    parameterized,
    sequence: 0,
  };
}

function joinKeys(block: CompiledQuery, keys: readonly Expression[], probes: Probes): void {
  block.predicates.push(
    ...keys.map<Predicate>((key, index) => ({
      left: clonePlanTree(key),
      operator: "IS NOT DISTINCT FROM",
      right: clonePlanTree(probes.columns[index]?.value ?? { kind: "literal", value: null }),
    })),
  );
}

const isUnion = (operator: SetOperator): boolean =>
  operator === "union" || operator === "union all";

/**
 * EXISTS over the rows of `block`, a UNION without bounds, as one condition for each member, or
 * undefined where `block` is anything else. A member without FROM is its own WHERE.
 */
export function existsInMembers(block: CompiledQuery): Expression | undefined {
  const { union } = block.base;
  if (
    union === undefined ||
    !union.ops.every(isUnion) ||
    block.joins.length > 0 ||
    block.predicates.length > 0 ||
    isGrouped(block) ||
    isAggregated(block) ||
    blockHasRowWindow(block) ||
    // PostgreSQL computes what a member of a set operation selects, and that can fail.
    union.blocks.some(({ select }) =>
      select.some(
        ({ expression }) => expression.kind !== "wildcard" && !isFallibleFreeExpression(expression),
      ),
    )
  )
    return undefined;
  return joinConditions("or", union.blocks.map(memberExists));
}

function memberExists(member: CompiledQuery): Expression {
  const nested = existsInMembers(member);
  if (nested !== undefined) return nested;
  if (
    !isNoFromSource(member.base) ||
    member.base.derived !== undefined ||
    member.joins.length > 0 ||
    isGrouped(member) ||
    isAggregated(member) ||
    blockHasRowWindow(member)
  )
    return { kind: "exists", block: member, negated: false };
  const conditions = member.predicates.map<Expression>((predicate) => ({
    kind: "condition",
    operator: "IS NOT DISTINCT FROM",
    left:
      predicate.operator === "IS TRUE"
        ? predicate.left
        : {
            kind: "condition",
            operator: predicate.operator,
            left: predicate.left,
            right: predicate.right,
            ...(predicate.escape === undefined ? {} : { escape: predicate.escape }),
          },
    right: { kind: "literal", value: true },
  }));
  return conditions.reduce<Expression>(
    (left, right) => ({ kind: "logical", operator: "and", left, right }),
    { kind: "literal", value: true },
  );
}
