/**
 * LATERAL subqueries whose correlation is not a set of equalities:
 *
 *     SELECT t.id, x.price FROM t LEFT JOIN LATERAL
 *       (SELECT q.price FROM q WHERE q.sym = t.sym AND q.at <= t.at
 *        ORDER BY q.at DESC LIMIT 1) x ON true
 *
 * Grouping and LIMIT apply once per outer row, so each inner row must know which outer rows it is
 * for. The subquery gets a source of its own: the distinct values of the outer columns it reads
 * (`outerProbeBlockWithMeta`). Every reference to an outer column then reads that source, and the
 * source's columns are the keys of the result:
 *
 * - GROUP BY and window partitions gain the keys;
 * - LIMIT and OFFSET become a row number per key (`rankLateralRows`);
 * - each member of a set operation carries the keys;
 * - an aggregate without GROUP BY has a row for every key, so its groups join the probes again.
 *
 * The outer block joins the result by its own values, NULLs equal. Values that are equal but not
 * identical (`0` and `-0`, `1.0` and `1.00`) share a probe unless the subquery uses the value for
 * more than a comparison; then its text is the key and the subquery reads that, cast back.
 *
 * `decorrelateLateralSources` keeps equality correlations for itself: they need no probes.
 */
import type {
  CompiledQuery,
  Expression,
  JoinPlan,
  Predicate,
  SelectItem,
  TableSource,
} from "../plan/model.js";
import { crossJoinPlan } from "../plan/model.js";
import { identifierSource, rememberIdentifierSource } from "./identifier-sources.js";
import {
  rememberRewrite,
  rememberRowField,
  replaceJsonCallByField,
  rowFieldSource,
  rowObjectSource,
} from "./json-call-sources.js";
import { isMinted, mint, NUL } from "./minted-names.js";
import {
  blockHasOuterOnlyAggregate,
  blockHasVolatileOrSequenceCall,
  blockReferencesOutside,
  collectOutsideReferences,
  columnSpelling,
  correlationKeyAlias,
  correlationProbeAlias,
  expressionHasVolatileOrSequenceCall,
  isFallibleFreeExpression,
  isFallibleFreePredicate,
  isLateralPrefixSharingEnabled,
  knownSourceColumns,
  optimizeDerivedAfterBinding,
  outerProbeBlockWithMeta,
  outsideReferenceKeys,
  rankLateralRows,
  recordLateralPrefixShared,
  replacePlanReferences,
  structuredRefKey,
  type StructuredOuterRef,
} from "./optimizer.js";
import {
  blockHasRowWindow,
  childExpressions,
  clonePlanTree,
  decorrelatedOriginOf,
  discardedExistsOf,
  expressionAliases,
  forEachBlockExpression,
  forgetJoinScopes,
  forEachNestedBlock,
  hasAggregate,
  isAggregateCall,
  isArrayAggregate,
  isResolvedOrderTarget,
  mapChildExpressions,
  markScopedAliases,
  markSyntheticProbeBlock,
  mergedJoinColumnsOf,
  mutationBaseExcludedJoinCount,
  recordedJoinScopesOf,
  recordJoinScopes,
  registerSharedCte,
  scopedAliasesOf,
} from "./query.js";

function column(alias: string, name: string): Expression {
  const expression: Expression = { kind: "column", reference: `${alias}.${name}` };
  if (name.includes(".")) rememberIdentifierSource(expression, [alias, name], [true, true]);
  return expression;
}
const castTo = (value: Expression, target: Expression): Expression => ({
  kind: "call",
  name: "CAST",
  arguments: [clonePlanTree(value), clonePlanTree(target)],
});
const TEXT: Expression = { kind: "literal", value: "string" };
const TRUE: Expression = { kind: "literal", value: true };

/** Comparisons whose answer is the same for any two equal operands. */
const COMPARISONS = new Set([
  "=",
  "!=",
  "<>",
  "<",
  "<=",
  ">",
  ">=",
  "IS NULL",
  "IS NOT NULL",
  "IS DISTINCT FROM",
  "IS NOT DISTINCT FROM",
]);

export function allOf(conditions: readonly Expression[]): Expression | undefined {
  return conditions.reduce<Expression | undefined>(
    (left, right) =>
      left === undefined ? right : { kind: "logical", operator: "and", left, right },
    undefined,
  );
}

export const asExpression = (predicate: Predicate): Expression =>
  predicate.operator === "IS TRUE"
    ? predicate.left
    : {
        kind: "condition",
        operator: predicate.operator,
        left: predicate.left,
        right: predicate.right,
        ...(predicate.escape === undefined ? {} : { escape: predicate.escape }),
      };

/** The outer columns `block` reads as values: anywhere but as an operand of a comparison. */
function valueReferences(block: CompiledQuery): ReadonlySet<string> {
  // A column expression can stand in two places of a plan, so each kind of place has its own set.
  const compared = new Set<Expression>();
  const read = new Set<Expression>();
  const visitValue = (node: Expression): void => {
    if (node.kind === "column") read.add(node);
    else if (node.kind === "subquery" || node.kind === "exists") visitBlock(node.block);
    else {
      const visit =
        node.kind === "condition" && COMPARISONS.has(node.operator) ? visitCompared : visitValue;
      for (const child of childExpressions(node)) visit(child);
    }
  };
  const visitCompared = (node: Expression): void => {
    if (node.kind === "column") compared.add(node);
    else visitValue(node);
  };
  const visitBlock = (nested: CompiledQuery): void => {
    for (const predicate of [...nested.predicates, ...nested.having]) {
      const visit = COMPARISONS.has(predicate.operator) ? visitCompared : visitValue;
      visit(predicate.left);
      visit(predicate.right);
    }
    for (const item of nested.select) visitValue(item.expression);
    for (const key of nested.groupBy) visitValue(key);
    for (const order of nested.orderBy) visitValue(order.expression);
    for (const join of nested.joins) {
      visitCompared(join.left);
      visitCompared(join.right);
      if (join.on !== undefined) visitValue(join.on);
    }
    forEachNestedBlock(nested, visitBlock);
  };
  visitBlock(block);
  for (const node of read) compared.delete(node);
  return outsideReferenceKeys(block, compared);
}

/** An outer column the subquery reads. The probe source has one column for each. */
interface OuterColumn {
  readonly ref: StructuredOuterRef;
  /** The probe column's value: the outer column, or its text. */
  readonly value: Expression;
  /** The CAST target that makes the outer column of its text. */
  readonly target?: Expression;
}

/** What the rewrite of one source needs at every level of it. */
export interface Probes {
  readonly columns: readonly OuterColumn[];
  /** The outer sources the subquery reads. */
  readonly outerAliases: ReadonlySet<string>;
  /** A new source of the distinct outer values. */
  readonly source: () => TableSource;
  readonly nextAlias: () => string;
  /** The block whose LIMIT and OFFSET may be parameters: the caller has checked it. */
  readonly parameterized?: CompiledQuery;
  sequence: number;
}

/** A block under rewrite and the expressions that give each key in it. */
interface Keyed {
  readonly block: CompiledQuery;
  readonly keys: readonly Expression[];
}

const keyAliases = (probes: Probes): string[] =>
  probes.columns.map((_, index) => correlationKeyAlias(index));

export const probeColumns = (alias: string, probes: Probes): Expression[] =>
  probes.columns.map((_, index) => column(alias, correlationProbeAlias(index)));

export const sourceKeys = (alias: string, probes: Probes): Expression[] =>
  keyAliases(probes).map((name) => column(alias, name));

/** `left` equals `right` key by key, NULLs equal. */
export const sameKeys = (left: readonly Expression[], right: readonly Expression[]): Expression[] =>
  left.map((key, index) => ({
    kind: "condition",
    operator: "IS NOT DISTINCT FROM",
    left: clonePlanTree(key),
    right: clonePlanTree(right[index] ?? { kind: "literal", value: null }),
  }));

export function nestedBlocks(source: TableSource): CompiledQuery[] {
  return [
    ...(source.derived === undefined ? [] : [source.derived]),
    ...(source.union?.blocks ?? []),
    ...(source.windowed === undefined ? [] : [source.windowed.block]),
    ...(source.recursive === undefined ? [] : [source.recursive.base, source.recursive.step]),
  ];
}

/** Whether `source` itself, not only the block around it, reads one of the outer columns. */
function readsOuter(source: TableSource, block: CompiledQuery, probes: Probes): boolean {
  const refs: string[] = [];
  for (const nested of nestedBlocks(source)) collectOutsideReferences(nested, new Set(), refs);
  const siblings =
    source.lateral === true
      ? new Set([block.base, ...block.joins].map(({ alias }) => alias))
      : undefined;
  return refs.some((reference) => {
    const alias = reference.split(".")[0] ?? "";
    return probes.outerAliases.has(alias) && siblings?.has(alias) !== true;
  });
}

/** Points `block`'s references to outer columns at `keys`. */
export function readKeys(block: CompiledQuery, keys: readonly Expression[], probes: Probes): void {
  replacePlanReferences(
    block,
    new Map(
      probes.columns.map(({ ref, target }, index) => {
        const key = keys[index];
        if (key === undefined) throw new Error("LATERAL probe key is missing");
        return [ref.key, target === undefined ? key : castTo(key, target)];
      }),
    ),
  );
}

/** Adds `alias` to the sources the conditions of `block` may name, where the parser recorded them. */
export function seeSource(block: CompiledQuery, alias: string): void {
  const conditions: object[] = [...block.joins, ...block.predicates];
  for (const { on } of block.joins) if (on !== undefined) conditions.push(on);
  for (const condition of conditions) {
    const visible = scopedAliasesOf(condition);
    if (visible !== undefined) markScopedAliases(condition, [...visible, alias]);
  }
  for (const owner of [block, block.base]) {
    const scopes = recordedJoinScopesOf(owner);
    if (scopes.length === 0) continue;
    recordJoinScopes(
      owner,
      scopes.map((scope) =>
        scope.visibleAliases.includes(alias)
          ? scope
          : { ...scope, visibleAliases: [...scope.visibleAliases, alias] },
      ),
    );
  }
}

/** Adds the keys to what a FROM source returns. */
export function keySource(source: TableSource, probes: Probes): void {
  if (source.derived !== undefined) source.derived = keyedBlock(source.derived, probes, true);
  if (source.union !== undefined)
    // The members of a GROUPING SETS share their sources; each gets its own keys.
    source.union.blocks = source.union.blocks.map((member) =>
      keyedBlock(clonePlanTree(member), probes, true),
    );
  if (source.windowed !== undefined) {
    source.windowed.block = keyedBlock(source.windowed.block, probes, true);
    for (const window of source.windowed.windows)
      window.partitionAliases = [...window.partitionAliases, ...keyAliases(probes)];
  }
  if (source.recursive !== undefined) keyRecursion(source.recursive, probes);
  if (source.columnAliases !== undefined)
    throw new TypeError("Correlated LATERAL queries over recursive queries are not supported");
}

/** Runs a recursion for every probe at once: a row carries the keys of the probe it is for. */
function keyRecursion(recursive: NonNullable<TableSource["recursive"]>, probes: Probes): void {
  if (recursive.rows !== undefined)
    throw new TypeError(
      "A JSON function in the FROM clause of a subquery cannot use a column of the outer query",
    );
  // GENERATE_SERIES runs as the recursion it stands for: its loop returns no keys.
  delete recursive.series;
  recursive.base = keyedBlock(recursive.base, probes, true);
  const { step } = recursive;
  const work = [step.base, ...step.joins].find(
    (source) => source.workTable === true && source.table === recursive.reference,
  );
  const windowed = step.groupBy.length > 0 || blockHasRowWindow(step);
  if (
    work === undefined ||
    windowed ||
    step.select.some(({ expression }) => hasAggregate(expression))
  )
    throw new TypeError(
      "This recursive query cannot use a column of the outer query (not supported)",
    );
  const inner = [step.base, ...step.joins].filter((source) => readsOuter(source, step, probes));
  if (inner.length > 0)
    throw new TypeError(
      "A subquery in FROM of a recursive query cannot use a column of the outer query (not supported)",
    );
  const keys = sourceKeys(work.alias, probes);
  work.workColumns = [...(work.workColumns ?? []), ...keyAliases(probes)];
  readKeys(step, keys, probes);
  selectKeys(step, keys);
}

/**
 * Simple comparisons with the probes become the condition of the probes' own join. A condition
 * that could fail waits for the others PostgreSQL tests before it, by cost and then as written:
 * PostgreSQL never evaluates it for a row that belongs to no outer row.
 */
function placeConditions(
  block: CompiledQuery,
  probe: JoinPlan,
  base: string,
  keys: readonly Expression[],
): void {
  const joined: Expression[] = [];
  const kept: Predicate[] = [];
  const ordered: Array<{ readonly condition: Predicate; readonly cost: number }> = [];
  let fallible = false;
  for (const predicate of block.predicates) {
    const { left, right } = predicate;
    const aliases = new Set([...expressionAliases(left), ...expressionAliases(right)]);
    if (
      COMPARISONS.has(predicate.operator) &&
      left.kind === "column" &&
      right.kind === "column" &&
      aliases.size === 2 &&
      aliases.has(probe.alias) &&
      aliases.has(base)
    ) {
      joined.push(asExpression(predicate));
      continue;
    }
    const safe = isFallibleFreePredicate(predicate);
    const nested = hasSubquery(left) || hasSubquery(right);
    if (safe || nested) kept.push(predicate);
    if (nested || (safe && !aliases.has(probe.alias))) continue;
    ordered.push({ condition: predicate, cost: predicateCost(predicate) });
    fallible ||= !safe;
  }
  if (fallible) {
    const [anchor] = keys;
    const matched = anchor === undefined ? [] : sameKeys([anchor], [anchor]);
    ordered.sort((left, right) => left.cost - right.cost);
    // The first condition that does not hold decides, so no later one is evaluated.
    const tested: Expression = {
      kind: "case",
      branches: [
        ...[...matched, ...joined],
        ...ordered.map(({ condition }) => asExpression(condition)),
      ].map((condition) => ({
        when: {
          kind: "condition",
          operator: "IS DISTINCT FROM",
          left: clonePlanTree(condition),
          right: clonePlanTree(TRUE),
        },
        then: { kind: "literal", value: false },
      })),
      otherwise: { kind: "literal", value: true },
    };
    rememberRewrite(7, tested);
    kept.push({ left: tested, operator: "IS TRUE", right: clonePlanTree(TRUE) });
  }
  block.predicates = kept;
  const on = allOf(joined);
  if (on !== undefined) probe.on = on;
}

/** Operators and calls a condition evaluates. */
function predicateCost({ left, right }: Predicate): number {
  const cost = (expression: Expression): number =>
    childExpressions(expression).reduce(
      (sum, child) => sum + cost(child),
      expression.kind === "column" || expression.kind === "literal" ? 0 : 1,
    );
  return cost(left) + cost(right);
}

function hasSubquery(expression: Expression): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") return true;
  return childExpressions(expression).some(hasSubquery);
}

/** `block`'s FROM and WHERE per probe. */
function perProbe(block: CompiledQuery, probes: Probes): readonly Expression[] {
  const correlated = [block.base, ...block.joins].filter((source) =>
    readsOuter(source, block, probes),
  );
  if (correlated.length === 1 && correlated[0] === block.base) {
    keySource(block.base, probes);
    const keys = sourceKeys(block.base.alias, probes);
    readKeys(block, keys, probes);
    return keys;
  }
  const source = probes.source();
  const keys = probeColumns(source.alias, probes);
  // A correlated source beside others becomes a LATERAL source of the probes, which this pass
  // meets again when it reaches the block.
  for (const join of block.joins) if (correlated.includes(join)) join.lateral = true;
  if (correlated.includes(block.base)) {
    block.joins.unshift(crossJoinPlan({ ...block.base, lateral: true }));
    block.base = source;
    readKeys(block, keys, probes);
  } else {
    const probe = crossJoinPlan(source);
    block.joins.unshift(probe);
    readKeys(block, keys, probes);
    placeConditions(block, probe, block.base.alias, keys);
  }
  seeSource(block, source.alias);
  return keys;
}

/** An aggregate without GROUP BY: one row per probe, also where no inner row matches. */
function perEveryProbe(block: CompiledQuery, probes: Probes): Keyed {
  const groupsAlias = probes.nextAlias();
  const aggregates: SelectItem[] = [];
  const local = new Set([block.base, ...block.joins].map(({ alias }) => alias));
  const outerKeys = new Set(probes.columns.map(({ ref }) => ref.key));
  const above = (node: Expression): Expression => {
    if (isAggregateCall(node) || isArrayAggregate(node)) {
      const alias = mint("correlation input", aggregates.length);
      aggregates.push({ expression: node, alias });
      const value = column(groupsAlias, alias);
      return node.kind === "call" && node.name === "COUNT"
        ? { kind: "call", name: "COALESCE", arguments: [value, { kind: "literal", value: 0 }] }
        : value;
    }
    if (node.kind === "subquery" || node.kind === "exists") {
      const refs: string[] = [];
      collectOutsideReferences(node.block, new Set(), refs);
      if (refs.some((reference) => local.has(reference.split(".")[0] ?? "")))
        throw new TypeError(
          "Subqueries over the rows of an aggregate in a correlated LATERAL query are not supported",
        );
      return node;
    }
    if (node.kind === "column") {
      const qualifier = expressionAliases(node).values().next().value;
      if (!outerKeys.has(structuredRefKey(node)) || local.has(qualifier ?? ""))
        throw new TypeError(
          `column "${node.reference}" must appear in the GROUP BY clause or be used in an aggregate function`,
        );
      return node;
    }
    return mapChildExpressions(node, above);
  };
  const outputs = new Set(block.select.map(({ alias }) => alias));
  const select = block.select.map((item) => {
    item.expression = above(item.expression);
    return item;
  });
  const predicates = block.having.map((predicate) => ({
    ...predicate,
    left: above(predicate.left),
    right: above(predicate.right),
  }));
  const orderBy = block.orderBy.map((order) => ({
    ...order,
    expression:
      order.expression.kind === "column" && outputs.has(order.expression.reference)
        ? order.expression
        : above(order.expression),
  }));
  const base = probes.source();
  const keys = probeColumns(base.alias, probes);
  const { limit, limitParameter, offset, offsetParameter, limitWithTies, ...rest } = block;
  const rows: CompiledQuery = {
    sql: "(lateral aggregate)",
    base,
    joins: [],
    select,
    predicates,
    groupBy: [],
    having: [],
    orderBy,
    ...(limit === undefined ? {} : { limit }),
    ...(limitParameter === undefined ? {} : { limitParameter }),
    ...(offset === undefined ? {} : { offset }),
    ...(offsetParameter === undefined ? {} : { offsetParameter }),
    ...(limitWithTies === undefined ? {} : { limitWithTies }),
  };
  readKeys(rows, keys, probes);
  if (aggregates.length > 0) {
    const groups: CompiledQuery = { ...rest, select: aggregates, having: [], orderBy: [] };
    const groupKeys = perProbe(groups, probes);
    selectKeys(groups, groupKeys);
    groups.groupBy = groupKeys.map((key) => clonePlanTree(key));
    const on = allOf(sameKeys(keys, sourceKeys(groupsAlias, probes)));
    if (on === undefined) throw new Error("LATERAL probe key is missing");
    rows.joins.push({
      ...crossJoinPlan({ table: groupsAlias, alias: groupsAlias, derived: groups }),
      kind: "left",
      on,
    });
  }
  return { block: rows, keys };
}

function selectKeys(block: CompiledQuery, keys: readonly Expression[]): void {
  keys.forEach((key, index) => {
    block.select.push({ expression: clonePlanTree(key), alias: correlationKeyAlias(index) });
  });
}

/** `*` over a set operation, by name: ranking and wrapping refer to columns by name. */
export function nameSetColumns(block: CompiledQuery): void {
  if (block.base.union === undefined || block.select[0]?.expression.kind !== "wildcard") return;
  let member = block.base.union.blocks[0];
  while (member?.base.union !== undefined && member.select[0]?.expression.kind === "wildcard")
    member = member.base.union.blocks[0];
  if (
    member === undefined ||
    member.select.some(({ expression }) => expression.kind === "wildcard")
  )
    return;
  const { alias: source } = block.base;
  block.select = member.select
    .filter(({ alias }) => !isMinted(alias))
    .map((item) => ({ ...item, expression: column(source, item.alias) }));
}

/** `block` with its rows computed per probe and the probe's keys in its select list. */
function keyedBlock(block: CompiledQuery, probes: Probes, nested: boolean): CompiledQuery {
  if (block.joins.some((join) => join.full === true))
    throw new TypeError("Correlated subqueries with FULL JOIN are not supported");
  if (
    block !== probes.parameterized &&
    (block.limitParameter !== undefined || block.offsetParameter !== undefined)
  )
    throw new TypeError(
      "Nested parameterized LIMIT or OFFSET inside a correlated LATERAL query is not supported",
    );
  nameSetColumns(block);
  const aggregate =
    block.groupBy.length === 0 &&
    (block.having.length > 0 || block.select.some(({ expression }) => hasAggregate(expression)));
  const keyed: Keyed = aggregate
    ? perEveryProbe(block, probes)
    : { block, keys: perProbe(block, probes) };
  const rows = keyed.block;
  if (rows.groupBy.length > 0) rows.groupBy.push(...keyed.keys.map((key) => clonePlanTree(key)));
  selectKeys(rows, keyed.keys);
  if (blockHasRowWindow(rows)) {
    if (rows.select.some(({ expression }) => expression.kind === "wildcard"))
      throw new TypeError(
        "SELECT * in a correlated LATERAL query with LIMIT or OFFSET is not supported here",
      );
    const ordered = nested && rows.orderBy.length > 0;
    probes.sequence += 1;
    const ranked = rankLateralRows(rows, keyAliases(probes), probes.sequence);
    const number = ranked.base.windowed?.windows[0]?.alias;
    // An aggregate above may collect the rows in this order.
    if (ordered && number !== undefined)
      ranked.orderBy = [{ expression: column(ranked.base.alias, number), direction: "asc" }];
    return ranked;
  }
  // The rows of the whole subquery have no order: the join above them decides.
  if (!nested) rows.orderBy = [];
  return rows;
}

/** Whether `block` returns exactly one row: an aggregate without GROUP BY, HAVING or bounds. */
const alwaysOneRow = (block: CompiledQuery): boolean =>
  block.groupBy.length === 0 &&
  block.having.length === 0 &&
  !blockHasRowWindow(block) &&
  block.select.some(({ expression }) => hasAggregate(expression));

/** Whether anything in `block` could fail for a row. */
function mayFail(block: CompiledQuery): boolean {
  let found = false;
  const visit = (nested: CompiledQuery): void => {
    forEachBlockExpression(nested, (expression) => {
      const parts =
        isAggregateCall(expression) && ["COUNT", "MIN", "MAX"].includes(expression.name)
          ? childExpressions(expression)
          : [expression];
      if (parts.some((part) => part.kind !== "wildcard" && !isFallibleFreeExpression(part)))
        found = true;
    });
    if (![...nested.predicates, ...nested.having].every(isFallibleFreePredicate)) found = true;
    if (!found) forEachNestedBlock(nested, visit);
  };
  visit(block);
  return found;
}

/** What later sources need to know of a rewritten LATERAL source. */
export interface RewrittenLateral {
  /** Whether it may give no row for an outer row, or its ON refuse them all, and so remove it. */
  readonly removes: boolean;
  /** Whether its probes repeat an earlier LATERAL source. */
  readonly repeats: boolean;
}

/** Earlier LATERAL sources the probes repeat only because they may remove outer rows. */
const MOST_FILTERS = 3;

/**
 * The FROM prefix the probes of `block`'s join `index` read. An earlier LATERAL source is left out
 * unless something here reads it, so a list of such sources stays linear. Where the subquery could
 * fail, the nearest sources that may remove outer rows count too, as PostgreSQL does not run it for
 * a removed row: only a few, and only those that repeat no other, or each would double the plan.
 *
 * A source that may remove rows also counts when a FULL JOIN follows it here. That join keeps the
 * right rows left without a match, with NULLs for the left side, and a removed row was a match.
 */
function probePrefix(
  block: CompiledQuery,
  index: number,
  refs: readonly StructuredOuterRef[],
  rewritten: ReadonlyMap<JoinPlan, RewrittenLateral>,
): { readonly prefix: CompiledQuery; readonly repeats: boolean } {
  const derived = block.joins[index]?.derived;
  let filters = derived !== undefined && mayFail(derived) ? MOST_FILTERS : 0;
  const needed = new Set(refs.map(({ reference }) => reference.split(".")[0] ?? ""));
  const joins: JoinPlan[] = [];
  let repeats = false;
  let keepsUnmatched = false;
  for (let at = index - 1; at >= 0; at--) {
    const join = block.joins[at];
    if (join === undefined) continue;
    const earlier = rewritten.get(join);
    if (earlier !== undefined) {
      if (!needed.has(join.alias) && !(keepsUnmatched && earlier.removes)) {
        if (!earlier.removes || earlier.repeats || filters === 0) continue;
        filters--;
      }
      repeats = true;
    }
    joins.push(join);
    if (join.full === true) keepsUnmatched = true;
    for (const side of [join.left, join.right, ...(join.on === undefined ? [] : [join.on])])
      for (const alias of expressionAliases(side)) needed.add(alias);
  }
  joins.reverse();
  // A later outer join may keep rows that WHERE looks at only afterwards.
  const outerLater = block.joins.slice(index + 1).some((join) => join.full === true);
  const predicates = outerLater ? [] : block.predicates;
  return { prefix: { ...block, joins, predicates }, repeats };
}

/**
 * Whether `reader` shows an outer column whose equal values print differently (1.0 and 1.00), so
 * its rows belong to one spelling. Before names are resolved the types are not known: true then.
 */
export function readsSpellings(
  block: CompiledQuery,
  reader: CompiledQuery,
  resolvedNames: boolean,
): boolean {
  const values = valueReferences(reader);
  if (values.size === 0 || !resolvedNames) return values.size > 0;
  const refs: StructuredOuterRef[] = [];
  collectOutsideReferences(reader, new Set(), [], refs);
  return refs.some((ref) => {
    if (!values.has(ref.key)) return false;
    const spelling = columnSpelling(block, columnOf(ref));
    return spelling !== undefined && spelling !== "one";
  });
}

function columnOf(ref: StructuredOuterRef): Expression {
  const value: Expression = { kind: "column", reference: ref.reference };
  if (ref.source !== undefined)
    rememberIdentifierSource(value, ref.source.parts, ref.source.quoted);
  if (ref.field !== undefined) rememberRowField(value, ref.field.qualifier, ref.field.ordinal);
  return value;
}

/** The columns of a probe source for `refs`, the columns of `block` that `reader` reads. */
export function outerColumns(
  block: CompiledQuery,
  reader: CompiledQuery,
  refs: readonly StructuredOuterRef[],
): OuterColumn[] {
  const values = valueReferences(reader);
  return refs.map((ref) => {
    const value = columnOf(ref);
    const spelling = columnSpelling(block, value);
    if (spelling === "one") return { ref, value };
    if (!values.has(ref.key) && spelling?.comparable !== false) return { ref, value };
    if (spelling === undefined)
      throw new TypeError(
        `The type of ${ref.reference} is not known in this correlated query, which is not supported; CAST it to its type`,
      );
    return { ref, value: castTo(value, TEXT), target: spelling.target };
  });
}

/**
 * Whether `source` reads the work table of a recursion around it. `own` holds the names of the
 * recursions it stands in that began inside the tree asked about: their rows come with it.
 */
function sourceReadsOuterWorkTable(source: TableSource, own: ReadonlySet<string>): boolean {
  if (source.workTable === true) return !own.has(source.table);
  const { derived, union, windowed, recursive } = source;
  return (
    (derived !== undefined && blockReadsOuterWorkTable(derived, own)) ||
    union?.blocks.some((member) => blockReadsOuterWorkTable(member, own)) === true ||
    (windowed !== undefined && blockReadsOuterWorkTable(windowed.block, own)) ||
    (recursive !== undefined &&
      (blockReadsOuterWorkTable(recursive.base, own) ||
        blockReadsOuterWorkTable(recursive.step, new Set([...own, recursive.reference]))))
  );
}

/** Whether `block` reads the rows of the step before, in a recursion that stands around it. */
export function blockReadsOuterWorkTable(
  block: CompiledQuery,
  own: ReadonlySet<string> = new Set(),
): boolean {
  if ([block.base, ...block.joins].some((source) => sourceReadsOuterWorkTable(source, own)))
    return true;
  let found = false;
  const visitExpr = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "subquery" || expression.kind === "exists") {
      found = blockReadsOuterWorkTable(expression.block, own);
      return;
    }
    for (const child of childExpressions(expression)) visitExpr(child);
  };
  forEachBlockExpression(block, visitExpr);
  return found;
}

/** Output column names exposed by `source`, including synthetic `SharedCte` sources. */
function prefixSourceColumns(source: TableSource): readonly string[] | undefined {
  if (source.cte !== undefined) {
    if (source.columnAliases !== undefined) return source.columnAliases;
    if (source.cte.body.select.some((item) => item.expression.kind === "wildcard"))
      return undefined;
    return source.cte.body.select.map((item) => item.alias);
  }
  return knownSourceColumns(source);
}

/** Whether `block.select` has a wildcard covering any alias in `aliases`. */
function hasPrefixWildcard(block: CompiledQuery, aliases: ReadonlySet<string>): boolean {
  return block.select.some(
    ({ expression }) =>
      expression.kind === "wildcard" &&
      (expression.table === undefined || aliases.has(expression.table)),
  );
}

function displayColumnName(col: string): string {
  const sep = col.indexOf(NUL);
  return sep > 0 ? col.slice(0, sep) : col;
}

function findColumnOrdinals(cols: readonly string[] | undefined, target: string): number[] {
  if (cols === undefined) return [];
  if (target.includes(NUL)) {
    const exact: number[] = [];
    for (let i = 0; i < cols.length; i++) {
      if (cols[i] === target) exact.push(i);
    }
    return exact;
  }
  const matched: number[] = [];
  for (let i = 0; i < cols.length; i++) {
    const col = cols[i];
    if (col !== undefined && displayColumnName(col) === target) matched.push(i);
  }
  return matched;
}

/** A whole row of a prefix source (`row_to_json(y)`), as the call that builds it. */
interface ResolvedRowRef {
  readonly call: Extract<Expression, { kind: "call" }>;
  readonly owner: string;
}

/** What one part of a block reads of the sources that may be shared. */
interface PrefixReads {
  readonly columns: ResolvedColumnRef[];
  readonly rows: ResolvedRowRef[];
}

/** Makes `node` the column `slot` of the shared prefix, in place: its parents hold it. */
function becomeColumn(node: Expression, cteAlias: string, slot: number): void {
  const alias = `__lp_${String(slot)}`;
  for (const key of Object.keys(node)) Reflect.deleteProperty(node, key);
  Object.assign(node, { kind: "column", reference: `${cteAlias}.${alias}` });
  rememberIdentifierSource(node, [cteAlias, alias], [true, true]);
  replaceJsonCallByField(node, cteAlias, slot);
}

interface ResolvedColumnRef {
  readonly expr: Extract<Expression, { kind: "column" }>;
  readonly owner: string;
  readonly ordinal: number;
  readonly name: string;
  readonly needsQualify: boolean;
}

interface ShareRefPlan {
  readonly colsListByAlias: ReadonlyMap<string, readonly string[]>;
  readonly predicateReads: ReadonlyMap<Predicate, PrefixReads>;
  readonly predicateTouchesNonPrefix: ReadonlySet<Predicate>;
  readonly kept: PrefixReads;
}

/**
 * Validates and resolves every column reference in `block` outside its prefix (`base` and
 * `joins[0 .. index - 1]`) to its exact `(owner, ordinal)` position without mutating `block`.
 * Returns `null` when any reference (including inside nested subqueries, LATERAL bodies, or
 * discarded EXISTS blocks) cannot be resolved unambiguously.
 */
function resolveBlockRefsForSharing(
  block: CompiledQuery,
  prefixBase: TableSource,
  prefixJoins: readonly JoinPlan[],
  remainingJoins: readonly JoinPlan[],
  prefixAliases: ReadonlySet<string>,
  mutationTargetBase: TableSource | null,
): ShareRefPlan | null {
  const allSources: readonly TableSource[] = [
    ...(mutationTargetBase === null ? [] : [mutationTargetBase]),
    prefixBase,
    ...prefixJoins,
    ...remainingJoins,
  ];
  const colsListByAlias = new Map<string, readonly string[]>();
  for (const source of allSources) {
    const cols = prefixSourceColumns(source);
    if (cols === undefined) return null;
    colsListByAlias.set(source.alias, cols);
  }
  const allAliases = new Set(colsListByAlias.keys());
  const selectAliases = new Set(block.select.map((item) => item.alias));

  const ownersOf = (
    name: string,
    visible: readonly TableSource[],
  ): Array<{ readonly owner: string; readonly ordinal: number; readonly name: string }> => {
    const matches: Array<{
      readonly owner: string;
      readonly ordinal: number;
      readonly name: string;
    }> = [];
    for (const source of visible) {
      const cols = colsListByAlias.get(source.alias);
      for (const ordinal of findColumnOrdinals(cols, name)) {
        const colName = cols?.[ordinal];
        if (colName !== undefined) matches.push({ owner: source.alias, ordinal, name: colName });
      }
    }
    return matches;
  };

  interface NestedScope {
    readonly aliases: ReadonlySet<string>;
    readonly colsByAlias: ReadonlyMap<string, readonly string[] | undefined>;
    readonly allKnown: boolean;
    readonly parent: NestedScope | null;
  }

  const makeNestedScope = (
    sources: readonly TableSource[],
    parent: NestedScope | null,
  ): NestedScope => {
    const aliases = new Set<string>();
    const colsByAlias = new Map<string, readonly string[] | undefined>();
    let allKnown = true;
    for (const src of sources) {
      aliases.add(src.alias);
      const cols = prefixSourceColumns(src);
      colsByAlias.set(src.alias, cols);
      if (cols === undefined) allKnown = false;
    }
    return { aliases, colsByAlias, allKnown, parent };
  };

  const nestedAliasInScope = (scope: NestedScope | null, alias: string): boolean => {
    for (let s = scope; s !== null; s = s.parent) {
      if (s.aliases.has(alias)) return true;
    }
    return false;
  };

  const nestedColumnState = (
    scope: NestedScope | null,
    name: string,
  ): "local" | "unknown" | "absent" => {
    for (let s = scope; s !== null; s = s.parent) {
      for (const cols of s.colsByAlias.values()) {
        if (cols === undefined) return "unknown";
        if (findColumnOrdinals(cols, name).length > 0) return "local";
      }
    }
    return "absent";
  };

  const makeCollector = (
    { columns: sink, rows }: PrefixReads,
    onNonPrefix?: () => void,
  ): {
    checkExpr: (
      expr: Expression,
      selectAliasMode: "none" | "order" | "group",
      visible: readonly TableSource[],
      nestedScope: NestedScope | null,
      nestedSelectAliases: ReadonlySet<string> | null,
    ) => boolean;
    checkNestedBlock: (
      nested: CompiledQuery,
      visible: readonly TableSource[],
      enclosingNested: NestedScope | null,
    ) => boolean;
  } => {
    const seen = new Set<Expression>();
    const record = (ref: ResolvedColumnRef): void => {
      if (!prefixAliases.has(ref.owner)) onNonPrefix?.();
      if (!seen.has(ref.expr)) {
        seen.add(ref.expr);
        sink.push(ref);
      }
    };

    const recordBareName = (
      expr: Extract<Expression, { kind: "column" }>,
      name: string,
      matches: ReturnType<typeof ownersOf>,
    ): boolean => {
      const match = matches[0];
      if (match === undefined) {
        // Unknown unqualified column (outer correlated ref or typo): leave untouched on `block`
        // so prefix sharing stays linear and normal lowering binds it or raises 42703 directly.
        onNonPrefix?.();
        return true;
      }
      if (matches.length > 1) {
        const isMergedUsing = block.joins.some((j) =>
          (j.using ?? mergedJoinColumnsOf(j))?.includes(name),
        );
        if (!isMergedUsing && !/\s/u.test(name)) {
          throw new TypeError(`column reference "${name}" is ambiguous`);
        }
        return false;
      }
      record({
        expr,
        owner: match.owner,
        ordinal: match.ordinal,
        name: match.name,
        needsQualify: true,
      });
      return true;
    };

    const checkNestedSource = (
      source: TableSource,
      visible: readonly TableSource[],
      enclosingNested: NestedScope | null,
    ): boolean => {
      if (
        source.derived !== undefined &&
        !checkNestedBlock(source.derived, visible, enclosingNested)
      )
        return false;
      if (source.union !== undefined) {
        for (const member of source.union.blocks) {
          if (!checkNestedBlock(member, visible, enclosingNested)) return false;
        }
      }
      if (
        source.windowed !== undefined &&
        !checkNestedBlock(source.windowed.block, visible, enclosingNested)
      ) {
        return false;
      }
      if (source.recursive !== undefined) {
        if (
          !checkNestedBlock(source.recursive.base, visible, enclosingNested) ||
          !checkNestedBlock(source.recursive.step, visible, enclosingNested)
        ) {
          return false;
        }
      }
      return true;
    };

    const checkNestedBlock = (
      nested: CompiledQuery,
      visible: readonly TableSource[],
      enclosingNested: NestedScope | null,
    ): boolean => {
      const nestedSources = [nested.base, ...nested.joins];
      const blockNestedScope = makeNestedScope(nestedSources, enclosingNested);
      const nestedSelectAliases = new Set(nested.select.map((item) => item.alias));
      // SQL FROM scoping: base does not see sibling FROM items; non-lateral joins do not see
      // earlier joins in this block; lateral joins see prior FROM items in this block.
      if (!checkNestedSource(nested.base, visible, enclosingNested)) return false;
      for (let j = 0; j < nested.joins.length; j++) {
        const join = nested.joins[j];
        if (join === undefined) continue;
        const joinSourceScope =
          join.lateral === true
            ? makeNestedScope([nested.base, ...nested.joins.slice(0, j)], enclosingNested)
            : enclosingNested;
        if (!checkNestedSource(join, visible, joinSourceScope)) return false;
        const joinOnScope = makeNestedScope(
          [nested.base, ...nested.joins.slice(0, j + 1)],
          enclosingNested,
        );
        if (
          !checkExpr(join.left, "none", visible, joinOnScope, null) ||
          !checkExpr(join.right, "none", visible, joinOnScope, null)
        ) {
          return false;
        }
        if (join.on !== undefined && !checkExpr(join.on, "none", visible, joinOnScope, null)) {
          return false;
        }
      }
      for (const item of nested.select) {
        if (item.expression.kind === "wildcard") continue;
        if (!checkExpr(item.expression, "none", visible, blockNestedScope, null)) return false;
      }
      for (const pred of nested.predicates) {
        if (
          !checkExpr(pred.left, "none", visible, blockNestedScope, null) ||
          !checkExpr(pred.right, "none", visible, blockNestedScope, null)
        ) {
          return false;
        }
      }
      for (const pred of nested.having) {
        if (
          !checkExpr(pred.left, "none", visible, blockNestedScope, null) ||
          !checkExpr(pred.right, "none", visible, blockNestedScope, null)
        ) {
          return false;
        }
      }
      for (const group of nested.groupBy) {
        if (!checkExpr(group, "group", visible, blockNestedScope, nestedSelectAliases))
          return false;
      }
      for (const order of nested.orderBy) {
        if (!checkExpr(order.expression, "order", visible, blockNestedScope, nestedSelectAliases))
          return false;
      }
      for (const discarded of discardedExistsOf(nested)) {
        if (!checkNestedBlock(discarded, visible, blockNestedScope)) return false;
      }
      return true;
    };

    const checkExpr = (
      expr: Expression,
      selectAliasMode: "none" | "order" | "group",
      visible: readonly TableSource[],
      nestedScope: NestedScope | null,
      nestedSelectAliases: ReadonlySet<string> | null,
    ): boolean => {
      const origin = decorrelatedOriginOf(expr);
      if (origin !== undefined && !checkExpr(origin, "none", visible, nestedScope, null)) {
        return false;
      }
      if (expr.kind === "wildcard") return nestedScope !== null;
      const row = expr.kind === "call" ? rowObjectSource(expr) : undefined;
      if (expr.kind === "call" && row !== undefined && prefixAliases.has(row)) {
        if (!nestedAliasInScope(nestedScope, row)) rows.push({ call: expr, owner: row });
        return true;
      }
      if (
        expr.kind === "call" &&
        expr.name === "COUNT" &&
        expr.arguments.length === 1 &&
        expr.arguments[0]?.kind === "wildcard"
      ) {
        for (const child of childExpressions(expr)) {
          if (child === expr.arguments[0]) continue;
          if (!checkExpr(child, "none", visible, nestedScope, null)) return false;
        }
        return true;
      }
      if (expr.kind === "column") {
        const field = rowFieldSource(expr);
        if (field !== undefined) {
          if (nestedAliasInScope(nestedScope, field.qualifier)) return true;
          const cols = colsListByAlias.get(field.qualifier);
          const colName = cols?.[field.ordinal];
          if (colName === undefined) return false;
          record({
            expr,
            owner: field.qualifier,
            ordinal: field.ordinal,
            name: colName,
            needsQualify: false,
          });
          return true;
        }
        if (isResolvedOrderTarget(expr)) return true;
        const idSrc = identifierSource(expr);
        let qualifier: string | null = null;
        let colName: string | null = null;
        if (idSrc !== undefined) {
          if (idSrc.parts.length === 2) {
            qualifier = idSrc.parts[0] ?? null;
            colName = idSrc.parts[1] ?? null;
          } else if (idSrc.parts.length === 1) {
            colName = idSrc.parts[0] ?? expr.reference;
          } else {
            return false;
          }
        } else {
          const dot = expr.reference.indexOf(".");
          if (dot > 0 && !expr.reference.includes(".", dot + 1)) {
            qualifier = expr.reference.slice(0, dot);
            colName = expr.reference.slice(dot + 1);
          } else if (dot !== -1) {
            return false;
          } else {
            colName = expr.reference;
          }
        }
        if (qualifier !== null && colName !== null) {
          if (nestedAliasInScope(nestedScope, qualifier)) return true;
          if (!allAliases.has(qualifier)) {
            // Unknown table qualifier (either an outer correlated table or a user typo): leave
            // it untouched on `block` so prefix sharing still runs linearly and normal lowering
            // binds it or raises 42P01 directly instead of expanding exponentially into 54001.
            onNonPrefix?.();
            return true;
          }
          const cols = colsListByAlias.get(qualifier);
          const ordinals = findColumnOrdinals(cols, colName);
          if (!prefixAliases.has(qualifier)) {
            // Non-prefix qualified references stay on `block` untouched; leave any typo or
            // ambiguity for normal lowering instead of declining sharing into an exponential plan.
            onNonPrefix?.();
            return true;
          }
          if (cols !== undefined && ordinals.length === 0) {
            throw new TypeError(`column ${expr.reference} does not exist`);
          }
          if (ordinals.length !== 1) return false;
          const ordinal = ordinals[0];
          const resolvedName = ordinal === undefined ? undefined : cols?.[ordinal];
          if (ordinal === undefined || resolvedName === undefined) return false;
          record({ expr, owner: qualifier, ordinal, name: resolvedName, needsQualify: false });
          return true;
        }
        if (colName === null) return false;
        if (nestedScope !== null) {
          if (selectAliasMode !== "none" && nestedSelectAliases?.has(colName) === true) return true;
          const state = nestedColumnState(nestedScope, colName);
          if (state === "local") return true;
          if (state === "unknown") return false;
          // Unqualified outer reference inside a nested block: resolve against visible outer
          // sources not shadowed by the nested scope.
          const unshadowed = visible.filter((src) => !nestedAliasInScope(nestedScope, src.alias));
          return recordBareName(expr, colName, ownersOf(colName, unshadowed));
        }
        const matches = ownersOf(colName, visible);
        if (selectAliasMode === "order" && selectAliases.has(colName)) {
          // PostgreSQL ORDER BY binds a bare output alias before input columns when unique.
          const matchingItems = block.select.filter((item) => item.alias === colName);
          if (matchingItems.length === 1) return true;
          throw new TypeError(`ORDER BY "${colName}" is ambiguous`);
        }
        if (selectAliasMode === "group" && selectAliases.has(colName)) {
          // PostgreSQL GROUP BY prefers an input column when present, else a unique output alias.
          if (matches.length === 0) {
            const matchingItems = block.select.filter((item) => item.alias === colName);
            return matchingItems.length === 1;
          }
        }
        return recordBareName(expr, colName, matches);
      }
      if (expr.kind === "subquery" || expr.kind === "exists") {
        return checkNestedBlock(expr.block, visible, nestedScope);
      }
      if (expr.kind === "window") {
        for (const p of expr.partitionBy) {
          if (!checkExpr(p, "none", visible, nestedScope, null)) return false;
        }
        for (const o of expr.orderBy) {
          if (!checkExpr(o.expression, "none", visible, nestedScope, null)) return false;
        }
        if (
          expr.argument !== undefined &&
          !checkExpr(expr.argument, "none", visible, nestedScope, null)
        ) {
          return false;
        }
        return true;
      }
      for (const child of childExpressions(expr)) {
        if (!checkExpr(child, "none", visible, nestedScope, null)) return false;
      }
      return true;
    };

    return { checkExpr, checkNestedBlock };
  };

  const kept: PrefixReads = { columns: [], rows: [] };
  const main = makeCollector(kept);
  for (let i = 0; i < remainingJoins.length; i++) {
    const join = remainingJoins[i];
    if (join === undefined) continue;
    const priorVisible: readonly TableSource[] = [
      ...(mutationTargetBase === null ? [] : [mutationTargetBase]),
      prefixBase,
      ...prefixJoins,
      ...remainingJoins.slice(0, i),
    ];
    const stepVisible: readonly TableSource[] = [...priorVisible, join];
    if (join.derived !== undefined && !main.checkNestedBlock(join.derived, priorVisible, null))
      return null;
    if (join.union !== undefined) {
      for (const member of join.union.blocks) {
        if (!main.checkNestedBlock(member, priorVisible, null)) return null;
      }
    }
    if (
      join.windowed !== undefined &&
      !main.checkNestedBlock(join.windowed.block, priorVisible, null)
    ) {
      return null;
    }
    if (join.recursive !== undefined) {
      if (
        !main.checkNestedBlock(join.recursive.base, priorVisible, null) ||
        !main.checkNestedBlock(join.recursive.step, priorVisible, null)
      ) {
        return null;
      }
    }
    if (
      !main.checkExpr(join.left, "none", stepVisible, null, null) ||
      !main.checkExpr(join.right, "none", stepVisible, null, null)
    ) {
      return null;
    }
    if (join.on !== undefined && !main.checkExpr(join.on, "none", stepVisible, null, null))
      return null;
  }
  for (const item of block.select) {
    if (!main.checkExpr(item.expression, "none", allSources, null, null)) return null;
  }
  for (const pred of block.having) {
    if (
      !main.checkExpr(pred.left, "none", allSources, null, null) ||
      !main.checkExpr(pred.right, "none", allSources, null, null)
    ) {
      return null;
    }
  }
  for (const group of block.groupBy) {
    if (!main.checkExpr(group, "group", allSources, null, null)) return null;
  }
  for (const order of block.orderBy) {
    if (!main.checkExpr(order.expression, "order", allSources, null, null)) return null;
  }

  const predicateReads = new Map<Predicate, PrefixReads>();
  const predicateTouchesNonPrefix = new Set<Predicate>();
  for (const pred of block.predicates) {
    const scoped = scopedAliasesOf(pred);
    const visible =
      scoped === undefined
        ? allSources
        : allSources.filter((source) => scoped.includes(source.alias));
    const reads: PrefixReads = { columns: [], rows: [] };
    const col = makeCollector(reads, () => predicateTouchesNonPrefix.add(pred));
    if (
      !col.checkExpr(pred.left, "none", visible, null, null) ||
      !col.checkExpr(pred.right, "none", visible, null, null)
    ) {
      return null;
    }
    predicateReads.set(pred, reads);
  }

  for (const discarded of discardedExistsOf(block)) {
    if (!main.checkNestedBlock(discarded, allSources, null)) return null;
  }

  return {
    colsListByAlias,
    predicateReads,
    predicateTouchesNonPrefix,
    kept,
  };
}

/**
 * Read-only top-level typo check when prefix sharing is declined (e.g. `SELECT *` over a long
 * LATERAL chain) so unknown/ambiguous identifiers raise their real SQLSTATE (`42703`/`42P01`/`42702`)
 * immediately instead of expanding unshared LATERAL probes into `54001`.
 */
function diagnoseTopLevelRefs(block: CompiledQuery, allSources: readonly TableSource[]): void {
  if (block.joins.some((j) => j.natural === true)) return;
  const colsByAlias = new Map<string, readonly string[]>();
  for (const source of allSources) {
    const cols = prefixSourceColumns(source);
    if (cols === undefined) return;
    colsByAlias.set(source.alias, cols);
  }
  const selectAliases = new Set(block.select.map((item) => item.alias));
  const check = (
    expr: Expression,
    selectAliasMode: "none" | "order" | "group",
    visible: readonly TableSource[],
  ): void => {
    if (expr.kind === "wildcard" || expr.kind === "subquery" || expr.kind === "exists") return;
    if (expr.kind === "column") {
      if (rowFieldSource(expr) !== undefined || isResolvedOrderTarget(expr)) return;
      const idSrc = identifierSource(expr);
      let qualifier: string | null = null;
      let colName: string | null = null;
      if (idSrc !== undefined) {
        if (idSrc.parts.length === 2) {
          qualifier = idSrc.parts[0] ?? null;
          colName = idSrc.parts[1] ?? null;
        } else if (idSrc.parts.length === 1) {
          colName = idSrc.parts[0] ?? expr.reference;
        } else {
          return;
        }
      } else {
        const dot = expr.reference.indexOf(".");
        if (dot > 0 && !expr.reference.includes(".", dot + 1)) {
          qualifier = expr.reference.slice(0, dot);
          colName = expr.reference.slice(dot + 1);
        } else if (dot !== -1) {
          return;
        } else {
          colName = expr.reference;
        }
      }
      if (qualifier !== null && colName !== null) {
        const cols = colsByAlias.get(qualifier);
        if (cols === undefined) {
          throw new TypeError(`missing FROM-clause entry for table "${qualifier}"`);
        }
        if (findColumnOrdinals(cols, colName).length === 0 && !/\s/u.test(expr.reference)) {
          throw new TypeError(`column ${expr.reference} does not exist`);
        }
        return;
      }
      if (colName === null || /\s/u.test(colName)) return;
      if (selectAliasMode === "order" && selectAliases.has(colName)) return;
      let count = 0;
      for (const source of visible) {
        count += findColumnOrdinals(colsByAlias.get(source.alias), colName).length;
      }
      if (count === 0) {
        if (selectAliasMode === "group" && selectAliases.has(colName)) return;
        throw new TypeError(`column "${colName}" does not exist`);
      }
      if (count > 1) {
        const isMergedUsing = block.joins.some((j) =>
          (j.using ?? mergedJoinColumnsOf(j))?.includes(colName),
        );
        if (!isMergedUsing) throw new TypeError(`column reference "${colName}" is ambiguous`);
      }
      return;
    }
    if (expr.kind === "window") {
      for (const p of expr.partitionBy) check(p, "none", visible);
      for (const o of expr.orderBy) check(o.expression, "none", visible);
      if (expr.argument !== undefined) check(expr.argument, "none", visible);
      return;
    }
    for (const child of childExpressions(expr)) check(child, "none", visible);
  };

  for (const item of block.select) check(item.expression, "none", allSources);
  for (const pred of block.predicates) {
    const scoped = scopedAliasesOf(pred);
    const visible =
      scoped === undefined
        ? allSources
        : allSources.filter((source) => scoped.includes(source.alias));
    check(pred.left, "none", visible);
    check(pred.right, "none", visible);
  }
  for (const pred of block.having) {
    check(pred.left, "none", allSources);
    check(pred.right, "none", allSources);
  }
  for (const group of block.groupBy) check(group, "group", allSources);
  for (const order of block.orderBy) check(order.expression, "order", allSources);
}

/**
 * Materializes `block`'s FROM prefix (`base` and `joins[0 .. index - 1]`) into a `SharedCte`
 * ONLY when the upcoming LATERAL rewrite at `index` would repeat an earlier rewritten LATERAL
 * (chain of two or more probes), in a plain SELECT block without volatile parts, recursive
 * work tables, outer references, prefix wildcards, remaining USING/NATURAL joins, or unresolved
 * column references. References to prefix columns are resolved and rewritten by source alias and
 * column ordinal rather than by re-looking up column names.
 *
 * Returns the updated index of the LATERAL join (`0` when materialized, `index` unchanged otherwise).
 */
export function shareLateralPrefix(
  block: CompiledQuery,
  index: number,
  derived: CompiledQuery,
  available: Set<string>,
  rewritten: Map<JoinPlan, RewrittenLateral>,
  nextAlias: () => string,
  isTopLevel = false,
): number {
  if (!isLateralPrefixSharingEnabled()) return index;
  const isMutationBlock = mutationBaseExcludedJoinCount(block) > 0;
  // In the block of an UPDATE ... FROM or DELETE ... USING, `block.base` is the target and lowering
  // keeps only the joins, so the prefix is the FROM list alone: `joins[0 .. index - 1]`.
  const found: StructuredOuterRef[] = [];
  collectOutsideReferences(derived, new Set(), [], found);
  const refs = [...new Map(found.map((ref) => [ref.key, ref])).values()];
  const { repeats } = probePrefix(block, index, refs, rewritten);
  // Share ONLY where the old plan would grow (a chain repeating an earlier LATERAL). Single
  // LATERALs keep the old plan and fixed memory unchanged.
  if (!repeats) return index;

  const firstJoin = block.joins[0];
  if (firstJoin === undefined) return index;
  const prefixBase = isMutationBlock ? firstJoin : block.base;
  // Minnow lets a LATERAL source there read the target, which PostgreSQL refuses. No target row is
  // in the prefix, and the condition that joins the first source to one would be lost as its base.
  if (isMutationBlock && rewritten.has(firstJoin)) return index;
  const prefixJoins = isMutationBlock ? block.joins.slice(1, index) : block.joins.slice(0, index);
  const mutationTargetBase = isMutationBlock ? block.base : null;
  const prefixAliases = new Set([prefixBase.alias, ...prefixJoins.map(({ alias }) => alias)]);
  const remainingJoins = block.joins.slice(index);
  if (hasPrefixWildcard(block, prefixAliases)) {
    if (isTopLevel) {
      diagnoseTopLevelRefs(block, [
        ...(mutationTargetBase === null ? [] : [mutationTargetBase]),
        prefixBase,
        ...prefixJoins,
        ...remainingJoins,
      ]);
    }
    return index;
  }
  // Unexpanded USING/NATURAL joins still need catalog expansion; expanded ones already hold
  // resolved ON conditions and merged column expressions.
  if (remainingJoins.some((join) => join.natural === true)) return index;

  const shell: CompiledQuery = {
    sql: "(lateral prefix)",
    base: prefixBase,
    joins: prefixJoins,
    select: [],
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
  if (blockHasVolatileOrSequenceCall(shell)) return index;
  // `lower/shared-ctes.ts` clears `workTables` when lowering a SharedCte, so never share a
  // prefix that reads the work table of a recursive CTE around it.
  if (blockReadsOuterWorkTable(shell)) return index;
  if (blockReferencesOutside(shell)) return index;

  // Validate and resolve all column references to `(owner, ordinal)` BEFORE mutating `block`;
  // decline sharing if any reference is ambiguous, unknown, or unresolved.
  const refPlan = resolveBlockRefsForSharing(
    block,
    prefixBase,
    prefixJoins,
    remainingJoins,
    prefixAliases,
    mutationTargetBase,
  );
  if (refPlan === null) return index;

  const cteAlias = nextAlias();

  // A WHERE condition over the prefix alone moves into it, in the order it was written, as
  // PostgreSQL tests a condition at the lowest join that has its columns: it guards the prefix's
  // own JOIN conditions and derived columns, and a volatile one is evaluated once for each row the
  // checks before it keep. A FULL JOIN after the prefix still needs the rows the condition drops.
  const moved = new Set<Predicate>();
  if (!remainingJoins.some((join) => join.full === true)) {
    for (const predicate of block.predicates) {
      if (refPlan.predicateTouchesNonPrefix.has(predicate)) continue;
      const reads = refPlan.predicateReads.get(predicate);
      const hasPrefixRef = reads !== undefined && reads.columns.length + reads.rows.length > 0;
      const isVolatile =
        expressionHasVolatileOrSequenceCall(predicate.left) ||
        expressionHasVolatileOrSequenceCall(predicate.right);
      if (hasPrefixRef || !isVolatile) moved.add(predicate);
    }
  }
  const movedPredicates = block.predicates.filter((predicate) => moved.has(predicate));
  const keptPredicates = block.predicates.filter((predicate) => !moved.has(predicate));

  const hasDuplicateDisplayName = (owner: string, name: string): boolean =>
    findColumnOrdinals(refPlan.colsListByAlias.get(owner), displayColumnName(name)).length > 1;

  // Qualify moved predicates inside `cteBody` so they stay valid in the prefix scope.
  // Attach positional `rowFieldSource` only when the source exposes duplicate display names
  // (attaching it unconditionally blocks `pruneDerivedProjections` on unused derived columns).
  for (const pred of movedPredicates) {
    for (const ref of refPlan.predicateReads.get(pred)?.columns ?? []) {
      if (ref.needsQualify) {
        ref.expr.reference = `${ref.owner}.${ref.name}`;
        rememberIdentifierSource(ref.expr, [ref.owner, ref.name], [true, true]);
      }
      if (hasDuplicateDisplayName(ref.owner, ref.name)) {
        rememberRowField(ref.expr, ref.owner, ref.ordinal);
      }
    }
  }

  const scopedTargets: object[] = [...keptPredicates, ...remainingJoins];
  for (const join of remainingJoins) if (join.on !== undefined) scopedTargets.push(join.on);
  for (const target of scopedTargets) {
    const visible = scopedAliasesOf(target);
    if (visible !== undefined) {
      const updated = visible.filter((alias) => !prefixAliases.has(alias));
      if (!updated.includes(cteAlias)) updated.push(cteAlias);
      markScopedAliases(target, updated);
    }
  }

  // Collect every reference in the kept part of `block` (select, kept predicates, having,
  // groupBy, orderBy, remainingJoins + their nested blocks, and discarded EXISTS blocks).
  const allKeptRefs: ResolvedColumnRef[] = [...refPlan.kept.columns];
  const allKeptRows: ResolvedRowRef[] = [...refPlan.kept.rows];
  for (const pred of keptPredicates) {
    const reads = refPlan.predicateReads.get(pred);
    if (reads === undefined) continue;
    allKeptRefs.push(...reads.columns);
    allKeptRows.push(...reads.rows);
  }

  // Assign one CTE column `__lp_<pos>` per unique `(owner, ordinal)` read from the prefix,
  // and rewrite each resolved column node directly by position without re-looking up names.
  const slotByPosKey = new Map<string, number>();
  const exported: Array<{
    readonly owner: string;
    readonly ordinal: number;
    readonly name: string;
  }> = [];
  for (const ref of allKeptRefs) {
    if (!prefixAliases.has(ref.owner)) {
      if (ref.needsQualify) {
        ref.expr.reference = `${ref.owner}.${ref.name}`;
        rememberIdentifierSource(ref.expr, [ref.owner, ref.name], [true, true]);
      }
      continue;
    }
    const posKey = `${ref.owner}${NUL}${String(ref.ordinal)}`;
    let slot = slotByPosKey.get(posKey);
    if (slot === undefined) {
      slot = exported.length;
      slotByPosKey.set(posKey, slot);
      exported.push({ owner: ref.owner, ordinal: ref.ordinal, name: ref.name });
    }
    const targetAlias = `__lp_${String(slot)}`;
    ref.expr.reference = `${cteAlias}.${targetAlias}`;
    rememberIdentifierSource(ref.expr, [cteAlias, targetAlias], [true, true]);
    rememberRowField(ref.expr, cteAlias, slot);
  }

  // A whole row is exported as one value, computed where its source is joined: outside, a source
  // that matched nothing is told apart from a row of NULLs no more.
  const rowSlots = new Map<string, number>();
  const exportedRows: Expression[] = [];
  for (const { call, owner } of allKeptRows) {
    let slot = rowSlots.get(owner);
    if (slot === undefined) {
      slot = exported.length + exportedRows.length;
      rowSlots.set(owner, slot);
      exportedRows.push(clonePlanTree(call));
    }
    becomeColumn(call, cteAlias, slot);
  }

  const select: SelectItem[] =
    exported.length + exportedRows.length === 0
      ? [{ expression: { kind: "literal", value: 1 }, alias: "__lp_0" }]
      : exported.map(({ owner, ordinal, name }, pos) => {
          const expr: Expression = { kind: "column", reference: `${owner}.${name}` };
          rememberIdentifierSource(expr, [owner, name], [true, true]);
          if (hasDuplicateDisplayName(owner, name)) rememberRowField(expr, owner, ordinal);
          return { expression: expr, alias: `__lp_${String(pos)}` };
        });
  exportedRows.forEach((expression, index) => {
    select.push({ expression, alias: `__lp_${String(exported.length + index)}` });
  });

  const cteBody: CompiledQuery = markSyntheticProbeBlock(
    {
      sql: "(lateral prefix)",
      base: prefixBase,
      joins: prefixJoins,
      select,
      predicates: movedPredicates,
      groupBy: [],
      having: [],
      orderBy: [],
    },
    "lateral-prefix",
  );
  // Push moved WHERE predicates into derived sources and prune unused derived expressions
  // (including fallible ones such as `100/at AS r` that the outer query never reads).
  optimizeDerivedAfterBinding(cteBody, false);
  forgetJoinScopes(cteBody);
  const cte = registerSharedCte("lateral", cteBody);
  if (isMutationBlock) {
    block.joins.splice(0, index, crossJoinPlan({ table: cte.name, alias: cteAlias, cte }));
    block.predicates = keptPredicates;
    available.clear();
    available.add(block.base.alias);
    available.add(cteAlias);
    rewritten.clear();
    recordLateralPrefixShared();
    return 1;
  }
  block.base = { table: cte.name, alias: cteAlias, cte };
  block.joins.splice(0, index);
  block.predicates = keptPredicates;
  available.clear();
  available.add(cteAlias);
  rewritten.clear();
  recordLateralPrefixShared();
  return 0;
}

/**
 * Rewrites `block`'s join `index`, a correlated LATERAL source, over the distinct outer values it
 * reads. Returns the conditions that join each outer row to its own rows. `cross`: its ON is TRUE.
 * `rewritten` holds the LATERAL sources before it, and gains this one.
 */
export function probeLateralSource(
  block: CompiledQuery,
  index: number,
  parameterized: CompiledQuery,
  cross: boolean,
  available: ReadonlySet<string>,
  rewritten: Map<JoinPlan, RewrittenLateral>,
  nextAlias: () => string,
): Array<{ outer: Expression; condition: Expression }> {
  const join = block.joins[index];
  const derived = join?.derived;
  if (join === undefined || derived === undefined) throw new Error("LATERAL source is missing");
  if (blockHasVolatileOrSequenceCall(derived))
    throw new TypeError(
      "Volatile or sequence expressions are not supported in correlated LATERAL queries",
    );
  if (blockHasOuterOnlyAggregate(derived))
    throw new TypeError(
      "aggregate functions are not allowed in FROM clause of their own query level",
    );
  const found: StructuredOuterRef[] = [];
  collectOutsideReferences(derived, new Set(), [], found);
  const refs = [...new Map(found.map((ref) => [ref.key, ref])).values()];
  for (const { reference } of refs)
    if (!available.has(reference.split(".")[0] ?? ""))
      throw new TypeError(
        `Correlated LATERAL query references an unavailable outer source: ${reference}`,
      );
  const columns = outerColumns(block, derived, refs);
  const outer = columns.map(({ value }) => value);
  const { prefix, repeats } = probePrefix(block, index, refs, rewritten);
  const { probes: distinct } = outerProbeBlockWithMeta(prefix, outer, false);
  const probes: Probes = {
    columns,
    outerAliases: new Set(refs.map(({ reference }) => reference.split(".")[0] ?? "")),
    source: () => {
      const alias = nextAlias();
      return { table: alias, alias, derived: clonePlanTree(distinct) };
    },
    nextAlias,
    parameterized,
    sequence: 0,
  };
  rewritten.set(join, {
    removes: join.kind === "inner" && !(cross && alwaysOneRow(derived)),
    repeats,
  });
  join.derived = keyedBlock(derived, probes, false);
  const conditions = sameKeys(outer, sourceKeys(join.alias, probes));
  return outer.map((expression, position) => ({
    outer: expression,
    condition: conditions[position] ?? TRUE,
  }));
}
