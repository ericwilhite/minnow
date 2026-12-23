/**
 * Two places where a correlated subquery needs its query reshaped before the decorrelation
 * rewrites (optimizer.ts) can join its rows (next/ only):
 *
 * - **HAVING and the select list of a grouped query** read the groups, and a join can only be
 *   added to the rows below them. `splitGroups` makes the grouping a derived table, so HAVING
 *   becomes the WHERE of a plain query over it.
 * - **The ON of an outer join** is tested inside the join. `placeOuterJoinConditions` moves a
 *   subquery over one side to that side: rows of the joined side that fail its condition can
 *   never match, and a row of either side can carry its value as a column.
 */
import type { CompiledQuery, Expression, JoinPlan, Predicate, TableSource } from "../plan/model.js";
import { rememberIdentifierSource } from "./identifier-sources.js";
import { rewriteSource } from "./json-call-sources.js";
import { isMinted, mint } from "./minted-names.js";
import { encodeQueryIdentity } from "./query-identity.js";
import { takeRowsDocument } from "./json-row-sources.js";
import {
  collectOutsideReferences,
  replacePlanReferences,
  type StructuredOuterRef,
} from "./optimizer.js";
import {
  childExpressions,
  clonePlanTree,
  columnExprParts,
  discardedExistsOf,
  forEachNestedBlock,
  hasExplicitSourceAlias,
  isAggregateCall,
  isArrayAggregate,
  mapBlockExpressions,
  mapChildExpressions,
  markExplicitSourceAlias,
  parseQuantified,
  replaceDiscardedExists,
} from "./query.js";

type Column = Extract<Expression, { kind: "column" }>;

const column = (alias: string, name: string): Column => {
  const expression: Column = { kind: "column", reference: `${alias}.${name}` };
  if (name.includes(".")) rememberIdentifierSource(expression, [alias, name], [true, true]);
  return expression;
};

const outsideReferences = (block: CompiledQuery): StructuredOuterRef[] => {
  const found: StructuredOuterRef[] = [];
  collectOutsideReferences(block, new Set(), [], found);
  return found;
};

/** Whether a subquery in `expression` reads a column of an enclosing query, outside aggregates. */
export function readsGroups(expression: Expression): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists")
    return outsideReferences(expression.block).length > 0;
  if (isAggregateCall(expression)) return false;
  // A row test joins the subquery's rows, whatever they read.
  if (
    expression.kind === "condition" &&
    expression.left.kind === "list" &&
    expression.right.kind === "subquery"
  )
    return true;
  return childExpressions(expression).some(readsGroups);
}

/** `readsGroups` for a condition of WHERE or HAVING. */
export const conditionReadsGroups = ({ left, right }: Predicate): boolean =>
  correlatedSubqueries(left).length > 0 ||
  correlatedSubqueries(right).length > 0 ||
  readsGroups(left) ||
  readsGroups(right) ||
  (left.kind === "list" && right.kind === "subquery");

/** The columns of enclosing queries that `block` reads. */
export const outsideColumns = (block: CompiledQuery): Column[] =>
  outsideReferences(block).map((ref) => {
    const node: Column = { kind: "column", reference: ref.reference };
    if (ref.source !== undefined)
      rememberIdentifierSource(node, ref.source.parts, ref.source.quoted);
    return node;
  });

/** Every subquery in `expression` that reads a column of an enclosing query. */
export function correlatedSubqueries(expression: Expression): CompiledQuery[] {
  if (expression.kind === "subquery" || expression.kind === "exists")
    return outsideReferences(expression.block).length > 0 ? [expression.block] : [];
  return childExpressions(expression).flatMap(correlatedSubqueries);
}

const isGroupingSet = (expression: Expression): boolean => {
  const form = rewriteSource(expression);
  return form === 4 || form === 5 || childExpressions(expression).some(isGroupingSet);
};

/**
 * Rewrites a grouped `block` into a plain query over a derived table of its groups: one column
 * for each GROUP BY key and each aggregate that HAVING, the select list or ORDER BY reads.
 */
export function splitGroups(block: CompiledQuery, nextAlias: () => string): void {
  if (block.select.some(({ expression }) => isGroupingSet(expression))) return;
  const alias = nextAlias();
  const local = new Set([block.base, ...block.joins].map((source) => source.alias));
  const outputs: CompiledQuery["select"] = [];
  const positions = new Map<string, Column>();
  const output = (expression: Expression): Column => {
    const identity = encodeQueryIdentity(expression);
    const known = positions.get(identity);
    if (known !== undefined) return clonePlanTree(known);
    const name = mint("group output", outputs.length);
    outputs.push({ expression, alias: name });
    const found = column(alias, name);
    positions.set(identity, found);
    return clonePlanTree(found);
  };
  for (const key of block.groupBy) output(clonePlanTree(key));
  const keyColumns = block.groupBy.flatMap((key) => {
    const parts = key.kind === "column" ? columnExprParts(key) : undefined;
    return parts === undefined ? [] : [{ key, parts }];
  });
  const keyOf = (parts: { qualifier?: string; column: string } | undefined) =>
    parts === undefined
      ? undefined
      : keyColumns.find(
          (entry) =>
            entry.parts.column === parts.column &&
            (entry.parts.qualifier === undefined ||
              parts.qualifier === undefined ||
              entry.parts.qualifier === parts.qualifier),
        )?.key;
  /** An aggregate over columns of this query alone is this query's, wherever it stands. */
  const liftAggregates = (inner: CompiledQuery, hidden: ReadonlySet<string>): void => {
    const nearer = new Set([
      ...hidden,
      ...[inner.base, ...inner.joins].map((source) => source.alias),
    ]);
    const lift = (node: Expression): Expression => {
      if (node.kind === "subquery" || node.kind === "exists") {
        liftAggregates(node.block, nearer);
        return node;
      }
      if (isAggregateCall(node) || isArrayAggregate(node)) {
        const read = [...qualifiersOf(node)];
        if (read.length > 0 && read.every((name) => local.has(name) && !nearer.has(name)))
          return output(node);
      }
      return mapChildExpressions(node, lift);
    };
    mapBlockExpressions(inner, lift);
    forEachNestedBlock(inner, (nested) => liftAggregates(nested, nearer));
  };
  const overGroups = (node: Expression): Expression => {
    const same = positions.get(encodeQueryIdentity(node));
    if (same !== undefined) return clonePlanTree(same);
    if (isAggregateCall(node) || isArrayAggregate(node)) return output(node);
    if (node.kind === "subquery" || node.kind === "exists") {
      liftAggregates(node.block, new Set());
      const replacements = new Map<string, Expression>();
      for (const ref of outsideReferences(node.block)) {
        const parts = partsOf(ref);
        const key = keyOf(parts);
        if (key !== undefined) replacements.set(ref.key, output(key));
        else if (parts.qualifier === undefined || local.has(parts.qualifier))
          throw new TypeError(`subquery uses ungrouped column "${ref.reference}" from outer query`);
      }
      replacePlanReferences(node.block, replacements);
      return node;
    }
    if (node.kind === "column") {
      const parts = columnExprParts(node);
      const key = keyOf(parts);
      if (key !== undefined) return output(key);
      if (parts?.qualifier !== undefined && !local.has(parts.qualifier)) return node;
      throw new TypeError(
        `column "${node.reference}" must appear in the GROUP BY clause or be used in an aggregate function`,
      );
    }
    return mapChildExpressions(node, overGroups);
  };
  const names = new Set(block.select.map((item) => item.alias));
  for (const item of block.select) item.expression = overGroups(item.expression);
  const predicates = block.having.map((predicate) => ({
    ...predicate,
    left: overGroups(predicate.left),
    right: overGroups(predicate.right),
  }));
  for (const order of block.orderBy) {
    const { expression } = order;
    // ORDER BY takes an output column's name first.
    const isOutput =
      expression.kind === "column" &&
      (isMinted(expression.reference) || names.has(expression.reference));
    if (!isOutput) order.expression = overGroups(expression);
  }
  // A query without GROUP BY still has its one group.
  if (outputs.length === 0)
    output({ kind: "call", name: "COUNT", arguments: [{ kind: "wildcard" }] });
  const groups: CompiledQuery = {
    sql: "(groups)",
    base: block.base,
    joins: block.joins,
    select: outputs,
    predicates: block.predicates,
    groupBy: block.groupBy,
    having: [],
    orderBy: [],
  };
  replaceDiscardedExists(groups, discardedExistsOf(block));
  replaceDiscardedExists(block, []);
  block.base = { table: alias, alias, derived: groups };
  block.joins = [];
  block.predicates = predicates;
  block.groupBy = [];
  block.having = [];
}

function partsOf(ref: StructuredOuterRef): { qualifier?: string; column: string } {
  const node: Column = { kind: "column", reference: ref.reference };
  if (ref.source !== undefined) rememberIdentifierSource(node, ref.source.parts, ref.source.quoted);
  return columnExprParts(node) ?? { column: ref.reference };
}

const conjuncts = (node: Expression): Expression[] =>
  node.kind === "logical" && node.operator === "and"
    ? [...conjuncts(node.left), ...conjuncts(node.right)]
    : [node];

/** The sources of the enclosing block that `expression` reads, its subqueries included. */
function qualifiersOf(expression: Expression): Set<string> {
  const found = new Set<string>();
  const visit = (node: Expression): void => {
    if (node.kind === "column") {
      found.add(columnExprParts(node)?.qualifier ?? "");
      return;
    }
    if (node.kind === "subquery" || node.kind === "exists") {
      for (const ref of outsideReferences(node.block)) found.add(partsOf(ref).qualifier ?? "");
      return;
    }
    childExpressions(node).forEach(visit);
  };
  visit(expression);
  return found;
}

/** Moves the correlated subqueries in the ON of LEFT JOINs to the side they read. */
export function placeOuterJoinConditions(
  block: CompiledQuery,
  /** Every column of a source, for a wrapper that keeps them all. */
  columnsOf: (source: TableSource) => CompiledQuery["select"],
): void {
  const sources: TableSource[] = [block.base, ...block.joins];
  const placed = new Map<TableSource, { rows: Expression[]; values: CompiledQuery["select"] }>();
  const placeAt = (source: TableSource) => {
    const at = placed.get(source) ?? { rows: [], values: [] };
    placed.set(source, at);
    return at;
  };
  block.joins.forEach((join, index) => {
    if (!holdsSubquery(join) || join.on === undefined) return;
    /** The one source `node` reads, if a value over its rows can stand for `node` in this ON. */
    const sideOf = (node: Expression): TableSource | undefined => {
      const read = [...qualifiersOf(node)];
      // A test that reads no row at all is computed beside the joined rows.
      const position =
        read.length === 0 ? index + 1 : sources.findIndex((source) => source.alias === read[0]);
      const source = sources[position];
      const usable =
        read.length < 2 &&
        source?.lateral !== true &&
        join.full !== true &&
        (position === index + 1 || isPreserved(block, position));
      return usable ? source : undefined;
    };
    const asColumn = (node: Expression): Expression => {
      if (!readsGroups(node)) return node;
      const holds =
        node.kind === "subquery" ||
        node.kind === "exists" ||
        (node.kind === "condition" &&
          node.right.kind === "subquery" &&
          (node.operator === "IN" ||
            node.operator === "NOT IN" ||
            parseQuantified(node.operator) !== undefined));
      if (!holds) return mapChildExpressions(node, asColumn);
      const source = sideOf(node);
      if (source === undefined)
        throw new TypeError(
          "A correlated subquery in the ON of an outer join can read one of its sources only (not supported)",
        );
      const { values } = placeAt(source);
      const name = mint("join value", index, values.length);
      values.push({ expression: node, alias: name });
      return column(source.alias, name);
    };
    const kept: Expression[] = [];
    for (const condition of conjuncts(join.on)) {
      if (readsGroups(condition) && sideOf(condition) === join) placeAt(join).rows.push(condition);
      else kept.push(asColumn(condition));
    }
    join.on = allOf(kept) ?? { kind: "literal", value: true };
  });
  for (const [source, { rows, values }] of placed)
    wrap(source, [...columnsOf(source), ...values], rows);
}

/**
 * Whether the ON of a LEFT JOIN holds a subquery that `placeOuterJoinConditions` moves. An
 * equality the parser keeps as the join's key becomes part of ON first.
 */
export function holdsSubquery(join: JoinPlan): boolean {
  if (join.kind !== "left" || takesRow(join)) return false;
  if (readsGroups(join.left) || readsGroups(join.right)) {
    const none = (): Expression => ({ kind: "literal", value: null });
    const key: Expression = {
      kind: "condition",
      operator: "=",
      left: join.left,
      right: join.right,
    };
    join.left = none();
    join.right = none();
    join.on = allOf(join.on === undefined ? [key] : [key, join.on]) ?? key;
  }
  return join.on !== undefined && readsGroups(join.on);
}

/** The document of a JSON function in FROM is no condition, and stays with its join. */
const takesRow = (join: JoinPlan): boolean => takeRowsDocument(join.on).document !== undefined;

const allOf = (nodes: readonly Expression[]): Expression | undefined =>
  nodes.reduce<Expression | undefined>(
    (left, right) =>
      left === undefined ? right : { kind: "logical", operator: "and", left, right },
    undefined,
  );

/** Whether every row of the source at `position` is a row of its own, never one of NULLs. */
function isPreserved(block: CompiledQuery, position: number): boolean {
  if (block.joins.some((join) => join.full === true)) return false;
  return position === 0 || block.joins[position - 1]?.kind === "inner";
}

const SOURCE_FIELDS = [
  "noFrom",
  "workTable",
  "workColumns",
  "derived",
  "union",
  "recursive",
  "windowed",
  "columnAliases",
] as const satisfies ReadonlyArray<keyof TableSource>;

/** Makes `source` a derived table over itself, under the same alias. */
function wrap(
  source: TableSource,
  select: CompiledQuery["select"],
  rows: readonly Expression[],
): void {
  const { table, alias } = source;
  const inner: TableSource = { table, alias };
  if (hasExplicitSourceAlias(source)) markExplicitSourceAlias(inner);
  for (const field of SOURCE_FIELDS) {
    if (source[field] === undefined) continue;
    Object.assign(inner, { [field]: source[field] });
    Reflect.deleteProperty(source, field);
  }
  source.table = alias;
  source.derived = {
    sql: "(outer join side)",
    base: inner,
    joins: [],
    select,
    predicates: rows.map((left) => ({
      left,
      operator: "IS TRUE",
      right: { kind: "literal", value: true },
    })),
    groupBy: [],
    having: [],
    orderBy: [],
  };
}
