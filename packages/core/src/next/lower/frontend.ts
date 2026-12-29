import { isMinted, mint, NUL } from "../../engine/minted-names.js";
import {
  entryName,
  identifierSource,
  referenceParts,
  rememberIdentifierSource,
} from "../../engine/identifier-sources.js";
import { bindViewSources, viewSources } from "./view-sources.js";
import { rememberRowField, rowFieldSource } from "../../engine/json-call-sources.js";
import { PlanningError } from "./errors.js";
import { catalogDrop } from "../../engine/catalog-ddl-sources.js";
import type { NativeStatement } from "./statements.js";
/**
 * The front end's passes (lower/lowerer.ts steps 1–3), with each catalog fact read from access/'s
 * `CatalogView`.
 *
 * No pass types a constant (lowering does, by context) or substitutes the statement clock or WITH
 * TIES: the IR has `clockSlot` and `sort.withTies`.
 */
import { expandedRowLock, strongestRowLock } from "../../engine/row-locking.js";
import type { CatalogView } from "../access/catalog.js";
import type { PhysicalType } from "../types.js";
import { columnSpellings, compatiblePartitionKeys, type ColumnTypes } from "./column-spelling.js";
import { outsideColumns } from "../../engine/subquery-places.js";
import {
  bindNativePendingSelectShapes,
  childExpressions,
  forEachNestedBlock,
  compileQuery,
  compileStatement,
  cteScopesParsed,
  decorrelatedOriginOf,
  discardedExistsOf,
  emptySelectShell,
  expandNaturalJoins,
  expandRowReferences,
  completeColumnLists,
  expandSourceColumnAliases,
  expandViewSources,
  expandRowLockCteViews,
  columnsIn,
  extendGroupByWithKeyDependents,
  foldIdentifierCase,
  isAnonymousExpressionItem,
  isResolvedOrderTarget,
  mergeJoinColumns,
  type MergedJoinType,
  orderVisibleOriginalAlias,
  blockHasSubqueries,
  planningWorkStats,
  prepareColumnarShape,
  renamedOrderTargetsOf,
  replaceDiscardedExists,
  sharedCtesParsed,
  syntheticProbeBlockKind,
  transparentProjectionSource,
} from "../../engine/query.js";
import { groupFloatKeysAsFloats } from "../../engine/float-keys.js";
import { bindCteScopes, separateAliases } from "../../engine/alias-scopes.js";
import { rejectRepeatedColumnReferences } from "../../engine/repeated-columns.js";
import {
  blockReferencesOutside,
  optimizeDerivedAfterBinding,
  optimizePlan,
  qualifyCorrelatedReferences,
  validateRecordedJoinScopes,
} from "../../engine/optimizer.js";
import type { CompiledQuery, Expression, SharedCte } from "../../plan/model.js";

/** The catalog facts the passes read, derived once per (catalog version) and cached. */
export interface FrontEndCatalog {
  readonly columns: ReadonlyMap<string, readonly string[]>;
  readonly columnTypes: ReadonlyMap<string, ReadonlyMap<string, MergedJoinType>>;
  readonly physicalTypes: ColumnTypes;
  readonly keys: ReadonlyMap<string, readonly string[]>;
  readonly views: ReadonlyMap<string, string>;
}

function physicalToMergedJoinType(type: PhysicalType): MergedJoinType | undefined {
  switch (type.kind) {
    case "int32":
      return { tag: type.bits === 16 ? "int2" : "int4" };
    case "int64":
      return { tag: "int8" };
    case "decimal":
      return type.precision !== null || type.scale !== null
        ? {
            tag: "numeric",
            typmod: `${String(type.precision ?? "")}:${String(type.scale ?? "")}`,
          }
        : { tag: "numeric" };
    case "float32":
      return { tag: "float4" };
    case "float64":
      return { tag: "float8" };
    case "date":
      return { tag: "date" };
    case "timestamp":
      return { tag: type.zoned ? "timestamptz" : "timestamp" };
    case "text":
      return { tag: "text" };
    default:
      return undefined;
  }
}

const facts = new WeakMap<CatalogView, FrontEndCatalog>();

/** What the passes ask of the CTEs a statement computes once (lower/shared-ctes.ts). */
export interface StatementCtes {
  /** Makes the columns of a CTE known, by its name. */
  declare(cte: SharedCte): void;
  columns(name: string): ReadonlyArray<{ name: string; type: PhysicalType }> | undefined;
}

/** `base`, and the entries `extra` finds for the names that `base` lacks. */
class Extended<V> implements ReadonlyMap<string, V> {
  constructor(
    readonly base: ReadonlyMap<string, V>,
    readonly extra: (name: string) => V | undefined,
  ) {}
  get size(): number {
    // Passes skip work for a catalog that is empty.
    return this.base.size + 1;
  }
  get(name: string): V | undefined {
    return this.base.get(name) ?? this.extra(name);
  }
  has(name: string): boolean {
    return this.get(name) !== undefined;
  }
  forEach(visit: (value: V, key: string, map: ReadonlyMap<string, V>) => void): void {
    this.base.forEach((value, key) => {
      visit(value, key, this);
    });
  }
  entries() {
    return this.base.entries();
  }
  keys() {
    return this.base.keys();
  }
  values() {
    return this.base.values();
  }
  [Symbol.iterator]() {
    return this.base.entries();
  }
}

/** The facts of the catalog and of the CTEs the statement computes once. */
export function statementCatalog(
  catalog: CatalogView,
  ctes: StatementCtes | undefined,
): FrontEndCatalog {
  const front = frontEndCatalog(catalog);
  if (ctes === undefined || !sharedCtesParsed()) return front;
  return {
    ...front,
    columns: new Extended(front.columns, (name) =>
      isMinted(name) ? ctes.columns(name)?.map((column) => column.name) : undefined,
    ),
    columnTypes: new Extended(front.columnTypes, (name) => {
      const columns = isMinted(name) ? ctes.columns(name) : undefined;
      return (
        columns &&
        new Map(
          columns.flatMap((column) => {
            const tag = physicalToMergedJoinType(column.type);
            return tag === undefined ? [] : [[column.name, tag] as const];
          }),
        )
      );
    }),
  };
}

/** Declares the CTEs that `root` refers to, in its expressions and in what they replaced too. */
function declareCtes(root: CompiledQuery, ctes: StatementCtes | undefined): void {
  if (ctes === undefined || !sharedCtesParsed()) return;
  const seen = new Set<object>();
  const visitExpression = (node: Expression): void => {
    const origin = decorrelatedOriginOf(node);
    if (origin !== undefined && !seen.has(origin)) {
      seen.add(origin);
      visitExpression(origin);
    }
    if (node.kind === "subquery" || node.kind === "exists") visitBlock(node.block);
    else for (const child of childExpressions(node)) visitExpression(child);
  };
  const visitBlock = (block: CompiledQuery): void => {
    if (seen.has(block)) return;
    seen.add(block);
    for (const source of [block.base, ...block.joins])
      if (source.cte !== undefined) ctes.declare(source.cte);
    for (const { expression } of block.select) visitExpression(expression);
    for (const condition of [...block.predicates, ...block.having, ...block.joins]) {
      visitExpression(condition.left);
      visitExpression(condition.right);
    }
    for (const join of block.joins) if (join.on !== undefined) visitExpression(join.on);
    for (const group of block.groupBy) visitExpression(group);
    for (const { expression } of block.orderBy) visitExpression(expression);
    forEachNestedBlock(block, visitBlock);
    for (const discarded of discardedExistsOf(block)) visitBlock(discarded);
  };
  visitBlock(root);
}

export function frontEndCatalog(catalog: CatalogView): FrontEndCatalog {
  let cached = facts.get(catalog);
  if (cached !== undefined) return cached;
  const columns = new Map<string, readonly string[]>();
  const columnTypes = new Map<string, ReadonlyMap<string, MergedJoinType>>();
  const physicalTypes = new Map<string, ReadonlyMap<string, PhysicalType>>();
  const setTypes = (
    name: string,
    entries: ReadonlyArray<{ readonly name: string; readonly type: PhysicalType }>,
  ): void => {
    const types = new Map<string, MergedJoinType>();
    for (const column of entries) {
      const tag = physicalToMergedJoinType(column.type);
      if (tag !== undefined) types.set(column.name, tag);
    }
    columnTypes.set(name, types);
    physicalTypes.set(name, new Map(entries.map((column) => [column.name, column.type])));
  };
  const keys = new Map<string, readonly string[]>();
  for (const table of [...catalog.tables, ...viewSources(catalog).tables.values()]) {
    columns.set(
      table.name,
      table.columns.map((column) => column.name),
    );
    setTypes(table.name, table.columns);
    const primary = table.indexes.find((index) => index.id === table.primaryKey);
    if (primary !== undefined)
      keys.set(
        table.name,
        primary.columnIds.map((id) => table.columns.find((column) => column.id === id)?.name ?? ""),
      );
  }
  const views = new Map(catalog.views.map((view) => [view.name, view.bodySql]));
  for (const view of catalog.views)
    if (view.outputs !== undefined) {
      columns.set(
        view.name,
        view.outputs.map((column) => column.name),
      );
      setTypes(view.name, view.outputs);
    }
  for (const [name, binding] of viewSources(catalog).views) {
    views.set(name, binding.view.bodySql);
    const outs = binding.view.outputs?.slice(0, binding.count) ?? [];
    columns.set(
      name,
      outs.map((c) => c.name),
    );
    setTypes(name, outs);
  }
  cached = { columns, columnTypes, physicalTypes, keys, views };
  facts.set(catalog, cached);
  return cached;
}

/** Parses one statement with declared widths. */
export function parseStatement(text: string): NativeStatement {
  const parsed = compileStatement(text);
  const drop = catalogDrop(parsed);
  return parsed.kind === "drop-table" && drop
    ? {
        kind: drop === "type" ? "drop-type" : "drop-sequence",
        name: parsed.table,
        ...(parsed.ifExists ? { ifExists: true } : {}),
      }
    : parsed;
}

/** Text that plainly starts a query: `compileStatement` would compile it with `compileQuery`. */
const QUERY_START = /^\s*(?:\(|(?:SELECT|WITH|VALUES|TABLE)\b)/iu;

/**
 * Parses one statement; a query is compiled once (`compileStatement` compiles a SELECT and
 * keeps only its text, which would double the parse on the plan-cache miss path).
 */
export function parseAny(
  text: string,
): { readonly query: CompiledQuery } | { readonly statement: NativeStatement } {
  return QUERY_START.test(text) ? { query: parseQuery(text) } : { statement: parseStatement(text) };
}

/** Parses a SELECT with declared widths. */
export function parseQuery(text: string, options?: { readonly nested?: boolean }): CompiledQuery {
  if (options?.nested === true) {
    const parsed = compileQuery(text, { optimize: false });
    if (parsed.preserveUnoptimizedShape === true) {
      delete parsed.preserveUnoptimizedShape;
      return parsed;
    }
    return optimizePlan(parsed, { nested: true, owned: true });
  }
  return compileQuery(text);
}

const preparedQueries = new WeakSet<CompiledQuery>();
const lazyOriginPreparers = new WeakMap<Expression, () => Expression>();
const preparedOriginCache = new WeakMap<Expression, Expression>();

/** Prepares a decorrelated subquery origin lazily on first ORDER BY / GROUP BY equivalence check. */
export function prepareDecorrelatedOrigin(origin: Expression): Expression {
  const cached = preparedOriginCache.get(origin);
  if (cached !== undefined) return cached;
  const prepare = lazyOriginPreparers.get(origin);
  if (prepare === undefined) return origin;
  const prepared = prepare();
  preparedOriginCache.set(origin, prepared);
  return prepared;
}

/** Whether `block` has already passed through `prepareQuery` (including as a nested subquery). */
export function isPreparedQuery(block: CompiledQuery): boolean {
  return preparedQueries.has(block);
}

function markPreparedQuery(root: CompiledQuery): void {
  if (preparedQueries.has(root)) return;
  preparedQueries.add(root);
  forEachNestedBlock(root, markPreparedQuery);
  for (const discarded of discardedExistsOf(root)) markPreparedQuery(discarded);
  const visitExpr = (node: Expression): void => {
    if (node.kind === "subquery" || node.kind === "exists") {
      markPreparedQuery(node.block);
      return;
    }
    for (const child of childExpressions(node)) visitExpr(child);
  };
  for (const item of root.select) visitExpr(item.expression);
  for (const p of root.predicates) {
    visitExpr(p.left);
    visitExpr(p.right);
  }
  for (const join of root.joins) {
    visitExpr(join.left);
    visitExpr(join.right);
    if (join.on !== undefined) visitExpr(join.on);
  }
  for (const g of root.groupBy) visitExpr(g);
  for (const p of root.having) {
    visitExpr(p.left);
    visitExpr(p.right);
  }
  for (const o of root.orderBy) visitExpr(o.expression);
}

/**
 * Runs the catalog and shape passes over a parsed query. The shape passes repeat the wildcard
 * binding, which is then a no-op.
 */
export function prepareQuery(
  parsed: CompiledQuery,
  catalog: CatalogView,
  options?: PrepareOptions,
): CompiledQuery {
  return prepareTypedQuery(parsed, catalog, options);
}

interface PrepareOptions {
  readonly nested?: boolean;
  readonly ctes?: StatementCtes | undefined;
  readonly owned?: boolean;
}

/** What the queries around a nested block have names for. */
export interface OuterNames {
  column(reference: string): unknown;
  knowsQualifier?(qualifier: string): boolean;
}

/** Whether a query around a block has `reference`: a column, or a source with that name before one. */
type Named = (reference: string) => boolean;

function namedBy(outer: OuterNames | undefined): Named {
  return (reference) => {
    if (outer === undefined) return false;
    const separator = reference.indexOf(".");
    if (separator !== -1) return outer.knowsQualifier?.(reference.slice(0, separator)) === true;
    try {
      return outer.column(reference) !== undefined;
    } catch {
      // Two of its sources have the column, or it is one that no subquery may read here.
      return true;
    }
  };
}

/**
 * Prepares an unprepared nested subquery block (such as DML `VALUES`, `RETURNING`, or `MERGE`
 * action subqueries) without rejecting outer correlated references, then marks it prepared.
 */
export function prepareNestedQuery(
  parsed: CompiledQuery,
  catalog: CatalogView,
  ctes?: StatementCtes,
  outer?: OuterNames,
): CompiledQuery {
  declareCtes(parsed, ctes);
  const front = statementCatalog(catalog, ctes);
  const columnsOf = (name: string): readonly string[] | undefined => front.columns.get(name);
  const viewBody = createViewBodyResolver(catalog, front, columnsOf, ctes);
  const prepared = prepareNestedBlock(parsed, front, columnsOf, viewBody, namedBy(outer));
  markPreparedQuery(prepared);
  return prepared;
}

/** The entries of the queries around a block: those of the nearest, then what is around it. */
interface OuterEntries {
  readonly entries: ReadonlyArray<CompiledQuery["base"]>;
  readonly outer: OuterEntries | null;
}

/** The nearest outer entry that `matches`. */
function nearestEntry(
  outer: OuterEntries | null,
  matches: (entry: CompiledQuery["base"]) => boolean,
): CompiledQuery["base"] | undefined {
  for (let at = outer; at !== null; at = at.outer) {
    const entry = at.entries.find(matches);
    if (entry !== undefined) return entry;
  }
  return undefined;
}

/** Bind quoted names by their original parts before string-based qualification. */
function bindQuotedIdentifiers(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
  outer: OuterEntries | null = null,
  allowUnresolvedOuter = false,
): void {
  const bindSource = (src: typeof plan.base, inheritedOuter: OuterEntries | null): void => {
    if (src.derived !== undefined)
      bindQuotedIdentifiers(src.derived, columnsOf, inheritedOuter, allowUnresolvedOuter);
    if (src.union !== undefined) {
      for (const member of src.union.blocks)
        bindQuotedIdentifiers(member, columnsOf, inheritedOuter, allowUnresolvedOuter);
    }
    if (src.windowed !== undefined) {
      bindQuotedIdentifiers(src.windowed.block, columnsOf, inheritedOuter, allowUnresolvedOuter);
    }
    if (src.recursive !== undefined) {
      bindQuotedIdentifiers(src.recursive.base, columnsOf, inheritedOuter, allowUnresolvedOuter);
      bindQuotedIdentifiers(src.recursive.step, columnsOf, inheritedOuter, allowUnresolvedOuter);
    }
  };
  bindSource(plan.base, outer);
  for (let i = 0; i < plan.joins.length; i++) {
    const join = plan.joins[i];
    if (join === undefined) continue;
    const inherited =
      join.lateral === true ? { entries: [plan.base, ...plan.joins.slice(0, i)], outer } : outer;
    bindSource(join, inherited);
  }
  const sources = [plan.base, ...plan.joins];
  const cachedNames = new Map<typeof plan.base, readonly string[] | undefined>();
  const names = (source: typeof plan.base): readonly string[] | undefined => {
    if (cachedNames.has(source)) return cachedNames.get(source);
    let result: readonly string[] | undefined;
    if (source.columnAliases !== undefined) result = source.columnAliases;
    else if (source.derived !== undefined) result = blockOutputColumns(source.derived, columnsOf);
    else if (source.cte !== undefined) result = blockOutputColumns(source.cte.body, columnsOf);
    else if (source.union !== undefined) {
      const first = source.union.blocks[0];
      result = first === undefined ? undefined : blockOutputColumns(first, columnsOf);
    } else if (source.windowed !== undefined) {
      const innerCols = blockOutputColumns(source.windowed.block, columnsOf);
      result =
        innerCols === undefined
          ? undefined
          : [...innerCols, ...source.windowed.windows.map((spec) => spec.alias)];
    } else if (source.recursive !== undefined) result = undefined;
    else if (source.workTable === true) result = source.workColumns;
    else if (source.noFrom === true) result = [];
    else result = columnsOf(source.table);
    cachedNames.set(source, result);
    return result;
  };
  const ordinalsBySource = new Map<typeof plan.base, Map<string, number[]> | null>();
  const emptyOrdinals: readonly number[] = [];
  const findOrdinals = (source: typeof plan.base, target: string): readonly number[] => {
    let index = ordinalsBySource.get(source);
    if (index === undefined) {
      const columns = names(source);
      if (columns === undefined) {
        ordinalsBySource.set(source, null);
        return emptyOrdinals;
      }
      index = new Map();
      for (let ordinal = 0; ordinal < columns.length; ordinal++) {
        const col = columns[ordinal];
        if (col === undefined) continue;
        const sep = col.indexOf(NUL);
        const colName = sep > 0 ? col.slice(0, sep) : col;
        const list = index.get(colName);
        if (list === undefined) index.set(colName, [ordinal]);
        else list.push(ordinal);
      }
      ordinalsBySource.set(source, index);
    }
    return index === null ? emptyOrdinals : (index.get(target) ?? emptyOrdinals);
  };
  const byExactAlias = new Map<string, Array<typeof plan.base>>();
  const byLowerAlias = new Map<string, Array<typeof plan.base>>();
  if (sources.length > 2) {
    for (const entry of sources) {
      const exact = byExactAlias.get(entry.alias);
      if (exact === undefined) byExactAlias.set(entry.alias, [entry]);
      else exact.push(entry);
      const lower = entry.alias.toLowerCase();
      if (lower !== entry.alias) {
        const list = byLowerAlias.get(lower);
        if (list === undefined) byLowerAlias.set(lower, [entry]);
        else list.push(entry);
      }
    }
  }
  const outputAliases = new Set<string>();
  for (const item of plan.select) {
    if (isAnonymousExpressionItem(item)) continue;
    const orig = orderVisibleOriginalAlias(item);
    if (orig !== undefined) {
      outputAliases.add(orig);
      continue;
    }
    const sep = item.alias.indexOf(NUL);
    outputAliases.add(sep > 0 ? item.alias.slice(0, sep) : item.alias);
  }
  /** The columns of the select list's `*` and `t.*`. */
  let stars: readonly string[] | undefined;
  const starOutputs = (): readonly string[] =>
    (stars ??= plan.select.some((item) => item.expression.kind === "wildcard")
      ? (blockOutputColumns(plan, columnsOf) ?? [])
      : []);
  const visit = (
    expression: Expression,
    aliasMode: "none" | "fallback" | "prefer" = "none",
  ): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      bindQuotedIdentifiers(
        expression.block,
        columnsOf,
        { entries: sources, outer },
        allowUnresolvedOuter,
      );
      return;
    }
    const source = identifierSource(expression);
    if (expression.kind === "column" && source !== undefined) {
      if (
        rowFieldSource(expression) !== undefined ||
        isResolvedOrderTarget(expression) ||
        renamedOrderTargetsOf(expression) !== undefined
      ) {
        return;
      }
      const name = source.parts.at(-1) ?? "";
      if (
        aliasMode === "prefer" &&
        source.parts.length === 1 &&
        (outputAliases.has(name) || starOutputs().includes(name))
      ) {
        return;
      }
      const matchAlias = (entry: typeof plan.base): boolean =>
        entry.alias === source.parts[0] ||
        (!source.quoted[0] && entry.alias === source.parts[0]?.toLowerCase());
      let candidates: ReadonlyArray<typeof plan.base>;
      if (source.parts.length === 1) {
        candidates = sources;
      } else if (sources.length > 2) {
        const qual = source.parts[0] ?? "";
        const exact = byExactAlias.get(qual);
        if (source.quoted[0]) {
          candidates = exact ?? [];
        } else {
          const lower = qual.toLowerCase();
          const loweredExact = lower === qual ? undefined : byExactAlias.get(lower);
          const loweredAlias = byLowerAlias.get(lower);
          if (exact === undefined && loweredExact === undefined && loweredAlias === undefined) {
            candidates = [];
          } else if (loweredExact === undefined && loweredAlias === undefined) {
            candidates = exact ?? [];
          } else {
            candidates = sources.filter(matchAlias);
          }
        }
      } else {
        candidates = sources.filter(matchAlias);
      }
      if (candidates.length === 0) {
        if (source.parts.length >= 2) {
          // The nearest query with an entry of that name hides the ones around it.
          const entry = nearestEntry(outer, matchAlias);
          if (entry !== undefined) {
            const columns = names(entry);
            const found = findOrdinals(entry, name).length;
            if (found > 1)
              throw new PlanningError(`column reference "${name}" is ambiguous`, "42702");
            if (found === 1) expression.reference = `${entry.alias}.${name}`;
            else if (columns !== undefined)
              throw new PlanningError(`column "${name}" does not exist`, "42703");
            return;
          }
        }
        if (allowUnresolvedOuter) return;
        throw new PlanningError(
          `missing FROM-clause entry for table "${source.parts[0] ?? ""}"`,
          "42P01",
        );
      }
      const matches: Array<{ readonly entry: typeof plan.base; readonly ordinal: number }> = [];
      for (const entry of candidates) {
        for (const ordinal of findOrdinals(entry, name)) {
          matches.push({ entry, ordinal });
        }
      }
      if (matches.length > 1) {
        if (
          source.parts.length === 1 &&
          plan.joins.some((j) => j.using?.includes(name) === true || j.natural === true)
        ) {
          return;
        }
        throw new PlanningError(`column reference "${name}" is ambiguous`, "42702");
      }
      const hasMergedWildcardSource = (src: CompiledQuery["base"]): boolean => {
        if (src.derived === undefined) return false;
        const block = src.derived;
        const hasUnqualifiedStar = block.select.some(
          (item) => item.expression.kind === "wildcard" && item.expression.table === undefined,
        );
        if (!hasUnqualifiedStar) return false;
        if (block.joins.some((j) => j.using !== undefined || j.natural === true)) return true;
        return [block.base, ...block.joins].some(hasMergedWildcardSource);
      };
      // The column of an outer query, which comes before a row of this one's sources.
      const outerColumn = (): boolean =>
        source.parts.length === 1 &&
        nearestEntry(outer, (entry) => findOrdinals(entry, name).length > 0) !== undefined;
      const match = matches[0];
      if (match !== undefined) {
        if (!hasMergedWildcardSource(match.entry) || name.includes(".")) {
          rememberRowField(expression, match.entry.alias, match.ordinal);
        }
        expression.reference = `${match.entry.alias}.${name}`;
      } else if (
        source.parts.length === 1 &&
        !(aliasMode === "fallback" && outputAliases.has(name)) &&
        sources.some((entry) => entry.alias === entryName(name)) &&
        !outerColumn()
      ) {
        // No column has the name but a source does: the whole row, which `expandRowReferences`
        // expands next, as it does for the unquoted spelling.
        expression.reference = entryName(name);
        return;
      } else if (
        !(allowUnresolvedOuter && source.parts.length === 1) &&
        !(aliasMode === "fallback" && source.parts.length === 1 && outputAliases.has(name)) &&
        !outerColumn() &&
        candidates.every((entry) => names(entry) !== undefined)
      )
        throw new PlanningError(`column "${name}" does not exist`, "42703");
    }
    childExpressions(expression).forEach((child) => visit(child, "none"));
  };
  for (const item of plan.select) visit(item.expression, "none");
  for (const predicate of plan.predicates) {
    visit(predicate.left, "none");
    visit(predicate.right, "none");
  }
  for (const join of plan.joins) {
    if (join.on !== undefined) visit(join.on, "none");
  }
  for (const group of plan.groupBy) visit(group, "fallback");
  for (const predicate of plan.having) {
    visit(predicate.left, "none");
    visit(predicate.right, "none");
  }
  for (const order of plan.orderBy) visit(order.expression, "prefer");
}

/** Whether `root` refers to a CTE computed once. */
function holdsSharedCte(root: CompiledQuery): boolean {
  let found = false;
  declareCtes(root, {
    declare: () => (found = true),
    columns: () => undefined,
  });
  return found;
}

function createViewBodyResolver(
  catalog: CatalogView,
  front: FrontEndCatalog,
  columnsOf: (name: string) => readonly string[] | undefined,
  ctes: StatementCtes | undefined,
): (name: string) => CompiledQuery | undefined {
  const bodies = new Map<string, CompiledQuery>();
  return (name: string): CompiledQuery | undefined => {
    const sql = front.views.get(name);
    if (sql === undefined) return undefined;
    let body = bodies.get(name);
    if (body === undefined) {
      const projection = viewSources(catalog).views.get(name);
      const view = projection?.view ?? catalog.views.find((v) => v.name === name);
      const parsed = parseQuery(sql);
      declareCtes(parsed, ctes);
      body = foldIdentifierCase(parsed, front.columns);
      if (view) bindViewSources(body, view, catalog);
      completeColumnLists(body, columnsOf, blockOutputColumns);
      body = bindCteScopes(body, columnsOf);
      if (projection) {
        // Bind before projecting the historical prefix. Alias lists would make later
        // projection pruning look like a schema-width change to the shared front end.
        body = bindNativePendingSelectShapes(body, columnsOf, undefined, (t, c) =>
          front.columnTypes.get(t)?.get(c),
        );
        const wrapper = emptySelectShell();
        const alias = mint("view source");
        wrapper.base = {
          table: mint("bound view"),
          alias,
          derived: body,
        };
        wrapper.select = (projection.view.outputs ?? []).slice(0, projection.count).map((c, i) => {
          const expression = { kind: "column" as const, reference: `${alias}.${c.name}` };
          rememberIdentifierSource(expression, [alias, c.name], [true, true]);
          rememberRowField(expression, alias, i);
          return { expression, alias: c.name };
        });
        body = wrapper;
      }
      // Each use of a view computes the view's own volatile CTEs: parsed again, they are others.
      if (!holdsSharedCte(body)) bodies.set(name, body);
    }
    return body;
  };
}

function prepareTypedQuery(
  parsed: CompiledQuery,
  catalog: CatalogView,
  options?: PrepareOptions,
): CompiledQuery {
  const ctes = options?.ctes;
  declareCtes(parsed, ctes);
  let front = statementCatalog(catalog, ctes);
  let columnsOf = (name: string): readonly string[] | undefined => front.columns.get(name);
  let owned = options?.owned === true;
  completeColumnLists(parsed, columnsOf, blockOutputColumns);
  const afterCte = bindCteScopes(parsed, columnsOf);
  if (afterCte !== parsed) owned = true;
  parsed = afterCte;
  assertNoUnnamedParameterizedLateral(parsed, columnsOf);
  bindQuotedIdentifiers(parsed, columnsOf);
  let plan = foldIdentifierCase(parsed, front.columns);
  if (plan !== parsed) owned = true;
  const afterRow1 = expandRowReferences(plan, columnsOf);
  if (afterRow1 !== plan) owned = true;
  plan = afterRow1;
  const viewBody = createViewBodyResolver(catalog, front, columnsOf, ctes);
  const lockBodies = new Map<string, CompiledQuery>();
  const lockViewBody = (name: string): CompiledQuery | undefined => {
    const body = viewBody(name);
    if (body !== undefined) lockBodies.set(name, body);
    return body;
  };
  const preExpandPlan = plan;
  const hadWildcards = blockHasWildcard(plan);
  if (front.views.size > 0) {
    const expandedViews = expandViewSources(plan, viewBody);
    if (expandedViews !== plan) owned = true;
    plan = expandedViews;
  }
  if (front.views.size > 0 || plan !== parsed) {
    bindQuotedIdentifiers(plan, columnsOf);
  }
  rejectRepeatedColumnReferences(plan, columnsOf);
  validateRecordedJoinScopes(plan, front.columns, true);
  // Compute row-locking intent only from live (non-dead-CASE / non-shadowed-COALESCE) view
  // references; dead expression arms still expand above for binding, but never acquire locks.
  const livePlanLock =
    front.views.size === 0 ? undefined : expandRowLockCteViews(preExpandPlan, lockViewBody);
  const rowLocking = strongestRowLock([
    livePlanLock,
    expandedRowLock(
      parsed,
      lockBodies.values(),
      front.views.size === 0 ? undefined : (body) => expandRowLockCteViews(body, lockViewBody),
    ),
  ]);
  if (rowLocking !== undefined) plan.rowLocking = rowLocking;
  if (front.keys.size > 0) {
    const extended = extendGroupByWithKeyDependents(
      plan,
      (name) => front.keys.get(name),
      columnsOf,
      outsideColumns,
    );
    if (extended !== plan) owned = true;
    plan = extended;
  }
  let typeOf = (tableName: string, columnName: string): MergedJoinType | undefined =>
    front.columnTypes.get(tableName)?.get(columnName);
  const nestedOption = options?.nested === true ? { nested: true as const } : undefined;
  const beforePending = plan;
  const deferOptimizeToSubqueryPass = blockHasSubqueries(plan);
  plan = bindNativePendingSelectShapes(
    plan,
    columnsOf,
    owned || deferOptimizeToSubqueryPass
      ? {
          ...nestedOption,
          ...(owned ? { owned: true } : {}),
          ...(deferOptimizeToSubqueryPass ? { skipOptimize: true } : {}),
        }
      : nestedOption,
    typeOf,
  );
  if (plan !== beforePending) owned = true;
  if (plan !== beforePending || front.views.size > 0) {
    const afterRow2 = expandRowReferences(plan, columnsOf);
    if (afterRow2 !== plan) owned = true;
    plan = afterRow2;
  }
  plan = mergeJoinColumns(plan, columnsOf, typeOf);
  plan = expandSourceColumnAliases(plan, columnsOf);
  plan = expandNaturalJoins(plan, columnsOf);
  const spelling = columnSpellings(front.physicalTypes, typeOf);
  const compatiblePartitionKey = compatiblePartitionKeys(front.physicalTypes, typeOf);
  let ranSubqueryOptimize = false;
  if (blockHasSubqueries(plan)) {
    ranSubqueryOptimize = true;
    const separated = separateAliases(plan, columnsOf);
    if (separated !== plan) owned = true;
    plan = separated;
    // When `owned`, `qualifyCorrelatedReferences` mutates our private plan in place without
    // cloning every block, discarded EXISTS, and decorrelated origin again.
    plan = optimizePlan(qualifyCorrelatedReferences(plan, front.columns, undefined, owned), {
      owned: true,
      resolvedNames: true,
      tableColumns: front.columns,
      spelling,
      compatiblePartitionKey,
      ...nestedOption,
    });
    owned = true;
    if (ctes !== undefined && sharedCtesParsed()) {
      declareCtes(plan, ctes);
      front = statementCatalog(catalog, ctes);
      columnsOf = (name: string): readonly string[] | undefined => front.columns.get(name);
      typeOf = (tableName: string, columnName: string): MergedJoinType | undefined =>
        front.columnTypes.get(tableName)?.get(columnName);
    }
  }
  groupFloatKeysAsFloats(plan, spelling);
  checkHavingNames(plan, columnsOf);
  plan = prepareColumnarShape(plan, columnsOf, typeOf, {
    owned,
    skipPreBound: !ranSubqueryOptimize,
  });
  if (front.views.size > 0 || hadWildcards) {
    optimizeDerivedAfterBinding(plan);
  }
  prepareDecorrelatedOrigins(plan, front, columnsOf, viewBody);
  markPreparedQuery(plan);
  return plan;
}

function blockHasWildcard(root: CompiledQuery): boolean {
  let found = false;
  const visitExpr = (node: Expression): void => {
    if (found) return;
    if (node.kind === "wildcard") {
      found = true;
      return;
    }
    if (node.kind === "subquery" || node.kind === "exists") {
      visitBlock(node.block);
      return;
    }
    for (const child of childExpressions(node)) visitExpr(child);
  };
  const visitBlock = (cur: CompiledQuery): void => {
    if (found) return;
    for (const item of cur.select) visitExpr(item.expression);
    for (const p of cur.predicates) {
      visitExpr(p.left);
      visitExpr(p.right);
    }
    for (const join of cur.joins) {
      if (join.on !== undefined) visitExpr(join.on);
    }
    for (const g of cur.groupBy) visitExpr(g);
    for (const p of cur.having) {
      visitExpr(p.left);
      visitExpr(p.right);
    }
    for (const o of cur.orderBy) visitExpr(o.expression);
    forEachNestedBlock(cur, visitBlock);
  };
  visitBlock(root);
  return found;
}

/** Whether a source of `block`, or of a query inside its FROM, reads the sources to its left. */
function blockHasLateral(block: CompiledQuery): boolean {
  if (block.joins.some((join) => join.lateral === true)) return true;
  let found = false;
  forEachNestedBlock(block, (nested) => {
    found ||= blockHasLateral(nested);
  });
  return found;
}

/**
 * `block` with its LATERAL sources rewritten as joins, or as it is where the rewrite refuses it:
 * it may be the origin of a subquery that is rewritten already and never lowered.
 */
function withoutLateral(
  block: CompiledQuery,
  front: FrontEndCatalog,
  columnsOf: (name: string) => readonly string[] | undefined,
  typeOf: (table: string, column: string) => MergedJoinType | undefined,
  named: Named,
): CompiledQuery {
  try {
    const separate = separateAliases(block, columnsOf);
    return optimizePlan(qualifyCorrelatedReferences(separate, front.columns, named), {
      resolvedNames: true,
      tableColumns: front.columns,
      spelling: columnSpellings(front.physicalTypes, typeOf),
      nested: true,
    });
  } catch (error) {
    if (error instanceof TypeError) return block;
    throw error;
  }
}

function isPlainSingleTableBlock(block: CompiledQuery): boolean {
  return (
    block.joins.length === 0 &&
    block.predicates.length === 0 &&
    block.base.derived === undefined &&
    block.base.union === undefined &&
    block.base.windowed === undefined &&
    block.base.recursive === undefined &&
    block.base.cte === undefined &&
    block.base.columnAliases === undefined &&
    block.groupBy.length === 0 &&
    block.having.length === 0 &&
    block.orderBy.length === 0 &&
    block.pendingSelectShape === undefined &&
    block.pendingOutputAliases === undefined &&
    block.pendingSetOrder !== true &&
    block.distinctWildcard !== true &&
    block.select.every(
      (item) => item.expression.kind === "column" || item.expression.kind === "literal",
    )
  );
}

function prepareNestedBlock(
  origBlock: CompiledQuery,
  front: FrontEndCatalog,
  columnsOf: (name: string) => readonly string[] | undefined,
  viewBody: (name: string) => CompiledQuery | undefined,
  named: Named,
  onPrepared?: (block: CompiledQuery) => void,
): CompiledQuery {
  planningWorkStats.prepareNestedBlockCalls += 1;
  if (front.views.size === 0 && !cteScopesParsed() && isPlainSingleTableBlock(origBlock)) {
    bindQuotedIdentifiers(origBlock, columnsOf, null, true);
    let b = foldIdentifierCase(origBlock, front.columns, named);
    b = expandRowReferences(b, columnsOf, named);
    rejectRepeatedColumnReferences(b, columnsOf);
    if (onPrepared !== undefined) onPrepared(b);
    else prepareDecorrelatedOrigins(b, front, columnsOf, viewBody, named);
    return b;
  }
  completeColumnLists(origBlock, columnsOf, blockOutputColumns);
  origBlock = bindCteScopes(origBlock, columnsOf, named);
  bindQuotedIdentifiers(origBlock, columnsOf, null, true);
  let b = foldIdentifierCase(origBlock, front.columns, named);
  b = expandRowReferences(b, columnsOf, named);
  const expandViewsDeep = (blk: CompiledQuery): CompiledQuery => {
    const expanded = expandViewSources(blk, viewBody);
    const visitSubExpr = (node: Expression): void => {
      if (node.kind === "subquery" || node.kind === "exists") {
        node.block = expandViewsDeep(node.block);
        return;
      }
      for (const child of childExpressions(node)) visitSubExpr(child);
    };
    const visitSubBlock = (cur: CompiledQuery): void => {
      for (const item of cur.select) visitSubExpr(item.expression);
      for (const p of cur.predicates) {
        visitSubExpr(p.left);
        visitSubExpr(p.right);
      }
      for (const join of cur.joins) {
        if (join.on !== undefined) visitSubExpr(join.on);
      }
      for (const g of cur.groupBy) visitSubExpr(g);
      for (const p of cur.having) {
        visitSubExpr(p.left);
        visitSubExpr(p.right);
      }
      for (const o of cur.orderBy) visitSubExpr(o.expression);
      forEachNestedBlock(cur, visitSubBlock);
    };
    visitSubBlock(expanded);
    return expanded;
  };
  if (front.views.size > 0) b = expandViewsDeep(b);
  bindQuotedIdentifiers(b, columnsOf, null, true);
  rejectRepeatedColumnReferences(b, columnsOf);
  if (front.keys.size > 0) {
    b = extendGroupByWithKeyDependents(
      b,
      (name) => front.keys.get(name),
      columnsOf,
      outsideColumns,
    );
  }
  const typeOf = (tableName: string, columnName: string): MergedJoinType | undefined =>
    front.columnTypes.get(tableName)?.get(columnName);
  b = bindNativePendingSelectShapes(b, columnsOf, { nested: true }, typeOf);
  b = expandRowReferences(b, columnsOf, named);
  b = mergeJoinColumns(b, columnsOf, typeOf);
  b = expandSourceColumnAliases(b, columnsOf);
  b = expandNaturalJoins(b, columnsOf);
  // `b` may contain inner subqueries correlated to a grandparent scope that is not visible in
  // `b`'s FROM list, so optimizePlan does not run on it: `from.ts:applySubquery` lowers any
  // remaining correlated subqueries with the full outer scope chain. A LATERAL source has no
  // lowering of its own, so a query with one is rewritten here.
  if (blockHasLateral(b)) b = withoutLateral(b, front, columnsOf, typeOf, named);
  // Wrap `b` as a derived source of a trivial shell so `prepareColumnarShape` runs every
  // shape pass on `b` while skipping `assertTopLevelNamesResolve` on outer correlated columns.
  const shell = emptySelectShell();
  shell.base = { table: mint("bound view"), alias: mint("view source"), derived: b };
  const shaped = prepareColumnarShape(shell, columnsOf, typeOf);
  const result = shaped.base.derived ?? b;
  if (onPrepared !== undefined) onPrepared(result);
  else prepareDecorrelatedOrigins(result, front, columnsOf, viewBody, named);
  return result;
}

/**
 * Discarded EXISTS validation blocks saved at parse time (before `prepareTypedQuery`) are
 * prepared eagerly here so `validateDiscardedExists` checks views, NATURAL/USING joins, and
 * nested subqueries cleanly. Decorrelated subquery AST origins are only needed when
 * `sameOrderExpression` compares ORDER BY / GROUP BY expressions, so they register a lazy
 * preparer invoked on demand by `prepareDecorrelatedOrigin`.
 */
function prepareDecorrelatedOrigins(
  root: CompiledQuery,
  front: FrontEndCatalog,
  columnsOf: (name: string) => readonly string[] | undefined,
  viewBody: (name: string) => CompiledQuery | undefined,
  namedOutside: Named = () => false,
): void {
  const preparedDiscarded = new WeakSet<CompiledQuery>();
  /** The queries around the expression being read, the nearest last. */
  const around: CompiledQuery[] = [];
  const namedIn =
    (enclosing: readonly CompiledQuery[]): Named =>
    (reference) => {
      const separator = reference.indexOf(".");
      return (
        enclosing.some((block) =>
          [block.base, ...block.joins].some((source) =>
            separator === -1
              ? sourceOutputColumns(source, columnsOf)?.includes(reference) === true
              : source.alias === reference.slice(0, separator),
          ),
        ) || namedOutside(reference)
      );
    };
  const named: Named = (reference) => namedIn(around)(reference);
  const prepareBlock = (origBlock: CompiledQuery, scopeNamed: Named): CompiledQuery =>
    prepareNestedBlock(origBlock, front, columnsOf, viewBody, scopeNamed, visitBlock);
  const registerLazyOrigin = (origin: Expression, enclosing: readonly CompiledQuery[]): void => {
    if (lazyOriginPreparers.has(origin) || preparedOriginCache.has(origin)) return;
    const scopeNamed = namedIn(enclosing);
    lazyOriginPreparers.set(origin, () => {
      if (origin.kind === "subquery" || origin.kind === "exists") {
        const preparedBlock = prepareNestedBlock(
          origin.block,
          front,
          columnsOf,
          viewBody,
          scopeNamed,
        );
        markPreparedQuery(preparedBlock);
        return { ...origin, block: preparedBlock };
      }
      if (origin.kind === "condition" && origin.right.kind === "subquery") {
        const leftShell = emptySelectShell();
        leftShell.select = [{ expression: origin.left, alias: "x" }];
        const foldedLeft =
          foldIdentifierCase(leftShell, front.columns, scopeNamed).select[0]?.expression ??
          origin.left;
        const preparedBlock = prepareNestedBlock(
          origin.right.block,
          front,
          columnsOf,
          viewBody,
          scopeNamed,
        );
        markPreparedQuery(preparedBlock);
        const preparedOrigin: Expression = {
          ...origin,
          left: foldedLeft,
          right: { ...origin.right, block: preparedBlock },
        };
        const visitLeft = (node: Expression): void => {
          const nested = decorrelatedOriginOf(node);
          if (nested !== undefined) registerLazyOrigin(nested, enclosing);
          if (node.kind === "subquery" || node.kind === "exists") return;
          for (const child of childExpressions(node)) visitLeft(child);
        };
        visitLeft(preparedOrigin.left);
        return preparedOrigin;
      }
      return origin;
    });
  };
  const visitExpr = (expr: Expression, enclosing: readonly CompiledQuery[]): void => {
    const origin = decorrelatedOriginOf(expr);
    if (origin !== undefined) registerLazyOrigin(origin, enclosing);
    if (expr.kind === "subquery" || expr.kind === "exists") {
      visitBlock(expr.block);
      return;
    }
    for (const child of childExpressions(expr)) visitExpr(child, enclosing);
  };
  const clearDiscardedDeep = (block: CompiledQuery): void => {
    replaceDiscardedExists(block, []);
    forEachNestedBlock(block, clearDiscardedDeep);
  };
  const visitBlock = (block: CompiledQuery): void => {
    // A synthetic correlation-probe block clones sources/joins from an enclosing block whose own
    // `discardedExists` are already validated on that enclosing block; skip duplicate validation.
    if (syntheticProbeBlockKind(block) !== undefined) {
      clearDiscardedDeep(block);
      return;
    }
    around.push(block);
    const discarded = discardedExistsOf(block);
    if (discarded.length > 0 && discarded.some((entry) => !preparedDiscarded.has(entry))) {
      const next = discarded.map((entry) => {
        if (preparedDiscarded.has(entry)) return entry;
        const done = prepareBlock(entry, named);
        preparedDiscarded.add(done);
        return done;
      });
      replaceDiscardedExists(block, next);
    }
    const enclosing = [...around];
    for (const item of block.select) visitExpr(item.expression, enclosing);
    for (const p of block.predicates) {
      visitExpr(p.left, enclosing);
      visitExpr(p.right, enclosing);
    }
    for (const join of block.joins) {
      if (join.on !== undefined) visitExpr(join.on, enclosing);
    }
    for (const g of block.groupBy) visitExpr(g, enclosing);
    for (const p of block.having) {
      visitExpr(p.left, enclosing);
      visitExpr(p.right, enclosing);
    }
    for (const o of block.orderBy) visitExpr(o.expression, enclosing);
    around.pop();
    forEachNestedBlock(block, visitBlock);
  };
  visitBlock(root);
}

function sourceOutputColumns(
  src: CompiledQuery["base"],
  columnsOf: (name: string) => readonly string[] | undefined,
): readonly string[] | undefined {
  if (src.columnAliases !== undefined) return src.columnAliases;
  if (src.noFrom === true) return [];
  if (src.derived !== undefined) return blockOutputColumns(src.derived, columnsOf);
  if (src.union !== undefined) {
    const first = src.union.blocks[0];
    return first === undefined ? undefined : blockOutputColumns(first, columnsOf);
  }
  if (src.windowed !== undefined) return blockOutputColumns(src.windowed.block, columnsOf);
  if (src.recursive !== undefined) return blockOutputColumns(src.recursive.base, columnsOf);
  if (src.workTable === true) return src.workColumns;
  return columnsOf(src.table);
}

/** The names of a query's columns; undefined where one of its sources does not know them yet. */
export function blockOutputColumns(
  block: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): readonly string[] | undefined {
  if (block.pendingOutputAliases !== undefined) {
    const { pendingOutputAliases, ...body } = block;
    const listed = pendingOutputAliases.columns;
    // A list may name only the first columns.
    return [...listed, ...(blockOutputColumns(body, columnsOf) ?? []).slice(listed.length)];
  }
  const cols: string[] = [];
  for (const item of block.select) {
    if (item.expression.kind === "wildcard") {
      const target = item.expression.table;
      if (target === undefined) {
        const baseCols = sourceOutputColumns(block.base, columnsOf);
        if (baseCols === undefined) return undefined;
        let starCols = [...baseCols];
        for (const join of block.joins) {
          const joinCols = sourceOutputColumns(join, columnsOf);
          if (joinCols === undefined) return undefined;
          if (join.using !== undefined) {
            const merged = join.using;
            const mergedSet = new Set(merged);
            starCols = [
              ...merged,
              ...starCols.filter((c) => !mergedSet.has(c)),
              ...joinCols.filter((c) => !mergedSet.has(c)),
            ];
          } else if (join.natural === true) {
            const rightSet = new Set(joinCols);
            const merged: string[] = [];
            const mergedSet = new Set<string>();
            for (const col of starCols) {
              if (rightSet.has(col) && !mergedSet.has(col)) {
                merged.push(col);
                mergedSet.add(col);
              }
            }
            starCols = [
              ...merged,
              ...starCols.filter((c) => !mergedSet.has(c)),
              ...joinCols.filter((c) => !mergedSet.has(c)),
            ];
          } else {
            for (const c of joinCols) starCols.push(c);
          }
        }
        for (const c of starCols) cols.push(c);
      } else {
        const sources = [block.base, ...block.joins].filter((s) => s.alias === target);
        if (sources.length === 0) return undefined;
        for (const s of sources) {
          const sCols = sourceOutputColumns(s, columnsOf);
          if (sCols === undefined) return undefined;
          for (const c of sCols) cols.push(c);
        }
      }
    } else {
      cols.push(item.alias);
    }
  }
  return cols;
}

function lateralMayBeCorrelated(
  derived: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): boolean {
  if (blockReferencesOutside(derived)) return true;
  const inner = transparentProjectionSource(derived, { allowRenames: true })?.inner ?? derived;
  const unqualified: string[] = [];
  const collectUnqualified = (expr: Expression): boolean => {
    if (expr.kind === "column" && !expr.reference.includes(".")) {
      unqualified.push(expr.reference);
      return false;
    }
    if (expr.kind === "subquery" || expr.kind === "exists") {
      return blockReferencesOutside(expr.block);
    }
    return childExpressions(expr).some(collectUnqualified);
  };
  const hasCorrelatedSubquery =
    inner.select.some((item) => collectUnqualified(item.expression)) ||
    inner.predicates.some((p) => collectUnqualified(p.left) || collectUnqualified(p.right)) ||
    inner.joins.some(
      (j) =>
        (j.on !== undefined && collectUnqualified(j.on)) ||
        collectUnqualified(j.left) ||
        collectUnqualified(j.right),
    ) ||
    inner.groupBy.some(collectUnqualified) ||
    inner.having.some((p) => collectUnqualified(p.left) || collectUnqualified(p.right)) ||
    inner.orderBy.some((o) => collectUnqualified(o.expression));
  if (hasCorrelatedSubquery) return true;
  if (unqualified.length === 0) return false;
  const localColumns = new Set<string>(inner.select.map((item) => item.alias));
  for (const src of [inner.base, ...inner.joins]) {
    const cols = sourceOutputColumns(src, columnsOf);
    if (cols === undefined) return true;
    for (const col of cols) localColumns.add(col);
  }
  return unqualified.some((ref) => !localColumns.has(ref));
}

function assertNoUnnamedParameterizedLateral(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): void {
  const visitBlock = (block: CompiledQuery): void => {
    for (const join of block.joins) {
      if (join.lateral !== true || join.derived === undefined) continue;
      if (!lateralMayBeCorrelated(join.derived, columnsOf)) continue;
      const inner =
        transparentProjectionSource(join.derived, { allowRenames: true })?.inner ?? join.derived;
      if (inner.limitParameter === undefined && inner.offsetParameter === undefined) continue;
      if (
        block.select.some(isAnonymousExpressionItem) ||
        join.derived.select.some(isAnonymousExpressionItem) ||
        inner.select.some(isAnonymousExpressionItem)
      ) {
        throw new TypeError(
          "Correlated LATERAL queries with parameterized LIMIT or OFFSET are not supported with unnamed output expressions",
        );
      }
    }
    forEachNestedBlock(block, visitBlock);
  };
  visitBlock(plan);
}

/**
 * A HAVING condition's names resolve as PostgreSQL resolves them, before the grouping check
 * would call them ungrouped (42803): a qualifier no source has is 42P01 (missing FROM-clause
 * entry), a column no source has 42703, an unqualified name two sources have 42702 (unless a
 * USING join merged it). Output aliases are not in scope there, as in PostgreSQL. Checked only where every source is a catalog table, so its columns are
 * known; nested blocks are not checked here (their names may be correlated).
 */
function checkHavingNames(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): void {
  if (plan.having.length === 0) return;
  const sources = [plan.base, ...plan.joins];
  const known = sources.map((source) =>
    source.derived === undefined &&
    source.union === undefined &&
    source.recursive === undefined &&
    source.windowed === undefined &&
    source.columnAliases === undefined
      ? columnsOf(source.table)
      : undefined,
  );
  if (known.some((columns) => columns === undefined)) return;
  const merged = new Set(plan.joins.flatMap((join) => join.using ?? []));
  for (const predicate of plan.having)
    for (const column of [predicate.left, predicate.right].flatMap(columnsIn)) {
      const { reference } = column;
      const [first = "", name] = referenceParts(column);
      if (name === undefined) {
        const owners = known.filter((columns) => columns?.includes(first) === true).length;
        if (owners === 0) throw new TypeError(`column "${first}" does not exist`);
        if (owners > 1 && !merged.has(first))
          throw new TypeError(`column reference "${first}" is ambiguous`);
        continue;
      }
      const qualifier = first;
      const index = sources.findIndex((source) => (source.alias || source.table) === qualifier);
      if (index === -1) throw new TypeError(`missing FROM-clause entry for table "${qualifier}"`);
      if (known[index]?.includes(name) !== true)
        throw new TypeError(`column ${reference} does not exist`);
    }
}
