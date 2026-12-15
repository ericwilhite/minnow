import { installWindowInputs } from "./window-inputs.js";
import { isMinted, mint, NUL } from "../../engine/minted-names.js";
import { identifierSource, rememberIdentifierSource } from "../../engine/identifier-sources.js";
import { encodeQueryIdentity } from "../../engine/query-identity.js";
import { windowInputsOf } from "../../engine/window-inputs.js";
import { bindViewSources, viewSources } from "./view-sources.js";
import { rememberRowField, rowFieldSource } from "../../engine/json-call-sources.js";
import { PlanningError } from "./errors.js";
import { catalogDrop } from "../../engine/catalog-ddl-sources.js";
import type { NativeStatement } from "./statements.js";
/**
 * The front end's passes, run over the new catalog (lower/lowerer.ts steps 1–3): what
 * `MinnowDatabase.#applyCatalogRewrites` and `createPreparedColumnarQuery` run today, with each
 * catalog fact read from access/'s `CatalogView`.
 *
 * Passes that only shape the current engine's execution are not run: key forwarding,
 * domain-literal normalization (lowering types constants by context), the timestamp-text and
 * integer-division annotations (types decide both), statement-clock substitution and WITH TIES
 * expansion (the IR has `clockSlot` and `sort.withTies`).
 */
import { expandedRowLock } from "../../engine/row-locking.js";
import type { CatalogView, ColumnDef, TableDef } from "../access/catalog.js";
import {
  bindNativePendingSelectShapes,
  childExpressions,
  forEachNestedBlock,
  compileNativeQuery,
  compileNativeStatement,
  compileWithDeclaredTypes,
  expandNaturalJoins,
  expandRowReferences,
  expandSourceColumnAliases,
  expandViewSources,
  expandRowLockCteViews,
  expressionColumns,
  expressionSignatureWithIdentifiers,
  extendGroupByWithKeyDependents,
  foldIdentifierCase,
  forEachBlockExpression,
  hasExplicitOrderDirection,
  isAnonymousExpressionItem,
  isResolvedOrderTarget,
  isUnaryMinus,
  isUnboundedVarcharNode,
  markResolvedOrderTarget,
  mergeJoinColumns,
  orderVisibleOriginalAlias,
  blockHasSubqueries,
  prepareColumnarShape,
  transparentProjectionSource,
} from "../../engine/query.js";
import {
  blockReferencesOutside,
  optimizeNativePlan,
  qualifyCorrelatedReferences,
  validateRecordedJoinScopes,
} from "../../engine/optimizer.js";
import type { CompiledQuery, Expression } from "../../plan/model.js";

/** The catalog facts the passes read, derived once per (catalog version) and cached. */
export interface FrontEndCatalog {
  readonly columns: ReadonlyMap<string, readonly string[]>;
  readonly keys: ReadonlyMap<string, readonly string[]>;
  readonly views: ReadonlyMap<string, string>;
}

const facts = new WeakMap<CatalogView, FrontEndCatalog>();

export function frontEndCatalog(catalog: CatalogView): FrontEndCatalog {
  let cached = facts.get(catalog);
  if (cached !== undefined) return cached;
  const columns = new Map<string, readonly string[]>();
  const keys = new Map<string, readonly string[]>();
  for (const table of [...catalog.tables, ...viewSources(catalog).tables.values()]) {
    columns.set(
      table.name,
      table.columns.map((column) => column.name),
    );
    const primary = table.indexes.find((index) => index.id === table.primaryKey);
    if (primary !== undefined)
      keys.set(
        table.name,
        primary.columnIds.map((id) => table.columns.find((column) => column.id === id)?.name ?? ""),
      );
  }
  const views = new Map(catalog.views.map((view) => [view.name, view.bodySql]));
  for (const view of catalog.views)
    if (view.outputs !== undefined)
      columns.set(
        view.name,
        view.outputs.map((column) => column.name),
      );
  for (const [name, binding] of viewSources(catalog).views) {
    views.set(name, binding.view.bodySql);
    columns.set(name, binding.view.outputs?.slice(0, binding.count).map((c) => c.name) ?? []);
  }
  cached = { columns, keys, views };
  facts.set(catalog, cached);
  return cached;
}

/** Parses one statement with declared widths (C5, R17.4). */
export function parseStatement(text: string): NativeStatement {
  installWindowInputs();
  const parsed = compileWithDeclaredTypes(() => compileNativeStatement(text));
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
  installWindowInputs();
  if (options?.nested === true) {
    return compileWithDeclaredTypes(() => {
      const parsed = compileNativeQuery(text, { optimize: false });
      if (parsed.preserveUnoptimizedShape === true) {
        delete parsed.preserveUnoptimizedShape;
        return parsed;
      }
      return optimizeNativePlan(parsed, { nested: true });
    });
  }
  return compileWithDeclaredTypes(() => compileNativeQuery(text));
}

/**
 * Runs the catalog and shape passes over a parsed query, in the current engine's order; the
 * shape passes repeat the wildcard binding as `createPreparedColumnarQuery` does (a no-op then).
 */
export function prepareQuery(
  parsed: CompiledQuery,
  catalog: CatalogView,
  options?: { readonly nested?: boolean },
): CompiledQuery {
  return compileWithDeclaredTypes(() => prepareTypedQuery(parsed, catalog, options));
}

/** Bind quoted names by their original parts before legacy string-based qualification. */
function bindQuotedIdentifiers(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
  outerSources: ReadonlyArray<typeof plan.base> = [],
): void {
  const bindSource = (
    src: typeof plan.base,
    inheritedOuter: ReadonlyArray<typeof plan.base>,
  ): void => {
    if (src.derived !== undefined) bindQuotedIdentifiers(src.derived, columnsOf, inheritedOuter);
    if (src.union !== undefined) {
      for (const member of src.union.blocks)
        bindQuotedIdentifiers(member, columnsOf, inheritedOuter);
    }
    if (src.windowed !== undefined) {
      bindQuotedIdentifiers(src.windowed.block, columnsOf, inheritedOuter);
    }
    if (src.recursive !== undefined) {
      bindQuotedIdentifiers(src.recursive.base, columnsOf, inheritedOuter);
      bindQuotedIdentifiers(src.recursive.step, columnsOf, inheritedOuter);
    }
  };
  bindSource(plan.base, outerSources);
  for (let i = 0; i < plan.joins.length; i++) {
    const join = plan.joins[i];
    if (join === undefined) continue;
    const inherited =
      join.lateral === true
        ? [...outerSources, plan.base, ...plan.joins.slice(0, i)]
        : outerSources;
    bindSource(join, inherited);
  }
  const sources = [plan.base, ...plan.joins];
  const names = (source: typeof plan.base): readonly string[] | undefined => {
    if (source.columnAliases !== undefined) return source.columnAliases;
    if (source.derived !== undefined) return blockOutputColumns(source.derived, columnsOf);
    if (source.union !== undefined) {
      const first = source.union.blocks[0];
      return first === undefined ? undefined : blockOutputColumns(first, columnsOf);
    }
    if (source.windowed !== undefined) {
      const innerCols = blockOutputColumns(source.windowed.block, columnsOf);
      return innerCols === undefined
        ? undefined
        : [...innerCols, ...source.windowed.windows.map((spec) => spec.alias)];
    }
    if (source.recursive !== undefined) return undefined;
    if (source.noFrom === true) return [];
    return columnsOf(source.table);
  };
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
  const visit = (
    expression: Expression,
    aliasMode: "none" | "fallback" | "prefer" = "none",
  ): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      bindQuotedIdentifiers(expression.block, columnsOf, [...outerSources, ...sources]);
      return;
    }
    const source = identifierSource(expression);
    if (expression.kind === "column" && source !== undefined) {
      if (isResolvedOrderTarget(expression)) return;
      const name = source.parts.at(-1) ?? "";
      if (aliasMode === "prefer" && source.parts.length === 1 && outputAliases.has(name)) {
        return;
      }
      const matchAlias = (entry: typeof plan.base): boolean =>
        entry.alias === source.parts[0] ||
        (!source.quoted[0] && entry.alias === source.parts[0]?.toLowerCase());
      const candidates = source.parts.length === 1 ? sources : sources.filter(matchAlias);
      if (candidates.length === 0) {
        if (source.parts.length >= 2 && outerSources.length > 0) {
          const outerCandidates = outerSources.filter(matchAlias);
          if (outerCandidates.length > 0) {
            const outerMatches = outerCandidates.flatMap((entry) => {
              const columns = names(entry);
              const ordinal = columns?.indexOf(name) ?? -1;
              return ordinal < 0 ? [] : [{ entry, ordinal }];
            });
            const outerMatch = outerMatches[0];
            if (outerMatch !== undefined) {
              expression.reference = `${outerMatch.entry.alias}.${name}`;
              return;
            }
            if (outerCandidates.every((entry) => names(entry) !== undefined)) {
              throw new PlanningError(`column "${name}" does not exist`, "42703");
            }
            return;
          }
        }
        throw new PlanningError(
          `missing FROM-clause entry for table "${source.parts[0] ?? ""}"`,
          "42P01",
        );
      }
      const matches = candidates.flatMap((entry) => {
        const columns = names(entry);
        const ordinal = columns?.indexOf(name) ?? -1;
        return ordinal < 0 ? [] : [{ entry, ordinal }];
      });
      if (matches.length > 1)
        throw new PlanningError(`column reference "${name}" is ambiguous`, "42702");
      const match = matches[0];
      if (match !== undefined) {
        rememberRowField(expression, match.entry.alias, match.ordinal);
        expression.reference = `${match.entry.alias}.${name}`;
      } else if (
        !(aliasMode === "fallback" && source.parts.length === 1 && outputAliases.has(name)) &&
        !(
          source.parts.length === 1 &&
          outerSources.some((entry) => names(entry)?.includes(name) === true)
        ) &&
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

function prepareTypedQuery(
  parsed: CompiledQuery,
  catalog: CatalogView,
  options?: { readonly nested?: boolean },
): CompiledQuery {
  const front = frontEndCatalog(catalog);
  const columnsOf = (name: string): readonly string[] | undefined => front.columns.get(name);
  assertNoUnnamedParameterizedLateral(parsed, columnsOf);
  bindQuotedIdentifiers(parsed, columnsOf);
  let plan = foldIdentifierCase(parsed, front.columns);
  plan = expandRowReferences(plan, columnsOf);
  const bodies = new Map<string, CompiledQuery>();
  const viewBody = (name: string): CompiledQuery | undefined => {
    const sql = front.views.get(name);
    if (sql === undefined) return undefined;
    let body = bodies.get(name);
    if (body === undefined) {
      const projection = viewSources(catalog).views.get(name);
      const view = projection?.view ?? catalog.views.find((v) => v.name === name);
      body = foldIdentifierCase(parseQuery(sql), front.columns);
      if (view) bindViewSources(body, view, catalog);
      if (projection) {
        // Bind before projecting the historical prefix. Alias lists would make later
        // projection pruning look like a schema-width change to the shared front end.
        body = bindNativePendingSelectShapes(body, columnsOf);
        const wrapper = parseQuery("SELECT 1");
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
      bodies.set(name, body);
    }
    return body;
  };
  if (front.views.size > 0) {
    assertNoRankedLateralOverViews(plan, front.views, columnsOf);
    plan = expandViewSources(plan, viewBody);
  }
  bindQuotedIdentifiers(plan, columnsOf);
  validateRecordedJoinScopes(plan, front.columns, true);
  const rowLocking = expandedRowLock(
    parsed,
    bodies.values(),
    front.views.size === 0 ? undefined : (body) => expandRowLockCteViews(body, viewBody),
  );
  if (rowLocking !== undefined) plan.rowLocking = rowLocking;
  if (front.keys.size > 0)
    plan = extendGroupByWithKeyDependents(plan, (name) => front.keys.get(name), columnsOf);
  const nestedOption = options?.nested === true ? { nested: true as const } : undefined;
  plan = bindNativePendingSelectShapes(plan, columnsOf, nestedOption);
  plan = expandRowReferences(plan, columnsOf);
  plan = mergeJoinColumns(plan, columnsOf);
  plan = expandSourceColumnAliases(plan, columnsOf);
  plan = expandNaturalJoins(plan, columnsOf);
  const tableDefOf = (tableName: string): TableDef | undefined =>
    catalog.tables.find((t) => t.name === tableName) ?? viewSources(catalog).tables.get(tableName);
  resolveOrderByAliases(plan, columnsOf, tableDefOf);
  if (blockHasSubqueries(plan))
    plan = optimizeNativePlan(qualifyCorrelatedReferences(plan, front.columns), {
      resolvedNames: true,
      tableColumns: front.columns,
      ...nestedOption,
    });
  checkHavingNames(plan, columnsOf);
  return prepareColumnarShape(plan, columnsOf);
}

const LATERAL_RANKED_PREFIX = `${NUL}lateral ranked `;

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
  if (src.recursive !== undefined) return undefined;
  return columnsOf(src.table);
}

function blockOutputColumns(
  block: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
): readonly string[] | undefined {
  if (block.pendingOutputAliases !== undefined) return block.pendingOutputAliases.columns;
  const cols: string[] = [];
  for (const item of block.select) {
    if (item.expression.kind === "wildcard") {
      const target = item.expression.table;
      const sources =
        target === undefined
          ? [block.base, ...block.joins]
          : [block.base, ...block.joins].filter((s) => s.alias === target || s.table === target);
      if (sources.length === 0) return undefined;
      for (const s of sources) {
        const sCols = sourceOutputColumns(s, columnsOf);
        if (sCols === undefined) return undefined;
        cols.push(...sCols);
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
  const inner =
    transparentProjectionSource(derived, { allowMintedRenames: true })?.inner ?? derived;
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
        transparentProjectionSource(join.derived, { allowMintedRenames: true })?.inner ??
        join.derived;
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

function assertNoRankedLateralOverViews(
  plan: CompiledQuery,
  views: ReadonlyMap<string, string>,
  columnsOf: (name: string) => readonly string[] | undefined,
): void {
  const state = { hasRankedLateral: false, hasView: false };
  const visitExpr = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitBlock(expression.block);
      return;
    }
    for (const child of childExpressions(expression)) visitExpr(child);
  };
  const visitBlock = (block: CompiledQuery): void => {
    for (const source of [block.base, ...block.joins]) {
      if (source.table.startsWith(LATERAL_RANKED_PREFIX)) {
        state.hasRankedLateral = true;
      }
      if (
        source.lateral === true &&
        source.derived !== undefined &&
        lateralMayBeCorrelated(source.derived, columnsOf)
      ) {
        const inner =
          transparentProjectionSource(source.derived, { allowMintedRenames: true })?.inner ??
          source.derived;
        if (
          inner.limit !== undefined ||
          inner.offset !== undefined ||
          inner.limitParameter !== undefined ||
          inner.offsetParameter !== undefined
        ) {
          state.hasRankedLateral = true;
        }
      }
      if (
        source.derived === undefined &&
        source.union === undefined &&
        source.recursive === undefined &&
        source.windowed === undefined &&
        views.has(source.table)
      ) {
        state.hasView = true;
      }
    }
    for (const item of block.select) visitExpr(item.expression);
    for (const predicate of block.predicates) {
      visitExpr(predicate.left);
      visitExpr(predicate.right);
    }
    for (const join of block.joins) {
      if (join.on !== undefined) visitExpr(join.on);
      visitExpr(join.left);
      visitExpr(join.right);
    }
    for (const expr of block.groupBy) visitExpr(expr);
    for (const predicate of block.having) {
      visitExpr(predicate.left);
      visitExpr(predicate.right);
    }
    for (const order of block.orderBy) visitExpr(order.expression);
    forEachNestedBlock(block, visitBlock);
  };
  visitBlock(plan);
  if (state.hasRankedLateral && state.hasView) {
    throw new TypeError(
      "Correlated LATERAL queries with LIMIT or OFFSET are not supported over views",
    );
  }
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
    for (const reference of [predicate.left, predicate.right].flatMap(expressionColumns)) {
      const dot = reference.indexOf(".");
      if (dot === -1) {
        const owners = known.filter((columns) => columns?.includes(reference) === true).length;
        if (owners === 0) throw new TypeError(`column "${reference}" does not exist`);
        if (owners > 1 && !merged.has(reference))
          throw new TypeError(`column reference "${reference}" is ambiguous`);
        continue;
      }
      const qualifier = reference.slice(0, dot);
      const index = sources.findIndex((source) => (source.alias || source.table) === qualifier);
      if (index === -1) throw new TypeError(`missing FROM-clause entry for table "${qualifier}"`);
      if (known[index]?.includes(reference.slice(dot + 1)) !== true)
        throw new TypeError(`column ${reference} does not exist`);
    }
}

function baseOutputAlias(item: CompiledQuery["select"][number]): string {
  const original = orderVisibleOriginalAlias(item);
  if (original !== undefined) return original;
  const sep = item.alias.indexOf(NUL);
  return sep > 0 ? item.alias.slice(0, sep) : item.alias;
}

/**
 * Canonicalizes a select-list expression after name binding and before constant folding or
 * window lowering: columns normalize to `(sourceAlias, columnName)` so `id` and `t.id` match
 * while `"b.v"` and `b.v` stay distinct; window output references expand to their `WindowSpec`
 * (ignoring the minted window alias and preserving raw partition/order expressions as PostgreSQL
 * `WindowClause` matching does); arithmetic like `1 + 0` stays distinct from `1`.
 */
function canonicalizeOrderExpr(
  expression: Expression,
  block: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
  tableDefOf: (tableName: string) => TableDef | undefined,
): unknown {
  const windowed = block.base.windowed;
  const windowByAlias =
    windowed === undefined
      ? undefined
      : new Map(windowed.windows.map((spec) => [spec.alias, spec]));
  const windowInputByAlias =
    windowed === undefined
      ? undefined
      : new Map(windowed.block.select.map((item) => [item.alias, item.expression]));
  const rawWindowInput = (alias: string): string => {
    const input = windowInputByAlias?.get(alias);
    return input === undefined ? alias : expressionSignatureWithIdentifiers(input);
  };
  const sourceColumns = (source: CompiledQuery["base"]): readonly string[] | undefined => {
    if (source.columnAliases !== undefined) return source.columnAliases;
    if (source.derived !== undefined) return blockOutputColumns(source.derived, columnsOf);
    if (source.union !== undefined) {
      const first = source.union.blocks[0];
      return first === undefined ? undefined : blockOutputColumns(first, columnsOf);
    }
    if (source.windowed !== undefined) {
      const innerCols = blockOutputColumns(source.windowed.block, columnsOf);
      return innerCols === undefined
        ? undefined
        : [...innerCols, ...source.windowed.windows.map((spec) => spec.alias)];
    }
    if (source.noFrom === true) return [];
    if (source.recursive !== undefined) return undefined;
    return columnsOf(source.table);
  };
  const resolveColumnInfo = (
    expr: Extract<Expression, { kind: "column" }>,
    curBlock: CompiledQuery = block,
  ): {
    sourceAlias?: string | undefined;
    source?: CompiledQuery["base"] | undefined;
    colName: string;
  } => {
    const curSources = [curBlock.base, ...curBlock.joins];
    const idSource = identifierSource(expr);
    const rf = rowFieldSource(expr);
    if (rf !== undefined) {
      const entry = curSources.find((s) => s.alias === rf.qualifier);
      const colName =
        sourceColumns(entry ?? curBlock.base)?.[rf.ordinal] ??
        idSource?.parts.at(-1) ??
        expr.reference.slice(expr.reference.indexOf(".") + 1);
      return { sourceAlias: rf.qualifier, source: entry, colName };
    }
    if (idSource !== undefined) {
      if (idSource.parts.length >= 2) {
        const qual = idSource.parts[0] ?? "";
        const entry = curSources.find(
          (s) => s.alias === qual || (!idSource.quoted[0] && s.alias === qual.toLowerCase()),
        );
        return {
          sourceAlias: entry?.alias ?? qual,
          source: entry,
          colName: idSource.parts.at(-1) ?? "",
        };
      }
      const colName = idSource.parts[0] ?? "";
      const owners = curSources.filter((s) => sourceColumns(s)?.includes(colName) === true);
      if (owners.length === 1) {
        return { sourceAlias: owners[0]?.alias, source: owners[0], colName };
      }
      return { colName };
    }
    const dot = expr.reference.indexOf(".");
    if (dot > 0) {
      const qual = expr.reference.slice(0, dot);
      const colName = expr.reference.slice(dot + 1);
      const entry = curSources.find((s) => s.alias === qual);
      return { sourceAlias: entry?.alias ?? qual, source: entry, colName };
    }
    const colName = expr.reference;
    const owners = curSources.filter((s) => sourceColumns(s)?.includes(colName) === true);
    if (owners.length === 1) {
      return { sourceAlias: owners[0]?.alias, source: owners[0], colName };
    }
    return { colName };
  };
  const typeTagOfColumnDef = (colDef: ColumnDef): string | undefined => {
    switch (colDef.type.kind) {
      case "int32":
        return colDef.type.bits === 16 ? "smallint" : "integer";
      case "int64":
        return "bigint";
      case "float32":
        return "real";
      case "float64":
        return "double precision";
      case "bool":
        return "boolean";
      case "text": {
        const colLen = colDef.declared.declaredLength;
        if (colLen !== undefined) {
          return `${colLen.fixed ? "char" : "varchar"}:${String(colLen.length)}`;
        }
        const declName = colDef.declared.declaredTypeName?.toUpperCase();
        if (declName === "VARCHAR" || declName === "CHARACTER VARYING") return "varchar";
        return "text";
      }
      case "decimal":
        return `numeric:${colDef.type.precision === null ? "" : String(colDef.type.precision)}:${colDef.type.scale === null ? "" : String(colDef.type.scale)}`;
      case "date":
        return "date";
      case "time":
        return "time";
      case "timestamp":
        return colDef.type.zoned ? "timestamptz" : "timestamp";
      case "uuid":
        return "uuid";
      case "json":
        return colDef.type.binary ? "jsonb" : "json";
      case "bytes":
        return "bytea";
      case "interval":
        return "interval";
      default:
        return undefined;
    }
  };
  const targetTypeTag = (target: Extract<Expression, { kind: "literal" }>): string | undefined => {
    if (typeof target.value !== "string") return undefined;
    const targetVal = target.value.trim().toLowerCase();
    const declared = target.declaredTypeName?.trim().toLowerCase();
    if (declared !== undefined) return declared;
    if (targetVal === "integer" || targetVal === "int" || targetVal === "int4") return "integer";
    if (targetVal === "bigint" || targetVal === "int8") return "bigint";
    if (targetVal === "smallint" || targetVal === "int2") return "smallint";
    if (targetVal === "real" || targetVal === "float4") return "real";
    if (targetVal === "double precision" || targetVal === "float8") return "double precision";
    if (targetVal === "boolean" || targetVal === "bool") return "boolean";
    if (targetVal === "string" || targetVal === "text") {
      if (target.declaredLength !== undefined) {
        return `${target.declaredLength.fixed ? "char" : "varchar"}:${String(target.declaredLength.length)}`;
      }
      return isUnboundedVarcharNode(target) ? "varchar" : "text";
    }
    if (targetVal === "numeric" || targetVal === "decimal") return "numeric::";
    if (targetVal.startsWith("numeric:")) return targetVal;
    if (targetVal === "datetime") return target.timestamp === true ? "timestamp" : "timestamptz";
    if (targetVal === "enum:bytea" || targetVal === "bytea") return "bytea";
    if (
      targetVal === "date" ||
      targetVal === "time" ||
      targetVal === "uuid" ||
      targetVal === "json" ||
      targetVal === "jsonb" ||
      targetVal === "interval"
    ) {
      return targetVal;
    }
    return undefined;
  };
  const extractSignedLiteral = (
    expr: Expression,
  ): { lit: Extract<Expression, { kind: "literal" }>; negated: boolean } | undefined => {
    let cur: Expression = expr;
    let negated = false;
    while (isUnaryMinus(cur) && cur.kind === "binary") {
      negated = !negated;
      cur = cur.right;
    }
    if (cur.kind !== "literal" || typeof cur.value !== "number") return undefined;
    const isZero =
      cur.value === 0 ||
      (cur.decimal === true &&
        typeof cur.exactText === "string" &&
        /^0*(?:\.0*)?$/u.test(cur.exactText));
    return { lit: cur, negated: isZero ? false : negated };
  };
  const literalTypeTag = (
    lit: Extract<Expression, { kind: "literal" }>,
    negated: boolean,
  ): string | undefined => {
    if (typeof lit.value === "number" && Number.isInteger(lit.value) && lit.decimal !== true) {
      const signed = negated ? -lit.value : lit.value;
      return signed >= -2147483648 && signed <= 2147483647 ? "integer" : "bigint";
    }
    if (lit.decimal === true) return "numeric::";
    if (!negated && typeof lit.value === "boolean") return "boolean";
    return undefined;
  };
  const inferAggregateType = (fnName: string, argType: string | undefined): string | undefined => {
    switch (fnName.toUpperCase()) {
      case "COUNT":
      case "ROW_NUMBER":
      case "RANK":
      case "DENSE_RANK":
      case "NTILE":
        return "bigint";
      case "PERCENT_RANK":
      case "CUME_DIST":
        return "double precision";
      case "AVG":
        if (
          argType === "smallint" ||
          argType === "integer" ||
          argType === "bigint" ||
          argType?.startsWith("numeric:") === true
        ) {
          return "numeric::";
        }
        if (argType === "real" || argType === "double precision") return "double precision";
        return argType === "interval" ? "interval" : undefined;
      case "SUM":
        if (argType === "smallint" || argType === "integer") return "bigint";
        if (argType === "bigint" || argType?.startsWith("numeric:") === true) return "numeric::";
        if (argType === "real" || argType === "double precision" || argType === "interval") {
          return argType;
        }
        return undefined;
      case "MIN":
      case "MAX":
      case "FIRST_VALUE":
      case "LAST_VALUE":
      case "NTH_VALUE":
      case "LAG":
      case "LEAD":
        return argType;
      default:
        return undefined;
    }
  };
  const inferBinaryType = (
    operator: string,
    lt: string | undefined,
    rt: string | undefined,
  ): string | undefined => {
    if (operator === "||") return "text";
    if (
      operator === "=" ||
      operator === "!=" ||
      operator === "<>" ||
      operator === "<" ||
      operator === "<=" ||
      operator === ">" ||
      operator === ">="
    ) {
      return "boolean";
    }
    if (
      operator !== "+" &&
      operator !== "-" &&
      operator !== "*" &&
      operator !== "/" &&
      operator !== "%"
    ) {
      return undefined;
    }
    if (lt === undefined || rt === undefined) return undefined;
    const normNum = (t: string): string => (t.startsWith("numeric:") ? "numeric::" : t);
    const a = normNum(lt);
    const b = normNum(rt);
    if (a === b) {
      return a === "smallint" ||
        a === "integer" ||
        a === "bigint" ||
        a === "numeric::" ||
        a === "real" ||
        a === "double precision"
        ? a
        : undefined;
    }
    const isFloat = (t: string): boolean => t === "real" || t === "double precision";
    const isInt = (t: string): boolean => t === "smallint" || t === "integer" || t === "bigint";
    if (isFloat(a) || isFloat(b)) {
      return (isFloat(a) || isInt(a) || a === "numeric::") &&
        (isFloat(b) || isInt(b) || b === "numeric::")
        ? "double precision"
        : undefined;
    }
    if (a === "numeric::" || b === "numeric::") {
      return isInt(a) || isInt(b) ? "numeric::" : undefined;
    }
    if (isInt(a) && isInt(b)) {
      return a === "bigint" || b === "bigint" ? "bigint" : "integer";
    }
    return undefined;
  };
  const inferUnionColumnType = (
    union: NonNullable<CompiledQuery["base"]["union"]>,
    colName: string,
    ordinal: number,
  ): string | undefined => {
    let common: string | undefined;
    for (const member of union.blocks) {
      let leaf = member;
      while (
        leaf.base.union !== undefined &&
        leaf.select.length === 1 &&
        leaf.select[0]?.expression.kind === "wildcard"
      ) {
        const first = leaf.base.union.blocks[0];
        if (first === undefined) return undefined;
        leaf = first;
      }
      const item =
        ordinal >= 0 ? leaf.select[ordinal] : leaf.select.find((entry) => entry.alias === colName);
      if (item === undefined) return undefined;
      const t = inferExprType(item.expression, leaf);
      if (t === undefined) return undefined;
      if (common === undefined) common = t;
      else if (common !== t) return undefined;
    }
    return common;
  };
  const inferExprType = (expr: Expression, curBlock: CompiledQuery): string | undefined => {
    const signed = extractSignedLiteral(expr);
    if (signed !== undefined) return literalTypeTag(signed.lit, signed.negated);
    if (expr.kind === "literal") return literalTypeTag(expr, false);
    if (expr.kind === "condition" || expr.kind === "logical" || expr.kind === "not") {
      return "boolean";
    }
    if (expr.kind === "call") {
      if (expr.name === "CAST") {
        const target = expr.arguments[1];
        return target?.kind === "literal" ? targetTypeTag(target) : undefined;
      }
      const firstArg = expr.arguments[0];
      const argType =
        firstArg === undefined || firstArg.kind === "wildcard"
          ? undefined
          : inferExprType(firstArg, curBlock);
      return inferAggregateType(expr.name, argType);
    }
    if (isUnaryMinus(expr) && expr.kind === "binary") {
      return inferExprType(expr.right, curBlock);
    }
    if (expr.kind === "binary") {
      return inferBinaryType(
        expr.operator,
        inferExprType(expr.left, curBlock),
        inferExprType(expr.right, curBlock),
      );
    }
    if (expr.kind === "column") {
      const info = resolveColumnInfo(expr, curBlock);
      const src = info.source;
      if (src === undefined) return undefined;
      if (src.windowed !== undefined) {
        const spec = src.windowed.windows.find((w) => w.alias === info.colName);
        if (spec !== undefined) {
          const argItem =
            spec.argumentAlias === undefined
              ? undefined
              : src.windowed.block.select.find((i) => i.alias === spec.argumentAlias);
          const argType =
            argItem === undefined
              ? undefined
              : inferExprType(argItem.expression, src.windowed.block);
          return inferAggregateType(spec.name, argType);
        }
        const passItem = src.windowed.block.select.find((i) => i.alias === info.colName);
        return passItem === undefined
          ? undefined
          : inferExprType(passItem.expression, src.windowed.block);
      }
      if (src.union !== undefined) {
        const ordinal =
          src.columnAliases !== undefined
            ? src.columnAliases.indexOf(info.colName)
            : (src.union.blocks[0]?.select.findIndex((i) => i.alias === info.colName) ?? -1);
        return inferUnionColumnType(src.union, info.colName, ordinal);
      }
      if (src.derived !== undefined) {
        if (
          src.derived.base.union !== undefined &&
          src.derived.select.length === 1 &&
          src.derived.select[0]?.expression.kind === "wildcard"
        ) {
          const ordinal =
            src.columnAliases !== undefined
              ? src.columnAliases.indexOf(info.colName)
              : (src.derived.base.union.blocks[0]?.select.findIndex(
                  (i) => i.alias === info.colName,
                ) ?? -1);
          return inferUnionColumnType(src.derived.base.union, info.colName, ordinal);
        }
        const idx =
          src.columnAliases !== undefined
            ? src.columnAliases.indexOf(info.colName)
            : src.derived.select.findIndex((i) => i.alias === info.colName);
        const item = idx >= 0 ? src.derived.select[idx] : undefined;
        return item === undefined ? undefined : inferExprType(item.expression, src.derived);
      }
      if (src.recursive === undefined && src.noFrom !== true) {
        const table = tableDefOf(src.table);
        if (table === undefined) return undefined;
        const colDef =
          src.columnAliases !== undefined
            ? table.columns[src.columnAliases.indexOf(info.colName)]
            : table.columns.find((c) => c.name === info.colName);
        return colDef === undefined ? undefined : typeTagOfColumnDef(colDef);
      }
    }
    return undefined;
  };
  const canonicalColumn = (expr: Extract<Expression, { kind: "column" }>): unknown => {
    const { sourceAlias, colName } = resolveColumnInfo(expr);
    if (
      windowed !== undefined &&
      windowByAlias !== undefined &&
      (sourceAlias === undefined || sourceAlias === block.base.alias)
    ) {
      const spec = windowByAlias.get(colName);
      if (spec !== undefined) {
        const inputs = windowInputsOf(spec);
        const argExpr =
          spec.argumentAlias === undefined
            ? undefined
            : windowInputByAlias?.get(spec.argumentAlias);
        return {
          __win: spec.name,
          partition: spec.partitionAliases.map(rawWindowInput),
          order: spec.orderAliases.map((o) => ({
            expr: rawWindowInput(o.alias),
            direction: o.direction,
            explicitDir: hasExplicitOrderDirection(o),
            nulls: o.nulls,
          })),
          arg:
            argExpr === undefined
              ? spec.argumentAlias
              : canonicalizeOrderExpr(argExpr, windowed.block, columnsOf, tableDefOf),
          integerArgument: spec.integerArgument,
          offset: spec.offset,
          fallback: spec.fallback,
          frame: spec.frame,
          offsetInput:
            inputs.offsetAlias !== undefined
              ? rawWindowInput(inputs.offsetAlias)
              : inputs.offsetExpression !== undefined
                ? canonicalizeOrderExpr(
                    inputs.offsetExpression,
                    windowed.block,
                    columnsOf,
                    tableDefOf,
                  )
                : undefined,
          fallbackInput:
            inputs.fallbackExpression !== undefined
              ? canonicalizeOrderExpr(
                  inputs.fallbackExpression,
                  windowed.block,
                  columnsOf,
                  tableDefOf,
                )
              : undefined,
        };
      }
      const inputExpr = windowInputByAlias?.get(colName);
      if (inputExpr !== undefined) {
        return canonicalizeOrderExpr(inputExpr, windowed.block, columnsOf, tableDefOf);
      }
    }
    return sourceAlias !== undefined
      ? { __col: sourceAlias, name: colName }
      : { __unqual: colName };
  };
  const unwrapRedundantCast = (expr: Expression): Expression | undefined => {
    if (expr.kind !== "call" || expr.name !== "CAST") return undefined;
    const [rawOperand, target] = expr.arguments;
    if (rawOperand === undefined || target?.kind !== "literal") return undefined;
    const targetTag = targetTypeTag(target);
    if (targetTag === undefined) return undefined;
    const operand = unwrapRedundantCast(rawOperand) ?? rawOperand;
    const operandTag = inferExprType(operand, block);
    return operandTag !== undefined && operandTag === targetTag ? operand : undefined;
  };
  const transform = (value: unknown): unknown => {
    if (value === null || typeof value !== "object") return value;
    if (Array.isArray(value)) return value.map(transform);
    const obj = value as Record<string, unknown>;
    if (obj.kind === "column" && typeof obj.reference === "string") {
      return canonicalColumn(obj as unknown as Extract<Expression, { kind: "column" }>);
    }
    if (obj.kind === "literal") return obj;
    const expr = obj as unknown as Expression;
    if (isUnaryMinus(expr) && expr.kind === "binary") {
      const signed = extractSignedLiteral(expr);
      if (signed !== undefined) {
        return signed.negated ? { __negLit: signed.lit } : signed.lit;
      }
      return { __negExpr: transform(expr.right) };
    }
    const unwrapped = unwrapRedundantCast(expr);
    if (unwrapped !== undefined) return transform(unwrapped);
    if (expr.kind === "call" && expr.name === "CAST") {
      const [operand, target] = expr.arguments;
      if (operand !== undefined && target?.kind === "literal") {
        const tag = targetTypeTag(target);
        if (tag !== undefined) {
          return { __cast: tag, arg: transform(operand) };
        }
      }
    }
    const out: Record<string, unknown> = {};
    for (const [key, entry] of Object.entries(obj)) {
      if (entry !== undefined) out[key] = transform(entry);
    }
    return out;
  };
  return transform(expression);
}

/**
 * Resolves unqualified `ORDER BY` output-alias references after name binding and before
 * constant folding or decorrelation, matching PostgreSQL's `findTargetlistEntrySQL92`:
 * anonymous expression items are skipped, identical expressions share the first output slot,
 * and distinct duplicate output aliases raise SQLSTATE `42702`.
 */
function resolveOrderByAliases(
  plan: CompiledQuery,
  columnsOf: (name: string) => readonly string[] | undefined,
  tableDefOf: (tableName: string) => TableDef | undefined,
): void {
  const visited = new WeakSet();
  const visitExpr = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitBlock(expression.block);
      return;
    }
    childExpressions(expression).forEach(visitExpr);
  };
  const visitBlock = (block: CompiledQuery): void => {
    if (visited.has(block)) return;
    visited.add(block);
    forEachNestedBlock(block, visitBlock);
    forEachBlockExpression(block, visitExpr);
    if (block.orderBy.length === 0) return;
    if (block.select.some((item) => item.expression.kind === "wildcard")) return;
    for (const order of block.orderBy) {
      const expr = order.expression;
      if (expr.kind !== "column") continue;
      if (isResolvedOrderTarget(expr) || isMinted(expr.reference)) continue;
      if (rowFieldSource(expr) !== undefined) continue;
      const idSource = identifierSource(expr);
      const isUnqualified =
        idSource !== undefined ? idSource.parts.length === 1 : !expr.reference.includes(".");
      if (!isUnqualified) continue;
      const matches = block.select.filter(
        (item) => !isAnonymousExpressionItem(item) && baseOutputAlias(item) === expr.reference,
      );
      if (matches.length === 0) continue;
      const target = matches[0];
      if (target === undefined) continue;
      if (matches.length > 1) {
        const firstIdentity = encodeQueryIdentity(
          canonicalizeOrderExpr(target.expression, block, columnsOf, tableDefOf),
        );
        const allSame = matches.every(
          (item) =>
            encodeQueryIdentity(
              canonicalizeOrderExpr(item.expression, block, columnsOf, tableDefOf),
            ) === firstIdentity,
        );
        if (!allSame) {
          throw new PlanningError(`ORDER BY "${expr.reference}" is ambiguous`, "42702");
        }
      }
      const rewritten: Expression = { kind: "column", reference: target.alias };
      markResolvedOrderTarget(rewritten);
      if (target.alias.includes(".")) {
        rememberIdentifierSource(rewritten, [target.alias], [true]);
      }
      order.expression = rewritten;
    }
  };
  visitBlock(plan);
}
