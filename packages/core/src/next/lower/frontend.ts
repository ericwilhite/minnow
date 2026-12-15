import { installWindowInputs } from "./window-inputs.js";
import { mint, NUL } from "../../engine/minted-names.js";
import { identifierSource, rememberIdentifierSource } from "../../engine/identifier-sources.js";
import { bindViewSources, viewSources } from "./view-sources.js";
import { rememberRowField } from "../../engine/json-call-sources.js";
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
import type { CatalogView } from "../access/catalog.js";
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
  extendGroupByWithKeyDependents,
  foldIdentifierCase,
  isAnonymousExpressionItem,
  mergeJoinColumns,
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
): void {
  forEachNestedBlock(plan, (nested) => bindQuotedIdentifiers(nested, columnsOf));
  const sources = [plan.base, ...plan.joins];
  const names = (source: typeof plan.base): readonly string[] | undefined =>
    source.columnAliases ??
    source.derived?.select.map((item) => item.alias) ??
    source.union?.blocks[0]?.select.map((item) => item.alias) ??
    source.windowed?.block.select.map((item) => item.alias) ??
    columnsOf(source.table);
  const outputAliasCounts = new Map<string, number>();
  for (const item of plan.select) {
    const sep = item.alias.indexOf(NUL);
    const base = sep >= 0 ? item.alias.slice(0, sep) : item.alias;
    outputAliasCounts.set(base, (outputAliasCounts.get(base) ?? 0) + 1);
  }
  const visit = (
    expression: Expression,
    aliasMode: "none" | "fallback" | "prefer" = "none",
  ): void => {
    const source = identifierSource(expression);
    if (expression.kind === "column" && source !== undefined) {
      const name = source.parts.at(-1) ?? "";
      if (aliasMode === "prefer" && source.parts.length === 1 && outputAliasCounts.has(name)) {
        if ((outputAliasCounts.get(name) ?? 0) > 1) {
          throw new PlanningError(`ORDER BY "${name}" is ambiguous`, "42702");
        }
        return;
      }
      const candidates =
        source.parts.length === 1
          ? sources
          : sources.filter(
              (entry) =>
                entry.alias === source.parts[0] ||
                (!source.quoted[0] && entry.alias === source.parts[0]?.toLowerCase()),
            );
      if (candidates.length === 0)
        throw new PlanningError(
          `missing FROM-clause entry for table "${source.parts[0] ?? ""}"`,
          "42P01",
        );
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
        !(aliasMode === "fallback" && source.parts.length === 1 && outputAliasCounts.has(name)) &&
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
  if (blockHasSubqueries(plan))
    plan = optimizeNativePlan(qualifyCorrelatedReferences(plan, front.columns), {
      resolvedNames: true,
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
  const inner = transparentProjectionSource(derived)?.inner ?? derived;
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
      const inner = transparentProjectionSource(join.derived)?.inner ?? join.derived;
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
        const inner = transparentProjectionSource(source.derived)?.inner ?? source.derived;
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
