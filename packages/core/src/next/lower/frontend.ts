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
import type { CatalogView, ColumnDef } from "../access/catalog.js";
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
): void {
  forEachNestedBlock(plan, (nested) => bindQuotedIdentifiers(nested, columnsOf));
  const sources = [plan.base, ...plan.joins];
  const names = (source: typeof plan.base): readonly string[] | undefined =>
    source.columnAliases ??
    source.derived?.select.map((item) => item.alias) ??
    source.union?.blocks[0]?.select.map((item) => item.alias) ??
    source.windowed?.block.select.map((item) => item.alias) ??
    columnsOf(source.table);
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
    const source = identifierSource(expression);
    if (expression.kind === "column" && source !== undefined) {
      if (isResolvedOrderTarget(expression)) return;
      const name = source.parts.at(-1) ?? "";
      if (aliasMode === "prefer" && source.parts.length === 1 && outputAliases.has(name)) {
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
        !(aliasMode === "fallback" && source.parts.length === 1 && outputAliases.has(name)) &&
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
  const columnDefOf = (tableName: string, colName: string): ColumnDef | undefined => {
    const table =
      catalog.tables.find((t) => t.name === tableName) ??
      viewSources(catalog).tables.get(tableName);
    return table?.columns.find((c) => c.name === colName);
  };
  resolveOrderByAliases(plan, columnsOf, columnDefOf);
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
  columnDefOf: (tableName: string, colName: string) => ColumnDef | undefined,
): unknown {
  const sources = [block.base, ...block.joins];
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
    if (source.derived !== undefined) return source.derived.select.map((item) => item.alias);
    if (source.union !== undefined) {
      return source.union.blocks[0]?.select.map((item) => item.alias);
    }
    if (source.windowed !== undefined) {
      return [
        ...source.windowed.block.select.map((item) => item.alias),
        ...source.windowed.windows.map((spec) => spec.alias),
      ];
    }
    if (source.noFrom === true) return [];
    if (source.recursive !== undefined) return undefined;
    return columnsOf(source.table);
  };
  const resolveColumnInfo = (
    expr: Extract<Expression, { kind: "column" }>,
  ): {
    sourceAlias?: string | undefined;
    source?: CompiledQuery["base"] | undefined;
    colName: string;
  } => {
    const idSource = identifierSource(expr);
    const rf = rowFieldSource(expr);
    if (rf !== undefined) {
      const entry = sources.find((s) => s.alias === rf.qualifier);
      const colName =
        sourceColumns(entry ?? block.base)?.[rf.ordinal] ??
        idSource?.parts.at(-1) ??
        expr.reference.slice(expr.reference.indexOf(".") + 1);
      return { sourceAlias: rf.qualifier, source: entry, colName };
    }
    if (idSource !== undefined) {
      if (idSource.parts.length >= 2) {
        const qual = idSource.parts[0] ?? "";
        const entry = sources.find(
          (s) => s.alias === qual || (!idSource.quoted[0] && s.alias === qual.toLowerCase()),
        );
        return {
          sourceAlias: entry?.alias ?? qual,
          source: entry,
          colName: idSource.parts.at(-1) ?? "",
        };
      }
      const colName = idSource.parts[0] ?? "";
      const owners = sources.filter((s) => sourceColumns(s)?.includes(colName) === true);
      if (owners.length === 1) {
        return { sourceAlias: owners[0]?.alias, source: owners[0], colName };
      }
      return { colName };
    }
    const dot = expr.reference.indexOf(".");
    if (dot > 0) {
      const qual = expr.reference.slice(0, dot);
      const colName = expr.reference.slice(dot + 1);
      const entry = sources.find((s) => s.alias === qual);
      return { sourceAlias: entry?.alias ?? qual, source: entry, colName };
    }
    const colName = expr.reference;
    const owners = sources.filter((s) => sourceColumns(s)?.includes(colName) === true);
    if (owners.length === 1) {
      return { sourceAlias: owners[0]?.alias, source: owners[0], colName };
    }
    return { colName };
  };
  const columnCastMatches = (colDef: ColumnDef, target: Record<string, unknown>): boolean => {
    const targetVal = typeof target.value === "string" ? target.value.trim().toLowerCase() : "";
    const declared =
      typeof target.declaredTypeName === "string"
        ? target.declaredTypeName.trim().toLowerCase()
        : undefined;
    const targetLen = target.declaredLength as
      { readonly length: number; readonly fixed: boolean } | undefined;
    switch (colDef.type.kind) {
      case "int32":
        if (colDef.type.bits === 16) {
          return declared === "smallint" || (declared === undefined && targetVal === "smallint");
        }
        return (
          declared === "integer" ||
          (declared === undefined &&
            (targetVal === "integer" || targetVal === "int" || targetVal === "int4"))
        );
      case "int64":
        return (
          declared === "bigint" ||
          (declared === undefined && (targetVal === "bigint" || targetVal === "int8"))
        );
      case "float32":
        return declared === "real" || (declared === undefined && targetVal === "real");
      case "float64":
        return (
          declared === "double precision" ||
          (declared === undefined && (targetVal === "double precision" || targetVal === "float8"))
        );
      case "bool":
        return targetVal === "boolean" || targetVal === "bool";
      case "text": {
        if (targetVal !== "string" && targetVal !== "text") return false;
        const colLen = colDef.declared.declaredLength;
        if (colLen !== undefined) {
          return targetLen?.length === colLen.length && targetLen.fixed === colLen.fixed;
        }
        const colDeclName = colDef.declared.declaredTypeName?.toUpperCase();
        if (colDeclName === "VARCHAR" || colDeclName === "CHARACTER VARYING") {
          return false;
        }
        return targetLen === undefined;
      }
      case "decimal": {
        const expected = `numeric:${colDef.type.precision === null ? "" : String(colDef.type.precision)}:${colDef.type.scale === null ? "" : String(colDef.type.scale)}`;
        return targetVal === expected;
      }
      case "date":
        return targetVal === "date";
      case "time":
        return targetVal === "time";
      case "timestamp":
        return (
          targetVal === "datetime" &&
          (colDef.type.zoned ? target.timestamp !== true : target.timestamp === true)
        );
      case "uuid":
        return targetVal === "uuid";
      case "json":
        return targetVal === (colDef.type.binary ? "jsonb" : "json");
      case "bytes":
        return targetVal === "enum:bytea" || targetVal === "bytea";
      case "interval":
        return targetVal === "interval";
      default:
        return false;
    }
  };
  const literalCastMatches = (
    lit: Record<string, unknown>,
    negated: boolean,
    target: Record<string, unknown>,
  ): boolean => {
    const rawVal = lit.value;
    const declared =
      typeof target.declaredTypeName === "string"
        ? target.declaredTypeName.trim().toLowerCase()
        : undefined;
    const targetVal = typeof target.value === "string" ? target.value.trim().toLowerCase() : "";
    if (typeof rawVal === "number" && Number.isInteger(rawVal) && lit.decimal !== true) {
      const signed = negated ? -rawVal : rawVal;
      if (signed >= -2147483648 && signed <= 2147483647) {
        return (
          declared === "integer" ||
          (declared === undefined &&
            (targetVal === "integer" || targetVal === "int" || targetVal === "int4"))
        );
      }
      return (
        declared === "bigint" ||
        (declared === undefined && (targetVal === "bigint" || targetVal === "int8"))
      );
    }
    if (typeof rawVal === "bigint" && lit.decimal !== true) {
      return (
        declared === "bigint" ||
        (declared === undefined && (targetVal === "bigint" || targetVal === "int8"))
      );
    }
    if (lit.decimal === true) {
      return targetVal === "numeric::" || targetVal === "numeric" || targetVal === "decimal";
    }
    if (!negated && typeof rawVal === "boolean") {
      return targetVal === "boolean" || targetVal === "bool";
    }
    return false;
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
              : canonicalizeOrderExpr(argExpr, windowed.block, columnsOf, columnDefOf),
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
                    columnDefOf,
                  )
                : undefined,
          fallbackInput:
            inputs.fallbackExpression !== undefined
              ? canonicalizeOrderExpr(
                  inputs.fallbackExpression,
                  windowed.block,
                  columnsOf,
                  columnDefOf,
                )
              : undefined,
        };
      }
      const inputExpr = windowInputByAlias?.get(colName);
      if (inputExpr !== undefined) {
        return canonicalizeOrderExpr(inputExpr, windowed.block, columnsOf, columnDefOf);
      }
    }
    return sourceAlias !== undefined
      ? { __col: sourceAlias, name: colName }
      : { __unqual: colName };
  };
  const unwrapRedundantCast = (obj: Record<string, unknown>): Expression | undefined => {
    if (obj.kind !== "call" || obj.name !== "CAST" || !Array.isArray(obj.arguments)) {
      return undefined;
    }
    const [rawOperand, target] = obj.arguments as [
      Expression | undefined,
      Record<string, unknown> | undefined,
    ];
    if (
      target?.kind !== "literal" ||
      typeof target.value !== "string" ||
      rawOperand === undefined
    ) {
      return undefined;
    }
    const operand: Expression =
      rawOperand.kind === "call" && rawOperand.name === "CAST"
        ? (unwrapRedundantCast(rawOperand) ?? rawOperand)
        : rawOperand;
    if (operand.kind === "literal") {
      return literalCastMatches(operand, false, target) ? operand : undefined;
    }
    if (isUnaryMinus(operand) && operand.kind === "binary" && operand.right.kind === "literal") {
      return literalCastMatches(operand.right, true, target) ? operand : undefined;
    }
    if (operand.kind === "column") {
      const info = resolveColumnInfo(operand);
      const src = info.source;
      if (
        src !== undefined &&
        src.derived === undefined &&
        src.union === undefined &&
        src.windowed === undefined &&
        src.recursive === undefined &&
        src.noFrom !== true &&
        src.columnAliases === undefined
      ) {
        const colDef = columnDefOf(src.table, info.colName);
        if (colDef !== undefined && columnCastMatches(colDef, target)) {
          return operand;
        }
      }
    }
    return undefined;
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
      // In PostgreSQL, `-1` parses as a signed constant `Const(-1)`, whereas `-1::integer`
      // binds `::` tighter than unary `-` and builds `UnaryMinus(Const(1))` (distinct from `-1`).
      if (expr.right.kind === "literal") return { __negLit: expr.right };
      return { __negExpr: transform(expr.right) };
    }
    const unwrapped = unwrapRedundantCast(obj);
    if (unwrapped !== undefined) return transform(unwrapped);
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
  columnDefOf: (tableName: string, colName: string) => ColumnDef | undefined,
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
          canonicalizeOrderExpr(target.expression, block, columnsOf, columnDefOf),
        );
        const allSame = matches.every(
          (item) =>
            encodeQueryIdentity(
              canonicalizeOrderExpr(item.expression, block, columnsOf, columnDefOf),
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
