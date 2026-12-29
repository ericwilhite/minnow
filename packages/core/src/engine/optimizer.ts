import {
  copyIdentifierSource,
  entryName,
  identifierSource,
  namesEntry,
  referenceParts,
  rememberIdentifierSource,
} from "./identifier-sources.js";
import {
  copyJsonCall,
  jsonCallSource,
  rememberJsonCall,
  rememberRewrite,
  rewriteSource,
  rowFieldSource,
  rowObjectSource,
} from "./json-call-sources.js";
import {
  invalidNumericTarget,
  needsTypeAnalysis,
  requireTypeAnalysis,
} from "./catalog-ddl-sources.js";
import { encodeQueryIdentity } from "./query-identity.js";
import type { SharedCte } from "../plan/model.js";
import { crossJoinPlan, DUAL_TABLE } from "../plan/model.js";
import {
  blockHasRowWindow,
  blockHasSubqueries,
  chargeRewriteClones,
  registerSharedCte,
  childExpressions,
  clonePlanTree,
  clonePlanRoot,
  isNoFromSource,
  LARGE_CTE_OF_OUTER_ROW,
  expressionAliases,
  forEachBlockExpression,
  forEachChildExpression,
  forEachNestedBlock,
  hasAggregate,
  isAggregateCall,
  isArrayAggregate,
  isAnonymousExpressionItem,
  clearCommaJoinBoundary,
  discardedExistsOf,
  isCommaJoinBoundary,
  isResolvedOrderTarget,
  renamedOrderTargetsOf,
  joinLeftAliasesOf,
  mapChildExpressions,
  markSyntheticProbeBlock,
  mergedJoinColumnsOf,
  mergedJoinExprOf,
  mutationBaseExcludedJoinCount,
  orderVisibleOriginalAlias,
  parseQuantified,
  markCheckedWhole,
  recordDiscardedExists,
  recordedJoinScopesOf,
  recordJoinScopes,
  rememberDecorrelatedOrigin,
  scalarFunctionNames,
  scopedAliasesOf,
  someChildExpression,
  splitCondition,
  statementDatetimeNames,
  syntheticProbeBlockKind,
  volatileScalarFunctionNames,
  columnExprParts,
  type ComparisonOperator,
  type CompiledQuery,
  expressionColumns,
  type Expression,
  type JoinPlan,
  type Predicate,
  type PredicateOperator,
  type TableSource,
  transparentProjectionSource,
} from "./query.js";
import { isMinted, mint, NUL } from "./minted-names.js";
import { rowsCondition, rowsOf, takeRowsDocument } from "./json-row-sources.js";
import {
  blockReadsOuterWorkTable,
  nameSetColumns,
  probeLateralSource,
  readsSpellings,
  shareLateralPrefix,
  type RewrittenLateral,
} from "./lateral-probes.js";
import {
  existsInMembers,
  hoistJoinConditions,
  joinsReadHidden,
  joinsReadOutside,
  needsOwnSource,
  needsResolvedNames,
  readBesideOuterValues,
  separateCorrelatedSources,
  sourcesReadOutside,
  type OuterScope,
  type SubqueryUse,
} from "./correlated-sources.js";
import {
  conditionReadsGroups,
  correlatedSubqueries,
  holdsSubquery,
  placeOuterJoinConditions,
  splitGroups,
} from "./subquery-places.js";
import { isJsonOperatorCall } from "./json-operators.js";

/** Controls optional LATERAL prefix-sharing and equality-decorrelation shortcut rewrites. */
interface LateralRewriteMode {
  /** Allow `shareLateralPrefix` to materialize repeated LATERAL prefixes as a SharedCte. */
  readonly sharePrefix: boolean;
  /** Bypass the equality-correlation shortcut and use general probe decorrelation. */
  readonly forceLateralProbes: boolean;
}

/** Records whether optional LATERAL rewrites fired during a planning pass. */
export interface LateralRewriteTrace {
  sharedPrefix: boolean;
  equalityDecorrelated: boolean;
}

const DEFAULT_REWRITE_MODE: LateralRewriteMode = {
  sharePrefix: true,
  forceLateralProbes: false,
};
let activeRewriteMode: LateralRewriteMode = DEFAULT_REWRITE_MODE;
let activeRewriteModeForced = false;
let activeRewriteTrace: LateralRewriteTrace | null = null;

/** Runs `run` with an explicit rewrite mode (disables automatic fallback while active). */
export function withLateralRewriteMode<T>(mode: Partial<LateralRewriteMode>, run: () => T): T {
  const previousMode = activeRewriteMode;
  const previousForced = activeRewriteModeForced;
  activeRewriteMode = {
    sharePrefix: mode.sharePrefix ?? previousMode.sharePrefix,
    forceLateralProbes: mode.forceLateralProbes ?? previousMode.forceLateralProbes,
  };
  activeRewriteModeForced = true;
  try {
    return run();
  } finally {
    activeRewriteMode = previousMode;
    activeRewriteModeForced = previousForced;
  }
}

/** Runs `run` with a rewrite mode and optional trace without marking the mode externally forced. */
export function withLateralRewriteContext<T>(
  mode: LateralRewriteMode,
  trace: LateralRewriteTrace | null,
  run: () => T,
): T {
  const previousMode = activeRewriteMode;
  const previousTrace = activeRewriteTrace;
  activeRewriteMode = mode;
  activeRewriteTrace = trace;
  try {
    return run();
  } finally {
    activeRewriteMode = previousMode;
    activeRewriteTrace = previousTrace;
  }
}

export function isLateralRewriteModeForced(): boolean {
  return activeRewriteModeForced;
}

export function isLateralPrefixSharingEnabled(): boolean {
  return activeRewriteMode.sharePrefix;
}

function isLateralProbesForced(): boolean {
  return activeRewriteMode.forceLateralProbes;
}

export function recordLateralPrefixShared(): void {
  if (activeRewriteTrace !== null) activeRewriteTrace.sharedPrefix = true;
}

function recordLateralEqualityDecorrelated(): void {
  if (activeRewriteTrace !== null) activeRewriteTrace.equalityDecorrelated = true;
}

let activeTableColumns: ReadonlyMap<string, readonly string[]> | undefined;
/** Whether a name in FROM is a view, which a statement that was only parsed does not show. */
let activeIsView: ((name: string) => boolean) | undefined;
let activeSpelling: OptimizeOptions["spelling"];
let activeCompatiblePartitionKey: OptimizeOptions["compatiblePartitionKey"];

/** Runs `compile` with the views of the catalog known, whose columns may raise. */
export function compileWithViews<T>(isView: (name: string) => boolean, compile: () => T): T {
  const outer = activeIsView;
  activeIsView = isView;
  try {
    return compile();
  } finally {
    activeIsView = outer;
  }
}

/** How the column `reference` of `block`'s sources is spelled (`OptimizeOptions.spelling`). */
export function columnSpelling(block: CompiledQuery, reference: Expression): Spelling | undefined {
  return activeSpelling?.(block, reference);
}

/**
 * Deterministic structural plan-to-plan rewrites over the shared compiled representation. Every
 * rule preserves result semantics exactly; rules that cannot prove safety leave the plan
 * unchanged. The optimizer runs before subquery resolution, so subquery blocks optimize
 * recursively and predicates containing subqueries stay self-contained when they move.
 */
export function optimizePlan(plan: CompiledQuery, options: OptimizeOptions = {}): CompiledQuery {
  const optimized = options.owned === true ? plan : clonePlanRoot(plan);
  const aliases = new Set<string>();
  const invalidCast = collectPlanAliases(optimized, aliases);
  const prevTableColumns = activeTableColumns;
  const prevSpelling = activeSpelling;
  const prevCompatiblePartitionKey = activeCompatiblePartitionKey;
  activeTableColumns = options.tableColumns;
  activeSpelling = options.spelling;
  activeCompatiblePartitionKey = options.compatiblePartitionKey;
  try {
    optimizeBlock(
      optimized,
      correlationAliasFactory(aliases, options.resolvedNames === true, options.tableColumns),
      !invalidCast,
      options.nested !== true,
    );
  } finally {
    activeTableColumns = prevTableColumns;
    activeSpelling = prevSpelling;
    activeCompatiblePartitionKey = prevCompatiblePartitionKey;
  }
  optimized.optimized = true;
  return optimized;
}

export interface OptimizeOptions {
  /**
   * Every unqualified column name in every subquery has been resolved against its scopes, so
   * one that remains is local to its block. Compilation has no catalog and cannot know whether
   * `WHERE region = home_region` inside a subquery reads the subquery's table or the enclosing
   * query's, so it holds back the rewrites that would move such a name into a derived block —
   * an uncorrelated `IN (SELECT …)` becoming a join, an unqualified outer predicate entering a
   * correlation probe. The database applies them after `qualifyCorrelatedReferences`.
   */
  readonly resolvedNames?: boolean;
  /**
   * True when the optimized block is itself nested inside an enclosing statement (for example a
   * synthetic DELETE/UPDATE/MERGE target block), so top-level-only rewrites do not run on it.
   */
  readonly nested?: boolean;
  /** The plan is a copy that nothing else holds, so it is rewritten in place. */
  readonly owned?: boolean;
  /** Known table column lists when `resolvedNames` is true, for disambiguating unqualified refs. */
  readonly tableColumns?: ReadonlyMap<string, readonly string[]>;
  /** The spelling of a column of `block`'s sources, or undefined when its type is not known. */
  readonly spelling?: (block: CompiledQuery, column: Expression) => Spelling | undefined;
  /** Whether an outer and inner LATERAL equality correlation key pair share compatible partition types. */
  readonly compatiblePartitionKey?: (
    outerBlock: CompiledQuery,
    outer: Expression,
    innerBlock: CompiledQuery,
    inner: Expression,
  ) => boolean;
}

/**
 * Whether equal values of a type are always identical, as integers are and NUMERIC (`1.0`,
 * `1.00`) and floats (`0`, `-0`) are not. For the latter, the CAST target that restores a value
 * from its text; `comparable` is false for JSON, which has no equality to group by.
 */
export type Spelling = "one" | { readonly target: Expression; readonly comparable: boolean };

/** The correlation alias generator, carrying whether subquery names are resolved. */
type NextAlias = (() => string) & {
  readonly resolvedNames: boolean;
  readonly tableColumns?: ReadonlyMap<string, readonly string[]> | undefined;
  probeJoinFloor?: number | undefined;
  inConditional?: boolean | undefined;
  extraProbePredicates?: Predicate[] | undefined;
  activeSubqueries?: Set<CompiledQuery> | undefined;
  rewrittenGroupedLeaves?: Expression[] | undefined;
  /** Correlated subqueries kept for the pass with resolved names (`separatedSubquery`). */
  readonly deferred: WeakSet<CompiledQuery>;
  /** Set while a subquery of an expression is optimized: a name in it can be a column further out. */
  inSubquery?: boolean;
};

/**
 * Resolves an unqualified column in a nested block against the nearest enclosing query scope
 * when that name does not exist in the nested block itself. Compilation has no catalog, so this
 * SQL name-resolution step runs later for database-backed plans and returns the original plan
 * unchanged when it finds nothing to qualify. `named` tells which names a query around `plan`
 * has: they are left as they are.
 */
export function qualifyCorrelatedReferences(
  plan: CompiledQuery,
  tableColumns: ReadonlyMap<string, readonly string[]>,
  named?: (reference: string) => boolean,
): CompiledQuery {
  return runJoinScopeAndCorrelation(plan, tableColumns, false, false, named);
}

/**
 * Validates parse-time lexical JOIN ON scopes across every block in the query (top-level,
 * derived tables, CTEs, subqueries, unions, windowed, recursive) regardless of whether the
 * query contains subqueries.
 */
export function validateRecordedJoinScopes(
  plan: CompiledQuery,
  tableColumns: ReadonlyMap<string, readonly string[]>,
  qualifyHoisted = false,
): void {
  runJoinScopeAndCorrelation(plan, tableColumns, true, qualifyHoisted);
}

function runJoinScopeAndCorrelation(
  plan: CompiledQuery,
  tableColumns: ReadonlyMap<string, readonly string[]>,
  scopesOnly: boolean,
  qualifyHoisted = false,
  named: (reference: string) => boolean = () => false,
): CompiledQuery {
  if (!scopesOnly && !blockHasSubqueries(plan) && mutationBaseExcludedJoinCount(plan) === 0) {
    return plan;
  }
  const qualified = scopesOnly ? plan : clonePlanRoot(plan);
  // If a constructed DAG shares one subquery CompiledQuery across two distinct outer scopes,
  // detach the second occurrence before in-place qualification mutates the first. Normal trees
  // (where recordedJoinScopes shares the same wrapper expression node) incur zero clones.
  if (!scopesOnly || qualifyHoisted) {
    const seenBlocks = new WeakSet<CompiledQuery>();
    const unshareExpr = (expression: Expression, seenExprs: WeakSet<object>): void => {
      if (seenExprs.has(expression)) return;
      seenExprs.add(expression);
      if (expression.kind === "subquery" || expression.kind === "exists") {
        if (seenBlocks.has(expression.block)) {
          expression.block = clonePlanTree(expression.block);
        }
        unshareBlock(expression.block);
        return;
      }
      if (expression.kind === "window") {
        for (const item of expression.partitionBy) unshareExpr(item, seenExprs);
        for (const order of expression.orderBy) unshareExpr(order.expression, seenExprs);
        if (expression.argument !== undefined) unshareExpr(expression.argument, seenExprs);
        return;
      }
      for (const child of childExpressions(expression)) unshareExpr(child, seenExprs);
    };
    const unshareBlock = (block: CompiledQuery): void => {
      seenBlocks.add(block);
      const seenExprs = new WeakSet();
      forEachBlockExpression(block, (expression) => unshareExpr(expression, seenExprs));
      for (const owner of [block, block.base]) {
        for (const entry of recordedJoinScopesOf(owner)) unshareExpr(entry.expr, seenExprs);
      }
      forEachNestedBlock(block, unshareBlock);
    };
    unshareBlock(qualified);
  }
  const changedReferences: string[] = [];
  const cachedBlockScopes = new WeakMap<CompiledQuery, ScopeInfo>();
  const cachedOutputColumns = new WeakMap<TableSource, readonly string[] | undefined>();
  interface ScopeInfo {
    readonly byColumn: ReadonlyMap<string, readonly string[]>;
    readonly byColumnExpr: ReadonlyMap<string, readonly Expression[]>;
    readonly byAlias: ReadonlyMap<string, readonly string[]>;
    readonly allKnown: boolean;
  }
  const blockOutputColumns = (block: CompiledQuery): readonly string[] | undefined => {
    if (block.pendingOutputAliases !== undefined) return block.pendingOutputAliases.columns;
    const out: string[] = [];
    for (const item of block.select) {
      if (item.expression.kind !== "wildcard") {
        out.push(item.alias);
        continue;
      }
      const qualifier = item.expression.table;
      if (qualifier !== undefined) {
        const target = [block.base, ...block.joins].find((source) => source.alias === qualifier);
        if (target === undefined) return undefined;
        const cols = outputColumns(target);
        if (cols === undefined) return undefined;
        out.push(...cols);
        continue;
      }
      // Unqualified `*`: compute PostgreSQL's exact output column list across comma windows
      // and USING/NATURAL joins (never merging across a comma boundary or outer paren scope).
      const baseCols: readonly string[] | undefined = outputColumns(block.base);
      if (baseCols === undefined) return undefined;
      const committed: string[] = [];
      let windowCols: Array<{ col: string; alias: string }> = baseCols.map((col) => ({
        col,
        alias: block.base.alias,
      }));
      for (const join of block.joins) {
        const rightCols: readonly string[] | undefined = outputColumns(join);
        if (rightCols === undefined) return undefined;
        if (isCommaJoinBoundary(join)) {
          committed.push(...windowCols.map((entry) => entry.col));
          windowCols = rightCols.map((col) => ({ col, alias: join.alias }));
          continue;
        }
        if (join.using !== undefined || join.natural === true) {
          const leftAliases = joinLeftAliasesOf(join);
          const leftSet = leftAliases === undefined ? null : new Set(leftAliases);
          const untouched =
            leftSet === null ? [] : windowCols.filter((entry) => !leftSet.has(entry.alias));
          const leftPart =
            leftSet === null ? windowCols : windowCols.filter((entry) => leftSet.has(entry.alias));
          let mergedNames: readonly string[];
          if (join.using !== undefined) {
            mergedNames = join.using;
          } else {
            const rightSet = new Set(rightCols);
            const seen = new Set<string>();
            const shared: string[] = [];
            for (const entry of leftPart) {
              if (rightSet.has(entry.col) && !seen.has(entry.col)) {
                seen.add(entry.col);
                shared.push(entry.col);
              }
            }
            mergedNames = shared;
          }
          const mergedSet = new Set(mergedNames);
          const mergedEntries = mergedNames.map((col) => ({
            col,
            alias: leftPart.find((entry) => entry.col === col)?.alias ?? join.alias,
          }));
          windowCols = [
            ...untouched,
            ...mergedEntries,
            ...leftPart.filter((entry) => !mergedSet.has(entry.col)),
            ...rightCols
              .filter((col) => !mergedSet.has(col))
              .map((col) => ({ col, alias: join.alias })),
          ];
        } else {
          windowCols = [...windowCols, ...rightCols.map((col) => ({ col, alias: join.alias }))];
        }
      }
      out.push(...committed, ...windowCols.map((entry) => entry.col));
    }
    return out;
  };
  const outputColumns = (source: TableSource): readonly string[] | undefined => {
    if (cachedOutputColumns.has(source)) return cachedOutputColumns.get(source);
    let cols: readonly string[] | undefined;
    if (isNoFromSource(source)) cols = [];
    else if (source.columnAliases !== undefined) cols = source.columnAliases;
    else if (source.derived !== undefined) {
      cols = blockOutputColumns(source.derived);
    } else if (source.union !== undefined) {
      const first = source.union.blocks[0];
      cols = first === undefined ? undefined : blockOutputColumns(first);
    } else if (source.windowed !== undefined) {
      const baseCols = blockOutputColumns(source.windowed.block);
      cols =
        baseCols === undefined
          ? undefined
          : [...baseCols, ...source.windowed.windows.map(({ alias }) => alias)];
    } else if (source.recursive !== undefined) {
      cols = blockOutputColumns(source.recursive.base);
    } else if (source.workTable === true) {
      cols = source.workColumns;
    } else {
      cols = tableColumns.get(source.table);
    }
    cachedOutputColumns.set(source, cols);
    return cols;
  };
  interface MutableScopeInfo {
    readonly byColumn: Map<string, string[]>;
    readonly byColumnExpr: Map<string, Expression[]>;
    readonly byAlias: Map<string, readonly string[]>;
    allKnown: boolean;
  }
  const createEmptyScope = (): MutableScopeInfo => ({
    byColumn: new Map<string, string[]>(),
    byColumnExpr: new Map<string, Expression[]>(),
    byAlias: new Map<string, readonly string[]>(),
    allKnown: true,
  });
  const addSourceToScope = (scope: MutableScopeInfo, source: TableSource): void => {
    const { byColumn, byColumnExpr, byAlias } = scope;
    const cols = outputColumns(source);
    if (cols === undefined) {
      scope.allKnown = false;
      return;
    }
    if (!isNoFromSource(source)) byAlias.set(source.alias, cols);
    const join = source as JoinPlan;
    const leftAliases = joinLeftAliasesOf(join);
    const leftSet = leftAliases === undefined ? null : new Set(leftAliases);
    let mergedCols: readonly string[] = [];
    const explicitMerged = join.using ?? mergedJoinColumnsOf(join);
    if (explicitMerged !== undefined) {
      mergedCols = explicitMerged;
    } else if (join.natural === true) {
      mergedCols = cols.filter((col) => {
        const existing = byColumn.get(col);
        if (existing === undefined || existing.length === 0) return false;
        return leftSet === null || existing.some((owner) => leftSet.has(owner));
      });
    }
    const mergedSet = mergedCols.length === 0 ? null : new Set(mergedCols);
    for (const column of cols) {
      let existing = byColumn.get(column);
      let existingExprs = byColumnExpr.get(column);
      if (existing === undefined) {
        existing = [];
        byColumn.set(column, existing);
      }
      if (existingExprs === undefined) {
        existingExprs = [];
        byColumnExpr.set(column, existingExprs);
      }
      const rightExpr: Expression = {
        kind: "column",
        reference: `${source.alias}.${column}`,
      };
      if (column.includes(".")) {
        rememberIdentifierSource(rightExpr, [source.alias, column], [true, true]);
      }
      if (mergedSet?.has(column) === true) {
        const leftOwners = existing.filter((owner) => leftSet === null || leftSet.has(owner));
        if (leftOwners.length > 1) {
          throw new TypeError(`column reference "${column}" is ambiguous`);
        }
        const leftIdx = existing.findIndex((owner) => leftSet === null || leftSet.has(owner));
        if (leftIdx >= 0) {
          const resolved = mergedJoinExprOf(join, column);
          const surviving = resolved?.alias ?? existing[leftIdx] ?? source.alias;
          const leftExpr = existingExprs[leftIdx] ?? {
            kind: "column",
            reference: `${surviving}.${column}`,
          };
          const mergedExpr: Expression =
            resolved !== undefined
              ? clonePlanTree(resolved.expr)
              : join.full === true
                ? { kind: "call", name: "COALESCE", arguments: [leftExpr, rightExpr] }
                : leftExpr;
          const kept: string[] = [];
          const keptExprs: Expression[] = [];
          for (let idx = 0; idx < existing.length; idx++) {
            const owner = existing[idx];
            const expr = existingExprs[idx];
            if (owner === undefined || expr === undefined) continue;
            if (idx === leftIdx) {
              kept.push(surviving);
              keptExprs.push(mergedExpr);
            } else if (leftSet !== null && !leftSet.has(owner)) {
              kept.push(owner);
              keptExprs.push(expr);
            }
          }
          if (kept.length === 0) {
            kept.push(surviving);
            keptExprs.push(mergedExpr);
          }
          byColumn.set(column, kept);
          byColumnExpr.set(column, keptExprs);
        } else {
          existing.push(source.alias);
          existingExprs.push(rightExpr);
        }
      } else {
        existing.push(source.alias);
        existingExprs.push(rightExpr);
      }
    }
  };
  const sourcesScope = (sources: readonly TableSource[]): ScopeInfo => {
    const scope = createEmptyScope();
    for (const source of sources) addSourceToScope(scope, source);
    return scope;
  };
  const blockScope = (block: CompiledQuery): ScopeInfo => {
    const cached = cachedBlockScopes.get(block);
    if (cached !== undefined) return cached;
    const computed = sourcesScope([block.base, ...block.joins]);
    cachedBlockScopes.set(block, computed);
    return computed;
  };
  const joinStepSources = (
    block: CompiledQuery,
    index: number,
    commaWindowStart: number,
    excludeBase: boolean,
  ): readonly TableSource[] => {
    const join = block.joins[index];
    const recordedJoinAliases =
      join === undefined
        ? undefined
        : (scopedAliasesSet(join) ??
          (join.on === undefined ? undefined : scopedAliasesSet(join.on)));
    const defaultSources =
      commaWindowStart >= 0 && !(join !== undefined && isMinted(join.alias))
        ? block.joins.slice(commaWindowStart, index + 1)
        : excludeBase
          ? block.joins.slice(0, index + 1)
          : [block.base, ...block.joins.slice(0, index + 1)];
    return recordedJoinAliases === undefined
      ? defaultSources
      : defaultSources.filter((source) => recordedJoinAliases.has(source.alias));
  };
  const predicateScope = (
    allSources: readonly TableSource[],
    fallback: ScopeInfo,
    predicate: Predicate,
  ): { readonly scope: ScopeInfo; readonly aliases: ReadonlySet<string> | undefined } => {
    const aliases = scopedAliasesSet(predicate);
    return {
      scope:
        aliases === undefined
          ? fallback
          : sourcesScope(allSources.filter((source) => aliases.has(source.alias))),
      aliases,
    };
  };
  interface ScopeChain {
    readonly scope: ScopeInfo;
    readonly parent: ScopeChain | null;
    readonly allKnown: boolean;
  }
  const pushScope = (scope: ScopeInfo, parent: ScopeChain | null): ScopeChain => ({
    scope,
    parent,
    allKnown: scope.allKnown && (parent?.allKnown ?? true),
  });
  const findScopeByAlias = (chain: ScopeChain | null, qualifier: string): ScopeInfo | undefined => {
    for (let node = chain; node !== null; node = node.parent) {
      if (node.scope.byAlias.has(qualifier)) return node.scope;
    }
    return undefined;
  };
  /** Validates column references inside an EXISTS select list before decorrelation drops them. */
  const validateExistsProjection = (
    existsBlock: CompiledQuery,
    innerInfo: ScopeInfo,
    outerScopes: ScopeChain | null,
  ): void => {
    if (!innerInfo.allKnown) return;
    const chain = pushScope(innerInfo, outerScopes);
    const allKnown = chain.allKnown;
    const check = (expression: Expression): void => {
      if (expression.kind === "subquery" || expression.kind === "exists") return;
      if (expression.kind === "column") {
        const idSrc = identifierSource(expression);
        const dot = idSrc === undefined ? expression.reference.indexOf(".") : -1;
        const qualifier =
          idSrc !== undefined
            ? idSrc.parts.length >= 2
              ? idSrc.parts[0]
              : undefined
            : dot !== -1
              ? expression.reference.slice(0, dot)
              : undefined;
        const col =
          idSrc !== undefined
            ? (idSrc.parts.at(-1) ?? expression.reference)
            : dot !== -1
              ? expression.reference.slice(dot + 1)
              : expression.reference;
        if (qualifier !== undefined) {
          const owner = findScopeByAlias(chain, qualifier);
          if (owner === undefined) {
            if (allKnown) {
              throw new TypeError(`missing FROM-clause entry for table "${qualifier}"`);
            }
            return;
          }
          const cols = owner.byAlias.get(qualifier) ?? [];
          const matches = cols.filter((candidate) => candidate === col).length;
          if (matches === 0) {
            throw new TypeError(`column ${expression.reference} does not exist`);
          }
          if (matches > 1) {
            throw new TypeError(`column reference "${col}" is ambiguous`);
          }
          return;
        }
        const localOwners = innerInfo.byColumn.get(col) ?? [];
        if (localOwners.length > 1) {
          throw new TypeError(`column reference "${col}" is ambiguous`);
        }
        if (localOwners.length === 0 && allKnown) {
          throw new TypeError(`column "${col}" does not exist`);
        }
        return;
      }
      if (expression.kind === "window") {
        expression.partitionBy.forEach(check);
        expression.orderBy.forEach((order) => check(order.expression));
        if (expression.argument !== undefined) check(expression.argument);
        return;
      }
      for (const child of childExpressions(expression)) check(child);
    };
    for (const item of existsBlock.select) check(item.expression);
  };
  /**
   * Validates qualified and unqualified column references inside a JOIN ON clause (including
   * nested subqueries and their derived/union/windowed/recursive sources) against only the
   * sources visible at that join step, rejecting forward references to later joins and illegal
   * references to a mutation target in FROM/USING joins.
   */
  const validateBlockRecordedScopes = (
    block: CompiledQuery,
    enclosingScopes: ScopeChain | null,
    recordExprs: WeakSet<object>,
  ): void => {
    // Synthetic correlation probes copy `block.base` while potentially retaining only a prefix
    // of `block.joins`, and a probe filter wraps a base without the joins beside it; the block
    // that base was written in already validated its full recorded scopes.
    const probeKind = syntheticProbeBlockKind(block);
    if (probeKind !== undefined && probeKind !== "correlated-scalar-input-rows") return;
    const recorded = [...recordedJoinScopesOf(block), ...recordedJoinScopesOf(block.base)];
    if (recorded.length === 0) return;
    const allSources = [block.base, ...block.joins];
    const allAliasSet = new Set<string>();
    let uniqueAliases = true;
    for (const source of allSources) {
      if (allAliasSet.has(source.alias)) {
        uniqueAliases = false;
        break;
      }
      allAliasSet.add(source.alias);
    }
    let prefixScope: MutableScopeInfo | null = null;
    let prefixForbidden: Set<string> | null = null;
    let prefixLen = 0;
    for (const entry of recorded) {
      let joinScope: ScopeInfo;
      let forbiddenAliases: ReadonlySet<string>;
      let visibleCount: number;
      let isPrefix = uniqueAliases && entry.visibleAliases.length <= allSources.length;
      if (isPrefix) {
        for (let k = 0; k < entry.visibleAliases.length; k++) {
          if (entry.visibleAliases[k] !== allSources[k]?.alias) {
            isPrefix = false;
            break;
          }
        }
      }
      if (isPrefix) {
        const targetLen = entry.visibleAliases.length;
        if (prefixScope === null || prefixForbidden === null || targetLen < prefixLen) {
          prefixScope = createEmptyScope();
          prefixForbidden = new Set(allAliasSet);
          prefixLen = 0;
        }
        while (prefixLen < targetLen) {
          const source = allSources[prefixLen];
          if (source !== undefined) {
            addSourceToScope(prefixScope, source);
            prefixForbidden.delete(source.alias);
          }
          prefixLen++;
        }
        joinScope = prefixScope;
        forbiddenAliases = prefixForbidden;
        visibleCount = targetLen;
      } else {
        const visibleSet = new Set(entry.visibleAliases);
        const visibleSources = allSources.filter((source) => visibleSet.has(source.alias));
        joinScope = sourcesScope(visibleSources);
        const forbidden = new Set<string>();
        for (const source of allSources) {
          if (!visibleSet.has(source.alias)) forbidden.add(source.alias);
        }
        forbiddenAliases = forbidden;
        visibleCount = visibleSources.length;
      }
      const qualifyBare =
        qualifyHoisted && (entry.hoisted === true || visibleCount < allSources.length);
      validateJoinOnScope(
        entry.expr,
        joinScope,
        enclosingScopes,
        forbiddenAliases,
        undefined,
        qualifyBare,
        qualifyBare,
        undefined,
        recordExprs,
      );
    }
  };
  const checkShadowedOuterAliases = (
    columnName: string,
    replacement: Expression,
    currentScope: ScopeInfo,
    enclosingScopes: ScopeChain | null,
    stopAt: ScopeChain | null,
  ): void => {
    for (const alias of expressionAliases(replacement)) {
      let shadowed = currentScope.byAlias.has(alias);
      for (
        let node = enclosingScopes;
        !shadowed && node !== null && node !== stopAt;
        node = node.parent
      ) {
        if (node.scope.byAlias.has(alias)) shadowed = true;
      }
      if (shadowed) {
        throw new TypeError(
          `Correlated outer column "${columnName}" shadowed by inner alias "${alias}" is not supported`,
        );
      }
    }
  };
  const replaceColumnInPlace = (
    node: Extract<Expression, { kind: "column" }>,
    scope: ScopeInfo,
  ): void => {
    const idSrc = identifierSource(node);
    const colName = idSrc?.parts.length === 1 ? (idSrc.parts[0] ?? node.reference) : node.reference;
    const replacement = scope.byColumnExpr.get(colName)?.[0];
    if (replacement !== undefined && replacement.kind !== "column") {
      delete (node as { reference?: string }).reference;
      Object.assign(node, columnValue(replacement));
    } else {
      const owner = scope.byColumn.get(colName)?.[0] ?? "";
      node.reference =
        replacement?.kind === "column" ? replacement.reference : `${owner}.${colName}`;
      if (replacement?.kind === "column") {
        copyIdentifierSource(replacement, node);
      } else if (colName.includes(".") && owner !== "") {
        rememberIdentifierSource(node, [owner, colName], [true, true]);
      }
    }
  };
  /** What the query in `source` reads outside itself: a LATERAL one also the sources before it. */
  const sourceOuterScopes = (
    block: CompiledQuery,
    source: TableSource,
    enclosing: ScopeChain | null,
  ): ScopeChain | null => {
    if (source.lateral !== true) return enclosing;
    const sources = [block.base, ...block.joins];
    return pushScope(sourcesScope(sources.slice(0, sources.indexOf(source))), enclosing);
  };
  const validateBlockScope = (
    sub: CompiledQuery,
    subEnclosing: ScopeChain | null,
    forbiddenAliases: ReadonlySet<string>,
    qualifyOuterInPlace = false,
  ): void => {
    const localValidatedExprs = new WeakSet();
    validateBlockRecordedScopes(sub, subEnclosing, localValidatedExprs);
    const subSources = [sub.base, ...sub.joins];
    const subScope = blockScope(sub);
    const subForbidden = new Set(forbiddenAliases);
    subForbidden.delete(sub.base.alias);
    for (const subJoin of sub.joins) subForbidden.delete(subJoin.alias);
    const subSelectAliases = new Set(sub.select.map((item) => item.alias));
    for (const item of sub.select) {
      validateJoinOnScope(
        item.expression,
        subScope,
        subEnclosing,
        subForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
      );
    }
    for (const predicate of sub.predicates) {
      const { scope: predScope, aliases: predAliases } = predicateScope(
        subSources,
        subScope,
        predicate,
      );
      const predForbidden =
        predAliases === undefined
          ? subForbidden
          : new Set([
              ...subForbidden,
              ...subSources
                .filter((source) => !predAliases.has(source.alias))
                .map((source) => source.alias),
            ]);
      validateJoinOnScope(
        predicate.left,
        predScope,
        subEnclosing,
        predForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
        localValidatedExprs,
      );
      validateJoinOnScope(
        predicate.right,
        predScope,
        subEnclosing,
        predForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
        localValidatedExprs,
      );
    }
    for (const predicate of sub.having) {
      validateJoinOnScope(
        predicate.left,
        subScope,
        subEnclosing,
        subForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
      );
      validateJoinOnScope(
        predicate.right,
        subScope,
        subEnclosing,
        subForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
      );
    }
    for (const group of sub.groupBy) {
      validateJoinOnScope(
        group,
        subScope,
        subEnclosing,
        subForbidden,
        subSelectAliases,
        false,
        qualifyOuterInPlace,
      );
    }
    for (const order of sub.orderBy) {
      validateJoinOnScope(
        order.expression,
        subScope,
        subEnclosing,
        subForbidden,
        subSelectAliases,
        false,
        qualifyOuterInPlace,
      );
    }
    const subExcludedBaseJoins = mutationBaseExcludedJoinCount(sub);
    let subCommaWindowStart = -1;
    for (let j = 0; j < sub.joins.length; j++) {
      const subJoin = sub.joins[j];
      if (subJoin === undefined) continue;
      if (isCommaJoinBoundary(subJoin)) subCommaWindowStart = j;
      const subVisibleSources = joinStepSources(
        sub,
        j,
        subCommaWindowStart,
        j < subExcludedBaseJoins,
      );
      const subJoinScope = sourcesScope(subVisibleSources);
      const subVisibleAliases = new Set(subVisibleSources.map((source) => source.alias));
      const subJoinForbidden = new Set(subForbidden);
      for (const source of subSources) {
        if (!subVisibleAliases.has(source.alias)) subJoinForbidden.add(source.alias);
      }
      validateJoinOnScope(
        subJoin.left,
        subJoinScope,
        subEnclosing,
        subJoinForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
        localValidatedExprs,
      );
      validateJoinOnScope(
        subJoin.right,
        subJoinScope,
        subEnclosing,
        subJoinForbidden,
        undefined,
        false,
        qualifyOuterInPlace,
        localValidatedExprs,
      );
      if (subJoin.on !== undefined) {
        validateJoinOnScope(
          subJoin.on,
          subJoinScope,
          subEnclosing,
          subJoinForbidden,
          undefined,
          false,
          qualifyOuterInPlace,
          localValidatedExprs,
        );
      }
    }
    for (const source of [sub.base, ...sub.joins]) {
      const sourceEnclosing = sourceOuterScopes(sub, source, subEnclosing);
      if (source.derived !== undefined) {
        validateBlockScope(source.derived, sourceEnclosing, subForbidden, qualifyOuterInPlace);
      }
      source.union?.blocks.forEach((member) =>
        validateBlockScope(member, sourceEnclosing, subForbidden, qualifyOuterInPlace),
      );
      if (source.windowed !== undefined) {
        validateBlockScope(
          source.windowed.block,
          sourceEnclosing,
          subForbidden,
          qualifyOuterInPlace,
        );
      }
      if (source.recursive !== undefined) {
        validateBlockScope(
          source.recursive.base,
          sourceEnclosing,
          subForbidden,
          qualifyOuterInPlace,
        );
        validateBlockScope(
          source.recursive.step,
          sourceEnclosing,
          subForbidden,
          qualifyOuterInPlace,
        );
      }
    }
  };
  const validateJoinOnScope = (
    expr: Expression,
    currentScope: ScopeInfo,
    enclosingScopes: ScopeChain | null,
    forbiddenAliases: ReadonlySet<string>,
    selectAliases?: ReadonlySet<string>,
    qualifyBareInPlace = false,
    qualifyOuterInPlace = false,
    skipExprs?: WeakSet<object>,
    recordExprs?: WeakSet<object>,
  ): void => {
    const chain = pushScope(currentScope, enclosingScopes);
    const allKnown = chain.allKnown;
    const visit = (node: Expression): void => {
      if (skipExprs?.has(node) === true) return;
      recordExprs?.add(node);
      if (node.kind === "column") {
        const idSrc = identifierSource(node);
        const dot = idSrc === undefined ? node.reference.indexOf(".") : -1;
        const qualifier =
          idSrc !== undefined
            ? idSrc.parts.length >= 2
              ? idSrc.parts[0]
              : undefined
            : dot !== -1
              ? node.reference.slice(0, dot)
              : undefined;
        const col =
          idSrc !== undefined
            ? (idSrc.parts.at(-1) ?? node.reference)
            : dot !== -1
              ? node.reference.slice(dot + 1)
              : node.reference;
        if (qualifier !== undefined) {
          const owner = findScopeByAlias(chain, qualifier);
          if (owner === undefined) {
            // The source of a subquery that a rewrite took out of this condition: it joins later.
            if (isMinted(qualifier)) return;
            if ((forbiddenAliases.has(qualifier) || allKnown) && !named(node.reference)) {
              throw new TypeError(`missing FROM-clause entry for table "${qualifier}"`);
            }
            return;
          }
          const cols = owner.byAlias.get(qualifier) ?? [];
          const matches = cols.filter((candidate) => candidate === col).length;
          if (matches === 0) {
            throw new TypeError(`column ${node.reference} does not exist`);
          }
          if (matches > 1) {
            throw new TypeError(`column reference "${col}" is ambiguous`);
          }
          return;
        }
        if (selectAliases?.has(col) === true) return;
        const localOwners = currentScope.byColumn.get(col) ?? [];
        if (localOwners.length > 1) {
          throw new TypeError(`column reference "${col}" is ambiguous`);
        }
        if (localOwners.length === 1 && qualifyBareInPlace && currentScope.allKnown) {
          replaceColumnInPlace(node, currentScope);
          return;
        }
        if (localOwners.length === 0) {
          let resolvedNode: ScopeChain | null = null;
          for (let entry = enclosingScopes; entry !== null; entry = entry.parent) {
            const owners = entry.scope.byColumn.get(col) ?? [];
            if (owners.length === 0) continue;
            if (owners.length > 1) {
              throw new TypeError(`column reference "${col}" is ambiguous`);
            }
            resolvedNode = entry;
            break;
          }
          if (resolvedNode !== null) {
            const resolvedOuter = resolvedNode.scope;
            if (qualifyOuterInPlace && resolvedOuter.allKnown) {
              const replacement: Expression = resolvedOuter.byColumnExpr.get(col)?.[0] ?? {
                kind: "column",
                reference: `${resolvedOuter.byColumn.get(col)?.[0] ?? ""}.${col}`,
              };
              checkShadowedOuterAliases(
                col,
                replacement,
                currentScope,
                enclosingScopes,
                resolvedNode,
              );
              replaceColumnInPlace(node, resolvedOuter);
            }
            return;
          }
          // The alias of a source in scope is its whole row (`expandRowReferences`).
          if (allKnown && findScopeByAlias(chain, entryName(col)) === undefined && !named(col)) {
            throw new TypeError(`column "${col}" does not exist`);
          }
        }
        return;
      }
      if (node.kind === "subquery" || node.kind === "exists") {
        validateBlockScope(
          node.block,
          pushScope(currentScope, enclosingScopes),
          forbiddenAliases,
          qualifyOuterInPlace,
        );
        return;
      }
      if (node.kind === "window") {
        node.partitionBy.forEach(visit);
        node.orderBy.forEach((order) => visit(order.expression));
        if (node.argument !== undefined) visit(node.argument);
        return;
      }
      for (const child of childExpressions(node)) visit(child);
    };
    visit(expr);
  };
  const resolveBlock = (
    block: CompiledQuery,
    outerScopes: ScopeChain | null,
    alreadyValidated = false,
  ): ScopeInfo => {
    const allBlockSources = [block.base, ...block.joins];
    const local = blockScope(block);
    const localValidatedExprs = new WeakSet();
    if (!alreadyValidated) {
      validateBlockRecordedScopes(block, outerScopes, localValidatedExprs);
    }
    const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
    if (scopesOnly) {
      const visitWithScope = (currentScope: ScopeInfo) => {
        const nextOuter = pushScope(currentScope, outerScopes);
        const visitExpr = (expression: Expression): void => {
          if (localValidatedExprs.has(expression)) return;
          if (expression.kind === "subquery" || expression.kind === "exists") {
            resolveBlock(expression.block, nextOuter, false);
            return;
          }
          if (expression.kind === "window") {
            expression.partitionBy.forEach(visitExpr);
            expression.orderBy.forEach((order) => visitExpr(order.expression));
            if (expression.argument !== undefined) visitExpr(expression.argument);
            return;
          }
          forEachChildExpression(expression, visitExpr);
        };
        return visitExpr;
      };
      const visitLocal = visitWithScope(local);
      for (const item of block.select) visitLocal(item.expression);
      for (const predicate of block.predicates) {
        const visitPred = visitWithScope(predicateScope(allBlockSources, local, predicate).scope);
        visitPred(predicate.left);
        visitPred(predicate.right);
      }
      for (const predicate of block.having) {
        visitLocal(predicate.left);
        visitLocal(predicate.right);
      }
      block.groupBy.forEach(visitLocal);
      for (const order of block.orderBy) visitLocal(order.expression);
      let scopeCommaWindowStart = -1;
      for (let i = 0; i < block.joins.length; i++) {
        const join = block.joins[i];
        if (join === undefined) continue;
        if (isCommaJoinBoundary(join)) scopeCommaWindowStart = i;
        if (
          !expressionHasAnySubquery(join.left) &&
          !expressionHasAnySubquery(join.right) &&
          (join.on === undefined || !expressionHasAnySubquery(join.on))
        ) {
          continue;
        }
        const visitJoin = visitWithScope(
          sourcesScope(joinStepSources(block, i, scopeCommaWindowStart, i < excludedBaseJoins)),
        );
        visitJoin(join.left);
        visitJoin(join.right);
        if (join.on !== undefined) visitJoin(join.on);
      }
      for (const source of allBlockSources) {
        const sourceOuter = sourceOuterScopes(block, source, outerScopes);
        if (source.derived !== undefined) resolveBlock(source.derived, sourceOuter, false);
        source.union?.blocks.forEach((member) => resolveBlock(member, sourceOuter, false));
        if (source.windowed !== undefined) resolveBlock(source.windowed.block, sourceOuter, false);
        if (source.recursive !== undefined) {
          resolveBlock(source.recursive.base, sourceOuter, false);
          resolveBlock(source.recursive.step, sourceOuter, false);
        }
      }
      return local;
    }
    const makeRewrite = (currentScope: ScopeInfo, qualifySingleOwner: boolean) => {
      const nextOuter = pushScope(currentScope, outerScopes);
      const rewrite = (expression: Expression): Expression => {
        if (expression.kind === "column") {
          const idSrc = identifierSource(expression);
          const isUnqualified =
            idSrc !== undefined ? idSrc.parts.length === 1 : !expression.reference.includes(".");
          if (isUnqualified) {
            const colName =
              idSrc !== undefined ? (idSrc.parts[0] ?? expression.reference) : expression.reference;
            const localOwners = currentScope.byColumn.get(colName) ?? [];
            if (localOwners.length > 0) {
              if (qualifySingleOwner && localOwners.length === 1) {
                changedReferences.push(colName);
                const expr = currentScope.byColumnExpr.get(colName)?.[0];
                const ownerAlias = localOwners[0] ?? "";
                const replacement: Expression =
                  expr !== undefined
                    ? clonePlanTree(expr)
                    : { kind: "column", reference: `${ownerAlias}.${colName}` };
                if (replacement.kind === "column" && colName.includes(".") && ownerAlias !== "") {
                  rememberIdentifierSource(replacement, [ownerAlias, colName], [true, true]);
                }
                copyJsonCall(expression, replacement);
                return replacement;
              }
              return expression;
            }
            for (let outerNode = outerScopes; outerNode !== null; outerNode = outerNode.parent) {
              const outer = outerNode.scope;
              const aliases = outer.byColumn.get(colName) ?? [];
              if (aliases.length === 0) continue;
              if (aliases.length > 1) {
                throw new TypeError(`column reference "${colName}" is ambiguous`);
              }
              const expr = outer.byColumnExpr.get(colName)?.[0];
              const ownerAlias = aliases[0] ?? "";
              const replacement: Expression =
                expr !== undefined
                  ? clonePlanTree(expr)
                  : { kind: "column", reference: `${ownerAlias}.${colName}` };
              if (replacement.kind === "column" && colName.includes(".") && ownerAlias !== "") {
                rememberIdentifierSource(replacement, [ownerAlias, colName], [true, true]);
              }
              checkShadowedOuterAliases(colName, replacement, currentScope, outerScopes, outerNode);
              changedReferences.push(colName);
              copyJsonCall(expression, replacement);
              return replacement;
            }
            return expression;
          }
        }
        if (expression.kind === "subquery" || expression.kind === "exists") {
          const innerInfo = resolveBlock(
            expression.block,
            nextOuter,
            alreadyValidated || localValidatedExprs.has(expression),
          );
          if (expression.kind === "exists") {
            validateExistsProjection(expression.block, innerInfo, nextOuter);
          }
          return expression;
        }
        if (expression.kind === "window") {
          expression.partitionBy = expression.partitionBy.map(rewrite);
          for (const order of expression.orderBy) order.expression = rewrite(order.expression);
          if (expression.argument !== undefined) expression.argument = rewrite(expression.argument);
          return expression;
        }
        return mapChildExpressions(expression, rewrite);
      };
      return rewrite;
    };
    const rewriteLocal = makeRewrite(local, false);
    // An output that is that very name (`SELECT DISTINCT a`, `SELECT a … GROUP BY a`) moves with it.
    const samePlainName = new Set(
      block.select.flatMap(({ expression, alias }) =>
        expression.kind === "column" && expression.reference === alias ? [alias] : [],
      ),
    );
    for (const item of block.select) item.expression = rewriteLocal(item.expression);
    const hasSubqueries = block.predicates.length > 0 && blockHasSubqueries(block);
    for (const predicate of block.predicates) {
      const { scope: predScope } = predicateScope(allBlockSources, local, predicate);
      const rewritePred = makeRewrite(predScope, predScope.allKnown && hasSubqueries);
      predicate.left = rewritePred(predicate.left);
      predicate.right = rewritePred(predicate.right);
    }
    for (const predicate of block.having) {
      predicate.left = rewriteLocal(predicate.left);
      predicate.right = rewriteLocal(predicate.right);
    }
    // A name alone in GROUP BY or ORDER BY is an output before it is a column of the outer row.
    const outputAliases = new Set(block.select.map((item) => item.alias));
    const namesOutput = (expr: Expression): boolean =>
      expr.kind === "column" &&
      (identifierSource(expr)?.parts.length === 1 ||
        (identifierSource(expr) === undefined && !expr.reference.includes("."))) &&
      outputAliases.has(expr.reference);
    block.groupBy = block.groupBy.map((group) =>
      namesOutput(group) && !(group.kind === "column" && samePlainName.has(group.reference))
        ? group
        : rewriteLocal(group),
    );
    for (const order of block.orderBy) {
      const expr = order.expression;
      if (!isResolvedOrderTarget(expr) && !namesOutput(expr)) order.expression = rewriteLocal(expr);
    }
    let commaWindowStart = -1;
    let incScope: MutableScopeInfo | null = null;
    let incForbidden: Set<string> | null = null;
    let incJoinCount = 0;
    let allBlockAliasesUnique = true;
    const allBlockAliasSet = new Set<string>();
    if (block.joins.length > 0) {
      for (const source of allBlockSources) {
        if (allBlockAliasSet.has(source.alias)) {
          allBlockAliasesUnique = false;
          break;
        }
        allBlockAliasSet.add(source.alias);
      }
    }
    for (let i = 0; i < block.joins.length; i++) {
      const join = block.joins[i];
      if (join === undefined) continue;
      if (isCommaJoinBoundary(join)) {
        commaWindowStart = i;
      }
      const excludeBase = i < excludedBaseJoins;
      const hasRecordedAliases =
        scopedAliasesSet(join) !== undefined ||
        (join.on !== undefined && scopedAliasesSet(join.on) !== undefined);
      const standardPrefix = commaWindowStart < 0 && !excludeBase && !hasRecordedAliases;
      let joinScope: ScopeInfo;
      let visibleSources: readonly TableSource[] | null = null;
      if (standardPrefix) {
        if (incScope === null) {
          incScope = createEmptyScope();
          addSourceToScope(incScope, block.base);
          if (allBlockAliasesUnique) {
            incForbidden = new Set(allBlockAliasSet);
            incForbidden.delete(block.base.alias);
          }
          incJoinCount = 0;
        }
        while (incJoinCount <= i) {
          const stepJoin = block.joins[incJoinCount];
          if (stepJoin !== undefined) {
            addSourceToScope(incScope, stepJoin);
            incForbidden?.delete(stepJoin.alias);
          }
          incJoinCount++;
        }
        joinScope = incScope;
      } else {
        visibleSources = joinStepSources(block, i, commaWindowStart, excludeBase);
        joinScope = sourcesScope(visibleSources);
      }
      const hasSubqueryInOn =
        (join.on !== undefined && expressionHasAnySubquery(join.on)) ||
        expressionHasAnySubquery(join.left) ||
        expressionHasAnySubquery(join.right);
      const qualifyUnambiguous =
        joinScope.allKnown &&
        (excludeBase || commaWindowStart >= 0 || (hasSubqueryInOn && i < block.joins.length - 1));
      const rewriteJoin = makeRewrite(joinScope, qualifyUnambiguous);
      join.left = rewriteJoin(join.left);
      join.right = rewriteJoin(join.right);
      if (join.on !== undefined) {
        join.on = rewriteJoin(join.on);
      }
      if (
        !alreadyValidated &&
        (hasSubqueryInOn || excludeBase || commaWindowStart >= 0 || i < block.joins.length - 1) &&
        !(
          localValidatedExprs.has(join.left) &&
          localValidatedExprs.has(join.right) &&
          (join.on === undefined || localValidatedExprs.has(join.on))
        )
      ) {
        let forbiddenAliases: ReadonlySet<string>;
        if (standardPrefix && incForbidden !== null) {
          forbiddenAliases = incForbidden;
        } else {
          const vs = visibleSources ?? joinStepSources(block, i, commaWindowStart, excludeBase);
          const visibleAliases = new Set(vs.map((source) => source.alias));
          const forbidden = new Set<string>();
          for (const source of allBlockSources) {
            if (!visibleAliases.has(source.alias)) forbidden.add(source.alias);
          }
          forbiddenAliases = forbidden;
        }
        validateJoinOnScope(
          join.left,
          joinScope,
          outerScopes,
          forbiddenAliases,
          undefined,
          false,
          false,
          localValidatedExprs,
        );
        validateJoinOnScope(
          join.right,
          joinScope,
          outerScopes,
          forbiddenAliases,
          undefined,
          false,
          false,
          localValidatedExprs,
        );
        if (join.on !== undefined) {
          validateJoinOnScope(
            join.on,
            joinScope,
            outerScopes,
            forbiddenAliases,
            undefined,
            false,
            false,
            localValidatedExprs,
          );
        }
      }
    }
    for (const source of [block.base, ...block.joins]) {
      const sourceOuter = sourceOuterScopes(block, source, outerScopes);
      if (source.derived !== undefined) resolveBlock(source.derived, sourceOuter, alreadyValidated);
      source.union?.blocks.forEach((member) => resolveBlock(member, sourceOuter, alreadyValidated));
      if (source.windowed !== undefined) {
        resolveBlock(source.windowed.block, sourceOuter, alreadyValidated);
      }
      if (source.recursive !== undefined) {
        resolveBlock(source.recursive.base, sourceOuter, alreadyValidated);
        resolveBlock(source.recursive.step, sourceOuter, alreadyValidated);
      }
    }
    return local;
  };
  resolveBlock(qualified, null);
  return changedReferences.length > 0 ? qualified : plan;
}

/** Every source alias in the tree, and whether it still needs to diagnose a deferred cast. */
function collectPlanAliases(block: CompiledQuery, aliases: Set<string>): boolean {
  let invalidCast = needsTypeAnalysis(block);
  aliases.add(block.base.alias);
  for (const join of block.joins) aliases.add(join.alias);
  const visitBlock = (nested: CompiledQuery): void => {
    if (collectPlanAliases(nested, aliases)) invalidCast = true;
  };
  const visitExpression = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitBlock(expression.block);
      return;
    }
    if (!invalidCast && expression.kind === "call" && expression.name === "CAST") {
      const target = expression.arguments[1];
      if (target?.kind === "literal" && invalidNumericTarget(target.value) !== undefined)
        invalidCast = true;
    }
    forEachChildExpression(expression, visitExpression);
  };
  forEachBlockExpression(block, visitExpression);
  forEachNestedBlock(block, visitBlock);
  return invalidCast;
}

function optimizeBlock(
  block: CompiledQuery,
  nextCorrelationAlias: NextAlias,
  rewriteProjections: boolean,
  isTopLevel: boolean,
): void {
  if (!rewriteProjections) requireTypeAnalysis(block);
  chargeRewriteClones(() => {
    decorrelateLateralSources(block, isTopLevel, nextCorrelationAlias);
    // Decorrelation can drop an EXISTS projection. Let binding diagnose all its expressions.
    if (rewriteProjections) decorrelateBlock(block, nextCorrelationAlias);
  });
  const transparentChild = isTopLevel ? transparentProjectionSource(block)?.inner : undefined;
  // A LATERAL source kept for the pass with resolved names still reads this block's columns.
  const deferred = new Set(
    block.joins.filter((join) => join.lateral === true).map((join) => join.derived),
  );
  forEachNestedBlock(block, (nested) => {
    if (deferred.has(nested)) return;
    optimizeBlock(
      nested,
      nextCorrelationAlias,
      rewriteProjections,
      isTopLevel && nested === transparentChild,
    );
  });
  const optimizeExpressionBlock = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (nextCorrelationAlias.deferred.has(expression.block)) return;
      if (deferUnresolvedQuotedDotted(expression.block, nextCorrelationAlias)) return;
      const outside = nextCorrelationAlias.inSubquery ?? false;
      nextCorrelationAlias.inSubquery = true;
      optimizeBlock(expression.block, nextCorrelationAlias, rewriteProjections, false);
      nextCorrelationAlias.inSubquery = outside;
      return;
    }
    forEachChildExpression(expression, optimizeExpressionBlock);
  };
  forEachBlockExpression(block, optimizeExpressionBlock);
  // Binding needs the original FROM, target list, and predicates in their SQL scopes. For
  // example, pushing a WHERE predicate into a derived table can make it mask a later FROM error.
  if (!rewriteProjections) return;
  extractJoinKeys(block, nextCorrelationAlias.resolvedNames);
  normalizeBooleanPredicates(block);
  coalesceOrEqualityLists(block);
  propagateJoinKeyConstants(block);
  if (block.predicates.length > 1) {
    block.predicates = promoteConstantErrorPredicates(block.predicates);
  }
  pushPredicatesIntoDerived(block, nextCorrelationAlias.resolvedNames);
  pruneDerivedProjections(block);
  combineDerivedLimit(block);
}

/**
 * Converts correlated LATERAL derived tables into ordinary set-at-a-time joins. The inner
 * block's correlation predicates become join keys; its grouping, per-row ordering, and LIMIT
 * are kept by grouping on the keys and ranking within them, the same way a correlated scalar
 * subquery is rewritten:
 *
 * - `GROUP BY` gains the equality keys, so each outer row still sees only its own group.
 * - A global aggregate (`SELECT COUNT(*) …` with no GROUP BY) always yields one row per outer
 *   row, so the join becomes a left join and the outer block reads each aggregate through
 *   `CASE WHEN <key> IS NULL THEN <empty value> ELSE <column> END`: COUNT reads 0, others NULL.
 * - `ORDER BY … LIMIT` becomes a row number partitioned by the keys, filtered to the window.
 *
 * Without grouping or LIMIT a range correlation (`o.amount > c.threshold`) is a plain join too.
 * Everything else, a range with grouping or LIMIT for one, needs the outer values inside the
 * subquery: lateral-probes.ts.
 */
function decorrelateLateralSources(
  block: CompiledQuery,
  isTopLevel: boolean,
  nextAlias: NextAlias,
): void {
  if (block.base.lateral === true) {
    throw new TypeError("LATERAL needs a source to its left");
  }
  const available = new Set([block.base.alias]);
  const rewritten = new Map<JoinPlan, RewrittenLateral>();
  const joinsAcrossCommas =
    nextAlias.resolvedNames && block.joins.some((join) => join.lateral === true);
  let lateralSequence = 0;
  for (let index = 0; index < block.joins.length; index++) {
    const join = block.joins[index];
    if (join === undefined) continue;
    // The join condition of a rewritten source reads sources before a comma as well. The scopes of
    // the query's own ON conditions are checked by now.
    if (joinsAcrossCommas) clearCommaJoinBoundary(join);
    if (join.lateral !== true) {
      available.add(join.alias);
      continue;
    }
    const derived = join.derived;
    if (derived === undefined) {
      delete join.lateral;
      throw new TypeError("LATERAL requires a derived query");
    }
    if (!nextAlias.resolvedNames) {
      // Names, wildcards and view bodies are not bound yet: any of them may be an outer column, and
      // a view may call a volatile function. The pass over the bound query rewrites the source.
      available.add(join.alias);
      bindWildcardsLater(derived);
      continue;
    }
    if (!blockReferencesOutside(derived)) {
      delete join.lateral;
      available.add(join.alias);
      continue;
    }
    refuseSharedCtesOver(derived, available);
    // An ORDER BY over an unselected expression parses as a projection over the ordered block;
    // the correlation, grouping, and ranking live in that inner block, and the projection is
    // widened afterwards so the join can reach the key columns it adds.
    const wrapper = transparentProjectionSource(derived, { allowRenames: true });
    const inner = wrapper?.inner ?? derived;
    const cross =
      (join.on?.kind === "condition" &&
        join.on.operator === "=" &&
        join.on.left.kind === "literal" &&
        join.on.left.value === 1 &&
        join.on.right.kind === "literal" &&
        join.on.right.value === 1) ||
      (join.on?.kind === "literal" && join.on.value === true);
    const laterNullExtends = block.joins.slice(index + 1).some((later) => later.full === true);
    if (
      isLateralProbesForced() ||
      lateralNeedsProbes(block, join, derived, inner, available, cross, laterNullExtends)
    ) {
      delete join.lateral;
      const { limitParameter, offsetParameter } = inner;
      assertParameterizedLateralBounds(block, join, derived, inner, cross, isTopLevel);
      index = shareLateralPrefix(block, index, inner, available, rewritten, nextAlias, isTopLevel);
      const keys = probeLateralSource(block, index, inner, cross, available, rewritten, nextAlias);
      available.add(join.alias);
      setLateralConditions(
        block,
        join,
        cross,
        keys.map((key) => key.condition),
        lateralBoundValidation(
          keys.map((key) => key.outer),
          limitParameter,
          offsetParameter,
        ),
      );
      continue;
    }
    recordLateralEqualityDecorrelated();
    const grouped = inner.groupBy.length > 0;
    const globalAggregate =
      !grouped &&
      inner.select.some((item) => containsAggregateCall(item.expression)) &&
      inner.having.length === 0;
    delete join.lateral;
    rewritten.set(join, { removes: join.kind === "inner" && !globalAggregate, repeats: false });
    const keys = extractCorrelation(inner, available, "LATERAL", true);
    const ranked = blockHasRowWindow(inner);
    // Lowering checks the types of a key that partitions rows, by its name.
    const partitions = grouped || globalAggregate || ranked || inner.having.length > 0;
    const keyKind = !partitions ? "lateral row key" : "lateral key";
    const keyAliases = keys.map((_, index) => mint(keyKind, index + 1));
    const lateralLimitParameter = ranked ? inner.limitParameter : undefined;
    const lateralOffsetParameter = ranked ? inner.offsetParameter : undefined;
    if (globalAggregate && ranked) {
      throw new TypeError(
        "Correlated LATERAL aggregates without GROUP BY cannot use LIMIT or OFFSET",
      );
    }
    if (ranked && blockHasVolatileOrSequenceCall(derived)) {
      throw new TypeError(
        "Volatile or sequence expressions are not supported in correlated LATERAL queries with LIMIT or OFFSET",
      );
    }
    if (ranked && (hasAnonymousExpressionSteal(derived) || hasAnonymousExpressionSteal(inner))) {
      throw new TypeError(
        "Correlated LATERAL queries with LIMIT or OFFSET are not supported when an anonymous expression precedes an explicit expression alias",
      );
    }
    if (ranked) assertParameterizedLateralBounds(block, join, derived, inner, cross, isTopLevel);
    if (grouped || globalAggregate || ranked || inner.having.length > 0) {
      if (!keys.every((key) => key.operator === "=")) {
        throw new TypeError(
          "Correlated LATERAL queries with grouping, HAVING, ORDER BY, or LIMIT need equality correlations",
        );
      }
      if (inner.having.length > 0 && !grouped) {
        throw new TypeError("HAVING in a correlated LATERAL query needs GROUP BY");
      }
    }
    if (grouped || globalAggregate) {
      for (const key of keys) inner.groupBy.push(clonePlanTree(key.inner));
    }
    keys.forEach((key, index) => {
      inner.select.push({ expression: key.inner, alias: keyAliases[index] ?? "" });
    });
    if (ranked) {
      lateralSequence += 1;
      const rankedRows = rankLateralRows(inner, keyAliases, lateralSequence);
      if (wrapper === undefined) join.derived = rankedRows;
      else derived.base.derived = rankedRows;
    } else {
      inner.orderBy = [];
    }
    // An item that is more than an aggregate is computed above the join, from a column for each
    // aggregate it reads. The keys, which are columns, stay below.
    const joinedItems = new Map<
      CompiledQuery["select"][number],
      { expression: Expression; aliases: string[] }
    >();
    const hiddenAliases = [...keyAliases];
    if (globalAggregate) {
      for (const item of [...inner.select]) {
        if (isAggregateOutput(item.expression) || item.expression.kind === "column") continue;
        const aliases = aggregateOutputs(item.expression).map((expression) => {
          const alias = correlationInputAlias(hiddenAliases.length);
          inner.select.push({ expression: clonePlanTree(expression), alias });
          hiddenAliases.push(alias);
          return alias;
        });
        joinedItems.set(item, { expression: clonePlanTree(item.expression), aliases });
      }
    }
    if (wrapper !== undefined) {
      for (const alias of hiddenAliases) {
        derived.select.push({
          expression: { kind: "column", reference: `${derived.base.alias}.${alias}` },
          alias,
        });
      }
    }
    if (join.columnAliases !== undefined && hiddenAliases.length > 0) {
      join.columnAliases = [...join.columnAliases, ...hiddenAliases];
    }
    if (globalAggregate) {
      if (!cross) {
        throw new TypeError(
          "A correlated LATERAL aggregate without GROUP BY needs ON TRUE or a comma join",
        );
      }
      join.kind = "left";
      keepRowOf(block, join.alias);
      const keyReference: Expression = {
        kind: "column",
        reference: `${join.alias}.${keyAliases[0] ?? ""}`,
      };
      const replacements = new Map<string, Expression>();
      const visibleOuter = new Map<string, string>();
      for (let pos = 0; pos < derived.select.length; pos++) {
        const item = derived.select[pos];
        if (item === undefined) continue;
        // Only a wrapper's items name the inner outputs: an inner item may read a table column
        // that has the name of an output (`SELECT count(*) AS id … WHERE id = o.k`).
        const innerRef =
          wrapper !== undefined && item.expression.kind === "column"
            ? item.expression.reference
            : item.alias;
        visibleOuter.set(innerRef, join.columnAliases?.[pos] ?? item.alias);
      }
      for (const item of inner.select) {
        const outerAlias = visibleOuter.get(item.alias);
        if (outerAlias === undefined) continue;
        const joined = joinedItems.get(item);
        if (joined !== undefined) {
          replacements.set(
            `${join.alias}.${outerAlias}`,
            overJoinedAggregates(
              joined.expression,
              (index) => ({
                kind: "column",
                reference: `${join.alias}.${joined.aliases[index] ?? ""}`,
              }),
              new Set(),
            ),
          );
          continue;
        }
        // Only COUNT has a value over no rows; every other column of the join is NULL there.
        if (item.expression.kind !== "call" || item.expression.name !== "COUNT") continue;
        const otherwise: Expression = { kind: "column", reference: `${join.alias}.${outerAlias}` };
        if (outerAlias.includes(".")) {
          rememberIdentifierSource(otherwise, [join.alias, outerAlias], [true, true]);
        }
        replacements.set(`${join.alias}.${outerAlias}`, {
          kind: "case",
          branches: [
            {
              when: {
                kind: "condition",
                operator: "IS NULL",
                left: clonePlanTree(keyReference),
                right: { kind: "literal", value: null },
              },
              then: { kind: "literal", value: 0 },
            },
          ],
          otherwise,
        });
      }
      if (replacements.size > 0) {
        replaceOuterReferences(block, join.alias, replacements, nextAlias.tableColumns, index);
      }
    }
    setLateralConditions(
      block,
      join,
      cross,
      keys.map((key, index) => ({
        kind: "condition",
        operator: reverseComparison(key.operator),
        left: key.outer,
        right: { kind: "column", reference: `${join.alias}.${keyAliases[index] ?? ""}` },
      })),
      lateralBoundValidation(
        keys.map((key) => key.outer),
        lateralLimitParameter,
        lateralOffsetParameter,
      ),
    );
    available.add(join.alias);
  }
}

/**
 * Makes the whole row of `alias` one that is always there, wherever `block` reads it. An aggregate
 * without GROUP BY gives a row for no input too, also where its LEFT JOIN finds no group.
 */
function keepRowOf(block: CompiledQuery, alias: string): void {
  // An entry of the same alias hides this one in the query it stands in.
  const visitNested = (nested: CompiledQuery): void => {
    if (![nested.base, ...nested.joins].some((source) => source.alias === alias))
      keepRowOf(nested, alias);
  };
  const visit = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitNested(expression.block);
      return;
    }
    if (rowObjectSource(expression) === alias) rememberJsonCall(expression, "ROW_VALUE");
    forEachChildExpression(expression, visit);
  };
  forEachBlockExpression(block, visit);
  forEachNestedBlock(block, visitNested);
}

/**
 * Whether a LATERAL subquery needs the outer values in a source of its own (lateral-probes.ts):
 * its rows are not the inner rows grouped, numbered or joined by equal keys.
 */
function lateralNeedsProbes(
  block: CompiledQuery,
  join: JoinPlan,
  derived: CompiledQuery,
  inner: CompiledQuery,
  available: ReadonlySet<string>,
  cross: boolean,
  laterNullExtends = false,
): boolean {
  if (!canExtractCorrelation(inner, available, "LATERAL", true)) return true;
  const grouped = inner.groupBy.length > 0;
  const ranked = blockHasRowWindow(inner);
  const aggregate =
    !grouped &&
    (inner.having.length > 0 ||
      inner.select.some((item) => containsAggregateCall(item.expression)));
  if (!grouped && !aggregate && !ranked) return false;
  // A later FULL outer join can null-extend this LATERAL row; computing the empty-group value
  // inside the probed derived subquery keeps outer-join NULLs distinct from empty groups.
  if (aggregate && (ranked || inner.having.length > 0 || !cross || laterNullExtends)) return true;
  // Ranked LATERALs with a column list still to apply or anonymous-expression alias shadowing are
  // handled directly by probe decorrelation without failing the equality shortcut. A list that is
  // applied already is a rename, which the equality shortcut reads through.
  if (
    ranked &&
    (join.columnAliases !== undefined ||
      hasAnonymousExpressionSteal(derived) ||
      hasAnonymousExpressionSteal(inner))
  ) {
    return true;
  }
  const keys = extractCorrelation(clonePlanTree(inner), available, "LATERAL", true);
  return keys.some(
    (key) =>
      key.operator !== "=" ||
      (activeCompatiblePartitionKey !== undefined &&
        !activeCompatiblePartitionKey(block, key.outer, inner, key.inner)),
  );
}

/** Leaves every `*` in `block` for `bindNativePendingSelectShapes`, which knows the columns. */
function bindWildcardsLater(block: CompiledQuery): void {
  if (
    block.base.union === undefined &&
    block.pendingSelectShape === undefined &&
    block.select.some((item) => item.expression.kind === "wildcard")
  )
    block.pendingSelectShape = { distinct: false };
  forEachNestedBlock(block, bindWildcardsLater);
}

/** Refuses the parameterized LIMIT and OFFSET whose errors could not be raised as PostgreSQL's. */
function assertParameterizedLateralBounds(
  block: CompiledQuery,
  join: JoinPlan,
  derived: CompiledQuery,
  inner: CompiledQuery,
  cross: boolean,
  isTopLevel: boolean,
): void {
  if (inner.limitParameter === undefined && inner.offsetParameter === undefined) return;
  if (!isTopLevel || !isSafeParameterizedLateralOuter(block, join, cross)) {
    throw new TypeError(
      "Correlated LATERAL queries with parameterized LIMIT or OFFSET are supported only for simple top-level single-table queries with CROSS JOIN or ON TRUE",
    );
  }
  if (!isSafeParameterizedLateralBlock(derived, inner)) {
    throw new TypeError(
      "Correlated LATERAL queries with parameterized LIMIT or OFFSET are not supported with complex expressions",
    );
  }
  if (
    block.select.some(isAnonymousExpressionItem) ||
    derived.select.some(isAnonymousExpressionItem) ||
    inner.select.some(isAnonymousExpressionItem)
  ) {
    throw new TypeError(
      "Correlated LATERAL queries with parameterized LIMIT or OFFSET are not supported with unnamed output expressions",
    );
  }
  if (
    hasRepeatedOutputAlias(block) ||
    hasRepeatedOutputAlias(derived) ||
    hasRepeatedOutputAlias(inner)
  ) {
    throw new TypeError(
      "Correlated LATERAL queries with parameterized LIMIT or OFFSET are not supported with duplicate output column names",
    );
  }
}

/** The condition that raises a negative LIMIT or OFFSET parameter once an outer row exists. */
function lateralBoundValidation(
  outer: readonly Expression[],
  limitParameter: number | undefined,
  offsetParameter: number | undefined,
): Expression | undefined {
  if (outer.length === 0) return undefined;
  if (limitParameter === undefined && offsetParameter === undefined) return undefined;
  return {
    kind: "condition",
    operator: "=",
    left: {
      kind: "case",
      branches: [
        {
          when: outer
            .map<Expression>((expression) => ({
              kind: "condition",
              operator: "IS NULL",
              left: clonePlanTree(expression),
              right: { kind: "literal", value: null },
            }))
            .reduce((left, right) => ({ kind: "logical", operator: "and", left, right })),
          then: { kind: "literal", value: 1 },
        },
      ],
      otherwise: { kind: "literal", value: 1 },
    },
    right: guardParameterizedScalarBounds(
      { kind: "literal", value: 1 },
      limitParameter,
      offsetParameter,
    ),
  };
}

/** Joins a rewritten LATERAL source by its correlation, its own ON and its bounds' check. */
function setLateralConditions(
  block: CompiledQuery,
  join: JoinPlan,
  cross: boolean,
  correlations: readonly Expression[],
  boundValidation: Expression | undefined,
): void {
  const original = cross
    ? undefined
    : (join.on ?? {
        kind: "condition" as const,
        operator: "=" as const,
        left: join.left,
        right: join.right,
      });
  if (boundValidation?.kind === "condition" && join.kind !== "inner") {
    block.predicates.push({
      left: boundValidation.left,
      operator: "=",
      right: boundValidation.right,
    });
  }
  const conditions = [
    ...correlations,
    ...(original === undefined ? [] : [original]),
    ...(boundValidation !== undefined && join.kind === "inner" ? [boundValidation] : []),
  ];
  const first = conditions[0];
  if (first === undefined) throw new Error("LATERAL correlation condition is missing");
  if (conditions.length === 1 && first.kind === "condition" && first.operator === "=") {
    join.left = first.left;
    join.right = first.right;
    delete join.on;
    return;
  }
  join.left = { kind: "literal", value: null };
  join.right = { kind: "literal", value: null };
  join.on = conditions.slice(1).reduce<Expression>(
    (combined, condition) => ({
      kind: "logical",
      operator: "and",
      left: combined,
      right: condition,
    }),
    first,
  );
}

function hasAnonymousExpressionSteal(block: CompiledQuery): boolean {
  let sawAnonymous = false;
  for (const item of block.select) {
    if (isMinted(item.alias)) continue;
    const sep = item.alias.indexOf(NUL);
    const base = sep >= 0 ? item.alias.slice(0, sep) : item.alias;
    if (base !== "expression") continue;
    if (isAnonymousExpressionItem(item)) {
      sawAnonymous = true;
    } else if (sawAnonymous) {
      return true;
    }
  }
  return false;
}

function hasRepeatedOutputAlias(block: CompiledQuery): boolean {
  const seen = new Set<string>();
  const pgSeen = new Set<string>();
  for (const item of block.select) {
    if (isMinted(item.alias)) continue;
    const sep = item.alias.indexOf(NUL);
    const base = sep >= 0 ? item.alias.slice(0, sep) : item.alias;
    if (seen.has(base)) return true;
    seen.add(base);
    // Minnow assigns the internal alias `"expression"` to anonymous non-column items (such as
    // literals), whereas PostgreSQL names them `"?column?"`. Use exact parse-time provenance so
    // `AS "?column?", 42` is detected as a duplicate while `AS "?column?", 42 AS expression` stays
    // distinct.
    const pgName = isAnonymousExpressionItem(item) ? "?column?" : base;
    if (pgSeen.has(pgName)) return true;
    pgSeen.add(pgName);
  }
  return false;
}

function isPlainTableSource(source: TableSource): boolean {
  return (
    source.noFrom !== true &&
    source.workTable !== true &&
    source.derived === undefined &&
    source.union === undefined &&
    source.recursive === undefined &&
    source.windowed === undefined &&
    source.columnAliases === undefined
  );
}

function isSafeOuterLateralWherePredicate(
  predicate: Predicate,
  outerAlias: string,
  lateralAlias: string,
): boolean {
  const isOuterCol = (expr: Expression): boolean => {
    if (expr.kind !== "column") return false;
    const dot = expr.reference.indexOf(".");
    if (dot <= 0) return false;
    const prefix = expr.reference.slice(0, dot);
    return prefix === outerAlias && prefix !== lateralAlias;
  };
  const isSimpleNonNullLiteral = (expr: Expression): boolean =>
    expr.kind === "literal" &&
    expr.value !== null &&
    expr.decimal !== true &&
    expr.timestamp !== true;
  if (predicate.operator === "IS NULL" || predicate.operator === "IS NOT NULL") {
    return isOuterCol(predicate.left);
  }
  if (
    predicate.operator === "=" ||
    predicate.operator === "!=" ||
    predicate.operator === "<>" ||
    predicate.operator === "<" ||
    predicate.operator === "<=" ||
    predicate.operator === ">" ||
    predicate.operator === ">="
  ) {
    return (
      (isOuterCol(predicate.left) && isSimpleNonNullLiteral(predicate.right)) ||
      (isSimpleNonNullLiteral(predicate.left) && isOuterCol(predicate.right))
    );
  }
  return false;
}

function isSafeParameterizedLateralOuter(
  block: CompiledQuery,
  join: JoinPlan,
  cross: boolean,
): boolean {
  if (!cross) return false;
  if (join.kind !== "inner" && join.kind !== "left") return false;
  if (join.full === true) return false;
  if (block.joins.length !== 1) return false;
  if (!isPlainTableSource(block.base)) return false;
  if (
    block.groupBy.length > 0 ||
    block.having.length > 0 ||
    block.limit !== undefined ||
    block.offset !== undefined ||
    block.limitParameter !== undefined ||
    block.offsetParameter !== undefined
  ) {
    return false;
  }
  if (block.predicates.length > 1) return false;
  for (const predicate of block.predicates) {
    if (!isSafeOuterLateralWherePredicate(predicate, block.base.alias, join.alias)) {
      return false;
    }
  }
  for (const item of block.select) {
    if (!isSafeParameterizedLateralExpr(item.expression)) return false;
  }
  for (const order of block.orderBy) {
    if (!isSafeParameterizedLateralExpr(order.expression)) return false;
  }
  return true;
}

const SAFE_LATERAL_CONDITION_OPERATORS = new Set<string>([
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
  "IS TRUE",
  "IS FALSE",
  "IS NOT TRUE",
  "IS NOT FALSE",
]);

/**
 * True when an expression inside a correlated LATERAL block with parameterized LIMIT/OFFSET is
 * guaranteed free of volatility, sequence side effects, and runtime errors (such as division by
 * zero or failing casts), so eager per-key ranking before window filtering preserves PostgreSQL
 * evaluation order.
 */
function isSafeParameterizedLateralExpr(expression: Expression): boolean {
  switch (expression.kind) {
    case "column":
    case "wildcard":
    case "literal":
      return true;
    case "not":
      return isSafeParameterizedLateralExpr(expression.operand);
    case "logical":
      return (
        isSafeParameterizedLateralExpr(expression.left) &&
        isSafeParameterizedLateralExpr(expression.right)
      );
    case "condition":
      return (
        SAFE_LATERAL_CONDITION_OPERATORS.has(expression.operator) &&
        isSafeParameterizedLateralExpr(expression.left) &&
        isSafeParameterizedLateralExpr(expression.right)
      );
    default:
      return false;
  }
}

function isSafeParameterizedLateralBlock(derived: CompiledQuery, inner: CompiledQuery): boolean {
  if (
    !isPlainTableSource(inner.base) ||
    inner.joins.length > 0 ||
    inner.groupBy.length > 0 ||
    inner.having.length > 0 ||
    inner.distinctWildcard === true ||
    derived.distinctWildcard === true ||
    inner.pendingSelectShape?.distinct === true ||
    derived.pendingSelectShape?.distinct === true
  ) {
    return false;
  }
  const checkBlock = (block: CompiledQuery): boolean => {
    for (const predicate of block.predicates) {
      if (!SAFE_LATERAL_CONDITION_OPERATORS.has(predicate.operator)) return false;
    }
    for (const predicate of block.having) {
      if (!SAFE_LATERAL_CONDITION_OPERATORS.has(predicate.operator)) return false;
    }
    const state = { safe: true };
    forEachBlockExpression(block, (expression) => {
      if (state.safe && !isSafeParameterizedLateralExpr(expression)) state.safe = false;
    });
    return state.safe;
  };
  return checkBlock(derived) && (derived === inner || checkBlock(inner));
}

/**
 * Wraps a LATERAL inner block whose ORDER BY/LIMIT apply per outer row: the block's order
 * expressions project as hidden columns, a row number (RANK for WITH TIES) partitioned by the
 * correlation keys ranks them, and a filtering block keeps the requested window. The result
 * exposes the inner block's own aliases, so the outer query's references still resolve.
 */
function guardNonNegativeParameter(
  parameter: number | undefined,
  condition: Expression,
): Expression {
  if (parameter === undefined) return condition;
  return {
    kind: "case",
    branches: [
      {
        when: {
          kind: "condition",
          operator: "<",
          left: { kind: "parameter", index: parameter },
          right: { kind: "literal", value: 0 },
        },
        then: { kind: "literal", value: false },
      },
    ],
    otherwise: condition,
  };
}

function rowWindowBoundPredicates(
  rowNumber: Expression,
  limit: number | undefined,
  limitParameter: number | undefined,
  offset: number | undefined,
  offsetParameter: number | undefined,
): Predicate[] {
  const offsetExpression: Expression =
    offsetParameter === undefined
      ? { kind: "literal", value: offset ?? 0 }
      : {
          kind: "call",
          name: "COALESCE",
          arguments: [
            { kind: "parameter", index: offsetParameter },
            { kind: "literal", value: 0 },
          ],
        };
  const predicates: Predicate[] = [];
  if ((offset ?? 0) > 0 || offsetParameter !== undefined) {
    const gtOffset: Expression = {
      kind: "condition",
      operator: ">",
      left: clonePlanTree(rowNumber),
      right: clonePlanTree(offsetExpression),
    };
    if (offsetParameter === undefined) {
      predicates.push({
        left: clonePlanTree(rowNumber),
        operator: ">",
        right: clonePlanTree(offsetExpression),
      });
    } else {
      // Drop all rows when $offset < 0 so MINNOW_SINGLE_VALUE never raises a spurious 21000
      // before the lazy bound-validation initPlan raises 2201X.
      predicates.push({
        left: guardNonNegativeParameter(offsetParameter, gtOffset),
        operator: "IS TRUE",
        right: { kind: "literal", value: true },
      });
    }
  }
  if (limit !== undefined || limitParameter !== undefined) {
    if (
      limitParameter === undefined &&
      offsetParameter === undefined &&
      (offset === undefined || (limit ?? 0) + offset <= Number.MAX_SAFE_INTEGER)
    ) {
      // Keep constant `rowNumber <= offset + limit` as a direct literal comparison so the
      // executor's window top-K optimization (`rankingBounds`) continues to match it.
      predicates.push({
        left: clonePlanTree(rowNumber),
        operator: "<=",
        right: { kind: "literal", value: (offset ?? 0) + (limit ?? 0) },
      });
    } else {
      const limitExpression: Expression =
        limitParameter === undefined
          ? { kind: "literal", value: limit ?? 0 }
          : { kind: "parameter", index: limitParameter };
      // `rowNumber >= 1` and guarded `offset >= 0`, so `rowNumber - offset` stays inside
      // INT8 even when `offset` or `limit` is INT8_MAX, and `INT8_MIN` never overflows.
      const relativeRow: Expression =
        offset === undefined && offsetParameter === undefined
          ? clonePlanTree(rowNumber)
          : {
              kind: "binary",
              operator: "-",
              left: clonePlanTree(rowNumber),
              right: clonePlanTree(offsetExpression),
            };
      const withinLimit: Expression =
        limitParameter === undefined
          ? {
              kind: "condition",
              operator: "<=",
              left: relativeRow,
              right: limitExpression,
            }
          : {
              // PostgreSQL treats LIMIT NULL as no upper bound.
              kind: "logical",
              operator: "or",
              left: {
                kind: "condition",
                operator: "IS NULL",
                left: clonePlanTree(limitExpression),
                right: { kind: "literal", value: null },
              },
              right: {
                kind: "condition",
                operator: "<=",
                left: relativeRow,
                right: clonePlanTree(limitExpression),
              },
            };
      const guarded = guardNonNegativeParameter(
        limitParameter,
        guardNonNegativeParameter(offsetParameter, withinLimit),
      );
      if (limitParameter === undefined && offsetParameter === undefined) {
        predicates.push({
          left: relativeRow,
          operator: "<=",
          right: limitExpression,
        });
      } else {
        predicates.push({
          left: guarded,
          operator: "IS TRUE",
          right: { kind: "literal", value: true },
        });
      }
    }
  }
  return predicates;
}

export function rankLateralRows(
  inner: CompiledQuery,
  keyAliases: readonly string[],
  sequence: number,
): CompiledQuery {
  if (
    inner.limitWithTies === true &&
    ((inner.offset ?? 0) > 0 || inner.offsetParameter !== undefined)
  ) {
    throw new TypeError("Correlated subqueries with OFFSET and WITH TIES are not supported");
  }
  // An order term that names one of the block's own output aliases (the parser's hidden
  // "(order n)" projections included) ranks on that column; any other term projects as a
  // hidden column of its own.
  const selectAliases = new Set(inner.select.map((item) => item.alias));
  const baseAlias = (alias: string): string => {
    const sep = alias.indexOf(NUL);
    return sep > 0 ? alias.slice(0, sep) : alias;
  };
  const orderAliases = inner.orderBy.map((order, index) => {
    const orderExpr = order.expression;
    if (orderExpr.kind === "column") {
      if (isResolvedOrderTarget(orderExpr) || isMinted(orderExpr.reference)) {
        if (selectAliases.has(orderExpr.reference)) {
          return orderExpr.reference;
        }
      } else {
        const idSource = identifierSource(orderExpr);
        const isUnqualified =
          idSource !== undefined ? idSource.parts.length === 1 : !orderExpr.reference.includes(".");
        if (isUnqualified) {
          const matches = inner.select.filter(
            (item) =>
              !isAnonymousExpressionItem(item) && baseAlias(item.alias) === orderExpr.reference,
          );
          if (matches.length === 1 && matches[0] !== undefined) {
            return matches[0].alias;
          }
          if (matches.length > 1 && matches[0] !== undefined) {
            const firstIdentity = encodeQueryIdentity(matches[0].expression);
            if (matches.every((item) => encodeQueryIdentity(item.expression) === firstIdentity)) {
              return matches[0].alias;
            }
            throw new TypeError(`ORDER BY "${orderExpr.reference}" is ambiguous`);
          }
        }
      }
    }
    const alias = mint("lateral order", sequence, index + 1);
    inner.select.push({ expression: clonePlanTree(order.expression), alias });
    return alias;
  });
  const windows = [
    {
      alias: mint("lateral row", sequence),
      name: inner.limitWithTies === true ? ("RANK" as const) : ("ROW_NUMBER" as const),
      partitionAliases: [...keyAliases],
      orderAliases: inner.orderBy.map((order, index) => ({
        alias: orderAliases[index] ?? "",
        direction: order.direction,
        ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
      })),
    },
  ];
  const { limit, limitParameter, offset, offsetParameter, limitWithTies, ...unbounded } = inner;
  const rows: CompiledQuery = unbounded;
  void limitWithTies;
  // LIMIT 0 reads no row, so none may fail.
  if (limit === 0) rows.limit = 0;
  rows.orderBy = [];
  const rankedAlias = mint("lateral ranked", sequence);
  const rowNumber: Expression = {
    kind: "column",
    reference: `${rankedAlias}.${windows[0]?.alias ?? ""}`,
  };
  const predicates = rowWindowBoundPredicates(
    rowNumber,
    limit,
    limitParameter,
    offset,
    offsetParameter,
  );
  return {
    sql: "(lateral ranked rows)",
    base: { table: rankedAlias, alias: rankedAlias, windowed: { block: rows, windows } },
    joins: [],
    select: rows.select.map((item) => {
      const expression: Expression = { kind: "column", reference: `${rankedAlias}.${item.alias}` };
      if (item.alias.includes(".")) {
        rememberIdentifierSource(expression, [rankedAlias, item.alias], [true, true]);
      }
      return { expression, alias: item.alias };
    }),
    predicates,
    groupBy: [],
    having: [],
    orderBy: [],
    ...(limitParameter === undefined ? {} : { limitValidationParameters: [limitParameter] }),
    ...(offsetParameter === undefined ? {} : { offsetValidationParameters: [offsetParameter] }),
  };
}

/**
 * Replaces the outer block's references to one join alias's columns — everywhere except the
 * join's own key expressions, which must keep addressing the raw column.
 */
function replaceOuterReferences(
  block: CompiledQuery,
  alias: string,
  replacements: ReadonlyMap<string, Expression>,
  tableColumns?: ReadonlyMap<string, readonly string[]>,
  fromJoinIndex?: number,
): void {
  const shadowsAlias = (nested: CompiledQuery): boolean =>
    nested.base.alias === alias || nested.joins.some((entry) => entry.alias === alias);
  const visitNestedBlock = (nested: CompiledQuery): void => {
    replaceOuterReferences(nested, alias, replacements);
  };
  const visitNestedSource = (source: TableSource): void => {
    if (source.derived !== undefined) visitNestedBlock(source.derived);
    if (source.union !== undefined) {
      for (const member of source.union.blocks) visitNestedBlock(member);
    }
    if (source.windowed !== undefined) visitNestedBlock(source.windowed.block);
    if (source.recursive !== undefined) {
      visitNestedBlock(source.recursive.base);
      visitNestedBlock(source.recursive.step);
    }
  };
  const shadowed = fromJoinIndex === undefined && shadowsAlias(block);
  const otherSources = [block.base, ...block.joins].filter((src) => src.alias !== alias);
  const otherSourceColumns = (src: TableSource): readonly string[] | undefined => {
    if (src.columnAliases !== undefined) return src.columnAliases;
    if (src.derived !== undefined) return src.derived.select.map((item) => item.alias);
    if (src.union !== undefined) return src.union.blocks[0]?.select.map((item) => item.alias);
    if (src.windowed !== undefined) {
      return [
        ...src.windowed.block.select.map((item) => item.alias),
        ...src.windowed.windows.map((w) => w.alias),
      ];
    }
    if (src.noFrom === true) return [];
    if (src.recursive !== undefined) return undefined;
    return tableColumns?.get(src.table);
  };
  const uniqueToJoin = (name: string): boolean => {
    if (tableColumns === undefined) return false;
    return otherSources.every((src) => {
      const cols = otherSourceColumns(src);
      return cols !== undefined && !cols.includes(name);
    });
  };
  const rewrite = (expression: Expression): Expression => {
    if (expression.kind === "column") {
      const replacement = replacements.get(expression.reference);
      if (replacement !== undefined) return columnValue(replacement);
      const idSource = identifierSource(expression);
      const isUnqualified =
        idSource !== undefined ? idSource.parts.length === 1 : !expression.reference.includes(".");
      if (isUnqualified) {
        const unqualified = replacements.get(`${alias}.${expression.reference}`);
        if (unqualified !== undefined && uniqueToJoin(expression.reference)) {
          return columnValue(unqualified);
        }
      }
      return expression;
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitNestedBlock(expression.block);
      return expression;
    }
    if (expression.kind === "window") {
      expression.partitionBy = expression.partitionBy.map(rewrite);
      for (const order of expression.orderBy) order.expression = rewrite(order.expression);
      if (expression.argument !== undefined) expression.argument = rewrite(expression.argument);
      return expression;
    }
    return mapChildExpressions(expression, rewrite);
  };
  if (!shadowed) {
    for (const item of block.select) item.expression = rewrite(item.expression);
    for (const predicate of [...block.predicates, ...block.having]) {
      predicate.left = rewrite(predicate.left);
      predicate.right = rewrite(predicate.right);
    }
    block.groupBy = block.groupBy.map(rewrite);
    const outerOrderAliases = new Set<string>();
    for (const item of block.select) {
      if (isAnonymousExpressionItem(item)) continue;
      const original = orderVisibleOriginalAlias(item);
      if (original !== undefined) {
        outerOrderAliases.add(original);
        continue;
      }
      const sep = item.alias.indexOf(NUL);
      outerOrderAliases.add(sep > 0 ? item.alias.slice(0, sep) : item.alias);
    }
    for (const order of block.orderBy) {
      if (isResolvedOrderTarget(order.expression)) continue;
      if (order.expression.kind === "column") {
        const idSrc = identifierSource(order.expression);
        const isUnqualified =
          idSrc !== undefined
            ? idSrc.parts.length === 1
            : !order.expression.reference.includes(".");
        if (isUnqualified && outerOrderAliases.has(order.expression.reference)) continue;
      }
      order.expression = rewrite(order.expression);
    }
  }
  // Per SQL FROM scoping, `block.base`'s nested query never sees `block`'s own FROM aliases,
  // so it still sees the outer `alias` even when `block.base.alias === alias`.
  if (fromJoinIndex === undefined) {
    visitNestedSource(block.base);
  }
  let priorShadows = fromJoinIndex === undefined && block.base.alias === alias;
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    const joinShadows = priorShadows || (fromJoinIndex === undefined && join.alias === alias);
    if (fromJoinIndex !== undefined) {
      if (join.alias !== alias) {
        if (i > fromJoinIndex) visitNestedSource(join);
        join.left = rewrite(join.left);
        join.right = rewrite(join.right);
        if (join.on !== undefined) join.on = rewrite(join.on);
      }
    } else {
      // A non-lateral join source never sees sibling FROM aliases; a lateral join sees prior ones.
      if (join.lateral !== true || !priorShadows) {
        visitNestedSource(join);
      }
      if (!joinShadows) {
        join.left = rewrite(join.left);
        join.right = rewrite(join.right);
        if (join.on !== undefined) join.on = rewrite(join.on);
      }
    }
    priorShadows = joinShadows;
  }
}

// --- Join key extraction ---------------------------------------------------------------------

/**
 * Pulls a hash key out of a conjunctive ON clause.
 *
 * A join carries either an equality — which builds a hash index and probes it — or a general
 * condition, which is a nested loop over every pair of rows. Only a bare `a.x = b.x` was ever
 * recognized as the first kind, so `ON b.order_id = a.order_id AND b.product_id > a.product_id`
 * became a cross product with a filter, as did the plain multi-key `ON a.x = b.x AND a.y = b.y`.
 * The equality is right there in both.
 *
 * For an inner join the ON clause and WHERE are the same thing, so one equality becomes the key
 * and every remaining conjunct becomes an ordinary predicate. A left join is left alone: its ON
 * decides which rows are null-extended, and a predicate applied afterwards would delete them.
 */
function extractJoinKeys(block: CompiledQuery, resolvedNames: boolean): void {
  const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
  const deferScopedJoinOn = !resolvedNames;
  const available = new Set([block.base.alias]);
  let commaWindowStart = -1;
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    if (isCommaJoinBoundary(join)) commaWindowStart = i;
    const condition = join.on;
    if (condition === undefined || join.kind !== "inner") {
      available.add(join.alias);
      continue;
    }
    const laterJoins = block.joins.slice(i + 1);
    if (laterJoins.some((later) => later.full === true)) {
      available.add(join.alias);
      continue;
    }
    if (
      deferScopedJoinOn &&
      (laterJoins.length > 0 || i < excludedBaseJoins || commaWindowStart >= 0)
    ) {
      available.add(join.alias);
      continue;
    }
    const conjuncts = splitCondition(condition);
    const keyIndex = conjuncts.findIndex(
      (conjunct) =>
        conjunct.operator === "=" &&
        joinsAcross(conjunct.left, conjunct.right, join.alias, available),
    );
    const key = conjuncts[keyIndex];
    if (key === undefined) {
      available.add(join.alias);
      continue;
    }
    join.left = key.left;
    join.right = key.right;
    delete join.on;
    block.predicates.push(...conjuncts.filter((_, index) => index !== keyIndex));
    available.add(join.alias);
  }
}

function columnPartsOf(column: Extract<Expression, { kind: "column" }>): {
  readonly parts: readonly string[];
  readonly quoted: readonly boolean[];
} {
  const src = identifierSource(column);
  if (src !== undefined) return src;
  const parts = referenceParts(column);
  return { parts, quoted: parts.map(() => false) };
}

function sameColumnRef(
  a: Extract<Expression, { kind: "column" }>,
  b: Extract<Expression, { kind: "column" }>,
): boolean {
  if (a.reference !== b.reference) return false;
  const pa = columnPartsOf(a);
  const pb = columnPartsOf(b);
  if (pa.parts.length !== pb.parts.length) return false;
  for (let i = 0; i < pa.parts.length; i += 1) {
    if (pa.parts[i] !== pb.parts[i] || pa.quoted[i] !== pb.quoted[i]) return false;
  }
  return true;
}

function cloneColumnWithSource(
  column: Extract<Expression, { kind: "column" }>,
): Extract<Expression, { kind: "column" }> {
  const copy: Extract<Expression, { kind: "column" }> = {
    kind: "column",
    reference: column.reference,
  };
  copyIdentifierSource(column, copy);
  return copy;
}

/**
 * An inner equi-join makes its two key columns equal on every output row, so a constant
 * equality, range, or IN list on one key holds for the other: `c.id = 4 AND o.customer = c.id`
 * implies `o.customer = 4`. The implied predicate is added (never substituted), which lets the
 * table that only carried the join key filter its own scan — through a secondary index when it
 * has one — instead of joining first and filtering after. A placeholder counts as a constant:
 * it is one value for the whole execution once bound. Only inner joins qualify: an outer join
 * keeps rows whose key is NULL, for which the implication fails.
 */
function propagateJoinKeyConstants(block: CompiledQuery): void {
  const earlier = new Set([block.base.alias]);
  const pairs: Array<{
    inner: Extract<Expression, { kind: "column" }>;
    outer: Extract<Expression, { kind: "column" }>;
    toInner: boolean;
    toOuter: boolean;
  }> = [];
  // A LEFT join's key equal to a constant-pinned preserved key: a pruning hint, not a predicate.
  const hinted: Array<{
    inner: Extract<Expression, { kind: "column" }>;
    outer: Extract<Expression, { kind: "column" }>;
    join: JoinPlan;
  }> = [];
  for (const join of block.joins) {
    const ownAlias = join.alias;
    if (
      join.on === undefined &&
      join.left.kind === "column" &&
      join.right.kind === "column" &&
      ((join.kind === "left" && join.full !== true) ||
        join.kind === "inner" ||
        join.kind === "semi")
    ) {
      const leftParts = columnPartsOf(join.left).parts;
      const rightParts = columnPartsOf(join.right).parts;
      const leftOwn = leftParts.length === 2 && leftParts[0] === ownAlias;
      const rightOwn = rightParts.length === 2 && rightParts[0] === ownAlias;
      if (leftOwn !== rightOwn) {
        const inner = leftOwn ? join.left : join.right;
        const outer = leftOwn ? join.right : join.left;
        const outerParts = leftOwn ? rightParts : leftParts;
        const outerAlias = outerParts.length === 2 ? outerParts[0] : undefined;
        if (outerAlias !== undefined && earlier.has(outerAlias)) {
          if (join.kind === "left") {
            hinted.push({ inner, outer, join });
          } else {
            // Both directions hold: the key values are equal on every surviving row, and a row
            // without a match on either side is dropped anyway.
            pairs.push({ inner, outer, toInner: true, toOuter: true });
          }
        }
      }
    }
    earlier.add(ownAlias);
  }
  if (pairs.length === 0 && hinted.length === 0) return;
  const columnKey = (expr: Expression): string => {
    if (expr.kind !== "column") return "";
    const { parts, quoted } = columnPartsOf(expr);
    return JSON.stringify([parts, quoted]);
  };
  const signature = (predicate: Predicate): string =>
    `${encodeQueryIdentity(predicate)}\u0001${columnKey(predicate.left)}\u0001${columnKey(predicate.right)}`;
  const present = new Set(block.predicates.map(signature));
  const implied: Predicate[] = [];
  const constantSide = (predicate: Predicate): "left" | "right" | undefined => {
    if (predicate.operator === "IN") {
      return predicate.left.kind === "column" &&
        predicate.right.kind === "list" &&
        predicate.right.items.every((item) => isBoundConstant(item))
        ? "right"
        : undefined;
    }
    if (!rangeOrEqualityOperators.has(predicate.operator)) return undefined;
    if (predicate.left.kind === "column" && isBoundConstant(predicate.right)) return "right";
    if (predicate.right.kind === "column" && isBoundConstant(predicate.left)) return "left";
    return undefined;
  };
  for (const predicate of block.predicates) {
    const side = constantSide(predicate);
    if (side === undefined) continue;
    const column = side === "right" ? predicate.left : predicate.right;
    if (column.kind !== "column") continue;
    for (const pair of pairs) {
      const target =
        sameColumnRef(column, pair.outer) && pair.toInner
          ? pair.inner
          : sameColumnRef(column, pair.inner) && pair.toOuter
            ? pair.outer
            : undefined;
      if (target === undefined) continue;
      const replacement: Expression = cloneColumnWithSource(target);
      const mirrored: Predicate =
        side === "right"
          ? { ...predicate, left: replacement, right: clonePlanTree(predicate.right) }
          : { ...predicate, left: clonePlanTree(predicate.left), right: replacement };
      const key = signature(mirrored);
      if (present.has(key)) continue;
      present.add(key);
      implied.push(mirrored);
    }
    for (const hint of hinted) {
      if (!sameColumnRef(column, hint.outer)) continue;
      const replacement: Expression = cloneColumnWithSource(hint.inner);
      (hint.join.inputHints ??= []).push(
        side === "right"
          ? { ...predicate, left: replacement, right: clonePlanTree(predicate.right) }
          : { ...predicate, left: clonePlanTree(predicate.left), right: replacement },
      );
    }
  }
  block.predicates.push(...implied);
}

const rangeOrEqualityOperators: ReadonlySet<string> = new Set(["=", "<", "<=", ">", ">="]);

/** A literal, or a placeholder that binding turns into one before execution. */
function isBoundConstant(expression: Expression): boolean {
  return expression.kind === "literal" || expression.kind === "parameter";
}

/**
 * Whether an equality's two sides split cleanly along this join: one side reads only the table
 * being joined, the other only tables already in hand. Anything else — a side spanning both, a
 * side naming a table that has not been joined yet, a comparison of two columns of the same
 * table — is a filter rather than a key, and stays in the residual.
 */
function joinsAcross(
  left: Expression,
  right: Expression,
  alias: string,
  available: ReadonlySet<string>,
): boolean {
  const sides = [expressionAliases(left), expressionAliases(right)];
  const [joined, prior] = sides[0]?.has(alias) === true ? sides : [sides[1], sides[0]];
  if (joined === undefined || prior === undefined) return false;
  if (joined.size !== 1 || !joined.has(alias)) return false;
  return prior.size > 0 && !prior.has(alias) && [...prior].every((name) => available.has(name));
}

// --- Boolean predicate normalization --------------------------------------------------------------
//
// The scan compiles an unboxed kernel per predicate, but only for a predicate that *is* a
// comparison -- a NOT, or a conjunction nested inside one predicate, has no kernel and sends
// every row through the generic expression evaluator. Both shapes have kernel-compilable
// equivalents. NOT distributes into its operand (De Morgan, and each comparison into its
// complement), and a conjunction splits into independent predicates. Every rewrite below holds
// in three-valued logic: negating a comparison keeps NULL comparisons unknown, exactly as
// negating the original did.

/** The comparison that is true exactly when `operator` is false, and unknown where it is. */
const complementaryOperators = new Map<PredicateOperator, PredicateOperator>([
  ["=", "!="],
  ["!=", "="],
  ["<>", "="],
  [">", "<="],
  [">=", "<"],
  ["<", ">="],
  ["<=", ">"],
  ["IN", "NOT IN"],
  ["NOT IN", "IN"],
  ["LIKE", "NOT LIKE"],
  ["NOT LIKE", "LIKE"],
  ["ILIKE", "NOT ILIKE"],
  ["NOT ILIKE", "ILIKE"],
  ["IS NULL", "IS NOT NULL"],
  ["IS NOT NULL", "IS NULL"],
  ["IS DISTINCT FROM", "IS NOT DISTINCT FROM"],
  ["IS NOT DISTINCT FROM", "IS DISTINCT FROM"],
]);

function isSyntacticallyBooleanConditionOrLogical(
  expression: Expression,
  memo?: ConstEvalMemo,
): boolean {
  const cached = memo?.syntacticBool.get(expression);
  if (cached !== undefined) return cached;
  let current = expression;
  const chain: Expression[] = [];
  while (current.kind === "not") {
    const hit = memo?.syntacticBool.get(current);
    if (hit !== undefined) {
      for (const node of chain) memo?.syntacticBool.set(node, hit);
      return hit;
    }
    chain.push(current);
    current = current.operand;
  }
  const result = current.kind === "logical" || current.kind === "condition";
  if (memo !== undefined) {
    memo.syntacticBool.set(current, result);
    for (const node of chain) memo.syntacticBool.set(node, result);
  }
  return result;
}

function isTruthTestCondition(expression: Expression): boolean {
  return (
    expression.kind === "condition" &&
    (expression.operator === "IS NOT DISTINCT FROM" ||
      expression.operator === "IS DISTINCT FROM") &&
    rewriteSource(expression.right) === 1
  );
}

/**
 * Returns `{ other, flip }` when `cond` is a provably type-safe constant-boolean equality or
 * inequality (`<boolExpr> = TRUE`, `<boolExpr> = (1 = 1)`, `<boolExpr> <> FALSE`, etc.) that
 * can be rewritten without dropping any type-check or runtime error.
 */
function matchSimplifiableBoolEquality(
  operator: PredicateOperator,
  left: Expression,
  right: Expression,
  memo: ConstEvalMemo,
): { readonly other: Expression; readonly flip: boolean } | undefined {
  if (operator !== "=" && operator !== "<>" && operator !== "!=") return undefined;
  const leftCanBeOther =
    isSyntacticallyBooleanConditionOrLogical(left, memo) && !isTruthTestCondition(left);
  const rightCanBeOther =
    isSyntacticallyBooleanConditionOrLogical(right, memo) && !isTruthTestCondition(right);
  if (!leftCanBeOther && !rightCanBeOther) return undefined;
  const rightBool = safeConstantBoolForRewrite(right, memo);
  if (rightBool !== undefined) {
    if (!leftCanBeOther) return undefined;
    const keepPositive = operator === "=" ? rightBool : !rightBool;
    return { other: left, flip: !keepPositive };
  }
  if (!rightCanBeOther) return undefined;
  const leftBool = safeConstantBoolForRewrite(left, memo);
  if (leftBool === undefined) return undefined;
  const keepPositive = operator === "=" ? leftBool : !leftBool;
  return { other: right, flip: !keepPositive };
}

/**
 * Memoized check for whether `NOT x` can be pushed down cleanly without trading one NOT for two.
 */
function canPushNegation(
  expression: Expression,
  canNegateMemo: WeakMap<Expression, boolean>,
  memo: ConstEvalMemo,
): boolean {
  const cached = canNegateMemo.get(expression);
  if (cached !== undefined) return cached;
  let result = false;
  if (expression.kind === "not") {
    result = isSyntacticallyBooleanConditionOrLogical(expression.operand, memo);
  } else if (expression.kind === "logical") {
    result =
      canPushNegation(expression.left, canNegateMemo, memo) &&
      canPushNegation(expression.right, canNegateMemo, memo);
  } else if (expression.kind === "condition") {
    const beq = matchSimplifiableBoolEquality(
      expression.operator,
      expression.left,
      expression.right,
      memo,
    );
    if (beq !== undefined) {
      result = beq.flip ? true : canPushNegation(beq.other, canNegateMemo, memo);
    } else {
      result = complementaryOperators.has(expression.operator);
    }
  }
  canNegateMemo.set(expression, result);
  return result;
}

/**
 * Single-pass top-down negation pushdown and safe constant-boolean equality simplification
 * (`O(N)`). Tracking `negate` polarity avoids both quadratic re-walks on nested `NOT (prev OR ...)`
 * chains and double-negation provenance bugs (`NOT NOT (i = s)` and `((NOT (i = s)) = FALSE AND ...)`
 * stay `i = s` without a negated-rewrite mark).
 */
function simplifyNegations(
  expression: Expression,
  negate = false,
  canNegateMemo = new WeakMap<Expression, boolean>(),
  memo = createConstEvalMemo(),
): Expression {
  if (expression.kind === "not") {
    // Only cancel a double-NOT when the operand is syntactically boolean; otherwise keep both
    // NOT nodes so lowering still enforces boolean operand typing (e.g. `NOT NOT id` -> 42804
    // and `(NOT NOT 'true') = 't'` -> boolean comparison).
    if (negate && !isSyntacticallyBooleanConditionOrLogical(expression.operand, memo)) {
      return {
        kind: "not",
        operand: {
          kind: "not",
          operand: simplifyNegations(expression.operand, false, canNegateMemo, memo),
        },
      };
    }
    return simplifyNegations(expression.operand, !negate, canNegateMemo, memo);
  }
  if (expression.kind === "logical") {
    if (negate) {
      if (canPushNegation(expression, canNegateMemo, memo)) {
        return {
          kind: "logical",
          operator: expression.operator === "and" ? "or" : "and",
          left: simplifyNegations(expression.left, true, canNegateMemo, memo),
          right: simplifyNegations(expression.right, true, canNegateMemo, memo),
        };
      }
      return {
        kind: "not",
        operand: simplifyNegations(expression, false, canNegateMemo, memo),
      };
    }
    const left = simplifyNegations(expression.left, false, canNegateMemo, memo);
    const right = simplifyNegations(expression.right, false, canNegateMemo, memo);
    if (left === expression.left && right === expression.right) return expression;
    const rewritten = { ...expression, left, right };
    copyJsonCall(expression, rewritten);
    return rewritten;
  }
  if (expression.kind === "condition") {
    const beq = matchSimplifiableBoolEquality(
      expression.operator,
      expression.left,
      expression.right,
      memo,
    );
    if (beq !== undefined) {
      return simplifyNegations(beq.other, beq.flip !== negate, canNegateMemo, memo);
    }
    const left = simplifyNegations(expression.left, false, canNegateMemo, memo);
    const right = simplifyNegations(expression.right, false, canNegateMemo, memo);
    if (negate) {
      const complement = complementaryOperators.get(expression.operator);
      if (complement !== undefined) {
        const rewritten = { ...expression, operator: complement, left, right };
        // Errors name the operator as written, as PostgreSQL's do: marks on the condition and on
        // its left operand (json-call-sources.ts).
        rememberRewrite(3 /* negated */, rewritten.left, rewritten);
        return rewritten;
      }
      const inner =
        left === expression.left && right === expression.right
          ? expression
          : { ...expression, left, right };
      if (inner !== expression) copyJsonCall(expression, inner);
      return { kind: "not", operand: inner };
    }
    if (left === expression.left && right === expression.right) return expression;
    const rewritten = { ...expression, left, right };
    copyJsonCall(expression, rewritten);
    return rewritten;
  }
  if (expression.kind === "list") {
    const list: Expression = {
      kind: "list",
      items: expression.items.map((item) => simplifyNegations(item, false, canNegateMemo, memo)),
    };
    copyJsonCall(expression, list);
    return negate ? { kind: "not", operand: list } : list;
  }
  if (expression.kind === "case") {
    const rewritten: Expression = {
      ...expression,
      branches: expression.branches.map((branch) => ({
        when: simplifyNegations(branch.when, false, canNegateMemo, memo),
        then: simplifyNegations(branch.then, false, canNegateMemo, memo),
      })),
      ...(expression.otherwise === undefined
        ? {}
        : { otherwise: simplifyNegations(expression.otherwise, false, canNegateMemo, memo) }),
    };
    copyJsonCall(expression, rewritten);
    return negate ? { kind: "not", operand: rewritten } : rewritten;
  }
  return negate ? { kind: "not", operand: expression } : expression;
}

/**
 * Splits an already-`simplifyNegations`-normalized predicate into top-level conjunctions in
 * strictly O(N) time without ever re-invoking `simplifyNegations`.
 */
function expandSimplifiedPredicate(predicate: Predicate, output: Predicate[]): void {
  if (predicate.operator !== "IS TRUE") {
    output.push(predicate);
    return;
  }
  const inner = predicate.left;
  if (inner.kind === "logical" && inner.operator === "and") {
    expandSimplifiedPredicate(
      { left: inner.left, operator: "IS TRUE", right: predicate.right },
      output,
    );
    expandSimplifiedPredicate(
      { left: inner.right, operator: "IS TRUE", right: predicate.right },
      output,
    );
    return;
  }
  if (inner.kind === "condition") {
    const condition: Predicate = {
      left: inner.left,
      operator: inner.operator,
      right: inner.right,
      ...(inner.escape === undefined ? {} : { escape: inner.escape }),
    };
    copyJsonCall(inner, condition);
    output.push(condition);
    return;
  }
  output.push(predicate);
}

function normalizeBooleanPredicates(block: CompiledQuery): void {
  const memo = createConstEvalMemo();
  const canNegateMemo = new WeakMap<Expression, boolean>();
  const expanded: Predicate[] = [];
  for (const predicate of block.predicates) {
    if (predicate.operator === "IS TRUE") {
      const simplified = simplifyNegations(predicate.left, false, canNegateMemo, memo);
      const next = simplified === predicate.left ? predicate : { ...predicate, left: simplified };
      if (next !== predicate) copyJsonCall(predicate, next);
      expandSimplifiedPredicate(next, expanded);
      continue;
    }
    const beq = matchSimplifiableBoolEquality(
      predicate.operator,
      predicate.left,
      predicate.right,
      memo,
    );
    if (beq !== undefined) {
      const simplified = simplifyNegations(beq.other, beq.flip, canNegateMemo, memo);
      expandSimplifiedPredicate(
        { left: simplified, operator: "IS TRUE", right: { kind: "literal", value: true } },
        expanded,
      );
      continue;
    }
    const left = simplifyNegations(predicate.left, false, canNegateMemo, memo);
    const right = simplifyNegations(predicate.right, false, canNegateMemo, memo);
    if (left === predicate.left && right === predicate.right) {
      expanded.push(predicate);
    } else {
      const normalized: Predicate = { ...predicate, left, right };
      copyJsonCall(predicate, normalized);
      expanded.push(normalized);
    }
  }
  block.predicates = expanded;
}

// --- OR-of-equalities to IN ---------------------------------------------------------------------
//
// `col = a OR col = b OR col = c` is exactly how SQL defines `col IN (a, b, c)` -- same result,
// same three-valued NULL behaviour -- but the two shapes execute nothing alike. An OR is one
// predicate the scan cannot compile a kernel for, so every row walks the generic expression
// evaluator; an IN list compiles to an unboxed membership kernel and, because zone maps
// understand IN, prunes whole blocks the list cannot reach. Normalizing the disjunction into
// the list form is the difference between reading the table and reading one block of it.

/** The column reference an `=` leaf tests, with the value it is compared against. */
function orEqualityLeaf(
  expression: Expression,
):
  | { column: Extract<Expression, { kind: "column" }>; value: Expression; reversed: boolean }
  | undefined {
  if (expression.kind !== "condition" || expression.operator !== "=") return undefined;
  // Only literals and placeholders become list members: they are side-effect free and stay
  // valid when the list binds later. Anything else keeps its own evaluation order.
  const isValue = (candidate: Expression): boolean =>
    candidate.kind === "literal" || candidate.kind === "parameter";
  const { left, right } = expression;
  if (left.kind === "column" && isValue(right)) {
    return { column: left, value: right, reversed: false };
  }
  if (right.kind === "column" && isValue(left)) {
    return { column: right, value: left, reversed: true };
  }
  return undefined;
}

/**
 * Flattens an OR tree into `=` leaves that all test the same column, or undefined when any
 * branch is something else -- a mixed disjunction keeps its original shape rather than being
 * split into a partial rewrite that would still leave an OR behind.
 */
function sameColumnOrEqualities(expression: Expression):
  | {
      column: Extract<Expression, { kind: "column" }>;
      values: Expression[];
      mixedOrientation: boolean;
    }
  | undefined {
  const values: Expression[] = [];
  let column: Extract<Expression, { kind: "column" }> | undefined;
  const orientations = new Set<boolean>();
  const visit = (node: Expression): boolean => {
    if (node.kind === "logical" && node.operator === "or") {
      return visit(node.left) && visit(node.right);
    }
    const leaf = orEqualityLeaf(node);
    if (leaf === undefined) return false;
    column ??= leaf.column;
    if (!sameColumnRef(leaf.column, column)) return false;
    if (!isConstantNull(leaf.value)) orientations.add(leaf.reversed);
    values.push(leaf.value);
    return true;
  };
  if (!visit(expression)) return undefined;
  if (column === undefined || values.length < 2) return undefined;
  return { column, values, mixedOrientation: orientations.size > 1 };
}

function coalesceOrEqualityLists(block: CompiledQuery): void {
  block.predicates = block.predicates.map((predicate) => {
    // A bare OR reaches the predicate list wrapped in IS TRUE, which collapses unknown to
    // false exactly as the WHERE filter does -- so dropping the wrapper changes nothing.
    if (predicate.operator !== "IS TRUE" || predicate.left.kind !== "logical") return predicate;
    const coalesced = sameColumnOrEqualities(predicate.left);
    if (coalesced === undefined) return predicate;
    const list: Expression = { kind: "list", items: coalesced.values };
    rememberRewrite(coalesced.mixedOrientation ? 8 : 6, list);
    return {
      left: cloneColumnWithSource(coalesced.column),
      operator: "IN",
      right: list,
    } satisfies Predicate;
  });
}

// --- Correlated subquery decorrelation ----------------------------------------------------------
//
// A subquery that references the enclosing block's aliases rewrites into derived-table joins:
// EXISTS becomes a semi-join (or a hidden boolean flag when nested in an expression), IN carries
// the compared value, and scalar aggregates group by either equality keys or distinct outer probe
// values. Decorrelation runs at compile time, so both executors see plain joins and never execute
// a subquery once per outer row.

interface CorrelationKey {
  inner: Expression;
  outer: Expression;
  operator: CorrelationOperator;
}

/** `IS NOT DISTINCT FROM` joins the keys of correlated-sources.ts and conditions written so. */
type CorrelationOperator = ComparisonOperator | "IS NOT DISTINCT FROM";

const comparisonOperators = new Set(["=", "!=", "<>", ">", ">=", "<", "<="]);
export const correlationKeyAlias = (index: number): string => mint("correlation key", index);
export const correlationProbeAlias = (index: number): string => mint("correlation probe", index);
/** `alias.<key i>` for each entry: the correlation-key columns a derived block selects. */
const correlationKeyColumns = (alias: string, entries: readonly unknown[]): Expression[] =>
  entries.map((_, index): Expression => ({
    kind: "column",
    reference: `${alias}.${correlationKeyAlias(index)}`,
  }));
/** `alias.<probe i>` for each entry: the columns of an outer probe block. */
const correlationProbeColumns = (alias: string, entries: readonly unknown[]): Expression[] =>
  entries.map((_, index): Expression => ({
    kind: "column",
    reference: `${alias}.${correlationProbeAlias(index)}`,
  }));
const correlationInputAlias = (index: number): string => mint("correlation input", index);
const correlationOrderAlias = (index: number): string => mint("correlation order", index);
const correlationValueAlias = (): string => mint("correlation value");
const correlationMarkerAlias = (): string => mint("correlation match");
const correlationRowNumberAlias = (): string => mint("correlation row number");
const correlationCountAlias = (): string => mint("correlation count");
const correlationNonNullCountAlias = (): string => mint("correlation non-null count");
const correlationDecisionCountAlias = (): string => mint("correlation decision count");
const correlationTruthCountAlias = (): string => mint("correlation truth count");

function expressionHasAnySubquery(expression: Expression): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") return true;
  return someChildExpression(expression, expressionHasAnySubquery);
}

export function splitAndConditionToPredicates(expression: Expression): Predicate[] {
  if (expression.kind === "logical" && expression.operator === "and") {
    return [
      ...splitAndConditionToPredicates(expression.left),
      ...splitAndConditionToPredicates(expression.right),
    ];
  }
  if (expression.kind === "condition") {
    const { left, operator, right, escape } = expression;
    return [{ left, operator, right, ...(escape === undefined ? {} : { escape }) }];
  }
  return [{ left: expression, operator: "IS TRUE", right: { kind: "literal", value: true } }];
}

const EXTRA_VOLATILE_OR_SEQUENCE_NAMES: ReadonlySet<string> = new Set([
  "NEXTVAL",
  "CURRVAL",
  "SETVAL",
  "LASTVAL",
  "CLOCK_TIMESTAMP",
]);

export function expressionHasVolatileOrSequenceCall(
  expression: Expression,
  memo?: Map<Expression, boolean>,
): boolean {
  const known = memo?.get(expression);
  if (known !== undefined) return known;
  const found =
    expression.kind === "subquery" || expression.kind === "exists"
      ? blockHasVolatileOrSequenceCall(expression.block)
      : (expression.kind === "call" &&
          (volatileScalarFunctionNames.has(expression.name) ||
            EXTRA_VOLATILE_OR_SEQUENCE_NAMES.has(expression.name))) ||
        someChildExpression(expression, (child) =>
          expressionHasVolatileOrSequenceCall(child, memo),
        );
  memo?.set(expression, found);
  return found;
}

/** Whether `expression` calls a function that is not only random: it reads or moves a sequence. */
const hasSequenceCall = (expression: Expression): boolean =>
  expression.kind === "subquery" || expression.kind === "exists"
    ? blockHasVolatileOrSequenceCall(expression.block)
    : (expression.kind === "call" && EXTRA_VOLATILE_OR_SEQUENCE_NAMES.has(expression.name)) ||
      someChildExpression(expression, hasSequenceCall);

export function blockHasVolatileOrSequenceCall(block: CompiledQuery): boolean {
  const state = { found: false };
  const visitExpr = (expression: Expression): void => {
    if (!state.found && expressionHasVolatileOrSequenceCall(expression)) state.found = true;
  };
  const visitBlock = (nested: CompiledQuery): void => {
    if (state.found) return;
    forEachBlockExpression(nested, visitExpr);
    forEachNestedBlock(nested, visitBlock);
  };
  visitBlock(block);
  return state.found;
}

/**
 * Whether a volatile function can change what the subquery `block` gives. A random column of a
 * derived table or a view that `block` does not read cannot. `isRead` tells which outputs of
 * `block` are read.
 */
function resultIsVolatile(
  block: CompiledQuery,
  isRead: (output: string) => boolean = () => true,
): boolean {
  if (!blockHasVolatileOrSequenceCall(block)) return false;
  const names = new Set<string>();
  const sources = [block.base, ...block.joins];
  let everything = sources.some((source) => source.lateral === true);
  const read = (expression: Expression): void => {
    if (expression.kind === "wildcard") everything = true;
    else if (expression.kind === "column")
      names.add(columnExprParts(expression)?.column ?? expression.reference);
    else if (expression.kind === "subquery" || expression.kind === "exists")
      readBlock(expression.block);
    // COUNT(*) counts rows and reads no column.
    else if (expression.kind !== "call" || expression.name !== "COUNT")
      forEachChildExpression(expression, read);
    else
      for (const child of childExpressions(expression))
        if (child.kind !== "wildcard" || child.table !== undefined) read(child);
  };
  const readBlock = (nested: CompiledQuery): void => {
    forEachBlockExpression(nested, read);
    forEachNestedBlock(nested, readBlock);
  };
  forEachBlockExpression({ ...block, select: [] }, read);
  for (const join of block.joins) {
    if (join.natural === true) everything = true;
    join.using?.forEach((name) => names.add(name));
  }
  const kept = block.select.filter(
    ({ alias, expression }) =>
      block.pendingSelectShape !== undefined ||
      isRead(alias) ||
      names.has(alias) ||
      hasSequenceCall(expression),
  );
  for (const { expression } of kept) read(expression);
  const computed: Expression[] = [];
  forEachBlockExpression({ ...block, select: kept }, (expression) => computed.push(expression));
  return (
    computed.some((expression) => expressionHasVolatileOrSequenceCall(expression)) ||
    sources.some((source) => {
      const { derived, columnAliases, alias } = source;
      // The name of a source by itself is its whole row.
      const whole = everything || names.has(alias);
      if (derived !== undefined && columnAliases === undefined)
        return resultIsVolatile(derived, (output) => whole || names.has(output));
      let volatile = false;
      forEachNestedBlock({ ...block, base: source, joins: [] }, (nested) => {
        volatile ||= blockHasVolatileOrSequenceCall(nested);
      });
      return volatile;
    })
  );
}

function blockHasStatementScopedCall(block: CompiledQuery): boolean {
  const state = { found: false };
  const visitExpr = (expression: Expression): void => {
    if (state.found) return;
    if (expression.kind === "call" && isStatementScopedCall(expression.name)) {
      state.found = true;
      return;
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitBlock(expression.block);
      return;
    }
    forEachChildExpression(expression, visitExpr);
  };
  const visitBlock = (nested: CompiledQuery): void => {
    if (state.found) return;
    forEachBlockExpression(nested, visitExpr);
    forEachNestedBlock(nested, visitBlock);
  };
  visitBlock(block);
  return state.found;
}

function collectOutsideQualifiers(
  expression: Expression,
  shadowed: ReadonlySet<string>,
  out: Set<string>,
): void {
  if (expression.kind === "column") {
    const dot = expression.reference.indexOf(".");
    if (dot !== -1) {
      const alias = expression.reference.slice(0, dot);
      if (!shadowed.has(alias)) out.add(alias);
    }
    return;
  }
  if (expression.kind === "subquery" || expression.kind === "exists") {
    const innerShadowed = new Set(shadowed);
    innerShadowed.add(expression.block.base.alias);
    for (const join of expression.block.joins) innerShadowed.add(join.alias);
    forEachBlockExpression(expression.block, (child) =>
      collectOutsideQualifiers(child, innerShadowed, out),
    );
    return;
  }
  for (const child of childExpressions(expression)) {
    collectOutsideQualifiers(child, shadowed, out);
  }
}

function derivedOutputLabel(alias: string): string {
  if (isMinted(alias)) return alias;
  const nul = alias.indexOf(NUL);
  return nul === -1 ? alias : alias.slice(0, nul);
}

function expressionHasUnqualifiedColumn(expression: Expression): boolean {
  if (expression.kind === "column") return !expression.reference.includes(".");
  if (expression.kind === "subquery" || expression.kind === "exists") return false;
  return someChildExpression(expression, expressionHasUnqualifiedColumn);
}

/**
 * Whether a join condition or the query of a source in `block` holds an unqualified name. A probe
 * repeats both, and inside a subquery such a name can be a column of a query further out.
 */
function sourcesHoldUnqualifiedColumn(block: CompiledQuery): boolean {
  let found = false;
  const inspect = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "column") found = !expression.reference.includes(".");
    else if (expression.kind === "subquery" || expression.kind === "exists")
      inspectBlock(expression.block);
    else forEachChildExpression(expression, inspect);
  };
  const inspectBlock = (nested: CompiledQuery): void => {
    forEachBlockExpression(nested, inspect);
    forEachNestedBlock(nested, inspectBlock);
  };
  for (const join of block.joins)
    for (const side of [join.left, join.right, join.on]) if (side !== undefined) inspect(side);
  forEachNestedBlock(block, inspectBlock);
  return found;
}

function expressionHasUnresolvedDerivedColumn(
  expression: Expression,
  derivedLabels: ReadonlySet<string>,
): boolean {
  if (expression.kind === "column") {
    return !expression.reference.includes(".") && !derivedLabels.has(expression.reference);
  }
  if (expression.kind === "subquery" || expression.kind === "exists") return false;
  return childExpressions(expression).some((child) =>
    expressionHasUnresolvedDerivedColumn(child, derivedLabels),
  );
}

function blockHasUnresolvedDerivedScalar(block: CompiledQuery): boolean {
  let found = false;
  const visit = (expression: Expression): void => {
    if (found) return;
    if (expression.kind === "subquery") {
      const inner = expression.block;
      const derived = inner.base.derived;
      const item = inner.select[0];
      if (derived !== undefined && inner.select.length === 1 && item !== undefined) {
        const labels = new Set(derived.select.map((s) => derivedOutputLabel(s.alias)));
        if (expressionHasUnresolvedDerivedColumn(item.expression, labels)) {
          found = true;
          return;
        }
      }
      return;
    }
    if (expression.kind === "exists") return;
    forEachChildExpression(expression, visit);
  };
  forEachBlockExpression(block, visit);
  return found;
}

function decorrelateBlock(block: CompiledQuery, nextAlias: NextAlias): void {
  const outerFloor = nextAlias.probeJoinFloor;
  nextAlias.probeJoinFloor = undefined;
  try {
    // Before `qualifyCorrelatedReferences`, defer decorrelation when outer
    // WHERE predicates still hold unqualified names or a scalar derived wrapper has an unresolved
    // bare column, so correlation probes and derived-column checks see complete catalog scopes.
    if (
      !nextAlias.resolvedNames &&
      (block.predicates.some(
        (predicate) =>
          expressionHasUnqualifiedColumn(predicate.left) ||
          expressionHasUnqualifiedColumn(predicate.right),
      ) ||
        (nextAlias.inSubquery === true && sourcesHoldUnqualifiedColumn(block)) ||
        blockHasUnresolvedDerivedScalar(block))
    ) {
      // A query nested in a correlated subquery may read this block's columns too.
      forEachBlockExpression(block, (expression) => {
        for (const subquery of correlatedSubqueries(expression)) nextAlias.deferred.add(subquery);
      });
      return;
    }
    reshapeForSubqueries(block, nextAlias);
    const originalJoinCount = block.joins.length;
    const scope = new Set([block.base.alias, ...block.joins.map((join) => join.alias)]);
    const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
    const deferScopedJoinOn = !nextAlias.resolvedNames;
    // An INNER JOIN ON condition containing a subquery can be hoisted into WHERE only when:
    // 1. No subsequent RIGHT or FULL join follows (which would lose NULL-extended outer rows),
    // 2. It contains no forward reference to a later join alias or excluded mutation target (42P01),
    // 3. With later joins or an excluded mutation base, wait until
    //    `qualifyCorrelatedReferences` (`resolvedNames: true`) has validated unqualified names
    //    against the join step's exact lexical scope.
    let commaWindowStart = -1;
    for (let i = 0; i < block.joins.length; i++) {
      const join = block.joins[i];
      if (join !== undefined && isCommaJoinBoundary(join)) commaWindowStart = i;
      if (join?.kind !== "inner" || join.on === undefined || !expressionHasAnySubquery(join.on)) {
        continue;
      }
      const laterJoins = block.joins.slice(i + 1);
      if (laterJoins.some((later) => later.full === true)) {
        continue;
      }
      if (
        deferScopedJoinOn &&
        (laterJoins.length > 0 || i < excludedBaseJoins || commaWindowStart >= 0)
      ) {
        continue;
      }
      const visibleSources =
        commaWindowStart >= 0
          ? block.joins.slice(commaWindowStart, i + 1)
          : i < excludedBaseJoins
            ? block.joins.slice(0, i + 1)
            : [block.base, ...block.joins.slice(0, i + 1)];
      const visibleAliases = new Set(visibleSources.map((source) => source.alias));
      const forbiddenAliases = new Set<string>();
      for (const source of [block.base, ...block.joins]) {
        if (!visibleAliases.has(source.alias)) forbiddenAliases.add(source.alias);
      }
      if (forbiddenAliases.size > 0) {
        const referenced = new Set<string>();
        collectOutsideQualifiers(join.on, new Set(), referenced);
        for (const alias of referenced) {
          if (forbiddenAliases.has(alias)) {
            throw new TypeError(`missing FROM-clause entry for table "${alias}"`);
          }
        }
      }
      // The document of a JSON function in FROM stays with its join.
      const { document, on } = takeRowsDocument(join.on);
      if (on !== undefined) block.predicates.push(...splitAndConditionToPredicates(on));
      if (document !== undefined) join.on = rowsCondition(document, undefined);
      // The rewrite of a LATERAL adds its keys to the join's condition, and takes a join without
      // one as `left = right`, here null = null.
      else if (join.lateral === true) join.on = { kind: "literal", value: true };
      else delete join.on;
    }
    // Probes of the outer rows repeat the block's other conditions (`probePredicates`). They must
    // not see one that is already taken apart: without its correlation it holds for other rows.
    const given = block.predicates;
    const rewritten: Predicate[] = [];
    given.forEach((predicate, index) => {
      const replacement = decorrelatePredicate(block, predicate, scope, nextAlias);
      if (replacement !== "consumed") rewritten.push(replacement ?? predicate);
      if (replacement !== undefined) block.predicates = [...rewritten, ...given.slice(index + 1)];
    });
    block.predicates = rewritten;
    block.predicates = rewritten.map((predicate, index) => {
      const next: Predicate = {
        ...predicate,
        left: rewriteCorrelatedExpression(block, predicate.left, scope, nextAlias),
        // The set of an IN, ANY or ALL that waits for resolved names is no scalar subquery.
        right: readsSubqueryRows(predicate)
          ? predicate.right
          : rewriteCorrelatedExpression(block, predicate.right, scope, nextAlias),
      };
      copyJsonCall(predicate, next);
      rewritten[index] = next;
      return next;
    });
    const grouped =
      block.groupBy.length > 0 ||
      block.select.some((item) => containsAggregateCall(item.expression));
    // When WHERE decorrelation appended filter joins (EXISTS / NOT EXISTS / IN / NOT IN),
    // select-list and UPDATE SET scalar probes must retain them so rows filtered out by WHERE
    // never trigger 21000 cardinality errors, while leaving plain outer-join probes untouched.
    const canFloorProbes =
      block.joins.length > originalJoinCount &&
      block.joins.every(
        (join) =>
          (join.on === undefined ||
            !blockHasStatementScopedCall({
              ...block,
              joins: [],
              select: [],
              predicates: [
                { left: join.on, operator: "IS TRUE", right: { kind: "literal", value: true } },
              ],
              groupBy: [],
              having: [],
              orderBy: [],
            })) &&
          (join.derived === undefined || !blockHasStatementScopedCall(join.derived)),
      );
    if (canFloorProbes) nextAlias.probeJoinFloor = block.joins.length;
    let deferredGroupedSelect = false;
    for (const item of block.select) {
      if (!expressionHasActiveCorrelatedSubquery(item.expression, nextAlias)) continue;
      if (grouped) {
        item.expression = rewriteAggregateInputs(block, item.expression, scope, nextAlias);
        if (!expressionHasActiveCorrelatedSubquery(item.expression, nextAlias)) continue;
        // The pass with resolved names computes it over the groups (reshapeForSubqueries).
        if (!nextAlias.resolvedNames && hasQuantifiedOverAggregate(item.expression)) {
          deferredGroupedSelect = true;
          continue;
        }
        if (hasCorrelatedQuantifiedOverAggregate(item.expression, nextAlias)) {
          throw new TypeError(
            "Correlated quantified subqueries over aggregate expressions are not supported",
          );
        }
        const allSources = [block.base, ...block.joins];
        const sourceByAlias = new Map(allSources.map((s) => [s.alias, s]));
        const singleAlias = allSources.length === 1 ? block.base.alias : undefined;
        const sourceColsMap = new Map<string, readonly string[] | undefined>();
        let allSourcesKnown = true;
        for (const s of allSources) {
          const cols = knownSourceColumns(s);
          sourceColsMap.set(s.alias, cols);
          if (cols === undefined) allSourcesKnown = false;
        }
        const uniqueOwnerOf = (colName: string): string | undefined => {
          if (singleAlias !== undefined) return singleAlias;
          if (!allSourcesKnown) return undefined;
          let owner: string | undefined;
          for (const [alias, cols] of sourceColsMap) {
            if (cols?.includes(colName) === true) {
              if (owner !== undefined) return undefined;
              owner = alias;
            }
          }
          return owner;
        };
        const normalizeGroupExpr = (expr: Expression): Expression => {
          if (singleAlias === undefined) return expr;
          if (expr.kind === "column") {
            const idSrc = identifierSource(expr);
            let colName: string | undefined;
            if (idSrc !== undefined) {
              const [first, second] = idSrc.parts;
              if (idSrc.parts.length === 1 && first !== undefined) colName = first;
              else if (idSrc.parts.length === 2 && first === singleAlias && second !== undefined) {
                colName = second;
              }
            } else if (rowFieldSource(expr) === undefined) {
              const dot = expr.reference.indexOf(".");
              if (dot === -1) colName = expr.reference;
              else if (expr.reference.slice(0, dot) === singleAlias) {
                colName = expr.reference.slice(dot + 1);
              }
            }
            if (colName !== undefined) {
              const normalized: Expression = { kind: "column", reference: colName };
              if (colName.includes(".")) rememberIdentifierSource(normalized, [colName], [true]);
              return normalized;
            }
            return expr;
          }
          return mapChildExpressions(expr, normalizeGroupExpr);
        };
        const groupedExprIdentities = new Set<string>();
        const groupedKeys = new Set<string>();
        const addGroupKey = (qualifier: string | undefined, colName: string): void => {
          if (qualifier === undefined) {
            groupedKeys.add(`1\0${colName}`);
            const owner = uniqueOwnerOf(colName);
            if (owner !== undefined) groupedKeys.add(`2\0${owner}\0${colName}`);
          } else {
            groupedKeys.add(`2\0${qualifier}\0${colName}`);
            if (uniqueOwnerOf(colName) === qualifier) groupedKeys.add(`1\0${colName}`);
          }
        };
        for (const group of block.groupBy) {
          groupedExprIdentities.add(encodeQueryIdentity(group));
          if (singleAlias !== undefined)
            groupedExprIdentities.add(encodeQueryIdentity(normalizeGroupExpr(group)));
          if (group.kind !== "column") continue;
          const field = rowFieldSource(group);
          if (field !== undefined) {
            const colName = sourceColsMap.get(field.qualifier)?.[field.ordinal];
            if (colName !== undefined) {
              addGroupKey(field.qualifier, colName);
              continue;
            }
          }
          const idSrc = identifierSource(group);
          if (idSrc !== undefined) {
            const [first, second] = idSrc.parts;
            if (idSrc.parts.length === 1 && first !== undefined) {
              addGroupKey(undefined, first);
            } else if (idSrc.parts.length === 2 && first !== undefined && second !== undefined) {
              addGroupKey(first, second);
            }
            continue;
          }
          const dot = group.reference.indexOf(".");
          if (dot === -1) addGroupKey(undefined, group.reference);
          else {
            const colName = group.reference.slice(dot + 1);
            addGroupKey(group.reference.slice(0, dot), colName);
          }
        }
        const isGroupedExpr = (expr: Expression): boolean => {
          return (
            groupedExprIdentities.has(encodeQueryIdentity(expr)) ||
            (singleAlias !== undefined &&
              groupedExprIdentities.has(encodeQueryIdentity(normalizeGroupExpr(expr))))
          );
        };
        const outerReferences = correlatedOuterReferencesStructured(
          item.expression,
          nextAlias,
          [],
          isGroupedExpr,
        );
        let deferredForCatalogPk = false;
        for (const ref of outerReferences) {
          let qualifier: string | undefined;
          let colName: string;
          if (ref.source !== undefined) {
            const [first, second] = ref.source.parts;
            if (ref.source.parts.length === 1 && first !== undefined) {
              colName = first;
            } else if (
              ref.source.parts.length === 2 &&
              first !== undefined &&
              second !== undefined
            ) {
              qualifier = first;
              colName = second;
            } else {
              colName = ref.reference;
            }
          } else {
            const dot = ref.reference.indexOf(".");
            if (dot === -1) {
              colName = ref.reference;
            } else {
              qualifier = ref.reference.slice(0, dot);
              colName = ref.reference.slice(dot + 1);
            }
          }
          const refKey = qualifier === undefined ? `1\0${colName}` : `2\0${qualifier}\0${colName}`;
          if (groupedKeys.has(refKey)) continue;
          if (!allSourcesKnown && !nextAlias.resolvedNames) {
            deferredForCatalogPk = true;
            break;
          }
          if (qualifier !== undefined) {
            if (sourceByAlias.has(qualifier)) {
              const cols = sourceColsMap.get(qualifier);
              if (cols !== undefined && !cols.includes(colName)) {
                throw new TypeError(`column "${colName}" does not exist`);
              }
            }
          } else if (allSourcesKnown) {
            const existsLocally = [...sourceColsMap.values()].some(
              (cols) => cols?.includes(colName) === true,
            );
            if (!existsLocally) {
              throw new TypeError(`column "${colName}" does not exist`);
            }
          }
          throw new TypeError(`Correlated subquery column must appear in GROUP BY: ${colName}`);
        }
        if (deferredForCatalogPk) {
          deferredGroupedSelect = true;
          continue;
        }
      }
      const prevLeaves = nextAlias.rewrittenGroupedLeaves;
      const rewrittenLeaves: Expression[] = [];
      if (grouped) nextAlias.rewrittenGroupedLeaves = rewrittenLeaves;
      try {
        item.expression = rewriteCorrelatedExpression(block, item.expression, scope, nextAlias);
      } finally {
        nextAlias.rewrittenGroupedLeaves = prevLeaves;
      }
      // Each decorrelated subquery leaf is functionally determined by the outer grouping keys.
      // Carrying only those leaves (not ungrouped sibling columns) makes that dependency explicit
      // to both grouped executors without legitimizing ungrouped sibling expressions.
      if (grouped) {
        for (const leaf of rewrittenLeaves) block.groupBy.push(clonePlanTree(leaf));
      }
    }
    assertNoCorrelation(block, nextAlias.deferred, deferScopedJoinOn, deferredGroupedSelect);
  } finally {
    nextAlias.probeJoinFloor = outerFloor;
  }
}

const readsSubqueryRows = ({ operator, right }: Predicate): boolean =>
  right.kind === "subquery" &&
  (operator === "IN" || operator === "NOT IN" || parseQuantified(operator) !== undefined);

function containsAggregateCall(expression: Expression): boolean {
  return hasAggregate(expression);
}

function hasCorrelatedQuantifiedOverAggregate(
  expression: Expression,
  nextAlias: NextAlias,
): boolean {
  if (
    expression.kind === "condition" &&
    (expression.operator === "IN" ||
      expression.operator === "NOT IN" ||
      parseQuantified(expression.operator) !== undefined) &&
    expression.right.kind === "subquery" &&
    !deferUnresolvedQuotedDotted(expression.right.block, nextAlias) &&
    blockReferencesOutside(expression.right.block) &&
    hasAggregate(expression.left)
  ) {
    return true;
  }
  if (expression.kind === "subquery" || expression.kind === "exists") return false;
  return childExpressions(expression).some((child) =>
    hasCorrelatedQuantifiedOverAggregate(child, nextAlias),
  );
}

function expressionHasActiveCorrelatedSubquery(
  expression: Expression,
  nextAlias: NextAlias,
): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") {
    return (
      !deferUnresolvedQuotedDotted(expression.block, nextAlias) &&
      blockReferencesOutside(expression.block)
    );
  }
  return childExpressions(expression).some((child) =>
    expressionHasActiveCorrelatedSubquery(child, nextAlias),
  );
}

/** Structured outer references used by active correlated subqueries inside one expression, in
 * depth-first order. For quantified conditions (`lhs IN/ANY/ALL (SELECT ...)`), plain columns in
 * `lhs` (outside aggregates) are also collected because decorrelation absorbs `lhs` into the
 * correlation join key. */
function correlatedOuterReferencesStructured(
  expression: Expression,
  nextAlias: NextAlias,
  references: StructuredOuterRef[] = [],
  isGroupedExpr?: (expr: Expression) => boolean,
): StructuredOuterRef[] {
  if (
    (expression.kind === "subquery" || expression.kind === "exists") &&
    !deferUnresolvedQuotedDotted(expression.block, nextAlias) &&
    blockReferencesOutside(expression.block)
  ) {
    collectOutsideReferences(expression.block, new Set(), [], references);
    return references;
  }
  if (
    expression.kind === "condition" &&
    (expression.operator === "IN" ||
      expression.operator === "NOT IN" ||
      parseQuantified(expression.operator) !== undefined) &&
    expression.right.kind === "subquery" &&
    !deferUnresolvedQuotedDotted(expression.right.block, nextAlias) &&
    blockReferencesOutside(expression.right.block)
  ) {
    const collectProbeColumns = (node: Expression): void => {
      if (isGroupedExpr?.(node) === true) return;
      if (node.kind === "column") {
        references.push(structuredRefOf(node));
        return;
      }
      if (node.kind === "subquery" || node.kind === "exists" || isAggregateCall(node)) return;
      for (const child of childExpressions(node)) collectProbeColumns(child);
    };
    collectProbeColumns(expression.left);
  }
  for (const child of childExpressions(expression)) {
    correlatedOuterReferencesStructured(child, nextAlias, references, isGroupedExpr);
  }
  return references;
}

/** Rewrites correlated subqueries that an aggregate reads: they belong to the rows it collects. */
function rewriteAggregateInputs(
  block: CompiledQuery,
  expression: Expression,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression {
  if (isAggregateCall(expression)) {
    const rewrite = (input: Expression): Expression =>
      rewriteCorrelatedExpression(block, input, scope, nextAlias);
    expression.arguments = expression.arguments.map(rewrite);
    for (const order of expression.aggregateOrderBy ?? [])
      order.expression = rewrite(order.expression);
    return expression;
  }
  if (expression.kind === "subquery" || expression.kind === "exists") return expression;
  return mapChildExpressions(expression, (child) =>
    rewriteAggregateInputs(block, child, scope, nextAlias),
  );
}

/**
 * Moves subqueries out of the places no join can serve (engine/subquery-places.ts). Names must be
 * resolved for that, so the first pass keeps such a subquery as it stands.
 */
function reshapeForSubqueries(block: CompiledQuery, nextAlias: NextAlias): void {
  const inOuterJoin = block.joins.flatMap((join) =>
    holdsSubquery(join) && join.on !== undefined ? [join.on] : [],
  );
  const overGroups = block.having
    .filter(conditionReadsGroups)
    .flatMap(({ left, right }) => [left, right]);
  if (
    overGroups.length > 0 ||
    block.groupBy.length > 0 ||
    block.select.some(({ expression }) => containsAggregateCall(expression))
  )
    for (const { expression } of block.select)
      if (hasQuantifiedOverAggregate(expression)) overGroups.push(expression);
  if (nextAlias.resolvedNames) {
    if (inOuterJoin.length > 0) placeOuterJoinConditions(block, probeFilterColumns);
    if (overGroups.length > 0) splitGroups(block, nextAlias);
    return;
  }
  for (const expression of [...inOuterJoin, ...overGroups])
    for (const subquery of correlatedSubqueries(expression)) nextAlias.deferred.add(subquery);
}

/** Whether a subquery is compared with an aggregate, or with a row of a grouped query. */
function hasQuantifiedOverAggregate(expression: Expression): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") return false;
  if (expression.kind === "condition" && expression.right.kind === "subquery") {
    if (expression.left.kind === "list") return true;
    if (hasAggregate(expression.left) && blockReferencesOutside(expression.right.block))
      return true;
  }
  return (
    !isAggregateCall(expression) && someChildExpression(expression, hasQuantifiedOverAggregate)
  );
}

/** Runs the rewrite of `subquery`, whose own condition its probe source must not repeat. */
function whileActive<T>(subquery: CompiledQuery, nextAlias: NextAlias, run: () => T): T {
  const active = (nextAlias.activeSubqueries ??= new Set());
  active.add(subquery);
  try {
    return run();
  } finally {
    active.delete(subquery);
  }
}

/** Replaces every supported correlated subquery leaf inside an arbitrary expression. */
function rewriteCorrelatedExpression(
  block: CompiledQuery,
  expression: Expression,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression {
  if (
    expression.kind === "exists" &&
    !deferUnresolvedQuotedDotted(expression.block, nextAlias) &&
    blockReferencesOutside(expression.block)
  ) {
    const origin = clonePlanTree(expression);
    const rewritten = whileActive(expression.block, nextAlias, () =>
      decorrelateExistsExpression(block, expression, scope, nextAlias),
    );
    if (rewritten === undefined) return expression;
    if (rewritten !== expression) {
      rememberDecorrelatedOrigin(rewritten, origin);
    }
    if (nextAlias.rewrittenGroupedLeaves !== undefined && rewritten !== expression) {
      nextAlias.rewrittenGroupedLeaves.push(rewritten);
    }
    return rewritten;
  }
  if (expression.kind === "condition") {
    expression.left = rewriteCorrelatedExpression(block, expression.left, scope, nextAlias);
    if (
      expression.right.kind === "subquery" &&
      !deferUnresolvedQuotedDotted(expression.right.block, nextAlias) &&
      blockReferencesOutside(expression.right.block)
    ) {
      const origin = clonePlanTree(expression);
      const rightBlock = expression.right.block;
      const recordMintedLeaves = (expr: Expression): void => {
        const leaves = nextAlias.rewrittenGroupedLeaves;
        if (leaves === undefined) return;
        const collectMinted = (node: Expression): void => {
          if (node.kind === "column") {
            const dot = node.reference.indexOf(".");
            if (dot !== -1 && isMinted(node.reference.slice(0, dot))) leaves.push(node);
            return;
          }
          for (const child of childExpressions(node)) collectMinted(child);
        };
        collectMinted(expr);
      };
      if (expression.operator === "IN" || expression.operator === "NOT IN") {
        const value = whileActive(rightBlock, nextAlias, () =>
          decorrelateQuantifiedExpression(
            block,
            expression.left,
            rightBlock,
            { comparison: "=", quantifier: "any" },
            scope,
            nextAlias,
            "IN",
          ),
        );
        if (value === undefined) return expression;
        const rewritten: Expression =
          expression.operator === "NOT IN" ? { kind: "not", operand: value } : value;
        rememberDecorrelatedOrigin(rewritten, origin);
        recordMintedLeaves(rewritten);
        return rewritten;
      }
      const quantified = parseQuantified(expression.operator);
      if (quantified !== undefined) {
        const rewritten = whileActive(rightBlock, nextAlias, () =>
          decorrelateQuantifiedExpression(
            block,
            expression.left,
            rightBlock,
            quantified,
            scope,
            nextAlias,
            "ANY/ALL",
          ),
        );
        if (rewritten === undefined) return expression;
        if (rewritten !== expression) {
          rememberDecorrelatedOrigin(rewritten, origin);
        }
        if (rewritten !== expression) recordMintedLeaves(rewritten);
        return rewritten;
      }
    }
    expression.right = rewriteCorrelatedExpression(block, expression.right, scope, nextAlias);
    return expression;
  }
  if (
    expression.kind === "subquery" &&
    !deferUnresolvedQuotedDotted(expression.block, nextAlias) &&
    blockReferencesOutside(expression.block)
  ) {
    const origin = clonePlanTree(expression);
    const rewritten = whileActive(expression.block, nextAlias, () =>
      decorrelateScalarSubquery(block, expression, scope, nextAlias),
    );
    if (rewritten === undefined) return expression;
    if (rewritten !== expression) {
      rememberDecorrelatedOrigin(rewritten, origin);
    }
    if (nextAlias.rewrittenGroupedLeaves !== undefined && rewritten !== expression) {
      nextAlias.rewrittenGroupedLeaves.push(rewritten);
    }
    return rewritten;
  }
  if (expression.kind === "binary") {
    expression.left = rewriteCorrelatedExpression(block, expression.left, scope, nextAlias);
    expression.right = rewriteCorrelatedExpression(block, expression.right, scope, nextAlias);
    return expression;
  }
  if (expression.kind === "logical") {
    expression.left = rewriteCorrelatedExpression(block, expression.left, scope, nextAlias);
    const previousConditional = nextAlias.inConditional;
    nextAlias.inConditional = true;
    try {
      expression.right = rewriteCorrelatedExpression(block, expression.right, scope, nextAlias);
    } finally {
      nextAlias.inConditional = previousConditional;
    }
    return expression;
  }
  if (expression.kind === "call") {
    if (expression.name === "COALESCE" && expression.arguments.length > 1) {
      const [first, ...rest] = expression.arguments;
      const rewrittenFirst =
        first === undefined ? [] : [rewriteCorrelatedExpression(block, first, scope, nextAlias)];
      const previousConditional = nextAlias.inConditional;
      nextAlias.inConditional = true;
      try {
        expression.arguments = [
          ...rewrittenFirst,
          ...rest.map((argument) => rewriteCorrelatedExpression(block, argument, scope, nextAlias)),
        ];
      } finally {
        nextAlias.inConditional = previousConditional;
      }
      return expression;
    }
    expression.arguments = expression.arguments.map((argument) =>
      rewriteCorrelatedExpression(block, argument, scope, nextAlias),
    );
    return expression;
  }
  if (expression.kind === "list") {
    expression.items = expression.items.map((item) =>
      rewriteCorrelatedExpression(block, item, scope, nextAlias),
    );
    return expression;
  }
  if (expression.kind === "not") {
    expression.operand = rewriteCorrelatedExpression(block, expression.operand, scope, nextAlias);
    return expression;
  }
  if (expression.kind === "case") {
    if (!expressionHasAnySubquery(expression)) return expression;
    const outerWasConditional = nextAlias.inConditional === true;
    const priorWhens: Expression[] = [];
    const canHoistGuard = (expr: Expression): boolean =>
      !outerWasConditional &&
      !expressionHasAnySubquery(expr) &&
      !expressionHasVolatileOrSequenceCall(expr);
    const buildGuardedPredicate = (target: Expression): Predicate | undefined => {
      if (!canHoistGuard(target) || priorWhens.some((prior) => !canHoistGuard(prior))) {
        return undefined;
      }
      return {
        left:
          priorWhens.length === 0
            ? clonePlanTree(target)
            : {
                kind: "case",
                branches: priorWhens.map((prior) => ({
                  when: clonePlanTree(prior),
                  then: { kind: "literal", value: false },
                })),
                otherwise: clonePlanTree(target),
              },
        operator: "IS TRUE",
        right: { kind: "literal", value: true },
      };
    };
    const withBranchGuard = <T>(
      conditional: boolean,
      predicate: Predicate | undefined,
      run: () => T,
    ): T => {
      const previousConditional = nextAlias.inConditional;
      const previousExtras = nextAlias.extraProbePredicates;
      if (conditional) nextAlias.inConditional = true;
      if (predicate !== undefined) {
        nextAlias.extraProbePredicates = [...(previousExtras ?? []), predicate];
      }
      try {
        return run();
      } finally {
        nextAlias.inConditional = previousConditional;
        nextAlias.extraProbePredicates = previousExtras;
      }
    };
    for (const branch of expression.branches) {
      branch.when = withBranchGuard(
        priorWhens.length > 0,
        priorWhens.length > 0 ? buildGuardedPredicate({ kind: "literal", value: true }) : undefined,
        () => rewriteCorrelatedExpression(block, branch.when, scope, nextAlias),
      );
      branch.then = withBranchGuard(true, buildGuardedPredicate(branch.when), () =>
        rewriteCorrelatedExpression(block, branch.then, scope, nextAlias),
      );
      priorWhens.push(branch.when);
    }
    if (expression.otherwise !== undefined) {
      const otherwise = expression.otherwise;
      expression.otherwise = withBranchGuard(
        true,
        priorWhens.length > 0 ? buildGuardedPredicate({ kind: "literal", value: true }) : undefined,
        () => rewriteCorrelatedExpression(block, otherwise, scope, nextAlias),
      );
    }
    return expression;
  }
  return expression;
}

function correlationAliasFactory(
  scope: Set<string>,
  resolvedNames: boolean,
  tableColumns?: ReadonlyMap<string, readonly string[]>,
): NextAlias {
  let sequence = 0;
  return Object.assign(
    () => {
      for (;;) {
        sequence += 1;
        const alias = mint("correlation alias", sequence);
        if (!scope.has(alias)) {
          scope.add(alias);
          return alias;
        }
      }
    },
    { resolvedNames, tableColumns, deferred: new WeakSet<CompiledQuery>() },
  );
}

/**
 * `inner` without a FROM source that reads the outer row (correlated-sources.ts), `inner` itself
 * where the rewrites take it as it is, or undefined: keep the subquery, the pass with resolved
 * names rewrites it.
 */
function separatedSubquery(
  block: CompiledQuery,
  inner: CompiledQuery,
  use: SubqueryUse,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
  isolated = needsOwnSource(inner, use),
): CompiledQuery | undefined {
  const ownSource = isolated || joinsReadHidden(inner);
  const joined = nextAlias.resolvedNames ? joinsReadOutside(inner) : needsResolvedNames(inner);
  // EXISTS and a scalar subquery have rewrites of their own for a correlation that is not a plain
  // comparison in the subquery's WHERE. The values of IN, ANY and ALL are read beside the outer
  // values instead, and so is any subquery with an outer join on the outer row.
  const beside = (rows: CompiledQuery): boolean =>
    use === "IN" || use === "ANY/ALL"
      ? !canExtractCorrelation(rows, scope, use, true)
      : joined && joinsReadOutside(rows);
  const separate = ownSource || sourcesReadOutside(inner);
  if (!separate && !joined && !beside(inner)) return inner;
  if (!nextAlias.resolvedNames) {
    nextAlias.deferred.add(inner);
    return undefined;
  }
  const outerScope: OuterScope = {
    block,
    aliases: scope,
    nextAlias,
    probes: (outer) =>
      outerProbeBlockForExpressions(
        block,
        outer,
        nextAlias.resolvedNames,
        nextAlias.probeJoinFloor,
        nextAlias.activeSubqueries,
        nextAlias.extraProbePredicates,
      ),
  };
  if (joined && !ownSource) hoistJoinConditions(inner);
  const rows = separate ? separateCorrelatedSources(inner, use, outerScope, ownSource) : inner;
  return beside(rows) ? readBesideOuterValues(rows, outerScope) : rows;
}

/** `left` compared with `right`, two rows of one or more fields, as PostgreSQL's row comparison. */
export function rowComparison(
  operator: ComparisonOperator,
  left: readonly Expression[],
  right: readonly Expression[],
): Expression {
  const field = (index: number, comparison: ComparisonOperator): Expression => ({
    kind: "condition",
    operator: comparison,
    left: clonePlanTree(left[index] ?? { kind: "literal", value: null }),
    right: clonePlanTree(right[index] ?? { kind: "literal", value: null }),
  });
  if (left.length === 1) return field(0, operator);
  const join = (connective: "and" | "or", parts: readonly Expression[]): Expression =>
    parts.reduceRight((rest, part) => ({
      kind: "logical",
      operator: connective,
      left: part,
      right: rest,
    }));
  const fields = left.map((_, index) => index);
  if (operator === "=")
    return join(
      "and",
      fields.map((index) => field(index, "=")),
    );
  if (operator === "<>" || operator === "!=")
    return join(
      "or",
      fields.map((index) => field(index, operator)),
    );
  const strict: ComparisonOperator = operator.startsWith(">") ? ">" : "<";
  const from = (index: number): Expression =>
    index === left.length - 1
      ? field(index, operator)
      : join("or", [field(index, strict), join("and", [field(index, "="), from(index + 1)])]);
  return from(0);
}

const boundsAreParameters = (block: CompiledQuery): boolean =>
  block.limitParameter !== undefined || block.offsetParameter !== undefined;

/** The WHERE condition as an expression, which `rewriteCorrelatedExpression` takes apart. */
function asExpression(predicate: Predicate): Predicate {
  return {
    left: {
      kind: "condition",
      operator: predicate.operator,
      left: predicate.left,
      right: predicate.right,
    },
    operator: "IS TRUE",
    right: { kind: "literal", value: true },
  };
}

/** `(a, b) IN (correlated subquery)` in WHERE: a row of the subquery equals it field by field. */
function rowMembership(
  block: CompiledQuery,
  fields: readonly Expression[],
  subquery: CompiledQuery,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Predicate | "consumed" | undefined {
  nameSetColumns(subquery);
  checkRowWidth(subquery, fields.length);
  if (!nextAlias.resolvedNames) {
    nextAlias.deferred.add(subquery);
    return undefined;
  }
  const alias = nextAlias();
  const rows: CompiledQuery = {
    sql: "(correlated rows)",
    base: { table: alias, alias, derived: subquery },
    joins: [],
    select: [{ expression: { kind: "literal", value: 1 }, alias: "value" }],
    predicates: fields.map((field, index) => ({
      left: outputColumn(alias, subquery.select[index]?.alias ?? ""),
      operator: "=",
      right: clonePlanTree(field),
    })),
    groupBy: [],
    having: [],
    orderBy: [],
  };
  return decorrelatePredicate(
    block,
    {
      left: { kind: "exists", block: rows, negated: false },
      operator: "IS TRUE",
      right: { kind: "literal", value: true },
    },
    scope,
    nextAlias,
  );
}

function outputColumn(alias: string, name: string): Expression {
  const expression: Expression = { kind: "column", reference: `${alias}.${name}` };
  if (name.includes(".")) rememberIdentifierSource(expression, [alias, name], [true, true]);
  return expression;
}

function checkRowWidth(subquery: CompiledQuery, width: number): void {
  if (subquery.select.some(({ expression }) => expression.kind === "wildcard")) return;
  if (subquery.select.length !== width)
    throw new TypeError(
      `subquery has too ${subquery.select.length < width ? "few" : "many"} columns`,
    );
}

/**
 * What an EXISTS over the correlated `raw` asks: whether `rows` returns a row, or a `condition`
 * where each member of a UNION answers for itself. Undefined: see `separatedSubquery`.
 */
function existenceOf(
  block: CompiledQuery,
  raw: CompiledQuery,
  nestedExpression: boolean,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
):
  | { readonly rows: CompiledQuery; readonly checked: boolean }
  | { readonly condition: Expression }
  | undefined {
  const defer = (): undefined => {
    nextAlias.deferred.add(raw);
    return undefined;
  };
  let rows = unwrapExistsBlock(raw);
  if (rows.base.union !== undefined && !nextAlias.resolvedNames) return defer();
  if (
    rows.limit !== undefined &&
    rows.limit > 0 &&
    (rows.offset ?? 0) === 0 &&
    !boundsAreParameters(rows)
  ) {
    const { limit, limitWithTies, orderBy, ...unbounded } = rows;
    void [limit, limitWithTies];
    // PostgreSQL still sorts the rows of an aggregate, and a sort key can fail.
    const aggregated = [...rows.select, ...orderBy].some(({ expression }) =>
      hasAggregate(expression),
    );
    rows = { ...unbounded, orderBy: aggregated ? orderBy : [] };
  }
  // There is a group, or a distinct row, where there is a row.
  if (
    rows.groupBy.length > 0 &&
    rows.having.length === 0 &&
    !blockHasRowWindow(rows) &&
    !rows.select.some(({ expression }) => hasAggregate(expression))
  )
    rows = { ...rows, groupBy: [], orderBy: [] };
  // The rewrite can drop parts of the EXISTS, so lowering checks the names and types of the whole.
  const discarded = clonePlanTree(raw);
  const members = existsInMembers(rows);
  if (members !== undefined) {
    recordDiscardedExists(block, discarded);
    return { condition: members };
  }
  const separate =
    rows.groupBy.length === 0 &&
    rows.limit !== 0 &&
    rows.select.some(({ expression }) => hasAggregate(expression)) &&
    (nestedExpression ||
      rows.orderBy.length > 0 ||
      rows.select.length !== 1 ||
      rows.select.some(({ alias }) => isMinted(alias)));
  const separated = separatedSubquery(
    block,
    rows,
    "EXISTS",
    scope,
    nextAlias,
    separate || needsOwnSource(rows, "EXISTS"),
  );
  if (separated === undefined) return defer();
  // Lowering would bind such a name to the source that hides the outer one. Here the whole EXISTS
  // is a source of the rewritten query, which checks it.
  const checked = !joinsReadHidden(discarded);
  if (checked) recordDiscardedExists(block, discarded);
  return { rows: separated, checked };
}

function decorrelatePredicate(
  block: CompiledQuery,
  predicate: Predicate,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Predicate | "consumed" | undefined {
  // EXISTS / NOT EXISTS as a bare WHERE conjunct.
  if (predicate.operator === "IS TRUE") {
    let node = predicate.left;
    let negated = false;
    while (node.kind === "not") {
      negated = !negated;
      node = node.operand;
    }
    if (node.kind !== "exists") return undefined;
    if (node.negated) negated = !negated;
    const rawInner = node.block;
    if (deferUnresolvedQuotedDotted(rawInner, nextAlias) || !blockReferencesOutside(rawInner))
      return undefined;
    if (resultIsVolatile(rawInner)) {
      throw new TypeError(
        "Correlated subqueries with volatile or sequence expressions are not supported",
      );
    }
    if (boundsAreParameters(rawInner)) {
      // A test of its own refuses bounds below zero, which rows that are only joined would hide.
      const exists = { ...node, negated };
      const found = whileActive(rawInner, nextAlias, () =>
        decorrelateExistsExpression(block, exists, scope, nextAlias),
      );
      if (found === undefined) return undefined;
      return { left: found, operator: "IS TRUE", right: { kind: "literal", value: true } };
    }
    const active = (nextAlias.activeSubqueries ??= new Set());
    active.add(rawInner);
    const existence = existenceOf(block, rawInner, false, scope, nextAlias);
    if (existence === undefined || "condition" in existence) {
      active.delete(rawInner);
      if (existence === undefined) return undefined;
      return {
        left: negated ? { kind: "not", operand: existence.condition } : existence.condition,
        operator: "IS TRUE",
        right: { kind: "literal", value: true },
      };
    }
    const inner = existence.rows;
    active.add(inner);
    try {
      // Only the select list read the outer row, and an EXISTS does not use it.
      if (!blockReferencesOutside(inner))
        return {
          left: { ...node, block: inner, negated },
          operator: "IS TRUE",
          right: { kind: "literal", value: true },
        };
      const answered = decorrelateAggregateExists(block, inner, negated, scope, nextAlias);
      if (answered !== undefined)
        return {
          left: answered,
          operator: "IS TRUE",
          right: { kind: "literal", value: true },
        };
      rejectGroupedInner(inner, "EXISTS");
      rejectCorrelatedLimitOffset(inner, "EXISTS");
      if (!canExtractCorrelation(inner, scope, "EXISTS", true)) {
        const replacement = decorrelateExistsWithProbes(
          block,
          { ...node, block: inner, negated },
          scope,
          nextAlias,
        );
        return {
          left: replacement,
          operator: "IS TRUE",
          right: { kind: "literal", value: true },
        };
      }
    } finally {
      active.delete(rawInner);
      active.delete(inner);
    }
    const keys = extractCorrelation(inner, scope, "EXISTS", true);
    const alias = nextAlias();
    const derived: CompiledQuery = {
      sql: "(correlated exists)",
      base: inner.base,
      joins: inner.joins,
      select: keys.map((key, index) => ({
        expression: key.inner,
        alias: correlationKeyAlias(index),
      })),
      predicates: inner.predicates,
      // Grouping by the keys deduplicates, so the join multiplies no outer row. The parser's
      // injected LIMIT 1 and any ORDER BY are dropped: existence ignores both; LIMIT 0 stays.
      groupBy: keys.map((key) => key.inner),
      having: [],
      orderBy: [],
      ...(inner.limit === 0 ? { limit: 0 } : {}),
    };
    if (existence.checked) markCheckedWhole(derived);
    const general = keys.some((key) => key.operator !== "=");
    pushCorrelationJoin(
      block,
      alias,
      derived,
      keys,
      general ? (negated ? "anti" : "semi") : negated ? "left" : "inner",
    );
    if (general) return "consumed";
    if (!negated) return "consumed";
    return {
      left: { kind: "column", reference: `${alias}.${correlationKeyAlias(0)}` },
      operator: "IS NULL",
      right: { kind: "literal", value: null },
    };
  }
  // outer IN / NOT IN (correlated subquery)
  if (
    (predicate.operator === "IN" || predicate.operator === "NOT IN") &&
    predicate.right.kind === "subquery"
  ) {
    const inner = predicate.right.block;
    if (deferUnresolvedQuotedDotted(inner, nextAlias)) return undefined;
    if (!blockReferencesOutside(inner)) {
      // Only once names are resolved: an unqualified outer reference inside the subquery would
      // otherwise be sealed into a derived block where resolution never reaches it.
      return predicate.operator === "IN" && nextAlias.resolvedNames
        ? rewriteUncorrelatedIn(block, predicate, inner, nextAlias)
        : undefined;
    }
    if (resultIsVolatile(inner)) {
      throw new TypeError(
        "Correlated subqueries with volatile or sequence expressions are not supported",
      );
    }
    if (predicate.left.kind === "list" && predicate.operator === "IN")
      return rowMembership(block, predicate.left.items, inner, scope, nextAlias);
    if (predicate.left.kind === "list" || boundsAreParameters(inner))
      return asExpression(predicate);
    const raw = inner;
    const active = (nextAlias.activeSubqueries ??= new Set());
    active.add(raw);
    try {
      const inner = separatedSubquery(block, raw, "IN", scope, nextAlias);
      if (inner === undefined) return undefined;
      rejectGroupedInner(inner, "IN");
      rejectCorrelatedLimitOffset(inner, "IN");
      const item = inner.select[0];
      if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
        throw new TypeError("An IN subquery must select exactly one column");
      }
      const keys = extractCorrelation(inner, scope, "IN", true);
      const general = keys.some((key) => key.operator !== "=");
      if (predicate.operator === "NOT IN" && general) {
        return decorrelateRangeNotIn(
          block,
          predicate.left,
          inner,
          item.expression,
          keys,
          nextAlias,
        );
      }
      if (predicate.operator === "NOT IN") {
        return decorrelateNotIn(block, predicate.left, inner, item.expression, keys, nextAlias);
      }
      const alias = nextAlias();
      const derived = correlatedValuesBlock(
        "(correlated in)",
        inner,
        item.expression,
        keys,
        nextAlias,
      );
      if (general) {
        const join = generalCorrelationJoin(
          alias,
          derived,
          [
            ...correlationKeyColumns(alias, keys),
            { kind: "column", reference: `${alias}.${correlationValueAlias()}` },
          ],
          [...keys.map((key) => key.outer), predicate.left],
          [...keys.map((key) => key.operator), "="],
        );
        join.kind = "semi";
        block.joins.push(join);
        return "consumed";
      }
      pushCorrelationJoin(block, alias, derived, keys, "inner");
      return {
        left: predicate.left,
        operator: "=",
        right: { kind: "column", reference: `${alias}.${correlationValueAlias()}` },
      };
    } finally {
      active.delete(raw);
    }
  }
  // outer comparison ANY / ALL (correlated subquery). At top-level WHERE, ANY is existence of a
  // true comparison; ALL is absence of a false or unknown comparison. Empty sets therefore keep
  // their standard false/true answers without materializing a per-row value list.
  const quantified = parseQuantified(predicate.operator);
  if (quantified !== undefined && predicate.right.kind === "subquery") {
    const raw = predicate.right.block;
    if (deferUnresolvedQuotedDotted(raw, nextAlias) || !blockReferencesOutside(raw))
      return undefined;
    if (resultIsVolatile(raw)) {
      throw new TypeError(
        "Correlated subqueries with volatile or sequence expressions are not supported",
      );
    }
    if (predicate.left.kind === "list" || boundsAreParameters(raw)) return asExpression(predicate);
    const active = (nextAlias.activeSubqueries ??= new Set());
    active.add(raw);
    const inner = separatedSubquery(block, raw, "ANY/ALL", scope, nextAlias);
    active.delete(raw);
    if (inner === undefined) return undefined;
    rejectGroupedInner(inner, "ANY/ALL");
    rejectCorrelatedLimitOffset(inner, "ANY/ALL");
    const item = inner.select[0];
    if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
      throw new TypeError("An ANY/ALL subquery must select exactly one column");
    }
    const keys = extractCorrelation(inner, scope, "ANY/ALL", true);
    const alias = nextAlias();
    const derived = correlatedValuesBlock(
      "(correlated quantified comparison)",
      inner,
      item.expression,
      keys,
      nextAlias,
    );
    const join = generalCorrelationJoin(
      alias,
      derived,
      correlationKeyColumns(alias, keys),
      keys.map((key) => key.outer),
      keys.map((key) => key.operator),
    );
    const value: Expression = {
      kind: "column",
      reference: `${alias}.${correlationValueAlias()}`,
    };
    const comparison: Expression = {
      kind: "condition",
      operator: quantified.comparison,
      left: clonePlanTree(predicate.left),
      right: value,
    };
    let quantifiedCondition: Expression = comparison;
    if (quantified.quantifier === "all") {
      quantifiedCondition = {
        kind: "logical",
        operator: "or",
        left: {
          kind: "logical",
          operator: "or",
          left: {
            kind: "condition",
            operator: "IS NULL",
            left: clonePlanTree(predicate.left),
            right: { kind: "literal", value: null },
          },
          right: {
            kind: "condition",
            operator: "IS NULL",
            left: value,
            right: { kind: "literal", value: null },
          },
        },
        right: { kind: "not", operand: comparison },
      };
    }
    join.on =
      join.on === undefined
        ? quantifiedCondition
        : { kind: "logical", operator: "and", left: join.on, right: quantifiedCondition };
    join.kind = quantified.quantifier === "all" ? "anti" : "semi";
    block.joins.push(join);
    return "consumed";
  }
  // comparison against a correlated scalar aggregate
  if (!comparisonOperators.has(predicate.operator)) return undefined;
  const scalarSide =
    predicate.left.kind === "subquery" &&
    !deferUnresolvedQuotedDotted(predicate.left.block, nextAlias) &&
    blockReferencesOutside(predicate.left.block)
      ? "left"
      : predicate.right.kind === "subquery" &&
          !deferUnresolvedQuotedDotted(predicate.right.block, nextAlias) &&
          blockReferencesOutside(predicate.right.block)
        ? "right"
        : undefined;
  if (scalarSide === undefined) return undefined;
  const subquery = scalarSide === "left" ? predicate.left : predicate.right;
  if (subquery.kind !== "subquery") return undefined;
  const active = (nextAlias.activeSubqueries ??= new Set());
  active.add(subquery.block);
  let value: Expression | undefined;
  try {
    value = decorrelateScalarSubquery(block, subquery, scope, nextAlias);
  } finally {
    active.delete(subquery.block);
  }
  if (value === undefined) return undefined;
  return scalarSide === "left"
    ? { left: value, operator: predicate.operator, right: predicate.right }
    : { left: predicate.left, operator: predicate.operator, right: value };
}

/**
 * The distinct (correlation keys, value) pairs of a correlated IN, ANY or ALL set, and the
 * exact-match side of both NOT IN rewrites.
 */
function correlatedValuesBlock(
  sql: string,
  inner: CompiledQuery,
  item: Expression,
  keys: readonly CorrelationKey[],
  nextAlias: NextAlias,
): CompiledQuery {
  const outputs: CompiledQuery["select"] = [
    ...keys.map((key, index) => ({
      expression: clonePlanTree(key.inner),
      alias: correlationKeyAlias(index),
    })),
    { expression: clonePlanTree(item), alias: correlationValueAlias() },
  ];
  const rows: CompiledQuery = {
    sql,
    base: clonePlanTree(inner.base),
    joins: clonePlanTree(inner.joins),
    select: outputs,
    predicates: clonePlanTree(inner.predicates),
    groupBy: [],
    having: [],
    orderBy: [],
  };
  if (!expressionHasAnySubquery(item)) {
    rows.groupBy = outputs.map(({ expression }) => clonePlanTree(expression));
    return rows;
  }
  // The subquery is computed for each row first, then the rows are grouped by its value.
  const alias = nextAlias();
  const columns = outputs.map(({ alias: name }): Expression => ({
    kind: "column",
    reference: `${alias}.${name}`,
  }));
  return {
    sql,
    base: { table: alias, alias, derived: rows },
    joins: [],
    select: outputs.map(({ alias: name }, index) => ({
      expression: columns[index] ?? { kind: "literal", value: null },
      alias: name,
    })),
    predicates: [],
    groupBy: columns.map((column) => clonePlanTree(column)),
    having: [],
    orderBy: [],
  };
}

/** The keys that join one row of flags for each tuple of outer values back to the outer rows. */
function flagKeys(keys: readonly CorrelationKey[]): CorrelationKey[] {
  // A NULL outer value satisfies no comparison, so it needs no flags. It does match itself here.
  return keys.map((key) =>
    key.operator === "IS NOT DISTINCT FROM" ? key : { ...key, operator: "=" },
  );
}

/**
 * A NOT IN that survived its exact-match anti-join holds when the joined flag row is absent (an
 * empty set, true even for a NULL probe), or when the probe is non-null and the set holds no NULL
 * (its total and non-null counts agree).
 */
function notInHolds(flagsAlias: string, probe: Expression): Predicate {
  const total: Expression = {
    kind: "column",
    reference: `${flagsAlias}.${correlationCountAlias()}`,
  };
  const nonNull: Expression = {
    kind: "column",
    reference: `${flagsAlias}.${correlationNonNullCountAlias()}`,
  };
  return {
    left: {
      kind: "logical",
      operator: "or",
      left: {
        kind: "condition",
        operator: "IS NULL",
        left: total,
        right: { kind: "literal", value: null },
      },
      right: {
        kind: "logical",
        operator: "and",
        left: {
          kind: "condition",
          operator: "IS NOT NULL",
          left: clonePlanTree(probe),
          right: { kind: "literal", value: null },
        },
        right: { kind: "condition", operator: "=", left: total, right: nonNull },
      },
    },
    operator: "IS TRUE",
    right: { kind: "literal", value: true },
  };
}

/**
 * Rewrites `probe NOT IN (correlated values)` without losing SQL's empty-set and NULL rules.
 *
 * One hash anti-join removes exact matches using a prefix-free composite key containing every
 * correlation key plus the compared value. A grouped left join then carries two counts for the
 * correlated set: total rows and non-null values. An absent group means the set is empty (true,
 * even for a NULL probe); otherwise the probe must be non-null and the two counts equal. The two
 * derived scans are bounded set-at-a-time work—no per-outer-row subquery or nested-loop join.
 */
function decorrelateNotIn(
  block: CompiledQuery,
  probe: Expression,
  inner: CompiledQuery,
  item: Expression,
  keys: CorrelationKey[],
  nextAlias: NextAlias,
): Predicate {
  const valuesAlias = nextAlias();
  const values = correlatedValuesBlock("(correlated not in values)", inner, item, keys, nextAlias);
  const tuple = (arguments_: Expression[]): Expression => ({
    kind: "call",
    name: "MINNOW_TUPLE_KEY",
    arguments: arguments_,
  });
  block.joins.push({
    table: valuesAlias,
    alias: valuesAlias,
    derived: values,
    kind: "anti",
    left: tuple([...keys.map((key) => clonePlanTree(key.outer)), clonePlanTree(probe)]),
    right: tuple([
      ...correlationKeyColumns(valuesAlias, keys),
      { kind: "column", reference: `${valuesAlias}.${correlationValueAlias()}` },
    ]),
  });

  const flagsAlias = nextAlias();
  const flags: CompiledQuery = {
    sql: "(correlated not in flags)",
    base: clonePlanTree(inner.base),
    joins: clonePlanTree(inner.joins),
    select: [
      ...keys.map((key, index) => ({
        expression: clonePlanTree(key.inner),
        alias: correlationKeyAlias(index),
      })),
      {
        expression: { kind: "call", name: "COUNT", arguments: [{ kind: "wildcard" }] },
        alias: correlationCountAlias(),
      },
      {
        expression: { kind: "call", name: "COUNT", arguments: [clonePlanTree(item)] },
        alias: correlationNonNullCountAlias(),
      },
    ],
    predicates: clonePlanTree(inner.predicates),
    groupBy: keys.map((key) => clonePlanTree(key.inner)),
    having: [],
    orderBy: [],
  };
  pushCorrelationJoin(block, flagsAlias, flags, keys, "left");

  return notInHolds(flagsAlias, probe);
}

/**
 * Range-correlated NOT IN uses a general anti-join for exact matches, then joins back one flag row
 * per distinct outer probe tuple. The counts preserve empty-set and NULL poisoning semantics.
 */
function decorrelateRangeNotIn(
  block: CompiledQuery,
  probe: Expression,
  inner: CompiledQuery,
  item: Expression,
  keys: CorrelationKey[],
  nextAlias: NextAlias,
): Predicate {
  const valuesAlias = nextAlias();
  const values = correlatedValuesBlock(
    "(range-correlated not in values)",
    inner,
    item,
    keys,
    nextAlias,
  );
  const exactMatch = generalCorrelationJoin(
    valuesAlias,
    values,
    [
      ...correlationKeyColumns(valuesAlias, keys),
      { kind: "column", reference: `${valuesAlias}.${correlationValueAlias()}` },
    ],
    [...keys.map((key) => clonePlanTree(key.outer)), clonePlanTree(probe)],
    [...keys.map((key) => key.operator), "="],
  );
  exactMatch.kind = "anti";
  block.joins.push(exactMatch);

  const probes = outerProbeBlock(
    block,
    keys,
    nextAlias.resolvedNames,
    nextAlias.activeSubqueries,
    raisesOnlyCardinality(inner, keys, item),
  );
  const probesAlias = nextAlias();
  const innerRowsAlias = nextAlias();
  const innerRows: CompiledQuery = {
    sql: "(range-correlated not in rows)",
    base: inner.base,
    joins: inner.joins,
    select: [
      ...keys.map((key, index) => ({
        expression: key.inner,
        alias: correlationKeyAlias(index),
      })),
      { expression: item, alias: correlationValueAlias() },
    ],
    predicates: inner.predicates,
    groupBy: [],
    having: [],
    orderBy: [],
  };
  const probeReferences = correlationProbeColumns(probesAlias, keys);
  const flags: CompiledQuery = {
    sql: "(range-correlated not in flags)",
    base: { table: probesAlias, alias: probesAlias, derived: probes },
    joins: [
      generalCorrelationJoin(
        innerRowsAlias,
        innerRows,
        correlationKeyColumns(innerRowsAlias, keys),
        probeReferences,
        keys.map(({ operator }) => operator),
      ),
    ],
    select: [
      ...probeReferences.map((expression, index) => ({
        expression,
        alias: correlationKeyAlias(index),
      })),
      {
        expression: { kind: "call", name: "COUNT", arguments: [{ kind: "wildcard" }] },
        alias: correlationCountAlias(),
      },
      {
        expression: {
          kind: "call",
          name: "COUNT",
          arguments: [
            { kind: "column", reference: `${innerRowsAlias}.${correlationValueAlias()}` },
          ],
        },
        alias: correlationNonNullCountAlias(),
      },
    ],
    predicates: [],
    groupBy: probeReferences,
    having: [],
    orderBy: [],
    ...(inner.limit === 0 ? { limit: 0 } : {}),
  };
  const flagsAlias = nextAlias();
  pushCorrelationJoin(block, flagsAlias, flags, flagKeys(keys), "left");

  return notInHolds(flagsAlias, probe);
}

/**
 * Produces the three-valued result of a correlated IN/ANY/ALL expression at any expression
 * position. Distinct outer probe tuples join the correlated set once, and grouped counts retain
 * the difference between true, false, unknown, and an empty set. Top-level WHERE predicates keep
 * their cheaper semi/anti-join rewrites; this path exists for OR, NOT, CASE, and select items.
 */
function decorrelateQuantifiedExpression(
  block: CompiledQuery,
  tested: Expression,
  subquery: CompiledQuery,
  quantified: { comparison: ComparisonOperator; quantifier: "any" | "all" },
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
  label: "IN" | "ANY/ALL",
): Expression | undefined {
  if (resultIsVolatile(subquery)) {
    throw new TypeError(
      "Correlated subqueries with volatile or sequence expressions are not supported",
    );
  }
  const tests = tested.kind === "list" ? tested.items : [tested];
  if (tests.length > 1) {
    nameSetColumns(subquery);
    checkRowWidth(subquery, tests.length);
  }
  const { limitParameter, offsetParameter } = subquery;
  const inner = separatedSubquery(block, subquery, label, scope, nextAlias);
  if (inner === undefined) return undefined;
  rejectGroupedInner(inner, label);
  rejectCorrelatedLimitOffset(inner, label);
  if (
    inner.select.length !== tests.length ||
    inner.select.some(({ expression }) => expression.kind === "wildcard")
  ) {
    throw new TypeError(
      label === "IN"
        ? "An IN subquery must select exactly one column"
        : "An ANY/ALL subquery must select exactly one column",
    );
  }
  const keys = extractCorrelation(inner, scope, label, true);
  const outerExpressions = [
    ...keys.map((key) => clonePlanTree(key.outer)),
    ...tests.map((test) => clonePlanTree(test)),
  ];
  const probes = outerProbeBlockForExpressions(
    block,
    outerExpressions,
    nextAlias.resolvedNames,
    nextAlias.probeJoinFloor,
    nextAlias.activeSubqueries,
    nextAlias.extraProbePredicates,
    raisesOnlyCardinality(inner, keys),
  );
  const probesAlias = nextAlias();
  const probeReferences = correlationProbeColumns(probesAlias, outerExpressions);

  const valueAlias = (index: number): string =>
    index === 0 ? correlationValueAlias() : correlationInputAlias(index);
  const innerRowsAlias = nextAlias();
  const innerRows: CompiledQuery = {
    sql: `(nested correlated ${label.toLowerCase()} rows)`,
    base: inner.base,
    joins: inner.joins,
    select: [
      ...keys.map((key, index) => ({
        expression: key.inner,
        alias: correlationKeyAlias(index),
      })),
      ...inner.select.map((item, index) => ({
        expression: item.expression,
        alias: valueAlias(index),
      })),
      { expression: { kind: "literal", value: 1 }, alias: correlationMarkerAlias() },
    ],
    predicates: inner.predicates,
    groupBy: [],
    having: [],
    orderBy: [],
  };
  const setJoin = generalCorrelationJoin(
    innerRowsAlias,
    innerRows,
    correlationKeyColumns(innerRowsAlias, keys),
    probeReferences.slice(0, keys.length),
    keys.map(({ operator }) => operator),
  );
  setJoin.kind = "left";

  const comparison = rowComparison(
    quantified.comparison,
    tests.map(
      (_, index) => probeReferences[keys.length + index] ?? { kind: "literal", value: null },
    ),
    tests.map((_, index) => ({
      kind: "column",
      reference: `${innerRowsAlias}.${valueAlias(index)}`,
    })),
  );
  const decisiveComparison: Expression =
    quantified.quantifier === "any"
      ? clonePlanTree(comparison)
      : { kind: "not", operand: clonePlanTree(comparison) };
  const truthMarker: Expression = {
    kind: "case",
    branches: [{ when: decisiveComparison, then: { kind: "literal", value: 1 } }],
    otherwise: { kind: "literal", value: null },
  };
  const flags: CompiledQuery = {
    sql: `(nested correlated ${label.toLowerCase()} flags)`,
    base: { table: probesAlias, alias: probesAlias, derived: probes },
    joins: [setJoin],
    select: [
      ...probeReferences.map((expression, index) => ({
        expression,
        alias: correlationKeyAlias(index),
      })),
      {
        expression: {
          kind: "call",
          name: "COUNT",
          arguments: [
            { kind: "column", reference: `${innerRowsAlias}.${correlationMarkerAlias()}` },
          ],
        },
        alias: correlationCountAlias(),
      },
      {
        expression: { kind: "call", name: "COUNT", arguments: [comparison] },
        alias: correlationDecisionCountAlias(),
      },
      {
        expression: { kind: "call", name: "COUNT", arguments: [truthMarker] },
        alias: correlationTruthCountAlias(),
      },
    ],
    predicates: [],
    groupBy: probeReferences,
    having: [],
    orderBy: [],
    ...(inner.limit === 0 ? { limit: 0 } : {}),
  };
  const flagsAlias = nextAlias();
  pushNullSafeProbeJoin(block, flagsAlias, flags, outerExpressions);

  const total: Expression = {
    kind: "column",
    reference: `${flagsAlias}.${correlationCountAlias()}`,
  };
  const decisions: Expression = {
    kind: "column",
    reference: `${flagsAlias}.${correlationDecisionCountAlias()}`,
  };
  const truths: Expression = {
    kind: "column",
    reference: `${flagsAlias}.${correlationTruthCountAlias()}`,
  };
  const defaultValue = quantified.quantifier === "all";
  const answer: Expression = {
    kind: "case",
    branches: [
      {
        when: {
          kind: "condition",
          operator: ">",
          left: truths,
          right: { kind: "literal", value: 0 },
        },
        then: { kind: "literal", value: !defaultValue },
      },
      {
        when: {
          kind: "condition",
          operator: "=",
          left: total,
          right: { kind: "literal", value: 0 },
        },
        then: { kind: "literal", value: defaultValue },
      },
      {
        when: { kind: "condition", operator: "<", left: decisions, right: total },
        then: { kind: "literal", value: null },
      },
    ],
    otherwise: { kind: "literal", value: defaultValue },
  };
  return guardParameterizedScalarBounds(answer, limitParameter, offsetParameter);
}

/**
 * Rewrites one correlated scalar-aggregate subquery into a left join against the grouped
 * aggregate, returning the expression that replaces the subquery node (COUNT wraps in COALESCE
 * so an unmatched group reads 0, matching the empty-subquery semantics).
 */
function decorrelateScalarSubquery(
  block: CompiledQuery,
  subquery: Extract<Expression, { kind: "subquery" }>,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression | undefined {
  const raw = subquery.block;
  // Tableless `(SELECT expr)` passthroughs inline directly into the outer expression with exact
  // row-by-row PostgreSQL semantics (including sequences/volatiles); table-backed correlated
  // subqueries cannot preserve volatile side effects under set-based decorrelation and refuse 0A000.
  const passthrough = scalarPassthrough(raw);
  if (passthrough !== undefined) return passthrough;
  if (resultIsVolatile(raw)) {
    throw new TypeError(
      "Correlated scalar subqueries with volatile or sequence expressions are not supported",
    );
  }
  let inner = raw;
  nameSetColumns(raw);
  const plain = raw.base.derived === undefined && raw.select[0]?.expression.kind !== "wildcard";
  const rows =
    plain && raw.select.length === 1 ? raw : scalarShape(raw, nextAlias.resolvedNames).rows;
  const spelled = readsSpellings(block, raw, nextAlias.resolvedNames);
  if (
    spelled ||
    sourcesReadOutside(rows) ||
    (nextAlias.resolvedNames ? joinsReadOutside(rows) : needsResolvedNames(raw)) ||
    needsOwnSource(rows, "scalar")
  ) {
    const { limitParameter, offsetParameter } = raw;
    const separated = separatedSubquery(
      block,
      raw,
      "scalar",
      scope,
      nextAlias,
      spelled || needsOwnSource(raw, "scalar"),
    );
    if (separated === undefined) return undefined;
    if (separated !== raw && separated.base.derived === raw)
      return guardParameterizedScalarBounds(
        decorrelateGeneralScalar(block, separated, scope, nextAlias),
        limitParameter,
        offsetParameter,
      );
    inner = separated;
  }
  // The JSON result's type must precede an empty correlated-input fallback.
  // Hoist a literal COALESCE fallback around the existing scalar aggregate rewrite;
  // resolving COALESCE(NULL, '[]') alone would incorrectly settle it as TEXT.
  const wrapped = inner.select[0];
  if (
    wrapped?.expression.kind === "call" &&
    wrapped.expression.name === "COALESCE" &&
    wrapped.expression.arguments.length === 2
  ) {
    const [aggregate, fallback] = wrapped.expression.arguments;
    if (
      aggregate?.kind === "call" &&
      aggregate.name === "JSON_ARRAYAGG" &&
      jsonCallSource(aggregate) !== undefined &&
      fallback?.kind === "literal"
    ) {
      inner.select[0] = { ...wrapped, expression: aggregate };
      const value = decorrelateScalarSubquery(
        block,
        { ...subquery, block: inner },
        scope,
        nextAlias,
      );
      if (value === undefined) return undefined;
      return { ...wrapped.expression, arguments: [value, fallback] };
    }
  }
  const item = inner.select[0];
  if (
    inner.select.length !== 1 ||
    item === undefined ||
    !isAggregateCall(item.expression) ||
    inner.groupBy.length > 0 ||
    inner.having.length > 0 ||
    inner.orderBy.length > 0 ||
    inner.limitParameter !== undefined ||
    inner.offsetParameter !== undefined ||
    (inner.limit !== undefined && inner.limit < 1) ||
    (inner.offset !== undefined && inner.offset > 0) ||
    blockHasRowWindow(inner) ||
    inner.base.derived !== undefined ||
    inner.joins.some((join) => join.derived !== undefined) ||
    (nextAlias.extraProbePredicates?.length ?? 0) > 0 ||
    !canExtractCorrelation(inner, scope, "scalar", true)
  ) {
    return decorrelateGeneralScalar(block, inner, scope, nextAlias);
  }
  const previewKeys = extractCorrelation(clonePlanTree(inner), scope, "scalar", true);
  if (
    previewKeys.some((key) => key.operator !== "=") &&
    (item.expression.arguments.length !== 1 || item.expression.aggregateOrderBy !== undefined)
  ) {
    return decorrelateGeneralScalar(block, inner, scope, nextAlias);
  }
  const keys = extractCorrelation(inner, scope, "scalar", true);
  if (keys.some((key) => key.operator !== "=")) {
    return decorrelateNonEqualityScalar(block, inner, item.expression, keys, nextAlias);
  }
  const alias = nextAlias();
  const derived: CompiledQuery = {
    sql: "(correlated scalar)",
    base: inner.base,
    joins: inner.joins,
    select: [
      ...keys.map((key, index) => ({
        expression: key.inner,
        alias: correlationKeyAlias(index),
      })),
      { expression: item.expression, alias: correlationValueAlias() },
    ],
    // The join back is on the keys, so an outer conjunct that decides a key value decides the
    // same rows here: `c.id = ?` outside becomes `o.customer_id = ?` inside, and the inner scan
    // takes the secondary index instead of grouping the whole table by the key.
    predicates: [
      ...inner.predicates,
      ...mirrorPredicatesThroughKeys(
        outerProbePredicates(
          block,
          keys.map((key) => key.outer),
          nextAlias.resolvedNames,
        ),
        keys,
      ),
    ],
    groupBy: keys.map((key) => key.inner),
    having: [],
    orderBy: [],
  };
  pushCorrelationJoin(block, alias, derived, keys, "left");
  let value: Expression = {
    kind: "column",
    reference: `${alias}.${correlationValueAlias()}`,
  };
  if (item.expression.name === "COUNT") {
    // COUNT over an empty group is 0, but the unmatched left-join side is NULL.
    value = { kind: "call", name: "COALESCE", arguments: [value, { kind: "literal", value: 0 }] };
  }
  return value;
}

/** A SELECT without a row source is already the scalar expression from its enclosing scope. */
function scalarPassthrough(inner: CompiledQuery): Expression | undefined {
  const item = inner.select[0];
  if (
    !isNoFromSource(inner.base) ||
    inner.base.derived !== undefined ||
    inner.joins.length > 0 ||
    inner.select.length !== 1 ||
    item === undefined ||
    inner.predicates.length > 0 ||
    inner.groupBy.length > 0 ||
    inner.having.length > 0 ||
    inner.orderBy.length > 0 ||
    inner.offset !== undefined ||
    inner.offsetParameter !== undefined ||
    inner.limitParameter !== undefined ||
    (inner.limit !== undefined && inner.limit < 1)
  ) {
    return undefined;
  }
  return clonePlanTree(item.expression);
}

interface ScalarShape {
  rows: CompiledQuery;
  expression: Expression;
  /** True when an outer aggregate wraps an inner derived table whose own LIMIT/OFFSET applies before aggregation. */
  aggregateAboveDerived: boolean;
  /**
   * When `expression` wraps a derived table that carries LIMIT/OFFSET, preserves the exact
   * evaluation boundary: references to `alias` project `rows.select` expressions BEFORE LIMIT,
   * while outer computation in `expression` evaluates AFTER LIMIT.
   */
  windowDerived?: {
    readonly alias: string;
  };
}

/**
 * Pulls a scalar expression through projection-only derived wrappers. The parser uses these
 * wrappers to hide ORDER BY support columns, and Kysely's JSON helpers use one to turn an
 * explicitly selected row into JSON. Row-affecting clauses remain on the deepest block, where
 * the probe rewrite can apply them once per outer key.
 */
function scalarShape(inner: CompiledQuery, resolvedNames = false): ScalarShape {
  const item = inner.select[0];
  if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
    throw new TypeError("A scalar subquery must select exactly one column");
  }
  let rows = inner;
  let expression: Expression = clonePlanTree(item.expression);
  let aggregateAboveDerived = false;
  let windowDerived: { readonly alias: string } | undefined;
  for (;;) {
    const derived = rows.base.derived;
    if (
      derived === undefined ||
      rows.joins.length > 0 ||
      rows.predicates.length > 0 ||
      rows.groupBy.length > 0 ||
      rows.having.length > 0 ||
      rows.orderBy.length > 0 ||
      blockHasRowWindow(rows) ||
      rows.distinctWildcard === true ||
      derived.select.some((selectItem) => selectItem.expression.kind === "wildcard")
    ) {
      break;
    }
    const outerAgg = hasAggregate(expression);
    const derivedAgg =
      derived.groupBy.length > 0 ||
      derived.having.length > 0 ||
      derived.select.some((selectItem) => hasAggregate(selectItem.expression));
    if (derivedAgg) {
      if (
        outerAgg ||
        derived.groupBy.length > 0 ||
        derived.having.length > 0 ||
        (blockHasRowWindow(derived) && expression.kind !== "column")
      ) {
        break;
      }
      const inlined = inlineDerivedProjection(expression, rows.base.alias, derived, resolvedNames);
      // Do not unwrap an aggregate derived block if the outer expression drops its aggregate
      // (e.g. `SELECT 42 FROM (SELECT MAX(x) ...) s`), which would lose the empty-input row.
      if (!hasAggregate(inlined)) {
        break;
      }
      expression = inlined;
      rows = derived;
      continue;
    }
    if (outerAgg) aggregateAboveDerived = true;
    if (blockHasRowWindow(derived)) {
      windowDerived = { alias: rows.base.alias };
      rows = derived;
      break;
    }
    // Do not inline across a non-window derived block if `expression` references an outer alias
    // that `derived` locally shadows (e.g. `SELECT s.y + t.id FROM (SELECT x AS y FROM u t ...) s`).
    const derivedLocalAliases = new Set([
      derived.base.alias,
      ...derived.joins.map((join) => join.alias),
    ]);
    const outerRefsInExpr: string[] = [];
    collectExpressionOutsideReferences(expression, new Set([rows.base.alias]), outerRefsInExpr);
    if (
      outerRefsInExpr.some((ref) => {
        const dot = ref.indexOf(".");
        return dot !== -1 && derivedLocalAliases.has(ref.slice(0, dot));
      })
    ) {
      break;
    }
    expression = inlineDerivedProjection(expression, rows.base.alias, derived, resolvedNames);
    rows = derived;
  }
  return {
    rows,
    expression,
    aggregateAboveDerived,
    ...(windowDerived === undefined ? {} : { windowDerived }),
  };
}

/**
 * Every column of `source`, for a wrapper that only filters its rows. `*` leaves out the engine's
 * own columns (a DISTINCT ON row number, an ORDER BY key), which the enclosing block still reads,
 * so a derived source that has any is listed by name.
 */
function probeFilterColumns(source: TableSource): CompiledQuery["select"] {
  const items = source.derived?.select ?? [];
  if (
    !items.some((item) => isMinted(item.alias)) ||
    items.some((item) => item.expression.kind === "wildcard") ||
    new Set(items.map((item) => derivedOutputLabel(item.alias))).size !== items.length
  )
    return [{ expression: { kind: "wildcard", table: source.alias }, alias: "*" }];
  return items.map((item) => ({
    expression: { kind: "column", reference: `${source.alias}.${derivedOutputLabel(item.alias)}` },
    alias: item.alias,
  }));
}

/** Replaces references to a derived row with the expressions that produced its named columns. */
function inlineDerivedProjection(
  expression: Expression,
  alias: string,
  derived: CompiledQuery,
  resolvedNames = false,
): Expression {
  const rewrite = (node: Expression): Expression => {
    if (node.kind === "column") {
      const parts = referenceParts(node);
      if (parts.length > 2) return node;
      if (parts.length === 2 && parts[0] !== alias) return node;
      const name = parts.length === 2 ? (parts[1] ?? "") : (parts[0] ?? "");
      const matches = derived.select.filter((item) => derivedOutputLabel(item.alias) === name);
      if (matches.length === 1) return columnValue(matches[0]?.expression ?? node);
      if (matches.length > 1) {
        throw new TypeError(`column reference "${name}" is ambiguous`);
      }
      if (
        (parts.length === 2 && parts[0] === alias) ||
        (parts.length === 1 && !name.includes(".") && resolvedNames)
      ) {
        throw new TypeError(
          parts.length === 2
            ? `column ${alias}.${name} does not exist`
            : `column ${name} does not exist`,
        );
      }
      return node;
    }
    return mapChildExpressions(node, rewrite);
  };
  return rewrite(expression);
}

/** ORDER BY may name a hidden or visible select alias; recover its row-level expression. */
function scalarOrderExpression(expression: Expression, rows: CompiledQuery): Expression {
  if (
    expression.kind !== "column" ||
    (expression.reference.includes(".") && identifierSource(expression)?.parts.length !== 1)
  ) {
    return clonePlanTree(expression);
  }
  const matches = rows.select.filter((item) => item.alias === expression.reference);
  return matches.length === 1
    ? clonePlanTree(matches[0]?.expression ?? expression)
    : clonePlanTree(expression);
}

/**
 * Orders `rows` as the one ordered query it reads. An aggregate that collects its rows takes them
 * in that query's order, which the joins of a rewrite do not keep.
 */
function inheritSourceOrder(rows: CompiledQuery): void {
  const { derived, alias } = rows.base;
  if (derived === undefined || rows.joins.length > 0 || rows.orderBy.length > 0) return;
  rows.orderBy = derived.orderBy.map((order, index) => {
    const { expression } = order;
    const named = derived.select.find(
      (item) => expression.kind === "column" && item.alias === expression.reference,
    );
    const label = named?.alias ?? correlationOrderAlias(index);
    if (named === undefined)
      derived.select.push({ expression: clonePlanTree(expression), alias: label });
    const value: Expression = {
      kind: "column",
      reference: `${alias}.${derivedOutputLabel(label)}`,
    };
    return { ...order, expression: value };
  });
}

/** An aggregate call, or ARRAY_AGG's with the wrapper lowering recognizes it by. */
function isAggregateOutput(expression: Expression): boolean {
  return isAggregateCall(expression) || isArrayAggregate(expression);
}

/** The aggregates `expression` computes with, in the order `mapChildExpressions` meets them. */
function aggregateOutputs(expression: Expression): Expression[] {
  return isAggregateOutput(expression)
    ? [expression]
    : childExpressions(expression).flatMap(aggregateOutputs);
}

/**
 * `expression` over the aggregates that a LEFT JOIN brings as columns (`output`, by position). An
 * outer row without a match reads them as NULL of their own types and COUNT as 0, so the
 * expression picks the same operators there as over a group (`max(ts) - min(ts)`), and
 * `coalesce(max(n), 1) / 2` divides as NUMERIC. A column that is not in `outerColumns` is NULL.
 */
function overJoinedAggregates(
  expression: Expression,
  output: (index: number) => Expression,
  outerColumns: ReadonlySet<string>,
): Expression {
  let next = 0;
  const above = (node: Expression): Expression => {
    if (isAggregateOutput(node)) {
      const value = output(next++);
      return node.kind === "call" && node.name === "COUNT"
        ? { kind: "call", name: "COALESCE", arguments: [value, { kind: "literal", value: 0 }] }
        : value;
    }
    if (node.kind === "column") {
      return outerColumns.has(structuredRefKey(node)) || outerColumns.has(node.reference)
        ? clonePlanTree(node)
        : { kind: "literal", value: null };
    }
    return mapChildExpressions(node, above);
  };
  return above(expression);
}

/**
 * General correlated scalar rewrite. Distinct outer probe tuples join the inner rows once,
 * ORDER BY/LIMIT rank within each probe, and one grouped result joins back by NULL-safe equality.
 * Aggregate expressions retain their empty-input rules; ordinary scalar rows use the internal
 * single-value aggregate, which raises the same cardinality error as an uncorrelated scalar.
 */
function decorrelateGeneralScalar(
  block: CompiledQuery,
  inner: CompiledQuery,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
  forceProbeLifted = false,
  fromExists = false,
): Expression {
  if (!fromExists) {
    if (blockHasOuterOnlyAggregate(inner)) {
      throw new TypeError(
        "Correlated scalar subqueries with outer-level aggregates are not supported",
      );
    }
  }
  const plain = raisesOnlyCardinality(inner);
  const shape = scalarShape(inner, nextAlias.resolvedNames);
  const rows = shape.rows;
  // A synthetic minted `ordered` wrapper (already unwrapped by `scalarShape`) around a `windowed`
  // source may have pushed an outer-only `ORDER BY` expression (e.g.
  // `SELECT row_number() OVER () AS "o.id" ORDER BY o.id`) into `windowed.block.select` as a
  // minted `order` column. Hoist such unused-by-window outer-only `order` expressions out of
  // `windowed.block` to `rows.orderBy` so normal probe decorrelation handles them cleanly.
  if (rows.joins.length === 0 && rows.base.windowed !== undefined) {
    const windowed = rows.base.windowed;
    const winUsed = new Set<string>();
    for (const spec of windowed.windows) {
      for (const a of spec.partitionAliases) winUsed.add(a);
      for (const o of spec.orderAliases) winUsed.add(o.alias);
      if (spec.argumentAlias !== undefined) winUsed.add(spec.argumentAlias);
    }
    const shapeCols = new Set<string>();
    const collectShapeCols = (e: Expression): void => {
      if (e.kind === "column") shapeCols.add(e.reference);
      else for (const child of childExpressions(e)) collectShapeCols(child);
    };
    collectShapeCols(shape.expression);
    const winInputScope = new Set([
      windowed.block.base.alias,
      ...windowed.block.joins.map((j) => j.alias),
    ]);
    const hoistMap = new Map<string, Expression>();
    for (const item of windowed.block.select) {
      if (!/^\0order \d+\0$/.test(item.alias)) continue;
      if (item.expression.kind !== "column") continue;
      if (identifierSource(item.expression)?.parts.length === 1) continue;
      if (winUsed.has(item.alias) || shapeCols.has(item.alias)) continue;
      const outRefs: string[] = [];
      collectExpressionOutsideReferences(item.expression, winInputScope, outRefs);
      if (!outRefs.some((r) => scope.has(r.split(".")[0] ?? ""))) continue;
      const innerUsed = [...expressionAliases(item.expression)].some((a) => winInputScope.has(a));
      if (innerUsed) continue;
      hoistMap.set(item.alias, item.expression);
    }
    if (hoistMap.size > 0) {
      windowed.block.select = windowed.block.select.filter((item) => !hoistMap.has(item.alias));
      if (windowed.block.select.length === 0) {
        windowed.block.select = [
          { expression: { kind: "literal", value: 1 }, alias: mint("window", 0) },
        ];
      }
      rows.select = rows.select.filter((item) => !hoistMap.has(item.alias));
      rows.orderBy = rows.orderBy.map((o) => {
        if (o.expression.kind === "column") {
          const hoisted = hoistMap.get(o.expression.reference);
          if (hoisted !== undefined) return { ...o, expression: clonePlanTree(hoisted) };
        }
        return o;
      });
    }
  }
  if (rows.joins.some((join) => join.full === true)) {
    throw new TypeError(
      "Correlated scalar or aggregate subqueries with FULL JOIN are not supported",
    );
  }
  if (rows.groupBy.length > 0 || rows.having.length > 0) {
    throw new TypeError("A correlated scalar subquery cannot use GROUP BY or HAVING");
  }
  if (rows.limitWithTies === true && rows.orderBy.length === 0) {
    throw new TypeError("A correlated scalar WITH TIES query requires ORDER BY");
  }
  if (
    rows.limitWithTies === true &&
    ((rows.offset ?? 0) > 0 || rows.offsetParameter !== undefined)
  ) {
    throw new TypeError("Correlated subqueries with OFFSET and WITH TIES are not supported");
  }
  if (resultIsVolatile(rows) || expressionHasVolatileOrSequenceCall(shape.expression)) {
    throw new TypeError(
      "Correlated scalar subqueries with volatile or sequence expressions are not supported",
    );
  }
  const checkNestedParamBounds = (nested: CompiledQuery, depth: number): void => {
    const nestedKind = syntheticProbeBlockKind(nested);
    if (nestedKind === "correlation-probes" || nestedKind === "correlation-probes-filtered") {
      return;
    }
    if (
      depth > 0 &&
      (nested.limitParameter !== undefined || nested.offsetParameter !== undefined)
    ) {
      throw new TypeError(
        "Nested parameterized LIMIT or OFFSET inside a correlated scalar subquery is not supported",
      );
    }
    const nextDepth = depth + (blockHasRowWindow(nested) ? 1 : 0);
    for (const source of [nested.base, ...nested.joins]) {
      if (source.derived !== undefined) checkNestedParamBounds(source.derived, nextDepth);
      if (source.union !== undefined) {
        for (const member of source.union.blocks) checkNestedParamBounds(member, nextDepth);
      }
      if (source.windowed !== undefined) {
        checkNestedParamBounds(source.windowed.block, nextDepth);
      }
    }
  };
  for (const source of [rows.base, ...rows.joins]) {
    if (source.derived !== undefined) checkNestedParamBounds(source.derived, 0);
    if (source.union !== undefined) {
      for (const member of source.union.blocks) checkNestedParamBounds(member, 0);
    }
    if (source.windowed !== undefined) checkNestedParamBounds(source.windowed.block, 0);
  }
  // Pull up plain derived base tables into `rows` (matching PostgreSQL subquery pull-up) so
  // `deferInnerEval` filters by surviving outer correlation keys BEFORE evaluating derived WHERE
  // predicates or fallible derived projections (e.g. `1/(x-100)` or `600/(x-100)`).
  if (
    nextAlias.resolvedNames &&
    shape.windowDerived === undefined &&
    !expressionHasAnySubquery(shape.expression)
  ) {
    const predicateReferencesComputedDerived = (
      expr: Expression,
      derivedAlias: string,
      derived: CompiledQuery,
    ): boolean => {
      if (expr.kind === "column") {
        const parts = referenceParts(expr);
        if (parts.length === 2 && parts[0] !== derivedAlias) return false;
        const name = parts.length === 2 ? (parts[1] ?? "") : (parts[0] ?? "");
        const match = derived.select.find((item) => derivedOutputLabel(item.alias) === name);
        return (
          match !== undefined &&
          match.expression.kind !== "column" &&
          match.expression.kind !== "literal"
        );
      }
      return childExpressions(expr).some((child) =>
        predicateReferencesComputedDerived(child, derivedAlias, derived),
      );
    };
    while (
      rows.joins.length === 0 &&
      rows.base.derived !== undefined &&
      rows.base.columnAliases === undefined &&
      !rows.predicates.some(
        (pred) => expressionHasAnySubquery(pred.left) || expressionHasAnySubquery(pred.right),
      ) &&
      !rows.orderBy.some((order) => expressionHasAnySubquery(order.expression))
    ) {
      const derived = rows.base.derived;
      const derivedAlias = rows.base.alias;
      const orderConsumedByWindow =
        (!hasAggregate(shape.expression) || shape.aggregateAboveDerived) && blockHasRowWindow(rows);
      if (
        blockHasRowWindow(derived) ||
        (derived.orderBy.length > 0 && (rows.orderBy.length > 0 || !orderConsumedByWindow)) ||
        derived.groupBy.length > 0 ||
        derived.having.length > 0 ||
        derived.distinctWildcard === true ||
        derived.pendingSelectShape?.distinct === true ||
        derived.joins.some((join) => join.full === true) ||
        derived.select.some(
          (item) =>
            item.expression.kind === "wildcard" ||
            containsAggregateOrWindow(item.expression) ||
            expressionHasAnySubquery(item.expression),
        ) ||
        derived.predicates.some(
          (pred) => expressionHasAnySubquery(pred.left) || expressionHasAnySubquery(pred.right),
        )
      ) {
        break;
      }
      const derivedSources = [derived.base.alias, ...derived.joins.map((join) => join.alias)];
      if (derivedSources.some((alias) => scope.has(alias))) {
        if (derived.joins.length > 0) break;
        const oldAlias = derived.base.alias;
        const freshAlias = nextAlias();
        const renameAlias = (expr: Expression): Expression => {
          if (expr.kind === "column") {
            const dot = expr.reference.indexOf(".");
            if (dot < 0) return { kind: "column", reference: `${freshAlias}.${expr.reference}` };
            if (expr.reference.slice(0, dot) === oldAlias) {
              return {
                kind: "column",
                reference: `${freshAlias}.${expr.reference.slice(dot + 1)}`,
              };
            }
            return expr;
          }
          return mapChildExpressions(expr, renameAlias);
        };
        derived.base = { ...derived.base, alias: freshAlias };
        derived.select = derived.select.map((item) => ({
          ...item,
          expression: renameAlias(item.expression),
        }));
        derived.predicates = derived.predicates.map((pred) => ({
          ...pred,
          left: renameAlias(pred.left),
          right: renameAlias(pred.right),
        }));
        derived.orderBy = derived.orderBy.map((order) => ({
          ...order,
          expression: renameAlias(scalarOrderExpression(order.expression, derived)),
        }));
      }
      const predicateReferencesOuter = (pred: Predicate): boolean =>
        [...expressionAliases(pred.left), ...expressionAliases(pred.right)].some((alias) =>
          scope.has(alias),
        );
      if (
        derived.predicates.length > 0 &&
        rows.predicates.some(
          (pred) =>
            predicateReferencesOuter(pred) &&
            (predicateReferencesComputedDerived(pred.left, derivedAlias, derived) ||
              predicateReferencesComputedDerived(pred.right, derivedAlias, derived)),
        )
      ) {
        break;
      }
      const inline = (expr: Expression): Expression =>
        inlineDerivedProjection(expr, derivedAlias, derived, true);
      const nextOrderBy =
        rows.orderBy.length > 0
          ? rows.orderBy.map((order) => ({
              ...order,
              expression: inline(scalarOrderExpression(order.expression, rows)),
            }))
          : derived.orderBy.map((order) => ({
              ...order,
              expression: scalarOrderExpression(order.expression, derived),
            }));
      const nextSelect = rows.select.map((item) => ({
        ...item,
        expression: inline(item.expression),
      }));
      const nextShapeExpr = inline(shape.expression);
      const nextOuterPreds = rows.predicates.map((pred) => ({
        ...pred,
        left: inline(pred.left),
        right: inline(pred.right),
      }));
      rows.base = derived.base;
      rows.joins = derived.joins;
      rows.select = nextSelect;
      rows.orderBy = nextOrderBy;
      rows.predicates = sortPredicatesByEvalCost([...derived.predicates, ...nextOuterPreds]);
      shape.expression = nextShapeExpr;
    }
  }
  if (hasAggregate(shape.expression)) inheritSourceOrder(rows);
  const inlinedShapeExpression =
    shape.windowDerived === undefined
      ? shape.expression
      : inlineDerivedProjection(
          shape.expression,
          shape.windowDerived.alias,
          rows,
          nextAlias.resolvedNames,
        );
  const expressionOutside: string[] = [];
  const expressionOutsideRefs: StructuredOuterRef[] = [];
  const innerSourceAliases = new Set([rows.base.alias, ...rows.joins.map((join) => join.alias)]);
  const getRowsLocalCols = memoizedCols(() => knownSourcesColumns([rows.base, ...rows.joins]));
  if (shape.windowDerived === undefined) {
    collectExpressionOutsideReferences(
      shape.expression,
      innerSourceAliases,
      expressionOutside,
      expressionOutsideRefs,
      getRowsLocalCols,
    );
  } else {
    // Outer references in `shape.expression` live in the outer wrapper's scope (`{ s }`), NOT in
    // `rows`'s scope — so an outer `t.id` is still recognized as an outer reference even if `rows`
    // locally aliases a table as `t` (`FROM u t`). References inside `rows.select` live in `rows`'s scope.
    const getWinCols = memoizedCols(() => {
      const allKnown = !rows.select.some((item) => item.expression.kind === "wildcard");
      return {
        cols: new Set(allKnown ? rows.select.map((item) => item.alias) : []),
        allKnown,
      };
    });
    collectExpressionOutsideReferences(
      shape.expression,
      new Set([shape.windowDerived.alias]),
      expressionOutside,
      expressionOutsideRefs,
      getWinCols,
    );
    for (const selectItem of rows.select) {
      collectExpressionOutsideReferences(
        selectItem.expression,
        innerSourceAliases,
        expressionOutside,
        expressionOutsideRefs,
        getRowsLocalCols,
      );
    }
  }
  const probeLifted =
    forceProbeLifted ||
    expressionOutside.length > 0 ||
    !canExtractCorrelation(rows, scope, "scalar", true);
  const references = probeLifted
    ? probeOuterReferencesStructured(rows, expressionOutsideRefs, scope, "scalar")
    : [];
  const keys = probeLifted
    ? takeCorrelationPredicates(rows, scope, true)
    : extractCorrelation(rows, scope, "scalar", true);
  const outerExpressions = probeLifted
    ? references.map<Expression>((ref) => {
        const expr: Expression = { kind: "column", reference: ref.reference };
        if (ref.source !== undefined) {
          rememberIdentifierSource(expr, ref.source.parts, ref.source.quoted);
        }
        return expr;
      })
    : keys.map((key) => clonePlanTree(key.outer));
  const originalExpression = clonePlanTree(inlinedShapeExpression);
  const { probes, skippedFilter } = outerProbeBlockWithMeta(
    block,
    outerExpressions,
    nextAlias.resolvedNames,
    nextAlias.probeJoinFloor,
    nextAlias.activeSubqueries,
    nextAlias.extraProbePredicates,
    plain,
  );
  const probesAlias = nextAlias();
  const probeReferences = correlationProbeColumns(probesAlias, outerExpressions);
  let probeKeyGuard: Expression | undefined;
  let crossJoinKeyPredicates: Predicate[] = [];
  if (probeLifted) {
    const replacements = new Map(
      references.map((ref, index) => [ref.key, probeReferences[index] ?? null]),
    );
    replacePlanReferences(rows, replacements);
    // For `windowDerived`, `shape.expression` only shadows the derived alias (`s`), never
    // `rows`'s internal table aliases (`u t`), so outer `t.id` rewrites to its probe column.
    const shapeScope =
      shape.windowDerived === undefined ? innerSourceAliases : new Set([shape.windowDerived.alias]);
    const shapeReplacements = filterScopedReplacements(replacements, shapeScope);
    if (shapeReplacements.size > 0) {
      shape.expression = replaceExpressionReferences(shape.expression, shapeReplacements);
    }
    const source = { table: probesAlias, alias: probesAlias, derived: probes };
    // A key reads the probe source as the rest of `rows` does: an expression over the outer row is
    // computed again from its columns there. A reference without a probe column stays an outer
    // reference, which is refused, and never a value that matches nothing.
    const keyProbes = keys.map((key) =>
      replaceExpressionReferences(clonePlanTree(key.outer), replacements),
    );
    const keysReadBase = keys.every((key) => {
      const parts = key.inner.kind === "column" ? referenceParts(key.inner) : [];
      return parts.length === 1 || parts[0] === rows.base.alias;
    });
    if (keys.length > 0 && (!keysReadBase || keys.some((key) => key.operator !== "="))) {
      probeKeyGuard = keys.reduce<Expression | undefined>((acc, key, index) => {
        const probe = keyProbes[index];
        if (probe === undefined) throw new Error("Correlation key is missing its probe");
        const cond: Expression = {
          kind: "condition",
          operator: key.operator,
          left: clonePlanTree(key.inner),
          right: clonePlanTree(probe),
        };
        return acc === undefined
          ? cond
          : { kind: "logical", operator: "and", left: acc, right: cond };
      }, undefined);
    }
    if (keys.length > 0 && keysReadBase) {
      rows.joins.unshift(
        generalCorrelationJoin(
          probesAlias,
          probes,
          keys.map((key) => key.inner),
          keyProbes,
          keys.map((key) => key.operator),
        ),
      );
    } else {
      // A probe introduced before the original joins is visible to every JOIN ON expression.
      // Keys that read one of those later joins remain WHERE predicates over the complete row.
      rows.joins.unshift(crossJoinPlan(source));
      crossJoinKeyPredicates = keyProbes.flatMap((right, index) => {
        const key = keys[index];
        return key === undefined ? [] : [{ left: key.inner, operator: key.operator, right }];
      });
    }
  }

  const finalRowsAlias = nextAlias();
  const projected: Array<{ expression: Expression; alias: string }> = [];
  const project = (expression: Expression, alias: string): Expression => {
    projected.push({ expression: clonePlanTree(expression), alias });
    return { kind: "column", reference: `${finalRowsAlias}.${alias}` };
  };
  const grouped = hasAggregate(shape.expression);
  // An aggregate without GROUP BY yields one row; ORDER BY, LIMIT and OFFSET on that block apply
  // to that row, after aggregation (PostgreSQL), never to the rows it aggregates. When an outer
  // aggregate wraps a derived table with LIMIT/OFFSET (e.g. JSON_ARRAYAGG over a limited subquery),
  // those row bounds apply to the derived rows BEFORE aggregation.
  const windowBeforeAggregate = shape.aggregateAboveDerived && blockHasRowWindow(rows);
  const postWindowEval = (!grouped || windowBeforeAggregate) && blockHasRowWindow(rows);
  // Sorting an aggregate's one row by an aggregate (`ORDER BY 1`, `ORDER BY max(v)`) changes
  // nothing; only ungrouped keys still order the input of STRING_AGG and JSON_ARRAYAGG below.
  const ordering = grouped
    ? rows.orderBy.filter((order) => !hasAggregate(scalarOrderExpression(order.expression, rows)))
    : rows.orderBy;
  const orderInputs = ordering.map((order, index) => ({
    reference: project(scalarOrderExpression(order.expression, rows), correlationOrderAlias(index)),
    direction: order.direction,
    ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
  }));

  let inputSequence = 0;
  const projectedColumns = new Map<string, Expression>();
  const resolveDerivedReference = (
    expression: Extract<Expression, { kind: "column" }>,
  ): Expression | undefined => {
    const wd = shape.windowDerived;
    if (wd === undefined) return undefined;
    const parts = referenceParts(expression);
    if (parts.length > 2) return undefined;
    if (parts.length === 2 && parts[0] !== wd.alias) return undefined;
    const name = parts.length === 2 ? (parts[1] ?? "") : (parts[0] ?? "");
    const matches = rows.select.filter((item) => derivedOutputLabel(item.alias) === name);
    if (matches.length === 1) return matches[0]?.expression;
    if (matches.length > 1) {
      throw new TypeError(`column reference "${name}" is ambiguous`);
    }
    if (
      (parts.length === 2 && parts[0] === wd.alias) ||
      (parts.length === 1 && !name.includes(".") && nextAlias.resolvedNames)
    ) {
      throw new TypeError(
        parts.length === 2
          ? `column ${wd.alias}.${name} does not exist`
          : `column ${name} does not exist`,
      );
    }
    return undefined;
  };
  const projectAfterWindow = (expression: Expression): Expression => {
    if (expression.kind === "column") {
      const cacheKey = structuredRefKey(expression);
      const existing = projectedColumns.get(cacheKey);
      if (existing !== undefined) return clonePlanTree(existing);
      const innerExpr = resolveDerivedReference(expression) ?? expression;
      const ref = project(innerExpr, correlationInputAlias(inputSequence++));
      projectedColumns.set(cacheKey, ref);
      return clonePlanTree(ref);
    }
    return mapChildExpressions(expression, projectAfterWindow);
  };
  const aggregateResult = (expression: Expression): Expression => {
    if (isAggregateCall(expression)) {
      const projectArgument = (argument: Expression): Expression => {
        if (argument.kind === "wildcard") return clonePlanTree(argument);
        // ARRAY_AGG keeps the wrapper that says how its element is stored: lowering recognizes the
        // aggregate by it, so only the element itself moves below the aggregate.
        if (argument.kind === "call" && argument.name === "MINNOW_ARRAY_ELEMENT")
          return { ...argument, arguments: argument.arguments.map(projectArgument) };
        return shape.windowDerived !== undefined && !expressionHasAnySubquery(argument)
          ? projectAfterWindow(argument)
          : project(argument, correlationInputAlias(inputSequence++));
      };
      const arguments_ = expression.arguments.map(projectArgument);
      const ownOrder = expression.aggregateOrderBy?.map((order) => ({
        expression: projectArgument(order.expression),
        direction: order.direction,
        ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
      }));
      const inheritedOrder =
        expression.name === "JSON_ARRAYAGG" || expression.name === "STRING_AGG"
          ? orderInputs.map(({ reference, direction, nulls }) => ({
              expression: clonePlanTree(reference),
              direction,
              ...(nulls === undefined ? {} : { nulls }),
            }))
          : undefined;
      const { aggregateOrderBy: ignoredOrder, ...base } = expression;
      void ignoredOrder;
      const aggregateOrder =
        ownOrder !== undefined && ownOrder.length > 0
          ? ownOrder
          : inheritedOrder !== undefined && inheritedOrder.length > 0
            ? inheritedOrder
            : undefined;
      const rewritten: Expression = {
        ...base,
        arguments: arguments_,
        ...(aggregateOrder === undefined ? {} : { aggregateOrderBy: aggregateOrder }),
      };
      copyJsonCall(expression, rewritten);
      return rewritten;
    }
    if (expression.kind === "column" || expression.kind === "wildcard") {
      if (probeLifted && expression.kind === "column") {
        const index = probeReferences.findIndex(
          (reference) =>
            reference.kind === "column" && reference.reference === expression.reference,
        );
        if (index >= 0) {
          return {
            kind: "column",
            reference: `${finalRowsAlias}.${correlationKeyAlias(index)}`,
          };
        }
      }
      if (forceProbeLifted && expression.kind === "column") {
        throw new TypeError(`column "${expression.reference}" must appear in GROUP BY`);
      }
      throw new TypeError("A correlated scalar aggregate cannot select an ungrouped inner column");
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      throw new TypeError("A correlated scalar aggregate cannot contain another subquery");
    }
    return mapChildExpressions(expression, aggregateResult);
  };

  const groupedValueExpression = grouped ? aggregateResult(shape.expression) : undefined;
  // An aggregate alone is the value; an expression over aggregates is computed above the join.
  const joinedAggregates =
    groupedValueExpression === undefined || isAggregateOutput(groupedValueExpression)
      ? undefined
      : aggregateOutputs(groupedValueExpression);
  const scalarValueArg = grouped
    ? undefined
    : shape.windowDerived !== undefined && !expressionHasAnySubquery(shape.expression)
      ? projectAfterWindow(shape.expression)
      : project(shape.expression, correlationValueAlias());

  // Push surviving correlation probes as a SEMI JOIN beneath derived-table bases that bypassed
  // full pull-up (e.g. derived ORDER BY or derived base joined to another table). Wrapping the
  // derived base in `(correlation probe filter)` filters unmatched inner keys BEFORE the derived
  // block's own WHERE, JOIN, GROUP BY, SELECT, and ORDER BY while preserving the exact evaluation
  // boundary between the derived block and enclosing joins.
  let baseProbeMatchedCount = 0;
  if (keys.length > 0) {
    const blockHasWindowOrFts = (q: CompiledQuery): boolean => {
      const walk = (expr: Expression): boolean => {
        if (expr.kind === "window" || expr.kind === "fts") return true;
        return childExpressions(expr).some(walk);
      };
      return (
        q.select.some((item) => walk(item.expression)) ||
        q.predicates.some((pred) => walk(pred.left) || walk(pred.right)) ||
        q.groupBy.some(walk) ||
        q.having.some((pred) => walk(pred.left) || walk(pred.right)) ||
        q.orderBy.some((order) => walk(order.expression))
      );
    };
    const blockReferencesAlias = (q: CompiledQuery, alias: string): boolean => {
      const exprUses = (expr: Expression): boolean => {
        if (expressionAliases(expr).has(alias)) return true;
        if (expr.kind === "subquery" || expr.kind === "exists") {
          return blockReferencesAlias(expr.block, alias);
        }
        return childExpressions(expr).some(exprUses);
      };
      const sourceUses = (src: TableSource): boolean =>
        (src.derived !== undefined && blockReferencesAlias(src.derived, alias)) ||
        (src.union?.blocks.some((member) => blockReferencesAlias(member, alias)) ?? false) ||
        (src.windowed !== undefined && blockReferencesAlias(src.windowed.block, alias));
      return (
        sourceUses(q.base) ||
        q.joins.some(
          (join) =>
            sourceUses(join) ||
            exprUses(join.left) ||
            exprUses(join.right) ||
            (join.on !== undefined && exprUses(join.on)),
        ) ||
        q.select.some((item) => exprUses(item.expression)) ||
        q.predicates.some((pred) => exprUses(pred.left) || exprUses(pred.right)) ||
        q.groupBy.some(exprUses) ||
        q.having.some((pred) => exprUses(pred.left) || exprUses(pred.right)) ||
        q.orderBy.some((order) => exprUses(order.expression))
      );
    };
    const sourceHasUniqueColumnNames = (src: TableSource): boolean => {
      if (src.windowed !== undefined || src.recursive !== undefined) return false;
      if (src.derived !== undefined) {
        if (src.derived.select.some((item) => item.expression.kind === "wildcard")) return false;
        const labels = src.derived.select.map((item) => derivedOutputLabel(item.alias));
        return new Set(labels).size === labels.length;
      }
      if (src.union !== undefined) {
        const first = src.union.blocks[0];
        if (first === undefined) return false;
        if (first.select.some((item) => item.expression.kind === "wildcard")) return false;
        const labels = first.select.map((item) => derivedOutputLabel(item.alias));
        return new Set(labels).size === labels.length;
      }
      return true;
    };
    interface ProbeKeyPair {
      inner: Expression;
      probeIndex: number;
      operator: CorrelationOperator;
    }
    const wrapSourceWithProbeSemiJoin = (
      originalBase: TableSource,
      matchedPairs: readonly ProbeKeyPair[],
    ): TableSource => {
      const baseAlias = originalBase.alias;
      const semiProbesAlias = nextAlias();
      const semiJoin: JoinPlan = {
        ...generalCorrelationJoin(
          semiProbesAlias,
          clonePlanTree(probes),
          matchedPairs.map((pair) => {
            const ref = pair.inner.kind === "column" ? pair.inner.reference : "";
            return {
              kind: "column" as const,
              reference: ref.includes(".") ? ref : `${baseAlias}.${ref}`,
            };
          }),
          matchedPairs.map((pair) => ({
            kind: "column" as const,
            reference: `${semiProbesAlias}.${correlationProbeAlias(pair.probeIndex)}`,
          })),
          matchedPairs.map((pair) => pair.operator),
        ),
        kind: "semi",
      };
      return {
        table: baseAlias,
        alias: baseAlias,
        derived: markSyntheticProbeBlock(
          {
            sql: "(correlation probe filter)",
            base: originalBase,
            joins: [semiJoin],
            select: probeFilterColumns(originalBase),
            predicates: [],
            groupBy: [],
            having: [],
            orderBy: [],
          },
          "correlation-probe-filter",
        ),
      };
    };
    const pushProbesIntoDerived = (
      source: TableSource,
      keyPairs: readonly ProbeKeyPair[],
      singleSource: boolean,
    ): number => {
      const derived = source.derived;
      const derivedKind = syntheticProbeBlockKind(derived);
      if (
        derived === undefined ||
        derivedKind === "correlation-probes" ||
        derivedKind === "correlation-probes-filtered" ||
        derivedKind === "correlation-probe-filter" ||
        blockHasRowWindow(derived) ||
        derived.base.noFrom === true ||
        derived.base.workTable === true ||
        derived.base.lateral === true ||
        !derived.joins.every(
          (join) => join.kind === "inner" || (join.kind === "left" && join.full !== true),
        ) ||
        blockHasWindowOrFts(derived) ||
        (derived.groupBy.length === 0 &&
          (derived.select.some((item) => hasAggregate(item.expression)) ||
            derived.having.length > 0)) ||
        (probeLifted && blockReferencesAlias(derived, probesAlias))
      ) {
        return 0;
      }
      const singleBaseWildcard =
        derived.select.length === 1 &&
        derived.select[0]?.expression.kind === "wildcard" &&
        (derived.select[0].expression.table === undefined ||
          derived.select[0].expression.table === derived.base.alias) &&
        derived.joins.length === 0 &&
        derived.groupBy.length === 0;
      const matchedPairs: ProbeKeyPair[] = [];
      for (const pair of keyPairs) {
        if (pair.inner.kind !== "column") continue;
        const parts = referenceParts(pair.inner);
        if (parts.length === 2 && parts[0] !== source.alias) continue;
        if (parts.length === 1 && !singleSource) continue;
        const colName = parts.length === 2 ? (parts[1] ?? "") : (parts[0] ?? "");
        // A source keyed by separateCorrelatedSources holds the rows of outer keys only.
        if (isMinted(colName)) continue;
        let innerExpr: Expression | undefined;
        if (singleBaseWildcard && source.columnAliases === undefined) {
          innerExpr = { kind: "column", reference: `${derived.base.alias}.${colName}` };
        } else {
          const matchingItems = derived.select.filter(
            (item, index) =>
              (source.columnAliases?.[index] ?? derivedOutputLabel(item.alias)) === colName,
          );
          if (matchingItems.length !== 1) continue;
          const item = matchingItems[0];
          if (item?.expression.kind !== "column") continue;
          innerExpr = item.expression;
        }
        if (derived.groupBy.length > 0) {
          const sig = encodeQueryIdentity(innerExpr);
          if (!derived.groupBy.some((g) => encodeQueryIdentity(g) === sig)) continue;
        }
        const innerParts = referenceParts(innerExpr);
        if (innerParts.length === 2 && innerParts[0] !== derived.base.alias) continue;
        if (innerParts.length === 1 && derived.joins.length > 0) continue;
        matchedPairs.push({
          inner: clonePlanTree(innerExpr),
          probeIndex: pair.probeIndex,
          operator: pair.operator,
        });
      }
      if (matchedPairs.length === 0) return 0;
      if (derived.base.derived !== undefined) {
        const pushed = pushProbesIntoDerived(
          derived.base,
          matchedPairs,
          derived.joins.length === 0,
        );
        if (pushed > 0) return pushed;
      }
      if (!sourceHasUniqueColumnNames(derived.base)) return 0;
      derived.base = wrapSourceWithProbeSemiJoin(derived.base, matchedPairs);
      return matchedPairs.length;
    };
    const rootKeyPairs: ProbeKeyPair[] = probeLifted
      ? keys.flatMap((key) => {
          const outerKey = key.outer.kind === "column" ? structuredRefKey(key.outer) : undefined;
          const probeIndex =
            outerKey !== undefined ? references.findIndex((ref) => ref.key === outerKey) : -1;
          return probeIndex >= 0 ? [{ inner: key.inner, probeIndex, operator: key.operator }] : [];
        })
      : keys.map((key, probeIndex) => ({
          inner: key.inner,
          probeIndex,
          operator: key.operator,
        }));
    if (rootKeyPairs.length > 0) {
      const nonProbeJoins = rows.joins.filter((join) => join.alias !== probesAlias);
      if (rows.base.derived !== undefined) {
        baseProbeMatchedCount = pushProbesIntoDerived(
          rows.base,
          rootKeyPairs,
          nonProbeJoins.length === 0,
        );
      } else if (
        !probeLifted &&
        nonProbeJoins.length > 0 &&
        rows.base.noFrom !== true &&
        rows.base.workTable !== true &&
        rows.base.lateral !== true &&
        nonProbeJoins.every(
          (join) => join.kind === "inner" || (join.kind === "left" && join.full !== true),
        ) &&
        sourceHasUniqueColumnNames(rows.base)
      ) {
        const directBasePairs = rootKeyPairs.filter((pair) => {
          if (pair.inner.kind !== "column") return false;
          const parts = referenceParts(pair.inner);
          return parts.length === 2 && parts[0] === rows.base.alias;
        });
        if (directBasePairs.length > 0) {
          rows.base = wrapSourceWithProbeSemiJoin(rows.base, directBasePairs);
          baseProbeMatchedCount = directBasePairs.length;
        }
      }
      for (const join of nonProbeJoins) {
        if (join.kind === "inner" && join.derived !== undefined) {
          pushProbesIntoDerived(join, rootKeyPairs, false);
        }
      }
    }
  }

  // Short-circuit inner predicates and projections when LIMIT is 0 or negative (or OFFSET is
  // negative), wrapping inner predicates in CASE so vectorized AND / scan pushdown cannot evaluate
  // eager inner errors like 1/(x-100) before NULL (LIMIT 0) or 2201W/2201X bound errors.
  const combineAnd = (
    left: Expression | undefined,
    right: Expression | undefined,
  ): Expression | undefined =>
    left === undefined
      ? right
      : right === undefined
        ? left
        : {
            kind: "logical",
            operator: "and",
            left: clonePlanTree(left),
            right: clonePlanTree(right),
          };
  const predicateAsExpression = (predicate: Predicate): Expression =>
    predicate.operator === "IS TRUE"
      ? clonePlanTree(predicate.left)
      : {
          kind: "condition",
          operator: predicate.operator,
          left: clonePlanTree(predicate.left),
          right: clonePlanTree(predicate.right),
          ...(predicate.escape === undefined ? {} : { escape: predicate.escape }),
        };
  const buildBoundCondition = (
    limit: number | undefined,
    limitParameter: number | undefined,
    offsetParameter: number | undefined,
  ): Expression | undefined => {
    let cond: Expression | undefined;
    if (limit === 0) {
      cond = combineAnd(cond, { kind: "literal", value: false });
    } else if (limitParameter !== undefined) {
      cond = combineAnd(cond, {
        kind: "logical",
        operator: "or",
        left: {
          kind: "condition",
          operator: "IS NULL",
          left: { kind: "parameter", index: limitParameter },
          right: { kind: "literal", value: null },
        },
        right: {
          kind: "condition",
          operator: ">",
          left: { kind: "parameter", index: limitParameter },
          right: { kind: "literal", value: 0 },
        },
      });
    }
    if (offsetParameter !== undefined) {
      cond = combineAnd(cond, {
        kind: "logical",
        operator: "or",
        left: {
          kind: "condition",
          operator: "IS NULL",
          left: { kind: "parameter", index: offsetParameter },
          right: { kind: "literal", value: null },
        },
        right: {
          kind: "condition",
          operator: ">=",
          left: { kind: "parameter", index: offsetParameter },
          right: { kind: "literal", value: 0 },
        },
      });
    }
    return cond;
  };
  const boundCondition = buildBoundCondition(rows.limit, rows.limitParameter, rows.offsetParameter);
  // Anchor inner predicates to `probesAlias` so `lower/from.ts` cannot push them below the
  // correlation join onto unmatched inner rows (e.g. an unmatched key with `1/(x-900)=0`). The
  // anchor itself moves down to the outer rows, so it reads a column that raises nothing, if any.
  const outerSources = [block.base, ...block.joins];
  const anchor =
    probeReferences[
      Math.max(
        0,
        outerExpressions.findIndex((outer) => computesWithoutError(outer, outerSources)),
      )
    ];
  const probeAnchor: Expression | undefined =
    anchor !== undefined
      ? {
          kind: "condition",
          operator: "IS NOT DISTINCT FROM",
          left: clonePlanTree(anchor),
          right: clonePlanTree(anchor),
        }
      : undefined;
  const guardPredicatesWith = (
    predicates: readonly Predicate[],
    guard: Expression | undefined,
    fallbackGuard: Expression | undefined = guard,
  ): Predicate[] => {
    if (predicates.length === 0) {
      return fallbackGuard === undefined
        ? []
        : [
            {
              left: clonePlanTree(fallbackGuard),
              operator: "IS TRUE",
              right: { kind: "literal", value: true },
            },
          ];
    }
    if (guard === undefined) return [...predicates];
    return predicates.map((predicate) => {
      const guarded: Expression = {
        kind: "case",
        branches: [
          {
            when: clonePlanTree(guard),
            then:
              predicate.operator === "IS TRUE"
                ? predicate.left
                : {
                    kind: "condition",
                    operator: predicate.operator,
                    left: predicate.left,
                    right: predicate.right,
                    ...(predicate.escape === undefined ? {} : { escape: predicate.escape }),
                  },
          },
        ],
        otherwise: { kind: "literal", value: false },
      };
      rememberRewrite(7, guarded);
      return {
        left: guarded,
        operator: "IS TRUE",
        right: { kind: "literal", value: true },
      };
    });
  };
  const predicateGuard = combineAnd(combineAnd(probeKeyGuard, probeAnchor), boundCondition);
  const guardInnerPredicates = (
    predicates: readonly Predicate[],
    anchor: boolean,
    extraGuard?: Expression,
  ): Predicate[] =>
    guardPredicatesWith(
      predicates,
      combineAnd(extraGuard, anchor ? predicateGuard : boundCondition),
      boundCondition,
    );

  const boundValidationFields = {
    ...(boundCondition !== undefined && rows.limitParameter !== undefined
      ? { limitValidationParameters: [rows.limitParameter] }
      : {}),
    ...(boundCondition !== undefined && rows.offsetParameter !== undefined
      ? { offsetValidationParameters: [rows.offsetParameter] }
      : {}),
  };
  const nestedBoundChecks: Array<{
    guard: Expression;
    limitParameter?: number;
    offsetParameter?: number;
  }> = [];
  let nestedSelectSeq = 0;
  const guardNestedBlockWithBound = (
    nested: CompiledQuery,
    activeBound: Expression | undefined,
    extraPredicates: readonly Predicate[] = [],
    nestedDepth = 0,
  ): CompiledQuery => {
    const nestedKind = syntheticProbeBlockKind(nested);
    if (nestedKind === "correlation-probes" || nestedKind === "correlation-probes-filtered") {
      return nested;
    }
    const ownBound = buildBoundCondition(
      nested.limit,
      nested.limitParameter,
      nested.offsetParameter,
    );
    const innerBound = combineAnd(activeBound, ownBound);
    const nextDepth = nestedDepth + (blockHasRowWindow(nested) ? 1 : 0);
    const mirroredGuard = extraPredicates.reduce<Expression | undefined>(
      (acc, pred) => combineAnd(acc, predicateAsExpression(pred)),
      undefined,
    );
    if (
      activeBound !== undefined &&
      (nested.limitParameter !== undefined || nested.offsetParameter !== undefined)
    ) {
      if (
        nestedDepth > 0 ||
        nested.limitWithTies === true ||
        nested.select.some((item) => item.expression.kind === "wildcard")
      ) {
        throw new TypeError(
          "Nested parameterized LIMIT or OFFSET inside a correlated scalar subquery is not supported",
        );
      }
      nestedBoundChecks.push({
        guard: clonePlanTree(activeBound),
        ...(nested.limitParameter === undefined ? {} : { limitParameter: nested.limitParameter }),
        ...(nested.offsetParameter === undefined
          ? {}
          : { offsetParameter: nested.offsetParameter }),
      });
      const rankedAlias = nextAlias();
      const rankedTable = nextAlias();
      const rnAlias = correlationRowNumberAlias();
      const innerSelect: Array<{ expression: Expression; alias: string }> = [];
      const outerSelect: Array<{ expression: Expression; alias: string }> = [];
      const orderAliases: Array<{
        alias: string;
        direction: "asc" | "desc";
        nulls?: "first" | "last";
      }> = [];
      if (nested.distinctWildcard === true || nested.pendingSelectShape?.distinct === true) {
        for (const item of nested.select) {
          innerSelect.push(item);
          outerSelect.push({
            expression: { kind: "column", reference: `${rankedAlias}.${item.alias}` },
            alias: item.alias,
          });
        }
        for (const order of nested.orderBy) {
          const orderExpr = scalarOrderExpression(order.expression, nested);
          const id = encodeQueryIdentity(orderExpr);
          const match = nested.select.find(
            (item) =>
              (order.expression.kind === "column" &&
                !order.expression.reference.includes(".") &&
                item.alias === order.expression.reference) ||
              encodeQueryIdentity(item.expression) === id,
          );
          if (match === undefined) {
            throw new TypeError(
              "Nested DISTINCT ORDER BY with parameterized LIMIT or OFFSET inside a correlated scalar subquery is not supported",
            );
          }
          orderAliases.push({
            alias: match.alias,
            direction: order.direction,
            ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
          });
        }
      } else {
        for (const item of nested.select) {
          const internalAlias = correlationInputAlias(300000 + nestedSelectSeq++);
          innerSelect.push({ expression: item.expression, alias: internalAlias });
          outerSelect.push({
            expression: { kind: "column", reference: `${rankedAlias}.${internalAlias}` },
            alias: item.alias,
          });
        }
        for (const order of nested.orderBy) {
          const orderAlias = correlationOrderAlias(100000 + nestedSelectSeq++);
          innerSelect.push({
            expression: scalarOrderExpression(order.expression, nested),
            alias: orderAlias,
          });
          orderAliases.push({
            alias: orderAlias,
            direction: order.direction,
            ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
          });
        }
      }
      const {
        limit: ignoredLimit,
        limitParameter: ignoredLimitParam,
        offset: ignoredOffset,
        offsetParameter: ignoredOffsetParam,
        limitWithTies: ignoredTies,
        ...nestedBase
      } = nested;
      void ignoredLimit;
      void ignoredLimitParam;
      void ignoredOffset;
      void ignoredOffsetParam;
      void ignoredTies;
      const guardedInner: CompiledQuery = {
        ...nestedBase,
        base: guardSourceWithBound(nested.base, innerBound, [], nextDepth),
        joins: guardInnerJoins(nested.joins, innerBound, nextDepth),
        select: innerSelect,
        predicates: [
          ...extraPredicates.map((p) => clonePlanTree(p)),
          ...guardPredicatesWith(
            nested.predicates,
            combineAnd(mirroredGuard, innerBound),
            innerBound,
          ),
        ],
        orderBy: [],
        ...boundValidationFields,
      };
      const rowNumber: Expression = { kind: "column", reference: `${rankedAlias}.${rnAlias}` };
      const windowPreds = rowWindowBoundPredicates(
        rowNumber,
        nested.limit,
        nested.limitParameter,
        nested.offset,
        nested.offsetParameter,
      );
      const limitParams = [
        ...(boundValidationFields.limitValidationParameters ?? []),
        ...(nested.limitParameter === undefined ? [] : [nested.limitParameter]),
      ];
      const offsetParams = [
        ...(boundValidationFields.offsetValidationParameters ?? []),
        ...(nested.offsetParameter === undefined ? [] : [nested.offsetParameter]),
      ];
      return {
        sql: "(guarded nested limited derived)",
        base: {
          table: rankedTable,
          alias: rankedAlias,
          windowed: {
            block: guardedInner,
            windows: [
              {
                alias: rnAlias,
                name: "ROW_NUMBER" as const,
                partitionAliases: [],
                orderAliases,
              },
            ],
          },
        },
        joins: [],
        select: outerSelect,
        predicates: windowPreds,
        groupBy: [],
        having: [],
        orderBy: [],
        ...(limitParams.length === 0 ? {} : { limitValidationParameters: limitParams }),
        ...(offsetParams.length === 0 ? {} : { offsetValidationParameters: offsetParams }),
      };
    }
    if (innerBound === undefined && mirroredGuard === undefined) return nested;
    return {
      ...nested,
      base: guardSourceWithBound(nested.base, innerBound, [], nextDepth),
      joins: guardInnerJoins(nested.joins, innerBound, nextDepth),
      predicates: [
        ...extraPredicates.map((p) => clonePlanTree(p)),
        ...guardPredicatesWith(
          nested.predicates,
          combineAnd(mirroredGuard, innerBound),
          innerBound,
        ),
      ],
      ...(innerBound !== undefined ? boundValidationFields : {}),
    };
  };
  const guardSourceWithBound = <T extends TableSource>(
    source: T,
    activeBound: Expression | undefined = boundCondition,
    mirroredPreds: readonly Predicate[] = [],
    nestedDepth = 0,
  ): T => {
    if (source.derived !== undefined) {
      const innerMirrored: Predicate[] = [];
      if (mirroredPreds.length > 0 && !blockHasRowWindow(source.derived)) {
        for (const pred of mirroredPreds) {
          const left = rewriteForInner(pred.left, source, source.derived, false);
          const right = rewriteForInner(pred.right, source, source.derived, false);
          if (left !== undefined && right !== undefined) {
            innerMirrored.push({ ...pred, left, right });
          }
        }
      }
      if (activeBound === undefined && innerMirrored.length === 0) return source;
      return {
        ...source,
        derived: guardNestedBlockWithBound(source.derived, activeBound, innerMirrored, nestedDepth),
      };
    }
    if (activeBound === undefined) return source;
    if (source.union !== undefined) {
      return {
        ...source,
        union: {
          ...source.union,
          blocks: source.union.blocks.map((member) =>
            guardNestedBlockWithBound(member, activeBound, [], nestedDepth),
          ),
        },
      };
    }
    if (source.windowed !== undefined) {
      return {
        ...source,
        windowed: {
          ...source.windowed,
          block: guardNestedBlockWithBound(source.windowed.block, activeBound, [], nestedDepth),
        },
      };
    }
    return source;
  };
  const guardInnerJoins = (
    joins: readonly JoinPlan[],
    activeBound: Expression | undefined = boundCondition,
    nestedDepth = 0,
  ): JoinPlan[] => {
    if (activeBound === undefined || joins.length === 0) return [...joins];
    const guardKey = (expr: Expression): Expression =>
      expr.kind === "column" || expr.kind === "literal" || expr.kind === "parameter"
        ? expr
        : {
            kind: "case",
            branches: [{ when: clonePlanTree(activeBound), then: expr }],
            otherwise: { kind: "literal", value: null },
          };
    return joins.map((join) => {
      // Never wrap the synthetic correlation-probe join: its `on` must stay an extractable hash
      // equi-join key so unmatched inner rows are dropped before inner predicates run.
      const joinProbeKind = syntheticProbeBlockKind(join.derived);
      if (
        join.alias === probesAlias ||
        joinProbeKind === "correlation-probes" ||
        joinProbeKind === "correlation-probes-filtered"
      ) {
        return join;
      }
      const guardedSource = guardSourceWithBound(join, activeBound, [], nestedDepth);
      return {
        ...guardedSource,
        left: guardKey(guardedSource.left),
        right: guardKey(guardedSource.right),
        ...(guardedSource.on === undefined
          ? {}
          : {
              on: {
                kind: "case" as const,
                branches: [{ when: clonePlanTree(activeBound), then: guardedSource.on }],
                otherwise: { kind: "literal" as const, value: false },
              },
            }),
      };
    });
  };

  const innerRowsAlias = nextAlias();
  const mirrored = probeLifted ? [] : mirrorPredicatesThroughKeys(probes.predicates, keys);
  const deferInnerEval =
    !probeLifted &&
    !projected.some((item) => expressionHasAnySubquery(item.expression)) &&
    !rows.predicates.some(
      (predicate) =>
        expressionHasAnySubquery(predicate.left) || expressionHasAnySubquery(predicate.right),
    );
  const orderedRowsPreds = sortPredicatesByEvalCost(rows.predicates);
  let rawRows: CompiledQuery;
  let matched: CompiledQuery;
  if (deferInnerEval) {
    // Evaluate inner predicates and projected expressions on `matched` AFTER joining with
    // `probes`, so unmatched inner keys and filtered-out outer probes never trigger eager 22012.
    const rawColAliases = new Map<string, string>();
    const rawColItems: Array<{ expression: Expression; alias: string }> = [];
    let rawColSeq = 0;
    const remapInnerExpr = (expression: Expression): Expression => {
      if (expression.kind === "column") {
        let alias = rawColAliases.get(expression.reference);
        if (alias === undefined) {
          alias = correlationInputAlias(100000 + rawColSeq++);
          rawColAliases.set(expression.reference, alias);
          rawColItems.push({ expression: clonePlanTree(expression), alias });
        }
        return { kind: "column", reference: `${innerRowsAlias}.${alias}` };
      }
      return mapChildExpressions(expression, remapInnerExpr);
    };
    const matchedProjected = projected.map(({ expression, alias }) => ({
      expression: remapInnerExpr(expression),
      alias,
    }));
    const matchedKeyGuard = keys.some((key) => key.operator !== "=")
      ? keys.reduce<Expression | undefined>((acc, key, index) => {
          const cond: Expression = {
            kind: "condition",
            operator: key.operator,
            left: { kind: "column", reference: `${innerRowsAlias}.${correlationKeyAlias(index)}` },
            right: clonePlanTree(probeReferences[index] ?? { kind: "literal", value: null }),
          };
          return combineAnd(acc, cond);
        }, undefined)
      : undefined;
    const predOnlyReadsBase = (pred: Predicate): boolean => {
      const aliases = [...expressionAliases(pred.left), ...expressionAliases(pred.right)];
      return (
        aliases.length > 0 &&
        aliases.every((alias) => alias === rows.base.alias) &&
        !expressionHasUnqualifiedColumn(pred.left) &&
        !expressionHasUnqualifiedColumn(pred.right)
      );
    };
    const keepBasePredsInRaw =
      baseProbeMatchedCount === keys.length && rows.joins.length > 0 && keys.length > 0;
    const deferMemo = createConstEvalMemo();
    let firstFalseIdx = -1;
    let firstDeferredConstErrorIdx = -1;
    for (let i = 0; i < orderedRowsPreds.length; i++) {
      const pred = orderedRowsPreds[i];
      if (pred === undefined) continue;
      if (firstFalseIdx === -1 && isConstantFalsePredicate(pred, deferMemo)) {
        firstFalseIdx = i;
      }
      if (
        firstDeferredConstErrorIdx === -1 &&
        !predOnlyReadsBase(pred) &&
        (hasConstantErrorCandidate(pred.left, deferMemo) ||
          hasConstantErrorCandidate(pred.right, deferMemo))
      ) {
        firstDeferredConstErrorIdx = i;
      }
    }
    const rawBasePreds: Predicate[] = [];
    const deferredPreds: Predicate[] = [];
    for (let i = 0; i < orderedRowsPreds.length; i++) {
      const pred = orderedRowsPreds[i];
      if (pred === undefined) continue;
      const blockedByEarlier =
        (firstFalseIdx !== -1 && i > firstFalseIdx) ||
        (firstDeferredConstErrorIdx !== -1 && i > firstDeferredConstErrorIdx);
      if (keepBasePredsInRaw && !blockedByEarlier && predOnlyReadsBase(pred)) {
        rawBasePreds.push(pred);
      } else {
        deferredPreds.push(pred);
      }
    }
    const remappedDeferred = deferredPreds.map((predicate) => ({
      ...predicate,
      left: remapInnerExpr(predicate.left),
      right: remapInnerExpr(predicate.right),
    }));
    const innerAnchorCond: Expression | undefined =
      keys.length > 0
        ? {
            kind: "condition",
            operator: "IS NOT DISTINCT FROM",
            left: { kind: "column", reference: `${innerRowsAlias}.${correlationKeyAlias(0)}` },
            right: { kind: "column", reference: `${innerRowsAlias}.${correlationKeyAlias(0)}` },
          }
        : undefined;
    let seenInnerConstError = false;
    const matchedPredicates: Predicate[] = [];
    for (let i = 0; i < remappedDeferred.length; i++) {
      const origPred = deferredPreds[i];
      const remapped = remappedDeferred[i];
      if (origPred === undefined || remapped === undefined) continue;
      const readsInner =
        expressionAliases(remapped.left).has(innerRowsAlias) ||
        expressionAliases(remapped.right).has(innerRowsAlias);
      const isConstError =
        hasConstantErrorCandidate(origPred.left, deferMemo) ||
        hasConstantErrorCandidate(origPred.right, deferMemo);
      const guard =
        seenInnerConstError && !readsInner && innerAnchorCond !== undefined
          ? combineAnd(matchedKeyGuard, innerAnchorCond)
          : matchedKeyGuard;
      matchedPredicates.push(...guardInnerPredicates([remapped], true, guard));
      if (isConstError && readsInner) {
        seenInnerConstError = true;
      }
    }
    const rawBoundPreds =
      rawBasePreds.length > 0
        ? guardPredicatesWith(rawBasePreds, boundCondition, boundCondition)
        : boundCondition === undefined
          ? []
          : [
              {
                left: clonePlanTree(boundCondition),
                operator: "IS TRUE" as const,
                right: { kind: "literal" as const, value: true },
              },
            ];
    rawRows = markSyntheticProbeBlock(
      {
        sql: "(correlated scalar input rows)",
        base: guardSourceWithBound(rows.base, boundCondition, mirrored),
        joins: guardInnerJoins(rows.joins),
        select: [
          ...keys.map((key, index) => ({
            expression: key.inner,
            alias: correlationKeyAlias(index),
          })),
          ...rawColItems,
        ],
        // Mirror outer probe range predicates onto inner keys for index pruning, and short-circuit
        // scanning completely when LIMIT is 0 / negative or OFFSET is negative.
        predicates: [...rawBoundPreds, ...mirrored],
        groupBy: [],
        having: [],
        orderBy: [],
        ...boundValidationFields,
      },
      "correlated-scalar-input-rows",
    );
    matched = {
      sql: "(correlated scalar matched probes)",
      base: { table: probesAlias, alias: probesAlias, derived: probes },
      joins: [
        generalCorrelationJoin(
          innerRowsAlias,
          rawRows,
          correlationKeyColumns(innerRowsAlias, keys),
          probeReferences,
          keys.map(({ operator }) => operator),
        ),
      ],
      select: [
        ...probeReferences.map((expression, index) => ({
          expression,
          alias: correlationKeyAlias(index),
        })),
        ...matchedProjected,
      ],
      predicates: matchedPredicates,
      groupBy: [],
      having: [],
      orderBy: [],
      ...boundValidationFields,
    };
  } else {
    rawRows = markSyntheticProbeBlock(
      {
        sql: "(correlated scalar input rows)",
        base: guardSourceWithBound(rows.base, boundCondition, mirrored),
        joins: guardInnerJoins(rows.joins),
        select: [
          ...(probeLifted ? probeReferences : keys.map((key) => key.inner)).map(
            (expression, index) => ({
              expression,
              alias: correlationKeyAlias(index),
            }),
          ),
          ...projected,
        ],
        // Every inner row must equal a surviving probe on the keys, so what the probe block filters
        // on its key columns filters the inner scan too: the range on the outer key becomes a
        // range on the inner key, and the scan prunes blocks by it instead of reading the table.
        predicates: [
          ...crossJoinKeyPredicates,
          ...guardInnerPredicates(orderedRowsPreds, probeLifted),
          ...mirrored,
        ],
        groupBy: [],
        having: [],
        orderBy: [],
        ...(boundCondition !== undefined && rows.limitParameter !== undefined
          ? { limitValidationParameters: [rows.limitParameter] }
          : {}),
        ...(boundCondition !== undefined && rows.offsetParameter !== undefined
          ? { offsetValidationParameters: [rows.offsetParameter] }
          : {}),
      },
      "correlated-scalar-input-rows",
    );
    matched = probeLifted
      ? rawRows
      : {
          sql: "(correlated scalar matched probes)",
          base: { table: probesAlias, alias: probesAlias, derived: probes },
          joins: [
            generalCorrelationJoin(
              innerRowsAlias,
              rawRows,
              correlationKeyColumns(innerRowsAlias, keys),
              probeReferences,
              keys.map(({ operator }) => operator),
            ),
          ],
          select: [
            ...probeReferences.map((expression, index) => ({
              expression,
              alias: correlationKeyAlias(index),
            })),
            ...projected.map(({ alias }) => ({
              expression: { kind: "column" as const, reference: `${innerRowsAlias}.${alias}` },
              alias,
            })),
          ],
          predicates: [],
          groupBy: [],
          having: [],
          orderBy: [],
        };
  }

  const kept = grouped && !windowBeforeAggregate ? aggregateRowKept(rows) : true;
  // Defer scalar cardinality (21000) to the outer expression whenever an outer filter, CASE/OR/
  // COALESCE short-circuit, volatile join, or row window could skip rows that produce >1 match.
  const deferCardinality =
    !grouped &&
    (rows.limit !== 1 || rows.limitWithTies === true) &&
    (postWindowEval ||
      skippedFilter ||
      nextAlias.inConditional === true ||
      block.predicates.length !== probes.predicates.length ||
      blockHasRowWindow(block));
  const firstRowAlias =
    postWindowEval && rows.limitWithTies !== true
      ? correlationRowNumberAlias()
      : correlationInputAlias(400000);
  let finalRows = matched;
  if (postWindowEval) {
    const rankedAlias = nextAlias();
    const rankedTable = nextAlias();
    const orderAliases = ordering.map((order, index) => ({
      alias: correlationOrderAlias(index),
      direction: order.direction,
      ...(order.nulls === undefined ? {} : { nulls: order.nulls }),
    }));
    const partitionAliases = outerExpressions.map((_, index) => correlationKeyAlias(index));
    const ranked = {
      table: rankedTable,
      alias: rankedAlias,
      windowed: {
        block: matched,
        windows: [
          {
            alias: correlationRowNumberAlias(),
            name: rows.limitWithTies === true ? ("RANK" as const) : ("ROW_NUMBER" as const),
            partitionAliases,
            orderAliases,
          },
          ...(deferCardinality && rows.limitWithTies === true
            ? [
                {
                  alias: firstRowAlias,
                  name: "ROW_NUMBER" as const,
                  partitionAliases,
                  orderAliases,
                },
              ]
            : []),
        ],
      },
    };
    const rowNumber: Expression = {
      kind: "column",
      reference: `${rankedAlias}.${correlationRowNumberAlias()}`,
    };
    const predicates = rowWindowBoundPredicates(
      rowNumber,
      rows.limit,
      rows.limitParameter,
      rows.offset,
      rows.offsetParameter,
    );
    finalRows = {
      sql: "(correlated scalar limited rows)",
      base: ranked,
      joins: [],
      select: [
        ...outerExpressions.map((_, index) => ({
          expression: {
            kind: "column" as const,
            reference: `${rankedAlias}.${correlationKeyAlias(index)}`,
          },
          alias: correlationKeyAlias(index),
        })),
        ...projected.map(({ alias }) => ({
          expression: { kind: "column" as const, reference: `${rankedAlias}.${alias}` },
          alias,
        })),
        ...(deferCardinality
          ? [
              {
                expression: {
                  kind: "column" as const,
                  reference: `${rankedAlias}.${firstRowAlias}`,
                },
                alias: firstRowAlias,
              },
            ]
          : []),
      ],
      predicates,
      groupBy: [],
      having: [],
      orderBy: [],
      ...(rows.limitParameter === undefined
        ? {}
        : { limitValidationParameters: [rows.limitParameter] }),
      ...(rows.offsetParameter === undefined
        ? {}
        : { offsetValidationParameters: [rows.offsetParameter] }),
    };
  } else if (deferCardinality) {
    const rankedAlias = nextAlias();
    const rankedTable = nextAlias();
    finalRows = {
      sql: "(correlated scalar numbered rows)",
      base: {
        table: rankedTable,
        alias: rankedAlias,
        windowed: {
          block: matched,
          windows: [
            {
              alias: firstRowAlias,
              name: "ROW_NUMBER" as const,
              partitionAliases: outerExpressions.map((_, index) => correlationKeyAlias(index)),
              orderAliases: [],
            },
          ],
        },
      },
      joins: [],
      select: [
        ...outerExpressions.map((_, index) => ({
          expression: {
            kind: "column" as const,
            reference: `${rankedAlias}.${correlationKeyAlias(index)}`,
          },
          alias: correlationKeyAlias(index),
        })),
        ...projected.map(({ alias }) => ({
          expression: { kind: "column" as const, reference: `${rankedAlias}.${alias}` },
          alias,
        })),
        {
          expression: { kind: "column" as const, reference: `${rankedAlias}.${firstRowAlias}` },
          alias: firstRowAlias,
        },
      ],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
  }

  let firstRowFilter: Expression | undefined;
  if (deferCardinality) {
    const rnRef: Expression = {
      kind: "column",
      reference: `${finalRowsAlias}.${firstRowAlias}`,
    };
    if (postWindowEval && rows.limitWithTies !== true && rows.offsetParameter !== undefined) {
      firstRowFilter = {
        kind: "condition",
        operator: "=",
        left: {
          kind: "binary",
          operator: "-",
          left: rnRef,
          right: {
            kind: "call",
            name: "COALESCE",
            arguments: [
              { kind: "parameter", index: rows.offsetParameter },
              { kind: "literal", value: 0 },
            ],
          },
        },
        right: { kind: "literal", value: 1 },
      };
    } else if (postWindowEval && rows.limitWithTies !== true && (rows.offset ?? 0) > 0) {
      firstRowFilter = {
        kind: "condition",
        operator: "=",
        left: rnRef,
        right: { kind: "literal", value: (rows.offset ?? 0) + 1 },
      };
    } else {
      firstRowFilter = {
        kind: "condition",
        operator: "=",
        left: rnRef,
        right: { kind: "literal", value: 1 },
      };
    }
  }
  const valueExpression: Expression = groupedValueExpression ?? {
    kind: "call",
    name: "MINNOW_SINGLE_VALUE",
    arguments: [
      scalarValueArg ?? { kind: "literal", value: null },
      ...(firstRowFilter === undefined ? [] : [firstRowFilter]),
    ],
  };

  const finalProbeReferences = correlationKeyColumns(finalRowsAlias, outerExpressions);
  const aggregate: CompiledQuery = {
    sql: "(correlated scalar result)",
    base: { table: finalRowsAlias, alias: finalRowsAlias, derived: finalRows },
    joins: [],
    select: [
      ...finalProbeReferences.map((expression, index) => ({
        expression,
        alias: correlationKeyAlias(index),
      })),
      ...(joinedAggregates === undefined
        ? [
            { expression: valueExpression, alias: correlationValueAlias() },
            { expression: { kind: "literal" as const, value: 1 }, alias: correlationMarkerAlias() },
          ]
        : joinedAggregates.map((expression, index) => ({
            expression,
            alias: correlationInputAlias(index),
          }))),
      ...(deferCardinality
        ? [
            {
              expression: {
                kind: "call" as const,
                name: "COUNT" as const,
                arguments: [{ kind: "wildcard" as const }],
              },
              alias: correlationCountAlias(),
            },
          ]
        : []),
    ],
    predicates: [],
    groupBy: finalProbeReferences,
    having: [],
    orderBy: [],
    ...(grouped && !windowBeforeAggregate && rows.limitParameter !== undefined
      ? { limitValidationParameters: [rows.limitParameter] }
      : {}),
    ...(grouped && !windowBeforeAggregate && rows.offsetParameter !== undefined
      ? { offsetValidationParameters: [rows.offsetParameter] }
      : {}),
  };
  const resultAlias = nextAlias();
  pushNullSafeProbeJoin(block, resultAlias, aggregate, outerExpressions);
  const marker: Expression = {
    kind: "column",
    reference: `${resultAlias}.${correlationMarkerAlias()}`,
  };
  const cardinalityBranch = (): { when: Expression; then: Expression } => {
    const member = (): CompiledQuery => ({
      sql: "(scalar cardinality row)",
      base: { table: DUAL_TABLE, alias: DUAL_TABLE, noFrom: true },
      joins: [],
      select: [{ expression: { kind: "literal", value: 1 }, alias: "1" }],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    });
    const unionAlias = nextAlias();
    const errorBlock: CompiledQuery = {
      sql: "(scalar cardinality error)",
      base: {
        table: unionAlias,
        alias: unionAlias,
        union: { blocks: [member(), member()], ops: ["union all"] },
      },
      joins: [],
      select: [{ expression: { kind: "column", reference: `${unionAlias}.1` }, alias: "1" }],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
    };
    return {
      when: {
        kind: "case",
        branches: [
          {
            when: {
              kind: "condition",
              operator: ">",
              left: { kind: "column", reference: `${resultAlias}.${correlationCountAlias()}` },
              right: { kind: "literal", value: 1 },
            },
            then: {
              kind: "condition",
              operator: "=",
              left: { kind: "subquery", block: errorBlock },
              right: { kind: "literal", value: 0 },
            },
          },
        ],
        otherwise: { kind: "literal", value: false },
      },
      then: { kind: "literal", value: null },
    };
  };
  const result: Expression =
    joinedAggregates !== undefined
      ? overJoinedAggregates(
          originalExpression,
          (index) => ({
            kind: "column",
            reference: `${resultAlias}.${correlationInputAlias(index)}`,
          }),
          new Set(references.map((ref) => ref.key)),
        )
      : {
          kind: "case",
          branches: [
            ...(deferCardinality ? [cardinalityBranch()] : []),
            {
              when: {
                kind: "condition",
                operator: "IS NULL",
                left: marker,
                right: { kind: "literal", value: null },
              },
              then: {
                kind: "literal",
                value:
                  originalExpression.kind === "call" && originalExpression.name === "COUNT"
                    ? 0
                    : null,
              },
            },
          ],
          otherwise: {
            kind: "column",
            reference: `${resultAlias}.${correlationValueAlias()}`,
          },
        };
  // A LIMIT 0 or a positive OFFSET leaves the aggregate's one row out: the subquery is empty,
  // so its value is NULL (even for COUNT, whose value over no input rows is 0). Wrap `result`
  // in an untaken CASE branch so the typed NULL keeps `result`'s SQL type instead of falling
  // back to untyped NULL / TEXT (e.g. in `UPDATE t SET v = (SELECT MAX(x) ... LIMIT 0)`).
  let finalExpression: Expression =
    kept === true
      ? result
      : kept === false
        ? {
            kind: "case",
            branches: [{ when: { kind: "literal", value: false }, then: result }],
            otherwise: { kind: "literal", value: null },
          }
        : {
            kind: "case",
            branches: [{ when: kept, then: result }],
            otherwise: { kind: "literal", value: null },
          };
  for (let i = nestedBoundChecks.length - 1; i >= 0; i--) {
    const check = nestedBoundChecks[i];
    if (check === undefined) continue;
    const checkBlock: CompiledQuery = {
      sql: "(validate nested scalar bounds)",
      base: { table: DUAL_TABLE, alias: DUAL_TABLE, noFrom: true },
      joins: [],
      select: [{ expression: { kind: "literal", value: 1 }, alias: "1" }],
      predicates: [],
      groupBy: [],
      having: [],
      orderBy: [],
      ...(check.limitParameter === undefined ? {} : { limitParameter: check.limitParameter }),
      ...(check.offsetParameter === undefined ? {} : { offsetParameter: check.offsetParameter }),
    };
    finalExpression = {
      kind: "case",
      branches: [
        {
          when: {
            kind: "case",
            branches: [
              {
                when: check.guard,
                then: {
                  kind: "condition",
                  operator: "=",
                  left: { kind: "subquery", block: checkBlock },
                  right: { kind: "literal", value: 0 },
                },
              },
            ],
            otherwise: { kind: "literal", value: false },
          },
          then: { kind: "literal", value: null },
        },
      ],
      otherwise: finalExpression,
    };
  }
  return guardParameterizedScalarBounds(finalExpression, rows.limitParameter, rows.offsetParameter);
}

/**
 * Attaches a lazy uncorrelated `(SELECT 1 LIMIT $l OFFSET $o)` initPlan check to a decorrelated
 * scalar expression. The subquery can only yield `1` or `NULL` (never `0`), so
 * the `ELSE` branch always preserves the value and type while raising `2201X`/`2201W` on negative
 * bounds if and only if at least one outer row reaches the expression — matching PostgreSQL.
 */
function guardParameterizedScalarBounds(
  expression: Expression,
  limitParameter: number | undefined,
  offsetParameter: number | undefined,
): Expression {
  if (limitParameter === undefined && offsetParameter === undefined) {
    return expression;
  }
  const check: CompiledQuery = {
    sql: "(validate scalar bounds)",
    base: { table: DUAL_TABLE, alias: DUAL_TABLE, noFrom: true },
    joins: [],
    select: [{ expression: { kind: "literal", value: 1 }, alias: "1" }],
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
    ...(limitParameter === undefined ? {} : { limitParameter }),
    ...(offsetParameter === undefined ? {} : { offsetParameter }),
  };
  return {
    kind: "case",
    branches: [
      {
        when: {
          kind: "condition",
          operator: "=",
          left: { kind: "subquery", block: check },
          right: { kind: "literal", value: 0 },
        },
        then: { kind: "literal", value: null },
      },
    ],
    otherwise: expression,
  };
}

/**
 * Whether the one row of an aggregate without GROUP BY survives the block's LIMIT and OFFSET:
 * a constant when both are, else a condition over their parameters. LIMIT NULL is no limit and
 * OFFSET NULL is none, as in PostgreSQL; negative values are rejected when the parameters bind.
 */
function aggregateRowKept(rows: CompiledQuery): Expression | boolean {
  const conditions: Expression[] = [];
  const nullOr = (index: number, operator: "<=" | ">=", bound: number): Expression => ({
    kind: "logical",
    operator: "or",
    left: {
      kind: "condition",
      operator: "IS NULL",
      left: { kind: "parameter", index },
      right: { kind: "literal", value: null },
    },
    right: {
      kind: "condition",
      operator,
      left: { kind: "parameter", index },
      right: { kind: "literal", value: bound },
    },
  });
  if (rows.limitParameter !== undefined) conditions.push(nullOr(rows.limitParameter, ">=", 1));
  else if (rows.limit !== undefined && rows.limit < 1) return false;
  if (rows.offsetParameter !== undefined) conditions.push(nullOr(rows.offsetParameter, "<=", 0));
  else if ((rows.offset ?? 0) > 0) return false;
  const [first, ...rest] = conditions;
  if (first === undefined) return true;
  return rest.reduce<Expression>(
    (left, right) => ({ kind: "logical", operator: "and", left, right }),
    first,
  );
}

/**
 * Aggregates a range-correlated scalar subquery once per distinct outer probe tuple. The probe
 * table prevents a general join from multiplying outer rows and lets the final join use equality
 * keys even when the original correlation uses `<`, `>=`, or another comparison.
 */
function decorrelateNonEqualityScalar(
  block: CompiledQuery,
  inner: CompiledQuery,
  aggregate: Extract<Expression, { kind: "call" }>,
  keys: CorrelationKey[],
  nextAlias: NextAlias,
): Expression {
  if (aggregate.aggregateOrderBy !== undefined) {
    throw new TypeError("A range-correlated scalar aggregate cannot use aggregate ORDER BY");
  }
  const argument = aggregate.arguments[0];
  if (aggregate.arguments.length !== 1 || argument === undefined) {
    throw new TypeError("A correlated scalar aggregate must have exactly one argument");
  }

  const probes = outerProbeBlock(
    block,
    keys,
    nextAlias.resolvedNames,
    nextAlias.activeSubqueries,
    raisesOnlyCardinality(inner, keys, aggregate),
  );
  const probesAlias = nextAlias();
  const innerRowsAlias = nextAlias();
  const innerRows: CompiledQuery = {
    sql: "(range-correlated scalar rows)",
    base: inner.base,
    joins: inner.joins,
    select: [
      ...keys.map((key, index) => ({
        expression: key.inner,
        alias: correlationKeyAlias(index),
      })),
      {
        expression: argument.kind === "wildcard" ? { kind: "literal", value: 1 } : argument,
        alias: correlationValueAlias(),
      },
    ],
    predicates: inner.predicates,
    groupBy: [],
    having: [],
    orderBy: [],
  };
  const joinedAggregate: Extract<Expression, { kind: "call" }> = {
    ...aggregate,
    arguments: [{ kind: "column", reference: `${innerRowsAlias}.${correlationValueAlias()}` }],
  };
  copyJsonCall(aggregate, joinedAggregate);
  const probeReferences = correlationProbeColumns(probesAlias, keys);
  const aggregateBlock: CompiledQuery = {
    sql: "(range-correlated scalar aggregate)",
    base: { table: probesAlias, alias: probesAlias, derived: probes },
    joins: [
      generalCorrelationJoin(
        innerRowsAlias,
        innerRows,
        correlationKeyColumns(innerRowsAlias, keys),
        probeReferences,
        keys.map(({ operator }) => operator),
      ),
    ],
    select: [
      ...probeReferences.map((expression, index) => ({
        expression,
        alias: correlationKeyAlias(index),
      })),
      { expression: joinedAggregate, alias: correlationValueAlias() },
    ],
    predicates: [],
    groupBy: probeReferences,
    having: [],
    orderBy: [],
  };
  const aggregateAlias = nextAlias();
  pushCorrelationJoin(block, aggregateAlias, aggregateBlock, flagKeys(keys), "left");

  let value: Expression = {
    kind: "column",
    reference: `${aggregateAlias}.${correlationValueAlias()}`,
  };
  if (aggregate.name === "COUNT") {
    value = { kind: "call", name: "COALESCE", arguments: [value, { kind: "literal", value: 0 }] };
  }
  return value;
}

/** Builds the hidden boolean flag used when correlated EXISTS is nested below OR/NOT/CASE. */
function decorrelateExistsExpression(
  block: CompiledQuery,
  exists: Extract<Expression, { kind: "exists" }>,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression | undefined {
  const rawInner = exists.block;
  if (resultIsVolatile(rawInner)) {
    throw new TypeError(
      "Correlated subqueries with volatile or sequence expressions are not supported",
    );
  }
  const existence = existenceOf(block, rawInner, true, scope, nextAlias);
  if (existence === undefined) return undefined;
  if ("condition" in existence) {
    const condition = rewriteCorrelatedExpression(block, existence.condition, scope, nextAlias);
    return exists.negated ? { kind: "not", operand: condition } : condition;
  }
  if (boundsAreParameters(rawInner) && existence.rows !== rawInner) {
    const { limitParameter, offsetParameter } = rawInner;
    const rows: Expression = { ...exists, block: existence.rows };
    const found = existsAmongRows(block, rows, scope, nextAlias);
    return guardParameterizedScalarBounds(found, limitParameter, offsetParameter);
  }
  return existsAmongRows(block, { ...exists, block: existence.rows }, scope, nextAlias);
}

function existsAmongRows(
  block: CompiledQuery,
  exists: Extract<Expression, { kind: "exists" }>,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression {
  const inner = exists.block;
  // Only the select list read the outer row, and an EXISTS does not use it.
  if (!blockReferencesOutside(inner)) return exists;
  const answered = decorrelateAggregateExists(block, inner, exists.negated, scope, nextAlias, true);
  if (answered !== undefined) return answered;
  rejectGroupedInner(inner, "EXISTS");
  rejectCorrelatedLimitOffset(inner, "EXISTS");
  if (!canExtractCorrelation(inner, scope, "EXISTS", true)) {
    return decorrelateExistsWithProbes(block, { ...exists, block: inner }, scope, nextAlias);
  }
  const keys = extractCorrelation(inner, scope, "EXISTS", true);
  if (keys.every(({ operator }) => operator === "=")) {
    const flagsAlias = nextAlias();
    const flags: CompiledQuery = {
      sql: "(nested correlated exists flags)",
      base: inner.base,
      joins: inner.joins,
      select: [
        ...keys.map((key, index) => ({
          expression: key.inner,
          alias: correlationKeyAlias(index),
        })),
        { expression: { kind: "literal", value: 1 }, alias: correlationMarkerAlias() },
      ],
      predicates: inner.predicates,
      // EXISTS only needs one flag per correlation tuple. This is the direct equality-key path
      // used by auth scopes such as `all_access OR EXISTS (...)` and cannot multiply outer rows.
      groupBy: keys.map((key) => key.inner),
      having: [],
      orderBy: [],
      ...(inner.limit === 0 ? { limit: 0 } : {}),
    };
    pushCorrelationJoin(block, flagsAlias, flags, keys, "left");
    return {
      kind: "condition",
      operator: exists.negated ? "IS NULL" : "IS NOT NULL",
      left: { kind: "column", reference: `${flagsAlias}.${correlationMarkerAlias()}` },
      right: { kind: "literal", value: null },
    };
  }
  const probes = outerProbeBlock(
    block,
    keys,
    nextAlias.resolvedNames,
    nextAlias.activeSubqueries,
    raisesOnlyCardinality(inner, keys),
  );
  const probesAlias = nextAlias();
  const innerRowsAlias = nextAlias();
  const innerRows: CompiledQuery = {
    sql: "(nested correlated exists rows)",
    base: inner.base,
    joins: inner.joins,
    select: keys.map((key, index) => ({
      expression: key.inner,
      alias: correlationKeyAlias(index),
    })),
    predicates: inner.predicates,
    groupBy: keys.map((key) => key.inner),
    having: [],
    orderBy: [],
  };
  const probeReferences = correlationProbeColumns(probesAlias, keys);
  const flags: CompiledQuery = {
    sql: "(nested correlated exists flags)",
    base: { table: probesAlias, alias: probesAlias, derived: probes },
    joins: [
      generalCorrelationJoin(
        innerRowsAlias,
        innerRows,
        correlationKeyColumns(innerRowsAlias, keys),
        probeReferences,
        keys.map(({ operator }) => operator),
      ),
    ],
    select: [
      ...probeReferences.map((expression, index) => ({
        expression,
        alias: correlationKeyAlias(index),
      })),
      { expression: { kind: "literal", value: 1 }, alias: correlationMarkerAlias() },
    ],
    predicates: [],
    groupBy: probeReferences,
    having: [],
    orderBy: [],
    ...(inner.limit === 0 ? { limit: 0 } : {}),
  };
  const flagsAlias = nextAlias();
  pushCorrelationJoin(block, flagsAlias, flags, flagKeys(keys), "left");
  return {
    kind: "condition",
    operator: exists.negated ? "IS NULL" : "IS NOT NULL",
    left: { kind: "column", reference: `${flagsAlias}.${correlationMarkerAlias()}` },
    right: { kind: "literal", value: null },
  };
}

/**
 * Decorrelation fallback for an EXISTS whose outer values occur below another subquery or in a
 * larger expression instead of as direct inner-column/outer-column predicates. Distinct outer
 * probe tuples become an ordinary derived source of the EXISTS body, and every outer reference
 * is rebound to that source. The whole nested tree can then use the normal recursive rewrites.
 */
function decorrelateExistsWithProbes(
  block: CompiledQuery,
  exists: Extract<Expression, { kind: "exists" }>,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression {
  const inner = exists.block;
  const references = probeOuterReferencesStructured(inner, [], scope, "EXISTS");

  const outerExpressions = references.map<Expression>((ref) => {
    const expr: Expression = { kind: "column", reference: ref.reference };
    if (ref.source !== undefined)
      rememberIdentifierSource(expr, ref.source.parts, ref.source.quoted);
    return expr;
  });
  const probes = outerProbeBlockForExpressions(
    block,
    outerExpressions,
    nextAlias.resolvedNames,
    nextAlias.probeJoinFloor,
    nextAlias.activeSubqueries,
    nextAlias.extraProbePredicates,
    raisesOnlyCardinality(inner),
  );
  const probesAlias = nextAlias();
  const probeReferences = correlationProbeColumns(probesAlias, references);
  const anyJoinRefsOuter = inner.joins.some((join, index) => {
    const stepAliases = visibleAliasesAtJoinStep(inner, index);
    const refs: string[] = [];
    collectExpressionOutsideReferences(join.left, stepAliases, refs);
    collectExpressionOutsideReferences(join.right, stepAliases, refs);
    if (join.on !== undefined) {
      collectExpressionOutsideReferences(join.on, stepAliases, refs);
    }
    return refs.some((reference) => scope.has(reference.split(".")[0] ?? ""));
  });
  if (anyJoinRefsOuter && inner.joins.some((join) => join.full === true)) {
    throw new TypeError(
      "Correlated outer references in JOIN ON with FULL JOIN of a subquery are not supported",
    );
  }
  replacePlanReferences(
    inner,
    new Map(references.map((ref, index) => [ref.key, probeReferences[index] ?? null])),
  );
  const probeJoinSource = crossJoinPlan({
    table: probesAlias,
    alias: probesAlias,
    derived: probes,
  });
  if (anyJoinRefsOuter) {
    inner.joins.unshift(probeJoinSource);
  } else {
    inner.joins.push(probeJoinSource);
  }

  const flagsAlias = nextAlias();
  const flags: CompiledQuery = {
    sql: "(probe-lifted correlated exists flags)",
    base: inner.base,
    joins: inner.joins,
    select: [
      ...probeReferences.map((expression, index) => ({
        expression,
        alias: correlationKeyAlias(index),
      })),
      { expression: { kind: "literal", value: 1 }, alias: correlationMarkerAlias() },
    ],
    predicates: inner.predicates,
    groupBy: probeReferences,
    having: [],
    orderBy: [],
    ...(inner.limit === 0 ? { limit: 0 } : {}),
  };
  const flagKeys = correlationKeyColumns(flagsAlias, outerExpressions);
  const probeConditions = outerExpressions.map<Expression>((outer, index) => ({
    kind: "condition",
    operator: "IS NOT DISTINCT FROM",
    left: outer,
    right: flagKeys[index] ?? { kind: "literal", value: null },
  }));
  let probeJoin = probeConditions[0];
  if (probeJoin === undefined) throw new Error("Correlation probe join is missing its key");
  for (const condition of probeConditions.slice(1)) {
    probeJoin = {
      kind: "logical",
      operator: "and",
      left: probeJoin,
      right: condition,
    };
  }
  block.joins.push({
    table: flagsAlias,
    alias: flagsAlias,
    derived: flags,
    kind: "left",
    left: { kind: "literal", value: null },
    right: { kind: "literal", value: null },
    on: probeJoin,
  });
  return {
    kind: "condition",
    operator: exists.negated ? "IS NULL" : "IS NOT NULL",
    left: { kind: "column", reference: `${flagsAlias}.${correlationMarkerAlias()}` },
    right: { kind: "literal", value: null },
  };
}

/** Rebinds qualified references everywhere below one plan without touching the probe definition. */
function replaceExpressionReferences(
  expression: Expression,
  replacements: ReadonlyMap<string, Expression | null>,
): Expression {
  const rewrite = (expression: Expression): Expression => {
    if (expression.kind === "column") {
      const replacement = replacements.get(structuredRefKey(expression));
      return replacement == null ? expression : columnValue(replacement);
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      replacePlanReferences(expression.block, replacements);
      return expression;
    }
    if (expression.kind === "window") {
      expression.partitionBy = expression.partitionBy.map(rewrite);
      for (const order of expression.orderBy) order.expression = rewrite(order.expression);
      if (expression.argument !== undefined) expression.argument = rewrite(expression.argument);
      return expression;
    }
    return mapChildExpressions(expression, rewrite);
  };
  return rewrite(expression);
}

function replacementQualifier(key: string): string | undefined {
  if (key.startsWith(`1${NUL}`)) return undefined;
  if (key.startsWith(`2${NUL}`)) {
    const sep = key.indexOf(NUL, 2);
    return sep === -1 ? undefined : key.slice(2, sep);
  }
  const dot = key.indexOf(".");
  return dot === -1 ? undefined : key.slice(0, dot);
}

function filterScopedReplacements(
  replacements: ReadonlyMap<string, Expression | null>,
  shadowedAliases: ReadonlySet<string>,
): ReadonlyMap<string, Expression | null> {
  for (const key of replacements.keys()) {
    const qualifier = replacementQualifier(key);
    if (qualifier !== undefined && shadowedAliases.has(qualifier)) {
      return new Map(
        [...replacements].filter(([ref]) => {
          const refQualifier = replacementQualifier(ref);
          return refQualifier === undefined || !shadowedAliases.has(refQualifier);
        }),
      );
    }
  }
  return replacements;
}

function scopedAliasesSet(node: object): ReadonlySet<string> | undefined {
  const aliases = scopedAliasesOf(node);
  return aliases === undefined ? undefined : new Set(aliases);
}

export function visibleAliasesAtJoinStep(block: CompiledQuery, index: number): ReadonlySet<string> {
  const join = block.joins[index];
  const recorded = join === undefined ? undefined : scopedAliasesSet(join);
  if (recorded !== undefined) return recorded;
  let commaWindowStart = -1;
  if (!(join !== undefined && isMinted(join.alias))) {
    for (let i = 0; i <= index; i++) {
      const entry = block.joins[i];
      if (entry !== undefined && isCommaJoinBoundary(entry)) commaWindowStart = i;
    }
  }
  const aliases = new Set<string>();
  if (commaWindowStart < 0) aliases.add(block.base.alias);
  const start = commaWindowStart < 0 ? 0 : commaWindowStart;
  for (let i = start; i <= index; i++) {
    const entry = block.joins[i];
    if (entry !== undefined) aliases.add(entry.alias);
  }
  return aliases;
}

/** Rebinds qualified references everywhere below one plan without touching the probe definition. */
export function replacePlanReferences(
  block: CompiledQuery,
  replacements: ReadonlyMap<string, Expression | null>,
): void {
  const localAliases = new Set([block.base.alias, ...block.joins.map((join) => join.alias)]);
  const scoped = filterScopedReplacements(replacements, localAliases);
  if (scoped.size > 0) {
    for (const item of block.select) {
      item.expression = replaceExpressionReferences(item.expression, scoped);
    }
    for (const predicate of block.having) {
      predicate.left = replaceExpressionReferences(predicate.left, scoped);
      predicate.right = replaceExpressionReferences(predicate.right, scoped);
    }
    block.groupBy = block.groupBy.map((expression) =>
      replaceExpressionReferences(expression, scoped),
    );
    for (const order of block.orderBy) {
      order.expression = replaceExpressionReferences(order.expression, scoped);
    }
    for (const discarded of discardedExistsOf(block)) {
      replacePlanReferences(discarded, scoped);
    }
  }
  for (const predicate of block.predicates) {
    const predAliases = scopedAliasesSet(predicate);
    const predScoped =
      predAliases === undefined ? scoped : filterScopedReplacements(replacements, predAliases);
    if (predScoped.size === 0) continue;
    predicate.left = replaceExpressionReferences(predicate.left, predScoped);
    predicate.right = replaceExpressionReferences(predicate.right, predScoped);
  }
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    const joinScoped = filterScopedReplacements(replacements, visibleAliasesAtJoinStep(block, i));
    if (joinScoped.size === 0) continue;
    join.left = replaceExpressionReferences(join.left, joinScoped);
    join.right = replaceExpressionReferences(join.right, joinScoped);
    if (join.on !== undefined) {
      join.on = replaceExpressionReferences(join.on, joinScoped);
    }
  }
  for (const owner of [block, block.base]) {
    const scopes = recordedJoinScopesOf(owner);
    if (scopes.length === 0) continue;
    let changed = false;
    const updated = [];
    for (const scope of scopes) {
      const scopeScoped = filterScopedReplacements(replacements, new Set(scope.visibleAliases));
      if (scopeScoped.size === 0) {
        updated.push(scope);
        continue;
      }
      const nextExpr = replaceExpressionReferences(scope.expr, scopeScoped);
      if (nextExpr === scope.expr) {
        updated.push(scope);
        continue;
      }
      changed = true;
      updated.push({ ...scope, expr: nextExpr });
    }
    if (changed) recordJoinScopes(owner, updated);
  }
  const visitSource = (
    source: TableSource,
    sourceReplacements: ReadonlyMap<string, Expression | null>,
  ): void => {
    if (sourceReplacements.size === 0) return;
    if (source.derived !== undefined) replacePlanReferences(source.derived, sourceReplacements);
    source.union?.blocks.forEach((member) => replacePlanReferences(member, sourceReplacements));
    if (source.windowed !== undefined) {
      replacePlanReferences(source.windowed.block, sourceReplacements);
    }
    if (source.recursive !== undefined) {
      replacePlanReferences(source.recursive.base, sourceReplacements);
      replacePlanReferences(source.recursive.step, sourceReplacements);
    }
  };
  visitSource(block.base, replacements);
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    const priorAliases = new Set([
      block.base.alias,
      ...block.joins.slice(0, i).map((prior) => prior.alias),
    ]);
    const sourceReplacements =
      join.lateral === true ? filterScopedReplacements(replacements, priorAliases) : replacements;
    visitSource(join, sourceReplacements);
  }
}

/** Distinct outer key tuples, preserving the FROM joins needed by every referenced source. */
function outerProbeBlock(
  block: CompiledQuery,
  keys: CorrelationKey[],
  resolvedNames: boolean,
  activeSubqueries: ReadonlySet<CompiledQuery> | undefined,
  plain: boolean,
): CompiledQuery {
  return outerProbeBlockForExpressions(
    block,
    keys.map((key) => key.outer),
    resolvedNames,
    0,
    activeSubqueries,
    [],
    plain,
  );
}

function sourceHasVolatileOrSequence(source: TableSource): boolean {
  if (source.derived !== undefined && blockHasVolatileOrSequenceCall(source.derived)) return true;
  if (source.union?.blocks.some(blockHasVolatileOrSequenceCall)) return true;
  if (source.windowed !== undefined && blockHasVolatileOrSequenceCall(source.windowed.block)) {
    return true;
  }
  return (
    source.recursive !== undefined &&
    (blockHasVolatileOrSequenceCall(source.recursive.base) ||
      blockHasVolatileOrSequenceCall(source.recursive.step))
  );
}

function joinHasVolatileOrSequence(join: JoinPlan): boolean {
  if (sourceHasVolatileOrSequence(join)) return true;
  if (expressionHasVolatileOrSequenceCall(join.left)) return true;
  if (expressionHasVolatileOrSequenceCall(join.right)) return true;
  return join.on !== undefined && expressionHasVolatileOrSequenceCall(join.on);
}

/** PostgreSQL `MIN_ARRAY_SIZE_FOR_HASHED_SAOP`: constant IN/NOT IN lists of 9+ items hash in O(1). */
const HASHED_IN_LIST_MIN_ITEMS = 9;
const STRICT_NULL_COMPARE_OPS = new Set<PredicateOperator>([
  "=",
  "!=",
  "<>",
  ">",
  ">=",
  "<",
  "<=",
  "LIKE",
  "NOT LIKE",
  "ILIKE",
  "NOT ILIKE",
  "SIMILAR TO",
  "NOT SIMILAR TO",
]);

export type AstConstResult =
  | {
      readonly ok: true;
      readonly isNull: boolean;
      readonly bool?: boolean;
      readonly text?: string;
      readonly key: string;
      readonly isBoolType?: boolean;
      readonly isBareNull?: boolean;
      /** Two constants with the same `type` take part alike in finding a common type. */
      readonly type?: unknown;
    }
  | { readonly ok: false; readonly mayError: boolean };

export type AstConstEvaluator = (expression: Expression) => AstConstResult;

let activeConstEval: AstConstEvaluator | undefined;

export function withConstEvaluator<T>(evaluator: AstConstEvaluator | undefined, run: () => T): T {
  const prev = activeConstEval;
  activeConstEval = evaluator;
  try {
    return run();
  } finally {
    activeConstEval = prev;
  }
}

interface ConstEvalMemo {
  readonly evals: Map<Expression, AstConstResult>;
  readonly bools: Map<Expression, boolean | null | undefined>;
  readonly errors: Map<Expression, boolean>;
  readonly foldable: Map<Expression, boolean>;
  readonly costs: Map<Expression, number>;
  readonly hasColOrParam: Map<Expression, boolean>;
  readonly hasVolatile: Map<Expression, boolean>;
  readonly hasNonImmutable: Map<Expression, boolean>;
  readonly simplifiedBool: Map<Expression, Array<Expression | undefined>>;
  readonly syntacticBool: Map<Expression, boolean>;
  readonly safeRewriteBool: Map<Expression, boolean | null | undefined>;
  readonly branchKeys: Map<Expression, string>;
  readonly branchKeyIds: Map<string, string>;
}

function createConstEvalMemo(): ConstEvalMemo {
  return {
    evals: new Map(),
    bools: new Map(),
    errors: new Map(),
    foldable: new Map(),
    costs: new Map(),
    hasColOrParam: new Map(),
    hasVolatile: new Map(),
    hasNonImmutable: new Map(),
    simplifiedBool: new Map(),
    syntacticBool: new Map(),
    safeRewriteBool: new Map(),
    branchKeys: new Map(),
    branchKeyIds: new Map(),
  };
}

function unwrapGuardedExpression(expression: Expression): Expression {
  let current = expression;
  while (
    current.kind === "case" &&
    rewriteSource(current) === 7 &&
    current.branches[0] !== undefined
  ) {
    current = current.branches[0].then;
  }
  return current;
}

function fallbackConstEval(expression: Expression): AstConstResult {
  const expr = unwrapGuardedExpression(expression);
  switch (expr.kind) {
    case "literal": {
      if (expr.value === null) {
        return { ok: true, isNull: true, key: "const:null:", isBareNull: true };
      }
      if (typeof expr.value === "boolean") {
        return {
          ok: true,
          isNull: false,
          bool: expr.value,
          key: `const:bool:${String(expr.value)}`,
          isBoolType: true,
        };
      }
      if (typeof expr.value === "string" && expr.internalSqlValue !== true) {
        return {
          ok: true,
          isNull: false,
          text: expr.value,
          key: `const:text:${JSON.stringify(expr.value)}:u`,
        };
      }
      if (typeof expr.value === "number" && Number.isFinite(expr.value)) {
        return { ok: true, isNull: false, key: `const:num:${String(expr.value)}` };
      }
      return { ok: false, mayError: false };
    }
    case "not": {
      const inner = fallbackConstEval(expr.operand);
      if (!inner.ok) return inner;
      if (inner.isNull) return { ok: true, isNull: true, key: "const:null:bool", isBoolType: true };
      if (inner.bool === undefined) return { ok: false, mayError: false };
      return {
        ok: true,
        isNull: false,
        bool: !inner.bool,
        key: `const:bool:${String(!inner.bool)}`,
        isBoolType: true,
      };
    }
    case "logical": {
      const l = fallbackConstEval(expr.left);
      if (!l.ok) return l;
      if (expr.operator === "and" && l.bool === false) {
        return { ok: true, isNull: false, bool: false, key: "const:bool:false", isBoolType: true };
      }
      if (expr.operator === "or" && l.bool === true) {
        return { ok: true, isNull: false, bool: true, key: "const:bool:true", isBoolType: true };
      }
      const r = fallbackConstEval(expr.right);
      if (!r.ok) return r;
      if (expr.operator === "and") {
        if (r.bool === false) {
          return {
            ok: true,
            isNull: false,
            bool: false,
            key: "const:bool:false",
            isBoolType: true,
          };
        }
        if (l.isNull || r.isNull) {
          return { ok: true, isNull: true, key: "const:null:bool", isBoolType: true };
        }
        if (l.bool === true && r.bool === true) {
          return { ok: true, isNull: false, bool: true, key: "const:bool:true", isBoolType: true };
        }
      } else {
        if (r.bool === true) {
          return { ok: true, isNull: false, bool: true, key: "const:bool:true", isBoolType: true };
        }
        if (l.isNull || r.isNull) {
          return { ok: true, isNull: true, key: "const:null:bool", isBoolType: true };
        }
        if (l.bool === false && r.bool === false) {
          return {
            ok: true,
            isNull: false,
            bool: false,
            key: "const:bool:false",
            isBoolType: true,
          };
        }
      }
      return { ok: false, mayError: false };
    }
    case "binary": {
      if (
        (expr.operator === "/" || expr.operator === "%") &&
        expr.right.kind === "literal" &&
        expr.right.value === 0
      ) {
        const l = fallbackConstEval(expr.left);
        if (l.ok && !l.isNull) return { ok: false, mayError: true };
      }
      return { ok: false, mayError: false };
    }
    default:
      return { ok: false, mayError: false };
  }
}

const NON_IMMUTABLE_CONST_FNS = new Set([
  "CONCAT",
  "CONCAT_WS",
  "TO_CHAR",
  "TO_DATE",
  "TO_TIMESTAMP",
]);

function expressionHasNonImmutableConstCall(expression: Expression, memo: ConstEvalMemo): boolean {
  const known = memo.hasNonImmutable.get(expression);
  if (known !== undefined) return known;
  const found =
    (expression.kind === "call" && NON_IMMUTABLE_CONST_FNS.has(expression.name)) ||
    (expression.kind !== "subquery" &&
      expression.kind !== "exists" &&
      someChildExpression(expression, (child) => expressionHasNonImmutableConstCall(child, memo)));
  memo.hasNonImmutable.set(expression, found);
  return found;
}

function tryEvalSafeConstant(expression: Expression, memo: ConstEvalMemo): AstConstResult {
  const cached = memo.evals.get(expression);
  if (cached !== undefined) return cached;
  const expr = unwrapGuardedExpression(expression);
  let computed: AstConstResult;
  if (
    expressionHasColumnOrParam(expr, memo) ||
    expressionHasVolatileOrSequenceCall(expr, memo.hasVolatile) ||
    expressionHasNonImmutableConstCall(expr, memo)
  ) {
    computed = { ok: false, mayError: false };
  } else if (activeConstEval !== undefined) {
    computed = activeConstEval(expr);
  } else {
    computed = fallbackConstEval(expr);
  }
  memo.evals.set(expression, computed);
  return computed;
}

/**
 * Simplifies column-containing COALESCE / CASE nodes whose winning branch is already provably
 * determined by constant leading arguments/conditions (e.g. `COALESCE(0, NULLIF(1, x))` -> `0`,
 * `LOG(0, COALESCE(2, x::int))` -> `LOG(0, 2)`) so surrounding constant calls can be evaluated.
 */
function simplifySelectedConstants(expression: Expression, memo: ConstEvalMemo): Expression {
  const expr = unwrapGuardedExpression(expression);
  if (!expressionHasColumnOrParam(expr, memo)) return expr;
  if (expr.kind === "call" && expr.name === "COALESCE") {
    for (const arg of expr.arguments) {
      const simplified = simplifySelectedConstants(arg, memo);
      if (expressionHasColumnOrParam(simplified, memo)) return expr;
      const ev = tryEvalSafeConstant(simplified, memo);
      if (!ev.ok) return expr;
      if (!ev.isNull) return simplified;
    }
    return expr;
  }
  if (expr.kind === "case") {
    for (const branch of expr.branches) {
      const when = simplifySelectedConstants(branch.when, memo);
      if (expressionHasColumnOrParam(when, memo)) return expr;
      if (hasConstantErrorCandidate(when, memo)) return expr;
      const cond = tryEvalConstantBool(when, memo);
      if (cond === undefined) return expr;
      if (cond === false || cond === null) continue;
      return simplifySelectedConstants(branch.then, memo);
    }
    return expr.otherwise === undefined
      ? { kind: "literal", value: null }
      : simplifySelectedConstants(expr.otherwise, memo);
  }
  const state = { changed: false };
  const mapped = mapChildExpressions(expr, (child) => {
    const next = simplifySelectedConstants(child, memo);
    if (next !== child) state.changed = true;
    return next;
  });
  return state.changed ? mapped : expr;
}

function tryEvalConstantBool(
  expression: Expression,
  memo: ConstEvalMemo,
): boolean | null | undefined {
  if (memo.bools.has(expression)) return memo.bools.get(expression);
  const expr = unwrapGuardedExpression(expression);
  let result: boolean | null | undefined;
  const ev = tryEvalSafeConstant(expr, memo);
  if (ev.ok) {
    if (ev.isNull) result = null;
    else if (ev.bool !== undefined) result = ev.bool;
  } else if (expr.kind === "logical") {
    const l = tryEvalConstantBool(expr.left, memo);
    if (expr.operator === "and" && l === false) result = false;
    else if (expr.operator === "or" && l === true) result = true;
    else {
      const r = tryEvalConstantBool(expr.right, memo);
      if (expr.operator === "and") {
        if (r === false) result = false;
        else if (l === null || r === null) result = null;
        else if (l === true && r === true) result = true;
      } else {
        if (r === true) result = true;
        else if (l === null || r === null) result = null;
        else if (l === false && r === false) result = false;
      }
    }
  } else if (expr.kind === "not") {
    const inner = tryEvalConstantBool(expr.operand, memo);
    result = inner === undefined ? undefined : inner === null ? null : !inner;
  }
  memo.bools.set(expression, result);
  return result;
}

function hasConstantErrorCandidate(expression: Expression, memo: ConstEvalMemo): boolean {
  const cached = memo.errors.get(expression);
  if (cached !== undefined) return cached;
  const computed = hasConstantErrorCandidateUncached(expression, memo);
  memo.errors.set(expression, computed);
  return computed;
}

/** The first of `constants` with each type, and every one whose type is not known. */
function oneOfEachType(constants: readonly Expression[], memo: ConstEvalMemo): Expression[] {
  const types = new Set<string>();
  return constants.filter((constant) => {
    const value = tryEvalSafeConstant(constant, memo);
    if (!value.ok || value.type === undefined) return true;
    const type = JSON.stringify(value.type);
    if (types.has(type)) return false;
    types.add(type);
    return true;
  });
}

function hasConstantErrorCandidateUncached(expression: Expression, memo: ConstEvalMemo): boolean {
  const expr = unwrapGuardedExpression(expression);
  if (expr.kind === "subquery" || expr.kind === "exists") return false;
  if (expr.kind === "logical") {
    if (hasConstantErrorCandidate(expr.left, memo)) return true;
    const leftBool = tryEvalConstantBool(expr.left, memo);
    if (expr.operator === "and" && leftBool === false) return false;
    if (expr.operator === "or" && leftBool === true) return false;
    return hasConstantErrorCandidate(expr.right, memo);
  }
  if (expr.kind === "call" && expr.name === "COALESCE") {
    if (!expressionHasColumnOrParam(expr, memo)) {
      const full = tryEvalSafeConstant(expr, memo);
      if (!full.ok && full.mayError) return true;
      if (full.ok) return false;
    }
    for (const arg of expr.arguments) {
      if (hasConstantErrorCandidate(arg, memo)) return true;
      const simplified = simplifySelectedConstants(arg, memo);
      const ev = tryEvalSafeConstant(simplified, memo);
      if (!ev.ok && ev.mayError) return true;
      if (ev.ok && !ev.isNull) return false;
    }
    return false;
  }
  if (expr.kind === "case") {
    if (!expressionHasColumnOrParam(expr, memo)) {
      const full = tryEvalSafeConstant(expr, memo);
      if (!full.ok && full.mayError) return true;
      if (full.ok) return false;
    }
    const constOutputs: Expression[] = [];
    for (const branch of expr.branches) {
      if (!expressionHasColumnOrParam(branch.then, memo)) constOutputs.push(branch.then);
    }
    if (expr.otherwise !== undefined && !expressionHasColumnOrParam(expr.otherwise, memo)) {
      constOutputs.push(expr.otherwise);
    }
    // The first probe reads every output as the type they have together. When all can be read, only
    // the value of `out` can still raise, and one output of each type is enough to find that type.
    let others: readonly Expression[] = constOutputs;
    let probedAll = false;
    const outputCoercionErrors = (out: Expression): boolean => {
      if (constOutputs.length < 2 || expressionHasColumnOrParam(out, memo)) return false;
      const ev = tryEvalSafeConstant(out, memo);
      if (!ev.ok || ev.isNull) return false;
      const probe: Expression = {
        kind: "call",
        name: "COALESCE",
        arguments: [out, ...others.filter((other) => other !== out)],
      };
      const probed = tryEvalSafeConstant(probe, memo);
      if (!probedAll) {
        probedAll = true;
        others = oneOfEachType(constOutputs, memo);
      }
      return !probed.ok && probed.mayError;
    };
    for (const branch of expr.branches) {
      if (hasConstantErrorCandidate(branch.when, memo)) return true;
      const cond = tryEvalConstantBool(branch.when, memo);
      if (cond === false || cond === null) continue;
      if (cond === true) {
        return hasConstantErrorCandidate(branch.then, memo) || outputCoercionErrors(branch.then);
      }
      if (hasConstantErrorCandidate(branch.then, memo) || outputCoercionErrors(branch.then)) {
        return true;
      }
    }
    return (
      expr.otherwise !== undefined &&
      (hasConstantErrorCandidate(expr.otherwise, memo) || outputCoercionErrors(expr.otherwise))
    );
  }
  if (!expressionHasColumnOrParam(expr, memo)) {
    const ev = tryEvalSafeConstant(expr, memo);
    if (ev.ok) return false;
    if (ev.mayError) return true;
  } else if (expr.kind === "binary" || expr.kind === "call" || expr.kind === "condition") {
    const simplified = simplifySelectedConstants(expr, memo);
    if (simplified !== expr && !expressionHasColumnOrParam(simplified, memo)) {
      const ev = tryEvalSafeConstant(simplified, memo);
      if (!ev.ok && ev.mayError) return true;
      if (ev.ok) return false;
    }
  }
  return childExpressions(expr).some((child) => hasConstantErrorCandidate(child, memo));
}

function isFoldableConstant(expression: Expression, memo: ConstEvalMemo): boolean {
  const cached = memo.foldable.get(expression);
  if (cached !== undefined) return cached;
  const expr = unwrapGuardedExpression(expression);
  let computed = false;
  if (expr.kind === "literal" || expr.kind === "parameter") {
    computed = true;
  } else if (
    !expressionHasColumnOrParam(expr, memo) &&
    !expressionHasVolatileOrSequenceCall(expr, memo.hasVolatile)
  ) {
    const ev = tryEvalSafeConstant(expr, memo);
    computed = ev.ok;
  }
  memo.foldable.set(expression, computed);
  return computed;
}

function isConstantNull(expression: Expression, memo?: ConstEvalMemo): boolean {
  const ev = tryEvalSafeConstant(expression, memo ?? createConstEvalMemo());
  return ev.ok && ev.isNull;
}

function isAlwaysFalseOrNullOrBranch(expression: Expression, memo: ConstEvalMemo): boolean {
  const expr = unwrapGuardedExpression(expression);
  if (expr.kind === "literal") {
    return expr.value === false || expr.value === null;
  }
  if (!expressionHasColumnOrParam(expr, memo) && !hasConstantErrorCandidate(expr, memo)) {
    const boolVal = tryEvalConstantBool(expr, memo);
    if (boolVal === false || boolVal === null) return true;
  }
  if (expr.kind === "condition" && STRICT_NULL_COMPARE_OPS.has(expr.operator)) {
    if (isConstantNull(expr.left, memo) || isConstantNull(expr.right, memo)) return true;
  }
  return false;
}

function collectOrBranches(expression: Expression, out: Expression[]): void {
  if (expression.kind === "logical" && expression.operator === "or") {
    collectOrBranches(expression.left, out);
    collectOrBranches(expression.right, out);
    return;
  }
  out.push(expression);
}

function collectAndBranches(expression: Expression, out: Expression[]): void {
  if (expression.kind === "logical" && expression.operator === "and") {
    collectAndBranches(expression.left, out);
    collectAndBranches(expression.right, out);
    return;
  }
  out.push(expression);
}

function safeConstantBoolOrNullForRewrite(
  expression: Expression,
  memo: ConstEvalMemo,
): boolean | null | undefined {
  if (memo.safeRewriteBool.has(expression)) return memo.safeRewriteBool.get(expression);
  const expr = unwrapGuardedExpression(expression);
  let result: boolean | null | undefined;
  if (!expressionHasColumnOrParam(expr, memo) && !hasConstantErrorCandidate(expr, memo)) {
    const ev = tryEvalSafeConstant(expr, memo);
    if (ev.ok) {
      if (ev.isNull) {
        if (ev.isBoolType === true || ev.isBareNull === true) result = null;
      } else if (ev.bool !== undefined && ev.isBoolType !== false) {
        result = ev.bool;
      }
    }
  }
  memo.safeRewriteBool.set(expression, result);
  return result;
}

function safeConstantBoolForRewrite(
  expression: Expression,
  memo: ConstEvalMemo,
): boolean | undefined {
  const val = safeConstantBoolOrNullForRewrite(expression, memo);
  return typeof val === "boolean" ? val : undefined;
}

function constantBoolForPlanCost(expression: Expression, memo: ConstEvalMemo): boolean | undefined {
  return safeConstantBoolForRewrite(expression, memo);
}

/**
 * Mirrors PostgreSQL's `like_escape()` normalization onto the default `\` escape character so
 * equivalent LIKE patterns (`'9%' ESCAPE '!'`, `'9%' ESCAPE '#'`, `'9%'`) receive the same
 * OR-branch key while distinct patterns (`'1!%' ESCAPE '!'` vs `'1!%' ESCAPE '#'`, `'1\\%'` vs
 * `'1\\%' ESCAPE '!'`, or invalid trailing escapes) stay distinct.
 */
function normalizeLikePatternForOrKey(pattern: string, escape: string): string | undefined {
  if (escape === "\\") return pattern;
  if (escape === "") return pattern.replace(/\\/g, "\\\\");
  const escChars = Array.from(escape);
  if (escChars.length !== 1) return undefined;
  const esc = escChars[0];
  let out = "";
  let afterEscape = false;
  for (const ch of pattern) {
    if (afterEscape) {
      out += "\\" + ch;
      afterEscape = false;
    } else if (ch === esc) {
      afterEscape = true;
    } else if (ch === "\\") {
      out += "\\\\";
    } else {
      out += ch;
    }
  }
  return afterEscape ? undefined : out;
}

/**
 * Mirrors PostgreSQL's `eval_const_expressions` boolean simplification (`simplify_boolean_equality`,
 * `OR FALSE`/`OR NULL`/`AND TRUE` elimination, duplicate OR-branch folding, and `NOT` pushdown)
 * without mutating the AST, so both `predicateEvalCost` and `predicateEcTieOrder` inspect the exact
 * same simplified clause shape in linear O(N) time.
 */
function simplifyBooleanExprForPlanCost(
  expression: Expression,
  memo: ConstEvalMemo,
  atRoot: boolean,
  negate = false,
): Expression {
  const slot = (atRoot ? 2 : 0) | (negate ? 1 : 0);
  const bucket = memo.simplifiedBool.get(expression);
  const cached = bucket?.[slot];
  if (cached !== undefined) return cached;
  const computed = simplifyBooleanExprForPlanCostUncached(expression, memo, atRoot, negate);
  if (bucket !== undefined) {
    bucket[slot] = computed;
  } else {
    const next: Array<Expression | undefined> = [undefined, undefined, undefined, undefined];
    next[slot] = computed;
    memo.simplifiedBool.set(expression, next);
  }
  return computed;
}

function simplifyBooleanExprForPlanCostUncached(
  expression: Expression,
  memo: ConstEvalMemo,
  atRoot: boolean,
  negate: boolean,
): Expression {
  const expr = unwrapGuardedExpression(expression);
  if (expr.kind === "not") {
    return simplifyBooleanExprForPlanCost(expr.operand, memo, atRoot, !negate);
  }
  if (expr.kind === "condition") {
    if (expr.operator === "=" || expr.operator === "<>" || expr.operator === "!=") {
      const rightBool = safeConstantBoolForRewrite(expr.right, memo);
      const leftBool =
        rightBool === undefined ? safeConstantBoolForRewrite(expr.left, memo) : undefined;
      const boolVal = rightBool ?? leftBool;
      if (boolVal !== undefined) {
        const other = rightBool !== undefined ? expr.left : expr.right;
        const flip = (expr.operator === "=" ? !boolVal : boolVal) !== negate;
        return simplifyBooleanExprForPlanCost(other, memo, atRoot, flip);
      }
    }
    const left = simplifyBooleanExprForPlanCost(expr.left, memo, false, false);
    const right = simplifyBooleanExprForPlanCost(expr.right, memo, false, false);
    const base = left === expr.left && right === expr.right ? expr : { ...expr, left, right };
    if (!negate) return base;
    const complement = complementaryOperators.get(base.operator);
    if (complement !== undefined) return { ...base, operator: complement };
    return { kind: "not", operand: base };
  }
  if (expr.kind === "logical") {
    // Under negation De Morgan flips OR <-> AND; inside a negated OR, NULL cannot be dropped
    // (`NOT (x OR NULL)` differs from `NOT x`), whereas the resulting AND preserves `atRoot`.
    const effectiveOp = negate ? (expr.operator === "or" ? "and" : "or") : expr.operator;
    const branches: Expression[] = [];
    if (expr.operator === "or") collectOrBranches(expr, branches);
    else collectAndBranches(expr, branches);
    const simplifiedBranches = branches.map((branch) =>
      simplifyBooleanExprForPlanCost(branch, memo, atRoot, negate),
    );
    if (effectiveOp === "or") {
      const kept = simplifiedBranches.filter((branch) =>
        atRoot
          ? !isAlwaysFalseOrNullOrBranch(branch, memo)
          : constantBoolForPlanCost(branch, memo) !== false,
      );
      const firstKept = kept[0];
      if (firstKept === undefined) return { kind: "literal", value: false };
      if (kept.length === 1) return firstKept;
      const uniqueKeys = new Set(kept.map((branch) => foldedOrBranchKey(branch, memo)));
      if (uniqueKeys.size === 1) return firstKept;
      if (!negate && kept.length === branches.length && kept.every((b, i) => b === branches[i])) {
        return expr;
      }
      let combined = firstKept;
      for (let i = 1; i < kept.length; i++) {
        const next = kept[i];
        if (next !== undefined) {
          combined = { kind: "logical", operator: "or", left: combined, right: next };
        }
      }
      return combined;
    }
    const kept = simplifiedBranches.filter(
      (branch) => constantBoolForPlanCost(branch, memo) !== true,
    );
    const firstKept = kept[0];
    if (firstKept === undefined) return { kind: "literal", value: true };
    if (kept.length === 1) return firstKept;
    if (!negate && kept.length === branches.length && kept.every((b, i) => b === branches[i])) {
      return expr;
    }
    let combined = firstKept;
    for (let i = 1; i < kept.length; i++) {
      const next = kept[i];
      if (next !== undefined) {
        combined = { kind: "logical", operator: "and", left: combined, right: next };
      }
    }
    return combined;
  }
  return negate ? { kind: "not", operand: expr } : expr;
}

function simplifyPredicateForPlanCost(predicate: Predicate, memo: ConstEvalMemo): Expression {
  if (predicate.operator === "IS TRUE") {
    return simplifyBooleanExprForPlanCost(predicate.left, memo, true, false);
  }
  return simplifyBooleanExprForPlanCost(
    {
      kind: "condition",
      operator: predicate.operator,
      left: predicate.left,
      right: predicate.right,
    },
    memo,
    true,
    false,
  );
}

function foldedOrBranchKey(expression: Expression, memo: ConstEvalMemo): string {
  const cached = memo.branchKeys.get(expression);
  if (cached !== undefined) return cached;
  let rawKey: string;
  const ev = tryEvalSafeConstant(expression, memo);
  if (ev.ok) {
    rawKey = ev.key;
  } else {
    const rw = rewriteSource(expression) ?? "";
    switch (expression.kind) {
      case "condition": {
        if (
          expression.operator === "LIKE" ||
          expression.operator === "NOT LIKE" ||
          expression.operator === "ILIKE" ||
          expression.operator === "NOT ILIKE"
        ) {
          const rightEv = tryEvalSafeConstant(expression.right, memo);
          if (rightEv.ok && rightEv.text !== undefined) {
            const norm = normalizeLikePatternForOrKey(rightEv.text, expression.escape ?? "\\");
            if (norm !== undefined) {
              rawKey = `cond:${expression.operator}:\\:${String(rw)}:${foldedOrBranchKey(expression.left, memo)}:pat:${JSON.stringify(norm)}`;
              break;
            }
          }
        }
        rawKey = `cond:${expression.operator}:${expression.escape === undefined ? "" : JSON.stringify(expression.escape)}:${String(rw)}:${foldedOrBranchKey(expression.left, memo)}:${foldedOrBranchKey(expression.right, memo)}`;
        break;
      }
      case "logical":
        rawKey = `log:${expression.operator}:${String(rw)}:${foldedOrBranchKey(expression.left, memo)}:${foldedOrBranchKey(expression.right, memo)}`;
        break;
      case "not":
        rawKey = `not:${String(rw)}:${foldedOrBranchKey(expression.operand, memo)}`;
        break;
      case "binary":
        rawKey = `bin:${expression.operator}:${expression.integer === true ? "i" : ""}:${String(rw)}:${foldedOrBranchKey(expression.left, memo)}:${foldedOrBranchKey(expression.right, memo)}`;
        break;
      case "call": {
        const orderKey =
          expression.aggregateOrderBy === undefined
            ? ""
            : expression.aggregateOrderBy
                .map(
                  (item) =>
                    `${foldedOrBranchKey(item.expression, memo)}:${item.direction}:${item.nulls ?? ""}`,
                )
                .join(",");
        const scaleKey =
          expression.argumentDisplayScales === undefined
            ? ""
            : expression.argumentDisplayScales.map((s) => (s === null ? "n" : String(s))).join(",");
        rawKey = `call:${expression.name}:${expression.distinct === true ? "d" : ""}:${expression.integerArgument === true ? "i" : ""}:${String(expression.avgArgumentScale ?? "")}:${scaleKey}:${orderKey}:${String(rw)}:${expression.arguments.map((a) => foldedOrBranchKey(a, memo)).join(",")}`;
        break;
      }
      case "list":
        rawKey = `list:${String(rw)}:${expression.items.map((a) => foldedOrBranchKey(a, memo)).join(",")}`;
        break;
      case "case":
        rawKey = `case:${String(rw)}:${expression.branches.map((b) => `${foldedOrBranchKey(b.when, memo)}=>${foldedOrBranchKey(b.then, memo)}`).join(",")}:${expression.otherwise === undefined ? "" : foldedOrBranchKey(expression.otherwise, memo)}`;
        break;
      default:
        rawKey = `${String(rw)}:${encodeQueryIdentity(expression)}`;
        break;
    }
  }
  let interned = memo.branchKeyIds.get(rawKey);
  if (interned === undefined) {
    interned = `#${String(memo.branchKeyIds.size)}`;
    memo.branchKeyIds.set(rawKey, interned);
  }
  memo.branchKeys.set(expression, interned);
  return interned;
}

function inListEvalCost(
  left: Expression,
  right: Extract<Expression, { kind: "list" }>,
  memo: ConstEvalMemo,
): number {
  const rw = rewriteSource(right);
  if (rw === 6 || rw === 8) {
    const nonNull = right.items.filter((item) => !isConstantNull(item, memo));
    if (nonNull.length === 0) return 0;
    const leftCost = expressionEvalCost(left, memo);
    if (rw === 6) {
      const unique = new Set(nonNull.map((item) => foldedOrBranchKey(item, memo)));
      if (unique.size === 1) {
        const only = nonNull[0];
        return only === undefined ? 0 : 1 + leftCost + expressionEvalCost(only, memo);
      }
    }
    return nonNull.reduce((sum, item) => sum + 1 + leftCost + expressionEvalCost(item, memo), 0);
  }
  if (
    right.items.length >= HASHED_IN_LIST_MIN_ITEMS &&
    right.items.every((item) => isFoldableConstant(item, memo))
  ) {
    return 2 + expressionEvalCost(left, memo);
  }
  return (
    0.5 * right.items.length +
    expressionEvalCost(left, memo) +
    right.items.reduce((sum, item) => sum + expressionEvalCost(item, memo), 0)
  );
}

function expressionEvalCost(expression: Expression, memo: ConstEvalMemo): number {
  const cached = memo.costs.get(expression);
  if (cached !== undefined) return cached;
  const computed = expressionEvalCostUncached(expression, memo);
  memo.costs.set(expression, computed);
  return computed;
}

function expressionEvalCostUncached(expression: Expression, memo: ConstEvalMemo): number {
  const expr = unwrapGuardedExpression(expression);
  if (isFoldableConstant(expr, memo)) return 0;
  switch (expr.kind) {
    case "column":
      return 0;
    case "list":
      return expr.items.reduce((sum, item) => sum + expressionEvalCost(item, memo), 0);
    case "binary":
      return 1 + expressionEvalCost(expr.left, memo) + expressionEvalCost(expr.right, memo);
    case "not":
      return expressionEvalCost(expr.operand, memo);
    case "call":
      return (
        1 + expr.arguments.reduce((sum, argument) => sum + expressionEvalCost(argument, memo), 0)
      );
    case "condition":
      if (
        (expr.operator === "IS NOT DISTINCT FROM" || expr.operator === "IS DISTINCT FROM") &&
        rewriteSource(expr.right) === 1
      ) {
        return expressionEvalCost(expr.left, memo);
      }
      if ((expr.operator === "IN" || expr.operator === "NOT IN") && expr.right.kind === "list") {
        return inListEvalCost(expr.left, expr.right, memo);
      }
      if (expr.operator === "IS NULL" || expr.operator === "IS NOT NULL") {
        return 0.5 + expressionEvalCost(expr.left, memo);
      }
      return 1 + expressionEvalCost(expr.left, memo) + expressionEvalCost(expr.right, memo);
    case "logical":
      return expressionEvalCost(expr.left, memo) + expressionEvalCost(expr.right, memo);
    case "case":
      return (
        expr.branches.reduce(
          (sum, branch) =>
            sum + expressionEvalCost(branch.when, memo) + expressionEvalCost(branch.then, memo),
          0,
        ) + (expr.otherwise === undefined ? 0 : expressionEvalCost(expr.otherwise, memo))
      );
    case "subquery":
    case "exists":
      return 100;
    default:
      return 1;
  }
}

function predicateConstantBool(
  predicate: Predicate,
  memo: ConstEvalMemo,
): boolean | null | undefined {
  if (
    hasConstantErrorCandidate(predicate.left, memo) ||
    hasConstantErrorCandidate(predicate.right, memo)
  ) {
    return undefined;
  }
  if (predicate.operator === "IS TRUE") {
    return tryEvalConstantBool(predicate.left, memo);
  }
  if (
    predicate.operator === "IS NULL" ||
    predicate.operator === "IS NOT NULL" ||
    predicate.operator === "IS DISTINCT FROM" ||
    predicate.operator === "IS NOT DISTINCT FROM" ||
    STRICT_NULL_COMPARE_OPS.has(predicate.operator)
  ) {
    return tryEvalConstantBool(
      {
        kind: "condition",
        operator: predicate.operator,
        left: predicate.left,
        right: predicate.right,
      },
      memo,
    );
  }
  return undefined;
}

function isConstantFalsePredicate(predicate: Predicate, memo: ConstEvalMemo): boolean {
  return predicateConstantBool(predicate, memo) === false;
}

function isNeverFalseInPredicate(predicate: Predicate, memo: ConstEvalMemo): boolean {
  const unwrapped =
    predicate.operator === "IS TRUE" ? unwrapGuardedExpression(predicate.left) : undefined;
  const op = unwrapped?.kind === "condition" ? unwrapped.operator : predicate.operator;
  const left = unwrapped?.kind === "condition" ? unwrapped.left : predicate.left;
  const right = unwrapped?.kind === "condition" ? unwrapped.right : predicate.right;
  if ((op !== "IN" && op !== "NOT IN") || right.kind !== "list" || right.items.length === 0) {
    return false;
  }
  if (isConstantNull(left, memo)) return true;
  if (!right.items.some((item) => isConstantNull(item, memo))) return false;
  if (op === "IN") return true;
  // For `x NOT IN (..., NULL)`, the result is NULL (never FALSE) when no non-NULL item equals `x`.
  // Check only homogeneous plain boolean or integer literals so mixed-type coercion cannot differ.
  const lhs = unwrapGuardedExpression(left);
  if (lhs.kind !== "literal") return false;
  if (typeof lhs.value === "boolean") {
    return right.items.every((raw) => {
      if (isConstantNull(raw, memo)) return true;
      const item = unwrapGuardedExpression(raw);
      return item.kind === "literal" && typeof item.value === "boolean" && item.value !== lhs.value;
    });
  }
  const toExactInt = (v: unknown): bigint | undefined => {
    if (typeof v === "bigint") return v;
    if (typeof v === "number" && Number.isInteger(v)) return BigInt(v);
    return undefined;
  };
  const lhsInt = toExactInt(lhs.value);
  if (lhsInt !== undefined) {
    return right.items.every((raw) => {
      if (isConstantNull(raw, memo)) return true;
      const item = unwrapGuardedExpression(raw);
      if (item.kind !== "literal") return false;
      const itemInt = toExactInt(item.value);
      return itemInt !== undefined && itemInt !== lhsInt;
    });
  }
  return false;
}

function expressionHasColumnOrParam(expression: Expression, memo?: ConstEvalMemo): boolean {
  const cached = memo?.hasColOrParam.get(expression);
  if (cached !== undefined) return cached;
  const expr = unwrapGuardedExpression(expression);
  const result =
    expr.kind === "column" ||
    expr.kind === "parameter" ||
    expr.kind === "subquery" ||
    expr.kind === "exists" ||
    childExpressions(expr).some((child) => expressionHasColumnOrParam(child, memo));
  memo?.hasColOrParam.set(expression, result);
  return result;
}

/**
 * True when a predicate contains only constant expressions (no column, parameter, or subquery)
 * whose boolean result could not be proven non-false at plan time (e.g. `'x' LIKE 'y'`,
 * `2 IN (1, 3)`). Promoting a later constant error ahead of such a predicate could raise an error
 * that PostgreSQL's left-to-right `eval_const_expressions` short-circuits.
 */
function isZeroColumnUncertainPredicate(predicate: Predicate, memo: ConstEvalMemo): boolean {
  if (
    hasConstantErrorCandidate(predicate.left, memo) ||
    hasConstantErrorCandidate(predicate.right, memo)
  ) {
    return false;
  }
  if (expressionHasColumnOrParam(predicate.left) || expressionHasColumnOrParam(predicate.right)) {
    return false;
  }
  if (isNeverFalseInPredicate(predicate, memo)) {
    return false;
  }
  return predicateConstantBool(predicate, memo) === undefined;
}

function predicateEvalCost(
  predicate: Predicate,
  memo: ConstEvalMemo,
  allowConstantErrorPromotion = true,
): number {
  if (
    allowConstantErrorPromotion &&
    (hasConstantErrorCandidate(predicate.left, memo) ||
      hasConstantErrorCandidate(predicate.right, memo))
  ) {
    return -1;
  }
  return expressionEvalCost(simplifyPredicateForPlanCost(predicate, memo), memo);
}

function expressionHasDivOrMod(expression: Expression): boolean {
  switch (expression.kind) {
    case "binary":
      return (
        expression.operator === "/" ||
        expression.operator === "%" ||
        expressionHasDivOrMod(expression.left) ||
        expressionHasDivOrMod(expression.right)
      );
    case "not":
      return expressionHasDivOrMod(expression.operand);
    case "call":
      return expression.arguments.some(expressionHasDivOrMod);
    case "condition":
    case "logical":
      return expressionHasDivOrMod(expression.left) || expressionHasDivOrMod(expression.right);
    case "list":
      return expression.items.some(expressionHasDivOrMod);
    case "case":
      return (
        expression.branches.some(
          (b) => expressionHasDivOrMod(b.when) || expressionHasDivOrMod(b.then),
        ) ||
        (expression.otherwise !== undefined && expressionHasDivOrMod(expression.otherwise))
      );
    default:
      return false;
  }
}

/**
 * PostgreSQL's `generate_base_implied_equalities` (`equivclass.c`) appends top-level equality
 * (`=`) clauses to `baserestrictinfo` after non-EC clauses (`OR`, `IN`, `>`, `LIKE`, etc.),
 * so on equal `order_qual_clauses` eval-cost ties non-EC clauses precede `=` clauses while
 * ties within the same group preserve original written order. Uses the exact same simplified
 * clause shape as `predicateEvalCost`.
 */
function predicateEcTieOrder(pred: Predicate, memo: ConstEvalMemo): number {
  const simplified = simplifyPredicateForPlanCost(pred, memo);
  return simplified.kind === "condition" && simplified.operator === "=" ? 1 : 0;
}

function orderFallibleRowPredicates(
  predicates: readonly Predicate[],
  memo: ConstEvalMemo,
): Predicate[] {
  if (predicates.length <= 1) return [...predicates];
  const out: Predicate[] = [];
  let run: Array<{
    readonly pred: Predicate;
    readonly index: number;
    readonly cost: number;
    readonly ecTie: number;
    readonly hasDivMod: boolean;
  }> = [];
  const flush = (): void => {
    if (run.length > 1 && run.some((item) => item.hasDivMod)) {
      run.sort((a, b) => a.cost - b.cost || a.ecTie - b.ecTie || a.index - b.index);
    }
    for (const item of run) out.push(item.pred);
    run = [];
  };
  for (let i = 0; i < predicates.length; i++) {
    const pred = predicates[i];
    if (pred === undefined) continue;
    const isBarrier =
      (!expressionHasColumnOrParam(pred.left) && !expressionHasColumnOrParam(pred.right)) ||
      expressionHasAnySubquery(pred.left) ||
      expressionHasAnySubquery(pred.right) ||
      expressionHasVolatileOrSequenceCall(pred.left) ||
      expressionHasVolatileOrSequenceCall(pred.right) ||
      hasConstantErrorCandidate(pred.left, memo) ||
      hasConstantErrorCandidate(pred.right, memo);
    if (isBarrier) {
      flush();
      out.push(pred);
    } else {
      const cost = predicateEvalCost(pred, memo, false);
      const ecTie = predicateEcTieOrder(pred, memo);
      const hasDivMod = expressionHasDivOrMod(pred.left) || expressionHasDivOrMod(pred.right);
      run.push({ pred, index: i, cost, ecTie, hasDivMod });
    }
  }
  flush();
  return out;
}

/**
 * Promotes predicates with constant errors (`22003`, `22012`, etc.) ahead of row-dependent filters
 * while respecting PostgreSQL's left-to-right `FALSE AND ...` short-circuiting and preserving the
 * relative order of all non-error predicates (and ordering fallible row runs by PG eval cost).
 */
function promoteConstantErrorPredicates(predicates: readonly Predicate[]): Predicate[] {
  const memo = createConstEvalMemo();
  let firstFalseIndex = -1;
  let lastErrIndex = -1;
  for (let i = 0; i < predicates.length; i++) {
    const pred = predicates[i];
    if (pred === undefined) continue;
    if (isConstantFalsePredicate(pred, memo)) {
      firstFalseIndex = i;
      break;
    }
    if (hasConstantErrorCandidate(pred.left, memo) || hasConstantErrorCandidate(pred.right, memo)) {
      lastErrIndex = i;
    }
  }
  if (lastErrIndex === -1) return orderFallibleRowPredicates(predicates, memo);
  // Promote constant errors together with any preceding zero-column uncertain constants
  // (e.g. `'x' LIKE 'x'`, `2 IN (1, 2)`) in their exact left-to-right SQL order ahead of
  // row-dependent filters, so true constants still reach the error while false ones short-circuit.
  const promoted: Predicate[] = [];
  const rest: Predicate[] = [];
  for (let i = 0; i < predicates.length; i++) {
    const pred = predicates[i];
    if (pred === undefined) continue;
    const withinWindow = i <= lastErrIndex && (firstFalseIndex === -1 || i < firstFalseIndex);
    if (
      withinWindow &&
      (hasConstantErrorCandidate(pred.left, memo) ||
        hasConstantErrorCandidate(pred.right, memo) ||
        isZeroColumnUncertainPredicate(pred, memo))
    ) {
      promoted.push(pred);
    } else {
      rest.push(pred);
    }
  }
  const orderedRest = orderFallibleRowPredicates(rest, memo);
  return promoted.length === 0 ? orderedRest : [...promoted, ...orderedRest];
}

function sortPredicatesByEvalCost(predicates: readonly Predicate[]): Predicate[] {
  if (predicates.length <= 1) return [...predicates];
  const memo = createConstEvalMemo();
  // Match PostgreSQL `eval_const_expressions` left-to-right `AND` short-circuiting: promote
  // constant errors and any preceding zero-column uncertain constants together at cost `-1`
  // (preserving their left-to-right relative order via index tie-breaking) ahead of FALSE (`-0.5`)
  // and row filters, while keeping predicates after FALSE unpromoted.
  let firstFalseIndex = -1;
  let lastErrIndex = -1;
  for (let i = 0; i < predicates.length; i++) {
    const pred = predicates[i];
    if (pred === undefined) continue;
    if (isConstantFalsePredicate(pred, memo)) {
      firstFalseIndex = i;
      break;
    }
    if (hasConstantErrorCandidate(pred.left, memo) || hasConstantErrorCandidate(pred.right, memo)) {
      lastErrIndex = i;
    }
  }
  return predicates
    .map((pred, index) => {
      const beforeFalse = firstFalseIndex === -1 || index < firstFalseIndex;
      const promoteUncertain =
        beforeFalse &&
        lastErrIndex !== -1 &&
        index < lastErrIndex &&
        isZeroColumnUncertainPredicate(pred, memo);
      const cost =
        index === firstFalseIndex
          ? -0.5
          : promoteUncertain
            ? -1
            : predicateEvalCost(pred, memo, beforeFalse);
      return {
        pred,
        index,
        cost,
        ecTie: cost === -1 ? 0 : predicateEcTieOrder(pred, memo),
      };
    })
    .sort((a, b) => a.cost - b.cost || a.ecTie - b.ecTie || a.index - b.index)
    .map((entry) => entry.pred);
}

/** Whether a pattern can be refused: a LIKE pattern that ends in its escape, a SIMILAR TO regex. */
function patternMayBeRefused({
  operator,
  right,
  escape,
}: Predicate | Extract<Expression, { kind: "condition" }>): boolean {
  switch (operator) {
    case "LIKE":
    case "NOT LIKE":
    case "ILIKE":
    case "NOT ILIKE":
      return (
        escape !== undefined ||
        right.kind !== "literal" ||
        (typeof right.value === "string" && right.value.includes("\\"))
      );
    case "SIMILAR TO":
    case "NOT SIMILAR TO":
      return true;
    default:
      return false;
  }
}

/** Whether computing `expression` can raise no error for any row. */
export function isFallibleFreeExpression(expression: Expression): boolean {
  switch (expression.kind) {
    case "literal":
    case "parameter":
    case "column":
      return true;
    case "list":
      return expression.items.every(isFallibleFreeExpression);
    case "not":
      return isFallibleFreeExpression(expression.operand);
    case "condition":
      return (
        !patternMayBeRefused(expression) &&
        isFallibleFreeExpression(expression.left) &&
        isFallibleFreeExpression(expression.right)
      );
    case "logical":
      return (
        isFallibleFreeExpression(expression.left) && isFallibleFreeExpression(expression.right)
      );
    case "case":
      return (
        expression.branches.every(
          (branch) =>
            isFallibleFreeExpression(branch.when) && isFallibleFreeExpression(branch.then),
        ) &&
        (expression.otherwise === undefined || isFallibleFreeExpression(expression.otherwise))
      );
    default:
      return false;
  }
}

/** {@link isFallibleFreeExpression} for a condition of a WHERE, HAVING or ON. */
export function isFallibleFreePredicate(predicate: Predicate): boolean {
  return (
    !patternMayBeRefused(predicate) &&
    isFallibleFreeExpression(predicate.left) &&
    isFallibleFreeExpression(predicate.right)
  );
}

/** Whether `expression` raises nothing over columns that are computed already. */
function cannotRaise(expression: Expression): boolean {
  return (
    expression.kind === "wildcard" ||
    isFallibleFreeExpression(expression) ||
    (expression.kind === "call" &&
      ["COUNT", "MIN", "MAX"].includes(expression.name) &&
      childExpressions(expression).every(cannotRaise))
  );
}

/**
 * Whether `expression` raises nothing and neither do the columns it reads of `sources`, each
 * followed to where it is computed: a view of `12 / n AS q` divides for a row only where something
 * reads `q` of it. What is not known here may raise.
 */
function computesWithoutError(
  expression: Expression,
  sources: readonly TableSource[],
  known = new Map<TableSource, Map<string, boolean>>(),
): boolean {
  if (expression.kind !== "column")
    return (
      cannotRaise(expression) &&
      childExpressions(expression).every(
        (child) => child.kind === "wildcard" || computesWithoutError(child, sources, known),
      )
    );
  const parts = identifierSource(expression)?.parts ?? expression.reference.split(".");
  const name = parts.at(-1);
  // One name may be a column or a whole row, and three a field of a column.
  if (name === undefined || parts.length > 2) return false;
  const from =
    parts.length === 2
      ? sources.filter(({ alias }) => alias === parts[0])
      : sources.filter(
          (source) => source.alias === name || (knownSourceColumns(source)?.includes(name) ?? true),
        );
  if (parts.length === 1 && from.some(({ alias }) => alias === name)) return false;
  return from.length > 0 && from.every((source) => columnCannotRaise(source, name, known));
}

function columnCannotRaise(
  source: TableSource,
  name: string,
  known: Map<TableSource, Map<string, boolean>>,
): boolean {
  const { derived, union, cte, windowed, recursive, workTable } = source;
  if ((windowed ?? recursive ?? workTable) !== undefined) return false;
  const blocks = derived !== undefined ? [derived] : (union?.blocks ?? (cte && [cte.body]));
  if (blocks === undefined) return activeIsView?.(source.table) === false;
  const columns = known.get(source) ?? new Map<string, boolean>();
  known.set(source, columns);
  const before = columns.get(name);
  if (before !== undefined) return before;
  const at = (source.columnAliases ?? knownBlockColumns(blocks[0]))?.indexOf(name) ?? -1;
  const safe =
    at >= 0 &&
    blocks.every((block) => {
      const names = knownBlockColumns(block);
      if (block.pendingSelectShape !== undefined || names?.[at] === undefined) return false;
      const sources = [block.base, ...block.joins];
      const item = block.select[block.select.length === 1 ? 0 : at]?.expression;
      if (item?.kind !== "wildcard")
        return item !== undefined && computesWithoutError(item, sources, known);
      const of =
        item.table === undefined ? block.base : sources.find((x) => x.alias === item.table);
      return of !== undefined && columnCannotRaise(of, names[at], known);
    });
  columns.set(name, safe);
  return safe;
}

/**
 * Whether a correlated subquery raises no error but the one for a second row, whatever outer rows
 * it is computed for. `keys` are the conditions already taken out of it.
 */
function raisesOnlyCardinality(
  block: CompiledQuery,
  keys: readonly CorrelationKey[] = [],
  ...expressions: readonly Expression[]
): boolean {
  if (block.pendingSelectShape !== undefined) return false;
  for (const { derived, union, windowed, recursive, cte } of [block.base, ...block.joins]) {
    if ((union ?? windowed ?? recursive ?? cte) !== undefined) return false;
    if (derived !== undefined && !raisesOnlyCardinality(derived)) return false;
  }
  const all: Expression[] = [...expressions, ...keys.map((key) => key.inner)];
  forEachBlockExpression(block, (expression) => all.push(expression));
  return (
    all.every(cannotRaise) &&
    [...block.predicates, ...block.having].every((predicate) => !patternMayBeRefused(predicate))
  );
}

/**
 * The distinct outer rows a subquery is computed for. `plain`: the subquery raises at most the
 * error for a second row (`raisesOnlyCardinality`). Then, if the outer columns it reads raise
 * nothing either (`computesWithoutError`), the last joins of the block that are an EXISTS or IN
 * before it stay out: they cost each subquery a join and a grouping of their own, and the caller
 * holds that error back (`skippedFilter`).
 */
export function outerProbeBlockWithMeta(
  block: CompiledQuery,
  outerExpressions: readonly Expression[],
  resolvedNames: boolean,
  minLastSource = 0,
  activeSubqueries?: ReadonlySet<CompiledQuery>,
  extraPredicates: readonly Predicate[] = [],
  plain = false,
): { probes: CompiledQuery; skippedFilter: boolean } {
  const prefix = outerProbePrefix(
    block,
    outerExpressions,
    resolvedNames,
    minLastSource,
    extraPredicates,
    shareRows,
    plain &&
      [
        ...outerExpressions,
        ...extraPredicates.flatMap((predicate) => [predicate.left, predicate.right]),
      ].every((expression) => computesWithoutError(expression, [block.base, ...block.joins])) &&
      extraPredicates.every(isFallibleFreePredicate),
  );
  const retainedJoins = block.joins.slice(0, prefix.lastSource);
  if (
    sourceHasVolatileOrSequence(block.base) ||
    retainedJoins.some(joinHasVolatileOrSequence) ||
    outerExpressions.some((outer) => expressionHasVolatileOrSequenceCall(outer))
  ) {
    throw new TypeError(
      "Correlated subqueries over volatile or sequence FROM sources are not supported",
    );
  }
  // Each of these holds a probe source of its own, with a copy of the ones before it: 2^n copies
  // for n subqueries. So one is copied, and more are computed once, with every filter in place.
  const filters = retainedJoins.slice(prefix.filtersFrom);
  if (filters.length > 1) filters.forEach(shareRows);
  const copiedJoins = (): JoinPlan[] => {
    const joins = clonePlanTree(retainedJoins);
    const [filter] = filters;
    const copy = joins[prefix.filtersFrom];
    if (filter?.derived !== undefined && copy !== undefined)
      copiedFilters.set(filter, [...(copiedFilters.get(filter) ?? []), copy]);
    return joins;
  };
  const baseProbes = probePredicates(block, prefix.retained, prefix.retainsAll, activeSubqueries);
  const blockPredicateAliases = new Set<string>();
  for (const predicate of block.predicates) {
    for (const alias of expressionAliases(predicate.left)) blockPredicateAliases.add(alias);
    for (const alias of expressionAliases(predicate.right)) blockPredicateAliases.add(alias);
  }
  const allOuterKept =
    !prefix.skippedFilter &&
    baseProbes.length === block.predicates.length &&
    block.joins
      .slice(prefix.lastSource)
      .every((join) => join.kind === "left" && !blockPredicateAliases.has(join.alias));
  const safeExtras = extraPredicates
    .filter(
      (predicate) =>
        probeSafeExpression(predicate.left, prefix.retained, prefix.retainsAll, activeSubqueries) &&
        probeSafeExpression(
          predicate.right,
          prefix.retained,
          prefix.retainsAll,
          activeSubqueries,
        ) &&
        (allOuterKept || isFallibleFreePredicate(predicate)),
    )
    .map((predicate) => clonePlanTree(predicate));
  const hasFallibleExtra = !safeExtras.every(isFallibleFreePredicate);
  const expressions = outerExpressions.map((expression) => clonePlanTree(expression));
  if (hasFallibleExtra && (retainedJoins.length > 0 || baseProbes.length > 0)) {
    // Isolate fallible CASE guards above every filtering outer join and outer WHERE conjunct
    // using a non-pushable derived boundary so scan/join pushdown cannot evaluate them on
    // rows eliminated by IN/EXISTS/NOT IN/FROM joins or earlier WHERE predicates.
    const filteredAlias = correlationProbeAlias(999999);
    const colMap = new Map<string, string>();
    const filteredSelect: Array<{ expression: Expression; alias: string }> = [];
    let colSeq = 0;
    const remapToFiltered = (expr: Expression): Expression => {
      if (expr.kind === "column") {
        let alias = colMap.get(expr.reference);
        if (alias === undefined) {
          alias = correlationInputAlias(500000 + colSeq++);
          colMap.set(expr.reference, alias);
          filteredSelect.push({ expression: clonePlanTree(expr), alias });
        }
        return { kind: "column", reference: `${filteredAlias}.${alias}` };
      }
      return mapChildExpressions(expr, remapToFiltered);
    };
    const remappedExpressions = expressions.map(remapToFiltered);
    const remappedExtras = safeExtras.map((predicate) => ({
      ...predicate,
      left: remapToFiltered(predicate.left),
      right: remapToFiltered(predicate.right),
    }));
    const filteredBase: CompiledQuery = markSyntheticProbeBlock(
      {
        sql: "(correlation probes filtered)",
        base: clonePlanTree(block.base),
        joins: copiedJoins(),
        select: filteredSelect,
        predicates: baseProbes,
        groupBy: [],
        having: [],
        orderBy: [],
      },
      "correlation-probes-filtered",
    );
    return {
      probes: markSyntheticProbeBlock(
        {
          sql: "(correlation probes)",
          base: { table: filteredAlias, alias: filteredAlias, derived: filteredBase },
          joins: [],
          select: remappedExpressions.map((expression, index) => ({
            expression,
            alias: correlationProbeAlias(index),
          })),
          predicates: remappedExtras,
          groupBy: remappedExpressions,
          having: [],
          orderBy: [],
        },
        "correlation-probes",
      ),
      skippedFilter: prefix.skippedFilter,
    };
  }
  return {
    probes: markSyntheticProbeBlock(
      {
        sql: "(correlation probes)",
        base: clonePlanTree(block.base),
        joins: copiedJoins(),
        select: expressions.map((expression, index) => ({
          expression,
          alias: correlationProbeAlias(index),
        })),
        predicates: [...baseProbes, ...safeExtras],
        groupBy: expressions,
        having: [],
        orderBy: [],
      },
      "correlation-probes",
    ),
    skippedFilter: prefix.skippedFilter,
  };
}

/**
 * Makes the rows of a joined query a CTE that the statement computes once, so a copy of the join
 * reads the same rows and holds no copy of the query. A query that reads the rows around it stays,
 * and so does one that reads the step before in a recursion: each step gives it other rows.
 */
function shareRows(join: JoinPlan): void {
  const { derived } = join;
  if (derived === undefined || join.lateral === true || blockReadsOuterWorkTable(derived)) return;
  const cte: SharedCte = { ...registerSharedCte("filter", derived), ofJoin: true };
  if (outsideReferencesOf(cte).length > 0) return;
  // A copy that a rewrite has changed since is another query, and stays one.
  const copies = (copiedFilters.get(join) ?? []).filter(
    (copy) => queryText(copy.derived) === queryText(derived),
  );
  for (const read of [join, ...copies]) {
    delete read.derived;
    read.table = cte.name;
    read.cte = cte;
  }
}

/** Equal for equal queries; the ones they share are told by their names. */
const queryText = (query: CompiledQuery | undefined): string | undefined =>
  JSON.stringify(query, (key, value: unknown) => {
    if (typeof value === "bigint") return `${String(value)}n`;
    return key === "cte" && value !== undefined ? (value as SharedCte).name : value;
  });

/** The copies of a join in the probe sources that were made when it was the only filter. */
const copiedFilters = new WeakMap<JoinPlan, readonly JoinPlan[]>();

function outerProbeBlockForExpressions(
  block: CompiledQuery,
  outerExpressions: readonly Expression[],
  resolvedNames: boolean,
  minLastSource = 0,
  activeSubqueries?: ReadonlySet<CompiledQuery>,
  extraPredicates: readonly Predicate[] = [],
  plain = false,
): CompiledQuery {
  return outerProbeBlockWithMeta(
    block,
    outerExpressions,
    resolvedNames,
    minLastSource,
    activeSubqueries,
    extraPredicates,
    plain,
  ).probes;
}

/**
 * The outer WHERE conjuncts a probe block over these expressions would keep, for a rewrite that
 * needs only those conjuncts and not the probe itself. Returns nothing when an expression reads
 * a source this block does not define — an enclosing query's, for a nested correlation — since
 * the prefix that decides those conjuncts is not this block's to replicate.
 */
function outerProbePredicates(
  block: CompiledQuery,
  outerExpressions: readonly Expression[],
  resolvedNames: boolean,
): Predicate[] {
  const sources = new Set([block.base.alias, ...block.joins.map((join) => join.alias)]);
  for (const expression of outerExpressions) {
    for (const alias of expressionAliases(expression)) {
      if (!sources.has(alias)) return [];
    }
  }
  const prefix = outerProbePrefix(block, outerExpressions, resolvedNames);
  return probePredicates(block, prefix.retained, prefix.retainsAll);
}

/** The shortest outer FROM prefix that defines every source these expressions read. */
function outerProbePrefix(
  block: CompiledQuery,
  outerExpressions: readonly Expression[],
  resolvedNames: boolean,
  minLastSource = 0,
  extraPredicates: readonly Predicate[] = [],
  /** Called for the rows of an earlier subquery that no copy may compute again. */
  share?: (join: JoinPlan) => void,
  /** Whether an earlier EXISTS or IN may stay out (`outerProbeBlockWithMeta`). */
  plain = false,
): {
  lastSource: number;
  /** The joins from here to `lastSource` are earlier subqueries, kept only to filter. */
  filtersFrom: number;
  retained: ReadonlySet<string>;
  retainsAll: boolean;
  skippedFilter: boolean;
} {
  const sources: TableSource[] = [block.base, ...block.joins];
  // Synthetic correlation joins appended by earlier subqueries in the same block cannot resolve
  // user-written unqualified names; judge full-FROM retention against the user's FROM sources.
  let userSourceCount = sources.length;
  while (userSourceCount > 1 && isMinted(sources[userSourceCount - 1]?.alias ?? "")) {
    userSourceCount -= 1;
  }
  const sourceIndexes = outerExpressions.flatMap((expression) => {
    if (expression.kind === "column" && identifierSource(expression)?.parts.length === 1) {
      return [userSourceCount - 1];
    }
    const aliases = [...expressionAliases(expression)];
    // An unqualified expression can resolve against any visible source. Retaining the whole
    // prefix is conservative and preserves SQL name resolution without a catalog dependency.
    if (aliases.length === 0) return [userSourceCount - 1];
    return aliases.map((alias) => {
      const index = sources.findIndex((source) => source.alias === alias);
      if (index < 0) throw new TypeError(`Cannot resolve correlated outer source: ${alias}`);
      return index;
    });
  });
  const expressionHasStatementScoped = (expression: Expression): boolean => {
    if (expression.kind === "call" && isStatementScopedCall(expression.name)) return true;
    if (expression.kind === "subquery" || expression.kind === "exists") {
      return blockHasStatementScopedCall(expression.block);
    }
    return childExpressions(expression).some(expressionHasStatementScoped);
  };
  const joinHasStatementScoped = (join: JoinPlan): boolean => {
    if (join.derived !== undefined && blockHasStatementScopedCall(join.derived)) return true;
    if (join.union?.blocks.some(blockHasStatementScopedCall)) return true;
    if (join.windowed !== undefined && blockHasStatementScopedCall(join.windowed.block))
      return true;
    if (
      join.recursive !== undefined &&
      (blockHasStatementScopedCall(join.recursive.base) ||
        blockHasStatementScopedCall(join.recursive.step))
    ) {
      return true;
    }
    if (expressionHasStatementScoped(join.left) || expressionHasStatementScoped(join.right))
      return true;
    return join.on !== undefined && expressionHasStatementScoped(join.on);
  };
  const blockPredicateAliases = new Set<string>();
  for (const predicate of block.predicates) {
    for (const alias of expressionAliases(predicate.left)) blockPredicateAliases.add(alias);
    for (const alias of expressionAliases(predicate.right)) blockPredicateAliases.add(alias);
  }
  const extraPredicateAliases = new Set<string>();
  for (const predicate of extraPredicates) {
    for (const alias of expressionAliases(predicate.left)) extraPredicateAliases.add(alias);
    for (const alias of expressionAliases(predicate.right)) extraPredicateAliases.add(alias);
  }
  let lastFullJoin = -1;
  let lastFilteringJoin = -1;
  let seenStatementScopedJoin = false;
  let skippedFilter = false;
  for (let k = 0; k < block.joins.length; k++) {
    const join = block.joins[k];
    if (join === undefined) continue;
    if (join.full === true) lastFullJoin = k + 1;
    const isFiltering =
      k < userSourceCount - 1
        ? join.kind === "inner" ||
          join.kind === "semi" ||
          join.kind === "anti" ||
          blockPredicateAliases.has(join.alias) ||
          extraPredicateAliases.has(join.alias)
        : (join.kind !== "left" && !(plain && join.kind === "inner")) ||
          blockPredicateAliases.has(join.alias);
    if (k >= userSourceCount - 1 && joinHasStatementScoped(join)) share?.(join);
    if (joinHasStatementScoped(join)) {
      seenStatementScopedJoin = true;
      if (isFiltering) skippedFilter = true;
      continue;
    }
    // Never clone a volatile/sequence join (or anything past it) into `probes`, which would
    // duplicate side effects like `nextval()`. Otherwise retain filtering user joins (INNER/SEMI/
    // ANTI or a LEFT JOIN referenced by outer WHERE) so eliminated rows do not trigger 21000.
    if (isFiltering) {
      if (seenStatementScopedJoin) {
        skippedFilter = true;
      } else {
        lastFilteringJoin = k + 1;
      }
    }
  }
  const needed = Math.max(
    ...sourceIndexes,
    lastFullJoin,
    Math.min(minLastSource, sources.length - 1),
  );
  const lastSource = Math.max(needed, lastFilteringJoin);
  if (plain && block.joins.slice(lastSource).some((join) => join.kind === "inner"))
    skippedFilter = true;
  const retained = new Set(sources.slice(0, lastSource + 1).map((source) => source.alias));
  // An unqualified name resolves the same way only if the probe keeps every user FROM source —
  // and only once names are resolved, since before that it might belong to an enclosing query.
  const retainsAll = resolvedNames && lastSource >= userSourceCount - 1;
  const filtersFrom = Math.max(needed, userSourceCount - 1);
  return { lastSource, filtersFrom, retained, retainsAll, skippedFilter };
}

/**
 * The outer WHERE conjuncts a probe block applies to itself. The probe replicates the outer
 * FROM prefix its keys need, so a conjunct that reads only that prefix decides the same rows
 * there as in the outer block: a row it rejects never needs a probe (the join back is LEFT on
 * the probe key, so a missing probe is unobservable), and without it every outer key tuple in
 * the table would be probed — 200,000 groups and a 200,000-row join for a query that keeps 100
 * outer rows. What must stay out: any reference beyond the prefix (unqualified names too,
 * unless the whole FROM is retained), subqueries and EXISTS (they may be the next correlation
 * to rewrite), aggregates and windows, full-text documents (defined against their own scan),
 * and calls that must run once per statement rather than once more inside a derived block —
 * volatile functions, sequence reads, and the statement clock.
 */
function probePredicates(
  block: CompiledQuery,
  retained: ReadonlySet<string>,
  retainsAll: boolean,
  activeSubqueries?: ReadonlySet<CompiledQuery>,
): Predicate[] {
  return block.predicates
    .filter(
      (predicate) =>
        probeSafeExpression(predicate.left, retained, retainsAll, activeSubqueries) &&
        probeSafeExpression(predicate.right, retained, retainsAll, activeSubqueries),
    )
    .map((predicate) => clonePlanTree(predicate));
}

/**
 * Calls that must run once per statement and never again inside a derived block. Decided per
 * call rather than as a module-level set: this module and query.ts import each other, and
 * query.ts's tables are not initialized yet when this module's top level runs.
 */
function isStatementScopedCall(name: string): boolean {
  return (
    volatileScalarFunctionNames.has(name) ||
    statementDatetimeNames.has(name) ||
    name === "NEXTVAL" ||
    name === "CURRVAL"
  );
}

function probeSafeExpression(
  expression: Expression,
  retained: ReadonlySet<string>,
  retainsAll: boolean,
  activeSubqueries?: ReadonlySet<CompiledQuery>,
): boolean {
  switch (expression.kind) {
    case "literal":
    case "parameter":
      return true;
    case "column": {
      const idSrc = identifierSource(expression);
      if (idSrc?.parts.length === 1) return retainsAll;
      const dot = expression.reference.indexOf(".");
      return dot < 0 ? retainsAll : retained.has(expression.reference.slice(0, dot));
    }
    case "subquery":
    case "exists":
      return (
        activeSubqueries?.has(expression.block) !== true &&
        !blockNeedsCatalogDeferral(expression.block) &&
        !blockReferencesOutside(expression.block) &&
        !blockHasStatementScopedCall(expression.block)
      );
    case "wildcard":
    case "window":
    case "fts":
      return false;
    case "call":
      if (
        (!scalarFunctionNames.has(expression.name) && !isJsonOperatorCall(expression.name)) ||
        isStatementScopedCall(expression.name)
      ) {
        return false;
      }
      return expression.arguments.every((argument) =>
        probeSafeExpression(argument, retained, retainsAll, activeSubqueries),
      );
    default:
      return childExpressions(expression).every((child) =>
        probeSafeExpression(child, retained, retainsAll, activeSubqueries),
      );
  }
}

/**
 * Restates predicates over outer key columns in terms of the matching inner key expressions.
 * Only equality keys whose outer side is a bare column qualify, and a predicate that reads any
 * other column is dropped rather than half-translated. Rows the inner side loses this way are
 * exactly the ones no surviving probe could have matched.
 */
function isMirrorSafeConstant(expression: Expression): boolean {
  if (expression.kind === "literal" || expression.kind === "parameter") return true;
  if (expression.kind === "list") {
    return expression.items.every((item) => item.kind === "literal" || item.kind === "parameter");
  }
  return false;
}

function mirrorPredicatesThroughKeys(
  predicates: readonly Predicate[],
  keys: readonly CorrelationKey[],
): Predicate[] {
  const substitutions = new Map<string, Expression>();
  for (const key of keys) {
    if (key.operator === "=" && key.outer.kind === "column") {
      substitutions.set(key.outer.reference, key.inner);
    }
  }
  if (substitutions.size === 0) return [];
  const mirrored: Predicate[] = [];
  for (const predicate of predicates) {
    // Only mirror direct key-column comparisons against constants/parameters/lists: mirroring
    // arbitrary expressions like `1/t.id = 0` or `10/t.id > 1` onto an inner column can change
    // arithmetic types (int vs float/numeric) or divide by zero on unmatched inner keys.
    const simpleLeft =
      predicate.left.kind === "column" &&
      substitutions.has(predicate.left.reference) &&
      isMirrorSafeConstant(predicate.right);
    const simpleRight =
      predicate.right.kind === "column" &&
      substitutions.has(predicate.right.reference) &&
      isMirrorSafeConstant(predicate.left);
    if (!simpleLeft && !simpleRight) continue;
    const left = substituteColumns(predicate.left, substitutions);
    if (left === undefined) continue;
    const right = substituteColumns(predicate.right, substitutions);
    if (right === undefined) continue;
    mirrored.push({ ...predicate, left, right });
  }
  return mirrored;
}

/**
 * A copy of `expression` to stand where a column that carries its value stood. A column's
 * collation yields to a COLLATE clause around it, so one written inside `expression`
 * must too: MINNOW_COLLATE with one argument keeps its operand's collation as a column's.
 */
function columnValue(expression: Expression): Expression {
  const copy = clonePlanTree(expression);
  return copy.kind !== "column" && writesCollation(copy)
    ? { kind: "call", name: "MINNOW_COLLATE", arguments: [copy] }
    : copy;
}

function writesCollation(expression: Expression): boolean {
  return (
    (expression.kind === "call" &&
      expression.name === "MINNOW_COLLATE" &&
      expression.arguments.length > 1) ||
    childExpressions(expression).some(writesCollation)
  );
}

function substituteColumns(
  expression: Expression,
  substitutions: ReadonlyMap<string, Expression>,
): Expression | undefined {
  if (expression.kind === "column") {
    const replacement = substitutions.get(expression.reference);
    return replacement === undefined ? undefined : columnValue(replacement);
  }
  if (expression.kind === "literal" || expression.kind === "parameter") {
    return clonePlanTree(expression);
  }
  if (
    expression.kind === "wildcard" ||
    expression.kind === "subquery" ||
    expression.kind === "exists" ||
    expression.kind === "window" ||
    expression.kind === "fts"
  ) {
    return undefined;
  }
  const progress = { complete: true };
  const mapped = mapChildExpressions(clonePlanTree(expression), (child) => {
    const substituted = substituteColumns(child, substitutions);
    if (substituted === undefined) {
      progress.complete = false;
      return child;
    }
    return substituted;
  });
  return progress.complete ? mapped : undefined;
}

/** Joins one row per outer probe tuple back with NULL-safe equality. */
function pushNullSafeProbeJoin(
  block: CompiledQuery,
  alias: string,
  derived: CompiledQuery,
  outerExpressions: readonly Expression[],
): void {
  const conditions = outerExpressions.map<Expression>((outer, index) => ({
    kind: "condition",
    operator: "IS NOT DISTINCT FROM",
    left: clonePlanTree(outer),
    right: { kind: "column", reference: `${alias}.${correlationKeyAlias(index)}` },
  }));
  let on = conditions[0];
  if (on === undefined) throw new Error("Correlation probe join is missing its key");
  for (const condition of conditions.slice(1)) {
    on = { kind: "logical", operator: "and", left: on, right: condition };
  }
  block.joins.push({
    table: alias,
    alias,
    derived,
    kind: "left",
    left: { kind: "literal", value: null },
    right: { kind: "literal", value: null },
    on,
  });
}

/** A general ON join carrying one comparison for each corresponding expression pair. */
function generalCorrelationJoin(
  alias: string,
  derived: CompiledQuery,
  inner: Expression[],
  outer: Expression[],
  operators: CorrelationOperator[],
): JoinPlan {
  let on: Expression | undefined;
  inner.forEach((left, index) => {
    const right = outer[index];
    const operator = operators[index];
    if (right === undefined || operator === undefined) return;
    const comparison: Expression = { kind: "condition", operator, left, right };
    on =
      on === undefined
        ? comparison
        : { kind: "logical", operator: "and", left: on, right: comparison };
  });
  return {
    table: alias,
    alias,
    derived,
    kind: "inner",
    left: { kind: "literal", value: null },
    right: { kind: "literal", value: null },
    ...(on === undefined ? {} : { on }),
  };
}

function pushCorrelationJoin(
  block: CompiledQuery,
  alias: string,
  derived: CompiledQuery,
  keys: CorrelationKey[],
  kind: JoinPlan["kind"],
): void {
  const source = { table: alias, alias, derived };
  const keyReference = (index: number): Expression => ({
    kind: "column",
    reference: `${alias}.${correlationKeyAlias(index)}`,
  });
  const first = keys[0];
  if (keys.length === 1 && first?.operator === "=") {
    block.joins.push({ ...source, kind, left: first.outer, right: keyReference(0) });
    return;
  }
  let on: Expression | undefined;
  keys.forEach((key, index) => {
    const comparison: Expression = {
      kind: "condition",
      operator: key.operator,
      left: keyReference(index),
      right: key.outer,
    };
    on =
      on === undefined
        ? comparison
        : { kind: "logical", operator: "and", left: on, right: comparison };
  });
  block.joins.push({
    ...source,
    kind,
    left: { kind: "literal", value: null },
    right: { kind: "literal", value: null },
    ...(on === undefined ? {} : { on }),
  });
}

function blockHasUnresolvedQuotedDottedRef(block: CompiledQuery): boolean {
  if (activeTableColumns !== undefined) return false;
  const state = { hasUnknownSource: false, hasQuotedDotted: false };
  const visitExpr = (expr: Expression): void => {
    if (state.hasUnknownSource && state.hasQuotedDotted) return;
    if (expr.kind === "column") {
      if (!state.hasQuotedDotted && rowFieldSource(expr) === undefined) {
        const idSrc = identifierSource(expr);
        if (idSrc?.parts.length === 1 && (idSrc.parts[0] ?? expr.reference).includes(".")) {
          state.hasQuotedDotted = true;
        }
      }
      return;
    }
    if (expr.kind === "subquery" || expr.kind === "exists") {
      visitBlock(expr.block);
      return;
    }
    forEachChildExpression(expr, visitExpr);
  };
  const visitSource = (source: TableSource): void => {
    if (state.hasUnknownSource && state.hasQuotedDotted) return;
    if (!state.hasUnknownSource && knownSourceColumns(source) === undefined) {
      state.hasUnknownSource = true;
    }
    if (source.derived !== undefined) visitBlock(source.derived);
    if (source.union !== undefined) {
      for (const member of source.union.blocks) visitBlock(member);
    }
    if (source.windowed !== undefined) visitBlock(source.windowed.block);
    if (source.recursive !== undefined) {
      visitBlock(source.recursive.base);
      visitBlock(source.recursive.step);
    }
  };
  const visitBlock = (query: CompiledQuery): void => {
    if (state.hasUnknownSource && state.hasQuotedDotted) return;
    visitSource(query.base);
    for (const j of query.joins) visitSource(j);
    for (const item of query.select) visitExpr(item.expression);
    for (const p of query.predicates) {
      visitExpr(p.left);
      visitExpr(p.right);
    }
    for (const p of query.having) {
      visitExpr(p.left);
      visitExpr(p.right);
    }
    for (const g of query.groupBy) visitExpr(g);
    for (const o of query.orderBy) visitExpr(o.expression);
    for (const j of query.joins) {
      visitExpr(j.left);
      visitExpr(j.right);
      if (j.on !== undefined) visitExpr(j.on);
    }
  };
  visitBlock(block);
  return state.hasUnknownSource && state.hasQuotedDotted;
}

function blockHasUnresolvedNestedAggSubquery(block: CompiledQuery): boolean {
  if (activeTableColumns !== undefined) return false;
  let foundUnknownInSub = false;
  const checkExprUnknownSub = (expr: Expression): void => {
    if (foundUnknownInSub) return;
    if (expr.kind === "subquery" || expr.kind === "exists") {
      checkSubBlock(expr.block);
      return;
    }
    forEachChildExpression(expr, checkExprUnknownSub);
  };
  const checkSubSource = (s: TableSource): void => {
    if (foundUnknownInSub) return;
    if (knownSourceColumns(s) === undefined) {
      foundUnknownInSub = true;
      return;
    }
    if (s.derived !== undefined) checkSubBlock(s.derived);
    if (s.union !== undefined) {
      for (const member of s.union.blocks) checkSubBlock(member);
    }
    if (s.windowed !== undefined) checkSubBlock(s.windowed.block);
    if (s.recursive !== undefined) {
      checkSubBlock(s.recursive.base);
      checkSubBlock(s.recursive.step);
    }
  };
  const checkSubBlock = (sub: CompiledQuery): void => {
    if (foundUnknownInSub) return;
    checkSubSource(sub.base);
    for (const j of sub.joins) checkSubSource(j);
    for (const item of sub.select) checkExprUnknownSub(item.expression);
    for (const p of sub.predicates) {
      checkExprUnknownSub(p.left);
      checkExprUnknownSub(p.right);
    }
    for (const p of sub.having) {
      checkExprUnknownSub(p.left);
      checkExprUnknownSub(p.right);
    }
  };
  const subBlockHasUnknownSource = (sub: CompiledQuery): boolean => {
    foundUnknownInSub = false;
    checkSubBlock(sub);
    return foundUnknownInSub;
  };
  let foundAggUnknown = false;
  const visitInsideAgg = (expr: Expression): void => {
    if (foundAggUnknown) return;
    if (expr.kind === "subquery" || expr.kind === "exists") {
      if (subBlockHasUnknownSource(expr.block)) foundAggUnknown = true;
      return;
    }
    if (isAggregateCall(expr)) {
      for (const arg of expr.arguments) {
        if (arg.kind !== "wildcard") visitInsideAgg(arg);
      }
      if (expr.aggregateOrderBy !== undefined) {
        for (const o of expr.aggregateOrderBy) visitInsideAgg(o.expression);
      }
      return;
    }
    forEachChildExpression(expr, visitInsideAgg);
  };
  const visitOutsideAgg = (expr: Expression): void => {
    if (foundAggUnknown) return;
    if (expr.kind === "subquery" || expr.kind === "exists") return;
    if (isAggregateCall(expr)) {
      for (const arg of expr.arguments) {
        if (arg.kind !== "wildcard") visitInsideAgg(arg);
      }
      if (expr.aggregateOrderBy !== undefined) {
        for (const o of expr.aggregateOrderBy) visitInsideAgg(o.expression);
      }
      return;
    }
    forEachChildExpression(expr, visitOutsideAgg);
  };
  const checkBlockSource = (s: TableSource): void => {
    if (foundAggUnknown) return;
    if (s.derived !== undefined) checkBlock(s.derived);
    if (s.union !== undefined) {
      for (const member of s.union.blocks) checkBlock(member);
    }
    if (s.windowed !== undefined) checkBlock(s.windowed.block);
    if (s.recursive !== undefined) {
      checkBlock(s.recursive.base);
      checkBlock(s.recursive.step);
    }
  };
  const checkBlock = (query: CompiledQuery): void => {
    if (foundAggUnknown) return;
    for (const item of query.select) visitOutsideAgg(item.expression);
    for (const p of query.having) {
      visitOutsideAgg(p.left);
      visitOutsideAgg(p.right);
    }
    for (const o of query.orderBy) visitOutsideAgg(o.expression);
    checkBlockSource(query.base);
    for (const j of query.joins) checkBlockSource(j);
  };
  checkBlock(block);
  return foundAggUnknown;
}

function blockNeedsCatalogDeferral(block: CompiledQuery): boolean {
  return (
    blockHasUnresolvedQuotedDottedRef(block) ||
    blockHasUnresolvedNestedAggSubquery(block) ||
    jsonRowsReadOutside(block)
  );
}

/**
 * Whether a JSON function in the FROM clause of `block` reads the enclosing query, as in
 * `EXISTS (SELECT 1 FROM jsonb_array_elements_text(p.tags) AS tag WHERE …)`. No join on
 * correlation keys can stand for such a subquery: its rows come out of the outer row itself.
 */
function jsonRowsReadOutside(block: CompiledQuery): boolean {
  const sources = [block.base, ...block.joins];
  const refs: string[] = [];
  return sources.some((source, index) => {
    const rows = rowsOf(source);
    if (rows === undefined) return false;
    // A document with its own source reads nothing beside it: any column is the outer query's.
    if (rows.base.select.some((item) => expressionColumns(item.expression).length > 0)) return true;
    collectOutsideReferences(rows.base, new Set(), refs);
    const { document } = takeRowsDocument(block.joins[index - 1]?.on);
    if (document !== undefined) {
      const left = new Set(sources.slice(0, index).map((entry) => entry.alias));
      collectExpressionOutsideReferences(document, left, refs);
    }
    return refs.length > 0;
  });
}

function deferUnresolvedQuotedDotted(block: CompiledQuery, nextAlias: NextAlias): boolean {
  if (nextAlias.resolvedNames && jsonRowsReadOutside(block))
    throw new TypeError(
      "A JSON function in the FROM clause of a subquery cannot use a column of the outer query",
    );
  return !nextAlias.resolvedNames && blockNeedsCatalogDeferral(block);
}

export function blockReferencesOutside(block: CompiledQuery): boolean {
  const refs: string[] = [];
  collectOutsideReferences(block, new Set(), refs);
  return refs.length > 0;
}

export interface StructuredOuterRef {
  readonly key: string;
  readonly reference: string;
  readonly source?: { readonly parts: readonly string[]; readonly quoted: readonly boolean[] };
  readonly field?: { readonly qualifier: string; readonly ordinal: number };
}

export function structuredRefKey(expression: Extract<Expression, { kind: "column" }>): string {
  const src = identifierSource(expression);
  if (src !== undefined) {
    if (src.parts.length === 1) return `1\0${src.parts[0] ?? expression.reference}`;
    if (src.parts.length === 2 && (src.parts[0]?.includes(".") || src.parts[1]?.includes("."))) {
      return `2\0${src.parts[0] ?? ""}\0${src.parts[1] ?? ""}`;
    }
  }
  return expression.reference;
}

function structuredRefOf(expression: Extract<Expression, { kind: "column" }>): StructuredOuterRef {
  const src = identifierSource(expression);
  const field = rowFieldSource(expression);
  return {
    key: structuredRefKey(expression),
    reference: expression.reference,
    ...(src !== undefined ? { source: src } : {}),
    ...(field !== undefined ? { field } : {}),
  };
}

/** The names `block` returns, or undefined where a wildcard among others is not expanded yet. */
function knownBlockColumns(block: CompiledQuery | undefined): readonly string[] | undefined {
  if (block === undefined) return undefined;
  const { select, joins, base } = block;
  const only = select.length === 1 ? select[0]?.expression : undefined;
  if (only?.kind === "wildcard") {
    const { table } = only;
    if (table === undefined) return joins.length === 0 ? knownSourceColumns(base) : undefined;
    const source = [base, ...joins].find(({ alias }) => alias === table);
    return source && knownSourceColumns(source);
  }
  if (select.some((item) => item.expression.kind === "wildcard")) return undefined;
  return select.map((item) => item.alias);
}

export function knownSourceColumns(source: TableSource): readonly string[] | undefined {
  if (source.noFrom === true) return [];
  if (source.columnAliases !== undefined) return source.columnAliases;
  if (source.derived !== undefined) return knownBlockColumns(source.derived);
  if (source.union !== undefined) return knownBlockColumns(source.union.blocks[0]);
  if (source.windowed !== undefined) {
    const inner = source.windowed.block;
    if (inner.select.some((item) => item.expression.kind === "wildcard")) return undefined;
    return [
      ...inner.select.map((item) => item.alias),
      ...source.windowed.windows.map((w) => w.alias),
    ];
  }
  // The first member names the columns, as in a UNION.
  if (source.recursive !== undefined) return knownBlockColumns(source.recursive.base);
  if (source.workTable === true) return source.workColumns;
  return activeTableColumns?.get(source.table);
}

function knownSourcesColumns(sources: readonly TableSource[]): {
  readonly cols: Set<string>;
  readonly allKnown: boolean;
} {
  const cols = new Set<string>();
  let allKnown = true;
  for (const source of sources) {
    const names = knownSourceColumns(source);
    if (names === undefined) {
      allKnown = false;
    } else {
      for (const name of names) cols.add(name);
    }
  }
  return { cols, allKnown };
}

type LocalColsProvider = () => {
  readonly cols: ReadonlySet<string>;
  readonly allKnown: boolean;
};

function memoizedCols(compute: LocalColsProvider): LocalColsProvider {
  let cached: { readonly cols: ReadonlySet<string>; readonly allKnown: boolean } | undefined;
  return () => (cached ??= compute());
}

const emptyKnownCols: LocalColsProvider = () => ({ cols: new Set(), allKnown: true });

function combineCols(outer: LocalColsProvider, sources: readonly TableSource[]): LocalColsProvider {
  return memoizedCols(() => {
    const o = outer();
    const s = knownSourcesColumns(sources);
    return {
      cols: new Set([...o.cols, ...s.cols]),
      allKnown: o.allKnown && s.allKnown,
    };
  });
}

export function blockHasOuterOnlyAggregate(block: CompiledQuery): boolean {
  const checkBlock = (
    query: CompiledQuery,
    enclosingAliases: ReadonlySet<string>,
    getEnclosingCols: LocalColsProvider,
  ): boolean => {
    const allSources = [query.base, ...query.joins];
    const localAliases = new Set([
      ...enclosingAliases,
      query.base.alias,
      ...query.joins.map((j) => j.alias),
    ]);
    const getLocalCols = combineCols(getEnclosingCols, allSources);
    for (const item of query.select) {
      if (hasOuterOnlyAggregate(item.expression, localAliases, getLocalCols)) return true;
    }
    for (const pred of query.having) {
      if (
        hasOuterOnlyAggregate(pred.left, localAliases, getLocalCols) ||
        hasOuterOnlyAggregate(pred.right, localAliases, getLocalCols)
      ) {
        return true;
      }
    }
    for (const order of query.orderBy) {
      if (hasOuterOnlyAggregate(order.expression, localAliases, getLocalCols)) return true;
    }
    const visitSource = (
      source: TableSource,
      srcAliases: ReadonlySet<string>,
      getSrcCols: LocalColsProvider,
    ): boolean => {
      if (source.derived !== undefined && checkBlock(source.derived, srcAliases, getSrcCols)) {
        return true;
      }
      if (source.union?.blocks.some((m) => checkBlock(m, srcAliases, getSrcCols))) return true;
      if (
        source.windowed !== undefined &&
        checkBlock(source.windowed.block, srcAliases, getSrcCols)
      ) {
        return true;
      }
      if (
        source.recursive !== undefined &&
        (checkBlock(source.recursive.base, srcAliases, getSrcCols) ||
          checkBlock(source.recursive.step, srcAliases, getSrcCols))
      ) {
        return true;
      }
      return false;
    };
    if (visitSource(query.base, enclosingAliases, getEnclosingCols)) return true;
    for (let i = 0; i < query.joins.length; i++) {
      const join = query.joins[i];
      if (join === undefined) continue;
      const prior = [query.base, ...query.joins.slice(0, i)];
      const srcAliases =
        join.lateral === true
          ? new Set([...enclosingAliases, ...prior.map((p) => p.alias)])
          : enclosingAliases;
      const getSrcCols =
        join.lateral === true ? combineCols(getEnclosingCols, prior) : getEnclosingCols;
      if (visitSource(join, srcAliases, getSrcCols)) return true;
    }
    return false;
  };
  return checkBlock(block, new Set(), emptyKnownCols);
}

/**
 * True when an aggregate call inside `expression` references at least one outer-query column and
 * zero inner columns (so SQL assigns the aggregate to the outer query level, not the inner block).
 */
function hasOuterOnlyAggregate(
  expression: Expression,
  innerAliases: ReadonlySet<string>,
  getLocalCols: LocalColsProvider,
): boolean {
  const classifyColumn = (
    col: Extract<Expression, { kind: "column" }>,
    subAliases: ReadonlySet<string>,
    getSubCols: LocalColsProvider,
  ): "sub" | "inner" | "outer" => {
    const field = rowFieldSource(col);
    if (field !== undefined) {
      if (subAliases.has(field.qualifier)) return "sub";
      return innerAliases.has(field.qualifier) ? "inner" : "outer";
    }
    const idSrc = identifierSource(col);
    if (idSrc !== undefined) {
      const [first] = idSrc.parts;
      if (idSrc.parts.length === 1 && first !== undefined) {
        const sub = getSubCols();
        if (sub.cols.has(first)) return "sub";
        const local = getLocalCols();
        if (local.cols.has(first)) return "inner";
        if (!sub.allKnown) return "sub";
        return local.allKnown ? "outer" : "inner";
      }
      if (idSrc.parts.length === 2 && first !== undefined) {
        if (subAliases.has(first)) return "sub";
        return innerAliases.has(first) ? "inner" : "outer";
      }
      return "inner";
    }
    const dot = col.reference.indexOf(".");
    if (dot === -1) {
      const sub = getSubCols();
      if (sub.cols.has(col.reference)) return "sub";
      const local = getLocalCols();
      if (local.cols.has(col.reference)) return "inner";
      if (!sub.allKnown) return "sub";
      return local.allKnown ? "outer" : "inner";
    }
    const alias = col.reference.slice(0, dot);
    if (subAliases.has(alias)) return "sub";
    return innerAliases.has(alias) ? "inner" : "outer";
  };
  const inspectAggBlock = (
    subBlock: CompiledQuery,
    enclosingSubAliases: ReadonlySet<string>,
    getEnclosingSubCols: LocalColsProvider,
    found: { inner: boolean; outer: boolean },
  ): void => {
    const allSources = [subBlock.base, ...subBlock.joins];
    const subAliases = new Set([
      ...enclosingSubAliases,
      subBlock.base.alias,
      ...subBlock.joins.map((j) => j.alias),
    ]);
    const getSubCols = combineCols(getEnclosingSubCols, allSources);
    const visitSubSource = (
      source: TableSource,
      srcAliases: ReadonlySet<string>,
      getSrcCols: LocalColsProvider,
    ): void => {
      if (source.derived !== undefined)
        inspectAggBlock(source.derived, srcAliases, getSrcCols, found);
      if (source.union !== undefined) {
        for (const member of source.union.blocks) {
          inspectAggBlock(member, srcAliases, getSrcCols, found);
        }
      }
      if (source.windowed !== undefined) {
        inspectAggBlock(source.windowed.block, srcAliases, getSrcCols, found);
      }
      if (source.recursive !== undefined) {
        inspectAggBlock(source.recursive.base, srcAliases, getSrcCols, found);
        inspectAggBlock(source.recursive.step, srcAliases, getSrcCols, found);
      }
    };
    visitSubSource(subBlock.base, enclosingSubAliases, getEnclosingSubCols);
    for (let i = 0; i < subBlock.joins.length; i++) {
      const join = subBlock.joins[i];
      if (join === undefined) continue;
      const prior = [subBlock.base, ...subBlock.joins.slice(0, i)];
      const srcAliases =
        join.lateral === true
          ? new Set([...enclosingSubAliases, ...prior.map((p) => p.alias)])
          : enclosingSubAliases;
      const getSrcCols =
        join.lateral === true ? combineCols(getEnclosingSubCols, prior) : getEnclosingSubCols;
      visitSubSource(join, srcAliases, getSrcCols);
      inspectAgg(join.left, subAliases, getSubCols, found);
      inspectAgg(join.right, subAliases, getSubCols, found);
      if (join.on !== undefined) inspectAgg(join.on, subAliases, getSubCols, found);
    }
    for (const item of subBlock.select) inspectAgg(item.expression, subAliases, getSubCols, found);
    for (const pred of subBlock.predicates) {
      inspectAgg(pred.left, subAliases, getSubCols, found);
      inspectAgg(pred.right, subAliases, getSubCols, found);
    }
    for (const pred of subBlock.having) {
      inspectAgg(pred.left, subAliases, getSubCols, found);
      inspectAgg(pred.right, subAliases, getSubCols, found);
    }
    for (const group of subBlock.groupBy) inspectAgg(group, subAliases, getSubCols, found);
    for (const order of subBlock.orderBy)
      inspectAgg(order.expression, subAliases, getSubCols, found);
  };
  const inspectAgg = (
    node: Expression,
    subAliases: ReadonlySet<string>,
    getSubCols: LocalColsProvider,
    found: { inner: boolean; outer: boolean },
  ): void => {
    if (node.kind === "column") {
      const cls = classifyColumn(node, subAliases, getSubCols);
      if (cls === "outer") found.outer = true;
      else if (cls === "inner") found.inner = true;
      return;
    }
    if (node.kind === "subquery" || node.kind === "exists") {
      inspectAggBlock(node.block, subAliases, getSubCols, found);
      return;
    }
    for (const child of childExpressions(node)) inspectAgg(child, subAliases, getSubCols, found);
  };
  const emptyAliases = new Set<string>();
  const visit = (node: Expression): boolean => {
    if (isAggregateCall(node)) {
      const found = { inner: false, outer: false };
      for (const arg of node.arguments) {
        if (arg.kind !== "wildcard") inspectAgg(arg, emptyAliases, emptyKnownCols, found);
      }
      if (node.aggregateOrderBy !== undefined) {
        for (const order of node.aggregateOrderBy) {
          inspectAgg(order.expression, emptyAliases, emptyKnownCols, found);
        }
      }
      return found.outer && !found.inner;
    }
    if (node.kind === "subquery" || node.kind === "exists") return false;
    return childExpressions(node).some(visit);
  };
  return visit(expression);
}

interface OutsideRefContext {
  readonly counts: Map<string, number>;
  readonly refs: string[];
  readonly structured: StructuredOuterRef[] | undefined;
  readonly baseLocalCols: LocalColsProvider | undefined;
  readonly sourceStack: TableSource[];
  readonly visitExpr: (expression: Expression) => void;
}

function pushAliasCount(counts: Map<string, number>, alias: string): void {
  counts.set(alias, (counts.get(alias) ?? 0) + 1);
}

function popAliasCount(counts: Map<string, number>, alias: string): void {
  const next = (counts.get(alias) ?? 0) - 1;
  if (next <= 0) counts.delete(alias);
  else counts.set(alias, next);
}

/* eslint-disable @typescript-eslint/prefer-for-of -- Hot AST walker: indexed loops avoid V8 Ignition ArrayIterator allocations (native-preparation-scaling.test.ts). */
function isOutsideQuotedDotted(name: string, ctx: OutsideRefContext): boolean {
  if (ctx.baseLocalCols !== undefined) {
    const base = ctx.baseLocalCols();
    if (!base.allKnown || base.cols.has(name)) return false;
  }
  for (let i = 0; i < ctx.sourceStack.length; i++) {
    const source = ctx.sourceStack[i];
    if (source === undefined) continue;
    const cols = knownSourceColumns(source);
    if (cols === undefined) return false;
    if (cols.includes(name)) return false;
  }
  return ctx.baseLocalCols !== undefined || ctx.sourceStack.length > 0;
}

function createOutsideRefContext(
  outer: ReadonlySet<string>,
  refs: string[],
  structured: StructuredOuterRef[] | undefined,
  baseLocalCols: LocalColsProvider | undefined,
  ignored?: ReadonlySet<Expression>,
): OutsideRefContext {
  const counts = new Map<string, number>();
  for (const alias of outer) counts.set(alias, 1);
  const sourceStack: TableSource[] = [];
  const ctx: OutsideRefContext = {
    counts,
    refs,
    structured,
    baseLocalCols,
    sourceStack,
    visitExpr: (expression: Expression): void => {
      if (expression.kind === "column") {
        if (ignored?.has(expression) === true) return;
        const field = rowFieldSource(expression);
        if (field !== undefined) {
          if (!ctx.counts.has(field.qualifier)) {
            ctx.refs.push(expression.reference);
            ctx.structured?.push(structuredRefOf(expression));
          }
          return;
        }
        const idSrc = identifierSource(expression);
        if (idSrc !== undefined) {
          if (idSrc.parts.length === 1) {
            const name = idSrc.parts[0] ?? expression.reference;
            if (name.includes(".") && isOutsideQuotedDotted(name, ctx)) {
              ctx.refs.push(expression.reference);
              ctx.structured?.push(structuredRefOf(expression));
            }
            return;
          }
          if (idSrc.parts.length === 2) {
            const alias = idSrc.parts[0];
            if (alias !== undefined && !ctx.counts.has(alias)) {
              ctx.refs.push(expression.reference);
              ctx.structured?.push(structuredRefOf(expression));
            }
          }
          return;
        }
        const dot = expression.reference.indexOf(".");
        if (dot !== -1 && !expression.reference.includes(".", dot + 1)) {
          const alias = expression.reference.slice(0, dot);
          if (!ctx.counts.has(alias)) {
            ctx.refs.push(expression.reference);
            ctx.structured?.push(structuredRefOf(expression));
          }
        }
        return;
      }
      if (expression.kind === "subquery" || expression.kind === "exists") {
        collectOutsideReferencesWithContext(expression.block, ctx);
        return;
      }
      forEachChildExpression(expression, ctx.visitExpr);
    },
  };
  return ctx;
}

function visitSourceOutsideRefs(source: TableSource, ctx: OutsideRefContext): void {
  if (source.derived !== undefined) {
    collectOutsideReferencesWithContext(source.derived, ctx);
  }
  if (source.union !== undefined) {
    for (const member of source.union.blocks) {
      collectOutsideReferencesWithContext(member, ctx);
    }
  }
  if (source.windowed !== undefined) {
    collectOutsideReferencesWithContext(source.windowed.block, ctx);
  }
  if (source.recursive !== undefined) {
    collectOutsideReferencesWithContext(source.recursive.base, ctx);
    collectOutsideReferencesWithContext(source.recursive.step, ctx);
  }
  if (source.cte !== undefined) {
    // Every reference to the CTE names the same query, which no rewrite changes.
    for (const ref of outsideReferencesOf(source.cte)) {
      if (ctx.counts.has(outerSourceOf(ref))) continue;
      ctx.refs.push(ref.reference);
      ctx.structured?.push(ref);
    }
  }
}

const sharedCteOutsideRefs = new WeakMap<SharedCte, StructuredOuterRef[]>();
function outsideReferencesOf(cte: SharedCte): readonly StructuredOuterRef[] {
  let found = sharedCteOutsideRefs.get(cte);
  if (found === undefined) {
    found = [];
    collectOutsideReferences(cte.body, new Set(), [], found);
    sharedCteOutsideRefs.set(cte, found);
  }
  return found;
}
const outerSourceOf = (ref: StructuredOuterRef): string =>
  ref.source?.parts[0] ?? ref.reference.split(".")[0] ?? "";

/** A CTE that is computed once for the statement cannot have other rows for each outer row. */
function refuseSharedCtesOver(block: CompiledQuery, outer: ReadonlySet<string>): void {
  for (const { cte } of [block.base, ...block.joins])
    if (cte !== undefined && outsideReferencesOf(cte).some((ref) => outer.has(outerSourceOf(ref))))
      throw cte.large === true
        ? new TypeError(LARGE_CTE_OF_OUTER_ROW)
        : cte.ofGroups === true
          ? new TypeError(
              "Grouping sets over rows of a volatile function that read an outer row are not supported",
            )
          : new TypeError(
              "A CTE with a volatile function that reads an outer row is not supported",
            );
  forEachNestedBlock(block, (nested) => {
    refuseSharedCtesOver(nested, outer);
  });
}

function collectOutsideReferencesWithContext(block: CompiledQuery, ctx: OutsideRefContext): void {
  const { counts, sourceStack, visitExpr } = ctx;
  const savedSources = sourceStack.length;
  // Visit FROM/JOIN sources with outer scope (or prior lateral sources for LATERAL joins).
  visitSourceOutsideRefs(block.base, ctx);
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    if (join.lateral === true) {
      pushAliasCount(counts, block.base.alias);
      sourceStack.push(block.base);
      for (let j = 0; j < i; j++) {
        const prior = block.joins[j];
        if (prior === undefined) continue;
        pushAliasCount(counts, prior.alias);
        sourceStack.push(prior);
      }
      visitSourceOutsideRefs(join, ctx);
      for (let j = 0; j < i; j++) {
        const prior = block.joins[j];
        if (prior !== undefined) popAliasCount(counts, prior.alias);
      }
      popAliasCount(counts, block.base.alias);
      sourceStack.length = savedSources;
    } else {
      visitSourceOutsideRefs(join, ctx);
    }
  }
  // Visit JOIN ON clauses with their step-visible subset of block sources.
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    const stepAliases = visibleAliasesAtJoinStep(block, i);
    for (const alias of stepAliases) pushAliasCount(counts, alias);
    if (stepAliases.has(block.base.alias)) sourceStack.push(block.base);
    for (let j = 0; j < block.joins.length; j++) {
      const s = block.joins[j];
      if (s !== undefined && stepAliases.has(s.alias)) sourceStack.push(s);
    }
    visitExpr(join.left);
    visitExpr(join.right);
    if (join.on !== undefined) visitExpr(join.on);
    for (const alias of stepAliases) popAliasCount(counts, alias);
    sourceStack.length = savedSources;
  }
  // Visit predicates with restricted scoped aliases before pushing the full block scope.
  for (let i = 0; i < block.predicates.length; i++) {
    const predicate = block.predicates[i];
    if (predicate === undefined) continue;
    const predAliases = scopedAliasesSet(predicate);
    if (predAliases === undefined) continue;
    for (const alias of predAliases) pushAliasCount(counts, alias);
    if (predAliases.has(block.base.alias)) sourceStack.push(block.base);
    for (let j = 0; j < block.joins.length; j++) {
      const s = block.joins[j];
      if (s !== undefined && predAliases.has(s.alias)) sourceStack.push(s);
    }
    visitExpr(predicate.left);
    visitExpr(predicate.right);
    for (const alias of predAliases) popAliasCount(counts, alias);
    sourceStack.length = savedSources;
  }
  // Push full block scope once for SELECT, unscoped WHERE, HAVING, GROUP BY, and ORDER BY.
  pushAliasCount(counts, block.base.alias);
  sourceStack.push(block.base);
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    pushAliasCount(counts, join.alias);
    sourceStack.push(join);
  }
  const select = block.select;
  for (let i = 0; i < select.length; i++) {
    const item = select[i];
    if (item !== undefined) visitExpr(item.expression);
  }
  const predicates = block.predicates;
  for (let i = 0; i < predicates.length; i++) {
    const predicate = predicates[i];
    if (predicate === undefined || scopedAliasesSet(predicate) !== undefined) continue;
    visitExpr(predicate.left);
    visitExpr(predicate.right);
  }
  const having = block.having;
  for (let i = 0; i < having.length; i++) {
    const predicate = having[i];
    if (predicate === undefined) continue;
    visitExpr(predicate.left);
    visitExpr(predicate.right);
  }
  const groupBy = block.groupBy;
  for (let i = 0; i < groupBy.length; i++) {
    const group = groupBy[i];
    if (group !== undefined) visitExpr(group);
  }
  const orderBy = block.orderBy;
  for (let i = 0; i < orderBy.length; i++) {
    const order = orderBy[i];
    if (order === undefined) continue;
    const expr = order.expression;
    if (isResolvedOrderTarget(expr)) continue;
    if (
      expr.kind === "column" &&
      (identifierSource(expr)?.parts.length === 1 ||
        (identifierSource(expr) === undefined && !expr.reference.includes("."))) &&
      select.some((item) => item.alias === expr.reference)
    ) {
      continue;
    }
    visitExpr(expr);
  }
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join !== undefined) popAliasCount(counts, join.alias);
  }
  popAliasCount(counts, block.base.alias);
  sourceStack.length = savedSources;
}
/* eslint-enable @typescript-eslint/prefer-for-of */

/** Collects qualified references in one expression whose alias no available scope defines. */
export function collectExpressionOutsideReferences(
  expression: Expression,
  scope: ReadonlySet<string>,
  refs: string[],
  structured?: StructuredOuterRef[],
  getLocalCols?: LocalColsProvider,
): void {
  const ctx = createOutsideRefContext(scope, refs, structured, getLocalCols);
  ctx.visitExpr(expression);
}

/** Collects qualified column references whose alias no enclosing scope inside `block` defines. */
export function collectOutsideReferences(
  block: CompiledQuery,
  outer: ReadonlySet<string>,
  refs: string[],
  structured?: StructuredOuterRef[],
  getOuterCols?: LocalColsProvider,
): void {
  const ctx = createOutsideRefContext(outer, refs, structured, getOuterCols);
  collectOutsideReferencesWithContext(block, ctx);
}

/** The keys of the outer columns `block` reads through any column expression but the `ignored`. */
export function outsideReferenceKeys(
  block: CompiledQuery,
  ignored: ReadonlySet<Expression>,
): ReadonlySet<string> {
  const found: StructuredOuterRef[] = [];
  const ctx = createOutsideRefContext(new Set(), [], found, undefined, ignored);
  collectOutsideReferencesWithContext(block, ctx);
  return new Set(found.map((ref) => ref.key));
}

/** Returns every available outer reference used by a correlated block, preserving identifier structure. */
function probeOuterReferencesStructured(
  block: CompiledQuery,
  additional: readonly StructuredOuterRef[],
  scope: ReadonlySet<string>,
  label: string,
): StructuredOuterRef[] {
  const joinRefsOuter = (join: JoinPlan, index: number): boolean => {
    const stepAliases = visibleAliasesAtJoinStep(block, index);
    const refs: string[] = [];
    collectExpressionOutsideReferences(join.left, stepAliases, refs);
    collectExpressionOutsideReferences(join.right, stepAliases, refs);
    if (join.on !== undefined) {
      collectExpressionOutsideReferences(join.on, stepAliases, refs);
    }
    return refs.some((reference) => scope.has(reference.split(".")[0] ?? ""));
  };
  if (
    block.joins.some(
      (join, index) => (join.kind === "left" || join.full === true) && joinRefsOuter(join, index),
    )
  ) {
    throw new TypeError(
      "Correlated outer references in LEFT or FULL JOIN ON of a subquery are not supported",
    );
  }
  const nestedFromRefs: string[] = [];
  for (const source of [block.base, ...block.joins]) {
    if (source.derived !== undefined) {
      collectOutsideReferences(source.derived, new Set(), nestedFromRefs);
    }
    source.union?.blocks.forEach((member) =>
      collectOutsideReferences(member, new Set(), nestedFromRefs),
    );
    if (source.windowed !== undefined) {
      collectOutsideReferences(source.windowed.block, new Set(), nestedFromRefs);
    }
    if (source.recursive !== undefined) {
      collectOutsideReferences(source.recursive.base, new Set(), nestedFromRefs);
      collectOutsideReferences(source.recursive.step, new Set(), nestedFromRefs);
    }
  }
  if (nestedFromRefs.some((reference) => scope.has(reference.split(".")[0] ?? ""))) {
    throw new TypeError(
      `Correlated references inside a derived FROM source of ${label} are not supported`,
    );
  }
  const outside: string[] = [];
  const outsideRefs: StructuredOuterRef[] = [];
  collectOutsideReferences(block, new Set(), outside, outsideRefs);
  const byKey = new Map<string, StructuredOuterRef>();
  for (const ref of [...outsideRefs, ...additional]) {
    if (!byKey.has(ref.key)) byKey.set(ref.key, ref);
  }
  const references = [...byKey.values()];
  if (references.length === 0) {
    throw new TypeError(`Correlated ${label} subquery has no usable outer reference`);
  }
  for (const ref of references) {
    if (ref.source?.parts.length === 1) continue;
    const parts = ref.source?.parts ?? referenceParts(ref);
    const alias = parts.length === 2 ? parts[0] : undefined;
    if (alias === undefined || !scope.has(alias)) {
      throw new TypeError(
        `Correlated ${label} references an unavailable outer source: ${ref.reference}`,
      );
    }
  }
  return references;
}

function extractCorrelation(
  inner: CompiledQuery,
  outerScope: ReadonlySet<string>,
  label: string,
  comparisons = false,
): CorrelationKey[] {
  const keys = takeCorrelationPredicates(inner, outerScope, comparisons);
  const leftover: string[] = [];
  collectOutsideReferences(inner, new Set(), leftover);
  if (leftover.length > 0) {
    const supported = comparisons ? "comparison" : "equality";
    throw new TypeError(
      `Correlated ${label} subqueries support only ${supported} conditions between one inner and one outer qualified column (unsupported reference: ${leftover[0] ?? ""})`,
    );
  }
  if (keys.length === 0) {
    throw new TypeError(`Correlated ${label} subquery has no usable correlation condition`);
  }
  return keys;
}

/** Removes the simple inner/outer comparisons that can become probe-join conditions. */
function takeCorrelationPredicates(
  inner: CompiledQuery,
  outerScope: ReadonlySet<string>,
  comparisons: boolean,
): CorrelationKey[] {
  const allSources = [inner.base, ...inner.joins];
  const innerScope = new Set([inner.base.alias, ...inner.joins.map((join) => join.alias)]);
  const getInnerCols = memoizedCols(() => knownSourcesColumns(allSources));
  const keys: CorrelationKey[] = [];
  const kept: Predicate[] = [];
  for (const predicate of inner.predicates) {
    const predAliases = scopedAliasesSet(predicate);
    const predScope = predAliases ?? innerScope;
    const getPredCols =
      predAliases === undefined
        ? getInnerCols
        : memoizedCols(() =>
            knownSourcesColumns(allSources.filter((source) => predAliases.has(source.alias))),
          );
    const key = correlationComparison(predicate, predScope, outerScope, comparisons, getPredCols);
    if (key === undefined) kept.push(predicate);
    else keys.push(key);
  }
  inner.predicates = kept;
  return keys;
}

/** Whether the fast correlation-key path can consume every outside reference in this block. */
function canExtractCorrelation(
  inner: CompiledQuery,
  outerScope: ReadonlySet<string>,
  label: string,
  comparisons: boolean,
): boolean {
  try {
    extractCorrelation(clonePlanTree(inner), outerScope, label, comparisons);
    return true;
  } catch (error) {
    if (error instanceof TypeError) return false;
    throw error;
  }
}

function correlationComparison(
  predicate: Predicate,
  innerScope: ReadonlySet<string>,
  outerScope: ReadonlySet<string>,
  comparisons: boolean,
  getInnerCols?: LocalColsProvider,
): CorrelationKey | undefined {
  const { left, right } = predicate;
  if (comparisons && predicate.operator === "IS NOT DISTINCT FROM") {
    const key = correlationComparison(
      { left, operator: "=", right },
      innerScope,
      outerScope,
      comparisons,
      getInnerCols,
    );
    return key && { ...key, operator: predicate.operator };
  }
  if (
    predicate.operator !== "=" &&
    (!comparisons || !comparisonOperators.has(predicate.operator))
  ) {
    return undefined;
  }
  const operator = predicate.operator as ComparisonOperator;
  const sideOf = (expr: Extract<Expression, { kind: "column" }>): "inner" | "outer" | undefined => {
    const idSrc = identifierSource(expr);
    if (idSrc !== undefined) {
      if (idSrc.parts.length === 1) {
        if (rowFieldSource(expr) !== undefined) return "inner";
        const name = idSrc.parts[0] ?? expr.reference;
        if (name.includes(".") && getInnerCols !== undefined) {
          const { cols, allKnown } = getInnerCols();
          if (allKnown && !cols.has(name)) return "outer";
        }
        return "inner";
      }
      if (idSrc.parts.length !== 2) return undefined;
      const alias = idSrc.parts[0] ?? "";
      if (innerScope.has(alias)) return "inner";
      if (outerScope.has(alias)) return "outer";
      return undefined;
    }
    const parts = referenceParts(expr);
    // An unqualified reference resolves inside the subquery, as it always has.
    if (parts.length !== 2) return "inner";
    const alias = parts[0] ?? "";
    if (innerScope.has(alias)) return "inner";
    if (outerScope.has(alias)) return "outer";
    return undefined;
  };
  // An outer expression that is a key moves out of its subquery and is computed once for every
  // outer row, also where the subquery is not reached (`CASE WHEN k <> 0 THEN (SELECT ... = 10 /
  // k) END`) or finds no inner row. So a key must not be able to fail. The text of an outer value,
  // which correlated-sources.ts compares where equal values are spelled in two ways, cannot.
  const cannotFail = (expr: Expression): boolean =>
    isFallibleFreeExpression(expr) ||
    (expr.kind === "call" &&
      expr.name === "CAST" &&
      expr.arguments[1]?.kind === "literal" &&
      expr.arguments[1].value === "string" &&
      expr.arguments[0] !== undefined &&
      isFallibleFreeExpression(expr.arguments[0]));
  const isOuterKey = (expr: Expression): boolean => {
    if (!cannotFail(expr)) return false;
    let sawOuter = false;
    const visit = (node: Expression): boolean => {
      if (node.kind === "column") {
        if (sideOf(node) === "outer") {
          sawOuter = true;
          return true;
        }
        return false;
      }
      return childExpressions(node).every(visit);
    };
    return visit(expr) && sawOuter;
  };
  if (left.kind === "column" && right.kind === "column") {
    const leftSide = sideOf(left);
    const rightSide = sideOf(right);
    if (leftSide === "inner" && rightSide === "outer")
      return { inner: left, outer: right, operator };
    if (leftSide === "outer" && rightSide === "inner") {
      return { inner: right, outer: left, operator: reverseComparison(operator) };
    }
    return undefined;
  }
  // An expression over the outer row alone that cannot fail (e.g. the CASE that gives an empty
  // group its count, from a LATERAL before this one) is a key as a column is.
  if (comparisons && operator === "=") {
    if (left.kind === "column" && sideOf(left) === "inner" && isOuterKey(right)) {
      return { inner: left, outer: right, operator };
    }
    if (right.kind === "column" && sideOf(right) === "inner" && isOuterKey(left)) {
      return { inner: right, outer: left, operator };
    }
  }
  return undefined;
}

function reverseComparison<Operator extends CorrelationOperator>(
  operator: Operator,
): Operator | ComparisonOperator {
  switch (operator) {
    case ">":
      return "<";
    case ">=":
      return "<=";
    case "<":
      return ">";
    case "<=":
      return ">=";
    default:
      return operator;
  }
}

/**
 * `col IN (SELECT value …)` with no correlation is an inner join to the subquery's distinct
 * values: the row survives exactly when a non-null equal value exists, which is what the
 * membership test answers as a WHERE conjunct (a NULL probe and an empty subquery both reject
 * the row either way). The subquery block is kept whole as a derived source — its own grouping,
 * ordering, and limit stay in force — and only its one output is grouped for the join. A
 * constant on the probe column then reaches the subquery's own scan through join-key mirroring
 * and pushdown, instead of the subquery materializing every value before the first row is
 * tested.
 */
function rewriteUncorrelatedIn(
  block: CompiledQuery,
  predicate: Predicate,
  inner: CompiledQuery,
  nextAlias: NextAlias,
): "consumed" | undefined {
  const distinct = isDistinctSet(inner) && !isFloatSpelling(columnSpelling(block, predicate.left));
  nameSetColumns(inner);
  const item = inner.select[0];
  if (
    predicate.left.kind !== "column" ||
    inner.select.length !== 1 ||
    item === undefined ||
    item.expression.kind === "wildcard" ||
    item.alias.includes(".")
  ) {
    return undefined;
  }
  const valuesAlias = nextAlias();
  const alias = nextAlias();
  const value: Expression = { kind: "column", reference: `${valuesAlias}.${item.alias}` };
  const derived: CompiledQuery = {
    sql: "(in subquery values)",
    base: { table: valuesAlias, alias: valuesAlias, derived: inner },
    joins: [],
    select: [{ expression: value, alias: correlationValueAlias() }],
    predicates: [],
    groupBy: distinct ? [] : [clonePlanTree(value)],
    having: [],
    orderBy: [],
  };
  block.joins.push({
    table: alias,
    alias,
    derived,
    kind: "inner",
    left: clonePlanTree(predicate.left),
    right: { kind: "column", reference: `${alias}.${correlationValueAlias()}` },
  });
  return "consumed";
}

/** Whether `spelling` is that of a float. */
export const isFloatSpelling = (spelling: Spelling | undefined): boolean =>
  typeof spelling === "object" &&
  spelling.target.kind === "literal" &&
  spelling.target.value === "number";

/** Whether `block` is all of a set operation that removes duplicates. */
const isDistinctSet = ({ base, joins, select }: CompiledQuery): boolean =>
  joins.length === 0 &&
  select[0]?.expression.kind === "wildcard" &&
  base.union?.ops.at(-1)?.endsWith("all") === false;

/**
 * Unwraps projection-only derived wrappers around an EXISTS body (such as the parser's hidden
 * ORDER BY wrapper for `EXISTS (SELECT 1 FROM u WHERE k=t.id ORDER BY x LIMIT 1)`) so correlation
 * extraction sees the underlying WHERE predicates while preserving any LIMIT 0.
 */
function unwrapExistsBlock(inner: CompiledQuery): CompiledQuery {
  let rows = inner;
  let zeroLimit = rows.limit === 0;
  for (;;) {
    const derived = rows.base.derived;
    if (
      derived === undefined ||
      rows.joins.length > 0 ||
      rows.predicates.length > 0 ||
      rows.groupBy.length > 0 ||
      rows.having.length > 0 ||
      rows.orderBy.length > 0 ||
      rows.select.some((item) => hasAggregate(item.expression)) ||
      rows.limitParameter !== undefined ||
      rows.offsetParameter !== undefined ||
      (rows.offset !== undefined && rows.offset > 0)
    ) {
      break;
    }
    if (rows.limit === 0) zeroLimit = true;
    rows = derived;
  }
  if (zeroLimit && rows.limit !== 0) {
    return { ...clonePlanTree(rows), limit: 0 };
  }
  return rows;
}

/**
 * EXISTS over an aggregate without GROUP BY or HAVING: the subquery yields one row whatever it
 * reads, so LIMIT 0 / positive OFFSET empties it (FALSE without evaluating the body). Otherwise,
 * evaluate the aggregate per surviving outer probe so runtime errors in WHERE,
 * JOINs, aggregate arguments (e.g. `sum(10/(x-x))`), and select expressions (e.g. `count(*)+1/0`)
 * fire just as in PostgreSQL instead of being suppressed by a constant TRUE shortcut.
 */
function decorrelateAggregateExists(
  block: CompiledQuery,
  inner: CompiledQuery,
  negated: boolean,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
  nestedExpression = false,
): Expression | undefined {
  if (inner.groupBy.length > 0 || inner.having.length > 0) return undefined;
  if (!inner.select.some((item) => hasAggregate(item.expression))) return undefined;
  if (
    inner.limitParameter !== undefined ||
    inner.offsetParameter !== undefined ||
    (inner.offset !== undefined && inner.offset > 0)
  ) {
    throw new TypeError(
      "Correlated EXISTS subqueries cannot use OFFSET or parameterized LIMIT/OFFSET",
    );
  }
  if (inner.limit === 0) {
    return { kind: "literal", value: negated };
  }
  if (nestedExpression) {
    throw new TypeError(
      "Correlated aggregate EXISTS subqueries are supported only as top-level WHERE conditions",
    );
  }
  if (inner.orderBy.length > 0 || inner.select.some((item) => isMinted(item.alias))) {
    throw new TypeError("Correlated aggregate EXISTS subqueries cannot use ORDER BY");
  }
  const item = inner.select[0];
  if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
    throw new TypeError(
      "Correlated aggregate EXISTS subqueries are supported only with a single select expression",
    );
  }
  const single = clonePlanTree(inner);
  single.select = [clonePlanTree(item)];
  single.orderBy = [];
  delete single.limit;
  delete single.offset;
  delete single.limitParameter;
  delete single.offsetParameter;
  delete single.limitWithTies;
  const evaluated = decorrelateGeneralScalar(block, single, scope, nextAlias, true, true);
  const existsExpr: Expression = {
    kind: "case",
    branches: [
      {
        when: {
          kind: "condition",
          operator: "IS NULL",
          left: evaluated,
          right: { kind: "literal", value: null },
        },
        then: { kind: "literal", value: true },
      },
    ],
    otherwise: { kind: "literal", value: true },
  };
  return negated ? { kind: "not", operand: existsExpr } : existsExpr;
}

function rejectGroupedInner(inner: CompiledQuery, label: string): void {
  if (inner.groupBy.length > 0 || inner.having.length > 0) {
    throw new TypeError(`Correlated ${label} subqueries cannot use GROUP BY or HAVING`);
  }
}

function rejectCorrelatedLimitOffset(
  inner: CompiledQuery,
  label: "EXISTS" | "IN" | "ANY/ALL",
): void {
  if (label === "EXISTS") {
    if (
      inner.limitParameter !== undefined ||
      inner.offsetParameter !== undefined ||
      (inner.offset !== undefined && inner.offset > 0)
    ) {
      throw new TypeError(
        "Correlated EXISTS subqueries cannot use OFFSET or parameterized LIMIT/OFFSET",
      );
    }
    return;
  }
  if (
    inner.limit !== undefined ||
    inner.limitParameter !== undefined ||
    inner.offsetParameter !== undefined ||
    (inner.offset !== undefined && inner.offset > 0)
  ) {
    throw new TypeError(`Correlated ${label} subqueries cannot use LIMIT or OFFSET`);
  }
}

function assertNoCorrelation(
  block: CompiledQuery,
  deferred: WeakSet<CompiledQuery>,
  deferScopedJoinOn = false,
  deferGroupedSelect = false,
): void {
  const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
  const checkSub = (expression: Expression, inSelect: boolean): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (deferred.has(expression.block)) return;
      if (
        (deferScopedJoinOn && blockNeedsCatalogDeferral(expression.block)) ||
        (inSelect && deferGroupedSelect)
      ) {
        return;
      }
      const refs: string[] = [];
      collectOutsideReferences(expression.block, new Set(), refs);
      if (refs.length > 0) {
        throw new TypeError(
          `Correlated subqueries are supported only as top-level WHERE conditions (reference: ${refs[0] ?? ""})`,
        );
      }
      return;
    }
    forEachChildExpression(expression, inSelect ? visitSelect : visitOther);
  };
  const visitSelect = (expression: Expression): void => checkSub(expression, true);
  const visitOther = (expression: Expression): void => checkSub(expression, false);
  for (const item of block.select) visitSelect(item.expression);
  for (const predicate of block.predicates) {
    visitOther(predicate.left);
    visitOther(predicate.right);
  }
  for (const predicate of block.having) {
    visitOther(predicate.left);
    visitOther(predicate.right);
  }
  for (const group of block.groupBy) visitOther(group);
  for (const order of block.orderBy) visitOther(order.expression);
  let commaWindowStart = -1;
  for (let i = 0; i < block.joins.length; i++) {
    const join = block.joins[i];
    if (join === undefined) continue;
    if (isCommaJoinBoundary(join)) commaWindowStart = i;
    visitOther(join.left);
    visitOther(join.right);
    if (join.on === undefined) continue;
    if (
      deferScopedJoinOn &&
      join.kind === "inner" &&
      (i < block.joins.length - 1 || i < excludedBaseJoins || commaWindowStart >= 0) &&
      !block.joins.slice(i + 1).some((later) => later.full === true)
    ) {
      continue;
    }
    visitOther(join.on);
  }
}

// --- Predicate pushdown into derived sources ----------------------------------------------------

function pushPredicatesIntoDerived(block: CompiledQuery, resolvedNames = true): void {
  // A left join's null-extended rows must still meet the outer WHERE, and a FULL OUTER JOIN
  // null-extends BOTH sides, so nothing before or at the last FULL OUTER JOIN may accept pushed
  // predicates. Only base (when there is no FULL join) and inner joins strictly after `lastFull`
  // qualify.
  const lastFull = block.joins.reduce(
    (last, join, index) => (join.full === true ? index : last),
    -1,
  );
  const sources: TableSource[] = [
    ...(lastFull === -1 ? [block.base] : []),
    ...block.joins.filter((join, index) => join.kind === "inner" && index > lastFull),
  ];
  const singleSource = block.joins.length === 0;
  const remaining: Predicate[] = [];
  const pushMemo = createConstEvalMemo();
  let priorConstantError = false;
  let priorConstantFalse = false;
  for (const predicate of block.predicates) {
    const isConstError =
      hasConstantErrorCandidate(predicate.left, pushMemo) ||
      hasConstantErrorCandidate(predicate.right, pushMemo);
    const isConstFalse = isConstantFalsePredicate(predicate, pushMemo);
    // Inside the derived block a name of the subquery that is not resolved yet would read that
    // block's own sources: `FROM (SELECT k AS a FROM p) t WHERE EXISTS (… WHERE q.id = a)`.
    const waits =
      !resolvedNames &&
      (subqueryNeedsResolvedNames(predicate.left) || subqueryNeedsResolvedNames(predicate.right));
    const target = waits ? undefined : pushdownTarget(predicate, sources, singleSource);
    if (
      target === undefined ||
      priorConstantFalse ||
      (isConstFalse && block.joins.length > 0) ||
      (priorConstantError && syntheticProbeBlockKind(target.derived) === "correlation-probes")
    ) {
      remaining.push(predicate);
      if (isConstError) priorConstantError = true;
      if (isConstFalse) priorConstantFalse = true;
      continue;
    }
    target.derived.predicates.push(target.rewritten);
    target.derived.predicates = sortPredicatesByEvalCost(target.derived.predicates);
    // The derived block was optimized before this predicate arrived; let it travel on to a
    // nested derived source when one exposes the column it names.
    pushPredicatesIntoDerived(target.derived, resolvedNames);
  }
  block.predicates = remaining;
}

function subqueryNeedsResolvedNames(expression: Expression): boolean {
  return expression.kind === "subquery" || expression.kind === "exists"
    ? needsResolvedNames(expression.block)
    : someChildExpression(expression, subqueryNeedsResolvedNames);
}

function expressionHasWindow(expression: Expression): boolean {
  if (expression.kind === "window") return true;
  return someChildExpression(expression, expressionHasWindow);
}

function pushdownTarget(
  predicate: Predicate,
  sources: readonly TableSource[],
  singleSource: boolean,
): { derived: CompiledQuery; rewritten: Predicate } | undefined {
  // Never push predicates containing volatile or sequence calls (they would evaluate per inner
  // row or before outer filters/joins rather than once per surviving derived output row).
  if (
    expressionHasVolatileOrSequenceCall(predicate.left) ||
    expressionHasVolatileOrSequenceCall(predicate.right)
  ) {
    return undefined;
  }
  for (const source of sources) {
    const derived = source.derived;
    // A filter pushed below LIMIT or OFFSET — literal or placeholder — would change which rows
    // the window keeps, so a paged block only ever receives the predicate above it. Never push
    // post-probe-join predicates back into `(correlated scalar input rows)`, which would evaluate
    // them on unmatched inner rows before the correlation join filters them out.
    const derivedKind = syntheticProbeBlockKind(derived);
    if (
      derived === undefined ||
      blockHasRowWindow(derived) ||
      derivedKind === "correlated-scalar-input-rows" ||
      derivedKind === "correlation-probes-filtered" ||
      derivedKind === "correlation-probe-filter"
    )
      continue;
    // Never push into a block with window functions: filtering input rows changes partitions and
    // window frames.
    if (
      derived.base.windowed !== undefined ||
      derived.joins.some((join) => join.windowed !== undefined) ||
      derived.select.some((item) => expressionHasWindow(item.expression)) ||
      derived.orderBy.some((item) => expressionHasWindow(item.expression))
    ) {
      continue;
    }
    // An ungrouped aggregate / HAVING block always emits 0 or 1 summary row; filtering its input
    // rows before aggregation changes the aggregate value rather than filtering the summary row.
    if (
      derived.groupBy.length === 0 &&
      (derived.having.length > 0 ||
        derived.select.some((item) => containsAggregateOrWindow(item.expression)) ||
        derived.orderBy.some((item) => containsAggregateOrWindow(item.expression)))
    ) {
      continue;
    }
    const left = rewriteForInner(predicate.left, source, derived, singleSource);
    if (left === undefined) continue;
    const right = rewriteForInner(predicate.right, source, derived, singleSource);
    if (right === undefined) continue;
    return {
      derived,
      rewritten: { left, operator: predicate.operator, right },
    };
  }
  return undefined;
}

/**
 * Rewrites an outer predicate side into the derived block's own scope, or returns undefined when
 * the side cannot be proven to reference only this source's pushable outputs. A column maps to
 * the inner select expression it names; for a grouped inner block only group-key outputs are
 * pushable, because filtering other outputs before aggregation changes group contents.
 */
function rewriteForInner(
  expression: Expression,
  source: TableSource,
  derived: CompiledQuery,
  singleSource: boolean,
): Expression | undefined {
  if (expressionHasVolatileOrSequenceCall(expression)) return undefined;
  if (expression.kind === "literal") return expression;
  if (expression.kind === "subquery") {
    return blockNeedsCatalogDeferral(expression.block) || blockReferencesOutside(expression.block)
      ? undefined
      : expression;
  }
  if (expression.kind === "wildcard" || expression.kind === "window") return undefined;
  if (expression.kind === "column") {
    const parts = referenceParts(expression);
    if (parts.length > 2) return undefined;
    if (parts.length === 2 && parts[0] !== source.alias) return undefined;
    if (parts.length === 1 && !singleSource) return undefined;
    const name = parts.length === 2 ? parts[1] : parts[0];
    const matches = derived.select.filter(
      (entry, index) => (source.columnAliases?.[index] ?? entry.alias) === name,
    );
    const item = matches.length === 1 ? matches[0] : undefined;
    if (item === undefined || item.expression.kind === "wildcard") return undefined;
    if (containsAggregateOrWindow(item.expression)) return undefined;
    // Substituting a volatile/sequence select item into WHERE would evaluate it twice (once in
    // WHERE and once in SELECT) and advance sequences or produce inconsistent values.
    if (expressionHasVolatileOrSequenceCall(item.expression)) return undefined;
    if (derived.groupBy.length > 0) {
      const signature = encodeQueryIdentity(item.expression);
      if (!derived.groupBy.some((group) => encodeQueryIdentity(group) === signature)) {
        return undefined;
      }
    }
    return columnValue(item.expression);
  }
  if (expression.kind === "binary") {
    const left = rewriteForInner(expression.left, source, derived, singleSource);
    if (left === undefined) return undefined;
    const right = rewriteForInner(expression.right, source, derived, singleSource);
    if (right === undefined) return undefined;
    return { ...expression, left, right };
  }
  if (expression.kind === "call") {
    if (containsAggregateOrWindow(expression)) return undefined;
    const rewrittenArguments: Expression[] = [];
    for (const argument of expression.arguments) {
      const rewritten = rewriteForInner(argument, source, derived, singleSource);
      if (rewritten === undefined) return undefined;
      rewrittenArguments.push(rewritten);
    }
    const rewritten = { ...expression, arguments: rewrittenArguments };
    copyJsonCall(expression, rewritten);
    return rewritten;
  }
  if (expression.kind === "list") {
    const rewrittenItems: Expression[] = [];
    for (const item of expression.items) {
      const rewritten = rewriteForInner(item, source, derived, singleSource);
      if (rewritten === undefined) return undefined;
      rewrittenItems.push(rewritten);
    }
    const rewritten: Expression = { ...expression, items: rewrittenItems };
    copyJsonCall(expression, rewritten);
    return rewritten;
  }
  if (expression.kind === "condition" || expression.kind === "logical") {
    const left = rewriteForInner(expression.left, source, derived, singleSource);
    if (left === undefined) return undefined;
    const right = rewriteForInner(expression.right, source, derived, singleSource);
    if (right === undefined) return undefined;
    return { ...expression, left, right };
  }
  if (expression.kind === "not") {
    const operand = rewriteForInner(expression.operand, source, derived, singleSource);
    return operand === undefined ? undefined : { ...expression, operand };
  }
  if (expression.kind === "case") {
    const branches: Array<{ when: Expression; then: Expression }> = [];
    for (const branch of expression.branches) {
      const when = rewriteForInner(branch.when, source, derived, singleSource);
      const then = rewriteForInner(branch.then, source, derived, singleSource);
      if (when === undefined || then === undefined) return undefined;
      branches.push({ when, then });
    }
    let otherwise: Expression | undefined;
    if (expression.otherwise !== undefined) {
      otherwise = rewriteForInner(expression.otherwise, source, derived, singleSource);
      if (otherwise === undefined) return undefined;
    }
    const rewritten: Expression = {
      ...expression,
      branches,
      ...(otherwise === undefined ? {} : { otherwise }),
    };
    copyJsonCall(expression, rewritten);
    return rewritten;
  }
  // A full-text document is defined against its own scan source; never push it inward.
  if (expression.kind === "fts") return undefined;
  // An EXISTS block (the only remaining kind) is self-contained unless it still carries a
  // deferred or correlated outer reference.
  return expression.kind === "exists" &&
    (blockNeedsCatalogDeferral(expression.block) || blockReferencesOutside(expression.block))
    ? undefined
    : expression;
}

function containsAggregateOrWindow(expression: Expression): boolean {
  if (expression.kind === "window") return true;
  if (expression.kind === "call") {
    if (!scalarFunctionNames.has(expression.name) && !isJsonOperatorCall(expression.name))
      return true;
    return expression.arguments.some(containsAggregateOrWindow);
  }
  if (expression.kind === "binary") {
    return (
      containsAggregateOrWindow(expression.left) || containsAggregateOrWindow(expression.right)
    );
  }
  if (expression.kind === "list") return expression.items.some(containsAggregateOrWindow);
  if (expression.kind === "condition" || expression.kind === "logical") {
    return (
      containsAggregateOrWindow(expression.left) || containsAggregateOrWindow(expression.right)
    );
  }
  if (expression.kind === "not") return containsAggregateOrWindow(expression.operand);
  if (expression.kind === "case") {
    return (
      expression.branches.some(
        (branch) =>
          containsAggregateOrWindow(branch.when) || containsAggregateOrWindow(branch.then),
      ) ||
      (expression.otherwise !== undefined && containsAggregateOrWindow(expression.otherwise))
    );
  }
  return false;
}

// --- Projection pruning into derived sources ----------------------------------------------------

function pruneDerivedProjections(block: CompiledQuery, columnRefsOnly = false): void {
  const sources = [block.base, ...block.joins];
  const singleSource = sources.length === 1;
  if (block.select.some((item) => item.expression.kind === "wildcard")) return;
  // NATURAL JOIN resolves shared column names across participating sources at bind time; pruning
  // unreferenced outputs from any derived source can drop join keys and silently change results.
  if (block.joins.some((join) => join.natural === true)) return;
  for (const source of sources) {
    const derived = source.derived;
    if (derived === undefined) continue;
    // Positional column aliases map 1:1 with derived.select before alias expansion; never shift them.
    if (source.columnAliases !== undefined) continue;
    // Grouped or aggregate-bearing blocks define semantics through their select list (DISTINCT
    // desugars into grouping), so only plain projection/filter blocks prune.
    if (derived.groupBy.length > 0) continue;
    if (derived.select.some((item) => containsAggregateOrWindow(item.expression))) continue;
    if (derived.select.some((item) => item.expression.kind === "wildcard")) continue;
    const referenced = referencedOutputAliases(block, source, singleSource);
    if (referenced === undefined) continue;
    // The block's own ORDER BY resolves against its select aliases (including the hidden
    // "(order N)" items the ORDER-BY-expression desugar adds), so those outputs are
    // load-bearing even when the outer block never reads them.
    const orderReferences = new Set<string>();
    const collectOrderRefs = (expr: Expression): void => {
      if (expr.kind === "column") {
        orderReferences.add(expr.reference);
        const renamed = renamedOrderTargetsOf(expr);
        if (renamed !== undefined) {
          for (const alias of renamed) orderReferences.add(alias);
        }
        return;
      }
      if (expr.kind === "subquery" || expr.kind === "exists") return;
      for (const child of childExpressions(expr)) collectOrderRefs(child);
    };
    for (const order of derived.orderBy) {
      collectOrderRefs(order.expression);
    }
    // An ORDER BY column can name either a select alias or the projected source column
    // itself (`SELECT b AS y ... ORDER BY b`), so both spellings pin the item.
    // Never prune items with volatile or sequence calls (they have observable side effects).
    const kept = derived.select.filter(
      (item) =>
        (columnRefsOnly && item.expression.kind !== "column") ||
        expressionHasVolatileOrSequenceCall(item.expression) ||
        referenced.has(item.alias) ||
        referenced.has(derivedOutputLabel(item.alias)) ||
        orderReferences.has(item.alias) ||
        orderReferences.has(derivedOutputLabel(item.alias)) ||
        (item.expression.kind === "column" && orderReferences.has(item.expression.reference)),
    );
    if (kept.length === derived.select.length) continue;
    const prunedDerived: CompiledQuery = {
      ...derived,
      select: kept.length > 0 ? kept : derived.select.slice(0, 1),
    };
    if (source === block.base) {
      block.base = { ...block.base, derived: prunedDerived };
    } else {
      const joinIndex = block.joins.indexOf(source as JoinPlan);
      if (joinIndex !== -1) {
        const join = block.joins[joinIndex];
        if (join !== undefined) block.joins[joinIndex] = { ...join, derived: prunedDerived };
      }
    }
  }
}

/** Every output alias of one source the outer block references, or undefined when unprovable. */
function referencedOutputAliases(
  block: CompiledQuery,
  source: TableSource,
  singleSource: boolean,
): Set<string> | undefined {
  const referenced = new Set<string>();
  const state = { provable: true };
  const visit = (expression: Expression): void => {
    if (!state.provable) return;
    if (expression.kind === "column") {
      // A deferred whole row is expanded only after a pending wildcard has bound.
      // Its declaration cannot be pruned before that expansion names every field.
      if (namesEntry(expression, source.alias)) {
        state.provable = false;
        return;
      }
      const field = rowFieldSource(expression);
      if (field?.qualifier === source.alias) {
        // Ordinal-indexed view/row wrappers reference derived.select by position, so pruning
        // earlier items would shift ordinals.
        state.provable = false;
        return;
      }
      const parts = referenceParts(expression);
      if (parts.length > 2) {
        state.provable = false;
        return;
      }
      if (parts.length === 2) {
        if (parts[0] === source.alias) referenced.add(parts[1] ?? "");
        return;
      }
      if (singleSource) referenced.add(parts[0] ?? "");
      else state.provable = false;
      return;
    }
    if (expression.kind === "binary" || expression.kind === "condition") {
      visit(expression.left);
      visit(expression.right);
    } else if (expression.kind === "logical") {
      visit(expression.left);
      visit(expression.right);
    } else if (expression.kind === "not") visit(expression.operand);
    else if (expression.kind === "case") {
      for (const branch of expression.branches) {
        visit(branch.when);
        visit(branch.then);
      }
      if (expression.otherwise !== undefined) visit(expression.otherwise);
    } else if (expression.kind === "call") {
      expression.arguments.forEach(visit);
      expression.aggregateOrderBy?.forEach((order) => visit(order.expression));
    } else if (expression.kind === "list") expression.items.forEach(visit);
    else if (expression.kind === "fts") {
      // MATCH(*) references every source column, so pruning is unprovable.
      if (expression.columns === "*") state.provable = false;
      else expression.columns.forEach(visit);
    } else if (expression.kind === "subquery" || expression.kind === "exists") {
      state.provable = false;
    } else if (expression.kind === "window") {
      expression.partitionBy.forEach(visit);
      expression.orderBy.forEach((order) => {
        visit(order.expression);
      });
      if (expression.argument !== undefined) visit(expression.argument);
    }
  };
  for (const item of block.select) visit(item.expression);
  block.groupBy.forEach(visit);
  for (const predicate of [...block.predicates, ...block.having]) {
    visit(predicate.left);
    visit(predicate.right);
  }
  for (const join of block.joins) {
    // A LATERAL source kept for the pass with resolved names reads these outputs too.
    if (join.natural === true || join.lateral === true) return undefined;
    visit(join.left);
    visit(join.right);
    if (join.on !== undefined) visit(join.on);
    if (join.using !== undefined) {
      for (const name of join.using) referenced.add(name);
    }
    if (join.inputHints !== undefined) {
      for (const hint of join.inputHints) {
        visit(hint.left);
        visit(hint.right);
      }
    }
  }
  for (const order of block.orderBy) {
    // An ORDER BY reference may name an output alias of the outer block rather than a source
    // column; treating it as a source reference is conservative (it only keeps more columns),
    // except that unqualified multi-source references stay unprovable.
    visit(order.expression);
  }
  // Lowering still binds these subqueries to the outputs of the source.
  const checked: StructuredOuterRef[] = [];
  for (const discarded of discardedExistsOf(block))
    collectOutsideReferences(discarded, new Set(), [], checked);
  for (const { reference, source: written, field } of checked) {
    const [qualifier, column] = written?.parts ?? reference.split(".");
    if (field?.qualifier === source.alias) return undefined;
    if (column === undefined) referenced.add(qualifier ?? "");
    else if (qualifier === source.alias) referenced.add(column);
  }
  return state.provable ? referenced : undefined;
}

// --- LIMIT combining ----------------------------------------------------------------------------

function combineDerivedLimit(block: CompiledQuery): void {
  const derived = block.base.derived;
  if (
    derived === undefined ||
    block.joins.length > 0 ||
    block.predicates.length > 0 ||
    block.groupBy.length > 0 ||
    block.having.length > 0 ||
    block.orderBy.length > 0 ||
    block.limit === undefined ||
    block.distinctWildcard === true ||
    block.pendingSelectShape?.distinct === true ||
    block.select.some((item) => containsAggregateOrWindow(item.expression)) ||
    // An OFFSET at either level changes which rows survive, so the limits cannot merge; a
    // placeholder limit or offset is unknown until binding, so those blocks keep their own.
    block.offset !== undefined ||
    block.offsetParameter !== undefined ||
    derived.offset !== undefined ||
    derived.offsetParameter !== undefined ||
    derived.limitParameter !== undefined
  ) {
    return;
  }
  derived.limit = Math.min(derived.limit ?? Number.MAX_SAFE_INTEGER, block.limit);
}

/**
 * Re-runs derived-table predicate pushdown, projection pruning, LIMIT combining, and join-key
 * constant propagation after view expansion and wildcard binding have materialized derived
 * sources and explicit select lists. Walks top-down so outer predicates, pruned projections,
 * and limits cascade through nested views and subqueries.
 */
export function optimizeDerivedAfterBinding(block: CompiledQuery, columnRefsOnly = true): void {
  propagateJoinKeyConstants(block);
  pushPredicatesIntoDerived(block);
  pruneDerivedProjections(block, columnRefsOnly);
  combineDerivedLimit(block);
  forEachNestedBlock(block, (nested) => optimizeDerivedAfterBinding(nested, columnRefsOnly));
  const visit = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      optimizeDerivedAfterBinding(expression.block, columnRefsOnly);
      return;
    }
    forEachChildExpression(expression, visit);
  };
  forEachBlockExpression(block, visit);
}
