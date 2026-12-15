import { identifierSource, rememberIdentifierSource } from "./identifier-sources.js";
import {
  copyJsonCall,
  jsonCallSource,
  rememberRewrite,
  rewriteSource,
  rowFieldSource,
} from "./json-call-sources.js";
import {
  invalidNumericTarget,
  needsTypeAnalysis,
  requireTypeAnalysis,
} from "./catalog-ddl-sources.js";
import { encodeQueryIdentity } from "./query-identity.js";
import {
  civilFromDays,
  dateIsoString,
  dateMilliseconds,
  daysFromCivil,
  epochDays,
} from "../date-value.js";
import { integerInput } from "../numeric-input.js";
import {
  NUMERIC_MAX_INTEGER_DIGITS,
  NUMERIC_MIN_SIG_DIGITS,
  PG_EXP_OVERFLOW_LN,
  approxNumericLog10,
  estimateNumericPowerLn,
  isNumericInRange,
  numericExp,
  numericLn,
  numericLog10,
  numericLogBase,
  numericPower,
  numericSqrt,
  pgNumericDisplayScale,
  type NumericMathOutcome,
} from "../numeric-math.js";
import { crossJoinPlan, DUAL_TABLE } from "../plan/model.js";
import {
  blockHasRowWindow,
  blockHasSubqueries,
  childExpressions,
  clonePlanTree,
  clonePlanRoot,
  declaredTypesActive,
  isNoFromSource,
  expressionAliases,
  forEachBlockExpression,
  forEachChildExpression,
  forEachNestedBlock,
  hasAggregate,
  hasLateralColumnAliases,
  isAggregateCall,
  isAnonymousExpressionItem,
  isCommaJoinBoundary,
  isResolvedOrderTarget,
  renamedOrderTargetsOf,
  joinLeftAliasesOf,
  mapChildExpressions,
  isC11NumericCast,
  markSyntheticProbeBlock,
  mergedJoinColumnsOf,
  mergedJoinExprOf,
  mutationBaseExcludedJoinCount,
  orderVisibleOriginalAlias,
  parseQuantified,
  recordDiscardedExists,
  recordedJoinScopesOf,
  rememberDecorrelatedOrigin,
  scalarFunctionNames,
  scopedAliasesOf,
  someChildExpression,
  splitCondition,
  statementDatetimeNames,
  stripC11NumericCasts,
  syntheticProbeBlockKind,
  volatileScalarFunctionNames,
  type ComparisonOperator,
  type CompiledQuery,
  type Expression,
  type JoinPlan,
  type Predicate,
  type PredicateOperator,
  type TableSource,
  transparentProjectionSource,
} from "./query.js";
import { isMinted, mint, NUL } from "./minted-names.js";
import { foldBlockConstants } from "./optimizer-fold.js";

/**
 * Deterministic plan-to-plan rewrites over the shared compiled representation. Every rule
 * preserves result semantics exactly; rules that cannot prove safety leave the plan unchanged.
 * The optimizer runs before subquery resolution, so subquery blocks optimize recursively and
 * predicates containing subqueries stay self-contained when they move.
 */
export function optimizePlan(plan: CompiledQuery, options: OptimizeOptions = {}): CompiledQuery {
  return runOptimizePlan(plan, options, foldBlockConstants);
}

/**
 * Structural plan-to-plan rewrites for the 1.0 native front end (no 0.x constant folding, so
 * 1.0 bundles tree-shake `optimizer-fold.ts` and the 0.x scalar runtime completely).
 */
export function optimizeNativePlan(
  plan: CompiledQuery,
  options: OptimizeOptions = {},
): CompiledQuery {
  return runOptimizePlan(plan, options, undefined);
}

let activeTableColumns: ReadonlyMap<string, readonly string[]> | undefined;

function runOptimizePlan(
  plan: CompiledQuery,
  options: OptimizeOptions,
  foldConstants: ((block: CompiledQuery) => void) | undefined,
): CompiledQuery {
  const optimized = clonePlanRoot(plan);
  const aliases = new Set<string>();
  const invalidCast = collectPlanAliases(optimized, aliases, declaredTypesActive());
  const prevTableColumns = activeTableColumns;
  activeTableColumns = options.tableColumns;
  try {
    optimizeBlock(
      optimized,
      correlationAliasFactory(aliases, options.resolvedNames === true, options.tableColumns),
      !invalidCast,
      foldConstants,
      options.nested !== true,
    );
  } finally {
    activeTableColumns = prevTableColumns;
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
  /** Known table column lists when `resolvedNames` is true, for disambiguating unqualified refs. */
  readonly tableColumns?: ReadonlyMap<string, readonly string[]>;
}

/** The correlation alias generator, carrying whether subquery names are resolved. */
type NextAlias = (() => string) & {
  readonly resolvedNames: boolean;
  readonly tableColumns?: ReadonlyMap<string, readonly string[]> | undefined;
  probeJoinFloor?: number | undefined;
  inConditional?: boolean | undefined;
  extraProbePredicates?: Predicate[] | undefined;
  activeSubqueries?: Set<CompiledQuery> | undefined;
  rewrittenGroupedLeaves?: Expression[] | undefined;
};

/**
 * The bind-time half of the calendar rewrite. Compilation runs before parameters exist, so
 * `DATE_TRUNC('day', col) = ?` reaches execution as a per-row call over the whole scan; once
 * the placeholder is a Date literal the same range rewrite applies. Walks every block the
 * optimizer would have — nested sources and subquery blocks included.
 */
export function rewriteBoundCalendarEqualities(plan: CompiledQuery): void {
  rewriteCalendarEqualities(plan);
  forEachNestedBlock(plan, rewriteBoundCalendarEqualities);
  const visit = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      rewriteBoundCalendarEqualities(expression.block);
      return;
    }
    forEachChildExpression(expression, visit);
  };
  forEachBlockExpression(plan, visit);
}

/**
 * Resolves an unqualified column in a nested block against the nearest enclosing query scope
 * when that name does not exist in the nested block itself. Compilation has no catalog, so this
 * SQL name-resolution step runs later for database-backed plans and returns the original plan
 * unchanged when it finds nothing to qualify.
 */
export function qualifyCorrelatedReferences(
  plan: CompiledQuery,
  tableColumns: ReadonlyMap<string, readonly string[]>,
): CompiledQuery {
  return runJoinScopeAndCorrelation(plan, tableColumns, false);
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
    } else {
      cols = tableColumns.get(source.table);
    }
    cachedOutputColumns.set(source, cols);
    return cols;
  };
  const sourcesScope = (sources: readonly TableSource[]): ScopeInfo => {
    const byColumn = new Map<string, string[]>();
    const byColumnExpr = new Map<string, Expression[]>();
    const byAlias = new Map<string, readonly string[]>();
    let allKnown = true;
    for (const source of sources) {
      const cols = outputColumns(source);
      if (cols === undefined) {
        allKnown = false;
        continue;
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
      const mergedSet = new Set(mergedCols);
      for (const column of cols) {
        const existing = byColumn.get(column) ?? [];
        const existingExprs = byColumnExpr.get(column) ?? [];
        const rightExpr: Expression = {
          kind: "column",
          reference: `${source.alias}.${column}`,
        };
        if (mergedSet.has(column)) {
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
            byColumn.set(column, existing);
            byColumnExpr.set(column, existingExprs);
          }
        } else {
          existing.push(source.alias);
          existingExprs.push(rightExpr);
          byColumn.set(column, existing);
          byColumnExpr.set(column, existingExprs);
        }
      }
    }
    return { byColumn, byColumnExpr, byAlias, allKnown };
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
      commaWindowStart >= 0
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
        const dot = expression.reference.indexOf(".");
        if (dot !== -1) {
          const qualifier = expression.reference.slice(0, dot);
          const col = expression.reference.slice(dot + 1);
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
        const localOwners = innerInfo.byColumn.get(expression.reference) ?? [];
        if (localOwners.length > 1) {
          throw new TypeError(`column reference "${expression.reference}" is ambiguous`);
        }
        if (localOwners.length === 0 && allKnown) {
          throw new TypeError(`column "${expression.reference}" does not exist`);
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
    // of `block.joins`; the original outer block already validates its full recorded scopes.
    const probeKind = syntheticProbeBlockKind(block);
    if (probeKind === "correlation-probes" || probeKind === "correlation-probes-filtered") {
      return;
    }
    const recorded = [...recordedJoinScopesOf(block), ...recordedJoinScopesOf(block.base)];
    if (recorded.length === 0) return;
    const allSources = [block.base, ...block.joins];
    for (const entry of recorded) {
      const visibleSet = new Set(entry.visibleAliases);
      const visibleSources = allSources.filter((source) => visibleSet.has(source.alias));
      const joinScope = sourcesScope(visibleSources);
      const forbiddenAliases = new Set<string>();
      for (const source of allSources) {
        if (!visibleSet.has(source.alias)) forbiddenAliases.add(source.alias);
      }
      const qualifyBare =
        qualifyHoisted && (entry.hoisted === true || visibleSources.length < allSources.length);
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
    const replacement = scope.byColumnExpr.get(node.reference)?.[0];
    if (replacement !== undefined && replacement.kind !== "column") {
      delete (node as { reference?: string }).reference;
      Object.assign(node, clonePlanTree(replacement));
    } else {
      node.reference =
        replacement?.kind === "column"
          ? replacement.reference
          : `${scope.byColumn.get(node.reference)?.[0] ?? ""}.${node.reference}`;
    }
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
      const sourceEnclosing =
        source.lateral === true ? pushScope(subScope, subEnclosing) : subEnclosing;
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
        const dot = node.reference.indexOf(".");
        if (dot !== -1) {
          const qualifier = node.reference.slice(0, dot);
          const col = node.reference.slice(dot + 1);
          const owner = findScopeByAlias(chain, qualifier);
          if (owner === undefined) {
            if (forbiddenAliases.has(qualifier) || allKnown) {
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
        if (selectAliases?.has(node.reference) === true) return;
        const localOwners = currentScope.byColumn.get(node.reference) ?? [];
        if (localOwners.length > 1) {
          throw new TypeError(`column reference "${node.reference}" is ambiguous`);
        }
        if (localOwners.length === 1 && qualifyBareInPlace && currentScope.allKnown) {
          replaceColumnInPlace(node, currentScope);
          return;
        }
        if (localOwners.length === 0) {
          let resolvedNode: ScopeChain | null = null;
          for (let entry = enclosingScopes; entry !== null; entry = entry.parent) {
            const owners = entry.scope.byColumn.get(node.reference) ?? [];
            if (owners.length === 0) continue;
            if (owners.length > 1) {
              throw new TypeError(`column reference "${node.reference}" is ambiguous`);
            }
            resolvedNode = entry;
            break;
          }
          if (resolvedNode !== null) {
            const resolvedOuter = resolvedNode.scope;
            if (qualifyOuterInPlace && resolvedOuter.allKnown) {
              const replacement: Expression = resolvedOuter.byColumnExpr.get(
                node.reference,
              )?.[0] ?? {
                kind: "column",
                reference: `${resolvedOuter.byColumn.get(node.reference)?.[0] ?? ""}.${node.reference}`,
              };
              checkShadowedOuterAliases(
                node.reference,
                replacement,
                currentScope,
                enclosingScopes,
                resolvedNode,
              );
              replaceColumnInPlace(node, resolvedOuter);
            }
            return;
          }
          if (allKnown) {
            throw new TypeError(`column "${node.reference}" does not exist`);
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
        const visitJoin = visitWithScope(
          sourcesScope(joinStepSources(block, i, scopeCommaWindowStart, i < excludedBaseJoins)),
        );
        visitJoin(join.left);
        visitJoin(join.right);
        if (join.on !== undefined) visitJoin(join.on);
      }
      for (const source of allBlockSources) {
        const sourceOuter = source.lateral === true ? pushScope(local, outerScopes) : outerScopes;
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
        if (expression.kind === "column" && !expression.reference.includes(".")) {
          const localOwners = currentScope.byColumn.get(expression.reference) ?? [];
          if (localOwners.length > 0) {
            if (qualifySingleOwner && localOwners.length === 1) {
              changedReferences.push(expression.reference);
              const expr = currentScope.byColumnExpr.get(expression.reference)?.[0];
              const replacement: Expression =
                expr !== undefined
                  ? clonePlanTree(expr)
                  : {
                      kind: "column",
                      reference: `${localOwners[0] ?? ""}.${expression.reference}`,
                    };
              copyJsonCall(expression, replacement);
              return replacement;
            }
            return expression;
          }
          for (let outerNode = outerScopes; outerNode !== null; outerNode = outerNode.parent) {
            const outer = outerNode.scope;
            const aliases = outer.byColumn.get(expression.reference) ?? [];
            if (aliases.length === 0) continue;
            if (aliases.length > 1) {
              throw new TypeError(`column reference "${expression.reference}" is ambiguous`);
            }
            const expr = outer.byColumnExpr.get(expression.reference)?.[0];
            const replacement: Expression =
              expr !== undefined
                ? clonePlanTree(expr)
                : { kind: "column", reference: `${aliases[0] ?? ""}.${expression.reference}` };
            checkShadowedOuterAliases(
              expression.reference,
              replacement,
              currentScope,
              outerScopes,
              outerNode,
            );
            changedReferences.push(expression.reference);
            copyJsonCall(expression, replacement);
            return replacement;
          }
          return expression;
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
    for (const item of block.select) item.expression = rewriteLocal(item.expression);
    for (const predicate of block.predicates) {
      const { scope: predScope } = predicateScope(allBlockSources, local, predicate);
      const rewritePred = makeRewrite(predScope, predScope.allKnown && blockHasSubqueries(block));
      predicate.left = rewritePred(predicate.left);
      predicate.right = rewritePred(predicate.right);
    }
    for (const predicate of block.having) {
      predicate.left = rewriteLocal(predicate.left);
      predicate.right = rewriteLocal(predicate.right);
    }
    block.groupBy = block.groupBy.map(rewriteLocal);
    const orderOutputAliases = new Set(block.select.map((item) => item.alias));
    for (const order of block.orderBy) {
      const expr = order.expression;
      if (
        isResolvedOrderTarget(expr) ||
        (expr.kind === "column" &&
          (identifierSource(expr)?.parts.length === 1 ||
            (identifierSource(expr) === undefined && !expr.reference.includes("."))) &&
          orderOutputAliases.has(expr.reference))
      ) {
        continue;
      }
      order.expression = rewriteLocal(expr);
    }
    let commaWindowStart = -1;
    for (let i = 0; i < block.joins.length; i++) {
      const join = block.joins[i];
      if (join === undefined) continue;
      if (isCommaJoinBoundary(join)) {
        commaWindowStart = i;
      }
      const excludeBase = i < excludedBaseJoins;
      const visibleSources = joinStepSources(block, i, commaWindowStart, excludeBase);
      const joinScope = sourcesScope(visibleSources);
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
        (hasSubqueryInOn || excludeBase || commaWindowStart >= 0 || i < block.joins.length - 1)
      ) {
        const visibleAliases = new Set(visibleSources.map((source) => source.alias));
        const forbiddenAliases = new Set<string>();
        for (const source of [block.base, ...block.joins]) {
          if (!visibleAliases.has(source.alias)) forbiddenAliases.add(source.alias);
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
      const sourceOuter = source.lateral === true ? pushScope(local, outerScopes) : outerScopes;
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
function collectPlanAliases(block: CompiledQuery, aliases: Set<string>, native: boolean): boolean {
  let invalidCast = native && needsTypeAnalysis(block);
  aliases.add(block.base.alias);
  for (const join of block.joins) aliases.add(join.alias);
  const visitBlock = (nested: CompiledQuery): void => {
    if (collectPlanAliases(nested, aliases, native)) invalidCast = true;
  };
  const visitExpression = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      visitBlock(expression.block);
      return;
    }
    if (native && !invalidCast && expression.kind === "call" && expression.name === "CAST") {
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

/**
 * Cost-based build-side selection using prepared or catalog-derived row counts. A single inner
 * equi-join probes from the base into an index over the joined table, so a joined input more than
 * twice the base size swaps sides and builds over the smaller input. Asymmetric and observable
 * source-order shapes stay unchanged.
 */
export function chooseJoinOrder(
  plan: CompiledQuery,
  inputs: ReadonlyMap<string, { readonly rowCount: number }>,
): CompiledQuery {
  const join = plan.joins[0];
  if (
    plan.joins.length !== 1 ||
    join?.kind !== "inner" ||
    join.on !== undefined ||
    plan.select[0]?.expression.kind === "wildcard"
  ) {
    return plan;
  }
  const baseRows = inputs.get(plan.base.table)?.rowCount ?? 0;
  const joinRows = inputs.get(join.table)?.rowCount ?? 0;
  if (joinRows <= baseRows * 2) return plan;
  const { kind, left, right, ...joinSource } = join;
  void kind;
  return {
    ...plan,
    base: joinSource,
    joins: [{ ...plan.base, kind: "inner", left, right }],
  };
}

function optimizeBlock(
  block: CompiledQuery,
  nextCorrelationAlias: NextAlias,
  rewriteProjections: boolean,
  foldConstants: ((block: CompiledQuery) => void) | undefined,
  isTopLevel: boolean,
): void {
  if (!rewriteProjections) requireTypeAnalysis(block);
  decorrelateLateralSources(block, isTopLevel, nextCorrelationAlias);
  // Decorrelation can drop an EXISTS projection. Let binding diagnose all its expressions.
  if (rewriteProjections) decorrelateBlock(block, nextCorrelationAlias);
  const transparentChild = isTopLevel ? transparentProjectionSource(block)?.inner : undefined;
  forEachNestedBlock(block, (nested) =>
    optimizeBlock(
      nested,
      nextCorrelationAlias,
      rewriteProjections,
      foldConstants,
      isTopLevel && nested === transparentChild,
    ),
  );
  const optimizeExpressionBlock = (expression: Expression): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (deferUnresolvedQuotedDotted(expression.block, nextCorrelationAlias)) return;
      optimizeBlock(
        expression.block,
        nextCorrelationAlias,
        rewriteProjections,
        foldConstants,
        false,
      );
      return;
    }
    forEachChildExpression(expression, optimizeExpressionBlock);
  };
  forEachBlockExpression(block, optimizeExpressionBlock);
  // Binding needs the original FROM, target list, and predicates in their SQL scopes. For
  // example, pushing a WHERE predicate into a derived table can make it mask a later FROM error.
  if (!rewriteProjections) return;
  // Lowering's compilation keeps constants typed; it folds after overload resolution.
  if (foldConstants !== undefined && !declaredTypesActive()) foldConstants(block);
  extractJoinKeys(block, nextCorrelationAlias.resolvedNames);
  normalizeBooleanPredicates(block);
  coalesceOrEqualityLists(block);
  rewriteCalendarEqualities(block);
  propagateJoinKeyConstants(block);
  if (declaredTypesActive() && block.predicates.length > 1) {
    block.predicates = promoteConstantErrorPredicates(block.predicates);
  }
  pushPredicatesIntoDerived(block);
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
 * Range correlations (`o.amount > c.threshold`) cannot be grouped or partitioned on, so those
 * shapes keep the plain set-at-a-time join and are refused with grouping or LIMIT.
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
  let lateralSequence = 0;
  for (const join of block.joins) {
    if (join.lateral !== true) {
      available.add(join.alias);
      continue;
    }
    const derived = join.derived;
    if (derived === undefined) {
      delete join.lateral;
      throw new TypeError("LATERAL requires a derived query");
    }
    if (deferUnresolvedQuotedDotted(derived, nextAlias)) {
      available.add(join.alias);
      continue;
    }
    if (!blockReferencesOutside(derived)) {
      delete join.lateral;
      available.add(join.alias);
      continue;
    }
    // An ORDER BY over an unselected expression parses as a projection over the ordered block;
    // the correlation, grouping, and ranking live in that inner block, and the projection is
    // widened afterwards so the join can reach the key columns it adds.
    const wrapper = transparentProjectionSource(derived, { allowMintedRenames: true });
    const inner = wrapper?.inner ?? derived;
    const grouped = inner.groupBy.length > 0;
    const globalAggregate =
      !grouped &&
      inner.select.some((item) => containsAggregateCall(item.expression)) &&
      inner.having.length === 0;
    if (globalAggregate && declaredTypesActive() && !nextAlias.resolvedNames) {
      // Wait for `bindQuotedIdentifiers` and `tableColumns` so unqualified outer references
      // (such as `"b.v"` or `cnt`) either resolve to `join.alias` or raise 42702 if ambiguous.
      available.add(join.alias);
      continue;
    }
    delete join.lateral;
    const keys = extractCorrelation(inner, available, "LATERAL", true);
    const keyAliases = keys.map((_, index) => mint("lateral key", index + 1));
    const ranked = blockHasRowWindow(inner);
    const lateralLimitParameter = ranked ? inner.limitParameter : undefined;
    const lateralOffsetParameter = ranked ? inner.offsetParameter : undefined;
    const cross =
      (join.on?.kind === "condition" &&
        join.on.operator === "=" &&
        join.on.left.kind === "literal" &&
        join.on.left.value === 1 &&
        join.on.right.kind === "literal" &&
        join.on.right.value === 1) ||
      (join.on?.kind === "literal" && join.on.value === true);
    if (globalAggregate && ranked) {
      throw new TypeError(
        "Correlated LATERAL aggregates without GROUP BY cannot use LIMIT or OFFSET",
      );
    }
    if (ranked && declaredTypesActive() && blockHasVolatileOrSequenceCall(derived)) {
      throw new TypeError(
        "Volatile or sequence expressions are not supported in correlated LATERAL queries with LIMIT or OFFSET",
      );
    }
    if (
      ranked &&
      declaredTypesActive() &&
      (join.columnAliases !== undefined || hasLateralColumnAliases(derived))
    ) {
      throw new TypeError(
        "Correlated LATERAL queries with LIMIT or OFFSET are not supported with derived column alias lists",
      );
    }
    if (
      ranked &&
      declaredTypesActive() &&
      (hasAnonymousExpressionSteal(derived) || hasAnonymousExpressionSteal(inner))
    ) {
      throw new TypeError(
        "Correlated LATERAL queries with LIMIT or OFFSET are not supported when an anonymous expression precedes an explicit expression alias",
      );
    }
    if (
      declaredTypesActive() &&
      (lateralLimitParameter !== undefined || lateralOffsetParameter !== undefined)
    ) {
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
    if (wrapper !== undefined) {
      for (const keyAlias of keyAliases) {
        derived.select.push({
          expression: { kind: "column", reference: `${derived.base.alias}.${keyAlias}` },
          alias: keyAlias,
        });
      }
    }
    if (globalAggregate) {
      if (!cross) {
        throw new TypeError(
          "A correlated LATERAL aggregate without GROUP BY needs ON TRUE or a comma join",
        );
      }
      join.kind = "left";
      const keyReference: Expression = {
        kind: "column",
        reference: `${join.alias}.${keyAliases[0] ?? ""}`,
      };
      const replacements = new Map<string, Expression>();
      const visibleOuter = new Map<string, string>();
      for (const item of derived.select) {
        const innerRef = item.expression.kind === "column" ? item.expression.reference : item.alias;
        visibleOuter.set(innerRef, item.alias);
      }
      for (const item of inner.select) {
        const outerAlias = visibleOuter.get(item.alias);
        if (outerAlias === undefined) continue;
        const empty = emptyScalarExpression(clonePlanTree(item.expression));
        if (empty.kind === "literal" && empty.value === null) continue;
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
              then: empty,
            },
          ],
          otherwise,
        });
      }
      if (replacements.size > 0) {
        replaceOuterReferences(block, join.alias, replacements, nextAlias.tableColumns);
      }
    }
    const original = cross
      ? undefined
      : (join.on ?? {
          kind: "condition" as const,
          operator: "=" as const,
          left: join.left,
          right: join.right,
        });
    const correlations = keys.map<Expression>((key, index) => ({
      kind: "condition",
      operator: reverseComparison(key.operator),
      left: key.outer,
      right: { kind: "column", reference: `${join.alias}.${keyAliases[index] ?? ""}` },
    }));
    const hasParameterizedLateralBounds =
      declaredTypesActive() &&
      (lateralLimitParameter !== undefined || lateralOffsetParameter !== undefined) &&
      keys.length > 0;
    const boundValidationCondition: Expression | undefined = hasParameterizedLateralBounds
      ? {
          kind: "condition",
          operator: "=",
          left: {
            kind: "case",
            branches: [
              {
                when: keys
                  .map<Expression>((key) => ({
                    kind: "condition",
                    operator: "IS NULL",
                    left: clonePlanTree(key.outer),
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
            lateralLimitParameter,
            lateralOffsetParameter,
          ),
        }
      : undefined;
    if (boundValidationCondition !== undefined && join.kind !== "inner") {
      block.predicates.push({
        left: boundValidationCondition.left,
        operator: "=",
        right: boundValidationCondition.right,
      });
    }
    const conditions = [
      ...correlations,
      ...(original === undefined ? [] : [original]),
      ...(boundValidationCondition !== undefined && join.kind === "inner"
        ? [boundValidationCondition]
        : []),
    ];
    const first = conditions[0];
    if (conditions.length === 1 && first?.kind === "condition" && first.operator === "=") {
      join.left = first.left;
      join.right = first.right;
      delete join.on;
    } else {
      join.left = { kind: "literal", value: null };
      join.right = { kind: "literal", value: null };
      const seed = conditions[0];
      if (seed === undefined) throw new Error("LATERAL correlation condition is missing");
      join.on = conditions.slice(1).reduce<Expression>(
        (combined, condition) => ({
          kind: "logical",
          operator: "and",
          left: combined,
          right: condition,
        }),
        seed,
      );
    }
    available.add(join.alias);
  }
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

function rankLateralRows(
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
  const { limit, limitParameter, offset, offsetParameter, limitWithTies, ...rows } = inner;
  void limitWithTies;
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
): void {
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
      if (replacement !== undefined) return clonePlanTree(replacement);
      const idSource = identifierSource(expression);
      const isUnqualified =
        idSource !== undefined ? idSource.parts.length === 1 : !expression.reference.includes(".");
      if (isUnqualified) {
        const unqualified = replacements.get(`${alias}.${expression.reference}`);
        if (unqualified !== undefined && uniqueToJoin(expression.reference)) {
          return clonePlanTree(unqualified);
        }
      }
      return expression;
    }
    if (expression.kind === "subquery" || expression.kind === "exists") {
      replaceOuterReferences(expression.block, alias, replacements);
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
        idSrc !== undefined ? idSrc.parts.length === 1 : !order.expression.reference.includes(".");
      if (isUnqualified && outerOrderAliases.has(order.expression.reference)) continue;
    }
    order.expression = rewrite(order.expression);
  }
  for (const join of block.joins) {
    if (join.alias === alias) continue;
    if (join.on !== undefined) join.on = rewrite(join.on);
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
  const deferScopedJoinOn = declaredTypesActive() && !resolvedNames;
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

/**
 * `DATE_TRUNC('unit', col) = ts` and `EXTRACT(YEAR FROM col) = n` are equalities on a derived
 * value that the scan cannot use; the same truth as a range on the column itself — `col >=
 * start AND col < start + 1 unit` — reads by value range, prunes blocks by their statistics,
 * and runs on the raw datetime kernel. A timestamp that is not aligned to its unit can never
 * equal a truncation, so that predicate becomes a constant false.
 */
function rewriteCalendarEqualities(block: CompiledQuery): void {
  const rewritten: Predicate[] = [];
  for (const predicate of block.predicates) {
    if (predicate.operator !== "=") {
      rewritten.push(predicate);
      continue;
    }
    let call: Extract<Expression, { kind: "call" }> | undefined;
    let literal: Extract<Expression, { kind: "literal" }> | undefined;
    if (predicate.left.kind === "call" && predicate.right.kind === "literal") {
      call = predicate.left;
      literal = predicate.right;
    } else if (predicate.left.kind === "literal" && predicate.right.kind === "call") {
      call = predicate.right;
      literal = predicate.left;
    }
    if (call === undefined || literal === undefined) {
      rewritten.push(predicate);
      continue;
    }
    const range = calendarRange(call, literal);
    if (range === undefined) {
      rewritten.push(predicate);
      continue;
    }
    if (range === "never") {
      rewritten.push({
        left: { kind: "literal", value: 1 },
        operator: "=",
        right: { kind: "literal", value: 0 },
      });
      continue;
    }
    rewritten.push(
      {
        left: clonePlanTree(range.column),
        operator: ">=",
        right: { kind: "literal", value: range.start },
      },
      {
        left: clonePlanTree(range.column),
        operator: "<",
        right: { kind: "literal", value: range.end },
      },
    );
  }
  block.predicates = rewritten;
}

function calendarRange(
  call: Extract<Expression, { kind: "call" }>,
  literal: Extract<Expression, { kind: "literal" }>,
): { column: Expression; start: Date; end: Date } | "never" | undefined {
  if (call.name === "DATE_TRUNC") {
    const [unit, column] = call.arguments;
    if (
      unit?.kind !== "literal" ||
      typeof unit.value !== "string" ||
      column?.kind !== "column" ||
      !(literal.value instanceof Date)
    ) {
      return undefined;
    }
    const normalized = unit.value.toLowerCase();
    if (!calendarUnitSteps.has(normalized)) return undefined;
    const start = truncateCalendarDate(normalized, literal.value);
    if (Number.isNaN(start.getTime())) return undefined;
    if (start.getTime() !== literal.value.getTime()) return "never";
    return { column, start, end: addCalendarUnit(start, normalized) };
  }
  if (call.name === "EXTRACT") {
    const [field, column] = call.arguments;
    if (
      field?.kind !== "literal" ||
      typeof field.value !== "string" ||
      field.value.toLowerCase() !== "year" ||
      column?.kind !== "column" ||
      typeof literal.value !== "number"
    ) {
      return undefined;
    }
    const year = literal.value;
    if (!Number.isInteger(year) || year < 1 || year > 9999) return "never";
    return {
      column,
      start: new Date(Date.UTC(year, 0, 1)),
      end: new Date(Date.UTC(year + 1, 0, 1)),
    };
  }
  return undefined;
}

const calendarUnitSteps: ReadonlySet<string> = new Set([
  "year",
  "quarter",
  "month",
  "week",
  "day",
  "hour",
  "minute",
  "second",
]);

/** The instant one calendar unit after an aligned UTC instant. */
function addCalendarUnit(start: Date, unit: string): Date {
  const year = start.getUTCFullYear();
  const month = start.getUTCMonth();
  const day = start.getUTCDate();
  switch (unit) {
    case "year":
      return new Date(Date.UTC(year + 1, 0, 1));
    case "quarter":
      return new Date(Date.UTC(year, month + 3, 1));
    case "month":
      return new Date(Date.UTC(year, month + 1, 1));
    case "week":
      return new Date(start.getTime() + 7 * 86_400_000);
    case "day":
      return new Date(Date.UTC(year, month, day + 1));
    case "hour":
      return new Date(start.getTime() + 3_600_000);
    case "minute":
      return new Date(start.getTime() + 60_000);
    default:
      return new Date(start.getTime() + 1000);
  }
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
  const pairs: Array<{ inner: string; outer: string; toInner: boolean; toOuter: boolean }> = [];
  // A LEFT join's key equal to a constant-pinned preserved key: a pruning hint, not a predicate.
  const hinted: Array<{ inner: string; outer: string; join: JoinPlan }> = [];
  for (const join of block.joins) {
    const ownAlias = join.alias;
    if (
      join.on === undefined &&
      join.kind === "left" &&
      join.full !== true &&
      join.left.kind === "column" &&
      join.right.kind === "column"
    ) {
      const leftOwn = join.left.reference.startsWith(`${ownAlias}.`);
      const rightOwn = join.right.reference.startsWith(`${ownAlias}.`);
      if (leftOwn !== rightOwn) {
        const inner = leftOwn ? join.left.reference : join.right.reference;
        const outer = leftOwn ? join.right.reference : join.left.reference;
        if (earlier.has(outer.slice(0, outer.indexOf(".")))) hinted.push({ inner, outer, join });
      }
    }
    // Only joins that drop an unmatched outer row qualify: a mirrored predicate is applied to
    // the join's output, where a LEFT or anti join's null-extended row would fail it.
    if (
      join.on === undefined &&
      join.left.kind === "column" &&
      join.right.kind === "column" &&
      (join.kind === "inner" || join.kind === "semi")
    ) {
      const leftOwn = join.left.reference.startsWith(`${ownAlias}.`);
      const rightOwn = join.right.reference.startsWith(`${ownAlias}.`);
      if (leftOwn !== rightOwn) {
        const inner = leftOwn ? join.left.reference : join.right.reference;
        const outer = leftOwn ? join.right.reference : join.left.reference;
        const outerAlias = outer.slice(0, outer.indexOf("."));
        // Both directions hold: the key values are equal on every surviving row, and a row
        // without a match on either side is dropped anyway.
        if (earlier.has(outerAlias)) pairs.push({ inner, outer, toInner: true, toOuter: true });
      }
    }
    earlier.add(ownAlias);
  }
  if (pairs.length === 0 && hinted.length === 0) return;
  const signature = (predicate: Predicate): string => encodeQueryIdentity(predicate);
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
        column.reference === pair.outer && pair.toInner
          ? pair.inner
          : column.reference === pair.inner && pair.toOuter
            ? pair.outer
            : undefined;
      if (target === undefined) continue;
      const replacement: Expression = { kind: "column", reference: target };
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
      if (column.reference !== hint.outer) continue;
      const replacement: Expression = { kind: "column", reference: hint.inner };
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
  const rightBool = safeConstantBoolForRewrite(right, memo);
  const leftBool = rightBool === undefined ? safeConstantBoolForRewrite(left, memo) : undefined;
  const boolVal = rightBool ?? leftBool;
  if (boolVal === undefined) return undefined;
  const other = rightBool !== undefined ? left : right;
  if (!isSyntacticallyBooleanConditionOrLogical(other, memo) || isTruthTestCondition(other)) {
    return undefined;
  }
  const keepPositive = operator === "=" ? boolVal : !boolVal;
  return { other, flip: !keepPositive };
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
        // next/ names the operator as written in its errors, as PostgreSQL does: side-table marks
        // on the condition and on its left operand (only under compileWithDeclaredTypes).
        if (declaredTypesActive()) rememberRewrite(3 /* negated */, rewritten.left, rewritten);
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
): { reference: string; value: Expression; reversed: boolean } | undefined {
  if (expression.kind !== "condition" || expression.operator !== "=") return undefined;
  // Only literals and placeholders become list members: they are side-effect free and stay
  // valid when the list binds later. Anything else keeps its own evaluation order.
  const isValue = (candidate: Expression): boolean =>
    candidate.kind === "literal" || candidate.kind === "parameter";
  const { left, right } = expression;
  if (left.kind === "column" && isValue(right)) {
    return { reference: left.reference, value: right, reversed: false };
  }
  if (right.kind === "column" && isValue(left)) {
    return { reference: right.reference, value: left, reversed: true };
  }
  return undefined;
}

/**
 * Flattens an OR tree into `=` leaves that all test the same column, or undefined when any
 * branch is something else -- a mixed disjunction keeps its original shape rather than being
 * split into a partial rewrite that would still leave an OR behind.
 */
function sameColumnOrEqualities(
  expression: Expression,
): { reference: string; values: Expression[]; mixedOrientation: boolean } | undefined {
  const values: Expression[] = [];
  let reference: string | undefined;
  const orientations = new Set<boolean>();
  const visit = (node: Expression): boolean => {
    if (node.kind === "logical" && node.operator === "or") {
      return visit(node.left) && visit(node.right);
    }
    const leaf = orEqualityLeaf(node);
    if (leaf === undefined) return false;
    reference ??= leaf.reference;
    if (leaf.reference !== reference) return false;
    if (!isConstantNull(leaf.value)) orientations.add(leaf.reversed);
    values.push(leaf.value);
    return true;
  };
  if (!visit(expression)) return undefined;
  if (reference === undefined || values.length < 2) return undefined;
  return { reference, values, mixedOrientation: orientations.size > 1 };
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
      left: { kind: "column", reference: coalesced.reference },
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
  operator: ComparisonOperator;
}

const comparisonOperators = new Set(["=", "!=", "<>", ">", ">=", "<", "<="]);
const correlationKeyAlias = (index: number): string => mint("correlation key", index);
const correlationProbeAlias = (index: number): string => mint("correlation probe", index);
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

function splitAndConditionToPredicates(expression: Expression): Predicate[] {
  if (expression.kind === "logical" && expression.operator === "and") {
    return [
      ...splitAndConditionToPredicates(expression.left),
      ...splitAndConditionToPredicates(expression.right),
    ];
  }
  if (expression.kind === "condition") {
    return [{ left: expression.left, operator: expression.operator, right: expression.right }];
  }
  return [{ left: expression, operator: "IS TRUE", right: { kind: "literal", value: true } }];
}

function expressionHasVolatileOrSequenceCall(expression: Expression): boolean {
  if (
    expression.kind === "call" &&
    (volatileScalarFunctionNames.has(expression.name) ||
      expression.name === "NEXTVAL" ||
      expression.name === "CURRVAL")
  ) {
    return true;
  }
  if (expression.kind === "subquery" || expression.kind === "exists") {
    return blockHasVolatileOrSequenceCall(expression.block);
  }
  return someChildExpression(expression, expressionHasVolatileOrSequenceCall);
}

function blockHasVolatileOrSequenceCall(block: CompiledQuery): boolean {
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
    // In native lowering before `qualifyCorrelatedReferences`, defer decorrelation when outer
    // WHERE predicates still hold unqualified names or a scalar derived wrapper has an unresolved
    // bare column, so correlation probes and derived-column checks see complete catalog scopes.
    if (
      declaredTypesActive() &&
      !nextAlias.resolvedNames &&
      (block.predicates.some(
        (predicate) =>
          expressionHasUnqualifiedColumn(predicate.left) ||
          expressionHasUnqualifiedColumn(predicate.right),
      ) ||
        blockHasUnresolvedDerivedScalar(block))
    ) {
      return;
    }
    const originalJoinCount = block.joins.length;
    const scope = new Set([block.base.alias, ...block.joins.map((join) => join.alias)]);
    const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
    const deferScopedJoinOn = declaredTypesActive() && !nextAlias.resolvedNames;
    // An INNER JOIN ON condition containing a subquery can be hoisted into WHERE only when:
    // 1. No subsequent RIGHT or FULL join follows (which would lose NULL-extended outer rows),
    // 2. It contains no forward reference to a later join alias or excluded mutation target (42P01),
    // 3. In native mode with later joins or an excluded mutation base, wait until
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
      block.predicates.push(...splitAndConditionToPredicates(join.on));
      delete join.on;
    }
    const rewritten: Predicate[] = [];
    for (const predicate of block.predicates) {
      const replacement = decorrelatePredicate(block, predicate, scope, nextAlias);
      if (replacement === "consumed") continue;
      rewritten.push(replacement ?? predicate);
    }
    block.predicates = rewritten.map((predicate) => {
      const next: Predicate = {
        ...predicate,
        left: rewriteCorrelatedExpression(block, predicate.left, scope, nextAlias),
        right: rewriteCorrelatedExpression(block, predicate.right, scope, nextAlias),
      };
      copyJsonCall(predicate, next);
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
        if (hasCorrelatedSubqueryInsideAggregate(item.expression, nextAlias)) {
          throw new TypeError(
            "Correlated subqueries cannot be nested inside an aggregate (not supported)",
          );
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
          const stripped = stripC11NumericCasts(group);
          if (stripped !== group) groupedExprIdentities.add(encodeQueryIdentity(stripped));
          if (singleAlias !== undefined) {
            groupedExprIdentities.add(encodeQueryIdentity(normalizeGroupExpr(group)));
            if (stripped !== group) {
              groupedExprIdentities.add(encodeQueryIdentity(normalizeGroupExpr(stripped)));
            }
          }
          const keyNode = stripped;
          if (keyNode.kind !== "column") continue;
          const isMergedC11 = isC11NumericCast(group);
          const field = rowFieldSource(keyNode);
          if (field !== undefined) {
            const colName = sourceColsMap.get(field.qualifier)?.[field.ordinal];
            if (colName !== undefined) {
              addGroupKey(field.qualifier, colName);
              if (isMergedC11) addGroupKey(undefined, colName);
              continue;
            }
          }
          const idSrc = identifierSource(keyNode);
          if (idSrc !== undefined) {
            const [first, second] = idSrc.parts;
            if (idSrc.parts.length === 1 && first !== undefined) {
              addGroupKey(undefined, first);
            } else if (idSrc.parts.length === 2 && first !== undefined && second !== undefined) {
              addGroupKey(first, second);
              if (isMergedC11) addGroupKey(undefined, second);
            }
            continue;
          }
          const dot = keyNode.reference.indexOf(".");
          if (dot === -1) addGroupKey(undefined, keyNode.reference);
          else {
            const colName = keyNode.reference.slice(dot + 1);
            addGroupKey(keyNode.reference.slice(0, dot), colName);
            if (isMergedC11) addGroupKey(undefined, colName);
          }
        }
        const isGroupedExpr = (expr: Expression): boolean => {
          const stripped = stripC11NumericCasts(expr);
          return (
            groupedExprIdentities.has(encodeQueryIdentity(expr)) ||
            (stripped !== expr && groupedExprIdentities.has(encodeQueryIdentity(stripped))) ||
            (singleAlias !== undefined &&
              (groupedExprIdentities.has(encodeQueryIdentity(normalizeGroupExpr(expr))) ||
                (stripped !== expr &&
                  groupedExprIdentities.has(encodeQueryIdentity(normalizeGroupExpr(stripped))))))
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
          if (!allSourcesKnown && declaredTypesActive() && !nextAlias.resolvedNames) {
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
    assertNoCorrelation(block, deferScopedJoinOn, deferredGroupedSelect);
  } finally {
    nextAlias.probeJoinFloor = outerFloor;
  }
}

function containsAggregateCall(expression: Expression): boolean {
  return hasAggregate(expression);
}

function hasCorrelatedSubqueryInsideAggregate(
  expression: Expression,
  nextAlias: NextAlias,
  insideAggregate = false,
): boolean {
  if (expression.kind === "subquery" || expression.kind === "exists") {
    return (
      insideAggregate &&
      !deferUnresolvedQuotedDotted(expression.block, nextAlias) &&
      blockReferencesOutside(expression.block)
    );
  }
  const agg = insideAggregate || isAggregateCall(expression);
  return childExpressions(expression).some((child) =>
    hasCorrelatedSubqueryInsideAggregate(child, nextAlias, agg),
  );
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

/** Replaces every supported correlated subquery leaf inside an arbitrary expression. */
function rewriteCorrelatedExpression(
  block: CompiledQuery,
  expression: Expression,
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
): Expression {
  const withActiveSubquery = <T>(subqueryBlock: CompiledQuery, run: () => T): T => {
    const active = (nextAlias.activeSubqueries ??= new Set());
    active.add(subqueryBlock);
    try {
      return run();
    } finally {
      active.delete(subqueryBlock);
    }
  };
  if (
    expression.kind === "exists" &&
    !deferUnresolvedQuotedDotted(expression.block, nextAlias) &&
    blockReferencesOutside(expression.block)
  ) {
    const origin = declaredTypesActive() ? clonePlanTree(expression) : undefined;
    const rewritten = withActiveSubquery(expression.block, () =>
      decorrelateExistsExpression(block, expression, scope, nextAlias),
    );
    if (origin !== undefined && rewritten !== expression) {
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
      const origin = declaredTypesActive() ? clonePlanTree(expression) : undefined;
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
        const value = withActiveSubquery(rightBlock, () =>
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
        const rewritten: Expression =
          expression.operator === "NOT IN" ? { kind: "not", operand: value } : value;
        if (origin !== undefined) rememberDecorrelatedOrigin(rewritten, origin);
        recordMintedLeaves(rewritten);
        return rewritten;
      }
      const quantified = parseQuantified(expression.operator);
      if (quantified !== undefined) {
        const rewritten = withActiveSubquery(rightBlock, () =>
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
        if (origin !== undefined && rewritten !== expression) {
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
    const origin = declaredTypesActive() ? clonePlanTree(expression) : undefined;
    const rewritten = withActiveSubquery(expression.block, () =>
      decorrelateScalarSubquery(block, expression, scope, nextAlias),
    );
    if (origin !== undefined && rewritten !== expression) {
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
  if (expression.kind === "not") {
    expression.operand = rewriteCorrelatedExpression(block, expression.operand, scope, nextAlias);
    return expression;
  }
  if (expression.kind === "case") {
    const outerWasConditional = nextAlias.inConditional === true;
    const priorWhens: Expression[] = [];
    const canHoistGuard = (expr: Expression): boolean =>
      declaredTypesActive() &&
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
    { resolvedNames, tableColumns },
  );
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
    if (declaredTypesActive() && blockHasVolatileOrSequenceCall(rawInner)) {
      throw new TypeError(
        "Correlated subqueries with volatile or sequence expressions are not supported",
      );
    }
    // Preserve the original EXISTS block so native lowering validates its FROM, WHERE, nested
    // subqueries, and projection types even after decorrelation/shortcutting drops them.
    recordDiscardedExists(block, clonePlanTree(rawInner));
    const inner = unwrapExistsBlock(rawInner);
    const active = (nextAlias.activeSubqueries ??= new Set());
    active.add(rawInner);
    active.add(inner);
    try {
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
    if (declaredTypesActive() && blockHasVolatileOrSequenceCall(inner)) {
      throw new TypeError(
        "Correlated subqueries with volatile or sequence expressions are not supported",
      );
    }
    rejectGroupedInner(inner, "IN");
    rejectCorrelatedLimitOffset(inner, "IN");
    const item = inner.select[0];
    if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
      throw new TypeError("An IN subquery must select exactly one column");
    }
    const active = (nextAlias.activeSubqueries ??= new Set());
    active.add(inner);
    try {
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
      const derived: CompiledQuery = {
        sql: "(correlated in)",
        base: inner.base,
        joins: inner.joins,
        select: [
          ...keys.map((key, index) => ({
            expression: key.inner,
            alias: correlationKeyAlias(index),
          })),
          { expression: item.expression, alias: correlationValueAlias() },
        ],
        predicates: inner.predicates,
        groupBy: [...keys.map((key) => key.inner), item.expression],
        having: [],
        orderBy: [],
      };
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
      active.delete(inner);
    }
  }
  // outer comparison ANY / ALL (correlated subquery). At top-level WHERE, ANY is existence of a
  // true comparison; ALL is absence of a false or unknown comparison. Empty sets therefore keep
  // their standard false/true answers without materializing a per-row value list.
  const quantified = parseQuantified(predicate.operator);
  if (quantified !== undefined && predicate.right.kind === "subquery") {
    const inner = predicate.right.block;
    if (deferUnresolvedQuotedDotted(inner, nextAlias) || !blockReferencesOutside(inner))
      return undefined;
    if (declaredTypesActive() && blockHasVolatileOrSequenceCall(inner)) {
      throw new TypeError(
        "Correlated subqueries with volatile or sequence expressions are not supported",
      );
    }
    rejectGroupedInner(inner, "ANY/ALL");
    rejectCorrelatedLimitOffset(inner, "ANY/ALL");
    const item = inner.select[0];
    if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
      throw new TypeError("An ANY/ALL subquery must select exactly one column");
    }
    const keys = extractCorrelation(inner, scope, "ANY/ALL", true);
    const alias = nextAlias();
    const derived: CompiledQuery = {
      sql: "(correlated quantified comparison)",
      base: inner.base,
      joins: inner.joins,
      select: [
        ...keys.map((key, index) => ({
          expression: key.inner,
          alias: correlationKeyAlias(index),
        })),
        { expression: item.expression, alias: correlationValueAlias() },
      ],
      predicates: inner.predicates,
      groupBy: [...keys.map((key) => key.inner), item.expression],
      having: [],
      orderBy: [],
    };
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
  let value: Expression;
  try {
    value = decorrelateScalarSubquery(block, subquery, scope, nextAlias);
  } finally {
    active.delete(subquery.block);
  }
  return scalarSide === "left"
    ? { left: value, operator: predicate.operator, right: predicate.right }
    : { left: predicate.left, operator: predicate.operator, right: value };
}

/**
 * The distinct (correlation keys, value) pairs of a correlated NOT IN set: the exact-match side
 * of both NOT IN rewrites.
 */
function notInValuesBlock(
  sql: string,
  inner: CompiledQuery,
  item: Expression,
  keys: CorrelationKey[],
): CompiledQuery {
  return {
    sql,
    base: clonePlanTree(inner.base),
    joins: clonePlanTree(inner.joins),
    select: [
      ...keys.map((key, index) => ({
        expression: clonePlanTree(key.inner),
        alias: correlationKeyAlias(index),
      })),
      { expression: clonePlanTree(item), alias: correlationValueAlias() },
    ],
    predicates: clonePlanTree(inner.predicates),
    groupBy: [...keys.map((key) => clonePlanTree(key.inner)), clonePlanTree(item)],
    having: [],
    orderBy: [],
  };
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
  const values = notInValuesBlock("(correlated not in values)", inner, item, keys);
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
  const values = notInValuesBlock("(range-correlated not in values)", inner, item, keys);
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

  const probes = outerProbeBlock(block, keys, nextAlias.resolvedNames, nextAlias.activeSubqueries);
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
  pushCorrelationJoin(
    block,
    flagsAlias,
    flags,
    keys.map((key) => ({ ...key, operator: "=" })),
    "left",
  );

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
  probe: Expression,
  inner: CompiledQuery,
  quantified: { comparison: ComparisonOperator; quantifier: "any" | "all" },
  scope: ReadonlySet<string>,
  nextAlias: NextAlias,
  label: "IN" | "ANY/ALL",
): Expression {
  if (declaredTypesActive() && blockHasVolatileOrSequenceCall(inner)) {
    throw new TypeError(
      "Correlated subqueries with volatile or sequence expressions are not supported",
    );
  }
  rejectGroupedInner(inner, label);
  rejectCorrelatedLimitOffset(inner, label);
  const item = inner.select[0];
  if (inner.select.length !== 1 || item === undefined || item.expression.kind === "wildcard") {
    throw new TypeError(
      label === "IN"
        ? "An IN subquery must select exactly one column"
        : "An ANY/ALL subquery must select exactly one column",
    );
  }
  const keys = extractCorrelation(inner, scope, label, true);
  const outerExpressions = [...keys.map((key) => clonePlanTree(key.outer)), clonePlanTree(probe)];
  const probes = outerProbeBlockForExpressions(
    block,
    outerExpressions,
    nextAlias.resolvedNames,
    nextAlias.probeJoinFloor,
    nextAlias.activeSubqueries,
    nextAlias.extraProbePredicates,
  );
  const probesAlias = nextAlias();
  const probeReferences = correlationProbeColumns(probesAlias, outerExpressions);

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
      { expression: item.expression, alias: correlationValueAlias() },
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

  const comparison: Expression = {
    kind: "condition",
    operator: quantified.comparison,
    left: probeReferences[keys.length] ?? { kind: "literal", value: null },
    right: { kind: "column", reference: `${innerRowsAlias}.${correlationValueAlias()}` },
  };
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
  return {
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
): Expression {
  const inner = subquery.block;
  // Tableless `(SELECT expr)` passthroughs inline directly into the outer expression with exact
  // row-by-row PostgreSQL semantics (including sequences/volatiles); table-backed correlated
  // subqueries cannot preserve volatile side effects under set-based decorrelation and refuse 0A000.
  const passthrough = scalarPassthrough(inner);
  if (passthrough !== undefined) return passthrough;
  if (declaredTypesActive() && blockHasVolatileOrSequenceCall(inner)) {
    throw new TypeError(
      "Correlated scalar subqueries with volatile or sequence expressions are not supported",
    );
  }
  // Native JSON result typing must precede an empty correlated-input fallback.
  // Hoist a literal COALESCE fallback around the existing scalar aggregate rewrite;
  // resolving COALESCE(NULL, '[]') alone would incorrectly settle it as TEXT.
  const wrapped = inner.select[0];
  if (
    declaredTypesActive() &&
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
      return {
        ...wrapped.expression,
        arguments: [decorrelateScalarSubquery(block, subquery, scope, nextAlias), fallback],
      };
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
    (declaredTypesActive() &&
      (inner.base.derived !== undefined ||
        inner.joins.some((join) => join.derived !== undefined) ||
        (nextAlias.extraProbePredicates?.length ?? 0) > 0)) ||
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

/** Replaces references to a derived row with the expressions that produced its named columns. */
function inlineDerivedProjection(
  expression: Expression,
  alias: string,
  derived: CompiledQuery,
  resolvedNames = false,
): Expression {
  const rewrite = (node: Expression): Expression => {
    if (node.kind === "column") {
      const idSrc = identifierSource(node);
      const parts = idSrc !== undefined ? idSrc.parts : node.reference.split(".");
      if (parts.length > 2) return node;
      if (parts.length === 2 && parts[0] !== alias) return node;
      const name = parts.length === 2 ? (parts[1] ?? "") : (parts[0] ?? "");
      const matches = derived.select.filter((item) => derivedOutputLabel(item.alias) === name);
      if (matches.length === 1) return clonePlanTree(matches[0]?.expression ?? node);
      if (matches.length > 1) {
        throw new TypeError(`column reference "${name}" is ambiguous`);
      }
      if (
        (parts.length === 2 && parts[0] === alias) ||
        (parts.length === 1 && !name.includes(".") && declaredTypesActive() && resolvedNames)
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

/** The value a scalar aggregate expression produces for an empty correlated input. */
function emptyScalarExpression(
  expression: Expression,
  preservedColumns: ReadonlySet<string> = new Set(),
): Expression {
  if (isAggregateCall(expression)) {
    return { kind: "literal", value: expression.name === "COUNT" ? 0 : null };
  }
  if (expression.kind === "column") {
    return preservedColumns.has(structuredRefKey(expression)) ||
      preservedColumns.has(expression.reference)
      ? clonePlanTree(expression)
      : { kind: "literal", value: null };
  }
  if (expression.kind === "wildcard") {
    return { kind: "literal", value: null };
  }
  return mapChildExpressions(expression, (child) => emptyScalarExpression(child, preservedColumns));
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
  if (declaredTypesActive() && !fromExists) {
    if (blockHasOuterOnlyAggregate(inner)) {
      throw new TypeError(
        "Correlated scalar subqueries with outer-level aggregates are not supported",
      );
    }
  }
  const shape = scalarShape(inner, nextAlias.resolvedNames);
  const rows = shape.rows;
  // A synthetic minted `ordered` wrapper (already unwrapped by `scalarShape`) around a `windowed`
  // source may have pushed an outer-only `ORDER BY` expression (e.g.
  // `SELECT row_number() OVER () AS "o.id" ORDER BY o.id`) into `windowed.block.select` as a
  // minted `order` column. Hoist such unused-by-window outer-only `order` expressions out of
  // `windowed.block` to `rows.orderBy` so normal probe decorrelation handles them cleanly.
  if (declaredTypesActive() && rows.joins.length === 0 && rows.base.windowed !== undefined) {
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
  if (
    declaredTypesActive() &&
    (blockHasVolatileOrSequenceCall(rows) || expressionHasVolatileOrSequenceCall(shape.expression))
  ) {
    throw new TypeError(
      "Correlated scalar subqueries with volatile or sequence expressions are not supported",
    );
  }
  if (declaredTypesActive()) {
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
  }
  // Pull up plain derived base tables into `rows` (matching PostgreSQL subquery pull-up) so
  // `deferInnerEval` filters by surviving outer correlation keys BEFORE evaluating derived WHERE
  // predicates or fallible derived projections (e.g. `1/(x-100)` or `600/(x-100)`).
  if (
    declaredTypesActive() &&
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
        const parts = expr.reference.split(".");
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
  const { probes, skippedVolatileFilter } = outerProbeBlockWithMeta(
    block,
    outerExpressions,
    nextAlias.resolvedNames,
    nextAlias.probeJoinFloor,
    nextAlias.activeSubqueries,
    nextAlias.extraProbePredicates,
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
    const missingProbe: Expression = { kind: "literal", value: null };
    const keyProbes = keys.map((key) => {
      const refKey = key.outer.kind === "column" ? structuredRefKey(key.outer) : "";
      const idx = references.findIndex((ref) => ref.key === refKey);
      return (idx >= 0 ? probeReferences[idx] : undefined) ?? missingProbe;
    });
    const keysReadBase = keys.every((key) => {
      const parts = key.inner.kind === "column" ? key.inner.reference.split(".") : [];
      return parts.length === 1 || parts[0] === rows.base.alias;
    });
    if (
      declaredTypesActive() &&
      keys.length > 0 &&
      (!keysReadBase || keys.some((key) => key.operator !== "="))
    ) {
      probeKeyGuard = keys.reduce<Expression | undefined>((acc, key, index) => {
        const cond: Expression = {
          kind: "condition",
          operator: key.operator,
          left: clonePlanTree(key.inner),
          right: clonePlanTree(keyProbes[index] ?? missingProbe),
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
      crossJoinKeyPredicates = keys.map((key, index) => ({
        left: key.inner,
        operator: key.operator,
        right: keyProbes[index] ?? missingProbe,
      }));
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
    const idSrc = identifierSource(expression);
    const parts = idSrc !== undefined ? idSrc.parts : expression.reference.split(".");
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
      (parts.length === 1 &&
        !name.includes(".") &&
        declaredTypesActive() &&
        nextAlias.resolvedNames)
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
      const arguments_ = expression.arguments.map((argument) =>
        argument.kind === "wildcard"
          ? clonePlanTree(argument)
          : shape.windowDerived !== undefined && !expressionHasAnySubquery(argument)
            ? projectAfterWindow(argument)
            : project(argument, correlationInputAlias(inputSequence++)),
      );
      const ownOrder = expression.aggregateOrderBy?.map((order) => ({
        expression:
          shape.windowDerived !== undefined && !expressionHasAnySubquery(order.expression)
            ? projectAfterWindow(order.expression)
            : project(order.expression, correlationInputAlias(inputSequence++)),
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
  if (declaredTypesActive() && keys.length > 0) {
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
      operator: ComparisonOperator;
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
            select: [{ expression: { kind: "wildcard", table: baseAlias }, alias: "*" }],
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
        const parts = pair.inner.reference.split(".");
        if (parts.length === 2 && parts[0] !== source.alias) continue;
        if (parts.length === 1 && !singleSource) continue;
        const colName = parts.length === 2 ? (parts[1] ?? "") : (parts[0] ?? "");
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
        const innerParts = innerExpr.reference.split(".");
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
          const parts = pair.inner.reference.split(".");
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
    if (!declaredTypesActive()) return undefined;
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
  // correlation join onto unmatched inner rows (e.g. an unmatched key with `1/(x-900)=0`).
  const probeAnchor: Expression | undefined =
    declaredTypesActive() && probeReferences[0] !== undefined
      ? {
          kind: "condition",
          operator: "IS NOT DISTINCT FROM",
          left: clonePlanTree(probeReferences[0]),
          right: clonePlanTree(probeReferences[0]),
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
    declaredTypesActive() &&
    !probeLifted &&
    !projected.some((item) => expressionHasAnySubquery(item.expression)) &&
    !rows.predicates.some(
      (predicate) =>
        expressionHasAnySubquery(predicate.left) || expressionHasAnySubquery(predicate.right),
    );
  const orderedRowsPreds = declaredTypesActive()
    ? sortPredicatesByEvalCost(rows.predicates)
    : rows.predicates;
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
    declaredTypesActive() &&
    !grouped &&
    (rows.limit !== 1 || rows.limitWithTies === true) &&
    (postWindowEval ||
      skippedVolatileFilter ||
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
      { expression: valueExpression, alias: correlationValueAlias() },
      { expression: { kind: "literal", value: 1 }, alias: correlationMarkerAlias() },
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
  const result: Expression = {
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
        then: grouped
          ? emptyScalarExpression(originalExpression, new Set(references.map((ref) => ref.key)))
          : { kind: "literal", value: null },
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
 * scalar expression in native lowering. The subquery can only yield `1` or `NULL` (never `0`), so
 * the `ELSE` branch always preserves the value and type while raising `2201X`/`2201W` on negative
 * bounds if and only if at least one outer row reaches the expression — matching PostgreSQL.
 */
function guardParameterizedScalarBounds(
  expression: Expression,
  limitParameter: number | undefined,
  offsetParameter: number | undefined,
): Expression {
  if (!declaredTypesActive() || (limitParameter === undefined && offsetParameter === undefined)) {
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

  const probes = outerProbeBlock(block, keys, nextAlias.resolvedNames, nextAlias.activeSubqueries);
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
  pushCorrelationJoin(
    block,
    aggregateAlias,
    aggregateBlock,
    keys.map((key) => ({ ...key, operator: "=" })),
    "left",
  );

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
): Expression {
  const rawInner = exists.block;
  if (declaredTypesActive() && blockHasVolatileOrSequenceCall(rawInner)) {
    throw new TypeError(
      "Correlated subqueries with volatile or sequence expressions are not supported",
    );
  }
  recordDiscardedExists(block, clonePlanTree(rawInner));
  const inner = unwrapExistsBlock(rawInner);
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
  const probes = outerProbeBlock(block, keys, nextAlias.resolvedNames, nextAlias.activeSubqueries);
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
  pushCorrelationJoin(
    block,
    flagsAlias,
    flags,
    keys.map((key) => ({ ...key, operator: "=" })),
    "left",
  );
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
      return replacement == null ? expression : clonePlanTree(replacement);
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

function visibleAliasesAtJoinStep(block: CompiledQuery, index: number): ReadonlySet<string> {
  const join = block.joins[index];
  const recorded = join === undefined ? undefined : scopedAliasesSet(join);
  if (recorded !== undefined) return recorded;
  let commaWindowStart = -1;
  for (let i = 0; i <= index; i++) {
    const entry = block.joins[i];
    if (entry !== undefined && isCommaJoinBoundary(entry)) commaWindowStart = i;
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
function replacePlanReferences(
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
  activeSubqueries?: ReadonlySet<CompiledQuery>,
): CompiledQuery {
  return outerProbeBlockForExpressions(
    block,
    keys.map((key) => key.outer),
    resolvedNames,
    0,
    activeSubqueries,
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
const INT32_MIN = -2147483648;
const INT32_MAX = 2147483647;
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

type ConstantSqlType = "int2" | "int4" | "int8" | "numeric" | "float4" | "float8" | "text" | "bool";

type InferredSqlType = ConstantSqlType | "unknown" | null | undefined;

type NumericSqlType = "int2" | "int4" | "int8" | "numeric" | "float4" | "float8";

interface ExactDecimal {
  /** Exact decimal value = coeff * 10^(-scale), preserving display scale (>= 0). */
  readonly coeff: bigint;
  readonly scale: number;
}

type ConstantValue =
  | { readonly kind: "null"; readonly sqlType?: ConstantSqlType }
  | { readonly kind: "bool"; readonly value: boolean; readonly sqlType: "bool" }
  | {
      readonly kind: "text";
      readonly value: string;
      readonly sqlType: "text";
      /** True for untyped bare SQL string literals (`unknown` in PostgreSQL). */
      readonly unknown?: true;
      /** Declared length typmod for `VARCHAR(n)` casts (absent for unconstrained `text`). */
      readonly typmod?: string;
    }
  | { readonly kind: "int"; readonly value: bigint; readonly sqlType: "int2" | "int4" | "int8" }
  | {
      readonly kind: "numeric";
      readonly value: ExactDecimal;
      readonly sqlType: "numeric";
      /** Declared `precision:scale` typmod when constrained (absent for unconstrained numeric). */
      readonly typmod?: string;
    }
  | { readonly kind: "float"; readonly value: number; readonly sqlType: "float4" | "float8" };

type ConstantEval =
  | { readonly ok: true; readonly val: ConstantValue }
  | { readonly ok: false; readonly mayError: boolean };

interface CastTargetInfo {
  readonly sqlType: ConstantSqlType;
  readonly precision?: number;
  readonly scale?: number;
  readonly maxLength?: number;
  readonly fixedLength?: boolean;
  readonly invalid?: true;
}

interface ExactNormalizedRational {
  /** Normalized positive rational `num / den` with `den <= num < 10n * den`, `gcd(num, den) === 1n`. */
  readonly num: bigint;
  readonly den: bigint;
}

interface ExactRationalOffset {
  /**
   * Signed exact rational offset `(num / den) * 10^exp10` (`den > 0n`, `gcd(|num|, den) === 1n`,
   * normalized `1 <= |num| / den < 10` when `num !== 0n`) added to `|value|`.
   */
  readonly num: bigint;
  readonly den: bigint;
  readonly exp10: number;
}

interface ScientificErrorBound {
  /** Strict upper bound `|actual - exact| <= mant * 10^exp10`, normalized `1 <= mant < 10`. */
  readonly mant: number;
  readonly exp10: number;
}

interface UnfoldedNumericMagnitude {
  /** Integer base-10 exponent such that `|value| ≈ mantissa * 10^exp10` with `1 <= mantissa < 10`. */
  readonly exp10: number;
  /** Leading significand in `[1, 10)` (keeps full float64 precision at `exp10 = 131071`). */
  readonly mantissa: number;
  /** Exact normalized rational significand when all inputs are exact and compact. */
  readonly exact?: ExactNormalizedRational;
  /** Exact small rational offset added to `|value|` after intermediate PG division/rounding. */
  readonly offset?: ExactRationalOffset;
  /** True when `exp10 = floor(log10(|value|))` was computed exactly even if `exact` exceeded the bit cap. */
  readonly exactExp10?: true;
  /** Exact overflow decision computed from the full normalized rational when `exact` exceeded the bit cap. */
  readonly exactOverflow?: boolean;
  /**
   * Rounding direction of an intermediate non-terminating numeric division/rounding when exact
   * offset exceeded the compact bound: `0`/omitted = exact, `+1` = rounded up, `-1` = rounded down.
   */
  readonly roundDir?: -1 | 0 | 1;
  /**
   * Tight scientific upper bound `|actual - exact| <= mant * 10^exp10` whenever `roundDir !== 0`.
   */
  readonly roundErr?: ScientificErrorBound;
  /**
   * Compact non-nested lower-anchored (`roundDir >= 0`: `[exact, exact + roundErr]`) bound
   * retained alongside an absorbed dual-offset product or rational truncation so later arithmetic
   * can prove overflow or exact rounding without false positives or altering the primary magnitude.
   */
  readonly compactBound?: UnfoldedNumericMagnitude;
  /**
   * Compact non-nested upper-anchored (`roundDir < 0`: `[exact - roundErr, exact)`) bound paired
   * with `compactBound` so both strict interval endpoints survive downstream arithmetic and rounding.
   */
  readonly compactBoundHi?: UnfoldedNumericMagnitude;
  readonly estLog10: number;
  readonly rscale: number;
  readonly negative: boolean;
}

interface ConstEvalMemo {
  readonly evals: Map<Expression, ConstantEval>;
  readonly bools: Map<Expression, boolean | null | undefined>;
  readonly errors: Map<Expression, boolean>;
  /** `null` = untyped bare NULL literal; `"unknown"` = bare string literal; `undefined` = unknown/non-constant type. */
  readonly types: Map<Expression, InferredSqlType>;
  readonly foldable: Map<Expression, boolean>;
  readonly costs: Map<Expression, number>;
  /** Value-keyed cache for expensive numeric transcendental folds across identical AST nodes. */
  readonly mathCache: Map<string, NumericMathOutcome>;
  /** Memoized magnitude estimates for unfolded numeric EXP/POWER/product trees (prevents O(N^2) re-walks). */
  readonly magnitudes: Map<Expression, UnfoldedNumericMagnitude | undefined>;
  /** Memoized unfolded zero-constant detection (division underflow to 0, finite * 0). */
  readonly unfoldedZero: Map<Expression, boolean>;
  /** Memoized column/parameter/subquery presence for linear-time predicate simplification. */
  readonly hasColOrParam: Map<Expression, boolean>;
  /** Memoized boolean-simplified plan-cost expressions indexed by `(atRoot ? 2 : 0) | (negate ? 1 : 0)`. */
  readonly simplifiedBool: Map<Expression, Array<Expression | undefined>>;
  /** Memoized syntactic boolean check for O(N) NOT-chain cancellation. */
  readonly syntacticBool: Map<Expression, boolean>;
  /** Memoized provably type-valid constant booleans (or bare/bool NULL) & numeric constants for O(N) rewriting. */
  readonly safeRewriteBool: Map<Expression, boolean | null | undefined>;
  readonly safeRewriteNum: Map<Expression, boolean>;
  /** Memoized hash-consed structural keys for O(N) OR-branch deduplication. */
  readonly branchKeys: Map<Expression, string>;
  readonly branchKeyIds: Map<string, string>;
  /** Cumulative estimated digit-work spent folding numeric transcendentals in this pass. */
  mathWorkUsed: number;
}

const INT2_MIN_BIG = -32768n;
const INT2_MAX_BIG = 32767n;
const INT4_MIN_BIG = -2147483648n;
const INT4_MAX_BIG = 2147483647n;
const INT8_MIN_BIG = -9223372036854775808n;
const INT8_MAX_BIG = 9223372036854775807n;
const EXACT_DEC_MAX_DIGITS = 3000;
const POWER_FOLD_MAX_LOG10 = 2610;
const NUMERIC_MATH_FOLD_WORK_BUDGET = 12_000;
const NUMERIC_MAX_DIV_SCALE = 1000;
const MAX_EXACT_RATIONAL_HEX = 100;
const FAST_STRIP_MAX_HEX = 2600;

const CONST_F32 = new Float32Array(1);
const CONST_F32_BITS = new Uint32Array(CONST_F32.buffer);
const CONST_F64_VIEW = new DataView(new ArrayBuffer(8));

function createConstEvalMemo(): ConstEvalMemo {
  return {
    evals: new Map(),
    bools: new Map(),
    errors: new Map(),
    types: new Map(),
    foldable: new Map(),
    costs: new Map(),
    mathCache: new Map(),
    magnitudes: new Map(),
    unfoldedZero: new Map(),
    hasColOrParam: new Map(),
    simplifiedBool: new Map(),
    syntacticBool: new Map(),
    safeRewriteBool: new Map(),
    safeRewriteNum: new Map(),
    branchKeys: new Map(),
    branchKeyIds: new Map(),
    mathWorkUsed: 0,
  };
}

function runBudgetedNumericMath(
  memo: ConstEvalMemo,
  key: string,
  estWork: number,
  compute: () => NumericMathOutcome,
): NumericMathOutcome | undefined {
  const cached = memo.mathCache.get(key);
  if (cached !== undefined) return cached;
  if (memo.mathWorkUsed + estWork > NUMERIC_MATH_FOLD_WORK_BUDGET) return undefined;
  memo.mathWorkUsed += estWork;
  const res = compute();
  memo.mathCache.set(key, res);
  return res;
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

function isUnaryMinusExpression(expression: Extract<Expression, { kind: "binary" }>): boolean {
  return (
    expression.operator === "*" &&
    expression.left.kind === "literal" &&
    expression.left.value === -1
  );
}

function isNumericSqlType(t: InferredSqlType): t is NumericSqlType {
  return (
    t === "int2" ||
    t === "int4" ||
    t === "int8" ||
    t === "numeric" ||
    t === "float4" ||
    t === "float8"
  );
}

/**
 * PostgreSQL binary operator numeric type resolution (`+ - * /` vs `%`/`MOD`).
 * Cross-width float operators (`float48` / `float84`) promote any mixed `real` arithmetic
 * to `float8`; only `float4 op float4` remains `float4`. Untyped `NULL` or `unknown`
 * adopts the typed numeric operand (e.g. `1 + NULL` has type `int4`).
 */
function binaryNumericSqlType(
  left: InferredSqlType,
  right: InferredSqlType,
  operator: "+" | "-" | "*" | "/" | "%",
): NumericSqlType | undefined {
  if ((left === null || left === "unknown") && isNumericSqlType(right)) {
    if (operator === "%" && (right === "float4" || right === "float8")) return undefined;
    return right;
  }
  if ((right === null || right === "unknown") && isNumericSqlType(left)) {
    if (operator === "%" && (left === "float4" || left === "float8")) return undefined;
    return left;
  }
  if (!isNumericSqlType(left) || !isNumericSqlType(right)) return undefined;
  if (operator === "%") {
    if (left === "float4" || right === "float4" || left === "float8" || right === "float8") {
      return undefined;
    }
    if (left === "numeric" || right === "numeric") return "numeric";
    if (left === "int8" || right === "int8") return "int8";
    if (left === "int4" || right === "int4") return "int4";
    return "int2";
  }
  if (left === "float8" || right === "float8") return "float8";
  if (left === "float4" && right === "float4") return "float4";
  if (left === "float4" || right === "float4") return "float8";
  if (left === "numeric" || right === "numeric") return "numeric";
  if (left === "int8" || right === "int8") return "int8";
  if (left === "int4" || right === "int4") return "int4";
  return "int2";
}

/** PostgreSQL `select_common_type` for `CASE` and `COALESCE` (follows `IMPLICIT_CASTS`). */
function commonSqlType(left: ConstantSqlType, right: ConstantSqlType): ConstantSqlType | undefined {
  if (left === right) return left;
  if (isNumericSqlType(left) && isNumericSqlType(right)) {
    const rank: Record<NumericSqlType, number> = {
      int2: 1,
      int4: 2,
      int8: 3,
      numeric: 4,
      float4: 5,
      float8: 6,
    };
    return rank[left] >= rank[right] ? left : right;
  }
  return undefined;
}

function parseCastTarget(target: Expression | undefined): CastTargetInfo | undefined {
  if (target?.kind !== "literal") return undefined;
  const declared = target.declaredTypeName;
  const raw = typeof target.value === "string" ? target.value : "";
  const targetName = declared ?? raw;
  if (targetName === "smallint") return { sqlType: "int2" };
  if (targetName === "integer" || targetName === "number-integer") return { sqlType: "int4" };
  if (targetName === "bigint" || targetName === "number-bigint") return { sqlType: "int8" };
  if (targetName === "real") return { sqlType: "float4" };
  if (targetName === "double precision" || targetName === "number") return { sqlType: "float8" };
  if (targetName === "numeric" || targetName === "decimal" || raw === "numeric::") {
    return { sqlType: "numeric" };
  }
  if (raw.startsWith("numeric:!")) {
    return { sqlType: "numeric", invalid: true };
  }
  if (raw.startsWith("numeric:")) {
    const [, pText = "", sText = ""] = raw.split(":");
    const precision = pText === "" ? undefined : Number(pText);
    const scale = sText === "" ? undefined : Number(sText);
    if (
      (precision !== undefined && !Number.isSafeInteger(precision)) ||
      (scale !== undefined && !Number.isSafeInteger(scale))
    ) {
      return { sqlType: "numeric", invalid: true };
    }
    return {
      sqlType: "numeric",
      ...(precision === undefined ? {} : { precision }),
      ...(scale === undefined ? {} : { scale }),
    };
  }
  if (targetName === "boolean") return { sqlType: "bool" };
  if (targetName === "string" || targetName === "text") {
    const dl = target.declaredLength;
    if (dl !== undefined) {
      return { sqlType: "text", maxLength: dl.length, fixedLength: dl.fixed };
    }
    return { sqlType: "text" };
  }
  return undefined;
}

function truncateCodePoints(text: string, maxLength: number): string {
  if (maxLength <= 0) return "";
  let count = 0;
  let i = 0;
  while (i < text.length && count < maxLength) {
    count++;
    if (
      (text.charCodeAt(i) & 0xfc00) === 0xd800 &&
      i + 1 < text.length &&
      (text.charCodeAt(i + 1) & 0xfc00) === 0xdc00
    ) {
      i += 2;
    } else {
      i += 1;
    }
  }
  return i >= text.length ? text : text.slice(0, i);
}

function sliceCodePoints(text: string, startCp: number, endCp?: number): string {
  if (endCp !== undefined && endCp <= startCp) return "";
  let cp = 0;
  let i = 0;
  let startUtf16: number | undefined;
  while (i < text.length) {
    if (cp === startCp) startUtf16 = i;
    if (endCp !== undefined && cp === endCp) {
      return startUtf16 === undefined ? "" : text.slice(startUtf16, i);
    }
    if (
      (text.charCodeAt(i) & 0xfc00) === 0xd800 &&
      i + 1 < text.length &&
      (text.charCodeAt(i + 1) & 0xfc00) === 0xdc00
    ) {
      i += 2;
    } else {
      i += 1;
    }
    cp++;
  }
  if (startUtf16 === undefined) return "";
  return text.slice(startUtf16);
}

function countCodePoints(text: string): number {
  let count = 0;
  for (let i = 0; i < text.length; i++) {
    count++;
    if (
      (text.charCodeAt(i) & 0xfc00) === 0xd800 &&
      i + 1 < text.length &&
      (text.charCodeAt(i + 1) & 0xfc00) === 0xdc00
    ) {
      i++;
    }
  }
  return count;
}

function countUtf8Bytes(text: string): number {
  let bytes = 0;
  for (let i = 0; i < text.length; i++) {
    const c = text.charCodeAt(i);
    if (c <= 0x7f) {
      bytes += 1;
    } else if (c <= 0x7ff) {
      bytes += 2;
    } else if (
      (c & 0xfc00) === 0xd800 &&
      i + 1 < text.length &&
      (text.charCodeAt(i + 1) & 0xfc00) === 0xdc00
    ) {
      bytes += 4;
      i++;
    } else {
      bytes += 3;
    }
  }
  return bytes;
}

function reverseCodePoints(text: string): string {
  const parts: string[] = [];
  for (let i = 0; i < text.length;) {
    const step =
      (text.charCodeAt(i) & 0xfc00) === 0xd800 &&
      i + 1 < text.length &&
      (text.charCodeAt(i + 1) & 0xfc00) === 0xdc00
        ? 2
        : 1;
    parts.push(text.slice(i, i + step));
    i += step;
  }
  parts.reverse();
  return parts.join("");
}

function trimCodePoints(
  text: string,
  chars: string,
  mode: "both" | "leading" | "trailing",
): string {
  if (text.length === 0 || chars.length === 0) return text;
  const charSet = new Set<number>();
  for (let i = 0; i < chars.length;) {
    const cp = chars.codePointAt(i);
    if (cp === undefined) break;
    charSet.add(cp);
    i += cp > 0xffff ? 2 : 1;
  }
  let start = 0;
  if (mode === "both" || mode === "leading") {
    while (start < text.length) {
      const cp = text.codePointAt(start);
      if (cp === undefined || !charSet.has(cp)) break;
      start += cp > 0xffff ? 2 : 1;
    }
  }
  let end = text.length;
  if (mode === "both" || mode === "trailing") {
    while (end > start) {
      const low = text.charCodeAt(end - 1);
      let cp: number;
      let step = 1;
      if (
        (low & 0xfc00) === 0xdc00 &&
        end - 2 >= start &&
        (text.charCodeAt(end - 2) & 0xfc00) === 0xd800
      ) {
        cp = ((text.charCodeAt(end - 2) - 0xd800) << 10) + (low - 0xdc00) + 0x10000;
        step = 2;
      } else {
        cp = low;
      }
      if (!charSet.has(cp)) break;
      end -= step;
    }
  }
  return text.slice(start, end);
}

function padCodePoints(text: string, targetLen: number, fill: string, left: boolean): string {
  if (targetLen <= 0) return "";
  const curLen = countCodePoints(text);
  if (curLen >= targetLen) return truncateCodePoints(text, targetLen);
  if (fill.length === 0) return text;
  const fillLen = countCodePoints(fill);
  const need = targetLen - curLen;
  const fullReps = Math.floor(need / fillLen);
  const rem = need % fillLen;
  const pad = fill.repeat(fullReps) + (rem > 0 ? truncateCodePoints(fill, rem) : "");
  return left ? pad + text : text + pad;
}

function asciiInitcap(text: string): string {
  let out = "";
  let inWord = false;
  for (let i = 0; i < text.length; i++) {
    const code = text.charCodeAt(i);
    const isUpper = code >= 65 && code <= 90;
    const isLower = code >= 97 && code <= 122;
    const isDigit = code >= 48 && code <= 57;
    if (isUpper || isLower) {
      if (!inWord) {
        out += isLower ? String.fromCharCode(code - 32) : text.charAt(i);
      } else {
        out += isUpper ? String.fromCharCode(code + 32) : text.charAt(i);
      }
      inWord = true;
    } else {
      out += text.charAt(i);
      inWord = isDigit;
    }
  }
  return out;
}

function isAsciiOnly(text: string): boolean {
  for (let i = 0; i < text.length; i++) {
    if (text.charCodeAt(i) > 0x7f) return false;
  }
  return true;
}

const MAX_CONST_TEXT_FOLD_LEN = 65536;

function compareCodePoints(a: string, b: string): number {
  let ia = 0;
  let ib = 0;
  while (ia < a.length && ib < b.length) {
    const ca = a.codePointAt(ia) ?? 0;
    const cb = b.codePointAt(ib) ?? 0;
    if (ca !== cb) return ca < cb ? -1 : 1;
    ia += ca > 0xffff ? 2 : 1;
    ib += cb > 0xffff ? 2 : 1;
  }
  return ia < a.length ? 1 : ib < b.length ? -1 : 0;
}

function isWithinNumericMathFoldBudget(dec: ExactDecimal): boolean {
  if (dec.scale > EXACT_DEC_MAX_DIGITS) return false;
  const abs = dec.coeff < 0n ? -dec.coeff : dec.coeff;
  return abs.toString().length <= EXACT_DEC_MAX_DIGITS;
}

function isExactDecimalAbsOne(dec: ExactDecimal): boolean {
  const abs = dec.coeff < 0n ? -dec.coeff : dec.coeff;
  return abs === 10n ** BigInt(dec.scale);
}

function isPowerNumericOverload(lType: InferredSqlType, rType: InferredSqlType): boolean {
  if (lType === "float4" || lType === "float8" || rType === "float4" || rType === "float8") {
    return false;
  }
  return lType === "numeric" || rType === "numeric";
}

function isExactDecimalNegative(dec: ExactDecimal): boolean {
  return dec.coeff < 0n;
}

function isExactDecimalZero(dec: ExactDecimal): boolean {
  return dec.coeff === 0n;
}

function isExactDecimalOddInt(dec: ExactDecimal): boolean {
  const unit = 10n ** BigInt(dec.scale);
  if (dec.coeff % unit !== 0n) return false;
  return (dec.coeff / unit) % 2n !== 0n;
}

function truncateExactDecimal(dec: ExactDecimal, scale: number): ExactDecimal | undefined {
  if (Math.abs(scale) > EXACT_DEC_MAX_DIGITS) return undefined;
  if (scale >= dec.scale) {
    const diff = scale - dec.scale;
    if (diff > EXACT_DEC_MAX_DIGITS) return undefined;
    return { coeff: dec.coeff * 10n ** BigInt(diff), scale };
  }
  if (scale >= 0) {
    const diff = dec.scale - scale;
    return { coeff: dec.coeff / 10n ** BigInt(diff), scale };
  }
  const shift = dec.scale - scale;
  if (shift > EXACT_DEC_MAX_DIGITS) return undefined;
  const q = dec.coeff / 10n ** BigInt(shift);
  return { coeff: q * 10n ** BigInt(-scale), scale: 0 };
}

function intFitsType(value: bigint, sqlType: "int2" | "int4" | "int8"): boolean {
  if (sqlType === "int2") return value >= INT2_MIN_BIG && value <= INT2_MAX_BIG;
  if (sqlType === "int4") return value >= INT4_MIN_BIG && value <= INT4_MAX_BIG;
  return value >= INT8_MIN_BIG && value <= INT8_MAX_BIG;
}

function isAsciiSpace(code: number): boolean {
  return code === 32 || (code >= 9 && code <= 13);
}

/** Strip only PostgreSQL C-locale ASCII whitespace (`[ \t\n\v\f\r]`) in O(N) time. */
function trimAsciiSpace(raw: string): string {
  let start = 0;
  let end = raw.length;
  while (start < end && isAsciiSpace(raw.charCodeAt(start))) start++;
  while (end > start && isAsciiSpace(raw.charCodeAt(end - 1))) end--;
  return start === 0 && end === raw.length ? raw : raw.slice(start, end);
}

function parseExactDecimal(raw: string): ExactDecimal | undefined {
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(
    trimAsciiSpace(raw),
  );
  if (match === null) return undefined;
  const sign = match[1] === "-" ? -1n : 1n;
  const whole = match[2] ?? "";
  const frac = match[3] ?? match[4] ?? "";
  const exp = match[5] !== undefined ? Number(match[5]) : 0;
  if (!Number.isSafeInteger(exp) || Math.abs(exp) > EXACT_DEC_MAX_DIGITS) return undefined;
  const digits = whole + frac;
  if (digits.length === 0 || digits.length > EXACT_DEC_MAX_DIGITS) return undefined;
  const rawScale = frac.length - exp;
  if (Math.abs(rawScale) > EXACT_DEC_MAX_DIGITS) return undefined;
  if (rawScale >= 0) {
    if (digits.length + rawScale > EXACT_DEC_MAX_DIGITS) return undefined;
    return { coeff: sign * BigInt(digits), scale: rawScale };
  }
  const zeros = -rawScale;
  if (digits.length + zeros > EXACT_DEC_MAX_DIGITS) return undefined;
  return { coeff: sign * BigInt(digits) * 10n ** BigInt(zeros), scale: 0 };
}

function exactDecimalToString(dec: ExactDecimal): string {
  const negative = dec.coeff < 0n;
  const digits = (negative ? -dec.coeff : dec.coeff).toString();
  const sign = negative ? "-" : "";
  if (dec.scale === 0) return `${sign}${digits}`;
  if (digits.length <= dec.scale) {
    return `${sign}0.${"0".repeat(dec.scale - digits.length)}${digits}`;
  }
  const split = digits.length - dec.scale;
  return `${sign}${digits.slice(0, split)}.${digits.slice(split)}`;
}

function roundExactDecimalToBigInt(dec: ExactDecimal): bigint {
  if (dec.scale === 0) return dec.coeff;
  const factor = 10n ** BigInt(dec.scale);
  const negative = dec.coeff < 0n;
  const abs = negative ? -dec.coeff : dec.coeff;
  const q = abs / factor;
  const r = abs % factor;
  const rounded = r * 2n >= factor ? q + 1n : q;
  return negative ? -rounded : rounded;
}

function applyNumericTypmod(
  dec: ExactDecimal,
  precision: number | undefined,
  scale: number | undefined,
): ExactDecimal | undefined {
  if (scale !== undefined && Math.abs(scale) > EXACT_DEC_MAX_DIGITS) return undefined;
  let coeff = dec.coeff;
  let curScale = dec.scale;
  if (scale !== undefined) {
    if (scale > curScale) {
      if (scale - curScale > EXACT_DEC_MAX_DIGITS) return undefined;
      coeff *= 10n ** BigInt(scale - curScale);
      curScale = scale;
    } else if (scale < curScale) {
      const shift = curScale - scale;
      if (shift > EXACT_DEC_MAX_DIGITS) return undefined;
      const factor = 10n ** BigInt(shift);
      const negative = coeff < 0n;
      const abs = negative ? -coeff : coeff;
      const q = abs / factor;
      const r = abs % factor;
      const rounded = r * 2n >= factor ? q + 1n : q;
      const signed = negative ? -rounded : rounded;
      if (scale < 0) {
        coeff = signed * 10n ** BigInt(-scale);
        curScale = 0;
      } else {
        coeff = signed;
        curScale = scale;
      }
    }
  }
  if (precision !== undefined) {
    const totalDigits = precision - (scale ?? 0) + curScale;
    const abs = coeff < 0n ? -coeff : coeff;
    if (totalDigits <= 0) {
      if (abs !== 0n) return undefined;
    } else {
      if (totalDigits > EXACT_DEC_MAX_DIGITS) return undefined;
      if (abs >= 10n ** BigInt(totalDigits)) return undefined;
    }
  }
  return { coeff, scale: curScale };
}

function leadingBase10000Digit(c: bigint, s: number): readonly [number, number] {
  if (c === 0n) return [0, 0];
  const a = c < 0n ? -c : c;
  const exponent = a.toString().length - 1 - s;
  const weight = Math.floor(exponent / 4);
  const shift = s + 4 * weight;
  const first = shift >= 0 ? a / 10n ** BigInt(shift) : a * 10n ** BigInt(-shift);
  return [weight, Number(first)];
}

/** PostgreSQL `select_div_scale` + half-away-from-zero division over `ExactDecimal`. */
function divideExactDecimal(a: ExactDecimal, b: ExactDecimal): ExactDecimal | undefined {
  if (b.coeff === 0n) return undefined;
  const [w1, d1] = leadingBase10000Digit(a.coeff, a.scale);
  const [w2, d2] = leadingBase10000Digit(b.coeff, b.scale);
  let qweight = w1 - w2;
  if (d1 <= d2) qweight -= 1;
  const rscale = Math.min(
    Math.max(NUMERIC_MIN_SIG_DIGITS - qweight * 4, a.scale, b.scale, 0),
    NUMERIC_MAX_DIV_SCALE,
  );
  const e = rscale - a.scale + b.scale;
  if (Math.abs(e) > EXACT_DEC_MAX_DIGITS) return undefined;
  const numerator = e >= 0 ? a.coeff * 10n ** BigInt(e) : a.coeff;
  const denominator = e < 0 ? b.coeff * 10n ** BigInt(-e) : b.coeff;
  const q = numerator / denominator;
  const r = numerator - q * denominator;
  const absR = r < 0n ? -r : r;
  const absD = denominator < 0n ? -denominator : denominator;
  const rounded = 2n * absR >= absD ? (numerator < 0n === denominator < 0n ? q + 1n : q - 1n) : q;
  return { coeff: rounded, scale: rscale };
}

/** Binary32 float adjacent to `f` in the direction of `toward`. */
function nextFloat32Value(f: number, toward: number): number {
  if (f === 0) return toward > 0 ? 2 ** -149 : -(2 ** -149);
  CONST_F32[0] = f;
  CONST_F32_BITS[0] = (CONST_F32_BITS[0] ?? 0) + (toward > f === f > 0 ? 1 : -1);
  return CONST_F32[0];
}

/** Exact sign of (`decimal text` - `finite binary64 d`). Returns `undefined` if out of cap. */
function compareDecimalTextToFloat64(text: string, d: number): number | undefined {
  if (Number.isNaN(d)) return -1;
  if (d === Infinity) return -1;
  if (d === -Infinity) return 1;
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(
    trimAsciiSpace(text),
  );
  if (match === null) return undefined;
  const sign = match[1] === "-" ? -1n : 1n;
  const whole = match[2] ?? "";
  const frac = match[3] ?? match[4] ?? "";
  const exp = match[5] !== undefined ? Number(match[5]) : 0;
  if (!Number.isSafeInteger(exp)) return undefined;
  const written = `${whole}${frac}`;
  let start = 0;
  while (start < written.length && written.charCodeAt(start) === 48) start++;
  let end = written.length;
  while (end > start && written.charCodeAt(end - 1) === 48) end--;
  const digits = written.slice(start, end);
  if (digits.length === 0) return d === 0 ? 0 : d > 0 ? -1 : 1;
  if (d === 0) return sign > 0n ? 1 : -1;
  const power = exp - frac.length + (written.length - end);
  if (Math.abs(power) > EXACT_DEC_MAX_DIGITS || digits.length > EXACT_DEC_MAX_DIGITS) {
    // Compare by order of magnitude when exponent is huge.
    if (sign < 0n && d > 0) return -1;
    if (sign > 0n && d < 0) return 1;
    const decOrder = power + digits.length - 1;
    const fltOrder = Math.floor(Math.log10(Math.abs(d)));
    if (decOrder !== fltOrder) {
      const magCmp = decOrder > fltOrder ? 1 : -1;
      return sign > 0n ? magCmp : -magCmp;
    }
    return undefined;
  }
  let left = BigInt(digits) * sign;
  CONST_F64_VIEW.setFloat64(0, d);
  const high = CONST_F64_VIEW.getUint32(0);
  const biased = (high >>> 20) & 0x7ff;
  let n = (BigInt(high & 0xfffff) << 32n) | BigInt(CONST_F64_VIEW.getUint32(4));
  if (biased !== 0) n |= 1n << 52n;
  let right = d < 0 ? -n : n;
  const k = (biased === 0 ? 1 : biased) - 1075;
  if (power >= 0) left *= 10n ** BigInt(power);
  else right *= 10n ** BigInt(-power);
  if (k >= 0) right <<= BigInt(k);
  else left <<= BigInt(-k);
  return left > right ? 1 : left < right ? -1 : 0;
}

/** Single-rounding decimal string -> IEEE 754 binary32 (`strtof` semantics, no double rounding). */
function singleRoundFloat32(text: string, parsed: number): number | undefined {
  const rounded = Math.fround(parsed);
  if (rounded === parsed || !Number.isFinite(parsed)) return rounded;
  const other = nextFloat32Value(rounded, parsed);
  const extent = (f: number) => (f === Infinity ? 2 ** 128 : f === -Infinity ? -(2 ** 128) : f);
  if ((extent(rounded) + extent(other)) / 2 !== parsed) return rounded;
  const side = compareDecimalTextToFloat64(text, parsed);
  if (side === undefined) return undefined;
  return side === 0 || side > 0 !== extent(other) > extent(rounded) ? rounded : other;
}

/** Parse PostgreSQL float text into `float4` or `float8`, catching overflow and underflow (`22003`). */
function parseFloatConstantText(raw: string, target: "float4" | "float8"): ConstantEval {
  const trimmed = trimAsciiSpace(raw);
  if (/^[+-]?nan$/i.test(trimmed)) {
    return { ok: true, val: { kind: "float", value: Number.NaN, sqlType: target } };
  }
  const infMatch = /^([+-]?)inf(?:inity)?$/i.exec(trimmed);
  if (infMatch !== null) {
    return {
      ok: true,
      val: {
        kind: "float",
        value: infMatch[1] === "-" ? -Infinity : Infinity,
        sqlType: target,
      },
    };
  }
  if (/^[+-]?0[xX]/.test(trimmed)) {
    return { ok: false, mayError: false };
  }
  const decMatch = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(trimmed);
  if (decMatch === null) return { ok: false, mayError: true };
  const whole = decMatch[2] ?? "";
  const frac = decMatch[3] ?? decMatch[4] ?? "";
  const nonzero = /[1-9]/.test(whole) || /[1-9]/.test(frac);
  const parsed = Number(trimmed);
  const out = target === "float4" ? singleRoundFloat32(trimmed, parsed) : parsed;
  if (out === undefined) return { ok: false, mayError: false };
  if (!Number.isFinite(out) || (nonzero && out === 0)) {
    return { ok: false, mayError: true };
  }
  return { ok: true, val: { kind: "float", value: out, sqlType: target } };
}

function parseRawNumericLiteralAsFloat(raw: string, target: "float4" | "float8"): ConstantEval {
  const fl = parseFloatConstantText(raw, target);
  if (fl.ok && fl.val.kind === "float" && Object.is(fl.val.value, -0)) {
    return { ok: true, val: { kind: "float", value: 0, sqlType: fl.val.sqlType } };
  }
  return fl;
}

function parsePgNumericText(raw: string): ExactDecimal | "22P02" | "uncapped" {
  const trimmed = trimAsciiSpace(raw);
  if (/^[+-]?0[xXoObB]/.test(trimmed)) {
    const hexMatch = /^([+-]?)0[xX]_?([0-9a-fA-F](?:_?[0-9a-fA-F])*)$/.exec(trimmed);
    if (hexMatch !== null) {
      const digits = (hexMatch[2] ?? "").replaceAll("_", "");
      if (digits.length > EXACT_DEC_MAX_DIGITS) return "uncapped";
      const val = BigInt(`0x${digits}`);
      return { coeff: hexMatch[1] === "-" ? -val : val, scale: 0 };
    }
    const octMatch = /^([+-]?)0[oO]_?([0-7](?:_?[0-7])*)$/.exec(trimmed);
    if (octMatch !== null) {
      const digits = (octMatch[2] ?? "").replaceAll("_", "");
      if (digits.length > EXACT_DEC_MAX_DIGITS) return "uncapped";
      const val = BigInt(`0o${digits}`);
      return { coeff: octMatch[1] === "-" ? -val : val, scale: 0 };
    }
    const binMatch = /^([+-]?)0[bB]_?([01](?:_?[01])*)$/.exec(trimmed);
    if (binMatch !== null) {
      const digits = (binMatch[2] ?? "").replaceAll("_", "");
      if (digits.length > EXACT_DEC_MAX_DIGITS) return "uncapped";
      const val = BigInt(`0b${digits}`);
      return { coeff: binMatch[1] === "-" ? -val : val, scale: 0 };
    }
    return "22P02";
  }
  if (
    !/^[+-]?(?:\d(?:_?\d)*(?:\.(?:\d(?:_?\d)*)?)?|\.\d(?:_?\d)*)(?:[eE][+-]?\d(?:_?\d)*)?$/.test(
      trimmed,
    )
  ) {
    return "22P02";
  }
  const dec = parseExactDecimal(trimmed.replaceAll("_", ""));
  return dec ?? "uncapped";
}

function roundFloatToBigInt(v: number): bigint | undefined {
  if (!Number.isFinite(v)) return undefined;
  if (Math.abs(v) < 2 ** 52) {
    const floored = Math.floor(v);
    const rounded =
      v - floored === 0.5 ? (floored % 2 === 0 ? floored : floored + 1) : Math.round(v);
    return BigInt(rounded);
  }
  if (v < -9223372036854775808 || v >= 9223372036854775808) return undefined;
  return BigInt(v);
}

/**
 * PostgreSQL `float4_numeric` (`FLT_DIG = 6`) / `float8_numeric` (`DBL_DIG = 15`) conversion
 * with exact ties-to-even midpoint adjustment and trailing-zero stripping (`%.*g` semantics).
 */
function floatToExactDecimal(x: number, significant: 6 | 15): ExactDecimal | undefined {
  if (!Number.isFinite(x)) return undefined;
  const magnitude = Math.abs(x);
  if (magnitude === 0) return { coeff: 0n, scale: 0 };
  const [mantissa = "0", exponentText] = magnitude.toPrecision(significant).split("e");
  const exponent = exponentText === undefined ? 0 : Number(exponentText);
  if (!Number.isSafeInteger(exponent) || Math.abs(exponent) > EXACT_DEC_MAX_DIGITS) {
    return undefined;
  }
  const [whole = "0", fraction = ""] = mantissa.split(".");
  let coeff = BigInt(whole + fraction);
  let scale = fraction.length - exponent;
  if (coeff % 2n !== 0n) {
    const midpoint = (2n * coeff - 1n) * 5n;
    const places = scale + 1;
    if (places <= 0) {
      if (
        -places <= EXACT_DEC_MAX_DIGITS &&
        Number.isInteger(magnitude) &&
        BigInt(magnitude) === midpoint * 10n ** BigInt(-places)
      ) {
        coeff--;
      }
    } else if (places <= EXACT_DEC_MAX_DIGITS) {
      const fives = 5n ** BigInt(places);
      if (midpoint % fives === 0n && Number(midpoint / fives) * 2 ** -places === magnitude) {
        coeff--;
      }
    }
  }
  while (scale > 0 && coeff % 10n === 0n) {
    coeff /= 10n;
    scale--;
  }
  if (scale < 0) {
    if (-scale > EXACT_DEC_MAX_DIGITS) return undefined;
    coeff *= 10n ** BigInt(-scale);
    scale = 0;
  }
  return { coeff: x < 0 ? -coeff : coeff, scale };
}

function toExactDecimal(val: ConstantValue): ExactDecimal | undefined {
  if (val.kind === "numeric") return val.value;
  if (val.kind === "int") return { coeff: val.value, scale: 0 };
  if (val.kind === "float") {
    return floatToExactDecimal(val.value, val.sqlType === "float4" ? 6 : 15);
  }
  return undefined;
}

function convertConstantToSqlType(
  val: ConstantValue,
  target: ConstantSqlType,
  precision?: number,
  scale?: number,
  maxLength?: number,
  fixedLength?: boolean,
): ConstantEval {
  if (val.kind === "null") return { ok: true, val: { kind: "null", sqlType: target } };
  if (target === "int2" || target === "int4" || target === "int8") {
    let big: bigint | undefined;
    if (val.kind === "int") {
      big = val.value;
    } else if (val.kind === "numeric") {
      big = roundExactDecimalToBigInt(val.value);
    } else if (val.kind === "float") {
      big = roundFloatToBigInt(val.value);
    } else if (val.kind === "text") {
      const bits = target === "int2" ? 16 : target === "int4" ? 32 : 64;
      const parsed = integerInput(val.value, bits);
      if (typeof parsed !== "bigint") return { ok: false, mayError: true };
      big = parsed;
    } else if (target === "int4") {
      big = val.value ? 1n : 0n;
    } else {
      return { ok: false, mayError: true };
    }
    if (big === undefined || !intFitsType(big, target)) return { ok: false, mayError: true };
    return { ok: true, val: { kind: "int", value: big, sqlType: target } };
  }
  if (target === "numeric") {
    let dec: ExactDecimal | undefined;
    if (val.kind === "numeric") {
      dec = val.value;
    } else if (val.kind === "int") {
      dec = { coeff: val.value, scale: 0 };
    } else if (val.kind === "float") {
      if (!Number.isFinite(val.value)) return { ok: false, mayError: false };
      dec = floatToExactDecimal(val.value, val.sqlType === "float4" ? 6 : 15);
      if (dec === undefined) return { ok: false, mayError: false };
    } else if (val.kind === "text") {
      const trimmed = trimAsciiSpace(val.value);
      if (/^[+-]?(?:nan|inf(?:inity)?)$/i.test(trimmed)) return { ok: false, mayError: false };
      const parsed = parsePgNumericText(trimmed);
      if (parsed === "22P02") return { ok: false, mayError: true };
      if (parsed === "uncapped") return { ok: false, mayError: false };
      dec = parsed;
    } else {
      return { ok: false, mayError: true };
    }
    const checked = applyNumericTypmod(dec, precision, scale);
    if (checked === undefined) return { ok: false, mayError: true };
    const typmod =
      precision !== undefined || scale !== undefined
        ? `${String(precision ?? "")}:${String(scale ?? "")}`
        : undefined;
    return {
      ok: true,
      val: {
        kind: "numeric",
        value: checked,
        sqlType: "numeric",
        ...(typmod === undefined ? {} : { typmod }),
      },
    };
  }
  if (target === "float4" || target === "float8") {
    if (val.kind === "float") {
      if (target === "float8" || val.sqlType === "float4") {
        return { ok: true, val: { kind: "float", value: val.value, sqlType: target } };
      }
      if (!Number.isFinite(val.value)) {
        return { ok: true, val: { kind: "float", value: val.value, sqlType: "float4" } };
      }
      const f32 = Math.fround(val.value);
      if (val.value !== 0 && (!Number.isFinite(f32) || f32 === 0)) {
        return { ok: false, mayError: true };
      }
      return { ok: true, val: { kind: "float", value: f32, sqlType: "float4" } };
    }
    if (val.kind === "int") {
      const str = val.value.toString();
      const parsed = Number(str);
      const out = target === "float4" ? singleRoundFloat32(str, parsed) : parsed;
      if (out === undefined) return { ok: false, mayError: false };
      return { ok: true, val: { kind: "float", value: out, sqlType: target } };
    }
    if (val.kind === "numeric") {
      if (val.value.coeff === 0n) {
        return { ok: true, val: { kind: "float", value: 0, sqlType: target } };
      }
      const str = exactDecimalToString(val.value);
      const parsed = Number(str);
      const out = target === "float4" ? singleRoundFloat32(str, parsed) : parsed;
      if (out === undefined) return { ok: false, mayError: false };
      if (!Number.isFinite(out) || out === 0) return { ok: false, mayError: true };
      return { ok: true, val: { kind: "float", value: out, sqlType: target } };
    }
    if (val.kind === "text") {
      return parseFloatConstantText(val.value, target);
    }
    return { ok: false, mayError: true };
  }
  if (target === "bool") {
    if (val.kind === "bool") return { ok: true, val };
    if (val.kind === "int" && val.sqlType === "int4") {
      return { ok: true, val: { kind: "bool", value: val.value !== 0n, sqlType: "bool" } };
    }
    if (val.kind === "text") {
      const w = trimAsciiSpace(val.value).toLowerCase();
      if (["t", "tr", "tru", "true", "y", "ye", "yes", "on", "1"].includes(w)) {
        return { ok: true, val: { kind: "bool", value: true, sqlType: "bool" } };
      }
      if (["f", "fa", "fal", "fals", "false", "n", "no", "of", "off", "0"].includes(w)) {
        return { ok: true, val: { kind: "bool", value: false, sqlType: "bool" } };
      }
      return { ok: false, mayError: true };
    }
    return { ok: false, mayError: true };
  }
  if (val.kind === "text") {
    if (fixedLength === true) return { ok: false, mayError: false };
    if (maxLength !== undefined) {
      return {
        ok: true,
        val: {
          kind: "text",
          value: truncateCodePoints(val.value, maxLength),
          sqlType: "text",
          typmod: `varchar:${String(maxLength)}`,
        },
      };
    }
    return { ok: true, val: { kind: "text", value: val.value, sqlType: "text" } };
  }
  return { ok: false, mayError: false };
}

type ConstantCompareResult =
  { readonly ok: true; readonly cmp: number } | { readonly ok: false; readonly mayError: boolean };

function compareConstantValuesResult(l: ConstantValue, r: ConstantValue): ConstantCompareResult {
  // Untyped string literal (`unknown`) coerces to the typed operand's type (PostgreSQL rules).
  if (l.kind === "text" && l.unknown === true && r.kind !== "text" && r.kind !== "null") {
    const conv = convertConstantToSqlType(l, r.sqlType);
    if (!conv.ok) return conv;
    return compareConstantValuesResult(conv.val, r);
  }
  if (r.kind === "text" && r.unknown === true && l.kind !== "text" && l.kind !== "null") {
    const conv = convertConstantToSqlType(r, l.sqlType);
    if (!conv.ok) return conv;
    return compareConstantValuesResult(l, conv.val);
  }
  if (l.kind === "bool" && r.kind === "bool") {
    return { ok: true, cmp: l.value === r.value ? 0 : l.value ? 1 : -1 };
  }
  if (l.kind === "text" && r.kind === "text") {
    return { ok: true, cmp: compareCodePoints(l.value, r.value) };
  }
  if (l.kind === "int" && r.kind === "int") {
    return { ok: true, cmp: l.value < r.value ? -1 : l.value > r.value ? 1 : 0 };
  }
  if ((l.kind === "int" || l.kind === "numeric") && (r.kind === "int" || r.kind === "numeric")) {
    const ld = toExactDecimal(l);
    const rd = toExactDecimal(r);
    if (ld === undefined || rd === undefined) return { ok: false, mayError: false };
    const maxScale = Math.max(ld.scale, rd.scale);
    if (maxScale - Math.min(ld.scale, rd.scale) > EXACT_DEC_MAX_DIGITS) {
      return { ok: false, mayError: false };
    }
    const lc = ld.coeff * 10n ** BigInt(maxScale - ld.scale);
    const rc = rd.coeff * 10n ** BigInt(maxScale - rd.scale);
    return { ok: true, cmp: lc < rc ? -1 : lc > rc ? 1 : 0 };
  }
  // Mixed float vs int/numeric: PostgreSQL converts the exact operand to `float8` (`float48`/`float84`/`float8`).
  if (
    (l.kind === "float" || r.kind === "float") &&
    (l.kind === "float" || l.kind === "int" || l.kind === "numeric") &&
    (r.kind === "float" || r.kind === "int" || r.kind === "numeric")
  ) {
    const lf =
      l.kind === "float" ? { ok: true as const, val: l } : convertConstantToSqlType(l, "float8");
    if (!lf.ok) return lf;
    const rf =
      r.kind === "float" ? { ok: true as const, val: r } : convertConstantToSqlType(r, "float8");
    if (!rf.ok) return rf;
    if (lf.val.kind !== "float" || rf.val.kind !== "float") {
      return { ok: false, mayError: false };
    }
    const lNaN = Number.isNaN(lf.val.value);
    const rNaN = Number.isNaN(rf.val.value);
    if (lNaN || rNaN) return { ok: true, cmp: lNaN && rNaN ? 0 : lNaN ? 1 : -1 };
    return {
      ok: true,
      cmp: lf.val.value < rf.val.value ? -1 : lf.val.value > rf.val.value ? 1 : 0,
    };
  }
  return { ok: false, mayError: false };
}

function compareConstantValues(l: ConstantValue, r: ConstantValue): number | undefined {
  const res = compareConstantValuesResult(l, r);
  return res.ok ? res.cmp : undefined;
}

function isZeroConstantValue(val: ConstantValue): boolean {
  if (val.kind === "int") return val.value === 0n;
  if (val.kind === "numeric") return val.value.coeff === 0n;
  if (val.kind === "float") return val.value === 0;
  if (val.kind === "text" && val.unknown === true) {
    const conv = convertConstantToSqlType(val, "numeric");
    return conv.ok && conv.val.kind === "numeric" && conv.val.value.coeff === 0n;
  }
  return false;
}

function literalSqlType(expr: Extract<Expression, { kind: "literal" }>): InferredSqlType {
  if (expr.value === null) return null;
  if (expr.sqlDomain?.kind === "numeric" && expr.exactText !== undefined) {
    if (/^\d+$/.test(expr.exactText)) {
      const b = BigInt(expr.exactText);
      if (b <= INT4_MAX_BIG) return "int4";
      if (b <= INT8_MAX_BIG) return "int8";
    }
    return "numeric";
  }
  if (expr.internalSqlValue === true) return undefined;
  if (typeof expr.value === "boolean") return "bool";
  if (typeof expr.value === "string") return "unknown";
  if (typeof expr.value === "number") {
    if (expr.decimal === true || !Number.isInteger(expr.value)) return "numeric";
    return expr.value >= INT32_MIN && expr.value <= INT32_MAX ? "int4" : "int8";
  }
  return undefined;
}

type CommonBranchResolution =
  | { readonly ok: true; readonly sqlType: ConstantSqlType | null }
  | { readonly ok: false; readonly mayError: boolean };

function resolveCommonBranchType(
  outputs: readonly Expression[],
  memo: ConstEvalMemo,
): CommonBranchResolution {
  let common: ConstantSqlType | null = null;
  let sawUnknown = false;
  for (const out of outputs) {
    const t = inferConstantSqlType(out, memo);
    if (t === null) continue;
    if (t === "unknown") {
      sawUnknown = true;
      continue;
    }
    if (t === undefined) return { ok: false, mayError: false };
    if (common === null) {
      common = t;
    } else {
      const next = commonSqlType(common, t);
      if (next === undefined) return { ok: false, mayError: true };
      common = next;
    }
  }
  if (common === null && sawUnknown) common = "text";
  if (common !== null && sawUnknown) {
    // PostgreSQL validates every untyped string literal branch against the resolved common type.
    for (const out of outputs) {
      const unwrapped = unwrapGuardedExpression(out);
      if (
        unwrapped.kind === "literal" &&
        typeof unwrapped.value === "string" &&
        unwrapped.internalSqlValue !== true
      ) {
        const checked = convertConstantToSqlType(
          { kind: "text", value: unwrapped.value, sqlType: "text", unknown: true },
          common,
        );
        if (!checked.ok && checked.mayError) return { ok: false, mayError: true };
      }
    }
  }
  return { ok: true, sqlType: common };
}

type LogOperandKind =
  | "null"
  | "nan"
  | "pos_inf"
  | "neg_inf"
  | "non_pos"
  | "unit_open"
  | "one"
  | "gt_one"
  | "non_null_finite"
  | "unknown";

function isPositiveNotOneKind(k: LogOperandKind): boolean {
  return k === "unit_open" || k === "gt_one";
}

function isPositiveFiniteKind(k: LogOperandKind): boolean {
  return k === "unit_open" || k === "one" || k === "gt_one";
}

function isKnownFiniteNumericKind(k: LogOperandKind): boolean {
  return (
    k === "non_pos" || k === "unit_open" || k === "one" || k === "gt_one" || k === "non_null_finite"
  );
}

function exactDecimalIntegerValue(dec: ExactDecimal): bigint | undefined {
  if (dec.scale === 0) return dec.coeff;
  const unit = 10n ** BigInt(dec.scale);
  if (dec.coeff % unit !== 0n) return undefined;
  return dec.coeff / unit;
}

const STRICT_FINITE_NUMERIC_FNS = new Set(["ROUND", "FLOOR", "CEIL", "TRUNC", "SIGN"]);

const STRICT_STRING_TO_INT_FNS = new Set([
  "LENGTH",
  "CHAR_LENGTH",
  "CHARACTER_LENGTH",
  "OCTET_LENGTH",
  "BIT_LENGTH",
  "ASCII",
]);

function classifyNumericSpecialText(raw: string): "nan" | "pos_inf" | "neg_inf" | undefined {
  const trimmed = trimAsciiSpace(raw);
  if (/^[+-]?nan$/i.test(trimmed)) return "nan";
  const infMatch = /^([+-]?)inf(?:inity)?$/i.exec(trimmed);
  if (infMatch !== null) return infMatch[1] === "-" ? "neg_inf" : "pos_inf";
  return undefined;
}

function classifyConstantNumericValue(val: ConstantValue): LogOperandKind {
  if (val.kind === "null") return "null";
  if (val.kind === "int") {
    if (val.value <= 0n) return "non_pos";
    if (val.value === 1n) return "one";
    return "gt_one";
  }
  if (val.kind === "numeric") {
    if (val.value.coeff <= 0n) return "non_pos";
    const unit = 10n ** BigInt(val.value.scale);
    if (val.value.coeff === unit) return "one";
    return val.value.coeff < unit ? "unit_open" : "gt_one";
  }
  if (val.kind === "float") {
    if (Number.isNaN(val.value)) return "nan";
    if (val.value === Infinity) return "pos_inf";
    if (val.value === -Infinity) return "neg_inf";
    if (val.value <= 0) return "non_pos";
    if (val.value === 1) return "one";
    return val.value < 1 ? "unit_open" : "gt_one";
  }
  if (val.kind === "text" && val.unknown === true) {
    const special = classifyNumericSpecialText(val.value);
    if (special !== undefined) return special;
    const conv = convertConstantToSqlType(val, "numeric");
    if (conv.ok) return classifyConstantNumericValue(conv.val);
  }
  return "unknown";
}

/**
 * Extracts a selected constant value from a `COALESCE` or `CASE` even when an untaken branch
 * has an unknown SQL type (e.g. a column `x`), without committing to a resolved SQL type.
 * Safe ONLY for type-invariant checks (zero divisor detection, finite/non-NULL LOG operand
 * classification) — never for division truncation or OR-branch deduplication.
 */
function tryEvalUntypedSelectedConstant(
  expression: Expression,
  memo: ConstEvalMemo,
): ConstantValue | undefined {
  const expr = unwrapGuardedExpression(expression);
  const direct = tryEvalSafeConstant(expr, memo);
  if (direct.ok) return direct.val;
  if (direct.mayError) return undefined;
  if (expr.kind === "call" && expr.name === "COALESCE") {
    for (const arg of expr.arguments) {
      const val = tryEvalUntypedSelectedConstant(arg, memo);
      if (val === undefined) return undefined;
      if (val.kind !== "null") return val;
    }
    return undefined;
  }
  if (expr.kind === "case") {
    for (const branch of expr.branches) {
      if (hasConstantErrorCandidate(branch.when, memo)) return undefined;
      const cond = tryEvalConstantBool(branch.when, memo);
      if (cond === undefined) return undefined;
      if (cond === false || cond === null) continue;
      return tryEvalUntypedSelectedConstant(branch.then, memo);
    }
    return expr.otherwise === undefined
      ? { kind: "null" }
      : tryEvalUntypedSelectedConstant(expr.otherwise, memo);
  }
  return undefined;
}

/**
 * Immutable, strict, infallible text-to-text functions whose arity and all-text arguments
 * guarantee a non-NULL text result whenever every argument is a proven non-NULL text constant.
 * Excludes STABLE functions (e.g. `CONCAT`) and fallible functions (e.g. `SUBSTR`, `SUBSTRING`).
 */
function isInfallibleStrictTextFn(name: string, arity: number): boolean {
  if (arity === 1) {
    return (
      name === "UPPER" ||
      name === "LOWER" ||
      name === "BTRIM" ||
      name === "LTRIM" ||
      name === "RTRIM" ||
      name === "TRIM" ||
      name === "REVERSE" ||
      name === "INITCAP"
    );
  }
  if (arity === 2) {
    return name === "BTRIM" || name === "LTRIM" || name === "RTRIM" || name === "TRIM";
  }
  if (arity === 3) {
    return name === "REPLACE";
  }
  return false;
}

function classifyTextNullability(
  expression: Expression,
  memo: ConstEvalMemo,
): "null" | "non_null" | "unknown" {
  const expr = unwrapGuardedExpression(expression);
  const ev = tryEvalSafeConstant(expr, memo);
  if (ev.ok) {
    if (ev.val.kind === "null") return "null";
    if (ev.val.kind === "text") return "non_null";
    return "unknown";
  }
  if (ev.mayError) return "unknown";
  if (expr.kind === "call" && isInfallibleStrictTextFn(expr.name, expr.arguments.length)) {
    let sawNull = false;
    let allNonNull = true;
    for (const arg of expr.arguments) {
      const argEv = tryEvalSafeConstant(arg, memo);
      if (argEv.ok) {
        if (argEv.val.kind === "null") {
          sawNull = true;
          continue;
        }
        if (argEv.val.kind === "text") continue;
        // Non-text constant argument (e.g. `REPLACE(NULL, 1, 'a')`) is a type error in PG.
        return "unknown";
      }
      if (argEv.mayError) return "unknown";
      const tk = classifyTextNullability(arg, memo);
      if (tk === "null") {
        sawNull = true;
        continue;
      }
      if (tk !== "non_null") allNonNull = false;
    }
    if (sawNull) return "null";
    return allNonNull ? "non_null" : "unknown";
  }
  if (
    expr.kind === "call" &&
    (expr.name === "LEFT" ||
      expr.name === "RIGHT" ||
      expr.name === "REPEAT" ||
      expr.name === "LPAD" ||
      expr.name === "RPAD") &&
    expr.arguments[0] !== undefined &&
    expr.arguments[1] !== undefined
  ) {
    const validArity =
      expr.name === "LPAD" || expr.name === "RPAD"
        ? expr.arguments.length === 2 || expr.arguments.length === 3
        : expr.arguments.length === 2;
    if (!validArity) return "unknown";
    const t0 = classifyTextNullability(expr.arguments[0], memo);
    if (t0 === "unknown") return "unknown";
    const a1 = tryEvalSafeConstant(expr.arguments[1], memo);
    if (!a1.ok) return "unknown";
    const n1: ConstantEval =
      a1.val.kind === "null"
        ? a1
        : a1.val.kind === "text" && a1.val.unknown === true
          ? convertConstantToSqlType(a1.val, "int4")
          : a1;
    if (!n1.ok) return "unknown";
    if (
      n1.val.kind !== "null" &&
      (n1.val.kind !== "int" || n1.val.sqlType === "int8" || !intFitsType(n1.val.value, "int4"))
    ) {
      return "unknown";
    }
    let t2: "null" | "non_null" | "unknown" = "non_null";
    if (expr.arguments[2] !== undefined) {
      t2 = classifyTextNullability(expr.arguments[2], memo);
      if (t2 === "unknown") return "unknown";
    }
    if (t0 === "null" || n1.val.kind === "null" || t2 === "null") return "null";
    if (
      (expr.name === "REPEAT" || expr.name === "LPAD" || expr.name === "RPAD") &&
      Number(n1.val.value) > MAX_CONST_TEXT_FOLD_LEN
    ) {
      return "unknown";
    }
    return "non_null";
  }
  return "unknown";
}

function classifyLogOperand(expression: Expression, memo: ConstEvalMemo): LogOperandKind {
  const expr = unwrapGuardedExpression(expression);
  const ev = tryEvalSafeConstant(expr, memo);
  if (ev.ok) return classifyConstantNumericValue(ev.val);
  if (ev.mayError) return "unknown";
  const selected = tryEvalUntypedSelectedConstant(expr, memo);
  if (selected !== undefined) return classifyConstantNumericValue(selected);
  if (isUnfoldedZeroConstant(expr, memo)) return "non_pos";
  if (expr.kind === "call") {
    if (expr.name === "CAST" && expr.arguments[0] !== undefined) {
      const info = parseCastTarget(expr.arguments[1]);
      if (info !== undefined && info.invalid !== true && info.sqlType === "numeric") {
        const inner = tryEvalSafeConstant(expr.arguments[0], memo);
        if (inner.ok && inner.val.kind === "text") {
          const special = classifyNumericSpecialText(inner.val.value);
          if (special !== undefined) return special;
        }
        if (inner.ok && inner.val.kind === "float") {
          return classifyConstantNumericValue(inner.val);
        }
      }
      return "unknown";
    }
    if (STRICT_STRING_TO_INT_FNS.has(expr.name) && expr.arguments[0] !== undefined) {
      const tk = classifyTextNullability(expr.arguments[0], memo);
      if (tk === "null") return "null";
      if (tk === "non_null") return "non_null_finite";
      return "unknown";
    }
    if (expr.name === "SQRT" && expr.arguments.length === 1 && expr.arguments[0] !== undefined) {
      const k = classifyLogOperand(expr.arguments[0], memo);
      if (k === "null") return "null";
      if (k === "nan") return "nan";
      if (k === "pos_inf") return "pos_inf";
      if (k === "one") return "one";
      if (k === "gt_one" || k === "unit_open") return "non_null_finite";
      return "unknown";
    }
    if (
      (expr.name === "LN" || expr.name === "LOG10" || expr.name === "LOG") &&
      expr.arguments[0] !== undefined
    ) {
      if (expr.name === "LOG" && expr.arguments.length >= 2 && expr.arguments[1] !== undefined) {
        const bk = classifyLogOperand(expr.arguments[0], memo);
        const xk = classifyLogOperand(expr.arguments[1], memo);
        if (bk === "null" || xk === "null") return "null";
        if (bk === "unknown" || xk === "unknown") return "unknown";
        if (bk === "nan" || xk === "nan") return "nan";
        if (bk === "one" && xk === "pos_inf") return "pos_inf";
        if (isPositiveNotOneKind(bk) && isPositiveFiniteKind(xk)) {
          if (xk === "one") return "non_pos";
          if ((bk === "gt_one" && xk === "unit_open") || (bk === "unit_open" && xk === "gt_one")) {
            return "non_pos";
          }
          const bEv = tryEvalSafeConstant(expr.arguments[0], memo);
          const xEv = tryEvalSafeConstant(expr.arguments[1], memo);
          if (bEv.ok && xEv.ok && compareConstantValues(bEv.val, xEv.val) === 0) {
            return "one";
          }
          return "non_null_finite";
        }
        return "unknown";
      }
      const k = classifyLogOperand(expr.arguments[0], memo);
      if (k === "null") return "null";
      if (k === "nan") return "nan";
      if (k === "pos_inf") return "pos_inf";
      if (k === "one" || k === "unit_open") return "non_pos";
      if (k === "gt_one") {
        if (expr.name !== "LN") {
          const ev = tryEvalSafeConstant(expr.arguments[0], memo);
          if (
            ev.ok &&
            compareConstantValues(ev.val, { kind: "int", value: 10n, sqlType: "int4" }) === 0
          ) {
            return "one";
          }
        }
        return "non_null_finite";
      }
      return "unknown";
    }
    if (
      expr.name === "POWER" &&
      expr.arguments.length === 2 &&
      expr.arguments[0] !== undefined &&
      expr.arguments[1] !== undefined
    ) {
      const ak = classifyLogOperand(expr.arguments[0], memo);
      const bk = classifyLogOperand(expr.arguments[1], memo);
      if (ak === "null" || bk === "null") return "null";
      if (ak === "unknown" || bk === "unknown") return "unknown";
      if (ak === "nan" || bk === "nan") return "nan";
      if (ak === "one" && isKnownFiniteNumericKind(bk)) return "one";
      const aEv = tryEvalSafeConstant(expr.arguments[0], memo);
      const bEv = tryEvalSafeConstant(expr.arguments[1], memo);
      if (aEv.ok && bEv.ok) {
        const isNumeric = isPowerNumericOverload(aEv.val.sqlType, bEv.val.sqlType);
        if (isNumeric) {
          const aDec = toExactDecimal(
            aEv.val.kind === "text" && aEv.val.unknown === true
              ? (() => {
                  const c = convertConstantToSqlType(aEv.val, "numeric");
                  return c.ok ? c.val : aEv.val;
                })()
              : aEv.val,
          );
          const bDec = toExactDecimal(
            bEv.val.kind === "text" && bEv.val.unknown === true
              ? (() => {
                  const c = convertConstantToSqlType(bEv.val, "numeric");
                  return c.ok ? c.val : bEv.val;
                })()
              : bEv.val,
          );
          if (aDec !== undefined && bDec !== undefined) {
            if (isExactDecimalZero(aDec)) {
              if (isExactDecimalNegative(bDec)) return "unknown";
              return isExactDecimalZero(bDec) ? "one" : "non_pos";
            }
            const intExp = exactDecimalIntegerValue(bDec);
            const bIsInt = intExp !== undefined;
            if (isExactDecimalNegative(aDec) && !bIsInt) return "unknown";
            if (isExactDecimalZero(bDec)) return "one";
            if (isExactDecimalAbsOne(aDec)) {
              return isExactDecimalNegative(aDec) && isExactDecimalOddInt(bDec) ? "non_pos" : "one";
            }
            const absA = aDec.coeff < 0n ? -aDec.coeff : aDec.coeff;
            const est = estimateNumericPowerLn(absA, aDec.scale, bDec.coeff, bDec.scale);
            if (est !== undefined) {
              const usesIntFastPath = intExp !== undefined && intFitsType(intExp, "int4");
              if (usesIntFastPath) {
                if (est.estLog10 >= NUMERIC_MAX_INTEGER_DIGITS) return "unknown";
              } else if (est.estLn >= PG_EXP_OVERFLOW_LN) {
                return "unknown";
              }
              const rscale = pgNumericDisplayScale(est.estLog10, aDec.scale, bDec.scale);
              if (est.estLog10 < -(rscale + 0.3011)) return "non_pos";
              if (est.estLog10 <= -(rscale + 0.3009)) return "non_null_finite";
              if (isExactDecimalNegative(aDec) && isExactDecimalOddInt(bDec)) return "non_pos";
              if (est.log10AbsLn < -(rscale + 0.3011)) return "one";
              if (est.log10AbsLn <= -(rscale + 0.3009)) return "non_null_finite";
              return est.sign > 0 ? "gt_one" : "unit_open";
            }
          }
          return "unknown";
        }
        const aFl =
          aEv.val.kind === "text" && aEv.val.unknown === true
            ? parseFloatConstantText(aEv.val.value, "float8")
            : convertConstantToSqlType(aEv.val, "float8");
        const bFl =
          bEv.val.kind === "text" && bEv.val.unknown === true
            ? parseFloatConstantText(bEv.val.value, "float8")
            : convertConstantToSqlType(bEv.val, "float8");
        if (aFl.ok && bFl.ok && aFl.val.kind === "float" && bFl.val.kind === "float") {
          const af = aFl.val.value;
          const bf = bFl.val.value;
          if (af === 0 && bf < 0) return "unknown";
          if (af < 0 && !Number.isInteger(bf)) return "unknown";
          const p = Math.pow(af, bf);
          if (Number.isFinite(p) && (p !== 0 || af === 0)) {
            if (p <= 0) return "non_pos";
            if (p === 1) return "one";
            return p < 1 ? "unit_open" : "gt_one";
          }
        }
      }
      return "unknown";
    }
    if (expr.name === "EXP" && expr.arguments.length === 1 && expr.arguments[0] !== undefined) {
      const k = classifyLogOperand(expr.arguments[0], memo);
      if (k === "null") return "null";
      if (k === "unknown") return "unknown";
      if (k === "nan") return "nan";
      if (k === "pos_inf") return "pos_inf";
      if (k === "neg_inf") return "non_pos";
      const ev = tryEvalSafeConstant(expr.arguments[0], memo);
      if (ev.ok && ev.val.kind !== "numeric") {
        const fl =
          ev.val.kind === "text" && ev.val.unknown === true
            ? parseFloatConstantText(ev.val.value, "float8")
            : convertConstantToSqlType(ev.val, "float8");
        if (fl.ok && fl.val.kind === "float") {
          const r = Math.exp(fl.val.value);
          if (Number.isFinite(r) && r !== 0) {
            if (r === 1) return "one";
            return r < 1 ? "unit_open" : "gt_one";
          }
        }
      }
      return "unknown";
    }
    if (STRICT_FINITE_NUMERIC_FNS.has(expr.name) && expr.arguments.length >= 1) {
      if ((expr.name === "ROUND" || expr.name === "TRUNC") && expr.arguments.length >= 2) {
        const sArg = expr.arguments[1];
        if (sArg === undefined) return "unknown";
        const sType = inferConstantSqlType(sArg, memo);
        if (
          sType !== undefined &&
          sType !== null &&
          sType !== "unknown" &&
          sType !== "int2" &&
          sType !== "int4"
        ) {
          return "unknown";
        }
        const sEv = tryEvalSafeConstant(sArg, memo);
        if (!sEv.ok && sEv.mayError) return "unknown";
        if (sEv.ok && sEv.val.kind === "text" && sEv.val.unknown === true) {
          if (!convertConstantToSqlType(sEv.val, "int4").ok) return "unknown";
        }
      } else if (expr.name === "TRUNC" && expr.arguments[0] !== undefined) {
        const aType = inferConstantSqlType(expr.arguments[0], memo);
        if (aType === null || aType === "unknown") return "unknown";
      }
      const kinds = expr.arguments.map((arg) => classifyLogOperand(arg, memo));
      if (kinds.includes("null")) return "null";
      if (kinds.includes("unknown")) return "unknown";
      if (kinds.includes("nan")) return "nan";
      if (kinds.every(isKnownFiniteNumericKind)) {
        const k0 = kinds[0];
        if (expr.name === "SIGN" && expr.arguments.length === 1) {
          if (k0 !== undefined && isPositiveFiniteKind(k0)) return "one";
          return "non_null_finite";
        }
        if (expr.arguments.length === 1 && k0 !== undefined) {
          if (expr.name === "CEIL") {
            if (k0 === "unit_open" || k0 === "one") return "one";
            if (k0 === "gt_one") return "gt_one";
          } else if (expr.name === "FLOOR" || expr.name === "TRUNC") {
            if (k0 === "unit_open") return "non_pos";
            if (k0 === "one") return "one";
          } else if (expr.name === "ROUND") {
            if (k0 === "one") return "one";
          }
        }
        return "non_null_finite";
      }
      if (
        (expr.name === "ROUND" ||
          expr.name === "FLOOR" ||
          expr.name === "CEIL" ||
          expr.name === "TRUNC") &&
        kinds[0] === "pos_inf"
      ) {
        return "pos_inf";
      }
      if (
        (expr.name === "ROUND" ||
          expr.name === "FLOOR" ||
          expr.name === "CEIL" ||
          expr.name === "TRUNC") &&
        kinds[0] === "neg_inf"
      ) {
        return "neg_inf";
      }
      return "unknown";
    }
    if ((expr.name === "GREATEST" || expr.name === "LEAST") && expr.arguments.length >= 1) {
      const kinds = expr.arguments.map((arg) => classifyLogOperand(arg, memo));
      if (kinds.includes("unknown")) return "unknown";
      const nonNull = kinds.filter((k) => k !== "null");
      if (nonNull.length === 0) return "null";
      if (expr.name === "GREATEST") {
        if (nonNull.includes("nan")) return "nan";
        if (nonNull.includes("pos_inf")) return "pos_inf";
        if (nonNull.every((k) => k === "neg_inf")) return "neg_inf";
        if (nonNull.includes("gt_one")) return "gt_one";
        if (!nonNull.includes("non_null_finite")) {
          if (nonNull.includes("one")) return "one";
          if (nonNull.includes("unit_open")) return "unit_open";
          return "non_pos";
        }
        return "non_null_finite";
      }
      if (nonNull.every((k) => k === "nan")) return "nan";
      if (nonNull.includes("neg_inf")) return "neg_inf";
      if (nonNull.every((k) => k === "pos_inf" || k === "nan")) return "pos_inf";
      const finiteLeast = nonNull.filter((k) => k !== "pos_inf" && k !== "nan");
      if (finiteLeast.includes("non_pos")) return "non_pos";
      if (!finiteLeast.includes("non_null_finite")) {
        if (finiteLeast.includes("unit_open")) return "unit_open";
        if (finiteLeast.includes("one")) return "one";
        if (finiteLeast.every((k) => k === "gt_one")) return "gt_one";
      }
      return "non_null_finite";
    }
  }
  if (
    expr.kind === "binary" &&
    (expr.operator === "*" ||
      expr.operator === "+" ||
      expr.operator === "-" ||
      expr.operator === "/")
  ) {
    if (isUnfoldedZeroConstant(expr, memo)) {
      return "non_pos";
    }
    const mag = unfoldedNumericExpOrPowerMagnitude(expr, memo);
    if (mag !== undefined && mag.estLog10 > 0 && !isUnfoldedMagnitudeOverflow(mag)) {
      return mag.negative ? "non_pos" : "gt_one";
    }
  }
  return "unknown";
}

/**
 * PostgreSQL `NULLIF(a, b)` result type: the left operand type of the resolved `=` operator
 * (`transformAExprNullIf` in `parse_expr.c`).
 */
function nullifResultSqlType(
  left: InferredSqlType,
  right: InferredSqlType,
): ConstantSqlType | null | undefined {
  if (left === undefined || right === undefined) return undefined;
  if (left === null && right === null) return null;
  if (left === null || left === "unknown") {
    return right === null || right === "unknown" ? "text" : right;
  }
  if (right === null || right === "unknown") return left;
  if (left === right) return left;
  const isInt = (t: ConstantSqlType): boolean => t === "int2" || t === "int4" || t === "int8";
  if (isInt(left) && isInt(right)) return left;
  if (isNumericSqlType(left) && isNumericSqlType(right)) {
    if (left === "float4" || left === "float8") return left;
    if (right === "float4" || right === "float8") return "float8";
    return "numeric";
  }
  return undefined;
}

function rawNumericLiteralText(expression: Expression): string | undefined {
  const expr = unwrapGuardedExpression(expression);
  if (expr.kind === "literal" && expr.exactText !== undefined) return expr.exactText;
  if (expr.kind === "binary" && isUnaryMinusExpression(expr)) {
    const inner = rawNumericLiteralText(expr.right);
    if (inner === undefined) return undefined;
    return inner.startsWith("-") ? inner.slice(1) : `-${inner}`;
  }
  if (expr.kind === "call" && expr.name === "CAST" && expr.arguments[0] !== undefined) {
    const info = parseCastTarget(expr.arguments[1]);
    if (
      info !== undefined &&
      info.invalid !== true &&
      info.sqlType === "numeric" &&
      info.precision === undefined &&
      info.scale === undefined
    ) {
      return rawNumericLiteralText(expr.arguments[0]);
    }
  }
  return undefined;
}

function unfoldedNumericExpOrPowerMagnitude(
  expression: Expression,
  memo: ConstEvalMemo,
): UnfoldedNumericMagnitude | undefined {
  if (memo.magnitudes.has(expression)) return memo.magnitudes.get(expression);
  memo.magnitudes.set(expression, undefined);
  const computed = unfoldedNumericExpOrPowerMagnitudeUncached(expression, memo);
  memo.magnitudes.set(expression, computed);
  return computed;
}

function bigintGcd(a: bigint, b: bigint): bigint {
  let x = a < 0n ? -a : a;
  let y = b < 0n ? -b : b;
  while (y !== 0n) {
    const t = x % y;
    x = y;
    y = t;
  }
  return x;
}

function normalizeExactRational(
  exp10: number,
  numIn: bigint,
  denIn: bigint,
):
  | {
      readonly exp10: number;
      readonly exact: ExactNormalizedRational | undefined;
      readonly rawNum: bigint;
      readonly rawDen: bigint;
      readonly mantissa: number;
    }
  | undefined {
  if (!Number.isFinite(exp10) || numIn <= 0n || denIn <= 0n) return undefined;
  let num = numIn;
  let den = denIn;
  let e = exp10;
  const g0 = bigintGcd(num, den);
  num /= g0;
  den /= g0;
  const shift = num.toString().length - den.toString().length;
  if (shift > 0) {
    den *= 10n ** BigInt(shift);
    e += shift;
  } else if (shift < 0) {
    num *= 10n ** BigInt(-shift);
    e += shift;
  }
  while (num >= 10n * den) {
    den *= 10n;
    e += 1;
  }
  while (num < den) {
    num *= 10n;
    e -= 1;
  }
  const g = bigintGcd(num, den);
  num /= g;
  den /= g;
  const scaled = (num * 100_000_000_000_000_000n) / den;
  const mantissa = Math.min(9.999999999999998, Math.max(1, Number(scaled) / 1e17));
  const exact =
    num.toString(16).length <= MAX_EXACT_RATIONAL_HEX &&
    den.toString(16).length <= MAX_EXACT_RATIONAL_HEX
      ? { num, den }
      : undefined;
  return { exp10: e, exact, rawNum: num, rawDen: den, mantissa };
}

function powModBigInt(base: bigint, exp: bigint, mod: bigint): bigint {
  if (mod === 1n) return 0n;
  let result = 1n;
  let b = base % mod;
  let e = exp;
  while (e > 0n) {
    if ((e & 1n) !== 0n) result = (result * b) % mod;
    e >>= 1n;
    if (e > 0n) b = (b * b) % mod;
  }
  return result;
}

function combineRoundDirs(
  a: -1 | 0 | 1 | undefined,
  b: -1 | 0 | 1 | undefined,
): -1 | 0 | 1 | undefined {
  const ra = a ?? 0;
  const rb = b ?? 0;
  if (ra === 0) return rb;
  if (rb === 0) return ra;
  return ra === rb ? ra : undefined;
}

/**
 * Exact PostgreSQL base-10000 `(weight, firstDigit)` (`1 <= firstDigit <= 9999`), accounting for
 * exact offsets at arbitrary exponent distances (including borrows across `10000^k` and carries
 * across `10000^(k+1)`) and bounded negative rounding errors at exact digit boundaries.
 */
function nbaseWeightAndFirstDigit(mag: UnfoldedNumericMagnitude): {
  readonly weight: number;
  readonly firstDigit: number;
} {
  const w0 = Math.floor(mag.exp10 / 4);
  const mod = mag.exp10 - 4 * w0;
  if (mag.exact !== undefined) {
    const pMod = 10n ** BigInt(mod);
    const scaledNum = mag.exact.num * pMod;
    const den = mag.exact.den;
    const q = Number(scaledNum / den);
    const r = scaledNum - BigInt(q) * den;
    if (mag.offset !== undefined && mag.offset.num !== 0n) {
      const deltaExp = mag.offset.exp10 - 4 * w0;
      if (deltaExp < -4) {
        if (mag.offset.num < 0n) {
          const borrows =
            r === 0n ||
            comparePositiveScaledRatios(-mag.offset.num, mag.offset.den, deltaExp, r, den, 0) > 0;
          if (borrows) {
            return q > 1 ? { weight: w0, firstDigit: q - 1 } : { weight: w0 - 1, firstDigit: 9999 };
          }
          return { weight: w0, firstDigit: q };
        }
        const carries =
          comparePositiveScaledRatios(mag.offset.num, mag.offset.den, deltaExp, den - r, den, 0) >=
          0;
        if (carries) {
          return q < 9999 ? { weight: w0, firstDigit: q + 1 } : { weight: w0 + 1, firstDigit: 1 };
        }
        return { weight: w0, firstDigit: q };
      }
      if (deltaExp <= 16) {
        const totalNum =
          deltaExp >= 0
            ? scaledNum * mag.offset.den + mag.offset.num * 10n ** BigInt(deltaExp) * den
            : scaledNum * mag.offset.den * 10n ** BigInt(-deltaExp) + mag.offset.num * den;
        const totalDen =
          deltaExp >= 0 ? den * mag.offset.den : den * mag.offset.den * 10n ** BigInt(-deltaExp);
        if (totalNum > 0n) {
          const lead = totalNum / totalDen;
          if (lead >= 1n && lead < 10000n) {
            return { weight: w0, firstDigit: Number(lead) };
          }
          const norm = normalizeExactRational(4 * w0, totalNum, totalDen);
          if (norm !== undefined) {
            const w = Math.floor(norm.exp10 / 4);
            const m = norm.exp10 - 4 * w;
            const d = Number((norm.rawNum * 10n ** BigInt(m)) / norm.rawDen);
            return { weight: w, firstDigit: Math.min(9999, Math.max(1, d)) };
          }
        }
      }
    } else if (
      mag.roundDir !== undefined &&
      mag.roundDir < 0 &&
      r === 0n &&
      mag.roundErr !== undefined &&
      errBoundStrictlyLessThanRatio(mag.roundErr, q > 1 ? -4 * w0 : -(4 * w0 - 4), 1n, 1n)
    ) {
      return q > 1 ? { weight: w0, firstDigit: q - 1 } : { weight: w0 - 1, firstDigit: 9999 };
    }
    return { weight: w0, firstDigit: q };
  }
  for (const cb of [mag.compactBound, mag.compactBoundHi]) {
    if (cb?.exact === undefined) continue;
    const cw = Math.floor(cb.exp10 / 4);
    const cm = cb.exp10 - 4 * cw;
    const cScaled = cb.exact.num * 10n ** BigInt(cm);
    const cDen = cb.exact.den;
    const cq = Number(cScaled / cDen);
    const cr = cScaled - BigInt(cq) * cDen;
    const cDir = effectiveRoundDir(cb);
    if (cDir === 0) {
      return { weight: cw, firstDigit: cq };
    }
    const cErr = effectiveErrBound(cb);
    if (cErr !== undefined) {
      if (cDir > 0 && errBoundStrictlyLessThanRatio(cErr, -4 * cw, cDen - cr, cDen)) {
        return { weight: cw, firstDigit: cq };
      }
      if (cDir < 0) {
        if (cr > 0n && errBoundStrictlyLessThanRatio(cErr, -4 * cw, cr, cDen)) {
          return { weight: cw, firstDigit: cq };
        }
        if (
          cr === 0n &&
          errBoundStrictlyLessThanRatio(cErr, cq > 1 ? -4 * cw : -(4 * cw - 4), 1n, 1n)
        ) {
          return cq > 1 ? { weight: cw, firstDigit: cq - 1 } : { weight: cw - 1, firstDigit: 9999 };
        }
      }
    }
  }
  return {
    weight: w0,
    firstDigit: Math.min(9999, Math.max(1, Math.floor(mag.mantissa * Math.pow(10, mod) + 1e-12))),
  };
}

/** Verbatim PostgreSQL 18 `select_div_scale` (`numeric.c:10189-10248`), always capped at 1000. */
function pgSelectDivScale(lMag: UnfoldedNumericMagnitude, rMag: UnfoldedNumericMagnitude): number {
  const lhs = nbaseWeightAndFirstDigit(lMag);
  const rhs = nbaseWeightAndFirstDigit(rMag);
  let qweight = lhs.weight - rhs.weight;
  if (lhs.firstDigit <= rhs.firstDigit) {
    qweight -= 1;
  }
  const rscale = Math.max(16 - qweight * 4, lMag.rscale, rMag.rscale, 0);
  return Math.min(NUMERIC_MAX_DIV_SCALE, rscale);
}

/** Strips trailing decimal zeros in O(log digits) for folded values up to ~3100 decimal digits. */
function stripTrailingDecimalZerosFast(
  abs: bigint,
): { readonly coeff: bigint; readonly zeros: number } | undefined {
  if (abs <= 0n || abs.toString(16).length > FAST_STRIP_MAX_HEX) return undefined;
  let n = abs;
  let zeros = 0;
  for (let step = 2048; step >= 1; step >>= 1) {
    const p = 10n ** BigInt(step);
    if (n >= p && n % p === 0n) {
      n /= p;
      zeros += step;
    }
  }
  return { coeff: n, zeros };
}

function makeCompactOffset(
  numIn: bigint,
  denIn: bigint,
  exp10In = 0,
): ExactRationalOffset | undefined {
  if (denIn === 0n || !Number.isSafeInteger(exp10In)) return undefined;
  const num = denIn < 0n ? -numIn : numIn;
  const den = denIn < 0n ? -denIn : denIn;
  if (num === 0n) return { num: 0n, den: 1n, exp10: 0 };
  const absNum = num < 0n ? -num : num;
  const norm = normalizeExactRational(exp10In, absNum, den);
  if (norm?.exact === undefined) return undefined;
  return {
    num: num < 0n ? -norm.exact.num : norm.exact.num,
    den: norm.exact.den,
    exp10: norm.exp10,
  };
}

function addCompactOffsets(
  a: ExactRationalOffset | undefined,
  b: ExactRationalOffset | undefined,
): ExactRationalOffset | undefined {
  if (a === undefined || a.num === 0n) return b ?? { num: 0n, den: 1n, exp10: 0 };
  if (b === undefined || b.num === 0n) return a;
  const hi = a.exp10 >= b.exp10 ? a : b;
  const lo = a.exp10 >= b.exp10 ? b : a;
  const diff = hi.exp10 - lo.exp10;
  if (diff > 125) return undefined;
  const pow10 = 10n ** BigInt(diff);
  return makeCompactOffset(
    hi.num * lo.den * pow10 + lo.num * hi.den,
    hi.den * lo.den * pow10,
    hi.exp10,
  );
}

function magToCompactRational(mag: UnfoldedNumericMagnitude): ExactRationalOffset | undefined {
  if (mag.exact === undefined || mag.offset !== undefined || (mag.roundDir ?? 0) !== 0) {
    return undefined;
  }
  return makeCompactOffset(mag.exact.num, mag.exact.den, mag.exp10);
}

/** Compares positive `(numA / denA) * 10^expA` against `(numB / denB) * 10^expB`. */
function comparePositiveScaledRatios(
  numA: bigint,
  denA: bigint,
  expA: number,
  numB: bigint,
  denB: bigint,
  expB: number,
): -1 | 0 | 1 {
  const normA = normalizeExactRational(expA, numA, denA);
  const normB = normalizeExactRational(expB, numB, denB);
  if (normA === undefined || normB === undefined) return 0;
  if (normA.exp10 !== normB.exp10) return normA.exp10 > normB.exp10 ? 1 : -1;
  const lhs = normA.rawNum * normB.rawDen;
  const rhs = normB.rawNum * normA.rawDen;
  return lhs === rhs ? 0 : lhs > rhs ? 1 : -1;
}

function effectiveRoundDir(mag: UnfoldedNumericMagnitude): -1 | 0 | 1 {
  if (mag.offset !== undefined && mag.offset.num !== 0n) {
    return mag.offset.num > 0n ? 1 : -1;
  }
  return mag.roundDir ?? 0;
}

function makeErrBound(mantIn: number, exp10In: number): ScientificErrorBound | undefined {
  if (!Number.isFinite(mantIn) || !Number.isFinite(exp10In) || mantIn <= 0) return undefined;
  let m = mantIn * (1 + 1e-9);
  let e = exp10In;
  const adj = Math.floor(Math.log10(m));
  if (adj !== 0) {
    m /= Math.pow(10, adj);
    e += adj;
  }
  while (m >= 10) {
    m /= 10;
    e += 1;
  }
  while (m < 1) {
    m *= 10;
    e -= 1;
  }
  return { mant: m, exp10: e };
}

function rationalErrBound(
  numIn: bigint,
  den: bigint,
  exp10: number,
): ScientificErrorBound | undefined {
  const absNum = numIn < 0n ? -numIn : numIn;
  if (absNum === 0n || den <= 0n || !Number.isFinite(exp10)) return undefined;
  const shift = absNum.toString().length - den.toString().length;
  let num = absNum;
  let d = den;
  if (shift > 0) d *= 10n ** BigInt(shift);
  else if (shift < 0) num *= 10n ** BigInt(-shift);
  const scaled = (num * 100_000_000_000_000n) / d;
  const val = (Number(scaled) + 1) / 1e14;
  return makeErrBound(val, exp10 + shift);
}

/**
 * Exact BigInt check for `errBound.mant * 10^(errBound.exp10 + targetScale) < distNum / distDen`,
 * where `distNum > 0n`, `distDen > 0n`, and `errBound.mant` is normalized in `[1, 10)`.
 * Uses `ceil(mant * 10^12) / 10^12 >= mant` so float64 rounding can never underestimate the bound.
 */
function errBoundStrictlyLessThanRatio(
  errBound: ScientificErrorBound,
  targetScale: number,
  distNum: bigint,
  distDen: bigint,
): boolean {
  if (distNum <= 0n || distDen <= 0n) return false;
  const epsExp10 = errBound.exp10 + targetScale;
  if (epsExp10 >= 1 && distNum < 10n * distDen) return false;
  const denDigits = Math.ceil(distDen.toString(16).length * 1.20412) + 2;
  if (epsExp10 <= -(denDigits + 2)) return true;
  const shift = 12 - epsExp10;
  if (shift > 500 || shift < -100) return false;
  const mantScaled = BigInt(Math.ceil(errBound.mant * 1e12));
  if (shift >= 0) {
    return mantScaled * distDen < distNum * 10n ** BigInt(shift);
  }
  return mantScaled * distDen * 10n ** BigInt(-shift) < distNum;
}

function addErrBounds(
  a: ScientificErrorBound | undefined,
  b: ScientificErrorBound | undefined,
): ScientificErrorBound | undefined {
  if (a === undefined || b === undefined) return undefined;
  const hi = a.exp10 >= b.exp10 ? a : b;
  const lo = a.exp10 >= b.exp10 ? b : a;
  const diff = hi.exp10 - lo.exp10;
  const sumM = diff > 16 ? hi.mant * (1 + 1e-12) : hi.mant + lo.mant * Math.pow(10, -diff);
  return makeErrBound(sumM, hi.exp10);
}

function addPriorErrBound(
  inner: UnfoldedNumericMagnitude,
  stepErr: ScientificErrorBound | undefined,
): ScientificErrorBound | undefined {
  if (stepErr === undefined) return undefined;
  if (effectiveRoundDir(inner) === 0) return stepErr;
  return addErrBounds(effectiveErrBound(inner), stepErr);
}

function scaleErrBound(
  err: ScientificErrorBound,
  mag: UnfoldedNumericMagnitude,
): ScientificErrorBound | undefined {
  return makeErrBound(err.mant * mag.mantissa, err.exp10 + mag.exp10);
}

function effectiveErrBound(mag: UnfoldedNumericMagnitude): ScientificErrorBound | undefined {
  if ((mag.roundDir ?? 0) !== 0) return mag.roundErr;
  if (mag.offset !== undefined && mag.offset.num !== 0n) {
    return rationalErrBound(mag.offset.num, mag.offset.den, mag.offset.exp10);
  }
  return undefined;
}

function combineMulErrBound(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
  lDir: -1 | 0 | 1,
  rDir: -1 | 0 | 1,
): ScientificErrorBound | undefined {
  const lErr = effectiveErrBound(lMag);
  const rErr = effectiveErrBound(rMag);
  if (lDir !== 0 && rDir === 0) {
    return lErr !== undefined ? scaleErrBound(lErr, rMag) : undefined;
  }
  if (rDir !== 0 && lDir === 0) {
    return rErr !== undefined ? scaleErrBound(rErr, lMag) : undefined;
  }
  if (lDir !== 0 && rDir !== 0 && lErr !== undefined && rErr !== undefined) {
    const t1 = scaleErrBound(lErr, rMag);
    const t2 = scaleErrBound(rErr, lMag);
    const t3 = makeErrBound(lErr.mant * rErr.mant, lErr.exp10 + rErr.exp10);
    return addErrBounds(addErrBounds(t1, t2), t3);
  }
  return undefined;
}

function combineAddErrBound(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
  lDir: -1 | 0 | 1,
  rDir: -1 | 0 | 1,
): ScientificErrorBound | undefined {
  const lErr = effectiveErrBound(lMag);
  const rErr = effectiveErrBound(rMag);
  if (lDir !== 0 && rDir === 0) return lErr;
  if (rDir !== 0 && lDir === 0) return rErr;
  if (lDir !== 0 && rDir !== 0 && lErr !== undefined && rErr !== undefined) {
    return addErrBounds(lErr, rErr);
  }
  return undefined;
}

/**
 * Computes the exact fractional part `fNum / fDen` in `[0, 1)` of
 * `((exact.num / exact.den) * 10^exp10 + offset) * 10^scale` modulo `1`, for `exp10 + scale >= 0`.
 */
function fractionalPartMod1(
  exact: ExactNormalizedRational,
  exp10: number,
  offset: ExactRationalOffset | undefined,
  scale: number,
): { readonly num: bigint; readonly den: bigint } | undefined {
  const shift = exp10 + scale;
  if (shift < 0) return undefined;
  const r1 = (exact.num * powModBigInt(10n, BigInt(shift), exact.den)) % exact.den;
  if (offset === undefined || offset.num === 0n) {
    return { num: r1, den: exact.den };
  }
  const offShift = offset.exp10 + scale;
  let offNumMod: bigint;
  let offDen: bigint;
  if (offShift >= 0) {
    offDen = offset.den;
    const pMod = powModBigInt(10n, BigInt(offShift), offDen);
    offNumMod = (offset.num * pMod) % offDen;
  } else {
    if (-offShift > 100) return undefined;
    offDen = offset.den * 10n ** BigInt(-offShift);
    offNumMod = offset.num % offDen;
  }
  const cDen = exact.den * offDen;
  const cNum = r1 * offDen + offNumMod * exact.den;
  const fNum = ((cNum % cDen) + cDen) % cDen;
  const g = bigintGcd(fNum, cDen);
  return { num: fNum / g, den: cDen / g };
}

/**
 * Merges `mag.exact` and `mag.offset` into a single exact rational when they are within 100 orders
 * of magnitude and the merged rational fits `MAX_EXACT_RATIONAL_HEX`. Used lazily for divisors so
 * general arithmetic never bloats compact `(exact, offset)` representations eagerly.
 */
function absorbCompactOffset(mag: UnfoldedNumericMagnitude): UnfoldedNumericMagnitude | undefined {
  if (
    mag.exact === undefined ||
    (mag.roundDir ?? 0) !== 0 ||
    mag.offset === undefined ||
    mag.offset.num === 0n
  ) {
    return undefined;
  }
  const offDiff = mag.exp10 - mag.offset.exp10;
  if (offDiff < -10 || offDiff > 100) return undefined;
  const eNum = offDiff >= 0 ? mag.exact.num * 10n ** BigInt(offDiff) : mag.exact.num;
  const eDen = offDiff >= 0 ? mag.exact.den : mag.exact.den * 10n ** BigInt(-offDiff);
  const totNum = eNum * mag.offset.den + mag.offset.num * eDen;
  const totDen = eDen * mag.offset.den;
  if (totNum <= 0n) return undefined;
  const absorbed = normalizeExactRational(mag.offset.exp10, totNum, totDen);
  if (absorbed?.exact === undefined) return undefined;
  return {
    exp10: absorbed.exp10,
    mantissa: absorbed.mantissa,
    exact: absorbed.exact,
    exactExp10: true,
    estLog10: absorbed.exp10 + Math.log10(absorbed.mantissa),
    rscale: mag.rscale,
    negative: mag.negative,
  };
}

const TRUNCATED_BOUND_DEC_DIGITS = 110;
const TRUNCATED_BOUND_DENOM = 10n ** BigInt(TRUNCATED_BOUND_DEC_DIGITS);

/**
 * When a normalized exact rational exceeds `MAX_EXACT_RATIONAL_HEX` (100 hex digits), truncates
 * `(rawNum / rawDen) * 10^exp10` to 110 decimal digits (~92 hex digits) with tight rational
 * remainder errors. For exact inputs (`baseDir === 0`, `rem > 0`), emits BOTH strict endpoints
 * (`lo` with `roundDir = +1` and `hi` with `roundDir = -1`) so downstream arithmetic and rounding
 * preserve proofs on both sides of any boundary.
 */
function makeTruncatedCompactBounds(
  exp10: number,
  rawNum: bigint,
  rawDen: bigint,
  rscale: number,
  negative: boolean,
  roundDir: -1 | 0 | 1,
  cleanOffset: ExactRationalOffset | undefined,
  roundErr: ScientificErrorBound | undefined,
):
  | {
      readonly lo?: UnfoldedNumericMagnitude;
      readonly hi?: UnfoldedNumericMagnitude;
    }
  | undefined {
  let baseDir: -1 | 0 | 1 = roundDir;
  let baseErr: ScientificErrorBound | undefined = roundErr;
  if (baseDir === 0 && cleanOffset !== undefined) {
    baseDir = cleanOffset.num > 0n ? 1 : -1;
    baseErr = rationalErrBound(cleanOffset.num, cleanOffset.den, cleanOffset.exp10);
    if (baseErr === undefined) return undefined;
  }
  const scaled = rawNum * TRUNCATED_BOUND_DENOM;
  const q = scaled / rawDen;
  const rem = scaled - q * rawDen;
  const makeSide = (
    num: bigint,
    dir: -1 | 0 | 1,
    err: ScientificErrorBound | undefined,
  ): UnfoldedNumericMagnitude | undefined => {
    const res = makeExactUnfoldedMagnitude(
      exp10,
      num,
      TRUNCATED_BOUND_DENOM,
      rscale,
      negative,
      dir,
      undefined,
      err,
      false,
      false,
    );
    return res?.exact !== undefined ? res : undefined;
  };
  if (baseDir === 0) {
    if (rem === 0n) {
      const exact = makeSide(q, 0, undefined);
      return exact !== undefined ? { lo: exact } : undefined;
    }
    const loErr = rationalErrBound(rem, rawDen, exp10 - TRUNCATED_BOUND_DEC_DIGITS);
    const hiErr = rationalErrBound(rawDen - rem, rawDen, exp10 - TRUNCATED_BOUND_DEC_DIGITS);
    const lo = loErr !== undefined ? makeSide(q, 1, loErr) : undefined;
    const hi = hiErr !== undefined ? makeSide(q + 1n, -1, hiErr) : undefined;
    if (lo === undefined && hi === undefined) return undefined;
    return { ...(lo !== undefined ? { lo } : {}), ...(hi !== undefined ? { hi } : {}) };
  }
  if (baseDir > 0) {
    const truncErr =
      rem === 0n ? undefined : rationalErrBound(rem, rawDen, exp10 - TRUNCATED_BOUND_DEC_DIGITS);
    if (rem !== 0n && truncErr === undefined) return undefined;
    const loErr =
      baseErr === undefined
        ? undefined
        : truncErr === undefined
          ? baseErr
          : addErrBounds(baseErr, truncErr);
    const lo = makeSide(q, 1, loErr);
    return lo !== undefined ? { lo } : undefined;
  }
  if (baseErr === undefined) return undefined;
  const truncErr =
    rem === 0n
      ? undefined
      : rationalErrBound(rawDen - rem, rawDen, exp10 - TRUNCATED_BOUND_DEC_DIGITS);
  if (rem !== 0n && truncErr === undefined) return undefined;
  const hiErr = truncErr === undefined ? baseErr : addErrBounds(baseErr, truncErr);
  const hi = makeSide(rem === 0n ? q : q + 1n, -1, hiErr);
  return hi !== undefined ? { hi } : undefined;
}

/**
 * Converts a bounded upper-anchored magnitude (`roundDir < 0`, `true in [exact - roundErr, exact)`)
 * into a sound lower-anchored magnitude (`roundDir = +1`, `true in (lb, lb + lbErr]`) by stepping
 * down one unit above `roundErr` (clamped to `TRUNCATED_BOUND_DEC_DIGITS`).
 */
function shiftUpperBoundToLower(
  mag: UnfoldedNumericMagnitude,
): UnfoldedNumericMagnitude | undefined {
  if (
    mag.exact === undefined ||
    mag.offset !== undefined ||
    (mag.roundDir ?? 0) >= 0 ||
    mag.roundErr === undefined
  ) {
    return undefined;
  }
  const rawDelta = mag.exp10 - (mag.roundErr.exp10 + 1);
  if (rawDelta < 1) return undefined;
  const effDelta = Math.min(rawDelta, TRUNCATED_BOUND_DEC_DIGITS);
  const effStepExp = mag.exp10 - effDelta;
  const shiftPow = 10n ** BigInt(effDelta);
  const qStep = (mag.exact.num * shiftPow) / mag.exact.den;
  if (qStep <= 1n) return undefined;
  const lbErr = makeErrBound(2, effStepExp);
  if (lbErr === undefined) return undefined;
  const lb = makeExactUnfoldedMagnitude(
    mag.exp10,
    qStep - 1n,
    shiftPow,
    mag.rscale,
    mag.negative,
    1,
    undefined,
    lbErr,
    false,
    false,
  );
  return lb?.exact !== undefined ? lb : undefined;
}

function makeExactUnfoldedMagnitude(
  exp10: number,
  num: bigint,
  den: bigint,
  rscale: number,
  negative: boolean,
  roundDir: -1 | 0 | 1 = 0,
  offset?: ExactRationalOffset,
  roundErr?: ScientificErrorBound,
  allowRecenter = true,
  allowTruncate = true,
): UnfoldedNumericMagnitude | undefined {
  const norm = normalizeExactRational(exp10, num, den);
  if (norm === undefined) return undefined;
  const cleanOffset = offset !== undefined && offset.num !== 0n ? offset : undefined;
  // Keep `exp10` and `mantissa` normalized when `cleanOffset` is within 16 digits of `exp10`.
  let effMantissa = norm.mantissa;
  if (cleanOffset !== undefined) {
    const offDiff = norm.exp10 - cleanOffset.exp10;
    if (offDiff >= 0 && offDiff <= 16) {
      const absOff = cleanOffset.num < 0n ? -cleanOffset.num : cleanOffset.num;
      const offMant = Number((absOff * 100_000_000_000_000n) / cleanOffset.den) / 1e14;
      const signedOff = cleanOffset.num < 0n ? -offMant : offMant;
      const combined = norm.mantissa + signedOff * Math.pow(10, -offDiff);
      if (allowRecenter && norm.exact !== undefined && roundDir === 0) {
        if (
          cleanOffset.num > 0n &&
          comparePositiveScaledRatios(
            cleanOffset.num,
            cleanOffset.den,
            cleanOffset.exp10,
            10n * norm.exact.den - norm.exact.num,
            norm.exact.den,
            norm.exp10,
          ) >= 0
        ) {
          const shiftTerm = makeCompactOffset(
            norm.exact.num - 10n * norm.exact.den,
            norm.exact.den,
            norm.exp10,
          );
          const recenteredOff =
            shiftTerm !== undefined ? addCompactOffsets(cleanOffset, shiftTerm) : undefined;
          if (recenteredOff !== undefined) {
            return makeExactUnfoldedMagnitude(
              norm.exp10 + 1,
              1n,
              1n,
              rscale,
              negative,
              0,
              recenteredOff,
              undefined,
              false,
            );
          }
        } else if (cleanOffset.num < 0n && combined > 0.11) {
          const borrows =
            norm.exact.num === norm.exact.den ||
            comparePositiveScaledRatios(
              -cleanOffset.num,
              cleanOffset.den,
              cleanOffset.exp10,
              norm.exact.num - norm.exact.den,
              norm.exact.den,
              norm.exp10,
            ) > 0;
          if (borrows) {
            const d = BigInt(Math.max(1, Math.min(9, Math.floor(combined * 10))));
            const shiftTerm = makeCompactOffset(
              10n * norm.exact.num - d * norm.exact.den,
              norm.exact.den,
              norm.exp10 - 1,
            );
            const recenteredOff =
              shiftTerm !== undefined ? addCompactOffsets(cleanOffset, shiftTerm) : undefined;
            if (recenteredOff !== undefined) {
              return makeExactUnfoldedMagnitude(
                norm.exp10 - 1,
                d,
                1n,
                rscale,
                negative,
                0,
                recenteredOff,
                undefined,
                false,
              );
            }
          }
        }
      }
      if (combined >= 1 && combined < 10) {
        effMantissa = combined;
      }
    }
  }
  const exactOverflow =
    norm.exact === undefined
      ? decideOverflowFromExactRational(
          norm.exp10,
          norm.rawNum,
          norm.rawDen,
          roundDir,
          cleanOffset,
          roundErr,
        )
      : undefined;
  const truncatedBounds =
    norm.exact === undefined && allowTruncate && exactOverflow !== true
      ? makeTruncatedCompactBounds(
          norm.exp10,
          norm.rawNum,
          norm.rawDen,
          rscale,
          negative,
          roundDir,
          cleanOffset,
          roundErr,
        )
      : undefined;
  return {
    exp10: norm.exp10,
    mantissa: effMantissa,
    ...(norm.exact !== undefined ? { exact: norm.exact } : {}),
    ...(cleanOffset !== undefined ? { offset: cleanOffset } : {}),
    ...(truncatedBounds?.lo !== undefined ? { compactBound: truncatedBounds.lo } : {}),
    ...(truncatedBounds?.hi !== undefined ? { compactBoundHi: truncatedBounds.hi } : {}),
    exactExp10: true,
    ...(exactOverflow !== undefined ? { exactOverflow } : {}),
    ...(roundDir !== 0 ? { roundDir } : {}),
    ...(roundDir !== 0 && roundErr !== undefined ? { roundErr } : {}),
    estLog10: norm.exp10 + Math.log10(effMantissa),
    rscale,
    negative,
  };
}

function makeUnfoldedMagnitude(
  exp10: number,
  mantissa: number,
  rscale: number,
  negative: boolean,
): UnfoldedNumericMagnitude | undefined {
  if (!Number.isFinite(exp10) || !Number.isFinite(mantissa) || mantissa <= 0) return undefined;
  let e = exp10;
  let m = mantissa;
  const adj = Math.floor(Math.log10(m));
  if (adj !== 0) {
    m /= Math.pow(10, adj);
    e += adj;
  }
  while (m >= 10) {
    m /= 10;
    e += 1;
  }
  while (m < 1) {
    m *= 10;
    e -= 1;
  }
  return { exp10: e, mantissa: m, estLog10: e + Math.log10(m), rscale, negative };
}

function makeUnfoldedMagnitudeFromLog10(
  estLog10: number,
  rscale: number,
  negative: boolean,
): UnfoldedNumericMagnitude | undefined {
  if (!Number.isFinite(estLog10)) return undefined;
  const exp10 = Math.floor(estLog10);
  return makeUnfoldedMagnitude(exp10, Math.pow(10, estLog10 - exp10), rscale, negative);
}

function makeUnfoldedMagnitudeFromLiteralText(
  raw: string,
  scale: number,
  negative: boolean,
): UnfoldedNumericMagnitude | undefined {
  const m = /^[+-]?(\d+)(?:\.(\d*))?(?:[eE]([+-]?\d+))?$/.exec(raw.trim());
  if (m === null) return undefined;
  const intPart = m[1] ?? "";
  const fracPart = m[2] ?? "";
  const expPart = m[3] !== undefined ? Number(m[3]) : 0;
  if (!Number.isSafeInteger(expPart)) return undefined;
  const combined = `${intPart}${fracPart}`.replace(/^0+/, "");
  if (combined.length === 0) return undefined;
  const trimmed = combined.replace(/0+$/, "");
  if (trimmed.length === 0 || trimmed.length > 120) return undefined;
  const trailingZeros = combined.length - trimmed.length;
  const exp10 = expPart - fracPart.length + trailingZeros;
  return makeExactUnfoldedMagnitude(exp10, BigInt(trimmed), 1n, scale, negative);
}

function makeUnfoldedMagnitudeFromDecimal(
  abs: bigint,
  scale: number,
  negative: boolean,
  rawText?: string,
): UnfoldedNumericMagnitude | undefined {
  if (abs === 0n) return undefined;
  if (abs.toString(16).length <= MAX_EXACT_RATIONAL_HEX) {
    const exact = makeExactUnfoldedMagnitude(-scale, abs, 1n, scale, negative);
    if (exact !== undefined) return exact;
  }
  if (rawText !== undefined) {
    const exact = makeUnfoldedMagnitudeFromLiteralText(rawText, scale, negative);
    if (exact !== undefined) return exact;
  }
  const stripped = stripTrailingDecimalZerosFast(abs);
  if (stripped !== undefined && stripped.coeff.toString(16).length <= MAX_EXACT_RATIONAL_HEX) {
    const exact = makeExactUnfoldedMagnitude(
      stripped.zeros - scale,
      stripped.coeff,
      1n,
      scale,
      negative,
    );
    if (exact !== undefined) return exact;
  }
  return makeUnfoldedMagnitudeFromLog10(approxNumericLog10(abs, scale), scale, negative);
}

/** If `abs * 10^-scale` is an exact power of 10 (`10^k`), returns `k` in O(log digits), else `undefined`. */
function exactPowerOfTenExponent(abs: bigint, scale: number, rawText?: string): number | undefined {
  if (abs <= 0n) return undefined;
  if (rawText !== undefined) {
    const lit = makeUnfoldedMagnitudeFromLiteralText(rawText, scale, false);
    if (lit?.exact?.num === 1n && lit.exact.den === 1n) {
      return lit.exp10;
    }
  }
  const stripped = stripTrailingDecimalZerosFast(abs);
  if (stripped?.coeff === 1n) {
    return stripped.zeros - scale;
  }
  return undefined;
}

const OFFSET_LOWER_BOUND_DIGITS = 30;
const OFFSET_LOWER_BOUND_SCALE = 10n ** BigInt(OFFSET_LOWER_BOUND_DIGITS);

/**
 * Computes a compact rational lower bound `lb <= offset < lb + 10^(offset.exp10 - 30)` with at most
 * 31 decimal digits (~26 hex digits), used when exact offset scaling exceeds `MAX_EXACT_RATIONAL_HEX`.
 */
function compactOffsetLowerBound(
  offset: ExactRationalOffset,
): { readonly bound: ExactRationalOffset; readonly exact: boolean } | undefined {
  if (offset.num === 0n) return { bound: { num: 0n, den: 1n, exp10: 0 }, exact: true };
  if (offset.num > 0n) {
    const scaled = offset.num * OFFSET_LOWER_BOUND_SCALE;
    const q = scaled / offset.den;
    if (q === 0n) return undefined;
    const bound = makeCompactOffset(q, OFFSET_LOWER_BOUND_SCALE, offset.exp10);
    return bound !== undefined ? { bound, exact: scaled % offset.den === 0n } : undefined;
  }
  const scaled = -offset.num * OFFSET_LOWER_BOUND_SCALE;
  const rem = scaled % offset.den;
  const q = scaled / offset.den + (rem === 0n ? 0n : 1n);
  const bound = makeCompactOffset(-q, OFFSET_LOWER_BOUND_SCALE, offset.exp10);
  return bound !== undefined ? { bound, exact: rem === 0n } : undefined;
}

function makeScaledOffsetLowerBoundProduct(
  offMag: UnfoldedNumericMagnitude,
  exactMag: UnfoldedNumericMagnitude,
  exactRat: ExactRationalOffset,
  rscale: number,
  negative: boolean,
): UnfoldedNumericMagnitude | undefined {
  if (
    offMag.exact === undefined ||
    exactMag.exact === undefined ||
    offMag.offset === undefined ||
    offMag.offset.num === 0n
  ) {
    return undefined;
  }
  const lb = compactOffsetLowerBound(offMag.offset);
  if (lb === undefined) return undefined;
  const scaledLb = makeCompactOffset(
    lb.bound.num * exactRat.num,
    lb.bound.den * exactRat.den,
    lb.bound.exp10 + exactRat.exp10,
  );
  if (scaledLb === undefined) return undefined;
  const normMain = normalizeExactRational(
    offMag.exp10 + exactMag.exp10,
    offMag.exact.num * exactMag.exact.num,
    offMag.exact.den * exactMag.exact.den,
  );
  if (normMain === undefined) return undefined;
  const diff = normMain.exp10 - scaledLb.exp10;
  if (diff < -10 || diff > 100) return undefined;
  const mNum = diff >= 0 ? normMain.rawNum * 10n ** BigInt(diff) : normMain.rawNum;
  const mDen = diff >= 0 ? normMain.rawDen : normMain.rawDen * 10n ** BigInt(-diff);
  const totNum = mNum * scaledLb.den + scaledLb.num * mDen;
  const totDen = mDen * scaledLb.den;
  if (totNum <= 0n) return undefined;
  const roundDir: 0 | 1 = lb.exact ? 0 : 1;
  const lbErr = lb.exact
    ? undefined
    : makeErrBound(
        exactMag.mantissa,
        offMag.offset.exp10 + exactMag.exp10 - OFFSET_LOWER_BOUND_DIGITS,
      );
  return makeExactUnfoldedMagnitude(
    scaledLb.exp10,
    totNum,
    totDen,
    rscale,
    negative,
    roundDir,
    undefined,
    lbErr,
  );
}

function stripCompactBound(mag: UnfoldedNumericMagnitude): UnfoldedNumericMagnitude {
  if (mag.compactBound === undefined && mag.compactBoundHi === undefined) return mag;
  return {
    exp10: mag.exp10,
    mantissa: mag.mantissa,
    ...(mag.exact !== undefined ? { exact: mag.exact } : {}),
    ...(mag.offset !== undefined ? { offset: mag.offset } : {}),
    ...(mag.exactExp10 !== undefined ? { exactExp10: mag.exactExp10 } : {}),
    ...(mag.exactOverflow !== undefined ? { exactOverflow: mag.exactOverflow } : {}),
    ...(mag.roundDir !== undefined ? { roundDir: mag.roundDir } : {}),
    ...(mag.roundErr !== undefined ? { roundErr: mag.roundErr } : {}),
    estLog10: mag.estLog10,
    rscale: mag.rscale,
    negative: mag.negative,
  };
}

function minErrBound(
  a: ScientificErrorBound | undefined,
  b: ScientificErrorBound,
): ScientificErrorBound {
  if (a === undefined) return b;
  return a.exp10 + Math.log10(a.mant) <= b.exp10 + Math.log10(b.mant) ? a : b;
}

function compactBoundErrorLog10(mag: UnfoldedNumericMagnitude): number {
  if (effectiveRoundDir(mag) === 0) return -Infinity;
  const err = effectiveErrBound(mag);
  return err !== undefined ? err.exp10 + Math.log10(err.mant) : Infinity;
}

/**
 * Computes a sound upper bound on `err - (hi - lo)` where `hi > lo` are exact positive rationals
 * and `err` is an upper bound on `hi - T` (or `T - lo`). Uses a strictly conservative floored
 * lower bound on `hi - lo` so subtraction can never underestimate the remaining error width.
 */
function shrinkErrByRationalGap(
  err: ScientificErrorBound,
  hiNum: bigint,
  hiDen: bigint,
  hiExp: number,
  loNum: bigint,
  loDen: bigint,
  loExp: number,
): ScientificErrorBound {
  const diff = hiExp - loExp;
  if (diff !== 0 && diff !== 1) return err;
  const scale = diff === 1 ? 10n : 1n;
  const gapNum = hiNum * loDen * scale - loNum * hiDen;
  if (gapNum <= 0n) return err;
  const gapDen = hiDen * loDen;
  const shift = gapNum.toString().length - gapDen.toString().length;
  let num = gapNum;
  let d = gapDen;
  if (shift > 0) d *= 10n ** BigInt(shift);
  else if (shift < 0) num *= 10n ** BigInt(-shift);
  const scaledFloor = (num * 1_000_000_000_000n) / d;
  const gapLoMant = (Number(scaledFloor) / 1e12) * (1 - 1e-11);
  if (!Number.isFinite(gapLoMant) || gapLoMant <= 0) return err;
  const gapExp = loExp + shift;
  const dExp = err.exp10 - gapExp;
  if (dExp < -1 || dExp > 14) return err;
  const sub = gapLoMant * Math.pow(10, -dExp);
  const remMant = Math.max(err.mant - sub, 0) + 1e-12 * err.mant;
  return makeErrBound(remMant, err.exp10) ?? err;
}

function mergeSameDirCompactBound(
  cur: UnfoldedNumericMagnitude | undefined,
  cand: UnfoldedNumericMagnitude,
  dir: -1 | 1,
): UnfoldedNumericMagnitude {
  if (cur === undefined) return cand;
  if (isPrimaryMagnitudeOverflow(cand) && !isPrimaryMagnitudeOverflow(cur)) return cand;
  if (isPrimaryMagnitudeOverflow(cur) && !isPrimaryMagnitudeOverflow(cand)) return cur;
  if (cur.exact === undefined && cand.exact !== undefined) return cand;
  if (cand.exact === undefined || cur.exact === undefined) return cur;
  if (effectiveRoundDir(cur) === 0) return cur;
  if (effectiveRoundDir(cand) === 0) return cand;
  // Exact same-direction interval intersection:
  // - Upper-anchored (`dir < 0`): `U_min - T <= e_max - (U_max - U_min)`.
  // - Lower-anchored (`dir > 0`): `T - L_max <= e_min - (L_max - L_min)`.
  if (cur.offset === undefined && cand.offset === undefined) {
    const cmp = comparePositiveScaledRatios(
      cur.exact.num,
      cur.exact.den,
      cur.exp10,
      cand.exact.num,
      cand.exact.den,
      cand.exp10,
    );
    let best: UnfoldedNumericMagnitude;
    let other: UnfoldedNumericMagnitude;
    if (dir < 0) {
      if (cmp < 0 || (cmp === 0 && cand.exact.den >= cur.exact.den)) {
        best = cur;
        other = cand;
      } else {
        best = cand;
        other = cur;
      }
    } else if (cmp > 0 || (cmp === 0 && cand.exact.den >= cur.exact.den)) {
      best = cur;
      other = cand;
    } else {
      best = cand;
      other = cur;
    }
    const bestExact = best === cur ? cur.exact : cand.exact;
    const otherExact = other === cur ? cur.exact : cand.exact;
    const shrunkOtherErr =
      other.roundErr === undefined
        ? undefined
        : cmp === 0
          ? other.roundErr
          : dir < 0
            ? shrinkErrByRationalGap(
                other.roundErr,
                otherExact.num,
                otherExact.den,
                other.exp10,
                bestExact.num,
                bestExact.den,
                best.exp10,
              )
            : shrinkErrByRationalGap(
                other.roundErr,
                bestExact.num,
                bestExact.den,
                best.exp10,
                otherExact.num,
                otherExact.den,
                other.exp10,
              );
    const mergedErr =
      best.roundErr !== undefined && shrunkOtherErr !== undefined
        ? minErrBound(best.roundErr, shrunkOtherErr)
        : (best.roundErr ?? shrunkOtherErr);
    return mergedErr !== undefined && mergedErr !== best.roundErr
      ? { ...best, roundErr: mergedErr }
      : best;
  }
  return compactBoundErrorLog10(cand) < compactBoundErrorLog10(cur) ? cand : cur;
}

function attachCompactBound(
  mag: UnfoldedNumericMagnitude | undefined,
  bound: UnfoldedNumericMagnitude | undefined,
): UnfoldedNumericMagnitude | undefined {
  if (mag === undefined || bound === undefined) return mag;
  const candidates: UnfoldedNumericMagnitude[] = [];
  if (bound.exact !== undefined || isPrimaryMagnitudeOverflow(bound)) {
    candidates.push(stripCompactBound(bound));
  } else {
    if (bound.compactBound !== undefined) candidates.push(stripCompactBound(bound.compactBound));
    if (bound.compactBoundHi !== undefined)
      candidates.push(stripCompactBound(bound.compactBoundHi));
  }
  if (candidates.length === 0) return mag;
  let lo = mag.compactBound;
  let hi = mag.compactBoundHi;
  for (const cand of candidates) {
    if (cand.exact === undefined && !isPrimaryMagnitudeOverflow(cand)) continue;
    if (effectiveRoundDir(cand) < 0) {
      hi = mergeSameDirCompactBound(hi, cand, -1);
    } else {
      lo = mergeSameDirCompactBound(lo, cand, 1);
    }
  }
  // When both strict interval endpoints (`lo < T < hi`) exist, tighten both error bounds by `hi - lo`.
  if (
    lo?.exact !== undefined &&
    hi?.exact !== undefined &&
    lo.offset === undefined &&
    hi.offset === undefined &&
    effectiveRoundDir(lo) > 0 &&
    effectiveRoundDir(hi) < 0
  ) {
    const diff = hi.exp10 - lo.exp10;
    if (diff === 0 || diff === 1) {
      const scale = diff === 1 ? 10n : 1n;
      const gapNum = hi.exact.num * lo.exact.den * scale - lo.exact.num * hi.exact.den;
      if (gapNum > 0n) {
        const gapErr = rationalErrBound(gapNum, hi.exact.den * lo.exact.den, lo.exp10);
        if (gapErr !== undefined) {
          const tightLoErr = minErrBound(lo.roundErr, gapErr);
          const tightHiErr = minErrBound(hi.roundErr, gapErr);
          if (tightLoErr !== lo.roundErr) lo = { ...lo, roundErr: tightLoErr };
          if (tightHiErr !== hi.roundErr) hi = { ...hi, roundErr: tightHiErr };
        }
      }
    }
  }
  if (lo === mag.compactBound && hi === mag.compactBoundHi) return mag;
  return {
    ...stripCompactBound(mag),
    ...(lo !== undefined ? { compactBound: lo } : {}),
    ...(hi !== undefined ? { compactBoundHi: hi } : {}),
  };
}

function multiplyUnfoldedMagnitudes(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
): UnfoldedNumericMagnitude | undefined {
  const lStripped = stripCompactBound(lMag);
  const rStripped = stripCompactBound(rMag);
  const primary = multiplyUnfoldedMagnitudesCore(lStripped, rStripped);
  if (
    lMag.compactBound === undefined &&
    lMag.compactBoundHi === undefined &&
    rMag.compactBound === undefined &&
    rMag.compactBoundHi === undefined
  ) {
    return primary;
  }
  const lLo = lMag.compactBound ?? (effectiveRoundDir(lMag) >= 0 ? lStripped : undefined);
  const rLo = rMag.compactBound ?? (effectiveRoundDir(rMag) >= 0 ? rStripped : undefined);
  const lHi = lMag.compactBoundHi ?? (effectiveRoundDir(lMag) <= 0 ? lStripped : undefined);
  const rHi = rMag.compactBoundHi ?? (effectiveRoundDir(rMag) <= 0 ? rStripped : undefined);
  const loBound =
    (lMag.compactBound !== undefined || rMag.compactBound !== undefined) &&
    lLo !== undefined &&
    rLo !== undefined
      ? multiplyUnfoldedMagnitudesCore(lLo, rLo)
      : undefined;
  const hiBound =
    (lMag.compactBoundHi !== undefined || rMag.compactBoundHi !== undefined) &&
    lHi !== undefined &&
    rHi !== undefined
      ? multiplyUnfoldedMagnitudesCore(lHi, rHi)
      : undefined;
  const crossBound =
    loBound === undefined && hiBound === undefined
      ? multiplyUnfoldedMagnitudesCore(
          lMag.compactBound ?? lMag.compactBoundHi ?? lStripped,
          rMag.compactBound ?? rMag.compactBoundHi ?? rStripped,
        )
      : undefined;
  if (primary === undefined) {
    if (loBound !== undefined && isUnfoldedMagnitudeOverflow(loBound)) return loBound;
    if (hiBound !== undefined && isUnfoldedMagnitudeOverflow(hiBound)) return hiBound;
    if (crossBound !== undefined && isUnfoldedMagnitudeOverflow(crossBound)) return crossBound;
    return undefined;
  }
  return attachCompactBound(
    attachCompactBound(attachCompactBound(primary, loBound), hiBound),
    crossBound,
  );
}

function multiplyUnfoldedMagnitudesCore(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
): UnfoldedNumericMagnitude | undefined {
  const rscale = lMag.rscale + rMag.rscale;
  const negative = lMag.negative !== rMag.negative;
  if (lMag.exact !== undefined && rMag.exact !== undefined) {
    const lHasOff = lMag.offset !== undefined && lMag.offset.num !== 0n;
    const rHasOff = rMag.offset !== undefined && rMag.offset.num !== 0n;
    const lDir = effectiveRoundDir(lMag);
    const rDir = effectiveRoundDir(rMag);
    if (!lHasOff && !rHasOff) {
      const roundDir = combineRoundDirs(lDir, rDir);
      if (roundDir !== undefined) {
        const mulErr = roundDir !== 0 ? combineMulErrBound(lMag, rMag, lDir, rDir) : undefined;
        const exact = makeExactUnfoldedMagnitude(
          lMag.exp10 + rMag.exp10,
          lMag.exact.num * rMag.exact.num,
          lMag.exact.den * rMag.exact.den,
          rscale,
          negative,
          roundDir,
          undefined,
          mulErr,
        );
        if (exact !== undefined) return exact;
      } else {
        const lLower = lDir < 0 ? shiftUpperBoundToLower(lMag) : lMag;
        const rLower = rDir < 0 ? shiftUpperBoundToLower(rMag) : rMag;
        if (lLower?.exact !== undefined && rLower?.exact !== undefined) {
          const mulErr = combineMulErrBound(lLower, rLower, 1, 1);
          const exact = makeExactUnfoldedMagnitude(
            lLower.exp10 + rLower.exp10,
            lLower.exact.num * rLower.exact.num,
            lLower.exact.den * rLower.exact.den,
            rscale,
            negative,
            1,
            undefined,
            mulErr,
          );
          if (exact !== undefined) return exact;
        }
      }
    } else if (lHasOff && !rHasOff && (rMag.roundDir ?? 0) === 0) {
      const rRat = magToCompactRational(rMag);
      const scaledOff =
        rRat !== undefined
          ? makeCompactOffset(
              lMag.offset.num * rRat.num,
              lMag.offset.den * rRat.den,
              lMag.offset.exp10 + rRat.exp10,
            )
          : undefined;
      if (scaledOff === undefined && rRat !== undefined) {
        const lbExact = makeScaledOffsetLowerBoundProduct(lMag, rMag, rRat, rscale, negative);
        if (
          lbExact !== undefined &&
          (lbExact.exact !== undefined || isUnfoldedMagnitudeOverflow(lbExact))
        ) {
          return lbExact;
        }
      }
      const fallbackErr =
        scaledOff !== undefined
          ? undefined
          : (() => {
              const lErr = rationalErrBound(lMag.offset.num, lMag.offset.den, lMag.offset.exp10);
              return lErr !== undefined ? scaleErrBound(lErr, rMag) : undefined;
            })();
      const exact = makeExactUnfoldedMagnitude(
        lMag.exp10 + rMag.exp10,
        lMag.exact.num * rMag.exact.num,
        lMag.exact.den * rMag.exact.den,
        rscale,
        negative,
        scaledOff !== undefined ? 0 : lDir,
        scaledOff,
        fallbackErr,
      );
      if (
        exact !== undefined &&
        (scaledOff !== undefined ||
          lMag.exp10 - lMag.offset.exp10 > 16 ||
          isUnfoldedMagnitudeOverflow(exact))
      ) {
        return exact;
      }
    } else if (rHasOff && !lHasOff && (lMag.roundDir ?? 0) === 0) {
      const lRat = magToCompactRational(lMag);
      const scaledOff =
        lRat !== undefined
          ? makeCompactOffset(
              rMag.offset.num * lRat.num,
              rMag.offset.den * lRat.den,
              rMag.offset.exp10 + lRat.exp10,
            )
          : undefined;
      if (scaledOff === undefined && lRat !== undefined) {
        const lbExact = makeScaledOffsetLowerBoundProduct(rMag, lMag, lRat, rscale, negative);
        if (
          lbExact !== undefined &&
          (lbExact.exact !== undefined || isUnfoldedMagnitudeOverflow(lbExact))
        ) {
          return lbExact;
        }
      }
      const fallbackErr =
        scaledOff !== undefined
          ? undefined
          : (() => {
              const rErr = rationalErrBound(rMag.offset.num, rMag.offset.den, rMag.offset.exp10);
              return rErr !== undefined ? scaleErrBound(rErr, lMag) : undefined;
            })();
      const exact = makeExactUnfoldedMagnitude(
        lMag.exp10 + rMag.exp10,
        lMag.exact.num * rMag.exact.num,
        lMag.exact.den * rMag.exact.den,
        rscale,
        negative,
        scaledOff !== undefined ? 0 : rDir,
        scaledOff,
        fallbackErr,
      );
      if (
        exact !== undefined &&
        (scaledOff !== undefined ||
          rMag.exp10 - rMag.offset.exp10 > 16 ||
          isUnfoldedMagnitudeOverflow(exact))
      ) {
        return exact;
      }
    } else {
      if (lHasOff && rHasOff && (lMag.roundDir ?? 0) === 0 && (rMag.roundDir ?? 0) === 0) {
        const lAbs = absorbCompactOffset(lMag);
        const rAbs = absorbCompactOffset(rMag);
        let compactBoundDir: -1 | 0 | 1 | undefined;
        if (lDir === rDir && lDir !== 0) {
          compactBoundDir = lDir;
        } else if (lDir !== 0 && rDir !== 0 && lDir === -rDir) {
          const posMag = lDir === 1 ? lMag : rMag;
          const posAbs = lDir === 1 ? lAbs : rAbs;
          const negMag = lDir === 1 ? rMag : lMag;
          const negAbs = lDir === 1 ? rAbs : lAbs;
          if (
            posMag.exact !== undefined &&
            posMag.offset !== undefined &&
            negMag.exact !== undefined &&
            negMag.offset !== undefined
          ) {
            if (posAbs?.exact !== undefined) {
              compactBoundDir = comparePositiveScaledRatios(
                negMag.exact.num * posMag.offset.num,
                negMag.exact.den * posMag.offset.den,
                negMag.exp10 + posMag.offset.exp10,
                posAbs.exact.num * -negMag.offset.num,
                posAbs.exact.den * negMag.offset.den,
                posAbs.exp10 + negMag.offset.exp10,
              );
            } else if (negAbs?.exact !== undefined) {
              compactBoundDir = comparePositiveScaledRatios(
                negAbs.exact.num * posMag.offset.num,
                negAbs.exact.den * posMag.offset.den,
                negAbs.exp10 + posMag.offset.exp10,
                posMag.exact.num * -negMag.offset.num,
                posMag.exact.den * negMag.offset.den,
                posMag.exp10 + negMag.offset.exp10,
              );
            }
          }
        }
        const compactBound =
          compactBoundDir !== undefined
            ? makeExactUnfoldedMagnitude(
                lMag.exp10 + rMag.exp10,
                lMag.exact.num * rMag.exact.num,
                lMag.exact.den * rMag.exact.den,
                rscale,
                negative,
                compactBoundDir,
                undefined,
                compactBoundDir !== 0 ? combineMulErrBound(lMag, rMag, lDir, rDir) : undefined,
              )
            : undefined;
        if (lAbs?.exact !== undefined && rAbs?.exact !== undefined) {
          const exact = makeExactUnfoldedMagnitude(
            lAbs.exp10 + rAbs.exp10,
            lAbs.exact.num * rAbs.exact.num,
            lAbs.exact.den * rAbs.exact.den,
            rscale,
            negative,
            0,
          );
          if (
            exact !== undefined &&
            (exact.exact !== undefined || isUnfoldedMagnitudeOverflow(exact))
          ) {
            return attachCompactBound(exact, compactBound);
          }
          const lHex = Math.max(
            lAbs.exact.num.toString(16).length,
            lAbs.exact.den.toString(16).length,
          );
          const rHex = Math.max(
            rAbs.exact.num.toString(16).length,
            rAbs.exact.den.toString(16).length,
          );
          const partial =
            lHex <= rHex
              ? multiplyUnfoldedMagnitudesCore(lAbs, rMag)
              : multiplyUnfoldedMagnitudesCore(lMag, rAbs);
          if (partial !== undefined) {
            return attachCompactBound(
              attachCompactBound(
                attachCompactBound(partial, exact?.compactBound),
                exact?.compactBoundHi,
              ),
              compactBound,
            );
          }
        } else if (lAbs !== undefined) {
          return attachCompactBound(multiplyUnfoldedMagnitudesCore(lAbs, rMag), compactBound);
        } else if (rAbs !== undefined) {
          return attachCompactBound(multiplyUnfoldedMagnitudesCore(lMag, rAbs), compactBound);
        }
      }
      const roundDir = combineRoundDirs(lDir, rDir);
      if (roundDir !== undefined) {
        const mulErr = roundDir !== 0 ? combineMulErrBound(lMag, rMag, lDir, rDir) : undefined;
        const exact = makeExactUnfoldedMagnitude(
          lMag.exp10 + rMag.exp10,
          lMag.exact.num * rMag.exact.num,
          lMag.exact.den * rMag.exact.den,
          rscale,
          negative,
          roundDir,
          undefined,
          mulErr,
        );
        if (
          exact !== undefined &&
          (((!lHasOff || lMag.exp10 - lMag.offset.exp10 > 16) &&
            (!rHasOff || rMag.exp10 - rMag.offset.exp10 > 16)) ||
            isUnfoldedMagnitudeOverflow(exact))
        ) {
          return exact;
        }
      }
    }
  }
  return makeUnfoldedMagnitude(
    lMag.exp10 + rMag.exp10,
    lMag.mantissa * rMag.mantissa,
    rscale,
    negative,
  );
}

function signOfExactScaledSum(
  terms: ReadonlyArray<{ readonly num: bigint; readonly den: bigint; readonly exp10: number }>,
): -1 | 0 | 1 {
  const active: Array<{ sign: -1 | 1; num: bigint; den: bigint; exp10: number }> = [];
  for (const t of terms) {
    if (t.num === 0n) continue;
    const sign: -1 | 1 = t.num > 0n ? 1 : -1;
    const norm = normalizeExactRational(t.exp10, t.num > 0n ? t.num : -t.num, t.den);
    if (norm === undefined) return 0;
    active.push({ sign, num: norm.rawNum, den: norm.rawDen, exp10: norm.exp10 });
  }
  while (active.length > 0) {
    active.sort((a, b) => b.exp10 - a.exp10);
    const a = active[0];
    const b = active[1];
    if (a === undefined) return 0;
    if (b === undefined) return a.sign;
    const diff = a.exp10 - b.exp10;
    // Remaining `active.length - 1 <= 3` terms each have magnitude `< 10 * 10^b.exp10`,
    // so their total magnitude is strictly `< 30 * 10^b.exp10 < 100 * 10^b.exp10 <= |a|`
    // whenever `diff >= 2`.
    if (diff >= 2 && active.length <= 4) {
      return a.sign;
    }
    const scale = 10n ** BigInt(diff);
    const sumNum = BigInt(a.sign) * a.num * scale * b.den + BigInt(b.sign) * b.num * a.den;
    const sumDen = a.den * b.den;
    active.splice(0, 2);
    if (sumNum !== 0n) {
      const sign: -1 | 1 = sumNum > 0n ? 1 : -1;
      const norm = normalizeExactRational(b.exp10, sumNum > 0n ? sumNum : -sumNum, sumDen);
      if (norm === undefined) return 0;
      active.push({ sign, num: norm.rawNum, den: norm.rawDen, exp10: norm.exp10 });
    }
  }
  return 0;
}

function divideUnfoldedMagnitudes(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
  forDirectCheck = false,
): UnfoldedNumericMagnitude | undefined {
  const divScale = pgSelectDivScale(lMag, rMag);
  const negative = lMag.negative !== rMag.negative;
  // Exact O(1) overflow (`>= 10^131072`) and underflow-to-zero (`< 5 * 10^(-divScale - 1)`)
  // decision for any pair of positive exact (with or without offset) operands via the exact
  // 4-term identity `(L_main + L_off) - K * (R_main + R_off)`.
  if (
    forDirectCheck &&
    lMag.exact !== undefined &&
    rMag.exact !== undefined &&
    (lMag.roundDir ?? 0) === 0 &&
    (rMag.roundDir ?? 0) === 0
  ) {
    const lOff = lMag.offset ?? { num: 0n, den: 1n, exp10: 0 };
    const rOff = rMag.offset ?? { num: 0n, den: 1n, exp10: 0 };
    const lPos =
      lOff.num >= 0n ||
      comparePositiveScaledRatios(
        lMag.exact.num,
        lMag.exact.den,
        lMag.exp10,
        -lOff.num,
        lOff.den,
        lOff.exp10,
      ) > 0;
    const rPos =
      rOff.num >= 0n ||
      comparePositiveScaledRatios(
        rMag.exact.num,
        rMag.exact.den,
        rMag.exp10,
        -rOff.num,
        rOff.den,
        rOff.exp10,
      ) > 0;
    if (lPos && rPos) {
      const ovfCmp = signOfExactScaledSum([
        { num: lMag.exact.num, den: lMag.exact.den, exp10: lMag.exp10 },
        { num: lOff.num, den: lOff.den, exp10: lOff.exp10 },
        {
          num: -rMag.exact.num,
          den: rMag.exact.den,
          exp10: NUMERIC_MAX_INTEGER_DIGITS + rMag.exp10,
        },
        { num: -rOff.num, den: rOff.den, exp10: NUMERIC_MAX_INTEGER_DIGITS + rOff.exp10 },
      ]);
      if (ovfCmp >= 0) {
        return makeExactUnfoldedMagnitude(
          NUMERIC_MAX_INTEGER_DIGITS,
          1n,
          1n,
          divScale,
          negative,
          0,
        );
      }
      const undCmp = signOfExactScaledSum([
        { num: lMag.exact.num, den: lMag.exact.den, exp10: lMag.exp10 },
        { num: lOff.num, den: lOff.den, exp10: lOff.exp10 },
        { num: -5n * rMag.exact.num, den: rMag.exact.den, exp10: -divScale - 1 + rMag.exp10 },
        { num: -5n * rOff.num, den: rOff.den, exp10: -divScale - 1 + rOff.exp10 },
      ]);
      if (undCmp < 0) {
        return makeExactUnfoldedMagnitude(-divScale - 1, 5n, 1n, divScale, negative, -1);
      }
      return makeExactUnfoldedMagnitude(Math.max(0, -divScale), 1n, 1n, divScale, negative, 0);
    }
  }
  const effRMag =
    rMag.offset !== undefined && rMag.offset.num !== 0n && (rMag.roundDir ?? 0) === 0
      ? (absorbCompactOffset(rMag) ?? rMag)
      : rMag;
  if (lMag.exact !== undefined && effRMag.exact !== undefined) {
    const lHasOff = lMag.offset !== undefined && lMag.offset.num !== 0n;
    const rExactOnly = effRMag.offset === undefined && (effRMag.roundDir ?? 0) === 0;
    const lNoCrudeDir = (lMag.roundDir ?? 0) === 0;
    if (lNoCrudeDir && rExactOnly) {
      const rRat = lHasOff ? magToCompactRational(effRMag) : undefined;
      const unroundedOffset =
        lHasOff && rRat !== undefined && rRat.num > 0n
          ? makeCompactOffset(
              lMag.offset.num * rRat.den,
              lMag.offset.den * rRat.num,
              lMag.offset.exp10 - rRat.exp10,
            )
          : lHasOff
            ? undefined
            : { num: 0n, den: 1n, exp10: 0 };
      if (!lHasOff || unroundedOffset !== undefined) {
        const exact = makeExactUnfoldedMagnitude(
          lMag.exp10 - effRMag.exp10,
          lMag.exact.num * effRMag.exact.den,
          lMag.exact.den * effRMag.exact.num,
          divScale,
          negative,
          0,
          unroundedOffset,
        );
        if (exact !== undefined) {
          if (forDirectCheck) return exact;
          const hasExactOff = exact.offset !== undefined && exact.offset.num !== 0n;
          if (exact.exact !== undefined) {
            const shift = exact.exp10 + divScale;
            if (!hasExactOff && shift < -1) return undefined;
            if (!hasExactOff && shift <= 16) {
              const scaledNum =
                shift >= 0 ? exact.exact.num * 10n ** BigInt(shift) : exact.exact.num;
              const scaledDen =
                shift >= 0 ? exact.exact.den : exact.exact.den * 10n ** BigInt(-shift);
              const rounded = (2n * scaledNum + scaledDen) / (2n * scaledDen);
              if (rounded === 0n) return undefined;
              return makeExactUnfoldedMagnitude(-divScale, rounded, 1n, divScale, negative, 0);
            }
            const frac = fractionalPartMod1(exact.exact, exact.exp10, exact.offset, divScale);
            if (frac !== undefined) {
              if (frac.num === 0n) {
                return exact;
              }
              const roundUp = 2n * frac.num >= frac.den;
              const delta = makeCompactOffset(
                roundUp ? frac.den - frac.num : -frac.num,
                frac.den,
                -divScale,
              );
              const newOffset =
                delta !== undefined ? addCompactOffsets(exact.offset, delta) : undefined;
              if (newOffset !== undefined) {
                return makeExactUnfoldedMagnitude(
                  exact.exp10,
                  exact.exact.num,
                  exact.exact.den,
                  divScale,
                  negative,
                  0,
                  newOffset,
                );
              }
              if (!hasExactOff) {
                const roundDir: -1 | 1 = roundUp ? 1 : -1;
                const roundErr = rationalErrBound(
                  roundUp ? frac.den - frac.num : frac.num,
                  frac.den,
                  -divScale,
                );
                return { ...exact, roundDir, ...(roundErr !== undefined ? { roundErr } : {}) };
              }
            }
          }
          if (!hasExactOff || exact.exp10 - exact.offset.exp10 > 16) {
            return {
              exp10: exact.exp10,
              mantissa: exact.mantissa,
              estLog10: exact.estLog10,
              rscale: exact.rscale,
              negative: exact.negative,
            };
          }
        }
      }
    }
  }
  if (forDirectCheck) {
    let combinedQuot: UnfoldedNumericMagnitude | undefined;
    const collectDirectCandidates = (mag: UnfoldedNumericMagnitude): UnfoldedNumericMagnitude[] => {
      const out: UnfoldedNumericMagnitude[] = [];
      if (mag.exact !== undefined) {
        if (mag.offset === undefined || mag.offset.num === 0n) {
          out.push(stripCompactBound(mag));
        } else if ((mag.roundDir ?? 0) === 0) {
          const abs = absorbCompactOffset(mag);
          if (abs?.exact !== undefined) {
            out.push(abs);
          } else {
            const exactMant = Math.min(
              9.999999999999998,
              Math.max(
                1,
                Number((mag.exact.num * 100_000_000_000_000_000n) / mag.exact.den) / 1e17,
              ),
            );
            const offErr = rationalErrBound(mag.offset.num, mag.offset.den, mag.offset.exp10);
            const offDir: -1 | 1 = mag.offset.num > 0n ? 1 : -1;
            out.push({
              exp10: mag.exp10,
              mantissa: exactMant,
              exact: mag.exact,
              exactExp10: true,
              roundDir: offDir,
              ...(offErr !== undefined ? { roundErr: offErr } : {}),
              estLog10: mag.exp10 + Math.log10(exactMant),
              rscale: mag.rscale,
              negative: mag.negative,
            });
          }
        }
      }
      if (mag.compactBound?.exact !== undefined && mag.compactBound.offset === undefined) {
        out.push(mag.compactBound);
      }
      if (mag.compactBoundHi?.exact !== undefined && mag.compactBoundHi.offset === undefined) {
        out.push(mag.compactBoundHi);
      }
      return out;
    };
    const lCandidates = collectDirectCandidates(lMag);
    const rCandidates = collectDirectCandidates(rMag);
    for (const effL of lCandidates) {
      for (const effR of rCandidates) {
        if (effL.exact === undefined || effR.exact === undefined) {
          continue;
        }
        const lDir = effectiveRoundDir(effL);
        const rDir = effectiveRoundDir(effR);
        let quotDir: -1 | 0 | 1 | undefined;
        let quotErr: ScientificErrorBound | undefined;
        if (lDir === 0 && rDir === 0) {
          quotDir = 0;
        } else if (rDir === 0) {
          const lErr = effectiveErrBound(effL);
          if (lErr !== undefined) {
            quotDir = lDir;
            quotErr = makeErrBound(lErr.mant / effR.mantissa, lErr.exp10 - effR.exp10);
          }
        } else if (lDir === 0) {
          const rErr = effectiveErrBound(effR);
          if (rErr !== undefined && (rDir > 0 || rErr.exp10 < effR.exp10 - 1)) {
            quotDir = rDir > 0 ? -1 : 1;
            const factor = rDir > 0 ? 1 : 2;
            quotErr = makeErrBound(
              (factor * effL.mantissa * rErr.mant) / (effR.mantissa * effR.mantissa),
              effL.exp10 + rErr.exp10 - 2 * effR.exp10,
            );
          }
        } else if (lDir > 0 && rDir < 0) {
          quotDir = 1;
          const lErr = effectiveErrBound(effL);
          const rErr = effectiveErrBound(effR);
          if (lErr !== undefined && rErr !== undefined && rErr.exp10 < effR.exp10 - 1) {
            const t1 = makeErrBound((2 * lErr.mant) / effR.mantissa, lErr.exp10 - effR.exp10);
            const t2 = makeErrBound(
              (2 * effL.mantissa * rErr.mant) / (effR.mantissa * effR.mantissa),
              effL.exp10 + rErr.exp10 - 2 * effR.exp10,
            );
            quotErr = addErrBounds(t1, t2);
          }
        } else if (lDir < 0 && rDir > 0) {
          quotDir = -1;
          const lErr = effectiveErrBound(effL);
          const rErr = effectiveErrBound(effR);
          if (lErr !== undefined && rErr !== undefined) {
            const t1 = makeErrBound(lErr.mant / effR.mantissa, lErr.exp10 - effR.exp10);
            const t2 = makeErrBound(
              (effL.mantissa * rErr.mant) / (effR.mantissa * effR.mantissa),
              effL.exp10 + rErr.exp10 - 2 * effR.exp10,
            );
            quotErr = addErrBounds(t1, t2);
          }
        }
        if (quotDir !== undefined) {
          const boundedQuot = makeExactUnfoldedMagnitude(
            effL.exp10 - effR.exp10,
            effL.exact.num * effR.exact.den,
            effL.exact.den * effR.exact.num,
            divScale,
            negative,
            quotDir,
            undefined,
            quotErr,
          );
          if (boundedQuot !== undefined) {
            combinedQuot =
              combinedQuot === undefined
                ? (attachCompactBound(boundedQuot, boundedQuot) ?? boundedQuot)
                : (attachCompactBound(combinedQuot, boundedQuot) ?? combinedQuot);
          }
        }
      }
    }
    if (combinedQuot !== undefined) return combinedQuot;
  }
  const approx = makeUnfoldedMagnitude(
    lMag.exp10 - rMag.exp10,
    lMag.mantissa / rMag.mantissa,
    divScale,
    negative,
  );
  if (approx === undefined || forDirectCheck) return approx;
  if (isDivisionUnderflowToZero(approx, divScale)) return undefined;
  if (approx.exp10 === -divScale - 1 && approx.mantissa > 5 + 1e-12) {
    return makeExactUnfoldedMagnitude(-divScale, 1n, 1n, divScale, negative, 0);
  }
  return approx;
}

function isPrimaryDivisionUnderflowToZero(
  quot: UnfoldedNumericMagnitude,
  divScale: number,
): boolean {
  if (quot.exp10 < -divScale - 1) return true;
  if (quot.exp10 === -divScale - 1) {
    if (quot.exact !== undefined) {
      if ((quot.roundDir ?? 0) === 0 && quot.offset !== undefined && quot.offset.num !== 0n) {
        if (quot.exact.num === 5n * quot.exact.den) return quot.offset.num < 0n;
        if (quot.exact.num < 5n * quot.exact.den) {
          return (
            quot.offset.num < 0n ||
            comparePositiveScaledRatios(
              5n * quot.exact.den - quot.exact.num,
              quot.exact.den,
              quot.exp10,
              quot.offset.num,
              quot.offset.den,
              quot.offset.exp10,
            ) > 0
          );
        }
        return (
          quot.offset.num < 0n &&
          comparePositiveScaledRatios(
            -quot.offset.num,
            quot.offset.den,
            quot.offset.exp10,
            quot.exact.num - 5n * quot.exact.den,
            quot.exact.den,
            quot.exp10,
          ) > 0
        );
      }
      if ((quot.roundDir ?? 0) > 0) {
        return (
          quot.exact.num < 5n * quot.exact.den &&
          quot.roundErr !== undefined &&
          errBoundStrictlyLessThanRatio(
            quot.roundErr,
            divScale,
            5n * quot.exact.den - quot.exact.num,
            10n * quot.exact.den,
          )
        );
      }
      if ((quot.roundDir ?? 0) < 0) {
        return quot.exact.num <= 5n * quot.exact.den;
      }
      return quot.exact.num < 5n * quot.exact.den;
    }
    if (quot.compactBound?.exact !== undefined || quot.compactBoundHi?.exact !== undefined) {
      return false;
    }
    return quot.mantissa < 5 - 1e-12;
  }
  return false;
}

function isDivisionUnderflowToZero(quot: UnfoldedNumericMagnitude, divScale: number): boolean {
  if (isPrimaryDivisionUnderflowToZero(quot, divScale)) return true;
  if (
    quot.compactBound !== undefined &&
    isPrimaryDivisionUnderflowToZero(quot.compactBound, divScale)
  ) {
    return true;
  }
  return (
    quot.compactBoundHi !== undefined &&
    isPrimaryDivisionUnderflowToZero(quot.compactBoundHi, divScale)
  );
}

function decideOverflowFromExactRational(
  exp10: number,
  num: bigint,
  den: bigint,
  roundDir: -1 | 0 | 1,
  offset: ExactRationalOffset | undefined,
  roundErr: ScientificErrorBound | undefined,
): boolean {
  if (roundDir === 0 && offset !== undefined && offset.num !== 0n) {
    if (exp10 > NUMERIC_MAX_INTEGER_DIGITS) {
      if (offset.num > 0n) return true;
      if (exp10 - offset.exp10 > 1) return true;
      return (
        comparePositiveScaledRatios(
          9n * num,
          10n * den,
          exp10,
          -offset.num,
          offset.den,
          offset.exp10,
        ) >= 0
      );
    }
    if (exp10 === NUMERIC_MAX_INTEGER_DIGITS) {
      if (offset.num > 0n) return true;
      if (num === den) return false;
      return (
        comparePositiveScaledRatios(
          num - den,
          den,
          NUMERIC_MAX_INTEGER_DIGITS,
          -offset.num,
          offset.den,
          offset.exp10,
        ) >= 0
      );
    }
    if (exp10 === NUMERIC_MAX_INTEGER_DIGITS - 1) {
      if (offset.num < 0n) return false;
      return (
        comparePositiveScaledRatios(
          offset.num,
          offset.den,
          offset.exp10,
          10n * den - num,
          den,
          NUMERIC_MAX_INTEGER_DIGITS - 1,
        ) >= 0
      );
    }
    return offset.num > 0n && offset.exp10 >= NUMERIC_MAX_INTEGER_DIGITS;
  }
  const dir: -1 | 0 | 1 =
    offset !== undefined && offset.num !== 0n ? (offset.num > 0n ? 1 : -1) : roundDir;
  const errBound =
    roundDir !== 0
      ? roundErr
      : offset !== undefined && offset.num !== 0n
        ? rationalErrBound(offset.num, offset.den, offset.exp10)
        : undefined;
  if (exp10 > NUMERIC_MAX_INTEGER_DIGITS) {
    if (dir >= 0) return true;
    return errBound !== undefined && errBoundStrictlyLessThanRatio(errBound, -exp10, 9n, 10n);
  }
  if (exp10 < NUMERIC_MAX_INTEGER_DIGITS) return false;
  if (num > den) {
    if (dir >= 0) return true;
    return (
      errBound !== undefined &&
      errBoundStrictlyLessThanRatio(errBound, -NUMERIC_MAX_INTEGER_DIGITS, num - den, den)
    );
  }
  // Exact main term equals `10^131072`: overflows iff exact offset >= 0 (or roundDir >= 0).
  if (offset !== undefined) return offset.num >= 0n;
  return roundDir >= 0;
}

function isPrimaryMagnitudeOverflow(mag: UnfoldedNumericMagnitude): boolean {
  if (mag.exact !== undefined) {
    return decideOverflowFromExactRational(
      mag.exp10,
      mag.exact.num,
      mag.exact.den,
      mag.roundDir ?? 0,
      mag.offset,
      mag.roundErr,
    );
  }
  if (mag.exactOverflow !== undefined) return mag.exactOverflow;
  const nonExactDir = effectiveRoundDir(mag);
  if (mag.exactExp10 === true && nonExactDir >= 0) {
    return mag.exp10 >= NUMERIC_MAX_INTEGER_DIGITS;
  }
  if (mag.exp10 > NUMERIC_MAX_INTEGER_DIGITS) {
    if (nonExactDir >= 0) return true;
    const errBound = effectiveErrBound(mag);
    return errBound !== undefined && errBoundStrictlyLessThanRatio(errBound, -mag.exp10, 9n, 10n);
  }
  if (mag.exp10 === NUMERIC_MAX_INTEGER_DIGITS && mag.mantissa > 1 + 1e-12) {
    if (nonExactDir >= 0) return true;
    const errBound = effectiveErrBound(mag);
    if (errBound === undefined) return false;
    const safeExcess = Math.floor((mag.mantissa - 1 - 1e-12) * 1e12);
    return (
      safeExcess > 0 &&
      errBoundStrictlyLessThanRatio(
        errBound,
        -NUMERIC_MAX_INTEGER_DIGITS,
        BigInt(safeExcess),
        1_000_000_000_000n,
      )
    );
  }
  return false;
}

function isUnfoldedMagnitudeOverflow(mag: UnfoldedNumericMagnitude): boolean {
  if (isPrimaryMagnitudeOverflow(mag)) return true;
  if (mag.compactBound !== undefined && isPrimaryMagnitudeOverflow(mag.compactBound)) return true;
  return mag.compactBoundHi !== undefined && isPrimaryMagnitudeOverflow(mag.compactBoundHi);
}

function addSameSignMagnitudes(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
  negative: boolean,
): UnfoldedNumericMagnitude | undefined {
  const lStripped = stripCompactBound(lMag);
  const rStripped = stripCompactBound(rMag);
  const primary = addSameSignMagnitudesCore(lStripped, rStripped, negative);
  if (
    lMag.compactBound === undefined &&
    lMag.compactBoundHi === undefined &&
    rMag.compactBound === undefined &&
    rMag.compactBoundHi === undefined
  ) {
    return primary;
  }
  const lLo = lMag.compactBound ?? (effectiveRoundDir(lMag) >= 0 ? lStripped : undefined);
  const rLo = rMag.compactBound ?? (effectiveRoundDir(rMag) >= 0 ? rStripped : undefined);
  const lHi = lMag.compactBoundHi ?? (effectiveRoundDir(lMag) <= 0 ? lStripped : undefined);
  const rHi = rMag.compactBoundHi ?? (effectiveRoundDir(rMag) <= 0 ? rStripped : undefined);
  const loBound =
    (lMag.compactBound !== undefined || rMag.compactBound !== undefined) &&
    lLo !== undefined &&
    rLo !== undefined
      ? addSameSignMagnitudesCore(lLo, rLo, negative)
      : undefined;
  const hiBound =
    (lMag.compactBoundHi !== undefined || rMag.compactBoundHi !== undefined) &&
    lHi !== undefined &&
    rHi !== undefined
      ? addSameSignMagnitudesCore(lHi, rHi, negative)
      : undefined;
  const crossBound =
    loBound === undefined && hiBound === undefined
      ? addSameSignMagnitudesCore(
          lMag.compactBound ?? lMag.compactBoundHi ?? lStripped,
          rMag.compactBound ?? rMag.compactBoundHi ?? rStripped,
          negative,
        )
      : undefined;
  if (primary === undefined) {
    if (loBound !== undefined && isUnfoldedMagnitudeOverflow(loBound)) return loBound;
    if (hiBound !== undefined && isUnfoldedMagnitudeOverflow(hiBound)) return hiBound;
    if (crossBound !== undefined && isUnfoldedMagnitudeOverflow(crossBound)) return crossBound;
    return undefined;
  }
  return attachCompactBound(
    attachCompactBound(attachCompactBound(primary, loBound), hiBound),
    crossBound,
  );
}

function addSameSignMagnitudesCore(
  lMag: UnfoldedNumericMagnitude,
  rMag: UnfoldedNumericMagnitude,
  negative: boolean,
): UnfoldedNumericMagnitude | undefined {
  const hi = lMag.exp10 >= rMag.exp10 ? lMag : rMag;
  const lo = lMag.exp10 >= rMag.exp10 ? rMag : lMag;
  const diff = hi.exp10 - lo.exp10;
  const rscale = Math.max(lMag.rscale, rMag.rscale);
  if (hi.exact !== undefined && lo.exact !== undefined) {
    // Large `hi` (`exp10 > 200`) plus smaller exact `lo`: fold `lo` into `hi.offset` only when
    // `diff > 125` (too small to fit in `hi.exact`) or `hi` already carries a negative offset at
    // comparable scale (`lo.exp10 <= hi.offset.exp10 + 2`) without carrying `mantissa` past 10.
    if (
      hi.exp10 > 200 &&
      (hi.roundDir ?? 0) === 0 &&
      diff > 2 &&
      (diff > 125 ||
        (hi.offset !== undefined && hi.offset.num < 0n && lo.exp10 <= hi.offset.exp10 + 2)) &&
      (diff > 16 || hi.mantissa + lo.mantissa * Math.pow(10, -diff) < 9.999999)
    ) {
      const loRat = magToCompactRational(lo);
      if (loRat !== undefined) {
        const newOffset = addCompactOffsets(hi.offset, loRat);
        if (newOffset !== undefined) {
          return makeExactUnfoldedMagnitude(
            hi.exp10,
            hi.exact.num,
            hi.exact.den,
            rscale,
            negative,
            0,
            newOffset,
          );
        }
      }
      if (hi.offset !== undefined && hi.offset.num < 0n && diff > 125) {
        const loDir = effectiveRoundDir(lo);
        const loErr = effectiveErrBound(lo);
        const loDominatesOffset =
          lo.exp10 > hi.offset.exp10 + 2 &&
          (loDir >= 0 || (loErr !== undefined && loErr.exp10 < lo.exp10));
        if (loDominatesOffset) {
          const loBase = makeErrBound(lo.mantissa, lo.exp10);
          const upperLo = loDir > 0 ? addErrBounds(loBase, loErr) : loBase;
          return makeExactUnfoldedMagnitude(
            hi.exp10,
            hi.exact.num,
            hi.exact.den,
            rscale,
            negative,
            1,
            undefined,
            upperLo,
          );
        }
      }
    }
    // When `diff <= 125` and both inputs have exact offsets (no crude roundDir), combine into
    // `hi.exact + lo.exact` first. If `sumNum / sumDen` exceeds the compact hex cap, try folding
    // `lo` into `hi.offset` before falling back to the `exactOverflow`-tagged non-exact result.
    if (diff <= 125 && (hi.roundDir ?? 0) === 0 && (lo.roundDir ?? 0) === 0) {
      const combinedOff = addCompactOffsets(hi.offset, lo.offset);
      if (combinedOff !== undefined) {
        const pow10 = 10n ** BigInt(diff);
        const sumNum = hi.exact.num * lo.exact.den * pow10 + lo.exact.num * hi.exact.den;
        const sumDen = hi.exact.den * lo.exact.den * pow10;
        const exact = makeExactUnfoldedMagnitude(
          hi.exp10,
          sumNum,
          sumDen,
          rscale,
          negative,
          0,
          combinedOff,
        );
        if (exact?.exact !== undefined) return exact;
        if (
          hi.exp10 > 200 &&
          diff > 2 &&
          (diff > 16 || hi.mantissa + lo.mantissa * Math.pow(10, -diff) < 9.999999)
        ) {
          const loRat = magToCompactRational(lo);
          const foldedOff = loRat !== undefined ? addCompactOffsets(hi.offset, loRat) : undefined;
          if (foldedOff !== undefined) {
            const folded = makeExactUnfoldedMagnitude(
              hi.exp10,
              hi.exact.num,
              hi.exact.den,
              rscale,
              negative,
              0,
              foldedOff,
            );
            if (folded !== undefined) return folded;
          }
        }
        if (exact !== undefined) return exact;
      }
    }
    const hiDir = effectiveRoundDir(hi);
    const loDir = effectiveRoundDir(lo);
    const roundDir = combineRoundDirs(hiDir, loDir);
    if (roundDir !== undefined) {
      const hiNearOff =
        hi.offset !== undefined && hi.offset.num !== 0n && hi.exp10 - hi.offset.exp10 <= 16;
      const loNearOff =
        lo.offset !== undefined && lo.offset.num !== 0n && hi.exp10 - lo.offset.exp10 <= 16;
      if (diff <= 125) {
        const pow10 = 10n ** BigInt(diff);
        const sumNum = hi.exact.num * lo.exact.den * pow10 + lo.exact.num * hi.exact.den;
        const sumDen = hi.exact.den * lo.exact.den * pow10;
        const addErr = roundDir !== 0 ? combineAddErrBound(hi, lo, hiDir, loDir) : undefined;
        const exact = makeExactUnfoldedMagnitude(
          hi.exp10,
          sumNum,
          sumDen,
          rscale,
          negative,
          roundDir,
          undefined,
          addErr,
        );
        if (
          exact !== undefined &&
          ((!hiNearOff && !loNearOff) || isUnfoldedMagnitudeOverflow(exact))
        ) {
          return exact;
        }
      }
      if (diff > 125 && !hiNearOff) {
        // `hi.exact.den < 10^121`, so `lo < 10^(hi.exp10 - 125)` cannot carry into `10^(hi.exp10 + 1)`.
        const mantissa = Math.min(hi.mantissa, 9.999999999999998);
        const fallbackErr = roundDir !== 0 ? combineAddErrBound(hi, lo, hiDir, loDir) : undefined;
        return {
          exp10: hi.exp10,
          mantissa,
          exactExp10: true,
          ...(roundDir !== 0 ? { roundDir } : {}),
          ...(roundDir !== 0 && fallbackErr !== undefined ? { roundErr: fallbackErr } : {}),
          estLog10: hi.estLog10,
          rscale,
          negative,
        };
      }
    } else if (diff <= 125 && hi.offset === undefined && lo.offset === undefined) {
      const hiLower = hiDir < 0 ? shiftUpperBoundToLower(hi) : hi;
      const loLower = loDir < 0 ? shiftUpperBoundToLower(lo) : lo;
      if (hiLower?.exact !== undefined && loLower?.exact !== undefined) {
        const hi2 = hiLower.exp10 >= loLower.exp10 ? hiLower : loLower;
        const lo2 = hiLower.exp10 >= loLower.exp10 ? loLower : hiLower;
        const hi2Exact = hi2.exact;
        const lo2Exact = lo2.exact;
        const diff2 = hi2.exp10 - lo2.exp10;
        if (hi2Exact !== undefined && lo2Exact !== undefined && diff2 <= 125) {
          const pow10 = 10n ** BigInt(diff2);
          const sumNum = hi2Exact.num * lo2Exact.den * pow10 + lo2Exact.num * hi2Exact.den;
          const sumDen = hi2Exact.den * lo2Exact.den * pow10;
          const addErr = combineAddErrBound(hi2, lo2, 1, 1);
          const exact = makeExactUnfoldedMagnitude(
            hi2.exp10,
            sumNum,
            sumDen,
            rscale,
            negative,
            1,
            undefined,
            addErr,
          );
          if (exact !== undefined) return exact;
        }
      }
    }
  }
  const sumMantissa = diff > 16 ? hi.mantissa : hi.mantissa + lo.mantissa * Math.pow(10, -diff);
  return makeUnfoldedMagnitude(hi.exp10, sumMantissa, rscale, negative);
}

function isProvenExactRounded(mag: UnfoldedNumericMagnitude): boolean {
  return mag.exact !== undefined && (mag.roundDir ?? 0) === 0 && mag.offset === undefined;
}

function isProvenRoundedCompactBound(mag: UnfoldedNumericMagnitude): boolean {
  return (
    mag.exact !== undefined &&
    (effectiveRoundDir(mag) >= 0 || mag.offset !== undefined || mag.roundErr !== undefined)
  );
}

function roundUnfoldedMagnitude(
  inner: UnfoldedNumericMagnitude,
  fnName: "ROUND" | "FLOOR" | "CEIL" | "TRUNC",
  targetScale: number,
): UnfoldedNumericMagnitude {
  const primary = roundUnfoldedMagnitudeCore(stripCompactBound(inner), fnName, targetScale);
  if (inner.compactBound === undefined && inner.compactBoundHi === undefined) return primary;
  let out = primary;
  for (const cb of [inner.compactBound, inner.compactBoundHi]) {
    if (cb === undefined) continue;
    const boundRounded = roundUnfoldedMagnitudeCore(cb, fnName, targetScale);
    if (out.exact === undefined && isProvenExactRounded(boundRounded)) {
      return boundRounded;
    }
    if (isProvenRoundedCompactBound(boundRounded)) {
      out = attachCompactBound(out, boundRounded) ?? out;
    }
  }
  return out;
}

function tryRoundSmallShiftExactOrCompactBound(
  inner: UnfoldedNumericMagnitude,
  fnName: "ROUND" | "FLOOR" | "CEIL" | "TRUNC",
  sc: number,
): UnfoldedNumericMagnitude | undefined {
  if (inner.exact !== undefined && inner.exp10 + sc >= 0) {
    const rounded = roundUnfoldedMagnitude(inner, fnName, sc);
    if (rounded.exact !== undefined) return rounded;
  }
  if (inner.exact === undefined) {
    for (const cb of [inner.compactBound, inner.compactBoundHi]) {
      if (cb?.exact !== undefined && cb.exp10 + sc >= 0) {
        const boundRounded = roundUnfoldedMagnitudeCore(cb, fnName, sc);
        if (isProvenExactRounded(boundRounded)) {
          return boundRounded;
        }
      }
    }
  }
  return undefined;
}

function roundUnfoldedMagnitudeCore(
  inner: UnfoldedNumericMagnitude,
  fnName: "ROUND" | "FLOOR" | "CEIL" | "TRUNC",
  targetScale: number,
): UnfoldedNumericMagnitude {
  const outScale = Math.max(0, targetScale);
  if (inner.exact !== undefined) {
    const shift = inner.exp10 + targetScale;
    const innerDir = effectiveRoundDir(inner);
    // Exact small-digit rounding (`0 <= shift <= 118`, result has `<= 119` significant digits,
    // fitting inside `MAX_EXACT_RATIONAL_HEX = 100`): materialize the exact rounded integer
    // multiple of `10^(-targetScale)` directly when prior error bound proves the rounding outcome.
    if (shift >= 0 && shift <= 118) {
      // Exact small-digit rounding when `inner` carries an exact `ExactRationalOffset` within 125
      // digits of the rounding grid: combine `(exact + offset) * 10^targetScale` exactly.
      if ((inner.roundDir ?? 0) === 0 && inner.offset !== undefined && inner.offset.num !== 0n) {
        const offShift = inner.offset.exp10 + targetScale;
        if (offShift >= -125 && offShift <= 125) {
          const eNum = inner.exact.num * 10n ** BigInt(shift);
          const eDen = inner.exact.den;
          const oNum =
            offShift >= 0 ? inner.offset.num * 10n ** BigInt(offShift) : inner.offset.num;
          const oDen =
            offShift >= 0 ? inner.offset.den : inner.offset.den * 10n ** BigInt(-offShift);
          const totNum = eNum * oDen + oNum * eDen;
          const totDen = eDen * oDen;
          if (totNum > 0n) {
            const q = totNum / totDen;
            const r = totNum - q * totDen;
            let roundedInt: bigint;
            if (r === 0n || fnName === "TRUNC") {
              roundedInt = q;
            } else if (fnName === "FLOOR") {
              roundedInt = inner.negative ? q + 1n : q;
            } else if (fnName === "CEIL") {
              roundedInt = inner.negative ? q : q + 1n;
            } else {
              roundedInt = 2n * r >= totDen ? q + 1n : q;
            }
            if (roundedInt > 0n) {
              const exactRounded = makeExactUnfoldedMagnitude(
                -targetScale,
                roundedInt,
                1n,
                outScale,
                inner.negative,
                0,
              );
              if (exactRounded !== undefined) return exactRounded;
            }
          }
        }
      }
      const errSign = innerDir;
      const errBound = effectiveErrBound(inner);
      if (
        errSign === 0 ||
        (errBound !== undefined && errBoundStrictlyLessThanRatio(errBound, targetScale, 1n, 1n))
      ) {
        const scaledNum = inner.exact.num * 10n ** BigInt(shift);
        const q0 = scaledNum / inner.exact.den;
        const r0 = scaledNum - q0 * inner.exact.den;
        let roundedInt: bigint | undefined;
        if (r0 === 0n) {
          if (errSign === 0) {
            roundedInt = q0;
          } else if (errSign > 0) {
            if (fnName === "ROUND") {
              if (
                errBound !== undefined &&
                errBoundStrictlyLessThanRatio(errBound, targetScale, 1n, 2n)
              ) {
                roundedInt = q0;
              }
            } else {
              const up =
                (fnName === "CEIL" && !inner.negative) || (fnName === "FLOOR" && inner.negative);
              roundedInt = up ? q0 + 1n : q0;
            }
          } else {
            if (fnName === "ROUND") {
              if (
                errBound !== undefined &&
                errBoundStrictlyLessThanRatio(errBound, targetScale, 1n, 2n)
              ) {
                roundedInt = q0;
              }
            } else {
              const down =
                fnName === "TRUNC" ||
                (fnName === "FLOOR" && !inner.negative) ||
                (fnName === "CEIL" && inner.negative);
              roundedInt = down ? q0 - 1n : q0;
            }
          }
        } else {
          const staysInOpenUnit =
            errSign === 0 ||
            (errBound !== undefined &&
              errBoundStrictlyLessThanRatio(
                errBound,
                targetScale,
                errSign < 0 ? r0 : inner.exact.den - r0,
                inner.exact.den,
              ));
          if (staysInOpenUnit) {
            if (fnName === "TRUNC") {
              roundedInt = q0;
            } else if (fnName === "FLOOR") {
              roundedInt = inner.negative ? q0 + 1n : q0;
            } else if (fnName === "CEIL") {
              roundedInt = inner.negative ? q0 : q0 + 1n;
            } else {
              const twice = 2n * r0;
              if (twice > inner.exact.den) {
                const staysAboveHalf =
                  errSign >= 0 ||
                  (errBound !== undefined &&
                    errBoundStrictlyLessThanRatio(
                      errBound,
                      targetScale,
                      twice - inner.exact.den,
                      2n * inner.exact.den,
                    ));
                if (staysAboveHalf) roundedInt = q0 + 1n;
              } else if (twice < inner.exact.den) {
                const staysBelowHalf =
                  errSign <= 0 ||
                  (errBound !== undefined &&
                    errBoundStrictlyLessThanRatio(
                      errBound,
                      targetScale,
                      inner.exact.den - twice,
                      2n * inner.exact.den,
                    ));
                if (staysBelowHalf) roundedInt = q0;
              } else {
                roundedInt = errSign >= 0 ? q0 + 1n : q0;
              }
            }
          }
        }
        if (roundedInt !== undefined && roundedInt > 0n) {
          const exactRounded = makeExactUnfoldedMagnitude(
            -targetScale,
            roundedInt,
            1n,
            outScale,
            inner.negative,
            0,
          );
          if (exactRounded !== undefined) return exactRounded;
        }
      }
    }
    if ((inner.roundDir ?? 0) === 0 && shift > 118) {
      const frac = fractionalPartMod1(inner.exact, inner.exp10, inner.offset, targetScale);
      if (frac !== undefined) {
        if (frac.num === 0n) {
          return { ...inner, rscale: outScale };
        }
        let roundUpMagnitude: boolean;
        if (fnName === "TRUNC") {
          roundUpMagnitude = false;
        } else if (fnName === "FLOOR") {
          roundUpMagnitude = inner.negative;
        } else if (fnName === "CEIL") {
          roundUpMagnitude = !inner.negative;
        } else {
          roundUpMagnitude = 2n * frac.num >= frac.den;
        }
        const delta = makeCompactOffset(
          roundUpMagnitude ? frac.den - frac.num : -frac.num,
          frac.den,
          -targetScale,
        );
        const newOffset = delta !== undefined ? addCompactOffsets(inner.offset, delta) : undefined;
        if (newOffset !== undefined) {
          const updated = makeExactUnfoldedMagnitude(
            inner.exp10,
            inner.exact.num,
            inner.exact.den,
            outScale,
            inner.negative,
            0,
            newOffset,
          );
          if (updated !== undefined) return updated;
        }
        const dir: -1 | 0 | 1 | undefined =
          roundUpMagnitude && innerDir >= 0
            ? 1
            : !roundUpMagnitude && innerDir <= 0
              ? -1
              : undefined;
        if (dir !== undefined) {
          const stepErr = rationalErrBound(
            roundUpMagnitude ? frac.den - frac.num : frac.num,
            frac.den,
            -targetScale,
          );
          const totalErr = addPriorErrBound(inner, stepErr);
          const updated = makeExactUnfoldedMagnitude(
            inner.exp10,
            inner.exact.num,
            inner.exact.den,
            outScale,
            inner.negative,
            dir,
            undefined,
            totalErr,
          );
          if (updated !== undefined) return updated;
        }
      } else if (inner.offset !== undefined && inner.offset.num !== 0n) {
        const denDigits = inner.exact.den.toString().length;
        if (-targetScale > inner.offset.exp10 + denDigits + 2) {
          const r1 =
            (inner.exact.num * powModBigInt(10n, BigInt(shift), inner.exact.den)) % inner.exact.den;
          let roundUpMagnitude: boolean | undefined;
          if (fnName === "TRUNC") {
            roundUpMagnitude = r1 > 0n ? false : undefined;
          } else if (fnName === "FLOOR") {
            roundUpMagnitude = r1 > 0n ? inner.negative : undefined;
          } else if (fnName === "CEIL") {
            roundUpMagnitude = r1 > 0n ? !inner.negative : undefined;
          } else if (2n * r1 > inner.exact.den) {
            roundUpMagnitude = true;
          } else if (2n * r1 < inner.exact.den && r1 > 0n) {
            roundUpMagnitude = false;
          }
          if (roundUpMagnitude !== undefined) {
            const exactOff = makeCompactOffset(
              roundUpMagnitude ? inner.exact.den - r1 : -r1,
              inner.exact.den,
              -targetScale,
            );
            const stepErr =
              exactOff !== undefined
                ? undefined
                : rationalErrBound(
                    roundUpMagnitude ? inner.exact.den - r1 : r1,
                    inner.exact.den,
                    -targetScale,
                  );
            const updated = makeExactUnfoldedMagnitude(
              inner.exp10,
              inner.exact.num,
              inner.exact.den,
              outScale,
              inner.negative,
              exactOff !== undefined ? 0 : roundUpMagnitude ? 1 : -1,
              exactOff,
              stepErr,
            );
            if (updated !== undefined) return updated;
          }
        }
      }
    }
    // Bounded-error rounding for large `shift > 118`: when `|actual - exact| * 10^targetScale <= eps < 1`,
    // `r1 = (exact * 10^targetScale) mod 1` determines the exact rounded grid point (absorbing prior error).
    if (shift > 118 && innerDir !== 0) {
      const errBound = effectiveErrBound(inner);
      if (errBound !== undefined && errBoundStrictlyLessThanRatio(errBound, targetScale, 1n, 1n)) {
        const r1 =
          (inner.exact.num * powModBigInt(10n, BigInt(shift), inner.exact.den)) % inner.exact.den;
        if (r1 === 0n) {
          let deltaUnit: -1 | 0 | 1 | undefined;
          if (fnName === "ROUND") {
            if (errBoundStrictlyLessThanRatio(errBound, targetScale, 1n, 2n)) deltaUnit = 0;
          } else if (innerDir > 0) {
            const up =
              (fnName === "CEIL" && !inner.negative) || (fnName === "FLOOR" && inner.negative);
            deltaUnit = up ? 1 : 0;
          } else {
            const down =
              fnName === "TRUNC" ||
              (fnName === "FLOOR" && !inner.negative) ||
              (fnName === "CEIL" && inner.negative);
            deltaUnit = down ? -1 : 0;
          }
          if (deltaUnit === 0) {
            const updated = makeExactUnfoldedMagnitude(
              inner.exp10,
              inner.exact.num,
              inner.exact.den,
              outScale,
              inner.negative,
              0,
            );
            if (updated !== undefined) return updated;
          } else if (deltaUnit !== undefined) {
            const unitOff = makeCompactOffset(BigInt(deltaUnit), 1n, -targetScale);
            const updated = makeExactUnfoldedMagnitude(
              inner.exp10,
              inner.exact.num,
              inner.exact.den,
              outScale,
              inner.negative,
              unitOff !== undefined ? 0 : deltaUnit,
              unitOff,
              unitOff !== undefined ? undefined : makeErrBound(1, -targetScale),
            );
            if (updated !== undefined) return updated;
          }
        } else {
          const staysInOpenUnit = errBoundStrictlyLessThanRatio(
            errBound,
            targetScale,
            innerDir < 0 ? r1 : inner.exact.den - r1,
            inner.exact.den,
          );
          if (staysInOpenUnit) {
            let roundUpMagnitude: boolean | undefined;
            if (fnName === "TRUNC") {
              roundUpMagnitude = false;
            } else if (fnName === "FLOOR") {
              roundUpMagnitude = inner.negative;
            } else if (fnName === "CEIL") {
              roundUpMagnitude = !inner.negative;
            } else {
              const twice = 2n * r1;
              if (twice > inner.exact.den) {
                const staysAboveHalf =
                  innerDir >= 0 ||
                  errBoundStrictlyLessThanRatio(
                    errBound,
                    targetScale,
                    twice - inner.exact.den,
                    2n * inner.exact.den,
                  );
                if (staysAboveHalf) roundUpMagnitude = true;
              } else if (twice < inner.exact.den) {
                const staysBelowHalf =
                  innerDir <= 0 ||
                  errBoundStrictlyLessThanRatio(
                    errBound,
                    targetScale,
                    inner.exact.den - twice,
                    2n * inner.exact.den,
                  );
                if (staysBelowHalf) roundUpMagnitude = false;
              } else {
                roundUpMagnitude = innerDir >= 0;
              }
            }
            if (roundUpMagnitude !== undefined) {
              const deltaOff = makeCompactOffset(
                roundUpMagnitude ? inner.exact.den - r1 : -r1,
                inner.exact.den,
                -targetScale,
              );
              const stepErr =
                deltaOff !== undefined
                  ? undefined
                  : rationalErrBound(
                      roundUpMagnitude ? inner.exact.den - r1 : r1,
                      inner.exact.den,
                      -targetScale,
                    );
              const updated = makeExactUnfoldedMagnitude(
                inner.exp10,
                inner.exact.num,
                inner.exact.den,
                outScale,
                inner.negative,
                deltaOff !== undefined ? 0 : roundUpMagnitude ? 1 : -1,
                deltaOff,
                stepErr,
              );
              if (updated !== undefined) return updated;
            }
          }
        }
      }
    }
    // Monotonic rounding preserves exact direction when rounding error is negligible (`shift > 118`),
    // even when `inner` had a non-zero crude `roundDir` (e.g. `CEIL(POWER(10.0,131071)/6::numeric(102,101))`).
    if (shift > 118) {
      const monotonicUp =
        (fnName === "CEIL" && !inner.negative) || (fnName === "FLOOR" && inner.negative);
      const monotonicDown =
        fnName === "TRUNC" ||
        (fnName === "FLOOR" && !inner.negative) ||
        (fnName === "CEIL" && inner.negative);
      const nextErr = addPriorErrBound(inner, makeErrBound(1, -targetScale));
      if (monotonicUp && innerDir >= 0) {
        const updated = makeExactUnfoldedMagnitude(
          inner.exp10,
          inner.exact.num,
          inner.exact.den,
          outScale,
          inner.negative,
          innerDir > 0 ? 1 : 0,
          undefined,
          nextErr,
        );
        if (updated !== undefined) return updated;
      }
      if (monotonicUp && innerDir < 0 && inner.roundErr !== undefined) {
        const lb = shiftUpperBoundToLower(inner);
        if (lb?.exact !== undefined) {
          const lbErr = addErrBounds(lb.roundErr, makeErrBound(1, -targetScale));
          const updated = makeExactUnfoldedMagnitude(
            lb.exp10,
            lb.exact.num,
            lb.exact.den,
            outScale,
            inner.negative,
            1,
            undefined,
            lbErr,
          );
          if (updated !== undefined) return updated;
        }
      }
      if (monotonicDown && innerDir <= 0) {
        const updated = makeExactUnfoldedMagnitude(
          inner.exp10,
          inner.exact.num,
          inner.exact.den,
          outScale,
          inner.negative,
          innerDir < 0 ? -1 : 0,
          undefined,
          nextErr,
        );
        if (updated !== undefined) return updated;
      }
      if (monotonicDown && innerDir > 0 && inner.roundErr !== undefined) {
        const rawDelta = inner.exp10 - (inner.roundErr.exp10 + 1);
        if (rawDelta >= 1) {
          const effDelta = Math.min(rawDelta, TRUNCATED_BOUND_DEC_DIGITS);
          const effStepExp = inner.exp10 - effDelta;
          const shiftPow = 10n ** BigInt(effDelta);
          const qStep = (inner.exact.num * shiftPow) / inner.exact.den;
          const ubErr = addErrBounds(makeErrBound(2, effStepExp), makeErrBound(1, -targetScale));
          const updated = makeExactUnfoldedMagnitude(
            inner.exp10,
            qStep + 2n,
            shiftPow,
            outScale,
            inner.negative,
            -1,
            undefined,
            ubErr,
          );
          if (updated !== undefined) return updated;
        }
      }
    }
  }
  return {
    exp10: inner.exp10,
    mantissa: inner.mantissa,
    estLog10: inner.estLog10,
    rscale: outScale,
    negative: inner.negative,
  };
}

function isUnfoldedZeroConstant(expression: Expression, memo: ConstEvalMemo): boolean {
  const cached = memo.unfoldedZero.get(expression);
  if (cached !== undefined) return cached;
  memo.unfoldedZero.set(expression, false);
  const expr = unwrapGuardedExpression(expression);
  let result = false;
  if (expr.kind === "binary" && isUnaryMinusExpression(expr)) {
    result = isUnfoldedZeroConstant(expr.right, memo);
  } else if (
    expr.kind === "call" &&
    (expr.name === "ABS" || expr.name === "SQRT") &&
    expr.arguments.length === 1 &&
    expr.arguments[0] !== undefined
  ) {
    result = isUnfoldedZeroConstant(expr.arguments[0], memo);
  } else if (expr.kind === "binary" && expr.operator === "/") {
    const lEv = tryEvalSafeConstant(expr.left, memo);
    const rEv = tryEvalSafeConstant(expr.right, memo);
    const leftZero =
      (lEv.ok && lEv.val.kind !== "null" && isZeroConstantValue(lEv.val)) ||
      (!lEv.ok && !lEv.mayError && isUnfoldedZeroConstant(expr.left, memo));
    const rMag = unfoldedNumericExpOrPowerMagnitude(expr.right, memo);
    if (leftZero) {
      const rKind = classifyLogOperand(expr.right, memo);
      const rightUntypedNonZero =
        rEv.ok &&
        rEv.val.kind === "text" &&
        rEv.val.unknown === true &&
        (() => {
          const conv = convertConstantToSqlType(rEv.val, "numeric");
          return conv.ok && conv.val.kind === "numeric" && conv.val.value.coeff !== 0n;
        })();
      const rightDividesZeroToZero =
        rKind !== "nan" &&
        rKind !== "null" &&
        (rMag !== undefined ||
          rightUntypedNonZero ||
          rKind === "gt_one" ||
          rKind === "one" ||
          rKind === "unit_open" ||
          rKind === "pos_inf" ||
          rKind === "neg_inf" ||
          (rEv.ok &&
            rEv.val.kind === "float" &&
            Number.isFinite(rEv.val.value) &&
            rEv.val.value !== 0));
      if (rightDividesZeroToZero) {
        result = true;
      }
    } else if (rMag !== undefined) {
      const lMag = unfoldedNumericExpOrPowerMagnitude(expr.left, memo);
      if (lMag !== undefined) {
        const quot = divideUnfoldedMagnitudes(lMag, rMag, true);
        if (quot !== undefined && isDivisionUnderflowToZero(quot, pgSelectDivScale(lMag, rMag))) {
          result = true;
        }
      }
    }
  } else if (expr.kind === "binary" && expr.operator === "*") {
    const lEv = tryEvalSafeConstant(expr.left, memo);
    const rEv = tryEvalSafeConstant(expr.right, memo);
    const leftZero =
      (lEv.ok && lEv.val.kind !== "null" && isZeroConstantValue(lEv.val)) ||
      (!lEv.ok && !lEv.mayError && isUnfoldedZeroConstant(expr.left, memo));
    const rightZero =
      (rEv.ok && rEv.val.kind !== "null" && isZeroConstantValue(rEv.val)) ||
      (!rEv.ok && !rEv.mayError && isUnfoldedZeroConstant(expr.right, memo));
    if (leftZero && isKnownFiniteNumericKind(classifyLogOperand(expr.right, memo))) {
      result = true;
    } else if (rightZero && isKnownFiniteNumericKind(classifyLogOperand(expr.left, memo))) {
      result = true;
    }
  }
  memo.unfoldedZero.set(expression, result);
  return result;
}

function unfoldedNumericExpOrPowerMagnitudeUncached(
  expression: Expression,
  memo: ConstEvalMemo,
): UnfoldedNumericMagnitude | undefined {
  const expr = unwrapGuardedExpression(expression);
  const direct = tryEvalSafeConstant(expr, memo);
  if (direct.ok) {
    if (direct.val.kind === "numeric") {
      if (direct.val.value.coeff === 0n) return undefined;
      const abs = direct.val.value.coeff < 0n ? -direct.val.value.coeff : direct.val.value.coeff;
      return makeUnfoldedMagnitudeFromDecimal(
        abs,
        direct.val.value.scale,
        direct.val.value.coeff < 0n,
        rawNumericLiteralText(expr),
      );
    }
    if (direct.val.kind === "int") {
      if (direct.val.value === 0n) return undefined;
      const abs = direct.val.value < 0n ? -direct.val.value : direct.val.value;
      return makeUnfoldedMagnitudeFromDecimal(abs, 0, direct.val.value < 0n);
    }
    return undefined;
  }
  if (expr.kind === "binary" && isUnaryMinusExpression(expr)) {
    const inner = unfoldedNumericExpOrPowerMagnitude(expr.right, memo);
    return inner === undefined
      ? undefined
      : {
          ...inner,
          negative: !inner.negative,
          ...(inner.compactBound !== undefined
            ? { compactBound: { ...inner.compactBound, negative: !inner.compactBound.negative } }
            : {}),
          ...(inner.compactBoundHi !== undefined
            ? {
                compactBoundHi: {
                  ...inner.compactBoundHi,
                  negative: !inner.compactBoundHi.negative,
                },
              }
            : {}),
        };
  }
  if (expr.kind === "binary" && expr.operator === "*") {
    const lMag = unfoldedNumericExpOrPowerMagnitude(expr.left, memo);
    const rMag = unfoldedNumericExpOrPowerMagnitude(expr.right, memo);
    if (lMag !== undefined && rMag !== undefined) {
      return multiplyUnfoldedMagnitudes(lMag, rMag);
    }
    return undefined;
  }
  if (expr.kind === "binary" && expr.operator === "/") {
    const lMag = unfoldedNumericExpOrPowerMagnitude(expr.left, memo);
    const rMag = unfoldedNumericExpOrPowerMagnitude(expr.right, memo);
    if (lMag !== undefined && rMag !== undefined) {
      const quotExact = divideUnfoldedMagnitudes(lMag, rMag, true);
      if (
        quotExact === undefined ||
        isDivisionUnderflowToZero(quotExact, pgSelectDivScale(lMag, rMag))
      ) {
        return undefined;
      }
      return divideUnfoldedMagnitudes(lMag, rMag, false);
    }
    return undefined;
  }
  if (expr.kind === "binary" && expr.operator === "+") {
    const lMag = unfoldedNumericExpOrPowerMagnitude(expr.left, memo);
    const rMag = unfoldedNumericExpOrPowerMagnitude(expr.right, memo);
    if (lMag === undefined || rMag === undefined) return undefined;
    if (lMag.negative !== rMag.negative) return undefined;
    return addSameSignMagnitudes(lMag, rMag, lMag.negative);
  }
  if (expr.kind === "binary" && expr.operator === "-") {
    const lMag = unfoldedNumericExpOrPowerMagnitude(expr.left, memo);
    const rMag = unfoldedNumericExpOrPowerMagnitude(expr.right, memo);
    if (lMag === undefined || rMag === undefined) return undefined;
    if (lMag.negative === rMag.negative) return undefined;
    return addSameSignMagnitudes(lMag, rMag, lMag.negative);
  }
  if (expr.kind !== "call") return undefined;
  if (expr.name === "ABS" && expr.arguments.length === 1 && expr.arguments[0] !== undefined) {
    const inner = unfoldedNumericExpOrPowerMagnitude(expr.arguments[0], memo);
    return inner === undefined
      ? undefined
      : {
          ...inner,
          negative: false,
          ...(inner.compactBound !== undefined
            ? { compactBound: { ...inner.compactBound, negative: false } }
            : {}),
          ...(inner.compactBoundHi !== undefined
            ? { compactBoundHi: { ...inner.compactBoundHi, negative: false } }
            : {}),
        };
  }
  if (expr.name === "SQRT" && expr.arguments.length === 1 && expr.arguments[0] !== undefined) {
    const inner = unfoldedNumericExpOrPowerMagnitude(expr.arguments[0], memo);
    if (inner === undefined || inner.negative) return undefined;
    const innerWeight = nbaseWeightAndFirstDigit(inner).weight;
    const sqrtScale = Math.min(
      NUMERIC_MAX_DIV_SCALE,
      Math.max(0, inner.rscale, 15 - 2 * innerWeight),
    );
    if (
      inner.exact?.num === 1n &&
      inner.exact.den === 1n &&
      (inner.exp10 & 1) === 0 &&
      (inner.roundDir ?? 0) === 0
    ) {
      const halfExp = inner.exp10 / 2;
      if (inner.offset === undefined) {
        return makeExactUnfoldedMagnitude(halfExp, 1n, 1n, sqrtScale, false);
      }
      // For `SQRT(10^(2k) + off)` with positive `off`, `sqrt - 10^k ≈ off / (2 * 10^k)`,
      // which rounds to exact `10^k` at `sqrtScale` whenever `k > sqrtScale + off.exp10 + 3`.
      if (inner.offset.num > 0n && halfExp > sqrtScale + inner.offset.exp10 + 3) {
        return makeExactUnfoldedMagnitude(halfExp, 1n, 1n, sqrtScale, false);
      }
    }
    return makeUnfoldedMagnitudeFromLog10(inner.estLog10 / 2, sqrtScale, false);
  }
  if (
    (expr.name === "ROUND" ||
      expr.name === "FLOOR" ||
      expr.name === "CEIL" ||
      expr.name === "TRUNC") &&
    expr.arguments[0] !== undefined
  ) {
    if (expr.arguments.length === 1) {
      const inner = unfoldedNumericExpOrPowerMagnitude(expr.arguments[0], memo);
      if (inner !== undefined) {
        if (inner.estLog10 > 12) {
          return roundUnfoldedMagnitude(inner, expr.name, 0);
        }
        return tryRoundSmallShiftExactOrCompactBound(inner, expr.name, 0);
      }
      return undefined;
    }
    if (
      (expr.name === "ROUND" || expr.name === "TRUNC") &&
      expr.arguments.length === 2 &&
      expr.arguments[1] !== undefined
    ) {
      const sEv = tryEvalSafeConstant(expr.arguments[1], memo);
      if (sEv.ok && sEv.val.kind === "int" && intFitsType(sEv.val.value, "int4")) {
        const sc = Number(sEv.val.value);
        const inner = unfoldedNumericExpOrPowerMagnitude(expr.arguments[0], memo);
        if (inner !== undefined) {
          if (inner.estLog10 + Math.min(0, sc) > 12) {
            return roundUnfoldedMagnitude(inner, expr.name, sc);
          }
          return tryRoundSmallShiftExactOrCompactBound(inner, expr.name, sc);
        }
      }
    }
    return undefined;
  }
  if (expr.name === "EXP" && expr.arguments.length === 1 && expr.arguments[0] !== undefined) {
    const ev = tryEvalSafeConstant(expr.arguments[0], memo);
    if (ev.ok && ev.val.kind === "numeric") {
      const fl = Number(exactDecimalToString(ev.val.value));
      if (Number.isFinite(fl) && fl < PG_EXP_OVERFLOW_LN) {
        const estLog10 = fl / Math.LN10;
        return makeUnfoldedMagnitudeFromLog10(
          estLog10,
          pgNumericDisplayScale(estLog10, ev.val.value.scale),
          false,
        );
      }
    }
    return undefined;
  }
  if (
    expr.name === "POWER" &&
    expr.arguments.length === 2 &&
    expr.arguments[0] !== undefined &&
    expr.arguments[1] !== undefined
  ) {
    const aEv = tryEvalSafeConstant(expr.arguments[0], memo);
    const bEv = tryEvalSafeConstant(expr.arguments[1], memo);
    if (!aEv.ok || !bEv.ok || !isPowerNumericOverload(aEv.val.sqlType, bEv.val.sqlType)) {
      return undefined;
    }
    const aDec = toExactDecimal(
      aEv.val.kind === "text" && aEv.val.unknown === true
        ? (() => {
            const c = convertConstantToSqlType(aEv.val, "numeric");
            return c.ok ? c.val : aEv.val;
          })()
        : aEv.val,
    );
    const bDec = toExactDecimal(
      bEv.val.kind === "text" && bEv.val.unknown === true
        ? (() => {
            const c = convertConstantToSqlType(bEv.val, "numeric");
            return c.ok ? c.val : bEv.val;
          })()
        : bEv.val,
    );
    if (
      aDec === undefined ||
      bDec === undefined ||
      isExactDecimalZero(aDec) ||
      isExactDecimalZero(bDec) ||
      isExactDecimalAbsOne(aDec)
    ) {
      return undefined;
    }
    const absA = aDec.coeff < 0n ? -aDec.coeff : aDec.coeff;
    const pow10Base = exactPowerOfTenExponent(
      absA,
      aDec.scale,
      rawNumericLiteralText(expr.arguments[0]),
    );
    const intExp = exactDecimalIntegerValue(bDec);
    if (
      pow10Base !== undefined &&
      intExp !== undefined &&
      intExp >= -2_147_483_648n &&
      intExp <= 2_147_483_647n
    ) {
      const exactExp10 = pow10Base * Number(intExp);
      const rscale = pgNumericDisplayScale(exactExp10, aDec.scale, bDec.scale);
      if (exactExp10 < -(rscale + 1)) return undefined;
      return makeExactUnfoldedMagnitude(
        exactExp10,
        1n,
        1n,
        rscale,
        isExactDecimalNegative(aDec) && isExactDecimalOddInt(bDec),
      );
    }
    const est = estimateNumericPowerLn(absA, aDec.scale, bDec.coeff, bDec.scale);
    if (est !== undefined) {
      const rscale = pgNumericDisplayScale(est.estLog10, aDec.scale, bDec.scale);
      if (est.estLog10 < -(rscale + 1)) return undefined;
      return makeUnfoldedMagnitudeFromLog10(
        est.estLog10,
        rscale,
        isExactDecimalNegative(aDec) && isExactDecimalOddInt(bDec),
      );
    }
  }
  return undefined;
}

const FLOAT8_OVERFLOW_LOG10 = 308.25471555991675;
const FLOAT8_UNDERFLOW_LOG10 = (-1075 * Math.LN2) / Math.LN10;
const FLOAT4_OVERFLOW_LOG10 = Math.log10((2 - 2 ** -24) * 2 ** 127);
const FLOAT4_UNDERFLOW_LOG10 = (-150 * Math.LN2) / Math.LN10;
const INT2_POS_OVERFLOW_LOG10 = Math.log10(32767.5);
const INT2_NEG_OVERFLOW_LOG10 = Math.log10(32768.5);
const INT4_POS_OVERFLOW_LOG10 = Math.log10(2147483647.5);
const INT4_NEG_OVERFLOW_LOG10 = Math.log10(2147483648.5);
const INT8_OVERFLOW_LOG10 = 18.964889726830812;

function unfoldedNumericConversionMayError(
  expression: Expression,
  targetType: ConstantSqlType,
  memo: ConstEvalMemo,
  precision?: number,
  scale?: number,
): boolean {
  const mag = unfoldedNumericExpOrPowerMagnitude(expression, memo);
  if (mag === undefined) return false;
  if (targetType === "numeric" && precision !== undefined) {
    const maxIntDigits = precision - (scale ?? 0);
    return mag.estLog10 >= maxIntDigits;
  }
  if (targetType === "float4" || targetType === "float8") {
    const maxLog10 = targetType === "float4" ? FLOAT4_OVERFLOW_LOG10 : FLOAT8_OVERFLOW_LOG10;
    const minLog10 = targetType === "float4" ? FLOAT4_UNDERFLOW_LOG10 : FLOAT8_UNDERFLOW_LOG10;
    if (mag.estLog10 > maxLog10) return true;
    if (mag.estLog10 < minLog10 && mag.estLog10 > -(mag.rscale + 0.3011)) return true;
    return false;
  }
  if (targetType === "int2") {
    return mag.estLog10 > (mag.negative ? INT2_NEG_OVERFLOW_LOG10 : INT2_POS_OVERFLOW_LOG10);
  }
  if (targetType === "int4") {
    return mag.estLog10 > (mag.negative ? INT4_NEG_OVERFLOW_LOG10 : INT4_POS_OVERFLOW_LOG10);
  }
  if (targetType === "int8") {
    return mag.estLog10 > INT8_OVERFLOW_LOG10 + 1e-12;
  }
  return false;
}

function branchConversionMayError(
  expression: Expression,
  targetType: ConstantSqlType,
  memo: ConstEvalMemo,
): boolean {
  const ev = tryEvalSafeConstant(expression, memo);
  if (!ev.ok) {
    if (!ev.mayError && (targetType === "float4" || targetType === "float8")) {
      const raw = rawNumericLiteralText(expression);
      if (raw !== undefined) {
        const fl = parseFloatConstantText(raw, targetType);
        return !fl.ok && fl.mayError;
      }
    }
    if (!ev.mayError && unfoldedNumericConversionMayError(expression, targetType, memo)) {
      return true;
    }
    return ev.mayError;
  }
  if (ev.val.kind === "null" || ev.val.sqlType === targetType) return false;
  const conv = convertConstantToSqlType(ev.val, targetType);
  return !conv.ok && conv.mayError;
}

function inferConstantSqlType(expression: Expression, memo: ConstEvalMemo): InferredSqlType {
  if (memo.types.has(expression)) return memo.types.get(expression);
  memo.types.set(expression, undefined);
  let result: InferredSqlType;
  const expr = unwrapGuardedExpression(expression);
  switch (expr.kind) {
    case "literal": {
      result = literalSqlType(expr);
      break;
    }
    case "binary": {
      if (expr.operator === "||") {
        result = "text";
      } else if (isUnaryMinusExpression(expr)) {
        if (expr.right.kind === "literal") {
          const raw =
            expr.right.exactText ??
            (typeof expr.right.value === "number" ? String(expr.right.value) : undefined);
          const normalized =
            raw !== undefined && /^\d+$/.test(raw) ? raw.replace(/^0+(?=\d)/, "") : undefined;
          if (normalized === "2147483648") {
            result = "int4";
            break;
          }
          if (normalized === "9223372036854775808") {
            result = "int8";
            break;
          }
        }
        const innerType = inferConstantSqlType(expr.right, memo);
        result = isNumericSqlType(innerType) ? innerType : undefined;
      } else {
        const l = inferConstantSqlType(expr.left, memo);
        const r = inferConstantSqlType(expr.right, memo);
        result = binaryNumericSqlType(l, r, expr.operator);
      }
      break;
    }
    case "call": {
      if (expr.name === "CAST") {
        const info = parseCastTarget(expr.arguments[1]);
        result = info === undefined || info.invalid === true ? undefined : info.sqlType;
      } else if (expr.name === "DIV") {
        result = "numeric";
      } else if (expr.name === "MOD") {
        const l =
          expr.arguments[0] !== undefined
            ? inferConstantSqlType(expr.arguments[0], memo)
            : undefined;
        const r =
          expr.arguments[1] !== undefined
            ? inferConstantSqlType(expr.arguments[1], memo)
            : undefined;
        result = binaryNumericSqlType(l, r, "%");
      } else if (expr.name === "ABS" && expr.arguments[0] !== undefined) {
        const argType = inferConstantSqlType(expr.arguments[0], memo);
        // PostgreSQL resolves ABS(unknown|untyped NULL) to its preferred numeric type, float8.
        result =
          argType === null || argType === "unknown"
            ? "float8"
            : isNumericSqlType(argType)
              ? argType
              : undefined;
      } else if (expr.name === "COALESCE") {
        const resolved = resolveCommonBranchType(expr.arguments, memo);
        result = resolved.ok ? resolved.sqlType : undefined;
      } else if (expr.name === "NULLIF" && expr.arguments[0] !== undefined) {
        const l = inferConstantSqlType(expr.arguments[0], memo);
        const r =
          expr.arguments[1] !== undefined
            ? inferConstantSqlType(expr.arguments[1], memo)
            : undefined;
        result = nullifResultSqlType(l, r);
      } else if (STRICT_STRING_TO_INT_FNS.has(expr.name)) {
        result = "int4";
      } else if (
        (expr.name === "ROUND" ||
          expr.name === "FLOOR" ||
          expr.name === "CEIL" ||
          expr.name === "TRUNC" ||
          expr.name === "SIGN" ||
          expr.name === "SQRT" ||
          expr.name === "EXP" ||
          expr.name === "LN" ||
          expr.name === "LOG10" ||
          expr.name === "LOG") &&
        expr.arguments[0] !== undefined
      ) {
        if (
          (expr.name === "ROUND" || expr.name === "TRUNC" || expr.name === "LOG") &&
          expr.arguments.length >= 2
        ) {
          result = "numeric";
        } else {
          const argType = inferConstantSqlType(expr.arguments[0], memo);
          if (expr.name === "TRUNC" && (argType === null || argType === "unknown")) {
            result = undefined;
          } else {
            result =
              argType === "numeric"
                ? "numeric"
                : argType === null || argType === "unknown" || isNumericSqlType(argType)
                  ? "float8"
                  : undefined;
          }
        }
      } else if (
        expr.name === "POWER" &&
        expr.arguments[0] !== undefined &&
        expr.arguments[1] !== undefined
      ) {
        const l = inferConstantSqlType(expr.arguments[0], memo);
        const r = inferConstantSqlType(expr.arguments[1], memo);
        const lOk = l === null || l === "unknown" || isNumericSqlType(l);
        const rOk = r === null || r === "unknown" || isNumericSqlType(r);
        result = lOk && rOk ? (isPowerNumericOverload(l, r) ? "numeric" : "float8") : undefined;
      }
      break;
    }
    case "case": {
      const outputs: Expression[] = expr.branches.map((branch) => branch.then);
      if (expr.otherwise !== undefined) outputs.push(expr.otherwise);
      const resolved = resolveCommonBranchType(outputs, memo);
      result = resolved.ok ? resolved.sqlType : undefined;
      break;
    }
    default:
      result = undefined;
  }
  memo.types.set(expression, result);
  return result;
}

function tryEvalSafeConstant(expression: Expression, memo: ConstEvalMemo): ConstantEval {
  const cached = memo.evals.get(expression);
  if (cached !== undefined) return cached;
  const computed = tryEvalSafeConstantUncached(expression, memo);
  memo.evals.set(expression, computed);
  return computed;
}

function tryEvalSafeConstantUncached(expression: Expression, memo: ConstEvalMemo): ConstantEval {
  switch (expression.kind) {
    case "literal": {
      if (expression.value === null) return { ok: true, val: { kind: "null" } };
      if (expression.sqlDomain?.kind === "numeric" && expression.exactText !== undefined) {
        if (/^\d+$/.test(expression.exactText)) {
          const b = BigInt(expression.exactText);
          if (b <= INT4_MAX_BIG) {
            return { ok: true, val: { kind: "int", value: b, sqlType: "int4" } };
          }
          if (b <= INT8_MAX_BIG) {
            return { ok: true, val: { kind: "int", value: b, sqlType: "int8" } };
          }
          return {
            ok: true,
            val: { kind: "numeric", value: { coeff: b, scale: 0 }, sqlType: "numeric" },
          };
        }
        const dec = parseExactDecimal(expression.exactText);
        if (dec === undefined) return { ok: false, mayError: false };
        return { ok: true, val: { kind: "numeric", value: dec, sqlType: "numeric" } };
      }
      if (expression.internalSqlValue === true) return { ok: false, mayError: false };
      if (typeof expression.value === "boolean") {
        return { ok: true, val: { kind: "bool", value: expression.value, sqlType: "bool" } };
      }
      if (typeof expression.value === "string") {
        return {
          ok: true,
          val: { kind: "text", value: expression.value, sqlType: "text", unknown: true },
        };
      }
      if (typeof expression.value === "number") {
        if (expression.decimal === true || !Number.isInteger(expression.value)) {
          const dec = parseExactDecimal(expression.exactText ?? String(expression.value));
          if (dec === undefined) return { ok: false, mayError: false };
          return { ok: true, val: { kind: "numeric", value: dec, sqlType: "numeric" } };
        }
        const b = BigInt(expression.value);
        const sqlType = intFitsType(b, "int4") ? "int4" : "int8";
        return { ok: true, val: { kind: "int", value: b, sqlType } };
      }
      return { ok: false, mayError: false };
    }
    case "parameter":
      return { ok: false, mayError: false };
    case "case": {
      const outputs: Expression[] = expression.branches.map((branch) => branch.then);
      if (expression.otherwise !== undefined) outputs.push(expression.otherwise);
      const resolved = resolveCommonBranchType(outputs, memo);
      if (!resolved.ok) return resolved;
      let selected: ConstantEval | undefined;
      let selectedExpr: Expression | undefined;
      for (const branch of expression.branches) {
        if (hasConstantErrorCandidate(branch.when, memo)) return { ok: false, mayError: true };
        const cond = tryEvalConstantBool(branch.when, memo);
        if (cond === undefined) return { ok: false, mayError: false };
        if (cond === false || cond === null) continue;
        selectedExpr = branch.then;
        selected = tryEvalSafeConstant(branch.then, memo);
        break;
      }
      if (selected === undefined) {
        selectedExpr = expression.otherwise;
        selected =
          expression.otherwise === undefined
            ? { ok: true, val: { kind: "null" } }
            : tryEvalSafeConstant(expression.otherwise, memo);
      }
      if (!selected.ok) {
        // Out-of-cap numeric literal (e.g. 1e-4000 or -1e4000) converted to float4/float8 still overflows/underflows.
        if (
          !selected.mayError &&
          selectedExpr !== undefined &&
          (resolved.sqlType === "float4" || resolved.sqlType === "float8")
        ) {
          const raw = rawNumericLiteralText(selectedExpr);
          if (raw !== undefined) return parseRawNumericLiteralAsFloat(raw, resolved.sqlType);
        }
        return selected;
      }
      if (resolved.sqlType === null) return selected;
      if (selected.val.sqlType === resolved.sqlType) {
        if (selected.val.kind === "text" && selected.val.unknown === true) {
          return { ok: true, val: { kind: "text", value: selected.val.value, sqlType: "text" } };
        }
        return selected;
      }
      return convertConstantToSqlType(selected.val, resolved.sqlType);
    }
    case "binary": {
      if (isUnaryMinusExpression(expression)) {
        // Signed minimum literals `-2147483648` (int4) and `-9223372036854775808` (int8).
        if (expression.right.kind === "literal") {
          const raw =
            expression.right.exactText ??
            (typeof expression.right.value === "number"
              ? String(expression.right.value)
              : undefined);
          const normalized =
            raw !== undefined && /^\d+$/.test(raw) ? raw.replace(/^0+(?=\d)/, "") : undefined;
          if (normalized === "2147483648") {
            return { ok: true, val: { kind: "int", value: INT4_MIN_BIG, sqlType: "int4" } };
          }
          if (normalized === "9223372036854775808") {
            return { ok: true, val: { kind: "int", value: INT8_MIN_BIG, sqlType: "int8" } };
          }
        }
        const ev = tryEvalSafeConstant(expression.right, memo);
        if (!ev.ok) return ev;
        if (ev.val.kind === "null") return ev;
        if (ev.val.kind === "int") {
          const neg = -ev.val.value;
          if (!intFitsType(neg, ev.val.sqlType)) return { ok: false, mayError: true };
          return { ok: true, val: { kind: "int", value: neg, sqlType: ev.val.sqlType } };
        }
        if (ev.val.kind === "numeric") {
          return {
            ok: true,
            val: {
              kind: "numeric",
              value: { coeff: -ev.val.value.coeff, scale: ev.val.value.scale },
              sqlType: "numeric",
            },
          };
        }
        if (ev.val.kind === "float") {
          return {
            ok: true,
            val: { kind: "float", value: -ev.val.value, sqlType: ev.val.sqlType },
          };
        }
        return { ok: false, mayError: true };
      }
      const l = tryEvalSafeConstant(expression.left, memo);
      const r = tryEvalSafeConstant(expression.right, memo);
      if (!l.ok || !r.ok) {
        if ((!l.ok && l.mayError) || (!r.ok && r.mayError)) {
          return { ok: false, mayError: true };
        }
        // Division/modulo by a selected constant zero (e.g. `1 / COALESCE(0, NULLIF(1, x))`)
        // always raises 22012 regardless of the untaken branch's SQL type, unless left is NULL.
        if (
          (expression.operator === "/" || expression.operator === "%") &&
          !(l.ok && l.val.kind === "null")
        ) {
          const rSel = r.ok ? r.val : tryEvalUntypedSelectedConstant(expression.right, memo);
          const rIsZero =
            (rSel !== undefined && rSel.kind !== "null" && isZeroConstantValue(rSel)) ||
            (rSel === undefined && isUnfoldedZeroConstant(expression.right, memo));
          if (rIsZero) {
            const lSel = l.ok ? l.val : tryEvalUntypedSelectedConstant(expression.left, memo);
            if (
              lSel !== undefined &&
              lSel.kind !== "null" &&
              !(lSel.kind === "float" && Number.isNaN(lSel.value)) &&
              !(
                lSel.kind === "text" &&
                lSel.unknown === true &&
                classifyNumericSpecialText(lSel.value) === "nan"
              )
            ) {
              return { ok: false, mayError: true };
            }
            if (
              lSel === undefined &&
              isKnownFiniteNumericKind(classifyLogOperand(expression.left, memo))
            ) {
              return { ok: false, mayError: true };
            }
          }
        }
        if (
          expression.operator === "*" ||
          expression.operator === "/" ||
          expression.operator === "+" ||
          expression.operator === "-"
        ) {
          const lMag = unfoldedNumericExpOrPowerMagnitude(expression.left, memo);
          const rMag = unfoldedNumericExpOrPowerMagnitude(expression.right, memo);
          if (lMag !== undefined && rMag !== undefined) {
            let resMag: UnfoldedNumericMagnitude | undefined;
            if (expression.operator === "*") {
              resMag = multiplyUnfoldedMagnitudes(lMag, rMag);
            } else if (expression.operator === "/") {
              resMag = divideUnfoldedMagnitudes(lMag, rMag, true);
            } else if (
              (expression.operator === "+" && lMag.negative === rMag.negative) ||
              (expression.operator === "-" && lMag.negative !== rMag.negative)
            ) {
              resMag = addSameSignMagnitudes(lMag, rMag, lMag.negative);
            }
            if (resMag !== undefined && isUnfoldedMagnitudeOverflow(resMag)) {
              return { ok: false, mayError: true };
            }
          }
        }
        return { ok: false, mayError: false };
      }
      const lType: InferredSqlType =
        l.val.kind === "null"
          ? (l.val.sqlType ?? null)
          : l.val.kind === "text" && l.val.unknown === true
            ? "unknown"
            : l.val.sqlType;
      const rType: InferredSqlType =
        r.val.kind === "null"
          ? (r.val.sqlType ?? null)
          : r.val.kind === "text" && r.val.unknown === true
            ? "unknown"
            : r.val.sqlType;
      if (l.val.kind === "null" || r.val.kind === "null") {
        const nullType =
          expression.operator === "||"
            ? "text"
            : binaryNumericSqlType(lType, rType, expression.operator);
        return {
          ok: true,
          val: nullType === undefined ? { kind: "null" } : { kind: "null", sqlType: nullType },
        };
      }
      if (expression.operator === "||") {
        if (l.val.kind === "text" && r.val.kind === "text") {
          return {
            ok: true,
            val: { kind: "text", value: `${l.val.value}${r.val.value}`, sqlType: "text" },
          };
        }
        return { ok: false, mayError: false };
      }
      const sqlType = binaryNumericSqlType(lType, rType, expression.operator);
      if (sqlType === undefined) {
        // `%` on float4/float8 is a PostgreSQL operator error (`42883`).
        if (expression.operator === "%" && (l.val.kind === "float" || r.val.kind === "float")) {
          return { ok: false, mayError: true };
        }
        return { ok: false, mayError: false };
      }
      const lVal =
        l.val.kind === "text" && l.val.unknown === true
          ? convertConstantToSqlType(l.val, sqlType)
          : l;
      const rVal =
        r.val.kind === "text" && r.val.unknown === true
          ? convertConstantToSqlType(r.val, sqlType)
          : r;
      if (!lVal.ok || !rVal.ok) {
        return {
          ok: false,
          mayError: (!lVal.ok && lVal.mayError) || (!rVal.ok && rVal.mayError),
        };
      }
      if (sqlType === "int2" || sqlType === "int4" || sqlType === "int8") {
        if (lVal.val.kind !== "int" || rVal.val.kind !== "int") {
          return { ok: false, mayError: false };
        }
        const a = lVal.val.value;
        const b = rVal.val.value;
        if ((expression.operator === "/" || expression.operator === "%") && b === 0n) {
          return { ok: false, mayError: true };
        }
        let out: bigint;
        if (expression.operator === "+") out = a + b;
        else if (expression.operator === "-") out = a - b;
        else if (expression.operator === "*") out = a * b;
        else if (expression.operator === "/") out = a / b;
        else out = a % b;
        if (!intFitsType(out, sqlType)) return { ok: false, mayError: true };
        return { ok: true, val: { kind: "int", value: out, sqlType } };
      }
      if (sqlType === "numeric") {
        const a = toExactDecimal(lVal.val);
        const b = toExactDecimal(rVal.val);
        if (a === undefined || b === undefined) return { ok: false, mayError: false };
        if (expression.operator === "+" || expression.operator === "-") {
          const scale = Math.max(a.scale, b.scale);
          if (scale - Math.min(a.scale, b.scale) > EXACT_DEC_MAX_DIGITS) {
            return { ok: false, mayError: false };
          }
          const ac = a.coeff * 10n ** BigInt(scale - a.scale);
          const bc = b.coeff * 10n ** BigInt(scale - b.scale);
          const coeff = expression.operator === "+" ? ac + bc : ac - bc;
          if (!isNumericInRange(coeff, scale)) return { ok: false, mayError: true };
          return {
            ok: true,
            val: {
              kind: "numeric",
              value: { coeff, scale },
              sqlType: "numeric",
            },
          };
        }
        if (expression.operator === "*") {
          const scale = a.scale + b.scale;
          if (scale > EXACT_DEC_MAX_DIGITS) return { ok: false, mayError: false };
          if (a.coeff === 0n || b.coeff === 0n) {
            return {
              ok: true,
              val: {
                kind: "numeric",
                value: { coeff: 0n, scale },
                sqlType: "numeric",
              },
            };
          }
          const absA = a.coeff < 0n ? -a.coeff : a.coeff;
          const absB = b.coeff < 0n ? -b.coeff : b.coeff;
          const estLog10 = approxNumericLog10(absA, a.scale) + approxNumericLog10(absB, b.scale);
          if (estLog10 > NUMERIC_MAX_INTEGER_DIGITS + 1) {
            return { ok: false, mayError: true };
          }
          const coeff = a.coeff * b.coeff;
          if (!isNumericInRange(coeff, scale)) return { ok: false, mayError: true };
          return {
            ok: true,
            val: {
              kind: "numeric",
              value: { coeff, scale },
              sqlType: "numeric",
            },
          };
        }
        if (b.coeff === 0n) return { ok: false, mayError: true };
        if (expression.operator === "/") {
          const q = divideExactDecimal(a, b);
          if (q === undefined) return { ok: false, mayError: false };
          if (!isNumericInRange(q.coeff, q.scale)) return { ok: false, mayError: true };
          return { ok: true, val: { kind: "numeric", value: q, sqlType: "numeric" } };
        }
        const scale = Math.max(a.scale, b.scale);
        if (scale - Math.min(a.scale, b.scale) > EXACT_DEC_MAX_DIGITS) {
          return { ok: false, mayError: false };
        }
        const ac = a.coeff * 10n ** BigInt(scale - a.scale);
        const bc = b.coeff * 10n ** BigInt(scale - b.scale);
        const rem = ac - (ac / bc) * bc;
        if (!isNumericInRange(rem, scale)) return { ok: false, mayError: true };
        return {
          ok: true,
          val: {
            kind: "numeric",
            value: { coeff: rem, scale },
            sqlType: "numeric",
          },
        };
      }
      // float4 or float8
      const lf = convertConstantToSqlType(lVal.val, sqlType);
      const rf = convertConstantToSqlType(rVal.val, sqlType);
      if (!lf.ok || !rf.ok) {
        return {
          ok: false,
          mayError: (!lf.ok && lf.mayError) || (!rf.ok && rf.mayError),
        };
      }
      if (lf.val.kind !== "float" || rf.val.kind !== "float") {
        return { ok: false, mayError: false };
      }
      const a = lf.val.value;
      const b = rf.val.value;
      if (expression.operator === "/" && b === 0) {
        if (Number.isNaN(a)) {
          return { ok: true, val: { kind: "float", value: Number.NaN, sqlType } };
        }
        return { ok: false, mayError: true };
      }
      const finiteInputs = Number.isFinite(a) && Number.isFinite(b);
      let res: number;
      if (expression.operator === "+") res = a + b;
      else if (expression.operator === "-") res = a - b;
      else if (expression.operator === "*") res = a * b;
      else res = a / b;
      if (sqlType === "float4") res = Math.fround(res);
      if (finiteInputs) {
        if (!Number.isFinite(res)) return { ok: false, mayError: true };
        if (expression.operator === "*" && a !== 0 && b !== 0 && res === 0) {
          return { ok: false, mayError: true };
        }
        if (expression.operator === "/" && a !== 0 && res === 0) {
          return { ok: false, mayError: true };
        }
      }
      return { ok: true, val: { kind: "float", value: res, sqlType } };
    }
    case "call": {
      if (expression.name === "CAST") {
        const arg = expression.arguments[0];
        const target = expression.arguments[1];
        if (arg === undefined) return { ok: false, mayError: true };
        const info = parseCastTarget(target);
        if (info?.invalid === true) return { ok: false, mayError: true };
        const ev = tryEvalSafeConstant(arg, memo);
        if (!ev.ok) {
          // Only fall back to raw numeric literal text when the literal exceeded the
          // ExactDecimal digit cap (e.g. `1e-4000::double precision` or `-1e4000::real`).
          if (!ev.mayError && info !== undefined) {
            if (info.sqlType === "float4" || info.sqlType === "float8") {
              const raw = rawNumericLiteralText(arg);
              if (raw !== undefined) return parseRawNumericLiteralAsFloat(raw, info.sqlType);
            }
            if (
              unfoldedNumericConversionMayError(arg, info.sqlType, memo, info.precision, info.scale)
            ) {
              return { ok: false, mayError: true };
            }
          }
          return ev;
        }
        if (info === undefined) return { ok: false, mayError: false };
        return convertConstantToSqlType(
          ev.val,
          info.sqlType,
          info.precision,
          info.scale,
          info.maxLength,
          info.fixedLength,
        );
      }
      if (expression.name === "ABS" && expression.arguments[0] !== undefined) {
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) return ev;
        if (ev.val.kind === "null") {
          const inferred = inferConstantSqlType(expression.arguments[0], memo);
          const nullType =
            ev.val.sqlType ??
            (inferred === null || inferred === "unknown"
              ? "float8"
              : isNumericSqlType(inferred)
                ? inferred
                : undefined);
          if (nullType === undefined) return { ok: false, mayError: false };
          return { ok: true, val: { kind: "null", sqlType: nullType } };
        }
        if (ev.val.kind === "text" && ev.val.unknown === true) {
          const fl = parseFloatConstantText(ev.val.value, "float8");
          if (!fl.ok) return fl;
          if (fl.val.kind === "float") {
            return {
              ok: true,
              val: { kind: "float", value: Math.abs(fl.val.value), sqlType: "float8" },
            };
          }
          return { ok: false, mayError: false };
        }
        if (ev.val.kind === "int") {
          const absVal = ev.val.value < 0n ? -ev.val.value : ev.val.value;
          if (!intFitsType(absVal, ev.val.sqlType)) return { ok: false, mayError: true };
          return { ok: true, val: { kind: "int", value: absVal, sqlType: ev.val.sqlType } };
        }
        if (ev.val.kind === "numeric") {
          const absCoeff = ev.val.value.coeff < 0n ? -ev.val.value.coeff : ev.val.value.coeff;
          return {
            ok: true,
            val: {
              kind: "numeric",
              value: { coeff: absCoeff, scale: ev.val.value.scale },
              sqlType: "numeric",
            },
          };
        }
        if (ev.val.kind === "float") {
          return {
            ok: true,
            val: { kind: "float", value: Math.abs(ev.val.value), sqlType: ev.val.sqlType },
          };
        }
        return { ok: false, mayError: false };
      }
      if (
        expression.name === "NULLIF" &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined
      ) {
        const l = tryEvalSafeConstant(expression.arguments[0], memo);
        const r = tryEvalSafeConstant(expression.arguments[1], memo);
        if (!l.ok || !r.ok) {
          return {
            ok: false,
            mayError: (!l.ok && l.mayError) || (!r.ok && r.mayError),
          };
        }
        const lType: InferredSqlType =
          l.val.kind === "null"
            ? (l.val.sqlType ?? null)
            : l.val.kind === "text" && l.val.unknown === true
              ? "unknown"
              : l.val.sqlType;
        const rType: InferredSqlType =
          r.val.kind === "null"
            ? (r.val.sqlType ?? null)
            : r.val.kind === "text" && r.val.unknown === true
              ? "unknown"
              : r.val.sqlType;
        const resType = nullifResultSqlType(lType, rType);
        if (resType === undefined) {
          return { ok: false, mayError: true };
        }
        if (r.val.kind === "text" && r.val.unknown === true && resType !== null) {
          const rCheck = convertConstantToSqlType(r.val, resType);
          if (!rCheck.ok && rCheck.mayError) return { ok: false, mayError: true };
        }
        if (l.val.kind === "null") {
          return {
            ok: true,
            val: resType === null ? { kind: "null" } : { kind: "null", sqlType: resType },
          };
        }
        const lCoerced: ConstantEval =
          resType === null ||
          (l.val.sqlType === resType && !(l.val.kind === "text" && l.val.unknown === true))
            ? l
            : convertConstantToSqlType(l.val, resType);
        if (!lCoerced.ok) return lCoerced;
        if (r.val.kind === "null") return lCoerced;
        const cmp = compareConstantValuesResult(lCoerced.val, r.val);
        if (!cmp.ok) return cmp;
        if (cmp.cmp === 0) {
          return {
            ok: true,
            val: resType === null ? { kind: "null" } : { kind: "null", sqlType: resType },
          };
        }
        return lCoerced;
      }
      if (expression.name === "COALESCE") {
        const resolved = resolveCommonBranchType(expression.arguments, memo);
        if (!resolved.ok) return resolved;
        let selected: ConstantEval = { ok: true, val: { kind: "null" } };
        for (const arg of expression.arguments) {
          const ev = tryEvalSafeConstant(arg, memo);
          if (!ev.ok) {
            if (!ev.mayError && (resolved.sqlType === "float4" || resolved.sqlType === "float8")) {
              const raw = rawNumericLiteralText(arg);
              if (raw !== undefined) return parseRawNumericLiteralAsFloat(raw, resolved.sqlType);
            }
            return ev;
          }
          if (ev.val.kind !== "null") {
            selected = ev;
            break;
          }
        }
        if (resolved.sqlType === null) return selected;
        if (selected.val.sqlType === resolved.sqlType) {
          if (selected.val.kind === "text" && selected.val.unknown === true) {
            return { ok: true, val: { kind: "text", value: selected.val.value, sqlType: "text" } };
          }
          return selected;
        }
        return convertConstantToSqlType(selected.val, resolved.sqlType);
      }
      if (
        (expression.name === "LENGTH" ||
          expression.name === "OCTET_LENGTH" ||
          expression.name === "ASCII") &&
        expression.arguments.length === 1 &&
        expression.arguments[0] !== undefined
      ) {
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) return ev;
        if (ev.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "int4" } };
        }
        if (ev.val.kind === "text") {
          const text = ev.val.value;
          const out =
            expression.name === "LENGTH"
              ? countCodePoints(text)
              : expression.name === "OCTET_LENGTH"
                ? countUtf8Bytes(text)
                : text.length === 0
                  ? 0
                  : (text.codePointAt(0) ?? 0);
          return {
            ok: true,
            val: { kind: "int", value: BigInt(out), sqlType: "int4" },
          };
        }
        return { ok: false, mayError: false };
      }
      if (
        (expression.name === "UPPER" ||
          expression.name === "LOWER" ||
          expression.name === "INITCAP" ||
          expression.name === "REVERSE") &&
        expression.arguments.length === 1 &&
        expression.arguments[0] !== undefined
      ) {
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) return ev;
        if (ev.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "text" } };
        }
        if (ev.val.kind !== "text") return { ok: false, mayError: true };
        if (expression.name === "REVERSE") {
          return {
            ok: true,
            val: { kind: "text", value: reverseCodePoints(ev.val.value), sqlType: "text" },
          };
        }
        if (!isAsciiOnly(ev.val.value)) return { ok: false, mayError: false };
        const out =
          expression.name === "UPPER"
            ? ev.val.value.toUpperCase()
            : expression.name === "LOWER"
              ? ev.val.value.toLowerCase()
              : asciiInitcap(ev.val.value);
        return { ok: true, val: { kind: "text", value: out, sqlType: "text" } };
      }
      if (
        (expression.name === "TRIM" ||
          expression.name === "BTRIM" ||
          expression.name === "LTRIM" ||
          expression.name === "RTRIM") &&
        (expression.arguments.length === 1 || expression.arguments.length === 2) &&
        expression.arguments[0] !== undefined
      ) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 =
          expression.arguments[1] !== undefined
            ? tryEvalSafeConstant(expression.arguments[1], memo)
            : undefined;
        if ((!a0.ok && a0.mayError) || (a1 !== undefined && !a1.ok && a1.mayError)) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || (a1 !== undefined && !a1.ok)) return { ok: false, mayError: false };
        if (a0.val.kind !== "null" && a0.val.kind !== "text") return { ok: false, mayError: true };
        if (a1 !== undefined && a1.val.kind !== "null" && a1.val.kind !== "text") {
          return { ok: false, mayError: true };
        }
        if (a0.val.kind === "null" || a1?.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "text" } };
        }
        const chars = a1?.val.kind === "text" ? a1.val.value : " ";
        const mode =
          expression.name === "LTRIM"
            ? "leading"
            : expression.name === "RTRIM"
              ? "trailing"
              : "both";
        return {
          ok: true,
          val: { kind: "text", value: trimCodePoints(a0.val.value, chars, mode), sqlType: "text" },
        };
      }
      if (
        expression.name === "REPLACE" &&
        expression.arguments.length === 3 &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined &&
        expression.arguments[2] !== undefined
      ) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 = tryEvalSafeConstant(expression.arguments[1], memo);
        const a2 = tryEvalSafeConstant(expression.arguments[2], memo);
        if ((!a0.ok && a0.mayError) || (!a1.ok && a1.mayError) || (!a2.ok && a2.mayError)) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || !a1.ok || !a2.ok) return { ok: false, mayError: false };
        if (
          (a0.val.kind !== "null" && a0.val.kind !== "text") ||
          (a1.val.kind !== "null" && a1.val.kind !== "text") ||
          (a2.val.kind !== "null" && a2.val.kind !== "text")
        ) {
          return { ok: false, mayError: true };
        }
        if (a0.val.kind === "null" || a1.val.kind === "null" || a2.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "text" } };
        }
        if (a1.val.value.length === 0) {
          return { ok: true, val: { kind: "text", value: a0.val.value, sqlType: "text" } };
        }
        const parts = a0.val.value.split(a1.val.value);
        const outLen =
          a0.val.value.length + (parts.length - 1) * (a2.val.value.length - a1.val.value.length);
        if (outLen > MAX_CONST_TEXT_FOLD_LEN) return { ok: false, mayError: false };
        return {
          ok: true,
          val: { kind: "text", value: parts.join(a2.val.value), sqlType: "text" },
        };
      }
      if (
        (expression.name === "LEFT" ||
          expression.name === "RIGHT" ||
          expression.name === "REPEAT") &&
        expression.arguments.length === 2 &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined
      ) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 = tryEvalSafeConstant(expression.arguments[1], memo);
        if ((!a0.ok && a0.mayError) || (!a1.ok && a1.mayError)) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || !a1.ok) return { ok: false, mayError: false };
        if (a0.val.kind !== "null" && a0.val.kind !== "text") return { ok: false, mayError: true };
        const n1: ConstantEval =
          a1.val.kind === "null"
            ? a1
            : a1.val.kind === "text" && a1.val.unknown === true
              ? convertConstantToSqlType(a1.val, "int4")
              : a1;
        if (!n1.ok) return n1;
        if (
          n1.val.kind !== "null" &&
          (n1.val.kind !== "int" || n1.val.sqlType === "int8" || !intFitsType(n1.val.value, "int4"))
        ) {
          return { ok: false, mayError: true };
        }
        if (a0.val.kind === "null" || n1.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "text" } };
        }
        const n = Number(n1.val.value);
        if (expression.name === "REPEAT") {
          if (n <= 0 || a0.val.value.length === 0) {
            return { ok: true, val: { kind: "text", value: "", sqlType: "text" } };
          }
          if (a0.val.value.length * n > MAX_CONST_TEXT_FOLD_LEN) {
            return { ok: false, mayError: false };
          }
          return {
            ok: true,
            val: { kind: "text", value: a0.val.value.repeat(n), sqlType: "text" },
          };
        }
        if (expression.name === "RIGHT" && n === -2147483648) {
          return { ok: false, mayError: false };
        }
        const total = countCodePoints(a0.val.value);
        const sliced =
          expression.name === "LEFT"
            ? n >= 0
              ? sliceCodePoints(a0.val.value, 0, n)
              : sliceCodePoints(a0.val.value, 0, Math.max(0, total + n))
            : n >= 0
              ? sliceCodePoints(a0.val.value, Math.max(0, total - n))
              : sliceCodePoints(a0.val.value, Math.min(total, -n));
        return { ok: true, val: { kind: "text", value: sliced, sqlType: "text" } };
      }
      if (
        (expression.name === "LPAD" || expression.name === "RPAD") &&
        (expression.arguments.length === 2 || expression.arguments.length === 3) &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined
      ) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 = tryEvalSafeConstant(expression.arguments[1], memo);
        const a2 =
          expression.arguments[2] !== undefined
            ? tryEvalSafeConstant(expression.arguments[2], memo)
            : undefined;
        if (
          (!a0.ok && a0.mayError) ||
          (!a1.ok && a1.mayError) ||
          (a2 !== undefined && !a2.ok && a2.mayError)
        ) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || !a1.ok || (a2 !== undefined && !a2.ok)) {
          return { ok: false, mayError: false };
        }
        if (a0.val.kind !== "null" && a0.val.kind !== "text") return { ok: false, mayError: true };
        const n1: ConstantEval =
          a1.val.kind === "null"
            ? a1
            : a1.val.kind === "text" && a1.val.unknown === true
              ? convertConstantToSqlType(a1.val, "int4")
              : a1;
        if (!n1.ok) return n1;
        if (
          n1.val.kind !== "null" &&
          (n1.val.kind !== "int" || n1.val.sqlType === "int8" || !intFitsType(n1.val.value, "int4"))
        ) {
          return { ok: false, mayError: true };
        }
        if (a2 !== undefined && a2.val.kind !== "null" && a2.val.kind !== "text") {
          return { ok: false, mayError: true };
        }
        if (a0.val.kind === "null" || n1.val.kind === "null" || a2?.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "text" } };
        }
        const targetLen = Number(n1.val.value);
        if (targetLen > MAX_CONST_TEXT_FOLD_LEN) return { ok: false, mayError: false };
        const fill = a2?.val.kind === "text" ? a2.val.value : " ";
        return {
          ok: true,
          val: {
            kind: "text",
            value: padCodePoints(a0.val.value, targetLen, fill, expression.name === "LPAD"),
            sqlType: "text",
          },
        };
      }
      if (
        expression.name === "SUBSTR" &&
        (expression.arguments.length === 2 || expression.arguments.length === 3) &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined
      ) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 = tryEvalSafeConstant(expression.arguments[1], memo);
        const a2 =
          expression.arguments[2] !== undefined
            ? tryEvalSafeConstant(expression.arguments[2], memo)
            : undefined;
        if (
          (!a0.ok && a0.mayError) ||
          (!a1.ok && a1.mayError) ||
          (a2 !== undefined && !a2.ok && a2.mayError)
        ) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || !a1.ok || (a2 !== undefined && !a2.ok)) {
          return { ok: false, mayError: false };
        }
        if (a0.val.kind !== "null" && a0.val.kind !== "text") {
          return { ok: false, mayError: true };
        }
        const s1: ConstantEval =
          a1.val.kind === "null"
            ? a1
            : a1.val.kind === "text" && a1.val.unknown === true
              ? convertConstantToSqlType(a1.val, "int4")
              : a1;
        if (!s1.ok) return s1;
        if (
          s1.val.kind !== "null" &&
          (s1.val.kind !== "int" || s1.val.sqlType === "int8" || !intFitsType(s1.val.value, "int4"))
        ) {
          return { ok: false, mayError: true };
        }
        const s2: ConstantEval | undefined =
          a2 === undefined
            ? undefined
            : a2.val.kind === "null"
              ? a2
              : a2.val.kind === "text" && a2.val.unknown === true
                ? convertConstantToSqlType(a2.val, "int4")
                : a2;
        if (s2 !== undefined && !s2.ok) return s2;
        if (
          s2 !== undefined &&
          s2.val.kind !== "null" &&
          (s2.val.kind !== "int" || s2.val.sqlType === "int8" || !intFitsType(s2.val.value, "int4"))
        ) {
          return { ok: false, mayError: true };
        }
        if (a0.val.kind === "null" || s1.val.kind === "null" || s2?.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: "text" } };
        }
        const startPos = Number(s1.val.value);
        const startCp = Math.max(0, startPos - 1);
        if (s2 !== undefined) {
          if (s2.val.kind !== "int") return { ok: false, mayError: false };
          const len = Number(s2.val.value);
          if (len < 0) return { ok: false, mayError: true };
          const endPos = startPos + len - 1;
          const sliced =
            endPos <= 0 ? "" : sliceCodePoints(a0.val.value, startCp, Math.max(startCp, endPos));
          return { ok: true, val: { kind: "text", value: sliced, sqlType: "text" } };
        }
        return {
          ok: true,
          val: { kind: "text", value: sliceCodePoints(a0.val.value, startCp), sqlType: "text" },
        };
      }
      if (
        (expression.name === "FLOOR" || expression.name === "CEIL" || expression.name === "SIGN") &&
        expression.arguments.length === 1 &&
        expression.arguments[0] !== undefined
      ) {
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) return ev;
        if (ev.val.kind === "null") {
          return {
            ok: true,
            val: { kind: "null", sqlType: ev.val.sqlType === "numeric" ? "numeric" : "float8" },
          };
        }
        if (ev.val.kind === "numeric") {
          if (expression.name === "SIGN") {
            const s = ev.val.value.coeff > 0n ? 1n : ev.val.value.coeff < 0n ? -1n : 0n;
            return {
              ok: true,
              val: { kind: "numeric", value: { coeff: s, scale: 0 }, sqlType: "numeric" },
            };
          }
          const { coeff, scale } = ev.val.value;
          if (scale === 0) {
            return {
              ok: true,
              val: { kind: "numeric", value: { coeff, scale: 0 }, sqlType: "numeric" },
            };
          }
          const unit = 10n ** BigInt(scale);
          const q = coeff / unit;
          const r = coeff % unit;
          const out = expression.name === "FLOOR" ? (r < 0n ? q - 1n : q) : r > 0n ? q + 1n : q;
          return {
            ok: true,
            val: { kind: "numeric", value: { coeff: out, scale: 0 }, sqlType: "numeric" },
          };
        }
        const fl =
          ev.val.kind === "float"
            ? { ok: true as const, val: ev.val }
            : ev.val.kind === "text" && ev.val.unknown === true
              ? parseFloatConstantText(ev.val.value, "float8")
              : ev.val.kind === "int"
                ? convertConstantToSqlType(ev.val, "float8")
                : { ok: false as const, mayError: true };
        if (!fl.ok) return fl;
        if (fl.val.kind !== "float") return { ok: false, mayError: false };
        const v = fl.val.value;
        const out =
          expression.name === "FLOOR"
            ? Math.floor(v)
            : expression.name === "CEIL"
              ? Math.ceil(v)
              : v > 0
                ? 1
                : v < 0
                  ? -1
                  : 0;
        return { ok: true, val: { kind: "float", value: out, sqlType: "float8" } };
      }
      if (expression.name === "TRUNC" && expression.arguments[0] !== undefined) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 =
          expression.arguments[1] !== undefined
            ? tryEvalSafeConstant(expression.arguments[1], memo)
            : undefined;
        if ((!a0.ok && a0.mayError) || (a1 !== undefined && !a1.ok && a1.mayError)) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || (a1 !== undefined && !a1.ok)) {
          if (!a0.ok && (a1 === undefined || (a1.ok && a1.val.kind !== "null"))) {
            const mag = unfoldedNumericExpOrPowerMagnitude(expression, memo);
            if (mag !== undefined && isUnfoldedMagnitudeOverflow(mag)) {
              return { ok: false, mayError: true };
            }
          }
          return { ok: false, mayError: false };
        }
        if (a1 !== undefined) {
          const dec: ConstantEval =
            a0.val.kind === "null"
              ? a0
              : a0.val.kind === "text" && a0.val.unknown === true
                ? convertConstantToSqlType(a0.val, "numeric")
                : a0;
          if (!dec.ok) return dec;
          const sc: ConstantEval =
            a1.val.kind === "null"
              ? a1
              : a1.val.kind === "text" && a1.val.unknown === true
                ? convertConstantToSqlType(a1.val, "int4")
                : a1;
          if (!sc.ok) return sc;
          if (
            (dec.val.kind !== "null" && dec.val.kind !== "numeric" && dec.val.kind !== "int") ||
            (sc.val.kind !== "null" &&
              (sc.val.kind !== "int" ||
                sc.val.sqlType === "int8" ||
                !intFitsType(sc.val.value, "int4")))
          ) {
            return { ok: false, mayError: true };
          }
          if (dec.val.kind === "null" || sc.val.kind === "null") {
            return { ok: true, val: { kind: "null", sqlType: "numeric" } };
          }
          const baseDec = toExactDecimal(dec.val);
          if (baseDec === undefined) return { ok: false, mayError: false };
          const truncated = truncateExactDecimal(baseDec, Number(sc.val.value));
          if (truncated === undefined) return { ok: false, mayError: false };
          return { ok: true, val: { kind: "numeric", value: truncated, sqlType: "numeric" } };
        }
        if (a0.val.kind === "null") {
          if (a0.val.sqlType === undefined) return { ok: false, mayError: true };
          if (a0.val.sqlType === "numeric") {
            return { ok: true, val: { kind: "null", sqlType: "numeric" } };
          }
          if (isNumericSqlType(a0.val.sqlType)) {
            return { ok: true, val: { kind: "null", sqlType: "float8" } };
          }
          return { ok: false, mayError: false };
        }
        if (a0.val.kind === "text" && a0.val.unknown === true) {
          return { ok: false, mayError: true };
        }
        if (a0.val.kind === "numeric") {
          const { coeff, scale } = a0.val.value;
          const q = scale === 0 ? coeff : coeff / 10n ** BigInt(scale);
          return {
            ok: true,
            val: { kind: "numeric", value: { coeff: q, scale: 0 }, sqlType: "numeric" },
          };
        }
        if (a0.val.kind === "int" || a0.val.kind === "float") {
          const fl =
            a0.val.kind === "float"
              ? { ok: true as const, val: a0.val }
              : convertConstantToSqlType(a0.val, "float8");
          if (!fl.ok) return fl;
          if (fl.val.kind !== "float") return { ok: false, mayError: false };
          return {
            ok: true,
            val: { kind: "float", value: Math.trunc(fl.val.value), sqlType: "float8" },
          };
        }
        return { ok: false, mayError: false };
      }
      if (expression.name === "ROUND" && expression.arguments[0] !== undefined) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 =
          expression.arguments[1] !== undefined
            ? tryEvalSafeConstant(expression.arguments[1], memo)
            : undefined;
        if ((!a0.ok && a0.mayError) || (a1 !== undefined && !a1.ok && a1.mayError)) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || (a1 !== undefined && !a1.ok)) {
          if (!a0.ok && (a1 === undefined || (a1.ok && a1.val.kind !== "null"))) {
            const mag = unfoldedNumericExpOrPowerMagnitude(expression, memo);
            if (mag !== undefined && isUnfoldedMagnitudeOverflow(mag)) {
              return { ok: false, mayError: true };
            }
          }
          return { ok: false, mayError: false };
        }
        if (a1 !== undefined) {
          const dec: ConstantEval =
            a0.val.kind === "null"
              ? a0
              : a0.val.kind === "text" && a0.val.unknown === true
                ? convertConstantToSqlType(a0.val, "numeric")
                : a0;
          if (!dec.ok) return dec;
          const sc: ConstantEval =
            a1.val.kind === "null"
              ? a1
              : a1.val.kind === "text" && a1.val.unknown === true
                ? convertConstantToSqlType(a1.val, "int4")
                : a1;
          if (!sc.ok) return sc;
          if (
            (dec.val.kind !== "null" && dec.val.kind !== "numeric" && dec.val.kind !== "int") ||
            (sc.val.kind !== "null" &&
              (sc.val.kind !== "int" ||
                sc.val.sqlType === "int8" ||
                !intFitsType(sc.val.value, "int4")))
          ) {
            return { ok: false, mayError: true };
          }
          if (dec.val.kind === "null" || sc.val.kind === "null") {
            return { ok: true, val: { kind: "null", sqlType: "numeric" } };
          }
          const scale = Number(sc.val.value);
          if (Math.abs(scale) > EXACT_DEC_MAX_DIGITS) return { ok: false, mayError: false };
          const baseDec = toExactDecimal(dec.val);
          if (baseDec === undefined) return { ok: false, mayError: false };
          const rounded = applyNumericTypmod(baseDec, undefined, scale);
          if (rounded === undefined) return { ok: false, mayError: false };
          return { ok: true, val: { kind: "numeric", value: rounded, sqlType: "numeric" } };
        }
        if (a0.val.kind === "null") {
          return {
            ok: true,
            val: { kind: "null", sqlType: a0.val.sqlType === "numeric" ? "numeric" : "float8" },
          };
        }
        if (a0.val.kind === "numeric") {
          const rounded = applyNumericTypmod(a0.val.value, undefined, 0);
          if (rounded === undefined) return { ok: false, mayError: false };
          return { ok: true, val: { kind: "numeric", value: rounded, sqlType: "numeric" } };
        }
        const fl =
          a0.val.kind === "float"
            ? { ok: true as const, val: a0.val }
            : convertConstantToSqlType(a0.val, "float8");
        if (!fl.ok) return fl;
        if (fl.val.kind !== "float") return { ok: false, mayError: false };
        const v = fl.val.value;
        if (!Number.isFinite(v) || Math.abs(v) >= 2 ** 52) {
          return { ok: true, val: { kind: "float", value: v, sqlType: "float8" } };
        }
        const floored = Math.floor(v);
        const r = v - floored === 0.5 ? (floored % 2 === 0 ? floored : floored + 1) : Math.round(v);
        const signed = r === 0 && (v < 0 || Object.is(v, -0)) ? -0 : r;
        return { ok: true, val: { kind: "float", value: signed, sqlType: "float8" } };
      }
      if (
        expression.name === "POWER" &&
        expression.arguments.length === 2 &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined
      ) {
        const a0 = tryEvalSafeConstant(expression.arguments[0], memo);
        const a1 = tryEvalSafeConstant(expression.arguments[1], memo);
        if ((!a0.ok && a0.mayError) || (!a1.ok && a1.mayError)) {
          return { ok: false, mayError: true };
        }
        if (!a0.ok || !a1.ok) {
          // Catch out-of-cap numeric literal coerced to float8 alongside a float operand (e.g. `POWER(NULL::float8, 1e4000)`).
          if (!a0.ok && a1.ok && (a1.val.sqlType === "float4" || a1.val.sqlType === "float8")) {
            const raw = rawNumericLiteralText(expression.arguments[0]);
            if (raw !== undefined) {
              const fl = parseFloatConstantText(raw, "float8");
              if (!fl.ok && fl.mayError) return { ok: false, mayError: true };
            }
          }
          if (!a1.ok && a0.ok && (a0.val.sqlType === "float4" || a0.val.sqlType === "float8")) {
            const raw = rawNumericLiteralText(expression.arguments[1]);
            if (raw !== undefined) {
              const fl = parseFloatConstantText(raw, "float8");
              if (!fl.ok && fl.mayError) return { ok: false, mayError: true };
            }
          }
          return { ok: false, mayError: false };
        }
        const isNumeric = isPowerNumericOverload(a0.val.sqlType, a1.val.sqlType);
        const c0: ConstantEval =
          a0.val.kind === "null"
            ? a0
            : a0.val.kind === "text" && a0.val.unknown === true
              ? isNumeric
                ? convertConstantToSqlType(a0.val, "numeric")
                : parseFloatConstantText(a0.val.value, "float8")
              : a0;
        if (!c0.ok) return c0;
        const c1: ConstantEval =
          a1.val.kind === "null"
            ? a1
            : a1.val.kind === "text" && a1.val.unknown === true
              ? isNumeric
                ? convertConstantToSqlType(a1.val, "numeric")
                : parseFloatConstantText(a1.val.value, "float8")
              : a1;
        if (!c1.ok) return c1;
        if (!isNumeric) {
          // For float8 POWER, PostgreSQL coerces non-null numeric operands to float8 before strict NULL handling.
          if (c0.val.kind !== "null" && c0.val.kind !== "float") {
            const f0 = convertConstantToSqlType(c0.val, "float8");
            if (!f0.ok) return f0;
          }
          if (c1.val.kind !== "null" && c1.val.kind !== "float") {
            const f1 = convertConstantToSqlType(c1.val, "float8");
            if (!f1.ok) return f1;
          }
        }
        if (c0.val.kind === "null" || c1.val.kind === "null") {
          return { ok: true, val: { kind: "null", sqlType: isNumeric ? "numeric" : "float8" } };
        }
        if (isNumeric) {
          const aDec = toExactDecimal(c0.val);
          const bDec = toExactDecimal(c1.val);
          if (aDec !== undefined && bDec !== undefined) {
            if (isExactDecimalZero(aDec) && isExactDecimalNegative(bDec)) {
              return { ok: false, mayError: true };
            }
            const intExp = exactDecimalIntegerValue(bDec);
            const bIsInt = intExp !== undefined;
            if (isExactDecimalNegative(aDec) && !bIsInt) {
              return { ok: false, mayError: true };
            }
            if (
              isExactDecimalZero(aDec) ||
              isExactDecimalZero(bDec) ||
              isExactDecimalAbsOne(aDec)
            ) {
              if (isWithinNumericMathFoldBudget(aDec) && isWithinNumericMathFoldBudget(bDec)) {
                const res = numericPower(aDec.coeff, aDec.scale, 0, bDec.coeff, bDec.scale, 0);
                if (!res.ok) return { ok: false, mayError: true };
                if (res.special === 0) {
                  return {
                    ok: true,
                    val: {
                      kind: "numeric",
                      value: { coeff: res.coefficient, scale: res.scale },
                      sqlType: "numeric",
                    },
                  };
                }
              }
              return { ok: false, mayError: false };
            }
            const absA = aDec.coeff < 0n ? -aDec.coeff : aDec.coeff;
            const est = estimateNumericPowerLn(absA, aDec.scale, bDec.coeff, bDec.scale);
            if (est !== undefined) {
              const usesIntFastPath = intExp !== undefined && intFitsType(intExp, "int4");
              if (usesIntFastPath) {
                if (est.estLog10 >= NUMERIC_MAX_INTEGER_DIGITS) {
                  return { ok: false, mayError: true };
                }
              } else if (est.estLn > PG_EXP_OVERFLOW_LN + 1) {
                return { ok: false, mayError: true };
              }
              const rscale = pgNumericDisplayScale(est.estLog10, aDec.scale, bDec.scale);
              // Leave non-integer POWER within 5e-5 of the half-ULP zero-rounding boundary unfolded
              // to accommodate PostgreSQL's intermediate `ln(a)` truncation in `power_var`.
              if (
                !usesIntFastPath &&
                Math.abs(est.estLog10 + rscale + Math.LOG10E * Math.LN2) < 0.00005
              ) {
                return { ok: false, mayError: false };
              }
              if (
                est.estLog10 <= POWER_FOLD_MAX_LOG10 &&
                isWithinNumericMathFoldBudget(aDec) &&
                isWithinNumericMathFoldBudget(bDec)
              ) {
                const estWork = Math.max(
                  16,
                  Math.min(
                    EXACT_DEC_MAX_DIGITS,
                    rscale + (est.estLog10 > 0 ? Math.ceil(est.estLog10) : 0),
                  ),
                );
                const key = `pow:${aDec.coeff.toString()}:${String(aDec.scale)}:${bDec.coeff.toString()}:${String(bDec.scale)}`;
                const res = runBudgetedNumericMath(memo, key, estWork, () =>
                  numericPower(aDec.coeff, aDec.scale, 0, bDec.coeff, bDec.scale, 0),
                );
                if (res === undefined) return { ok: false, mayError: false };
                if (!res.ok) return { ok: false, mayError: true };
                if (res.special === 0) {
                  return {
                    ok: true,
                    val: {
                      kind: "numeric",
                      value: { coeff: res.coefficient, scale: res.scale },
                      sqlType: "numeric",
                    },
                  };
                }
              }
            }
          }
          return { ok: false, mayError: false };
        }
        const f0 =
          c0.val.kind === "float"
            ? { ok: true as const, val: c0.val }
            : convertConstantToSqlType(c0.val, "float8");
        if (!f0.ok) return f0;
        const f1 =
          c1.val.kind === "float"
            ? { ok: true as const, val: c1.val }
            : convertConstantToSqlType(c1.val, "float8");
        if (!f1.ok) return f1;
        if (f0.val.kind !== "float" || f1.val.kind !== "float") {
          return { ok: false, mayError: false };
        }
        const af = f0.val.value;
        const bf = f1.val.value;
        if (af === 0 && bf < 0) return { ok: false, mayError: true };
        if (af < 0 && Number.isFinite(af) && Number.isFinite(bf) && !Number.isInteger(bf)) {
          return { ok: false, mayError: true };
        }
        if (Number.isFinite(af) && Number.isFinite(bf)) {
          const p = Math.pow(af, bf);
          if (!Number.isFinite(p) || (p === 0 && af !== 0)) {
            return { ok: false, mayError: true };
          }
        }
        return { ok: false, mayError: false };
      }
      if (
        expression.name === "EXP" &&
        expression.arguments.length === 1 &&
        expression.arguments[0] !== undefined
      ) {
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) return ev;
        if (ev.val.kind === "null") {
          return {
            ok: true,
            val: { kind: "null", sqlType: ev.val.sqlType === "numeric" ? "numeric" : "float8" },
          };
        }
        if (ev.val.kind === "numeric") {
          const dec = ev.val.value;
          const approx = Number(exactDecimalToString(dec));
          if (approx >= PG_EXP_OVERFLOW_LN) return { ok: false, mayError: true };
          if (!isWithinNumericMathFoldBudget(dec)) {
            return { ok: false, mayError: false };
          }
          const estWork =
            approx < -PG_EXP_OVERFLOW_LN
              ? 1
              : Math.max(
                  16,
                  Math.min(
                    EXACT_DEC_MAX_DIGITS,
                    (approx > 0 ? Math.ceil(approx / Math.LN10) : 0) +
                      pgNumericDisplayScale(approx / Math.LN10, dec.scale),
                  ),
                );
          const key = `exp:${dec.coeff.toString()}:${String(dec.scale)}`;
          const res = runBudgetedNumericMath(memo, key, estWork, () =>
            numericExp(dec.coeff, dec.scale, 0),
          );
          if (res === undefined) return { ok: false, mayError: false };
          if (!res.ok) return { ok: false, mayError: true };
          if (res.special !== 0) return { ok: false, mayError: false };
          return {
            ok: true,
            val: {
              kind: "numeric",
              value: { coeff: res.coefficient, scale: res.scale },
              sqlType: "numeric",
            },
          };
        }
        const fl =
          ev.val.kind === "float"
            ? { ok: true as const, val: ev.val }
            : ev.val.kind === "text" && ev.val.unknown === true
              ? parseFloatConstantText(ev.val.value, "float8")
              : ev.val.kind === "int"
                ? convertConstantToSqlType(ev.val, "float8")
                : { ok: false as const, mayError: true };
        if (!fl.ok) return fl;
        if (fl.val.kind !== "float") return { ok: false, mayError: false };
        if (Number.isFinite(fl.val.value)) {
          const r = Math.exp(fl.val.value);
          if (!Number.isFinite(r) || r === 0) return { ok: false, mayError: true };
        }
        return { ok: false, mayError: false };
      }
      if (expression.name === "SQRT" && expression.arguments[0] !== undefined) {
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) {
          if (!ev.mayError && classifyLogOperand(expression.arguments[0], memo) === "neg_inf") {
            return { ok: false, mayError: true };
          }
          return ev;
        }
        if (ev.val.kind === "null") {
          return {
            ok: true,
            val: { kind: "null", sqlType: ev.val.sqlType === "numeric" ? "numeric" : "float8" },
          };
        }
        if (ev.val.kind === "numeric") {
          if (ev.val.value.coeff < 0n) return { ok: false, mayError: true };
          if (!isWithinNumericMathFoldBudget(ev.val.value)) {
            return { ok: false, mayError: false };
          }
          const dec = ev.val.value;
          const key = `sqrt:${dec.coeff.toString()}:${String(dec.scale)}`;
          const estWork = Math.max(16, Math.min(1000, dec.scale));
          const res = runBudgetedNumericMath(memo, key, estWork, () =>
            numericSqrt(dec.coeff, dec.scale, 0),
          );
          if (res === undefined) return { ok: false, mayError: false };
          if (!res.ok) return { ok: false, mayError: true };
          if (res.special !== 0) return { ok: false, mayError: false };
          return {
            ok: true,
            val: {
              kind: "numeric",
              value: { coeff: res.coefficient, scale: res.scale },
              sqlType: "numeric",
            },
          };
        }
        const fl =
          ev.val.kind === "float"
            ? { ok: true as const, val: ev.val }
            : ev.val.kind === "text" && ev.val.unknown === true
              ? parseFloatConstantText(ev.val.value, "float8")
              : ev.val.kind === "int"
                ? convertConstantToSqlType(ev.val, "float8")
                : { ok: false as const, mayError: true };
        if (!fl.ok) return fl;
        if (fl.val.kind !== "float") return { ok: false, mayError: false };
        if (fl.val.value < 0) return { ok: false, mayError: true };
        return {
          ok: true,
          val: { kind: "float", value: Math.sqrt(fl.val.value), sqlType: "float8" },
        };
      }
      if (
        (expression.name === "LN" || expression.name === "LOG" || expression.name === "LOG10") &&
        expression.arguments[0] !== undefined
      ) {
        if (expression.name === "LOG" && expression.arguments.length >= 2) {
          const base = tryEvalSafeConstant(expression.arguments[0], memo);
          const arg =
            expression.arguments[1] !== undefined
              ? tryEvalSafeConstant(expression.arguments[1], memo)
              : undefined;
          if ((!base.ok && base.mayError) || (arg !== undefined && !arg.ok && arg.mayError)) {
            return { ok: false, mayError: true };
          }
          // Validate unknown string literal syntax (e.g. `LOG('bogus', NULL)` -> 22P02).
          if (base.ok && base.val.kind === "text" && base.val.unknown === true) {
            const bConv = convertConstantToSqlType(base.val, "numeric");
            if (!bConv.ok && bConv.mayError) return { ok: false, mayError: true };
          }
          if (arg?.ok === true && arg.val.kind === "text" && arg.val.unknown === true) {
            const aConv = convertConstantToSqlType(arg.val, "numeric");
            if (!aConv.ok && aConv.mayError) return { ok: false, mayError: true };
          }
          // PostgreSQL `eval_const_expressions` evaluates constant subexpressions in both
          // arguments before simplifying strict `LOG(NULL, ...)`; check `hasConstantErrorCandidate`.
          if (base.ok && base.val.kind === "null") {
            if (
              expression.arguments[1] !== undefined &&
              hasConstantErrorCandidate(expression.arguments[1], memo)
            ) {
              return { ok: false, mayError: true };
            }
            return { ok: true, val: { kind: "null", sqlType: "numeric" } };
          }
          if (arg?.ok === true && arg.val.kind === "null") {
            if (hasConstantErrorCandidate(expression.arguments[0], memo)) {
              return { ok: false, mayError: true };
            }
            return { ok: true, val: { kind: "null", sqlType: "numeric" } };
          }
          if (base.ok && arg?.ok === true) {
            const bVal =
              base.val.kind === "text" && base.val.unknown === true
                ? convertConstantToSqlType(base.val, "numeric")
                : base;
            const aVal =
              arg.val.kind === "text" && arg.val.unknown === true
                ? convertConstantToSqlType(arg.val, "numeric")
                : arg;
            if (
              bVal.ok &&
              aVal.ok &&
              (bVal.val.kind === "numeric" || bVal.val.kind === "int") &&
              (aVal.val.kind === "numeric" || aVal.val.kind === "int")
            ) {
              const bDec = toExactDecimal(bVal.val);
              const aDec = toExactDecimal(aVal.val);
              if (
                bDec !== undefined &&
                aDec !== undefined &&
                isWithinNumericMathFoldBudget(bDec) &&
                isWithinNumericMathFoldBudget(aDec)
              ) {
                if (bDec.coeff <= 0n || aDec.coeff <= 0n || isExactDecimalAbsOne(bDec)) {
                  return { ok: false, mayError: true };
                }
                const estWork = Math.max(
                  32,
                  Math.min(EXACT_DEC_MAX_DIGITS, bDec.scale + aDec.scale + 32),
                );
                const key = `logb:${bDec.coeff.toString()}:${String(bDec.scale)}:${aDec.coeff.toString()}:${String(aDec.scale)}`;
                const res = runBudgetedNumericMath(memo, key, estWork, () =>
                  numericLogBase(bDec.coeff, bDec.scale, 0, aDec.coeff, aDec.scale, 0),
                );
                if (res !== undefined) {
                  if (!res.ok) return { ok: false, mayError: true };
                  if (res.special === 0) {
                    return {
                      ok: true,
                      val: {
                        kind: "numeric",
                        value: { coeff: res.coefficient, scale: res.scale },
                        sqlType: "numeric",
                      },
                    };
                  }
                }
              }
            }
          }
          const baseKind = classifyLogOperand(expression.arguments[0], memo);
          const argKind =
            expression.arguments[1] !== undefined
              ? classifyLogOperand(expression.arguments[1], memo)
              : "unknown";
          if (
            baseKind === "null" ||
            argKind === "null" ||
            baseKind === "nan" ||
            argKind === "nan"
          ) {
            return { ok: false, mayError: false };
          }
          // PostgreSQL `numeric_log`: <= 0 (including -Infinity) raises 2201E against any
          // non-NULL non-NaN sibling (including +Infinity and -Infinity).
          if ((baseKind === "non_pos" || baseKind === "neg_inf") && argKind !== "unknown") {
            return { ok: false, mayError: true };
          }
          if ((argKind === "non_pos" || argKind === "neg_inf") && baseKind !== "unknown") {
            return { ok: false, mayError: true };
          }
          // Base = 1 raises 22012 against any positive finite sibling (and 2201E against <= 0);
          // only `LOG(1, Infinity)` = Infinity is error-free.
          if (baseKind === "one" && isKnownFiniteNumericKind(argKind)) {
            return { ok: false, mayError: true };
          }
          return { ok: false, mayError: false };
        }
        const ev = tryEvalSafeConstant(expression.arguments[0], memo);
        if (!ev.ok) {
          if (!ev.mayError) {
            const k = classifyLogOperand(expression.arguments[0], memo);
            if (k === "non_pos" || k === "neg_inf") return { ok: false, mayError: true };
          }
          return ev;
        }
        if (ev.val.kind === "null") {
          return {
            ok: true,
            val: { kind: "null", sqlType: ev.val.sqlType === "numeric" ? "numeric" : "float8" },
          };
        }
        const checked =
          ev.val.kind === "text" && ev.val.unknown === true
            ? parseFloatConstantText(ev.val.value, "float8")
            : ev;
        if (!checked.ok) return checked;
        if (
          (checked.val.kind === "int" && checked.val.value <= 0n) ||
          (checked.val.kind === "numeric" && checked.val.value.coeff <= 0n) ||
          (checked.val.kind === "float" && checked.val.value <= 0)
        ) {
          return { ok: false, mayError: true };
        }
        if (checked.val.kind === "numeric" && isWithinNumericMathFoldBudget(checked.val.value)) {
          const dec = checked.val.value;
          const fnKey = expression.name === "LN" ? "ln" : "log10";
          const estWork = Math.max(16, Math.min(1000, dec.scale + 32));
          const key = `${fnKey}:${dec.coeff.toString()}:${String(dec.scale)}`;
          const res = runBudgetedNumericMath(memo, key, estWork, () =>
            expression.name === "LN"
              ? numericLn(dec.coeff, dec.scale, 0)
              : numericLog10(dec.coeff, dec.scale, 0),
          );
          if (res === undefined) return { ok: false, mayError: false };
          if (!res.ok) return { ok: false, mayError: true };
          if (res.special === 0) {
            return {
              ok: true,
              val: {
                kind: "numeric",
                value: { coeff: res.coefficient, scale: res.scale },
                sqlType: "numeric",
              },
            };
          }
        }
        return { ok: false, mayError: false };
      }
      if (
        (expression.name === "DIV" || expression.name === "MOD") &&
        expression.arguments[0] !== undefined &&
        expression.arguments[1] !== undefined
      ) {
        const l = tryEvalSafeConstant(expression.arguments[0], memo);
        const r = tryEvalSafeConstant(expression.arguments[1], memo);
        if (!l.ok || !r.ok) {
          return { ok: false, mayError: (!l.ok && l.mayError) || (!r.ok && r.mayError) };
        }
        if (l.val.kind === "null" || r.val.kind === "null") {
          if (expression.name === "DIV") {
            return { ok: true, val: { kind: "null", sqlType: "numeric" } };
          }
          const lType: InferredSqlType =
            l.val.kind === "null"
              ? (l.val.sqlType ?? null)
              : l.val.kind === "text" && l.val.unknown === true
                ? "unknown"
                : l.val.sqlType;
          const rType: InferredSqlType =
            r.val.kind === "null"
              ? (r.val.sqlType ?? null)
              : r.val.kind === "text" && r.val.unknown === true
                ? "unknown"
                : r.val.sqlType;
          const modType = binaryNumericSqlType(lType, rType, "%");
          return {
            ok: true,
            val: modType === undefined ? { kind: "null" } : { kind: "null", sqlType: modType },
          };
        }
        if (l.val.kind === "float" || r.val.kind === "float") {
          return { ok: false, mayError: true };
        }
        if (isZeroConstantValue(r.val)) {
          if (
            l.val.kind === "text" &&
            l.val.unknown === true &&
            classifyNumericSpecialText(l.val.value) === "nan"
          ) {
            return { ok: false, mayError: false };
          }
          return { ok: false, mayError: true };
        }
        if (expression.name === "DIV") {
          const a = toExactDecimal(l.val);
          const b = toExactDecimal(r.val);
          if (a === undefined || b === undefined) return { ok: false, mayError: false };
          const scale = Math.max(a.scale, b.scale);
          if (scale - Math.min(a.scale, b.scale) > EXACT_DEC_MAX_DIGITS) {
            return { ok: false, mayError: false };
          }
          const ac = a.coeff * 10n ** BigInt(scale - a.scale);
          const bc = b.coeff * 10n ** BigInt(scale - b.scale);
          return {
            ok: true,
            val: { kind: "numeric", value: { coeff: ac / bc, scale: 0 }, sqlType: "numeric" },
          };
        }
        const outType = binaryNumericSqlType(l.val.sqlType, r.val.sqlType, "%");
        if (outType === undefined) return { ok: false, mayError: false };
        if (outType === "int2" || outType === "int4" || outType === "int8") {
          if (l.val.kind !== "int" || r.val.kind !== "int") return { ok: false, mayError: false };
          return {
            ok: true,
            val: { kind: "int", value: l.val.value % r.val.value, sqlType: outType },
          };
        }
        const a = toExactDecimal(l.val);
        const b = toExactDecimal(r.val);
        if (a === undefined || b === undefined) return { ok: false, mayError: false };
        const scale = Math.max(a.scale, b.scale);
        if (scale - Math.min(a.scale, b.scale) > EXACT_DEC_MAX_DIGITS) {
          return { ok: false, mayError: false };
        }
        const ac = a.coeff * 10n ** BigInt(scale - a.scale);
        const bc = b.coeff * 10n ** BigInt(scale - b.scale);
        return {
          ok: true,
          val: {
            kind: "numeric",
            value: { coeff: ac - (ac / bc) * bc, scale },
            sqlType: "numeric",
          },
        };
      }
      return { ok: false, mayError: false };
    }
    default:
      return { ok: false, mayError: false };
  }
}

const PG_BOOL_TRUE_SPELLING = new Set(["t", "tr", "tru", "true", "y", "ye", "yes", "on", "1"]);
const PG_BOOL_FALSE_SPELLING = new Set([
  "f",
  "fa",
  "fal",
  "fals",
  "false",
  "n",
  "no",
  "of",
  "off",
  "0",
]);

function isBooleanCastableNullSqlType(sqlType: string | undefined): boolean {
  if (sqlType === undefined) return true;
  const norm = sqlType
    .trim()
    .toLowerCase()
    .replace(/\s*\([^)]*\)$/, "");
  return (
    norm === "bool" ||
    norm === "boolean" ||
    norm === "int4" ||
    norm === "int" ||
    norm === "integer" ||
    norm === "text" ||
    norm === "varchar" ||
    norm === "character varying" ||
    norm === "char" ||
    norm === "character" ||
    norm === "bpchar"
  );
}

function constantValueCompareCategory(val: ConstantValue): string {
  switch (val.kind) {
    case "bool":
      return "bool";
    case "int":
    case "numeric":
    case "float":
      return "num";
    case "text":
      return "text";
    case "null": {
      if (val.sqlType === undefined) return "unknown";
      const norm = val.sqlType
        .trim()
        .toLowerCase()
        .replace(/\s*\([^)]*\)$/, "");
      if (norm === "bool" || norm === "boolean") return "bool";
      if (
        norm === "int2" ||
        norm === "smallint" ||
        norm === "int4" ||
        norm === "int" ||
        norm === "integer" ||
        norm === "int8" ||
        norm === "bigint" ||
        norm === "numeric" ||
        norm === "decimal" ||
        norm === "float4" ||
        norm === "real" ||
        norm === "float8" ||
        norm === "double precision"
      ) {
        return "num";
      }
      if (
        norm === "text" ||
        norm === "varchar" ||
        norm === "character varying" ||
        norm === "char" ||
        norm === "character" ||
        norm === "bpchar"
      ) {
        return "text";
      }
      return `other:${norm}`;
    }
  }
}

function areConstantOperandsCompatible(l: ConstantValue, r: ConstantValue): boolean {
  const lc = constantValueCompareCategory(l);
  const rc = constantValueCompareCategory(r);
  if (lc === "unknown" || rc === "unknown") return true;
  return lc === rc;
}

function isBooleanCompatibleBranch(expr: Expression, memo: ConstEvalMemo): boolean {
  if (hasConstantErrorCandidate(expr, memo)) return false;
  const b = tryEvalConstantBool(expr, memo);
  if (b !== undefined) {
    if (b === null) {
      const ev = tryEvalSafeConstant(expr, memo);
      if (ev.ok && ev.val.kind === "null" && ev.val.sqlType !== undefined) {
        const cat = constantValueCompareCategory(ev.val);
        return cat === "bool" || cat === "unknown";
      }
    }
    return true;
  }
  return false;
}

function tryEvalConstantBool(
  expression: Expression,
  memo: ConstEvalMemo,
): boolean | null | undefined {
  if (memo.bools.has(expression)) return memo.bools.get(expression);
  const expr = unwrapGuardedExpression(expression);
  let result: boolean | null | undefined;
  if (expr.kind === "literal") {
    result = typeof expr.value === "boolean" || expr.value === null ? expr.value : undefined;
  } else if (expr.kind === "not") {
    const inner = tryEvalConstantBool(expr.operand, memo);
    result = inner === undefined ? undefined : inner === null ? null : !inner;
  } else if (
    expr.kind === "call" &&
    expr.name === "CAST" &&
    expr.arguments.length === 2 &&
    expr.arguments[0] !== undefined &&
    expr.arguments[1]?.kind === "literal" &&
    typeof expr.arguments[1].value === "string"
  ) {
    const target = expr.arguments[1].value.trim().toLowerCase();
    if (target === "boolean" || target === "bool") {
      const arg = expr.arguments[0];
      const boolInner = tryEvalConstantBool(arg, memo);
      if (boolInner !== undefined) {
        result = boolInner;
      } else {
        const ev = tryEvalSafeConstant(arg, memo);
        if (ev.ok) {
          if (ev.val.kind === "null") {
            if (isBooleanCastableNullSqlType(ev.val.sqlType)) {
              result = null;
            }
          } else if (ev.val.kind === "text") {
            const s = trimAsciiSpace(ev.val.value).toLowerCase();
            if (PG_BOOL_TRUE_SPELLING.has(s)) {
              result = true;
            } else if (PG_BOOL_FALSE_SPELLING.has(s)) {
              result = false;
            }
          }
        }
      }
    }
  } else if (expr.kind === "call" && expr.name === "COALESCE") {
    let sawUnknown = false;
    let firstNonNull: boolean | undefined;
    for (const arg of expr.arguments) {
      if (!isBooleanCompatibleBranch(arg, memo)) {
        sawUnknown = true;
        break;
      }
      if (firstNonNull === undefined) {
        const b = tryEvalConstantBool(arg, memo);
        if (b === true || b === false) firstNonNull = b;
      }
    }
    if (!sawUnknown) {
      result = firstNonNull ?? null;
    }
  } else if (expr.kind === "case") {
    let allResultBranchesValid = true;
    for (const branch of expr.branches) {
      if (!isBooleanCompatibleBranch(branch.then, memo)) {
        allResultBranchesValid = false;
        break;
      }
    }
    if (
      allResultBranchesValid &&
      expr.otherwise !== undefined &&
      !isBooleanCompatibleBranch(expr.otherwise, memo)
    ) {
      allResultBranchesValid = false;
    }
    if (allResultBranchesValid) {
      let resolved = false;
      for (const branch of expr.branches) {
        if (hasConstantErrorCandidate(branch.when, memo)) {
          resolved = true;
          break;
        }
        const cond = tryEvalConstantBool(branch.when, memo);
        if (cond === false || cond === null) continue;
        if (cond === true) {
          result = tryEvalConstantBool(branch.then, memo);
          resolved = true;
          break;
        }
        resolved = true;
        break;
      }
      if (!resolved) {
        result = expr.otherwise === undefined ? null : tryEvalConstantBool(expr.otherwise, memo);
      }
    }
  } else if (expr.kind === "condition") {
    if (expr.operator === "IS TRUE") {
      const inner = tryEvalConstantBool(expr.left, memo);
      if (inner !== undefined) result = inner === true;
    } else if (expr.operator === "IS NULL" || expr.operator === "IS NOT NULL") {
      const ev = tryEvalSafeConstant(expr.left, memo);
      if (ev.ok) {
        result = expr.operator === "IS NULL" ? ev.val.kind === "null" : ev.val.kind !== "null";
      } else {
        const b = tryEvalConstantBool(expr.left, memo);
        if (b !== undefined) {
          result = expr.operator === "IS NULL" ? b === null : b !== null;
        }
      }
    } else if (expr.operator === "IS DISTINCT FROM" || expr.operator === "IS NOT DISTINCT FROM") {
      const lb = tryEvalConstantBool(expr.left, memo);
      const rb = tryEvalConstantBool(expr.right, memo);
      if (lb !== undefined && rb !== undefined) {
        const eq = lb === rb;
        result = expr.operator === "IS NOT DISTINCT FROM" ? eq : !eq;
      } else {
        const l = tryEvalSafeConstant(expr.left, memo);
        const r = tryEvalSafeConstant(expr.right, memo);
        if (l.ok && r.ok && areConstantOperandsCompatible(l.val, r.val)) {
          let eq: boolean | undefined;
          if (l.val.kind === "null" && r.val.kind === "null") {
            eq = true;
          } else if (l.val.kind === "null" || r.val.kind === "null") {
            eq = false;
          } else {
            const cmp = compareConstantValues(l.val, r.val);
            if (cmp !== undefined) eq = cmp === 0;
          }
          if (eq !== undefined) {
            result = expr.operator === "IS NOT DISTINCT FROM" ? eq : !eq;
          }
        }
      }
    } else if (STRICT_NULL_COMPARE_OPS.has(expr.operator)) {
      const lb = tryEvalConstantBool(expr.left, memo);
      const rb = tryEvalConstantBool(expr.right, memo);
      if (lb !== undefined && rb !== undefined) {
        if (lb === null || rb === null) {
          result = null;
        } else {
          const cmp = Number(lb) - Number(rb);
          if (expr.operator === "=") result = cmp === 0;
          else if (expr.operator === "<>" || expr.operator === "!=") result = cmp !== 0;
          else if (expr.operator === "<") result = cmp < 0;
          else if (expr.operator === "<=") result = cmp <= 0;
          else if (expr.operator === ">") result = cmp > 0;
          else if (expr.operator === ">=") result = cmp >= 0;
        }
      } else {
        const l = tryEvalSafeConstant(expr.left, memo);
        const r = tryEvalSafeConstant(expr.right, memo);
        if (l.ok && r.ok && areConstantOperandsCompatible(l.val, r.val)) {
          if (l.val.kind === "null" || r.val.kind === "null") {
            result = null;
          } else {
            const cmp = compareConstantValues(l.val, r.val);
            if (cmp !== undefined) {
              if (expr.operator === "=") result = cmp === 0;
              else if (expr.operator === "<>" || expr.operator === "!=") result = cmp !== 0;
              else if (expr.operator === "<") result = cmp < 0;
              else if (expr.operator === "<=") result = cmp <= 0;
              else if (expr.operator === ">") result = cmp > 0;
              else if (expr.operator === ">=") result = cmp >= 0;
            }
          }
        }
      }
    }
  } else if (expr.kind === "logical") {
    const l = tryEvalConstantBool(expr.left, memo);
    const r = tryEvalConstantBool(expr.right, memo);
    if (expr.operator === "and") {
      if (l === false || r === false) result = false;
      else if (l === true && r === true) result = true;
      else if ((l === null && r !== undefined) || (r === null && l !== undefined)) result = null;
    } else if (l === true || r === true) {
      result = true;
    } else if (l === false && r === false) {
      result = false;
    } else if ((l === null && r !== undefined) || (r === null && l !== undefined)) {
      result = null;
    }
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

function hasConstantErrorCandidateUncached(expression: Expression, memo: ConstEvalMemo): boolean {
  const expr = unwrapGuardedExpression(expression);
  if (expr.kind === "call" && expr.name === "COALESCE") {
    const full = tryEvalSafeConstant(expr, memo);
    if (!full.ok && full.mayError) return true;
    const resolved = resolveCommonBranchType(expr.arguments, memo);
    if (!resolved.ok && resolved.mayError) return true;
    const commonType = resolved.ok ? resolved.sqlType : null;
    for (const arg of expr.arguments) {
      if (hasConstantErrorCandidate(arg, memo)) return true;
      if (commonType !== null && branchConversionMayError(arg, commonType, memo)) return true;
      const ev = tryEvalSafeConstant(arg, memo);
      if (ev.ok && ev.val.kind !== "null") return false;
      const kind = classifyLogOperand(arg, memo);
      if (kind !== "null" && kind !== "unknown") return false;
      if (classifyTextNullability(arg, memo) === "non_null") return false;
    }
    return false;
  }
  if (expr.kind === "case") {
    const full = tryEvalSafeConstant(expr, memo);
    if (!full.ok && full.mayError) return true;
    const outputs: Expression[] = expr.branches.map((branch) => branch.then);
    if (expr.otherwise !== undefined) outputs.push(expr.otherwise);
    const resolved = resolveCommonBranchType(outputs, memo);
    if (!resolved.ok && resolved.mayError) return true;
    const commonType = resolved.ok ? resolved.sqlType : null;
    for (const branch of expr.branches) {
      if (hasConstantErrorCandidate(branch.when, memo)) return true;
      const cond = tryEvalConstantBool(branch.when, memo);
      if (cond === false || cond === null) continue;
      if (cond === true) {
        return (
          hasConstantErrorCandidate(branch.then, memo) ||
          (commonType !== null && branchConversionMayError(branch.then, commonType, memo))
        );
      }
      if (
        hasConstantErrorCandidate(branch.then, memo) ||
        (commonType !== null && branchConversionMayError(branch.then, commonType, memo))
      ) {
        return true;
      }
    }
    return (
      expr.otherwise !== undefined &&
      (hasConstantErrorCandidate(expr.otherwise, memo) ||
        (commonType !== null && branchConversionMayError(expr.otherwise, commonType, memo)))
    );
  }
  if (expr.kind === "condition" && STRICT_NULL_COMPARE_OPS.has(expr.operator)) {
    const l = tryEvalSafeConstant(expr.left, memo);
    const r = tryEvalSafeConstant(expr.right, memo);
    if (l.ok && r.ok) {
      if (l.val.kind !== "null" && r.val.kind !== "null") {
        const cmp = compareConstantValuesResult(l.val, r.val);
        if (!cmp.ok && cmp.mayError) return true;
      } else if (l.val.kind === "null" && l.val.sqlType !== undefined && r.val.kind !== "null") {
        // Typed NULL still coerces the non-null constant operand (e.g. `NULL::float8 = 1e400`).
        const target =
          l.val.sqlType === "float4" && (r.val.kind === "int" || r.val.kind === "numeric")
            ? "float8"
            : l.val.sqlType;
        if (
          (r.val.kind === "text" && r.val.unknown === true) ||
          ((target === "float4" || target === "float8") &&
            (r.val.kind === "int" || r.val.kind === "numeric"))
        ) {
          const conv = convertConstantToSqlType(r.val, target);
          if (!conv.ok && conv.mayError) return true;
        }
      } else if (r.val.kind === "null" && r.val.sqlType !== undefined && l.val.kind !== "null") {
        const target =
          r.val.sqlType === "float4" && (l.val.kind === "int" || l.val.kind === "numeric")
            ? "float8"
            : r.val.sqlType;
        if (
          (l.val.kind === "text" && l.val.unknown === true) ||
          ((target === "float4" || target === "float8") &&
            (l.val.kind === "int" || l.val.kind === "numeric"))
        ) {
          const conv = convertConstantToSqlType(l.val, target);
          if (!conv.ok && conv.mayError) return true;
        }
      }
    } else if (
      !l.ok &&
      !l.mayError &&
      r.ok &&
      (r.val.sqlType === "float4" || r.val.sqlType === "float8")
    ) {
      const raw = rawNumericLiteralText(expr.left);
      if (raw !== undefined) {
        const fl = parseFloatConstantText(raw, "float8");
        if (!fl.ok && fl.mayError) return true;
      }
    } else if (
      !r.ok &&
      !r.mayError &&
      l.ok &&
      (l.val.sqlType === "float4" || l.val.sqlType === "float8")
    ) {
      const raw = rawNumericLiteralText(expr.right);
      if (raw !== undefined) {
        const fr = parseFloatConstantText(raw, "float8");
        if (!fr.ok && fr.mayError) return true;
      }
    }
  }
  if (expr.kind === "logical") {
    if (hasConstantErrorCandidate(expr.left, memo)) return true;
    const leftBool = tryEvalConstantBool(expr.left, memo);
    if (expr.operator === "and" && leftBool === false) return false;
    if (expr.operator === "or" && leftBool === true) return false;
    return hasConstantErrorCandidate(expr.right, memo);
  }
  if (expr.kind === "binary" || expr.kind === "call") {
    const ev = tryEvalSafeConstant(expr, memo);
    if (ev.ok) return false;
    if (ev.mayError) return true;
  }
  if (expr.kind === "subquery" || expr.kind === "exists") return false;
  return childExpressions(expr).some((child) => hasConstantErrorCandidate(child, memo));
}

function isFoldableConstant(expression: Expression, memo: ConstEvalMemo): boolean {
  const cached = memo.foldable.get(expression);
  if (cached !== undefined) return cached;
  const computed = isFoldableConstantUncached(expression, memo);
  memo.foldable.set(expression, computed);
  return computed;
}

function isFoldableConstantUncached(expression: Expression, memo: ConstEvalMemo): boolean {
  switch (expression.kind) {
    case "literal":
    case "parameter":
      return true;
    case "binary": {
      const ev = tryEvalSafeConstant(expression, memo);
      if (ev.ok) return true;
      if (ev.mayError) return false;
      if (expression.operator === "/" || expression.operator === "%") {
        const r = tryEvalSafeConstant(expression.right, memo);
        if (!r.ok || r.val.kind === "null" || isZeroConstantValue(r.val)) return false;
      }
      return (
        isFoldableConstant(expression.left, memo) && isFoldableConstant(expression.right, memo)
      );
    }
    case "call": {
      const ev = tryEvalSafeConstant(expression, memo);
      if (ev.ok) return true;
      if (ev.mayError) return false;
      return (
        expression.name === "CAST" &&
        expression.arguments[0] !== undefined &&
        isFoldableConstant(expression.arguments[0], memo)
      );
    }
    case "case":
      return tryEvalSafeConstant(expression, memo).ok;
    default:
      return false;
  }
}

function isConstantNull(expression: Expression, memo?: ConstEvalMemo): boolean {
  const ev = tryEvalSafeConstant(expression, memo ?? createConstEvalMemo());
  return ev.ok && ev.val.kind === "null";
}

function isAlwaysFalseOrNullOrBranch(expression: Expression, memo: ConstEvalMemo): boolean {
  const expr = unwrapGuardedExpression(expression);
  if (expr.kind === "literal") {
    return expr.value === false || expr.value === null;
  }
  if (!expressionHasColumnOrParam(expr, memo) && !hasConstantErrorCandidate(expr, memo)) {
    const boolVal = tryEvalConstantBool(expr, memo);
    if (boolVal === false || boolVal === null) {
      return true;
    }
  }
  if (expr.kind === "condition" && STRICT_NULL_COMPARE_OPS.has(expr.operator)) {
    if (isConstantNull(expr.left, memo) || isConstantNull(expr.right, memo)) {
      return true;
    }
    const l = tryEvalSafeConstant(expr.left, memo);
    const r = tryEvalSafeConstant(expr.right, memo);
    if (l.ok && r.ok) {
      const cmp = compareConstantValues(l.val, r.val);
      if (cmp !== undefined) {
        if (expr.operator === "=" && cmp !== 0) return true;
        if ((expr.operator === "<>" || expr.operator === "!=") && cmp === 0) return true;
        if (expr.operator === "<" && !(cmp < 0)) return true;
        if (expr.operator === "<=" && !(cmp <= 0)) return true;
        if (expr.operator === ">" && !(cmp > 0)) return true;
        if (expr.operator === ">=" && !(cmp >= 0)) return true;
      }
    }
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

function isSafeNumericSqlTypeTarget(target: string): boolean {
  const norm = target
    .trim()
    .toLowerCase()
    .replace(/\s*\([^)]*\)$/, "");
  return (
    norm === "number" ||
    norm === "number-integer" ||
    norm === "int2" ||
    norm === "smallint" ||
    norm === "int4" ||
    norm === "int" ||
    norm === "integer" ||
    norm === "int8" ||
    norm === "bigint" ||
    norm === "numeric" ||
    norm === "decimal" ||
    norm.startsWith("numeric:") ||
    norm.startsWith("decimal:") ||
    norm === "float4" ||
    norm === "real" ||
    norm === "float8" ||
    norm === "double precision"
  );
}

/**
 * Exact PostgreSQL `numeric_in` (`set_var_from_str`) range check for numeric literal text,
 * decoupled from `EXACT_DEC_MAX_DIGITS` (3000) so valid boundary literals (`1e-3000`, `1e-16383`,
 * `1e131071`, `0e131072`) fold while out-of-range literals (`1e-16384`, `1e131072`, `0e-16384`,
 * `0e2147483647`) are never folded away before lowering raises `22003`.
 */
function isValidPgNumericLiteralText(raw: string): boolean {
  const match = /^([+-]?)(?:(\d+)(?:\.(\d*))?|\.(\d+))(?:[eE]([+-]?\d+))?$/.exec(
    trimAsciiSpace(raw),
  );
  if (match === null) return false;
  const whole = match[2] ?? "";
  const frac = match[3] ?? match[4] ?? "";
  const exp = match[5] !== undefined ? Number(match[5]) : 0;
  if (!Number.isSafeInteger(exp) || Math.abs(exp) > 1_073_741_823) return false;
  const digits = whole + frac;
  if (digits.length === 0) return false;
  const scale = Math.max(0, frac.length - exp);
  if (scale > 16_383) return false;
  let firstNonZero = -1;
  for (let i = 0; i < digits.length; i++) {
    const c = digits.charCodeAt(i);
    if (c >= 49 && c <= 57) {
      firstNonZero = i;
      break;
    }
  }
  if (firstNonZero === -1) return true;
  return whole.length - firstNonZero + exp <= 131_072;
}

function isSafeNumericConstantForRewrite(expression: Expression, memo: ConstEvalMemo): boolean {
  const cached = memo.safeRewriteNum.get(expression);
  if (cached !== undefined) return cached;
  const expr = unwrapGuardedExpression(expression);
  let result = false;
  if (expr.kind === "literal") {
    if (expr.sqlDomain?.kind === "numeric" && expr.exactText !== undefined) {
      result = isValidPgNumericLiteralText(expr.exactText);
    } else if (expr.internalSqlValue === true) {
      result = false;
    } else if (expr.exactText !== undefined) {
      result = isValidPgNumericLiteralText(expr.exactText);
    } else {
      result =
        typeof expr.value === "bigint" ||
        (typeof expr.value === "number" && Number.isFinite(expr.value));
    }
  } else if (
    expr.kind === "binary" &&
    (expr.operator === "+" ||
      expr.operator === "-" ||
      expr.operator === "*" ||
      expr.operator === "/" ||
      expr.operator === "%")
  ) {
    if (isUnaryMinusExpression(expr) && expr.right.kind === "literal") {
      // Negating any valid non-negative SQL numeric literal (including `-1e-3000`, `-1e-16383`,
      // `-1e131071`, `-2147483648`, `-9223372036854775808`) never overflows in PostgreSQL.
      result = isSafeNumericConstantForRewrite(expr.right, memo);
    } else {
      result =
        isSafeNumericConstantForRewrite(expr.left, memo) &&
        isSafeNumericConstantForRewrite(expr.right, memo) &&
        tryEvalSafeConstant(expr, memo).ok;
    }
  } else if (
    expr.kind === "call" &&
    expr.name === "CAST" &&
    expr.arguments.length === 2 &&
    expr.arguments[0] !== undefined &&
    expr.arguments[1]?.kind === "literal" &&
    typeof expr.arguments[1].value === "string" &&
    isSafeNumericSqlTypeTarget(expr.arguments[1].declaredTypeName ?? expr.arguments[1].value)
  ) {
    result =
      isSafeNumericConstantForRewrite(expr.arguments[0], memo) &&
      tryEvalSafeConstant(expr, memo).ok;
  }
  memo.safeRewriteNum.set(expression, result);
  return result;
}

function isExplicitBooleanCast(expr: Expression): expr is Extract<Expression, { kind: "call" }> {
  return (
    expr.kind === "call" &&
    expr.name === "CAST" &&
    expr.arguments.length === 2 &&
    expr.arguments[1]?.kind === "literal" &&
    typeof expr.arguments[1].value === "string" &&
    (expr.arguments[1].value.trim().toLowerCase() === "boolean" ||
      expr.arguments[1].value.trim().toLowerCase() === "bool")
  );
}

function isBareUntypedNull(expression: Expression): boolean {
  const expr = unwrapGuardedExpression(expression);
  return expr.kind === "literal" && expr.value === null;
}

/**
 * Structurally sound, memoized O(N) constant-boolean (or provably-boolean/untyped NULL) evaluator
 * used by BOTH AST-rewriting `simplifyNegations` / `normalizeBooleanPredicates` and non-mutating
 * `simplifyBooleanExprForPlanCost`. Validates every sub-operand and branch recursively (never
 * short-circuiting `AND`/`OR`/`CASE`/`COALESCE`, never accepting non-boolean typed NULLs or
 * non-boolean casts, and rejecting all-untyped-NULL `COALESCE`/`CASE` whose PG type resolves to
 * `text`), so dropping the constant side can never suppress any lowering (`42804`/`42883`/`42846`)
 * or runtime (`22012`/`22003`/`22P02`) error.
 */
function safeConstantBoolOrNullForRewrite(
  expression: Expression,
  memo: ConstEvalMemo,
): boolean | null | undefined {
  if (memo.safeRewriteBool.has(expression)) return memo.safeRewriteBool.get(expression);
  const expr = unwrapGuardedExpression(expression);
  let result: boolean | null | undefined;
  if (expr.kind === "literal") {
    if (typeof expr.value === "boolean" || expr.value === null) result = expr.value;
  } else if (expr.kind === "not") {
    const inner = safeConstantBoolOrNullForRewrite(expr.operand, memo);
    if (inner !== undefined) result = inner === null ? null : !inner;
  } else if (expr.kind === "logical") {
    // Validate BOTH operands strictly; never short-circuit an unvalidated branch (`TRUE OR 1`).
    const l = safeConstantBoolOrNullForRewrite(expr.left, memo);
    const r = safeConstantBoolOrNullForRewrite(expr.right, memo);
    if (l !== undefined && r !== undefined) {
      if (expr.operator === "and") {
        if (l === false || r === false) result = false;
        else if (l === true && r === true) result = true;
        else result = null;
      } else if (l === true || r === true) {
        result = true;
      } else if (l === false && r === false) {
        result = false;
      } else {
        result = null;
      }
    }
  } else if (isExplicitBooleanCast(expr) && expr.arguments[0] !== undefined) {
    result = safeConstantBoolOrNullForRewrite(expr.arguments[0], memo);
  } else if (expr.kind === "call" && expr.name === "COALESCE" && expr.arguments.length > 0) {
    let allValid = true;
    let hasTypedBool = false;
    let firstBool: boolean | undefined;
    for (const arg of expr.arguments) {
      const v = safeConstantBoolOrNullForRewrite(arg, memo);
      if (v === undefined) {
        allValid = false;
        break;
      }
      if (typeof v === "boolean") {
        hasTypedBool = true;
        firstBool ??= v;
      } else if (!isBareUntypedNull(arg)) {
        hasTypedBool = true;
      }
    }
    // Reject all-untyped-NULL `COALESCE(NULL, NULL)` because PG resolves it to `text`, not `bool`.
    if (allValid && hasTypedBool) {
      result = firstBool ?? null;
    }
  } else if (expr.kind === "case") {
    let allValid = true;
    let hasTypedBoolResult = false;
    let chosen: boolean | null | undefined;
    let decided = false;
    for (const branch of expr.branches) {
      const w = safeConstantBoolOrNullForRewrite(branch.when, memo);
      const t = safeConstantBoolOrNullForRewrite(branch.then, memo);
      if (w === undefined || t === undefined) {
        allValid = false;
        break;
      }
      if (typeof t === "boolean" || !isBareUntypedNull(branch.then)) {
        hasTypedBoolResult = true;
      }
      if (!decided && w === true) {
        chosen = t;
        decided = true;
      }
    }
    if (allValid && expr.otherwise !== undefined) {
      const e = safeConstantBoolOrNullForRewrite(expr.otherwise, memo);
      if (e === undefined) {
        allValid = false;
      } else {
        if (typeof e === "boolean" || !isBareUntypedNull(expr.otherwise)) {
          hasTypedBoolResult = true;
        }
        if (!decided) {
          chosen = e;
          decided = true;
        }
      }
    }
    if (allValid && hasTypedBoolResult) {
      result = decided ? chosen : null;
    }
  } else if (expr.kind === "condition") {
    if (expr.operator === "IS TRUE") {
      const inner = safeConstantBoolOrNullForRewrite(expr.left, memo);
      if (inner !== undefined) result = inner === true;
    } else if (expr.operator === "IS NULL" || expr.operator === "IS NOT NULL") {
      const inner = safeConstantBoolOrNullForRewrite(expr.left, memo);
      if (inner !== undefined) {
        result = expr.operator === "IS NULL" ? inner === null : inner !== null;
      } else if (isSafeNumericConstantForRewrite(expr.left, memo)) {
        result = expr.operator === "IS NOT NULL";
      }
    } else if (expr.operator === "IS DISTINCT FROM" || expr.operator === "IS NOT DISTINCT FROM") {
      const lb = safeConstantBoolOrNullForRewrite(expr.left, memo);
      const rb = lb !== undefined ? safeConstantBoolOrNullForRewrite(expr.right, memo) : undefined;
      if (lb !== undefined && rb !== undefined) {
        const eq = lb === rb;
        result = expr.operator === "IS NOT DISTINCT FROM" ? eq : !eq;
      } else if (rewriteSource(expr.right) !== 1) {
        const lNum = isSafeNumericConstantForRewrite(expr.left, memo);
        const rNum = isSafeNumericConstantForRewrite(expr.right, memo);
        const lNull = isBareUntypedNull(expr.left);
        const rNull = isBareUntypedNull(expr.right);
        if ((lNum && rNum) || (lNum && rNull) || (lNull && rNum)) {
          if (lNull || rNull) {
            result = expr.operator === "IS DISTINCT FROM";
          } else {
            const l = tryEvalSafeConstant(expr.left, memo);
            const r = tryEvalSafeConstant(expr.right, memo);
            if (l.ok && r.ok) {
              const cmp = compareConstantValues(l.val, r.val);
              if (cmp !== undefined) {
                const eq = cmp === 0;
                result = expr.operator === "IS NOT DISTINCT FROM" ? eq : !eq;
              }
            }
          }
        }
      }
    } else if (STRICT_NULL_COMPARE_OPS.has(expr.operator)) {
      const lb = safeConstantBoolOrNullForRewrite(expr.left, memo);
      const rb = lb !== undefined ? safeConstantBoolOrNullForRewrite(expr.right, memo) : undefined;
      if (lb !== undefined && rb !== undefined) {
        if (lb === null || rb === null) {
          result = null;
        } else {
          const cmp = Number(lb) - Number(rb);
          if (expr.operator === "=") result = cmp === 0;
          else if (expr.operator === "<>" || expr.operator === "!=") result = cmp !== 0;
          else if (expr.operator === "<") result = cmp < 0;
          else if (expr.operator === "<=") result = cmp <= 0;
          else if (expr.operator === ">") result = cmp > 0;
          else if (expr.operator === ">=") result = cmp >= 0;
        }
      } else {
        const lNum = isSafeNumericConstantForRewrite(expr.left, memo);
        const rNum = isSafeNumericConstantForRewrite(expr.right, memo);
        const lNull = isBareUntypedNull(expr.left);
        const rNull = isBareUntypedNull(expr.right);
        if ((lNum && rNull) || (lNull && rNum)) {
          result = null;
        } else if (lNum && rNum) {
          const l = tryEvalSafeConstant(expr.left, memo);
          const r = tryEvalSafeConstant(expr.right, memo);
          if (l.ok && r.ok) {
            const cmp = compareConstantValues(l.val, r.val);
            if (cmp !== undefined) {
              if (expr.operator === "=") result = cmp === 0;
              else if (expr.operator === "<>" || expr.operator === "!=") result = cmp !== 0;
              else if (expr.operator === "<") result = cmp < 0;
              else if (expr.operator === "<=") result = cmp <= 0;
              else if (expr.operator === ">") result = cmp > 0;
              else if (expr.operator === ">=") result = cmp >= 0;
            }
          }
        }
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

function foldedConstantKey(val: ConstantValue): string {
  switch (val.kind) {
    case "null":
      return `const:null:${val.sqlType ?? ""}`;
    case "bool":
      return `const:bool:${String(val.value)}`;
    case "text":
      return `const:text:${JSON.stringify(val.value)}:${val.typmod ?? ""}`;
    case "int":
      return `const:${val.sqlType}:${val.value.toString()}`;
    case "numeric":
      return `const:numeric:${val.value.coeff.toString()}:${String(val.value.scale)}:${val.typmod ?? ""}`;
    case "float":
      return `const:${val.sqlType}:${Object.is(val.value, -0) ? "-0" : String(val.value)}`;
  }
}

function foldedOrBranchKey(expression: Expression, memo: ConstEvalMemo): string {
  const cached = memo.branchKeys.get(expression);
  if (cached !== undefined) return cached;
  let rawKey: string;
  const ev = tryEvalSafeConstant(expression, memo);
  if (ev.ok) {
    rawKey = foldedConstantKey(ev.val);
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
          if (rightEv.ok && rightEv.val.kind === "text") {
            const norm = normalizeLikePatternForOrKey(rightEv.val.value, expression.escape ?? "\\");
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

function isFallibleFreeExpression(expression: Expression): boolean {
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

function outerProbeBlockWithMeta(
  block: CompiledQuery,
  outerExpressions: readonly Expression[],
  resolvedNames: boolean,
  minLastSource = 0,
  activeSubqueries?: ReadonlySet<CompiledQuery>,
  extraPredicates: readonly Predicate[] = [],
): { probes: CompiledQuery; skippedVolatileFilter: boolean } {
  const prefix = outerProbePrefix(
    block,
    outerExpressions,
    resolvedNames,
    minLastSource,
    extraPredicates,
  );
  const retainedJoins = block.joins.slice(0, prefix.lastSource);
  if (
    declaredTypesActive() &&
    (sourceHasVolatileOrSequence(block.base) ||
      retainedJoins.some(joinHasVolatileOrSequence) ||
      outerExpressions.some(expressionHasVolatileOrSequenceCall))
  ) {
    throw new TypeError(
      "Correlated subqueries over volatile or sequence FROM sources are not supported",
    );
  }
  const baseProbes = probePredicates(block, prefix.retained, prefix.retainsAll, activeSubqueries);
  const blockPredicateAliases = new Set<string>();
  for (const predicate of block.predicates) {
    for (const alias of expressionAliases(predicate.left)) blockPredicateAliases.add(alias);
    for (const alias of expressionAliases(predicate.right)) blockPredicateAliases.add(alias);
  }
  const allOuterKept =
    !prefix.skippedVolatileFilter &&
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
        (allOuterKept ||
          (isFallibleFreeExpression(predicate.left) && isFallibleFreeExpression(predicate.right))),
    )
    .map((predicate) => clonePlanTree(predicate));
  const hasFallibleExtra = safeExtras.some(
    (predicate) =>
      !isFallibleFreeExpression(predicate.left) || !isFallibleFreeExpression(predicate.right),
  );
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
        joins: clonePlanTree(retainedJoins),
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
      skippedVolatileFilter: prefix.skippedVolatileFilter,
    };
  }
  return {
    probes: markSyntheticProbeBlock(
      {
        sql: "(correlation probes)",
        base: clonePlanTree(block.base),
        joins: clonePlanTree(retainedJoins),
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
    skippedVolatileFilter: prefix.skippedVolatileFilter,
  };
}

function outerProbeBlockForExpressions(
  block: CompiledQuery,
  outerExpressions: readonly Expression[],
  resolvedNames: boolean,
  minLastSource = 0,
  activeSubqueries?: ReadonlySet<CompiledQuery>,
  extraPredicates: readonly Predicate[] = [],
): CompiledQuery {
  return outerProbeBlockWithMeta(
    block,
    outerExpressions,
    resolvedNames,
    minLastSource,
    activeSubqueries,
    extraPredicates,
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
): {
  lastSource: number;
  retained: ReadonlySet<string>;
  retainsAll: boolean;
  skippedVolatileFilter: boolean;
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
  let skippedVolatileFilter = false;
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
        : join.kind === "semi" || join.kind === "anti" || blockPredicateAliases.has(join.alias);
    if (joinHasStatementScoped(join)) {
      seenStatementScopedJoin = true;
      if (isFiltering) skippedVolatileFilter = true;
      continue;
    }
    // Never clone a volatile/sequence join (or anything past it) into `probes`, which would
    // duplicate side effects like `nextval()`. Otherwise retain filtering user joins (INNER/SEMI/
    // ANTI or a LEFT JOIN referenced by outer WHERE) so eliminated rows do not trigger 21000.
    if (declaredTypesActive() && isFiltering) {
      if (seenStatementScopedJoin) {
        skippedVolatileFilter = true;
      } else {
        lastFilteringJoin = k + 1;
      }
    }
  }
  const lastSource = Math.max(
    ...sourceIndexes,
    lastFullJoin,
    lastFilteringJoin,
    Math.min(minLastSource, sources.length - 1),
  );
  const retained = new Set(sources.slice(0, lastSource + 1).map((source) => source.alias));
  // An unqualified name resolves the same way only if the probe keeps every user FROM source —
  // and only once names are resolved, since before that it might belong to an enclosing query.
  const retainsAll = resolvedNames && lastSource >= userSourceCount - 1;
  return { lastSource, retained, retainsAll, skippedVolatileFilter };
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
        declaredTypesActive() &&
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
      if (!scalarFunctionNames.has(expression.name) || isStatementScopedCall(expression.name)) {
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
    if (declaredTypesActive()) {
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
    }
    const left = substituteColumns(predicate.left, substitutions);
    if (left === undefined) continue;
    const right = substituteColumns(predicate.right, substitutions);
    if (right === undefined) continue;
    mirrored.push({ ...predicate, left, right });
  }
  return mirrored;
}

function substituteColumns(
  expression: Expression,
  substitutions: ReadonlyMap<string, Expression>,
): Expression | undefined {
  if (expression.kind === "column") {
    const replacement = substitutions.get(expression.reference);
    return replacement === undefined ? undefined : clonePlanTree(replacement);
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
  operators: ComparisonOperator[],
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
  return blockHasUnresolvedQuotedDottedRef(block) || blockHasUnresolvedNestedAggSubquery(block);
}

function deferUnresolvedQuotedDotted(block: CompiledQuery, nextAlias: NextAlias): boolean {
  return declaredTypesActive() && !nextAlias.resolvedNames && blockNeedsCatalogDeferral(block);
}

export function blockReferencesOutside(block: CompiledQuery): boolean {
  const refs: string[] = [];
  collectOutsideReferences(block, new Set(), refs);
  return refs.length > 0;
}

interface StructuredOuterRef {
  readonly key: string;
  readonly reference: string;
  readonly source?: { readonly parts: readonly string[]; readonly quoted: readonly boolean[] };
}

function structuredRefKey(expression: Extract<Expression, { kind: "column" }>): string {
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
  return {
    key: structuredRefKey(expression),
    reference: expression.reference,
    ...(src !== undefined ? { source: src } : {}),
  };
}

function knownSourceColumns(source: TableSource): readonly string[] | undefined {
  if (source.noFrom === true) return [];
  if (source.columnAliases !== undefined) return source.columnAliases;
  if (source.derived !== undefined) {
    const derived = source.derived;
    if (
      derived.joins.length === 0 &&
      derived.select.length === 1 &&
      derived.select[0]?.expression.kind === "wildcard"
    ) {
      return knownSourceColumns(derived.base);
    }
    if (derived.select.some((item) => item.expression.kind === "wildcard")) return undefined;
    return derived.select.map((item) => item.alias);
  }
  if (source.union !== undefined) {
    const first = source.union.blocks[0];
    if (first === undefined) return undefined;
    if (
      first.joins.length === 0 &&
      first.select.length === 1 &&
      first.select[0]?.expression.kind === "wildcard"
    ) {
      return knownSourceColumns(first.base);
    }
    if (first.select.some((item) => item.expression.kind === "wildcard")) return undefined;
    return first.select.map((item) => item.alias);
  }
  if (source.windowed !== undefined) {
    const inner = source.windowed.block;
    if (inner.select.some((item) => item.expression.kind === "wildcard")) return undefined;
    return [
      ...inner.select.map((item) => item.alias),
      ...source.windowed.windows.map((w) => w.alias),
    ];
  }
  if (source.recursive !== undefined) return undefined;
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

function blockHasOuterOnlyAggregate(block: CompiledQuery): boolean {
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
        const idSrc = identifierSource(expression);
        if (idSrc !== undefined) {
          if (idSrc.parts.length === 1) {
            if (rowFieldSource(expression) !== undefined) return;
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
function collectExpressionOutsideReferences(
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
function collectOutsideReferences(
  block: CompiledQuery,
  outer: ReadonlySet<string>,
  refs: string[],
  structured?: StructuredOuterRef[],
  getOuterCols?: LocalColsProvider,
): void {
  const ctx = createOutsideRefContext(outer, refs, structured, getOuterCols);
  collectOutsideReferencesWithContext(block, ctx);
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
    const parts = ref.source !== undefined ? ref.source.parts : ref.reference.split(".");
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
  if (
    predicate.operator !== "=" &&
    (!comparisons || !comparisonOperators.has(predicate.operator))
  ) {
    return undefined;
  }
  const operator = predicate.operator as ComparisonOperator;
  const { left, right } = predicate;
  if (left.kind !== "column" || right.kind !== "column") return undefined;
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
    const parts = expr.reference.split(".");
    // An unqualified reference resolves inside the subquery, as it always has.
    if (parts.length !== 2) return "inner";
    const alias = parts[0] ?? "";
    if (innerScope.has(alias)) return "inner";
    if (outerScope.has(alias)) return "outer";
    return undefined;
  };
  const leftSide = sideOf(left);
  const rightSide = sideOf(right);
  if (leftSide === "inner" && rightSide === "outer") return { inner: left, outer: right, operator };
  if (leftSide === "outer" && rightSide === "inner") {
    return { inner: right, outer: left, operator: reverseComparison(operator) };
  }
  return undefined;
}

export function reverseComparison(operator: ComparisonOperator): ComparisonOperator {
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
    groupBy: [clonePlanTree(value)],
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
 * in native mode, evaluate the aggregate per surviving outer probe so runtime errors in WHERE,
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
  if (!declaredTypesActive()) {
    const kept = aggregateRowKept(inner);
    const answered: Expression =
      typeof kept === "boolean" ? { kind: "literal", value: kept } : kept;
    return negated ? { kind: "not", operand: answered } : answered;
  }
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
  deferScopedJoinOn = false,
  deferGroupedSelect = false,
): void {
  const excludedBaseJoins = mutationBaseExcludedJoinCount(block);
  const checkSub = (expression: Expression, inSelect: boolean): void => {
    if (expression.kind === "subquery" || expression.kind === "exists") {
      if (
        declaredTypesActive() &&
        ((deferScopedJoinOn && blockNeedsCatalogDeferral(expression.block)) ||
          (inSelect && deferGroupedSelect))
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

// --- Calendar date truncation (self-contained for range rewrites) -------------------------------

function truncateCalendarDate(unit: string, value: Date): Date {
  const milliseconds = dateMilliseconds(value);
  if (!Number.isFinite(milliseconds)) return new Date(Number.NaN);
  const day = 86_400_000;
  if (unit === "second") return new Date(Math.floor(milliseconds / 1000) * 1000);
  if (unit === "minute") return new Date(Math.floor(milliseconds / 60_000) * 60_000);
  if (unit === "hour") return new Date(Math.floor(milliseconds / 3_600_000) * 3_600_000);
  const days = epochDays(milliseconds);
  if (unit === "day") return new Date(days * day);
  if (unit === "week") {
    const weekday = (((days + 3) % 7) + 7) % 7;
    return new Date((days - weekday) * day);
  }
  const [year, month] = civilFromDays(days);
  if (unit === "month") return new Date(daysFromCivil(year, month, 1) * day);
  if (unit === "quarter") {
    return new Date(daysFromCivil(year, Math.floor(month / 3) * 3, 1) * day);
  }
  return new Date(daysFromCivil(year, 0, 1) * day);
}

// --- Predicate pushdown into derived sources ----------------------------------------------------

function pushPredicatesIntoDerived(block: CompiledQuery): void {
  // A left join's null-extended rows must still meet the outer WHERE, so only the base source
  // and inner-join sources accept pushed predicates.
  const sources = [block.base, ...block.joins.filter((join) => join.kind === "inner")];
  const singleSource = block.joins.length === 0;
  const remaining: Predicate[] = [];
  const pushMemo = declaredTypesActive() ? createConstEvalMemo() : undefined;
  let priorConstantError = false;
  let priorConstantFalse = false;
  for (const predicate of block.predicates) {
    const isConstError =
      pushMemo !== undefined &&
      (hasConstantErrorCandidate(predicate.left, pushMemo) ||
        hasConstantErrorCandidate(predicate.right, pushMemo));
    const isConstFalse = pushMemo !== undefined && isConstantFalsePredicate(predicate, pushMemo);
    const target = pushdownTarget(predicate, sources, singleSource);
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
    if (declaredTypesActive()) {
      target.derived.predicates = sortPredicatesByEvalCost(target.derived.predicates);
    }
    // The derived block was optimized before this predicate arrived; let it travel on to a
    // nested derived source when one exposes the column it names.
    pushPredicatesIntoDerived(target.derived);
  }
  block.predicates = remaining;
}

function pushdownTarget(
  predicate: Predicate,
  sources: readonly TableSource[],
  singleSource: boolean,
): { derived: CompiledQuery; rewritten: Predicate } | undefined {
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
  if (expression.kind === "literal") return expression;
  if (expression.kind === "subquery") {
    return blockNeedsCatalogDeferral(expression.block) || blockReferencesOutside(expression.block)
      ? undefined
      : expression;
  }
  if (expression.kind === "wildcard" || expression.kind === "window") return undefined;
  if (expression.kind === "column") {
    const idSrc = identifierSource(expression);
    const parts = idSrc !== undefined ? idSrc.parts : expression.reference.split(".");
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
    if (derived.groupBy.length > 0) {
      const signature = encodeQueryIdentity(item.expression);
      if (!derived.groupBy.some((group) => encodeQueryIdentity(group) === signature)) {
        return undefined;
      }
    }
    return clonePlanTree(item.expression);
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
    if (!scalarFunctionNames.has(expression.name)) return true;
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

function pruneDerivedProjections(block: CompiledQuery): void {
  const sources = [block.base, ...block.joins];
  const singleSource = sources.length === 1;
  if (block.select.some((item) => item.expression.kind === "wildcard")) return;
  for (const source of sources) {
    const derived = source.derived;
    if (derived === undefined) continue;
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
    const kept = derived.select.filter(
      (item) =>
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
      if (declaredTypesActive() && expression.reference === source.alias) {
        state.provable = false;
        return;
      }
      const field = rowFieldSource(expression);
      if (field?.qualifier === source.alias) {
        const name = source.derived?.select[field.ordinal]?.alias;
        if (name === undefined) state.provable = false;
        else referenced.add(name);
        return;
      }
      const idSrc = identifierSource(expression);
      const parts = idSrc !== undefined ? idSrc.parts : expression.reference.split(".");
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
    visit(join.left);
    visit(join.right);
    if (join.on !== undefined) visit(join.on);
  }
  for (const order of block.orderBy) {
    // An ORDER BY reference may name an output alias of the outer block rather than a source
    // column; treating it as a source reference is conservative (it only keeps more columns),
    // except that unqualified multi-source references stay unprovable.
    visit(order.expression);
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

// --- Plan rendering -----------------------------------------------------------------------------

/** Renders a stable, human-readable plan for snapshot tests and explain(). */
export function renderPlan(plan: CompiledQuery): string {
  const lines: string[] = [];
  renderBlock(plan, 0, lines);
  return lines.join("\n");
}

function renderBlock(block: CompiledQuery, depth: number, lines: string[]): void {
  const pad = "  ".repeat(depth);
  lines.push(
    `${pad}select ${block.select
      .map((item) => `${item.alias}: ${renderExpression(item.expression)}`)
      .join(", ")}`,
  );
  renderSource(block.base, "from", depth, lines);
  for (const join of block.joins) {
    renderSource(
      join,
      `${join.kind} join on ${renderExpression(join.left)} = ${renderExpression(join.right)}`,
      depth,
      lines,
    );
  }
  for (const predicate of block.predicates) {
    lines.push(`${pad}  where ${renderPredicate(predicate)}`);
  }
  if (block.groupBy.length > 0) {
    lines.push(`${pad}  group by ${block.groupBy.map(renderExpression).join(", ")}`);
  }
  for (const predicate of block.having) {
    lines.push(`${pad}  having ${renderPredicate(predicate)}`);
  }
  if (block.orderBy.length > 0) {
    lines.push(
      `${pad}  order by ${block.orderBy
        .map((order) => `${renderExpression(order.expression)} ${order.direction}`)
        .join(", ")}`,
    );
  }
  if (block.limit !== undefined) lines.push(`${pad}  limit ${String(block.limit)}`);
  if (block.offset !== undefined) lines.push(`${pad}  offset ${String(block.offset)}`);
}

function renderSource(source: TableSource, label: string, depth: number, lines: string[]): void {
  const pad = "  ".repeat(depth);
  if (source.union !== undefined) {
    lines.push(`${pad}  ${label} union [${source.alias}]`);
    source.union.blocks.forEach((member, index) => {
      if (index > 0) {
        lines.push(`${pad}    ${source.union?.ops[index - 1] ?? "union"}`);
      }
      renderBlock(member, depth + 2, lines);
    });
    return;
  }
  if (source.windowed !== undefined) {
    lines.push(
      `${pad}  ${label} window [${source.windowed.windows
        .map((window) => `${window.alias}: ${window.name}`)
        .join(", ")}]`,
    );
    renderBlock(source.windowed.block, depth + 2, lines);
    return;
  }
  if (source.recursive !== undefined) {
    lines.push(
      `${pad}  ${label} recursive [${source.alias}] ${source.recursive.all ? "union all" : "union"}`,
    );
    renderBlock(source.recursive.base, depth + 2, lines);
    lines.push(`${pad}    step`);
    renderBlock(source.recursive.step, depth + 2, lines);
    return;
  }
  if (source.derived !== undefined) {
    lines.push(`${pad}  ${label} derived [${source.alias}]`);
    renderBlock(source.derived, depth + 2, lines);
    return;
  }
  lines.push(
    `${pad}  ${label} table ${source.table}${source.alias === source.table ? "" : ` as ${source.alias}`}`,
  );
}

function renderPredicate(predicate: Predicate): string {
  return `${renderExpression(predicate.left)} ${predicate.operator} ${renderExpression(predicate.right)}`;
}

function renderExpression(expression: Expression): string {
  if (expression.kind === "literal") {
    const value = expression.value;
    if (value === null) return "null";
    if (value instanceof Date) return `date ${dateIsoString(value)}`;
    if (typeof value === "string") return `'${value}'`;
    return String(value);
  }
  if (expression.kind === "parameter") return `$${String(expression.index + 1)}`;
  if (expression.kind === "column") return expression.reference;
  if (expression.kind === "wildcard") return "*";
  if (expression.kind === "binary") {
    return `(${renderExpression(expression.left)} ${expression.operator} ${renderExpression(expression.right)})`;
  }
  if (expression.kind === "call") {
    return `${expression.name}(${expression.arguments.map(renderExpression).join(", ")})`;
  }
  if (expression.kind === "list") {
    return `(${expression.items.map(renderExpression).join(", ")})`;
  }
  if (expression.kind === "subquery") return "(subquery)";
  if (expression.kind === "condition") {
    return `(${renderExpression(expression.left)} ${expression.operator} ${renderExpression(expression.right)})`;
  }
  if (expression.kind === "logical") {
    return `(${renderExpression(expression.left)} ${expression.operator} ${renderExpression(expression.right)})`;
  }
  if (expression.kind === "not") return `(not ${renderExpression(expression.operand)})`;
  if (expression.kind === "exists") return "exists (subquery)";
  if (expression.kind === "case") {
    return `case [${String(expression.branches.length)} branches]`;
  }
  if (expression.kind === "fts") {
    const columns =
      expression.columns === "*" ? "*" : expression.columns.map(renderExpression).join(", ");
    const name = expression.op === "match" ? "match" : "bm25";
    return `${name}(${columns}) against '${expression.query}'`;
  }
  return `${expression.name}(...) over (...)`;
}
