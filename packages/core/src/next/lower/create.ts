/**
 * The `Lowerer` (lower/lowerer.ts): one statement text to a `LoweredStatement`.
 */
import type {
  CatalogChange,
  CatalogDependency,
  CatalogView,
  TableDef,
  ViewSourceSchema,
} from "../access/catalog.js";
import type { CreateTableInput } from "../../engine/catalog-mutations.js";
import {
  compileWithVolatileRelations,
  namedPlaceholders,
  parsedNamedPlaceholders,
  type CteCopies,
  withCteCopies,
  withPlanCloneBudget,
  withRewriteCloneBudget,
  type CompiledStatement,
  type TransactionMode,
} from "../../engine/query.js";
import type { OutputColumn, PhysicalPlan, Rel } from "../ir/ir.js";
import type { TableRuleExpressions } from "../ir/rules.js";
import {
  INT32_MAX,
  INT32_MIN,
  INT64_MAX,
  INT64_MIN,
  samePhysicalType,
  type PhysicalType,
} from "../types.js";
import {
  compileWithViews,
  isLateralRewriteModeForced,
  withConstEvaluator,
  withLateralRewriteContext,
  type LateralRewriteTrace,
} from "../../engine/optimizer.js";
import {
  attachConstEval,
  getConstEval,
  withScalarConstEvaluator,
  type ScalarConstEvaluator,
} from "./active-const-eval.js";
import { NUL } from "../../engine/minted-names.js";
import { withUndeterminedCollations } from "./collation.js";
import { createAstConstEvaluator } from "./const-eval.js";
import { ParameterTypes } from "./coerce.js";
import { markEitherJoins } from "./either-joins.js";
import { orderedPages } from "./ordered-page.js";
import { narrowReads } from "./narrow-reads.js";
import { pageFirst } from "./page-first.js";
import { deferWideProjectAboveSort } from "./defer-sort-project.js";
import {
  ctasQueryText,
  descriptorOf,
  lowerDdl,
  relationExists,
  tableInput,
  tryLowerNativeDdl,
} from "./ddl.js";
import { frontEndError, PlanningError, unsupported } from "./errors.js";
import { UnsupportedPlanError } from "../errors.js";
import type { ExpressionState } from "./expressions.js";
import type { RowLocking, CompiledQuery } from "../../plan/model.js";
import { frontEndCatalog, parseAny, parseQuery, parseStatement, prepareQuery } from "./frontend.js";
import {
  captureCatalogDeclarations,
  catalogDeclarations,
} from "../../engine/catalog-ddl-sources.js";
import type { TableSource } from "../../plan/model.js";
import { pushFilters } from "./filter-pushdown.js";
import { keepDroppedErrors } from "./kept-errors.js";
import { dropUnread } from "./unread.js";
import { markKeyEnds } from "./key-ends.js";
import { markNearestRows } from "./nearest-rows.js";
import { placeCtes, SharedCtes } from "./shared-ctes.js";
import { shareRepeatedRows } from "./shared-rows.js";
import { mapInputs } from "./tree.js";
import type { OuterResolver } from "./from.js";
import { expressionObjects } from "./expression-objects.js";
import type {
  LoweredModify,
  LoweredRowLocking,
  LoweredQuery,
  LoweredStatement,
  Lowerer,
  LoweringContext,
  TransactionModes,
  TransactionModeItem,
  WriteShape,
} from "./lowerer.js";
import {
  insertSelectText,
  lowerBatchWrite,
  lowerDelete,
  lowerInsert,
  lowerMerge,
  lowerUpdate,
} from "./modify.js";
import {
  installSubqueries,
  lowerBlock,
  outputColumns,
  PlanBuilder,
  type RelColumn,
} from "./query.js";
import {
  liftedSlotsAreEquivalent,
  parameterize,
  type NotParameterizable,
  type ParameterizedPlan,
  type ParameterizedText,
} from "./parameterize.js";
import { resultColumn } from "./result.js";
import { lowerTableRules } from "./rules.js";
import { classifyStatement } from "./statement.js";
import { ctasDataClause } from "./ctas.js";
import { optimizePlannerRewrites } from "./aggregate-pushdown.js";
import { eliminateCommonSubexpressions } from "./cse.js";
import { integerLiteralValue } from "./literals.js";
import { createTriggerChange, protectTriggerChange } from "./triggers.js";
import { rowOutputName } from "../../engine/json-call-sources.js";

/** PostgreSQL settings SHOW answers with, all fixed. */
const SETTINGS: Readonly<Record<string, string>> = {
  search_path: "public",
  server_version: "16.0",
  server_version_num: "160000",
  timezone: "UTC",
  time_zone: "UTC",
  transaction_isolation: "repeatable read",
  default_transaction_isolation: "repeatable read",
  client_encoding: "UTF8",
  server_encoding: "UTF8",
  standard_conforming_strings: "on",
  integer_datetimes: "on",
  datestyle: "ISO, MDY",
  intervalstyle: "postgres",
  application_name: "",
  is_superuser: "on",
  max_identifier_length: "63",
};

interface Planning {
  readonly builder: PlanBuilder;
  readonly state: ExpressionState;
  readonly placeholders: number;
}

function resolveNamedPlaceholders(
  placeholders: number,
  text?: string,
  parsed?: object,
): ReadonlySet<number> | null {
  if (placeholders === 0) return null;
  if (parsed !== undefined) {
    const cached = parsedNamedPlaceholders(parsed);
    if (cached !== undefined) return cached;
  }
  if (!text?.includes("$")) return null;
  return namedPlaceholders(text);
}

/** `text`: the statement's, whose `$n` decide which placeholders it names (42P18). */
function planning(
  placeholders: number,
  context: LoweringContext,
  text?: string,
  parameters = new ParameterTypes(
    placeholders,
    context.parameterTypes ?? [],
    resolveNamedPlaceholders(placeholders, text),
  ),
): Planning {
  let builder: PlanBuilder | null = null;
  const state: ExpressionState = {
    parameters,
    catalog: context.catalog,
    clock: () => {
      if (builder === null) throw new PlanningError("clock before planning", "XX000");
      return builder.clock();
    },
    volatile: false,
    sequences: false,
  };
  builder = new PlanBuilder(
    context.catalog,
    state,
    context.statistics,
    context.costs,
    context.capBytes,
  );
  builder.ctes = new SharedCtes(builder, lowerBlock);
  installSubqueries(builder);
  return { builder, state, placeholders };
}

/**
 * Structural invariant for every finished `PhysicalPlan`: every `cteScan` across `root`,
 * `initPlans`, `pageAttempts`, and `ctePlans` must reference a placed slot (`>= 0`) present in
 * `ctePlans`. Prevents any alternative or fallback plan (such as page-first
 * attempts) from skipping `placeCtes` or leaving a dangling scan reference.
 */
function assertPlacedSubplans(plan: {
  readonly root: Rel;
  readonly initPlans: PhysicalPlan["initPlans"];
  readonly pageAttempts?: PhysicalPlan["pageAttempts"];
  readonly ctePlans?: PhysicalPlan["ctePlans"];
}): void {
  const validCtes = new Set((plan.ctePlans ?? []).map((entry) => entry.slot));
  const verify = (rel: Rel): Rel => {
    if (rel.op === "cteScan" && (rel.slot < 0 || !validCtes.has(rel.slot))) {
      throw new Error(`Unplaced CTE scan slot ${String(rel.slot)} in physical plan`);
    }
    mapInputs(rel, verify);
    return rel;
  };
  verify(plan.root);
  for (const entry of plan.initPlans) verify(entry.plan);
  for (const entry of plan.pageAttempts ?? []) verify(entry.plan);
  for (const entry of plan.ctePlans ?? []) verify(entry.plan);
}

function physicalPlan(
  root: Rel,
  columns: readonly OutputColumn[],
  plan: Planning,
  catalog: CatalogView,
): PhysicalPlan {
  const { ctes } = plan.builder;
  // A CTE that is computed on its own makes the statement as volatile as it is.
  plan.state.volatile ||= ctes?.volatile === true;
  plan.state.sequences ||= ctes?.sequences === true;
  const initSlots = new Set(plan.builder.initPlans.map((entry) => entry.slot));
  const nextId = () => plan.builder.id();
  // Slots a join fills while the statement runs; like an init plan's, no expression may read one
  // before its producer ran.
  const lazySlots = new Set(initSlots);
  const repeatable =
    !plan.state.volatile && !plan.state.sequences && plan.builder.rowLocking === undefined;
  const paged = root.op !== "modify" && !plan.state.volatile && !plan.state.sequences;
  const simplified = (rel: Rel): Rel =>
    optimizePlannerRewrites(
      keepDroppedErrors(
        dropUnread(
          pushFilters(rel, { catalog, builder: plan.builder, initSlots }),
          new Set([...plan.builder.whole, ...plan.builder.selected]),
        ),
        nextId,
        initSlots,
        plan.builder.whole,
      ),
      catalog,
      nextId,
      initSlots,
    );
  const placed = (rel: Rel, main: boolean): Rel => {
    let query = rel;
    if (repeatable) {
      query = markKeyEnds(orderedPages(query, plan.builder), plan.builder);
      const blocked =
        plan.builder.clockSlot === null
          ? main
            ? lazySlots
            : initSlots
          : new Set([...(main ? lazySlots : initSlots), plan.builder.clockSlot]);
      query = deferWideProjectAboveSort(query, nextId, blocked);
    }
    query = eliminateCommonSubexpressions(query, nextId, main ? lazySlots : initSlots);
    return narrowReads(markEitherJoins(markNearestRows(query, plan.builder), initSlots));
  };
  const cteQueries: ReadonlyMap<number, Rel> = new Map(
    [...(ctes?.plans() ?? [])].map(([slot, rel]) => [slot, simplified(rel)]),
  );
  const { root: pages, attempts } = paged
    ? pageFirst(
        simplified(root),
        plan.builder,
        initSlots,
        lazySlots,
        new Map([...cteQueries].filter(([slot]) => ctes?.joinSlots().includes(slot) === true)),
      )
    : { root: simplified(root), attempts: [] };
  const optimizedRoot = placed(pages, true);
  const attempted = attempts.map((attempt) => ({ ...attempt, plan: placed(attempt.plan, true) }));
  const optimizedInitPlans = plan.builder.initPlans.map((entry) => ({
    slot: entry.slot,
    plan: placed(simplified(entry.plan), false),
  }));
  const withCtes = placeCtes(
    optimizedRoot,
    optimizedInitPlans,
    new Map([...cteQueries].map(([slot, query]) => [slot, placed(query, false)])),
    () => plan.builder.slot({ kind: "bool" }),
    attempted,
  );
  // Slots with one value for the whole statement: placeholders, the clock, init plans and CTEs.
  const constantSlots = new Set(initSlots);
  for (const { slot } of withCtes.ctePlans ?? []) constantSlots.add(slot);
  for (let slot = 0; slot < plan.placeholders; slot++) constantSlots.add(slot);
  if (plan.builder.clockSlot !== null) constantSlots.add(plan.builder.clockSlot);
  const result: PhysicalPlan = {
    ...shareRepeatedRows(withCtes, plan.placeholders, constantSlots, plan.builder),
    ...(plan.builder.ftsQueries.length ? { ftsQueries: [...plan.builder.ftsQueries] } : {}),
    ...(plan.builder.ftsParameters.size
      ? {
          ftsParameters: [...plan.builder.ftsParameters].map(([source, slot]) => ({
            source,
            slot,
          })),
        }
      : {}),
    columns,
    parameters: [...plan.state.parameters.settled(), ...plan.builder.slots],
    placeholderCount: plan.placeholders,
    clockSlot: plan.builder.clockSlot,
    catalogVersion: catalog.version,
    volatile: plan.state.volatile,
    hasRowLocking: plan.builder.rowLocking !== undefined,
  };
  if (result.ctePlans !== undefined || cteQueries.size > 0) assertPlacedSubplans(result);
  return result;
}

const ROW_LOCK_INTENT: Readonly<Record<RowLocking, LoweredRowLocking>> = {
  "KEY SHARE": "keyShare",
  SHARE: "share",
  "NO KEY UPDATE": "noKeyUpdate",
  UPDATE: "update",
};
function rowLockIntent(lock: RowLocking | undefined): LoweredRowLocking {
  return lock === undefined ? "none" : ROW_LOCK_INTENT[lock];
}

function planned(plan: Planning, root: Rel, columns: readonly RelColumn[], catalog: CatalogView) {
  if (columns.some((column) => column.record)) throw unsupported("function", "bare record output");
  return {
    rowLocking: rowLockIntent(plan.builder.rowLocking),
    plan: physicalPlan(root, outputColumns(columns), plan, catalog),
    columns: columns.map((column) =>
      resultColumn({ ...column, name: column.label ?? column.name }, column.big),
    ),
    reads: [...plan.builder.reads].sort((a, b) => a - b),
    // Empty when no shape decision read statistics: such a plan never needs re-lowering for them.
    basis: plan.builder.statisticsDependent
      ? [...plan.builder.rowCounts].map(([tableId, rowCount]) => ({ tableId, rowCount }))
      : [],
    parameters: plan.state.parameters.settled(),
  };
}

function placeholderCount(statement: { readonly parameterCount?: number }): number {
  return statement.parameterCount ?? 0;
}

/** Bind retained CTE declarations without adding their relations to the execution plan. */
function bindCatalogDeclarations(
  plan: Planning,
  context: LoweringContext,
  onBound?: (
    query: CompiledQuery,
    block: ReturnType<typeof lowerBlock>,
    builder: PlanBuilder,
  ) => void,
): void {
  const visited = new Map<readonly object[], Set<OuterResolver | undefined>>();
  const bind = (query: CompiledQuery, outer?: OuterResolver): void => {
    const sources = catalogDeclarations(query);
    if (sources === undefined || sources.length === 0) return;
    let contexts = visited.get(sources);
    if (contexts === undefined) visited.set(sources, (contexts = new Set()));
    if (contexts.has(outer)) return;
    contexts.add(outer);
    for (const source of sources) {
      const probe = parseQuery("SELECT * FROM __catalog_cte");
      probe.base = source as TableSource;
      const child = planning(plan.placeholders, context, undefined, plan.state.parameters);
      child.builder.catalogDeclarations = bind;
      child.builder.ctes = plan.builder.ctes;
      const block = lowerBlock(
        prepareQuery(probe, context.catalog, { nested: true, ctes: plan.builder.ctes }),
        child.builder,
        outer,
      );
      onBound?.(probe, block, child.builder);
    }
  };
  plan.builder.catalogDeclarations = bind;
}

function lowerSelect(text: string, parsed: CompiledQuery, context: LoweringContext): LoweredQuery {
  const placeholders = placeholderCount(parsed);
  const plan = planning(
    placeholders,
    context,
    text,
    new ParameterTypes(
      placeholders,
      context.parameterTypes ?? [],
      resolveNamedPlaceholders(placeholders, text, parsed),
    ),
  );
  if (catalogDeclarations(parsed) !== undefined) bindCatalogDeclarations(plan, context);
  const block = lowerBlock(
    prepareQuery(parsed, context.catalog, { ctes: plan.builder.ctes }),
    plan.builder,
  );
  return {
    kind: "query",
    text,
    catalogVersion: context.catalog.version,
    command: "SELECT",
    controlsTransaction: false,
    ...planned(plan, block.rel, block.columns, context.catalog),
    pointRead: block.pointRead === true && !plan.state.volatile && !plan.state.sequences,
  };
}

function lowerModify(
  text: string,
  statement: Extract<CompiledStatement, { kind: "insert" | "update" | "delete" | "merge" }>,
  context: LoweringContext,
): LoweredModify {
  const placeholders = placeholderCount(statement);
  const plan = planning(
    placeholders,
    context,
    text,
    new ParameterTypes(
      placeholders,
      context.parameterTypes ?? [],
      resolveNamedPlaceholders(placeholders, text, statement),
    ),
  );
  if (catalogDeclarations(statement) !== undefined) bindCatalogDeclarations(plan, context);
  const write =
    statement.kind === "insert"
      ? lowerInsert(statement, plan.builder)
      : statement.kind === "update"
        ? lowerUpdate(statement, plan.builder)
        : statement.kind === "merge"
          ? lowerMerge(statement, plan.builder)
          : lowerDelete(statement, plan.builder);
  return {
    kind: "modify",
    text,
    catalogVersion: context.catalog.version,
    command: classifyStatement(statement).command,
    controlsTransaction: false,
    ...planned(plan, write.rel, write.columns, context.catalog),
    writes: [write.tableId],
  };
}

/** Preserve every instruction; order-sensitive validation precedes the final-mode summary. */
function transactionModeItems(modes: readonly TransactionMode[]): TransactionModeItem[] {
  return modes.map((mode) =>
    mode.kind === "access"
      ? { kind: "access", value: mode.readOnly ? "readOnly" : "readWrite" }
      : mode.kind === "isolation"
        ? { kind: "isolation", value: mode.level }
        : { kind: "deferrable", value: mode.deferrable },
  );
}

/** Final values after ordered validation: the last item of each kind wins. */
function transactionModes(modes: readonly TransactionMode[]): TransactionModes {
  let readOnly: boolean | null = null;
  let isolation: TransactionModes["isolation"] = null;
  let deferrable: boolean | null = null;
  for (const mode of modes) {
    if (mode.kind === "access") readOnly = mode.readOnly;
    else if (mode.kind === "isolation") isolation = mode.level;
    else deferrable = mode.deferrable;
  }
  return { readOnly, isolation, deferrable };
}

const TRANSACTION_ACTIONS = {
  begin: "begin",
  commit: "commit",
  rollback: "rollback",
  savepoint: "savepoint",
  "rollback-to": "rollbackTo",
  release: "release",
} as const;

const VOLATILE_CALL = /\b(?:random|gen_random_uuid|nextval|currval)\b/iu;
const volatileViewNames = new WeakMap<CatalogView, ReadonlySet<string>>();

/** The views whose queries call a volatile function, themselves or in a view they read. */
function volatileViews(catalog: CatalogView): ReadonlySet<string> {
  let names = volatileViewNames.get(catalog);
  if (names === undefined) {
    const found = catalog.views.filter((view) => VOLATILE_CALL.test(view.bodySql));
    const ids = new Set(found.map((view) => view.id));
    if (found.length > 0) {
      const readers = new Map<number, Array<(typeof found)[number]>>();
      for (const view of catalog.views)
        for (const { kind, objectId } of view.dependencies ?? []) {
          if (kind !== "view") continue;
          const list = readers.get(objectId);
          if (list === undefined) readers.set(objectId, [view]);
          else list.push(view);
        }
      for (const { id } of found)
        for (const view of readers.get(id) ?? []) {
          if (ids.has(view.id)) continue;
          ids.add(view.id);
          found.push(view);
        }
    }
    names = new Set(found.map((view) => view.name));
    volatileViewNames.set(catalog, names);
  }
  return names;
}

/** `Lowerer.lower` before its errors are translated (lower/errors.ts `frontEndError`). */
function lowerStatement(text: string, context: LoweringContext): LoweredStatement {
  const { views } = frontEndCatalog(context.catalog);
  return compileWithVolatileRelations(volatileViews(context.catalog), () =>
    compileWithViews(
      (name) => views.has(name) || views.has(name.toLowerCase()),
      () => withUndeterminedCollations(() => lowerStatementText(text, context)),
    ),
  );
}

function lowerStatementText(text: string, context: LoweringContext): LoweredStatement {
  // CREATE TABLE … AS … WITH [NO] DATA: the front end does not parse the clause (and keeps
  // refusing it); lowering strips it and decides whether the follow-up INSERT runs.
  const ctasData = ctasDataClause(text);
  const source = ctasData === null ? text : text.slice(0, ctasData.index);
  const noData = ctasData?.noData ?? false;
  const nativeDdl = ctasData === null ? tryLowerNativeDdl(source, context.catalog) : null;
  if (nativeDdl !== null) {
    protectTriggerChange(nativeDdl.change, context.catalog);
    return {
      rowLocking: "none" as const,
      text,
      catalogVersion: context.catalog.version,
      command: nativeDdl.command,
      controlsTransaction: false,
      kind: "ddl",
      parameters: [],
      change: nativeDdl.change,
      followUp: null,
    };
  }
  const parsed = /^\s*WITH\b/iu.test(source)
    ? { statement: parseStatement(source) }
    : parseAny(source);
  // The clause scan does not read the header: only the parsed statement kind tells CTAS from an AS
  // inside a name or a default.
  if (ctasData !== null && ("query" in parsed || parsed.statement.kind !== "create-table-as"))
    throw new PlanningError("WITH [NO] DATA requires CREATE TABLE AS", "42601");
  if ("query" in parsed) return lowerSelect(text, parsed.query, context);
  const statement = parsed.statement;
  const statementClass = classifyStatement(statement);
  const base = {
    rowLocking: "none" as const,
    text,
    catalogVersion: context.catalog.version,
    command: statementClass.command,
    controlsTransaction: statementClass.controlsTransaction,
  };
  switch (statement.kind) {
    case "select":
      return lowerSelect(text, parseQuery(statement.sql), context);
    case "insert":
    case "update":
    case "delete":
      return lowerModify(text, statement, context);
    case "merge":
      return lowerModify(text, statement, context);
    case "create-trigger": {
      const change = createTriggerChange(statement, context, (sql, types) => {
        const parsed = parseAny(sql);
        if (
          !("statement" in parsed) ||
          (parsed.statement.kind !== "insert" &&
            parsed.statement.kind !== "update" &&
            parsed.statement.kind !== "delete")
        )
          throw unsupported("trigger", "a non-DML trigger body");
        return lowerModify(sql, parsed.statement, { ...context, parameterTypes: types });
      });
      return { ...base, kind: "ddl", parameters: [], change, followUp: null };
    }
    case "transaction": {
      const modes = transactionModes(statement.modes ?? []);
      return {
        ...base,
        kind: "transactionControl",
        parameters: [],
        action: TRANSACTION_ACTIONS[statement.action],
        savepoint: statement.name ?? null,
        modes,
        modeItems: transactionModeItems(statement.modes ?? []),
        readOnly: statement.action === "begin" && modes.readOnly === true,
      };
    }
    case "set": {
      // SET TRANSACTION changes the transaction: a typed instruction, never a no-op utility.
      if (statement.transactionModes !== undefined) {
        const modes = transactionModes(statement.transactionModes);
        return {
          ...base,
          controlsTransaction: true,
          kind: "transactionControl",
          parameters: [],
          action: "setTransaction",
          savepoint: null,
          modes,
          modeItems: transactionModeItems(statement.transactionModes),
          readOnly: modes.readOnly === true,
        };
      }
      return { ...base, kind: "utility", parameters: [], show: null };
    }
    case "show": {
      const name = statement.name.toLowerCase();
      const value = SETTINGS[name];
      if (value === undefined)
        throw new PlanningError(
          `unrecognized configuration parameter "${statement.name}"`,
          "42704",
        );
      return {
        ...base,
        kind: "utility",
        parameters: [],
        show: {
          column: resultColumn({ name, type: { kind: "text" }, nullable: false }, false),
          value,
        },
      };
    }
    case "create-view": {
      const before = context.catalog.views.find((view) => view.name === statement.view);
      if (before !== undefined && statement.orReplace !== true)
        throw new PlanningError(`relation "${statement.view}" already exists`, "42P07");
      if (context.catalog.tableByName(statement.view) !== undefined)
        throw new PlanningError(`relation "${statement.view}" already exists`, "42P07");
      const parsed = captureCatalogDeclarations(() => parseQuery(statement.sql));
      const dependencies: CatalogDependency[] = [];
      const seen = new Set<object>();
      const visit = (value: unknown): void => {
        if (typeof value !== "object" || value === null || seen.has(value)) return;
        seen.add(value);
        const entry = value as Record<string, unknown>;
        if (
          typeof entry.table === "string" &&
          typeof entry.alias === "string" &&
          !entry.derived &&
          !entry.recursive &&
          !entry.windowed &&
          !entry.workTable &&
          !entry.noFrom &&
          !entry.union
        ) {
          const view = context.catalog.views.find((view) => view.name === entry.table);
          if (
            view !== undefined &&
            !dependencies.some((dep) => dep.kind === "view" && dep.objectId === view.id)
          )
            dependencies.push({ kind: "view", objectId: view.id, columnIds: [] });
        }
        for (const nested of Object.values(entry)) visit(nested);
      };
      visit(parsed);
      const placeholders = placeholderCount(parsed);
      const plan = planning(
        placeholders,
        context,
        text,
        new ParameterTypes(
          placeholders,
          context.parameterTypes ?? [],
          resolveNamedPlaceholders(placeholders, text, parsed),
        ),
      );
      if (plan.placeholders > 0)
        throw new PlanningError("there is no parameter in a view definition", "42P02");
      const metadataPlans: Array<{
        block: ReturnType<typeof lowerBlock>;
        builder: PlanBuilder;
        parsed: CompiledQuery;
      }> = [];
      bindCatalogDeclarations(plan, context, (probe, block, builder) => {
        visit(probe);
        metadataPlans.push({ block, builder, parsed: probe });
      });
      const block = lowerBlock(
        prepareQuery(parsed, context.catalog, { ctes: plan.builder.ctes }),
        plan.builder,
      );
      const addDependency = (kind: "sequence" | "type", objectId: number) => {
        if (!dependencies.some((dep) => dep.kind === kind && dep.objectId === objectId))
          dependencies.push({ kind, objectId, columnIds: [] });
      };
      for (const source of [parsed, ...metadataPlans.map((item) => item.parsed)]) {
        const sourceObjects = expressionObjects(source, context.catalog);
        for (const id of sourceObjects.typeIds) addDependency("type", id);
        for (const id of sourceObjects.sequenceIds) addDependency("sequence", id);
      }
      const semanticSeen = new Set<object>();
      const semantic = (value: unknown): void => {
        if (typeof value !== "object" || value === null || semanticSeen.has(value)) return;
        semanticSeen.add(value);
        const entry = value as Record<string, unknown>;
        if (entry.kind === "enum" && typeof entry.name === "string") {
          const named = context.catalog.typeByName(entry.name);
          if (named) addDependency("type", named.id);
        }
        if (
          entry.op === "call" &&
          ["nextval", "currval", "setval"].includes(String(entry.fn)) &&
          Array.isArray(entry.args)
        ) {
          const first = entry.args[0] as import("../ir/ir.js").ScalarExpr | undefined,
            id = first && integerLiteralValue(first);
          if (id !== null && id !== undefined) addDependency("sequence", Number(id));
        }
        for (const child of Object.values(entry)) semantic(child);
      };
      for (const item of [{ block, builder: plan.builder }, ...metadataPlans]) {
        semantic(item.block.rel);
        semantic(item.block.columns);
        for (const query of item.builder.ctes?.plans().values() ?? []) semantic(query);
        for (const id of item.builder.reads) {
          let dep = dependencies.find((dep) => dep.kind === "table" && dep.objectId === id);
          if (!dep) {
            dep = { kind: "table", objectId: id, columnIds: [] };
            dependencies.push(dep);
          }
          const columns = new Set([
            ...dep.columnIds,
            ...(item.builder.columnDependencies.get(id) ?? []),
          ]);
          dependencies[dependencies.indexOf(dep)] = {
            ...dep,
            columnIds: [...columns].sort((a, b) => a - b),
          };
        }
      }
      if (before) {
        const pending = dependencies
            .filter((dep) => dep.kind === "view")
            .map((dep) => dep.objectId),
          visited = new Set<number>();
        while (pending.length) {
          const id = pending.pop();
          if (id === undefined || visited.has(id)) continue;
          if (id === before.id)
            throw new PlanningError(
              `infinite recursion detected in rules for relation "${before.name}"`,
              "42P17",
            );
          visited.add(id);
          for (const dep of context.catalog.views.find((view) => view.id === id)?.dependencies ??
            [])
            if (dep.kind === "view") pending.push(dep.objectId);
        }
      }
      const outputs = block.columns.map((column) => ({
        // The label, as PostgreSQL names a view's columns: never a repeated name's numbered alias.
        name: column.label ?? column.name,
        type: column.type,
        declared: descriptorOf(column.type),
        nullable: column.nullable,
      }));
      if (
        !parsed.select.some((item) => item.expression.kind === "wildcard") &&
        parsed.select.length === outputs.length
      )
        outputs.forEach((output, i) => {
          const item = parsed.select[i];
          if (item) output.name = rowOutputName(item) ?? item.alias;
        });
      if (new Set(outputs.map((column) => column.name)).size !== outputs.length)
        throw new PlanningError("column specified more than once in view", "42701");
      if (
        before?.outputs &&
        (outputs.length < before.outputs.length ||
          before.outputs.some(
            (column, i) =>
              column.name !== outputs.at(i)?.name ||
              !samePhysicalType(column.type, outputs.at(i)?.type ?? column.type),
          ))
      )
        throw new PlanningError("cannot change name or type of view column", "42P16");
      const sourceSchemas: ViewSourceSchema[] = dependencies.flatMap((dep): ViewSourceSchema[] => {
        if (dep.kind === "table") {
          const source = context.catalog.table(dep.objectId);
          if (!source) throw new PlanningError("Missing view table", "42P01");
          return [
            {
              kind: "table",
              objectId: source.id,
              columnIds: source.columns.map((c) => c.id),
              outputCount: 0,
            },
          ];
        }
        if (dep.kind === "view") {
          const source = context.catalog.views.find((v) => v.id === dep.objectId);
          if (!source?.outputs)
            throw new PlanningError("Cannot bind a view without an output descriptor", "0A000");
          return [
            {
              kind: "view",
              objectId: source.id,
              columnIds: [],
              outputCount: source.outputs.length,
            },
          ];
        }
        return [];
      });
      const view = {
        name: statement.view,
        bodySql: statement.sql,
        outputs,
        dependencies,
        sourceSchemas,
      };
      return {
        ...base,
        kind: "ddl",
        parameters: [],
        change:
          before === undefined
            ? { kind: "createView", view }
            : {
                kind: "replaceView",
                view: {
                  ...view,
                  id: before.id,
                  ...(before.managed === undefined ? {} : { managed: before.managed }),
                },
              },
        followUp: null,
      };
    }
    case "create-table-as": {
      // PostgreSQL analyzes the SELECT even if the target relation already exists.
      const placeholders = placeholderCount(statement.query);
      const plan = planning(
        placeholders,
        context,
        text,
        new ParameterTypes(
          placeholders,
          context.parameterTypes ?? [],
          resolveNamedPlaceholders(placeholders, text, statement),
        ),
      );
      if (catalogDeclarations(statement.query) !== undefined)
        bindCatalogDeclarations(plan, context);
      const block = lowerBlock(
        prepareQuery(statement.query, context.catalog, { nested: true, ctes: plan.builder.ctes }),
        plan.builder,
      );
      if (relationExists(context.catalog, statement.table)) {
        if (statement.ifNotExists === true)
          return { ...base, kind: "ddl", parameters: [], change: null, followUp: null };
        throw new PlanningError(`relation "${statement.table}" already exists`, "42P07");
      }
      const columns = block.columns.map((column) => ({
        name: column.label ?? column.name,
        type: column.type,
        declared: descriptorOf(column.type),
        nullable: true,
        defaultSql: null,
        generatedSql: null,
        identitySequence: null,
        missing: null,
      }));
      if (new Set(columns.map((column) => column.name)).size !== columns.length)
        throw new PlanningError(
          `column specified more than once in table "${statement.table}"`,
          "42701",
        );
      const change: CatalogChange = {
        kind: "createTable",
        table: {
          name: statement.table,
          columns,
          primaryKey: null,
          unique: [],
          foreignKeys: [],
          checks: [],
        },
      };
      return {
        ...base,
        kind: "ddl",
        parameters: [],
        change,
        rowLocking: noData ? "none" : rowLockIntent(plan.builder.rowLocking),
        followUp: noData
          ? null
          : insertSelectText(
              statement.table,
              columns.map((column) => column.name),
              ctasQueryText(source),
            ),
      };
    }
    default: {
      const result = lowerDdl(statement, context.catalog);
      protectTriggerChange(result.change, context.catalog);
      return {
        ...base,
        kind: "ddl",
        parameters: [],
        change: result.change,
        followUp: result.followUp,
        ...(result.added === undefined ? {} : { added: result.added }),
      };
    }
  }
}

export interface CreateLowererOptions {
  readonly evalConst?: ScalarConstEvaluator;
}

const lateralRewriteFallbacks = {
  prefixSharing: 0,
  equalityDecorrelation: 0,
};

/** Counts how often the lowerer fell back after an optional LATERAL rewrite failed. */
export function lateralRewriteFallbackCounts(): {
  readonly prefixSharing: number;
  readonly equalityDecorrelation: number;
} {
  return { ...lateralRewriteFallbacks };
}

/** Resets the optional-rewrite fallback counters (for test suites). */
export function resetLateralRewriteFallbackCounts(): void {
  lateralRewriteFallbacks.prefixSharing = 0;
  lateralRewriteFallbacks.equalityDecorrelation = 0;
}

/**
 * AST nodes the rewrites of correlated subqueries may copy for one statement, before it is refused
 * (54001): this many, or 16 for each character of a longer text. The copies take about 0.2 s then.
 * Twenty subqueries that each read two of 100 joined tables copy 25,000.
 */
const MAX_STATEMENT_CLONE_NODES = 100_000;
/**
 * The same beside copies of CTEs, or 4 for each character, before the CTEs are computed once
 * (`lowerWithinLimits`). Statements of 1,000 characters that copied 30,000 ran for 1 to 5 s over
 * tables of 5 rows, for the thousands of operators alone, and for 0.1 s with the CTEs computed once.
 */
const MAX_CTE_REWRITE_NODES = 12_000;
const MAX_FALLBACK_CLONE_NODES = 60_000;

function mentionsRewriteArtifact(message: string): boolean {
  return (
    message.includes(NUL) || message.includes("(correlation alias ") || message.includes("__lp_")
  );
}

/**
 * Whether `error` can plausibly be caused by an optional LATERAL rewrite rather than an intrinsic
 * defect of the SQL statement itself (syntax, unknown/ambiguous user identifier, type/function
 * mismatch, complexity cap, or data error). Statement-intrinsic errors must fail fast without
 * re-running an exponential unshared plan.
 */
function isRewriteFallbackError(error: unknown): boolean {
  if (error instanceof UnsupportedPlanError) return true;
  const translated = frontEndError(error);
  if (translated instanceof UnsupportedPlanError) return true;
  if (!(translated instanceof PlanningError)) return false;
  const state = translated.sqlState;
  if (state === "0A000") return true;
  if (state === "42703" || state === "42P01" || state === "42702") {
    return mentionsRewriteArtifact(translated.message);
  }
  return false;
}

/**
 * Lowers `text`. Each rewrite of a correlated subquery copies again what the CTEs around it hold.
 * Where that is much, the CTEs are computed once instead: a tenth of the operators, or less, give
 * the same rows. The copies stay where that is no plan, as for a CTE that reads an outer row.
 */
function lowerWithinLimits(text: string, context: LoweringContext): LoweredStatement {
  const copies: CteCopies = { rewrites: Math.max(MAX_CTE_REWRITE_NODES, text.length * 4) };
  try {
    return withCteCopies(copies, () => lowerStatementWithFallback(text, context));
  } catch (error) {
    if (copies.made !== true || !isTooLarge(error, copies)) throw error;
  }
  try {
    return withCteCopies({ none: true }, () => lowerStatementWithFallback(text, context));
  } catch {
    const whole: CteCopies = {};
    try {
      return withCteCopies(whole, () => lowerStatementWithFallback(text, context));
    } catch (error) {
      if (whole.large === undefined || !isTooLarge(error, whole)) throw error;
      const name = `"${whole.large.replaceAll('"', '""')}"`;
      throw new PlanningError(
        `SQL plan exceeds maximum AST size: CTE ${name} is read too many times`,
        "54001",
      );
    }
  }
}

/** Where the columns of a large CTE are not clear, a rewrite that needs them is refused instead. */
const isTooLarge = (error: unknown, copies: CteCopies): boolean => {
  const refusal = frontEndError(error);
  const state = refusal instanceof PlanningError ? refusal.sqlState : undefined;
  return state === "54001" || (state === "0A000" && copies.unclear === true);
};

/**
 * Lowers `text` once with optional LATERAL prefix-sharing and equality-decorrelation rewrites
 * enabled. If a rewrite fired and raises a rewrite-attributable `0A000` or internal-alias error,
 * retries without that rewrite under a tight clone-node budget so an optimization never breaks a
 * valid query and never blocks on an exponential retry.
 */
function lowerStatementWithFallback(text: string, context: LoweringContext): LoweredStatement {
  const rewriteBudget = Math.max(MAX_STATEMENT_CLONE_NODES, text.length * 16);
  const fallbackBudget = Math.max(MAX_FALLBACK_CLONE_NODES, text.length * 4);
  if (isLateralRewriteModeForced()) {
    return withRewriteCloneBudget(rewriteBudget, () => lowerStatement(text, context));
  }
  const trace: LateralRewriteTrace = { sharedPrefix: false, equalityDecorrelated: false };
  try {
    return withRewriteCloneBudget(rewriteBudget, () =>
      withLateralRewriteContext({ sharePrefix: true, forceLateralProbes: false }, trace, () =>
        lowerStatement(text, context),
      ),
    );
  } catch (error) {
    if (!isRewriteFallbackError(error) || (!trace.sharedPrefix && !trace.equalityDecorrelated)) {
      throw error;
    }
    let lastError: unknown = error;
    let tryProbeFallback = trace.equalityDecorrelated;
    if (trace.sharedPrefix) {
      const retryTrace: LateralRewriteTrace = { sharedPrefix: false, equalityDecorrelated: false };
      try {
        const result = withPlanCloneBudget(fallbackBudget, () =>
          withLateralRewriteContext(
            { sharePrefix: false, forceLateralProbes: false },
            retryTrace,
            () => lowerStatement(text, context),
          ),
        );
        lateralRewriteFallbacks.prefixSharing += 1;
        return result;
      } catch (retryError) {
        lastError = retryError;
        tryProbeFallback ||= retryTrace.equalityDecorrelated;
        if (!tryProbeFallback || !isRewriteFallbackError(retryError)) {
          throw retryError;
        }
      }
    }
    if (tryProbeFallback) {
      const result = withPlanCloneBudget(fallbackBudget, () =>
        withLateralRewriteContext({ sharePrefix: false, forceLateralProbes: true }, null, () =>
          lowerStatement(text, context),
        ),
      );
      lateralRewriteFallbacks.equalityDecorrelation += 1;
      return result;
    }
    throw lastError;
  }
}

export function createLowerer(options?: CreateLowererOptions): Lowerer {
  const lowerer: Lowerer = {
    lower(text: string, context: LoweringContext): LoweredStatement {
      // Every failure leaves as a PlanningError with a SQLSTATE (or UnsupportedPlanError).
      const evalScalar = options?.evalConst ?? getConstEval(lowerer);
      const astEval =
        evalScalar === undefined ? undefined : createAstConstEvaluator(evalScalar, context.catalog);
      try {
        return withScalarConstEvaluator(evalScalar, () =>
          withConstEvaluator(astEval, () => lowerWithinLimits(text, context)),
        );
      } catch (error) {
        throw frontEndError(error);
      }
    },

    lowerWrite(shape: WriteShape, context: LoweringContext): LoweredModify {
      const plan = planning(0, context);
      const write = lowerBatchWrite(shape, plan.builder);
      return {
        kind: "modify",
        text: "",
        catalogVersion: context.catalog.version,
        command: shape.op === "delete" ? "DELETE" : shape.op === "update" ? "UPDATE" : "INSERT",
        controlsTransaction: false,
        ...planned(plan, write.rel, write.columns, context.catalog),
        writes: [write.tableId],
      };
    },

    lowerTableRules(table: TableDef, catalog: CatalogView): TableRuleExpressions {
      return lowerTableRules(table, catalog);
    },

    lowerSchemaTable(input: CreateTableInput, catalog: CatalogView): CatalogChange {
      return { kind: "createTable", table: tableInput(input, catalog, "schema") };
    },

    parameterize,

    lowerParameterized(
      parameterized: ParameterizedText,
      context: LoweringContext,
    ): ParameterizedPlan | NotParameterizable {
      const evalScalar = options?.evalConst ?? getConstEval(lowerer);
      const astEval =
        evalScalar === undefined ? undefined : createAstConstEvaluator(evalScalar, context.catalog);
      return withScalarConstEvaluator(evalScalar, () =>
        withConstEvaluator(astEval, () => {
          const refused: NotParameterizable = {
            kind: "notParameterizable",
            key: parameterized.key,
          };
          // Classify standard lifted literals (signed integers and plain single-quoted strings)
          // directly using the exact same magnitude rules as `signedNumberLiteral` / `numberLiteral`,
          // avoiding K redundant SQL parses + lowers per cold cache miss. Fall back to full lowering
          // only for any unusual synthetic spelling.
          for (const [index, literal] of parameterized.literals.entries()) {
            let type = classifyLiftedLiteralType(literal);
            if (type === undefined) {
              let alone: LoweredStatement;
              try {
                alone = lowerStatement(`SELECT ${literal} AS v`, {
                  ...context,
                  parameterTypes: [],
                });
              } catch {
                return refused;
              }
              type = alone.kind === "query" ? alone.plan.columns[0]?.type : undefined;
            }
            const slot = parameterized.types[index];
            if (type === undefined || slot === undefined || !samePhysicalType(type, slot))
              return refused;
          }
          const own = context.parameterTypes ?? [];
          const parameterTypes = [
            ...Array.from({ length: parameterized.placeholders }, (_, index) => own[index] ?? null),
            ...parameterized.types,
          ];
          let lowered: LoweredStatement;
          try {
            lowered = lowerWithinLimits(parameterized.text, {
              ...context,
              parameterTypes,
            });
          } catch {
            // The original text lowers (or fails) on its own; the rewrite must not decide it.
            return refused;
          }
          if (lowered.kind !== "query" && lowered.kind !== "modify") return refused;
          const first = parameterized.placeholders;
          const lifted = new Set(parameterized.types.map((_, index) => first + index));
          const dmlSlots =
            parameterized.dmlSlots === undefined
              ? undefined
              : new Set(parameterized.dmlSlots.map((index) => first + index));
          if (!liftedSlotsAreEquivalent(lowered.plan, lifted, dmlSlots)) return refused;
          // A lifted slot whose type lowering did not keep (a placeholder typed by its context).
          if (
            parameterized.types.some((type, index) => {
              const kept = lowered.plan.parameters[first + index];
              return kept === undefined || !samePhysicalType(kept, type);
            })
          )
            return refused;
          return {
            kind: "parameterized",
            key: parameterized.key,
            statement: {
              ...lowered,
              parameters: lowered.parameters.slice(0, first),
              liftedParameters: parameterized.types.length,
            },
          };
        }),
      );
    },
  };
  if (options?.evalConst !== undefined) attachConstEval(lowerer, options.evalConst);
  return lowerer;
}

const INT32_MIN_BIG = BigInt(INT32_MIN);
const INT32_MAX_BIG = BigInt(INT32_MAX);
const LIFTED_INT4: PhysicalType = { kind: "int32", bits: 32 };
const LIFTED_INT8: PhysicalType = { kind: "int64" };
const LIFTED_TEXT: PhysicalType = { kind: "text" };
const LIFTED_DECIMAL: PhysicalType = { kind: "decimal", precision: null, scale: null };

/**
 * Classifies a lifted literal spelling directly using the same rules as `signedNumberLiteral` /
 * `numberLiteral` and plain single-quoted strings, avoiding a full `SELECT <literal> AS v` parse
 * and lower on every cold auto-parameterization miss. Returns `undefined` for non-standard
 * spellings so the caller can fall back to full lowering.
 */
function classifyLiftedLiteralType(literal: string): PhysicalType | undefined {
  if (literal.length === 0) return undefined;
  const first = literal.charCodeAt(0);
  if (first === 39) {
    // Plain single-quoted string literal: `'...'` with `''` escapes, no NUL, no lone surrogates.
    const len = literal.length;
    if (len < 2 || literal.charCodeAt(len - 1) !== 39) return undefined;
    for (let i = 1; i < len - 1; i += 1) {
      const c = literal.charCodeAt(i);
      if (c === 0) return undefined;
      if (c === 39) {
        if (i + 1 >= len - 1 || literal.charCodeAt(i + 1) !== 39) return undefined;
        i += 1;
      } else if (c >= 0xd800 && c <= 0xdbff) {
        const next = literal.charCodeAt(i + 1);
        if (i + 1 >= len - 1 || next < 0xdc00 || next > 0xdfff) return undefined;
        i += 1;
      } else if (c >= 0xdc00 && c <= 0xdfff) {
        return undefined;
      }
    }
    return LIFTED_TEXT;
  }
  if (first === 45 || (first >= 48 && first <= 57)) {
    const start = first === 45 ? 1 : 0;
    if (start >= literal.length || literal.length > 30) return undefined;
    for (let i = start; i < literal.length; i += 1) {
      const c = literal.charCodeAt(i);
      if (c < 48 || c > 57) return undefined;
    }
    const whole = BigInt(literal);
    if (whole >= INT32_MIN_BIG && whole <= INT32_MAX_BIG) return LIFTED_INT4;
    if (whole >= INT64_MIN && whole <= INT64_MAX) return LIFTED_INT8;
    return LIFTED_DECIMAL;
  }
  return undefined;
}
