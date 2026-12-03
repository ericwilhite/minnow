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
  namedPlaceholders,
  type CompiledStatement,
  type TransactionMode,
} from "../../engine/query.js";
import type { OutputColumn, PhysicalPlan, Rel } from "../ir/ir.js";
import type { TableRuleExpressions } from "../ir/rules.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import { mayCarry } from "./allow-list.js";
import { ParameterTypes } from "./coerce.js";
import { descriptorOf, lowerDdl, relationExists, tableInput } from "./ddl.js";
import { frontEndError, PlanningError, unsupported } from "./errors.js";
import type { ExpressionState } from "./expressions.js";
import type { RowLocking, CompiledQuery } from "../../plan/model.js";
import { parseAny, parseQuery, prepareQuery } from "./frontend.js";
import {
  captureCatalogDeclarations,
  catalogDeclarations,
} from "../../engine/catalog-ddl-sources.js";
import type { TableSource } from "../../plan/model.js";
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
import { resultColumn, sqlTypeName } from "./result.js";
import { lowerTableRules } from "./rules.js";
import { classifyStatement } from "./statement.js";
import { integerLiteralValue } from "./literals.js";
import { createTriggerChange, protectTriggerChange } from "./triggers.js";
import { rowOutputName } from "../../engine/json-call-sources.js";

/** PostgreSQL settings SHOW answers with the current engine's fixed values. */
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

/** `text`: the statement's, whose `$n` decide which placeholders it names (42P18). */
function planning(placeholders: number, context: LoweringContext, text?: string): Planning {
  const parameters = new ParameterTypes(
    placeholders,
    context.parameterTypes ?? [],
    text === undefined || placeholders === 0 ? null : namedPlaceholders(text),
  );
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
  builder = new PlanBuilder(context.catalog, state, context.statistics, context.costs);
  installSubqueries(builder);
  return { builder, state, placeholders };
}

function physicalPlan(
  root: Rel,
  columns: readonly OutputColumn[],
  plan: Planning,
  catalog: CatalogView,
): PhysicalPlan {
  return {
    root,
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
    initPlans: [...plan.builder.initPlans],
    catalogVersion: catalog.version,
    volatile: plan.state.volatile,
    hasRowLocking: plan.builder.rowLocking !== undefined,
  };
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

function lowerSelect(text: string, parsed: CompiledQuery, context: LoweringContext): LoweredQuery {
  const plan = planning(placeholderCount(parsed), context, text);
  const block = lowerBlock(prepareQuery(parsed, context.catalog), plan.builder);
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
  const plan = planning(placeholderCount(statement), context, text);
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

/** `Lowerer.lower` before its errors are translated (lower/errors.ts `frontEndError`). */
function lowerStatement(text: string, context: LoweringContext): LoweredStatement {
  const parsed = parseAny(text);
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
      const plan = planning(placeholderCount(parsed), context, text);
      if (plan.placeholders > 0)
        throw new PlanningError("there is no parameter in a view definition", "42P02");
      const metadataPlans: Array<{
        block: ReturnType<typeof lowerBlock>;
        builder: PlanBuilder;
        parsed: CompiledQuery;
      }> = [];
      const visitedDeclarations = new Map<readonly object[], Set<OuterResolver | undefined>>();
      const bindDeclarations = (query: CompiledQuery, outer?: OuterResolver): void => {
        const sources = catalogDeclarations(query);
        if (!sources) return;
        let contexts = visitedDeclarations.get(sources);
        if (!contexts) visitedDeclarations.set(sources, (contexts = new Set()));
        if (contexts.has(outer)) return;
        contexts.add(outer);
        for (const source of sources) {
          const probe = parseQuery("SELECT * FROM __catalog_cte");
          probe.base = source as TableSource;
          const child = planning(0, context);
          child.builder.catalogDeclarations = bindDeclarations;
          const block = lowerBlock(prepareQuery(probe, context.catalog), child.builder, outer);
          visit(probe);
          metadataPlans.push({ block, builder: child.builder, parsed: probe });
        }
      };
      plan.builder.catalogDeclarations = bindDeclarations;
      const block = lowerBlock(prepareQuery(parsed, context.catalog), plan.builder);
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
      for (const column of block.columns) {
        unlisted(column, "CREATE VIEW");
        // A view's column has the analysis's type (#87 r15 ruling 8: as ruling 1 for CTAS).
        if (column.analysed !== undefined) throw unbounded("CREATE VIEW", column.analysed);
      }
      const outputs = block.columns.map((column) => ({
        name: column.name,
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
      // PostgreSQL's tag: `SELECT n` when the query runs, `CREATE TABLE AS` when it does not
      // (WITH NO DATA, or IF NOT EXISTS over an existing table).
      const skipped = { ...base, command: "CREATE TABLE AS" };
      // The query is analysed first, as PostgreSQL analyses it before it looks for the target:
      // an invalid query is refused even when IF NOT EXISTS would skip.
      // The parser counts the statement's placeholders on the statement, not its nested query.
      const plan = planning(
        Math.max(placeholderCount(statement), placeholderCount(statement.query)),
        context,
        text,
      );
      const block = lowerBlock(prepareQuery(statement.query, context.catalog), plan.builder);
      // A record column is PostgreSQL's 42P16 when its type is the anonymous `record` (`ROW(…)`,
      // a subquery's whole row); a table's or view's whole row has that relation's named
      // composite type, which next/ has no column for: refused, never stored as JSON (#87 r9
      // review P1; next/'s SELECT of either refuses too, `planned`).
      for (const column of block.columns)
        if (column.record) {
          if (column.composite) throw unsupported("function", "a composite-typed column");
          throw new PlanningError(
            `column "${column.label ?? column.name}" has pseudo-type record`,
            "42P16",
          );
        }
      const parameters = plan.state.parameters.settled();
      // Any relation of that name (a table, view, index or sequence) is the target PostgreSQL
      // finds: IF NOT EXISTS skips, otherwise 42P07.
      if (relationExists(context.catalog, statement.table)) {
        if (statement.ifNotExists === true)
          return { ...skipped, kind: "ddl", parameters, change: null, followUp: null };
        throw new PlanningError(`relation "${statement.table}" already exists`, "42P07");
      }
      // The query's output names, as a SELECT reports them: repeated names keep their spelling
      // (the parser numbers them `a_2` internally), so a repeat is refused below, as in PostgreSQL.
      // WITH NO DATA, from the statement's tokens only (#87 r2 review: a comment that read like
      // the clause emptied the copy).
      const noData = statement.noData === true;
      const columns = block.columns.map((column) => {
        const type = ctasType(column, noData);
        return {
          name: column.label ?? column.name,
          type,
          declared: descriptorOf(type),
          nullable: true,
          defaultSql: null,
          generatedSql: null,
          identitySequence: null,
          missing: null,
        };
      });
      const repeated = columns.find(
        (column, index) => columns.findIndex((other) => other.name === column.name) !== index,
      );
      if (repeated !== undefined)
        throw new PlanningError(`column "${repeated.name}" specified more than once`, "42701");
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
      const nonNull = noData
        ? []
        : [...new Set(block.columns.flatMap((column) => column.nonNull ?? []))].sort(
            (a, b) => a - b,
          );
      return {
        ...(noData ? skipped : base),
        kind: "ddl",
        parameters,
        change,
        ...(nonNull.length === 0 ? {} : { nonNullParameters: nonNull }),
        rowLocking: noData ? "none" : rowLockIntent(plan.builder.rowLocking),
        followUp: noData
          ? null
          : insertSelectText(
              statement.table,
              columns.map((column) => column.name),
              statement.querySql,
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
      };
    }
  }
}

/**
 * What a replayed statement answers (owner/server.ts `#replay`), from its text and the counts its
 * commit recorded, never from today's catalog (where a CREATE TABLE AS's target now exists, or a
 * column the statement named may be gone). Null when the text does not parse.
 *
 * - `returnsRows`: the statement returns rows (a query, SHOW, or a modify with RETURNING). The
 *   ledger keeps no rows, so such a replay answers that its rows were lost; any other statement
 *   answers its tag (#87 r6 review: a prepared CREATE TABLE replayed as \"its returned rows were
 *   lost\"; #87 r8 review: a SHOW that no longer planned replayed `SHOW 0` with no rows).
 * - A CREATE TABLE AS answers `SELECT n` when it copied n rows into its target, `CREATE TABLE AS`
 *   when it copied none (WITH NO DATA, or IF NOT EXISTS over an existing relation).
 * - `query`: the statement is a query, which the ledger keeps no refusal of (format/ledger.ts
 *   "Outcomes by kind": a standalone query is at-least-once), also when it failed to plan.
 */
export function replaySummary(
  text: string,
  counts: Readonly<Record<string, number>>,
): {
  readonly command: string;
  /** Null: the statement's own counts. */
  readonly rowCount: number | null;
  readonly returnsRows: boolean;
  readonly createTableAs: boolean;
  readonly query: boolean;
} | null {
  let parsed: ReturnType<typeof parseAny>;
  try {
    parsed = parseAny(text);
  } catch {
    return null;
  }
  if ("query" in parsed)
    return {
      command: "SELECT",
      rowCount: null,
      returnsRows: true,
      createTableAs: false,
      query: true,
    };
  const statement = parsed.statement;
  if (statement.kind === "create-table-as") {
    const copied = counts[statement.table];
    return statement.noData !== true && copied !== undefined
      ? {
          command: "SELECT",
          rowCount: copied,
          returnsRows: false,
          createTableAs: true,
          query: false,
        }
      : {
          command: "CREATE TABLE AS",
          rowCount: null,
          returnsRows: false,
          createTableAs: true,
          query: false,
        };
  }
  const statementClass = classifyStatement(statement);
  // An INSERT, UPDATE or DELETE carries `returning` or `returningItems` (engine/query.ts) when
  // it has a RETURNING clause; other statements have neither.
  const { returning: list, returningItems } = statement as {
    readonly returning?: unknown;
    readonly returningItems?: readonly unknown[];
  };
  const returning = list !== undefined || (returningItems?.length ?? 0) > 0;
  return {
    command: statementClass.command,
    rowCount: null,
    returnsRows:
      statementClass.kind === "query" ||
      statementClass.command === "SHOW" ||
      (statementClass.kind === "modify" && returning),
    createTableAs: false,
    query: statementClass.kind === "query",
  };
}

export function createLowerer(): Lowerer {
  return {
    lower(text: string, context: LoweringContext): LoweredStatement {
      // Every failure leaves as a PlanningError with a SQLSTATE (or UnsupportedPlanError).
      try {
        return lowerStatement(text, context);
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
      const refused: NotParameterizable = { kind: "notParameterizable", key: parameterized.key };
      // Each slot takes exactly the type lowering gives its literal, by the same front end and
      // lowering rather than a parallel rule (`-2147483648` is int8, and past 2^53 whatever the
      // front end makes of it); where that type is not the class's, the family is not lifted.
      for (const [index, literal] of parameterized.literals.entries()) {
        let alone: LoweredStatement;
        try {
          alone = lowerStatement(`SELECT ${literal} AS v`, { ...context, parameterTypes: [] });
        } catch {
          return refused;
        }
        const type = alone.kind === "query" ? alone.plan.columns[0]?.type : undefined;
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
        lowered = lowerStatement(parameterized.text, { ...context, parameterTypes });
      } catch {
        // The original text lowers (or fails) on its own; the rewrite must not decide it.
        return refused;
      }
      if (lowered.kind !== "query" && lowered.kind !== "modify") return refused;
      const first = parameterized.placeholders;
      const lifted = new Set(parameterized.types.map((_, index) => first + index));
      if (!liftedSlotsAreEquivalent(lowered.plan, lifted)) return refused;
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
    },
  };
}

/**
 * A CREATE TABLE AS column's type, which is PostgreSQL's (#87 r9 ruling 3): the type of the
 * query's plan (createas.c), whose constant folding can keep a modifier the analysis drops
 * (`COALESCE(n42, NULL)` is numeric(4,2)); WITH NO DATA plans nothing and has the analysis's
 * (numeric). Where next/ has no such type (an unbounded bpchar or character varying) or does not
 * follow the planner's folding, the column is refused 0A000, never created with another type.
 */
function ctasType(column: RelColumn, noData: boolean): PhysicalType {
  unlisted(column, "CREATE TABLE AS");
  const type = noData
    ? (column.analysed ?? column.type)
    : (column.planned ?? column.analysed ?? column.type);
  if (type === "unknown")
    throw unsupported(
      "columnType",
      `CREATE TABLE AS of a column whose type PostgreSQL's planner folds ("${column.label ?? column.name}")`,
    );
  if (typeof type === "string") throw unbounded("CREATE TABLE AS", type);
  // A folded varchar(n) (`COALESCE(v3, NULL)`): its rows are text values, which next/ cannot
  // write into a bounded text column yet (exec/kernels/cast.ts, the bounded text casts).
  if (
    !noData &&
    type.kind === "text" &&
    type.maxLength !== undefined &&
    !samePhysicalType(type, column.type)
  )
    throw unsupported(
      "columnType",
      `CREATE TABLE AS of text values into a ${sqlTypeName(type)} column`,
    );
  return type;
}

/** A column PostgreSQL types as bpchar or character varying without a length: next/ has neither. */
function unbounded(statement: string, type: "bpchar" | "varchar"): Error {
  return unsupported(
    "columnType",
    `${statement} with a ${type === "bpchar" ? "bpchar" : "character varying"} column without a length`,
  );
}

/**
 * Refuses a column whose PostgreSQL type could carry a modifier or a char or varchar name unless
 * its form is on the allow-list (lower/allow-list.ts; lead's #87 r14 ruling 1): CREATE TABLE AS,
 * WITH NO DATA and a view take that type, and next/ claims it only for a listed form.
 */
function unlisted(column: RelColumn, statement: string): void {
  if (column.listed !== true && mayCarry(column.type))
    throw unsupported(
      "columnType",
      `${statement} of a column whose type next/ cannot show is PostgreSQL's ("${column.label ?? column.name}")`,
    );
}
