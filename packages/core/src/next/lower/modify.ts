/**
 * INSERT, UPDATE, DELETE and batch writes as `modify` plans (ir.ts; access/modify.ts shapes):
 * - insert: rows in catalog order, every value assignment-cast to its column, omitted and DEFAULT
 *   columns filled with their defaults, then stored generated columns computed over the row;
 * - update: the target's locator and the assigned values (plus generated columns that read an
 *   assigned column), found by key lookup or scan;
 * - delete: the target's locators;
 * - RETURNING over the affected table row.
 * UPDATE … FROM and DELETE … USING join the target with their sources (lower/from.ts; a row
 * matched twice is updated once, `onRepeat: "first"`); MERGE is `lowerMerge`.
 */
import {
  entryName,
  referenceParts,
  rememberIdentifierSource,
} from "../../engine/identifier-sources.js";
import { bindCteScopes, separateAliases } from "../../engine/alias-scopes.js";
import { mint, NUL } from "../../engine/minted-names.js";
import { quoteSqlIdentifier } from "../../engine/sql-quote.js";
import { chargeExactBytes, copyMeterActive, subtreeBytes } from "../../engine/copy-meter.js";
import type { ColumnDef, IndexDef, TableDef } from "../access/catalog.js";
import { triggersNeedOldRow } from "../access/trigger-def.js";
import type { OutputColumn, Rel, ScalarExpr } from "../ir/ir.js";
import { packLiteralValues } from "./values-pack.js";
import {
  blockHasSubqueries,
  containsSubquery,
  completeColumnLists,
  discardedExistsOf,
  isDefaultInsertValue,
  isDeferredInsertExpression,
  isUpdateDefaultAssignment,
  markExplicitSourceAlias,
  markMutationBaseExcludedFromJoins,
  recordedJoinScopesOf,
  recordJoinScopes,
  type CompiledStatement,
  type InsertValue,
  type MutationSources,
  type ReturningItem,
} from "../../engine/query.js";
import { qualifyCorrelatedReferences, validateRecordedJoinScopes } from "../../engine/optimizer.js";
import { isMergeNothingAction } from "../../engine/catalog-ddl-sources.js";
import type {
  CompiledQuery,
  Expression,
  JoinPlan,
  Predicate,
  SelectItem,
  TableSource,
} from "../../plan/model.js";
import { crossJoinPlan } from "../../plan/model.js";
import { coerce, settle, type Typed } from "./coerce.js";
import { relationKind } from "./ddl.js";
import { PlanningError, unsupported } from "./errors.js";
import {
  asBool,
  lowerPredicate,
  lowerExpression,
  type ExpressionState,
  type Scope,
} from "./expressions.js";
import { blockOutputColumns, parseQuery, prepareQuery, statementCatalog } from "./frontend.js";
import { lowerFrom, SOURCE_STRIDE, sourceOf, virtual, type FromClause } from "./from.js";
import {
  mapColumns,
  outputColumns,
  type PlanBuilder,
  type RelColumn,
  type TableRead,
} from "./plan.js";
import { expandWildcards, lowerBlock, validateDiscardedExists } from "./query.js";
import { defaultValue, generatedValue, rowScope, ruleColumns, tableRowScope } from "./rules.js";
import { nullLiteral } from "./literals.js";
import { snapshotReturningParameters } from "./returning-input.js";

type Insert = Extract<CompiledStatement, { kind: "insert" }>;
type Update = Extract<CompiledStatement, { kind: "update" }>;
type Delete = Extract<CompiledStatement, { kind: "delete" }>;
type Merge = Extract<CompiledStatement, { kind: "merge" }>;

export interface LoweredWrite {
  readonly rel: Rel;
  /** RETURNING columns (empty without RETURNING). */
  readonly columns: readonly RelColumn[];
  readonly tableId: number;
}

const column = (index: number, def: { readonly type: ColumnDef["type"] }): ScalarExpr => ({
  op: "column",
  index,
  type: def.type,
});

function targetTable(name: string, builder: PlanBuilder): TableDef {
  const table = builder.catalog.tableByName(name);
  if (table === undefined) {
    const kind = relationKind(builder.catalog, name);
    if (kind === "view")
      throw new PlanningError(`cannot write to view "${name}": a view is read-only`, "0A000");
    if (kind !== undefined) throw new PlanningError(`"${name}" is not a table`, "42809");
    throw new PlanningError(`relation "${name}" does not exist`, "42P01");
  }
  return table;
}

function columnNamed(table: TableDef, name: string): ColumnDef {
  const def = table.columns.find((candidate) => candidate.name === name);
  if (def === undefined)
    throw new PlanningError(`column "${name}" of relation "${table.name}" does not exist`, "42703");
  return def;
}

/** An INSERT value of the compiled statement as a front-end expression. */
function insertExpression(value: InsertValue): Expression {
  if (isDeferredInsertExpression(value)) return value.expression;
  if (
    typeof value === "object" &&
    value !== null &&
    !(value instanceof Date) &&
    "parameter" in value
  )
    return { kind: "parameter", index: value.parameter };
  if (typeof value === "string" && value.startsWith("\u0000minnow-domain:")) {
    const kind = value.slice("\u0000minnow-domain:".length).split(":")[0];
    if (
      kind === "numeric" ||
      kind === "date" ||
      kind === "time" ||
      kind === "interval" ||
      kind === "uuid"
    )
      return { kind: "literal", value, internalSqlValue: true, sqlDomain: { kind } };
  }
  return { kind: "literal", value: value as Exclude<InsertValue, object> | Date | null };
}

/** A value of a VALUES row. Its subqueries are prepared as those of a select list are. */
function insertedValue(value: InsertValue, builder: PlanBuilder): Expression {
  const expression = insertExpression(value);
  if (!containsSubquery(expression)) return expression;
  const row = parseQuery("SELECT 1");
  row.select = [{ expression, alias: "value" }];
  const prepared = prepareQuery(row, builder.catalog, { nested: true, ctes: builder.ctes });
  return prepared.joins.length > 0 ? expression : (prepared.select[0]?.expression ?? expression);
}

/**
 * The RETURNING list over the affected table row: `*`, column names, or expression items.
 */
function returningList(
  statement: { readonly returning?: string[] | "*"; readonly returningItems?: ReturningItem[] },
  table: TableDef,
  alias: string | undefined,
  builder: PlanBuilder,
): { exprs: ScalarExpr[]; columns: RelColumn[] } | null {
  const scope = tableRowScope(table, [table.name, ...(alias === undefined ? [] : [alias])]);
  const typedItems: Array<{ name: string; typed: Typed }> = [];
  if (statement.returningItems !== undefined) {
    for (const item of statement.returningItems)
      typedItems.push({
        name: item.alias,
        typed: settle(lowerExpression(item.expression, scope, builder.state), builder.parameters),
      });
  } else if (statement.returning === "*") {
    for (const [position, def] of table.columns.entries())
      typedItems.push({
        name: def.name,
        typed: {
          expr: column(position, def),
          nullable: def.nullable,
          big: def.type.kind === "int64",
        },
      });
  } else if (statement.returning !== undefined) {
    for (const name of statement.returning) {
      const typed = scope.columnParts?.([name]);
      if (typed === undefined) throw new PlanningError(`column "${name}" does not exist`, "42703");
      typedItems.push({ name, typed });
    }
  } else return null;
  return returnedColumns(typedItems);
}

function returnedColumns(items: ReadonlyArray<{ readonly name: string; readonly typed: Typed }>): {
  exprs: ScalarExpr[];
  columns: RelColumn[];
} {
  return {
    exprs: items.map(({ typed }) => typed.expr),
    columns: items.map(({ name, typed }) => ({
      name,
      // A repeated name is numbered, and shown without its number (minted-names.ts).
      ...(name.includes(NUL) ? { label: name.slice(0, name.indexOf(NUL)) } : {}),
      type: typed.expr.type,
      nullable: typed.nullable,
      big: typed.big,
    })),
  };
}

/**
 * Completes rows of the target table: `supplied(def, position)` gives a value for a column the
 * statement names (or undefined), then defaults, then stored generated columns over the row.
 * Returns a projection over `input` in catalog order.
 */
function completeRows(
  table: TableDef,
  input: Rel,
  supplied: (def: ColumnDef) => Typed | undefined,
  builder: PlanBuilder,
): Rel {
  const base = table.columns.map((def): Typed => {
    // A placeholder of the column's own type; the next projection computes it.
    if (def.generatedSql !== null)
      return { expr: nullLiteral(def.type), nullable: true, big: false };
    return supplied(def) ?? defaultValue(def, builder.state);
  });
  const output: OutputColumn[] = table.columns.map((def) => ({
    name: def.name,
    type: def.type,
    nullable: def.nullable || def.generatedSql !== null,
  }));
  const first: Rel = {
    op: "project",
    id: builder.id(),
    input,
    exprs: base.map((value) => value.expr),
    output,
  };
  return first;
}

function arbitersFor(table: TableDef, columns: readonly string[]): IndexDef[] {
  const wanted = new Set(columns.map((name) => columnNamed(table, name).id));
  return table.indexes.filter(
    (index) =>
      index.unique &&
      index.columnIds.length === wanted.size &&
      index.columnIds.every((id) => wanted.has(id)),
  );
}

/**
 * The stored generated columns that read an assigned column, computed over the new row: an
 * assigned column reads `assignedValue(def)`, the value already materialized once (an input
 * column of the next projection, or an earlier ON CONFLICT assignment), never its expression
 * again, so `SET x = nextval('s')` advances the sequence once; any other
 * column reads `current`. In catalog order.
 */
function dependentGenerated(
  table: TableDef,
  assigned: ReadonlySet<number>,
  assignedValue: (def: ColumnDef) => Typed,
  current: (position: number, def: ColumnDef) => Typed,
  qualifiers: readonly string[],
  builder: PlanBuilder,
): Array<{ readonly def: ColumnDef; readonly value: Typed }> {
  const assignedNames = new Set(
    table.columns.filter((def) => assigned.has(def.id)).map((def) => def.name),
  );
  const newRow = rowScope(table, qualifiers, (position, def) =>
    assigned.has(def.id) ? assignedValue(def) : current(position, def),
  );
  return table.columns.flatMap((def) =>
    def.generatedSql !== null &&
    ruleColumns(def.generatedSql).some((name) => assignedNames.has(name))
      ? [{ def, value: generatedValue(def, newRow, builder.state) }]
      : [],
  );
}

/**
 * ON CONFLICT assignments in IR order: the assigned values, then the generated columns that read
 * them, each reading an earlier assignment `j` as column `2n + j` (ir.ts "What modify's
 * expressions read").
 */
function conflictAssignments(
  table: TableDef,
  assigned: ReadonlyArray<{ readonly def: ColumnDef; readonly value: Typed }>,
  qualifiers: readonly string[],
  builder: PlanBuilder,
): Array<{ readonly column: number; readonly expr: ScalarExpr }> {
  // Generated expressions run with CHECK/NOT NULL in the statement's bound scope.
  void qualifiers;
  void builder;
  return [
    ...assigned,
    ...table.columns
      .filter((def) => def.generatedSql !== null)
      .map((def) => ({ def, value: { expr: nullLiteral(def.type), nullable: true, big: false } })),
  ].map(({ def, value }) => ({ column: def.id, expr: value.expr }));
}

function generatedAssignmentError(def: ColumnDef): PlanningError {
  return new PlanningError(`column "${def.name}" can only be updated to DEFAULT`, "428C9");
}

/**
 * An explicit DEFAULT cell lowers the column's stored default again, with its own literal
 * buffers. The first copy per column is part of the statement's text-linear preparation bound;
 * under a copy meter (engine/copy-meter.ts) every later copy charges the measured size of the
 * first one, twice (the transient parse and the retained IR), before it is lowered.
 */
const loweredDefaults = new WeakMap<ExpressionState, Map<ColumnDef, number>>();
function repeatedDefault(def: ColumnDef, state: ExpressionState): Typed {
  if (!copyMeterActive()) return defaultValue(def, state);
  let sizes = loweredDefaults.get(state);
  if (sizes === undefined) loweredDefaults.set(state, (sizes = new Map<ColumnDef, number>()));
  const prior = sizes.get(def);
  if (prior !== undefined) chargeExactBytes(2 * prior);
  const typed = defaultValue(def, state);
  if (prior === undefined) sizes.set(def, subtreeBytes(typed.expr));
  return typed;
}

export function lowerInsert(statement: Insert, builder: PlanBuilder): LoweredWrite {
  builder.catalogDeclarations?.(statement as unknown as CompiledQuery);
  const table = targetTable(statement.table, builder);
  const explicitColumns = statement.columns.length > 0;
  const names = explicitColumns ? statement.columns : table.columns.map((def) => def.name);
  const targets = names.map((name) => columnNamed(table, name));
  if (new Set(targets.map((def) => def.id)).size !== targets.length)
    throw new PlanningError("column specified more than once", "42701");
  const state = builder.state;
  const noColumns: Scope = { column: () => undefined };
  let rows: Rel;
  let supplied: (def: ColumnDef) => Typed | undefined;
  let activeTargets: readonly ColumnDef[] = targets;
  if (statement.query !== undefined) {
    const source = prepareQuery(statement.query, builder.catalog, {
      nested: true,
      ctes: builder.ctes,
    });
    // PostgreSQL leaves the untyped items of the SELECT itself (NULL, a string literal, `$n`) to
    // the target column. (Those DISTINCT compares are in a block of their own, and text.)
    const query = lowerBlock(source, builder, undefined, {
      setOperand: source.orderBy.length === 0,
    });
    if (query.columns.length > targets.length)
      throw new PlanningError("INSERT has more expressions than target columns", "42601");
    if (query.columns.length < targets.length && explicitColumns)
      throw new PlanningError("INSERT has more target columns than expressions", "42601");
    activeTargets = targets.slice(0, query.columns.length);
    rows = query.rel;
    supplied = (def) => {
      const position = activeTargets.indexOf(def);
      const source = query.columns[position];
      if (position === -1 || source === undefined) return undefined;
      return coerce(
        query.pending?.[position] ?? {
          expr: { op: "column", index: position, type: source.type },
          nullable: source.nullable,
          big: source.big,
        },
        def.type,
        "assignment",
        builder.parameters,
      );
    };
  } else {
    const valueRows: ReadonlyArray<readonly InsertValue[]> =
      statement.defaultValues === true
        ? [targets.map(() => ({ default: true as const }))]
        : statement.rows;
    const width = valueRows[0]?.length ?? targets.length;
    for (const row of valueRows) {
      if (row.length !== width)
        throw new PlanningError("VALUES lists must all be the same length", "42601");
    }
    if (width > targets.length)
      throw new PlanningError("INSERT has more expressions than target columns", "42601");
    if (width < targets.length && explicitColumns)
      throw new PlanningError("INSERT has more target columns than expressions", "42601");
    activeTargets = targets.slice(0, width);
    const cells = valueRows.map((row) =>
      activeTargets.map((def, index): Typed => {
        const value = row[index] ?? null;
        if (isDefaultInsertValue(value)) return repeatedDefault(def, state);
        if (def.generatedSql !== null || def.identityAlways === true)
          throw new PlanningError(
            `cannot insert a non-DEFAULT value into column "${def.name}"`,
            "428C9",
          );
        return coerce(
          lowerExpression(insertedValue(value, builder), noColumns, state),
          def.type,
          "assignment",
          builder.parameters,
        );
      }),
    );
    const output: OutputColumn[] = activeTargets.map((def, index) => ({
      name: def.name,
      type: def.type,
      nullable: cells.some((row) => row[index]?.nullable ?? true),
    }));
    const exprRows = cells.map((row) => row.map((cell) => cell.expr));
    const chunks = packLiteralValues(exprRows, output);
    rows =
      chunks !== null
        ? { op: "values", id: builder.id(), rows: [], chunks, output }
        : { op: "values", id: builder.id(), rows: exprRows, output };
    supplied = (def) => {
      const position = activeTargets.indexOf(def);
      return position === -1
        ? undefined
        : { expr: column(position, def), nullable: true, big: false };
    };
  }
  for (const def of activeTargets)
    if ((def.generatedSql !== null || def.identityAlways === true) && statement.query !== undefined)
      throw new PlanningError(
        `cannot insert a non-DEFAULT value into column "${def.name}"`,
        "428C9",
      );
  const input = completeRows(
    table,
    rows,
    (def) => (def.generatedSql === null ? supplied(def) : undefined),
    builder,
  );
  const returning = returningList(statement, table, statement.alias, builder);
  const onConflict =
    statement.onConflict === undefined ? null : conflictClause(statement, table, targets, builder);
  return snapshotReturningParameters(
    {
      rel: {
        op: "modify",
        id: builder.id(),
        kind: onConflict === null ? "insert" : "upsert",
        tableId: table.id,
        usesRules: builder.catalog.tables.some(
          (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
        ),
        deferGenerated: table.columns.some((def) => def.generatedSql !== null),
        input,
        assigned: [],
        onRepeat: "error",
        onConflict,
        returning: returning?.exprs ?? null,
        output: outputColumns(returning?.columns ?? []),
      },
      columns: returning?.columns ?? [],
      tableId: table.id,
    },
    builder,
  );
}

function conflictClause(
  statement: Insert,
  table: TableDef,
  targets: readonly ColumnDef[],
  builder: PlanBuilder,
): NonNullable<Extract<Rel, { op: "modify" }>["onConflict"]> {
  const clause = statement.onConflict;
  if (clause === undefined) throw new PlanningError("no ON CONFLICT", "XX000");
  const arbiters =
    clause.anyTarget === true
      ? []
      : arbitersFor(table, clause.columns ?? [clause.column]).map((index) => index.id);
  if (clause.anyTarget !== true && arbiters.length === 0)
    throw new PlanningError(
      "there is no unique or exclusion constraint matching the ON CONFLICT specification",
      "42P10",
    );
  const indexId = arbiters[0] ?? -1;
  if (clause.action === "nothing")
    return { arbiters, indexId, action: "nothing", assignments: [], where: null };
  // Existing row is columns 0 … n−1, EXCLUDED is n … 2n−1 (ir.ts "What modify's expressions read").
  const width = table.columns.length;
  const qualifiers = [table.name, ...(statement.alias === undefined ? [] : [statement.alias])];
  const existing = (position: number, def: ColumnDef): Typed => ({
    expr: column(position, def),
    nullable: def.nullable,
    big: def.type.kind === "int64",
  });
  const own = rowScope(table, qualifiers, existing);
  const excluded = rowScope(table, ["EXCLUDED", "excluded"], (position, def) => ({
    expr: column(width + position, def),
    nullable: def.nullable,
    big: def.type.kind === "int64",
  }));
  // An unqualified name is both the target's and EXCLUDED's column: PostgreSQL's SQLSTATE 42702.
  const columnParts = (parts: readonly string[]): Typed | undefined => {
    const target = own.columnParts?.(parts);
    if (parts.length === 1 && target !== undefined)
      throw new PlanningError(`column reference "${parts[0] ?? ""}" is ambiguous`, "42702");
    return excluded.columnParts?.(parts) ?? target;
  };
  const scope: Scope = {
    columnParts,
    column: (reference) => columnParts(referenceParts({ reference })),
  };
  const assigned: Array<{ def: ColumnDef; value: Typed }> = [];
  const keyColumnIds = new Set(
    table.indexes
      .filter((index) => index.id === table.primaryKey || arbiters.includes(index.id))
      .flatMap((index) => index.columnIds),
  );
  const pairs =
    clause.action === "replace"
      ? targets
          .filter(
            (def) =>
              !keyColumnIds.has(def.id) && def.generatedSql === null && def.identityAlways !== true,
          )
          .map((def) => ({
            column: def.name,
            expression: { kind: "column" as const, reference: `EXCLUDED.${def.name}` },
          }))
      : (clause.assignments ?? []);
  for (const pair of pairs) {
    const def = columnNamed(table, pair.column);
    if (
      def.generatedSql !== null ||
      (def.identityAlways === true && !isUpdateDefaultAssignment(pair.expression))
    )
      throw generatedAssignmentError(def);
    const value = isUpdateDefaultAssignment(pair.expression)
      ? defaultValue(def, builder.state)
      : coerce(
          lowerExpression(pair.expression, scope, builder.state),
          def.type,
          "assignment",
          builder.parameters,
        );
    if (assigned.some((entry) => entry.def.id === def.id))
      throw new PlanningError(`multiple assignments to same column "${def.name}"`, "42601");
    assigned.push({ def, value });
  }
  const where =
    clause.where === undefined
      ? null
      : asBool(lowerExpression(clause.where, scope, builder.state), builder.state).expr;
  return {
    arbiters,
    indexId,
    action: "update",
    assignments: conflictAssignments(table, assigned, qualifiers, builder),
    where,
  };
}

/**
 * The target rows of an UPDATE or DELETE, with the locator: a single-table read (key lookup,
 * index range or scan; lower/access-path.ts), or the target joined with UPDATE … FROM / DELETE …
 * USING sources (lower/from.ts orders the joins). Expressions are typed against the clause's
 * virtual columns (`scope`) and placed by `place` once `build` ran.
 */
interface TargetRows {
  readonly from: FromClause;
  readonly block: Pick<CompiledQuery, "base" | "joins">;
  readonly scope: Scope;
  readonly read: TableRead;
  readonly locator: number;
  readonly targetSource: number;
  build(): { readonly rel: Rel; readonly place: (expr: ScalarExpr) => ScalarExpr };
}

/** The target as an entry of FROM. Its alias alone names it, also where that differs by case only. */
function targetEntry(table: TableDef, alias: string | undefined): TableSource {
  const entry = { table: table.name, alias: alias ?? entryName(table.name) };
  if (alias !== undefined) markExplicitSourceAlias(entry);
  return entry;
}

function targetRows(
  table: TableDef,
  alias: string | undefined,
  predicates: readonly Predicate[],
  sources: MutationSources | undefined,
  builder: PlanBuilder,
  extraJoins: readonly JoinPlan[] = [],
): TargetRows {
  const base = targetEntry(table, alias);
  const joins: JoinPlan[] = [
    ...(sources === undefined ? [] : [crossJoinPlan(sources.base), ...sources.joins]),
    ...extraJoins,
  ];
  const from = lowerFrom(base, joins, builder, { locators: [0], lowerBlock });
  const read = from.tableRead(0);
  if (read === undefined)
    throw new PlanningError(`relation "${table.name}" is not a table`, "42809");
  const where = [...predicates, ...(sources?.predicates ?? [])].map((predicate) =>
    asBool(lowerPredicate(predicate, from.scope, builder.state), builder.state),
  );
  return {
    from,
    block: { base, joins },
    scope: from.scope,
    read,
    locator: from.locator(0),
    targetSource: from.sources[0] ?? -1,
    build: () => {
      const unit = from.build(where);
      const positions = new Map(unit.layout.map((index, position) => [index, position]));
      return {
        rel: unit.rel,
        place: (expr) =>
          mapColumns(expr, (index) => {
            const position = positions.get(index);
            if (position === undefined)
              throw new PlanningError(`column ${String(index)} vanished`, "XX000");
            return position;
          }),
      };
    },
  };
}

/**
 * RETURNING of an UPDATE or DELETE: target columns read the affected table row (positions in
 * catalog order); any other name (UPDATE … FROM / DELETE … USING sources) is a passthrough
 * input column, `n + p` (ir.ts "What modify's expressions read").
 */
function returningWithSources(
  statement: { readonly returning?: string[] | "*"; readonly returningItems?: ReturningItem[] },
  table: TableDef,
  target: TargetRows,
  builder: PlanBuilder,
  returned: readonly SelectItem[],
): { returning: { exprs: ScalarExpr[]; columns: RelColumn[] } | null; passthrough: Typed[] } {
  const passthrough: Typed[] = [];
  const width = table.columns.length;
  // The shared parser normalizes plain target-qualified RETURNING lists to
  // bare names. Resolve those against the affected target before join sources.
  const own = tableRowScope(table, []);
  const affected = (typed: Typed | undefined, name: string): Typed | undefined => {
    if (typed?.expr.op !== "column") return typed;
    const index = typed.expr.index;
    if (sourceOf(index) === target.targetSource) {
      const columnId = target.read.columns[index - target.targetSource * SOURCE_STRIDE];
      const position = table.columns.findIndex((def) => def.id === columnId);
      const def = table.columns[position];
      if (def === undefined) throw new PlanningError(`column "${name}" vanished`, "XX000");
      return {
        expr: column(position, def),
        nullable: def.nullable,
        big: def.type.kind === "int64",
      };
    }
    passthrough.push(typed);
    return { ...typed, expr: column(width + passthrough.length - 1, typed.expr) };
  };
  const scope = {
    column: (reference) =>
      own.column(reference) ?? affected(target.scope.column(reference), reference),
    columnParts: (parts) =>
      own.columnParts?.(parts) ?? affected(target.scope.columnParts?.(parts), parts.at(-1) ?? ""),
  } satisfies Scope;
  const items: Array<{ name: string; typed: Typed }> = [];
  const listed = new Map(returned.map(({ alias, expression }) => [alias, expression]));
  if (statement.returningItems !== undefined) {
    for (const item of statement.returningItems)
      items.push({
        name: item.alias,
        typed: settle(
          lowerExpression(listed.get(item.alias) ?? item.expression, scope, builder.state),
          builder.parameters,
        ),
      });
  } else if (statement.returning === "*") {
    for (const [position, def] of table.columns.entries())
      items.push({
        name: def.name,
        typed: {
          expr: column(position, def),
          nullable: def.nullable,
          big: def.type.kind === "int64",
        },
      });
    const all = expandWildcards([...returned], target.from, target.block);
    for (const { alias, expression } of all.slice(table.columns.length)) {
      const typed = settle(
        lowerExpression(expression, target.scope, builder.state),
        builder.parameters,
      );
      passthrough.push(typed);
      items.push({
        name: alias,
        typed: { ...typed, expr: column(width + passthrough.length - 1, typed.expr) },
      });
    }
  } else if (statement.returning !== undefined) {
    for (const name of statement.returning) {
      const source = listed.get(name);
      const typed =
        source === undefined
          ? scope.columnParts([name])
          : settle(lowerExpression(source, scope, builder.state), builder.parameters);
      if (typed === undefined) throw new PlanningError(`column "${name}" does not exist`, "42703");
      items.push({ name, typed });
    }
  } else return { returning: null, passthrough };
  return { returning: returnedColumns(items), passthrough };
}

/**
 * What RETURNING reads that the preparation of the sources has to see: their columns for `*`, and
 * the names that a column list gives them, which are gone after it.
 */
function returnedOfSources(statement: Update | Delete, table: TableDef): readonly SelectItem[] {
  const { from, returning, returningItems } = statement;
  if (from === undefined) return [];
  if (statement.returningSources === true)
    return [{ expression: { kind: "wildcard" }, alias: "*" }];
  if (![from.base, ...from.joins].some(({ columnAliases }) => columnAliases !== undefined))
    return [];
  if (returningItems?.some(({ expression }) => containsSubquery(expression)) === true)
    throw unsupported("subquery", "a subquery in RETURNING beside a source with a column list");
  if (returningItems !== undefined)
    return returningItems.map(({ expression, alias }) => ({ expression, alias }));
  const names = returning === undefined || returning === "*" ? [] : returning;
  return names
    .filter((name) => !table.columns.some((def) => def.name === name))
    .map((name) => {
      const expression: Expression = { kind: "column", reference: name };
      rememberIdentifierSource(expression, [name], [true]);
      return { expression, alias: name };
    });
}

function prepareMutationSubqueries(
  table: TableDef,
  alias: string | undefined,
  predicates: readonly Predicate[],
  sources: MutationSources | undefined,
  builder: PlanBuilder,
  returns: readonly SelectItem[],
  assignments: ReadonlyArray<Update["assignments"][number]> = [],
): {
  readonly predicates: readonly Predicate[];
  readonly sources: MutationSources | undefined;
  readonly extraJoins: readonly JoinPlan[];
  readonly assignments: ReadonlyArray<Update["assignments"][number]>;
  readonly discardedExists: readonly CompiledQuery[];
  /** What `RETURNING *` returns of a target with sources: the wildcard, or its columns. */
  readonly returned: readonly SelectItem[];
} {
  if (sources?.joins.some((join) => join.full === true) === true) {
    throw new PlanningError(
      "FULL JOIN directly in UPDATE FROM / DELETE USING is not supported; wrap it in a subquery",
      "0A000",
    );
  }
  const catalogColumns = statementCatalog(builder.catalog, builder.ctes).columns;
  if (sources !== undefined)
    completeColumnLists(sources, (name) => catalogColumns.get(name), blockOutputColumns);
  const baseJoins: JoinPlan[] =
    sources === undefined ? [] : [crossJoinPlan(sources.base), ...sources.joins];
  const synthetic: CompiledQuery = {
    sql: "(modify)",
    base: targetEntry(table, alias),
    joins: baseJoins,
    select: [
      ...(assignments.length === 0
        ? [{ expression: { kind: "literal" as const, value: 1 }, alias: "u0" }]
        : assignments.map((assignment, index) => ({
            expression: isUpdateDefaultAssignment(assignment.expression)
              ? { kind: "literal" as const, value: null }
              : assignment.expression,
            alias: `u${String(index)}`,
          }))),
      ...returns,
    ],
    predicates: [...predicates, ...(sources?.predicates ?? [])],
    groupBy: [],
    having: [],
    orderBy: [],
    // A `*` over USING or NATURAL has each column they join by once, as in a SELECT.
    ...(returns.some(({ expression }) => expression.kind === "wildcard") &&
    sources?.joins.some((join) => join.using !== undefined || join.natural === true) === true
      ? { pendingSelectShape: { distinct: false } }
      : {}),
  };
  const hasDerivedOrNatural =
    sources !== undefined &&
    ([sources.base, ...sources.joins].some(
      (source) =>
        // A view.
        (source.derived === undefined && builder.catalog.tableByName(source.table) === undefined) ||
        source.columnAliases !== undefined ||
        source.derived !== undefined ||
        source.union !== undefined ||
        source.windowed !== undefined ||
        source.recursive !== undefined ||
        source.cte !== undefined,
    ) ||
      sources.joins.some((join) => join.natural === true));
  const needsPrepare = blockHasSubqueries(synthetic) || hasDerivedOrNatural || returns.length > 0;
  const returnedOf = (prepared: CompiledQuery): readonly SelectItem[] =>
    returns.length > 0 ? prepared.select.slice(Math.max(1, assignments.length)) : [];
  if (sources !== undefined) {
    recordJoinScopes(synthetic, recordedJoinScopesOf(sources.base));
  }
  if (sources !== undefined && sources.joins.length > 0) {
    markMutationBaseExcludedFromJoins(synthetic, baseJoins.length);
    // Validate parse-time FROM/USING JOIN ON lexical scopes (excluding the mutation target) and
    // qualify unambiguous bare columns in hoisted parenthesized ON expressions before cloning.
    validateRecordedJoinScopes(synthetic, catalogColumns, true);
    const scoped = qualifyCorrelatedReferences(synthetic, catalogColumns);
    if (!needsPrepare) {
      return {
        predicates: scoped.predicates,
        sources: undefined,
        extraJoins: scoped.joins,
        assignments,
        discardedExists: [],
        returned: [],
      };
    }
    const prepared = prepareQuery(scoped, builder.catalog, { nested: true, ctes: builder.ctes });
    return {
      predicates: prepared.predicates,
      sources: undefined,
      extraJoins: prepared.joins,
      assignments: assignments.map((assignment, index) =>
        isUpdateDefaultAssignment(assignment.expression)
          ? assignment
          : {
              column: assignment.column,
              expression: prepared.select[index]?.expression ?? assignment.expression,
            },
      ),
      discardedExists: discardedExistsOf(prepared),
      returned: returnedOf(prepared),
    };
  }
  if (!needsPrepare) {
    validateRecordedJoinScopes(synthetic, catalogColumns, true);
    return {
      predicates,
      sources,
      extraJoins: [],
      assignments,
      discardedExists: [],
      returned: [],
    };
  }
  markMutationBaseExcludedFromJoins(synthetic, baseJoins.length);
  const prepared = prepareQuery(synthetic, builder.catalog, { nested: true, ctes: builder.ctes });
  return {
    predicates: prepared.predicates,
    sources: undefined,
    extraJoins: prepared.joins,
    assignments: assignments.map((assignment, index) =>
      isUpdateDefaultAssignment(assignment.expression)
        ? assignment
        : {
            column: assignment.column,
            expression: prepared.select[index]?.expression ?? assignment.expression,
          },
    ),
    discardedExists: discardedExistsOf(prepared),
    returned: returnedOf(prepared),
  };
}

const hasQueries = ({ initPlans, ftsQueries }: PlanBuilder): boolean =>
  initPlans.length > 0 || ftsQueries.length > 0;

export function lowerUpdate(statement: Update, builder: PlanBuilder): LoweredWrite {
  builder.catalogDeclarations?.(statement as unknown as CompiledQuery);
  const table = targetTable(statement.table, builder);
  const prepared = prepareMutationSubqueries(
    table,
    statement.alias,
    statement.predicates,
    statement.from,
    builder,
    returnedOfSources(statement, table),
    statement.assignments,
  );
  const updateAssignments = prepared.assignments;
  const target = targetRows(
    table,
    statement.alias,
    prepared.predicates,
    prepared.sources,
    builder,
    prepared.extraJoins,
  );
  validateDiscardedExists(prepared.discardedExists, target.scope, builder);
  const scope = target.scope;
  const assigned: Array<{ def: ColumnDef; value: Typed }> = [];
  for (const assignment of updateAssignments) {
    const def = columnNamed(table, assignment.column);
    if (assigned.some((entry) => entry.def.id === def.id))
      throw new PlanningError(`multiple assignments to same column "${def.name}"`, "42601");
    if (
      (def.generatedSql !== null || def.identityAlways === true) &&
      !isUpdateDefaultAssignment(assignment.expression)
    )
      throw generatedAssignmentError(def);
    if (def.generatedSql !== null) continue;
    const value = isUpdateDefaultAssignment(assignment.expression)
      ? defaultValue(def, builder.state)
      : coerce(
          lowerExpression(assignment.expression, scope, builder.state),
          def.type,
          "assignment",
          builder.parameters,
        );
    assigned.push({ def, value });
  }
  const current: Typed[] = [];
  const dependents = table.columns
    .filter((def) => def.generatedSql !== null)
    .map((def) => ({ def, value: { expr: nullLiteral(def.type), nullable: true, big: false } }));
  const { returning, passthrough } = returningWithSources(
    statement,
    table,
    target,
    builder,
    prepared.returned,
  );
  const forTriggers = triggersNeedOldRow(builder.catalog, table.id, "update", hasQueries(builder));
  const oldRow =
    returning === null && dependents.length === 0 && table.checks.length === 0 && !forTriggers
      ? []
      : table.columns.map((def) => {
          const value = target.scope.column(
            `${statement.alias ?? entryName(table.name)}.${def.name}`,
          );
          if (value === undefined) throw new PlanningError(`column ${def.name} vanished`, "XX000");
          return value;
        });
  const built = target.build();
  const locatorType = { kind: "locator" as const, tableId: table.id };
  const locator: OutputColumn = { name: mint("locator"), type: locatorType, nullable: false };
  const assignedOutput = (def: ColumnDef): OutputColumn => ({
    name: def.name,
    type: def.type,
    nullable: true,
  });
  const extra = (typed: Typed, index: number): OutputColumn => ({
    name: mint("passthrough", index + 1),
    type: typed.expr.type,
    nullable: typed.nullable,
  });
  const first: Rel = {
    op: "project",
    id: builder.id(),
    input: built.rel,
    exprs: [
      built.place({ op: "column", index: target.locator, type: locatorType }),
      ...assigned.map((entry) => built.place(entry.value.expr)),
      ...current.map((typed) => built.place(typed.expr)),
      ...oldRow.map((typed) => built.place(typed.expr)),
      ...passthrough.map((typed) => built.place(typed.expr)),
    ],
    output: [
      locator,
      ...assigned.map((entry) => assignedOutput(entry.def)),
      ...current.map((typed, index) => extra(typed, index)),
      ...oldRow.map(extra),
      ...passthrough.map(extra),
    ],
  };
  const input: Rel =
    dependents.length === 0 && current.length === 0
      ? first
      : {
          op: "project",
          id: builder.id(),
          input: first,
          exprs: [
            { op: "column", index: 0, type: locatorType },
            ...assigned.map((entry, index) => column(1 + index, entry.def)),
            ...dependents.map((entry) => entry.value.expr),
            ...oldRow.map((typed, index) =>
              column(1 + assigned.length + current.length + index, { type: typed.expr.type }),
            ),
            ...passthrough.map((typed, index) =>
              column(1 + assigned.length + current.length + oldRow.length + index, {
                type: typed.expr.type,
              }),
            ),
          ],
          output: [
            locator,
            ...[...assigned, ...dependents].map((entry) => assignedOutput(entry.def)),
            ...oldRow.map(extra),
            ...passthrough.map(extra),
          ],
        };
  return snapshotReturningParameters(
    {
      rel: {
        op: "modify",
        id: builder.id(),
        kind: "update",
        tableId: table.id,
        usesRules:
          forTriggers ||
          builder.catalog.tables.some(
            (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
          ),
        deferGenerated: table.columns.some((def) => def.generatedSql !== null),
        input,
        assigned: [...assigned, ...dependents].map((entry) => entry.def.id),
        // A target row joined to several source rows is updated once, from the first (PostgreSQL).
        onRepeat: statement.from === undefined ? "error" : "first",
        uniqueTargets: statement.from === undefined,
        onConflict: null,
        returning: returning?.exprs ?? null,
        ...(oldRow.length === 0 ? {} : { oldRow: true }),
        ...(passthrough.length === 0 ? {} : { passthrough: passthrough.length }),
        output: outputColumns(returning?.columns ?? []),
      },
      columns: returning?.columns ?? [],
      tableId: table.id,
    },
    builder,
  );
}

export function lowerDelete(statement: Delete, builder: PlanBuilder): LoweredWrite {
  builder.catalogDeclarations?.(statement as unknown as CompiledQuery);
  const table = targetTable(statement.table, builder);
  if (statement.truncate === true)
    return lowerTruncate(table, builder, statement.restartIdentity === true);
  const prepared = prepareMutationSubqueries(
    table,
    statement.alias,
    statement.predicates,
    statement.from,
    builder,
    returnedOfSources(statement, table),
  );
  const target = targetRows(
    table,
    statement.alias,
    prepared.predicates,
    prepared.sources,
    builder,
    prepared.extraJoins,
  );
  validateDiscardedExists(prepared.discardedExists, target.scope, builder);
  const { returning, passthrough } = returningWithSources(
    statement,
    table,
    target,
    builder,
    prepared.returned,
  );
  const forTriggers = triggersNeedOldRow(builder.catalog, table.id, "delete", hasQueries(builder));
  const oldRow =
    returning === null && !forTriggers
      ? []
      : table.columns.map((def) => {
          const value = target.scope.column(
            `${statement.alias ?? entryName(table.name)}.${def.name}`,
          );
          if (value === undefined) throw new PlanningError(`column ${def.name} vanished`, "XX000");
          return value;
        });
  const built = target.build();
  const locatorType = { kind: "locator" as const, tableId: table.id };
  const input: Rel = {
    op: "project",
    id: builder.id(),
    input: built.rel,
    exprs: [
      built.place({ op: "column", index: target.locator, type: locatorType }),
      ...oldRow.map((typed) => built.place(typed.expr)),
      ...passthrough.map((typed) => built.place(typed.expr)),
    ],
    output: [
      { name: mint("locator"), type: locatorType, nullable: false },
      ...oldRow.map((typed, index) => ({
        name: mint("old", index),
        type: typed.expr.type,
        nullable: typed.nullable,
      })),
      ...passthrough.map((typed, index) => ({
        name: mint("passthrough", index + 1),
        type: typed.expr.type,
        nullable: typed.nullable,
      })),
    ],
  };
  return snapshotReturningParameters(
    {
      rel: {
        op: "modify",
        id: builder.id(),
        kind: "delete",
        tableId: table.id,
        usesRules:
          forTriggers ||
          builder.catalog.tables.some(
            (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
          ),
        deferGenerated: table.columns.some((def) => def.generatedSql !== null),
        input,
        assigned: [],
        onRepeat: statement.from === undefined ? "error" : "first",
        uniqueTargets: statement.from === undefined,
        onConflict: null,
        returning: returning?.exprs ?? null,
        ...(statement.predicates.length === 0 && statement.from === undefined && returning === null
          ? { everyRow: true }
          : {}),
        ...(oldRow.length === 0 ? {} : { oldRow: true }),
        ...(passthrough.length === 0 ? {} : { passthrough: passthrough.length }),
        output: outputColumns(returning?.columns ?? []),
      },
      columns: returning?.columns ?? [],
      tableId: table.id,
    },
    builder,
  );
}

/**
 * `statement` with an alias of its own for each entry of a subquery that a name of the target or the
 * source passes over (engine/alias-scopes.ts), as `prepareQuery` does for the other statements.
 */
function separateMergeAliases(
  statement: Merge,
  source: TableSource,
  target: TableSource,
  builder: PlanBuilder,
): Merge {
  const holds = ({ action, condition }: Merge["branches"][number]): boolean =>
    (condition !== undefined && containsSubquery(condition)) ||
    (action.kind === "insert" && action.values.some(containsSubquery)) ||
    (action.kind === "update" &&
      action.assignments.some(({ expression }) => containsSubquery(expression)));
  if (!containsSubquery(statement.on) && !statement.branches.some(holds)) return statement;
  const written: Expression[] = [];
  const read = (each: (expression: Expression) => Expression): Merge => ({
    ...statement,
    on: each(statement.on),
    branches: statement.branches.map((branch) => {
      const { action, condition } = branch;
      const when = condition === undefined ? {} : { condition: each(condition) };
      if (action.kind === "insert")
        return { ...branch, ...when, action: { ...action, values: action.values.map(each) } };
      if (action.kind !== "update") return { ...branch, ...when };
      const assignments = action.assignments.map(({ column: name, expression }) => ({
        column: name,
        expression: each(expression),
      }));
      return { ...branch, ...when, action: { ...action, assignments } };
    }) as Merge["branches"],
  });
  read((expression) => {
    written.push(expression);
    return expression;
  });
  const plan: CompiledQuery = {
    sql: "(merge)",
    base: source,
    joins: [crossJoinPlan(target)],
    select: written.map((expression, at) => ({ expression, alias: `m${String(at)}` })),
    predicates: [],
    groupBy: [],
    having: [],
    orderBy: [],
  };
  const { columns } = statementCatalog(builder.catalog, builder.ctes);
  const columnsOf = (name: string): readonly string[] | undefined => columns.get(name);
  // The names alone in an ON mean what it can see, or the outer row.
  const separated = qualifyCorrelatedReferences(
    separateAliases(bindCteScopes(plan, columnsOf), columnsOf),
    columns,
  );
  let at = 0;
  return read((expression) => separated.select[at++]?.expression ?? expression);
}

/**
 * MERGE (ir.ts `MergeSpec`): the source LEFT JOIN the target on the match condition, laid out as
 * [source columns…, target locator, target row in catalog order]. Each WHEN clause is a
 * `MergeAction` in order; values are assignment-cast to their columns, and values of earlier
 * columns are read as input columns (`width + i`, ir.ts), so generated columns never evaluate an
 * assigned value twice. A target row matched by two source rows is 21000 (`onRepeat: "error"`).
 */
export function lowerMerge(written: Merge, builder: PlanBuilder): LoweredWrite {
  const table = targetTable(written.table, builder);
  const { alias, table: name, sql, columnAliases } = written.source;
  const plain = columnAliases === undefined;
  const named = quoteSqlIdentifier(name ?? "");
  const source: TableSource =
    plain && name !== undefined && builder.catalog.tableByName(name) !== undefined
      ? { table: name, alias }
      : {
          table: mint("merge source"),
          alias,
          derived: prepareQuery(
            parseQuery(
              plain
                ? (sql ?? `SELECT * FROM ${named}`)
                : `SELECT * FROM ${sql === undefined ? named : `(${sql}\n)`} AS ${quoteSqlIdentifier(alias)}(${columnAliases.map(quoteSqlIdentifier).join(", ")})`,
              { nested: true },
            ),
            builder.catalog,
            { nested: true, ctes: builder.ctes },
          ),
        };
  markExplicitSourceAlias(source);
  const statement = separateMergeAliases(
    written,
    source,
    targetEntry(table, written.alias),
    builder,
  );
  const targetJoin: JoinPlan = {
    ...targetEntry(table, statement.alias),
    kind: "left",
    left: { kind: "literal", value: null },
    right: { kind: "literal", value: null },
    on: statement.on,
  };
  const from = lowerFrom(source, [targetJoin], builder, {
    locators: [1],
    fullRows: [0, 1],
    lowerBlock,
  });
  const scope = from.scope;
  const notMatchedScope = from.scopeOf(0);
  const state = builder.state;
  const sourceColumns = from.columnsOf(0);
  const read = from.tableRead(1);
  if (read === undefined) throw new PlanningError("MERGE target is not a table", "42809");
  const targetSource = from.sources[1] ?? -1;
  const width = sourceColumns.length + 1 + table.columns.length;
  // Input layout: source columns, locator, target row (catalog order).
  const layout: number[] = [
    ...sourceColumns.map((entry) => entry.index),
    from.locator(1),
    ...table.columns.map((def) => virtual(targetSource, read.use(def))),
  ];
  const condition = (expression: Expression | undefined, activeScope: Scope): ScalarExpr | null =>
    expression === undefined
      ? null
      : asBool(lowerExpression(expression, activeScope, state), state).expr;
  const typedActions = statement.branches.map((branch) => {
    const branchScope = branch.when === "matched" ? scope : notMatchedScope;
    const when = condition(branch.condition, branchScope);
    if (isMergeNothingAction(branch.action)) {
      return {
        when: branch.when === "matched" ? ("matched" as const) : ("notMatched" as const),
        condition: when,
        action: { kind: "nothing" as const },
      };
    }
    if (branch.when === "matched") {
      if (branch.action.kind === "delete")
        return { when: "matched" as const, condition: when, action: { kind: "delete" as const } };
      const assigned: Array<{ def: ColumnDef; value: Typed }> = [];
      for (const assignment of branch.action.assignments) {
        const def = columnNamed(table, assignment.column);
        if (
          def.generatedSql !== null ||
          (def.identityAlways === true && !isUpdateDefaultAssignment(assignment.expression))
        )
          throw generatedAssignmentError(def);
        const value = isUpdateDefaultAssignment(assignment.expression)
          ? defaultValue(def, state)
          : coerce(
              lowerExpression(assignment.expression, scope, state),
              def.type,
              "assignment",
              builder.parameters,
            );
        assigned.push({ def, value });
      }
      const order = new Map(assigned.map((entry, index) => [entry.def.id, index]));
      const dependents = dependentGenerated(
        table,
        new Set(order.keys()),
        (def) => ({
          expr: column(width + (order.get(def.id) ?? 0), def),
          nullable: true,
          big: false,
        }),
        (position, def) => ({
          expr: column(sourceColumns.length + 1 + position, def),
          nullable: true,
          big: def.type.kind === "int64",
        }),
        [table.name, statement.alias],
        builder,
      );
      return {
        when: "matched" as const,
        condition: when,
        action: {
          kind: "update" as const,
          assigned: [...assigned, ...dependents].map((entry) => entry.def.id),
          values: [
            ...assigned.map((entry) => ({ virtual: true, expr: entry.value.expr })),
            ...dependents.map((entry) => ({ virtual: false, expr: entry.value.expr })),
          ],
        },
      };
    }
    // Values without a column list fill the first columns, as in INSERT.
    const names =
      branch.action.columns.length > 0
        ? branch.action.columns
        : table.columns.slice(0, branch.action.values.length).map((def) => def.name);
    if (branch.action.values.length > names.length)
      throw new PlanningError("INSERT has more expressions than target columns", "42601");
    const supplied = new Map<number, Typed>();
    for (const [index, name] of names.entries()) {
      const def = columnNamed(table, name);
      const expression = branch.action.values[index];
      if (expression === undefined)
        throw new PlanningError("INSERT has more target columns than expressions", "42601");
      if (
        (def.generatedSql !== null || def.identityAlways === true) &&
        !isUpdateDefaultAssignment(expression)
      )
        throw new PlanningError(
          `cannot insert a non-DEFAULT value into column "${def.name}"`,
          "428C9",
        );
      if (def.generatedSql !== null) continue;
      supplied.set(
        def.id,
        isUpdateDefaultAssignment(expression)
          ? defaultValue(def, state)
          : coerce(
              lowerExpression(expression, notMatchedScope, state),
              def.type,
              "assignment",
              builder.parameters,
            ),
      );
    }
    const values: Array<{ virtual: boolean; expr: ScalarExpr }> = [];
    for (const [position, def] of table.columns.entries()) {
      if (def.generatedSql === null) {
        values.push({
          virtual: true,
          expr: (supplied.get(def.id) ?? defaultValue(def, state)).expr,
        });
        continue;
      }
      // An earlier column is read as an input column; a later one only if it is not volatile.
      const row = rowScope(table, [table.name, statement.alias], (other, otherDef) => {
        if (other < position)
          return { expr: column(width + other, otherDef), nullable: true, big: false };
        throw unsupported(
          "merge",
          `generated column ${def.name} reads the later column ${otherDef.name}`,
        );
      });
      values.push({ virtual: false, expr: generatedValue(def, row, state).expr });
    }
    return {
      when: "notMatched" as const,
      condition: when,
      action: { kind: "insert" as const, values },
    };
  });
  const built = from.build([]);
  const positions = new Map(built.layout.map((index, position) => [index, position]));
  const toInput = new Map(layout.map((index, position) => [index, position]));
  const place = (expr: ScalarExpr) =>
    mapColumns(expr, (index) => {
      const position = positions.get(index);
      if (position === undefined)
        throw new PlanningError(`column ${String(index)} vanished`, "XX000");
      return position;
    });
  const asInput = (expr: ScalarExpr) =>
    mapColumns(expr, (index) => {
      const position = toInput.get(index);
      if (position === undefined) {
        if (positions.has(index))
          throw unsupported("merge", "correlated or row-attached subquery in MERGE action");
        throw new PlanningError(`MERGE reads column ${String(index)} outside its input`, "XX000");
      }
      return position;
    });
  const locatorType = { kind: "locator" as const, tableId: table.id };
  const inputColumns: OutputColumn[] = [
    ...sourceColumns.map((entry) => ({
      name: entry.name,
      type: entry.typed.expr.type,
      nullable: entry.typed.nullable,
    })),
    { name: mint("locator"), type: locatorType, nullable: true },
    ...table.columns.map((def) => ({ name: def.name, type: def.type, nullable: true })),
  ];
  const input: Rel = {
    op: "project",
    id: builder.id(),
    input: built.rel,
    exprs: layout.map((index, position) =>
      place({ op: "column", index, type: inputColumns[position]?.type ?? locatorType }),
    ),
    output: inputColumns,
  };
  const rawActions = typedActions.map((action) => {
    const cond = action.condition === null ? null : asInput(action.condition);
    if (action.action.kind === "nothing")
      return { when: action.when, condition: cond, action: { kind: "nothing" as const } };
    if (action.action.kind === "delete")
      return { when: "matched" as const, condition: cond, action: { kind: "delete" as const } };
    const values = action.action.values.map((value) =>
      value.virtual ? asInput(value.expr) : value.expr,
    );
    return action.action.kind === "update"
      ? {
          when: "matched" as const,
          condition: cond,
          action: { kind: "update" as const, assigned: action.action.assigned, values },
        }
      : {
          when: "notMatched" as const,
          condition: cond,
          action: { kind: "insert" as const, values },
        };
  });
  // Snapshot any parameter/clock/initPlan references inside MERGE branch expressions into
  // trailing columns of the spooled input so MergeWriter needs no producer bindings.
  const mergeParams: Array<Extract<ScalarExpr, { op: "param" }>> = [];
  const mergeParamSlots = new Map<number, number>();
  const collectParams = (expr: ScalarExpr): void => {
    switch (expr.op) {
      case "param":
        if (!mergeParamSlots.has(expr.slot)) {
          mergeParamSlots.set(expr.slot, mergeParams.length);
          mergeParams.push(expr);
        }
        return;
      case "literal":
      case "column":
        return;
      case "cast":
        collectParams(expr.input);
        return;
      case "and":
      case "or":
      case "call":
        for (const arg of expr.args) collectParams(arg);
        return;
      case "compare":
      case "distinctFrom":
        collectParams(expr.left);
        collectParams(expr.right);
        return;
      case "not":
      case "isNull":
        collectParams(expr.arg);
        return;
      case "case":
        for (const branch of expr.branches) {
          collectParams(branch.when);
          collectParams(branch.then);
        }
        if (expr.otherwise !== null) collectParams(expr.otherwise);
        return;
      case "inList":
        collectParams(expr.arg);
        for (const item of expr.list) collectParams(item);
        return;
      case "like":
        collectParams(expr.arg);
        collectParams(expr.pattern);
        return;
    }
  };
  for (const action of rawActions) {
    if (action.condition !== null) collectParams(action.condition);
    if (action.action.kind === "update" || action.action.kind === "insert") {
      for (const value of action.action.values) collectParams(value);
    }
  }
  let finalInput = input;
  let actions = rawActions;
  if (mergeParams.length > 0) {
    const paramShift = mergeParams.length;
    const rewriteMergeExpr = (expr: ScalarExpr): ScalarExpr => {
      switch (expr.op) {
        case "param": {
          const offset = mergeParamSlots.get(expr.slot) ?? 0;
          return { op: "column", index: width + offset, type: expr.type };
        }
        case "column":
          return expr.index >= width ? { ...expr, index: expr.index + paramShift } : expr;
        case "literal":
          return expr;
        case "cast":
          return { ...expr, input: rewriteMergeExpr(expr.input) };
        case "and":
        case "or":
        case "call":
          return { ...expr, args: expr.args.map(rewriteMergeExpr) };
        case "compare":
        case "distinctFrom":
          return {
            ...expr,
            left: rewriteMergeExpr(expr.left),
            right: rewriteMergeExpr(expr.right),
          };
        case "not":
        case "isNull":
          return { ...expr, arg: rewriteMergeExpr(expr.arg) };
        case "case":
          return {
            ...expr,
            branches: expr.branches.map((branch) => ({
              when: rewriteMergeExpr(branch.when),
              then: rewriteMergeExpr(branch.then),
            })),
            otherwise: expr.otherwise === null ? null : rewriteMergeExpr(expr.otherwise),
          };
        case "inList":
          return {
            ...expr,
            arg: rewriteMergeExpr(expr.arg),
            list: expr.list.map(rewriteMergeExpr),
          };
        case "like":
          return {
            ...expr,
            arg: rewriteMergeExpr(expr.arg),
            pattern: rewriteMergeExpr(expr.pattern),
          };
      }
    };
    finalInput = {
      op: "project",
      id: builder.id(),
      input,
      exprs: [
        ...input.output.map((col, index): ScalarExpr => ({ op: "column", index, type: col.type })),
        ...mergeParams,
      ],
      output: [
        ...input.output,
        ...mergeParams.map((expr, index) => ({
          name: mint("returning parameter", index),
          type: expr.type,
          nullable: true,
        })),
      ],
    };
    actions = rawActions.map((action) => {
      const cond = action.condition === null ? null : rewriteMergeExpr(action.condition);
      if (action.action.kind === "nothing" || action.action.kind === "delete")
        return { ...action, condition: cond };
      return action.action.kind === "update"
        ? {
            when: "matched" as const,
            condition: cond,
            action: {
              kind: "update" as const,
              assigned: action.action.assigned,
              values: action.action.values.map(rewriteMergeExpr),
            },
          }
        : {
            when: "notMatched" as const,
            condition: cond,
            action: {
              kind: "insert" as const,
              values: action.action.values.map(rewriteMergeExpr),
            },
          };
    });
  }
  return {
    rel: {
      op: "modify",
      id: builder.id(),
      kind: "merge",
      tableId: table.id,
      usesRules: builder.catalog.tables.some(
        (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
      ),
      deferGenerated: table.columns.some((def) => def.generatedSql !== null),
      input: finalInput,
      assigned: [],
      onRepeat: "error",
      onConflict: null,
      returning: null,
      merge: { sourceColumns: sourceColumns.length, actions },
      output: [],
    },
    columns: [],
    tableId: table.id,
  };
}

/**
 * TRUNCATE: the `truncate` modify kind (ir.ts), which removes every row. A table another table's
 * foreign key references is refused as PostgreSQL refuses it without CASCADE (0A000).
 */
function lowerTruncate(
  table: TableDef,
  builder: PlanBuilder,
  restartIdentity: boolean,
): LoweredWrite {
  const referenced = builder.catalog.tables.find(
    (other) =>
      other.id !== table.id && other.foreignKeys.some((key) => key.parentTableId === table.id),
  );
  if (referenced !== undefined)
    throw new PlanningError(
      `cannot truncate a table referenced in a foreign key constraint: "${referenced.name}" references "${table.name}"`,
      "0A000",
    );
  builder.read(table);
  if (restartIdentity) builder.state.sequences = true;
  return {
    rel: {
      op: "modify",
      id: builder.id(),
      kind: "truncate",
      tableId: table.id,
      input: { op: "values", id: builder.id(), rows: [], output: [] },
      assigned: [],
      onRepeat: "error",
      onConflict: null,
      returning: null,
      ...(restartIdentity ? { restartIdentity: true } : {}),
      output: [],
    },
    columns: [],
    tableId: table.id,
  };
}

/**
 * A client batch write (`Lowerer.lowerWrite`): an `input` relation of the named columns, typed
 * as the table's columns, completed like INSERT. Upsert conflicts on the primary key and updates
 * the supplied non-key columns. Update and delete batches need a lookup join of the client rows
 * against the key index, which the IR does not have yet (`batchWrite`).
 */
export function lowerBatchWrite(
  shape: {
    readonly table: string;
    readonly op: "insert" | "upsert" | "update" | "delete";
    readonly names: readonly string[];
  },
  builder: PlanBuilder,
): LoweredWrite {
  if (shape.op === "update" || shape.op === "delete")
    throw unsupported("batchWrite", `${shape.op} batches (they need a lookup join)`);
  const table = targetTable(shape.table, builder);
  const targets = shape.names.map((name) => columnNamed(table, name));
  for (const def of targets)
    if (def.generatedSql !== null || def.identityAlways === true)
      throw new PlanningError(
        `cannot insert a non-DEFAULT value into column "${def.name}"`,
        "428C9",
      );
  const rows: Rel = {
    op: "input",
    id: builder.id(),
    output: targets.map((def) => ({ name: def.name, type: def.type, nullable: true })),
  };
  const input = completeRows(
    table,
    rows,
    (def) => {
      const position = targets.indexOf(def);
      return position === -1
        ? undefined
        : { expr: column(position, def), nullable: true, big: false };
    },
    builder,
  );
  let onConflict: Extract<Rel, { op: "modify" }>["onConflict"] = null;
  if (shape.op === "upsert") {
    const primary = table.indexes.find((index) => index.id === table.primaryKey);
    if (primary === undefined)
      throw new PlanningError(`table "${table.name}" has no primary key to upsert on`, "42P10");
    const width = table.columns.length;
    const supplied = table.columns.flatMap((def, position) =>
      targets.includes(def) && !primary.columnIds.includes(def.id)
        ? [{ def, value: { expr: column(width + position, def), nullable: true, big: false } }]
        : [],
    );
    onConflict = {
      arbiters: [primary.id],
      indexId: primary.id,
      action: "update",
      // The supplied columns, then the generated columns that read them.
      assignments: conflictAssignments(table, supplied, [table.name], builder),
      where: null,
    };
  }
  return {
    rel: {
      op: "modify",
      id: builder.id(),
      kind: onConflict === null ? "insert" : "upsert",
      tableId: table.id,
      usesRules: builder.catalog.tables.some(
        (t) => t.checks.length > 0 || t.columns.some((c) => c.generatedSql !== null),
      ),
      deferGenerated: table.columns.some((def) => def.generatedSql !== null),
      input,
      assigned: [],
      onRepeat: "error",
      onConflict,
      returning: null,
      output: [],
    },
    columns: [],
    tableId: table.id,
  };
}

/** For CREATE TABLE AS: the INSERT … SELECT text that fills the new table. */
export function insertSelectText(
  table: string,
  columns: readonly string[],
  querySql: string,
): string {
  const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;
  return `INSERT INTO ${quote(table)} (${columns.map(quote).join(", ")}) ${querySql}`;
}
