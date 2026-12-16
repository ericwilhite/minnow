/**
 * DDL statements to access/ `CatalogChange`s (lower/lowerer.ts `LoweredDdl`). Column types come
 * from declared names (lower/columns.ts, C5, R17.4); defaults, CHECKs and generated columns are
 * stored as the front end's SQL text and type-checked here, against the table being defined, so
 * a bad default fails at CREATE time as in PostgreSQL. IF [NOT] EXISTS is decided against the
 * catalog version being lowered against: a no-op is `change: null`.
 */
import type {
  CatalogChange,
  ForeignKeyAction,
  CatalogView,
  InputExpressionDependencies,
  ColumnDef,
  TableDef,
  TableInput,
} from "../access/catalog.js";
import { normalizeSqlDomainValue } from "../../engine/sql-domains.js";
import {
  decimalLiteral,
  floatLiteral,
  integerLiteralValue,
  isNullLiteral,
  nullLiteral,
  numericSpecialLiteral,
  timestampLiteral,
} from "./literals.js";
import { timestampFromDate } from "../temporal.js";
import type { CompiledStatement, ForeignKeyDefinition } from "../../engine/query.js";
import { compileNativeCheckExpression, compileWithDeclaredTypes } from "../../engine/query.js";
import { identityOptionsText } from "../../engine/catalog-ddl-sources.js";
import type { ColumnDefault, SimpleDataType, SqlDomain } from "../../storage/types.js";
import { dateMilliseconds } from "../../date-value.js";
import { defaultLiteralSql, defaultSourceOf } from "../access/catalog-default-source.js";
import {
  ENUM_LABEL_LIMIT,
  ENUM_LABEL_BYTES,
  applyDecimalTypmod,
  decimalToFloat,
  floatToDecimal,
  type PhysicalType,
  type SqlTypeDescriptor,
} from "../types.js";
import { alwaysIdentity, foreignKeyActions } from "../../engine/catalog-ddl-sources.js";
import type { ScalarExpr } from "../ir/ir.js";
import type { NativeStatement } from "./statements.js";
import { builtInCatalogType } from "./catalog-type-names.js";
import { utf8Length } from "../vector/varlen.js";
import { coefficientAt, scaleAt, specialAt, type FlatVector } from "../vector/vector.js";
import { INT128_MAX, INT128_MIN } from "../vector/int128.js";
import { UnsupportedPlanError } from "../errors.js";
import { coerce, ParameterTypes } from "./coerce.js";
import { declaredColumnType, type FrontEndColumn } from "./columns.js";
import { PlanningError, unsupported } from "./errors.js";
import { NUL } from "../../engine/minted-names.js";
import { identifierSource } from "../../engine/identifier-sources.js";
import { minimallyQuoteSqlIdentifier } from "../../engine/sql-quote.js";
import { lowerExpression, type ExpressionState } from "./expressions.js";
import {
  defaultValue,
  generatedValue,
  lowerTableRules,
  ruleReferences,
  ruleDependencies,
  tableRowScope,
} from "./rules.js";
import { tableUsesObject } from "../access/catalog-dependencies.js";

type CreateTable = Extract<CompiledStatement, { kind: "create-table" }>;

/** A CREATE TABLE as SQL compiles it, or as the schema DSL declares it (`CreateTableInput`). */
export interface TableDefinition {
  readonly name: string;
  readonly managed?: boolean;
  readonly columns: readonly FrontEndColumn[];
  readonly checks?: ReadonlyArray<{ readonly name: string; readonly sql: string }>;
  readonly foreignKeys?: readonly ForeignKeyDefinition[];
  readonly uniqueKey?: string;
  readonly compositePrimaryKey?: readonly string[];
  readonly uniqueConstraints?: ReadonlyArray<{
    readonly name: string;
    readonly columns: readonly string[];
  }>;
}

export function defaultSqlOf(value: ColumnDefault | undefined, _column: string): string | null {
  void _column;
  if (value === undefined) return null;
  if (value.kind === "autoincrement") return null; // The owned sequence is declared separately.
  return value.kind === "literal" ? defaultLiteralSql(value.value) : value.sql;
}

/**
 * The declared descriptor of a schema-DSL column, which names no SQL type: `column.integer()` is
 * INTEGER and `column.number()` DOUBLE PRECISION (R17.3).
 */
function withSchemaWidths(column: FrontEndColumn): FrontEndColumn {
  if (
    column.type !== "number" ||
    column.sqlDomain !== undefined ||
    column.declaredTypeName !== undefined
  )
    return column;
  return { ...column, declaredTypeName: column.integer === true ? "integer" : "double precision" };
}

function positionsOf(
  names: readonly string[],
  columns: ReadonlyArray<{ readonly name: string }>,
  what: string,
): number[] {
  return names.map((name) => {
    const position = columns.findIndex((column) => column.name === name);
    if (position === -1)
      throw new PlanningError(`column "${name}" named in ${what} does not exist`, "42703");
    return position;
  });
}

function checkColumns(
  sql: string,
  name: string,
  columns: ReadonlyArray<{ readonly name: string }>,
): number[] {
  const expression = compileWithDeclaredTypes(() => compileNativeCheckExpression(sql, name));
  const names = [...new Set(ruleReferences(expression).map((reference) => reference.name))];
  return positionsOf(names, columns, `CHECK ${name}`);
}

function foreignKeyInput(
  key: ForeignKeyDefinition,
  definition: TableDefinition,
  columns: ReadonlyArray<{ readonly name: string }>,
  catalog: CatalogView,
): TableInput["foreignKeys"][number] {
  if (key.parentTable === definition.name) {
    const primary =
      definition.compositePrimaryKey ??
      (definition.uniqueKey === undefined ? null : [definition.uniqueKey]);
    const names =
      key.parentColumns ?? (key.parentColumn === undefined ? primary : [key.parentColumn]);
    const same = (columns: readonly string[] | null) =>
      names !== null &&
      columns !== null &&
      names.length === columns.length &&
      names.every((name, i) => name === columns[i]);
    const unique = definition.uniqueConstraints?.find((key) => same(key.columns));
    if (names === null || (!same(primary) && unique === undefined))
      throw new PlanningError(
        `there is no unique constraint matching given keys for referenced table "${definition.name}"`,
        "42830",
      );
    if (names.length !== (key.columns ?? [key.column]).length)
      throw new PlanningError(
        "number of referencing and referenced columns for foreign key disagree",
        "42830",
      );
    return {
      name: key.name,
      parentTableId: "self",
      parentIndexId: same(primary) ? "primary" : { unique: unique?.name ?? "" },
      ...referenceActions(key),
      enforced: key.enforced !== false,
      columns: positionsOf(key.columns ?? [key.column], columns, `foreign key ${key.name}`),
    };
  }
  const parent = catalog.tableByName(key.parentTable);
  if (parent === undefined)
    throw new PlanningError(`relation "${key.parentTable}" does not exist`, "42P01");
  const childNames = key.columns ?? [key.column];
  const parentIds =
    key.parentColumns !== undefined || key.parentColumn !== undefined
      ? positionsOf(
          key.parentColumns ?? [key.parentColumn ?? ""],
          parent.columns,
          `foreign key ${key.name}`,
        ).map((position) => parent.columns[position]?.id ?? -1)
      : (parent.indexes.find((index) => index.id === parent.primaryKey)?.columnIds ?? []);
  const parentIndex = parent.indexes.find(
    (index) =>
      index.unique &&
      index.columnIds.length === parentIds.length &&
      index.columnIds.every((id, position) => id === parentIds[position]),
  );
  if (parentIndex === undefined)
    throw new PlanningError(
      `there is no unique constraint matching given keys for referenced table "${parent.name}"`,
      "42830",
    );
  return {
    name: key.name,
    parentTableId: parent.id,
    parentIndexId: parentIndex.id,
    ...referenceActions(key),
    enforced: key.enforced !== false,
    columns: positionsOf(childNames, columns, `foreign key ${key.name}`),
  };
}

/** Shared public DTO retains legacy aliases; native provenance preserves the exact clauses. */
function referenceActions(key: ForeignKeyDefinition) {
  const source = foreignKeyActions(key);
  const normalize = (s: string): ForeignKeyAction => {
    if (s === "set null") return "setNull";
    if (s === "set default") return "setDefault";
    if (s === "no action") return "noAction";
    if (s === "restrict" || s === "cascade") return s;
    throw new PlanningError("invalid foreign-key action provenance", "XX000");
  };
  return {
    onDelete: normalize(source?.onDelete ?? key.onDelete),
    onUpdate:
      source?.onUpdate === undefined || source.onUpdate === "follow"
        ? ("follow" as const)
        : normalize(source.onUpdate),
  };
}

/** A compiled CREATE TABLE as a table definition. */
function tableDefinition(statement: CreateTable): TableDefinition {
  return {
    name: statement.table,
    columns: statement.columns,
    ...(statement.managed === undefined ? {} : { managed: statement.managed }),
    ...(statement.checks === undefined ? {} : { checks: statement.checks }),
    ...(statement.foreignKeys === undefined ? {} : { foreignKeys: statement.foreignKeys }),
    ...(statement.uniqueKey === undefined ? {} : { uniqueKey: statement.uniqueKey }),
    ...(statement.compositePrimaryKey === undefined
      ? {}
      : { compositePrimaryKey: statement.compositePrimaryKey }),
    ...(statement.uniqueConstraints === undefined
      ? {}
      : { uniqueConstraints: statement.uniqueConstraints }),
  };
}

/**
 * A schema-DSL name reaches the catalog without SQL text, so it gets the tokenizer's refusal of
 * NUL here: no catalog name can then equal a name the engine mints (`mint`, #109).
 */
export function schemaName(name: string): string {
  if (name.includes(NUL))
    throw new PlanningError("Unsupported character in a name: U+0000", "0A000");
  return name;
}

/** Validates SERIAL / IDENTITY options and returns the column's owned-sequence spec, if any. */
function identityColumnSpec(
  front: FrontEndColumn,
  type: PhysicalType,
  source: "sql" | "schema",
  tableName: string,
  tableQuoted?: boolean,
  columnQuoted?: boolean,
): {
  readonly identity?: NonNullable<TableInput["columns"][number]["identity"]>;
  readonly autoIncrement?: true;
  readonly identityAlways?: true;
} {
  if (front.defaultValue?.kind !== "autoincrement") return {};
  if (source === "sql" && type.kind !== "int32" && type.kind !== "int64")
    throw new PlanningError("identity column type must be smallint, integer, or bigint", "22023");
  const idOpts = parseIdentityOptionsText(identityOptionsText(front.defaultValue));
  const idIncrement = idOpts?.increment ?? 1n;
  const idStart = idOpts?.start ?? (idIncrement > 0n ? 1n : -1n);
  if (idIncrement === 0n) throw new PlanningError("INCREMENT must not be zero", "22023");
  if (idOpts !== undefined) {
    const INT64_MIN = -(1n << 63n);
    const INT64_MAX = (1n << 63n) - 1n;
    if (
      (idOpts.start !== undefined && (idOpts.start < INT64_MIN || idOpts.start > INT64_MAX)) ||
      (idOpts.increment !== undefined &&
        (idOpts.increment < INT64_MIN || idOpts.increment > INT64_MAX))
    )
      throw new PlanningError("bigint out of range", "22003");
    const bounds =
      type.kind === "int32"
        ? type.bits === 16
          ? { min: -32768n, max: 32767n }
          : { min: -2147483648n, max: 2147483647n }
        : { min: -(1n << 63n), max: (1n << 63n) - 1n };
    const min = idIncrement > 0n ? 1n : bounds.min;
    const max = idIncrement > 0n ? bounds.max : -1n;
    if (idStart < min)
      throw new PlanningError(
        `START value (${String(idStart)}) cannot be less than MINVALUE (${String(min)})`,
        "22023",
      );
    if (idStart > max)
      throw new PlanningError(
        `START value (${String(idStart)}) cannot be greater than MAXVALUE (${String(max)})`,
        "22023",
      );
  }
  return {
    identity: {
      start: idStart,
      increment: idIncrement,
      ...(source === "sql" && (tableQuoted !== undefined || columnQuoted !== undefined)
        ? {
            sequenceTableName: tableQuoted === true ? tableName : tableName.toLowerCase(),
            sequenceColumnName: columnQuoted === true ? front.name : front.name.toLowerCase(),
          }
        : {}),
    },
    ...(source === "schema" ? { autoIncrement: true as const } : {}),
    ...(alwaysIdentity(front.defaultValue) ? { identityAlways: true as const } : {}),
  };
}

/** A table definition as the next catalog's `TableInput`. */
export function tableInput(
  definition: TableDefinition,
  catalog: CatalogView,
  source: "sql" | "schema",
  quotedIdentifiers?: readonly boolean[],
): TableInput {
  if (source === "schema")
    for (const name of [
      definition.name,
      ...definition.columns.map((column) => column.name),
      ...(definition.checks ?? []).map((check) => check.name),
      ...(definition.foreignKeys ?? []).map((key) => key.name),
      ...(definition.uniqueConstraints ?? []).map((constraint) => constraint.name),
    ])
      schemaName(name);
  const columns = definition.columns.map((raw, colIndex) => {
    const front = source === "schema" ? withSchemaWidths(raw) : raw;
    const { type, declared } = declaredColumnType(
      front,
      `${definition.name}.${front.name}`,
      catalog,
    );
    if (source === "schema" && front.defaultValue !== undefined)
      validateSchemaColumnDefault(
        {
          ...front,
          nullable: front.nullable === true,
          isUniqueKey:
            definition.uniqueKey === front.name ||
            (definition.compositePrimaryKey?.length === 1 &&
              definition.compositePrimaryKey[0] === front.name),
        },
        front.defaultValue,
      );
    const namedType = type.kind === "enum" ? catalog.typeByName(type.name) : undefined;
    const defaultSource = defaultSourceOf(front.defaultValue);
    const identitySpec = identityColumnSpec(
      front,
      type,
      source,
      definition.name,
      quotedIdentifiers?.[0],
      quotedIdentifiers?.[colIndex + 1],
    );
    return {
      name: front.name,
      type,
      declared,
      nullable: front.nullable === true,
      defaultSql: defaultSqlOf(front.defaultValue, front.name),
      ...(defaultSource === undefined ? {} : { defaultSource }),
      generatedSql: front.generatedValue?.sql ?? null,
      identitySequence: null,
      missing: missingValue(front, type, catalog),
      ...backfillMetadata(front.backfill, type),
      ...identitySpec,
      ...(namedType === undefined ? {} : { typeId: namedType.id }),
      ...(front.enumValues === undefined ? {} : { allowedValues: front.enumValues }),
    };
  });
  if (new Set(columns.map((column) => column.name)).size !== columns.length)
    throw new PlanningError(
      `column specified more than once in table "${definition.name}"`,
      "42701",
    );
  const primary =
    definition.compositePrimaryKey ??
    (definition.uniqueKey === undefined ? null : [definition.uniqueKey]);
  const primaryKey = primary === null ? null : positionsOf(primary, columns, "PRIMARY KEY");
  for (const position of primaryKey ?? []) {
    const column = columns[position];
    if (column !== undefined) column.nullable = false;
  }
  const input: TableInput = {
    name: definition.name,
    ...(definition.managed === undefined ? {} : { managed: definition.managed }),
    columns,
    primaryKey,
    unique: (definition.uniqueConstraints ?? []).map((constraint) => ({
      name: constraint.name,
      columns: positionsOf(constraint.columns, columns, `UNIQUE ${constraint.name}`),
    })),
    foreignKeys: (definition.foreignKeys ?? []).map((key) =>
      foreignKeyInput(key, definition, columns, catalog),
    ),
    checks: (definition.checks ?? []).map((check) => ({
      name: check.name,
      conditionSql: check.sql,
      columns: checkColumns(check.sql, check.name, columns),
    })),
  };
  return validateRules(input, catalog);
}

/**
 * Type-checks the defaults, CHECKs and generated columns of a table about to exist, by lowering
 * its rules against a provisional definition (ids are positions).
 */
export function validateRules(input: TableInput, catalog: CatalogView): TableInput {
  const provisional: TableDef = {
    id: -1,
    name: input.name,
    schemaVersion: 0,
    columns: input.columns.map(
      ({ defaultDependencies: _d, generatedDependencies: _g, ...column }, position) => {
        void _d;
        void _g;
        return {
          ...column,
          // Provisional identity is positional for EVERY column; mixing stable IDs with
          // positions lets a newly added column collide with an existing column's ID.
          id: position,
        };
      },
    ),
    primaryKey: null,
    indexes: [],
    foreignKeys: [],
    checks: input.checks.map((check, position) => ({
      id: check.id ?? position,
      name: check.name,
      conditionSql: check.conditionSql,
      columnIds: check.columns,
    })),
  };
  for (const column of provisional.columns)
    if (column.generatedSql !== null && column.defaultSql !== null)
      throw new PlanningError(
        `both default and generation expression specified for column "${column.name}"`,
        "42601",
      );
  const loweredRules = lowerTableRules(provisional, catalog);
  // PostgreSQL: a generation expression must be immutable (42P17; review finding 6): no volatile
  // function, sequence or statement clock.
  const scope = tableRowScope(provisional);
  for (const column of provisional.columns) {
    if (column.generatedSql === null) continue;
    const reads = { clock: false };
    const state: ExpressionState = {
      parameters: new ParameterTypes(0),
      catalog,
      clock: () => {
        reads.clock = true;
        return 0;
      },
      volatile: false,
      sequences: false,
    };
    generatedValue(column, scope, state);
    if (state.volatile || state.stable || state.sequences || reads.clock)
      throw new PlanningError(
        `generation expression for column "${column.name}" is not immutable`,
        "42P17",
      );
  }
  const dependencies = (expr: ScalarExpr, sql?: string): InputExpressionDependencies => {
    const columns = new Set<number>(),
      sequences = new Set<number>();
    const visit = (value: unknown): void => {
      if (typeof value !== "object" || value === null) return;
      const node = value as ScalarExpr;
      if (node.op === "literal") return;
      if (node.op === "column") {
        columns.add(node.index);
        return;
      }
      if (node.op === "call" && ["nextval", "currval", "setval"].includes(node.fn)) {
        const id = node.args[0] && integerLiteralValue(node.args[0]);
        if (id !== null && id !== undefined) sequences.add(Number(id));
      }
      for (const [key, child] of Object.entries(value)) if (key !== "type") visit(child);
    };
    visit(expr);
    const source = sql === undefined ? undefined : ruleDependencies(sql, catalog);
    for (const reference of source?.references ?? []) {
      const position = provisional.columns.findIndex((column) => column.name === reference.name);
      if (position < 0)
        throw new PlanningError(`column "${reference.name}" does not exist`, "42703");
      columns.add(position);
    }
    for (const id of source?.sequenceIds ?? []) sequences.add(id);
    return {
      dialectVersion: 1,
      columns: [...columns].sort((a, b) => a - b),
      sequenceIds: [...sequences].sort((a, b) => a - b),
      ...(source?.typeIds.length ? { typeIds: source.typeIds } : {}),
    };
  };
  return {
    ...input,
    columns: input.columns.map((column, i) => {
      const id = provisional.columns[i]?.id;
      const generated = loweredRules.generated.find((rule) => rule.columnId === id);
      const value = loweredRules.defaults?.find((rule) => rule.columnId === id);
      const { defaultDependencies: _default, generatedDependencies: _generated, ...rest } = column;
      void _default;
      void _generated;
      return {
        ...rest,
        ...(generated === undefined
          ? {}
          : {
              generatedDependencies: dependencies(generated.expr, column.generatedSql ?? undefined),
            }),
        ...(value === undefined
          ? {}
          : { defaultDependencies: dependencies(value.expr, column.defaultSql ?? undefined) }),
      };
    }),
    checks: input.checks.map((check, i) => {
      const rule = loweredRules.checks[i];
      return rule === undefined
        ? check
        : { ...check, dependencies: dependencies(rule.condition, check.conditionSql) };
    }),
  };
}

/** The table's current definition as a `TableInput` (every entry keeps its id). */
export function currentInput(
  table: TableDef,
  kept = table.columns,
): {
  columns: Array<TableInput["columns"][number]>;
  input: Omit<TableInput, "columns">;
} {
  const position = (id: number) => {
    const index = kept.findIndex((column) => column.id === id);
    if (index < 0) throw new PlanningError("cannot remove a referenced column", "2BP01");
    return index;
  };
  const primary = table.indexes.find((index) => index.id === table.primaryKey);
  const inputDependencies = (
    deps: import("../access/catalog.js").ExpressionDependencies,
  ): InputExpressionDependencies => ({
    dialectVersion: deps.dialectVersion,
    columns: deps.columnIds.map(position),
    sequenceIds: deps.sequenceIds,
    ...(deps.typeIds === undefined ? {} : { typeIds: deps.typeIds }),
  });
  return {
    columns: kept.map((column) => {
      const { defaultDependencies, generatedDependencies, ...rest } = column;
      return {
        ...rest,
        ...(defaultDependencies === undefined
          ? {}
          : { defaultDependencies: inputDependencies(defaultDependencies) }),
        ...(generatedDependencies === undefined
          ? {}
          : { generatedDependencies: inputDependencies(generatedDependencies) }),
      };
    }),
    input: {
      name: table.name,
      ...(table.managed === undefined ? {} : { managed: table.managed }),
      primaryKey: primary === undefined ? null : primary.columnIds.map(position),
      unique: table.indexes
        .filter((index) => index.role === "unique")
        .map((index) => ({
          id: index.id,
          name: index.name,
          columns: index.columnIds.map(position),
        })),
      foreignKeys: table.foreignKeys.map((key) => ({
        id: key.id,
        name: key.name,
        parentTableId: key.parentTableId,
        parentIndexId: key.parentIndexId,
        onDelete: key.onDelete,
        onUpdate: key.onUpdate,
        enforced: key.enforced,
        columns: key.columnIds.map(position),
      })),
      checks: table.checks.map((check) => ({
        id: check.id,
        name: check.name,
        conditionSql: check.conditionSql,
        columns: check.columnIds.map(position),
        ...(check.dependencies === undefined
          ? {}
          : { dependencies: inputDependencies(check.dependencies) }),
      })),
    },
  };
}

function rulesState(catalog: CatalogView): ExpressionState {
  return {
    parameters: new ParameterTypes(0),
    catalog,
    clock: () => 0,
    volatile: false,
    sequences: false,
  };
}

/** Source metadata cannot live in a SQL integer vector, whose zero has no sign. */
export function backfillMetadata(
  value: unknown,
  type: PhysicalType,
): { backfillNegativeZero?: true } {
  return Object.is(value, -0) && (type.kind === "int32" || type.kind === "int64")
    ? { backfillNegativeZero: true }
    : {};
}

/** Frozen API/ALTER backfill, never the current insert default. Runtime-only casts refuse. */
export function missingValue(
  column: FrontEndColumn,
  type: PhysicalType,
  catalog: CatalogView,
): FlatVector | null {
  if (column.backfill === undefined) return null;
  if (column.generatedValue !== undefined)
    throw new PlanningError(
      `A generated column cannot also have a backfill: ${column.name}`,
      "42601",
    );
  // Validation uses resolved enum labels; the front end leaves a named type's labels empty.
  // Domain normalizers return the old engine's tagged representation, which is never a
  // native literal. Keep the source spelling for native coercion after validating it.
  if (type.kind !== "decimal") {
    const target =
      type.kind === "enum" && column.sqlDomain?.kind === "enum"
        ? { ...column, sqlDomain: { ...column.sqlDomain, values: [...type.labels] } }
        : column;
    const raw = column.backfill;
    if (target.sqlDomain !== undefined) {
      if (normalizeSqlDomainValue(target.sqlDomain, raw) === null)
        throw new TypeError(`Backfill cannot be NULL: ${target.name}`);
    } else {
      const valid =
        target.type === "datetime"
          ? raw instanceof Date && Number.isFinite(dateMilliseconds(raw))
          : target.type === "number"
            ? typeof raw === "number" &&
              Number.isFinite(raw) &&
              (target.integer !== true || Number.isSafeInteger(raw))
            : typeof raw === target.type;
      if (!valid) throw new TypeError(`Backfill does not fit column: ${target.name}`);
      if (
        target.enumValues !== undefined &&
        typeof raw === "string" &&
        !target.enumValues.includes(raw)
      ) {
        throw new TypeError(`Backfill must be one of the enum values: ${target.name}`);
      }
    }
  }
  const value = column.backfill;
  // API numbers are already Float64 values, not SQL NUMERIC spellings. Preserve their
  // declared physical type without requiring a runtime cast of a fabricated SQL literal.
  if (typeof value === "number" && type.kind === "float64") {
    const literal = floatLiteral(value, type);
    if (literal.op === "literal") return literal.value;
  }
  if (value instanceof Date && type.kind === "timestamp") {
    const literal = timestampLiteral(timestampFromDate(value), type.zoned);
    if (literal.op === "literal") return literal.value;
  }
  const state = rulesState(catalog);
  const typed = coerce(
    lowerExpression({ kind: "literal", value }, { column: () => undefined }, state),
    type,
    "assignment",
    state.parameters,
  );
  const expr = type.kind === "decimal" ? foldNumericBackfill(typed.expr) : typed.expr;
  if (expr.op !== "literal")
    throw unsupported(
      "alterTable",
      `ADD COLUMN ${column.name} with a constant default of type ${type.kind}`,
    );
  return storableMissingValue(expr.value);
}

/** An ALTER default that is a numeric constant (possibly signed or cast) can be frozen in the
 * catalog. Leave other expressions to the existing runtime default path. */
function foldNumericBackfill(expr: ScalarExpr): ScalarExpr {
  const type = expr.type;
  if (type.kind !== "decimal" && type.kind !== "float32" && type.kind !== "float64") return expr;
  const operand =
    expr.op === "cast"
      ? expr.input
      : expr.op === "call" && expr.fn === "neg"
        ? expr.args[0]
        : undefined;
  if (operand === undefined) return expr;
  const negative = expr.op === "call";
  const input = foldNumericBackfill(operand);
  if (input.op !== "literal") return expr;
  if (isNullLiteral(input)) return nullLiteral(type);
  const data = input.value.data;
  const decimal = data.layout === "decimal" ? data : null;
  const float = data.layout === "f32" || data.layout === "f64" ? (data.values[0] ?? 0) : undefined;
  const special =
    decimal !== null
      ? specialAt(decimal, 0)
      : float === undefined || Number.isFinite(float)
        ? 0
        : Number.isNaN(float)
          ? 1
          : float > 0
            ? 2
            : 3;
  const coefficient = decimal === null ? integerLiteralValue(input) : coefficientAt(decimal, 0);
  const scale = decimal === null ? 0 : scaleAt(decimal, 0);
  if (type.kind !== "decimal") {
    if (float === undefined && coefficient === null) return expr;
    const value =
      special === 1
        ? NaN
        : special === 2
          ? Infinity
          : special === 3
            ? -Infinity
            : (float ?? decimalToFloat(coefficient ?? 0n, scale));
    const rounded = type.kind === "float32" ? Math.fround(value) : value;
    if (special === 0 && !Number.isFinite(rounded))
      throw new PlanningError("value out of range: overflow", "22003");
    if (special === 0 && rounded === 0 && (float === undefined ? coefficient !== 0n : float !== 0))
      throw new PlanningError("value out of range: underflow", "22003");
    return floatLiteral(negative ? -rounded : rounded, type);
  }
  if (special === 1) return numericSpecialLiteral("NaN", type);
  if (special === 2 || special === 3) {
    if (type.precision !== null) throw new PlanningError("numeric field overflow", "22003");
    return numericSpecialLiteral((special === 2) !== negative ? "Infinity" : "-Infinity", type);
  }
  const numeric =
    float !== undefined
      ? floatToDecimal(float, data.layout === "f32" ? 6 : 15)
      : coefficient !== null
        ? { coefficient, scale }
        : null;
  if (numeric === null) return expr;
  const rounded = applyDecimalTypmod(
    negative ? -numeric.coefficient : numeric.coefficient,
    numeric.scale,
    type.scale,
    type.precision === null ? null : 10n ** BigInt(type.precision),
  );
  if (rounded === null) throw new PlanningError("numeric field overflow", "22003");
  return decimalLiteral(
    rounded,
    type.scale === null ? numeric.scale : Math.max(0, type.scale),
    type,
  );
}

function storableMissingValue(missing: FlatVector): FlatVector {
  // A NUMERIC past 128 bits (only a wide coefficient can be) has no stored form yet
  // (write/columns.ts): refused here, as the memtable refuses it, before any row reads it.
  const data = missing.data;
  if (data.layout === "decimal" && data.coefficients.repr === "wide") {
    const coefficient = data.coefficients.values[0] ?? 0n;
    if (coefficient < INT128_MIN || coefficient > INT128_MAX)
      throw new UnsupportedPlanError(
        "storing a NUMERIC value whose digits, without the decimal point, pass 2^127 − 1 (39 digits)",
        { construct: "numeric-past-128-bits" },
      );
  }
  return missing;
}

export interface DdlResult {
  readonly change: CatalogChange | null;
  readonly followUp: string | null;
}

const NO_OP: DdlResult = { change: null, followUp: null };

function existingTable(catalog: CatalogView, name: string): TableDef {
  const table = catalog.tableByName(name);
  if (table === undefined) throw new PlanningError(`relation "${name}" does not exist`, "42P01");
  return table;
}

export function relationExists(catalog: CatalogView, name: string): boolean {
  return (
    catalog.tableByName(name) !== undefined ||
    catalog.views.some((view) => view.name === name) ||
    catalog.sequences.some((sequence) => sequence.name === name) ||
    catalog.tables.some((table) => table.indexes.some((index) => index.name === name))
  );
}

/** One DDL statement (anything `classifyStatement` calls `ddl` except CREATE TABLE AS). */
export function lowerDdl(statement: NativeStatement, catalog: CatalogView): DdlResult {
  switch (statement.kind) {
    case "drop-sequence": {
      const sequence = catalog.sequences.find((sequence) => sequence.name === statement.name);
      if (!sequence) {
        if (statement.ifExists) return NO_OP;
        throw new PlanningError(`sequence "${statement.name}" does not exist`, "42P01");
      }
      if (
        sequence.ownedBy !== null ||
        catalog.tables.some((table) => tableUsesObject(table, "sequence", sequence.id)) ||
        catalog.views.some((view) =>
          view.dependencies?.some((dep) => dep.kind === "sequence" && dep.objectId === sequence.id),
        )
      )
        throw new PlanningError(
          `cannot drop sequence ${sequence.name} because other objects depend on it`,
          "2BP01",
        );
      return { change: { kind: "dropSequence", sequenceId: sequence.id }, followUp: null };
    }
    case "drop-type": {
      const type = catalog.typeByName(statement.name);
      if (!type) {
        if (statement.ifExists) return NO_OP;
        throw new PlanningError(`type "${statement.name}" does not exist`, "42704");
      }
      if (
        catalog.tables.some((table) => tableUsesObject(table, "type", type.id, type.name)) ||
        catalog.views.some((view) =>
          view.dependencies?.some((dep) => dep.kind === "type" && dep.objectId === type.id),
        )
      )
        throw new PlanningError(
          `cannot drop type ${type.name} because other objects depend on it`,
          "2BP01",
        );
      return { change: { kind: "dropType", typeId: type.id }, followUp: null };
    }
    case "create-table": {
      if (relationExists(catalog, statement.table)) {
        if (statement.ifNotExists === true && catalog.tableByName(statement.table) !== undefined)
          return NO_OP;
        throw new PlanningError(`relation "${statement.table}" already exists`, "42P07");
      }
      return {
        change: {
          kind: "createTable",
          table: tableInput(
            tableDefinition(statement),
            catalog,
            "sql",
            identifierSource(statement)?.quoted,
          ),
        },
        followUp: null,
      };
    }
    case "add-column": {
      const table = existingTable(catalog, statement.table);
      const front = statement.column;
      if (table.columns.some((column) => column.name === front.name)) {
        if (statement.ifNotExists === true) return NO_OP;
        throw new PlanningError(
          `column "${front.name}" of relation "${table.name}" already exists`,
          "42701",
        );
      }
      if (front.generatedValue !== undefined)
        throw new PlanningError(
          "ALTER TABLE cannot add a generated column without rewriting existing rows",
          "0A000",
        );
      const { type, declared } = declaredColumnType(front, `${table.name}.${front.name}`, catalog);
      const { columns, input } = currentInput(table);
      const namedType = type.kind === "enum" ? catalog.typeByName(type.name) : undefined;
      const defaultSource = defaultSourceOf(front.defaultValue);
      const quoted = identifierSource(statement)?.quoted;
      const identitySpec = identityColumnSpec(front, type, "sql", table.name, true, quoted?.[1]);
      const added = {
        name: front.name,
        type,
        declared,
        nullable: front.nullable === true,
        defaultSql: defaultSqlOf(front.defaultValue, front.name),
        ...(defaultSource === undefined ? {} : { defaultSource }),
        generatedSql: null,
        identitySequence: null,
        ...identitySpec,
        ...backfillMetadata(front.backfill, type),
        ...(namedType === undefined ? {} : { typeId: namedType.id }),
      };
      let missing: FlatVector | null;
      if (type.kind === "decimal" && added.defaultSql !== null) {
        const expr = foldNumericBackfill(defaultValue(added, rulesState(catalog)).expr);
        missing =
          expr.op === "literal" && !isNullLiteral(expr) ? storableMissingValue(expr.value) : null;
      } else missing = missingValue(front, type, catalog);
      const next: TableInput = { ...input, columns: [...columns, { ...added, missing }] };
      return {
        change: { kind: "alterTable", tableId: table.id, table: validateRules(next, catalog) },
        followUp: null,
      };
    }
    case "rename-column": {
      const table = existingTable(catalog, statement.table);
      const { columns, input } = currentInput(table);
      if (!columns.some((column) => column.name === statement.from))
        throw new PlanningError(`column "${statement.from}" does not exist`, "42703");
      if (columns.some((column) => column.name === statement.to))
        throw new PlanningError(
          `column "${statement.to}" of relation "${table.name}" already exists`,
          "42701",
        );
      const renamed = columns.map((column) =>
        column.name === statement.from ? { ...column, name: statement.to } : column,
      );
      return {
        change: { kind: "alterTable", tableId: table.id, table: { ...input, columns: renamed } },
        followUp: null,
      };
    }
    case "drop-column": {
      const table = existingTable(catalog, statement.table);
      const position = table.columns.findIndex((column) => column.name === statement.column);
      const def = table.columns[position];
      if (def === undefined) {
        if (statement.ifExists === true) return NO_OP;
        throw new PlanningError(
          `column "${statement.column}" of relation "${table.name}" does not exist`,
          "42703",
        );
      }
      // PG drops the table's own indexes and constraints on the column with it; any other
      // object that needs the column refuses (2BP01; the catalog enforces the same rule).
      const covers = (ids: readonly number[]) => ids.includes(def.id);
      const dropped = new Set(
        table.indexes.filter((index) => covers(index.columnIds)).map((index) => index.id),
      );
      if (dependsOn(table, def, dropped, catalog))
        throw new PlanningError(
          `cannot drop column ${def.name} of table ${table.name} because other objects depend on it`,
          "2BP01",
        );
      // Resolve every constraint and nested rule reference from its stable ID against
      // the FINAL live column order. Never shift one layer while reusing old positions.
      const { columns, input } = currentInput(
        {
          ...table,
          indexes: table.indexes.filter((index) => !dropped.has(index.id)),
          foreignKeys: table.foreignKeys.filter((key) => !covers(key.columnIds)),
          checks: table.checks.filter((check) => !covers(check.columnIds)),
        },
        table.columns.filter((c) => c.id !== def.id),
      );
      return {
        change: { kind: "alterTable", tableId: table.id, table: { ...input, columns } },
        followUp: null,
      };
    }
    case "create-index": {
      if (relationExists(catalog, statement.index)) {
        if (statement.ifNotExists === true) return NO_OP;
        throw new PlanningError(`relation "${statement.index}" already exists`, "42P07");
      }
      const table = existingTable(catalog, statement.table);
      const columnIds = positionsOf(
        statement.columns.map((column) => column.name),
        table.columns,
        `index ${statement.index}`,
      ).map((position) => table.columns[position]?.id ?? -1);
      return {
        change: {
          kind: "createIndex",
          index: {
            name: statement.index,
            tableId: table.id,
            columnIds,
            directions: statement.columns.map((column) => column.direction),
            unique: statement.unique === true,
            // No constraint owns a user's index, unique or not; DROP INDEX removes it.
            role: "secondary",
          },
        },
        followUp: null,
      };
    }
    case "drop-index": {
      const index = catalog.tables
        .flatMap((table) => table.indexes)
        .find((entry) => entry.name === statement.index);
      if (index === undefined) {
        if (statement.ifExists === true) return NO_OP;
        throw new PlanningError(`index "${statement.index}" does not exist`, "42704");
      }
      // PostgreSQL: a PRIMARY KEY or UNIQUE constraint's index goes only with its constraint,
      // which has the index's name (2BP01, dependency.c). Its message quotes the index and the
      // table as identifiers and names the constraint raw; its hint is left out.
      if (index.role === "primary" || index.role === "unique") {
        const owner = catalog.tables.find((table) => table.id === index.tableId);
        throw new PlanningError(
          `cannot drop index ${minimallyQuoteSqlIdentifier(index.name)} because constraint ${index.name} on table ${minimallyQuoteSqlIdentifier(owner?.name ?? "")} requires it`,
          "2BP01",
        );
      }
      // An index a foreign key references goes only with the key (2BP01). A key's support is
      // the primary key's index or one next/ built under a name SQL cannot spell (write/catalog.ts).
      if (
        catalog.tables.some((table) =>
          table.foreignKeys.some((key) => key.parentIndexId === index.id),
        )
      )
        throw new PlanningError(
          `cannot drop index ${index.name} because other objects depend on it`,
          "2BP01",
        );
      return { change: { kind: "dropIndex", indexId: index.id }, followUp: null };
    }
    case "drop-table": {
      const table = catalog.tableByName(statement.table);
      if (table === undefined) {
        if (statement.ifExists === true) return NO_OP;
        throw new PlanningError(`table "${statement.table}" does not exist`, "42P01");
      }
      if (
        catalog.views.some((view) =>
          view.dependencies?.some((dep) => dep.kind === "table" && dep.objectId === table.id),
        )
      )
        throw new PlanningError(
          `cannot drop table ${table.name} because other objects depend on it`,
          "2BP01",
        );
      return { change: { kind: "dropTable", tableId: table.id }, followUp: null };
    }
    case "create-sequence": {
      return lowerCreateSequence(catalog, { name: statement.name });
    }
    case "create-view": {
      if (relationExists(catalog, statement.view)) {
        if (
          statement.orReplace === true &&
          catalog.views.some((view) => view.name === statement.view)
        )
          throw unsupported("replaceView", `CREATE OR REPLACE VIEW ${statement.view}`);
        throw new PlanningError(`relation "${statement.view}" already exists`, "42P07");
      }
      return {
        change: { kind: "createView", view: { name: statement.view, bodySql: statement.sql } },
        followUp: null,
      };
    }
    case "drop-view": {
      const view = catalog.views.find((entry) => entry.name === statement.view);
      if (view === undefined) {
        if (statement.ifExists === true) return NO_OP;
        throw new PlanningError(`view "${statement.view}" does not exist`, "42P01");
      }
      if (
        catalog.views.some((other) =>
          other.dependencies?.some((dep) => dep.kind === "view" && dep.objectId === view.id),
        )
      )
        throw new PlanningError(
          `cannot drop view ${view.name} because other objects depend on it`,
          "2BP01",
        );
      return { change: { kind: "dropView", viewId: view.id }, followUp: null };
    }
    case "create-enum":
      if (statement.values.length > ENUM_LABEL_LIMIT)
        throw unsupported("enumType", `an enum with more than ${String(ENUM_LABEL_LIMIT)} labels`);
      if (builtInCatalogType(statement.name))
        throw unsupported(
          "enumType",
          "a named enum shadowing a built-in catalog type requires SQL namespaces",
        );
      if (catalog.typeByName(statement.name))
        throw new PlanningError(`type "${statement.name}" already exists`, "42710");
      if (new Set(statement.values).size !== statement.values.length)
        throw new PlanningError("duplicate enum label", "42710");
      if (statement.values.some((value) => utf8Length(value) > ENUM_LABEL_BYTES))
        throw new PlanningError("enum label exceeds 63 UTF8 bytes", "42602");
      return {
        change: { kind: "createType", type: { name: statement.name, labels: statement.values } },
        followUp: null,
      };
    case "drop-trigger": {
      return lowerDropTrigger(catalog, { name: statement.name });
    }
    case "create-trigger":
      throw new PlanningError("CREATE TRIGGER needs body lowering context", "XX000");
    default:
      throw new PlanningError(`${statement.kind} is not DDL`, "XX000");
  }
}

/** Whether an object outside the table's own indexes and constraints on `def` needs it. */
function dependsOn(
  table: TableDef,
  def: ColumnDef,
  dropped: ReadonlySet<number>,
  catalog: CatalogView,
): boolean {
  return (
    // A foreign key that references a dropped key, unless it is the table's own on the column.
    catalog.tables.some((other) =>
      other.foreignKeys.some(
        (key) =>
          dropped.has(key.parentIndexId) &&
          !(other.id === table.id && key.columnIds.includes(def.id)),
      ),
    ) ||
    table.columns.some(
      (column) =>
        (column.defaultDependencies?.columnIds.includes(def.id) ?? false) ||
        (column.generatedDependencies?.columnIds.includes(def.id) ?? false),
    ) ||
    catalog.fts.some((defn) => defn.tableId === table.id && defn.columnId === def.id) ||
    // A sequence the column owns goes with it; anything else that uses the sequence needs it.
    catalog.sequences.some(
      (sequence) =>
        sequence.ownedBy?.tableId === table.id &&
        sequence.ownedBy.columnId === def.id &&
        (catalog.tables.some((other) =>
          tableUsesObject(
            other.id !== table.id
              ? other
              : {
                  ...other,
                  columns: other.columns.filter((column) => column.id !== def.id),
                  checks: other.checks.filter((check) => !check.columnIds.includes(def.id)),
                },
            "sequence",
            sequence.id,
          ),
        ) ||
          catalog.views.some((view) =>
            view.dependencies?.some(
              (dep) => dep.kind === "sequence" && dep.objectId === sequence.id,
            ),
          )),
    ) ||
    catalog.views.some((view) =>
      view.dependencies?.some(
        (dep) =>
          dep.kind === "table" && dep.objectId === table.id && dep.columnIds.includes(def.id),
      ),
    )
  );
}

/** The declared descriptor of a column created from a query's output type (CREATE TABLE AS). */
export function descriptorOf(type: PhysicalType): SqlTypeDescriptor {
  switch (type.kind) {
    case "bool":
      return { type: "boolean" };
    case "int32":
      return {
        type: "number",
        integer: true,
        declaredTypeName: type.bits === 16 ? "smallint" : "integer",
      };
    case "int64":
      return { type: "number", integer: true, declaredTypeName: "bigint" };
    case "float32":
      return { type: "number", declaredTypeName: "real" };
    case "float64":
      return { type: "number", declaredTypeName: "double precision" };
    case "decimal":
      return {
        type: "string",
        sqlDomain: {
          kind: "numeric",
          ...(type.precision === null ? {} : { precision: type.precision }),
          ...(type.scale === null ? {} : { scale: type.scale }),
        },
      };
    case "timestamp":
      return type.zoned ? { type: "datetime" } : { type: "datetime", withoutTimeZone: true };
    case "text":
      return type.maxLength === undefined
        ? { type: "string" }
        : {
            type: "string",
            declaredLength: { length: type.maxLength, fixed: type.fixed === true },
          };
    case "date":
    case "time":
    case "interval":
    case "uuid":
      return { type: "string", sqlDomain: { kind: type.kind } };
    case "json":
      return { type: "string", sqlDomain: { kind: type.binary ? "jsonb" : "json" } };
    case "enum":
      return {
        type: "string",
        sqlDomain: { kind: "enum", name: type.name, values: [...type.labels] },
      };
    default:
      throw unsupported("columnType", `CREATE TABLE AS with a ${type.kind} column`);
  }
}

interface DdlToken {
  readonly kind: "ident" | "number" | "sign" | "semi" | "other";
  readonly text: string;
  readonly quoted: boolean;
  readonly start: number;
  readonly end: number;
}

function tokenizeNativeDdl(sql: string, stopAfterTokens?: number): DdlToken[] {
  const tokens: DdlToken[] = [];
  let i = 0;
  const n = sql.length;
  while (i < n && (stopAfterTokens === undefined || tokens.length < stopAfterTokens)) {
    const ch = sql[i] ?? "";
    if (ch === " " || ch === "\t" || ch === "\n" || ch === "\r" || ch === "\f") {
      i += 1;
      continue;
    }
    if (ch === "-" && sql[i + 1] === "-") {
      i += 2;
      while (i < n && sql[i] !== "\n") i += 1;
      continue;
    }
    if (ch === "/" && sql[i + 1] === "*") {
      let depth = 1;
      i += 2;
      while (i < n && depth > 0) {
        if (sql[i] === "/" && sql[i + 1] === "*") {
          depth += 1;
          i += 2;
        } else if (sql[i] === "*" && sql[i + 1] === "/") {
          depth -= 1;
          i += 2;
        } else {
          i += 1;
        }
      }
      if (depth > 0) throw new PlanningError("Unterminated block comment", "42601");
      continue;
    }
    if (ch === '"') {
      const start = i;
      i += 1;
      let text = "";
      let closed = false;
      while (i < n) {
        if (sql[i] === '"') {
          if (sql[i + 1] === '"') {
            text += '"';
            i += 2;
            continue;
          }
          closed = true;
          i += 1;
          break;
        }
        text += sql[i] ?? "";
        i += 1;
      }
      if (!closed || text.length === 0)
        throw new PlanningError("Invalid quoted identifier", "42601");
      tokens.push({ kind: "ident", text, quoted: true, start, end: i });
      continue;
    }
    if ((ch >= "A" && ch <= "Z") || (ch >= "a" && ch <= "z") || ch === "_") {
      const start = i;
      i += 1;
      while (i < n) {
        const c = sql[i] ?? "";
        if (
          (c >= "A" && c <= "Z") ||
          (c >= "a" && c <= "z") ||
          (c >= "0" && c <= "9") ||
          c === "_" ||
          c === "$"
        ) {
          i += 1;
        } else break;
      }
      tokens.push({ kind: "ident", text: sql.slice(start, i), quoted: false, start, end: i });
      continue;
    }
    if (ch >= "0" && ch <= "9") {
      const start = i;
      i += 1;
      while (i < n && (sql[i] ?? "") >= "0" && (sql[i] ?? "") <= "9") i += 1;
      tokens.push({ kind: "number", text: sql.slice(start, i), quoted: false, start, end: i });
      continue;
    }
    if (ch === "+" || ch === "-") {
      tokens.push({ kind: "sign", text: ch, quoted: false, start: i, end: i + 1 });
      i += 1;
      continue;
    }
    if (ch === ";") {
      tokens.push({ kind: "semi", text: ";", quoted: false, start: i, end: i + 1 });
      i += 1;
      continue;
    }
    tokens.push({ kind: "other", text: ch, quoted: false, start: i, end: i + 1 });
    i += 1;
  }
  while (tokens.length > 0 && tokens[tokens.length - 1]?.kind === "semi") tokens.pop();
  return tokens;
}

function parseIdentityOptionsText(
  text: string | undefined,
): { readonly start?: bigint; readonly increment?: bigint } | undefined {
  if (text === undefined || text.length === 0) return undefined;
  const tokens = tokenizeNativeDdl(text);
  const kw = (at: number, word: string): boolean => {
    const t = tokens[at];
    return t?.kind === "ident" && !t.quoted && t.text.toUpperCase() === word;
  };
  const parseInt64 = (start: number): { value: bigint; next: number } => {
    let idx = start;
    let neg = false;
    const first = tokens[idx];
    if (first?.kind === "sign") {
      neg = first.text === "-";
      idx += 1;
    }
    const num = tokens[idx];
    if (num?.kind !== "number") throw new PlanningError("Expected an integer value", "42601");
    const raw = BigInt(num.text);
    return { value: neg ? -raw : raw, next: idx + 1 };
  };
  let idx = 0;
  let optStart: bigint | undefined;
  let optIncrement: bigint | undefined;
  while (idx < tokens.length) {
    if (kw(idx, "START")) {
      if (optStart !== undefined)
        throw new PlanningError("Duplicate sequence option: START", "42601");
      idx += 1;
      if (kw(idx, "WITH")) idx += 1;
      const parsed = parseInt64(idx);
      optStart = parsed.value;
      idx = parsed.next;
      continue;
    }
    if (kw(idx, "INCREMENT")) {
      if (optIncrement !== undefined)
        throw new PlanningError("Duplicate sequence option: INCREMENT", "42601");
      idx += 1;
      if (kw(idx, "BY")) idx += 1;
      const parsed = parseInt64(idx);
      optIncrement = parsed.value;
      idx = parsed.next;
      continue;
    }
    throw new PlanningError("IDENTITY sequence options are not supported", "0A000");
  }
  return optStart === undefined && optIncrement === undefined
    ? undefined
    : {
        ...(optStart === undefined ? {} : { start: optStart }),
        ...(optIncrement === undefined ? {} : { increment: optIncrement }),
      };
}

function lowerCreateSequence(
  catalog: CatalogView,
  options: {
    readonly name: string;
    readonly ifNotExists?: boolean;
    readonly start?: bigint;
    readonly increment?: bigint;
    readonly minValue?: bigint;
    readonly maxValue?: bigint;
    readonly cycle?: boolean;
  },
): DdlResult {
  if (relationExists(catalog, options.name)) {
    if (options.ifNotExists === true) return NO_OP;
    throw new PlanningError(`relation "${options.name}" already exists`, "42P07");
  }
  const INT64_MIN = -(1n << 63n);
  const INT64_MAX = (1n << 63n) - 1n;
  const checkInt64 = (v: bigint | undefined): void => {
    if (v !== undefined && (v < INT64_MIN || v > INT64_MAX))
      throw new PlanningError("bigint out of range", "22003");
  };
  checkInt64(options.increment);
  checkInt64(options.minValue);
  checkInt64(options.maxValue);
  checkInt64(options.start);
  const increment = options.increment ?? 1n;
  if (increment === 0n) throw new PlanningError("INCREMENT must not be zero", "22023");
  const ascending = increment > 0n;
  const min = options.minValue ?? (ascending ? 1n : INT64_MIN);
  const max = options.maxValue ?? (ascending ? INT64_MAX : -1n);
  if (min >= max)
    throw new PlanningError(
      `MINVALUE (${String(min)}) must be less than MAXVALUE (${String(max)})`,
      "22023",
    );
  const start = options.start ?? (ascending ? min : max);
  if (start < min)
    throw new PlanningError(
      `START value (${String(start)}) cannot be less than MINVALUE (${String(min)})`,
      "22023",
    );
  if (start > max)
    throw new PlanningError(
      `START value (${String(start)}) cannot be greater than MAXVALUE (${String(max)})`,
      "22023",
    );
  return {
    change: {
      kind: "createSequence",
      sequence: {
        name: options.name,
        increment,
        min,
        max,
        start,
        cycle: options.cycle ?? false,
        ownedBy: null,
      },
    },
    followUp: null,
  };
}

function lowerDropTrigger(
  catalog: CatalogView,
  options: {
    readonly name: string;
    readonly ifExists?: boolean;
    readonly table?: string;
    readonly tableQuoted?: boolean;
  },
): DdlResult {
  if (options.table !== undefined) {
    const tableName = options.tableQuoted === true ? options.table : options.table.toLowerCase();
    const table =
      catalog.tableByName(tableName) ??
      (options.tableQuoted === true ? undefined : catalog.tableByName(options.table));
    if (!table) {
      if (options.ifExists === true) return NO_OP;
      throw new PlanningError(`relation "${tableName}" does not exist`, "42P01");
    }
    const trigger = catalog.triggers.find((t) => t.name === options.name && t.tableId === table.id);
    if (!trigger) {
      if (options.ifExists === true) return NO_OP;
      throw new PlanningError(
        `trigger "${options.name}" for table "${options.table}" does not exist`,
        "42704",
      );
    }
    return { change: { kind: "dropTrigger", triggerId: trigger.id }, followUp: null };
  }
  const trigger = catalog.triggers.find((t) => t.name === options.name);
  if (!trigger) {
    if (options.ifExists === true) return NO_OP;
    throw new PlanningError(`trigger "${options.name}" does not exist`, "42704");
  }
  return { change: { kind: "dropTrigger", triggerId: trigger.id }, followUp: null };
}

/**
 * Lowers 1.0-only DDL syntax (`CREATE SEQUENCE` with options, `DROP TRIGGER [IF EXISTS] ... [ON table]`)
 * directly in next/ without expanding the released 0.x `CompiledStatement` union or parser surface.
 */
export function tryLowerNativeDdl(
  text: string,
  catalog: CatalogView,
): { readonly command: string; readonly change: CatalogChange | null } | null {
  if (
    !/^\s*(?:--[^\n]*\n|\/\*[\s\S]*?\*\/|\s)*(?:CREATE\s+SEQUENCE|DROP\s+TRIGGER|ALTER\s+TABLE)\b/iu.test(
      text,
    )
  )
    return null;
  const prefix = tokenizeNativeDdl(text, 10);
  const pkw = (at: number, word: string): boolean => {
    const t = prefix[at];
    return t?.kind === "ident" && !t.quoted && t.text.toUpperCase() === word;
  };
  if (pkw(0, "ALTER") && pkw(1, "TABLE")) {
    const tableTok = prefix[2];
    if (tableTok?.kind !== "ident" || !pkw(3, "ALTER")) return null;
    let idx = 4;
    if (pkw(idx, "COLUMN")) idx += 1;
    const colTok = prefix[idx];
    if (colTok?.kind !== "ident")
      throw new PlanningError("Expected column name after ALTER COLUMN", "42601");
    idx += 1;
    const tableName = tableTok.quoted ? tableTok.text : tableTok.text.toLowerCase();
    const table =
      catalog.tableByName(tableName) ??
      (tableTok.quoted ? undefined : catalog.tableByName(tableTok.text));
    if (!table) throw new PlanningError(`Table ${tableName} does not exist`, "42P01");
    const colName = colTok.quoted ? colTok.text : colTok.text.toLowerCase();
    const target =
      table.columns.find((column) => column.name === colName) ??
      (colTok.quoted ? undefined : table.columns.find((column) => column.name === colTok.text));
    if (target === undefined)
      throw new PlanningError(
        `column "${colName}" of relation "${table.name}" does not exist`,
        "42703",
      );
    const { columns, input } = currentInput(table);
    if (pkw(idx, "SET")) {
      if (pkw(idx + 1, "DEFAULT")) {
        if (target.generatedSql !== null)
          throw new PlanningError(
            `column "${target.name}" of relation "${table.name}" is a generated column`,
            "42601",
          );
        if (target.identitySequence !== null)
          throw new PlanningError(
            `column "${target.name}" of relation "${table.name}" is an identity column`,
            "42601",
          );
        const defaultTok = prefix[idx + 1];
        const exprSql = text
          .slice(defaultTok?.end ?? text.length)
          .replace(/;\s*$/u, "")
          .trim();
        if (exprSql.length === 0)
          throw new PlanningError("DEFAULT requires an expression", "42601");
        const updated = columns.map((column) => {
          if (column.id !== target.id) return column;
          const { defaultSource: _oldSource, defaultDependencies: _oldDeps, ...rest } = column;
          void _oldSource;
          void _oldDeps;
          return { ...rest, defaultSql: exprSql, defaultSource: "expression" as const };
        });
        return {
          command: "ALTER TABLE",
          change: {
            kind: "alterTable",
            tableId: table.id,
            table: validateRules({ ...input, columns: updated }, catalog),
          },
        };
      }
      if (pkw(idx + 1, "NOT") && pkw(idx + 2, "NULL")) {
        const full = tokenizeNativeDdl(text);
        if (full.length !== idx + 3)
          throw new PlanningError(`Unexpected token after SET NOT NULL`, "42601");
        if (!target.nullable) return { command: "ALTER TABLE", change: null };
        const updated = columns.map((column) =>
          column.id === target.id ? { ...column, nullable: false } : column,
        );
        return {
          command: "ALTER TABLE",
          change: { kind: "alterTable", tableId: table.id, table: { ...input, columns: updated } },
        };
      }
      throw new PlanningError("Expected DEFAULT or NOT NULL after SET", "42601");
    }
    if (pkw(idx, "DROP")) {
      if (pkw(idx + 1, "DEFAULT")) {
        const full = tokenizeNativeDdl(text);
        if (full.length !== idx + 2)
          throw new PlanningError(`Unexpected token after DROP DEFAULT`, "42601");
        if (target.generatedSql !== null)
          throw new PlanningError(
            `column "${target.name}" of relation "${table.name}" is a generated column`,
            "42601",
          );
        if (target.identitySequence !== null)
          throw new PlanningError(
            `column "${target.name}" of relation "${table.name}" is an identity column`,
            "42601",
          );
        const updated = columns.map((column) => {
          if (column.id !== target.id) return column;
          const { defaultSource: _oldSource, defaultDependencies: _oldDeps, ...rest } = column;
          void _oldSource;
          void _oldDeps;
          return { ...rest, defaultSql: null };
        });
        return {
          command: "ALTER TABLE",
          change: {
            kind: "alterTable",
            tableId: table.id,
            table: validateRules({ ...input, columns: updated }, catalog),
          },
        };
      }
      if (pkw(idx + 1, "NOT") && pkw(idx + 2, "NULL")) {
        const full = tokenizeNativeDdl(text);
        if (full.length !== idx + 3)
          throw new PlanningError(`Unexpected token after DROP NOT NULL`, "42601");
        const primary = table.indexes.find((index) => index.id === table.primaryKey);
        if (primary?.columnIds.includes(target.id))
          throw new PlanningError(`column "${target.name}" is in a primary key`, "42P16");
        if (target.identitySequence !== null)
          throw new PlanningError(
            `column "${target.name}" of relation "${table.name}" is an identity column`,
            "22023",
          );
        if (target.nullable) return { command: "ALTER TABLE", change: null };
        const updated = columns.map((column) =>
          column.id === target.id ? { ...column, nullable: true } : column,
        );
        return {
          command: "ALTER TABLE",
          change: { kind: "alterTable", tableId: table.id, table: { ...input, columns: updated } },
        };
      }
      throw new PlanningError("Expected DEFAULT or NOT NULL after DROP", "42601");
    }
    throw new PlanningError("Expected SET or DROP in ALTER COLUMN", "42601");
  }
  const tokens = tokenizeNativeDdl(text);
  const kw = (at: number, word: string): boolean => {
    const t = tokens[at];
    return t?.kind === "ident" && !t.quoted && t.text.toUpperCase() === word;
  };
  const foldIdent = (t: DdlToken | undefined, message: string): string => {
    if (t?.kind !== "ident") throw new PlanningError(message, "42601");
    return t.quoted ? t.text : t.text.toLowerCase();
  };
  const parseInt64 = (start: number): { value: bigint; next: number } => {
    let idx = start;
    let neg = false;
    const first = tokens[idx];
    if (first?.kind === "sign") {
      neg = first.text === "-";
      idx += 1;
    }
    const num = tokens[idx];
    if (num?.kind !== "number") throw new PlanningError("Expected an integer value", "42601");
    const raw = BigInt(num.text);
    return { value: neg ? -raw : raw, next: idx + 1 };
  };

  if (kw(0, "CREATE") && kw(1, "SEQUENCE")) {
    let idx = 2;
    let ifNotExists = false;
    if (kw(idx, "IF")) {
      if (!kw(idx + 1, "NOT") || !kw(idx + 2, "EXISTS"))
        throw new PlanningError("Expected NOT EXISTS after IF", "42601");
      ifNotExists = true;
      idx += 3;
    }
    const name = foldIdent(tokens[idx], "CREATE SEQUENCE needs a name");
    idx += 1;
    let start: bigint | undefined;
    let increment: bigint | undefined;
    let minValue: bigint | undefined;
    let maxValue: bigint | undefined;
    let noMin = false;
    let noMax = false;
    let cycle: boolean | undefined;
    while (idx < tokens.length) {
      if (kw(idx, "START")) {
        if (start !== undefined)
          throw new PlanningError("Duplicate sequence option: START", "42601");
        idx += 1;
        if (kw(idx, "WITH")) idx += 1;
        const parsed = parseInt64(idx);
        start = parsed.value;
        idx = parsed.next;
        continue;
      }
      if (kw(idx, "INCREMENT")) {
        if (increment !== undefined)
          throw new PlanningError("Duplicate sequence option: INCREMENT", "42601");
        idx += 1;
        if (kw(idx, "BY")) idx += 1;
        const parsed = parseInt64(idx);
        increment = parsed.value;
        idx = parsed.next;
        continue;
      }
      if (kw(idx, "MINVALUE")) {
        if (minValue !== undefined || noMin)
          throw new PlanningError("Duplicate sequence option: MINVALUE", "42601");
        const parsed = parseInt64(idx + 1);
        minValue = parsed.value;
        idx = parsed.next;
        continue;
      }
      if (kw(idx, "MAXVALUE")) {
        if (maxValue !== undefined || noMax)
          throw new PlanningError("Duplicate sequence option: MAXVALUE", "42601");
        const parsed = parseInt64(idx + 1);
        maxValue = parsed.value;
        idx = parsed.next;
        continue;
      }
      if (kw(idx, "CYCLE")) {
        if (cycle !== undefined)
          throw new PlanningError("Duplicate sequence option: CYCLE", "42601");
        cycle = true;
        idx += 1;
        continue;
      }
      if (kw(idx, "NO")) {
        if (kw(idx + 1, "MINVALUE")) {
          if (minValue !== undefined || noMin)
            throw new PlanningError("Duplicate sequence option: MINVALUE", "42601");
          noMin = true;
          idx += 2;
          continue;
        }
        if (kw(idx + 1, "MAXVALUE")) {
          if (maxValue !== undefined || noMax)
            throw new PlanningError("Duplicate sequence option: MAXVALUE", "42601");
          noMax = true;
          idx += 2;
          continue;
        }
        if (kw(idx + 1, "CYCLE")) {
          if (cycle !== undefined)
            throw new PlanningError("Duplicate sequence option: CYCLE", "42601");
          cycle = false;
          idx += 2;
          continue;
        }
      }
      throw new PlanningError(`Unexpected sequence option: ${tokens[idx]?.text ?? ""}`, "42601");
    }
    const result = lowerCreateSequence(catalog, {
      name,
      ifNotExists,
      ...(start === undefined ? {} : { start }),
      ...(increment === undefined ? {} : { increment }),
      ...(minValue === undefined ? {} : { minValue }),
      ...(maxValue === undefined ? {} : { maxValue }),
      ...(cycle === undefined ? {} : { cycle }),
    });
    return { command: "CREATE SEQUENCE", change: result.change };
  }

  if (kw(0, "DROP") && kw(1, "TRIGGER")) {
    let idx = 2;
    let ifExists = false;
    if (kw(idx, "IF")) {
      if (!kw(idx + 1, "EXISTS")) throw new PlanningError("Expected EXISTS after IF", "42601");
      ifExists = true;
      idx += 2;
    }
    const name = foldIdent(tokens[idx], "DROP TRIGGER needs a name");
    idx += 1;
    let table: string | undefined;
    let tableQuoted = false;
    if (kw(idx, "ON")) {
      const tableTok = tokens[idx + 1];
      if (tableTok?.kind !== "ident")
        throw new PlanningError("Expected table name after ON", "42601");
      table = tableTok.text;
      tableQuoted = tableTok.quoted;
      idx += 2;
    }
    if (kw(idx, "RESTRICT")) idx += 1;
    if (idx !== tokens.length)
      throw new PlanningError(
        `Unexpected token in DROP TRIGGER: ${tokens[idx]?.text ?? ""}`,
        "42601",
      );
    const result = lowerDropTrigger(catalog, {
      name,
      ifExists,
      ...(table === undefined ? {} : { table, tableQuoted }),
    });
    return { command: "DROP TRIGGER", change: result.change };
  }

  return null;
}

function validateSchemaColumnDefault(
  column: {
    name: string;
    type: SimpleDataType;
    integer?: true;
    sqlDomain?: SqlDomain;
    nullable: boolean;
    isUniqueKey: boolean;
    enumValues?: readonly string[];
  },
  defaultValue: ColumnDefault,
): void {
  switch (defaultValue.kind) {
    case "autoincrement":
      if (column.type !== "number")
        throw new TypeError(`Auto-increment requires a number column: ${column.name}`);
      if (!column.isUniqueKey)
        throw new TypeError(`Auto-increment requires the unique key column: ${column.name}`);
      return;
    case "expression":
      if (
        typeof defaultValue.sql !== "string" ||
        defaultValue.sql.length === 0 ||
        defaultValue.sql.trim() !== defaultValue.sql
      )
        throw new TypeError(`Default SQL must be a trimmed non-empty expression: ${column.name}`);
      return;
    case "literal": {
      const value = defaultValue.value;
      const numericDomain = column.sqlDomain?.kind === "numeric";
      const correctType =
        column.type === "datetime"
          ? value instanceof Date && Number.isFinite(dateMilliseconds(value))
          : numericDomain
            ? typeof value === "number" || typeof value === "string"
            : typeof value === column.type;
      if (!correctType)
        throw new TypeError(`Default literal must be a ${column.type}: ${column.name}`);
      if (typeof value === "number" && !Number.isFinite(value))
        throw new TypeError(`Default literal must be finite: ${column.name}`);
      if (column.integer === true && !Number.isSafeInteger(value))
        throw new TypeError(`Default literal must be a safe integer: ${column.name}`);
      if (
        column.enumValues !== undefined &&
        typeof value === "string" &&
        !column.enumValues.includes(value)
      )
        throw new TypeError(`Default must be one of the enum values: ${column.name}`);
      if (
        column.sqlDomain?.kind === "enum" &&
        typeof value === "string" &&
        !column.sqlDomain.values.includes(value)
      )
        throw new TypeError(`Default must be one of the enum values: ${column.name}`);
      return;
    }
    default:
      throw new TypeError(
        `Unknown default kind: ${String((defaultValue as { kind?: unknown }).kind)}`,
      );
  }
}
