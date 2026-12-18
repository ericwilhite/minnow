import { dateMilliseconds } from "../date-value.js";
import { validateColumnDefault, validateSqlDomain } from "../storage/types.js";
import { normalizeSqlDomainValue } from "./sql-domains.js";
import type {
  AnyColumn,
  AnyTable,
  SchemaDeclaredType,
  TableIndex,
  TableIndexColumn,
  TableOptions,
} from "./schema.js";

const INT16_MIN = -32_768;
const INT16_MAX = 32_767;
const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

export type ColumnStateInput = Pick<AnyColumn, "type" | "isNullable" | "isUnique"> &
  Partial<
    Pick<
      AnyColumn,
      | "integer"
      | "declaredTypeName"
      | "sqlDomain"
      | "withoutTimeZone"
      | "renamedFromName"
      | "reference"
      | "defaultSpec"
      | "nativeDefaultValue"
      | "generatedSpec"
      | "enumValues"
      | "backfillValue"
      | "nativeBackfillValue"
    >
  >;

export function validateSchemaName(name: string, kind: string): void {
  if (name.length === 0) throw new TypeError(`${kind} name cannot be empty`);
  if (name.trim() !== name) {
    throw new TypeError(
      `${kind} name cannot start or end with whitespace: ${JSON.stringify(name)}`,
    );
  }
}

export function normalizeNativeValue(
  declared: "bigint" | "bytea",
  value: unknown,
  context: string,
): bigint | Uint8Array {
  if (declared === "bigint") {
    if (typeof value === "bigint") {
      if (value < INT64_MIN || value > INT64_MAX) {
        throw new TypeError(`${context} is out of BIGINT range (-2^63..2^63-1)`);
      }
      return value;
    }
    if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
    throw new TypeError(`${context} must be a bigint or safe integer`);
  }
  if (!(value instanceof Uint8Array)) throw new TypeError(`${context} must be a Uint8Array`);
  return new Uint8Array(value);
}

export function validateDeclaredTypeValue(
  declared: SchemaDeclaredType,
  value: unknown,
  context: string,
  label: "Backfill" | "Value",
): void {
  const subject = label === "Backfill" ? "Backfill value" : "Value";
  if (declared === "smallint") {
    if (
      typeof value !== "number" ||
      !Number.isSafeInteger(value) ||
      value < INT16_MIN ||
      value > INT16_MAX
    ) {
      throw new TypeError(`${subject} must be a smallint (-32768..32767): ${context}`);
    }
    return;
  }
  if (declared === "bigint") {
    if (typeof value === "bigint") {
      if (value < INT64_MIN || value > INT64_MAX) {
        throw new TypeError(`${subject} is out of bigint range: ${context}`);
      }
      return;
    }
    if (typeof value === "number" && Number.isSafeInteger(value)) return;
    throw new TypeError(`${subject} must be a bigint or safe integer: ${context}`);
  }
  if (declared === "real") {
    if (
      typeof value !== "number" ||
      !Number.isFinite(value) ||
      !Number.isFinite(Math.fround(value))
    ) {
      throw new TypeError(`${subject} must be a finite real: ${context}`);
    }
    return;
  }
  if (!(value instanceof Uint8Array)) {
    throw new TypeError(`${subject} must be a Uint8Array (bytea): ${context}`);
  }
}

export function validateLegacyColumnValue(
  definition: AnyColumn,
  value: unknown,
  context: string,
  label: "Backfill" | "Value",
): void {
  const subject = label === "Backfill" ? "Backfill value" : "Value";
  if (definition.sqlDomain !== undefined) {
    try {
      normalizeSqlDomainValue(definition.sqlDomain, value);
    } catch (error) {
      throw new TypeError(
        `${label} does not fit ${context}: ${error instanceof Error ? error.message : String(error)}`,
        { cause: error },
      );
    }
    return;
  }
  const matches =
    definition.type === "datetime"
      ? value instanceof Date && Number.isFinite(dateMilliseconds(value))
      : definition.type === "number"
        ? typeof value === "number" &&
          Number.isFinite(value) &&
          (!definition.integer || Number.isSafeInteger(value))
        : typeof value === definition.type;
  if (!matches) {
    const expected = definition.integer ? "safe integer" : definition.type;
    throw new TypeError(`${subject} must be a ${expected}: ${context}`);
  }
  if (
    definition.enumValues !== undefined &&
    typeof value === "string" &&
    !definition.enumValues.includes(value)
  ) {
    throw new TypeError(
      `${subject} must be one of: ${definition.enumValues.join(", ")} (${context})`,
    );
  }
}

export function validateDeclaredColumnValue(
  definition: AnyColumn,
  value: unknown,
  context: string,
  label: "Backfill" | "Value",
): void {
  if (definition.sqlDomain === undefined && definition.declaredTypeName !== undefined) {
    validateDeclaredTypeValue(definition.declaredTypeName, value, context, label);
    return;
  }
  if (definition.sqlDomain?.kind === "array" && Array.isArray(value)) return;
  validateLegacyColumnValue(definition, value, context, label);
}

/** Rebuilds plain column metadata (no fluent builder methods) from wire frames for migrations. */
export function wireColumnFromState(state: ColumnStateInput): AnyColumn {
  const d = state.declaredTypeName;
  const nativeDefaultValue =
    state.nativeDefaultValue === undefined
      ? undefined
      : d === "bigint" || d === "bytea"
        ? normalizeNativeValue(d, state.nativeDefaultValue, `${d.toUpperCase()} default literal`)
        : state.nativeDefaultValue;
  const nativeBackfillValue =
    state.nativeBackfillValue === undefined || typeof state.nativeBackfillValue === "function"
      ? state.nativeBackfillValue
      : d === "bigint" || d === "bytea"
        ? normalizeNativeValue(d, state.nativeBackfillValue, `${d.toUpperCase()} backfill`)
        : state.nativeBackfillValue;
  return {
    kind: "column",
    type: state.type,
    isNullable: state.isNullable,
    isUnique: state.isUnique,
    hasDefault: state.defaultSpec !== undefined || nativeDefaultValue !== undefined,
    isGenerated: state.generatedSpec !== undefined,
    integer: state.integer ?? false,
    ...(state.declaredTypeName === undefined ? {} : { declaredTypeName: state.declaredTypeName }),
    ...(state.sqlDomain === undefined ? {} : { sqlDomain: state.sqlDomain }),
    ...(state.withoutTimeZone === true ? { withoutTimeZone: true as const } : {}),
    ...(state.defaultSpec === undefined ? {} : { defaultSpec: state.defaultSpec }),
    ...(nativeDefaultValue === undefined ? {} : { nativeDefaultValue }),
    ...(state.generatedSpec === undefined ? {} : { generatedSpec: state.generatedSpec }),
    ...(state.renamedFromName === undefined ? {} : { renamedFromName: state.renamedFromName }),
    ...(state.reference === undefined ? {} : { reference: state.reference }),
    ...(state.enumValues === undefined ? {} : { enumValues: state.enumValues }),
    ...(state.backfillValue === undefined ? {} : { backfillValue: state.backfillValue }),
    ...(nativeBackfillValue === undefined ? {} : { nativeBackfillValue }),
  };
}

export function validateTableMetadata(
  name: string,
  columns: Record<string, AnyColumn>,
  options: TableOptions<Record<string, AnyColumn>, readonly string[]> = {},
) {
  validateSchemaName(name, "Table");
  const entries = Object.entries(columns);
  if (entries.length === 0) throw new TypeError(`Table ${name} needs at least one column`);
  const uniqueColumns = entries.filter(([, definition]) => definition.isUnique);
  if (uniqueColumns.length > 1) {
    throw new TypeError(`Table ${name} may name at most one unique column`);
  }
  const uniqueEntry = uniqueColumns[0];
  const primaryKey = options.primaryKey ?? [];
  if (uniqueEntry !== undefined && primaryKey.length > 0) {
    throw new TypeError(`Table ${name} cannot declare both .unique() and a table primary key`);
  }
  if (primaryKey.length === 0 && options.primaryKey !== undefined) {
    throw new TypeError(`Table ${name} primary key needs at least one column`);
  }
  if (new Set(primaryKey).size !== primaryKey.length) {
    throw new TypeError(`Table ${name} primary key columns must be distinct`);
  }
  for (const columnName of primaryKey) {
    const definition = columns[columnName];
    if (definition === undefined) {
      throw new TypeError(`PRIMARY KEY column not found: ${name}.${columnName}`);
    }
    if (definition.isNullable) {
      throw new TypeError(`PRIMARY KEY cannot be nullable: ${name}.${columnName}`);
    }
  }
  if (uniqueEntry?.[1].isNullable === true) {
    throw new TypeError(`Table ${name} unique column must not be nullable: ${uniqueEntry[0]}`);
  }
  for (const [columnName, definition] of entries) {
    validateSchemaName(columnName, "Column");
    if (definition.integer && definition.type !== "number") {
      throw new TypeError(`Integer domain requires a number column: ${name}.${columnName}`);
    }
    if (definition.withoutTimeZone !== undefined && definition.type !== "datetime") {
      throw new TypeError(
        `TIMESTAMP without time zone requires a datetime column: ${name}.${columnName}`,
      );
    }
    if (definition.sqlDomain !== undefined) {
      if (definition.type !== "string") {
        throw new TypeError(`SQL domains require string storage: ${name}.${columnName}`);
      }
      validateSqlDomain(definition.sqlDomain, `${name}.${columnName}`);
    }
    if (definition.integer && definition.sqlDomain !== undefined) {
      throw new TypeError(
        `A column cannot be both integer and a SQL domain: ${name}.${columnName}`,
      );
    }
    if (definition.enumValues !== undefined && definition.sqlDomain !== undefined) {
      throw new TypeError(
        `A column cannot have both enum restrictions and a SQL domain: ${name}.${columnName}`,
      );
    }
    if (definition.declaredTypeName !== undefined) {
      const declared: unknown = definition.declaredTypeName;
      if (declared === "smallint" || declared === "bigint") {
        if (
          definition.type !== "number" ||
          !definition.integer ||
          definition.sqlDomain !== undefined
        ) {
          throw new TypeError(
            `Invalid ${declared.toUpperCase()} column metadata: ${name}.${columnName}`,
          );
        }
      } else if (declared === "real") {
        if (
          definition.type !== "number" ||
          definition.integer ||
          definition.sqlDomain !== undefined
        ) {
          throw new TypeError(`Invalid REAL column metadata: ${name}.${columnName}`);
        }
      } else if (declared === "bytea") {
        if (
          definition.type !== "string" ||
          definition.sqlDomain !== undefined ||
          definition.enumValues !== undefined
        ) {
          throw new TypeError(`Invalid BYTEA column metadata: ${name}.${columnName}`);
        }
      } else {
        throw new TypeError(
          `Unknown declared column type: ${String(declared)} (${name}.${columnName})`,
        );
      }
    }
    const backfill = definition.backfillValue;
    const nativeBackfill = definition.nativeBackfillValue;
    if (backfill !== undefined && typeof backfill !== "function") {
      validateDeclaredColumnValue(definition, backfill, `${name}.${columnName}`, "Backfill");
    }
    if (nativeBackfill !== undefined && typeof nativeBackfill !== "function") {
      validateDeclaredColumnValue(definition, nativeBackfill, `${name}.${columnName}`, "Backfill");
    }
    if ((backfill !== undefined || nativeBackfill !== undefined) && definition.isNullable) {
      throw new TypeError(
        `A nullable column needs no backfill: ${name}.${columnName}. Rows without it already read NULL.`,
      );
    }
    if (definition.nativeDefaultValue !== undefined) {
      if (definition.declaredTypeName !== "bigint" && definition.declaredTypeName !== "bytea") {
        throw new TypeError(
          `Native default literal is only valid on BIGINT or BYTEA columns: ${name}.${columnName}`,
        );
      }
      validateDeclaredColumnValue(
        definition,
        definition.nativeDefaultValue,
        `${name}.${columnName}`,
        "Value",
      );
    }
    if (definition.generatedSpec !== undefined) {
      if (
        definition.defaultSpec !== undefined ||
        definition.nativeDefaultValue !== undefined ||
        backfill !== undefined ||
        nativeBackfill !== undefined
      ) {
        throw new TypeError(
          `A generated column cannot also have a default or backfill: ${name}.${columnName}`,
        );
      }
      if (definition.isUnique || primaryKey.includes(columnName)) {
        throw new TypeError(
          `Generated columns cannot be row-addressing keys: ${name}.${columnName}`,
        );
      }
    }
    if (definition.reference?.onDelete === "set null" && !definition.isNullable) {
      throw new TypeError(`ON DELETE SET NULL requires a nullable column: ${name}.${columnName}`);
    }
    const spec = definition.defaultSpec;
    if (spec === undefined) continue;
    validateColumnDefault(
      {
        name: columnName,
        type: definition.type,
        ...(definition.integer ? { integer: true } : {}),
        ...(definition.sqlDomain === undefined ? {} : { sqlDomain: definition.sqlDomain }),
        nullable: definition.isNullable,
        isUniqueKey:
          definition.isUnique || (primaryKey.length === 1 && primaryKey[0] === columnName),
        ...(definition.enumValues === undefined ? {} : { enumValues: definition.enumValues }),
      },
      spec,
    );
    if (spec.kind === "autoincrement" && definition.declaredTypeName === "real") {
      throw new TypeError(`Auto-increment cannot be used on a REAL column: ${columnName}`);
    }
    if (spec.kind === "literal" && definition.declaredTypeName !== undefined) {
      validateDeclaredColumnValue(definition, spec.value, `${name}.${columnName}`, "Value");
    }
    if (spec.kind === "literal" && definition.sqlDomain !== undefined) {
      normalizeSqlDomainValue(definition.sqlDomain, spec.value);
    }
  }
  const foreignKeys = options.foreignKeys ?? [];
  const constraintNames = new Set<string>();
  const foreignKeyNames = new Set<string>();
  for (const key of foreignKeys) {
    validateSchemaName(key.name, "FOREIGN KEY");
    if (key.enforced === false && key.onDelete !== undefined) {
      throw new TypeError(
        `Informational FOREIGN KEY ${key.name} cannot declare ON DELETE behavior`,
      );
    }
    if (foreignKeyNames.has(key.name)) {
      throw new TypeError(`Duplicate FOREIGN KEY in table ${name}: ${key.name}`);
    }
    foreignKeyNames.add(key.name);
    if (constraintNames.has(key.name)) {
      throw new TypeError(`Duplicate constraint in table ${name}: ${key.name}`);
    }
    constraintNames.add(key.name);
    if (key.columns.length === 0 || new Set(key.columns).size !== key.columns.length) {
      throw new TypeError(`FOREIGN KEY ${key.name} needs distinct child columns`);
    }
    if (
      key.references.columns.length === 0 ||
      new Set(key.references.columns).size !== key.references.columns.length
    ) {
      throw new TypeError(`FOREIGN KEY ${key.name} needs distinct parent columns`);
    }
    if (key.columns.length !== key.references.columns.length) {
      throw new TypeError(`FOREIGN KEY ${key.name} has different child and parent arity`);
    }
    validateSchemaName(key.references.table, "Referenced table");
    key.references.columns.forEach((columnName) =>
      validateSchemaName(columnName, "Referenced column"),
    );
    for (const columnName of key.columns) {
      const definition = columns[columnName];
      if (definition === undefined) {
        throw new TypeError(
          `FOREIGN KEY ${key.name} names an unknown column: ${name}.${columnName}`,
        );
      }
      if ((key.onDelete ?? "restrict") === "set null" && !definition.isNullable) {
        throw new TypeError(`FOREIGN KEY ${key.name} cannot SET NULL a NOT NULL column`);
      }
    }
  }
  const checks = options.checks ?? [];
  const checkNames = new Set<string>();
  for (const check of checks) {
    validateSchemaName(check.name, "CHECK");
    if (checkNames.has(check.name)) {
      throw new TypeError(`Duplicate CHECK in table ${name}: ${check.name}`);
    }
    checkNames.add(check.name);
    if (constraintNames.has(check.name)) {
      throw new TypeError(`Duplicate constraint in table ${name}: ${check.name}`);
    }
    constraintNames.add(check.name);
    if (check.sql.trim().length === 0) {
      throw new TypeError(`CHECK ${check.name} in table ${name} has no expression`);
    }
  }
  const rawIndexes = options.indexes ?? [];
  const indexNames = new Set<string>();
  const indexes: TableIndex[] = [];
  for (const index of rawIndexes) {
    validateSchemaName(index.name, "Index");
    if (indexNames.has(index.name)) {
      throw new TypeError(`Duplicate index in table ${name}: ${index.name}`);
    }
    indexNames.add(index.name);
    if (index.unique !== undefined && typeof index.unique !== "boolean") {
      throw new TypeError(`Index ${index.name} unique option must be a boolean`);
    }
    const rawIndexColumns: unknown = index.columns;
    if (!Array.isArray(rawIndexColumns) || index.columns.length === 0) {
      throw new TypeError(`Index ${index.name} in table ${name} needs at least one column`);
    }
    const seenIndexColumns = new Set<string>();
    const copiedColumns: TableIndexColumn[] = [];
    for (const entry of index.columns) {
      const columnName = typeof entry === "string" ? entry : entry.column;
      if (typeof columnName !== "string") {
        throw new TypeError(`Index ${index.name} in table ${name} has an invalid column entry`);
      }
      validateSchemaName(columnName, "Index column");
      if (!(columnName in columns)) {
        throw new TypeError(`Index ${index.name} names an unknown column: ${name}.${columnName}`);
      }
      if (seenIndexColumns.has(columnName)) {
        throw new TypeError(
          `Index ${index.name} in table ${name} columns must be distinct: ${columnName}`,
        );
      }
      seenIndexColumns.add(columnName);
      if (typeof entry === "string") {
        copiedColumns.push(entry);
      } else {
        const direction: unknown = entry.direction;
        if (direction !== undefined && direction !== "asc" && direction !== "desc") {
          throw new TypeError(
            `Index ${index.name} direction must be "asc" or "desc": ${JSON.stringify(direction)}`,
          );
        }
        const nulls: unknown = entry.nulls;
        if (nulls !== undefined && nulls !== "first" && nulls !== "last") {
          throw new TypeError(
            `Index ${index.name} nulls ordering must be "first" or "last": ${JSON.stringify(nulls)}`,
          );
        }
        copiedColumns.push({
          column: columnName,
          ...(direction === undefined ? {} : { direction }),
          ...(nulls === undefined ? {} : { nulls }),
        });
      }
    }
    indexes.push({
      name: index.name,
      columns: copiedColumns,
      ...(index.unique === undefined ? {} : { unique: index.unique }),
    });
  }
  return {
    kind: "table" as const,
    name,
    columns,
    primaryKey,
    foreignKeys,
    checks,
    indexes,
  };
}

const WIRE_STANDARD_STUB: AnyTable["~standard"] = {
  version: 1,
  vendor: "minnow",
  validate() {
    throw new TypeError("Wire-deserialized table does not support Standard Schema row validation");
  },
};

/** Validates and constructs a wire-deserialized table without attaching Standard Schema row validation. */
export function wireTable(
  name: string,
  columns: Record<string, AnyColumn>,
  options: TableOptions<Record<string, AnyColumn>, readonly string[]> = {},
): AnyTable {
  return { ...validateTableMetadata(name, columns, options), "~standard": WIRE_STANDARD_STUB };
}
