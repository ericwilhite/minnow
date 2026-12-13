/** Shipped schema planner steps, translated to the same checked native changes as SQL DDL. */
import { declaredForeignKeys, type AnyTable, type MigrationStep } from "../../engine/schema.js";
type AnyColumn = AnyTable["columns"][string];
import { defaultSourceOf } from "../access/catalog-default-source.js";
import type { CatalogChange, CatalogView, TableInput } from "../access/catalog.js";
import type { Lowerer, LoweringContext } from "./lowerer.js";
import {
  backfillMetadata,
  currentInput,
  defaultSqlOf,
  missingValue,
  schemaName,
  tableInput,
  validateRules,
} from "./ddl.js";
import { declaredColumnType, type FrontEndColumn } from "./columns.js";
import { decimalBackfillText } from "./catalog-schema.js";
import { PlanningError, unsupported } from "./errors.js";
import { floatLiteral, integerLiteral } from "./literals.js";
import { samePhysicalType, type PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";

function front(name: string, column: AnyColumn): FrontEndColumn {
  return {
    name,
    type: column.type,
    nullable: column.isNullable,
    ...(column.integer ? { integer: true } : {}),
    ...(column.declaredTypeName === undefined
      ? {}
      : {
          declaredTypeName: column.declaredTypeName as Exclude<
            FrontEndColumn["declaredTypeName"],
            undefined
          >,
        }),
    ...(column.sqlDomain === undefined ? {} : { sqlDomain: column.sqlDomain }),
    ...(column.withoutTimeZone === undefined ? {} : { withoutTimeZone: true }),
    ...(column.defaultSpec === undefined ? {} : { defaultValue: column.defaultSpec }),
    ...(column.generatedSpec === undefined ? {} : { generatedValue: column.generatedSpec }),
    ...(column.enumValues === undefined ? {} : { enumValues: column.enumValues }),
  };
}

function nativeDefaultSql(value: bigint | Uint8Array): string {
  if (typeof value === "bigint") return value.toString();
  let hex = "";
  for (let i = 0; i < value.byteLength; i += 1) {
    hex += (value[i] ?? 0).toString(16).padStart(2, "0");
  }
  return `'\\x${hex}'`;
}

function nativeMissingVector(value: bigint | number | Uint8Array, type: PhysicalType): FlatVector {
  if (type.kind === "int64") {
    if (typeof value !== "bigint" && typeof value !== "number") {
      throw new PlanningError("Invalid bigint backfill", "22P02");
    }
    const n = typeof value === "bigint" ? value : BigInt(value);
    const literal = integerLiteral(n, type);
    if (literal?.op !== "literal") {
      throw new PlanningError("value out of range for type bigint", "22003");
    }
    return literal.value;
  }
  if (type.kind === "float32") {
    const rounded = Math.fround(value as number);
    if (!Number.isFinite(rounded)) {
      throw new PlanningError("value out of range: overflow", "22003");
    }
    const literal = floatLiteral(rounded, type);
    if (literal.op !== "literal") {
      throw new PlanningError("Invalid real backfill", "XX000");
    }
    return literal.value;
  }
  if (type.kind === "bytes") {
    const bytes = new Uint8Array(value as Uint8Array);
    return {
      form: "flat",
      type,
      length: 1,
      validity: null,
      data: { layout: "varlen", bytes, offsets: Int32Array.of(0, bytes.length) },
    };
  }
  throw new PlanningError(`Unsupported native backfill type ${type.kind}`, "XX000");
}

function relationExists(catalog: CatalogView, name: string): boolean {
  return (
    catalog.tableByName(name) !== undefined ||
    catalog.views.some((view) => view.name === name) ||
    catalog.sequences.some((sequence) => sequence.name === name) ||
    catalog.tables.some((table) => table.indexes.some((index) => index.name === name))
  );
}

/** Compare a re-declared NUMERIC or REAL backfill in the same form as `inspectCatalog` reads it. */
export function migrationBackfill(
  name: string,
  column: AnyColumn,
  value: boolean | number | string | Date,
  catalog: CatalogView,
): boolean | number | string | Date {
  if (column.declaredTypeName === "real" && typeof value === "number") {
    return Math.fround(value);
  }
  if (column.sqlDomain?.kind !== "numeric") return value;
  const definition = front(name, column);
  const { type } = declaredColumnType(definition, name, catalog);
  const data = missingValue({ ...definition, backfill: value }, type, catalog)?.data;
  return data?.layout === "decimal" ? decimalBackfillText(data) : value;
}

function create(def: AnyTable, catalog: CatalogView): CatalogChange {
  const unique = Object.entries(def.columns).find(([, column]) => column.isUnique)?.[0];
  const entries = Object.entries(def.columns);
  const nativeDefaults = new Map<string, bigint | Uint8Array>();
  const nativeBackfills = new Map<string, bigint | number | Uint8Array>();
  const built = tableInput(
    {
      name: def.name,
      managed: true,
      columns: entries.map(([name, column]) => {
        if (column.nativeDefaultValue !== undefined) {
          nativeDefaults.set(name, column.nativeDefaultValue);
        }
        if (column.nativeBackfillValue !== undefined) {
          const resolved =
            typeof column.nativeBackfillValue === "function"
              ? column.nativeBackfillValue()
              : column.nativeBackfillValue;
          nativeBackfills.set(name, resolved);
          return front(name, column);
        }
        const backfill = column.backfillValue;
        if (backfill !== undefined && column.declaredTypeName === "real") {
          const resolved = typeof backfill === "function" ? backfill() : backfill;
          nativeBackfills.set(name, resolved as number);
          return front(name, column);
        }
        return {
          ...front(name, column),
          ...(backfill === undefined
            ? {}
            : { backfill: typeof backfill === "function" ? backfill() : backfill }),
        };
      }),
      checks: def.checks,
      ...(def.primaryKey.length
        ? { compositePrimaryKey: def.primaryKey }
        : unique === undefined
          ? {}
          : { uniqueKey: unique }),
      foreignKeys: declaredForeignKeys(def).map((key) => ({
        name: key.name,
        columns: key.columns,
        column: key.columns[0] ?? "",
        parentTable: key.parentTable,
        parentColumns: key.parentColumns,
        onDelete: key.onDelete,
        enforced: key.enforced,
      })),
    },
    catalog,
    "schema",
  );
  if (nativeDefaults.size === 0 && nativeBackfills.size === 0) {
    return { kind: "createTable", table: built };
  }
  const patchedColumns = built.columns.map((column) => {
    const nativeDefault = nativeDefaults.get(column.name);
    const nativeBackfill = nativeBackfills.get(column.name);
    if (nativeDefault === undefined && nativeBackfill === undefined) return column;
    return {
      ...column,
      ...(nativeDefault === undefined ? {} : { defaultSql: nativeDefaultSql(nativeDefault) }),
      ...(nativeBackfill === undefined
        ? {}
        : { missing: nativeMissingVector(nativeBackfill, column.type) }),
    };
  });
  const patched: TableInput = { ...built, columns: patchedColumns };
  return {
    kind: "createTable",
    table: nativeDefaults.size > 0 ? validateRules(patched, catalog) : patched,
  };
}
export function lowerMigrationStep(
  step: MigrationStep,
  catalog: CatalogView,
  lowerer: Pick<Lowerer, "lower">,
  context: Omit<LoweringContext, "catalog">,
  identityStart?: bigint,
): CatalogChange | null {
  if (step.kind === "create-table") return create(step.table, catalog);
  if (step.kind === "replace-view") {
    const lowered = lowerer.lower(
      `CREATE OR REPLACE VIEW "${step.view.name.replaceAll('"', '""')}" AS ${step.view.sql}`,
      { ...context, catalog },
    );
    if (
      lowered.kind !== "ddl" ||
      !lowered.change ||
      (lowered.change.kind !== "createView" && lowered.change.kind !== "replaceView")
    )
      throw new PlanningError("Missing view migration change", "XX000");
    const change = lowered.change;
    const expected = tableInput(
      {
        name: step.view.name,
        columns: Object.entries(step.view.columns).map(([name, column]) => front(name, column)),
      },
      catalog,
      "schema",
    ).columns;
    const actual = change.view.outputs ?? [];
    if (
      expected.length !== actual.length ||
      expected.some(
        (column, i) =>
          column.name !== actual.at(i)?.name ||
          !samePhysicalType(column.type, actual.at(i)?.type ?? column.type),
      )
    )
      throw new PlanningError(
        `View ${step.view.name} does not produce its declared columns`,
        "42804",
      );
    return change.kind === "createView"
      ? { ...change, view: { ...change.view, managed: true } }
      : { ...change, view: { ...change.view, managed: change.view.managed === true } };
  }
  if (step.kind === "drop-view") {
    const view = catalog.views.find((view) => view.name === step.viewName);
    return view ? { kind: "dropView", viewId: view.id } : null;
  }
  const table = catalog.tableByName(step.tableName);
  if (!table) throw new PlanningError(`relation "${step.tableName}" does not exist`, "42P01");
  if (step.kind === "drop-table") return { kind: "dropTable", tableId: table.id };
  if (step.kind === "create-index") {
    schemaName(step.index.name);
    if (relationExists(catalog, step.index.name)) {
      throw new PlanningError(`relation "${step.index.name}" already exists`, "42P07");
    }
    const columnIds = step.index.columns.map((entry) => {
      const column = table.columns.find((candidate) => candidate.name === entry.name);
      if (!column) {
        throw new PlanningError(
          `column "${entry.name}" named in index ${step.index.name} does not exist`,
          "42703",
        );
      }
      return column.id;
    });
    const hasExplicitNulls = step.index.columns.some((entry) => entry.nulls !== undefined);
    return {
      kind: "createIndex",
      index: {
        name: step.index.name,
        tableId: table.id,
        columnIds,
        directions: step.index.columns.map((entry) => entry.direction),
        ...(hasExplicitNulls
          ? {
              nulls: step.index.columns.map(
                (entry) => entry.nulls ?? (entry.direction === "desc" ? "first" : "last"),
              ),
            }
          : {}),
        managed: true,
        unique: step.index.unique,
        role: "secondary",
      },
    };
  }
  if (step.kind === "drop-index") {
    const index = table.indexes.find((entry) => entry.name === step.indexName);
    if (!index) return null;
    return { kind: "dropIndex", indexId: index.id };
  }
  const { input, columns } = currentInput(table);
  if (step.kind === "rename-column" || step.kind === "drop-column") {
    const quote = (name: string) => `"${name.replaceAll('"', '""')}"`;
    const sql =
      step.kind === "rename-column"
        ? `ALTER TABLE ${quote(table.name)} RENAME COLUMN ${quote(step.from)} TO ${quote(step.to)}`
        : `ALTER TABLE ${quote(table.name)} DROP COLUMN ${quote(step.columnName)}`;
    const lowered = lowerer.lower(sql, { ...context, catalog });
    if (lowered.kind !== "ddl") throw new PlanningError("Missing column migration change", "XX000");
    return lowered.change;
  }
  if (step.kind === "alter-foreign-keys") {
    const foreignKeys: Array<TableInput["foreignKeys"][number]> = [];
    for (const key of step.foreignKeys) {
      schemaName(key.name);
      const previous = table.foreignKeys.find((old) => old.name === key.name);
      const childPositions = key.columns.map((name) => {
        const idx = columns.findIndex((column) => column.name === name);
        if (idx < 0)
          throw new PlanningError(
            `column "${name}" named in foreign key ${key.name} does not exist`,
            "42703",
          );
        return idx;
      });
      const parent = catalog.tableByName(key.parentTable),
        parentIds = key.parentColumns.map(
          (name) => parent?.columns.find((column) => column.name === name)?.id,
        );
      const index = parent?.indexes.find(
        (index) =>
          index.unique &&
          index.columnIds.length === parentIds.length &&
          index.columnIds.every((id, i) => id === parentIds[i]),
      );
      if (!parent || !index)
        throw new PlanningError(`foreign key ${key.name} names no unique parent key`, "42830");
      if (key.enforced && key.onDelete === "set null") {
        for (const pos of childPositions) {
          if (columns[pos]?.nullable === false)
            throw new PlanningError(
              `foreign key ${key.name} with ON DELETE SET NULL requires nullable columns`,
              "42830",
            );
        }
      }
      foreignKeys.push({
        ...(previous ? { id: previous.id } : {}),
        name: key.name,
        columns: childPositions,
        parentTableId: parent.id,
        parentIndexId: index.id,
        onDelete: key.onDelete === "set null" ? "setNull" : key.onDelete,
        enforced: key.enforced,
      });
    }
    return { kind: "alterTable", tableId: table.id, table: { ...input, columns, foreignKeys } };
  }
  const position = columns.findIndex((column) => column.name === step.columnName);
  if (step.kind === "add-column") {
    schemaName(step.columnName);
    if (step.definition.generatedSpec)
      throw unsupported("alterTable", "adding a stored generated column requires a rewrite");
    const declaration = front(step.columnName, step.definition);
    const widths: FrontEndColumn =
      declaration.type === "number" &&
      !declaration.sqlDomain &&
      declaration.declaredTypeName === undefined
        ? {
            ...declaration,
            declaredTypeName: declaration.integer
              ? ("integer" as const)
              : ("double precision" as const),
          }
        : declaration;
    const { type, declared } = declaredColumnType(
      widths,
      `${table.name}.${step.columnName}`,
      catalog,
    );
    const nativeDefault = step.definition.nativeDefaultValue;
    const defaultSource =
      nativeDefault !== undefined ? undefined : defaultSourceOf(step.definition.defaultSpec);
    const defaultSql =
      nativeDefault !== undefined
        ? nativeDefaultSql(nativeDefault)
        : defaultSqlOf(step.definition.defaultSpec, step.columnName);
    const missing =
      step.nativeBackfill !== undefined
        ? nativeMissingVector(step.nativeBackfill, type)
        : step.backfill === undefined
          ? null
          : type.kind === "float32"
            ? nativeMissingVector(step.backfill as number, type)
            : missingValue({ ...widths, backfill: step.backfill }, type, catalog);
    columns.push({
      name: step.columnName,
      type,
      declared,
      nullable: step.definition.isNullable,
      defaultSql,
      ...(defaultSource === undefined ? {} : { defaultSource }),
      generatedSql: null,
      identitySequence: null,
      missing,
      ...backfillMetadata(step.backfill, type),
      ...(step.definition.enumValues ? { allowedValues: step.definition.enumValues } : {}),
    });
  } else {
    const column = columns[position];
    if (!column) throw new PlanningError(`column "${step.columnName}" does not exist`, "42703");
    switch (step.kind) {
      case "widen-nullable":
        columns[position] = { ...column, nullable: true };
        break;
      case "tighten-nullable":
        columns[position] = { ...column, nullable: false };
        break;
      case "widen-enum": {
        const { allowedValues: _allowed, declared, ...rest } = column;
        const { enumValues: _values, ...descriptor } = declared;
        void _allowed;
        void _values;
        columns[position] = {
          ...rest,
          declared: {
            ...descriptor,
            ...(step.enumValues === null ? {} : { enumValues: step.enumValues }),
          },
          ...(step.enumValues === null ? {} : { allowedValues: step.enumValues }),
        };
        break;
      }
      case "alter-default": {
        const { defaultSource: _source, ...rest } = column;
        void _source;
        if (step.nativeDefaultValue !== undefined && step.nativeDefaultValue !== null) {
          columns[position] = {
            ...rest,
            defaultSql: nativeDefaultSql(step.nativeDefaultValue),
          };
        } else {
          const defaultSource = defaultSourceOf(step.defaultValue ?? undefined);
          columns[position] = {
            ...rest,
            defaultSql: defaultSqlOf(step.defaultValue ?? undefined, column.name),
            ...(defaultSource === undefined ? {} : { defaultSource }),
          };
        }
        break;
      }
      case "set-auto-increment": {
        const { autoIncrement: _auto, defaultSource: _source, ...rest } = column;
        void _auto;
        void _source;
        columns[position] = {
          ...rest,
          identitySequence: step.enabled ? column.identitySequence : null,
          defaultSql: null,
          ...(step.enabled
            ? { autoIncrement: true, identity: { start: identityStart ?? 1n, increment: 1n } }
            : {}),
        };
        break;
      }
      case "alter-generated":
        if (step.generatedValue?.sql !== column.generatedSql)
          throw unsupported(
            "alterTable",
            "changing a stored generated expression requires a rewrite",
          );
        break;
    }
  }
  return {
    kind: "alterTable",
    tableId: table.id,
    table: validateRules({ ...input, columns }, catalog),
  };
}
