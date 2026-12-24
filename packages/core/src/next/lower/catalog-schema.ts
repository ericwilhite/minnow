/** Public schema introspection over stable native identities, shared by migration planning. */
import type { Catalog as SchemaCatalog, CatalogColumn } from "../../engine/catalog.js";
import type { ColumnDefault } from "../../storage/types.js";
import { compileNativeDefaultExpression, compileWithDeclaredTypes } from "../../engine/query.js";
import type { CatalogView, ColumnDef } from "../access/catalog.js";
import { isSqlAddedValue } from "../access/added-value.js";
import { readDefaultLiteral } from "../access/catalog-default-source.js";
import { INT64_MAX, INT64_MIN } from "../types.js";
import { int64At } from "../vector/int64.js";
import { decodeUtf8 } from "../vector/varlen.js";
import { formatDate, formatTimestamp, PG_EPOCH_UNIX_MICROS } from "../temporal.js";
import { formatSqlInterval, formatSqlTime } from "../temporal-text.js";
import { coefficientAt, scaleAt, specialAt, type DecimalData } from "../vector/vector.js";

export function decimalBackfillText(data: DecimalData): string {
  const special = specialAt(data, 0);
  if (special !== 0) return special === 1 ? "NaN" : special === 2 ? "Infinity" : "-Infinity";
  const n = coefficientAt(data, 0),
    scale = scaleAt(data, 0),
    digits = (n < 0n ? -n : n).toString().padStart(scale + 1, "0"),
    end = digits.length - scale;
  return `${n < 0n ? "-" : ""}${scale === 0 ? digits : `${digits.slice(0, end)}.${digits.slice(end)}`}`;
}

function decodeHexByteaLiteral(sql: string): Uint8Array | undefined {
  const match = /^'\\x((?:[0-9a-fA-F]{2})*)'$/u.exec(sql);
  if (match === null) return undefined;
  const hex = match[1] ?? "";
  const bytes = new Uint8Array(hex.length / 2);
  for (let i = 0; i < bytes.length; i += 1) {
    bytes[i] = Number.parseInt(hex.slice(i * 2, i * 2 + 2), 16);
  }
  return bytes;
}

function backfill(column: ColumnDef): {
  readonly backfill?: boolean | number | string | Date;
  readonly nativeBackfill?: bigint | Uint8Array;
} {
  const value = column.missing;
  if (!value || (value.validity !== null && ((value.validity[0] ?? 0) & 1) === 0)) return {};
  if (column.backfillNegativeZero) return { backfill: -0 };
  const data = value.data;
  switch (data.layout) {
    case "bool":
      return { backfill: data.values[0] === 1 };
    case "i32": {
      const value = data.values[0];
      if (value === undefined) return {};
      return {
        backfill: column.type.kind === "date" ? formatDate(value) : value,
      };
    }
    case "f32":
    case "f64": {
      const value = data.values[0];
      return value === undefined ? {} : { backfill: value };
    }
    case "varlen":
      if (column.type.kind === "bytes") {
        return {
          nativeBackfill: data.bytes.slice(
            data.offsets[0] ?? 0,
            data.offsets[1] ?? data.bytes.length,
          ),
        };
      }
      // An array's stored bytes are not text, and no schema declares an array backfill.
      if (column.type.kind === "array") return {};
      return { backfill: decodeUtf8(data, 0) };
    case "int64": {
      const n = int64At(data.values, 0);
      if (column.type.kind === "timestamp") {
        const micros = n + PG_EPOCH_UNIX_MICROS;
        const date = new Date(Number(micros / 1000n));
        // A Date holds milliseconds within its own range: any other instant is its text.
        return Number.isFinite(date.getTime()) && micros % 1000n === 0n
          ? { backfill: date }
          : { backfill: formatTimestamp(n, column.type.zoned) };
      }
      if (column.type.kind === "time") return { backfill: formatSqlTime(n) };
      if (
        column.type.kind === "int64" &&
        column.declared.declaredTypeName?.toLowerCase() === "bigint"
      ) {
        return { nativeBackfill: n };
      }
      return { backfill: Number.isSafeInteger(Number(n)) ? Number(n) : n.toString() };
    }
    case "decimal":
      return { backfill: decimalBackfillText(data) };
    case "interval":
      return {
        backfill: formatSqlInterval(
          data.months[0] ?? 0,
          data.days[0] ?? 0,
          int64At(data.micros, 0),
        ),
      };
    case "fixed16":
      return {
        backfill: [...data.bytes]
          .map((byte) => byte.toString(16).padStart(2, "0"))
          .join("")
          .replace(/^(.{8})(.{4})(.{4})(.{4})(.{12})$/u, "$1-$2-$3-$4-$5"),
      };
  }
}

function defaultOf(column: ColumnDef): {
  readonly defaultValue?: ColumnDefault;
  readonly nativeDefault?: bigint | Uint8Array;
} {
  if (column.identitySequence !== null) return { defaultValue: { kind: "autoincrement" } };
  if (column.defaultSql === null) return {};
  if (column.defaultSource === "expression")
    return { defaultValue: { kind: "expression", sql: column.defaultSql } };
  if (column.defaultSource !== undefined)
    return {
      defaultValue: {
        kind: "literal",
        value: readDefaultLiteral(column.defaultSource, column.defaultSql),
      },
    };
  if (column.type.kind === "int64" && /^[+-]?\d+$/u.test(column.defaultSql)) {
    const parsed = BigInt(column.defaultSql);
    if (parsed >= INT64_MIN && parsed <= INT64_MAX) return { nativeDefault: parsed };
  }
  if (column.type.kind === "bytes") {
    const bytes = decodeHexByteaLiteral(column.defaultSql);
    if (bytes !== undefined) return { nativeDefault: bytes };
  }
  const expression = compileWithDeclaredTypes(() =>
    compileNativeDefaultExpression(column.defaultSql ?? "NULL"),
  );
  if (
    expression.kind === "literal" &&
    expression.value !== null &&
    (typeof expression.value === "string" ||
      typeof expression.value === "number" ||
      typeof expression.value === "boolean" ||
      expression.value instanceof Date)
  )
    return { defaultValue: { kind: "literal", value: expression.value } };
  return { defaultValue: { kind: "expression", sql: column.defaultSql } };
}

export function inspectCatalog(catalog: CatalogView): SchemaCatalog {
  const column = (def: ColumnDef, siblings: readonly ColumnDef[]): CatalogColumn => {
    const defaults = defaultOf(def),
      missing = backfill(def);
    return {
      id: String(def.id),
      name: def.name,
      ...def.declared,
      nullable: def.nullable,
      isAutoIncrementing: def.identitySequence !== null,
      ...defaults,
      ...missing,
      ...(isSqlAddedValue(def) ? { backfillFromSql: true as const } : {}),
      ...(def.allowedValues === undefined ? {} : { enumValues: def.allowedValues }),
      ...(def.generatedSql === null
        ? {}
        : {
            generatedValue: {
              kind: "stored",
              sql: def.generatedSql,
              ...(def.generatedDependencies
                ? {
                    columns: def.generatedDependencies.columnIds.map(
                      (id) => siblings.find((column) => column.id === id)?.name ?? "",
                    ),
                  }
                : {}),
            },
          }),
    };
  };
  return {
    tables: catalog.tables.map((table) => {
      const primary = table.indexes.find((index) => index.id === table.primaryKey);
      return {
        name: table.name,
        managed: table.managed === true,
        columns: table.columns.map((def) => column(def, table.columns)),
        triggers: catalog.triggers
          .filter((trigger) => trigger.tableId === table.id)
          .map((trigger) => ({
            id: String(trigger.id),
            name: trigger.name,
            event: trigger.event,
            timing: trigger.timing,
          })),
        ...(primary === undefined
          ? {}
          : {
              primaryKeyColumnIds: primary.columnIds.map(String),
              ...(primary.columnIds.length === 1
                ? { uniqueKeyColumnId: String(primary.columnIds[0]) }
                : {}),
            }),
        checks: table.checks.map((check) => ({
          name: check.name,
          sql: check.conditionSql,
          columns: check.columnIds.map(
            (id) => table.columns.find((column) => column.id === id)?.name ?? "",
          ),
        })),
        foreignKeys: table.foreignKeys.map((key) => {
          const parent = catalog.table(key.parentTableId),
            index = parent?.indexes.find((index) => index.id === key.parentIndexId);
          return {
            name: key.name,
            columns: key.columnIds.map(
              (id) => table.columns.find((column) => column.id === id)?.name ?? "",
            ),
            parentTable: parent?.name ?? key.parentName ?? `dropped:${String(key.parentTableId)}`,
            parentColumns:
              index?.columnIds.map(
                (id) => parent?.columns.find((column) => column.id === id)?.name ?? "",
              ) ??
              key.parentColumnNames ??
              [],
            onDelete:
              key.onDelete === "setNull"
                ? ("set null" as const)
                : key.onDelete === "setDefault"
                  ? ("set default" as const)
                  : key.onDelete === "noAction"
                    ? ("no action" as const)
                    : key.onDelete,
            onUpdate:
              key.onUpdate === "setNull"
                ? ("set null" as const)
                : key.onUpdate === "setDefault"
                  ? ("set default" as const)
                  : key.onUpdate === "noAction"
                    ? ("no action" as const)
                    : key.onUpdate,
            enforced: key.enforced,
          };
        }),
        indexes: table.indexes
          .filter((index) => index.role === "secondary" || index.role === "unique")
          .map((index) => ({
            name: index.name,
            unique: index.unique,
            state: index.invalid ? ("invalid" as const) : ("ready" as const),
            ...(index.role === "unique" ? { constraintOwned: true as const } : {}),
            ...(index.managed === true ? { managed: true as const } : {}),
            columns: index.columnIds.map((id, i) => ({
              name: table.columns.find((column) => column.id === id)?.name ?? "",
              direction: index.directions?.[i] ?? ("asc" as const),
              ...(index.nulls?.[i] === undefined ? {} : { nulls: index.nulls[i] }),
            })),
          })),
      };
    }),
    views: catalog.views.map((view) => ({
      name: view.name,
      sql: view.bodySql,
      managed: view.managed === true,
      columns: (view.outputs ?? []).map((output, i) => ({
        id: `view:${String(view.id)}:${String(i)}`,
        name: output.name,
        ...output.declared,
        nullable: output.nullable,
        isAutoIncrementing: false,
      })),
    })),
  };
}
