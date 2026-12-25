/** 1.0-only migration planning hooks (declared column types, native defaults/backfills, secondary indexes). */
import type { CatalogTable } from "../../engine/catalog.js";
import type {
  ExtendedCatalogColumn,
  NativeMigrationHooks,
} from "../../engine/migration-backfill.js";
import type {
  AnyTable,
  MigrationStep,
  NormalizedTableIndex,
  SchemaColumnType,
  TableIndex,
} from "../../engine/schema.js";
import type { SqlDomain } from "../../storage/types.js";
import { physicalTypeOfName, samePhysicalType } from "../types.js";

const INT64_MIN = -(2n ** 63n);
const INT64_MAX = 2n ** 63n - 1n;

type AnyColumn = AnyTable["columns"][string];

type ExtendedCatalogIndex = Omit<NonNullable<CatalogTable["indexes"]>[number], "columns"> & {
  readonly constraintOwned?: true;
  readonly managed?: boolean;
  readonly columns: ReadonlyArray<{
    readonly name: string;
    readonly direction: "asc" | "desc";
    readonly nulls?: "first" | "last";
  }>;
};

function normalizeBigIntBackfill(value: unknown): bigint {
  if (typeof value === "bigint") {
    if (value < INT64_MIN || value > INT64_MAX) {
      throw new TypeError("BIGINT backfill is out of 64-bit signed integer range");
    }
    return value;
  }
  if (typeof value === "number" && Number.isSafeInteger(value)) return BigInt(value);
  throw new TypeError("BIGINT backfill must be a bigint or safe integer");
}

function normalizeByteaBackfill(value: unknown): Uint8Array {
  if (!(value instanceof Uint8Array)) throw new TypeError("BYTEA backfill must be a Uint8Array");
  return new Uint8Array(value);
}

function bytesEqual(left: Uint8Array, right: Uint8Array): boolean {
  if (left.byteLength !== right.byteLength) return false;
  for (let i = 0; i < left.byteLength; i += 1) {
    if (left[i] !== right[i]) return false;
  }
  return true;
}

function nativeValuesEqual(
  left: bigint | Uint8Array | undefined,
  right: bigint | Uint8Array | undefined,
): boolean {
  if (left === undefined || right === undefined) return left === right;
  if (left instanceof Uint8Array || right instanceof Uint8Array) {
    return left instanceof Uint8Array && right instanceof Uint8Array && bytesEqual(left, right);
  }
  return left === right;
}

function canonicalDeclaredType(column: {
  readonly type: SchemaColumnType;
  readonly integer?: boolean;
  readonly sqlDomain?: SqlDomain;
  readonly declaredTypeName?: string;
}): string | undefined {
  if (column.sqlDomain !== undefined) return undefined;
  const name = column.declaredTypeName?.toLowerCase();
  if (column.type === "string") return name === "bytea" ? "bytea" : undefined;
  if (column.type !== "number") return undefined;
  if (name === "smallint" || name === "int2") return "smallint";
  if (name === "bigint" || name === "int8") return "bigint";
  if (name === "real" || name === "float4") return "real";
  if (name === "integer" || name === "int" || name === "int4") return "integer";
  if (name === "double precision" || name === "float8" || name === "float") {
    return "double precision";
  }
  return column.integer === true ? "integer" : "double precision";
}

function normalizeTableIndex(index: TableIndex): NormalizedTableIndex {
  return {
    name: index.name,
    unique: index.unique === true,
    columns: index.columns.map((entry) =>
      typeof entry === "string"
        ? { name: entry, direction: "asc" as const }
        : {
            name: entry.column,
            direction: entry.direction ?? ("asc" as const),
            ...(entry.nulls === undefined ? {} : { nulls: entry.nulls }),
          },
    ),
  };
}

function effectiveIndexNulls(
  direction: "asc" | "desc",
  nulls: "first" | "last" | undefined,
): "first" | "last" {
  return nulls ?? (direction === "desc" ? "first" : "last");
}

function indexDefinitionsMatch(
  existing: ExtendedCatalogIndex,
  declared: NormalizedTableIndex,
  renamedColumns: ReadonlyMap<string, string>,
): boolean {
  if (existing.state === "invalid") return false;
  if (existing.unique !== declared.unique) return false;
  if (existing.columns.length !== declared.columns.length) return false;
  return existing.columns.every((column, index) => {
    const target = declared.columns[index];
    if (target === undefined) return false;
    const effectiveName = renamedColumns.get(column.name) ?? column.name;
    return (
      effectiveName === target.name &&
      column.direction === target.direction &&
      effectiveIndexNulls(column.direction, column.nulls) ===
        effectiveIndexNulls(target.direction, target.nulls)
    );
  });
}

export const nativeMigrationHooks: NativeMigrationHooks = {
  onCreateTable(tableDefinition: AnyTable, steps: MigrationStep[]): void {
    for (const index of tableDefinition.indexes ?? []) {
      steps.push({
        kind: "create-index",
        tableName: tableDefinition.name,
        index: normalizeTableIndex(index),
      });
    }
  },
  resolveNativeBackfill(definition: AnyColumn): bigint | Uint8Array | undefined {
    const declared = definition.nativeBackfillValue;
    if (declared === undefined) return undefined;
    const raw = typeof declared === "function" ? declared() : declared;
    if (definition.declaredTypeName === "bigint") return normalizeBigIntBackfill(raw);
    if (definition.declaredTypeName === "bytea") return normalizeByteaBackfill(raw);
    return raw as bigint | Uint8Array;
  },
  validateDeclaredBackfill(definition: AnyColumn, value: unknown): void {
    if (definition.declaredTypeName === "smallint") {
      if (
        typeof value !== "number" ||
        !Number.isSafeInteger(value) ||
        value < -32_768 ||
        value > 32_767
      ) {
        throw new TypeError("Backfill value must be a smallint (-32768..32767): added column");
      }
      return;
    }
    if (definition.declaredTypeName === "real") {
      if (
        typeof value !== "number" ||
        !Number.isFinite(value) ||
        !Number.isFinite(Math.fround(value))
      ) {
        throw new TypeError("Backfill value must be a finite real: added column");
      }
    }
  },
  checkDeclaredType(
    existing: ExtendedCatalogColumn,
    defined: AnyColumn,
    tableName: string,
    columnName: string,
  ): void {
    const existingDeclaredType = canonicalDeclaredType(existing);
    const definedDeclaredType = canonicalDeclaredType(defined);
    if (existingDeclaredType !== definedDeclaredType) {
      throw new TypeError(
        `Column domains cannot change: ${tableName}.${columnName} (existing ${existingDeclaredType ?? existing.type}, schema says ${definedDeclaredType ?? defined.type})`,
      );
    }
  },
  sameArrayType(existing: SqlDomain | undefined, defined: SqlDomain | undefined): boolean {
    if (existing?.kind !== "array" || defined?.kind !== "array") return false;
    // `INTEGER[]`, as SQL records it, `integer[]` and `int4[]` are one type, as for a scalar.
    try {
      return samePhysicalType(
        physicalTypeOfName(existing.element),
        physicalTypeOfName(defined.element),
      );
    } catch {
      // An element type with no storage of its own: only the same name is the same type.
      return false;
    }
  },
  nativeValuesEqual,
  backfillsEqual(left: unknown, right: unknown): boolean | undefined {
    if (left instanceof Uint8Array || right instanceof Uint8Array) {
      return left instanceof Uint8Array && right instanceof Uint8Array && bytesEqual(left, right);
    }
    if (typeof left === "bigint" || typeof right === "bigint") {
      return left === right;
    }
    return undefined;
  },
  planTableIndexes(
    record: CatalogTable,
    tableDefinition: AnyTable,
    renamedColumns: ReadonlyMap<string, string>,
    steps: MigrationStep[],
  ) {
    const declaredIndexes = new Map(
      (tableDefinition.indexes ?? []).map((index) => [index.name, normalizeTableIndex(index)]),
    );
    const existingSecondaryIndexes = new Map<string, ExtendedCatalogIndex>();
    for (const index of (record.indexes ?? []) as readonly ExtendedCatalogIndex[]) {
      if (index.constraintOwned === true) continue;
      existingSecondaryIndexes.set(index.name, index);
    }
    const droppedIndexNames = new Set<string>();
    for (const [indexName, existingIndex] of existingSecondaryIndexes) {
      const declaredIndex = declaredIndexes.get(indexName);
      if (declaredIndex === undefined) {
        if (existingIndex.managed === true) {
          steps.push({ kind: "drop-index", tableName: tableDefinition.name, indexName });
          droppedIndexNames.add(indexName);
        }
        continue;
      }
      if (!indexDefinitionsMatch(existingIndex, declaredIndex, renamedColumns)) {
        if (existingIndex.managed !== true) {
          throw Object.assign(
            new TypeError(
              `Index ${indexName} on ${record.managed ? "managed" : "unmanaged"} table ${tableDefinition.name} is unmanaged and differs from schema declaration`,
            ),
            { sqlState: "0A000" },
          );
        }
        steps.push({ kind: "drop-index", tableName: tableDefinition.name, indexName });
        droppedIndexNames.add(indexName);
      }
    }
    const recordAfterIndexDrops: CatalogTable =
      droppedIndexNames.size === 0 || record.indexes === undefined
        ? record
        : {
            ...record,
            indexes: record.indexes.filter((index) => !droppedIndexNames.has(index.name)),
          };
    return {
      recordAfterIndexDrops,
      emitCreates(): void {
        for (const [indexName, declaredIndex] of declaredIndexes) {
          if (!existingSecondaryIndexes.has(indexName) || droppedIndexNames.has(indexName)) {
            steps.push({
              kind: "create-index",
              tableName: tableDefinition.name,
              index: declaredIndex,
            });
          }
        }
      },
    };
  },
};
