import type { CatalogColumnDescription, MinnowSqlDriver } from "@minnowdb/core";
import type {
  ColumnMetadata,
  DatabaseIntrospector,
  DatabaseMetadataOptions,
  SchemaMetadata,
  TableMetadata,
} from "kysely";
import { DEFAULT_MIGRATION_LOCK_TABLE, DEFAULT_MIGRATION_TABLE } from "kysely/migration";

function columnMetadata(column: CatalogColumnDescription): ColumnMetadata {
  const autoIncrementing = column.autoIncrement || column.identity !== null;
  return {
    name: column.name,
    dataType: column.sqlType,
    isAutoIncrementing: autoIncrementing,
    isNullable: column.nullable,
    hasDefaultValue: column.defaultSql !== null || autoIncrementing,
  };
}

/** Catalog-backed introspection without pretending the embedded database has schemas. */
export class MinnowKyselyIntrospector implements DatabaseIntrospector {
  readonly #driver: MinnowSqlDriver;

  constructor(driver: MinnowSqlDriver) {
    this.#driver = driver;
  }

  async getSchemas(): Promise<SchemaMetadata[]> {
    return [];
  }

  async getTables(
    options: DatabaseMetadataOptions = { withInternalKyselyTables: false },
  ): Promise<TableMetadata[]> {
    const catalog = await this.#driver.describeCatalog();
    const internal = new Set([DEFAULT_MIGRATION_TABLE, DEFAULT_MIGRATION_LOCK_TABLE]);
    const include = (name: string): boolean =>
      options.withInternalKyselyTables || !internal.has(name);
    return [
      ...catalog.tables
        .filter(({ name }) => include(name))
        .map((table) => ({
          name: table.name,
          isView: false,
          isForeign: false,
          columns: table.columns.map(columnMetadata),
        })),
      ...catalog.views
        .filter(({ name }) => include(name))
        .map((view) => ({
          name: view.name,
          isView: true,
          isForeign: false,
          columns: view.columns.map((column) => ({
            name: column.name,
            dataType: column.sqlType,
            isAutoIncrementing: false,
            isNullable: column.nullable,
            hasDefaultValue: false,
          })),
        })),
    ].sort((left, right) => left.name.localeCompare(right.name));
  }
}
