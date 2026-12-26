import type {
  ColumnDefault,
  ColumnGenerated,
  SecondaryIndexState,
  SimpleDataType,
  SqlDomain,
} from "../storage/types.js";

/**
 * The published shape of the catalog: everything a schema tool needs to diff a live database
 * against a desired schema, without reading engine internals.
 *
 * The distinction from `listTables()` is identity. `TableDefinition` answers "what can I select,
 * and of what type", which is enough to render a table and not enough to plan a migration: a
 * rename is only expressible because a column keeps a stable ID across it, and a constraint can
 * only be diffed if it is visible in the first place. This carries both, plus the derived facts
 * (auto-increment, view bodies, the columns each CHECK and generated expression reads) that a
 * planner would otherwise have to reverse-engineer — the last one with a SQL compiler.
 */

export interface CatalogColumn {
  /** Stable across renames. Diffing a rename is not expressible without it. */
  readonly id: string;
  readonly name: string;
  readonly type: SimpleDataType;
  /** True for SQL INTEGER/SMALLINT/BIGINT columns, whose values must stay exactly representable. */
  readonly integer?: true;
  readonly sqlDomain?: SqlDomain;
  /**
   * True for a datetime column declared `TIMESTAMP` (without time zone), whose SQL text has no
   * zone. Absent for `TIMESTAMPTZ`, the default.
   */
  readonly withoutTimeZone?: true;
  readonly nullable: boolean;
  /** Filled for omitted or SQL DEFAULT insert slots; never applied at read time. */
  readonly defaultValue?: ColumnDefault;
  /** Stored expression maintained by the engine; callers cannot assign this column. */
  readonly generatedValue?: CatalogGenerated;
  /** String columns only: the closed set of values writes may draw from. */
  readonly enumValues?: readonly string[];
  /** Derived from the default spec, because a planner should not have to decode one. */
  readonly isAutoIncrementing: boolean;
  /** What rows written before this column existed read as, instead of NULL. */
  readonly backfill?: boolean | number | string | Date;
}

/** A stored generated expression, with the sibling columns it reads. */
export interface CatalogGenerated extends ColumnGenerated {
  /**
   * The table's columns the expression reads, unqualified, as the engine resolved them. Absent
   * when the engine cannot re-read the stored text, and in catalogs from versions before these
   * lists were published; a migration then refuses to drop or rename any column of the table
   * rather than guess.
   */
  readonly columns?: readonly string[];
}

export interface CatalogForeignKey {
  readonly name: string;
  readonly columns: readonly string[];
  readonly parentTable: string;
  readonly parentColumns: readonly string[];
  readonly onDelete: "restrict" | "cascade" | "set null" | "no action" | "set default";
  /** Native 1.0 catalogs retain the effective action. Omission's product default is follow. */
  readonly onUpdate?: "follow" | "restrict" | "cascade" | "set null" | "no action" | "set default";
  /** Whether writes and parent deletes enforce this relationship. */
  readonly enforced: boolean;
}

export interface CatalogCheck {
  readonly name: string;
  /** The boolean expression's text, as declared. */
  readonly sql: string;
  /** The table's columns the condition reads; absent exactly as `CatalogGenerated.columns` is. */
  readonly columns?: readonly string[];
}

export interface CatalogTrigger {
  /** Immutable durable identity; stable until this exact trigger is dropped. */
  readonly id: string;
  readonly name: string;
  readonly event: "insert" | "update" | "delete";
  readonly timing: "before" | "after";
}

/** One SQL-declared secondary index, in declared key order. */
export interface CatalogIndex {
  readonly name: string;
  readonly columns: ReadonlyArray<{
    readonly name: string;
    readonly direction: "asc" | "desc";
  }>;
  readonly unique: boolean;
  /** Build health is visible so inspection tools never present an invalid accelerator as ready. */
  readonly state: SecondaryIndexState;
}

export interface CatalogTable {
  readonly name: string;
  /**
   * True when a migration created this table. The schema is then authoritative over it and may
   * drop it; a table created with `CREATE TABLE` belongs to no schema and is never removed by
   * one. See `CatalogView.managed`, which follows the same rule.
   */
  readonly managed: boolean;
  readonly columns: readonly CatalogColumn[];
  /** The unique key's column ID, absent on a table declared without one. */
  readonly uniqueKeyColumnId?: string;
  /** Declared PRIMARY KEY columns, including composite keys, in comparison order. */
  readonly primaryKeyColumnIds?: readonly string[];
  readonly foreignKeys: readonly CatalogForeignKey[];
  readonly checks: readonly CatalogCheck[];
  /** SQL-declared secondary indexes. Absent in catalogs produced before index introspection. */
  readonly indexes?: readonly CatalogIndex[];
  /**
   * Reported but not declarable through the schema DSL: a trigger's body is a statement, not a
   * column, so it stays SQL-only. A tool that rewrites triggers still needs to see them.
   */
  readonly triggers: readonly CatalogTrigger[];
}

export interface CatalogView {
  readonly name: string;
  /** The query text the view stands for. */
  readonly sql: string;
  /** The query's inferred output schema, so a view answers the same questions a table does. */
  readonly columns: readonly CatalogColumn[];
  /**
   * True when a migration created this view from a schema declaration. The schema is then
   * authoritative over it and may drop it; a view created with `CREATE VIEW` — or one written
   * before this was recorded — is not owned by any schema and no migration removes it.
   */
  readonly managed: boolean;
}

/** The tables and views of a database, as `catalog()` returns them. */
export interface Catalog {
  readonly tables: readonly CatalogTable[];
  readonly views: readonly CatalogView[];
}
