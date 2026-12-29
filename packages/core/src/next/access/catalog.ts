/**
 * The catalog as the core stores and serves it. Lowering reads
 * it to resolve names and compile defaults, checks and generated columns; the executor reads
 * column types and index definitions; the write path enforces what it declares.
 *
 * ## Rules
 * - **Plain, immutable data.** A `CatalogView` never changes; a DDL statement produces a new one.
 *   Its `version` increases with every change, committed or not, and is never reused (a rolled
 *   back DDL burns its version), so `(statement text, version)` is a safe plan-cache key
 *   (ir/ir.ts `PhysicalPlan.catalogVersion`).
 * - **Stable ids.** Table, column, index, constraint and sequence ids are never reused, so a
 *   rename changes names only and stored data refers to ids. Columns are in catalog order
 *   (`TableDef.columns`), which is the order of `TableWriter.insert` batches.
 * - **Expressions are SQL text.** Defaults, CHECK conditions, generated columns and view bodies
 *   are stored as the front end's normalized SQL text; lowering compiles them (cached per
 *   version). The write path never evaluates an expression: it calls the executor's
 *   `TableRules` (modify.ts).
 * - **Indexes are scalar-only** (keys/key-encoding.ts `indexKeyKind`): DDL refuses indexes,
 *   primary keys, unique constraints and foreign keys over arrays or JSON with
 *   `UnindexableTypeError`. An enum index is equality-only (`IndexDef.kind`).
 * - **Every enforced foreign key has a supporting index** that starts with the referencing
 *   columns and whose other columns are NOT NULL: the primary key's index or one built for a
 *   key (role `"foreignKey"`, under a name SQL cannot spell), never a user's or a UNIQUE one.
 *   CREATE TABLE and ALTER take the first such index, else build one; a built one goes when no
 *   enforced key uses it. A parent's delete or rekey probes it while it is valid; after an
 *   oversized nonunique tuple invalidates it, an exact scan of the reference columns takes over.
 * - **Named types:** `CREATE TYPE … AS ENUM` is a `TypeDef`; a column of that type
 *   has an enum `PhysicalType` with the same name and labels. A type a column uses cannot be
 *   dropped.
 * - **Owned identity sequences:** a `TableInput` column with `identity` gets a sequence
 *   created with the table, owned by that column (`SequenceDef.ownedBy`, `identitySequence`), and
 *   dropped with it.
 * - **Self-referencing foreign keys:** `parentTableId: "self"` names the table being
 *   created; its `parentIndexId` is then `"primary"` or `{ unique: name }` of the same input.
 */
import type { SqlTypeDescriptor, PhysicalType } from "../types.js";
import type { CatalogDefaultSource } from "./catalog-default-source.js";
import type { TriggerDef } from "./trigger-def.js";
import type { FtsDef } from "./fts-def.js";
import type { FlatVector } from "../vector/vector.js";

export interface CatalogView {
  readonly version: number;
  readonly tables: readonly TableDef[];
  readonly sequences: readonly SequenceDef[];
  readonly views: readonly ViewDef[];
  /** Named types. */
  readonly types: readonly TypeDef[];
  readonly fts: readonly FtsDef[];
  readonly triggers: readonly TriggerDef[];
  type(typeId: number): TypeDef | undefined;
  typeByName(name: string): TypeDef | undefined;
  /** By id; undefined when absent (dropped ids are never reused). */
  table(tableId: number): TableDef | undefined;
  /** Case-sensitive lookup of a normalized name (the front end normalizes identifiers). */
  tableByName(name: string): TableDef | undefined;
  sequence(sequenceId: number): SequenceDef | undefined;
}

/** Durable, resolved expression dependencies; column ids are local to their owning table. */
export interface ExpressionDependencies {
  readonly dialectVersion: number;
  readonly columnIds: readonly number[];
  readonly sequenceIds: readonly number[];
  /** Absent means no named types; includes casts erased by constant folding. */
  readonly typeIds?: readonly number[];
}
/** Column positions in a not-yet-created/replaced table input, resolved to stable IDs once. */
export interface InputExpressionDependencies {
  readonly dialectVersion: number;
  readonly columns: readonly number[];
  readonly sequenceIds: readonly number[];
  readonly typeIds?: readonly number[];
}
export interface CatalogDependency {
  readonly kind: "table" | "view" | "type" | "sequence";
  readonly objectId: number;
  readonly columnIds: readonly number[];
}
export interface ViewOutput {
  readonly name: string;
  readonly type: PhysicalType;
  readonly declared: SqlTypeDescriptor;
  readonly nullable: boolean;
}

export interface TableDef {
  readonly id: number;
  readonly name: string;
  /** Increases with every ALTER of this table (format/replay.ts checks frames against it). */
  readonly schemaVersion: number;
  /** Only schema-owned objects may be removed implicitly by an authoritative migration. */
  readonly managed?: boolean;
  /** Live columns in catalog order (dropped columns are absent; their ids are not reused). */
  readonly columns: readonly ColumnDef[];
  /** The primary key's index, or null for a table without one. */
  readonly primaryKey: number | null;
  /** Every index of the table: primary key, unique constraints, secondary and FK-supporting. */
  readonly indexes: readonly IndexDef[];
  readonly foreignKeys: readonly ForeignKeyDef[];
  readonly checks: readonly CheckDef[];
}

export interface ColumnDef {
  readonly id: number;
  readonly name: string;
  readonly type: PhysicalType;
  /** The declared SQL type, kept for the SQL front end (declared widths are preserved). */
  readonly declared: SqlTypeDescriptor;
  readonly nullable: boolean;
  /** Default expression (SQL text), or null. Applied by lowering, never by the write path. */
  readonly defaultSql: string | null;
  /** Source API identity: SQL expression or the literal's primitive JS type. The existing
   * SQL spelling carries its value without a second wide payload. Absent: native SQL only. */
  readonly defaultSource?: CatalogDefaultSource;
  /** Stored generated column expression (SQL text), or null. */
  readonly generatedSql: string | null;
  /** The sequence behind SERIAL / IDENTITY / AUTOINCREMENT, or null. */
  readonly identitySequence: number | null;
  /** Schema-DSL counter semantics: explicit safe integers advance the owned sequence. */
  readonly autoIncrement?: true;
  /** SQL GENERATED ALWAYS identity: user assignments accept DEFAULT only. */
  readonly identityAlways?: true;
  /**
   * The value of rows stored before the column existed (ALTER TABLE ADD COLUMN with a constant
   * default; PostgreSQL's `attmissingval`): a length-1 flat vector, null via its validity. Null
   * when such rows read as SQL NULL. Whether SQL or a schema's backfill gave it: added-value.ts.
   */
  readonly missing: FlatVector | null;
  /** Preserve the API backfill's -0 spelling; integer missing vectors store SQL zero. */
  readonly backfillNegativeZero?: true;
  /** A named enum identity; closed text sets use allowedValues instead. */
  readonly typeId?: number;
  readonly allowedValues?: readonly string[];
  readonly defaultDependencies?: ExpressionDependencies;
  readonly generatedDependencies?: ExpressionDependencies;
}

export interface IndexDef {
  readonly id: number;
  readonly name: string;
  readonly tableId: number;
  /** Key columns in key order. Keys are equality keys of these columns' physical types. */
  readonly columnIds: readonly number[];
  readonly unique: boolean;
  /** `ordered`: equality and ranges in key-byte order; `equality`: lookups only (enum). */
  readonly kind: "ordered" | "equality";
  /**
   * Who owns the index. `"primary"` and `"unique"`: the PRIMARY KEY or UNIQUE constraint of the
   * same name, which DROP INDEX cannot remove (2BP01). `"secondary"`: a user's CREATE INDEX,
   * `unique` or not. `"foreignKey"`: built to support a foreign key (see "Rules").
   */
  readonly role: "primary" | "unique" | "secondary" | "foreignKey";
  /** Declaration only: physical index keys remain ascending; mixed ordering still sorts. */
  readonly directions?: ReadonlyArray<"asc" | "desc">;
  /** Declaration only: NULL placement per key column; omitted uses PG defaults (ASC LAST, DESC FIRST). */
  readonly nulls?: ReadonlyArray<"first" | "last">;
  /** Only schema-owned indexes may be removed implicitly by an authoritative migration. */
  readonly managed?: boolean;
  /** Invalid nonunique indexes retain their identity but cannot answer queries. Writes scan
   * instead after the shipped term limit is exceeded. Old snapshots keep their ready catalog. */
  readonly invalid?: true;
  /** Omitted: scalar one-column primary, tuple otherwise. A future shipped-format importer
   * retains scalar secondary provenance here; storage encoding never decides semantic limits. */
  readonly keyLimit?: "scalar" | "tuple";
}

export type ForeignKeyAction = "restrict" | "noAction" | "cascade" | "setNull" | "setDefault";
export type ForeignKeyUpdateAction = ForeignKeyAction | "follow";

export interface ForeignKeyDef {
  readonly id: number;
  readonly name: string;
  /** Referencing columns of this table, in the parent key's order. */
  readonly columnIds: readonly number[];
  readonly parentTableId: number;
  /** The parent's primary-key (or unique) index the reference names. */
  readonly parentIndexId: number;
  /** Informational references survive a deliberate native parent drop. These fallback labels
   * are refreshed before retirement; live bindings always use stable IDs, never these names. */
  readonly parentName?: string;
  readonly parentColumnNames?: readonly string[];
  /** The supporting index on `columnIds` (see "Rules"); null when `enforced` is false. */
  readonly supportIndexId: number | null;
  readonly onDelete: ForeignKeyAction;
  /** Omission is recorded as follow, the product row-identity contract, not PG NO ACTION. */
  readonly onUpdate: ForeignKeyUpdateAction;

  readonly enforced: boolean;
}

/**
 * Whether the only thing `key` does is to follow a changed key of its parent: NOT ENFORCED, and no
 * action named ON UPDATE. (NOT ENFORCED with a named action does nothing, as in PostgreSQL.)
 */
export const followsOnly = (key: Pick<ForeignKeyDef, "enforced" | "onUpdate">): boolean =>
  !key.enforced && key.onUpdate === "follow";

/**
 * What an UPDATE of a parent key does to the children of `key`, a foreign key of `child`. PostgreSQL
 * has no key that follows. Alone, or beside others that move the children along, such a key does so for
 * all parent rows at once. But where another key, linked to it by the columns they share, asks for the
 * children or clears them, each has to find them as the ones before it left them: it then acts as
 * CASCADE, parent row by parent row. A key of another parent table that only asks does not need that:
 * the rows it asks for are changed by the same statement, and the children move before or after all of
 * them.
 */
export function updateActionOf(child: TableDef, key: ForeignKeyDef): ForeignKeyUpdateAction {
  if (key.onUpdate !== "follow") return key.onUpdate;
  const linked = new Set([key]);
  // (The walk meets what it adds.)
  for (const { columnIds } of linked)
    for (const other of child.foreignKeys) {
      if (linked.has(other) || !other.columnIds.some((id) => columnIds.includes(id))) continue;
      if (other.onUpdate !== "follow" && !other.enforced) continue;
      const asks = other.onUpdate === "restrict" || other.onUpdate === "noAction";
      if (asks && other.parentTableId !== key.parentTableId) continue;
      if (other.onUpdate !== "follow" && other.onUpdate !== "cascade") return "cascade";
      linked.add(other);
    }
  return "follow";
}

/**
 * The index that finds the children of a foreign key: the one built for it, or, for one that is NOT
 * ENFORCED, any that holds every row with a reference by its first columns. Null if there is none.
 */
export function supportIndexOf(child: TableDef, fk: ForeignKeyDef): IndexDef | null {
  const isNotNull = (id: number): boolean =>
    child.columns.some((column) => column.id === id && !column.nullable);
  return (
    child.indexes.find(({ id, invalid, columnIds }) =>
      fk.enforced
        ? id === fk.supportIndexId
        : invalid !== true &&
          fk.columnIds.every((column, k) => columnIds[k] === column) &&
          columnIds.slice(fk.columnIds.length).every(isNotNull),
    ) ?? null
  );
}

export interface CheckDef {
  readonly id: number;
  readonly name: string;
  /** The condition (SQL text) over this table's columns. False fails; NULL passes. */
  readonly conditionSql: string;
  readonly dependencies?: ExpressionDependencies;
  /** Columns the condition reads, so an UPDATE that assigns none of them skips the check. */
  readonly columnIds: readonly number[];
}

export interface SequenceDef {
  readonly id: number;
  readonly name: string;
  readonly increment: bigint;
  readonly min: bigint;
  readonly max: bigint;
  readonly start: bigint;
  readonly cycle: boolean;
  /** The column this sequence belongs to (SERIAL / IDENTITY), or null. */
  readonly ownedBy: { readonly tableId: number; readonly columnId: number } | null;
}

/** `CREATE TYPE name AS ENUM (labels…)`. */
export interface TypeDef {
  readonly id: number;
  readonly name: string;
  readonly labels: readonly string[];
}

/** Table fields retain declaration order, including historical unused slots; view fields
 * retain an immutable output prefix (compatible replacement can only append outputs). */
export interface ViewSourceSchema {
  readonly kind: "table" | "view";
  readonly objectId: number;
  readonly columnIds: readonly number[];
  readonly outputCount: number;
}
export interface ViewDef {
  readonly id: number;
  readonly name: string;
  readonly bodySql: string;
  readonly managed?: boolean;
  readonly outputs?: readonly ViewOutput[];
  readonly dependencies?: readonly CatalogDependency[];
  readonly sourceSchemas?: readonly ViewSourceSchema[];
}

/**
 * A DDL request (`Statement.changeCatalog`). Ids in a `create*` are assigned by the write path;
 * the input omits them. ALTER is expressed as the table's next definition: the write path diffs
 * it, validates what the diff needs (existing rows against a new NOT NULL, CHECK, UNIQUE or
 * foreign key; type changes are refused until a rewrite path exists), converts memtable rows,
 * and bumps `schemaVersion`.
 */
export type CatalogChange =
  | { readonly kind: "createTable"; readonly table: TableInput }
  | { readonly kind: "alterTable"; readonly tableId: number; readonly table: TableInput }
  | { readonly kind: "dropTable"; readonly tableId: number }
  /**
   * TRUNCATE: the table keeps its id and definition, and its rows are replaced by empty storage
   * (write/engine.ts `truncateTableState`). Foreign keys are the statement's to check: a table an
   * enforced foreign key of another table references is truncated only with that table in the
   * same statement (write/transaction.ts `StatementImpl.end`).
   */
  | { readonly kind: "truncateTable"; readonly tableId: number; readonly restartIdentity?: boolean }
  | { readonly kind: "createIndex"; readonly index: Omit<IndexDef, "id" | "kind" | "invalid"> }
  | { readonly kind: "dropIndex"; readonly indexId: number }
  | { readonly kind: "createSequence"; readonly sequence: Omit<SequenceDef, "id"> }
  | { readonly kind: "alterSequence"; readonly sequence: SequenceDef }
  | { readonly kind: "dropSequence"; readonly sequenceId: number }
  | { readonly kind: "createView"; readonly view: Omit<ViewDef, "id"> }
  | { readonly kind: "dropView"; readonly viewId: number }
  | { readonly kind: "replaceView"; readonly view: ViewDef }
  | { readonly kind: "createType"; readonly type: Omit<TypeDef, "id"> }
  | { readonly kind: "dropType"; readonly typeId: number }
  | { readonly kind: "createFts"; readonly fts: Omit<FtsDef, "id"> }
  | { readonly kind: "upsertFts"; readonly fts: FtsDef }
  | { readonly kind: "dropFts"; readonly ftsId: number }
  | { readonly kind: "createTrigger"; readonly trigger: Omit<TriggerDef, "id"> }
  | { readonly kind: "dropTrigger"; readonly triggerId: number };

/**
 * A table definition as DDL supplies it. Existing columns, indexes and constraints keep their ids
 * (an entry with an `id` is the same object); entries without one are new.
 */
export interface TableInput {
  readonly name: string;
  readonly managed?: boolean;
  readonly columns: ReadonlyArray<
    Omit<ColumnDef, "id" | "defaultDependencies" | "generatedDependencies"> & {
      readonly defaultDependencies?: InputExpressionDependencies;
      readonly generatedDependencies?: InputExpressionDependencies;
      readonly id?: number;
      /**
       * An owned identity sequence to create with the table (SERIAL, IDENTITY, AUTOINCREMENT).
       * When set, `identitySequence` is ignored and populated by the write path.
       */
      readonly identity?: {
        readonly start: bigint;
        readonly increment: bigint;
        readonly sequenceTableName?: string;
        readonly sequenceColumnName?: string;
      } | null;
    }
  >;
  /** Primary key columns (by position in `columns`), or null. */
  readonly primaryKey: readonly number[] | null;
  readonly unique: ReadonlyArray<{
    readonly id?: number;
    readonly name: string;
    readonly columns: readonly number[];
  }>;
  readonly foreignKeys: ReadonlyArray<
    Omit<
      ForeignKeyDef,
      "id" | "columnIds" | "supportIndexId" | "parentTableId" | "parentIndexId" | "onUpdate"
    > & {
      readonly id?: number;
      readonly columns: readonly number[];
      readonly onUpdate?: ForeignKeyUpdateAction;
      /** `"self"`: the table this input defines. */
      readonly parentTableId: number | "self";
      /** For `"self"`: this input's `"primary"` key or one of its `unique` constraints by name. */
      readonly parentIndexId: number | "primary" | { readonly unique: string };
    }
  >;
  readonly checks: ReadonlyArray<
    Omit<CheckDef, "id" | "columnIds" | "dependencies"> & {
      readonly dependencies?: InputExpressionDependencies;
      readonly id?: number;
      readonly columns: readonly number[];
    }
  >;
}

/** A DDL request the catalog refuses (name clash, unknown id, unsupported change). */
export class CatalogChangeError extends Error {
  readonly code = "MINNOW_CATALOG_CHANGE";
  /** PostgreSQL's SQLSTATE, where the change has one (2BP01: dependent objects still exist). */
  readonly sqlState?: string;
  constructor(message: string, sqlState?: string) {
    super(message);
    this.name = "CatalogChangeError";
    if (sqlState !== undefined) this.sqlState = sqlState;
  }
}
