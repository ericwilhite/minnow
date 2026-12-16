/** Structural value, result, catalog, and snapshot types used across `@minnowdb/devtools`. */

export type QueryValue =
  null | boolean | number | bigint | string | Date | Uint8Array | readonly QueryValue[];

export type QueryRow = Record<string, QueryValue>;

export type SqlDomain =
  | { readonly kind: "numeric"; readonly precision?: number; readonly scale?: number }
  | { readonly kind: "json" }
  | { readonly kind: "jsonb" }
  | { readonly kind: "uuid" }
  | { readonly kind: "date" }
  | { readonly kind: "time" }
  | { readonly kind: "interval" }
  | { readonly kind: "array"; readonly element: string }
  | { readonly kind: "enum"; readonly name: string; readonly values: readonly string[] };

export interface QueryResult {
  columns: string[];
  columnDomains: Array<SqlDomain | null>;
  rows: QueryRow[];
}

export type ExecuteResult =
  | { kind: "rows"; result: QueryResult }
  | { kind: "create-table"; table: string; version?: number }
  | { kind: "create-type"; name: string; version?: number }
  | { kind: "create-sequence"; name: string; version?: number }
  | {
      kind: "create-index";
      table: string;
      index: string;
      columns: string[];
      unique: boolean;
      version?: number;
    }
  | { kind: "drop-index"; index: string; dropped: boolean; version?: number }
  | { kind: "create-trigger"; name: string; table: string; version?: number }
  | { kind: "drop-trigger"; name: string; dropped?: boolean; version?: number }
  | { kind: "add-column"; table: string; column: string; version?: number }
  | { kind: "drop-column"; table: string; column: string; dropped: boolean; version?: number }
  | { kind: "rename-column"; table: string; from: string; to: string; version?: number }
  | { kind: "create-view"; view: string; version?: number }
  | { kind: "drop-view"; view: string; dropped: boolean; version?: number }
  | { kind: "drop-table"; table: string; dropped: boolean; version?: number }
  | { kind: "transaction"; action: string }
  | { kind: "set"; action: string; name: string }
  | {
      kind: "insert" | "update" | "delete" | "merge";
      table: string;
      rowCount: number;
      version?: number;
      returnedRows?: QueryRow[];
      returnedColumns?: string[];
      returnedColumnDomains?: Array<SqlDomain | null>;
    };

export interface QueryOptions {
  readonly signal?: AbortSignal;
  readonly params?: readonly QueryValue[];
  readonly onStats?: (stats: { readonly peakMemoryBytes: number }) => void;
}

export type ColumnLogicalType = "boolean" | "number" | "string" | "datetime";

export interface ColumnDefinition {
  readonly id?: string;
  readonly name: string;
  readonly type: ColumnLogicalType;
  readonly nullable?: boolean;
  readonly integer?: boolean;
  readonly isAutoIncrementing?: boolean;
  readonly withoutTimeZone?: boolean;
  readonly sqlDomain?: SqlDomain;
  readonly enumValues?: readonly string[];
  readonly defaultValue?: unknown;
  readonly generatedValue?: { readonly kind?: "stored"; readonly sql: string };
}

export interface TableDefinition {
  readonly name: string;
  readonly columns: readonly ColumnDefinition[];
  readonly uniqueKey?: string;
  readonly view?: { readonly sql: string };
}

export interface CatalogForeignKey {
  readonly name: string;
  readonly columns: readonly string[];
  readonly parentTable: string;
  readonly parentColumns: readonly string[];
  readonly onDelete: string;
  readonly onUpdate?: string;
  readonly enforced: boolean;
}

export interface CatalogIndex {
  readonly name: string;
  readonly columns: ReadonlyArray<{ readonly name: string; readonly direction: "asc" | "desc" }>;
  readonly unique: boolean;
  readonly state: "building" | "ready" | "invalid";
}

export interface CatalogCheck {
  readonly name: string;
  readonly sql: string;
}

export interface CatalogTrigger {
  readonly id?: string;
  readonly name: string;
  readonly event: "insert" | "update" | "delete";
  readonly timing: "before" | "after";
}

export interface CatalogTable {
  readonly name: string;
  readonly managed?: boolean;
  readonly columns: readonly ColumnDefinition[];
  readonly uniqueKey?: string;
  readonly uniqueKeyColumnId?: string;
  readonly primaryKey?: readonly string[];
  readonly primaryKeyColumnIds?: readonly string[];
  readonly indexes?: readonly CatalogIndex[];
  readonly foreignKeys: readonly CatalogForeignKey[];
  readonly checks: readonly CatalogCheck[];
  readonly triggers: readonly CatalogTrigger[];
  readonly view?: { readonly sql: string };
}

export interface CatalogView {
  readonly name: string;
  readonly sql: string;
  readonly columns: readonly ColumnDefinition[];
  readonly managed?: boolean;
}

export interface Catalog {
  readonly tables: readonly CatalogTable[];
  readonly views: readonly CatalogView[];
}

export type BatchRow = Record<string, QueryValue>;

export interface InsertBatchResult {
  readonly rowCount: number;
  readonly version: number;
}

export interface UpdateBatchInput {
  readonly keys: readonly QueryValue[];
  readonly changes: Record<string, readonly QueryValue[]>;
}

export interface UpdateBatchResult {
  readonly updatedRowCount: number;
  readonly version: number;
}

export interface DeleteBatchInput {
  readonly keys: readonly QueryValue[];
}

export interface DeleteBatchResult {
  readonly deletedRowCount: number;
  readonly version: number;
}

export interface SnapshotExportProgress {
  readonly phase: "reading" | "transfer" | "done";
  readonly transferredBytes: number;
  readonly totalBytes: number;
}

export interface SnapshotLoadProgress {
  readonly phase: "blocks" | "catalog" | "done";
  readonly writtenBytes: number;
  readonly totalBytes: number;
}

export interface LegacySnapshotSummary {
  readonly formatVersion?: number;
  readonly version: number;
  readonly createdAt: string;
  readonly tableCount: number;
  readonly rowCount?: number;
  readonly blockCount: number;
  readonly byteLength: number;
  readonly payloadBytes?: number;
}
