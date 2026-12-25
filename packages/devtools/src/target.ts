import type {
  BatchRow,
  Catalog,
  DeleteBatchInput,
  DeleteBatchResult,
  ExecuteResult,
  InsertBatchResult,
  QueryOptions,
  QueryResult,
  QueryRow,
  SnapshotExportProgress,
  SnapshotLoadProgress,
  TableDefinition,
  UpdateBatchInput,
  UpdateBatchResult,
} from "./types.js";
import type { LiveSet } from "./live.js";

/** Diagnostic lowered plan returned by 1.0 `explain()`. */
export interface DevtoolsExplainDescription {
  readonly version: 1;
  readonly catalogVersion: number;
  readonly command: string;
  readonly kind: string;
  readonly text: string;
  readonly parameters: readonly string[];
  readonly columns: ReadonlyArray<{
    readonly name: string;
    readonly sqlType: string;
    readonly nullable: boolean;
  }>;
}

/** Governor and write-path memory accounting snapshot returned by 1.0 `memoryStats()`. */
export interface DevtoolsMemoryStats {
  readonly usedBytes: number;
  readonly capBytes: number;
  readonly peakBytes: number;
  readonly reserveBytes: number;
  readonly permanentBytes: number;
  readonly loanedBytes: number;
  readonly waitingRequests: number;
  readonly waitingBytes: number;
  readonly retainedBytes: number;
  readonly cacheResidentBytes: number;
  readonly memtableBytes: number;
  readonly frozenMemtableBytes: number;
  readonly borrowedChunkBytes: number;
  readonly queues: {
    readonly loans: number;
    readonly reads: number;
    readonly holders: number;
    readonly session: number;
    readonly admissions: number;
    readonly turnstile: number;
  };
}

/** Write-path and storage accounting snapshot returned by 1.0 `storageStats()`. */
export interface DevtoolsStorageStats {
  readonly appliedLsn: number;
  readonly durableLsn: number;
  readonly logBytes: number;
  readonly memtableBytes: number;
  readonly frozenMemtables: number;
  readonly frozenMemtableBytes: number;
  readonly borrowedChunkBytes: number;
  readonly repointedReaders: number;
  readonly repointPins: number;
  readonly levelZeroRuns: number;
  readonly garbageBytes: number;
  readonly pins: number;
  readonly oldestPin: { readonly label: string; readonly ageMs: number } | null;
  readonly backpressure: boolean;
  readonly retainedBytes?: number;
  readonly cacheResidentBytes?: number;
}

export interface DevtoolsCheckIntegrityOptions {
  readonly verifyIndexes?: boolean;
  readonly signal?: AbortSignal;
}

export interface DevtoolsInvalidIndexReport {
  readonly table: string;
  readonly index: string;
  readonly tableId: number;
  readonly indexId: number;
}

export interface DevtoolsCorruptIndexReport extends DevtoolsInvalidIndexReport {
  readonly missingEntries: number | null;
  readonly orphanEntries: number | null;
}

/** Integrity check result returned by 1.0 `checkIntegrity()`. */
export interface DevtoolsIntegrityReport {
  readonly ok: boolean;
  readonly storageOk: boolean;
  /** False when full storage left no room for the storage audit; absent in earlier builds. */
  readonly storageChecked?: boolean;
  readonly storageError: string | null;
  readonly invalidIndexes: readonly DevtoolsInvalidIndexReport[];
  readonly corruptIndexes: readonly DevtoolsCorruptIndexReport[];
  readonly issues: readonly string[];
  readonly checkedTables: number;
  readonly checkedIndexes: number;
}

/** Index rebuild summary returned by 1.0 `reindex()`. */
export interface DevtoolsReindexReport {
  readonly rebuilt: readonly DevtoolsInvalidIndexReport[];
  readonly stillInvalid: readonly DevtoolsInvalidIndexReport[];
  readonly changedTableIds: readonly number[];
}

/** Structural slice of 1.0 `CatalogDescription` consumed by the schema rail and explorer. */
export interface DevtoolsCatalogDescription {
  readonly version: 1;
  readonly catalogVersion: number;
  readonly tables: ReadonlyArray<{
    readonly id: number;
    readonly name: string;
    readonly schemaVersion: number;
    readonly managed: boolean;
    readonly primaryKey: number | null;
    readonly columns: ReadonlyArray<{
      readonly id: number;
      readonly name: string;
      readonly sqlType: string;
      readonly typeId: number | null;
      readonly autoIncrement: boolean;
      readonly nullable: boolean;
      readonly defaultSql: string | null;
      readonly generatedSql: string | null;
      readonly identity: { readonly sequenceId: number; readonly always: boolean } | null;
      readonly enumValues: readonly string[] | null;
    }>;
    readonly indexes: ReadonlyArray<{
      readonly id: number;
      readonly name: string;
      readonly columnIds: readonly number[];
      readonly directions: ReadonlyArray<"asc" | "desc">;
      readonly unique: boolean;
      readonly kind: "ordered" | "equality";
      readonly role: "primary" | "unique" | "secondary" | "foreignKey";
      readonly state: "ready" | "invalid";
    }>;
    readonly checks: ReadonlyArray<{
      readonly id: number;
      readonly name: string;
      readonly sql: string;
      readonly columnIds: readonly number[];
    }>;
    readonly foreignKeys: ReadonlyArray<{
      readonly id: number;
      readonly name: string;
      readonly columnIds: readonly number[];
      readonly parentTableId: number;
      readonly parentIndexId: number;
      readonly parentName: string | null;
      readonly supportIndexId: number | null;
      readonly onDelete: string;
      readonly onUpdate: string;
      readonly enforced: boolean;
    }>;
  }>;
  readonly views: ReadonlyArray<{
    readonly id: number;
    readonly name: string;
    readonly sql: string;
    readonly managed: boolean;
    readonly columns: ReadonlyArray<{
      readonly name: string;
      readonly sqlType: string;
      readonly nullable: boolean;
    }>;
  }>;
  readonly triggers: ReadonlyArray<{
    readonly id: number;
    readonly name: string;
    readonly tableId: number;
    readonly timing: "before" | "after";
    readonly event: "insert" | "update" | "delete";
  }>;
}

/** Structural slice of 1.0 `Result`. */
export interface DevtoolsResult {
  readonly command: string;
  readonly columns: ReadonlyArray<{
    readonly name: string;
    readonly sqlType: string;
    readonly nullable: boolean;
  }>;
  readonly rowCount: number;
  readonly affectedRows: number | null;
  rows(): Array<Record<string, unknown>>;
  tuples?(): unknown[][];
}

/** Structural slice of 1.0 `LiveStore`. */
export interface DevtoolsLiveStore {
  subscribe(listener: () => void): () => void;
  getSnapshot(): {
    readonly status: "loading" | "ready" | "error";
    readonly rows: ReadonlyArray<Record<string, unknown>>;
    readonly error?: unknown;
    readonly result?: DevtoolsResult;
  };
  close(): Promise<void> | void;
}

/**
 * The slice of the database the devtools drive. 0.x `MinnowDatabase` and `MinnowDatabaseClient`
 * satisfy it as-is, and optional 1.0 diagnostic methods (`describeCatalog`, `memoryStats`,
 * `storageStats`, `checkIntegrity`, `reindex`) are probed structurally so both 0.x and 1.0
 * targets work seamlessly.
 */
export interface DevtoolsTarget {
  listTables(): Promise<TableDefinition[]>;
  /** Rich catalog metadata when the target exposes the 0.x introspection API. */
  introspect?(): Promise<Catalog>;
  /** Detached catalog metadata when the target exposes the 1.0 catalog API. */
  describeCatalog?(options?: {
    readonly signal?: AbortSignal;
  }): Promise<DevtoolsCatalogDescription>;
  query(sql: string, options?: QueryOptions): Promise<QueryResult>;
  explain(sql: string): Promise<string>;
  /** Structured logical plan when the target exposes the 1.0 explain API. */
  explainNative?(sql: string): Promise<DevtoolsExplainDescription>;
  execute(sql: string): Promise<ExecuteResult>;
  /** Governor and write-path memory accounting snapshot (1.0). */
  memoryStats?(options?: { readonly signal?: AbortSignal }): Promise<DevtoolsMemoryStats>;
  /** Storage and write-path accounting snapshot (0.x or 1.0). */
  storageStats?(options?: { readonly signal?: AbortSignal }): Promise<object>;
  /** Background maintenance status (0.x). */
  maintenanceStatus?(): Promise<object> | object;
  /** On-demand storage and index integrity audit (1.0). */
  checkIntegrityNative?(options?: DevtoolsCheckIntegrityOptions): Promise<DevtoolsIntegrityReport>;
  /** Rebuild invalid or named standalone secondary indexes (1.0). */
  reindex?(
    tableName?: string,
    indexName?: string,
    options?: { readonly signal?: AbortSignal },
  ): Promise<DevtoolsReindexReport>;
}

/**
 * Structural shape of a 1.0 `MinnowDatabase` / `MinnowDatabaseClient`. Accepted directly by
 * `createDevtools`, `mountMinnowDevtools`, and `<minnow-devtools>` and adapted internally into a
 * `DevtoolsTarget` so the panel can drive 1.0 engines without breaking 0.x callers.
 */
type NativeParam = null | boolean | number | bigint | string | Uint8Array;

function toNativeParam(value: unknown): NativeParam {
  if (value === null || value === undefined) return null;
  if (value instanceof Date) return value.toISOString();
  return value as NativeParam;
}

export interface DevtoolsClient {
  describeCatalog(options?: { readonly signal?: AbortSignal }): Promise<DevtoolsCatalogDescription>;
  query(
    sql: string,
    params?: readonly NativeParam[],
    options?: { readonly signal?: AbortSignal },
  ): Promise<DevtoolsResult>;
  execute(
    sql: string,
    params?: readonly NativeParam[],
    options?: { readonly signal?: AbortSignal },
  ): Promise<DevtoolsResult>;
  explain(
    sql: string,
    options?: { readonly signal?: AbortSignal },
  ): Promise<DevtoolsExplainDescription>;
  cursor?(
    sql: string,
    params?: readonly NativeParam[],
    options?: { readonly signal?: AbortSignal },
  ): AsyncIterable<DevtoolsResult>;
  queryCursor?(
    sql: string,
    params?: readonly NativeParam[],
    options?: { readonly signal?: AbortSignal },
  ): AsyncIterable<DevtoolsResult>;
  liveQuery?(sql: string, params?: readonly NativeParam[]): DevtoolsLiveStore;
  insert?(
    table: string,
    rows: ReadonlyArray<Readonly<Record<string, NativeParam>>>,
  ): Promise<DevtoolsResult>;
  update?(
    table: string,
    rows: ReadonlyArray<Readonly<Record<string, NativeParam>>>,
  ): Promise<DevtoolsResult>;
  delete?(
    table: string,
    keys: ReadonlyArray<Readonly<Record<string, NativeParam>>>,
  ): Promise<DevtoolsResult>;
  exportSnapshot?(options?: {
    onProgress?: (progress: SnapshotExportProgress) => void;
    readonly signal?: AbortSignal;
  }): Promise<Uint8Array>;
  importSnapshot?(
    bytes: Uint8Array,
    options?: {
      onProgress?: (progress: SnapshotLoadProgress) => void;
      readonly signal?: AbortSignal;
    },
  ): Promise<void>;
  memoryStats?(options?: { readonly signal?: AbortSignal }): Promise<DevtoolsMemoryStats>;
  storageStats?(options?: { readonly signal?: AbortSignal }): Promise<object>;
  checkIntegrity?(options?: DevtoolsCheckIntegrityOptions): Promise<DevtoolsIntegrityReport>;
  reindex?(
    tableName?: string,
    indexName?: string,
    options?: { readonly signal?: AbortSignal },
  ): Promise<DevtoolsReindexReport>;
  ready?(): Promise<void>;
}

/**
 * The keyed write API the row editor uses. It is separate from `DevtoolsTarget` because browsing
 * needs none of it: a target that only reads is a perfectly good one, and the editor turns itself
 * off rather than failing when these are missing.
 */
export interface EditableTarget extends DevtoolsTarget {
  insert(tableName: string, row: BatchRow): Promise<InsertBatchResult>;
  updateBatch(tableName: string, input: UpdateBatchInput): Promise<UpdateBatchResult>;
  deleteBatch(tableName: string, input: DeleteBatchInput): Promise<DeleteBatchResult>;
}

/**
 * The snapshot API the download and restore actions drive. Separate from `DevtoolsTarget` for the
 * same reason the write API is: a target that cannot copy itself out is still a perfectly good one
 * to browse, so the actions take themselves off the title bar rather than failing when clicked.
 */
export interface SnapshotTarget extends DevtoolsTarget {
  exportSnapshot(options?: {
    onProgress?: (progress: SnapshotExportProgress) => void;
    readonly signal?: AbortSignal;
  }): Promise<Uint8Array>;
  importSnapshot(
    bytes: Uint8Array,
    options?: {
      onProgress?: (progress: SnapshotLoadProgress) => void;
      readonly signal?: AbortSignal;
    },
  ): Promise<void>;
}

/**
 * The batched read the whole-result download uses. Both `MinnowDatabase` and the worker client
 * offer it; a target without it downloads what the grid holds.
 */
export interface CursorTarget extends DevtoolsTarget {
  queryCursor(sql: string): AsyncIterable<QueryResult>;
}

export function isCursorTarget(target: DevtoolsTarget): target is CursorTarget {
  return typeof (target as { queryCursor?: unknown }).queryCursor === "function";
}

const snapshotMethods = ["exportSnapshot", "importSnapshot"] as const;

/** Whether this target can copy a database out and load one back. */
export function isSnapshotTarget(target: DevtoolsTarget): target is SnapshotTarget {
  return snapshotMethods.every(
    (method) => typeof (target as unknown as Record<string, unknown>)[method] === "function",
  );
}

const writeMethods = ["insert", "updateBatch", "deleteBatch"] as const;

/** Whether this target can write at all, independent of whether it is allowed to. */
export function isEditableTarget(target: DevtoolsTarget): target is EditableTarget {
  return writeMethods.every(
    (method) => typeof (target as unknown as Record<string, unknown>)[method] === "function",
  );
}

/** Whether a value is a 1.0 `ExplainDescription` object rather than a 0.x string. */
export function isExplainDescription(value: unknown): value is DevtoolsExplainDescription {
  return (
    typeof value === "object" &&
    value !== null &&
    typeof (value as Partial<DevtoolsExplainDescription>).text === "string"
  );
}

/** What the devtools accept: a 0.x or 1.0 database/worker client, or a typed facade over either. */
export type DevtoolsAttachable = DevtoolsTarget | DevtoolsClient | { readonly driver: unknown };

const requiredLegacyMethods = ["listTables", "query", "explain", "execute"] as const;
const requiredNativeMethods = ["describeCatalog", "query", "explain", "execute"] as const;

function missingMethods(value: object, methods: readonly string[]): string[] {
  return methods.filter(
    (method) => typeof (value as Record<string, unknown>)[method] !== "function",
  );
}

type SqlDomain = NonNullable<QueryResult["columnDomains"][number]>;

function sqlTypeToDomain(sqlType: string): SqlDomain | null {
  const normalized = sqlType.trim().toLowerCase();
  if (normalized.endsWith("[]")) {
    const element = normalized.slice(0, -2).trim();
    return element.length > 0 ? { kind: "array", element } : null;
  }
  const numeric = /^numeric(?:\((\d+)(?:,\s*(\d+))?\))?$/.exec(normalized);
  if (numeric !== null) {
    const precision = numeric[1] === undefined ? undefined : Number(numeric[1]);
    const scale = numeric[2] === undefined ? undefined : Number(numeric[2]);
    return {
      kind: "numeric",
      ...(precision === undefined ? {} : { precision }),
      ...(scale === undefined ? {} : { scale }),
    };
  }
  if (
    normalized === "json" ||
    normalized === "jsonb" ||
    normalized === "uuid" ||
    normalized === "date" ||
    normalized === "time" ||
    normalized === "interval"
  ) {
    return { kind: normalized };
  }
  return null;
}

function sqlTypeToColumnType(sqlType: string): TableDefinition["columns"][number]["type"] {
  const normalized = sqlType.trim().toLowerCase();
  if (normalized.endsWith("[]")) return "string";
  if (normalized === "boolean" || normalized === "bool") return "boolean";
  // Keep BIGINT, NUMERIC/DECIMAL, and temporal text (TIMESTAMP/TIMESTAMPTZ/DATE/TIME) as exact
  // strings so editing and keyset paging preserve microseconds and never shift local time zones.
  if (
    /^(?:smallint|integer|int|int2|int4|real|float4|double precision|float8|serial)\b/.test(
      normalized,
    )
  ) {
    return "number";
  }
  return "string";
}

function quoteIdentifier(name: string): string {
  return `"${name.replaceAll('"', '""')}"`;
}

/**
 * Produces unique object-row keys for duplicate SQL output headers (`id`, `id_2`, …) so positional
 * tuple values from 1.0 `Result.tuples()` never overwrite earlier columns.
 */
function disambiguateColumns(rawNames: readonly string[]): string[] {
  const used = new Set<string>();
  const result: string[] = [];
  for (const raw of rawNames) {
    if (!used.has(raw)) {
      used.add(raw);
      result.push(raw);
      continue;
    }
    let suffix = 2;
    while (used.has(`${raw}_${String(suffix)}`)) suffix += 1;
    const unique = `${raw}_${String(suffix)}`;
    used.add(unique);
    result.push(unique);
  }
  return result;
}

function extractResultRows(result: DevtoolsResult): {
  columns: string[];
  columnDomains: Array<SqlDomain | null>;
  rows: QueryRow[];
} {
  const rawNames = result.columns.map((column) => column.name);
  const columnDomains = result.columns.map((column) => sqlTypeToDomain(column.sqlType));
  if (typeof result.tuples === "function") {
    const columns = disambiguateColumns(rawNames);
    const tuples = result.tuples();
    const rows: QueryRow[] = new Array<QueryRow>(tuples.length);
    for (let rowIndex = 0; rowIndex < tuples.length; rowIndex += 1) {
      const tuple = tuples[rowIndex] ?? [];
      const row: Record<string, unknown> = Object.create(null) as Record<string, unknown>;
      for (let colIndex = 0; colIndex < columns.length; colIndex += 1) {
        const key = columns[colIndex];
        if (key !== undefined) row[key] = tuple[colIndex] ?? null;
      }
      rows[rowIndex] = row as QueryRow;
    }
    return { columns, columnDomains, rows };
  }
  return {
    columns: rawNames,
    columnDomains,
    rows: result.rows() as QueryRow[],
  };
}

function nativeResultToQueryResult(result: DevtoolsResult): QueryResult {
  return extractResultRows(result);
}

function nativeResultToExecuteResult(result: DevtoolsResult): ExecuteResult {
  const command = result.command.trim().toUpperCase();
  const hasColumns = result.columns.length > 0;
  if (hasColumns && (command === "SELECT" || command === "SHOW" || command === "VALUES")) {
    return { kind: "rows", result: nativeResultToQueryResult(result) };
  }
  const count = result.affectedRows ?? result.rowCount;
  if (command === "INSERT" || command === "UPDATE" || command === "DELETE" || command === "MERGE") {
    const kind = command.toLowerCase() as "insert" | "update" | "delete" | "merge";
    const extracted = hasColumns ? extractResultRows(result) : undefined;
    const returning =
      extracted !== undefined
        ? {
            returnedColumns: extracted.columns,
            returnedColumnDomains: extracted.columnDomains,
            returnedRows: extracted.rows,
          }
        : {};
    const payload = {
      kind,
      table: "",
      rowCount: count,
      version: 0,
      ...returning,
    };
    return payload;
  }
  // Carry the command tag through as a synthetic ExecuteResult so the console summarizes DDL and
  // transaction statements accurately without depending on 0.x-specific fields.
  return {
    kind: "native-command",
    command: result.command,
    rowCount: count,
    ...(hasColumns ? { result: nativeResultToQueryResult(result) } : {}),
  } as unknown as ExecuteResult;
}

function adaptNativeLiveQueries(native: DevtoolsClient): () => LiveSet {
  return () => {
    const stores = new Set<DevtoolsLiveStore>();
    return {
      subscribe: async (sql, options) => {
        const store = native.liveQuery?.(sql);
        if (store === undefined) {
          throw new TypeError("Live queries are not available on this target");
        }
        stores.add(store);
        let closed = false;
        let lastSnapshot: unknown;
        let lastColumns: string[] = [];
        let lastColumnDomains: Array<SqlDomain | null> = [];
        const deliver = (): void => {
          if (closed) return;
          const snapshot = store.getSnapshot();
          if (snapshot === lastSnapshot) return;
          lastSnapshot = snapshot;
          if (snapshot.status === "ready") {
            if (snapshot.result !== undefined) {
              const converted = nativeResultToQueryResult(snapshot.result);
              if (converted.columns.length > 0) {
                lastColumns = converted.columns;
                lastColumnDomains = converted.columnDomains;
              }
              options.onChange(converted);
            } else {
              const first = snapshot.rows[0];
              const columns = first === undefined ? lastColumns : Object.keys(first);
              if (first !== undefined) {
                lastColumns = columns;
                lastColumnDomains = columns.map(() => null);
              }
              options.onChange({
                columns,
                columnDomains:
                  columns === lastColumns ? lastColumnDomains : columns.map(() => null),
                rows: [...snapshot.rows] as QueryRow[],
              });
            }
          } else if (snapshot.status === "error") {
            options.onError?.(snapshot.error);
          }
        };
        const unsubscribe = store.subscribe(deliver);
        deliver();
        return {
          close: () => {
            if (closed) return;
            closed = true;
            unsubscribe();
            stores.delete(store);
            void Promise.resolve(store.close()).catch(() => undefined);
          },
        };
      },
      close: () => {
        for (const store of stores) {
          void Promise.resolve(store.close()).catch(() => undefined);
        }
        stores.clear();
      },
    };
  };
}

function adaptNativeTarget(native: DevtoolsClient): DevtoolsTarget {
  /** Primary key column name per table, remembered from the latest `describeCatalog()` read. */
  const primaryKeys = new Map<string, string>();

  function rememberPrimaryKeys(description: DevtoolsCatalogDescription): void {
    primaryKeys.clear();
    for (const table of description.tables) {
      const colName = new Map(table.columns.map((column) => [column.id, column.name]));
      const pkIndex =
        table.indexes.find((index) => index.id === table.primaryKey) ??
        table.indexes.find((index) => index.role === "primary");
      if (pkIndex?.columnIds.length === 1) {
        const name = colName.get(pkIndex.columnIds[0] ?? -1);
        if (name !== undefined) {
          primaryKeys.set(table.name, name);
        }
      }
    }
  }

  const target: DevtoolsTarget & Record<string, unknown> = {
    describeCatalog: async (options) => {
      const description = await native.describeCatalog(options);
      rememberPrimaryKeys(description);
      return description;
    },
    listTables: async () => {
      const description = await native.describeCatalog();
      rememberPrimaryKeys(description);
      return description.tables.map((table): TableDefinition => {
        const uniqueKey = primaryKeys.get(table.name);
        return {
          name: table.name,
          ...(uniqueKey === undefined ? {} : { uniqueKey }),
          columns: table.columns.map((column) => ({
            name: column.name,
            type: sqlTypeToColumnType(column.sqlType),
            nullable: column.nullable,
            ...(column.enumValues === null ? {} : { enumValues: [...column.enumValues] }),
          })),
        };
      });
    },
    query: async (sql, options) => {
      const callOptions = options?.signal === undefined ? {} : { signal: options.signal };
      return nativeResultToQueryResult(await native.query(sql, [], callOptions));
    },
    explain: async (sql) => (await native.explain(sql)).text,
    explainNative: async (sql) => native.explain(sql),
    execute: async (sql) => nativeResultToExecuteResult(await native.execute(sql)),
  };

  if (typeof native.memoryStats === "function") {
    target.memoryStats = async (options?: { readonly signal?: AbortSignal }) => {
      if (typeof native.memoryStats !== "function") {
        throw new TypeError("memoryStats is unavailable");
      }
      return native.memoryStats(options);
    };
  }
  if (typeof native.storageStats === "function") {
    target.storageStats = async (options?: { readonly signal?: AbortSignal }) => {
      if (typeof native.storageStats !== "function") {
        throw new TypeError("storageStats is unavailable");
      }
      return native.storageStats(options);
    };
  }
  if (typeof native.checkIntegrity === "function") {
    target.checkIntegrityNative = async (options?: DevtoolsCheckIntegrityOptions) => {
      if (typeof native.checkIntegrity !== "function") {
        throw new TypeError("checkIntegrity is unavailable");
      }
      return native.checkIntegrity(options);
    };
  }
  if (typeof native.reindex === "function") {
    target.reindex = async (
      tableName?: string,
      indexName?: string,
      options?: { readonly signal?: AbortSignal },
    ) => {
      if (typeof native.reindex !== "function") {
        throw new TypeError("reindex is unavailable");
      }
      return native.reindex(tableName, indexName, options);
    };
  }
  if (typeof native.exportSnapshot === "function" && typeof native.importSnapshot === "function") {
    target.exportSnapshot = async (options?: {
      onProgress?: (progress: SnapshotExportProgress) => void;
      readonly signal?: AbortSignal;
    }) => {
      if (typeof native.exportSnapshot !== "function") {
        throw new TypeError("exportSnapshot is unavailable");
      }
      return native.exportSnapshot(options);
    };
    target.importSnapshot = async (
      bytes: Uint8Array,
      options?: {
        onProgress?: (progress: SnapshotLoadProgress) => void;
        readonly signal?: AbortSignal;
      },
    ) => {
      if (typeof native.importSnapshot !== "function") {
        throw new TypeError("importSnapshot is unavailable");
      }
      return native.importSnapshot(bytes, options);
    };
  }
  if (typeof native.queryCursor === "function" || typeof native.cursor === "function") {
    target.queryCursor = async function* (sql: string): AsyncIterable<QueryResult> {
      const iterable =
        typeof native.queryCursor === "function" ? native.queryCursor(sql) : native.cursor?.(sql);
      if (iterable === undefined) return;
      for await (const batch of iterable) {
        yield nativeResultToQueryResult(batch);
      }
    };
  }
  if (typeof native.liveQuery === "function") {
    target.liveQueries = adaptNativeLiveQueries(native);
  }
  if (
    typeof native.insert === "function" &&
    typeof native.update === "function" &&
    typeof native.delete === "function"
  ) {
    target.insert = async (tableName: string, row: BatchRow): Promise<InsertBatchResult> => {
      if (typeof native.insert !== "function") throw new TypeError("insert is unavailable");
      const nativeRow: Record<string, NativeParam> = {};
      for (const [column, value] of Object.entries(row)) {
        nativeRow[column] = toNativeParam(value);
      }
      const result = await native.insert(tableName, [nativeRow]);
      return { rowCount: result.affectedRows ?? 1, version: 0 };
    };
    target.updateBatch = async (
      tableName: string,
      input: UpdateBatchInput,
    ): Promise<UpdateBatchResult> => {
      if (typeof native.update !== "function") throw new TypeError("update is unavailable");
      let keyName = primaryKeys.get(tableName);
      if (keyName === undefined) {
        await target.listTables();
        keyName = primaryKeys.get(tableName);
      }
      if (keyName === undefined) {
        throw new TypeError(`Cannot update ${tableName} without a single-column primary key`);
      }
      const changedColumns = Object.entries(input.changes);
      // Editing the primary key itself cannot go through `native.update()` (which locates rows by
      // the primary key field in the row payload); execute parameterized SQL UPDATEs atomically.
      if (Object.prototype.hasOwnProperty.call(input.changes, keyName)) {
        const quotedTable = quoteIdentifier(tableName);
        const quotedKey = quoteIdentifier(keyName);
        const runUpdates = async (
          exec: (sql: string, params?: readonly NativeParam[]) => Promise<DevtoolsResult>,
        ): Promise<number> => {
          let updatedRowCount = 0;
          for (let index = 0; index < input.keys.length; index += 1) {
            const oldKey = toNativeParam(input.keys[index]);
            const params: NativeParam[] = [];
            const assignments = changedColumns.map(([column, values]) => {
              params.push(toNativeParam(values[index] ?? null));
              return `${quoteIdentifier(column)} = $${String(params.length)}`;
            });
            params.push(oldKey);
            const result = await exec(
              `UPDATE ${quotedTable} SET ${assignments.join(", ")} WHERE ${quotedKey} = $${String(params.length)}`,
              params,
            );
            updatedRowCount += result.affectedRows ?? 0;
          }
          return updatedRowCount;
        };
        const transactional = native as DevtoolsClient & {
          transaction?: <T>(
            fn: (tx: {
              execute(sql: string, params?: readonly NativeParam[]): Promise<DevtoolsResult>;
            }) => Promise<T>,
          ) => Promise<T>;
        };
        const updatedRowCount =
          typeof transactional.transaction === "function"
            ? await transactional.transaction((tx) =>
                runUpdates((sql, params) => tx.execute(sql, params)),
              )
            : await runUpdates((sql, params) => native.execute(sql, params));
        return {
          updatedRowCount,
          version: 0,
        };
      }
      const rows = input.keys.map((key, index) => {
        const row: Record<string, NativeParam> = {
          [keyName]: toNativeParam(key),
        };
        for (const [column, values] of changedColumns) {
          row[column] = toNativeParam(values[index] ?? null);
        }
        return row;
      });
      const result = await native.update(tableName, rows);
      return {
        updatedRowCount: result.affectedRows ?? rows.length,
        version: 0,
      };
    };
    target.deleteBatch = async (
      tableName: string,
      input: DeleteBatchInput,
    ): Promise<DeleteBatchResult> => {
      if (typeof native.delete !== "function") throw new TypeError("delete is unavailable");
      let keyName = primaryKeys.get(tableName);
      // Keys are learned by listing tables: a delete before any listing (or of a table created
      // since) lists them first, as an update does.
      if (keyName === undefined) {
        await target.listTables();
        keyName = primaryKeys.get(tableName);
      }
      if (keyName === undefined) {
        throw new TypeError(`Cannot delete from ${tableName} without a single-column primary key`);
      }
      const keys = input.keys.map((key) => ({
        [keyName]: toNativeParam(key),
      }));
      const result = await native.delete(tableName, keys);
      return {
        deletedRowCount: result.affectedRows ?? keys.length,
        version: 0,
      };
    };
  }
  // An in-page 1.0 `MinnowDatabase` subclasses `MinnowDatabaseClient` and inherits `ready()`,
  // so only expose `ready` on worker-hosted clients (which actually run off the main thread).
  const isInPageNative =
    Boolean((native as unknown as Record<symbol, unknown>)[Symbol.for("minnow.inPageDatabase")]) ||
    (native as { constructor?: { name?: string } }).constructor?.name === "MinnowDatabase";
  if (typeof native.ready === "function" && !isInPageNative) {
    target.ready = async () => {
      if (typeof native.ready !== "function") return;
      return native.ready();
    };
  }
  return target;
}

function tryResolveObject(value: object): DevtoolsTarget | undefined {
  if (missingMethods(value, requiredLegacyMethods).length === 0) return value as DevtoolsTarget;
  if (missingMethods(value, requiredNativeMethods).length === 0) {
    return adaptNativeTarget(value as DevtoolsClient);
  }
  return undefined;
}

/**
 * Resolves whatever the caller passed to a target the panel can drive. Both 0.x (`listTables`)
 * and 1.0 (`describeCatalog`) databases and clients are accepted, and a `Minnow` facade is
 * unwrapped to the driver behind it. Anything still missing a method fails here, naming what is
 * absent, rather than at the first click inside the panel.
 */
export function resolveTarget(value: unknown): DevtoolsTarget {
  if (typeof value !== "object" || value === null) {
    throw new TypeError("Minnow devtools need a database, a worker client, or a Minnow facade");
  }
  const direct = tryResolveObject(value);
  if (direct !== undefined) return direct;

  const driver: unknown = (value as { driver?: unknown }).driver;
  if (typeof driver === "object" && driver !== null) {
    const unwrapped = tryResolveObject(driver);
    if (unwrapped !== undefined) return unwrapped;
  }
  const looksNative =
    typeof (value as { describeCatalog?: unknown }).describeCatalog === "function";
  const missing = missingMethods(
    value,
    looksNative ? requiredNativeMethods : requiredLegacyMethods,
  );
  throw new TypeError(
    `Minnow devtools cannot use this object; it is missing: ${missing.join(", ")}`,
  );
}

/**
 * Whether queries run off the main thread. The worker client answers every call over a channel
 * and so carries `ready`; an in-page 0.x `MinnowDatabase` does not. Only the badge depends on
 * this — a wrong guess costs a label, never correctness.
 */
export function runsOffMainThread(target: DevtoolsTarget): boolean {
  return typeof (target as { ready?: unknown }).ready === "function";
}
