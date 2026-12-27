/**
 * DuckDB-Wasm benchmark driver, strictly persisting through OPFS (`opfs://...`).
 *
 * No in-memory fallback is ever permitted: if this browser cannot open a durable OPFS
 * database file with SyncAccessHandle support, dataset creation and sessions fail with an
 * explicit persistence error rather than silently running in `:memory:`.
 */
import type * as DuckDB from "@duckdb/duckdb-wasm";
import type * as Arrow from "apache-arrow";
import { withBenchmarkCleanup } from "../cleanup";
import { commerceEntities, generateEntityBatch, type GeneratedBatchColumns } from "../benchmark";
import type { DatasetRecord, EngineMaterialization } from "../protocol";
import { loadDuckdb, type DuckdbModule } from "./vendored";
import {
  canonicalizeRow,
  columnList,
  createSecondaryIndexes,
  createTableSql,
  quoteIdentifier,
  rowsFromColumns,
  sqlType,
  type TableShape,
} from "./shared";
import type {
  EngineDriver,
  EngineSession,
  LoadContext,
  WriteSession,
  WriteTableSchema,
} from "./session";

export const DUCKDB_REQUIRED_PACKAGE_VERSION = "1.32.0";
export const DUCKDB_PERSISTENCE_LABEL =
  "OPFS · persistent DuckDB file + WAL (CHECKPOINT on load/close; flushed on close)";

const BATCH_ROWS = 50_000;
const SQL_DIRECT_ROW_LIMIT = 100;

interface OpenDuckdbInstance {
  duckdb: typeof DuckDB;
  arrow: typeof Arrow;
  worker: Worker;
  database: DuckDB.AsyncDuckDB;
  connection: DuckDB.AsyncDuckDBConnection;
  fileName: string;
  opfsUri: string;
  packageVersion: string;
  closed: boolean;
}

export function duckdbFileName(record: Pick<DatasetRecord, "id">): string {
  return `mdb-dataset-${record.id}.duckdb`;
}

function opfsUriFor(fileName: string): string {
  return `opfs://${fileName}`;
}

async function requireOpfsRoot(): Promise<FileSystemDirectoryHandle> {
  const storage =
    typeof navigator === "undefined"
      ? undefined
      : (navigator as { storage?: { getDirectory?: () => Promise<FileSystemDirectoryHandle> } })
          .storage;
  if (typeof storage?.getDirectory !== "function") {
    throw new Error(
      "DuckDB-Wasm requires Origin Private File System (OPFS) for durable persistence; this browser context does not expose navigator.storage.getDirectory() (in-memory fallback is disabled).",
    );
  }
  try {
    return await storage.getDirectory();
  } catch (error) {
    const detail = error instanceof Error ? error.message : String(error);
    throw new Error(
      `DuckDB-Wasm requires OPFS for durable persistence, but OPFS could not be opened (${detail}); in-memory fallback is disabled.`,
      { cause: error },
    );
  }
}

async function opfsFileBytes(root: FileSystemDirectoryHandle, name: string): Promise<number> {
  try {
    const handle = await root.getFileHandle(name);
    return (await handle.getFile()).size;
  } catch (error) {
    if (error instanceof DOMException && error.name === "NotFoundError") return 0;
    throw error;
  }
}

async function opfsDatasetBytes(fileName: string): Promise<number> {
  const root = await requireOpfsRoot();
  const [mainBytes, walBytes] = await Promise.all([
    opfsFileBytes(root, fileName),
    opfsFileBytes(root, `${fileName}.wal`),
  ]);
  return mainBytes + walBytes;
}

/**
 * DuckDB-Wasm 1.32.0's OPFS worker leaves `removeFile()` as a no-op, so the `.wal` file that
 * DuckDB expects to delete after `CHECKPOINT` lingers on OPFS. Remove it explicitly after closing
 * the database so dead WAL bytes neither inflate `storedBytes` nor sit beside the file on reopen.
 */
async function removeOpfsWal(fileName: string): Promise<void> {
  const root = await requireOpfsRoot();
  try {
    await root.removeEntry(`${fileName}.wal`);
  } catch (error) {
    if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
  }
}

async function removeOpfsWalIfEmpty(fileName: string): Promise<void> {
  const root = await requireOpfsRoot();
  const walName = `${fileName}.wal`;
  if ((await opfsFileBytes(root, walName)) !== 0) return;
  try {
    await root.removeEntry(walName);
  } catch (error) {
    if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
  }
}

async function removeOpfsEntries(fileName: string): Promise<void> {
  const root = await requireOpfsRoot();
  for (const name of [fileName, `${fileName}.wal`]) {
    try {
      await root.removeEntry(name);
    } catch (error) {
      if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
    }
  }
}

async function openDuckdbOpfs(fileName: string): Promise<OpenDuckdbInstance> {
  // Refuse to open unless OPFS is genuinely available — never fall back to `:memory:`.
  const root = await requireOpfsRoot();
  if (typeof Worker !== "function") {
    throw new Error(
      "DuckDB-Wasm requires Web Worker support to open a durable OPFS database (in-memory fallback is disabled).",
    );
  }
  const loaded: DuckdbModule = await loadDuckdb();
  const { duckdb, arrow, bundles } = loaded;
  if (duckdb.PACKAGE_VERSION !== DUCKDB_REQUIRED_PACKAGE_VERSION) {
    // 1.33.x dev builds silently keep `opfs://` databases in memory without saying so.
    throw new Error(
      `Durable OPFS persistence requires @duckdb/duckdb-wasm@${DUCKDB_REQUIRED_PACKAGE_VERSION}; loaded ${duckdb.PACKAGE_VERSION}`,
    );
  }
  const bundle = await duckdb.selectBundle(bundles);
  if (bundle.mainWorker === null || bundle.mainWorker.length === 0) {
    throw new Error("DuckDB-Wasm vendored worker URL is missing");
  }
  const worker = new Worker(bundle.mainWorker);
  const database = new duckdb.AsyncDuckDB(new duckdb.VoidLogger(), worker);
  const opfsUri = opfsUriFor(fileName);
  const walFileName = `${fileName}.wal`;
  const walUri = `${opfsUri}.wal`;
  let connection: DuckDB.AsyncDuckDBConnection | undefined;
  try {
    await database.instantiate(bundle.mainModule);
    // DuckDB-Wasm 1.32.0's `prepareDBFileHandle` skips `registerFileHandleAsync` whenever a file's
    // size is 0 (`!fromCached && handle.getSize()`). On reopen after a clean CHECKPOINT + stale WAL
    // removal, the `.duckdb` file is non-empty while `.duckdb.wal` is newly created at 0 bytes;
    // skipping WAL registration causes the very first write commit (`CREATE TABLE`, `INSERT`,
    // `UPDATE`, `UPSERT`, `CREATE INDEX`) to fail with
    // `TransactionContext Error: Failed to commit: File is not opened in write mode`.
    // Registering the OPFS WAL file handle explicitly up front ensures DuckDB opens it writable.
    const walHandle = await root.getFileHandle(walFileName, { create: true });
    await database.registerFileHandle(
      walUri,
      walHandle,
      duckdb.DuckDBDataProtocol.BROWSER_FSACCESS,
      true,
    );
    await database.open({
      path: opfsUri,
      accessMode: duckdb.DuckDBAccessMode.READ_WRITE,
      query: {
        castBigIntToDouble: true,
        castDecimalToDouble: true,
        castTimestampToDate: true,
      },
    });
    connection = await database.connect();
    await connection.query("SET enable_external_access = false");
    await connection.query("SET autoload_known_extensions = false");
    await connection.query("SET autoinstall_known_extensions = false");
    return {
      duckdb,
      arrow,
      worker,
      database,
      connection,
      fileName,
      opfsUri,
      packageVersion: duckdb.PACKAGE_VERSION,
      closed: false,
    };
  } catch (error) {
    if (connection !== undefined) await connection.close().catch(() => undefined);
    await database.dropFiles([opfsUri, walUri]).catch(() => undefined);
    await database.terminate().catch(() => undefined);
    worker.terminate();
    const detail = error instanceof Error ? error.message : String(error);
    throw new Error(
      `DuckDB-Wasm failed to open durable OPFS database ${opfsUri} (in-memory fallback is disabled): ${detail}`,
      { cause: error },
    );
  }
}

async function closeDuckdbInstance(instance: OpenDuckdbInstance): Promise<void> {
  if (instance.closed) return;
  instance.closed = true;
  const failures: unknown[] = [];
  try {
    try {
      await instance.connection.close();
    } catch (error) {
      failures.push(error);
    }
    try {
      await instance.database.reset();
    } catch (error) {
      failures.push(error);
    }
    try {
      // Explicitly flush and close the SyncAccessHandles registered in DuckDB's runtime so
      // an immediate reopen in a fresh worker never races on an unreleased OPFS lock.
      await instance.database.dropFiles([instance.opfsUri, `${instance.opfsUri}.wal`]);
    } catch (error) {
      failures.push(error);
    }
    try {
      await instance.database.terminate();
    } catch (error) {
      failures.push(error);
    }
  } finally {
    instance.worker.terminate();
  }
  if (failures.length === 1) throw failures[0];
  if (failures.length > 1) {
    throw new AggregateError(failures, "DuckDB-Wasm close failed");
  }
}

export function arrowTableToRows(
  arrow: typeof Arrow,
  table: Arrow.Table,
): Array<Record<string, unknown>> {
  const fields = table.schema.fields;
  const columnCount = fields.length;
  const names = fields.map((field) => field.name);
  const vectors = fields.map((_, index) => table.getChildAt(index));
  const isTemporal = fields.map(
    (field) => arrow.DataType.isTimestamp(field.type) || arrow.DataType.isDate(field.type),
  );
  const rows = new Array<Record<string, unknown>>(table.numRows);
  for (let rowIndex = 0; rowIndex < table.numRows; rowIndex += 1) {
    const row: Record<string, unknown> = {};
    for (let colIndex = 0; colIndex < columnCount; colIndex += 1) {
      const name = names[colIndex];
      if (name === undefined) continue;
      const raw: unknown = vectors[colIndex]?.get(rowIndex);
      if (raw === null || raw === undefined) {
        row[name] = null;
      } else if (isTemporal[colIndex] === true) {
        row[name] = raw instanceof Date ? raw.toISOString() : new Date(Number(raw)).toISOString();
      } else {
        row[name] = raw;
      }
    }
    rows[rowIndex] = canonicalizeRow(row);
  }
  return rows;
}

function arrowIpcForBatch(
  arrow: typeof Arrow,
  shape: TableShape,
  columns: GeneratedBatchColumns,
): Uint8Array {
  const vectors: Record<string, Arrow.Vector> = {};
  for (const column of shape.columns) {
    const values = columns[column.name] ?? [];
    switch (column.type) {
      case "boolean":
        vectors[column.name] = arrow.vectorFromArray(values, new arrow.Bool());
        break;
      case "number":
        vectors[column.name] = arrow.vectorFromArray(values, new arrow.Float64());
        break;
      case "string":
        vectors[column.name] = arrow.vectorFromArray(values, new arrow.Utf8());
        break;
      case "datetime":
        vectors[column.name] = arrow.vectorFromArray(values, new arrow.TimestampMillisecond());
        break;
    }
  }
  return arrow.tableToIPC(new arrow.Table(vectors), "stream");
}

function arrowIpcForUpdate(
  arrow: typeof Arrow,
  keys: readonly number[],
  values: readonly number[],
): Uint8Array {
  return arrow.tableToIPC(
    new arrow.Table({
      key_id: arrow.vectorFromArray(keys, new arrow.Float64()),
      new_value: arrow.vectorFromArray(values, new arrow.Float64()),
    }),
    "stream",
  );
}

function storageFileFor(record: DatasetRecord): string {
  const stored = record.engines.duckdb?.storageName;
  return stored !== undefined && stored.length > 0 ? stored : duckdbFileName(record);
}

async function openVerifiedDataset(record: DatasetRecord): Promise<OpenDuckdbInstance> {
  const fileName = storageFileFor(record);
  const existingBytes = await opfsDatasetBytes(fileName);
  if (existingBytes <= 0) {
    throw new Error(
      `DuckDB-Wasm OPFS file opfs://${fileName} is missing or empty (${String(existingBytes)} bytes); refusing to open an in-memory or empty database.`,
    );
  }
  return openDuckdbOpfs(fileName);
}

export const duckdbDriver: EngineDriver = {
  id: "duckdb",

  async loadDataset(context: LoadContext): Promise<EngineMaterialization> {
    const { record } = context;
    const started = performance.now();
    const fileName = duckdbFileName(record);
    await removeOpfsEntries(fileName);
    let instance = await openDuckdbOpfs(fileName);
    let insertMs = 0;
    let indexMs = 0;
    let preIndexBytes: number | null = null;

    return withBenchmarkCleanup<EngineMaterialization>(
      async () => {
        const entities = context.entities ?? commerceEntities;
        for (const entity of entities) {
          await instance.connection.query(createTableSql(entity));
        }
        let completedRows = 0;
        for (const entity of entities) {
          const entityRows = entity.rows(record.scale);
          for (let start = 0; start < entityRows; start += BATCH_ROWS) {
            context.checkCancelled();
            const rowCount = Math.min(BATCH_ROWS, entityRows - start);
            const columns = generateEntityBatch(entity, start, rowCount, entityRows, record.scale);
            const ipcBytes = arrowIpcForBatch(instance.arrow, entity, columns);
            const insertStarted = performance.now();
            await instance.connection.insertArrowFromIPCStream(ipcBytes, {
              name: entity.name,
              create: false,
            });
            insertMs += performance.now() - insertStarted;
            completedRows += rowCount;
            context.report(`DuckDB-Wasm · ${entity.name}`, completedRows);
          }
        }
        await instance.connection.query("CHECKPOINT");
        if (record.secondaryIndexes === "foreign-keys") {
          // Close and drop the stale WAL so `preIndexBytes` uses the exact same post-checkpoint
          // OPFS file-size metric as the final `storedBytes`.
          await closeDuckdbInstance(instance);
          await removeOpfsWal(fileName);
          preIndexBytes = await opfsDatasetBytes(fileName);
          instance = await openDuckdbOpfs(fileName);
          indexMs = await createSecondaryIndexes(entities, (sql) => instance.connection.query(sql));
        }
        await instance.connection.query("ANALYZE");
        await instance.connection.query("CHECKPOINT");

        // Close completely (flushing the SyncAccessHandle), remove the stale WAL left by
        // DuckDB-Wasm 1.32.0's no-op removeFile(), verify actual on-disk OPFS bytes > 0, then
        // reopen in a brand-new worker so what the record marks "ready" is provably on OPFS.
        await closeDuckdbInstance(instance);
        await removeOpfsWal(fileName);
        const storedBytes = await opfsDatasetBytes(fileName);
        if (storedBytes <= 0) {
          throw new Error(
            `DuckDB-Wasm OPFS persistence verification failed: opfs://${fileName} is 0 bytes on disk after CHECKPOINT and close (refusing silent in-memory fallback).`,
          );
        }

        instance = await openDuckdbOpfs(fileName);
        const orderRows =
          entities.find((entity) => entity.name === "orders")?.rows(record.scale) ?? 0;
        const countRows = arrowTableToRows(
          instance.arrow,
          await instance.connection.query("SELECT COUNT(*) AS row_count FROM orders"),
        );
        const counted = Number(countRows[0]?.row_count ?? -1);
        if (counted !== orderRows) {
          throw new Error(
            `DuckDB-Wasm verification failed after OPFS reopen: expected ${String(orderRows)} orders, found ${String(counted)}`,
          );
        }
        let engineVersion = "";
        try {
          const versionRows = arrowTableToRows(
            instance.arrow,
            await instance.connection.query("SELECT version() AS version"),
          );
          if (typeof versionRows[0]?.version === "string") {
            engineVersion = versionRows[0].version;
          }
        } catch {
          // Keep the verified package version if SELECT version() is unavailable.
        }
        const version =
          engineVersion.length > 0
            ? `${instance.packageVersion} (${engineVersion})`
            : instance.packageVersion;
        const dataStoredBytes =
          record.secondaryIndexes === "foreign-keys" ? (preIndexBytes ?? storedBytes) : storedBytes;
        const indexStoredBytes =
          record.secondaryIndexes === "foreign-keys"
            ? Math.max(0, storedBytes - dataStoredBytes)
            : 0;
        return {
          engine: "duckdb",
          status: "ready",
          storageName: fileName,
          version,
          persistence: DUCKDB_PERSISTENCE_LABEL,
          dataStoredBytes,
          indexStoredBytes,
          storedBytes,
          buildMs: performance.now() - started,
          insertMs,
          indexMs,
        };
      },
      async () => {
        await closeDuckdbInstance(instance);
        await removeOpfsWalIfEmpty(fileName).catch(() => undefined);
      },
    );
  },

  async openSession(record: DatasetRecord): Promise<EngineSession> {
    const instance = await openVerifiedDataset(record);
    return {
      engine: "duckdb",
      async prepare(sql) {
        const statement = await instance.connection.prepare(sql);
        return {
          execute: async () => arrowTableToRows(instance.arrow, await statement.query()),
          close: async () => {
            await statement.close();
          },
        };
      },
      async close() {
        await closeDuckdbInstance(instance);
        await removeOpfsWalIfEmpty(instance.fileName).catch(() => undefined);
      },
    };
  },

  async openWriteSession(record: DatasetRecord): Promise<WriteSession> {
    const instance = await openVerifiedDataset(record);
    let stagingCounter = 0;
    const runDurable = async (work: () => Promise<void>): Promise<void> => {
      await instance.connection.query("BEGIN TRANSACTION");
      try {
        await work();
        await instance.connection.query("COMMIT");
      } catch (error) {
        await instance.connection.query("ROLLBACK").catch(() => undefined);
        throw error;
      }
      // Commits land in DuckDB's OPFS WAL (`opfs://...duckdb.wal`) without forcing a full-DB
      // CHECKPOINT on every single write, keeping writes apples-to-apples with WAL/journal commits
      // in Minnow and SQLite. `close()` checkpoints the WAL into the `.duckdb` file and flushes.
      // Note: DuckDB-Wasm 1.32.0 leaves `syncFile()` as a no-op, so OS-level flush runs on close.
    };

    return {
      engine: "duckdb",
      async createTable(schema: WriteTableSchema) {
        await instance.connection.query(createTableSql(schema));
        const table = quoteIdentifier(schema.name);
        const key = quoteIdentifier(schema.primaryKey);
        const columns = columnList(schema);
        const assignments = schema.columns
          .filter((column) => column.name !== schema.primaryKey)
          .map(
            (column) =>
              `${quoteIdentifier(column.name)} = EXCLUDED.${quoteIdentifier(column.name)}`,
          )
          .join(", ");
        const paramPlaceholder = (type: WriteTableSchema["columns"][number]["type"]): string =>
          type === "datetime" ? "CAST(? AS TIMESTAMP)" : "?";

        const buildMultiRowSql = (
          rows: ReadonlyArray<ReadonlyArray<boolean | number | string | null>>,
          suffix: string,
        ): { sql: string; params: Array<boolean | number | string | null> } => {
          const params: Array<boolean | number | string | null> = [];
          const rowPlaceholder = `(${schema.columns.map((column) => paramPlaceholder(column.type)).join(", ")})`;
          const tuples: string[] = [];
          for (const row of rows) {
            tuples.push(rowPlaceholder);
            for (const value of row) params.push(value);
          }
          return {
            sql: `INSERT INTO ${table} (${columns}) VALUES ${tuples.join(", ")}${suffix}`,
            params,
          };
        };

        const runPrepared =
          (sql: string, params: ReadonlyArray<boolean | number | string | null>) => async () => {
            await runDurable(async () => {
              const statement = await instance.connection.prepare(sql);
              try {
                await statement.query(...params);
              } finally {
                await statement.close();
              }
            });
          };

        return {
          prepareInsert(batch) {
            if (batch.rowCount <= SQL_DIRECT_ROW_LIMIT) {
              const { sql, params } = buildMultiRowSql(rowsFromColumns(schema, batch.columns), "");
              return runPrepared(sql, params);
            }
            let ipcBytes = arrowIpcForBatch(instance.arrow, schema, batch.columns);
            return async () => {
              // insertArrowFromIPCStream transfers the underlying ArrayBuffer to the DuckDB worker;
              // rebuild only if a caller invokes the prepared closure more than once.
              const payload =
                ipcBytes.byteLength === 0 && batch.rowCount > 0
                  ? arrowIpcForBatch(instance.arrow, schema, batch.columns)
                  : ipcBytes;
              ipcBytes = new Uint8Array(0);
              await runDurable(async () => {
                await instance.connection.insertArrowFromIPCStream(payload, {
                  name: schema.name,
                  create: false,
                });
              });
            };
          },

          prepareUpsert(batch) {
            const conflictClause = ` ON CONFLICT (${key}) DO UPDATE SET ${assignments}`;
            if (batch.rowCount <= SQL_DIRECT_ROW_LIMIT) {
              const { sql, params } = buildMultiRowSql(
                rowsFromColumns(schema, batch.columns),
                conflictClause,
              );
              return runPrepared(sql, params);
            }
            let ipcBytes = arrowIpcForBatch(instance.arrow, schema, batch.columns);
            return async () => {
              const payload =
                ipcBytes.byteLength === 0 && batch.rowCount > 0
                  ? arrowIpcForBatch(instance.arrow, schema, batch.columns)
                  : ipcBytes;
              ipcBytes = new Uint8Array(0);
              const stagingName = `__duckdb_upsert_stg_${String(++stagingCounter)}`;
              const staging = quoteIdentifier(stagingName);
              await runDurable(async () => {
                await instance.connection.insertArrowFromIPCStream(payload, {
                  name: stagingName,
                  create: true,
                });
                try {
                  await instance.connection.query(
                    `INSERT INTO ${table} (${columns}) SELECT ${columns} FROM ${staging}${conflictClause}`,
                  );
                } finally {
                  await instance.connection.query(`DROP TABLE IF EXISTS ${staging}`);
                }
              });
            };
          },

          prepareUpdate(keys, column, values) {
            const targetColumn = quoteIdentifier(column);
            if (keys.length <= SQL_DIRECT_ROW_LIMIT) {
              const keyType = sqlType(
                schema.columns.find((candidate) => candidate.name === schema.primaryKey)?.type ??
                  "number",
              );
              const valueType = sqlType(
                schema.columns.find((candidate) => candidate.name === column)?.type ?? "number",
              );
              const params: Array<number | null> = [];
              const tuples: string[] = [];
              for (let index = 0; index < keys.length; index += 1) {
                params.push(keys[index] ?? null, values[index] ?? null);
                tuples.push(`(CAST(? AS ${keyType}), CAST(? AS ${valueType}))`);
              }
              return runPrepared(
                `UPDATE ${table} SET ${targetColumn} = source.new_value FROM (VALUES ${tuples.join(", ")}) AS source(key_id, new_value) WHERE ${table}.${key} = source.key_id`,
                params,
              );
            }
            let ipcBytes = arrowIpcForUpdate(instance.arrow, keys, values);
            return async () => {
              const payload =
                ipcBytes.byteLength === 0 && keys.length > 0
                  ? arrowIpcForUpdate(instance.arrow, keys, values)
                  : ipcBytes;
              ipcBytes = new Uint8Array(0);
              const stagingName = `__duckdb_update_stg_${String(++stagingCounter)}`;
              const staging = quoteIdentifier(stagingName);
              await runDurable(async () => {
                await instance.connection.insertArrowFromIPCStream(payload, {
                  name: stagingName,
                  create: true,
                });
                try {
                  await instance.connection.query(
                    `UPDATE ${table} SET ${targetColumn} = ${staging}."new_value" FROM ${staging} WHERE ${table}.${key} = ${staging}."key_id"`,
                  );
                } finally {
                  await instance.connection.query(`DROP TABLE IF EXISTS ${staging}`);
                }
              });
            };
          },

          readAll: async () =>
            arrowTableToRows(
              instance.arrow,
              await instance.connection.query(`SELECT ${columns} FROM ${table} ORDER BY ${key}`),
            ),

          drop: async () => {
            await instance.connection.query(`DROP TABLE IF EXISTS ${table}`);
          },
        };
      },
      async close() {
        let checkpointed = false;
        try {
          await instance.connection.query("CHECKPOINT");
          checkpointed = true;
        } catch {
          // If CHECKPOINT fails, preserve any non-empty WAL so uncheckpointed writes are not lost.
        } finally {
          await closeDuckdbInstance(instance);
          if (checkpointed) {
            await removeOpfsWal(instance.fileName).catch(() => undefined);
          } else {
            await removeOpfsWalIfEmpty(instance.fileName).catch(() => undefined);
          }
        }
      },
    };
  },

  async deleteDataset(materialization: EngineMaterialization): Promise<void> {
    if (materialization.storageName.length === 0) return;
    await removeOpfsEntries(materialization.storageName);
  },
};
