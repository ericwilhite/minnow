import { MinnowDatabase, type Result } from "@minnowdb/core";
import type { StorageBackend } from "@minnowdb/core/storage/contracts";
import { chooseBackend, deleteDatabase as deleteMinnowDatabase } from "@minnowdb/core/storage/auto";
import { commerceEntities, generateEntityBatch } from "../benchmark";
import type { DatasetRecord, EngineId, EngineMaterialization } from "../protocol";
import { canonicalizeRow, createSecondaryIndexes, createTableSql, normalizeRows } from "./shared";
import type {
  EngineDriver,
  EngineSession,
  PreparedStatement,
  LiveSession,
  LoadContext,
  WriteSession,
  WriteTableSchema,
} from "./session";

const BATCH_ROWS = 50_000;

/** Distinct name per engine so IndexedDB and OPFS never share Web Locks or delete namespaces. */
export function datasetStorageName(record: DatasetRecord, engine: EngineId = "minnow"): string {
  return `mdb-v1-${engine}-${record.id}`;
}

export interface MinnowStorageBackend {
  id: EngineId;
  persistence: string;
  openBackend(record: DatasetRecord): Promise<StorageBackend>;
  deleteDataset(materialization: EngineMaterialization): Promise<void>;
}

async function estimatedStoredBytes(database: MinnowDatabase): Promise<number> {
  const stats = await database.storageStats();
  return stats.logBytes + (stats.retainedBytes ?? 0);
}

/**
 * Converts Minnow 1.0 result rows onto the same footing as the other drivers: the shared
 * `canonicalizeRow` pass every engine's rows go through, plus exact NUMERIC (`decimal`) columns,
 * which arrive as strings to preserve precision, converted to numbers the way PGlite's NUMERIC
 * type parser does. One pass per row, like the other drivers.
 */
function canonicalizeMinnowResult(result: Result): Array<Record<string, unknown>> {
  const decimalCols: string[] = [];
  for (const column of result.columns)
    if (column.type.kind === "decimal") decimalCols.push(column.name);
  return result.rows().map((row) => {
    const out = canonicalizeRow(row);
    for (const name of decimalCols) {
      const value = out[name];
      if (typeof value === "string") out[name] = Number(value);
    }
    return out;
  });
}

export function createMinnowDriver(backend: MinnowStorageBackend): EngineDriver {
  return {
    id: backend.id,

    async loadDataset(context: LoadContext): Promise<EngineMaterialization> {
      const { record } = context;
      const name = datasetStorageName(record, backend.id);
      const started = performance.now();
      let store = await backend.openBackend(record);
      let database = await MinnowDatabase.open({
        backend: store,
        durability: record.durability,
      });
      let insertMs = 0;
      let indexMs: number;
      let dataStoredBytes: number;
      let indexStoredBytes: number;
      try {
        const entities = commerceEntities;
        for (const entity of entities) {
          await database.execute(createTableSql(entity));
        }
        let completedRows = 0;
        for (const entity of entities) {
          const entityRows = entity.rows(record.scale);
          for (let start = 0; start < entityRows; start += BATCH_ROWS) {
            context.checkCancelled();
            const rowCount = Math.min(BATCH_ROWS, entityRows - start);
            const columns = generateEntityBatch(entity, start, rowCount, entityRows, record.scale);
            const insertStarted = performance.now();
            await database.insert(entity.name, { columns });
            insertMs += performance.now() - insertStarted;
            completedRows += rowCount;
            context.report(`MinnowDatabase · ${entity.name}`, completedRows);
          }
        }
        dataStoredBytes = await estimatedStoredBytes(database);
        indexMs =
          record.secondaryIndexes === "foreign-keys"
            ? await createSecondaryIndexes(entities, (sql) => database.execute(sql))
            : 0;
        indexStoredBytes = Math.max(0, (await estimatedStoredBytes(database)) - dataStoredBytes);
        await database.close();

        store = await backend.openBackend(record);
        database = await MinnowDatabase.open({
          backend: store,
          durability: record.durability,
        });
        const orderRows =
          entities.find((entity) => entity.name === "orders")?.rows(record.scale) ?? 0;
        const counted = await database.query("SELECT COUNT(*) AS row_count FROM orders");
        const found = counted.rows()[0]?.row_count;
        if (found !== orderRows) {
          throw new Error(
            `MinnowDatabase verification failed: expected ${String(orderRows)} orders, found ${String(found)}`,
          );
        }
        const storedBytes = await estimatedStoredBytes(database);
        return {
          engine: backend.id,
          status: "ready",
          storageName: name,
          version: "workspace",
          persistence: backend.persistence,
          dataStoredBytes,
          indexStoredBytes,
          storedBytes,
          buildMs: performance.now() - started,
          insertMs,
          indexMs,
        };
      } finally {
        await database.close();
      }
    },

    async openSession(record: DatasetRecord): Promise<EngineSession> {
      const store = await backend.openBackend(record);
      const database = await MinnowDatabase.open({
        backend: store,
        durability: record.durability,
      });
      return {
        engine: backend.id,
        async prepare(sql) {
          const explanation = await database.explain(sql);
          // A genuine prepared statement, as the other engines use: parsed and planned once,
          // executed by id, so prepareMs means the same thing here as there.
          const prepared = await database.prepare(sql);
          let sampledMemory = false;
          const statement: PreparedStatement = {
            plan: explanation.text,
            execute: async () => {
              const rows = canonicalizeMinnowResult(await prepared.query());
              // The owner's high-water mark is a separate round trip, so it is read once, on the
              // harness's untimed first execution, never inside a timed window.
              if (!sampledMemory) {
                sampledMemory = true;
                statement.peakMemoryBytes = (await database.memoryStats()).peakBytes;
              }
              return rows;
            },
            close: () => {
              prepared.close();
            },
          };
          return statement;
        },
        async close() {
          await database.close();
        },
      };
    },

    async openLiveSession(record: DatasetRecord): Promise<LiveSession> {
      const store = await backend.openBackend(record);
      const database = await MinnowDatabase.open({
        backend: store,
        durability: record.durability,
      });
      return {
        engine: backend.id,
        async createTable(schema: WriteTableSchema) {
          await database.execute(createTableSql(schema));
        },
        async dropTable(table) {
          await database.execute(`DROP TABLE IF EXISTS "${table.replaceAll('"', '""')}"`);
        },
        async insert(table, batch) {
          await database.insert(table, { columns: batch.columns });
        },
        async subscribe(sql, onChange) {
          const live = database.liveQuery(sql);
          let initialized = false;
          let readyResolve: (() => void) | undefined;
          let readyReject: ((error: unknown) => void) | undefined;
          const ready = new Promise<void>((resolve, reject) => {
            readyResolve = resolve;
            readyReject = reject;
          });
          const unsubscribe = live.subscribe(() => {
            const snap = live.getSnapshot();
            if (!initialized) {
              if (snap.status === "ready") {
                initialized = true;
                onChange(normalizeRows([...snap.rows]));
                readyResolve?.();
              } else if (snap.status === "error") {
                initialized = true;
                readyReject?.(snap.error);
              }
              return;
            }
            if (snap.status === "ready") {
              onChange(normalizeRows([...snap.rows]));
            }
          });
          await ready;
          return {
            close: async () => {
              unsubscribe();
              await live.close();
            },
          };
        },
        async close() {
          await database.close();
        },
      };
    },

    async openWriteSession(record: DatasetRecord): Promise<WriteSession> {
      const store = await backend.openBackend(record);
      const database = await MinnowDatabase.open({
        backend: store,
        durability: record.durability,
      });
      return {
        engine: backend.id,
        async createTable(schema: WriteTableSchema) {
          await database.execute(createTableSql(schema));
          const projection = schema.columns
            .map((column) => `"${column.name.replaceAll('"', '""')}"`)
            .join(", ");
          const quotedTable = `"${schema.name.replaceAll('"', '""')}"`;
          const quotedKey = `"${schema.primaryKey.replaceAll('"', '""')}"`;
          return {
            prepareInsert: (batch) => async () => {
              await database.insert(schema.name, { columns: batch.columns });
            },
            prepareUpsert: (batch) => async () => {
              await database.upsert(schema.name, { columns: batch.columns });
            },
            prepareUpdate: (keys, column, values) => {
              // The same columnar form insert and upsert take, built before the timed call.
              const batch = { columns: { [schema.primaryKey]: keys, [column]: values } };
              return async () => {
                await database.update(schema.name, batch);
              };
            },
            readAll: async () =>
              normalizeRows(
                (
                  await database.query(
                    `SELECT ${projection} FROM ${quotedTable} ORDER BY ${quotedKey}`,
                  )
                ).rows(),
              ).map(canonicalizeRow),
            drop: async () => {
              await database.execute(`DROP TABLE IF EXISTS ${quotedTable}`);
            },
          };
        },
        async close() {
          await database.close();
        },
      };
    },

    async deleteDataset(materialization: EngineMaterialization): Promise<void> {
      await backend.deleteDataset(materialization);
    },
  };
}

export const minnowDriver: EngineDriver = createMinnowDriver({
  id: "minnow",
  persistence: "IndexedDB · 1.0 WAL + columnar extents",
  openBackend: async (record) => {
    const chosen = await chooseBackend(datasetStorageName(record, "minnow"), {
      navigator: { locks: globalThis.navigator.locks },
      indexedDB: globalThis.indexedDB,
    });
    if (chosen.kind !== "indexeddb") {
      throw new Error("IndexedDB storage is not available in this browser.");
    }
    return chosen.backend;
  },
  deleteDataset: (materialization) => deleteMinnowDatabase(materialization.storageName),
});
