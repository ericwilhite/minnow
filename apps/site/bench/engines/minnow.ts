import { MinnowDatabase, type Result } from "@minnowdb/core";
import type { StorageBackend } from "@minnowdb/core/storage/contracts";
import { chooseBackend, deleteDatabase as deleteMinnowDatabase } from "@minnowdb/core/storage/auto";
import librarySizes from "../../components/bench/library-sizes.json";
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

interface MinnowStorageBackend {
  id: EngineId;
  persistence: string;
  openBackend(record: DatasetRecord): Promise<StorageBackend>;
  /** Actual persisted bytes on disk (OPFS files or IndexedDB object stores) for this dataset. */
  storedBytes?(storageName: string): Promise<number>;
  deleteDataset(materialization: EngineMaterialization): Promise<void>;
}

const MINNOW_VERSION =
  librarySizes.engines.find((entry) => entry.id === "minnow")?.version ?? "1.0.0";

function indexEntryPayloadBytes(value: unknown): number {
  if (value !== null && typeof value === "object") {
    const length = (value as { length?: unknown }).length;
    if (typeof length === "number" && Number.isFinite(length) && length > 0) return length;
  }
  return 0;
}

function metadataRecordByteLength(value: unknown): number {
  if (value instanceof ArrayBuffer) return value.byteLength;
  if (ArrayBuffer.isView(value)) return value.byteLength;
  if (typeof value === "string") return value.length;
  if (typeof value === "number") return 8;
  if (typeof value === "boolean") return 1;
  if (value !== null && typeof value === "object") return JSON.stringify(value).length;
  return 0;
}

/**
 * Sums the actual persisted payload bytes inside Minnow's IndexedDB database (`minnow-core:<name>`):
 * `data-index`, `log-index`, and `spill-index` hold `{ offset, length }` metadata giving the exact
 * payload byte length of every stored extent, WAL record, and spill range; `roots` and `meta` hold
 * the root slots and small scalar header metadata (e.g. `log-length`, which must be counted as its
 * 8-byte scalar size rather than added again as payload bytes).
 */
async function measureIndexedDbStoredBytes(storageName: string): Promise<number> {
  if (typeof globalThis.indexedDB === "undefined") return 0;
  const dbName = `minnow-core:${storageName}`;
  const db = await new Promise<IDBDatabase>((resolve, reject) => {
    const req = globalThis.indexedDB.open(dbName);
    req.onsuccess = () => resolve(req.result);
    req.onerror = () => reject(req.error ?? new Error(`Failed to open ${dbName}`));
  });
  try {
    const storeNames = Array.from(db.objectStoreNames).filter(
      (name) =>
        name === "data-index" ||
        name === "log-index" ||
        name === "spill-index" ||
        name === "roots" ||
        name === "meta",
    );
    if (storeNames.length === 0) return 0;
    const tx = db.transaction(storeNames, "readonly");
    let total = 0;
    for (const storeName of storeNames) {
      const values = await new Promise<unknown[]>((resolve, reject) => {
        const req = tx.objectStore(storeName).getAll();
        req.onsuccess = () => resolve(req.result);
        req.onerror = () => reject(req.error ?? new Error(`Failed to read ${storeName}`));
      });
      const isPayloadIndex =
        storeName === "data-index" || storeName === "log-index" || storeName === "spill-index";
      for (const value of values) {
        total += isPayloadIndex ? indexEntryPayloadBytes(value) : metadataRecordByteLength(value);
      }
    }
    return total;
  } finally {
    db.close();
  }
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
        const entities = context.entities ?? commerceEntities;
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
        // One close and one reopen, as SQLite's loader does (sqlite.ts). Stored bytes are
        // measured on storage only after a close: an open database holds its OPFS sync handles
        // exclusively, and close finishes a due log recycle, so "after a close" is the one state
        // the table-data and total counts share. Table data is measured after the load's close;
        // the reopened database builds the indexes, verifies what persisted, and closes for the
        // total. A backend without a physical measure (memory) reads the open owner's accounting
        // at the same two points instead.
        const measureOpen = async (): Promise<number> => {
          const stats = await database.storageStats();
          return stats.logBytes + (stats.retainedBytes ?? 0);
        };
        const physical = backend.storedBytes?.bind(backend);
        const reopen = async () => {
          store = await backend.openBackend(record);
          database = await MinnowDatabase.open({
            backend: store,
            durability: record.durability,
          });
        };
        const openDataBytes = physical === undefined ? await measureOpen() : 0;
        await database.close();
        dataStoredBytes = physical === undefined ? openDataBytes : await physical(name);
        await reopen();
        indexMs =
          record.secondaryIndexes === "foreign-keys"
            ? await createSecondaryIndexes(entities, (sql) => database.execute(sql))
            : 0;
        const orderRows =
          entities.find((entity) => entity.name === "orders")?.rows(record.scale) ?? 0;
        const counted = await database.query("SELECT COUNT(*) AS row_count FROM orders");
        const found = counted.rows()[0]?.row_count;
        if (found !== orderRows) {
          throw new Error(
            `MinnowDatabase verification failed: expected ${String(orderRows)} orders, found ${String(found)}`,
          );
        }
        // Without secondary indexes the reopened database only read, so the total is the data.
        const indexed = record.secondaryIndexes === "foreign-keys";
        const openStoredBytes = indexed && physical === undefined ? await measureOpen() : 0;
        await database.close();
        const storedBytes = !indexed
          ? dataStoredBytes
          : physical === undefined
            ? openStoredBytes
            : await physical(name);
        indexStoredBytes = Math.max(0, storedBytes - dataStoredBytes);
        return {
          engine: backend.id,
          status: "ready",
          storageName: name,
          version: MINNOW_VERSION,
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
    // The dataset's durability reaches IndexedDB's barrier transactions too: left out, they
    // stay `"strict"` (a full platform flush per barrier) under a relaxed dataset.
    const chosen = await chooseBackend(
      datasetStorageName(record, "minnow"),
      { navigator: { locks: globalThis.navigator.locks }, indexedDB: globalThis.indexedDB },
      undefined,
      { indexeddb: { durability: record.durability } },
    );
    if (chosen.kind !== "indexeddb") {
      throw new Error("IndexedDB storage is not available in this browser.");
    }
    return chosen.backend;
  },
  storedBytes: (storageName) => measureIndexedDbStoredBytes(storageName),
  deleteDataset: (materialization) => deleteMinnowDatabase(materialization.storageName),
});
