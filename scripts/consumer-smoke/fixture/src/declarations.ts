/**
 * What a library built on Minnow exports without annotations. The smoke emits declarations for it,
 * which fails (TS2742) when the type of a documented result is not exported from a public entry.
 */
import { MinnowDatabase, typedTable, column, schema, table, type ColumnView } from "@minnowdb/core";
import { readSnapshotSummary } from "@minnowdb/core/snapshots";
import { openIndexedDb } from "@minnowdb/core/storage/indexeddb";
import { MemoryBackend } from "@minnowdb/core/storage/memory";
import { mountMinnowDevtools } from "@minnowdb/devtools";
import { streamCsv } from "@minnowdb/export";
import { createKysely, createKyselyLiveQueries } from "@minnowdb/kysely";
import { useLiveQuery } from "@minnowdb/react";

export const items = table("items", { id: column.integer().unique(), at: column.datetime() });
export const itemSchema = schema([items]);

export const openDatabase = () => MinnowDatabase.open({ backend: new MemoryBackend() });
export const openConnection = () => openIndexedDb(indexedDB, "minnow-core:declarations");

export const readResult = async (db: MinnowDatabase) => {
  const result = await db.query("SELECT id, at FROM items");
  return { result, types: result.columns.map((entry) => entry.type), view: result.column("at") };
};
export const numbers = (view: ColumnView) =>
  view.kind === "timestamp" || view.kind === "int64" || view.kind === "decimal" ? view : null;

export const prepare = async (db: MinnowDatabase) => {
  const statement = await db.prepare("SELECT id FROM items WHERE id = $1");
  return { statement, parameters: statement.parameters };
};

export const inspect = async (db: MinnowDatabase) => ({
  catalog: await db.catalog(),
  description: await db.describeCatalog(),
  plan: await db.explain("SELECT id FROM items"),
  integrity: await db.checkIntegrity(),
  reindexed: await db.reindex(),
  compacted: await db.compact(),
  memory: await db.memoryStats(),
  storage: await db.storageStats(),
  migration: await db.migrate(itemSchema),
  snapshot: readSnapshotSummary(await db.exportSnapshot()),
});

export const itemRows = (db: MinnowDatabase) => typedTable(db, items);
export const liveItems = (db: MinnowDatabase) =>
  db.liveQuery<{ id: number }>("SELECT id FROM items", [], { key: "id" });
export const useItems = (store: ReturnType<typeof liveItems>) => useLiveQuery(store);

export const kysely = (driver: MinnowDatabase) => createKysely({ driver, schema: itemSchema });
export const kyselyLive = (driver: MinnowDatabase) =>
  createKyselyLiveQueries({ driver, db: kysely(driver) });

export const devtools = (db: MinnowDatabase) => mountMinnowDevtools(db);
export const csv = (db: MinnowDatabase) => streamCsv(db, "SELECT id FROM items");
