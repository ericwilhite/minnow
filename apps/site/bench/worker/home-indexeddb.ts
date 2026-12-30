import { generateEntityBatch } from "../benchmark";
import type { HomeLoadContext, PrepareRead } from "./home-reads";
import {
  buildReferenceQueryContext,
  type DatabaseRow,
  type ReferenceQueryDefinition,
} from "./reference-suite";
import {
  deleteDatabase,
  indexedDbRequest,
  indexedDbTransactionDone,
  withBenchmarkCleanup,
} from "./support";

async function load(db: IDBDatabase, context: HomeLoadContext) {
  const { record, entities } = context;
  let completed = 0;
  for (const entity of entities) {
    const total = entity.rows(record.scale);
    for (let start = 0; start < total; start += 10_000) {
      context.checkCancelled();
      const count = Math.min(10_000, total - start);
      const columns = generateEntityBatch(entity, start, count, total, record.scale);
      const transaction = db.transaction(entity.name, "readwrite");
      const store = transaction.objectStore(entity.name);
      for (let index = 0; index < count; index++) {
        const row: DatabaseRow = {};
        for (const { name } of entity.columns) row[name] = columns[name]?.[index] ?? null;
        store.add(row);
      }
      await indexedDbTransactionDone(transaction);
      completed += count;
      context.report(entity.name, completed);
    }
  }
}

// Run the hand-written JS baseline over fresh reads. Only the statement definition survives
// between calls. The oracle independently regenerates its input outside the timer.
async function execute(db: IDBDatabase, query: ReferenceQueryDefinition) {
  const tx = db.transaction(query.tables, "readonly");
  const [entries] = await Promise.all([
    Promise.all(
      query.tables.map(async (name) => {
        const rows = await indexedDbRequest(
          tx.objectStore(name).getAll() as IDBRequest<DatabaseRow[]>,
        );
        return [name, rows] as const;
      }),
    ),
    indexedDbTransactionDone(tx),
  ]);
  const result = query.baseline(buildReferenceQueryContext(new Map(entries)));
  return result.map((row) => {
    const tuple = query.project(row as Record<string, unknown>);
    return Object.fromEntries(query.columns.map((name, index) => [name, tuple[index]]));
  });
}

export async function withIndexedDbReads<T>(
  context: HomeLoadContext,
  run: (prepare: PrepareRead) => Promise<T>,
): Promise<T> {
  const name = `minnow-home-${context.record.id}`;
  await deleteDatabase(name);
  let db: IDBDatabase | undefined;
  return withBenchmarkCleanup(
    async () => {
      const request = indexedDB.open(name, 1);
      request.onupgradeneeded = () => {
        for (const entity of context.entities) {
          if (!entity.primaryKey) throw new Error("Missing IndexedDB key");
          request.result.createObjectStore(entity.name, { keyPath: entity.primaryKey });
        }
      };
      db = await indexedDbRequest(request);
      await load(db, context);
      db.close();
      const reader = await indexedDbRequest(indexedDB.open(name));
      db = reader;
      return run(async (query) => ({
        execute: () => execute(reader, query),
        close: () => undefined,
      }));
    },
    async () => {
      db?.close();
      await deleteDatabase(name);
    },
  );
}
