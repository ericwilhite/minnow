import type { Database } from "@tursodatabase/database-wasm";
import { generateEntityBatch } from "../benchmark";
import {
  canonicalizeRow,
  createTableSql,
  normalizeRows,
  quoteIdentifier,
  rowsFromColumns,
} from "../engines/shared";
import { loadTurso } from "../engines/vendored";
import type { HomeLoadContext, PrepareRead } from "./home-reads";
import { withBenchmarkCleanup } from "./support";

async function load(db: Database, context: HomeLoadContext) {
  const { record, entities } = context;
  let completed = 0;
  for (const entity of entities) {
    await db.exec(createTableSql(entity));
    const total = entity.rows(record.scale);
    const tuple = `(${entity.columns.map(() => "?").join(",")})`;
    for (let start = 0; start < total; start += 10_000) {
      context.checkCancelled();
      const count = Math.min(10_000, total - start);
      const columns = generateEntityBatch(entity, start, count, total, record.scale);
      const rows = rowsFromColumns(entity, columns);
      await db.exec("BEGIN");
      for (let offset = 0; offset < count; offset += 500) {
        const batch = rows.slice(offset, offset + 500);
        const sql = `INSERT INTO ${quoteIdentifier(entity.name)} VALUES ${batch.map(() => tuple).join(",")}`;
        await db.run(
          sql,
          ...batch.flat().map((value) => (typeof value === "boolean" ? Number(value) : value)),
        );
      }
      await db.exec("COMMIT");
      completed += count;
      context.report(entity.name, completed);
    }
  }
}

export async function withTursoReads<T>(
  context: HomeLoadContext,
  run: (prepare: PrepareRead) => Promise<T>,
): Promise<T> {
  if (!self.crossOriginIsolated) throw new Error("Turso needs cross-origin isolation.");
  const root = await navigator.storage.getDirectory();
  const { connect } = await loadTurso();
  context.checkCancelled();
  const path = `minnow-home-${context.record.id}.db`;
  const remove = async () => {
    await Promise.all(
      [path, `${path}-wal`].map(async (name) => {
        try {
          await root.removeEntry(name);
        } catch (error) {
          if (!(error instanceof DOMException && error.name === "NotFoundError")) throw error;
        }
      }),
    );
  };
  await remove();
  return withBenchmarkCleanup(async () => {
    const db = await connect(path);
    await withBenchmarkCleanup(
      () => load(db, context),
      () => db.close(),
    );
    const reader = await connect(path);
    return withBenchmarkCleanup(
      () =>
        run(async ({ sql }) => {
          const statement = await reader.prepare(sql);
          return {
            execute: async () => normalizeRows(await statement.all()).map(canonicalizeRow),
            close: () => statement.close(),
          };
        }),
      () => reader.close(),
    );
  }, remove);
}
