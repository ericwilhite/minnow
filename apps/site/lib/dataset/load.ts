/**
 * Getting the generated dataset into a database, with progress.
 *
 * The rows are generated on the main thread — 590,000 of them in about a third of a second — and
 * handed to a worker-hosted database in batches. Everything expensive after that (encoding,
 * compression, OPFS/IndexedDB writes) happens in the worker, so the page keeps painting while a
 * database is being built underneath it. That is also exactly how an application would do this,
 * which is the point of doing it this way rather than the convenient way.
 */
import {
  DurableFormatError,
  LogCorruptionError,
  ManifestCorruptionError,
  StoreConflictError,
  StoreCorruptionError,
  type CatalogDescription,
  type MigrationOptions,
  type Result,
  type WriteInput,
} from "@minnowdb/core/client";
import { column, schema, table, type AnySchema } from "@minnowdb/core/schema";
import { retailBatches, retailEstimatedRows, retailSchema, retailTables } from "./retail";

interface LoadProgress {
  phase: "schema" | "rows" | "ready";
  table: string;
  rows: number;
  estimatedRows: number;
}

/**
 * Stable 1.0 database name owned only by the disposable generated playground dataset.
 * Distinct from both historical 0.x playground names (`minnow-playground` and
 * `minnow-playground-v1`) so returning 0.x visitors never hit `LegacyDataError`.
 */
export const PLAYGROUND_DATABASE = "minnow-playground-1.0";

/**
 * Whether an open failure on the disposable playground database can be fixed automatically by
 * deleting `PLAYGROUND_DATABASE` and regenerating the sample dataset.
 *
 * Covers pre-1.0 beta formats (`DurableFormatError` with `writtenBy: "older"`), storage backend
 * switches (`StoreConflictError`), and corrupted browser storage. Never resets on a newer format
 * (`writtenBy: "newer"`), quota refusal, or unrelated errors.
 */
export function isRecoverablePlaygroundStoreError(error: unknown): boolean {
  if (error instanceof DurableFormatError) return error.writtenBy === "older";
  return (
    error instanceof StoreCorruptionError ||
    error instanceof LogCorruptionError ||
    error instanceof ManifestCorruptionError ||
    error instanceof StoreConflictError
  );
}

const DATASET_REVISION = 2;
const RECEIPT_TABLE = "__minnow_playground_dataset";
const receiptTable = table(RECEIPT_TABLE, {
  id: column.integer().unique(),
  revision: column.integer(),
  scale: column.number(),
  row_count: column.integer(),
});
const playgroundDefinition = schema([...retailTables, receiptTable]);
const emptyDefinition = schema([]);
const playgroundTables = [...retailSchema.map(({ name }) => name), RECEIPT_TABLE] as const;

interface DatasetClient {
  describeCatalog(): Promise<CatalogDescription>;
  migrate(definition: AnySchema, options?: MigrationOptions): Promise<unknown>;
  insert(tableName: string, input: WriteInput): Promise<unknown>;
  query(sql: string): Promise<Result>;
}

interface LoadedDataset {
  rows: number;
}

/** Returns the durable load receipt only after the exact requested dataset finished building. */
export async function isLoaded(
  client: DatasetClient,
  scale: number,
): Promise<LoadedDataset | undefined> {
  const catalog = await client.describeCatalog();
  const present = new Set(catalog.tables.map((entry) => entry.name));
  if (!playgroundTables.every((name) => present.has(name))) return undefined;

  const receipt = (
    await client.query(`SELECT revision, scale, row_count FROM ${RECEIPT_TABLE} WHERE id = 1`)
  ).rows()[0];
  if (
    receipt?.revision !== DATASET_REVISION ||
    receipt.scale !== scale ||
    typeof receipt.row_count !== "number" ||
    !Number.isSafeInteger(receipt.row_count) ||
    receipt.row_count < 0
  ) {
    return undefined;
  }
  return { rows: receipt.row_count };
}

export async function loadRetailDataset(
  client: DatasetClient,
  options: { scale: number; onProgress?: (progress: LoadProgress) => void },
): Promise<number> {
  const estimatedRows = retailEstimatedRows(options.scale);
  const report = (phase: LoadProgress["phase"], tableName: string, rows: number): void => {
    options.onProgress?.({ phase, table: tableName, rows, estimatedRows });
  };

  report("schema", "", 0);
  // A receipt is written only after every batch. If a tab closed halfway through a prior build,
  // clearing the managed schema here prevents a partial dataset from becoming the new baseline.
  await client.migrate(emptyDefinition, { allowDestructive: true, schemaOwnsDatabase: true });
  // The declaration in ./retail is the same value the typed console infers its row types from,
  // so the tables a query is written against are the tables that were created.
  await client.migrate(playgroundDefinition);

  let rows = 0;
  for (const batch of retailBatches({ scale: options.scale })) {
    await client.insert(batch.table, batch.rows);
    rows += batch.rows.length;
    report("rows", batch.table, rows);
    // One frame between batches so the progress bar paints smoothly while the worker writes.
    await new Promise((resolve) => {
      setTimeout(resolve, 0);
    });
  }

  // This is the commit marker for the whole build. Table existence is not sufficient because all
  // tables are created before the first row batch and a browser can close at any await above.
  await client.insert(RECEIPT_TABLE, [
    {
      id: 1,
      revision: DATASET_REVISION,
      scale: options.scale,
      row_count: rows,
    },
  ]);

  report("ready", "", rows);
  return rows;
}
