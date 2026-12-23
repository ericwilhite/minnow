/** TRUNCATE execution: atomically removes every row and index entry of one table
 * through the write path's catalog truncate operation, respecting transaction rollback,
 * savepoints, foreign-key constraints, RESTART IDENTITY sequence resets, and AbortSignal. */
import type { MaybePromise } from "../access/key-index.js";
import type { Statement } from "../access/modify.js";
import type { ByteBudget } from "../access/space.js";
import type { ModifyRel } from "./modify-returning.js";
import type { QueryRuntime } from "./run.js";

export async function runTruncate(runtime: QueryRuntime, rel: ModifyRel): Promise<void> {
  runtime.signal.throwIfAborted();
  const statement = runtime.request.statement;
  if (statement === null) throw new TypeError("TRUNCATE requires an active statement");
  await statement.changeCatalog({
    kind: "truncateTable",
    tableId: rel.tableId,
    ...(rel.restartIdentity === true ? { restartIdentity: true } : {}),
  });
}

/**
 * Rows from which a DELETE of every row drops the table's storage: below it, visiting the rows is
 * as quick, and the catalog keeps its version (a new one has the next statements planned again).
 */
export const CLEAR_TABLE_ROWS = 8192;
/** The bound in use; tests lower it, to meet a small table's causes to visit its rows. */
export const clearTableTuning = { rows: CLEAR_TABLE_ROWS };

/** Counting a table's live rows reads its directory and marks, which the snapshot holds. */
const NOTHING: ByteBudget = { allocate: () => false, free: () => undefined };

async function clear(
  statement: Statement,
  tableId: number,
  signal: AbortSignal,
): Promise<number | null> {
  const rows = (await statement.view.table(tableId, { budget: NOTHING })).liveRowCount;
  if (rows < clearTableTuning.rows) return null;
  signal.throwIfAborted();
  await statement.changeCatalog({ kind: "truncateTable", tableId });
  return rows;
}

/**
 * A DELETE of every row as one storage swap (TRUNCATE's catalog operation: every reader keeps
 * the storage it sees, rollback restores it, the log replays it). It returns the rows removed,
 * or null where the rows must be visited: when something is owed each one (a trigger, a foreign
 * key naming the table, a full-text index, a change feed a live query opened), when the table is
 * small, and inside a transaction, whose later rows of a table it cleared could not be staged.
 */
export function clearTable(runtime: QueryRuntime, rel: ModifyRel): MaybePromise<number | null> {
  const { statement, returning } = runtime.request;
  if (rel.everyRow !== true || statement === null || returning !== "atCommit") return null;
  const { catalog } = statement;
  if (
    statement.changesWatched !== false ||
    catalog.triggers.some((trigger) => trigger.tableId === rel.tableId) ||
    catalog.fts.some((index) => index.tableId === rel.tableId) ||
    catalog.tables.some((table) =>
      table.foreignKeys.some((key) => key.parentTableId === rel.tableId),
    )
  )
    return null;
  return clear(statement, rel.tableId, runtime.signal);
}
