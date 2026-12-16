/** TRUNCATE execution: atomically removes every row and index entry of one table
 * through the write path's catalog truncate operation, respecting transaction rollback,
 * savepoints, foreign-key constraints, RESTART IDENTITY sequence resets, and AbortSignal. */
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
