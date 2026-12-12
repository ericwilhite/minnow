/** TRUNCATE execution: atomically removes every row and index entry of one table
 * through the write path's catalog truncate operation, respecting transaction rollback,
 * savepoints, foreign-key constraints, and AbortSignal. */
import { UnsupportedPlanError } from "./errors.js";
import type { ModifyRel } from "./modify-returning.js";
import type { QueryRuntime } from "./run.js";

export async function runTruncate(runtime: QueryRuntime, rel: ModifyRel): Promise<void> {
  runtime.signal.throwIfAborted();
  const statement = runtime.request.statement;
  if (statement === null) throw new TypeError("TRUNCATE requires an active statement");
  await statement.changeCatalog({ kind: "truncateTable", tableId: rel.tableId });
  if (rel.restartIdentity === true) {
    const sequences = runtime.request.sequences;
    if (sequences === null) {
      throw new UnsupportedPlanError("TRUNCATE RESTART IDENTITY requires sequence access", {
        construct: "modify",
      });
    }
    for (const seq of statement.view.catalog.sequences) {
      if (seq.ownedBy?.tableId !== rel.tableId) continue;
      const lsn = await sequences.set(seq.id, seq.start, false);
      runtime.recordSequenceLsn(lsn);
    }
  }
}
