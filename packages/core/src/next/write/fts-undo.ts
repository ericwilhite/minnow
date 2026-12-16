/** Accepted undo is the only source of native FTS mutation identity. */
import type { TransactionImpl } from "./transaction.js";
import type { BodyEffect } from "../format/log-frame.js";
export type FtsMutationEffect = Extract<BodyEffect, { kind: "ftsMutation" }>;
export function isFtsKeyedUndo(e: TransactionImpl["undo"][number]): boolean {
  return (
    e.kind === "memDelete" || e.kind === "groupDelete" || (e.kind === "rows" && e.ftsKeyed === true)
  );
}
/** Progress tokens let the streamed encoder/prepare paths slice the same exact traversal. */
export function* ftsMutationScan(tx: TransactionImpl): Generator<FtsMutationEffect | null> {
  const tables = tx.catalog.tables;
  const undo = tx.undo;
  if (tables.length === 0 || undo.length === 0) return;
  const touched = new Set<number>();
  for (let i = 0; i < undo.length; i++) {
    if ((i & 1023) === 0) yield null;
    const e = undo[i];
    if (e && isFtsKeyedUndo(e) && "tableId" in e) touched.add(e.tableId);
  }
  if (touched.size === 0) return;
  for (const table of tables) {
    if (touched.has(table.id)) {
      yield { kind: "ftsMutation", tableId: table.id, schemaVersion: table.schemaVersion };
    }
  }
}
