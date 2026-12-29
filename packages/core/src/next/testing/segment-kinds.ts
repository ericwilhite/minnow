import { countingBudget } from "../storage/space-test-support.js";
import type { StorageCore } from "./storage-core.js";

/** Where the rows of a table lie: stored in groups, in memory, or both; and rows deleted in groups. */
export function segmentKinds(
  core: StorageCore,
  table: string,
): Set<"group" | "memory" | "deleted"> {
  const kinds = new Set<"group" | "memory" | "deleted">(),
    { path } = core.harness,
    view = path.pin();
  try {
    const id = path.catalog.tableByName(table)?.id ?? -1;
    for (const segment of view.table(id, { budget: countingBudget(Infinity) }).segments) {
      if (segment.rowCount === 0) continue;
      kinds.add(segment.kind);
      if (segment.kind === "group" && segment.liveRowCount !== segment.rowCount)
        kinds.add("deleted");
    }
  } finally {
    view.release();
  }
  return kinds;
}
