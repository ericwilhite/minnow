/**
 * A stored group's segment object holds what `SEGMENT_WRAPPER_BYTES` pays for, whatever ran before.
 *
 * Law: `SEGMENT_WRAPPER_BYTES` (write/view.ts), which an index build charges per group: what one
 * wrapper holds live, with its slot in the view's list.
 *
 * V8 sizes a class's in-object room from its first seven objects. A collection among them can drop
 * the shapes they had, and then leaves no room: past 16 fields, every later object became a hash
 * table of 856 bytes (found by the replay admission campaign, seed 770104, once an earlier case
 * had built a few). This file runs that order on purpose, so it must stay the first use of the
 * class in its module instance: one test, and no other import that makes segments.
 */
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { setFlagsFromString } from "node:v8";
// eslint-disable-next-line no-restricted-imports -- Test-only GC access.
import { runInNewContext } from "node:vm";
import { expect, it } from "vitest";
import { GroupDirectory } from "./groups.js";
import type { TableView } from "./state.js";
import { SEGMENT_WRAPPER_BYTES, TableSnapshotImpl, type SnapshotImpl } from "./view.js";

setFlagsFromString("--expose-gc");
const gc = runInNewContext("gc") as () => void;

const GROUPS = 8192;
const unmetered = { allocate: () => true, free: () => undefined };
const extent = { offset: 0, length: 4096 };

function snapshotOf(groups: GroupDirectory): TableSnapshotImpl {
  const snapshot = { checkRead: () => undefined } as unknown as SnapshotImpl;
  const def = { id: 1, schemaVersion: 1, columns: [] } as unknown as ConstructorParameters<
    typeof TableSnapshotImpl
  >[1];
  const view = { groups, memtables: [] } as unknown as TableView;
  return new TableSnapshotImpl(snapshot, def, view, unmetered);
}

/** Six segments that nothing keeps once this returns: the seventh fixes the class's room. */
function first(groups: GroupDirectory): void {
  for (let k = 0; k < 6; k++) expect(snapshotOf(groups).segmentAt(k)?.rowCount).toBe(10);
}

it("keeps a segment wrapper within its charge after a collection among the first few", async () => {
  const groups = GroupDirectory.build(
    Array.from({ length: GROUPS }, (_, k) => ({
      groupId: k + 1,
      firstRowId: k * 10,
      lastRowId: k * 10 + 9,
      rowCount: 10,
      liveRowCount: 10,
      root: { extent, offset: 0, length: 16, checksum: 1 },
      deletions: null,
    })),
    unmetered,
  );
  first(groups);
  for (let k = 0; k < 4; k++) {
    await new Promise<void>((resolve) => setImmediate(resolve));
    gc();
  }
  const table = snapshotOf(groups);
  const before = process.memoryUsage().heapUsed;
  const segments = table.segments;
  gc();
  const each = (process.memoryUsage().heapUsed - before) / GROUPS;
  expect(segments.length).toBe(GROUPS);
  expect(each, "live bytes a wrapper").toBeLessThanOrEqual(SEGMENT_WRAPPER_BYTES);
  // The measure saw the wrappers at all.
  expect(each).toBeGreaterThan(64);
});
