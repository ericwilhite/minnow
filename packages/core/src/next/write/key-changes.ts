/** access/key-changes.ts over the forwards table. */
import {
  KeyChangeRuns,
  type KeyChangeOptions,
  type KeyChangePage,
  type KeyChangeRun,
  type KeyChanges,
} from "../access/key-changes.js";
import type { TableDef } from "../access/catalog.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Snapshot } from "../access/snapshot.js";
import { yieldTask, taskClock } from "../task.js";
import { need } from "./bytes.js";
import { forwardsAt, primaryIndex, refTable } from "./key-forwards.js";
import { SnapshotImpl } from "./view.js";

/** Ordinals looked at in one step, and in one page at most (a dropped table leaves many empty). */
const STEP_ORDINALS = 256;
const PAGE_ORDINALS = 4096;
const PAGE_BYTES = 1024 * 1024;

const viewOf = (snapshot: Snapshot): SnapshotImpl => {
  if (snapshot instanceof SnapshotImpl) return snapshot;
  throw new TypeError("Not a snapshot of this write path");
};

/** The columns of a table's primary key, in its order. */
export const primaryColumns = (table: TableDef): KeyChangeRun["columns"] =>
  need(primaryIndex(table)).columnIds.map((id) => {
    const { name, type } = need(table.columns.find((column) => column.id === id));
    return { name, type };
  });

export const keyChanges: KeyChanges = {
  last(snapshot): MaybePromise<number> {
    const forwards = forwardsAt(viewOf(snapshot));
    return forwards.any ? forwards.ledger().then(({ last }) => last) : 0;
  },

  async after(
    snapshot,
    ordinal,
    { maxBytes = PAGE_BYTES, signal }: KeyChangeOptions = {},
  ): Promise<KeyChangePage> {
    const forwards = forwardsAt(viewOf(snapshot));
    const { last, lost } = await forwards.ledger();
    if (ordinal < lost) return { through: last, more: false, gap: true, runs: [] };
    const runs = new KeyChangeRuns();
    const end = Math.min(last, ordinal + PAGE_ORDINALS);
    let through = Math.min(ordinal, last);
    let bytes = 0;
    while (through < end && bytes < maxBytes) {
      signal?.throwIfAborted();
      const count = Math.min(STEP_ORDINALS, end - through);
      const step = Array.from({ length: count }, (_, k) => through + 1 + k);
      through += count;
      for (const forward of await forwards.byOrdinal(step)) {
        const table = snapshot.catalog.table(refTable(forward.fromRef));
        if (table === undefined || primaryIndex(table) === undefined) continue;
        const { from, noticedTo, to: current } = forward;
        const to = noticedTo ?? current;
        runs.add(table, () => primaryColumns(table), { ordinal: forward.ordinal, from, to });
        bytes += from.length + to.length;
        if (bytes < maxBytes) continue;
        through = forward.ordinal;
        break;
      }
      if (taskClock.due()) await yieldTask();
    }
    return { through, more: through < last, gap: false, runs: runs.end() };
  },
};
