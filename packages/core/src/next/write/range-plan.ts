/** Publication-wide minimum: planning references only the snapshot's existing metadata. */
import { indexMaximumKeyBytes } from "./index-limits.js";
import type { IndexRangePlan, ResidentIndexRangePlan, KeyRange } from "../access/key-index.js";
import { MAX_BLOB_BYTES } from "../access/space.js";
import { MAX_LSN } from "../access/snapshot.js";
import type { RunRef } from "../format/manifest.js";
import { StreamingRangeCursor } from "./range-cursor.js";
import { runKeyBytes, overflowCapacityBytes } from "./overflow-keys.js";
import { rangeRunBytes } from "./range-input.js";
import type { RetainedDeltaInput } from "./range-input.js";
import { MAX_KEY_BYTES } from "./runs.js";
import type { ViewIndex } from "./view.js";

/**
 * Resident cost of one list of runs grouped into `continues: true` chains, mirroring
 * `StreamingRangeCursor` (which opens at most one active piece per continuation chain at a time).
 */
function addContinuationChains(
  runs: readonly RunRef[] | undefined,
  sign: number,
): { resident: number; keyBytes: number; io: boolean } {
  if (runs === undefined || runs.length === 0) return { resident: 0, keyBytes: 0, io: false };
  let resident = 0;
  let keyBytes = 0;
  let chainMaxRun = 0;
  let inChain = false;
  for (const run of runs) {
    const runBytes = rangeRunBytes(run, sign);
    keyBytes = Math.max(keyBytes, runKeyBytes(run));
    if (run.continues === true && inChain) {
      chainMaxRun = Math.max(chainMaxRun, runBytes);
    } else {
      if (inChain) resident += 512 + chainMaxRun;
      chainMaxRun = runBytes;
      inChain = true;
    }
  }
  if (inChain) resident += 512 + chainMaxRun;
  return { resident, keyBytes, io: true };
}

export interface PlannedRange {
  readonly sizes: { resident: number; minimum: number; keyBytes: number };
  /** Prepared resident recipe: source identity is stable through staging/publication. */
  readonly resident?: { input: RetainedDeltaInput | null };
}

export function planIndexRange(
  index: ViewIndex,
  range: KeyRange,
  direction: "asc" | "desc",
): IndexRangePlan {
  const table = index.table,
    id = index.def.id,
    sign = direction === "asc" ? 1 : -1;
  let resident = 1024,
    keyBytes = 2048,
    io = false;
  // Mirror `StreamingRangeCursor.#layers` directly so `minimumBytes` stays tight and monotonically
  // non-increasing across concurrent writes, flushes, staging, and `undoFreeze` on both read
  // snapshots and statement views:
  // 1. Own layer: the cursor opens `memtable.published` runs ONLY when `memtable.deltasDropped` is
  //    true (which cannot flip from false to true while this snapshot is pinned, because
  //    `releaseAll` waits behind `holdUntilOlderClose`). Otherwise it opens at most one
  //    `DeltaRangeInput` (512 B) regardless of how many pieces a background flush produces.
  // 2. Staged layer: both `#layers` and this plan skip `memtable.staged` whenever
  //    `visibleRowIdEnd(bound) <= memtable.firstRowId` (zero visible rows — always true for
  //    uncommitted memtables on read snapshots). When rows are visible (`bound > MAX_LSN` statement
  //    views), `StreamingRangeCursor` opens each continuation chain one piece at a time, so staging
  //    a live or frozen uncommitted memtable (`published === null && visibleRows(MAX_LSN) === 0`)
  //    into any number of continuation pieces costs at most one active run slot.
  for (const memtable of table.tableView.memtables) {
    const published = memtable.published;
    if (published !== null && memtable.deltasDropped) {
      const chain = addContinuationChains(published.runs.get(id), sign);
      resident += chain.resident;
      keyBytes = Math.max(keyBytes, chain.keyBytes);
      if (chain.io) io = true;
    } else {
      const delta = memtable.deltas.get(id);
      const mayGrowKey =
        memtable.state === "live" ||
        (memtable.state === "frozen" && !memtable.full && published === null);
      const width = Math.max(
        delta?.maxKeyBytes ?? 0,
        mayGrowKey ? indexMaximumKeyBytes(index.def, table.def) : 0,
      );
      keyBytes = Math.max(keyBytes, width);
      resident += 512 + (width > MAX_KEY_BYTES ? overflowCapacityBytes(width) : 0);
      io = true;
    }

    const visibleEnd = memtable.visibleRowIdEnd(table.snapshot.bound);
    if (visibleEnd > memtable.firstRowId) {
      if (memtable.staged !== null) {
        const chain = addContinuationChains(memtable.staged.runs.get(id), sign);
        resident += chain.resident;
        keyBytes = Math.max(keyBytes, chain.keyBytes);
        if (chain.io) io = true;
      } else if (published === null && memtable.visibleRows(MAX_LSN) === 0) {
        const delta = memtable.deltas.get(id);
        const mayGrow = memtable.state === "live" || !memtable.full;
        if (mayGrow || (delta?.entryCount ?? 0) > 0) {
          const width = Math.max(
            delta?.maxKeyBytes ?? 0,
            mayGrow ? indexMaximumKeyBytes(index.def, table.def) : 0,
          );
          const possible = width > MAX_KEY_BYTES ? overflowCapacityBytes(width) : 0;
          resident += 512 + 4096 + 512 + possible;
          keyBytes = Math.max(keyBytes, width);
          io = true;
        }
      }
    }
  }
  for (const run of table.tableView.runs.get(id) ?? []) {
    resident += 512 + rangeRunBytes(run, sign);
    keyBytes = Math.max(keyBytes, runKeyBytes(run));
    io = true;
  }
  resident += keyBytes * 2;
  const sizes = {
    resident,
    keyBytes,
    minimum: resident + (io ? MAX_BLOB_BYTES * 2 + 128 * 1024 : 0),
  };
  let opened = false;
  return {
    minimumBytes: sizes.minimum,
    open({ budget, signal, first }) {
      if (opened) throw new TypeError("Index range plan has already opened");
      opened = true;
      table.snapshot.check();
      signal.throwIfAborted();
      if (budget.held - budget.allocated < sizes.minimum)
        throw new RangeError("Index range grant is smaller than the planned minimum");
      return new StreamingRangeCursor(index, range, direction, {
        plan: { sizes },
        budget,
        signal,
        ...(first === undefined ? {} : { first }),
      });
    },
  };
}

/** An existing native delta is an input lease, still charged to its original owner.
 * Capture before any await: staging can replace a memtable's current delta map.
 * No buffers, I/O or new query credit are obtained until ordinary complete admission. */
export function prepareResidentIndexRange(
  index: ViewIndex,
  range: KeyRange,
  direction: "asc" | "desc",
): ResidentIndexRangePlan | null {
  const table = index.table,
    view = table.tableView;
  if (
    view.groups.count !== 0 ||
    view.memtables.length !== 1 ||
    (view.runs.get(index.def.id)?.length ?? 0) !== 0
  )
    return null;
  const memtable = view.memtables[0];
  if (memtable?.staged !== null || memtable.published !== null) return null;
  const delta = memtable.deltas.get(index.def.id);
  if (!delta) return null;
  const keyBytes = Math.max(2048, delta.maxKeyBytes, indexMaximumKeyBytes(index.def, table.def));
  if (keyBytes > 4096) return null;
  const resident = 1024 + 512 + 2 * keyBytes,
    holder = {
      input: { delta, release: delta.retain() } as RetainedDeltaInput | null,
    },
    plan: PlannedRange = { sizes: { resident, minimum: resident, keyBytes }, resident: holder };
  let opened = false,
    closed = false,
    cursor: StreamingRangeCursor | null = null,
    unwatch: () => void = () => undefined;
  const close = () => {
    if (closed) return;
    closed = true;
    cursor?.close();
    const input = holder.input;
    holder.input = null;
    input?.release();
    unwatch();
  };
  try {
    unwatch = table.snapshot.watchCursor({ close });
    return {
      minimumBytes: resident,
      close,
      open({ budget, signal, first }) {
        table.snapshot.checkRead();
        signal.throwIfAborted();
        if (closed) throw Error("Resident index range is closed");
        if (opened) throw Error("Index range plan has already opened");
        if (budget.held - budget.allocated < resident)
          throw RangeError("Index range grant is smaller than the planned minimum");
        opened = true;
        return (cursor = new StreamingRangeCursor(index, range, direction, {
          plan,
          budget,
          signal,
          ...(first === undefined ? {} : { first }),
        }));
      },
    };
  } catch (error) {
    close();
    throw error;
  }
}
