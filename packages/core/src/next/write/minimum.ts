import { LIST_PAGE_EXTENTS } from "../storage/extent-list.js";
import { WRITER_OWNERSHIP_STEP_BYTES } from "../storage/writer-inventory.js";
/** Bounds one publication from its actual schema, directories and pending inputs (governor rule 3). */
import { groupWriterMinimum } from "../page/writer.js";
import { nativeGroupOptions } from "./group-options.js";
import { FTS_PUBLICATION_MINIMUM_BYTES } from "./fts-minimum.js";
import type { MaybePromise } from "../access/key-index.js";
import type { RunRef } from "../format/manifest.js";
import { parseCharge } from "../format/manifest-codec.js";
import { taskClock, yieldTask } from "../exec/pipeline.js";
import { indexMaximumKeyBytes } from "./index-limits.js";
import type { Catalog } from "./catalog.js";
import { GroupDirectory } from "./groups.js";
import { mergeInputBytes, MERGE_FIXED_BYTES, MERGE_INPUT_BYTES } from "./merge.js";
import { runKeyBytes } from "./overflow-keys.js";
import { RUN_ENCODER_MINIMUM, RunReader } from "./runs.js";
import type { WriteState } from "./state.js";

export interface WriteStepMinimum {
  readonly metadata: number;
  readonly merge: number;
}

/** The caller retains `state` through completion. The shared worker clock spans every table. */
export function writeStepMinimum(
  state: WriteState,
  catalog: Catalog,
  raw: number,
  fanIn: number,
  merging: boolean,
  known: WeakMap<RunRef, RunReader>,
  /** The most resident run metadata a merge opens: past it, it streams its inputs. */
  mergeReaders: number,
  check: () => void,
): MaybePromise<WriteStepMinimum> {
  function* calculate(): Generator<void, WriteStepMinimum> {
    let largest = raw,
      runs = 0,
      directory = 0,
      runMetadata = 0,
      mergeBytes = MERGE_INPUT_BYTES,
      keyBytes = 2048,
      groupBytes = 0;
    for (const def of catalog.tables) {
      largest = Math.max(largest, 512 + def.columns.length * 512);
      if (taskClock.due()) yield;
    }
    for (const table of state.root.tables) {
      largest = Math.max(largest, table.groups.length, table.statistics?.length ?? 0);
      if (taskClock.due()) yield;
    }
    for (const view of state.tables.values()) {
      // A fold may add several groups; deletion updates may copy every directory chunk.
      directory = Math.max(
        directory,
        GroupDirectory.buildCharge(view.groups.count + view.memtables.length + 1),
      );
      for (let group = 0; group < view.groups.count; group++) {
        largest = Math.max(largest, view.groups.root(group).length);
        if (taskClock.due()) yield;
      }
      for (const memtable of view.memtables) {
        if (memtable.rowCount > 0 && memtable.published === null) {
          // Step `nativeGroupOptions` manually: it yields per column chunk, so `yield*` would
          // force a task turn per chunk even when `taskClock.due()` is false.
          const options = nativeGroupOptions(memtable);
          let next = options.next();
          while (!next.done) {
            if (taskClock.due()) yield;
            next = options.next();
          }
          groupBytes = Math.max(groupBytes, groupWriterMinimum(next.value));
        }
        if (taskClock.due()) yield;
      }
      const definition = catalog.table(view.tableId);
      largest = Math.max(largest, 512 + (definition?.columns.length ?? 0) * 512);
      for (const index of definition?.indexes ?? []) {
        if (definition !== undefined)
          keyBytes = Math.max(keyBytes, indexMaximumKeyBytes(index, definition));
        const refs = view.runs.get(index.id) ?? [];
        let missing = 0,
          largestRun = 0,
          pending = 0;
        for (const ref of refs) {
          if (!known.has(ref)) {
            const resident = RunReader.residentBound(ref);
            missing += resident;
            largestRun = Math.max(largestRun, resident);
          }
          mergeBytes = Math.max(mergeBytes, mergeInputBytes(ref));
          keyBytes = Math.max(keyBytes, runKeyBytes(ref));
          if (taskClock.due()) yield;
        }
        for (const memtable of view.memtables) {
          pending++; // A delta run, in addition to any already published staged runs.
          for (const ref of memtable.staged?.runs.get(index.id) ?? []) {
            pending++;
            if (!known.has(ref)) {
              const resident = RunReader.residentBound(ref);
              missing += resident;
              largestRun = Math.max(largestRun, resident);
            }
            mergeBytes = Math.max(mergeBytes, mergeInputBytes(ref));
            keyBytes = Math.max(keyBytes, runKeyBytes(ref));
            if (taskClock.due()) yield;
          }
          if (taskClock.due()) yield;
        }
        runs = Math.max(runs, refs.length + pending);
        // One lookup opens one run at a time; a merge opens its inputs together, up to its bound.
        runMetadata = Math.max(runMetadata, largestRun, Math.min(missing, mergeReaders));
        if (taskClock.due()) yield;
      }
      if (taskClock.due()) yield;
    }
    return {
      metadata: Math.max(
        catalog.fts.length > 0 ||
          state.root.fts.checkpoint !== null ||
          state.root.fts.staged !== null
          ? FTS_PUBLICATION_MINIMUM_BYTES
          : 0,
        WRITER_OWNERSHIP_STEP_BYTES +
          // Group buffers close before the keeper window; retain one phase peak.
          Math.max(256 * LIST_PAGE_EXTENTS, groupBytes) +
          RUN_ENCODER_MINIMUM +
          (keyBytes > 2048 ? 8 * keyBytes : 0) +
          4096 +
          directory +
          runMetadata +
          2 * parseCharge(largest) +
          5 * (raw + 512),
      ),
      merge: merging
        ? MERGE_FIXED_BYTES +
          Math.max(runs, fanIn) * mergeBytes +
          (keyBytes > 2048 ? 8 * keyBytes : 0)
        : 0,
    };
  }
  const work = calculate();
  const advance = (): MaybePromise<WriteStepMinimum> => {
    check();
    const step = work.next();
    if (step.done) return step.value;
    return yieldTask().then(advance);
  };
  return advance();
}
