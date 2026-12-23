/**
 * Reads many index locators at once, in physical order, for a consumer that has no use for the
 * index's order (the rows of a modification, exec/plan.ts `physicalOrder`). One `TableScan` over
 * the picked positions decodes each page once and emits whole batches; the row-at-a-time fetch
 * (exec/index-access.ts) decodes and pushes one row per locator.
 *
 * Optional work: its memory comes from a grant of its own that never waits. Refused, at admission
 * or partway through, it stops at a batch boundary, and the caller reads the rest a row at a time
 * inside the plan's own admission.
 */
import type { ByteBudget, SpaceReader } from "../access/space.js";
import type { Segment, TableSnapshot } from "../access/snapshot.js";
import type { Grant } from "../memory/governor.js";
import type { directoryCacheFor } from "../page/directory-cache.js";
import { trackSizing } from "../page/read-bounds.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import type { Batch, FlatVector } from "../vector/vector.js";
import type { CompileContext } from "./kernels/compile.js";
import { selectedSegment } from "./late-fetch.js";
import { pushAndWait, taskClock, yieldTask, type Operator, type SourceItem } from "./pipeline.js";
import type { QueryRuntime } from "./run.js";
import { TableScan } from "./table-scan.js";

/** Locators worth a scan of their own; fewer are read one at a time. */
export const MIN_BATCH_LOCATORS = 16;
/** What one picked segment's view holds beside its positions. */
const SEGMENT_VIEW_BYTES = 256;
/** The grant grows by steps of this size, so a scan's many small buffers ask the governor little. */
const GROW_BYTES = 256 * 1024;

export interface LocatorBatch {
  readonly runtime: QueryRuntime;
  readonly table: TableSnapshot;
  readonly columns: readonly number[];
  readonly context: CompileContext;
  readonly pages: SpaceReader;
  readonly directories: ReturnType<typeof directoryCacheFor>;
  readonly targetBytes: number;
  /** Distinct locators of the table's segments, ascending. */
  readonly locators: Float64Array;
  /** Takes each batch's locators when the consumer wants them. */
  readonly output: FlatVector | null;
  readonly sink: Operator;
  readonly stopped: () => boolean;
  /** Throws once the snapshot is released. */
  readonly checkPin: () => void;
  /** The open scan, for the fetch's abort. */
  readonly opened: (scan: TableScan | null) => void;
}

/** Counts what the grant refused: an error is a refusal only if there was one. */
class OptionalBudget implements ByteBudget {
  denied = false;
  constructor(
    readonly grant: Grant,
    readonly most: number,
  ) {}
  allocate(bytes: number): boolean {
    const { grant } = this;
    if (grant.allocate(bytes)) return true;
    const missing = grant.allocated + bytes - grant.held;
    const room = this.most - grant.held;
    if (missing <= room && grant.tryGrow(Math.min(room, Math.max(missing, GROW_BYTES))))
      if (grant.allocate(bytes)) return true;
    this.denied = true;
    return false;
  }
  free(bytes: number): void {
    this.grant.free(bytes);
  }
}

/** Views of the segments `locators` name, each picking its rows. */
function pickedSegments(table: TableSnapshot, locators: Float64Array): Segment[] {
  const segments: Segment[] = [];
  const count = locators.length;
  for (let from = 0; from < count;) {
    const index = locatorSegment(locators[from] ?? -1);
    const source = table.segments[index];
    if (source === undefined) throw new RangeError("Index locator outside snapshot");
    let to = from + 1;
    while (to < count && locatorSegment(locators[to] ?? -1) === index) to++;
    const positions = new Uint16Array(to - from);
    for (let k = from; k < to; k++) positions[k - from] = locatorPosition(locators[k] ?? -1);
    if ((positions[positions.length - 1] ?? 0) >= source.rowCount)
      throw new RangeError("Index locator outside snapshot");
    segments.push(selectedSegment(source, segments.length, positions));
    from = to;
  }
  return segments;
}

/** Pushes the rows of the leading locators it had memory for, and returns how many those are. */
export async function fetchLocatorBatch(batch: LocatorBatch): Promise<number> {
  const { runtime, table, locators, output, sink } = batch;
  const count = locators.length;
  if (count < MIN_BATCH_LOCATORS) return 0;
  const { governor, signal } = runtime;
  // At most an eighth of the memory beside the reserve, so a tight cap keeps its admissions.
  const most = Math.floor((governor.capBytes - governor.reserveBytes) / 8);
  const least = Math.min(GROW_BYTES, most);
  const held =
    2 * count + Math.min(count, locatorSegment(locators[count - 1] ?? 0) + 1) * SEGMENT_VIEW_BYTES;
  if (held > least) return 0;
  const grant = governor.tryAdmit({
    label: `query#${String(runtime.request.queryId)}/index-batch`,
    minimumBytes: least,
    spillable: true,
  });
  if (grant === null) return 0;
  const budget = new OptionalBudget(grant, most);
  let scan: TableScan | null = null;
  let done = 0;
  // A fault the budget did not cause is thrown; one it may have caused is met again, if it is
  // real, by the caller's reads of the same rows.
  const denied = (): boolean => {
    return !signal.aborted && budget.denied;
  };
  try {
    if (!budget.allocate(held)) return 0;
    const open = (): TableScan =>
      new TableScan({
        table: {
          tableId: table.tableId,
          schemaVersion: table.schemaVersion,
          columns: table.columns,
          segments: pickedSegments(table, locators),
          liveRowCount: count,
        },
        columns: batch.columns,
        filter: null,
        emitLocator: false,
        pages: batch.pages,
        ...(batch.directories === undefined ? {} : { directories: batch.directories }),
        reads: runtime.request.reads,
        budget,
        context: batch.context,
        targetBytes: batch.targetBytes,
        boundedMemory: true,
        retire: (work) => {
          trackSizing(signal, work);
        },
      });
    try {
      scan = open();
    } catch (error) {
      if (denied()) return 0;
      throw error;
    }
    batch.opened(scan);
    while (done < count && !batch.stopped()) {
      signal.throwIfAborted();
      batch.checkPin();
      let item: SourceItem | null;
      try {
        item = await scan.next();
      } catch (error) {
        if (denied()) return done;
        throw error;
      }
      if (item === null) break;
      try {
        const got = item.batch.selection?.count ?? item.batch.length;
        if (got > count - done) throw new RangeError("Index read more rows than it named");
        if (got === 0) continue;
        let rows: Batch = item.batch;
        if (output !== null) {
          const data = output.data;
          if (data.layout !== "f64") throw new TypeError("Index locator output layout");
          const selected = rows.selection?.rows ?? null;
          for (let k = 0; k < got; k++)
            data.values[selected === null ? k : (selected[k] ?? 0)] = locators[done + k] ?? -1;
          output.length = rows.length;
          rows = { ...rows, columns: [...rows.columns, output] };
        }
        await pushAndWait(sink, rows);
        done += got;
      } finally {
        item.transfer?.release();
      }
      if (taskClock.due()) await yieldTask();
    }
    if (done < count && !batch.stopped()) throw new RangeError("Index omitted physical row");
    return done;
  } finally {
    batch.opened(null);
    scan?.abort();
    if (grant.allocated > 0) grant.free(grant.allocated);
    grant.close();
  }
}
