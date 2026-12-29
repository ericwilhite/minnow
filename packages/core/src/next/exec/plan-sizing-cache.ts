import type { Snapshot, TableSnapshot } from "../access/snapshot.js";
import { NO_ALLOCATION } from "../page/read-bounds.js";

export type SizingSpace = Snapshot["pages"];

/** Maximum cached sizing entries kept per compiled plan and storage space. */
export const MAX_PLAN_SIZING_ENTRIES = 4;

/** Tables with more segments than this skip plan-level sizing caching so stamp keys stay bounded. */
export const MAX_STAMP_SEGMENTS = 64;

export type SegmentStamp =
  | {
      readonly kind: "memory";
      readonly id: number;
      readonly epoch: number;
      readonly schema: number;
      readonly retained: boolean;
      readonly rowCount: number;
      readonly liveRowCount: number;
    }
  | {
      readonly kind: "group";
      readonly staged: boolean;
      readonly groupId: number;
      readonly rootExtentOffset: number;
      readonly rootOffset: number;
      readonly rootLength: number;
      readonly rootChecksum: number;
      readonly delExtentOffset: number;
      readonly delOffset: number;
      readonly delLength: number;
      readonly delChecksum: number;
      readonly rowCount: number;
      readonly liveRowCount: number;
    };

export interface TableStamp {
  readonly tableId: number;
  readonly tableDef: ReturnType<Snapshot["catalog"]["table"]>;
  readonly schemaVersion: number;
  readonly segments: readonly SegmentStamp[];
}

export interface PlanSizingEvent {
  readonly hit: boolean;
  readonly leastJoins: boolean;
  readonly hasFallback: boolean;
  readonly cacheEntries: number;
  readonly io: number;
  readonly progress: number;
  readonly documentsProgress: number;
  readonly expansionProgress: number;
  readonly jsonWidth: number;
  readonly requiredBytes: number;
  readonly hasMemorySegmentScan: boolean;
  readonly useProbeFirst: boolean;
  readonly compactJoinIds: readonly number[];
  readonly entryMinimums: readonly number[];
  readonly entryLoanSlots: readonly number[];
  readonly boundBytes: ReadonlyArray<readonly [number, number]>;
}

let sizingCacheEnabled = true;
let sizingObserver: ((event: PlanSizingEvent) => void) | null = null;

/** Toggle plan-level sizing and expansion-bound caches (used by differential tests). */
export function setPlanSizingCacheEnabled(enabled: boolean): void {
  sizingCacheEnabled = enabled;
}

export function isPlanSizingCacheEnabled(): boolean {
  return sizingCacheEnabled;
}

/** Observe each `sizeSources` resolution (hit or fresh) for differential testing. */
export function setPlanSizingObserver(observer: ((event: PlanSizingEvent) => void) | null): void {
  sizingObserver = observer;
}

export function hasPlanSizingObserver(): boolean {
  return sizingObserver !== null;
}

export function notifyPlanSizingObserver(event: PlanSizingEvent): void {
  sizingObserver?.(event);
}

/** Bounded FIFO insert per `SizingSpace` inside a plan-scoped `WeakMap`. */
export function putBoundedSizingEntry<T>(
  map: WeakMap<SizingSpace, T[]>,
  pages: SizingSpace,
  entry: T,
  limit = MAX_PLAN_SIZING_ENTRIES,
): number {
  let list = map.get(pages);
  if (list === undefined) {
    list = [entry];
    map.set(pages, list);
    return 1;
  }
  if (list.length >= limit) list.shift();
  list.push(entry);
  return list.length;
}

function segmentCountOf(table: TableSnapshot): number {
  return table.segmentCount ?? table.segments.length;
}

function segmentAtOf(table: TableSnapshot, index: number) {
  return table.segmentAt === undefined ? table.segments[index] : table.segmentAt(index);
}

/**
 * Captures a bounded immutable stamp for each distinct table ID in `tableIds` on `view`.
 * Returns `null` if any table loads asynchronously, has more than `MAX_STAMP_SEGMENTS` segments,
 * or holds a memory segment without an immutable `sizingIdentity()`.
 */
export function captureTableStamps(
  view: Pick<Snapshot, "table">,
  catalog: Snapshot["catalog"],
  tableIds: readonly number[],
): readonly TableStamp[] | null {
  const stamps: TableStamp[] = [];
  for (const tableId of tableIds) {
    const tableOrPromise = view.table(tableId, { budget: NO_ALLOCATION });
    if (tableOrPromise instanceof Promise) {
      void tableOrPromise.catch(() => undefined);
      return null;
    }
    const table = tableOrPromise;
    const visits = segmentCountOf(table);
    if (visits > MAX_STAMP_SEGMENTS) return null;
    const segments: SegmentStamp[] = [];
    for (let i = 0; i < visits; i++) {
      const seg = segmentAtOf(table, i);
      if (seg === undefined) return null;
      if (seg.kind === "memory") {
        const ident = seg.sizingIdentity?.() ?? null;
        if (ident === null) return null;
        segments.push({
          kind: "memory",
          id: ident.id,
          epoch: ident.epoch,
          schema: ident.schema,
          retained: ident.retained,
          rowCount: seg.rowCount,
          liveRowCount: seg.liveRowCount,
        });
      } else {
        const { group } = seg;
        const del = group.deletions;
        segments.push({
          kind: "group",
          staged: seg.staged,
          groupId: group.groupId,
          rootExtentOffset: group.root.extent.offset,
          rootOffset: group.root.offset,
          rootLength: group.root.length,
          rootChecksum: group.root.checksum,
          delExtentOffset: del === null ? -1 : del.extent.offset,
          delOffset: del === null ? -1 : del.offset,
          delLength: del === null ? 0 : del.length,
          delChecksum: del === null ? 0 : del.checksum,
          rowCount: seg.rowCount,
          liveRowCount: seg.liveRowCount,
        });
      }
    }
    stamps.push({
      tableId,
      tableDef: catalog.table(tableId),
      schemaVersion: table.schemaVersion,
      segments,
    });
  }
  return stamps;
}

/** Verifies every table stamp in `stamps` against `view` without allocating or mutating state. */
export function matchTableStamps(
  view: Pick<Snapshot, "table">,
  catalog: Snapshot["catalog"],
  stamps: readonly TableStamp[],
): boolean {
  for (const stamp of stamps) {
    if (catalog.table(stamp.tableId) !== stamp.tableDef) return false;
    const tableOrPromise = view.table(stamp.tableId, { budget: NO_ALLOCATION });
    if (tableOrPromise instanceof Promise) {
      void tableOrPromise.catch(() => undefined);
      return false;
    }
    const table = tableOrPromise;
    if (table.schemaVersion !== stamp.schemaVersion) return false;
    const visits = segmentCountOf(table);
    if (visits !== stamp.segments.length) return false;
    for (let i = 0; i < visits; i++) {
      const seg = segmentAtOf(table, i);
      const expected = stamp.segments[i];
      if (seg === undefined || expected === undefined) return false;
      if (seg.kind !== expected.kind) return false;
      if (seg.rowCount !== expected.rowCount || seg.liveRowCount !== expected.liveRowCount)
        return false;
      if (seg.kind === "memory") {
        if (expected.kind !== "memory") return false;
        const ident = seg.sizingIdentity?.() ?? null;
        if (ident === null) return false;
        if (
          ident.id !== expected.id ||
          ident.epoch !== expected.epoch ||
          ident.schema !== expected.schema ||
          ident.retained !== expected.retained
        )
          return false;
      } else {
        if (expected.kind !== "group") return false;
        if (seg.staged !== expected.staged) return false;
        const { group } = seg;
        if (
          group.groupId !== expected.groupId ||
          group.root.extent.offset !== expected.rootExtentOffset ||
          group.root.offset !== expected.rootOffset ||
          group.root.length !== expected.rootLength ||
          group.root.checksum !== expected.rootChecksum
        )
          return false;
        const del = group.deletions;
        if (del === null) {
          if (expected.delExtentOffset !== -1) return false;
        } else if (
          del.extent.offset !== expected.delExtentOffset ||
          del.offset !== expected.delOffset ||
          del.length !== expected.delLength ||
          del.checksum !== expected.delChecksum
        ) {
          return false;
        }
      }
    }
  }
  return true;
}
