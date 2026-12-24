/**
 * Row-group compaction and OPFS tail-extent relocation for long-lived databases.
 *
 * - **Dead-group drop (`liveRowCount === 0`):** dropped from `GroupDirectory` and all extents
 *   retired without rewriting any rows.
 * - **Sparse & tiny-group compaction (`compactGroupBatch`):** streams live rows from sparse or
 *   fragmented durable groups through `ChunkReader` (`once: true`) into dense `GroupWriter`
 *   groups (optionally gzip-compressed, R15.5). Each compacted live row receives a brand-new
 *   monotonic `rowId` from `nextRowId` (never reusing old `rowId`s so LSM `RunEncoder` pair
 *   cancellation stays exact), and valid indexes receive level-0 runs pairing
 *   `(key, oldRowId, tombstone)` with `(key, newRowId, put)`.
 * - **Row-id-preserving tail-extent relocation (`relocateTailGroup`):** decodes and re-encodes
 *   a high-offset durable group's pages into low free space while preserving exact `groupId`,
 *   `firstRowId..lastRowId`, row positions, and `deletions` bitmap — zero `rowId` changes, safe
 *   for FTS tables too.
 */
import type { IndexDef, TableDef } from "../access/catalog.js";
import type { Space, ByteBudget } from "../access/space.js";
import { ManifestCorruptionError } from "../format/bytes.js";
import { decodeDeletionBitmap } from "../format/deletion-bitmap.js";
import {
  readFtsJournal,
  walkFtsJournal,
  writeFtsJournal,
  type FtsCheckpointPage,
  type FtsJournalEntry,
  type FtsPreparedPage,
} from "../format/fts-journal.js";
import { readFtsNode, writeFtsNode } from "../format/fts-storage.js";
import type { BlobRef, ExtentRef, GroupRef, GroupRoot, RunRef } from "../format/manifest.js";
import { encodeGroupRoot } from "../format/manifest-codec.js";
import type { MetadataReader } from "../format/metadata-reader.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import { ChunkReader } from "../page/reader.js";
import { GroupWriter, MAX_GROUP_ROWS, type WriterColumn } from "../page/writer.js";
import { ReadDeniedError, type ExtentWriter } from "../storage/extents.js";
import { layoutOf, type PhysicalType } from "../types.js";
import { taskClock, yieldTask } from "../task.js";
import { allocateData, type FlatVector, type Vector, type VectorData } from "../vector/vector.js";
import { need } from "./bytes.js";
import { isNullAt } from "./columns.js";
import type { GroupDirectory } from "./groups.js";
import { KeyDelta } from "./key-hash.js";
import { missingVector } from "./missing-value.js";
import type { RunSummary } from "./runs.js";

/** Rows read and rewritten per bounded slice during compaction/relocation. */
const COMPACT_SLICE_ROWS = 512;
/** Flush in-flight compaction KeyDelta to a level-0 run once it grows past 1 MiB. */
const COMPACT_DELTA_FLUSH_BYTES = 1024 * 1024;
/** Maximum dead groups dropped in a single auto-compaction pass. */
export const MAX_DEAD_DROPS_PER_PASS = 256;
/** Default maximum byte size of one compacted output row group (2 MiB — full 65K rows on narrow tables, tight-cap and hole-friendly on wide tables). */
export const DEFAULT_MAX_GROUP_BYTES = 2 * 1024 * 1024;
/** Default maximum live bytes rewritten in a single explicit compaction publication pass (2 MiB). */
export const DEFAULT_MAX_FULL_BYTES_PER_PASS = 2 * 1024 * 1024;

export interface CompactionPolicy {
  readonly mode: "auto" | "manual" | "off";
  /** Minimum deleted fraction (`1 - liveRowCount / rowCount`) to rewrite a sparse group in auto mode. */
  readonly minDeadRatio: number;
  /** Minimum stored rows for a group to qualify for sparse-group compaction in auto mode. */
  readonly minSparseGroupRows: number;
  /** Minimum contiguous small groups before coalescing them in auto mode. */
  readonly minSmallGroupRun: number;
  /** Maximum stored rows for a group to be considered small in auto mode (clamped to memtableRows / 4). */
  readonly smallGroupMaxRows: number;
  /** Maximum live rows rewritten in a single background auto-compaction pass. */
  readonly maxAutoRowsPerPass: number;
  /** Maximum live rows rewritten in a single explicit compaction pass. */
  readonly maxFullRowsPerPass: number;
  /** Target rows per compacted output group. */
  readonly targetGroupRows: number;
  /** Maximum approximate stored bytes per compacted output group (bounded further by governorCap / 8). */
  readonly maxGroupBytes: number;
  /** Maximum approximate live bytes rewritten per explicit compaction pass (bounds peak file growth). */
  readonly maxFullBytesPerPass: number;
  /** Offer large varlen/uuid pages to gzip during compaction (ruling R15.5). */
  readonly gzip: boolean;
}

export const DEFAULT_COMPACTION_POLICY: CompactionPolicy = {
  mode: "auto",
  minDeadRatio: 0.5,
  minSparseGroupRows: 256,
  minSmallGroupRun: 8,
  smallGroupMaxRows: 1024,
  maxAutoRowsPerPass: 16_384,
  maxFullRowsPerPass: MAX_GROUP_ROWS,
  targetGroupRows: MAX_GROUP_ROWS,
  maxGroupBytes: DEFAULT_MAX_GROUP_BYTES,
  maxFullBytesPerPass: DEFAULT_MAX_FULL_BYTES_PER_PASS,
  gzip: typeof CompressionStream === "function",
};

export interface GroupCompactionPlan {
  /** Sorted ascending indices into `GroupDirectory` to drop or rewrite. */
  readonly indices: readonly number[];
  /** Total live rows across `indices` (0 when only dropping dead groups). */
  readonly liveRows: number;
}

/** Approximate stored byte footprint of a single durable group (`root` + `deletions` + column chunks). */
export function groupStoredBytes(group: GroupRef, root: GroupRoot): number {
  let bytes = group.root.length + (group.deletions?.length ?? 0);
  if (root.rowIds.kind === "column") bytes += root.rowIds.ref.length;
  for (const col of root.columns) {
    bytes += col.data.length + col.directory.length;
    if (col.distinctSketch !== null) bytes += col.distinctSketch.length;
    if (col.aggregateSummary !== null) bytes += col.aggregateSummary.length;
  }
  return bytes;
}

/** Largest single extent length owned by `group` and `root`. */
export function groupMaxExtentLength(group: GroupRef, root: GroupRoot): number {
  let maxLen = group.root.extent.length;
  if (group.deletions !== null) maxLen = Math.max(maxLen, group.deletions.extent.length);
  if (root.rowIds.kind === "column") maxLen = Math.max(maxLen, root.rowIds.ref.extent.length);
  for (const col of root.columns) {
    maxLen = Math.max(maxLen, col.data.extent.length, col.directory.extent.length);
    if (col.distinctSketch !== null) maxLen = Math.max(maxLen, col.distinctSketch.extent.length);
    if (col.aggregateSummary !== null)
      maxLen = Math.max(maxLen, col.aggregateSummary.extent.length);
  }
  return maxLen;
}

/**
 * Selects groups to compact or drop in one pass, or returns `null` when no work meets the policy.
 *
 * - Dead groups (`liveRowCount === 0`) are always eligible.
 * - In `auto` mode (`full === false`), triggers on sparse groups (`rowCount >= minSparseGroupRows`
 *   and dead ratio `>= minDeadRatio`) or runs of `>= minSmallGroupRun` small groups.
 * - In `full` mode (`full === true`, explicit `db.compact()`), selects any group with tombstones
 *   (bounded by `maxRows` and `maxPassBytes` so peak disk overhead stays small) or multiple
 *   under-full groups that fit together within BOTH `targetGroupRows` and `maxGroupBytes`. Never
 *   selects a single 0-tombstone group on its own, guaranteeing termination.
 */
export function planGroupCompaction(
  groups: GroupDirectory,
  policy: CompactionPolicy,
  full: boolean,
  memtableRows: number,
  excludedGroupIds?: ReadonlySet<number>,
  bounds?: {
    readonly groupBytes?: ReadonlyMap<number, number>;
    readonly maxGroupBytes?: number;
    readonly maxPassBytes?: number;
  },
): GroupCompactionPlan | null {
  const count = groups.count;
  if (count === 0) return null;

  const isExcluded = (at: number): boolean => excludedGroupIds?.has(groups.groupId(at)) === true;
  const maxGroupBytes = bounds?.maxGroupBytes ?? policy.maxGroupBytes;
  const maxPassBytes = bounds?.maxPassBytes ?? (full ? policy.maxFullBytesPerPass : maxGroupBytes);
  const liveBytesAt = (at: number): number => {
    const raw = bounds?.groupBytes?.get(at);
    if (raw === undefined) return 0;
    const total = groups.rowCount(at);
    if (total <= 0) return 0;
    return Math.ceil((raw * groups.liveRows(at)) / total);
  };

  // 1. Always collect dead groups first (zero live rows to rewrite).
  const deadIndices: number[] = [];
  for (let at = 0; at < count && deadIndices.length < MAX_DEAD_DROPS_PER_PASS; at++) {
    if (groups.liveRows(at) === 0 && !isExcluded(at)) deadIndices.push(at);
  }

  const maxRows = full ? policy.maxFullRowsPerPass : policy.maxAutoRowsPerPass;
  const targetRows = Math.min(MAX_GROUP_ROWS, Math.max(1, policy.targetGroupRows));

  if (full) {
    // Include dead groups plus groups with tombstones, bounded by BOTH maxRows and maxPassBytes.
    const selected: number[] = [...deadIndices];
    const picked = new Set<number>(selected);
    let liveRows = 0;
    let liveBytes = 0;
    let hasTombstone = false;
    for (let at = 0; at < count; at++) {
      if (picked.has(at) || isExcluded(at)) continue;
      const live = groups.liveRows(at);
      const total = groups.rowCount(at);
      if (live < total) {
        const estBytes = liveBytesAt(at);
        if (
          selected.length > deadIndices.length &&
          (liveRows + live > maxRows || (estBytes > 0 && liveBytes + estBytes > maxPassBytes))
        )
          break;
        selected.push(at);
        picked.add(at);
        liveRows += live;
        liveBytes += estBytes;
        hasTombstone = true;
      }
    }
    if (hasTombstone) {
      // Opportunistically coalesce under-full groups that fit in remaining row AND byte capacity.
      if (liveRows > 0 && liveRows < targetRows && liveBytes < maxGroupBytes) {
        for (let at = 0; at < count; at++) {
          if (picked.has(at) || isExcluded(at)) continue;
          const live = groups.liveRows(at);
          if (live === 0 || live >= targetRows) continue;
          const estBytes = liveBytesAt(at);
          if (
            liveRows + live <= Math.min(maxRows, targetRows) &&
            liveBytes + estBytes <= Math.min(maxPassBytes, maxGroupBytes)
          ) {
            selected.push(at);
            picked.add(at);
            liveRows += live;
            liveBytes += estBytes;
          }
        }
      }
      selected.sort((a, b) => a - b);
      return { indices: selected, liveRows };
    }
    // No tombstones left: coalesce multiple under-full groups that fit comfortably into ONE group
    // within BOTH targetRows and 90% of maxGroupBytes (prevents splitting back into 2 groups).
    const coalesceByteLimit = Math.floor(Math.min(maxPassBytes, maxGroupBytes) * 0.9);
    const underFull: number[] = [];
    let underLive = 0;
    let underBytes = 0;
    for (let at = 0; at < count; at++) {
      if (picked.has(at) || isExcluded(at)) continue;
      const live = groups.liveRows(at);
      const estBytes = liveBytesAt(at);
      if (live === 0 || live >= targetRows || estBytes >= coalesceByteLimit) continue;
      if (
        underFull.length > 0 &&
        (underLive + live > Math.min(maxRows, targetRows) ||
          underBytes + estBytes > coalesceByteLimit)
      )
        break;
      underFull.push(at);
      underLive += live;
      underBytes += estBytes;
    }
    if (underFull.length >= 2) {
      const merged = [...deadIndices, ...underFull].sort((a, b) => a - b);
      return { indices: merged, liveRows: underLive };
    }
    if (deadIndices.length > 0) return { indices: deadIndices, liveRows: 0 };
    return null;
  }

  // Auto mode: sparse groups or contiguous run of small groups.
  const sparse: number[] = [];
  let sparseLive = 0;
  let sparseBytes = 0;
  for (let at = 0; at < count; at++) {
    if (isExcluded(at)) continue;
    const live = groups.liveRows(at);
    const total = groups.rowCount(at);
    if (live === 0) continue;
    if (total >= policy.minSparseGroupRows && live <= total * (1 - policy.minDeadRatio)) {
      const estBytes = liveBytesAt(at);
      if (
        sparse.length > 0 &&
        (sparseLive + live > maxRows || (estBytes > 0 && sparseBytes + estBytes > maxPassBytes))
      )
        break;
      sparse.push(at);
      sparseLive += live;
      sparseBytes += estBytes;
    }
  }
  if (sparse.length > 0) {
    const picked = new Set<number>([...deadIndices, ...sparse]);
    const merged = [...picked].sort((a, b) => a - b);
    return { indices: merged, liveRows: sparseLive };
  }

  // Check for a run of >= minSmallGroupRun small groups (< 25% of a memtable, capped at smallGroupMaxRows).
  const smallCap = Math.min(policy.smallGroupMaxRows, Math.floor(memtableRows / 4));
  if (smallCap > 1 && policy.minSmallGroupRun >= 2) {
    let run: number[] = [];
    let runLive = 0;
    let runBytes = 0;
    for (let at = 0; at < count; at++) {
      if (isExcluded(at)) {
        if (run.length >= policy.minSmallGroupRun) break;
        run = [];
        runLive = 0;
        runBytes = 0;
        continue;
      }
      const total = groups.rowCount(at);
      const live = groups.liveRows(at);
      const estBytes = liveBytesAt(at);
      if (
        live > 0 &&
        total < smallCap &&
        estBytes < Math.floor(maxGroupBytes / 2) &&
        runLive + live <= Math.min(maxRows, targetRows) &&
        runBytes + estBytes <= Math.min(maxPassBytes, maxGroupBytes)
      ) {
        run.push(at);
        runLive += live;
        runBytes += estBytes;
      } else {
        if (run.length >= policy.minSmallGroupRun) break;
        run = [];
        runLive = 0;
        runBytes = 0;
      }
    }
    if (run.length >= policy.minSmallGroupRun) {
      const picked = new Set<number>([...deadIndices, ...run]);
      const merged = [...picked].sort((a, b) => a - b);
      return { indices: merged, liveRows: runLive };
    }
  }

  if (deadIndices.length > 0) return { indices: deadIndices, liveRows: 0 };
  return null;
}

/** Maximum byte end (`offset + length`) across every extent owned by `group` and `root`. */
export function groupMaxExtentEnd(group: GroupRef, root: GroupRoot): number {
  let maxEnd = group.root.extent.offset + group.root.extent.length;
  if (group.deletions !== null)
    maxEnd = Math.max(maxEnd, group.deletions.extent.offset + group.deletions.extent.length);
  if (root.rowIds.kind === "column")
    maxEnd = Math.max(maxEnd, root.rowIds.ref.extent.offset + root.rowIds.ref.extent.length);
  for (const column of root.columns) {
    maxEnd = Math.max(
      maxEnd,
      column.data.extent.offset + column.data.extent.length,
      column.directory.extent.offset + column.directory.extent.length,
    );
    if (column.distinctSketch !== null)
      maxEnd = Math.max(
        maxEnd,
        column.distinctSketch.extent.offset + column.distinctSketch.extent.length,
      );
    if (column.aggregateSummary !== null)
      maxEnd = Math.max(
        maxEnd,
        column.aggregateSummary.extent.offset + column.aggregateSummary.extent.length,
      );
  }
  return maxEnd;
}

export type EncodeCompactionDelta = (
  delta: KeyDelta,
  check: () => void,
  workspace: ByteBudget,
  writer: ExtentWriter,
  outputs: RunSummary[],
) => Promise<RunRef[]>;

export interface CompactBatchResult {
  readonly newGroups: readonly GroupRef[];
  readonly newRoots: ReadonlyMap<number, GroupRoot>;
  /** Fresh level-0 runs per index, in oldest-first order (caller reverses via newestFirst). */
  readonly runsByIndex: ReadonlyMap<number, readonly RunRef[]>;
  /** True when `requireGroupReduction` aborted early because output groups could not shrink count. */
  readonly abortedNoReduction: boolean;
  readonly nextGroupId: number;
  readonly nextRowId: number;
  readonly liveRowsWritten: number;
}

/**
 * Streams live rows from `selectedGroups`, writes dense compacted `GroupRef`s with fresh
 * monotonic `rowId`s starting at `startRowId`, and emits level-0 index runs pairing each moved
 * row's `(key, oldRowId, tombstone)` with `(key, newRowId, put)`.
 */
export async function compactGroupBatch(input: {
  readonly space: Space;
  readonly metadata: MetadataReader;
  readonly writer: ExtentWriter;
  readonly budget: ByteBudget;
  readonly def: TableDef;
  readonly selectedGroups: readonly GroupRef[];
  readonly startGroupId: number;
  readonly startRowId: number;
  readonly estimatedTotalLiveRows: number;
  readonly targetGroupRows: number;
  readonly maxGroupBytes: number;
  readonly requireGroupReduction?: boolean;
  readonly gzip: boolean;
  readonly encodeDelta: EncodeCompactionDelta;
  readonly outputs: RunSummary[];
  readonly check: () => void;
  readonly signal?: AbortSignal;
}): Promise<CompactBatchResult> {
  const {
    space,
    metadata,
    writer,
    budget,
    def,
    selectedGroups,
    targetGroupRows,
    maxGroupBytes,
    requireGroupReduction = false,
    gzip,
    encodeDelta,
    outputs,
    check,
    signal,
  } = input;

  const newGroups: GroupRef[] = [];
  const newRoots = new Map<number, GroupRoot>();
  const runsByIndex = new Map<number, RunRef[]>();
  let nextGroupId = input.startGroupId;
  let nextRowId = input.startRowId;
  let liveRowsWritten = 0;

  const activeIndexes: IndexDef[] = def.indexes.filter((idx) => idx.invalid !== true);
  const colIndexById = new Map<number, number>();
  for (let i = 0; i < def.columns.length; i++) colIndexById.set(need(def.columns[i]).id, i);
  const maxGroupRows = Math.min(MAX_GROUP_ROWS, Math.max(1, targetGroupRows));
  const groupByteCap = Math.max(256 * 1024, maxGroupBytes);

  // Pre-compute bounded varlen size hints from selected groups' stored ColumnChunk lengths
  // so GroupWriter.preflightAllocation sizes buffers accurately instead of assuming 64 KiB/row.
  const colByteHints = new Map<number, number>();
  let totalStoredBytes = 0;
  for (const group of selectedGroups) {
    if (group.liveRowCount <= 0) continue;
    const heldHint = await metadata.groupRoot(group.root, budget);
    try {
      for (const chunk of heldHint.value.columns) {
        const share =
          group.rowCount > 0
            ? Math.ceil((chunk.data.length * group.liveRowCount) / group.rowCount)
            : 0;
        colByteHints.set(chunk.columnId, (colByteHints.get(chunk.columnId) ?? 0) + share);
        totalStoredBytes += share;
      }
    } finally {
      heldHint.release();
    }
  }
  const avgBytesPerRow =
    input.estimatedTotalLiveRows > 0
      ? Math.max(1, Math.ceil(totalStoredBytes / input.estimatedTotalLiveRows))
      : 1;
  const makeWriterColumns = (rowsCap: number): WriterColumn[] =>
    def.columns.map((col) =>
      writerColumnWithHint(
        col.id,
        col.type,
        Math.min(colByteHints.get(col.id) ?? 0, groupByteCap),
        rowsCap,
      ),
    );

  const deltas = new Map<number, KeyDelta>();
  const keyBatch: KeyBatch | null = activeIndexes.length > 0 ? new KeyBatch(budget) : null;
  const active: { writer: GroupWriter | null; firstRowId: number; rows: number; bytes: number } = {
    writer: null,
    firstRowId: nextRowId,
    rows: 0,
    bytes: 0,
  };

  const ensureDelta = (indexId: number): KeyDelta => {
    let delta = deltas.get(indexId);
    if (delta === undefined) {
      delta = new KeyDelta(budget);
      deltas.set(indexId, delta);
    }
    return delta;
  };

  const flushDelta = async (indexId: number): Promise<void> => {
    const delta = deltas.get(indexId);
    if (delta === undefined || delta.entryCount === 0) return;
    const runs = await encodeDelta(delta, check, budget, writer, outputs);
    if (runs.length > 0) {
      let list = runsByIndex.get(indexId);
      if (list === undefined) {
        list = [];
        runsByIndex.set(indexId, list);
      }
      for (const run of runs) list.push(run);
    }
    delta.releaseCharge();
    deltas.delete(indexId);
  };

  const finishActiveGroup = async (): Promise<void> => {
    if (active.writer === null || active.rows === 0) return;
    const gw = active.writer;
    active.writer = null;
    const written = await gw.finish();
    const groupRoot: GroupRoot = {
      rowCount: written.rowCount,
      ...(active.bytes > 0 ? { decodedBytes: active.bytes } : {}),
      rowIds: { kind: "dense" },
      columns: written.columns,
    };
    const rootBlob = need((await writer.write([encodeGroupRoot(groupRoot)])).blobs[0]);
    const groupId = nextGroupId++;
    const ref: GroupRef = {
      groupId,
      firstRowId: active.firstRowId,
      lastRowId: active.firstRowId + written.rowCount - 1,
      rowCount: written.rowCount,
      liveRowCount: written.rowCount,
      root: rootBlob,
      deletions: null,
    };
    newGroups.push(ref);
    newRoots.set(groupId, groupRoot);
    active.rows = 0;
    active.bytes = 0;
  };

  const openGroupWriter = (remainingEstimate: number): GroupWriter => {
    active.firstRowId = nextRowId;
    active.rows = 0;
    active.bytes = 0;
    const byteBoundedRows = Math.max(1, Math.ceil(groupByteCap / avgBytesPerRow));
    const est = Math.max(1, Math.min(maxGroupRows, remainingEstimate, byteBoundedRows));
    active.writer = new GroupWriter({
      columns: makeWriterColumns(est),
      writer,
      maxRows: Math.min(maxGroupRows, Math.max(est, Math.min(maxGroupRows, remainingEstimate))),
      estimatedRows: est,
      gzip,
      charge: budget,
      ...(signal === undefined ? {} : { signal }),
    });
    return active.writer;
  };

  try {
    let remainingEstimate = input.estimatedTotalLiveRows;
    let abortedNoReduction = false;
    for (const group of selectedGroups) {
      check();
      signal?.throwIfAborted();
      if (group.liveRowCount <= 0) continue;

      const heldRoot = await metadata.groupRoot(group.root, budget);
      const groupRoot = heldRoot.value;
      try {
        if (groupRoot.rowIds.kind !== "dense")
          throw new RangeError("Cannot compact a non-dense row-id group");

        let deletionWords: Uint32Array | null = null;
        if (group.deletions !== null) {
          const lease = await space.read([group.deletions], {
            budget,
            once: true,
            ...(signal === undefined ? {} : { signal }),
          });
          try {
            deletionWords = decodeDeletionBitmap(need(lease.bytes[0]), group.rowCount).slice();
          } finally {
            lease.release();
          }
        }

        const readers: Array<{
          readonly colIdx: number;
          readonly column: (typeof def.columns)[number];
          readonly stored: NonNullable<(typeof groupRoot.columns)[number]>;
          readonly reader: ChunkReader;
        }> = [];
        try {
          for (let colIdx = 0; colIdx < def.columns.length; colIdx++) {
            const column = need(def.columns[colIdx]);
            const stored = groupRoot.columns.find((chunk) => chunk.columnId === column.id);
            if (stored === undefined) continue;
            requireStoredKind(column, stored);
            const opened = ChunkReader.open(space, stored, {
              budget,
              once: true,
              ...(signal === undefined ? {} : { signal }),
            });
            const reader = opened instanceof Promise ? await opened : opened;
            readers.push({ colIdx, column, stored, reader });
          }

          for (let from = 0; from < group.rowCount; from += COMPACT_SLICE_ROWS) {
            check();
            signal?.throwIfAborted();
            if (taskClock.due()) {
              await yieldTask();
              check();
              signal?.throwIfAborted();
            }
            const end = Math.min(group.rowCount, from + COMPACT_SLICE_ROWS);
            let liveCount = 0;
            for (let p = from; p < end; p++) {
              if (
                deletionWords !== null &&
                (((deletionWords[p >>> 5] ?? 0) >>> (p & 31)) & 1) !== 0
              )
                continue;
              liveCount++;
            }
            if (liveCount === 0) continue;

            const positions = new Int32Array(liveCount);
            const oldRowIds = new Array<number>(liveCount);
            let k = 0;
            for (let p = from; p < end; p++) {
              if (
                deletionWords !== null &&
                (((deletionWords[p >>> 5] ?? 0) >>> (p & 31)) & 1) !== 0
              )
                continue;
              positions[k] = p;
              oldRowIds[k] = group.firstRowId + p;
              k++;
            }

            const vectors: Vector[] = def.columns.map((col) => missingVector(col, liveCount));
            for (const entry of readers) {
              vectors[entry.colIdx] = await gatherGroupColumn(
                entry.reader,
                entry.column.type,
                entry.stored.statistics.nullCount,
                positions,
              );
            }

            // Append live slice into byte- and row-bounded GroupWriter(s), assigning sequential newRowIds.
            const sliceBytes = measureSliceBytes(vectors, liveCount);
            const perRowBytes = Math.max(1, Math.ceil(sliceBytes / liveCount));
            const newRowIds = new Array<number>(liveCount);
            let offset = 0;
            while (offset < liveCount) {
              const remainingSlice = liveCount - offset;
              if (active.writer !== null && active.rows > 0) {
                const roomBytes = groupByteCap - active.bytes;
                if (roomBytes < perRowBytes) {
                  await finishActiveGroup();
                  if (requireGroupReduction && newGroups.length >= selectedGroups.length) {
                    abortedNoReduction = true;
                    break;
                  }
                  continue;
                }
              }
              if (requireGroupReduction && newGroups.length >= selectedGroups.length) {
                abortedNoReduction = true;
                break;
              }
              const gw = active.writer ?? openGroupWriter(remainingEstimate);
              const budgetRows =
                active.rows === 0
                  ? Math.max(1, Math.floor(groupByteCap / perRowBytes))
                  : Math.floor((groupByteCap - active.bytes) / perRowBytes);
              const want = Math.min(remainingSlice, Math.max(1, budgetRows));
              const take = await gw.append(vectors, want, offset);
              if (take === 0) {
                await finishActiveGroup();
                if (requireGroupReduction && newGroups.length >= selectedGroups.length) {
                  abortedNoReduction = true;
                  break;
                }
                continue;
              }
              for (let j = 0; j < take; j++) {
                newRowIds[offset + j] = nextRowId++;
              }
              active.rows += take;
              active.bytes += take * perRowBytes;
              liveRowsWritten += take;
              remainingEstimate = Math.max(0, remainingEstimate - take);
              offset += take;
              if (active.rows >= maxGroupRows || active.bytes >= groupByteCap) {
                await finishActiveGroup();
                if (requireGroupReduction && newGroups.length >= selectedGroups.length) {
                  abortedNoReduction = true;
                  break;
                }
              }
            }
            if (abortedNoReduction) break;

            // Record index key deltas: tombstone(oldRowId) + put(newRowId).
            if (activeIndexes.length > 0 && keyBatch !== null) {
              for (const index of activeIndexes) {
                const keyCols: KeyColumn[] = index.columnIds.map((colId) => ({
                  vector: need(vectors[need(colIndexById.get(colId))]),
                  direction: "asc",
                  nulls: "first",
                }));
                const hasNull = (row: number): boolean => {
                  for (const col of keyCols) if (isNullAt(col.vector, row)) return true;
                  return false;
                };
                const delta = ensureDelta(index.id);
                try {
                  for (let cursor = 0; cursor < liveCount;) {
                    const encoded = encodeKeyBatch(
                      "equality",
                      keyCols,
                      { length: liveCount, selection: null },
                      keyBatch,
                      cursor,
                    );
                    if (!encoded.done && encoded.reason === "denied" && encoded.encoded === 0)
                      throw new ReadDeniedError(encoded.requiredBytes);
                    const count = encoded.encoded;
                    if (count === 0) throw new Error("Compaction key encoding made no progress");
                    const keyBytes = keyBatch.writer.bytes;
                    for (let j = 0; j < count; j++) {
                      const row = cursor + j;
                      if (hasNull(row)) continue;
                      const start = keyBatch.offsets[j] ?? 0;
                      const endOff = keyBatch.offsets[j + 1] ?? 0;
                      delta.add(keyBytes, start, endOff, need(oldRowIds[row]), 1, true);
                      delta.add(keyBytes, start, endOff, need(newRowIds[row]), 1, false);
                    }
                    cursor += count;
                  }
                } finally {
                  keyBatch.writer.reset();
                }
                if (delta.bytes >= COMPACT_DELTA_FLUSH_BYTES) await flushDelta(index.id);
              }
            }
          }
        } finally {
          for (const entry of readers) entry.reader.close();
        }
      } finally {
        heldRoot.release();
      }
      if (abortedNoReduction) break;
    }

    if (!abortedNoReduction) {
      await finishActiveGroup();
      if (requireGroupReduction && newGroups.length >= selectedGroups.length) {
        abortedNoReduction = true;
      }
    }
    if (!abortedNoReduction) {
      for (const index of activeIndexes) await flushDelta(index.id);
    }

    return {
      newGroups,
      newRoots,
      runsByIndex,
      abortedNoReduction,
      nextGroupId,
      nextRowId,
      liveRowsWritten,
    };
  } finally {
    if (active.writer !== null) await active.writer.abort().catch(() => undefined);
    for (const delta of deltas.values()) delta.releaseCharge();
    deltas.clear();
    keyBatch?.close();
  }
}

/**
 * Relocates a high-offset durable group into fresh low-offset extents via `writer` while
 * preserving its exact `groupId`, `firstRowId..lastRowId`, row positions, and `deletions` bitmap.
 * Never changes any `rowId`, so index runs and FTS postings stay 100% untouched.
 */
export async function relocateTailGroup(input: {
  readonly space: Space;
  readonly metadata: MetadataReader;
  readonly writer: ExtentWriter;
  readonly budget: ByteBudget;
  readonly def: TableDef;
  readonly group: GroupRef;
  readonly gzip: boolean;
  readonly check: () => void;
  readonly signal?: AbortSignal;
}): Promise<{ readonly group: GroupRef; readonly root: GroupRoot } | null> {
  const { space, metadata, writer, budget, def, group, gzip, check, signal } = input;
  if (group.rowCount <= 0) return null;

  const heldRoot = await metadata.groupRoot(group.root, budget);
  const oldRoot = heldRoot.value;
  let activeWriter: GroupWriter | null = null;
  const readers: Array<{
    readonly colIdx: number;
    readonly column: (typeof def.columns)[number];
    readonly stored: NonNullable<(typeof oldRoot.columns)[number]>;
    readonly reader: ChunkReader;
  }> = [];
  try {
    if (oldRoot.rowIds.kind !== "dense") return null;

    const keptColumns: Array<{
      readonly column: (typeof def.columns)[number];
      readonly stored: NonNullable<(typeof oldRoot.columns)[number]>;
    }> = [];
    for (const stored of oldRoot.columns) {
      const column = def.columns.find((c) => c.id === stored.columnId);
      if (column === undefined) continue;
      requireStoredKind(column, stored);
      keptColumns.push({ column, stored });
    }

    for (let i = 0; i < keptColumns.length; i++) {
      const entry = need(keptColumns[i]);
      const opened = ChunkReader.open(space, entry.stored, {
        budget,
        once: true,
        ...(signal === undefined ? {} : { signal }),
      });
      const reader = opened instanceof Promise ? await opened : opened;
      readers.push({ colIdx: i, column: entry.column, stored: entry.stored, reader });
    }

    activeWriter = new GroupWriter({
      columns: keptColumns.map((entry) =>
        writerColumnWithHint(
          entry.column.id,
          entry.column.type,
          entry.stored.data.length,
          group.rowCount,
        ),
      ),
      writer,
      maxRows: group.rowCount,
      estimatedRows: group.rowCount,
      gzip,
      charge: budget,
      ...(signal === undefined ? {} : { signal }),
    });

    for (let from = 0; from < group.rowCount; from += COMPACT_SLICE_ROWS) {
      check();
      signal?.throwIfAborted();
      if (taskClock.due()) {
        await yieldTask();
        check();
        signal?.throwIfAborted();
      }
      const end = Math.min(group.rowCount, from + COMPACT_SLICE_ROWS);
      const span = end - from;
      const positions = new Int32Array(span);
      for (let k = 0; k < span; k++) positions[k] = from + k;

      const vectors: Vector[] = [];
      for (const entry of readers) {
        vectors.push(
          await gatherGroupColumn(
            entry.reader,
            entry.column.type,
            entry.stored.statistics.nullCount,
            positions,
          ),
        );
      }

      const taken = await activeWriter.append(vectors, span, 0);
      if (taken !== span) return null;
    }

    const gw = activeWriter;
    activeWriter = null;
    const written = await gw.finish();
    if (written.rowCount !== group.rowCount) return null;

    const newRoot: GroupRoot = {
      rowCount: written.rowCount,
      ...(oldRoot.decodedBytes === undefined ? {} : { decodedBytes: oldRoot.decodedBytes }),
      rowIds: { kind: "dense" },
      columns: written.columns,
    };
    const rootBlob = need((await writer.write([encodeGroupRoot(newRoot)])).blobs[0]);

    let newDeletions: BlobRef | null = null;
    if (group.deletions !== null) {
      const lease = await space.read([group.deletions], {
        budget,
        once: true,
        ...(signal === undefined ? {} : { signal }),
      });
      let bitmapCopy: Uint8Array;
      try {
        bitmapCopy = need(lease.bytes[0]).slice();
      } finally {
        lease.release();
      }
      newDeletions = need((await writer.write([bitmapCopy])).blobs[0]);
    }

    return {
      group: {
        ...group,
        root: rootBlob,
        deletions: newDeletions,
      },
      root: newRoot,
    };
  } finally {
    if (activeWriter !== null) await activeWriter.abort().catch(() => undefined);
    for (const entry of readers) entry.reader.close();
    heldRoot.release();
  }
}

/**
 * A chunk is the column's by its id, as for every reader: ids are never reused and a column's type
 * never changes. The stored type leaves out what no page needs (a VARCHAR's length), so it is not
 * the declared one, and a difference is never a missing column: that would erase its values.
 */
function requireStoredKind(
  column: TableDef["columns"][number],
  stored: GroupRoot["columns"][number],
): void {
  if (stored.type.kind !== column.type.kind)
    throw new ManifestCorruptionError(
      `Column ${column.name} is ${column.type.kind}, but its stored rows are ${stored.type.kind}`,
    );
}

async function gatherGroupColumn(
  reader: ChunkReader,
  type: PhysicalType,
  nullCount: number,
  positions: Int32Array,
): Promise<FlatVector> {
  const count = positions.length;
  const pageLoad = reader.load(reader.pagesForRows(positions));
  if (pageLoad instanceof Promise) await pageLoad;
  const valueLoad = reader.loadValuesOf(positions);
  if (valueLoad instanceof Promise) await valueLoad;
  try {
    const bytes = reader.gatherBytes(positions);
    const decimalInt128 = type.kind === "decimal" && reader.needsInt128;
    const decimalSpecials = type.kind === "decimal" && reader.hasDecimalSpecials;
    const targetData: VectorData =
      type.kind === "decimal" && (decimalInt128 || decimalSpecials)
        ? {
            layout: "decimal",
            scale: type.scale === null ? null : Math.max(0, type.scale),
            scales: type.scale === null ? new Uint16Array(count) : null,
            coefficients: decimalInt128
              ? { repr: "int128", limbs: new Uint32Array(count * 4) }
              : { repr: "int64", values: new BigInt64Array(count) },
            specials: decimalSpecials ? new Uint8Array(count) : null,
          }
        : allocateData(type, count, bytes, "int64");
    const target: FlatVector = {
      form: "flat",
      type,
      length: 0,
      validity: nullCount === 0 ? null : new Uint32Array(Math.ceil(count / 32)),
      data: targetData,
    };
    reader.gather(positions, target, 0);
    target.length = count;
    return target;
  } finally {
    reader.release();
  }
}

class DidNotLandLower extends Error {}

export function measureSliceBytes(vectors: readonly Vector[], count: number): number {
  let bytes = 0;
  for (const vector of vectors) {
    if (vector.form === "flat") {
      const data = vector.data;
      if (data.layout === "varlen") {
        bytes += (data.offsets[count] ?? 0) + count * 4;
      } else {
        bytes += count * fixedLayoutBytes(data.layout);
      }
    } else if (vector.form === "constant") {
      const data = vector.value.data;
      if (data.layout === "varlen") {
        const len = (data.offsets[1] ?? 0) - (data.offsets[0] ?? 0);
        bytes += count * (len + 4);
      } else {
        bytes += count * fixedLayoutBytes(data.layout);
      }
    } else {
      bytes += count * 8;
    }
  }
  return bytes;
}

function fixedLayoutBytes(layout: string): number {
  switch (layout) {
    case "bool":
      return 1;
    case "i32":
    case "f32":
      return 4;
    case "fixed16":
    case "interval":
      return 16;
    default:
      return 8;
  }
}

function writerColumnWithHint(
  columnId: number,
  type: PhysicalType,
  storedDataBytes: number,
  rowsCap: number,
): WriterColumn {
  if (layoutOf(type) !== "varlen") return { columnId, type };
  // Allow modest headroom for gzip-inflated text while avoiding 64 KiB × maxRows worst-case bounds.
  const valueBytes = Math.max(0, storedDataBytes);
  return {
    columnId,
    type,
    valueBytes,
    maxValueBytes: Math.min(LARGE_VALUE_BYTES, valueBytes),
    dictionaryValueBytes: valueBytes,
    largeValues: Math.min(rowsCap, Math.floor(valueBytes / LARGE_VALUE_BYTES)),
  };
}

/**
 * Checks whether any extent reachable from `checkpoint` exceeds `cutoff` and whether the chain
 * fits inside free space strictly below `oldMaxEnd`. If so, copies the `MFTJ1` checkpoint chain
 * and its FTS trees via `writer`, aborting early if any written extent lands at or above
 * `oldMaxEnd` (strictly monotonic shrinkage).
 */
export async function relocateFtsCheckpoint(input: {
  readonly space: Space;
  readonly writer: ExtentWriter;
  readonly budget: ByteBudget;
  readonly checkpoint: BlobRef;
  readonly cutoff: number;
  readonly check: () => void;
  readonly signal?: AbortSignal;
}): Promise<{
  readonly checkpoint: BlobRef;
  readonly retired: readonly ExtentRef[];
  readonly bytes: number;
  readonly oldMaxEnd: number;
  readonly newMaxEnd: number;
} | null> {
  const { space, writer, budget, checkpoint, cutoff, check, signal } = input;
  let pastCutoff = false;
  let oldMaxEnd = 0;
  let totalBytes = 0;
  let maxExtent = 0;
  const oldExtents: ExtentRef[] = [];
  const seenOffsets = new Set<number>();
  for await (const event of walkFtsJournal(checkpoint, true, budget, space, signal)) {
    check();
    signal?.throwIfAborted();
    const ext = event.ref.extent;
    const end = ext.offset + ext.length;
    if (end > cutoff) pastCutoff = true;
    if (end > oldMaxEnd) oldMaxEnd = end;
    if (!seenOffsets.has(ext.offset)) {
      seenOffsets.add(ext.offset);
      oldExtents.push(ext);
      totalBytes += ext.length;
      if (ext.length > maxExtent) maxExtent = ext.length;
    }
  }
  if (!pastCutoff) return null;
  const avail = space.freeSpaceBelow?.(oldMaxEnd);
  if (avail !== undefined && (avail.largest < maxExtent || avail.total < totalBytes)) return null;

  let newMaxEnd = 0;
  const track = (ref: BlobRef): BlobRef => {
    const end = ref.extent.offset + ref.extent.length;
    if (end > newMaxEnd) newMaxEnd = end;
    if (end >= oldMaxEnd) throw new DidNotLandLower();
    return ref;
  };

  const relocateNode = async (
    kind: "ftsDocuments" | "ftsTerms" | "ftsPostings",
    ref: BlobRef,
  ): Promise<BlobRef> => {
    check();
    signal?.throwIfAborted();
    if (taskClock.due()) {
      await yieldTask();
      check();
      signal?.throwIfAborted();
    }
    const held = await readFtsNode(kind, ref, budget, space, signal);
    try {
      if (kind === "ftsDocuments") {
        const value = held.value as Awaited<
          ReturnType<typeof readFtsNode<"ftsDocuments">>
        >["value"];
        if (value.kind === "branch") {
          const children = [];
          for (const child of value.children) {
            children.push({ ...child, ref: await relocateNode("ftsDocuments", child.ref) });
          }
          return track(
            await writeFtsNode("ftsDocuments", { ...value, children }, budget, writer, signal),
          );
        }
        return track(await writeFtsNode("ftsDocuments", value, budget, writer, signal));
      }
      if (kind === "ftsPostings") {
        const value = held.value as Awaited<ReturnType<typeof readFtsNode<"ftsPostings">>>["value"];
        if (value.kind === "branch") {
          const children = [];
          for (const child of value.children) {
            children.push({ ...child, ref: await relocateNode("ftsPostings", child.ref) });
          }
          return track(
            await writeFtsNode("ftsPostings", { ...value, children }, budget, writer, signal),
          );
        }
        return track(await writeFtsNode("ftsPostings", value, budget, writer, signal));
      }
      const value = held.value as Awaited<ReturnType<typeof readFtsNode<"ftsTerms">>>["value"];
      if (value.kind === "branch") {
        const children = [];
        for (const child of value.children) {
          children.push({ ...child, ref: await relocateNode("ftsTerms", child.ref) });
        }
        return track(
          await writeFtsNode("ftsTerms", { ...value, children }, budget, writer, signal),
        );
      }
      const entries = [];
      for (const entry of value.entries) {
        entries.push({
          ...entry,
          postings: {
            ...entry.postings,
            ref: await relocateNode("ftsPostings", entry.postings.ref),
          },
        });
      }
      return track(await writeFtsNode("ftsTerms", { ...value, entries }, budget, writer, signal));
    } finally {
      held.release();
    }
  };

  const relocatePreparedChain = async (head: BlobRef): Promise<BlobRef> => {
    // Collect refs from newest to oldest, then rewrite oldest to newest.
    const refs: BlobRef[] = [];
    let cursor: BlobRef | null = head;
    while (cursor !== null) {
      check();
      signal?.throwIfAborted();
      refs.push(cursor);
      const held = await readFtsJournal(cursor, budget, space, signal);
      try {
        cursor = held.value.previous;
      } finally {
        held.release();
      }
    }
    let previous: BlobRef | null = null;
    for (let i = refs.length - 1; i >= 0; i--) {
      const held = await readFtsJournal(need(refs[i]), budget, space, signal);
      try {
        const page = held.value as FtsPreparedPage;
        const entries: FtsJournalEntry[] = [];
        for (const entry of page.entries) {
          if (entry.kind !== "insert") {
            entries.push(entry);
            continue;
          }
          const documentsRef = await relocateNode("ftsDocuments", entry.documents.ref);
          const terms =
            entry.terms === null
              ? null
              : { ...entry.terms, ref: await relocateNode("ftsTerms", entry.terms.ref) };
          entries.push({
            ...entry,
            documents: { ...entry.documents, ref: documentsRef },
            terms,
          });
        }
        previous = track(
          await writeFtsJournal(
            {
              kind: "prepared",
              transaction: page.transaction,
              ordinal: page.ordinal,
              previous,
              entries,
            },
            budget,
            writer,
            signal,
          ),
        );
      } finally {
        held.release();
      }
    }
    return need(previous);
  };

  try {
    // Collect checkpoint refs from newest to oldest, then rewrite oldest to newest.
    const checkpointRefs: BlobRef[] = [];
    let cursor: BlobRef | null = checkpoint;
    while (cursor !== null) {
      check();
      signal?.throwIfAborted();
      checkpointRefs.push(cursor);
      const held = await readFtsJournal(cursor, budget, space, signal);
      try {
        cursor = held.value.previous;
      } finally {
        held.release();
      }
    }
    let previous: BlobRef | null = null;
    for (let i = checkpointRefs.length - 1; i >= 0; i--) {
      const held = await readFtsJournal(need(checkpointRefs[i]), budget, space, signal);
      try {
        const page = held.value as FtsCheckpointPage;
        const staged = await relocatePreparedChain(page.staged);
        previous = track(
          await writeFtsJournal(
            {
              kind: "checkpoint",
              transaction: page.transaction,
              lsn: page.lsn,
              previous,
              staged,
            },
            budget,
            writer,
            signal,
          ),
        );
      } finally {
        held.release();
      }
    }

    if (newMaxEnd >= oldMaxEnd) return null;
    return {
      checkpoint: need(previous),
      retired: oldExtents,
      bytes: totalBytes,
      oldMaxEnd,
      newMaxEnd,
    };
  } catch (error) {
    if (error instanceof DidNotLandLower) return null;
    throw error;
  }
}
