/**
 * One imported table: portable blocks in, ordinary row groups and their directory out.
 *
 * A block holds at most 256 rows, so blocks do not make groups: their rows are appended to one open
 * `GroupWriter`, which ends at the size compaction gives a group (`DEFAULT_MAX_GROUP_BYTES`). What
 * an import writes then follows its bytes, and the groups are those a bulk insert leaves, with
 * dictionaries and page bounds. A block is written as a group of its own only when it cannot join
 * one: a column too large to stage in memory (its values stream from the staged extents), or a
 * table so wide that a group writer does not fit `groupRoom`.
 */
import type { TableDef } from "../access/catalog.js";
import type { BlobRef, ColumnChunk, GroupRef, TableRoot } from "../format/manifest.js";
import {
  type GroupPageEntry,
  encodeGroupIndex,
  encodeGroupPage,
  encodeGroupRoot,
  encodeTableStatistics,
} from "../format/manifest-codec.js";
import { SnapshotBudgetError, type SnapshotWork } from "../format/snapshot.js";
import { LARGE_VALUE_BYTES } from "../page/large-value.js";
import {
  GroupWriter,
  groupWriterMinimum,
  MAX_GROUP_ROWS,
  type GroupWriterOptions,
} from "../page/writer.js";
import type { ByteBudget, ExtentReader, ExtentWriter } from "../storage/extents.js";
import { layoutOf } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import type { FlatVector } from "../vector/vector.js";
import { DEFAULT_MAX_GROUP_BYTES, measureSliceBytes } from "./compact.js";
import {
  fillSnapshotFlat,
  snapshotBlockEnd,
  snapshotFlat,
  type SnapshotNativeBuilder,
} from "./snapshot-native.js";
import {
  SnapshotAccount,
  SnapshotColumnBytes,
  snapshotCheck,
  snapshotPace,
  snapshotTake,
  type SnapshotStagedColumn,
} from "./snapshot-stage.js";
import { addGroup, tableStatistics, type Totals } from "./table-totals.js";

/** The smallest group worth keeping a writer open for. */
const MIN_GROUP_BYTES = 128 * 1024;
/** A decoded column beyond its values: the vector's objects and buffers. */
const FLAT_BYTES = 1024;
const FLAT_ROW_BYTES = 24;
const NULL_LENGTH = 0xffffffff;

type WriterShape = Pick<GroupWriterOptions, "columns" | "maxRows" | "estimatedRows">;
interface OpenGroup {
  readonly writer: GroupWriter;
  readonly firstRowId: number;
  /** Decoded bytes after which it ends, and those appended so far. */
  readonly target: number;
  bytes: number;
}

/** The load's budget as a group writer's charge: a refusal of what it needs ends the attempt. */
function writerCharge(budget: ByteBudget): ByteCharge {
  return {
    allocate(bytes) {
      snapshotTake(budget, bytes);
      return true;
    },
    // A dictionary or summary must leave the writer's mandatory workspace available.
    tryAllocate(bytes, reserve = 0) {
      if (!budget.allocate(bytes + reserve)) return false;
      budget.free(reserve);
      return true;
    },
    preflightAllocation(bytes) {
      if (!budget.allocate(bytes)) throw new SnapshotBudgetError(bytes);
      budget.free(bytes);
    },
    free(bytes) {
      budget.free(bytes);
    },
  };
}

export class SnapshotTable {
  readonly #account: SnapshotAccount;
  readonly #pending: GroupRef[] = [];
  readonly #pages: GroupPageEntry[] = [];
  readonly #totals = new Map<number, Totals>();
  readonly #record = new Uint8Array(64);
  #open: OpenGroup | null = null;
  #groups = 0;
  /** Rows appended: the next one's row id less one. */
  rows = 0;
  constructor(
    readonly def: TableDef,
    readonly native: SnapshotNativeBuilder,
    readonly writer: ExtentWriter,
    readonly space: ExtentReader,
    readonly budget: ByteBudget,
    readonly work: SnapshotWork,
    /** Descriptors kept until publication. */
    readonly retained: SnapshotAccount,
    /** What an open group writer may need (`SnapshotRoom`). */
    readonly groupRoom: number,
    /** Decoded bytes that end a group. */
    readonly groupBytes: number,
  ) {
    this.#account = new SnapshotAccount(budget);
    this.#account.take(131072 + def.columns.length * 256);
  }

  /** Appends one verified block, `columns` in catalog order or not. */
  async append(columns: readonly SnapshotStagedColumn[], rows: number): Promise<void> {
    let from = await this.#gather(columns, rows);
    if (from < rows) await this.#endGroup();
    while (from < rows) {
      const to = snapshotBlockEnd(columns, from, rows);
      await this.#addBlock(columns, from, to);
      from = to;
    }
  }

  /** The rows of a table without columns, which has no blocks. */
  async appendEmpty(rows: number): Promise<void> {
    for (let from = 0; from < rows;) {
      const to = Math.min(rows, from + MAX_GROUP_ROWS);
      await this.#addBlock([], from, to);
      from = to;
    }
  }

  /** Writes rows `[from, to)` of a block as a group of their own. */
  async #addBlock(
    columns: readonly SnapshotStagedColumn[],
    from: number,
    to: number,
  ): Promise<void> {
    const group = await this.native.group(columns, from, to);
    try {
      await this.#add(group.root, this.rows + 1, to - from, group.chunks);
    } finally {
      group.release();
    }
    this.rows += to - from;
  }

  /** Appends the block's first rows to the open group: all of them, unless the rest must be groups
   * of their own. Returns how many. */
  async #gather(columns: readonly SnapshotStagedColumn[], rows: number): Promise<number> {
    const ordered = this.def.columns.map((column) => {
      const staged = columns.find((candidate) => candidate.column.id === column.id);
      snapshotCheck(staged !== undefined, "Missing staged column");
      return staged;
    });
    if (ordered.some((column) => column.inline === null)) return 0;
    let values = 0;
    for (const column of ordered) values += column.expectedBytes;
    if (values > DEFAULT_MAX_GROUP_BYTES) return 0;
    const block = new SnapshotAccount(this.budget);
    try {
      block.take(ordered.length * (FLAT_BYTES + rows * FLAT_ROW_BYTES) + values);
      const vectors: FlatVector[] = [];
      for (const column of ordered) {
        await snapshotPace(this.work);
        vectors.push(await this.#decode(column, rows));
      }
      const bytes = measureSliceBytes(vectors, rows);
      if (this.#open !== null && this.#open.bytes + bytes > this.#open.target)
        await this.#endGroup();
      for (let from = 0; from < rows;) {
        this.#open ??= this.#openGroup(ordered, rows, bytes);
        if (this.#open === null) return from;
        const taken = await this.#open.writer.append(vectors, rows - from, from);
        this.#open.bytes += Math.ceil((bytes * taken) / rows);
        this.rows += taken;
        from += taken;
        if (from < rows) await this.#endGroup();
      }
      return rows;
    } finally {
      block.close();
    }
  }

  async #decode(column: SnapshotStagedColumn, rows: number): Promise<FlatVector> {
    let bytes = 0,
      nulls = false;
    for (let row = 0; row < rows; row++) {
      const length = column.lengths[row] ?? NULL_LENGTH;
      if (length === NULL_LENGTH) nulls = true;
      else bytes += length;
    }
    const type = column.column.type;
    const flat = snapshotFlat(type, rows, layoutOf(type) === "varlen" ? bytes : 0);
    const source = new SnapshotColumnBytes(column, this.space);
    try {
      await fillSnapshotFlat(column, source, 0, rows, flat, this.#record);
    } finally {
      source.close();
    }
    return nulls ? flat : { ...flat, validity: null };
  }

  /** A writer for rows like this block's, of the largest group that fits `groupRoom`. */
  #openGroup(
    columns: readonly SnapshotStagedColumn[],
    rows: number,
    bytes: number,
  ): OpenGroup | null {
    for (let target = this.groupBytes; ; target /= 2) {
      const shape = writerShape(columns, rows, Math.max(1, bytes / rows), target);
      if (groupWriterMinimum(shape) > this.groupRoom) {
        if (target < 2 * MIN_GROUP_BYTES) return null;
        continue;
      }
      const writer = new GroupWriter({
        ...shape,
        writer: this.writer,
        charge: writerCharge(this.budget),
        ...this.work,
      });
      return { writer, firstRowId: this.rows + 1, target: Math.max(target, bytes), bytes: 0 };
    }
  }

  async #endGroup(): Promise<void> {
    const open = this.#open;
    if (open === null) return;
    const local = new SnapshotAccount(this.budget);
    try {
      local.take(65536 + this.def.columns.length * 2048);
      const written = await open.writer.finish();
      this.#open = null;
      // The sealed extents and their writer bookkeeping, through publication.
      this.retained.take((written.extents.length + 1) * 512);
      const { blobs } = await this.writer.write([
        encodeGroupRoot({
          rowCount: written.rowCount,
          ...(open.bytes > 0 ? { decodedBytes: open.bytes } : {}),
          rowIds: { kind: "dense" },
          columns: written.columns,
        }),
      ]);
      snapshotCheck(blobs[0] !== undefined, "Missing native group root");
      await this.#add(blobs[0], open.firstRowId, written.rowCount, written.columns);
    } finally {
      local.close();
    }
  }

  async #add(
    root: BlobRef,
    firstRowId: number,
    rowCount: number,
    columns: readonly ColumnChunk[],
  ): Promise<void> {
    addGroup(this.#totals, { rowCount, columns: [...columns] });
    this.#pending.push({
      groupId: ++this.#groups,
      firstRowId,
      lastRowId: firstRowId + rowCount - 1,
      rowCount,
      liveRowCount: rowCount,
      root,
      deletions: null,
    });
    if (this.#pending.length === 64) await this.#flushPage();
  }

  async #flushPage(): Promise<void> {
    const first = this.#pending[0],
      last = this.#pending.at(-1);
    if (first === undefined || last === undefined) return;
    await snapshotPace(this.work);
    this.#account.take(512);
    this.retained.take(512);
    const written = await this.writer.write([encodeGroupPage(this.#pending)]),
      ref = written.blobs[0];
    snapshotCheck(ref !== undefined, "Missing group-directory page");
    const rows = this.#pending.reduce((sum, group) => sum + group.rowCount, 0);
    this.#pages.push({
      ref,
      firstRowId: first.firstRowId,
      lastRowId: last.lastRowId,
      groupCount: this.#pending.length,
      rowCount: rows,
      liveRowCount: rows,
    });
    this.#pending.length = 0;
  }

  async finish(lsn: number): Promise<TableRoot> {
    await this.#endGroup();
    await this.#flushPage();
    this.retained.take(1024);
    const index = await this.writer.write([encodeGroupIndex(this.#pages)]),
      groups = index.blobs[0];
    snapshotCheck(groups !== undefined, "Missing native group index");
    let statistics: BlobRef | null = null;
    if (this.#groups > 0) {
      const written = await this.writer.write([
        encodeTableStatistics(tableStatistics(this.#groups, this.#totals)),
      ]);
      statistics = written.blobs[0] ?? null;
      snapshotCheck(statistics !== null, "Missing native statistics");
    }
    return {
      tableId: this.def.id,
      schemaVersion: this.def.schemaVersion,
      nextRowId: this.rows + 1,
      flushedThroughLsn: lsn,
      truncatedThroughLsn: 0,
      liveRowCount: this.rows,
      groups,
      groupCount: this.#groups,
      staged: [],
      keyIndex: null,
      secondaryIndexes: [],
      statistics,
    };
  }

  /** Stops the open group before its extent writer is aborted. */
  async abort(): Promise<void> {
    await this.#open?.writer.abort();
    this.#open = null;
  }

  close(): void {
    this.#account.close();
  }
}

/** The writer's bounds for a group of `target` decoded bytes whose rows look like this block's. */
function writerShape(
  columns: readonly SnapshotStagedColumn[],
  rows: number,
  rowBytes: number,
  target: number,
): WriterShape {
  const maxRows = Math.min(MAX_GROUP_ROWS, Math.max(rows, Math.ceil(target / rowBytes)));
  return {
    maxRows,
    estimatedRows: maxRows,
    columns: columns.map(({ column, lengths }) => {
      const { id: columnId, type } = column;
      if (layoutOf(type) !== "varlen") return { columnId, type };
      let bytes = 0,
        largest = 0,
        large = 0;
      for (let row = 0; row < rows; row++) {
        const length = lengths[row] ?? NULL_LENGTH;
        if (length === NULL_LENGTH) continue;
        bytes += length;
        largest = Math.max(largest, length);
        if (length > LARGE_VALUE_BYTES) large++;
      }
      // Hints: a later, larger value grows the writer's buffer under its charge.
      const share = Math.ceil((bytes * maxRows) / rows) + 4096;
      return {
        columnId,
        type,
        valueBytes: share,
        maxValueBytes: Math.min(LARGE_VALUE_BYTES, Math.max(256, largest * 2)),
        dictionaryValueBytes: share,
        largeValues: Math.min(maxRows, Math.ceil((large * maxRows) / rows)),
      };
    }),
  };
}
