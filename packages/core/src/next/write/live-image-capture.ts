/**
 * Per-transaction live-query row-image capture helper.
 *
 * Kept outside `write/transaction.ts` so transaction hooks stay minimal. Allocated lazily on a
 * transaction only when at least one gated live query watches a table.
 */
import type { TableDef } from "../access/catalog.js";
import type { ChangeFeed } from "../access/changes.js";
import { KEY_FORWARDS_TABLE_ID } from "../access/key-forwards.js";
import {
  captureRowImageBatch,
  LIVE_IMAGE_BYTE_LIMIT,
  LIVE_IMAGE_ROW_LIMIT,
  type StatementLiveImages,
} from "../access/live-images.js";
import type { Vector } from "../vector/vector.js";

export interface LiveImageUndoEntry {
  readonly kind: string;
  readonly tableId?: number;
  liveImageCovered?: boolean;
  readonly liveImages?: StatementLiveImages;
  readonly feed?: ChangeFeed | null | undefined;
}

interface TableCaptureState {
  rows: number;
  bytes: number;
  overflow: boolean;
}

export class LiveImageCapture {
  readonly #tables = new Map<number, TableCaptureState>();

  /** Returns watched columns for `tableId` if capturing is still within bounds, else `null`. */
  watchedFor(
    feed: ChangeFeed | null | undefined,
    tableId: number,
    incomingRows: number,
    undo: LiveImageUndoEntry[],
  ): readonly number[] | null {
    if (tableId === KEY_FORWARDS_TABLE_ID || !feed?.hasWatchedTables) return null;
    const watched = feed.watchedColumns(tableId);
    if (watched === null) return null;
    const state = this.#tables.get(tableId);
    if (state?.overflow === true) return null;
    if ((state?.rows ?? 0) + incomingRows > LIVE_IMAGE_ROW_LIMIT) {
      this.overflow(feed, tableId, undo);
      return null;
    }
    return watched;
  }

  /** Captures one write step's row images and marks its undo entries covered. */
  capture(
    feed: ChangeFeed | null | undefined,
    undo: LiveImageUndoEntry[],
    statementOrdinal: number,
    table: TableDef,
    watchedColumnIds: readonly number[] | null,
    old: ReadonlyArray<Vector | undefined> | null,
    next: ReadonlyArray<Vector | undefined> | null,
    rows: Uint16Array | null,
    from: number,
    count: number,
    mayChange: ((columnId: number) => boolean) | null,
    undoStart: number,
    pushUndo: (entry: {
      readonly kind: "liveImages";
      readonly statement: number;
      readonly liveImages: StatementLiveImages;
      readonly feed: ChangeFeed;
    }) => void,
  ): void {
    if (
      count <= 0 ||
      table.id === KEY_FORWARDS_TABLE_ID ||
      feed == null ||
      watchedColumnIds === null
    )
      return;
    let state = this.#tables.get(table.id);
    if (state?.overflow === true) return;
    if ((state?.rows ?? 0) + count > LIVE_IMAGE_ROW_LIMIT) {
      this.overflow(feed, table.id, undo);
      return;
    }
    const remainingBytes = LIVE_IMAGE_BYTE_LIMIT - (state?.bytes ?? 0);
    const batch = captureRowImageBatch(
      {
        watchedColumnIds,
        tableColumns: table.columns,
        old,
        next,
        rows,
        from,
        count,
        mayChange,
      },
      remainingBytes,
      (bytes) => feed.holdImages(bytes),
    );
    if (batch === null) {
      this.overflow(feed, table.id, undo);
      return;
    }
    if (state === undefined) {
      state = { rows: 0, bytes: 0, overflow: false };
      this.#tables.set(table.id, state);
    }
    state.rows += batch.count;
    state.bytes += batch.bytes;
    for (let i = undoStart; i < undo.length; i++) {
      const entry = undo[i];
      if (entry?.tableId === table.id && (entry.kind === "rows" || entry.kind === "deletes")) {
        entry.liveImageCovered = true;
      }
    }
    pushUndo({
      kind: "liveImages",
      statement: statementOrdinal,
      liveImages: { tableId: table.id, batch, bytes: batch.bytes },
      feed,
    });
  }

  /** Drops and frees all captured images for `tableId` in this transaction immediately. */
  overflow(feed: ChangeFeed, tableId: number, undo: LiveImageUndoEntry[]): void {
    let state = this.#tables.get(tableId);
    if (state === undefined) {
      state = { rows: 0, bytes: 0, overflow: true };
      this.#tables.set(tableId, state);
    } else {
      state.overflow = true;
      state.rows = 0;
      state.bytes = 0;
    }
    for (const entry of undo) {
      if (entry.liveImages?.tableId === tableId) {
        if (entry.liveImages.bytes > 0) {
          feed.releaseImages(entry.liveImages.bytes);
          entry.liveImages.bytes = 0;
        }
        entry.liveImages.batch = null;
      } else if (entry.tableId === tableId && (entry.kind === "rows" || entry.kind === "deletes")) {
        entry.liveImageCovered = false;
      }
    }
  }

  /** Releases one `liveImages` undo entry during statement/savepoint/transaction rollback. */
  onUndo(liveImages: StatementLiveImages, feed: ChangeFeed | null | undefined): void {
    if (liveImages.bytes > 0) {
      feed?.releaseImages(liveImages.bytes);
      const state = this.#tables.get(liveImages.tableId);
      if (state !== undefined) {
        state.bytes = Math.max(0, state.bytes - liveImages.bytes);
        state.rows = Math.max(0, state.rows - (liveImages.batch?.count ?? 0));
      }
      liveImages.bytes = 0;
    }
    liveImages.batch = null;
  }

  /** Clears overflow for any table whose uncovered writes were completely undone by rollbackTo. */
  afterRollbackTo(undo: readonly LiveImageUndoEntry[]): void {
    for (const [tableId, state] of this.#tables) {
      if (!state.overflow) continue;
      let hasUncovered = false;
      for (const entry of undo) {
        if (
          entry.tableId === tableId &&
          (entry.kind === "rows" || entry.kind === "deletes") &&
          entry.liveImageCovered !== true
        ) {
          hasUncovered = true;
          break;
        }
      }
      if (!hasUncovered) {
        state.overflow = false;
        state.rows = 0;
        state.bytes = 0;
      }
    }
  }
}
