/**
 * Key changes as stored forwards record them: the retired key of every rekeyed or merged row, in the
 * order the statements ran.
 *
 * ## Ordinals
 * Each recorded change has an ordinal: a positive safe integer, larger than every ordinal given
 * before it. It is stored with the change and never given twice, also after the changes expired, after
 * their table was dropped and after a reopen. A consumer keeps the largest ordinal it has delivered
 * (its watermark) and asks for the changes after it. A database that never rekeyed is at ordinal 0.
 * Ordinals belong to one `WritePath.databaseId`: after an import a consumer starts from `last()`.
 *
 * ## Order and coverage
 * A page lists changes by ordinal and says through which ordinal it is complete at its snapshot.
 * Changes expire. When some that a consumer had not seen are gone, the page says `gap`: the consumer
 * goes on from `through` and reports nothing for the gap.
 */
import type { PhysicalType } from "../types.js";
import type { FlatVector } from "../vector/vector.js";
import type { MaybePromise } from "./key-index.js";
import type { Snapshot } from "./snapshot.js";

/** Changes of one table that follow each other. */
export interface KeyChangeRun {
  readonly tableId: number;
  /** The table's name at the snapshot. */
  readonly table: string;
  /** Its primary key, in key order. */
  readonly columns: ReadonlyArray<{ readonly name: string; readonly type: PhysicalType }>;
  /** Of every change, rising; null where none is stored (retention 0). */
  readonly ordinals: Float64Array | null;
  readonly count: number;
  /** The old keys, a vector of each key column as result frames hold them. */
  readonly from: readonly KeyVector[];
  /** The keys their statements gave the rows, also when a row has moved again since. */
  readonly to: readonly KeyVector[];
  /** Memory of the run, and of a copy of it in a message. */
  readonly bytes: number;
}

/** Without a NULL. */
export type KeyVector = Omit<FlatVector, "type">;

export interface KeyChangePage {
  /** The page is complete through this ordinal. */
  readonly through: number;
  /** True when more changes follow `through` at this snapshot. */
  readonly more: boolean;
  /** True when changes between the asked ordinal and `through` have expired: `runs` is empty. */
  readonly gap: boolean;
  readonly runs: readonly KeyChangeRun[];
}

export interface KeyChangeOptions {
  /** Ends the page once its keys hold this many bytes; it always has at least one change. */
  readonly maxBytes?: number;
  readonly signal?: AbortSignal;
}

export const keyChangeBytes = (runs: readonly KeyChangeRun[]): number =>
  runs.reduce((sum, { bytes }) => sum + bytes, 0);

/** Reads recorded key changes at a snapshot. The cost is the changes read, not those stored. */
export interface KeyChanges {
  /** The last ordinal given at the snapshot; 0 when there is none. */
  last(snapshot: Snapshot): MaybePromise<number>;
  after(snapshot: Snapshot, ordinal: number, options?: KeyChangeOptions): Promise<KeyChangePage>;
}
