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
  /**
   * The old keys one after another: of every column a u32 length (little-endian) and a lossless
   * one-row image.
   */
  readonly from: Uint8Array;
  /** The keys their statements gave the rows, also when a row has moved again since. */
  readonly to: Uint8Array;
}

export interface KeyChangePage {
  /** The page is complete through this ordinal. */
  readonly through: number;
  /** True when more changes follow `through` at this snapshot. */
  readonly more: boolean;
  /** True when changes after the asked ordinal have expired: `runs` is empty. */
  readonly gap: boolean;
  readonly runs: readonly KeyChangeRun[];
}

export interface KeyChangeOptions {
  /** Ends the page once its keys hold this many bytes; it always has at least one change. */
  readonly maxBytes?: number;
  readonly signal?: AbortSignal;
}

interface OpenRun extends Pick<KeyChangeRun, "tableId" | "table" | "columns"> {
  readonly ordinals: number[];
  readonly from: Uint8Array[];
  readonly to: Uint8Array[];
}

/** Puts changes of one table that follow each other together. */
export class KeyChangeRuns {
  readonly #runs: KeyChangeRun[] = [];
  #open: OpenRun | null = null;

  /** `columns` is asked for once a run. */
  add(
    table: { readonly id: number; readonly name: string },
    columns: () => KeyChangeRun["columns"],
    change: { readonly ordinal?: number; readonly from: Uint8Array; readonly to: Uint8Array },
  ): void {
    let open = this.#open;
    if (open?.tableId !== table.id) {
      this.end();
      open = this.#open = {
        tableId: table.id,
        table: table.name,
        columns: columns(),
        ordinals: [],
        from: [],
        to: [],
      };
    }
    if (change.ordinal !== undefined) open.ordinals.push(change.ordinal);
    open.from.push(change.from);
    open.to.push(change.to);
  }

  end(): readonly KeyChangeRun[] {
    const open = this.#open;
    this.#open = null;
    if (open !== null)
      this.#runs.push({
        ...open,
        ordinals: open.ordinals.length === 0 ? null : Float64Array.from(open.ordinals),
        count: open.from.length,
        from: joined(open.from),
        to: joined(open.to),
      });
    return this.#runs;
  }
}

function joined(parts: readonly Uint8Array[]): Uint8Array {
  const all = new Uint8Array(parts.reduce((sum, part) => sum + part.length, 0));
  let at = 0;
  for (const part of parts) {
    all.set(part, at);
    at += part.length;
  }
  return all;
}

/** Memory of runs, and of a copy of them in a message. */
export const keyChangeBytes = (runs: readonly KeyChangeRun[]): number =>
  runs.reduce(
    (sum, { columns, from, ordinals, to }) =>
      sum + 1024 + 256 * columns.length + from.length + to.length + (ordinals?.byteLength ?? 0),
    0,
  );

/** Reads recorded key changes at a snapshot. The cost is the changes read, not those stored. */
export interface KeyChanges {
  /** The last ordinal given at the snapshot; 0 when there is none. */
  last(snapshot: Snapshot): MaybePromise<number>;
  after(snapshot: Snapshot, ordinal: number, options?: KeyChangeOptions): Promise<KeyChangePage>;
}
