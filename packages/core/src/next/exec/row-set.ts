/**
 * The rows a recursive UNION has produced: keeps, of each batch, only the rows not seen before.
 *
 * Membership is the group table of GROUP BY and DISTINCT (agg/groups.ts) over every column, so
 * equality is theirs: NULLs are equal to each other, −0 to 0 and every NaN to NaN, and NUMERIC
 * compares by value (the first scale seen is the one kept). A row is new exactly when it gets a
 * new group id.
 *
 * Every byte is funded before a batch enters the table (agg/hash-workspace.ts). The table cannot
 * leave memory: each later level asks about any row of any earlier one. When its grant cannot
 * grow, the query is refused with 53200.
 */
import type { MaybePromise } from "../access/key-index.js";
import type { Grant } from "../memory/governor.js";
import type { PhysicalType } from "../types.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Selection } from "../vector/vector.js";
import { Charged, GroupTable } from "./agg/groups.js";
import { HashWorkspace } from "./agg/hash-workspace.js";
import { UnsupportedPlanError } from "./errors.js";

/** The first batches: the initial arrays of the table and their first growth. */
const GROWTH_BYTES = 64 << 10;

export class RowSet {
  readonly #workspace: HashWorkspace;
  readonly #memory: Charged;
  readonly #table: GroupTable;
  readonly #ids: Int32Array;
  readonly #fresh: Selection;
  #closed = false;

  constructor(
    types: readonly PhysicalType[],
    readonly grant: Grant,
    minimum: number,
    /** Refuses a table that needs `bytes`: more than the grant can get. */
    readonly refuse: (bytes: number) => never,
    readonly signal?: AbortSignal,
  ) {
    this.#workspace = new HashWorkspace(grant, minimum);
    this.#memory = new Charged(this.#workspace);
    this.#table = new GroupTable(types, this.#workspace, BATCH_ROWS);
    this.#ids = this.#memory.make(Int32Array, BATCH_ROWS);
    this.#fresh = { rows: this.#memory.make(Uint16Array, BATCH_ROWS), count: 0 };
  }

  static minimumBytes(types: readonly PhysicalType[]): number {
    let bytes = 0;
    const count: ByteCharge = {
      allocate: (more) => {
        bytes += more;
        return true;
      },
      free: (less) => {
        bytes -= less;
      },
    };
    let table: GroupTable;
    try {
      table = new GroupTable(types, count, BATCH_ROWS);
    } catch (error) {
      if (error instanceof TypeError || error instanceof RangeError)
        throw new UnsupportedPlanError(error.message, { construct: "recursive" });
      throw error;
    }
    const minimum = bytes + BATCH_ROWS * 6 + GROWTH_BYTES;
    table.close();
    return minimum;
  }

  get rows(): number {
    return this.#table.groupCount;
  }

  /** The rows of `batch` not seen before (each once), or null when there is none. */
  add(batch: Batch): MaybePromise<Batch | null> {
    const workspace = this.#workspace;
    const peak =
      workspace.used +
      this.#table.growthBytes(
        batch.columns,
        batch.selection?.count ?? batch.length,
        batch.selection,
      );
    if (workspace.tryPrepareSync(peak, this.signal)) return this.#insert(batch);
    return this.#grow(peak).then(() => this.#insert(batch));
  }

  async #grow(peak: number): Promise<void> {
    const workspace = this.#workspace;
    // Room for later batches first, so that small levels do not ask again each time.
    if (await workspace.prepare(2 * peak, this.signal)) return;
    if (await workspace.prepare(peak, this.signal)) return;
    this.refuse(peak);
  }

  #insert(batch: Batch): Batch | null {
    const ids = this.#ids,
      fresh = this.#fresh,
      rows = batch.selection?.rows ?? null,
      count = batch.selection?.count ?? batch.length;
    let next = this.#table.groupCount;
    this.#table.assign(batch.columns, batch.length, batch.selection, ids);
    // Ids are dense in first-seen order, so the first row of each new key holds the next id.
    let found = 0;
    for (let k = 0; k < count; k++) {
      const row = rows === null ? k : (rows[k] ?? 0);
      if (ids[row] !== next) continue;
      fresh.rows[found++] = row;
      next++;
    }
    if (found === 0) return null;
    if (found === count) return batch;
    fresh.count = found;
    return { length: batch.length, columns: batch.columns, selection: fresh };
  }

  close(): void {
    if (this.#closed) return;
    this.#closed = true;
    this.#table.close();
    this.#memory.close();
    this.#workspace.close();
  }
}
