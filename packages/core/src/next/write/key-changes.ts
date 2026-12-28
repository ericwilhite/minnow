/** access/key-changes.ts over the forwards table. */
import type {
  KeyChangeOptions,
  KeyChangePage,
  KeyChangeRun,
  KeyChanges,
  KeyVector,
} from "../access/key-changes.js";
import type { TableDef } from "../access/catalog.js";
import type { MaybePromise } from "../access/key-index.js";
import type { Snapshot } from "../access/snapshot.js";
import { yieldTask, taskClock } from "../task.js";
import type { FlatVector, VectorData } from "../vector/vector.js";
import { need } from "./bytes.js";
import { decodeKeyValues, forwardsAt, gathered, primaryIndex, refTable } from "./key-forwards.js";
import { SnapshotImpl } from "./view.js";

/** Ordinals looked at in one step, and in one page at most (a dropped table leaves many empty). */
const STEP_ORDINALS = 256;
const PAGE_ORDINALS = 4096;
const PAGE_BYTES = 1024 * 1024;

const viewOf = (snapshot: Snapshot): SnapshotImpl => {
  if (snapshot instanceof SnapshotImpl) return snapshot;
  throw new TypeError("Not a snapshot of this write path");
};

/** The columns of a table's primary key, in its order. */
const primaryColumns = (table: TableDef): KeyChangeRun["columns"] =>
  need(primaryIndex(table)).columnIds.map((id) => {
    const { name, type } = need(table.columns.find((column) => column.id === id));
    return { name, type };
  });

/** Keys that follow each other, held in columns but for the last few. */
class KeyList {
  readonly #columns: KeyChangeRun["columns"];
  readonly #blocks: FlatVector[][] = [];
  #rows: FlatVector[][] = [];

  constructor(columns: KeyChangeRun["columns"]) {
    this.#columns = columns;
  }

  add(key: Uint8Array): void {
    this.#rows.push(
      decodeKeyValues(
        key,
        this.#columns.map(({ type }) => type),
      ),
    );
    if (this.#rows.length === BLOCK_KEYS) this.#close();
  }

  #close(): void {
    const rows = this.#rows;
    this.#rows = [];
    this.#blocks.push(
      this.#columns.map(({ type }, c) =>
        gathered(type, rows.length, (row, out) => {
          out.flat = need(need(rows[row])[c]);
          out.index = 0;
        }),
      ),
    );
  }

  end(count: number): KeyVector[] {
    if (this.#rows.length > 0) this.#close();
    return this.#columns.map(({ type }, c) => {
      const { data, form, length, validity } = gathered(type, count, (row, out) => {
        out.flat = need(need(this.#blocks[Math.floor(row / BLOCK_KEYS)])[c]);
        out.index = row % BLOCK_KEYS;
      });
      return { form, length, validity, data };
    });
  }
}
const BLOCK_KEYS = 256;

/** At most what the values of a key column take, with an ordinal for each. */
function bytesOf(data: VectorData, count: number): number {
  const each = data.layout === "decimal" ? 64 : 24;
  return each * count + (data.layout === "varlen" ? data.bytes.byteLength : 0);
}

interface OpenRun extends Pick<KeyChangeRun, "tableId" | "table" | "columns"> {
  readonly ordinals: number[];
  count: number;
  readonly from: KeyList;
  readonly to: KeyList;
}

/** Puts changes of one table that follow each other together. */
export class KeyChangeRuns {
  readonly #runs: KeyChangeRun[] = [];
  #open: OpenRun | null = null;

  /** `from` and `to` as forwards store them. */
  add(
    table: TableDef,
    change: { readonly ordinal?: number; readonly from: Uint8Array; readonly to: Uint8Array },
  ): void {
    let open = this.#open;
    if (open?.tableId !== table.id) {
      this.end();
      const columns = primaryColumns(table);
      open = this.#open = {
        tableId: table.id,
        table: table.name,
        columns,
        ordinals: [],
        count: 0,
        from: new KeyList(columns),
        to: new KeyList(columns),
      };
    }
    if (change.ordinal !== undefined) open.ordinals.push(change.ordinal);
    open.from.add(change.from);
    open.to.add(change.to);
    open.count++;
  }

  end(): readonly KeyChangeRun[] {
    const open = this.#open;
    this.#open = null;
    if (open !== null) {
      const { columns, count, table, tableId } = open;
      const from = open.from.end(count);
      const to = open.to.end(count);
      this.#runs.push({
        tableId,
        table,
        columns,
        ordinals: open.ordinals.length === 0 ? null : Float64Array.from(open.ordinals),
        count,
        from,
        to,
        bytes: [...from, ...to].reduce((sum, { data }) => sum + 512 + bytesOf(data, count), 0),
      });
    }
    return this.#runs;
  }
}

export const keyChanges: KeyChanges = {
  last(snapshot): MaybePromise<number> {
    const forwards = forwardsAt(viewOf(snapshot));
    return forwards.any ? forwards.ledger().then(({ last }) => last) : 0;
  },

  async after(
    snapshot,
    ordinal,
    { maxBytes = PAGE_BYTES, signal }: KeyChangeOptions = {},
  ): Promise<KeyChangePage> {
    const forwards = forwardsAt(viewOf(snapshot));
    const { last, lost } = await forwards.ledger();
    if (ordinal < lost) return { through: lost, more: lost < last, gap: true, runs: [] };
    const runs = new KeyChangeRuns();
    const end = Math.min(last, ordinal + PAGE_ORDINALS);
    let through = Math.min(ordinal, last);
    let bytes = 0;
    while (through < end && bytes < maxBytes) {
      signal?.throwIfAborted();
      const count = Math.min(STEP_ORDINALS, end - through);
      const step = Array.from({ length: count }, (_, k) => through + 1 + k);
      through += count;
      for (const forward of await forwards.byOrdinal(step)) {
        const table = snapshot.catalog.table(refTable(forward.fromRef));
        if (table === undefined || primaryIndex(table) === undefined) continue;
        const { from, noticedTo, to: current } = forward;
        const to = noticedTo ?? current;
        runs.add(table, { ordinal: forward.ordinal, from, to });
        bytes += from.length + to.length;
        if (bytes < maxBytes) continue;
        through = forward.ordinal;
        break;
      }
      if (taskClock.due()) await yieldTask();
    }
    return { through, more: through < last, gap: false, runs: runs.end() };
  },
};
