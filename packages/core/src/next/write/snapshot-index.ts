/** Bounded native index reconstruction. Rows are never collected: one block's keys at a time, one
 * sorted delta per index that fills across blocks (`SNAPSHOT_DELTA_BYTES`), and online merge
 * levels. So the runs written and merged follow the index's bytes, not the portable blocks. FK
 * scratch is private until footer validation. */
import { ownedController } from "../signals.js";
import type { CatalogView, ForeignKeyDef, IndexDef, TableDef } from "../access/catalog.js";
import type { ByteBudget, ExtentReader, ExtentWriter } from "../storage/extents.js";
import type { IndexRoot, RunRef } from "../format/manifest.js";
import { SnapshotBudgetError, type SnapshotWork } from "../format/snapshot.js";
import { encodeKeyBatch, KeyBatch } from "../keys/key-encoding.js";
import { compareBytes } from "../vector/varlen.js";
import type { FlatVector } from "../vector/vector.js";
import { snapshotFlat, fillSnapshotFlat } from "./snapshot-native.js";
import {
  SnapshotAccount,
  SnapshotColumnBytes,
  snapshotCheck,
  snapshotPace,
  type SnapshotStagedColumn,
} from "./snapshot-stage.js";
import { need } from "./bytes.js";
import { KeyDelta, type DeltaVisitor } from "./key-hash.js";
import { indexLimitViolation, indexMaximumKeyBytes } from "./index-limits.js";
import { RunBuilder, RUN_SPLIT_BYTES, type RunSummary } from "./runs.js";
import { RunSink } from "./run-output.js";
import { mergeInputBytes, mergeSortedRuns, runExtent, DEFAULT_MERGE_POLICY } from "./merge.js";
import { RunRangeInput, rangeRunBytes } from "./range-input.js";
import { runKeyBytes } from "./overflow-keys.js";

/** The most the open deltas of one table's indexes hold together before one is written as a run. */
export const SNAPSHOT_DELTA_BYTES = 8 * 1024 * 1024;
/** Column bytes decoded at once for their keys (one larger row is a step of its own). */
const KEY_STEP_BYTES = 256 * 1024;
/** What the inputs of one merge may buffer; two runs always merge. */
const MERGE_INPUTS_BYTES = 2 * 1024 * 1024;
const cmp = (a: Uint8Array, b: Uint8Array) => compareBytes(a, 0, a.length, b, 0, b.length);
interface OwnedRuns {
  readonly runs: readonly RunRef[];
  release(): void;
}
/** Borrowed head survives only until advance. Directory/block/key work is paid before open. */
async function* entries(
  runs: readonly RunRef[],
  space: ExtentReader,
  budget: ByteBudget,
  work: SnapshotWork,
): AsyncGenerator<Uint8Array> {
  const account = new SnapshotAccount(budget);
  account.take(1024);
  try {
    const signal = work.signal ?? ownedController().signal;
    for (const ref of runs) {
      const bytes = rangeRunBytes(ref, 1);
      account.take(bytes);
      let cursor: RunRangeInput | undefined;
      try {
        cursor = new RunRangeInput(
          space,
          budget,
          ref,
          { lower: null, upper: null },
          1,
          Infinity,
          signal,
        );
        await cursor.open();
        for (;;) {
          await snapshotPace(work);
          const more = await cursor.advance();
          signal.throwIfAborted();
          if (!more) break;
          snapshotCheck(!cursor.tombstone, "Tombstone in rebuilt snapshot index");
          yield cursor.key();
        }
      } finally {
        cursor?.close();
        account.free(bytes);
      }
    }
  } finally {
    account.close();
  }
}
async function unique(
  runs: readonly RunRef[],
  space: ExtentReader,
  budget: ByteBudget,
  work: SnapshotWork,
): Promise<void> {
  const account = new SnapshotAccount(budget);
  let maximum = 0;
  for (const ref of runs) maximum = Math.max(maximum, runKeyBytes(ref));
  account.take(maximum + 512);
  try {
    const previous = new Uint8Array(maximum);
    let length = -1;
    for await (const key of entries(runs, space, budget, work)) {
      snapshotCheck(key.length <= maximum, "Rebuilt key exceeds its complete bound");
      if (length >= 0)
        snapshotCheck(
          compareBytes(previous, 0, length, key, 0, key.length) < 0,
          "Duplicate imported UNIQUE/PRIMARY key",
        );
      previous.set(key);
      length = key.length;
    }
  } finally {
    account.close();
  }
}
async function foreign(
  child: readonly RunRef[],
  parent: readonly RunRef[],
  space: ExtentReader,
  budget: ByteBudget,
  work: SnapshotWork,
): Promise<void> {
  const children = entries(child, space, budget, work),
    parents = entries(parent, space, budget, work);
  try {
    let head = await parents.next();
    for await (const key of children) {
      while (!head.done && cmp(head.value, key) < 0) head = await parents.next();
      snapshotCheck(!head.done && cmp(head.value, key) === 0, "Imported foreign key has no parent");
    }
  } finally {
    await children.return(undefined);
    await parents.return(undefined);
  }
}

/** A NULL's length in `SnapshotStagedColumn.lengths`. */
const NULL_LENGTH = 0xffffffff;
function valueBytes(column: SnapshotStagedColumn, row: number): number {
  const length = column.lengths[row] ?? NULL_LENGTH;
  return length === NULL_LENGTH ? 0 : length;
}
/** Rows `[from, to)` of a block, and those of them (counted from `from`) that have a key. */
interface KeyStep {
  readonly from: number;
  readonly to: number;
  readonly rows: Uint16Array;
}
/** What a merge buffers of a sorted run: one piece is read at a time. */
function inputBytes(runs: readonly RunRef[]): number {
  let bytes = 0;
  for (const run of runs) bytes = Math.max(bytes, mergeInputBytes(run));
  return bytes;
}

class NativeIndex {
  readonly #account: SnapshotAccount;
  readonly #owned: Set<OwnedRuns>;
  /** Sorted runs waiting to merge, by how often their entries were merged. */
  readonly #levels: OwnedRuns[][];
  #delta: KeyDelta | null = null;
  /** Every key so far is in one delta, once each: its run needs no check for duplicates. */
  #distinct = true;
  #finished: IndexRoot | undefined;
  constructor(
    readonly def: IndexDef,
    readonly table: TableDef,
    readonly space: ExtentReader,
    readonly writer: ExtentWriter,
    readonly budget: ByteBudget,
    readonly work: SnapshotWork,
    /** The delta is written as a run once it holds this much (`SnapshotIndexes.deltaBytes`). */
    readonly deltaBytes: number,
  ) {
    this.#account = new SnapshotAccount(budget);
    this.#account.take(8192);
    this.#owned = new Set();
    this.#levels = [];
  }
  #keep(runs: readonly RunRef[], release: () => void): OwnedRuns {
    const owned = { runs, release };
    this.#owned.add(owned);
    return owned;
  }
  #release(owned: OwnedRuns): void {
    if (!this.#owned.delete(owned)) return;
    owned.release();
    this.#account.free(512);
  }
  async #merge(inputs: readonly OwnedRuns[], level: number): Promise<OwnedRuns> {
    this.#account.take(512);
    let output: Awaited<ReturnType<typeof mergeSortedRuns>> | undefined,
      adopted = false;
    try {
      output = await mergeSortedRuns({
        space: this.space,
        writer: this.writer,
        grant: this.budget,
        outputBudget: this.budget,
        runs: inputs.map((input) => input.runs),
        level,
        bottom: true,
        policy: { ...DEFAULT_MERGE_POLICY, splitBytes: 64 * 1024 },
        stopped: () => this.work.signal?.aborted === true,
        ...(this.work.signal ? { signal: this.work.signal } : {}),
      });
      const completed = output;
      const owned = this.#keep(completed.runs, () => completed.release());
      adopted = true;
      for (const input of inputs) {
        for (const ref of input.runs) await this.writer.discard(runExtent(ref));
        this.#release(input);
      }
      return owned;
    } finally {
      if (!adopted) {
        output?.release();
        this.#account.free(512);
      }
    }
  }
  /** The first runs of `waiting` one merge may read: as many as fan in and fit, two at least. */
  #fanIn(waiting: readonly OwnedRuns[]): number {
    let count = 0,
      bytes = 0;
    for (const { runs } of waiting) {
      bytes += inputBytes(runs);
      if (count === DEFAULT_MERGE_POLICY.fanIn || (count >= 2 && bytes > MERGE_INPUTS_BYTES)) break;
      count++;
    }
    return count;
  }
  async #accept(incoming: OwnedRuns): Promise<void> {
    let next = incoming;
    for (let level = 0; ; level++) {
      const waiting = (this.#levels[level] ??= []);
      waiting.push(next);
      const full =
        waiting.length === DEFAULT_MERGE_POLICY.fanIn ||
        (waiting.length > 1 &&
          waiting.reduce((sum, { runs }) => sum + inputBytes(runs), 0) >= MERGE_INPUTS_BYTES);
      if (!full) return;
      next = await this.#merge(waiting, level + 1);
      waiting.length = 0;
    }
  }
  /** What the open delta holds. */
  get openBytes(): number {
    return this.#delta?.chargedBytes ?? 0;
  }
  /** Writes the open delta as one sorted run. */
  async flush(): Promise<void> {
    const delta = this.#delta;
    if (delta === null) return;
    this.#distinct = this.#owned.size === 0 && delta.keyCount === delta.entryCount;
    this.#account.take(512);
    const summaries: RunSummary[] = [];
    let builder: RunBuilder | undefined,
      adopted = false;
    try {
      builder = new RunBuilder(false, false, this.budget, 2, RUN_SPLIT_BYTES);
      const encoded = builder,
        sink = new RunSink(encoded, this.writer, Math.max(65536, delta.chargedBytes), summaries);
      const visit: DeltaVisitor = (arena, from, to, rowId, tombstone, hash, bloomHash) =>
        encoded.addRange(arena, from, to, rowId, tombstone, hash, bloomHash);
      visit.flush = () => sink.drain();
      await delta.forEachSorted(
        Number.MAX_SAFE_INTEGER,
        visit,
        null,
        () => this.work.signal?.throwIfAborted(),
        this.budget,
      );
      const pieces = await sink.finish();
      snapshotCheck(pieces.length > 0, "Empty rebuilt nonempty index delta");
      const owned = this.#keep(pieces, () => {
        for (const summary of summaries) summary.release();
      });
      adopted = true;
      builder.close();
      builder = undefined;
      this.#delta = null;
      delta.releaseCharge();
      await this.#accept(owned);
    } finally {
      builder?.close();
      if (!adopted) {
        for (const summary of summaries) summary.release();
        this.#account.free(512);
      }
    }
  }
  async append(columns: readonly SnapshotStagedColumn[], firstRowId: number): Promise<void> {
    if (this.def.invalid === true) return;
    const working = new SnapshotAccount(this.budget);
    let keys: KeyBatch | undefined, open: SnapshotColumnBytes | undefined;
    try {
      working.take(65536 + this.def.columnIds.length * 512 + this.table.columns.length * 16);
      const selected = this.def.columnIds.map((id) => {
        const column = columns.find((c) => c.column.id === id);
        snapshotCheck(column !== undefined, "Missing imported index column");
        return column;
      });
      const steps = this.#steps(selected);
      if (steps.length === 0) return;
      let maximumRows = 0;
      const maxima = new Uint32Array(selected.length);
      for (const { from, to } of steps) {
        maximumRows = Math.max(maximumRows, to - from);
        for (const [c, column] of selected.entries()) {
          let bytes = 0;
          for (let row = from; row < to; row++) bytes += valueBytes(column, row);
          maxima[c] = Math.max(maxima[c] ?? 0, bytes);
        }
      }
      let scalarBytes = 0;
      for (const maximum of maxima) scalarBytes += maximum;
      working.take(scalarBytes + selected.length * 32768);
      const flats = selected.map((column, c) =>
        snapshotFlat(column.column.type, maximumRows, maxima[c] ?? 0),
      );
      const sources = selected.map((column) => new SnapshotColumnBytes(column, this.space));
      // Sparse carrier is in table-column order; key policy only reads selected positions.
      const vectors: FlatVector[] = new Array<FlatVector>(this.table.columns.length);
      for (const [c, column] of selected.entries())
        vectors[this.table.columns.findIndex((other) => other.id === column.column.id)] = need(
          flats[c],
        );
      const keyColumns = flats.map((vector) => ({
        vector,
        direction: "asc" as const,
        nulls: "first" as const,
      }));
      const initial = Math.max(16, indexMaximumKeyBytes(this.def, this.table));
      // KeyBatch's bounded constructor has boolean minimum refusals. Prove the complete
      // constructor step before retaining it; no await can consume this headroom in between.
      working.take(initial + 1024);
      working.free(initial + 1024);
      keys = new KeyBatch(this.budget, Math.max(KEY_STEP_BYTES, initial), initial);
      const record = new Uint8Array(64);
      for (const { from, to, rows } of steps) {
        for (const [c, column] of selected.entries()) {
          const flat = need(flats[c]),
            source = need(sources[c]);
          flat.validity?.fill(0);
          // One staging-part lease at a time, however wide the index is.
          if (open !== source) open?.close();
          open = source;
          await fillSnapshotFlat(column, source, from, to, flat, record);
        }
        snapshotCheck(
          indexLimitViolation(this.def, this.table, vectors, rows, 0, rows.length) === null,
          "Imported key exceeds its declared native index policy",
        );
        for (let at = 0; at < rows.length;) {
          await snapshotPace(this.work);
          const encoded = encodeKeyBatch(
            "equality",
            keyColumns,
            { length: to - from, selection: { rows, count: rows.length } },
            keys,
            at,
          );
          if (!encoded.done && encoded.encoded === 0) {
            if (encoded.reason === "denied") throw new SnapshotBudgetError(encoded.requiredBytes);
            snapshotCheck(false, "No progress encoding imported index key");
          }
          await this.#add(keys, firstRowId + from, rows.subarray(at, at + encoded.encoded));
          at += encoded.encoded;
        }
      }
    } finally {
      open?.close();
      keys?.close();
      working.close();
    }
  }
  /** Adds the first `rows.length` keys of `keys`, whose rows are `rows` from `base` on. */
  async #add(keys: KeyBatch, base: number, rows: Uint16Array): Promise<void> {
    const { bytes } = keys.writer,
      { offsets } = keys;
    const first = need(rows[0]),
      dense = need(rows[rows.length - 1]) - first === rows.length - 1;
    const delta = (this.#delta ??= new KeyDelta(this.budget));
    if (!(dense && delta.addOrderedBatch(bytes, offsets, rows.length, base + first, 1)))
      for (let k = 0; k < rows.length; k++) {
        const delta = (this.#delta ??= new KeyDelta(this.budget));
        delta.add(bytes, need(offsets[k]), need(offsets[k + 1]), base + need(rows[k]), 1, false);
        if (delta.chargedBytes >= this.deltaBytes) await this.flush();
      }
    else if (delta.chargedBytes >= this.deltaBytes) await this.flush();
  }
  /**
   * The block's rows with a key, in steps of bounded column bytes. A row with a NULL component has
   * none: it is decoded with its neighbours unless it alone outgrows a step.
   */
  #steps(selected: readonly SnapshotStagedColumn[]): KeyStep[] {
    const total = selected[0]?.rows ?? 0;
    const primary = this.def.unique && this.def.role === "primary";
    const steps: KeyStep[] = [];
    let from = 0,
      bytes = 0,
      rows: number[] = [];
    const end = (to: number) => {
      if (rows.length > 0) steps.push({ from, to, rows: Uint16Array.from(rows) });
      from = to;
      bytes = 0;
      rows = [];
    };
    for (let row = 0; row < total; row++) {
      let size = 0,
        nullKey = false;
      for (const column of selected) {
        size += valueBytes(column, row);
        nullKey ||= column.lengths[row] === NULL_LENGTH;
      }
      snapshotCheck(!(nullKey && primary), "NULL imported PRIMARY key");
      if (!nullKey)
        for (const column of selected)
          snapshotCheck(
            valueBytes(column, row) <= 65536,
            "Imported index component exceeds native scalar key bound",
          );
      if (row > from && bytes + size > KEY_STEP_BYTES) end(row);
      if (nullKey && size > KEY_STEP_BYTES) {
        from = row + 1;
        continue;
      }
      bytes += size;
      if (!nullKey) rows.push(row - from);
    }
    end(total);
    return steps;
  }
  async finish(): Promise<IndexRoot> {
    if (this.#finished !== undefined) return this.#finished;
    await this.flush();
    // The least merged first: what one merge cannot read at once is merged again by the next.
    const waiting = this.#levels.flat();
    const level = this.#levels.length;
    this.#levels.length = 0;
    while (waiting.length > 1)
      waiting.unshift(await this.#merge(waiting.splice(0, this.#fanIn(waiting)), level));
    const runs = waiting[0]?.runs ?? [];
    if (this.def.unique && !this.#distinct) await unique(runs, this.space, this.budget, this.work);
    return (this.#finished = {
      indexId: this.def.id,
      columnIds: this.def.columnIds,
      unique: this.def.unique,
      runs,
    });
  }
  close(): void {
    this.#delta?.releaseCharge();
    this.#delta = null;
    for (const owned of this.#owned) this.#release(owned);
    this.#account.close();
  }
}
interface TableIndexes {
  readonly table: TableDef;
  readonly indexes: NativeIndex[];
  readonly foreign: Array<{ def: ForeignKeyDef; builder: NativeIndex }>;
}
export class SnapshotIndexes {
  readonly #account: SnapshotAccount;
  readonly #tables: Map<number, TableIndexes>;
  readonly #ready: Map<number, IndexRoot>;
  readonly #space: ExtentReader;
  constructor(
    readonly catalog: CatalogView,
    space: ExtentReader,
    readonly writer: ExtentWriter,
    readonly scratch: ExtentWriter,
    readonly budget: ByteBudget,
    readonly work: SnapshotWork,
    /** What one table's open deltas may hold together, at most `SNAPSHOT_DELTA_BYTES`. */
    readonly deltaBytes: number,
  ) {
    this.#account = new SnapshotAccount(budget);
    let count = 0;
    for (const table of catalog.tables) count += table.indexes.length + table.foreignKeys.length;
    this.#account.take(4096 + catalog.tables.length * 512 + count * 1024);
    this.#tables = new Map();
    this.#ready = new Map();
    // Existing hits remain usable; new private import reads never populate the shared cache.
    this.#space = {
      peek: (ref) => space.peek(ref),
      read: (refs, options) => space.read(refs, { ...options, retain: false }),
    };
    try {
      for (const table of catalog.tables) this.#build(table);
    } catch (error) {
      this.close();
      throw error;
    }
  }
  /** Builds the indexes of a table outside the catalog too. */
  open(table: TableDef): void {
    this.#account.take(512 + table.indexes.length * 1024);
    this.#build(table);
  }
  #build(table: TableDef): void {
    const { catalog, writer, scratch, budget, work, deltaBytes } = this;
    const entry: TableIndexes = { table, indexes: [], foreign: [] };
    this.#tables.set(table.id, entry);
    for (const def of table.indexes)
      entry.indexes.push(
        new NativeIndex(def, table, this.#space, writer, budget, work, deltaBytes),
      );
    for (const def of table.foreignKeys)
      if (def.enforced) {
        const parent = catalog
          .table(def.parentTableId)
          ?.indexes.find((index) => index.id === def.parentIndexId);
        snapshotCheck(
          parent !== undefined && parent.unique && parent.invalid !== true,
          "Unusable imported foreign-key parent",
        );
        // The FK key must obey its parent's policy, NOT an invalidated support index's
        // smaller tuple limit. NULL references still skip (synthetic index is nonunique).
        const policy: IndexDef = {
          ...parent,
          id: def.id,
          name: def.name,
          tableId: table.id,
          columnIds: def.columnIds,
          unique: false,
        };
        entry.foreign.push({
          def,
          builder: new NativeIndex(policy, table, this.#space, scratch, budget, work, deltaBytes),
        });
      }
  }
  async append(
    tableId: number,
    columns: readonly SnapshotStagedColumn[],
    firstRowId: number,
  ): Promise<void> {
    const table = this.#tables.get(tableId);
    snapshotCheck(table !== undefined, "Unknown imported index table");
    const builders = [...table.indexes, ...table.foreign.map((check) => check.builder)];
    for (const builder of builders) {
      await builder.append(columns, firstRowId);
      // The largest delta makes room for the others: many indexes still write few, large runs.
      for (;;) {
        let held = 0,
          largest = builder;
        for (const other of builders) {
          held += other.openBytes;
          if (other.openBytes > largest.openBytes) largest = other;
        }
        if (held <= this.deltaBytes) break;
        await largest.flush();
      }
    }
  }
  async finishTable(
    tableId: number,
  ): Promise<{ keyIndex: IndexRoot | null; secondaryIndexes: IndexRoot[] }> {
    const entry = this.#tables.get(tableId);
    snapshotCheck(entry !== undefined, "Unknown imported index table");
    let keyIndex: IndexRoot | null = null;
    const secondaryIndexes: IndexRoot[] = [];
    for (const builder of entry.indexes) {
      const root = await builder.finish();
      this.#ready.set(root.indexId, root);
      if (root.indexId === entry.table.primaryKey) keyIndex = root;
      else secondaryIndexes.push(root);
    }
    for (const check of entry.foreign) await check.builder.finish();
    return { keyIndex, secondaryIndexes };
  }
  async validate(): Promise<void> {
    for (const table of this.#tables.values())
      for (const check of table.foreign) {
        const parent = this.#ready.get(check.def.parentIndexId);
        snapshotCheck(parent !== undefined, "Missing rebuilt foreign-key parent");
        const child = await check.builder.finish();
        await foreign(child.runs, parent.runs, this.#space, this.budget, this.work);
      }
  }
  close(): void {
    for (const table of this.#tables.values()) {
      for (const index of table.indexes) index.close();
      for (const check of table.foreign) check.builder.close();
    }
    this.#tables.clear();
    this.#ready.clear();
    this.#account.close();
  }
}
