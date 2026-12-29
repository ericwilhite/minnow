/** Native, non-ending command checks over immutable accepted images and bounded index cursors.
 * Root funds the shared cursor step; image leases end before its progress callback. */
import { linkSignals, ownedController, ownedSignal, withLinkedSignal } from "../signals.js";
import {
  supportIndexOf,
  type CatalogView,
  type ColumnDef,
  type ForeignKeyDef,
  type IndexDef,
  type TableDef,
} from "../access/catalog.js";
import type { IndexCursor, IndexRangePlan } from "../access/key-index.js";
import {
  ForeignKeyViolationError,
  UniqueViolationError,
  RestrictViolationError,
  foreignKeyViolationNames,
  uniqueViolationNames,
} from "../access/modify.js";
import {
  ROW_IMAGE_UNREAD,
  type NativeCommandBoundary,
  type RowTargetRange,
} from "../access/statement-command.js";
import { encodeKeyBatch, KeyBatch, type KeyColumn } from "../keys/key-encoding.js";
import { MinimumBudget } from "../memory/working-set.js";
import type { Grant } from "../memory/governor.js";
import type { ByteCharge } from "../vector/varlen.js";
import { BATCH_ROWS, type Batch, type Vector } from "../vector/vector.js";
import type { RegistryTargets } from "./registry-targets.js";
import type { AcceptedCommandRow } from "./registry-commands.js";
import { isNullAt } from "../write/columns.js";
import { indexLimitViolation, indexMaximumKeyBytes } from "../write/index-limits.js";
import type { StatementImpl } from "../write/transaction.js";
import type { ChunkReads } from "../exec/scan.js";
import { TableScan, memoryScanBufferBytes } from "../exec/table-scan.js";
import { OutputArena } from "../exec/kernels/vectors.js";
import { MEMORY_READ_HINT_BYTES, MEMORY_READ_RESIDENT_BYTES } from "../write/memory-read.js";
import { ViewIndex } from "../write/view.js";

function invalid(): never {
  throw new TypeError("Invalid native command constraint scope");
}
function tableOf(catalog: CatalogView, id: number): TableDef {
  return catalog.table(id) ?? invalid();
}
function shape(catalog: CatalogView, tables: readonly number[]) {
  let columns = 0,
    keyBytes = 4096;
  for (const id of tables) {
    const table = tableOf(catalog, id);
    columns = Math.max(columns, table.columns.length);
    for (const index of table.indexes)
      keyBytes = Math.max(keyBytes, 2 * indexMaximumKeyBytes(index, table) + 64);
  }
  let capacity = 4096;
  while (capacity < keyBytes) capacity *= 2;
  return { columns, capacity, metadata: 2176 + 2 * capacity + 256 * columns + 24 * tables.length };
}
export function commandCheckMinimumBytes(catalog: CatalogView, tables: readonly number[]): number {
  const sizes = shape(catalog, tables);
  return sizes.metadata + sizes.capacity + 260;
}
export interface NativeCommandCheckScope {
  readonly statement: StatementImpl;
  readonly tables: readonly number[];
  readonly images: Pick<NativeCommandBoundary, "readRowBindings">;
  readonly charge: ByteCharge;
  readonly signal: AbortSignal;
  /** Root-owned shared range step. No image borrow exists here. No nested self-admission;
   * root obtains/retains its prepaid cursor grant and releases idle producer credit as needed. */
  prepareRange(plan: IndexRangePlan, signal: AbortSignal): Promise<Grant>;
  /** Shared root source step for informational references without a support index. */
  readonly scan?: {
    readonly reads: ChunkReads;
    /** Production point decoder: one actual, publication-stable source step at a time. */
    visit?(
      tableId: number,
      rowId: number,
      columns: readonly number[],
      signal: AbortSignal,
      visitor: (batch: Batch, row: number) => boolean,
    ): Promise<boolean>;
    prepare(table: TableDef, minimum: number, signal: AbortSignal): Promise<Grant>;
  };
}
export class NativeCommandChecks {
  readonly #stop = ownedController();
  #scope: NativeCommandCheckScope | null;
  #keys: KeyBatch | null = null;
  #account: MinimumBudget | null = null;
  #columns: ColumnDef[] = [];
  #vectors: Vector[] = [];
  #parts: KeyColumn[] = [];
  #out: Float64Array | null = null;
  #previous: Uint8Array | null = null;
  #one: Uint16Array | null = null;
  #tableIds: Float64Array | null = null;
  #transactionFrom: Float64Array | null = null;
  #pending: Promise<unknown> | null = null;
  #closing: Promise<void> | null = null;
  #closed = false;
  readonly #metadata: number;
  constructor(scope: NativeCommandCheckScope) {
    scope.signal.throwIfAborted();
    const sizes = shape(scope.statement.catalog, scope.tables);
    this.#metadata = sizes.metadata;
    this.#scope = scope;
    const account = new MinimumBudget(
      scope.charge,
      commandCheckMinimumBytes(scope.statement.catalog, scope.tables),
    );
    if (!account.allocate(this.#metadata)) throw new RangeError("Checks must be admitted");
    this.#account = account;
    try {
      this.#keys = new KeyBatch(account, sizes.capacity, sizes.capacity);
      this.#out = new Float64Array(2);
      this.#previous = new Uint8Array(sizes.capacity);
      this.#one = new Uint16Array(1);
      this.#tableIds = Float64Array.from(scope.tables).sort();
      this.#transactionFrom = new Float64Array(scope.tables.length);
      const view = scope.statement.view;
      for (const [i, id] of this.#tableIds.entries()) {
        const table = view.internalTable(id),
          groups = table.tableView.groups;
        let last = groups.count === 0 ? -1 : groups.get(groups.count - 1).lastRowId;
        for (const memory of table.tableView.memtables) {
          const count = memory.visibleRows(view.bound);
          if (count) last = Math.max(last, memory.firstRowId + count - 1);
        }
        this.#transactionFrom[i] = last + 1;
      }
      // Native physical IDs only advance. Existing transaction row undo identifies the
      // first version written before this statement; later versions start above its tail.
      // One catalog-sized pair of arrays replaces any per-row transaction-origin set.
      for (const entry of scope.statement.tx.undo)
        if (entry.kind === "rows") {
          const at = this.#tableIndex(entry.tableId);
          if (at >= 0)
            this.#transactionFrom[at] = Math.min(
              this.#transactionFrom[at] ?? Infinity,
              entry.memtable.firstRowId + entry.before,
            );
        }
    } catch (error) {
      this.#keys?.close();
      this.#keys = null;
      this.#scope = null;
      // A dependency constructor may throw after charging a provisional buffer.
      // No such object escaped; return its entire private account after unwinding it.
      account.free(account.allocated);
      this.#account = null;
      throw error;
    }
  }
  private get scope(): NativeCommandCheckScope {
    return this.#scope ?? invalid();
  }
  #check(signal: AbortSignal): void {
    signal.throwIfAborted();
    this.scope.signal.throwIfAborted();
    if (this.#closed) invalid();
  }
  #work<T>(signal: AbortSignal, run: (signal: AbortSignal) => Promise<T>): Promise<T> {
    this.#check(signal);
    if (this.#pending) invalid();
    // Linked for this work only (next/signals.ts): an `AbortSignal.any` per row on the scope's
    // long-lived signal costs Node a cleanup pass over every earlier one.
    // Released on every exit, and the outcome checked against the sources (`withLinkedSignal`).
    const work = withLinkedSignal([signal, this.scope.signal, this.#stop.signal], (linked) =>
      Promise.resolve(this.scope.statement.guard(() => run(linked))),
    );
    const pending = work.finally(() => {
      this.#columns.length = this.#vectors.length = this.#parts.length = 0;
      if (this.#pending === pending) this.#pending = null;
    });
    this.#pending = pending;
    return pending;
  }
  async #live(row: AcceptedCommandRow, signal: AbortSignal): Promise<boolean> {
    this.#check(signal);
    if (!this.scope.tables.includes(row.tableId)) invalid();
    if (row.newRowId === null) return false;
    const pin = this.scope.statement.readOwn();
    try {
      const table = pin.internalTable(row.tableId),
        locator = table.locator(row.newRowId),
        segment = table.segments[Math.floor(locator / 65536)],
        position = locator % 65536;
      if (!segment || position >= segment.rowCount) invalid();
      const deleted = await segment.deletions();
      this.#check(signal);
      return deleted?.isDeleted(position) !== true;
    } finally {
      pin.release();
    }
  }
  /** Encode only requested columns, then release the projected image before cursor funding.
   * Equality keys are copied into one prepaid KeyBatch, never a key per accepted row. */
  async #key(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    index: IndexDef,
    ids: readonly number[],
    signal: AbortSignal,
    side: "old" | "new" = "new",
  ): Promise<Uint8Array | null> {
    const keys = this.#keys ?? invalid(),
      table = tableOf(this.scope.statement.catalog, row.tableId),
      image = await this.scope.images.readRowBindings(
        row.images,
        { old: side === "old" ? ids : [], new: side === "new" ? ids : [] },
        signal,
      );
    try {
      this.#check(signal);
      const values = image[side];
      if (image.tableId !== table.id || values?.length !== table.columns.length) invalid();
      for (const id of ids) {
        const position = table.columns.findIndex((column) => column.id === id),
          column = table.columns[position],
          vector = values[position];
        if (!column || !vector || vector === ROW_IMAGE_UNREAD || vector.length !== 1) invalid();
        if (isNullAt(vector, 0)) return null;
        this.#columns.push(column);
        this.#vectors.push(vector);
        this.#parts.push({ vector, direction: "asc", nulls: "first" });
      }
      const projected = { ...index, tableId: table.id, columnIds: ids };
      const failure = indexLimitViolation(
        projected,
        { columns: this.#columns },
        this.#vectors,
        null,
        0,
        1,
      );
      if (failure) throw failure;
      const encoded = encodeKeyBatch("equality", this.#parts, { length: 1, selection: null }, keys);
      if (!encoded.done || encoded.encoded !== 1) invalid();
      return keys.key(0);
    } finally {
      this.#columns.length = this.#vectors.length = this.#parts.length = 0;
      image.release();
    }
  }
  /** Up to `maximum` rows under `key`: their count; `#out` holds their native IDs. */
  async #matches(
    tableId: number,
    index: IndexDef,
    key: Uint8Array,
    maximum: number,
    signal: AbortSignal,
  ): Promise<number> {
    this.#check(signal);
    if (!this.scope.tables.includes(tableId)) invalid();
    const view = this.scope.statement.readOwn();
    let cursor: IndexCursor | null = null,
      pending: Promise<number> | null = null;
    try {
      const reader = new ViewIndex({ ...index, unique: false }, view.internalTable(tableId)),
        plan = reader.planProbe(key),
        budget = await this.scope.prepareRange(plan, signal);
      this.#check(signal);
      if (budget.loaned !== 0 || budget.held - budget.allocated < plan.minimumBytes) invalid();
      cursor = plan.open({ budget, signal });
      const out = (this.#out ?? invalid()).subarray(0, maximum);
      let count = 0;
      while (count < maximum) {
        const next = cursor.next(out.subarray(0, maximum - count));
        pending = next instanceof Promise ? next : null;
        const part = await next;
        this.#check(signal);
        if (part === 0) break;
        count += part;
      }
      const table = view.internalTable(tableId);
      for (let i = 0; i < count; i++) out[i] = table.rowId(out[i] ?? invalid());
      return count;
    } finally {
      cursor?.close();
      try {
        await pending?.catch(() => undefined);
      } finally {
        view.release();
      }
    }
  }

  /** Seal one OLD parent key's complete child identity set through the native bounded
   * support-index cursor. Caller captures ALL follow inputs before any RI write;
   * DELETE/explicit actions call this at their ordered RI event against a fresh prefix.
   * No payload/image/producer lease survives cursor preparation or the returned range.
   * Enforced references require a valid leading support index. Informational references
   * without one use the root-funded projected scan; unrelated payloads are not decoded. */
  captureChildren(
    parent: Pick<AcceptedCommandRow, "tableId" | "images">,
    childId: number,
    foreignKeyId: number,
    targets: RegistryTargets,
    signal: AbortSignal,
  ): Promise<RowTargetRange> {
    return this.#work(signal, async (stop) => {
      const child = tableOf(this.scope.statement.catalog, childId),
        fk = child.foreignKeys.find((candidate) => candidate.id === foreignKeyId),
        def = tableOf(this.scope.statement.catalog, parent.tableId);
      if (
        !this.scope.tables.includes(childId) ||
        !this.scope.tables.includes(parent.tableId) ||
        fk?.parentTableId !== parent.tableId
      )
        invalid();
      const index = def.indexes.find((candidate) => candidate.id === fk.parentIndexId),
        support = supportIndexOf(child, fk);
      if (!index) invalid();
      if (
        (!support && !fk.enforced) ||
        (support?.invalid === true && this.scope.scan !== undefined)
      ) {
        const key = await this.#key(parent, index, index.columnIds, stop, "old");
        return this.#captureScan(child, fk.columnIds, key, targets, stop);
      }
      if (
        !support ||
        support.invalid === true ||
        !fk.columnIds.every((id, position) => support.columnIds[position] === id)
      )
        invalid();
      const key = await this.#key(parent, index, index.columnIds, stop, "old"),
        scope = this.scope,
        out = this.#out ?? invalid();
      return targets.capture(async function* (captureSignal) {
        // Linked for this capture (next/signals.ts), one per changed parent row of a cascade,
        // checked from its sources and released on exit.
        const linked = linkSignals([stop, captureSignal]),
          combined = linked.signal;
        try {
          linked.check();
          if (!key) return;
          const pin = scope.statement.readOwn();
          let cursor: IndexCursor | null = null,
            pending: Promise<number> | null = null;
          try {
            const table = pin.internalTable(childId),
              reader = new ViewIndex({ ...support, unique: false }, table),
              plan = reader.planProbe(key),
              budget = await scope.prepareRange(plan, combined);
            linked.check();
            pin.checkRead();
            if (budget.loaned !== 0 || budget.held - budget.allocated < plan.minimumBytes)
              invalid();
            cursor = plan.open({ budget, signal: combined });
            for (;;) {
              const next = cursor.next(out);
              pending = next instanceof Promise ? next : null;
              const count = await next;
              linked.check();
              pin.checkRead();
              if (count === 0) break;
              for (let i = 0; i < count; i++) {
                linked.check();
                pin.checkRead();
                yield { tableId: childId, rowId: table.rowId(out[i] ?? invalid()) };
                // A continuation may have yielded/cancelled on the LAST result too.
                linked.check();
                pin.checkRead();
              }
            }
          } finally {
            cursor?.close();
            try {
              await pending?.catch(() => undefined);
            } finally {
              pin.release();
            }
          }
        } finally {
          linked.release();
        }
      });
    });
  }

  /** Only FK columns are decoded; unrelated child payloads are never materialized.
   * This source runs before any RI writer, and yields into the fixed target directory,
   * not a callback/body/admission consumer. All source loans/pins end before return. */
  async #captureScan(
    child: TableDef,
    ids: readonly number[],
    key: Uint8Array | null,
    targets: RegistryTargets,
    signal: AbortSignal,
  ): Promise<RowTargetRange> {
    const scope = this.scope,
      source = scope.scan ?? invalid(),
      previous = this.#previous ?? invalid(),
      one = this.#one ?? invalid(),
      keys = this.#keys ?? invalid();
    if (key && key.length > previous.length) invalid();
    if (key) previous.set(key);
    const length = key?.length ?? 0;
    if (source.visit) {
      const visit = source.visit.bind(source);
      return targets.capture(async function* (stop) {
        // Linked for this capture (next/signals.ts), released here; checked from its sources.
        const linked = linkSignals([signal, stop]),
          combined = linked.signal;
        try {
          if (!key) return;
          signal.throwIfAborted();
          stop.throwIfAborted();
          // Locator/deletion metadata stays under the native snapshot's existing owner.
          // No column chunk or source lease is borrowed across a point-source admission.
          // The complete target set is sealed before ANY referential writer can run.
          const pin = scope.statement.readOwn();
          try {
            const table = pin.internalTable(child.id);
            for (const segment of table.segments) {
              const deleted = await segment.deletions();
              signal.throwIfAborted();
              stop.throwIfAborted();
              pin.checkRead();
              for (let position = 0; position < segment.rowCount; position++) {
                if (deleted?.isDeleted(position)) continue;
                const rowId = table.rowId(segment.index * 65536 + position);
                const equal = await visit(child.id, rowId, ids, combined, (batch, row) => {
                  const parts: KeyColumn[] = batch.columns.map((vector) => ({
                    vector,
                    direction: "asc",
                    nulls: "first",
                  }));
                  if (parts.some((part) => isNullAt(part.vector, row))) return false;
                  one[0] = row;
                  const encoded = encodeKeyBatch(
                    "equality",
                    parts,
                    { length: batch.length, selection: { rows: one, count: 1 } },
                    keys,
                  );
                  if (!encoded.done || encoded.encoded !== 1) return false;
                  const candidate = keys.key(0);
                  if (candidate.length !== length) return false;
                  for (let i = 0; i < length; i++) if (candidate[i] !== previous[i]) return false;
                  return true;
                });
                signal.throwIfAborted();
                stop.throwIfAborted();
                pin.checkRead();
                if (equal) yield { tableId: child.id, rowId };
              }
            }
          } finally {
            pin.release();
          }
        } finally {
          linked.release();
        }
      });
    }
    return targets.capture(async function* (stop) {
      if (!key) return;
      signal.throwIfAborted();
      stop.throwIfAborted();
      const types = ids.map(
          (id) => child.columns.find((column) => column.id === id)?.type ?? invalid(),
        ),
        minimum =
          MEMORY_READ_HINT_BYTES +
          MEMORY_READ_RESIDENT_BYTES +
          memoryScanBufferBytes(types) +
          131072 +
          32768 * ids.length,
        budget = await source.prepare(child, minimum, signal);
      signal.throwIfAborted();
      stop.throwIfAborted();
      if (budget.loaned !== 0 || budget.held - budget.allocated < minimum) invalid();
      const pin = scope.statement.readOwn();
      let scan: TableScan | null = null,
        arena: OutputArena | null = null;
      const abort = () => scan?.abort();
      ownedSignal(signal).addEventListener("abort", abort, { once: true });
      ownedSignal(stop).addEventListener("abort", abort, { once: true });
      try {
        const table = pin.internalTable(child.id);
        arena = new OutputArena(budget, BATCH_ROWS);
        scan = new TableScan({
          table,
          columns: ids,
          filter: null,
          emitLocator: true,
          pages: pin.pages,
          reads: source.reads,
          budget,
          context: { arena, params: { slots: [] }, input: types },
          boundedMemory: true,
          loans: { borrow: (bytes) => budget.borrow(bytes, signal) },
        });
        for (;;) {
          const item = await scan.next();
          signal.throwIfAborted();
          stop.throwIfAborted();
          pin.checkRead();
          if (!item) break;
          try {
            const batch = item.batch,
              locator = batch.columns[ids.length];
            if (locator?.form !== "flat" || locator.data.layout !== "f64") invalid();
            const parts: KeyColumn[] = [];
            for (let c = 0; c < ids.length; c++)
              parts.push({
                vector: batch.columns[c] ?? invalid(),
                direction: "asc",
                nulls: "first",
              });
            for (let k = 0; k < (batch.selection?.count ?? batch.length); k++) {
              const row = batch.selection?.rows[k] ?? k;
              if (parts.some((part) => isNullAt(part.vector, row))) continue;
              one[0] = row;
              const encoded = encodeKeyBatch(
                "equality",
                parts,
                { length: batch.length, selection: { rows: one, count: 1 } },
                keys,
              );
              if (!encoded.done || encoded.encoded !== 1) invalid();
              const candidate = keys.key(0);
              if (candidate.length !== length) continue;
              let equal = true;
              for (let i = 0; i < length; i++)
                if (candidate[i] !== previous[i]) {
                  equal = false;
                  break;
                }
              if (equal) {
                yield {
                  tableId: child.id,
                  rowId: table.rowId(locator.data.values[row] ?? invalid()),
                };
                signal.throwIfAborted();
                stop.throwIfAborted();
                pin.checkRead();
              }
            }
          } finally {
            item.transfer?.release();
          }
        }
      } finally {
        ownedSignal(signal).removeEventListener("abort", abort);
        ownedSignal(stop).removeEventListener("abort", abort);
        scan?.abort();
        arena?.close();
        pin.release();
      }
    });
  }

  /** Unchanged and NULL OLD keys have no RI action. Save equality bytes in prepaid
   * scratch before encoding NEW; the shared KeyBatch is overwritten on each encode.
   * `columnId`: asks about this column of the key alone. */
  parentKeyChanged(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    indexId: number,
    signal: AbortSignal,
    columnId?: number,
  ): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        index = table.indexes.find((index) => index.id === indexId) ?? invalid(),
        columnIds = columnId === undefined ? index.columnIds : [columnId],
        old = await this.#key(row, index, columnIds, stop, "old"),
        previous = this.#previous ?? invalid();
      if (!old) return false;
      if (old.length > previous.length) invalid();
      previous.set(old);
      const length = old.length,
        next = await this.#key(row, index, columnIds, stop, "new");
      if (next?.length !== length) return true;
      for (let i = 0; i < length; i++) if (previous[i] !== next[i]) return true;
      return false;
    });
  }
  /** Whether `row` had the values of the key `indexId` in the columns `others` too before its change. */
  hadInBoth(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    indexId: number,
    others: readonly number[],
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        index = table.indexes.find((index) => index.id === indexId) ?? invalid();
      return this.#sameKey(row, index.columnIds, row, others, index, stop);
    });
  }
  /** Whether `child` references the key that `parent` had before its change. */
  referencesOldKey(
    child: Pick<AcceptedCommandRow, "tableId" | "images">,
    fk: ForeignKeyDef,
    parent: Pick<AcceptedCommandRow, "tableId" | "images">,
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, fk.parentTableId),
        index = table.indexes.find((index) => index.id === fk.parentIndexId) ?? invalid();
      return this.#sameKey(child, fk.columnIds, parent, index.columnIds, index, stop);
    });
  }
  /** Whether two rows had the same values, as a key of `index`, in some of their columns each. */
  async #sameKey(
    a: Pick<AcceptedCommandRow, "tableId" | "images">,
    aColumns: readonly number[],
    b: Pick<AcceptedCommandRow, "tableId" | "images">,
    bColumns: readonly number[],
    index: IndexDef,
    signal: AbortSignal,
  ): Promise<boolean> {
    const held = await this.#key(a, index, aColumns, signal, "old"),
      previous = this.#previous ?? invalid();
    if (!held) return false;
    if (held.length > previous.length) invalid();
    previous.set(held);
    const length = held.length,
      key = await this.#key(b, index, bColumns, signal, "old");
    if (key?.length !== length) return false;
    for (let i = 0; i < length; i++) if (previous[i] !== key[i]) return false;
    return true;
  }
  /** A NULL NEW reference has no child check. Unlike parent actions, NULL OLD to
   * non-NULL NEW is a change and must not be silently skipped. */
  referenceNeedsCheck(
    row: AcceptedCommandRow,
    fkId: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      if (row.event === "delete") return false;
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        fk = table.foreignKeys.find((fk) => fk.id === fkId) ?? invalid(),
        parent = tableOf(this.scope.statement.catalog, fk.parentTableId),
        index = parent.indexes.find((index) => index.id === fk.parentIndexId) ?? invalid(),
        next = await this.#key(row, index, fk.columnIds, stop, "new"),
        previous = this.#previous ?? invalid();
      if (!next) return false;
      if (row.event === "insert") return true;
      if (next.length > previous.length) invalid();
      previous.set(next);
      const length = next.length,
        old = await this.#key(row, index, fk.columnIds, stop, "old");
      if (old?.length !== length) return true;
      for (let i = 0; i < length; i++) if (previous[i] !== old[i]) return true;
      return false;
    });
  }
  #tableIndex(tableId: number): number {
    const ids = this.#tableIds ?? invalid();
    let lo = 0,
      hi = ids.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if ((ids[mid] ?? Infinity) < tableId) lo = mid + 1;
      else hi = mid;
    }
    return ids[lo] === tableId ? lo : -1;
  }
  /** PostgreSQL may omit unchanged FK checks for committed OLD tuples. A tuple version
   * written in this transaction still requires its non-null reference check, even when
   * the key bytes match (including a previous statement's insert/update). */
  referenceMustCheck(row: AcceptedCommandRow, fkId: number, signal: AbortSignal): Promise<boolean> {
    this.#check(signal);
    if (row.event === "delete") return Promise.resolve(false);
    const table = tableOf(this.scope.statement.catalog, row.tableId),
      fk = table.foreignKeys.find((fk) => fk.id === fkId) ?? invalid();
    if (!fk.enforced) return Promise.resolve(false);
    if (row.event === "update") {
      const index = this.#tableIndex(row.tableId),
        threshold = this.#transactionFrom?.[index];
      if (index < 0 || threshold === undefined || row.oldRowId === null) invalid();
      if (row.oldRowId >= threshold)
        return this.#work(signal, async (stop) => {
          const parent = tableOf(this.scope.statement.catalog, fk.parentTableId),
            index = parent.indexes.find((index) => index.id === fk.parentIndexId) ?? invalid();
          return (await this.#key(row, index, fk.columnIds, stop, "new")) !== null;
        });
    }
    return this.referenceNeedsCheck(row, fkId, signal);
  }
  /** NO ACTION checks the final prefix: an equivalent replacement parent can satisfy
   * the OLD key. RESTRICT must not use this exemption. No image survives range funding. */
  oldParentKeyExists(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    indexId: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        index = table.indexes.find((index) => index.id === indexId) ?? invalid(),
        key = await this.#key(row, index, index.columnIds, stop, "old");
      return key !== null && (await this.#matches(table.id, index, key, 1, stop)) !== 0;
    });
  }
  /** The row that holds the parent key `row` left, or gets, by its native ID; null when none does. */
  parentKeyHolder(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    indexId: number,
    signal: AbortSignal,
    side: "old" | "new" = "old",
  ): Promise<number | null> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        index = table.indexes.find((index) => index.id === indexId) ?? invalid(),
        key = await this.#key(row, index, index.columnIds, stop, side);
      if (key === null || (await this.#matches(table.id, index, key, 1, stop)) === 0) return null;
      return this.#out?.[0] ?? invalid();
    });
  }
  /** The refusal (23505) of a statement where another row took the key of `row` before it left it. */
  takenKeyRefusal(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    indexId: number,
    signal: AbortSignal,
  ): Promise<Error> {
    return this.#work(signal, async (stop) => {
      const { catalog } = this.scope.statement,
        table = tableOf(catalog, row.tableId),
        index = table.indexes.find((index) => index.id === indexId) ?? invalid(),
        key = (await this.#key(row, index, index.columnIds, stop, "old")) ?? invalid();
      const names = uniqueViolationNames(catalog, table.id, indexId);
      return new UniqueViolationError(table.id, indexId, key.slice(), names);
    });
  }
  /** The refusal (23503) of a child that got the key of `row` when no row held it any more. */
  missingParentRefusal(
    child: TableDef,
    fk: ForeignKeyDef,
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    signal: AbortSignal,
  ): Promise<Error> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        index = table.indexes.find((index) => index.id === fk.parentIndexId) ?? invalid(),
        key = (await this.#key(row, index, index.columnIds, stop, "old")) ?? invalid();
      return new ForeignKeyViolationError(child.id, fk.id, "missingParent", key.slice(), {
        tableName: child.name,
        constraintName: fk.name,
      });
    });
  }
  /** Whether two rows of one parent table left the same key. */
  sameParentKeyLeft(
    a: Pick<AcceptedCommandRow, "tableId" | "images">,
    b: Pick<AcceptedCommandRow, "tableId" | "images">,
    indexId: number,
    signal: AbortSignal,
  ): Promise<boolean> {
    return this.#work(signal, async (stop) => {
      if (a.tableId !== b.tableId) invalid();
      const table = tableOf(this.scope.statement.catalog, a.tableId),
        index = table.indexes.find((index) => index.id === indexId) ?? invalid(),
        first = await this.#key(a, index, index.columnIds, stop, "old"),
        previous = this.#previous ?? invalid();
      if (!first) return false;
      if (first.length > previous.length) invalid();
      previous.set(first);
      const length = first.length,
        second = await this.#key(b, index, index.columnIds, stop, "old");
      if (second?.length !== length) return false;
      for (let i = 0; i < length; i++) if (previous[i] !== second[i]) return false;
      return true;
    });
  }
  /** Ordered parent constraint action. A complete fresh child capture established
   * referenced; no callback or mutation runs between that capture and this check. */
  verifyParentRestriction(
    row: Pick<AcceptedCommandRow, "tableId" | "images">,
    foreignKeyId: number,
    referenced: boolean,
    restrict: boolean,
    signal: AbortSignal,
  ): Promise<void> {
    return this.#work(signal, async (stop) => {
      if (!referenced) return;
      const table = tableOf(this.scope.statement.catalog, row.tableId);
      let indexId: number | null = null;
      for (const child of this.scope.statement.catalog.tables)
        for (const fk of child.foreignKeys)
          if (fk.id === foreignKeyId && fk.parentTableId === table.id && fk.enforced)
            indexId = fk.parentIndexId;
      const index = table.indexes.find((candidate) => candidate.id === indexId) ?? invalid(),
        key = await this.#key(row, index, index.columnIds, stop, "old");
      if (!key) return;
      if (!restrict && (await this.#matches(table.id, index, key, 1, stop)) !== 0) return;
      const names = foreignKeyViolationNames(this.scope.statement.catalog, table.id, foreignKeyId);
      if (restrict) throw new RestrictViolationError(table.id, foreignKeyId, key.slice(), names);
      throw new ForeignKeyViolationError(table.id, foreignKeyId, "referenced", key.slice(), names);
    });
  }
  /**
   * Refuses the row if an earlier one holds its key. PostgreSQL names the row that repeats a key, so
   * a later holder is refused in its own turn. Row IDs ascend in the order of the writes.
   */
  verifyUnique(row: AcceptedCommandRow, signal: AbortSignal): Promise<void> {
    return this.#work(signal, async (stop) => {
      if (!(await this.#live(row, stop))) return;
      const isEarlier = (rowId: number): boolean => rowId < (row.newRowId ?? invalid());
      const table = tableOf(this.scope.statement.catalog, row.tableId);
      for (const index of table.indexes) {
        if (!index.unique || index.invalid === true) continue;
        const key = await this.#key(row, index, index.columnIds, stop);
        if (
          key &&
          (await this.#matches(table.id, index, key, 2, stop)) > 1 &&
          (this.#out ?? invalid()).subarray(0, 2).some(isEarlier)
        )
          throw new UniqueViolationError(
            table.id,
            index.id,
            key.slice(),
            uniqueViolationNames(this.scope.statement.catalog, table.id, index.id),
          );
      }
    });
  }
  verifyReference(row: AcceptedCommandRow, fkId: number, signal: AbortSignal): Promise<void> {
    return this.#work(signal, async (stop) => {
      const table = tableOf(this.scope.statement.catalog, row.tableId),
        fk = table.foreignKeys.find((fk) => fk.id === fkId);
      if (!fk) invalid();
      if (!fk.enforced || !(await this.#live(row, stop))) return;
      const parent = tableOf(this.scope.statement.catalog, fk.parentTableId),
        index = parent.indexes.find((index) => index.id === fk.parentIndexId) ?? invalid(),
        key = await this.#key(row, index, fk.columnIds, stop);
      if (key && (await this.#matches(parent.id, index, key, 1, stop)) === 0)
        throw new ForeignKeyViolationError(table.id, fk.id, "missingParent", key.slice(), {
          tableName: table.name,
          constraintName: fk.name,
        });
    });
  }
  close(): Promise<void> {
    return (this.#closing ??= (async () => {
      this.#closed = true;
      this.#stop.abort(new TypeError("Native command checks closed"));
      await this.#pending?.catch(() => undefined);
      this.#keys?.close();
      this.#keys = null;
      this.#out = null;
      this.#previous = null;
      this.#one = null;
      this.#tableIds = this.#transactionFrom = null;
      this.#columns.length = this.#vectors.length = this.#parts.length = 0;
      const account = this.#account ?? invalid();
      account.free(this.#metadata);
      this.#account = null;
      this.#scope = null;
    })());
  }
}
