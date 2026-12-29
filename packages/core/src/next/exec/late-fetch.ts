/** Private late-sort fetch: unique, non-null locators produced by one table scan.
 * This is a pipeline stage, not the IR's `fetch` relation. Read in physical order,
 * then restore the narrow sort's order using a charged, spillable ordinal sort of survivors.
 */
import { trackSizing } from "../page/read-bounds.js";
import type {
  DeletionVector,
  GroupSegment,
  MemorySegment,
  Segment,
  Snapshot,
  TableSnapshot,
} from "../access/snapshot.js";
import { SnapshotReleasedError } from "../access/snapshot.js";
import {
  OBJECT_OVERHEAD_BYTES,
  GrantClosedError,
  type Loan,
  type Grant,
} from "../memory/governor.js";
import type { SpillService } from "../spill/contract.js";
import { sortInSlices } from "../task.js";
import type { PhysicalType } from "../types.js";
import { locatorPosition, locatorSegment } from "../vector/locator.js";
import { BATCH_ROWS, type Batch, type Selection, type Vector } from "../vector/vector.js";
import { ColumnStore } from "./column-store.js";
import type { CompileContext } from "./kernels/compile.js";
import { isValidSlot, slotOf } from "./kernels/vectors.js";
import { drive, type Operator, type PushResult, type Transfer } from "./pipeline.js";
import { reclaimingReader } from "./reclaim-reader.js";
import { chunkReads, directChunkReads, type ChunkReads } from "./scan.js";
import type { SpaceReader } from "../access/space.js";
import type { ByteCharge } from "../vector/varlen.js";
import { ownedController, withLinkedSignal } from "../signals.js";
import { SortOperator, sortMinimumBytes } from "./sort.js";
import { TableScan, type TableScanOptions } from "./table-scan.js";

export const ORDINAL_TYPE: PhysicalType = { kind: "float64" };

function lowerBound(rows: Uint16Array, position: number): number {
  let lo = 0,
    hi = rows.length;
  while (lo < hi) {
    const mid = (lo + hi) >>> 1;
    if ((rows[mid] ?? 0) < position) lo = mid + 1;
    else hi = mid;
  }
  return lo;
}

/** A private scan view selects exactly the requested stored positions, including deleted rows:
 * a valid locator names a physical row, independently of its current deletion bitmap. */
class Picks implements DeletionVector {
  readonly deletedCount: number;
  constructor(
    readonly rows: Uint16Array,
    total: number,
  ) {
    this.deletedCount = total - rows.length;
  }
  get pickedRows(): Uint16Array {
    return this.rows;
  }
  isDeleted(position: number): boolean {
    return this.rows[lowerBound(this.rows, position)] !== position;
  }
  liveRows(from: number, length: number, input: Selection | null, out: Selection): void {
    let count = 0;
    if (input === null) {
      for (let k = lowerBound(this.rows, from); k < this.rows.length; k++) {
        const row = this.rows[k] ?? 0;
        if (row >= from + length) break;
        out.rows[count++] = row - from;
      }
    } else
      for (let k = 0; k < input.count; k++) {
        const row = input.rows[k] ?? 0;
        if (!this.isDeleted(from + row)) out.rows[count++] = row;
      }
    out.count = count;
  }
}

class SelectedGroup implements GroupSegment {
  readonly kind = "group";
  readonly liveRowCount: number;
  readonly mask: Picks;
  constructor(
    readonly source: GroupSegment,
    readonly index: number,
    rows: Uint16Array,
  ) {
    this.liveRowCount = rows.length;
    this.mask = new Picks(rows, source.rowCount);
  }
  get rowCount() {
    return this.source.rowCount;
  }
  get group() {
    return this.source.group;
  }
  get staged() {
    return this.source.staged;
  }
  root() {
    return this.source.root();
  }
  releaseRoot(): void {
    this.source.releaseRoot?.();
  }
  chunk(column: number) {
    return this.source.chunk(column);
  }
  deletions() {
    return this.mask;
  }
  statistics(column: number) {
    return this.source.statistics(column);
  }
  pages(column: number) {
    return this.source.pages(column);
  }
}

class SelectedMemory implements MemorySegment {
  readonly kind = "memory";
  readonly liveRowCount: number;
  readonly mask: Picks;
  readonly portableChunk?: NonNullable<MemorySegment["portableChunk"]>;
  constructor(
    readonly source: MemorySegment,
    readonly index: number,
    rows: Uint16Array,
  ) {
    this.liveRowCount = rows.length;
    this.mask = new Picks(rows, source.rowCount);
    if (source.portableChunk !== undefined) {
      const readPortable = source.portableChunk.bind(source);
      this.portableChunk = (columnId, chunkIndex) => readPortable(columnId, chunkIndex);
    }
  }
  get rowCount() {
    return this.source.rowCount;
  }
  get borrowing(): boolean | undefined {
    return (this.source as MemorySegment & { readonly borrowing?: boolean }).borrowing;
  }
  endBorrow(): void {
    (this.source as MemorySegment & { endBorrow?: () => void }).endBorrow?.();
  }
  chunk(...args: Parameters<MemorySegment["chunk"]>) {
    return this.source.chunk(...args);
  }
  readHint(...args: Parameters<MemorySegment["readHint"]>) {
    return this.source.readHint(...args);
  }
  readSummary(
    request: Parameters<NonNullable<MemorySegment["readSummary"]>>[0],
    context: Parameters<NonNullable<MemorySegment["readSummary"]>>[1],
  ) {
    return this.source.readSummary?.(request, context) ?? null;
  }
  deletions() {
    return this.mask;
  }
  statistics(column: number) {
    return this.source.statistics(column);
  }
  pages(column: number) {
    return this.source.pages(column);
  }
}

/** Borrowed physical-position view; the caller prepays descriptors and position buffers. */
export function selectedSegment(source: Segment, index: number, rows: Uint16Array): Segment {
  return source.kind === "group"
    ? new SelectedGroup(source, index, rows)
    : new SelectedMemory(source, index, rows);
}

/** Inner sorts return their buffers/loans; the execution owns the reusable outer account. */
export function scopedGrant(grant: Grant, minimum: number): Grant {
  let closed = false;
  let loan: Loan | null = null;
  const abort = ownedController();
  // A wait's signal, linked for that wait only (next/signals.ts: not an `AbortSignal.any` per
  // call on the view's long-lived signal).
  const waitWith = <T>(
    signal: AbortSignal | undefined,
    wait: (signal: AbortSignal) => Promise<T>,
    dispose?: (value: T) => void,
  ) =>
    // `withLinkedSignal`: released on every exit (including a synchronous refusal so listeners
    // do not leak), and the outcome checked against the sources themselves.
    withLinkedSignal(signal === undefined ? [abort.signal] : [signal, abort.signal], wait, dispose);
  return {
    get label() {
      return grant.label;
    },
    get spillable() {
      return grant.spillable;
    },
    get held() {
      return closed ? 0 : grant.held;
    },
    get allocated() {
      return closed ? 0 : grant.allocated;
    },
    get loaned() {
      return closed ? 0 : grant.loaned;
    },
    allocate: (n) => !closed && grant.allocate(n),
    free(n) {
      if (!closed) grant.free(n);
    },
    tryGrow: (n) => !closed && grant.tryGrow(n),
    release(n) {
      // A sort may return unused holdings while reclaiming, before close. Its next
      // cursor batch owns the same admission, so only the surplus can leave this view.
      if (!closed) grant.release(Math.min(n, Math.max(0, grant.held - grant.loaned - minimum)));
    },
    makeRoom: (n, signal) =>
      closed
        ? Promise.resolve(false)
        : grant.makeRoom === undefined
          ? Promise.resolve(false)
          : waitWith(signal, (linked) => grant.makeRoom?.(n, linked) ?? Promise.resolve(false)),
    async borrow(n, signal) {
      if (closed) throw new GrantClosedError(grant.label);
      const value = await waitWith(
        signal,
        (linked) => grant.borrow(n, linked),
        (late) => late.repay(),
      );
      if (abort.signal.aborted) {
        value.repay();
        throw new GrantClosedError(grant.label);
      }
      loan = value;
      return value;
    },
    onReclaimRequest(callback) {
      if (!closed) grant.onReclaimRequest(callback);
    },
    close() {
      if (closed) return;
      closed = true;
      abort.abort(new GrantClosedError(grant.label));
      // Each view belongs to one inner sort; the execution retains the reusable account.
      if (grant.allocated > 0) grant.free(grant.allocated);
      loan?.repay();
      loan = null;
      const releaseSurplus = () => {
        const unused = grant.held - grant.allocated - grant.loaned - minimum;
        if (unused > 0) grant.release(unused);
      };
      releaseSurplus();
      grant.onReclaimRequest(releaseSurplus);
    },
  };
}

export interface LateFetchContext {
  /**
   * Winner payloads are consumed once in physical order, without cache admission. Ignored where a
   * read costs a transaction (`ExtentReader.transactionalReads`): a repeated query would pay for
   * its winners' pages again on every run, far more than their cache admission costs.
   */
  readonly onePass?: boolean;
  readonly pages?: SpaceReader;
  readonly snapshot: Snapshot;
  readonly tableId: number;
  readonly columns: readonly number[];
  readonly types: readonly PhysicalType[];
  readonly locator: number;
  readonly compile: CompileContext;
  readonly grant: Grant;
  readonly restoreGrant: Grant;
  readonly reads: ChunkReads;
  /** Owner cache supplied before the execution reader is wrapped. */
  readonly directories?: NonNullable<TableScanOptions["directories"]>;
  readonly spill: SpillService;
  readonly queryId: number;
  readonly targetBytes: number;
  readonly signal: AbortSignal;
  readonly onPipeline: () => void;
  readonly readTable?: () => TableSnapshot | Promise<TableSnapshot>;
  readonly boundedMemory?: boolean;
  /** Free memory for pages read ahead (`TableScanOptions.admitAhead`). */
  readonly admitAhead?: TableScanOptions["admitAhead"];
}

export class LateFetchOperator implements Operator {
  readonly #abort = ownedController();
  readonly #ordinal: ReturnType<CompileContext["arena"]["flat"]>;
  readonly #inputColumns: Vector[];
  readonly #outputColumns: Vector[];
  #table: TableSnapshot | null = null;
  #scan: TableScan | null = null;
  #sort: SortOperator | null = null;
  #pending: Promise<void> | null = null;
  #transfer: Transfer | undefined;
  #aborted = false;
  rowsOut = 0;
  batchesOut = 0;
  pagesRead = 0;
  spilledBytes = 0;
  spillPasses = 0;
  constructor(
    readonly context: LateFetchContext,
    readonly downstream: Operator,
  ) {
    this.#ordinal = context.compile.arena.flat(ORDINAL_TYPE);
    context.compile.arena.take(OBJECT_OVERHEAD_BYTES * (4 + 2 * context.types.length));
    this.#inputColumns = new Array<Vector>(context.types.length + 1);
    this.#outputColumns = new Array<Vector>(context.types.length);
  }
  get closed(): Promise<void> {
    return (
      this.#pending?.then(
        () => undefined,
        () => undefined,
      ) ?? Promise.resolve()
    );
  }
  push(batch: Batch, transfer?: Transfer): PushResult {
    if (this.#pending !== null) throw new TypeError("fetch push before readiness");
    this.#transfer = transfer;
    this.#pending = this.#read(batch);
    void this.#pending.catch(() => undefined);
    return "blocked";
  }
  async ready(): Promise<void> {
    try {
      await this.#pending;
    } finally {
      this.#pending = null;
      this.#transfer?.release();
      this.#transfer = undefined;
    }
  }
  finish() {
    this.#check();
    return this.downstream.finish();
  }
  abort(reason: unknown): void {
    if (this.#aborted) return;
    this.#aborted = true;
    this.#abort.abort(reason);
    this.#scan?.abort();
    this.#sort?.abort(reason);
    this.#transfer?.release();
    this.#transfer = undefined;
    this.downstream.abort(reason);
  }
  #check(): void {
    this.context.signal.throwIfAborted();
    this.#abort.signal.throwIfAborted();
    if (this.context.snapshot.released) throw new SnapshotReleasedError();
  }
  async #read(batch: Batch): Promise<void> {
    this.#check();
    const count = batch.selection?.count ?? batch.length;
    if (count === 0) return;
    const { context } = this;
    const scratch = count * (32 + 8 * OBJECT_OVERHEAD_BYTES) + 1024;
    context.compile.arena.take(scratch);
    try {
      const locators = new Float64Array(count),
        order = new Array<number>(count);
      const vector = batch.columns[context.locator];
      if (!vector) throw new TypeError("missing late-sort locator");
      for (let k = 0; k < count; k++) {
        const row = batch.selection?.rows[k] ?? k;
        if (!isValidSlot(vector, row)) throw new TypeError("a late-sort locator cannot be null");
        const [flat, slot] = slotOf(vector, row);
        if (flat.data.layout !== "f64") throw new TypeError("locator layout");
        const value = flat.data.values[slot] ?? -1;
        if (!Number.isSafeInteger(value) || value < 0) throw new RangeError("invalid locator");
        locators[k] = value;
        order[k] = k;
      }
      await sortInSlices(order, (a, b) => (locators[a] ?? 0) - (locators[b] ?? 0), {
        signal: this.#abort.signal,
      });
      this.#check();
      this.#table ??= await (context.readTable?.() ??
        context.snapshot.table(context.tableId, { budget: context.grant }));
      const segments: Segment[] = [];
      for (let from = 0; from < count;) {
        const first = locators[order[from] ?? 0] ?? -1,
          index = locatorSegment(first);
        const source = this.#table.segments[index];
        if (source?.index !== index) throw new RangeError("locator segment");
        let to = from + 1;
        while (to < count && locatorSegment(locators[order[to] ?? 0] ?? -1) === index) to++;
        const positions = new Uint16Array(to - from);
        for (let k = from; k < to; k++) {
          const value = locators[order[k] ?? 0] ?? -1,
            position = locatorPosition(value);
          if (position >= source.rowCount || (k > 0 && value === locators[order[k - 1] ?? 0]))
            throw new RangeError("late-sort locators must name unique visible scan rows");
          positions[k - from] = position;
        }
        // This is a private scan view, never a producer/interpreter of original locators.
        // Reindex it to preserve segments[i].index === i; emitLocator stays false.
        segments.push(
          source.kind === "group"
            ? new SelectedGroup(source, segments.length, positions)
            : new SelectedMemory(source, segments.length, positions),
        );
        from = to;
      }
      const table: TableSnapshot = {
        tableId: this.#table.tableId,
        schemaVersion: this.#table.schemaVersion,
        columns: this.#table.columns,
        liveRowCount: count,
        segments,
      };
      const output: Operator = {
        push: (fetched, transfer) => {
          this.rowsOut += fetched.selection?.count ?? fetched.length;
          this.batchesOut++;
          for (let c = 0; c < context.types.length; c++) {
            const column = fetched.columns[c];
            if (!column) throw new TypeError("missing fetched column");
            this.#outputColumns[c] = column;
          }
          return this.downstream.push(
            {
              length: fetched.length,
              columns: this.#outputColumns,
              selection: fetched.selection,
            },
            transfer,
          );
        },
        ready: () => this.downstream.ready(),
        finish: () => undefined,
        abort: (reason) => this.downstream.abort(reason),
      };
      const direct = order.every((ordinal, index) => ordinal === index);
      let sort: SortOperator | null = null;
      let collected: ColumnStore | null = null;
      let reordered: ColumnStore | null = null;
      let fastChunkRows = 16;
      while (fastChunkRows < count && fastChunkRows < BATCH_ROWS) fastChunkRows <<= 1;
      const allColIndices = Array.from({ length: context.types.length }, (_, i) => i);
      const restoreSortMin = sortMinimumBytes([...context.types, ORDINAL_TYPE]);
      const closeFastStores = (): void => {
        const had = collected !== null || reordered !== null;
        collected?.close();
        collected = null;
        reordered?.close();
        reordered = null;
        if (had) {
          const unused =
            context.restoreGrant.held -
            context.restoreGrant.allocated -
            context.restoreGrant.loaned -
            restoreSortMin;
          if (unused > 0) context.restoreGrant.release(unused);
        }
      };
      // Multi-batch collection may need to drain into `ensureSort()` while still open, so keep
      // `restoreSortMin` headroom in `restoreGrant` (growing the grant if needed before allocating).
      const collectedCharge: ByteCharge = {
        allocate(bytes) {
          const need =
            bytes + restoreSortMin - (context.restoreGrant.held - context.restoreGrant.allocated);
          if (need > 0 && !context.restoreGrant.tryGrow(need)) return false;
          return context.restoreGrant.allocate(bytes);
        },
        free(bytes) {
          context.restoreGrant.free(bytes);
        },
      };
      const ensureSort = (): SortOperator => {
        if (sort === null) {
          sort = new SortOperator(
            {
              types: [...context.types, ORDINAL_TYPE],
              keys: [
                { column: context.types.length, direction: "asc", nulls: "last", collation: null },
              ],
              limit: null,
              offset: 0,
              withTies: false,
            },
            {
              grant: scopedGrant(context.restoreGrant, restoreSortMin),
              spill: context.spill,
              queryId: context.queryId,
              signal: this.#abort.signal,
              chunkRows: fastChunkRows,
            },
            output,
          );
          this.#sort = sort;
        }
        return sort;
      };
      const pushToSort = (
        columns: readonly Vector[],
        length: number,
        selection: Selection | null,
        fromAt: number,
        transfer?: Transfer,
      ): PushResult => {
        const n = selection?.count ?? length;
        const ordinal = this.#ordinal.vector;
        if (ordinal.data.layout !== "f64") throw new TypeError("ordinal layout");
        for (let c = 0; c < context.types.length; c++) {
          const column = columns[c];
          if (!column) throw new TypeError("missing fetched column");
          this.#inputColumns[c] = column;
        }
        for (let k = 0; k < n; k++)
          ordinal.data.values[selection?.rows[k] ?? k] = order[fromAt + k] ?? -1;
        ordinal.length = length;
        this.#inputColumns[context.types.length] = ordinal;
        return ensureSort().push({ length, columns: this.#inputColumns, selection }, transfer);
      };
      let pendingDrain: Promise<void> | null = null;
      const drainCollectedToSort = async (
        store: ColumnStore,
        nextBatch: Batch | null,
        nextFromAt: number,
        nextTransfer?: Transfer,
      ): Promise<void> => {
        try {
          if (store.rows > 0) {
            const r = pushToSort(store.vectors(), store.rows, null, 0);
            if (r === "blocked") await ensureSort().ready();
          }
        } finally {
          store.close();
        }
        if (nextBatch !== null) {
          const r = pushToSort(
            nextBatch.columns,
            nextBatch.length,
            nextBatch.selection,
            nextFromAt,
            nextTransfer,
          );
          if (r === "blocked") await ensureSort().ready();
        }
      };
      this.#sort = null;
      const pages =
        context.pages ??
        reclaimingReader(context.snapshot.pages, context.grant, this.#abort.signal);
      // Sparse winners often need one small page per column. Pooling rounds each lease up to
      // 64 KiB, so keep these one-pass slabs exact-sized rather than inflating scan admission.
      const onePass = context.onePass === true && pages.transactionalReads !== true;
      const payloadPages: SpaceReader = onePass
        ? {
            peek: (ref, options) => pages.peek(ref, options),
            parsed: (ref) => pages.parsed?.(ref) ?? null,
            attach: (ref, parsed, bytes, of) => pages.attach?.(ref, parsed, bytes, of) ?? false,
            read: (refs, options) => pages.read(refs, { ...options, reuseBuffers: false }),
          }
        : pages;
      const scan = new TableScan({
        table,
        columns: context.columns,
        filter: null,
        emitLocator: false,
        pages: payloadPages,
        ...(context.directories === undefined ? {} : { directories: context.directories }),
        reads: context.reads === directChunkReads ? chunkReads : context.reads,
        ...(onePass ? { pageOnce: true } : {}),
        budget: context.grant,
        ...(context.admitAhead === undefined ? {} : { admitAhead: context.admitAhead }),
        context: { ...context.compile, input: context.types },
        targetBytes: context.targetBytes,
        boundedMemory: context.boundedMemory === true,
        loans: { borrow: (n) => context.grant.borrow(n, this.#abort.signal) },
        // An aborted fetch's read in flight settles before the execution does (as plan.ts).
        retire: (work) => {
          trackSizing(context.signal, work);
        },
      });
      this.#scan = scan;
      let at = 0;
      const ordered: Operator = {
        push: (fetched, transfer) => {
          const n = fetched.selection?.count ?? fetched.length;
          if (n === 0) {
            transfer?.release();
            return "ready";
          }
          if (direct) {
            at += n;
            return output.push(fetched, transfer);
          }
          // Fast path for <= BATCH_ROWS winners: permute directly in ColumnStore charged to
          // restoreGrant instead of constructing a full SortOperator + RadixScratch.
          if (sort === null && count <= BATCH_ROWS) {
            if (at === 0 && n === count) {
              const inv = new Int32Array(count);
              for (let k = 0; k < count; k++) {
                const rank = order[k] ?? -1;
                if (rank < 0 || rank >= count) throw new RangeError("invalid late-fetch ordinal");
                inv[rank] = fetched.selection?.rows[k] ?? k;
              }
              const store = new ColumnStore(context.types, context.restoreGrant, {
                chunkRows: fastChunkRows,
                varlenBytes: 256,
              });
              if (store.append(fetched.columns, inv, 0, count) === count) {
                transfer?.release();
                at = count;
                reordered = store;
                const pushed = output.push({
                  length: count,
                  selection: null,
                  columns: store.vectors(),
                });
                if (pushed === "ready") closeFastStores();
                return pushed;
              }
              store.close();
            } else {
              const store =
                collected ??
                (collected = new ColumnStore(context.types, collectedCharge, {
                  chunkRows: fastChunkRows,
                  varlenBytes: 256,
                }));
              const written = store.append(fetched.columns, fetched.selection?.rows ?? null, 0, n);
              if (written === n) {
                transfer?.release();
                at += n;
                return "ready";
              }
              // Refused memory mid-collection: drain what was written into the spillable sort,
              // then forward only the unwritten tail `written .. n - 1` of `fetched`.
              collected = null;
              if (store.rows === 0) {
                store.close();
              } else {
                const remCount = n - written;
                const remRows = new Uint16Array(remCount);
                for (let k = 0; k < remCount; k++)
                  remRows[k] = fetched.selection?.rows[written + k] ?? written + k;
                const remBatch: Batch = {
                  length: fetched.length,
                  columns: fetched.columns,
                  selection: { rows: remRows, count: remCount },
                };
                const tailAt = at + written;
                at += n;
                pendingDrain = drainCollectedToSort(store, remBatch, tailAt, transfer);
                return "blocked";
              }
            }
          }
          const fromAt = at;
          at += n;
          return pushToSort(fetched.columns, fetched.length, fetched.selection, fromAt, transfer);
        },
        ready: () => {
          if (pendingDrain !== null) {
            const p = pendingDrain;
            pendingDrain = null;
            return p;
          }
          if (sort !== null) return sort.ready();
          if (reordered !== null) return output.ready().finally(closeFastStores);
          return output.ready();
        },
        finish: () => {
          if (at !== count) {
            closeFastStores();
            throw new RangeError("fetch omitted requested rows");
          }
          if (collected !== null) {
            const src = collected;
            collected = null;
            const inv = new Int32Array(count);
            for (let k = 0; k < count; k++) {
              const rank = order[k] ?? -1;
              if (rank < 0 || rank >= count) {
                src.close();
                throw new RangeError("invalid late-fetch ordinal");
              }
              inv[rank] = k;
            }
            const dst = new ColumnStore(context.types, collectedCharge, {
              chunkRows: fastChunkRows,
              varlenBytes: 256,
            });
            if (dst.appendFrom(src, allColIndices, inv, 0, count) === count) {
              src.close();
              reordered = dst;
              const pushed = output.push({
                length: count,
                selection: null,
                columns: dst.vectors(),
              });
              if (pushed === "ready") {
                closeFastStores();
                return undefined;
              }
              return output.ready().finally(closeFastStores);
            }
            dst.close();
            return drainCollectedToSort(src, null, count).then(() => ensureSort().finish());
          }
          closeFastStores();
          return sort?.finish();
        },
        abort: (reason) => {
          closeFastStores();
          return sort === null ? output.abort(reason) : sort.abort(reason);
        },
      };
      context.onPipeline();
      try {
        await drive(scan, ordered, this.#abort.signal);
      } finally {
        closeFastStores();
      }
    } catch (error) {
      this.#scan?.abort();
      this.#sort?.abort(error);
      throw error;
    } finally {
      const scan = this.#scan,
        sort = this.#sort;
      if (scan !== null) {
        scan.close();
        this.pagesRead += scan.stats.pagesRead;
      }
      if (sort !== null) {
        const profile = sort.profile;
        this.spilledBytes += profile.spilledBytes;
        this.spillPasses += profile.mergePasses;
        await sort.closed;
      }
      this.#scan = null;
      this.#sort = null;
      context.compile.arena.give(scratch);
    }
  }
}
